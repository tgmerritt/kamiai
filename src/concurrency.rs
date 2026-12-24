use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use serde::Serialize;
use tokio::sync::Notify;

use crate::client::StopHandle;
use crate::error::Error;

const RECOVERY_COOLDOWN: Duration = Duration::from_secs(5);

/// Point-in-time concurrency state for one endpoint.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ConcurrencySnapshot {
    pub endpoint_id: String,
    pub in_flight: usize,
    pub effective_limit: Option<usize>,
    pub configured_limit: Option<usize>,
    pub discovered_limit: Option<usize>,
    pub adaptive_limit: Option<usize>,
}

#[derive(Debug, Default)]
struct EndpointSlotState {
    in_flight: usize,
    configured_limit: Option<usize>,
    discovered_limit: Option<usize>,
    adaptive_limit: Option<usize>,
    consecutive_ok: usize,
    last_overload: Option<Instant>,
}

impl EndpointSlotState {
    fn base_limit(&self, default_limit: Option<usize>) -> Option<usize> {
        let configured = self.configured_limit.map(|n| n.max(1));
        let discovered = self.discovered_limit.map(|n| n.max(1));
        match (configured, discovered) {
            (Some(c), Some(d)) => Some(c.min(d)),
            (Some(c), None) => Some(c),
            (None, Some(d)) => Some(d),
            (None, None) => default_limit.map(|n| n.max(1)),
        }
    }

    fn effective_limit(&self, default_limit: Option<usize>) -> Option<usize> {
        let base = self.base_limit(default_limit);
        match self.adaptive_limit.map(|n| n.max(1)) {
            Some(adaptive) => Some(base.map_or(adaptive, |b| b.min(adaptive))),
            None => base,
        }
    }
}

#[derive(Debug)]
struct Inner {
    default_limit: Option<usize>,
    state: Mutex<HashMap<String, EndpointSlotState>>,
    any_released: Notify,
}

/// Async per-endpoint concurrency gate with configured, discovered, and adaptive limits.
#[derive(Debug, Clone)]
pub struct ConcurrencyController {
    inner: Arc<Inner>,
}

impl Default for ConcurrencyController {
    fn default() -> Self {
        Self::new(None)
    }
}

impl ConcurrencyController {
    pub fn new(default_limit: Option<usize>) -> Self {
        Self {
            inner: Arc::new(Inner {
                default_limit: default_limit.map(|n| n.max(1)),
                state: Mutex::new(HashMap::new()),
                any_released: Notify::new(),
            }),
        }
    }

    pub fn set_configured(&self, endpoint_id: &str, limit: Option<usize>) {
        {
            let mut guard = self.inner.state.lock().expect("concurrency lock");
            let entry = guard.entry(endpoint_id.to_string()).or_default();
            entry.configured_limit = limit.map(|n| n.max(1));
        }
        self.inner.any_released.notify_waiters();
    }

    pub fn set_discovered(&self, endpoint_id: &str, limit: Option<usize>) {
        {
            let mut guard = self.inner.state.lock().expect("concurrency lock");
            let entry = guard.entry(endpoint_id.to_string()).or_default();
            entry.discovered_limit = limit.map(|n| n.max(1));
        }
        self.inner.any_released.notify_waiters();
    }

    pub fn in_flight(&self, endpoint_id: &str) -> usize {
        let guard = self.inner.state.lock().expect("concurrency lock");
        guard.get(endpoint_id).map_or(0, |s| s.in_flight)
    }

    pub fn effective_limit(&self, endpoint_id: &str) -> Option<usize> {
        let guard = self.inner.state.lock().expect("concurrency lock");
        guard
            .get(endpoint_id)
            .map_or(self.inner.default_limit, |s| {
                s.effective_limit(self.inner.default_limit)
            })
    }

    pub fn has_capacity(&self, endpoint_id: &str) -> bool {
        let guard = self.inner.state.lock().expect("concurrency lock");
        match guard.get(endpoint_id) {
            Some(s) => s
                .effective_limit(self.inner.default_limit)
                .is_none_or(|lim| s.in_flight < lim),
            None => self.inner.default_limit.is_none_or(|lim| 0 < lim),
        }
    }

    /// Attempts to acquire one in-flight permit for `endpoint_id` without waiting.
    pub fn try_acquire(&self, endpoint_id: &str) -> Option<ConcurrencyPermit> {
        let mut guard = self.inner.state.lock().expect("concurrency lock");
        let entry = guard.entry(endpoint_id.to_string()).or_default();
        let limit = entry.effective_limit(self.inner.default_limit);
        if limit.is_some_and(|lim| entry.in_flight >= lim) {
            return None;
        }
        entry.in_flight += 1;
        Some(ConcurrencyPermit {
            controller: self.clone(),
            endpoint_id: endpoint_id.to_string(),
        })
    }

    /// Waits until any endpoint in `endpoint_ids` has a free slot, returning its index and permit.
    /// Aborts promptly if `stop` is triggered or `timeout` elapses.
    pub async fn acquire_any(
        &self,
        endpoint_ids: &[String],
        stop: &StopHandle,
        timeout: Option<Duration>,
    ) -> Result<(usize, ConcurrencyPermit), Error> {
        if endpoint_ids.is_empty() {
            return Err(Error::NoEndpoint);
        }
        let deadline = timeout.map(|d| tokio::time::Instant::now() + d);

        loop {
            stop.check()?;
            // Register waiter eagerly before scanning slots so a release between scan and await cannot be lost.
            let notified = self.inner.any_released.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            for (idx, id) in endpoint_ids.iter().enumerate() {
                if let Some(permit) = self.try_acquire(id) {
                    return Ok((idx, permit));
                }
            }

            if let Some(dl) = deadline {
                tokio::select! {
                    _ = stop.cancelled() => return Err(Error::Cancelled),
                    _ = &mut notified => continue,
                    _ = tokio::time::sleep_until(dl) => {
                        return Err(Error::RateLimited {
                            endpoint: endpoint_ids.first().cloned().unwrap_or_default(),
                            message: "timed out waiting for endpoint concurrency slot".into(),
                            retry_after_ms: None,
                        });
                    }
                }
            } else {
                tokio::select! {
                    _ = stop.cancelled() => return Err(Error::Cancelled),
                    _ = &mut notified => continue,
                }
            }
        }
    }

    /// Applies AIMD multiplicative decrease after an overload response (HTTP 429 or 503).
    pub fn record_overload(&self, endpoint_id: &str) {
        let mut guard = self.inner.state.lock().expect("concurrency lock");
        let entry = guard.entry(endpoint_id.to_string()).or_default();
        let next = if let Some(cur) = entry.adaptive_limit {
            (cur / 2).max(1)
        } else if let Some(eff) = entry.effective_limit(self.inner.default_limit) {
            (eff / 2).max(1)
        } else {
            entry.in_flight.saturating_sub(1).max(1)
        };
        entry.adaptive_limit = Some(next);
        entry.consecutive_ok = 0;
        entry.last_overload = Some(Instant::now());
    }

    /// Gradually relaxes an adaptive cap after sustained healthy completions.
    pub fn record_success(&self, endpoint_id: &str) {
        let mut guard = self.inner.state.lock().expect("concurrency lock");
        let Some(entry) = guard.get_mut(endpoint_id) else {
            return;
        };
        let Some(adaptive) = entry.adaptive_limit else {
            return;
        };
        entry.consecutive_ok += 1;
        let cooled_down = entry
            .last_overload
            .is_none_or(|t| t.elapsed() >= RECOVERY_COOLDOWN);
        if cooled_down && entry.consecutive_ok >= adaptive.max(2) {
            let bumped = adaptive + 1;
            entry.consecutive_ok = 0;
            if let Some(base) = entry.base_limit(self.inner.default_limit) {
                if bumped >= base {
                    entry.adaptive_limit = None;
                } else {
                    entry.adaptive_limit = Some(bumped);
                }
            } else {
                entry.adaptive_limit = Some(bumped);
            }
        }
    }

    pub fn snapshots(&self) -> Vec<ConcurrencySnapshot> {
        let guard = self.inner.state.lock().expect("concurrency lock");
        let mut out: Vec<ConcurrencySnapshot> = guard
            .iter()
            .map(|(endpoint_id, s)| ConcurrencySnapshot {
                endpoint_id: endpoint_id.clone(),
                in_flight: s.in_flight,
                effective_limit: s.effective_limit(self.inner.default_limit),
                configured_limit: s.configured_limit,
                discovered_limit: s.discovered_limit,
                adaptive_limit: s.adaptive_limit,
            })
            .collect();
        out.sort_by(|a, b| a.endpoint_id.cmp(&b.endpoint_id));
        out
    }
}

/// RAII permit representing one active in-flight request against an endpoint.
#[derive(Debug)]
pub struct ConcurrencyPermit {
    controller: ConcurrencyController,
    endpoint_id: String,
}

impl ConcurrencyPermit {
    pub fn endpoint_id(&self) -> &str {
        &self.endpoint_id
    }
}

impl Drop for ConcurrencyPermit {
    fn drop(&mut self) {
        {
            let mut guard = self
                .controller
                .inner
                .state
                .lock()
                .expect("concurrency lock");
            if let Some(entry) = guard.get_mut(&self.endpoint_id) {
                entry.in_flight = entry.in_flight.saturating_sub(1);
            }
        }
        self.controller.inner.any_released.notify_waiters();
    }
}
