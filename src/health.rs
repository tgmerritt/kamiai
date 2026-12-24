use std::collections::HashMap;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::concurrency::ConcurrencySnapshot;

pub const DEFAULT_BREAKER: Duration = Duration::from_secs(60);
pub const DEFAULT_CAP_TTL: Duration = Duration::from_secs(15 * 60);
const MIN_SPEED_TOKENS: u64 = 16;
const SPEED_WEIGHT: f64 = 0.3;

#[derive(Debug, Default)]
struct State {
    endpoint_breakers: HashMap<String, Instant>,
    model_breakers: HashMap<(String, String), Instant>,
    learned_caps: HashMap<(String, String), (u64, Instant)>,
    speeds: HashMap<(String, String), f64>,
}

/// Snapshot of runtime health state.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HealthReport {
    pub open_endpoints: Vec<String>,
    pub open_models: Vec<(String, String)>,
    pub learned_caps: Vec<(String, String, u64)>,
    pub speeds_tps: Vec<(String, String, f64)>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub concurrency: Vec<ConcurrencySnapshot>,
}

/// In-memory adaptive health tracker: breakers, learned context caps, and rolling tok/s.
#[derive(Debug)]
pub struct Health {
    breaker_ttl: Duration,
    cap_ttl: Duration,
    state: Mutex<State>,
}

impl Default for Health {
    fn default() -> Self {
        Self::new(DEFAULT_BREAKER, DEFAULT_CAP_TTL)
    }
}

impl Health {
    pub fn new(breaker_ttl: Duration, cap_ttl: Duration) -> Self {
        Self {
            breaker_ttl,
            cap_ttl,
            state: Mutex::new(State::default()),
        }
    }

    pub fn trip_endpoint(&self, endpoint: &str) {
        let mut s = self.state.lock().expect("health lock");
        s.endpoint_breakers
            .insert(endpoint.to_string(), Instant::now() + self.breaker_ttl);
    }

    pub fn trip_model(&self, endpoint: &str, model: &str) {
        let mut s = self.state.lock().expect("health lock");
        s.model_breakers.insert(
            (endpoint.to_string(), model.to_string()),
            Instant::now() + self.breaker_ttl,
        );
    }

    pub fn clear_endpoint(&self, endpoint: &str) {
        let mut s = self.state.lock().expect("health lock");
        s.endpoint_breakers.remove(endpoint);
    }

    pub fn is_endpoint_open(&self, endpoint: &str) -> bool {
        let mut s = self.state.lock().expect("health lock");
        let now = Instant::now();
        match s.endpoint_breakers.get(endpoint).copied() {
            Some(until) if now < until => true,
            Some(_) => {
                s.endpoint_breakers.remove(endpoint);
                false
            }
            None => false,
        }
    }

    pub fn is_model_open(&self, endpoint: &str, model: &str) -> bool {
        let mut s = self.state.lock().expect("health lock");
        let now = Instant::now();
        if let Some(until) = s.endpoint_breakers.get(endpoint).copied() {
            if now < until {
                return true;
            }
            s.endpoint_breakers.remove(endpoint);
        }
        let k = (endpoint.to_string(), model.to_string());
        match s.model_breakers.get(&k).copied() {
            Some(until) if now < until => true,
            Some(_) => {
                s.model_breakers.remove(&k);
                false
            }
            None => false,
        }
    }

    pub fn record_size_cap(&self, endpoint: &str, model: &str, cap_tokens: u64) {
        let mut s = self.state.lock().expect("health lock");
        s.learned_caps.insert(
            (endpoint.to_string(), model.to_string()),
            (cap_tokens, Instant::now() + self.cap_ttl),
        );
    }

    pub fn learned_cap(&self, endpoint: &str, model: &str) -> Option<u64> {
        let mut s = self.state.lock().expect("health lock");
        let now = Instant::now();
        let k = (endpoint.to_string(), model.to_string());
        match s.learned_caps.get(&k).copied() {
            Some((cap, until)) if now < until => Some(cap),
            Some(_) => {
                s.learned_caps.remove(&k);
                None
            }
            None => None,
        }
    }

    pub fn record_speed(&self, endpoint: &str, model: &str, output_tokens: u64, elapsed: Duration) {
        if output_tokens < MIN_SPEED_TOKENS || elapsed.is_zero() {
            return;
        }
        let tps = output_tokens as f64 / elapsed.as_secs_f64();
        let mut s = self.state.lock().expect("health lock");
        let k = (endpoint.to_string(), model.to_string());
        let updated = match s.speeds.get(&k).copied() {
            Some(prev) => prev * (1.0 - SPEED_WEIGHT) + tps * SPEED_WEIGHT,
            None => tps,
        };
        s.speeds.insert(k, updated);
    }

    pub fn speed_tps(&self, endpoint: &str, model: &str) -> Option<f64> {
        let s = self.state.lock().expect("health lock");
        s.speeds
            .get(&(endpoint.to_string(), model.to_string()))
            .copied()
    }

    pub fn report(&self) -> HealthReport {
        let now = Instant::now();
        let s = self.state.lock().expect("health lock");
        HealthReport {
            open_endpoints: s
                .endpoint_breakers
                .iter()
                .filter(|(_, until)| now < **until)
                .map(|(k, _)| k.clone())
                .collect(),
            open_models: s
                .model_breakers
                .iter()
                .filter(|(_, until)| now < **until)
                .map(|((e, m), _)| (e.clone(), m.clone()))
                .collect(),
            learned_caps: s
                .learned_caps
                .iter()
                .filter(|(_, (_, until))| now < *until)
                .map(|((e, m), (cap, _))| (e.clone(), m.clone(), *cap))
                .collect(),
            speeds_tps: s
                .speeds
                .iter()
                .map(|((e, m), tps)| (e.clone(), m.clone(), *tps))
                .collect(),
            concurrency: Vec::new(),
        }
    }
}
