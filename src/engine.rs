use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::client::{
    build_direct_http_client, build_http_client, call_endpoint, finalize_response, CallRules,
    CustomBackend, InferenceRequest, InferenceResponse, StreamChunk, Usage,
};
use crate::concurrency::{ConcurrencyController, ConcurrencySnapshot};
use crate::cost::{
    answer_cost, attempts_cost, compute_microdollars, estimate_tokens, price_known,
    usage_microdollars, Budget,
};
use crate::discovery::{fetch_models_behind, DiscoveryCache, EndpointConfig};
use crate::error::Error;
use crate::health::{Health, HealthReport};
use crate::policy::{LocalityPolicy, SpendPolicy, Target};
use crate::provider::{Api, CostClass, ModelInfo};
use crate::router::{
    build_quote, eligible, estimate_request_input_tokens, make_candidate, matches_target,
    rank_candidates, Candidate, CandidateKind,
};
use crate::secret::{AsyncSecretStore, MemorySecretStore, SecretStore, SyncSecretStore};

/// Main async inference orchestrator managing discovery, policy enforcement, health, and failover.
pub struct Engine {
    http: reqwest::Client,
    /// For servers on this machine and private networks: it never uses a proxy.
    direct_http: reqwest::Client,
    secrets: Arc<dyn AsyncSecretStore>,
    endpoints: Vec<EndpointConfig>,
    custom_backends: Vec<Arc<dyn CustomBackend>>,
    discovery: DiscoveryCache,
    health: Health,
    concurrency: ConcurrencyController,
    slot_wait_timeout: Duration,
    exact_base_urls: bool,
    budget: Mutex<Option<Budget>>,
}

impl Engine {
    pub fn builder() -> EngineBuilder {
        EngineBuilder::default()
    }

    fn http_for(&self, endpoint: &EndpointConfig) -> &reqwest::Client {
        if endpoint.is_direct() {
            &self.direct_http
        } else {
            &self.http
        }
    }

    pub fn health(&self) -> &Health {
        &self.health
    }

    pub fn concurrency(&self) -> &ConcurrencyController {
        &self.concurrency
    }

    pub fn concurrency_report(&self) -> Vec<ConcurrencySnapshot> {
        self.concurrency.snapshots()
    }

    pub fn health_report(&self) -> HealthReport {
        let mut report = self.health.report();
        report.concurrency = self.concurrency.snapshots();
        report
    }

    pub fn budget(&self) -> Option<Budget> {
        *self.budget.lock().expect("budget lock")
    }

    pub fn set_budget(&self, budget: Option<Budget>) {
        *self.budget.lock().expect("budget lock") = budget;
    }

    pub fn invalidate_discovery(&self, endpoint_id: &str) {
        self.discovery.invalidate(endpoint_id);
    }

    /// Returns the configured HTTP endpoints registered on this engine.
    pub fn endpoints(&self) -> &[EndpointConfig] {
        &self.endpoints
    }

    /// Probes loopback ports concurrently for OpenAI-compatible servers.
    pub async fn probe_local_ports(
        &self,
        ports: &[u16],
        timeout: Duration,
    ) -> Vec<(EndpointConfig, Vec<ModelInfo>)> {
        crate::discovery::probe_local_ports(&self.direct_http, ports, timeout).await
    }

    /// Probes loopback ports concurrently, also reporting auth-gated servers as `Err(Error::Unauthorized { .. })`.
    pub async fn probe_local_ports_detailed(
        &self,
        ports: &[u16],
        timeout: Duration,
    ) -> Vec<(EndpointConfig, Result<Vec<ModelInfo>, Error>)> {
        crate::discovery::probe_local_ports_detailed(&self.direct_http, ports, timeout).await
    }

    /// Discovers currently available models on an endpoint (cached by TTL).
    pub async fn discover_endpoint(
        &self,
        endpoint: &EndpointConfig,
    ) -> Result<Vec<ModelInfo>, Error> {
        if !endpoint.dynamic_models {
            return Ok(endpoint.static_models.clone());
        }
        if let Some(cached) = self.discovery.get_discovered(&endpoint.id) {
            self.concurrency
                .set_discovered(&endpoint.id, cached.max_concurrency);
            return Ok(cached.models);
        }
        let key = endpoint.resolve_key_async(self.secrets.as_ref()).await?;
        match fetch_models_behind(
            self.http_for(endpoint),
            endpoint,
            key.as_ref(),
            self.exact_base_urls,
        )
        .await
        {
            Ok(discovered) => {
                self.concurrency
                    .set_discovered(&endpoint.id, discovered.max_concurrency);
                let models = discovered.models.clone();
                self.discovery.put_discovered(&endpoint.id, discovered);
                Ok(models)
            }
            Err(e) => {
                if e.trips_breaker() {
                    self.health.trip_endpoint(&endpoint.id);
                }
                Err(e)
            }
        }
    }

    /// Discovers models on an endpoint using caller-supplied credentials without touching the
    /// shared discovery cache or circuit breakers. Useful for validating a newly entered key in
    /// a settings UI before saving it.
    pub async fn discover_endpoint_with_secrets(
        &self,
        endpoint: &EndpointConfig,
        secrets: &dyn AsyncSecretStore,
    ) -> Result<Vec<ModelInfo>, Error> {
        if !endpoint.dynamic_models {
            return Ok(endpoint.static_models.clone());
        }
        let key = endpoint.resolve_key_async(secrets).await?;
        let discovered = fetch_models_behind(
            self.http_for(endpoint),
            endpoint,
            key.as_ref(),
            self.exact_base_urls,
        )
        .await?;
        Ok(discovered.models)
    }

    /// Runs an inference request and waits for the complete response.
    pub async fn infer(&self, req: &InferenceRequest) -> Result<InferenceResponse, Error> {
        self.infer_inner(req, None).await
    }

    /// Runs a streaming inference request, invoking `on_chunk` as deltas arrive.
    pub async fn infer_stream(
        &self,
        req: &InferenceRequest,
        on_chunk: &mut (dyn FnMut(StreamChunk) + Send),
    ) -> Result<InferenceResponse, Error> {
        self.infer_inner(req, Some(on_chunk)).await
    }

    async fn infer_inner<'cb>(
        &self,
        req: &InferenceRequest,
        mut on_chunk: Option<&mut (dyn FnMut(StreamChunk) + Send + 'cb)>,
    ) -> Result<InferenceResponse, Error> {
        req.stop.check()?;
        let input_tokens = estimate_request_input_tokens(req);
        let candidates = self.gather_candidates(req, input_tokens).await;

        if candidates.is_empty() {
            return match req.policy.spend {
                SpendPolicy::FreeOnly => Err(Error::NoFreeEndpoint),
                _ => Err(Error::NoEndpoint),
            };
        }

        let mut ranked = rank_candidates(candidates, &req.job, &req.policy);
        let mut last_err: Option<Error> = None;

        // No budget can be kept for a model whose price is unknown, so it is not called.
        if self.keeps_a_budget(req) {
            ranked.retain(|c| {
                let known = c.cost_class != CostClass::Unknown;
                if !known && last_err.is_none() {
                    last_err = Some(Error::PriceUnknown {
                        endpoint: c.endpoint_id.clone(),
                        model: c.model.id.clone(),
                    });
                }
                known
            });
        }

        // When policy prefers free endpoints, spill and wait across free candidates first so a
        // saturated free endpoint never silently spills to a paid host. Only advance to paid
        // candidates (still gated by consent/budget) if every free candidate fails at runtime.
        let prefers_free = matches!(
            req.policy.spend,
            SpendPolicy::FreeOnly | SpendPolicy::FreePreferredWithConsent
        ) || req.job.background;
        let pools: Vec<Vec<Candidate>> = if prefers_free {
            let (free_pool, paid_pool): (Vec<_>, Vec<_>) = ranked
                .into_iter()
                .partition(|c| c.cost_class == CostClass::Free);
            let mut out = Vec::new();
            if !free_pool.is_empty() {
                out.push(free_pool);
            }
            if !paid_pool.is_empty() {
                out.push(paid_pool);
            }
            out
        } else {
            vec![ranked]
        };

        let streaming = on_chunk.is_some();
        // Endpoints whose models were already looked up again in this call.
        let mut rediscovered: Vec<String> = Vec::new();

        for mut remaining in pools {
            while !remaining.is_empty() {
                req.stop.check()?;

                // Pass 1: immediate spillover to the highest-ranked candidate with an idle slot.
                let acquired = remaining.iter().enumerate().find_map(|(idx, c)| {
                    self.concurrency
                        .try_acquire(&c.endpoint_id)
                        .map(|permit| (idx, permit))
                });

                // Check spend/consent policy on the next candidate before waiting on a paid slot.
                if acquired.is_none() {
                    if let Some(first) = remaining.first() {
                        if first.cost_class != CostClass::Free {
                            self.enforce_paid_policy(first, req)?;
                        }
                    }
                }

                // Pass 2: all remaining candidates in this pool are saturated; wait for a free permit.
                let (chosen_idx, _permit) = match acquired {
                    Some(pair) => pair,
                    None => {
                        let ids: Vec<String> =
                            remaining.iter().map(|c| c.endpoint_id.clone()).collect();
                        self.concurrency
                            .acquire_any(&ids, &req.stop, Some(self.slot_wait_timeout))
                            .await?
                    }
                };

                let candidate = remaining.remove(chosen_idx);
                let is_free = candidate.cost_class == CostClass::Free;

                if !is_free {
                    self.enforce_paid_policy(&candidate, req)?;
                }

                // What this candidate has already passed on to the caller.
                let mut heard: Option<String> = None;
                let mut relay = |chunk: StreamChunk| {
                    let (StreamChunk::Text(t) | StreamChunk::Reasoning(t)) = &chunk;
                    heard.get_or_insert_with(String::new).push_str(t);
                    if let Some(cb) = on_chunk.as_deref_mut() {
                        cb(chunk);
                    }
                };

                let started = Instant::now();
                match candidate.kind {
                    CandidateKind::CustomBackend => {
                        let Some(backend) = self
                            .custom_backends
                            .iter()
                            .find(|b| b.id() == candidate.endpoint_id)
                        else {
                            continue;
                        };
                        let call_res = if streaming {
                            backend
                                .infer_stream(&candidate.model.id, req, &mut relay)
                                .await
                        } else {
                            backend.infer(&candidate.model.id, req).await
                        };
                        match no_second_answer(call_res, &heard, &candidate.endpoint_id) {
                            Ok(mut resp) => {
                                resp.was_free = is_free;
                                resp.cost_microdollars = resp.cost_microdollars.or_else(|| {
                                    answer_cost(
                                        &candidate.model,
                                        is_free,
                                        &resp.usage,
                                        false,
                                        &candidate.estimate,
                                    )
                                });
                                resp.decision_reason = candidate.reason;
                                self.concurrency.record_success(&candidate.endpoint_id);
                                self.health.record_speed(
                                    &candidate.endpoint_id,
                                    &candidate.model.id,
                                    resp.usage.output_tokens,
                                    started.elapsed(),
                                );
                                if !is_free {
                                    self.record_spend(resp.cost_microdollars.unwrap_or(0));
                                }
                                return Ok(resp);
                            }
                            Err(err @ (Error::Stopped { .. } | Error::Cancelled)) => {
                                return Err(self.stopped(err, &candidate, heard));
                            }
                            Err(err) => {
                                if matches!(
                                    err,
                                    Error::RateLimited { .. } | Error::Provider { status: 503, .. }
                                ) {
                                    self.concurrency.record_overload(&candidate.endpoint_id);
                                }
                                if err.trips_breaker() {
                                    self.health
                                        .trip_model(&candidate.endpoint_id, &candidate.model.id);
                                }
                                last_err = Some(err);
                            }
                        }
                    }
                    CandidateKind::HttpEndpoint => {
                        let Some(ep) = self
                            .endpoints
                            .iter()
                            .find(|e| e.id == candidate.endpoint_id)
                        else {
                            continue;
                        };
                        let active_secrets = req.secrets_ref().unwrap_or(self.secrets.as_ref());
                        let key = match ep.resolve_key_async(active_secrets).await {
                            Ok(k) => k,
                            Err(e) => {
                                last_err = Some(e);
                                continue;
                            }
                        };
                        let rules = CallRules {
                            exact_base: self.exact_base_urls,
                            refusal_fallback: req.refusal_fallback
                                && (ep.free || self.may_pay_any_price(req)),
                        };
                        let res = call_endpoint(
                            self.http_for(ep),
                            ep,
                            key.as_ref(),
                            &candidate.model.id,
                            req,
                            rules,
                            if streaming { Some(&mut relay) } else { None },
                        )
                        .await;
                        match no_second_answer(res, &heard, &ep.id) {
                            Ok(outcome) => {
                                let elapsed = started.elapsed();
                                self.concurrency.record_success(&ep.id);
                                self.health.record_speed(
                                    &ep.id,
                                    &candidate.model.id,
                                    outcome.usage.output_tokens,
                                    elapsed,
                                );
                                let (cost, charge) = if outcome.attempts.is_empty() {
                                    let cost = answer_cost(
                                        &candidate.model,
                                        is_free,
                                        &outcome.usage,
                                        ep.api == Api::Anthropic,
                                        &candidate.estimate,
                                    );
                                    (cost, cost.unwrap_or(0))
                                } else {
                                    let known: Vec<_> = std::iter::once(&candidate.model)
                                        .chain(&ep.static_models)
                                        .collect();
                                    attempts_cost(
                                        &outcome.attempts,
                                        &known,
                                        ep.free,
                                        &candidate.estimate,
                                    )
                                };
                                self.record_spend(charge);
                                return finalize_response(
                                    outcome,
                                    req.json_schema.as_ref(),
                                    ep.id.clone(),
                                    candidate.model.id.clone(),
                                    // A model that costs may have taken over from one that does not.
                                    is_free && cost == Some(0),
                                    cost,
                                    candidate.reason,
                                );
                            }
                            Err(Error::ModelNotFound { message, .. }) if ep.dynamic_models => {
                                // The server may have changed its model: look again, once.
                                self.discovery.invalidate(&ep.id);
                                last_err = Some(Error::ModelNotFound {
                                    endpoint: ep.id.clone(),
                                    model: candidate.model.id.clone(),
                                    message,
                                });
                                let found = if rediscovered.contains(&ep.id) {
                                    None
                                } else {
                                    rediscovered.push(ep.id.clone());
                                    self.replacement(ep, &candidate, req, input_tokens).await
                                };
                                match found {
                                    Some(new) => {
                                        remaining.retain(|c| {
                                            c.endpoint_id != new.endpoint_id
                                                || c.model.id != new.model.id
                                        });
                                        remaining.insert(0, new);
                                    }
                                    None => self.health.trip_model(&ep.id, &candidate.model.id),
                                }
                            }
                            Err(Error::ContextTooLarge {
                                endpoint,
                                model,
                                message,
                                max_window,
                            }) => {
                                let cap = max_window.unwrap_or(input_tokens);
                                self.health.record_size_cap(&endpoint, &model, cap);
                                last_err = Some(Error::ContextTooLarge {
                                    endpoint,
                                    model,
                                    message,
                                    max_window,
                                });
                            }
                            Err(err @ (Error::Stopped { .. } | Error::Cancelled)) => {
                                return Err(self.stopped(err, &candidate, heard));
                            }
                            Err(err) => {
                                if matches!(
                                    err,
                                    Error::RateLimited { .. } | Error::Provider { status: 503, .. }
                                ) {
                                    self.concurrency.record_overload(&ep.id);
                                }
                                if matches!(err, Error::Network { .. }) {
                                    self.health.trip_endpoint(&ep.id);
                                } else if err.trips_breaker() {
                                    self.health.trip_model(&ep.id, &candidate.model.id);
                                }
                                last_err = Some(err);
                            }
                        }
                    }
                }
            }
        }

        Err(last_err.unwrap_or(match req.policy.spend {
            SpendPolicy::FreeOnly => Error::NoFreeEndpoint,
            _ => Error::NoEndpoint,
        }))
    }

    /// The best model that an endpoint has now in place of one that is gone. Every rule of the
    /// request still holds: a caller who chose one model gets that model or an error.
    async fn replacement(
        &self,
        ep: &EndpointConfig,
        gone: &Candidate,
        req: &InferenceRequest,
        input_tokens: u64,
    ) -> Option<Candidate> {
        if matches!(req.target, Target::Pinned { .. }) {
            return None;
        }
        let fresh = if let Some(override_secrets) =
            req.secrets_ref().filter(|_| ep.key_service.is_some())
        {
            self.discover_endpoint_with_secrets(ep, override_secrets)
                .await
                .ok()?
        } else {
            self.discover_endpoint(ep).await.ok()?
        };
        let candidates = fresh
            .into_iter()
            .filter(|m| m.id != gone.model.id)
            .filter(|m| eligible(&ep.id, m, &req.job, input_tokens, &self.health))
            .map(|m| {
                make_candidate(
                    CandidateKind::HttpEndpoint,
                    ep.id.clone(),
                    ep.free,
                    ep.locality(),
                    m,
                    &req.job,
                    input_tokens,
                    &self.health,
                )
            })
            .collect();
        let mut best = rank_candidates(candidates, &req.job, &req.policy)
            .into_iter()
            .next()?;
        best.reason = format!("rediscovered {}/{} after model swap", ep.id, best.model.id);
        Some(best)
    }

    async fn gather_candidates(&self, req: &InferenceRequest, input_tokens: u64) -> Vec<Candidate> {
        let mut out = Vec::new();

        for backend in &self.custom_backends {
            let loc = if backend.is_local() {
                LocalityPolicy::LocalMachineOnly
            } else {
                LocalityPolicy::Any
            };
            if !locality_allows(req.policy.locality, loc) {
                continue;
            }
            if self.health.is_endpoint_open(backend.id()) {
                continue;
            }
            for model in backend.models() {
                if !matches_target(&req.target, backend.id(), &model.id) {
                    continue;
                }
                if !eligible(backend.id(), &model, &req.job, input_tokens, &self.health) {
                    continue;
                }
                let cand = make_candidate(
                    CandidateKind::CustomBackend,
                    backend.id().to_string(),
                    backend.is_free(),
                    loc,
                    model,
                    &req.job,
                    input_tokens,
                    &self.health,
                );
                if req.policy.spend == SpendPolicy::FreeOnly && cand.cost_class != CostClass::Free {
                    continue;
                }
                out.push(cand);
            }
        }

        for ep in &self.endpoints {
            if !ep.allowed_by(req.policy.locality) {
                continue;
            }
            if self.health.is_endpoint_open(&ep.id) {
                continue;
            }
            let models = if ep.dynamic_models {
                let res = if let Some(override_secrets) =
                    req.secrets_ref().filter(|_| ep.key_service.is_some())
                {
                    self.discover_endpoint_with_secrets(ep, override_secrets)
                        .await
                } else {
                    self.discover_endpoint(ep).await
                };
                match res {
                    Ok(m) => m,
                    Err(_) => continue,
                }
            } else {
                ep.static_models.clone()
            };
            for model in models {
                if !matches_target(&req.target, &ep.id, &model.id) {
                    continue;
                }
                if !eligible(&ep.id, &model, &req.job, input_tokens, &self.health) {
                    continue;
                }
                let cand = make_candidate(
                    CandidateKind::HttpEndpoint,
                    ep.id.clone(),
                    ep.free,
                    ep.locality(),
                    model,
                    &req.job,
                    input_tokens,
                    &self.health,
                );
                if req.policy.spend == SpendPolicy::FreeOnly && cand.cost_class != CostClass::Free {
                    continue;
                }
                out.push(cand);
            }
        }

        out
    }

    /// True when a limit holds for this request, so that only known prices will do.
    fn keeps_a_budget(&self, req: &InferenceRequest) -> bool {
        matches!(req.policy.spend, SpendPolicy::Budgeted { .. }) || self.budget().is_some()
    }

    /// True when the caller lets a model answer whose price cannot be known beforehand.
    fn may_pay_any_price(&self, req: &InferenceRequest) -> bool {
        let allowed = match req.policy.spend {
            SpendPolicy::FreeOnly | SpendPolicy::Budgeted { .. } => false,
            SpendPolicy::FreePreferredWithConsent => req.consent_granted,
            SpendPolicy::Unrestricted => true,
        };
        allowed && !self.keeps_a_budget(req)
    }

    fn enforce_paid_policy(
        &self,
        candidate: &Candidate,
        req: &InferenceRequest,
    ) -> Result<(), Error> {
        match req.policy.spend {
            SpendPolicy::FreeOnly => {
                return Err(Error::NoFreeEndpoint);
            }
            SpendPolicy::FreePreferredWithConsent if !req.consent_granted => {
                return Err(Error::ConsentRequired(build_quote(
                    candidate,
                    "no free endpoint is currently available",
                )));
            }
            SpendPolicy::Budgeted { limit_microdollars } => {
                // The limit of the request holds beside the budget of the engine.
                let remaining_budget = self.budget().map_or(limit_microdollars, |b| {
                    b.remaining().min(limit_microdollars)
                });
                if candidate.estimate.cost_microdollars > remaining_budget {
                    return Err(Error::BudgetExceeded {
                        estimated_microdollars: candidate.estimate.cost_microdollars,
                        remaining_microdollars: remaining_budget,
                    });
                }
            }
            _ => {}
        }
        if let Some(budget) = self.budget() {
            if !budget.can_afford(candidate.estimate.cost_microdollars) {
                return Err(Error::BudgetExceeded {
                    estimated_microdollars: candidate.estimate.cost_microdollars,
                    remaining_microdollars: budget.remaining(),
                });
            }
        }
        Ok(())
    }

    /// An answer that broke off was still written, and paid for. It is not asked for again
    /// elsewhere: the caller may already hold a part of it. A call that was cancelled before
    /// its first word counts as not made.
    fn stopped(&self, err: Error, candidate: &Candidate, heard: Option<String>) -> Error {
        let unheard_cancel = matches!(err, Error::Cancelled) && heard.is_none();
        if candidate.cost_class != CostClass::Free
            && price_known(&candidate.model)
            && !unheard_cancel
        {
            let written = estimate_tokens(&heard.unwrap_or_default());
            let estimated = compute_microdollars(
                &candidate.model,
                candidate.estimate.input_tokens,
                candidate.estimate.output_tokens.max(written),
            );
            // The service may have counted more by then, but its count may also be behind.
            let counted = match &err {
                Error::Stopped { usage, .. } => {
                    let cache_is_apart = self
                        .endpoints
                        .iter()
                        .any(|ep| ep.id == candidate.endpoint_id && ep.api == Api::Anthropic);
                    usage_microdollars(&candidate.model, usage, cache_is_apart)
                }
                _ => 0,
            };
            self.record_spend(estimated.max(counted));
        }
        err
    }

    fn record_spend(&self, microdollars: u64) {
        if let Some(budget) = self.budget.lock().expect("budget lock").as_mut() {
            budget.record(microdollars);
        }
    }
}

/// After a part of an answer has reached the caller, another model must not begin a new one
/// behind it. Any failure from then on ends the request.
fn no_second_answer<T>(
    result: Result<T, Error>,
    heard: &Option<String>,
    endpoint_id: &str,
) -> Result<T, Error> {
    match result {
        Err(e) if heard.is_some() && !matches!(e, Error::Stopped { .. } | Error::Cancelled) => {
            Err(Error::Stopped {
                endpoint: endpoint_id.to_string(),
                reason: "unfinished".into(),
                message: e.to_string(),
                usage: Usage::default(),
            })
        }
        other => other,
    }
}

fn locality_allows(policy: LocalityPolicy, actual: LocalityPolicy) -> bool {
    match policy {
        LocalityPolicy::Any => true,
        LocalityPolicy::PrivateNetwork => {
            matches!(
                actual,
                LocalityPolicy::LocalMachineOnly | LocalityPolicy::PrivateNetwork
            )
        }
        LocalityPolicy::LocalMachineOnly => actual == LocalityPolicy::LocalMachineOnly,
    }
}

/// Builder for `Engine`.
pub struct EngineBuilder {
    secrets: Arc<dyn AsyncSecretStore>,
    endpoints: Vec<EndpointConfig>,
    custom_backends: Vec<Arc<dyn CustomBackend>>,
    discovery_ttl: Duration,
    breaker_ttl: Duration,
    cap_ttl: Duration,
    request_timeout: Duration,
    default_max_concurrency: Option<usize>,
    slot_wait_timeout: Duration,
    exact_base_urls: bool,
    budget: Option<Budget>,
}

impl Default for EngineBuilder {
    fn default() -> Self {
        Self {
            secrets: SyncSecretStore::arc(Arc::new(MemorySecretStore::new())),
            endpoints: Vec::new(),
            custom_backends: Vec::new(),
            discovery_ttl: Duration::from_secs(30),
            breaker_ttl: Duration::from_secs(60),
            cap_ttl: Duration::from_secs(15 * 60),
            request_timeout: Duration::from_secs(120),
            default_max_concurrency: None,
            slot_wait_timeout: Duration::from_secs(30),
            exact_base_urls: false,
            budget: None,
        }
    }
}

impl EngineBuilder {
    pub fn secrets(mut self, secrets: Arc<dyn SecretStore>) -> Self {
        self.secrets = SyncSecretStore::arc(secrets);
        self
    }

    pub fn async_secrets(mut self, secrets: Arc<dyn AsyncSecretStore>) -> Self {
        self.secrets = secrets;
        self
    }

    pub fn endpoint(mut self, endpoint: EndpointConfig) -> Self {
        self.endpoints.push(endpoint);
        self
    }

    pub fn custom_backend(mut self, backend: Arc<dyn CustomBackend>) -> Self {
        self.custom_backends.push(backend);
        self
    }

    pub fn discovery_ttl(mut self, ttl: Duration) -> Self {
        self.discovery_ttl = ttl;
        self
    }

    pub fn breaker_ttl(mut self, ttl: Duration) -> Self {
        self.breaker_ttl = ttl;
        self
    }

    pub fn cap_ttl(mut self, ttl: Duration) -> Self {
        self.cap_ttl = ttl;
        self
    }

    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.request_timeout = timeout;
        self
    }

    pub fn default_max_concurrency(mut self, limit: usize) -> Self {
        self.default_max_concurrency = Some(limit.max(1));
        self
    }

    pub fn slot_wait_timeout(mut self, timeout: Duration) -> Self {
        self.slot_wait_timeout = timeout;
        self
    }

    /// Uses the base URL of every endpoint as it was given. Off by default: then `/v1` is added
    /// where it is missing. For servers that answer at another path (`/v4`), or at none.
    pub fn exact_base_urls(mut self, exact: bool) -> Self {
        self.exact_base_urls = exact;
        self
    }

    pub fn budget(mut self, budget: Budget) -> Self {
        self.budget = Some(budget);
        self
    }

    pub fn build(self) -> Engine {
        let concurrency = ConcurrencyController::new(self.default_max_concurrency);
        for ep in &self.endpoints {
            if let Some(limit) = ep.max_concurrency {
                concurrency.set_configured(&ep.id, Some(limit));
            }
        }
        for backend in &self.custom_backends {
            if let Some(limit) = backend.max_concurrency() {
                concurrency.set_configured(backend.id(), Some(limit));
            }
        }
        Engine {
            http: build_http_client(self.request_timeout),
            direct_http: build_direct_http_client(self.request_timeout),
            secrets: self.secrets,
            endpoints: self.endpoints,
            custom_backends: self.custom_backends,
            discovery: DiscoveryCache::new(self.discovery_ttl),
            health: Health::new(self.breaker_ttl, self.cap_ttl),
            concurrency,
            slot_wait_timeout: self.slot_wait_timeout,
            exact_base_urls: self.exact_base_urls,
            budget: Mutex::new(self.budget),
        }
    }
}
