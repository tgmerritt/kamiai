use crate::client::InferenceRequest;
use crate::cost::{estimate_job, estimate_tokens, Estimate, PICTURE_TOKENS};
use crate::health::Health;
use crate::policy::{FallbackQuote, JobSpec, LocalityPolicy, Policy, SpendPolicy, Target, Tier};
use crate::provider::{CostClass, ModelInfo};

#[derive(Debug, Clone)]
pub enum CandidateKind {
    HttpEndpoint,
    CustomBackend,
}

#[derive(Debug, Clone)]
pub struct Candidate {
    pub kind: CandidateKind,
    pub endpoint_id: String,
    pub endpoint_free: bool,
    pub locality: LocalityPolicy,
    pub model: ModelInfo,
    pub cost_class: CostClass,
    pub estimate: Estimate,
    pub speed_tps: Option<f64>,
    pub reason: String,
}

pub fn estimate_request_input_tokens(req: &InferenceRequest) -> u64 {
    let mut total = estimate_tokens(&req.system);
    for m in &req.messages {
        total += estimate_tokens(&m.text);
        total += m.pictures.len() as u64 * PICTURE_TOKENS;
    }
    total
}

/// Checks if a model satisfies `job` and is not blocked by health breakers or learned size caps.
pub fn eligible(
    endpoint_id: &str,
    model: &ModelInfo,
    job: &JobSpec,
    input_tokens: u64,
    health: &Health,
) -> bool {
    if health.is_model_open(endpoint_id, &model.id) {
        return false;
    }
    let need =
        input_tokens.saturating_add(((input_tokens as f64) * job.output_ratio).ceil() as u64);
    if let Some(cap) = health.learned_cap(endpoint_id, &model.id) {
        if input_tokens >= cap {
            return false;
        }
    }
    if let Some(ctx) = model.context {
        if ctx < job.min_context_tokens || need > ctx {
            return false;
        }
    }
    if job.requires_vision && model.vision == Some(false) {
        return false;
    }
    if job.requires_structured_output && model.structured_output == Some(false) {
        return false;
    }
    true
}

/// Scores and orders candidate `(endpoint, model)` pairs.
/// Lower score tuple wins.
pub fn rank_candidates(
    mut candidates: Vec<Candidate>,
    job: &JobSpec,
    policy: &Policy,
) -> Vec<Candidate> {
    candidates.sort_by(|a, b| {
        let a_free = a.cost_class == CostClass::Free;
        let b_free = b.cost_class == CostClass::Free;

        let a_free_rank = match policy.spend {
            SpendPolicy::FreeOnly | SpendPolicy::FreePreferredWithConsent => !a_free,
            _ if job.background => !a_free,
            _ => false,
        };
        let b_free_rank = match policy.spend {
            SpendPolicy::FreeOnly | SpendPolicy::FreePreferredWithConsent => !b_free,
            _ if job.background => !b_free,
            _ => false,
        };

        let a_tier_dist = tier_distance(a.model.tier, job.tier);
        let b_tier_dist = tier_distance(b.model.tier, job.tier);

        let a_local_rank = a.locality != LocalityPolicy::LocalMachineOnly;
        let b_local_rank = b.locality != LocalityPolicy::LocalMachineOnly;

        let a_price = if a_free {
            0
        } else if a.estimate.price_known {
            a.estimate.cost_microdollars
        } else {
            u64::MAX
        };
        let b_price = if b_free {
            0
        } else if b.estimate.price_known {
            b.estimate.cost_microdollars
        } else {
            u64::MAX
        };

        let a_speed = a.speed_tps.unwrap_or(0.0);
        let b_speed = b.speed_tps.unwrap_or(0.0);

        (a_free_rank, a_local_rank, a_tier_dist, a_price)
            .cmp(&(b_free_rank, b_local_rank, b_tier_dist, b_price))
            .then_with(|| {
                b_speed
                    .partial_cmp(&a_speed)
                    .unwrap_or(std::cmp::Ordering::Equal)
            })
            .then_with(|| a.endpoint_id.cmp(&b.endpoint_id))
            .then_with(|| a.model.id.cmp(&b.model.id))
    });
    candidates
}

fn tier_distance(actual: Option<Tier>, wanted: Tier) -> u8 {
    match actual {
        Some(t) => (t as i8 - wanted as i8).unsigned_abs(),
        None => 1,
    }
}

#[allow(clippy::too_many_arguments)]
pub fn make_candidate(
    kind: CandidateKind,
    endpoint_id: String,
    endpoint_free: bool,
    locality: LocalityPolicy,
    model: ModelInfo,
    job: &JobSpec,
    input_tokens: u64,
    health: &Health,
) -> Candidate {
    let cost_class = model.cost_class(endpoint_free);
    let est = estimate_job(job, &model, cost_class == CostClass::Free, input_tokens);
    let speed_tps = health.speed_tps(&endpoint_id, &model.id);
    let reason = format!(
        "selected {}/{} (cost={:?}, locality={:?})",
        endpoint_id, model.id, cost_class, locality
    );
    Candidate {
        kind,
        endpoint_id,
        endpoint_free,
        locality,
        model,
        cost_class,
        estimate: est,
        speed_tps,
        reason,
    }
}

pub fn matches_target(target: &Target, endpoint_id: &str, model_id: &str) -> bool {
    match target {
        Target::Auto => true,
        Target::Provider(id) => endpoint_id == id,
        Target::Pinned { endpoint, model } => endpoint_id == endpoint && model_id == model,
    }
}

pub fn build_quote(candidate: &Candidate, reason: &str) -> FallbackQuote {
    FallbackQuote {
        endpoint_id: candidate.endpoint_id.clone(),
        model_id: candidate.model.id.clone(),
        estimate: candidate.estimate.clone(),
        reason: reason.to_string(),
    }
}
