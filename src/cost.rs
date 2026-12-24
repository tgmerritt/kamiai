use serde::{Deserialize, Serialize};

use crate::client::{Attempt, Usage};
use crate::policy::JobSpec;
use crate::provider::ModelInfo;

/// Conservative token estimate for one attached image.
pub const PICTURE_TOKENS: u64 = 1600;

/// CJK-aware rough token estimator (4 Latin chars/token, 1 wide char/token).
pub fn estimate_tokens(text: &str) -> u64 {
    let mut latin = 0u64;
    let mut wide = 0u64;
    for c in text.chars() {
        if (c as u32) >= 0x2E80 {
            wide += 1;
        } else {
            latin += 1;
        }
    }
    latin.div_ceil(4) + wide
}

/// Pre-call or post-call cost estimate in microdollars.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Estimate {
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cost_microdollars: u64,
    /// False when model pricing is unknown; `cost_microdollars == 0` then means unknown, not free.
    pub price_known: bool,
}

impl Estimate {
    pub fn zero_free() -> Self {
        Self {
            input_tokens: 0,
            output_tokens: 0,
            cost_microdollars: 0,
            price_known: true,
        }
    }

    pub fn words(&self) -> String {
        if !self.price_known {
            return "price unknown".into();
        }
        format_microdollars(self.cost_microdollars)
    }
}

pub fn format_microdollars(micro: u64) -> String {
    if micro == 0 {
        return "free".into();
    }
    if micro < 10_000 {
        return "under a cent".into();
    }
    let dollars = micro as f64 / 1_000_000.0;
    if dollars < 10.0 {
        format!("about ${dollars:.2}")
    } else {
        format!("about ${dollars:.0}")
    }
}

pub fn price_known(model: &ModelInfo) -> bool {
    model.input_per_mtok.is_some() && model.output_per_mtok.is_some()
}

pub fn compute_microdollars(model: &ModelInfo, input_tokens: u64, output_tokens: u64) -> u64 {
    let raw = input_tokens as f64 * model.input_per_mtok.unwrap_or(0.0)
        + output_tokens as f64 * model.output_per_mtok.unwrap_or(0.0);
    raw.round().max(0.0) as u64
}

/// Cost of an answer from the tokens the service counted. `cache_is_apart` is true where cached
/// input is counted beside `input_tokens` (Anthropic) and false where it is a part of it.
pub fn usage_microdollars(model: &ModelInfo, usage: &Usage, cache_is_apart: bool) -> u64 {
    let input_price = model.input_per_mtok.unwrap_or(0.0);
    let cached = usage.cache_read_tokens;
    let fresh = if cache_is_apart {
        usage.input_tokens
    } else {
        usage.input_tokens.saturating_sub(cached)
    };
    let raw = fresh as f64 * input_price
        + cached as f64 * model.cache_read_per_mtok.unwrap_or(input_price)
        + usage.output_tokens as f64 * model.output_per_mtok.unwrap_or(0.0);
    raw.round().max(0.0) as u64
}

/// What an answer cost: `Some(0)` when free, `None` when the price is unknown. The estimate
/// made before the call only stands in for tokens that the service did not report.
pub(crate) fn answer_cost(
    model: &ModelInfo,
    is_free: bool,
    usage: &Usage,
    cache_is_apart: bool,
    estimate: &Estimate,
) -> Option<u64> {
    if is_free {
        return Some(0);
    }
    if !price_known(model) {
        return None;
    }
    let mut usage = *usage;
    if usage.input_tokens == 0 && usage.cache_read_tokens == 0 {
        if usage.output_tokens == 0 {
            return Some(estimate.cost_microdollars);
        }
        usage.input_tokens = estimate.input_tokens;
    }
    Some(usage_microdollars(model, &usage, cache_is_apart))
}

/// Cost of an answer that more than one model may have worked on, each at its own price, and what
/// to charge to a budget. The service does not bill every attempt that was declined, and does not
/// say which, so all are counted.
///
/// When the price of an attempt is unknown so is the cost. The charge then still counts the tokens
/// of that attempt, at the highest prices among the models known here, and is never less than the
/// estimate.
pub(crate) fn attempts_cost(
    attempts: &[Attempt],
    known: &[&ModelInfo],
    is_free: bool,
    estimate: &Estimate,
) -> (Option<u64>, u64) {
    let known: Vec<&ModelInfo> = known.iter().copied().filter(|m| price_known(m)).collect();
    let dearest = dearest(&known);
    let mut sum = 0;
    let mut all_known = true;
    for a in attempts {
        let own = known
            .iter()
            .copied()
            .find(|m| undated(&m.id) == undated(&a.model));
        all_known &= own.is_some();
        let model = own.unwrap_or(&dearest);
        sum = answer_cost(model, is_free, &a.usage, true, estimate)
            .unwrap_or(0)
            .saturating_add(sum);
    }
    if is_free || all_known {
        (Some(sum), sum)
    } else {
        (None, sum.max(estimate.cost_microdollars))
    }
}

/// A model that costs the most of what any of these costs, for each kind of token.
fn dearest(known: &[&ModelInfo]) -> ModelInfo {
    let most = |price: fn(&ModelInfo) -> Option<f64>| {
        known.iter().filter_map(|m| price(m)).reduce(f64::max)
    };
    ModelInfo {
        input_per_mtok: most(|m| m.input_per_mtok),
        output_per_mtok: most(|m| m.output_per_mtok),
        // Cached input costs as much as other input where no price of its own is given.
        cache_read_per_mtok: most(|m| m.cache_read_per_mtok.or(m.input_per_mtok)),
        ..ModelInfo::unknown("")
    }
}

/// A model ID without the date of its release: a service may answer a short name with the full one.
fn undated(id: &str) -> &str {
    match id.rsplit_once('-') {
        Some((name, date)) if date.len() == 8 && date.bytes().all(|b| b.is_ascii_digit()) => name,
        _ => id,
    }
}

pub fn estimate_job(
    job: &JobSpec,
    model: &ModelInfo,
    endpoint_is_free: bool,
    input_tokens: u64,
) -> Estimate {
    let output_tokens = ((input_tokens as f64) * job.output_ratio).ceil() as u64 + 64;
    if endpoint_is_free {
        return Estimate {
            input_tokens,
            output_tokens,
            cost_microdollars: 0,
            price_known: true,
        };
    }
    Estimate {
        input_tokens,
        output_tokens,
        cost_microdollars: compute_microdollars(model, input_tokens, output_tokens),
        price_known: price_known(model),
    }
}

/// Thread-safe or value-based spending cap in microdollars.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct Budget {
    pub limit_microdollars: u64,
    pub spent_microdollars: u64,
}

impl Budget {
    pub fn new(limit_microdollars: u64) -> Self {
        Self {
            limit_microdollars,
            spent_microdollars: 0,
        }
    }

    pub fn remaining(&self) -> u64 {
        self.limit_microdollars
            .saturating_sub(self.spent_microdollars)
    }

    pub fn can_afford(&self, microdollars: u64) -> bool {
        microdollars <= self.remaining()
    }

    pub fn record(&mut self, microdollars: u64) {
        self.spent_microdollars = self.spent_microdollars.saturating_add(microdollars);
    }
}
