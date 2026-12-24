use serde::{Deserialize, Serialize};
use std::fmt;

use crate::cost::Estimate;

/// Relative capability tier requested for a job.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    Cheap,
    Standard,
    Strong,
}

/// Reasoning effort hint normalized per model family before sending.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Effort {
    Off,
    Low,
    Medium,
    High,
    Max,
}

/// Domain-agnostic description of what an inference call requires.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct JobSpec {
    pub tier: Tier,
    #[serde(default)]
    pub effort: Option<Effort>,
    #[serde(default)]
    pub min_context_tokens: u64,
    #[serde(default = "default_output_ratio")]
    pub output_ratio: f64,
    #[serde(default)]
    pub requires_structured_output: bool,
    #[serde(default)]
    pub requires_vision: bool,
    #[serde(default)]
    pub background: bool,
}

fn default_output_ratio() -> f64 {
    0.25
}

impl Default for JobSpec {
    fn default() -> Self {
        Self {
            tier: Tier::Standard,
            effort: None,
            min_context_tokens: 0,
            output_ratio: default_output_ratio(),
            requires_structured_output: false,
            requires_vision: false,
            background: false,
        }
    }
}

/// Rules governing free vs. paid endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SpendPolicy {
    /// Never call a paid or unknown-price endpoint.
    FreeOnly,
    /// Prefer free endpoints; if none can serve, return `ConsentRequired` before spending.
    #[default]
    FreePreferredWithConsent,
    /// Allow paid endpoints automatically while the pre-call estimate fits this remaining budget.
    Budgeted { limit_microdollars: u64 },
    /// Rank purely by fit, cost, and speed.
    Unrestricted,
}

/// Rules governing where prompt data may leave the machine.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalityPolicy {
    /// Loopback / on-device only.
    LocalMachineOnly,
    /// Loopback, RFC1918 LAN, link-local, Tailscale CGNAT, `.local`, `.ts.net`.
    PrivateNetwork,
    /// Both local and remote cloud endpoints allowed.
    #[default]
    Any,
}

/// Combined policy attached to an inference request.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct Policy {
    #[serde(default)]
    pub spend: SpendPolicy,
    #[serde(default)]
    pub locality: LocalityPolicy,
}

/// Routing mode for a single request.
#[derive(Debug, Clone, PartialEq, Eq, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Target {
    /// Automatically rank healthy endpoints matching `JobSpec` and `Policy`.
    #[default]
    Auto,
    /// Restrict routing to endpoints with the given provider/endpoint id.
    Provider(String),
    /// Pin both endpoint id and model id (still enforces policy and health tracking).
    Pinned { endpoint: String, model: String },
}

/// Quote returned in `Error::ConsentRequired` when a paid fallback is the next option.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct FallbackQuote {
    pub endpoint_id: String,
    pub model_id: String,
    pub estimate: Estimate,
    pub reason: String,
}

impl fmt::Display for FallbackQuote {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}/{} ({})",
            self.endpoint_id,
            self.model_id,
            self.estimate.words()
        )
    }
}
