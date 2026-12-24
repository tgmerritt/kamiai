use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

use crate::policy::Tier;

/// Wire protocol spoken by a provider or endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Api {
    #[serde(rename = "openai_chat", alias = "open_ai_chat")]
    OpenAiChat,
    #[serde(rename = "openai_responses", alias = "open_ai_responses")]
    OpenAiResponses,
    Anthropic,
    Google,
}

/// Explicit cost classification. Unknown is never treated as free.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CostClass {
    Free,
    Paid,
    Unknown,
}

/// Metadata for one model. Unknown values stay `None` rather than defaulting to zero.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ModelInfo {
    pub id: String,
    #[serde(default)]
    pub name: String,
    /// Unix timestamp in seconds when the model was created, if reported by the service.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub created: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_per_mtok: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_per_mtok: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_read_per_mtok: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_output: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vision: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub structured_output: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<Tier>,
}

impl ModelInfo {
    /// Minimal record when only the model id is known (for example from `/v1/models`).
    pub fn unknown(id: impl Into<String>) -> Self {
        let id = id.into();
        let name = id.rsplit('/').next().unwrap_or(&id).to_string();
        Self {
            id,
            name,
            created: None,
            input_per_mtok: None,
            output_per_mtok: None,
            cache_read_per_mtok: None,
            context: None,
            max_output: None,
            vision: None,
            structured_output: None,
            tier: None,
        }
    }

    /// Strict invariant: `None` means `CostClass::Unknown`, never `Free`.
    pub fn cost_class(&self, endpoint_is_free: bool) -> CostClass {
        if endpoint_is_free {
            return CostClass::Free;
        }
        match (self.input_per_mtok, self.output_per_mtok) {
            (Some(i), Some(o)) if i == 0.0 && o == 0.0 => CostClass::Free,
            (Some(_), Some(_)) => CostClass::Paid,
            _ => CostClass::Unknown,
        }
    }
}

/// Data-driven provider definition loaded from JSON.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProviderSpec {
    pub id: String,
    pub name: String,
    pub api: Api,
    pub base_url: String,
    #[serde(default)]
    pub key_service: Option<String>,
    #[serde(default)]
    pub key_optional: bool,
    #[serde(default)]
    pub free: bool,
    #[serde(default)]
    pub local: bool,
    #[serde(default)]
    pub models: Vec<ModelInfo>,
}

/// Registry of built-in and caller-supplied provider definitions.
#[derive(Debug, Clone, Default)]
pub struct Registry {
    providers: BTreeMap<String, ProviderSpec>,
}

impl Registry {
    pub fn empty() -> Self {
        Self::default()
    }

    /// Loads the embedded default provider specs.
    pub fn built_in() -> Self {
        let mut reg = Self::empty();
        for raw in [
            include_str!("../schemas/providers/openai.json"),
            include_str!("../schemas/providers/anthropic.json"),
            include_str!("../schemas/providers/google.json"),
            include_str!("../schemas/providers/local.json"),
        ] {
            reg.insert(serde_json::from_str(raw).expect("built-in provider"));
        }
        reg
    }

    pub fn load_json(&mut self, json: &str) -> Result<ProviderSpec, serde_json::Error> {
        let spec: ProviderSpec = serde_json::from_str(json)?;
        self.insert(spec.clone());
        Ok(spec)
    }

    pub fn insert(&mut self, spec: ProviderSpec) {
        self.providers.insert(spec.id.clone(), spec);
    }

    pub fn get(&self, id: &str) -> Option<&ProviderSpec> {
        self.providers.get(id)
    }

    pub fn iter(&self) -> impl Iterator<Item = &ProviderSpec> {
        self.providers.values()
    }
}
