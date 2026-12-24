//! Provider-agnostic LLM inference router with live model discovery,
//! free-vs-paid spend policy enforcement, adaptive health breakers, and
//! model-family quirk normalization.

/// Compiles the examples in the README as a part of the tests.
#[cfg(all(doctest, feature = "blocking"))]
#[doc = include_str!("../README.md")]
pub struct ReadmeExamples;

#[cfg(feature = "apple-foundation-models")]
pub mod apple_fm;
#[cfg(feature = "blocking")]
pub mod blocking;
pub mod client;
pub mod concurrency;
pub mod cost;
pub mod discovery;
pub mod engine;
pub mod error;
pub mod health;
pub mod policy;
pub mod provider;
pub mod quirks;
pub mod router;
pub mod secret;
pub mod stores;
pub mod ui;

#[cfg(feature = "apple-foundation-models")]
pub use apple_fm::{
    AppleAvailability, AppleFoundationModelsBackend, APPLE_FM_ENDPOINT_ID, APPLE_FM_MODEL_ID,
};
#[cfg(feature = "blocking")]
pub use blocking::BlockingEngine;
pub use client::{
    CustomBackend, InferenceRequest, InferenceResponse, Message, Picture, Role, StopHandle,
    StreamChunk, Usage, DEFAULT_MAX_TOKENS,
};
pub use concurrency::{ConcurrencyController, ConcurrencyPermit, ConcurrencySnapshot};
pub use cost::{estimate_tokens, Budget, Estimate};
pub use discovery::{
    probe_local_ports, probe_local_ports_detailed, EndpointConfig, DEFAULT_LOCAL_PORTS,
};
pub use engine::{Engine, EngineBuilder};
pub use error::{Error, NetworkKind};
pub use health::{Health, HealthReport};
pub use policy::{
    Effort, FallbackQuote, JobSpec, LocalityPolicy, Policy, SpendPolicy, Target, Tier,
};
pub use provider::{Api, CostClass, ModelInfo, ProviderSpec, Registry};
pub use quirks::{extract_json, quirks_for_model, strip_think_tags, ModelQuirks, ThinkingStyle};
pub use secret::{
    allows_key_over_url, canonical_loopback_keys, is_loopback_url, is_private_or_local,
    normalize_server_url, AsyncChainedSecretStore, AsyncFnSecretStore, AsyncSecretStore,
    CachedAsyncSecretStore, ChainedSecretStore, EnvSecretStore, FnSecretStore, MemorySecretStore,
    ScopedAsyncSecretStore, ScopedSecretStore, Secret, SecretStore, SyncSecretStore,
};
