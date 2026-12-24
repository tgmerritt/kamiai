//! The providers that come with the crate, and definitions in JSON.

use kamiai::{Api, Registry, Tier};
use serde_json::json;

#[test]
fn every_built_in_provider_is_there() {
    let registry = Registry::built_in();
    let found: Vec<(&str, Api)> = registry.iter().map(|p| (p.id.as_str(), p.api)).collect();
    assert_eq!(
        found,
        [
            ("anthropic", Api::Anthropic),
            ("google", Api::Google),
            ("local", Api::OpenAiChat),
            ("openai", Api::OpenAiResponses),
        ]
    );
}

#[test]
fn a_paid_provider_has_a_priced_model_for_every_tier() {
    for p in Registry::built_in().iter().filter(|p| !p.free) {
        let tiers: Vec<Option<Tier>> = p.models.iter().map(|m| m.tier).collect();
        assert_eq!(
            tiers,
            [Some(Tier::Cheap), Some(Tier::Standard), Some(Tier::Strong)],
            "{}",
            p.id
        );
        for m in &p.models {
            let (input, output) = (
                m.input_per_mtok.expect("price"),
                m.output_per_mtok.expect("price"),
            );
            assert!(0.0 < input && input < output, "{}", m.id);
            assert!(m.cache_read_per_mtok.expect("price") < input, "{}", m.id);
        }
    }
}

#[test]
fn a_definition_names_its_api_in_either_spelling() {
    for (name, api, written) in [
        ("openai_chat", Api::OpenAiChat, "openai_chat"),
        ("open_ai_chat", Api::OpenAiChat, "openai_chat"),
        ("openai_responses", Api::OpenAiResponses, "openai_responses"),
        (
            "open_ai_responses",
            Api::OpenAiResponses,
            "openai_responses",
        ),
        ("anthropic", Api::Anthropic, "anthropic"),
        ("google", Api::Google, "google"),
    ] {
        let raw = json!({ "id": "mine", "name": "Mine", "api": name, "base_url": "http://127.0.0.1:8000/v1" });
        let mut registry = Registry::empty();
        let spec = registry.load_json(&raw.to_string()).expect(name);
        assert_eq!((spec.api, registry.get("mine")), (api, Some(&spec)));
        assert_eq!(serde_json::to_value(api).expect("JSON"), written);
    }
}
