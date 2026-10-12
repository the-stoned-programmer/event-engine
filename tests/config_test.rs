use event_engine::config::{EngineConfig, HotReloadConfig};
use event_engine::event::{ActionIntent, RawEvent, TaskStatus, Tier};
use std::io::Write;
use tempfile::NamedTempFile;

#[test]
fn test_tier_transitions_and_parsing() {
    assert_eq!(Tier::Tier1Local.next_tier(), Some(Tier::Tier2Fast));
    assert_eq!(Tier::Tier2Fast.next_tier(), Some(Tier::Tier3Heavy));
    assert_eq!(Tier::Tier3Heavy.next_tier(), None);

    assert_eq!("tier1_local".parse::<Tier>().unwrap(), Tier::Tier1Local);
    assert_eq!("tier2_fast".parse::<Tier>().unwrap(), Tier::Tier2Fast);
    assert_eq!("tier3_heavy".parse::<Tier>().unwrap(), Tier::Tier3Heavy);
    assert_eq!("local".parse::<Tier>().unwrap(), Tier::Tier1Local);
    assert_eq!("fast".parse::<Tier>().unwrap(), Tier::Tier2Fast);
    assert_eq!("heavy".parse::<Tier>().unwrap(), Tier::Tier3Heavy);
    assert!("unknown_tier".parse::<Tier>().is_err());
}

#[test]
fn test_action_intent_and_status_parsing() {
    assert_eq!(
        "web_scrape".parse::<ActionIntent>().unwrap(),
        ActionIntent::WebScrape
    );
    assert_eq!(
        "document".parse::<ActionIntent>().unwrap(),
        ActionIntent::Document
    );
    assert_eq!("code".parse::<ActionIntent>().unwrap(), ActionIntent::Code);
    assert_eq!(
        "anything_else".parse::<ActionIntent>().unwrap(),
        ActionIntent::General
    );

    assert_eq!(
        "pending".parse::<TaskStatus>().unwrap(),
        TaskStatus::Pending
    );
    assert_eq!(
        "processing".parse::<TaskStatus>().unwrap(),
        TaskStatus::Processing
    );
    assert_eq!(
        "completed".parse::<TaskStatus>().unwrap(),
        TaskStatus::Completed
    );
    assert_eq!("failed".parse::<TaskStatus>().unwrap(), TaskStatus::Failed);
    assert_eq!(
        "escalated".parse::<TaskStatus>().unwrap(),
        TaskStatus::Escalated
    );
}

#[test]
fn test_raw_event_builder() {
    let event = RawEvent::new("http_webhook", "{\"message\": \"hello\"}")
        .with_output_path("/tmp/result.json")
        .with_metadata(serde_json::json!({"ip": "127.0.0.1"}));

    assert_eq!(event.source, "http_webhook");
    assert_eq!(event.payload, "{\"message\": \"hello\"}");
    assert_eq!(
        event.target_output_path,
        Some("/tmp/result.json".to_string())
    );
    assert!(event.metadata.is_some());
}

#[test]
fn test_default_config_and_serialization() {
    let config = EngineConfig::default();
    assert_eq!(config.classifier.ollaya_url, "http://localhost:11435");
    assert_eq!(config.tiers.tier1_local.model, "qwen2.5-coder:latest");
    assert_eq!(config.tiers.tier2_fast.model, "gemini-3.8-flash");
    assert_eq!(config.tiers.tier3_heavy.model, "gemini-3.1-pro-preview");

    let toml_str = config.to_toml().expect("failed to serialize default toml");
    assert!(toml_str.contains("qwen2.5-coder:latest"));
    assert!(toml_str.contains("gemini-3.8-flash"));

    let parsed: EngineConfig = toml::from_str(&toml_str).expect("failed to parse back toml");
    assert_eq!(
        parsed.tiers.tier1_local.model,
        config.tiers.tier1_local.model
    );
}

#[test]
fn test_hot_reload_config_swap() {
    let mut file = NamedTempFile::new().unwrap();
    let initial_config = EngineConfig::default();
    let initial_toml = initial_config.to_toml().unwrap();
    file.write_all(initial_toml.as_bytes()).unwrap();
    file.flush().unwrap();

    let hot_reload = HotReloadConfig::load_and_watch(file.path()).unwrap();
    assert_eq!(
        hot_reload.get().tiers.tier1_local.model,
        "qwen2.5-coder:latest"
    );

    // Mutate in memory
    let mut updated_config = (*hot_reload.get()).clone();
    updated_config.tiers.tier1_local.model = "qwen3.5:latest".to_string();
    hot_reload.update(updated_config);

    // Verify atomic hot-swap
    assert_eq!(hot_reload.get().tiers.tier1_local.model, "qwen3.5:latest");

    // Write new content to file and reload explicitly
    let file_updated_toml = hot_reload.get().to_toml().unwrap();
    std::fs::write(file.path(), file_updated_toml).unwrap();
    hot_reload.reload_from_file(file.path()).unwrap();
    assert_eq!(hot_reload.get().tiers.tier1_local.model, "qwen3.5:latest");
}
