use event_engine::classifier::fallback::FallbackClassifier;
use event_engine::classifier::ollaya::OllayaClient;
use event_engine::classifier::Classifier;
use event_engine::config::ClassifierConfig;
use event_engine::event::{ActionIntent, RawEvent, Tier};
use serde_json::json;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[test]
fn test_fallback_classifier_heuristics() {
    let fallback = FallbackClassifier::new(Tier::Tier1Local);

    // 1. General simple text
    let raw_simple = RawEvent::new("cli", "Hello, can you help me write an email?");
    let res_simple = fallback.classify(&raw_simple);
    assert_eq!(res_simple.tier, Tier::Tier1Local);
    assert_eq!(res_simple.intent, ActionIntent::General);
    assert!(!res_simple.requires_browser);

    // 2. Web scrape static
    let raw_scrape = RawEvent::new(
        "http",
        "Please scrape https://example.com/blog and get the title",
    );
    let res_scrape = fallback.classify(&raw_scrape);
    assert_eq!(res_scrape.tier, Tier::Tier2Fast);
    assert_eq!(res_scrape.intent, ActionIntent::WebScrape);
    assert!(!res_scrape.requires_browser);

    // 3. Web scrape with dynamic javascript / browser
    let raw_dynamic = RawEvent::new(
        "http",
        "Render the SPA page https://app.example.com using headless browser and wait for selector",
    );
    let res_dynamic = fallback.classify(&raw_dynamic);
    assert_eq!(res_dynamic.tier, Tier::Tier3Heavy);
    assert_eq!(res_dynamic.intent, ActionIntent::WebScrape);
    assert!(res_dynamic.requires_browser);

    // 4. Document / heavy
    let raw_doc = RawEvent::new(
        "file",
        "Extract tables from the annual financial statement 10-K report",
    );
    let res_doc = fallback.classify(&raw_doc);
    assert_eq!(res_doc.tier, Tier::Tier3Heavy);
    assert_eq!(res_doc.intent, ActionIntent::Document);

    // 5. Code
    let raw_code = RawEvent::new(
        "git",
        "```rust\nfn main() { println!(\"hello\"); }\n``` refactor this",
    );
    let res_code = fallback.classify(&raw_code);
    assert_eq!(res_code.tier, Tier::Tier1Local);
    assert_eq!(res_code.intent, ActionIntent::Code);

    // 6. Explicit metadata override
    let raw_override = RawEvent::new("test", "simple prompt").with_metadata(json!({
        "tier": "tier3_heavy",
        "intent": "document",
        "requires_browser": false
    }));
    let res_override = fallback.classify(&raw_override);
    assert_eq!(res_override.tier, Tier::Tier3Heavy);
    assert_eq!(res_override.intent, ActionIntent::Document);
}

#[tokio::test]
async fn test_ollaya_client_with_mock_server() {
    let mock_server = MockServer::start().await;

    let mock_response = json!({
        "model": "laya:en",
        "answers": {
            "tier": {
                "type": "choice",
                "choice": "tier2_fast",
                "confidence": 0.89,
                "probabilities": {
                    "tier1_local": 0.08,
                    "tier2_fast": 0.89,
                    "tier3_heavy": 0.03
                }
            },
            "intent": {
                "type": "choice",
                "choice": "web_scrape",
                "confidence": 0.94
            },
            "requires_browser": {
                "type": "noul",
                "noul": 0.82
            }
        }
    });

    Mock::given(method("POST"))
        .and(path("/api/decide"))
        .respond_with(ResponseTemplate::new(200).set_body_json(mock_response))
        .mount(&mock_server)
        .await;

    let config = ClassifierConfig {
        ollaya_url: mock_server.uri(),
        ..Default::default()
    };

    let client = OllayaClient::new(&config);
    let raw_event = RawEvent::new("test", "Fetch dynamic web page");

    let decision = client
        .decide(&raw_event)
        .await
        .expect("Ollaya decision failed");
    assert_eq!(decision.tier, Tier::Tier2Fast);
    assert_eq!(decision.intent, ActionIntent::WebScrape);
    assert_eq!(decision.confidence, 0.89);
    assert!(decision.requires_browser);
}

#[tokio::test]
async fn test_classifier_fallback_on_ollaya_offline() {
    let config = ClassifierConfig {
        ollaya_url: "http://127.0.0.1:54321".to_string(), // non-existent server
        model: "laya:en".to_string(),
        fallback_tier: Tier::Tier1Local,
        timeout_ms: 200,
    };

    let classifier = Classifier::new(&config);
    let raw_event = RawEvent::new("test", "https://example.com scrape article");

    let classified = classifier.classify(&raw_event).await;
    // Should gracefully fall back to heuristic
    assert_eq!(classified.tier, Tier::Tier2Fast);
    assert_eq!(classified.intent, ActionIntent::WebScrape);
    assert_eq!(
        classified.reasoning,
        Some("heuristic_web_scrape_detected".to_string())
    );
}
