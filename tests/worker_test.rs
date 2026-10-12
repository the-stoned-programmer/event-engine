use event_engine::config::{EngineConfig, HotReloadConfig, TierConfig};
use event_engine::event::{ActionIntent, ClassifiedEvent, RawEvent, TaskStatus, Tier};
use event_engine::queue::PersistentQueue;
use event_engine::workers::client::{ChatMessage, LlmClient};
use event_engine::workers::Worker;
use serde_json::json;
use std::sync::Arc;
use tempfile::NamedTempFile;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_unified_llm_client_mock_completion() {
    let mock_server = MockServer::start().await;

    let mock_response = json!({
        "id": "chatcmpl-123",
        "model": "qwen2.5-coder:latest",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "fn add(a: i32, b: i32) -> i32 { a + b }"
                },
                "finish_reason": "stop"
            }
        ]
    });

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .and(header("authorization", "Bearer test-key"))
        .respond_with(ResponseTemplate::new(200).set_body_json(mock_response))
        .mount(&mock_server)
        .await;

    let tier_config = TierConfig {
        provider_url: mock_server.uri(),
        model: "qwen2.5-coder:latest".to_string(),
        api_key: Some("test-key".to_string()),
        api_key_env: None,
        concurrency: 2,
        can_escalate: true,
        timeout_secs: 10,
    };

    let client = LlmClient::new();
    let messages = vec![ChatMessage::user("Write an add function in Rust")];

    let result = client
        .chat_completion(&tier_config, messages)
        .await
        .expect("LLM call failed");

    assert_eq!(result, "fn add(a: i32, b: i32) -> i32 { a + b }");
}

#[tokio::test]
async fn test_worker_task_execution_and_file_output() {
    let mock_server = MockServer::start().await;

    let mock_response = json!({
        "model": "qwen2.5-coder:latest",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "Generated output from worker"
                }
            }
        ]
    });

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(mock_response))
        .mount(&mock_server)
        .await;

    let temp_out = NamedTempFile::new().unwrap();
    let target_path = temp_out.path().to_str().unwrap().to_string();

    let mut config = EngineConfig::default();
    config.tiers.tier1_local.provider_url = mock_server.uri();

    let hot_config = Arc::new(HotReloadConfig::new(config));
    let queue = PersistentQueue::open_in_memory().unwrap();

    let event = ClassifiedEvent {
        id: "task-exec-1".to_string(),
        raw_event: RawEvent::new("http", "Summarize text").with_output_path(&target_path),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.95,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event).unwrap();

    let worker = Worker::new("worker-1", Tier::Tier1Local, queue.clone(), hot_config);
    let had_task = worker.process_next_task().await;
    assert!(had_task);

    // Verify file content written
    let file_content = std::fs::read_to_string(&target_path).unwrap();
    assert_eq!(file_content, "Generated output from worker");

    // Verify task marked completed in SQLite
    let record = queue.get_task("task-exec-1").unwrap().unwrap();
    assert_eq!(record.status, TaskStatus::Completed);
    assert_eq!(record.model_used, Some("qwen2.5-coder:latest".to_string()));
}

#[tokio::test]
async fn test_worker_model_hot_swap() {
    let mock_server = MockServer::start().await;

    let mock_resp1 = json!({
        "model": "qwen2.5-coder:latest",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "Resp 1"}}]
    });
    let mock_resp2 = json!({
        "model": "gpt-4o-mini",
        "choices": [{"index": 0, "message": {"role": "assistant", "content": "Resp 2"}}]
    });

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(mock_resp1))
        .up_to_n_times(1)
        .mount(&mock_server)
        .await;

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(mock_resp2))
        .mount(&mock_server)
        .await;

    let mut config = EngineConfig::default();
    config.tiers.tier1_local.provider_url = mock_server.uri();
    config.tiers.tier1_local.model = "qwen2.5-coder:latest".to_string();

    let hot_config = Arc::new(HotReloadConfig::new(config));
    let queue = PersistentQueue::open_in_memory().unwrap();

    let worker = Worker::new(
        "worker-swap",
        Tier::Tier1Local,
        queue.clone(),
        hot_config.clone(),
    );

    // Task 1
    let event1 = ClassifiedEvent {
        id: "task-swap-1".to_string(),
        raw_event: RawEvent::new("http", "Task 1"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.95,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event1).unwrap();
    assert!(worker.process_next_task().await);
    assert_eq!(
        queue.get_task("task-swap-1").unwrap().unwrap().model_used,
        Some("qwen2.5-coder:latest".to_string())
    );

    // HOT SWAP: change model to gpt-4o-mini
    let mut new_config = (*hot_config.get()).clone();
    new_config.tiers.tier1_local.model = "gpt-4o-mini".to_string();
    hot_config.update(new_config);

    // Task 2
    let event2 = ClassifiedEvent {
        id: "task-swap-2".to_string(),
        raw_event: RawEvent::new("http", "Task 2"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.95,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event2).unwrap();
    assert!(worker.process_next_task().await);

    // Task 2 was executed with the new model immediately!
    assert_eq!(
        queue.get_task("task-swap-2").unwrap().unwrap().model_used,
        Some("gpt-4o-mini".to_string())
    );
}

#[tokio::test]
async fn test_worker_automatic_escalation_on_failure() {
    let mock_server = MockServer::start().await;

    // Fail with 500 error
    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(
            ResponseTemplate::new(500)
                .set_body_string("Internal model failure: context length exceeded"),
        )
        .mount(&mock_server)
        .await;

    let mut config = EngineConfig::default();
    config.tiers.tier1_local.provider_url = mock_server.uri();
    config.tiers.tier1_local.can_escalate = true;

    let hot_config = Arc::new(HotReloadConfig::new(config));
    let queue = PersistentQueue::open_in_memory().unwrap();

    let event = ClassifiedEvent {
        id: "task-esc-fail".to_string(),
        raw_event: RawEvent::new("http", "Too large prompt"),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        confidence: 0.95,
        requires_browser: false,
        reasoning: None,
    };
    queue.enqueue(&event).unwrap();

    let worker = Worker::new("worker-1", Tier::Tier1Local, queue.clone(), hot_config);
    assert!(worker.process_next_task().await);

    // Task should now be escalated to Tier 2 in the queue!
    let record = queue.get_task("task-esc-fail").unwrap().unwrap();
    assert_eq!(record.tier, Tier::Tier2Fast);
    assert_eq!(record.status, TaskStatus::Pending);
}
