use event_engine::classifier::Classifier;
use event_engine::config::{EngineConfig, HotReloadConfig};
use event_engine::event::{ClassifiedEvent, RawEvent, Tier};
use event_engine::listeners::file::FileWatcherListener;
use event_engine::listeners::EventListener;
use event_engine::queue::PersistentQueue;
use event_engine::workers::Worker;
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tempfile::tempdir;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use wiremock::matchers::{method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

#[tokio::test]
async fn test_end_to_end_pipeline() {
    let mock_llm = MockServer::start().await;

    let mock_response = json!({
        "id": "chatcmpl-e2e",
        "model": "qwen2.5-coder:latest",
        "choices": [
            {
                "index": 0,
                "message": {
                    "role": "assistant",
                    "content": "E2E Pipeline Executed Successfully"
                }
            }
        ]
    });

    Mock::given(method("POST"))
        .and(path("/chat/completions"))
        .respond_with(ResponseTemplate::new(200).set_body_json(mock_response))
        .mount(&mock_llm)
        .await;

    let dir = tempdir().unwrap();
    let inbox_dir = dir.path().join("inbox");
    let outputs_dir = dir.path().join("outputs");
    let target_output_file = outputs_dir.join("final_result.txt");

    std::fs::create_dir_all(&inbox_dir).unwrap();
    std::fs::create_dir_all(&outputs_dir).unwrap();

    let mut tiers = event_engine::config::TierConfigs::default();
    tiers.tier1_local.provider_url = mock_llm.uri();
    tiers.tier1_local.model = "qwen2.5-coder:latest".to_string();

    let config = EngineConfig {
        inbox_dir: inbox_dir.clone(),
        default_output_dir: outputs_dir.clone(),
        classifier: event_engine::config::ClassifierConfig {
            timeout_ms: 100,
            ..Default::default()
        },
        tiers,
        ..Default::default()
    };

    let hot_config = Arc::new(HotReloadConfig::new(config.clone()));
    let queue = PersistentQueue::open_in_memory().unwrap();
    let cancel = CancellationToken::new();

    // 1. Channel for coordinator
    let (event_tx, mut event_rx) = mpsc::channel::<RawEvent>(32);

    // 2. Start File Watcher listener
    let listener = FileWatcherListener::new(&inbox_dir);
    let cancel_l = cancel.clone();
    tokio::spawn(async move {
        let _ = listener.start(event_tx, cancel_l).await;
    });

    // 3. Coordinator loop
    let classifier = Arc::new(Classifier::new(&config.classifier));
    let queue_coord = queue.clone();
    let cancel_c = cancel.clone();
    tokio::spawn(async move {
        while !cancel_c.is_cancelled() {
            tokio::select! {
                Some(raw) = event_rx.recv() => {
                    let classified: ClassifiedEvent = classifier.classify(&raw).await;
                    let _ = queue_coord.enqueue(&classified);
                }
                _ = cancel_c.cancelled() => break,
            }
        }
    });

    // 4. Start Worker for Tier 1
    let worker = Worker::new("e2e-worker", Tier::Tier1Local, queue.clone(), hot_config);

    // Allow background tasks to spin up
    sleep(Duration::from_millis(200)).await;

    // 5. Drop task into watched inbox
    let task_payload = json!({
        "payload": "Format this event end to end",
        "tier": "tier1_local",
        "target_output_path": target_output_file.to_str().unwrap()
    });
    let task_file = inbox_dir.join("task.json");
    std::fs::write(&task_file, task_payload.to_string()).unwrap();

    // 6. Give coordinator time to ingest and enqueue
    let mut task_claimed = false;
    for _ in 0..30 {
        sleep(Duration::from_millis(100)).await;
        if worker.process_next_task().await {
            task_claimed = true;
            break;
        }
    }

    assert!(
        task_claimed,
        "Worker should claim and process the task from inbox"
    );

    // 7. Verify output file was written with expected model content
    assert!(
        target_output_file.exists(),
        "Target output file should exist at custom path"
    );
    let output_text = std::fs::read_to_string(&target_output_file).unwrap();
    assert_eq!(output_text, "E2E Pipeline Executed Successfully");

    // 8. Verify SQLite status is Completed
    let counts = queue.count_by_status().unwrap();
    assert_eq!(counts.get("completed"), Some(&1));

    cancel.cancel();
}
