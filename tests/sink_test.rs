use event_engine::event::{ActionIntent, TaskRecord, TaskStatus, Tier};
use event_engine::sink::FileSink;
use std::path::PathBuf;
use tempfile::tempdir;

#[test]
fn test_format_success_message() {
    let msg = FileSink::format_success_message(
        "evt-123",
        "qwen2.5-coder:latest",
        Tier::Tier1Local,
        &PathBuf::from("/tmp/result.txt"),
    );

    assert_eq!(
        msg,
        "Success: event evt-123 processed by qwen2.5-coder:latest (tier1_local), written to /tmp/result.txt"
    );
}

#[test]
fn test_file_sink_custom_path() {
    let dir = tempdir().unwrap();
    let custom_file = dir.path().join("sub/custom_output.txt");

    let sink = FileSink::new(dir.path().join("default_out"));

    let task = TaskRecord {
        id: "evt-custom-1".to_string(),
        event_source: "http".to_string(),
        payload: "Sample payload".to_string(),
        tier: Tier::Tier2Fast,
        intent: ActionIntent::General,
        status: TaskStatus::Processing,
        target_output_path: Some(custom_file.to_str().unwrap().to_string()),
        requires_browser: false,
        worker_id: Some("w1".to_string()),
        retry_count: 0,
        max_retries: 3,
        error_message: None,
        result_output: None,
        model_used: None,
        created_at: chrono::Utc::now(),
        claimed_at: None,
        completed_at: None,
    };

    let written_path = sink
        .write_result(&task, "Result from Tier 2 model", "gpt-4o-mini")
        .expect("Sink write failed");

    assert_eq!(written_path, custom_file);
    assert!(custom_file.exists());
    let read_back = std::fs::read_to_string(&custom_file).unwrap();
    assert_eq!(read_back, "Result from Tier 2 model");
}

#[test]
fn test_file_sink_default_path() {
    let dir = tempdir().unwrap();
    let default_dir = dir.path().join("outputs");

    let sink = FileSink::new(&default_dir);

    let task = TaskRecord {
        id: "evt-def-2".to_string(),
        event_source: "socket".to_string(),
        payload: "Task without custom path".to_string(),
        tier: Tier::Tier1Local,
        intent: ActionIntent::General,
        status: TaskStatus::Processing,
        target_output_path: None,
        requires_browser: false,
        worker_id: Some("w1".to_string()),
        retry_count: 0,
        max_retries: 3,
        error_message: None,
        result_output: None,
        model_used: None,
        created_at: chrono::Utc::now(),
        claimed_at: None,
        completed_at: None,
    };

    let written_path = sink
        .write_result(&task, "Default path content", "qwen2.5-coder:latest")
        .expect("Sink write failed");

    let expected_path = default_dir.join("evt-def-2.txt");
    assert_eq!(written_path, expected_path);
    assert!(expected_path.exists());
    let read_back = std::fs::read_to_string(&expected_path).unwrap();
    assert_eq!(read_back, "Default path content");
}
