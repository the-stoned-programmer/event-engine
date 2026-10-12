use event_engine::listeners::file::FileWatcherListener;
use event_engine::listeners::http::HttpWebhookListener;
use event_engine::listeners::socket::UnixSocketListener;
use event_engine::listeners::EventListener;
use serde_json::json;
use std::time::Duration;
use tempfile::tempdir;
use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_file_watcher_listener() {
    let dir = tempdir().unwrap();
    let inbox = dir.path().to_path_buf();

    let (tx, mut rx) = mpsc::channel(10);
    let cancel = CancellationToken::new();

    let listener = FileWatcherListener::new(&inbox);
    let cancel_clone = cancel.clone();

    tokio::spawn(async move {
        let _ = listener.start(tx, cancel_clone).await;
    });

    // Give watcher a moment to initialize
    sleep(Duration::from_millis(150)).await;

    // Drop file 1: plain text
    let file1 = inbox.join("event1.txt");
    std::fs::write(&file1, "Plain text event").unwrap();

    // Drop file 2: structured JSON
    let file2 = inbox.join("event2.json");
    let json_data = json!({
        "payload": "Structured JSON event",
        "target_output_path": "/tmp/custom.txt"
    });
    std::fs::write(&file2, json_data.to_string()).unwrap();

    // Await event 1
    let event1 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("Timeout waiting for event1")
        .expect("Channel closed");

    assert_eq!(event1.source, "file_watcher");

    // Await event 2
    let event2 = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("Timeout waiting for event2")
        .expect("Channel closed");

    assert_eq!(event2.source, "file_watcher");

    cancel.cancel();
}

#[tokio::test]
async fn test_http_webhook_listener() {
    let (tx, mut rx) = mpsc::channel(10);
    let cancel = CancellationToken::new();

    let port = 18888;
    let listener = HttpWebhookListener::new(port);
    let cancel_clone = cancel.clone();

    tokio::spawn(async move {
        let _ = listener.start(tx, cancel_clone).await;
    });

    sleep(Duration::from_millis(150)).await;

    let client = reqwest::Client::new();

    // Test health endpoint
    let health_resp = client
        .get(format!("http://127.0.0.1:{}/health", port))
        .send()
        .await
        .unwrap();
    assert_eq!(health_resp.status(), 200);

    // Test POST /events
    let event_payload = json!({
        "payload": "Webhook trigger payload",
        "target_output_path": "/tmp/http_out.txt"
    });

    let post_resp = client
        .post(format!("http://127.0.0.1:{}/events", port))
        .json(&event_payload)
        .send()
        .await
        .unwrap();

    assert_eq!(post_resp.status(), 202);

    let event = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("Timeout waiting for HTTP event")
        .expect("Channel closed");

    assert_eq!(event.source, "http_webhook");
    assert_eq!(event.payload, "Webhook trigger payload");
    assert_eq!(
        event.target_output_path,
        Some("/tmp/http_out.txt".to_string())
    );

    cancel.cancel();
}

#[tokio::test]
async fn test_unix_socket_listener() {
    let dir = tempdir().unwrap();
    let sock_path = dir.path().join("test.sock");

    let (tx, mut rx) = mpsc::channel(10);
    let cancel = CancellationToken::new();

    let listener = UnixSocketListener::new(&sock_path);
    let cancel_clone = cancel.clone();

    tokio::spawn(async move {
        let _ = listener.start(tx, cancel_clone).await;
    });

    sleep(Duration::from_millis(150)).await;

    // Connect to socket and send message
    let mut stream = UnixStream::connect(&sock_path).await.unwrap();
    stream.write_all(b"Hello over unix socket\n").await.unwrap();
    stream.flush().await.unwrap();

    let event = tokio::time::timeout(Duration::from_secs(2), rx.recv())
        .await
        .expect("Timeout waiting for Unix socket event")
        .expect("Channel closed");

    assert_eq!(event.source, "unix_socket");
    assert_eq!(event.payload, "Hello over unix socket");

    cancel.cancel();
}
