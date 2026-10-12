use event_engine::listeners::http::HttpWebhookListener;
use event_engine::listeners::EventListener;
use event_engine::queue::{PersistentQueue, SystemOutputRecord};
use futures_util::StreamExt;
use serde_json::json;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_tungstenite::connect_async;
use tokio_util::sync::CancellationToken;

#[tokio::test]
async fn test_web_ui_endpoints_and_websocket_broadcast() {
    let queue = PersistentQueue::open_in_memory().unwrap();

    // Insert mock system output
    let output = SystemOutputRecord {
        id: "out-uspto-99".to_string(),
        workflow_id: "uspto_patents".to_string(),
        event_type: "patent.expired".to_string(),
        title: "US10842100 - Autonomous Drone Navigation".to_string(),
        summary: Some("Autonomous obstacle avoidance for commercial drones.".to_string()),
        status: "completed".to_string(),
        assigned_tier: "tier_1".to_string(),
        payload: json!({"patent_number": "US10842100"}),
        artifacts: json!({"google_patents": "https://patents.google.com/patent/US10842100/en"}),
        rich_content_markdown: Some("## Core Innovation\nCollision avoidance system.".to_string()),
        created_at: "2026-10-10T14:00:00Z".to_string(),
    };
    queue.upsert_system_output(&output).unwrap();

    let (tx, mut _rx) = mpsc::channel(16);
    let cancel = CancellationToken::new();

    let port = 19123;
    let listener = HttpWebhookListener::new(port).with_queue(queue);
    let cancel_l = cancel.clone();

    tokio::spawn(async move {
        let _ = listener.start(tx, cancel_l).await;
    });

    sleep(Duration::from_millis(200)).await;

    let client = reqwest::Client::new();
    let base_url = format!("http://127.0.0.1:{}", port);

    // 1. Test GET / serves the dashboard HTML
    let index_res = client.get(&base_url).send().await.unwrap();
    assert_eq!(index_res.status(), 200);
    let html = index_res.text().await.unwrap();
    assert!(html.contains("Universal Explorer"));
    assert!(html.contains("Scan SAM.gov"));
    assert!(html.contains("Scan USPTO"));

    // 2. Test POST /api/trigger/sam
    let sam_trigger_res = client
        .post(format!("{}/api/trigger/sam", base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(sam_trigger_res.status(), 202);
    let trigger_body: serde_json::Value = sam_trigger_res.json().await.unwrap();
    assert_eq!(trigger_body["status"], "triggered_sam_batch");
    assert_eq!(trigger_body["count"], 5);

    // 3. Test GET /api/outputs returns the inserted record
    let outputs_res = client
        .get(format!(
            "{}/api/outputs?workflow_id=uspto_patents",
            base_url
        ))
        .send()
        .await
        .unwrap();
    assert_eq!(outputs_res.status(), 200);
    let outputs: Vec<serde_json::Value> = outputs_res.json().await.unwrap();
    assert_eq!(outputs.len(), 1);
    assert_eq!(outputs[0]["id"], "out-uspto-99");
    assert_eq!(
        outputs[0]["title"],
        "US10842100 - Autonomous Drone Navigation"
    );

    // 3. Test GET /api/outputs/:id
    let single_res = client
        .get(format!("{}/api/outputs/out-uspto-99", base_url))
        .send()
        .await
        .unwrap();
    assert_eq!(single_res.status(), 200);
    let single: serde_json::Value = single_res.json().await.unwrap();
    assert_eq!(single["assigned_tier"], "tier_1");

    // 4. Test WebSocket connect and broadcast frame
    let ws_url = format!("ws://127.0.0.1:{}/ws", port);
    let (mut ws_stream, _) = connect_async(&ws_url)
        .await
        .expect("Failed to connect to /ws WebSocket");

    let broadcast_frame = json!({
        "workflow_id": "uspto_patents",
        "action": "WORKER_COMPLETED",
        "id": "out-uspto-99",
        "title": "US10842100 - Autonomous Drone Navigation",
        "assigned_tier": "tier_1"
    });

    // Send broadcast frame via POST /api/broadcast
    let bcast_res = client
        .post(format!("{}/api/broadcast", base_url))
        .json(&broadcast_frame)
        .send()
        .await
        .unwrap();
    assert_eq!(bcast_res.status(), 200);

    // Assert WebSocket receives the frame
    let msg = tokio::time::timeout(Duration::from_secs(2), ws_stream.next())
        .await
        .expect("Timeout waiting for WS frame")
        .expect("Stream ended")
        .expect("WS error");

    let text = msg.to_text().unwrap();
    assert!(text.contains("WORKER_COMPLETED"));
    assert!(text.contains("out-uspto-99"));

    let _ = ws_stream.close(None).await;
    cancel.cancel();
}
