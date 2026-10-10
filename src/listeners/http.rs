use crate::event::RawEvent;
use crate::listeners::EventListener;
use crate::queue::PersistentQueue;
use async_trait::async_trait;
use axum::extract::ws::{Message, WebSocket, WebSocketUpgrade};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::response::{Html, IntoResponse};
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::{broadcast, mpsc};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

const DASHBOARD_HTML: &str = include_str!("../../static/index.html");

#[derive(Debug, Clone, Deserialize)]
pub struct HttpEventRequest {
    pub payload: String,
    pub target_output_path: Option<String>,
    pub metadata: Option<serde_json::Value>,
}

#[derive(Debug, Serialize)]
pub struct HttpEventResponse {
    pub status: String,
    pub id: String,
}

#[derive(Debug, Deserialize)]
pub struct OutputsQuery {
    pub workflow_id: Option<String>,
    pub tier: Option<String>,
    pub limit: Option<usize>,
}

#[derive(Clone)]
struct AppState {
    tx: mpsc::Sender<RawEvent>,
    queue: Option<PersistentQueue>,
    ws_broadcast: broadcast::Sender<String>,
}

pub struct HttpWebhookListener {
    pub port: u16,
    pub queue: Option<PersistentQueue>,
    pub ws_broadcast: broadcast::Sender<String>,
}

impl HttpWebhookListener {
    pub fn new(port: u16) -> Self {
        let (broadcast_tx, _) = broadcast::channel(1024);
        Self {
            port,
            queue: None,
            ws_broadcast: broadcast_tx,
        }
    }

    pub fn with_queue(mut self, queue: PersistentQueue) -> Self {
        self.queue = Some(queue);
        self
    }

    pub fn broadcast_sender(&self) -> broadcast::Sender<String> {
        self.ws_broadcast.clone()
    }
}

#[async_trait]
impl EventListener for HttpWebhookListener {
    fn name(&self) -> &str {
        "http_webhook"
    }

    async fn start(
        &self,
        tx: mpsc::Sender<RawEvent>,
        cancel_token: CancellationToken,
    ) -> anyhow::Result<()> {
        let state = AppState {
            tx,
            queue: self.queue.clone(),
            ws_broadcast: self.ws_broadcast.clone(),
        };

        let app = Router::new()
            .route("/", get(dashboard_handler))
            .route("/health", get(health_handler))
            .route("/events", post(events_handler))
            .route("/ws", get(ws_handler))
            .route("/api/broadcast", post(broadcast_handler))
            .route("/api/outputs", get(outputs_handler))
            .route("/api/outputs/{id}", get(output_by_id_handler))
            .route("/api/trigger/uspto", post(trigger_uspto_handler))
            .with_state(Arc::new(state));

        let addr = SocketAddr::from(([0, 0, 0, 0], self.port));
        info!("Starting HTTP webhook & Web UI listener on http://{}", addr);

        let listener = tokio::net::TcpListener::bind(addr).await?;

        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                cancel_token.cancelled().await;
                info!("HTTP webhook listener received shutdown signal");
            })
            .await?;

        Ok(())
    }
}

async fn dashboard_handler() -> impl IntoResponse {
    Html(DASHBOARD_HTML)
}

async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, Json(serde_json::json!({"status": "healthy"})))
}

async fn events_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<HttpEventRequest>,
) -> impl IntoResponse {
    let mut raw_event = RawEvent::new("http_webhook", payload.payload);

    if let Some(target) = payload.target_output_path {
        raw_event = raw_event.with_output_path(target);
    }
    if let Some(meta) = payload.metadata {
        raw_event = raw_event.with_metadata(meta);
    }

    let id = raw_event.id.clone();

    match state.tx.send(raw_event).await {
        Ok(_) => (
            StatusCode::ACCEPTED,
            Json(HttpEventResponse {
                status: "enqueued".to_string(),
                id,
            }),
        ),
        Err(e) => {
            error!("Failed to enqueue HTTP event: {}", e);
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(HttpEventResponse {
                    status: "failed_to_enqueue".to_string(),
                    id,
                }),
            )
        }
    }
}

async fn ws_handler(
    ws: WebSocketUpgrade,
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    let broadcast_tx = state.ws_broadcast.clone();
    ws.on_upgrade(move |socket| handle_socket(socket, broadcast_tx))
}

async fn handle_socket(mut socket: WebSocket, broadcast_tx: broadcast::Sender<String>) {
    let mut rx = broadcast_tx.subscribe();
    debug!("New WebSocket client connected to ui:events");

    loop {
        tokio::select! {
            msg = rx.recv() => {
                match msg {
                    Ok(text) => {
                        if socket.send(Message::Text(text.into())).await.is_err() {
                            break;
                        }
                    }
                    Err(broadcast::error::RecvError::Lagged(_)) => continue,
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
            client_msg = socket.recv() => {
                match client_msg {
                    Some(Ok(Message::Ping(p))) => {
                        let _ = socket.send(Message::Pong(p)).await;
                    }
                    Some(Ok(Message::Close(_))) | None => break,
                    _ => {}
                }
            }
        }
    }
    debug!("WebSocket client disconnected");
}

async fn broadcast_handler(
    State(state): State<Arc<AppState>>,
    Json(payload): Json<serde_json::Value>,
) -> impl IntoResponse {
    let payload_str = payload.to_string();
    let _ = state.ws_broadcast.send(payload_str);
    (StatusCode::OK, Json(serde_json::json!({"status": "broadcasted"})))
}

async fn outputs_handler(
    State(state): State<Arc<AppState>>,
    Query(query): Query<OutputsQuery>,
) -> impl IntoResponse {
    let queue = match &state.queue {
        Some(q) => q,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({"error": "Database not attached"})),
            );
        }
    };

    let limit = query.limit.unwrap_or(50);
    match queue.list_system_outputs(query.workflow_id.as_deref(), query.tier.as_deref(), limit) {
        Ok(outputs) => (StatusCode::OK, Json(serde_json::to_value(outputs).unwrap())),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": e.to_string()})),
        ),
    }
}

async fn output_by_id_handler(
    State(state): State<Arc<AppState>>,
    AxumPath(id): AxumPath<String>,
) -> impl IntoResponse {
    let queue = match &state.queue {
        Some(q) => q,
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(serde_json::json!({"error": "Database not attached"})),
            );
        }
    };

    match queue.get_system_output(&id) {
        Ok(Some(record)) => (StatusCode::OK, Json(serde_json::to_value(record).unwrap())),
        Ok(None) => (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({"error": "Not found"})),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": e.to_string()})),
        ),
    }
}

async fn trigger_uspto_handler(
    State(state): State<Arc<AppState>>,
) -> impl IntoResponse {
    // Generate a high-value synthetic patent event to test the pipeline live from the UI
    let patent_number = format!("US{}", 10_000_000 + (rand_simple() % 1_500_000));
    let title = format!("{} - Solid-State Battery Ceramic Electrolyte Composition", patent_number);
    let payload_str = format!(
        "USPTO Patent {} lapsed at 7.5-year maintenance fee window. Title: {}. IPC: H01M 10/0562. Ceramic solid electrolyte with high ionic conductivity (>10^-3 S/cm) for electric vehicle pouch cells.",
        patent_number, title
    );

    let event = RawEvent::new("uspto_web_trigger", payload_str)
        .with_metadata(serde_json::json!({
            "workflow_id": "uspto_patents",
            "event_type": "patent.expired",
            "patent_number": patent_number,
            "title": title,
            "condition": "condition_a_lapsed_early"
        }));

    let id = event.id.clone();
    match state.tx.send(event).await {
        Ok(_) => (
            StatusCode::ACCEPTED,
            Json(serde_json::json!({
                "status": "triggered",
                "id": id,
                "patent_number": patent_number,
                "title": title
            })),
        ),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({"error": e.to_string()})),
        ),
    }
}

fn rand_simple() -> u32 {
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    (now.as_nanos() % 1_000_000_000) as u32
}
