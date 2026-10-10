use crate::event::RawEvent;
use crate::listeners::EventListener;
use async_trait::async_trait;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use std::net::SocketAddr;
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};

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

#[derive(Clone)]
struct AppState {
    tx: mpsc::Sender<RawEvent>,
}

pub struct HttpWebhookListener {
    pub port: u16,
}

impl HttpWebhookListener {
    pub fn new(port: u16) -> Self {
        Self { port }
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
        let state = AppState { tx };

        let app = Router::new()
            .route("/health", get(health_handler))
            .route("/events", post(events_handler))
            .with_state(Arc::new(state));

        let addr = SocketAddr::from(([0, 0, 0, 0], self.port));
        info!("Starting HTTP webhook listener on http://{}", addr);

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
