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
            .route("/api/trigger/sam", post(trigger_sam_handler))
            .route("/api/trigger/hn", post(trigger_hn_handler))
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
    (
        StatusCode::OK,
        Json(serde_json::json!({"status": "healthy"})),
    )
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

async fn ws_handler(ws: WebSocketUpgrade, State(state): State<Arc<AppState>>) -> impl IntoResponse {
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
    (
        StatusCode::OK,
        Json(serde_json::json!({"status": "broadcasted"})),
    )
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

async fn trigger_uspto_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // Generate a diverse cohort of high-value utility patents matching Condition A and Condition B
    let candidates = [
        (
            "US10842100",
            "US10842100 - Autonomous Multi-Rotor Drone Obstacle Avoidance via Stereo Optical Flow",
            "patent.expired",
            "condition_a_lapsed_early",
            "USPTO Patent US10842100 lapsed at 7.5-year maintenance window (65 days ago). Title: US10842100 - Autonomous Multi-Rotor Drone Obstacle Avoidance. IPC: B64C 39/02, G05D 1/00. Real-time collision avoidance using dual stereo optical flow without GPS.",
        ),
        (
            "US10492811",
            "US10492811 - Solid-State Lithium Battery Composite Ceramic Garnet Electrolyte",
            "patent.expired",
            "condition_a_lapsed_early",
            "USPTO Patent US10492811 lapsed at 3.5-year maintenance window (110 days ago). Title: US10492811 - Solid-State Lithium Battery Composite Ceramic Garnet Electrolyte. IPC: H01M 10/0562, C04B 35/48. Sintered garnet ceramic electrolyte with room-temperature conductivity >1.2 mS/cm.",
        ),
        (
            "US7120489",
            "US7120489 - Nanoparticle Lipid Envelope for Targeted mRNA Delivery",
            "patent.expiring_soon",
            "condition_b_statutory_20yr",
            "USPTO Patent US7120489 reaching 20-year term expiration within 25 days. Title: US7120489 - Nanoparticle Lipid Envelope for Targeted mRNA Delivery. IPC: A61K 9/127, C12N 15/88. Ionizable cationic lipid nanoparticles for cytosolic release of modified mRNA.",
        ),
        (
            "US7099912",
            "US7099912 - Distributed Memory Cache Invalidation and Vector Indexing Protocol",
            "patent.expiring_soon",
            "condition_b_statutory_20yr",
            "USPTO Patent US7099912 reaching 20-year term expiration within 45 days. Title: US7099912 - Distributed Memory Cache Invalidation and Vector Indexing Protocol. IPC: G06F 12/08, H04L 67/10. Consistent hashing ring with lock-free vector clock invalidations.",
        ),
        (
            "US10293847",
            "US10293847 - Robotic Surgical Articulator with Microfluidic Tactile Sensor Array",
            "patent.expired",
            "condition_a_lapsed_early",
            "USPTO Patent US10293847 lapsed at 11.5-year maintenance window (95 days ago). Title: US10293847 - Robotic Surgical Articulator with Microfluidic Tactile Sensor Array. IPC: A61B 34/30, B25J 9/16. Multi-axis robotic end-effector with embedded microchannel pressure transducers.",
        ),
    ];

    let mut enqueued = Vec::new();
    for (p_num, title, event_type, condition, payload) in candidates {
        let event = RawEvent::new("uspto_web_trigger", payload).with_metadata(serde_json::json!({
            "workflow_id": "uspto_patents",
            "event_type": event_type,
            "patent_number": p_num,
            "title": title,
            "condition": condition
        }));

        let id = event.id.clone();
        if state.tx.send(event).await.is_ok() {
            enqueued.push(serde_json::json!({
                "id": id,
                "patent_number": p_num,
                "title": title,
                "event_type": event_type
            }));
        }
    }

    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "status": "triggered_batch",
            "count": enqueued.len(),
            "patents": enqueued
        })),
    )
}

async fn trigger_sam_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // Generate high-value federal procurement solicitations
    let opportunities = [
        (
            "W9124D24R0001",
            "W9124D24R0001 - Enterprise Multi-Cloud Migration & Zero-Trust Architecture",
            "contract.solicitation",
            "Department of the Army / DISA",
            "541512",
            "Total Small Business Set-Aside",
            "$48,500,000",
            "SAM.gov Federal Procurement Opportunity: W9124D24R0001 - Enterprise Multi-Cloud Migration & Zero-Trust Architecture. Agency: Department of the Army (DISA). Type: o. NAICS: 541512. Set-Aside: Total Small Business Set-Aside. Budget: $48,500,000. Description: Contractor support to modernize legacy tactical data centers into IL5/IL6 multi-cloud containerized environments (AWS GovCloud / Azure Government) implementing NIST SP 800-207 Zero-Trust Architecture, micro-segmentation, and automated CI/CD Kubernetes deployment pipelines.",
        ),
        (
            "70FA6024R00000042",
            "70FA6024R00000042 - National Cyber Threat Intelligence & Autonomous SIEM Pipeline",
            "contract.solicitation",
            "Department of Homeland Security (CISA)",
            "541519",
            "8(a) Competitive Set-Aside",
            "$22,500,000",
            "SAM.gov Federal Procurement Opportunity: 70FA6024R00000042 - National Cyber Threat Intelligence & Autonomous SIEM Pipeline. Agency: Department of Homeland Security (CISA). Type: o. NAICS: 541519. Set-Aside: 8(a) Competitive. Budget: $22,500,000. Description: Automated Cyber Threat Intelligence (CTI) enrichment and incident response platform ingesting STIX/TAXII threat feeds and performing machine learning correlation on 500M daily telemetry events with Splunk and Cortex XSOAR orchestration.",
        ),
        (
            "N00024-24-R-6310",
            "N00024-24-R-6310 - Unmanned Undersea Vehicle (UUV) Edge Sensor Fusion & Autonomy",
            "contract.solicitation",
            "Department of the Navy (NAVSEA)",
            "541330",
            "SDVOSB Set-Aside",
            "$15,000,000",
            "SAM.gov Federal Procurement Opportunity: N00024-24-R-6310 - Unmanned Undersea Vehicle (UUV) Edge Sensor Fusion & Autonomy. Agency: Department of the Navy (NAVSEA). Type: k. NAICS: 541330. Set-Aside: Service-Disabled Veteran-Owned Small Business. Budget: $15,000,000. Description: Low-power ruggedized edge computing payloads for autonomous unmanned undersea vehicles fusing side-scan sonar, acoustic Doppler velocity logs (DVL), and inertial navigation for obstacle avoidance in GPS-denied littoral waters.",
        ),
        (
            "FA8726-24-R-0012",
            "FA8726-24-R-0012 - Tactical Software-Defined Radio (SDR) Mesh Communications Network",
            "contract.presolicitation",
            "Department of the Air Force (AFLCMC)",
            "541330",
            "Full and Open Competition",
            "$85,000,000",
            "SAM.gov Federal Procurement Opportunity: FA8726-24-R-0012 - Tactical Software-Defined Radio (SDR) Mesh Communications Network. Agency: Department of the Air Force (AFLCMC). Type: p. NAICS: 541330. Set-Aside: None. Budget: $85,000,000. Description: Pre-solicitation notice for rapid prototyping of airborne ad-hoc tactical software-defined radio communications nodes providing anti-jamming L-Band and C-Band mesh networking across manned and unmanned aerial platforms with low probability of intercept.",
        ),
        (
            "140D0424R0018",
            "140D0424R0018 - Geospatial Satellite Imagery Analysis & AI Land Cover Classification",
            "contract.solicitation",
            "Department of the Interior (USGS)",
            "541511",
            "Total Small Business Set-Aside",
            "$9,200,000",
            "SAM.gov Federal Procurement Opportunity: 140D0424R0018 - Geospatial Satellite Imagery Analysis & AI Land Cover Classification. Agency: Department of the Interior (USGS). Type: o. NAICS: 541511. Set-Aside: Total Small Business Set-Aside. Budget: $9,200,000. Description: Computer vision models analyzing multi-spectral Landsat and Sentinel-2 satellite imagery for automated wildfire burn severity and agricultural water monitoring with cloud-native STAC cataloging and REST APIs.",
        ),
    ];

    let mut enqueued = Vec::new();
    for (sol_num, title, event_type, agency, naics, set_aside, budget, payload) in opportunities {
        let event = RawEvent::new("sam_web_trigger", payload).with_metadata(serde_json::json!({
            "workflow_id": "sam_gov_contracts",
            "event_type": event_type,
            "solicitation_number": sol_num,
            "title": title,
            "agency": agency,
            "naics_code": naics,
            "set_aside": set_aside,
            "budget": budget
        }));

        let id = event.id.clone();
        if state.tx.send(event).await.is_ok() {
            enqueued.push(serde_json::json!({
                "id": id,
                "solicitation_number": sol_num,
                "title": title,
                "event_type": event_type
            }));
        }
    }

    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "status": "triggered_sam_batch",
            "count": enqueued.len(),
            "contracts": enqueued
        })),
    )
}

async fn trigger_hn_handler(State(state): State<Arc<AppState>>) -> impl IntoResponse {
    // Fetches top stories directly from live Hacker News Firebase API
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .unwrap_or_default();

    let mut stories_enqueued = Vec::new();

    // Query top 5 story IDs
    let top_ids: Vec<u64> = match client
        .get("https://hacker-news.firebaseio.com/v0/topstories.json")
        .send()
        .await
    {
        Ok(resp) => resp
            .json::<Vec<u64>>()
            .await
            .unwrap_or_default()
            .into_iter()
            .take(5)
            .collect(),
        Err(_) => vec![],
    };

    if top_ids.is_empty() {
        // Fallback sample stories if offline
        let fallback = [
            (
                50048642,
                "Fingerprints are the new cookies",
                "https://royfish.dev/fingerprints-are-the-new-cookies",
                "Comprehensive deep-dive showing how modern browser canvas, WebGL, and audio context device fingerprinting renders cookie-clearing ineffective for user tracking across ad networks."
            ),
            (
                50045984,
                "Show HN: Fast local SQLite vector search in pure Rust",
                "https://github.com/rust-sqlite/vector-rs",
                "An embedded HNSW vector similarity extension for SQLite with SIMD AVX-512 acceleration and zero C dependencies."
            ),
            (
                50049411,
                "PostgreSQL 18 roadmap details parallel hash join redesign",
                "https://postgresql.org/devel/roadmap",
                "The core PostgreSQL team shares architecture plans for 4x performance increases in high-memory analytics queries via asynchronous I/O and shared ring buffers."
            ),
        ];

        for (hn_id, title, url, desc) in fallback {
            let payload = format!(
                "Hacker News Discussion HN#{}. Title: {}. URL: {}. Summary: {}",
                hn_id, title, url, desc
            );
            let event = RawEvent::new("hn_web_trigger", payload).with_metadata(serde_json::json!({
                "workflow_id": "hacker_news",
                "hn_id": hn_id,
                "title": title,
                "url": url,
            }));
            let id = event.id.clone();
            if state.tx.send(event).await.is_ok() {
                stories_enqueued
                    .push(serde_json::json!({ "id": id, "hn_id": hn_id, "title": title }));
            }
        }
    } else {
        for hn_id in top_ids {
            let item_url = format!("https://hacker-news.firebaseio.com/v0/item/{}.json", hn_id);
            if let Ok(item_resp) = client.get(&item_url).send().await {
                if let Ok(item) = item_resp.json::<serde_json::Value>().await {
                    let title = item
                        .get("title")
                        .and_then(|v| v.as_str())
                        .unwrap_or("Untitled HN Story");
                    let url = item.get("url").and_then(|v| v.as_str()).unwrap_or("");
                    let score = item.get("score").and_then(|v| v.as_u64()).unwrap_or(0);
                    let comments = item
                        .get("descendants")
                        .and_then(|v| v.as_u64())
                        .unwrap_or(0);

                    let payload = format!(
                        "Hacker News Discussion HN#{}. Title: {}. URL: {}. Community score: {} points, {} comments. Trending tech development.",
                        hn_id, title, url, score, comments
                    );

                    let event =
                        RawEvent::new("hn_web_trigger", payload).with_metadata(serde_json::json!({
                            "workflow_id": "hacker_news",
                            "hn_id": hn_id,
                            "title": title,
                            "url": url,
                            "score": score,
                            "comments": comments
                        }));

                    let id = event.id.clone();
                    if state.tx.send(event).await.is_ok() {
                        stories_enqueued
                            .push(serde_json::json!({ "id": id, "hn_id": hn_id, "title": title }));
                    }
                }
            }
        }
    }

    (
        StatusCode::ACCEPTED,
        Json(serde_json::json!({
            "status": "triggered_hn_batch",
            "count": stories_enqueued.len(),
            "stories": stories_enqueued
        })),
    )
}
