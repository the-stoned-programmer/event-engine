use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

/// Tier assignment for workers and routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Tier {
    /// Easiest tasks handled by local models (e.g. Ollama).
    Tier1Local,
    /// Time-sensitive or slightly more complex tasks (weakest frontier model).
    Tier2Fast,
    /// High-complexity, document/image, or advanced reasoning (top-tier frontier model).
    Tier3Heavy,
}

impl Tier {
    pub fn as_str(&self) -> &'static str {
        match self {
            Tier::Tier1Local => "tier1_local",
            Tier::Tier2Fast => "tier2_fast",
            Tier::Tier3Heavy => "tier3_heavy",
        }
    }

    /// Escalates to the next tier up if available.
    pub fn next_tier(&self) -> Option<Tier> {
        match self {
            Tier::Tier1Local => Some(Tier::Tier2Fast),
            Tier::Tier2Fast => Some(Tier::Tier3Heavy),
            Tier::Tier3Heavy => None,
        }
    }
}

impl fmt::Display for Tier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl FromStr for Tier {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "tier1_local" | "tier1" | "local" => Ok(Tier::Tier1Local),
            "tier2_fast" | "tier2" | "fast" => Ok(Tier::Tier2Fast),
            "tier3_heavy" | "tier3" | "heavy" => Ok(Tier::Tier3Heavy),
            other => Err(format!("Unknown tier: {other}")),
        }
    }
}

/// The detected action or domain intent for the task.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActionIntent {
    General,
    WebScrape,
    Document,
    Code,
    Multimodal,
}

impl ActionIntent {
    pub fn as_str(&self) -> &'static str {
        match self {
            ActionIntent::General => "general",
            ActionIntent::WebScrape => "web_scrape",
            ActionIntent::Document => "document",
            ActionIntent::Code => "code",
            ActionIntent::Multimodal => "multimodal",
        }
    }
}

impl fmt::Display for ActionIntent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl FromStr for ActionIntent {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "web_scrape" | "scrape" | "url" => Ok(ActionIntent::WebScrape),
            "document" | "doc" | "pdf" => Ok(ActionIntent::Document),
            "code" | "coding" | "script" => Ok(ActionIntent::Code),
            "multimodal" | "image" | "vision" => Ok(ActionIntent::Multimodal),
            _ => Ok(ActionIntent::General),
        }
    }
}

/// Current status of a task in the queue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    Pending,
    Processing,
    Completed,
    Failed,
    Escalated,
}

impl TaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            TaskStatus::Pending => "pending",
            TaskStatus::Processing => "processing",
            TaskStatus::Completed => "completed",
            TaskStatus::Failed => "failed",
            TaskStatus::Escalated => "escalated",
        }
    }
}

impl fmt::Display for TaskStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.as_str())
    }
}

impl FromStr for TaskStatus {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s.to_ascii_lowercase().as_str() {
            "pending" => Ok(TaskStatus::Pending),
            "processing" => Ok(TaskStatus::Processing),
            "completed" => Ok(TaskStatus::Completed),
            "failed" => Ok(TaskStatus::Failed),
            "escalated" => Ok(TaskStatus::Escalated),
            other => Err(format!("Unknown task status: {other}")),
        }
    }
}

/// Raw event ingested from an external listener.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RawEvent {
    pub id: String,
    pub source: String,
    pub payload: String,
    pub target_output_path: Option<String>,
    pub metadata: Option<serde_json::Value>,
    pub created_at: DateTime<Utc>,
}

impl RawEvent {
    pub fn new(source: impl Into<String>, payload: impl Into<String>) -> Self {
        Self {
            id: Uuid::new_v4().to_string(),
            source: source.into(),
            payload: payload.into(),
            target_output_path: None,
            metadata: None,
            created_at: Utc::now(),
        }
    }

    pub fn with_output_path(mut self, path: impl Into<String>) -> Self {
        self.target_output_path = Some(path.into());
        self
    }

    pub fn with_metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = Some(metadata);
        self
    }
}

/// Event after classification by Ollaya or fallback heuristics.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClassifiedEvent {
    pub id: String,
    pub raw_event: RawEvent,
    pub tier: Tier,
    pub intent: ActionIntent,
    pub confidence: f64,
    pub requires_browser: bool,
    pub reasoning: Option<String>,
}

/// Persistent task record stored in SQLite.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskRecord {
    pub id: String,
    pub event_source: String,
    pub payload: String,
    pub tier: Tier,
    pub intent: ActionIntent,
    pub status: TaskStatus,
    pub target_output_path: Option<String>,
    pub requires_browser: bool,
    pub worker_id: Option<String>,
    pub retry_count: u32,
    pub max_retries: u32,
    pub error_message: Option<String>,
    pub result_output: Option<String>,
    pub model_used: Option<String>,
    pub created_at: DateTime<Utc>,
    pub claimed_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}

impl TaskRecord {
    pub fn from_classified(event: &ClassifiedEvent) -> Self {
        Self {
            id: event.id.clone(),
            event_source: event.raw_event.source.clone(),
            payload: event.raw_event.payload.clone(),
            tier: event.tier,
            intent: event.intent.clone(),
            status: TaskStatus::Pending,
            target_output_path: event.raw_event.target_output_path.clone(),
            requires_browser: event.requires_browser,
            worker_id: None,
            retry_count: 0,
            max_retries: 3,
            error_message: None,
            result_output: None,
            model_used: None,
            created_at: event.raw_event.created_at,
            claimed_at: None,
            completed_at: None,
        }
    }
}
