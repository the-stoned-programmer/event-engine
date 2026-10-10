use crate::event::{ActionIntent, TaskRecord, Tier};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::{Path, PathBuf};
use tracing::info;

#[derive(Debug, thiserror::Error)]
pub enum SinkError {
    #[error("File I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, SinkError>;

/// Structured result metadata stored or written to disk.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SinkResultPayload {
    pub event_id: String,
    pub tier: Tier,
    pub model: String,
    pub intent: ActionIntent,
    pub content: String,
    pub completed_at: DateTime<Utc>,
}

#[derive(Clone)]
pub struct FileSink {
    default_output_dir: PathBuf,
}

impl FileSink {
    pub fn new(default_output_dir: impl AsRef<Path>) -> Self {
        Self {
            default_output_dir: default_output_dir.as_ref().to_path_buf(),
        }
    }

    /// Resolves the output destination path for a given task.
    pub fn resolve_path(&self, task: &TaskRecord) -> PathBuf {
        match &task.target_output_path {
            Some(custom_path) => PathBuf::from(custom_path),
            None => self.default_output_dir.join(format!("{}.txt", task.id)),
        }
    }

    /// Writes task result to the resolved path and logs the standard success notification.
    pub fn write_result(&self, task: &TaskRecord, content: &str, model: &str) -> Result<PathBuf> {
        let path = self.resolve_path(task);

        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        fs::write(&path, content)?;

        let message = Self::format_success_message(&task.id, model, task.tier, &path);
        println!("{}", message);
        info!("{}", message);

        Ok(path)
    }

    /// Formats the required standard success message.
    pub fn format_success_message(
        event_id: &str,
        model: &str,
        tier: Tier,
        path: &Path,
    ) -> String {
        format!(
            "Success: event {} processed by {} ({}), written to {}",
            event_id,
            model,
            tier,
            path.display()
        )
    }
}
