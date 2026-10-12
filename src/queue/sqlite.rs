use crate::event::{ActionIntent, ClassifiedEvent, TaskRecord, TaskStatus, Tier};
use chrono::{DateTime, Duration, Utc};
use rusqlite::{params, Connection, OpenFlags, OptionalExtension, TransactionBehavior};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use tracing::{info, warn};

/// System output record stored in SQLite table `system_outputs`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SystemOutputRecord {
    pub id: String,
    #[serde(default = "default_workflow_id")]
    pub workflow_id: String,
    pub event_type: String,
    pub title: String,
    pub summary: Option<String>,
    pub status: String,
    pub assigned_tier: String,
    pub payload: serde_json::Value,
    pub artifacts: serde_json::Value,
    pub rich_content_markdown: Option<String>,
    #[serde(default = "default_timestamp_str")]
    pub created_at: String,
}

fn default_workflow_id() -> String {
    "uspto_patents".to_string()
}
fn default_timestamp_str() -> String {
    Utc::now().to_rfc3339()
}

#[derive(Debug, thiserror::Error)]
pub enum QueueError {
    #[error("Database error: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("Task not found: {0}")]
    NotFound(String),
    #[error("Mutex poison error")]
    LockPoisoned,
}

pub type Result<T> = std::result::Result<T, QueueError>;

/// Crash-resilient SQLite WAL queue.
#[derive(Clone)]
pub struct PersistentQueue {
    db_path: Option<PathBuf>,
    conn: Arc<Mutex<Connection>>,
}

impl PersistentQueue {
    /// Returns the database file path if backed by disk.
    pub fn db_path(&self) -> Option<&Path> {
        self.db_path.as_deref()
    }

    /// Opens or creates an SQLite database file with WAL mode enabled.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let path_buf = path.as_ref().to_path_buf();
        if let Some(parent) = path_buf.parent() {
            if !parent.as_os_str().is_empty() {
                std::fs::create_dir_all(parent).map_err(|e| {
                    QueueError::Sqlite(rusqlite::Error::FromSqlConversionFailure(
                        0,
                        rusqlite::types::Type::Text,
                        Box::new(e),
                    ))
                })?;
            }
        }

        let conn = Connection::open_with_flags(
            &path_buf,
            OpenFlags::SQLITE_OPEN_READ_WRITE
                | OpenFlags::SQLITE_OPEN_CREATE
                | OpenFlags::SQLITE_OPEN_FULL_MUTEX,
        )?;

        let queue = Self {
            db_path: Some(path_buf),
            conn: Arc::new(Mutex::new(conn)),
        };

        queue.initialize_schema()?;
        Ok(queue)
    }

    /// Creates an in-memory SQLite queue (useful for unit tests).
    pub fn open_in_memory() -> Result<Self> {
        let conn = Connection::open_in_memory()?;
        let queue = Self {
            db_path: None,
            conn: Arc::new(Mutex::new(conn)),
        };
        queue.initialize_schema()?;
        Ok(queue)
    }

    /// Initializes WAL mode, PRAGMAs, and tasks schema.
    fn initialize_schema(&self) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;

        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA busy_timeout = 5000;
             PRAGMA foreign_keys = ON;

             CREATE TABLE IF NOT EXISTS tasks (
                 id TEXT PRIMARY KEY,
                 event_source TEXT NOT NULL,
                 payload TEXT NOT NULL,
                 tier TEXT NOT NULL,
                 intent TEXT NOT NULL,
                 status TEXT NOT NULL,
                 target_output_path TEXT,
                 requires_browser INTEGER NOT NULL DEFAULT 0,
                 worker_id TEXT,
                 retry_count INTEGER NOT NULL DEFAULT 0,
                 max_retries INTEGER NOT NULL DEFAULT 3,
                 error_message TEXT,
                 result_output TEXT,
                 model_used TEXT,
                 created_at TEXT NOT NULL,
                 claimed_at TEXT,
                 completed_at TEXT
             );

             CREATE INDEX IF NOT EXISTS idx_tasks_tier_status 
                 ON tasks(tier, status, created_at);
             CREATE INDEX IF NOT EXISTS idx_tasks_status_claimed 
                 ON tasks(status, claimed_at);

             CREATE TABLE IF NOT EXISTS system_outputs (
                 id TEXT PRIMARY KEY,
                 workflow_id TEXT DEFAULT 'uspto_patents',
                 event_type TEXT,
                 title TEXT,
                 summary TEXT,
                 status TEXT,
                 assigned_tier TEXT,
                 payload JSON,
                 artifacts JSON,
                 rich_content_markdown TEXT,
                 created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
             );

             CREATE INDEX IF NOT EXISTS idx_system_outputs_workflow 
                 ON system_outputs(workflow_id, created_at);
             CREATE INDEX IF NOT EXISTS idx_system_outputs_tier 
                 ON system_outputs(assigned_tier, status);",
        )?;

        Ok(())
    }

    /// Enqueues a classified event into the database.
    pub fn enqueue(&self, event: &ClassifiedEvent) -> Result<()> {
        let record = TaskRecord::from_classified(event);
        self.enqueue_record(&record)
    }

    /// Inserts a task record into the queue.
    pub fn enqueue_record(&self, record: &TaskRecord) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;

        conn.execute(
            "INSERT INTO tasks (
                id, event_source, payload, tier, intent, status,
                target_output_path, requires_browser, worker_id,
                retry_count, max_retries, error_message, result_output,
                model_used, created_at, claimed_at, completed_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17)",
            params![
                record.id,
                record.event_source,
                record.payload,
                record.tier.as_str(),
                record.intent.as_str(),
                record.status.as_str(),
                record.target_output_path,
                if record.requires_browser { 1 } else { 0 },
                record.worker_id,
                record.retry_count,
                record.max_retries,
                record.error_message,
                record.result_output,
                record.model_used,
                record.created_at.to_rfc3339(),
                record.claimed_at.map(|t| t.to_rfc3339()),
                record.completed_at.map(|t| t.to_rfc3339()),
            ],
        )?;

        Ok(())
    }

    /// Atomically claims the next pending task for a given tier.
    pub fn claim_task(&self, tier: Tier, worker_id: &str) -> Result<Option<TaskRecord>> {
        let mut conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        // Find the oldest pending task for this tier
        let query_result: Option<String> = tx
            .query_row(
                "SELECT id FROM tasks 
                 WHERE tier = ?1 AND status = 'pending' 
                 ORDER BY created_at ASC 
                 LIMIT 1",
                params![tier.as_str()],
                |row| row.get(0),
            )
            .optional()?;

        let task_id = match query_result {
            Some(id) => id,
            None => {
                tx.rollback()?;
                return Ok(None);
            }
        };

        let now = Utc::now();
        let now_str = now.to_rfc3339();

        // Mark it as processing
        tx.execute(
            "UPDATE tasks 
             SET status = 'processing', 
                 claimed_at = ?1, 
                 worker_id = ?2 
             WHERE id = ?3",
            params![now_str, worker_id, task_id],
        )?;

        // Fetch full updated record
        let record = tx.query_row(
            "SELECT id, event_source, payload, tier, intent, status,
                    target_output_path, requires_browser, worker_id,
                    retry_count, max_retries, error_message, result_output,
                    model_used, created_at, claimed_at, completed_at
             FROM tasks WHERE id = ?1",
            params![task_id],
            Self::row_to_record,
        )?;

        tx.commit()?;
        Ok(Some(record))
    }

    /// Marks a task as successfully completed.
    pub fn complete_task(&self, id: &str, result: &str, model_used: &str) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;
        let now_str = Utc::now().to_rfc3339();

        let affected = conn.execute(
            "UPDATE tasks 
             SET status = 'completed', 
                 result_output = ?1, 
                 model_used = ?2, 
                 completed_at = ?3 
             WHERE id = ?4",
            params![result, model_used, now_str, id],
        )?;

        if affected == 0 {
            return Err(QueueError::NotFound(id.to_string()));
        }
        Ok(())
    }

    /// Marks a task as failed. If retry_count < max_retries, re-queues as pending.
    pub fn fail_task(&self, id: &str, error: &str) -> Result<TaskStatus> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;

        let (retry_count, max_retries): (u32, u32) = conn.query_row(
            "SELECT retry_count, max_retries FROM tasks WHERE id = ?1",
            params![id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )?;

        let (new_status, new_claimed_at, new_worker_id): (
            TaskStatus,
            Option<String>,
            Option<String>,
        ) = if retry_count + 1 >= max_retries {
            (TaskStatus::Failed, None, None)
        } else {
            (TaskStatus::Pending, None, None)
        };

        conn.execute(
            "UPDATE tasks 
             SET status = ?1, 
                 retry_count = retry_count + 1, 
                 error_message = ?2, 
                 claimed_at = ?3, 
                 worker_id = ?4 
             WHERE id = ?5",
            params![
                new_status.as_str(),
                error,
                new_claimed_at,
                new_worker_id,
                id
            ],
        )?;

        Ok(new_status)
    }

    /// Escalates a task to a higher tier and resets status to pending.
    pub fn escalate_task(&self, id: &str, next_tier: Tier, reason: &str) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;

        let affected = conn.execute(
            "UPDATE tasks 
             SET tier = ?1, 
                 status = 'pending', 
                 error_message = ?2, 
                 claimed_at = NULL, 
                 worker_id = NULL 
             WHERE id = ?3",
            params![next_tier.as_str(), reason, id],
        )?;

        if affected == 0 {
            return Err(QueueError::NotFound(id.to_string()));
        }

        info!("Task {} escalated to tier {}", id, next_tier);
        Ok(())
    }

    /// Fetches a task record by ID.
    pub fn get_task(&self, id: &str) -> Result<Option<TaskRecord>> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;

        conn.query_row(
            "SELECT id, event_source, payload, tier, intent, status,
                    target_output_path, requires_browser, worker_id,
                    retry_count, max_retries, error_message, result_output,
                    model_used, created_at, claimed_at, completed_at
             FROM tasks WHERE id = ?1",
            params![id],
            Self::row_to_record,
        )
        .optional()
        .map_err(QueueError::Sqlite)
    }

    /// Recovers tasks stranded in 'processing' state from previous process crashes or lease timeouts.
    pub fn recover_stranded_tasks(&self, lease_timeout_secs: u64) -> Result<usize> {
        let mut conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;
        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;

        let cutoff = Utc::now() - Duration::seconds(lease_timeout_secs as i64);
        let cutoff_str = cutoff.to_rfc3339();

        let mut stmt = tx.prepare(
            "SELECT id, retry_count, max_retries 
             FROM tasks 
             WHERE status = 'processing' 
               AND (claimed_at IS NULL OR claimed_at < ?1)",
        )?;

        let rows: Vec<(String, u32, u32)> = stmt
            .query_map(params![cutoff_str], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?
            .filter_map(std::result::Result::ok)
            .collect();
        drop(stmt);

        let recovered_count = rows.len();

        for (id, retry_count, max_retries) in rows {
            if retry_count + 1 >= max_retries {
                warn!(
                    "Task {} lease expired and exceeded max retries; marking failed",
                    id
                );
                tx.execute(
                    "UPDATE tasks 
                     SET status = 'failed', 
                         error_message = 'Worker crashed / lease expired (max retries reached)' 
                     WHERE id = ?1",
                    params![id],
                )?;
            } else {
                info!(
                    "Task {} lease expired; recovering back to pending (retry {})",
                    id,
                    retry_count + 1
                );
                tx.execute(
                    "UPDATE tasks 
                     SET status = 'pending', 
                         retry_count = retry_count + 1, 
                         claimed_at = NULL, 
                         worker_id = NULL,
                         error_message = 'Worker crashed / lease expired; recovered' 
                     WHERE id = ?1",
                    params![id],
                )?;
            }
        }

        tx.commit()?;
        Ok(recovered_count)
    }

    /// Returns task counts grouped by status.
    pub fn count_by_status(&self) -> Result<HashMap<String, u64>> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;
        let mut stmt = conn.prepare("SELECT status, count(*) FROM tasks GROUP BY status")?;

        let rows = stmt.query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, u64>(1)?))
        })?;

        let mut counts = HashMap::new();
        for item in rows {
            let (status, count) = item?;
            counts.insert(status, count);
        }
        Ok(counts)
    }

    /// Converts a rusqlite row to a `TaskRecord`.
    fn row_to_record(row: &rusqlite::Row) -> rusqlite::Result<TaskRecord> {
        let tier_str: String = row.get(3)?;
        let intent_str: String = row.get(4)?;
        let status_str: String = row.get(5)?;
        let requires_browser_int: i64 = row.get(7)?;
        let created_at_str: String = row.get(14)?;
        let claimed_at_str: Option<String> = row.get(15)?;
        let completed_at_str: Option<String> = row.get(16)?;

        let tier = tier_str.parse().unwrap_or(Tier::Tier1Local);
        let intent = intent_str.parse().unwrap_or(ActionIntent::General);
        let status = status_str.parse().unwrap_or(TaskStatus::Pending);

        let created_at = DateTime::parse_from_rfc3339(&created_at_str)
            .map(|dt| dt.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now());

        let claimed_at = claimed_at_str.and_then(|s| {
            DateTime::parse_from_rfc3339(&s)
                .map(|dt| dt.with_timezone(&Utc))
                .ok()
        });

        let completed_at = completed_at_str.and_then(|s| {
            DateTime::parse_from_rfc3339(&s)
                .map(|dt| dt.with_timezone(&Utc))
                .ok()
        });

        Ok(TaskRecord {
            id: row.get(0)?,
            event_source: row.get(1)?,
            payload: row.get(2)?,
            tier,
            intent,
            status,
            target_output_path: row.get(6)?,
            requires_browser: requires_browser_int != 0,
            worker_id: row.get(8)?,
            retry_count: row.get(9)?,
            max_retries: row.get(10)?,
            error_message: row.get(11)?,
            result_output: row.get(12)?,
            model_used: row.get(13)?,
            created_at,
            claimed_at,
            completed_at,
        })
    }

    /// Upserts a system output record (used by workflows like USPTO Patent Intelligence).
    pub fn upsert_system_output(&self, record: &SystemOutputRecord) -> Result<()> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;
        let payload_json = serde_json::to_string(&record.payload)?;
        let artifacts_json = serde_json::to_string(&record.artifacts)?;

        conn.execute(
            "INSERT INTO system_outputs (
                id, workflow_id, event_type, title, summary, status,
                assigned_tier, payload, artifacts, rich_content_markdown, created_at
             ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11)
             ON CONFLICT(id) DO UPDATE SET
                workflow_id = excluded.workflow_id,
                event_type = excluded.event_type,
                title = excluded.title,
                summary = excluded.summary,
                status = excluded.status,
                assigned_tier = excluded.assigned_tier,
                payload = excluded.payload,
                artifacts = excluded.artifacts,
                rich_content_markdown = excluded.rich_content_markdown",
            params![
                record.id,
                record.workflow_id,
                record.event_type,
                record.title,
                record.summary,
                record.status,
                record.assigned_tier,
                payload_json,
                artifacts_json,
                record.rich_content_markdown,
                record.created_at,
            ],
        )?;

        Ok(())
    }

    /// Lists system output records filtered by workflow and tier.
    pub fn list_system_outputs(
        &self,
        workflow_id: Option<&str>,
        tier: Option<&str>,
        limit: usize,
    ) -> Result<Vec<SystemOutputRecord>> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;
        let mut query = String::from(
            "SELECT id, workflow_id, event_type, title, summary, status,
                    assigned_tier, payload, artifacts, rich_content_markdown, created_at
             FROM system_outputs WHERE 1=1",
        );

        let mut params_vec: Vec<rusqlite::types::Value> = Vec::new();

        if let Some(wf) = workflow_id {
            query.push_str(" AND workflow_id = ?");
            params_vec.push(rusqlite::types::Value::Text(wf.to_string()));
        }

        if let Some(t) = tier {
            query.push_str(" AND assigned_tier = ?");
            params_vec.push(rusqlite::types::Value::Text(t.to_string()));
        }

        query.push_str(" ORDER BY created_at DESC LIMIT ?");
        params_vec.push(rusqlite::types::Value::Integer(limit as i64));

        let mut stmt = conn.prepare(&query)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(params_vec), |row| {
            Self::row_to_system_output(row)
        })?;

        let mut outputs = Vec::new();
        for r in rows {
            outputs.push(r?);
        }
        Ok(outputs)
    }

    /// Fetches a single system output by ID.
    pub fn get_system_output(&self, id: &str) -> Result<Option<SystemOutputRecord>> {
        let conn = self.conn.lock().map_err(|_| QueueError::LockPoisoned)?;

        conn.query_row(
            "SELECT id, workflow_id, event_type, title, summary, status,
                    assigned_tier, payload, artifacts, rich_content_markdown, created_at
             FROM system_outputs WHERE id = ?1",
            params![id],
            Self::row_to_system_output,
        )
        .optional()
        .map_err(QueueError::Sqlite)
    }

    /// Converts a rusqlite row to a `SystemOutputRecord`.
    fn row_to_system_output(row: &rusqlite::Row) -> rusqlite::Result<SystemOutputRecord> {
        let payload_str: String = row.get(7)?;
        let artifacts_str: String = row.get(8)?;

        let payload = serde_json::from_str(&payload_str).unwrap_or(serde_json::Value::Null);
        let artifacts = serde_json::from_str(&artifacts_str).unwrap_or(serde_json::Value::Null);

        Ok(SystemOutputRecord {
            id: row.get(0)?,
            workflow_id: row.get(1)?,
            event_type: row.get(2)?,
            title: row.get(3)?,
            summary: row.get(4)?,
            status: row.get(5)?,
            assigned_tier: row.get(6)?,
            payload,
            artifacts,
            rich_content_markdown: row.get(9)?,
            created_at: row.get(10)?,
        })
    }
}
