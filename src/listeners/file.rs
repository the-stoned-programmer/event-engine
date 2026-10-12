use crate::event::RawEvent;
use crate::listeners::EventListener;
use async_trait::async_trait;
use notify::{Event, EventKind, RecursiveMode, Watcher};
use std::path::{Path, PathBuf};
use std::sync::mpsc as std_mpsc;
use std::time::Duration;
use tokio::sync::mpsc;
use tokio::time::sleep;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

pub struct FileWatcherListener {
    inbox_dir: PathBuf,
}

impl FileWatcherListener {
    pub fn new(inbox_dir: impl AsRef<Path>) -> Self {
        Self {
            inbox_dir: inbox_dir.as_ref().to_path_buf(),
        }
    }
}

#[async_trait]
impl EventListener for FileWatcherListener {
    fn name(&self) -> &str {
        "file_watcher"
    }

    async fn start(
        &self,
        tx: mpsc::Sender<RawEvent>,
        cancel_token: CancellationToken,
    ) -> anyhow::Result<()> {
        let _ = std::fs::create_dir_all(&self.inbox_dir);
        info!("Starting file watcher listener on {:?}", self.inbox_dir);

        let (sync_tx, sync_rx) = std_mpsc::channel();
        let mut watcher = notify::recommended_watcher(move |res: notify::Result<Event>| {
            if let Ok(event) = res {
                let _ = sync_tx.send(event);
            }
        })?;

        watcher.watch(&self.inbox_dir, RecursiveMode::NonRecursive)?;

        while !cancel_token.is_cancelled() {
            // Check for notifications
            while let Ok(event) = sync_rx.try_recv() {
                match event.kind {
                    EventKind::Create(_) | EventKind::Modify(_) | EventKind::Any => {
                        for path in event.paths {
                            if !path.is_file() {
                                continue;
                            }
                            let filename = path
                                .file_name()
                                .and_then(|n| n.to_str())
                                .unwrap_or_default();
                            if filename.starts_with('.') || filename.ends_with(".tmp") {
                                continue;
                            }

                            // Give the writer a brief moment to finish writing
                            sleep(Duration::from_millis(50)).await;

                            match std::fs::read_to_string(&path) {
                                Ok(content) => {
                                    let content = content.trim().to_string();
                                    if content.is_empty() {
                                        continue;
                                    }

                                    debug!("File watcher ingested file: {:?}", path);

                                    // Check if content is structured JSON
                                    let raw_event = if let Ok(json_val) =
                                        serde_json::from_str::<serde_json::Value>(&content)
                                    {
                                        let payload = json_val
                                            .get("payload")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or(&content)
                                            .to_string();

                                        let target_path = json_val
                                            .get("target_output_path")
                                            .and_then(|v| v.as_str())
                                            .map(ToString::to_string);

                                        let mut event = RawEvent::new("file_watcher", payload)
                                            .with_metadata(json_val);
                                        if let Some(target) = target_path {
                                            event = event.with_output_path(target);
                                        }
                                        event
                                    } else {
                                        RawEvent::new("file_watcher", content)
                                    };

                                    let _ = tx.send(raw_event).await;
                                }
                                Err(e) => {
                                    error!("Failed to read watched file {:?}: {}", path, e);
                                }
                            }
                        }
                    }
                    _ => {}
                }
            }

            tokio::select! {
                _ = sleep(Duration::from_millis(100)) => {}
                _ = cancel_token.cancelled() => break,
            }
        }

        info!("File watcher listener stopped");
        Ok(())
    }
}
