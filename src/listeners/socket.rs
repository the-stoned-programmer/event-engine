use crate::event::RawEvent;
use crate::listeners::EventListener;
use async_trait::async_trait;
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::UnixListener;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info};

pub struct UnixSocketListener {
    socket_path: PathBuf,
}

impl UnixSocketListener {
    pub fn new(path: impl AsRef<Path>) -> Self {
        Self {
            socket_path: path.as_ref().to_path_buf(),
        }
    }
}

#[async_trait]
impl EventListener for UnixSocketListener {
    fn name(&self) -> &str {
        "unix_socket"
    }

    async fn start(
        &self,
        tx: mpsc::Sender<RawEvent>,
        cancel_token: CancellationToken,
    ) -> anyhow::Result<()> {
        if self.socket_path.exists() {
            let _ = std::fs::remove_file(&self.socket_path);
        }

        if let Some(parent) = self.socket_path.parent() {
            let _ = std::fs::create_dir_all(parent);
        }

        info!(
            "Starting Unix domain socket listener at {:?}",
            self.socket_path
        );
        let listener = UnixListener::bind(&self.socket_path)?;

        while !cancel_token.is_cancelled() {
            tokio::select! {
                accept_res = listener.accept() => {
                    match accept_res {
                        Ok((stream, _)) => {
                            let tx_clone = tx.clone();
                            tokio::spawn(async move {
                                let mut reader = BufReader::new(stream);
                                let mut line = String::new();
                                while let Ok(n) = reader.read_line(&mut line).await {
                                    if n == 0 {
                                        break;
                                    }
                                    let content = line.trim().to_string();
                                    line.clear();
                                    if content.is_empty() {
                                        continue;
                                    }

                                    debug!("Unix socket received message: {}", content);
                                    let raw_event = if let Ok(json_val) = serde_json::from_str::<serde_json::Value>(&content) {
                                        let payload = json_val
                                            .get("payload")
                                            .and_then(|v| v.as_str())
                                            .unwrap_or(&content)
                                            .to_string();

                                        let target = json_val
                                            .get("target_output_path")
                                            .and_then(|v| v.as_str())
                                            .map(ToString::to_string);

                                        let mut ev = RawEvent::new("unix_socket", payload).with_metadata(json_val);
                                        if let Some(t) = target {
                                            ev = ev.with_output_path(t);
                                        }
                                        ev
                                    } else {
                                        RawEvent::new("unix_socket", content)
                                    };

                                    let _ = tx_clone.send(raw_event).await;
                                }
                            });
                        }
                        Err(e) => {
                            error!("Error accepting Unix socket connection: {}", e);
                        }
                    }
                }
                _ = cancel_token.cancelled() => break,
            }
        }

        let _ = std::fs::remove_file(&self.socket_path);
        info!("Unix socket listener stopped");
        Ok(())
    }
}
