use crate::event::RawEvent;
use crate::listeners::EventListener;
use async_trait::async_trait;
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info};

pub struct StdinListener;

impl StdinListener {
    pub fn new() -> Self {
        Self
    }
}

impl Default for StdinListener {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl EventListener for StdinListener {
    fn name(&self) -> &str {
        "stdin"
    }

    async fn start(
        &self,
        tx: mpsc::Sender<RawEvent>,
        cancel_token: CancellationToken,
    ) -> anyhow::Result<()> {
        info!("Starting stdin listener");
        let stdin = tokio::io::stdin();
        let mut reader = BufReader::new(stdin);
        let mut line = String::new();

        while !cancel_token.is_cancelled() {
            tokio::select! {
                read_res = reader.read_line(&mut line) => {
                    match read_res {
                        Ok(0) => break, // EOF reached
                        Ok(_) => {
                            let content = line.trim().to_string();
                            line.clear();
                            if content.is_empty() {
                                continue;
                            }
                            debug!("Stdin listener read: {}", content);
                            let event = RawEvent::new("stdin", content);
                            let _ = tx.send(event).await;
                        }
                        Err(_) => break,
                    }
                }
                _ = cancel_token.cancelled() => break,
            }
        }

        info!("Stdin listener stopped");
        Ok(())
    }
}
