pub mod file;
pub mod http;
pub mod socket;
pub mod stdin;

pub use file::FileWatcherListener;
pub use http::HttpWebhookListener;
pub use socket::UnixSocketListener;
pub use stdin::StdinListener;

use crate::event::RawEvent;
use async_trait::async_trait;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

/// Pluggable event listener interface.
#[async_trait]
pub trait EventListener: Send + Sync {
    /// Identifier for this listener.
    fn name(&self) -> &str;

    /// Starts the listener, piping incoming RawEvents into `tx` until `cancel_token` is tripped.
    async fn start(
        &self,
        tx: mpsc::Sender<RawEvent>,
        cancel_token: CancellationToken,
    ) -> anyhow::Result<()>;
}
