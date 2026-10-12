use clap::{Parser, Subcommand};
use event_engine::classifier::Classifier;
use event_engine::config::{EngineConfig, HotReloadConfig};
use event_engine::event::{ClassifiedEvent, RawEvent, Tier};
use event_engine::listeners::file::FileWatcherListener;
use event_engine::listeners::http::HttpWebhookListener;
use event_engine::listeners::socket::UnixSocketListener;
use event_engine::listeners::EventListener;
use event_engine::queue::PersistentQueue;
use event_engine::workers::Worker;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[derive(Parser, Debug)]
#[command(
    name = "event-engine",
    author = "toppenheimer",
    version = "0.1.0",
    about = "Event-driven hot-swappable model engine with Ollaya classification and tiered workers"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Runs the coordinator: ingests events, classifies via Ollaya, enqueues to SQLite.
    Coordinator {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// Runs a worker pool for a specific tier.
    Worker {
        #[arg(short, long)]
        tier: String,

        #[arg(short, long)]
        worker_id: Option<String>,

        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// Runs coordinator and all tiered worker pools concurrently in one process.
    All {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// Enqueues a single event directly into the queue.
    Enqueue {
        #[arg(short, long)]
        payload: String,

        #[arg(short, long)]
        output: Option<String>,

        #[arg(short, long)]
        tier: Option<String>,

        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
    /// Shows queue task metrics and status.
    Status {
        #[arg(short, long, default_value = "config.toml")]
        config: PathBuf,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    event_engine::config::load_env_files();

    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();
    let cancel_token = CancellationToken::new();

    // Setup Ctrl+C handler
    let cancel_clone = cancel_token.clone();
    tokio::spawn(async move {
        if let Ok(()) = tokio::signal::ctrl_c().await {
            info!("Received shutdown signal (Ctrl+C)");
            cancel_clone.cancel();
        }
    });

    match cli.command {
        Commands::Coordinator { config } => {
            run_coordinator(&config, None, cancel_token).await?;
        }
        Commands::Worker {
            tier,
            worker_id,
            config,
        } => {
            let tier: Tier = tier.parse().map_err(|e: String| anyhow::anyhow!(e))?;
            run_worker(tier, worker_id, &config, cancel_token).await?;
        }
        Commands::All { config } => {
            run_all(&config, cancel_token).await?;
        }
        Commands::Enqueue {
            payload,
            output,
            tier,
            config,
        } => {
            run_enqueue(&payload, output, tier, &config).await?;
        }
        Commands::Status { config } => {
            run_status(&config).await?;
        }
    }

    Ok(())
}

fn load_or_init_config(path: &Path) -> anyhow::Result<Arc<HotReloadConfig>> {
    if !path.exists() {
        info!("Config file {:?} does not exist; creating default", path);
        let default_config = EngineConfig::default();
        std::fs::write(path, default_config.to_toml()?)?;
    }
    let hot = HotReloadConfig::load_and_watch(path)?;
    Ok(Arc::new(hot))
}

async fn run_coordinator(
    config_path: &Path,
    ws_broadcast: Option<tokio::sync::broadcast::Sender<String>>,
    cancel_token: CancellationToken,
) -> anyhow::Result<()> {
    let hot_config = load_or_init_config(config_path)?;
    let initial_config = hot_config.get();

    let queue = PersistentQueue::open(&initial_config.db_path)?;
    info!(
        "Persistent SQLite queue opened at {:?}",
        initial_config.db_path
    );

    // Startup recovery of stranded tasks
    let recovered = queue.recover_stranded_tasks(initial_config.lease_timeout_secs)?;
    if recovered > 0 {
        info!("Recovered {} stranded tasks from previous run", recovered);
    }

    let classifier = Arc::new(Classifier::new(&initial_config.classifier));
    let (event_tx, mut event_rx) = mpsc::channel::<RawEvent>(256);

    // 1. Start File Watcher Listener
    let file_listener = FileWatcherListener::new(&initial_config.inbox_dir);
    let tx_file = event_tx.clone();
    let cancel_file = cancel_token.clone();
    tokio::spawn(async move {
        if let Err(e) = file_listener.start(tx_file, cancel_file).await {
            error!("File watcher error: {}", e);
        }
    });

    // 2. Start HTTP Webhook & Web UI Listener
    let mut http_listener =
        HttpWebhookListener::new(initial_config.http_port).with_queue(queue.clone());
    if let Some(bcast) = ws_broadcast {
        http_listener.ws_broadcast = bcast;
    }
    let tx_http = event_tx.clone();
    let cancel_http = cancel_token.clone();
    tokio::spawn(async move {
        if let Err(e) = http_listener.start(tx_http, cancel_http).await {
            error!("HTTP webhook error: {}", e);
        }
    });

    // 3. Start Unix Domain Socket Listener
    let socket_listener = UnixSocketListener::new(&initial_config.socket_path);
    let tx_socket = event_tx.clone();
    let cancel_socket = cancel_token.clone();
    tokio::spawn(async move {
        if let Err(e) = socket_listener.start(tx_socket, cancel_socket).await {
            error!("Unix socket error: {}", e);
        }
    });

    info!("Event Engine Coordinator is running. Press Ctrl+C to stop.");

    // Event Ingestion & Classification loop
    while !cancel_token.is_cancelled() {
        tokio::select! {
            Some(raw_event) = event_rx.recv() => {
                let classifier = classifier.clone();
                let queue = queue.clone();
                tokio::spawn(async move {
                    let classified: ClassifiedEvent = classifier.classify(&raw_event).await;
                    info!(
                        "Classified event {} -> {} (intent: {})",
                        classified.id, classified.tier, classified.intent
                    );
                    if let Err(e) = queue.enqueue(&classified) {
                        error!("Failed to enqueue event {}: {}", classified.id, e);
                    }
                });
            }
            _ = cancel_token.cancelled() => break,
        }
    }

    info!("Coordinator stopped");
    Ok(())
}

async fn run_worker(
    tier: Tier,
    worker_id: Option<String>,
    config_path: &Path,
    cancel_token: CancellationToken,
) -> anyhow::Result<()> {
    let hot_config = load_or_init_config(config_path)?;
    let initial_config = hot_config.get();

    let queue = PersistentQueue::open(&initial_config.db_path)?;
    let id = worker_id.unwrap_or_else(|| format!("worker-{}-{}", tier, std::process::id()));

    let worker = Worker::new(id, tier, queue, hot_config);
    worker.run_loop(cancel_token).await;
    Ok(())
}

async fn run_all(config_path: &Path, cancel_token: CancellationToken) -> anyhow::Result<()> {
    let hot_config = load_or_init_config(config_path)?;
    let initial_config = hot_config.get();

    let queue = PersistentQueue::open(&initial_config.db_path)?;
    let _ = queue.recover_stranded_tasks(initial_config.lease_timeout_secs)?;

    // Shared WebSocket broadcast hub for all workers and Web UI
    let (ws_tx, _) = tokio::sync::broadcast::channel(1024);

    // Spawn Coordinator in background
    let config_path_owned = config_path.to_path_buf();
    let cancel_coord = cancel_token.clone();
    let ws_tx_coord = ws_tx.clone();
    tokio::spawn(async move {
        let _ = run_coordinator(&config_path_owned, Some(ws_tx_coord), cancel_coord).await;
    });

    // Spawn workers for each tier with WebSocket broadcast attached
    for tier in [Tier::Tier1Local, Tier::Tier2Fast, Tier::Tier3Heavy] {
        let w_id = format!("local-worker-{}", tier);
        let worker = Worker::new(w_id, tier, queue.clone(), hot_config.clone())
            .with_broadcast(ws_tx.clone());
        let cancel_w = cancel_token.clone();
        tokio::spawn(async move {
            worker.run_loop(cancel_w).await;
        });
    }

    info!("Event Engine running in 'All' mode (Coordinator + Tiers 1-3 Workers). Press Ctrl+C to stop.");
    cancel_token.cancelled().await;
    Ok(())
}

async fn run_enqueue(
    payload: &str,
    output: Option<String>,
    tier: Option<String>,
    config_path: &Path,
) -> anyhow::Result<()> {
    let hot_config = load_or_init_config(config_path)?;
    let initial_config = hot_config.get();
    let queue = PersistentQueue::open(&initial_config.db_path)?;

    let mut raw = RawEvent::new("cli_enqueue", payload);
    if let Some(out) = output {
        raw = raw.with_output_path(out);
    }

    let classified = if let Some(t_str) = tier {
        let t: Tier = t_str.parse().map_err(|e: String| anyhow::anyhow!(e))?;
        ClassifiedEvent {
            id: raw.id.clone(),
            raw_event: raw,
            tier: t,
            intent: event_engine::event::ActionIntent::General,
            confidence: 1.0,
            requires_browser: false,
            reasoning: Some("cli_tier_flag".to_string()),
        }
    } else {
        let classifier = Classifier::new(&initial_config.classifier);
        classifier.classify(&raw).await
    };

    queue.enqueue(&classified)?;
    println!(
        "Enqueued task {} -> tier: {}, intent: {}",
        classified.id, classified.tier, classified.intent
    );
    Ok(())
}

async fn run_status(config_path: &Path) -> anyhow::Result<()> {
    let hot_config = load_or_init_config(config_path)?;
    let initial_config = hot_config.get();
    let queue = PersistentQueue::open(&initial_config.db_path)?;

    let counts = queue.count_by_status()?;
    println!("=== Event Engine Queue Status ===");
    for (status, count) in &counts {
        println!("  {:<12}: {}", status, count);
    }
    if counts.is_empty() {
        println!("  (No tasks currently in queue)");
    }
    Ok(())
}
