use crate::config::HotReloadConfig;
use crate::event::{ActionIntent, TaskRecord, Tier};
use crate::queue::PersistentQueue;
use crate::tools::ToolRegistry;
use crate::workers::client::{ChatMessage, LlmClient};
use crate::workers::escalation::EscalationManager;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::time::sleep;
use tracing::{error, info, warn};

pub struct Worker {
    pub worker_id: String,
    pub tier: Tier,
    pub queue: PersistentQueue,
    pub hot_config: Arc<HotReloadConfig>,
    pub llm_client: LlmClient,
    pub tools: ToolRegistry,
}

impl Worker {
    pub fn new(
        worker_id: impl Into<String>,
        tier: Tier,
        queue: PersistentQueue,
        hot_config: Arc<HotReloadConfig>,
    ) -> Self {
        Self {
            worker_id: worker_id.into(),
            tier,
            queue,
            hot_config,
            llm_client: LlmClient::new(),
            tools: ToolRegistry::new(),
        }
    }

    /// Processes a single task if available in the queue. Returns true if a task was processed.
    pub async fn process_next_task(&self) -> bool {
        let task = match self.queue.claim_task(self.tier, &self.worker_id) {
            Ok(Some(task)) => task,
            Ok(None) => return false,
            Err(e) => {
                error!("Worker {} failed to claim task: {}", self.worker_id, e);
                return false;
            }
        };

        info!(
            "Worker {} ({}) claimed task {} (intent: {})",
            self.worker_id, self.tier, task.id, task.intent
        );

        self.execute_task(task).await;
        true
    }

    /// Executes the full processing pipeline for a claimed task.
    pub async fn execute_task(&self, task: TaskRecord) {
        // Read the latest configuration dynamically (hot-swap in action!)
        let engine_config = self.hot_config.get();
        let tier_config = engine_config.tiers.get(&self.tier).clone();

        // 1. Pre-processing: If web scraping intent, fetch and extract content first
        let augmented_prompt = if task.intent == ActionIntent::WebScrape {
            self.preprocess_web_scrape(&task).await
        } else {
            task.payload.clone()
        };

        // 2. Build LLM chat messages
        let system_prompt = format!(
            "You are an expert AI assistant worker running on tier {} using model {}. Complete the following task accurately and concisely.",
            self.tier, tier_config.model
        );
        let messages = vec![
            ChatMessage::system(system_prompt),
            ChatMessage::user(augmented_prompt),
        ];

        // 3. Dispatch to LLM provider
        match self.llm_client.chat_completion(&tier_config, messages).await {
            Ok(completion_text) => {
                // Determine output destination path
                let output_path = match &task.target_output_path {
                    Some(custom) => PathBuf::from(custom),
                    None => engine_config
                        .default_output_dir
                        .join(format!("{}.txt", task.id)),
                };

                // Write file to target path
                if let Some(parent) = output_path.parent() {
                    let _ = std::fs::create_dir_all(parent);
                }

                if let Err(write_err) = std::fs::write(&output_path, &completion_text) {
                    error!("Failed to write output to {:?}: {}", output_path, write_err);
                    let _ = self.queue.fail_task(&task.id, &format!("Output write error: {}", write_err));
                    return;
                }

                // Complete task in SQLite queue
                if let Err(e) = self.queue.complete_task(&task.id, &completion_text, &tier_config.model) {
                    error!("Failed to mark task {} as completed in queue: {}", task.id, e);
                }

                // Log required success notification
                println!(
                    "Success: event {} processed by {} ({}), written to {}",
                    task.id,
                    tier_config.model,
                    self.tier,
                    output_path.display()
                );
            }
            Err(llm_err) => {
                let err_str = llm_err.to_string();
                warn!("Task {} failed on model {}: {}", task.id, tier_config.model, err_str);

                // Check escalation
                if let Some(next_tier) = EscalationManager::should_escalate(self.tier, &tier_config, &err_str) {
                    info!("Escalating task {} from {} to {}", task.id, self.tier, next_tier);
                    if let Err(e) = self.queue.escalate_task(&task.id, next_tier, &err_str) {
                        error!("Failed to record escalation for {}: {}", task.id, e);
                    }
                } else {
                    if let Err(e) = self.queue.fail_task(&task.id, &err_str) {
                        error!("Failed to fail task {}: {}", task.id, e);
                    }
                }
            }
        }
    }

    /// Pre-processes web scraping: extracts URL, runs two-stage scraper, returns enriched prompt.
    async fn preprocess_web_scrape(&self, task: &TaskRecord) -> String {
        // Extract URL from payload
        let url_opt = task
            .payload
            .split_whitespace()
            .find(|word| word.starts_with("http://") || word.starts_with("https://"))
            .map(|u| u.trim_matches(&[',', '.', ';', '"', '\''][..]));

        match url_opt {
            Some(url) => {
                info!("Pre-processing web scrape for URL: {}", url);
                match self.tools.scraper.scrape(url, task.requires_browser).await {
                    Ok(scrape_result) => {
                        format!(
                            "User Request:\n{}\n\n=== Scraped Web Page Content ({}) ===\nTitle: {}\n\n{}",
                            task.payload,
                            match scrape_result.stage {
                                crate::tools::ScrapeStage::Lightweight => "Lightweight Stage 1",
                                crate::tools::ScrapeStage::Playwright => "Playwright Stage 2",
                            },
                            scrape_result.title.unwrap_or_else(|| "Untitled".to_string()),
                            scrape_result.markdown
                        )
                    }
                    Err(e) => {
                        warn!("Web scraping failed ({}); proceeding with raw prompt", e);
                        task.payload.clone()
                    }
                }
            }
            None => task.payload.clone(),
        }
    }

    /// Runs the worker loop continuously with bounded concurrency.
    pub async fn run_loop(&self, cancel_token: tokio_util::sync::CancellationToken) {
        let concurrency = self.hot_config.get().tiers.get(&self.tier).concurrency;
        let semaphore = Arc::new(Semaphore::new(concurrency));

        info!(
            "Worker {} running for tier {} with concurrency {}",
            self.worker_id, self.tier, concurrency
        );

        while !cancel_token.is_cancelled() {
            let permit = match semaphore.clone().try_acquire_owned() {
                Ok(permit) => permit,
                Err(_) => {
                    // All concurrency slots full, wait briefly
                    sleep(Duration::from_millis(50)).await;
                    continue;
                }
            };

            let had_task = self.process_next_task().await;
            drop(permit);

            if !had_task {
                // Queue was empty, back off briefly
                tokio::select! {
                    _ = sleep(Duration::from_millis(200)) => {}
                    _ = cancel_token.cancelled() => break,
                }
            }
        }

        info!("Worker {} ({}) gracefully stopped", self.worker_id, self.tier);
    }
}
