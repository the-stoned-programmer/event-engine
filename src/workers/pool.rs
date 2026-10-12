use crate::config::HotReloadConfig;
use crate::event::{ActionIntent, TaskRecord, Tier};
use crate::queue::{PersistentQueue, SystemOutputRecord};
use crate::sink::FileSink;
use crate::tools::ToolRegistry;
use crate::workers::client::{ChatMessage, LlmClient};
use crate::workers::escalation::EscalationManager;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, Semaphore};
use tokio::time::sleep;
use tracing::{error, info, warn};

pub struct Worker {
    pub worker_id: String,
    pub tier: Tier,
    pub queue: PersistentQueue,
    pub hot_config: Arc<HotReloadConfig>,
    pub llm_client: LlmClient,
    pub tools: ToolRegistry,
    pub ws_broadcast: Option<broadcast::Sender<String>>,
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
            ws_broadcast: None,
        }
    }

    pub fn with_broadcast(mut self, tx: broadcast::Sender<String>) -> Self {
        self.ws_broadcast = Some(tx);
        self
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
        let is_patent_task = task.event_source == "uspto_web_trigger"
            || task.payload.contains("USPTO")
            || task.payload.contains("Patent");

        let is_sam_task = task.event_source == "sam_web_trigger"
            || task.payload.contains("SAM.gov")
            || task.payload.contains("Solicitation")
            || task.payload.contains("W9124D")
            || task.payload.contains("70FA60")
            || task.payload.contains("N00024")
            || task.payload.contains("FA8726")
            || task.payload.contains("140D04");

        let is_hn_task = task.event_source == "hn_listener"
            || task.event_source == "hn_web_trigger"
            || task.payload.contains("Hacker News")
            || task.payload.contains("news.ycombinator.com");

        let system_prompt = if is_sam_task {
            format!(
                "You are an expert federal government contracting strategist and proposal director running on tier {} using model {}. Analyze this SAM.gov federal procurement opportunity.\n\n\
                FORMAT YOUR RESPONSE EXACTLY AS FOLLOWS:\n\
                Line 1: # HEADLINE: [A punchy, 8-12 word Wall Street Journal / Financial Times style news headline summarizing the opportunity]\n\
                Line 2: [A 1-2 sentence executive summary explaining what is being procured and why it matters]\n\n\
                Followed by exact markdown sections:\n\
                ## Scope & Objectives\n\
                ## Key Requirements & Eligibility\n\
                ## Action Plan",
                self.tier, tier_config.model
            )
        } else if is_patent_task {
            format!(
                "You are an expert patent attorney and commercial IP strategist running on tier {} using model {}. Analyze this utility patent that has entered or is entering the public domain.\n\n\
                FORMAT YOUR RESPONSE EXACTLY AS FOLLOWS:\n\
                Line 1: # HEADLINE: [A punchy, 8-12 word MIT Tech Review style news headline summarizing the breakthrough and commercial freedom to operate]\n\
                Line 2: [A 1-2 sentence executive summary explaining the innovation and immediate commercial potential]\n\n\
                Followed by exact markdown sections:\n\
                ## Core Innovation\n\
                ## Commercial Opportunity\n\
                ## Key Claims Breakdown",
                self.tier, tier_config.model
            )
        } else if is_hn_task {
            format!(
                "You are a principal technology analyst and startup investor running on tier {} using model {}. Analyze this trending Hacker News story.\n\n\
                FORMAT YOUR RESPONSE EXACTLY AS FOLLOWS:\n\
                Line 1: # HEADLINE: [A punchy, 8-12 word news headline capturing the core technical insight or industry controversy]\n\
                Line 2: [A 1-2 sentence executive summary explaining what happened and why developers/founders care]\n\n\
                Followed by exact markdown sections:\n\
                ## The Core Development\n\
                ## Industry Impact & Practical Takeaway\n\
                ## Community & Market Sentiment",
                self.tier, tier_config.model
            )
        } else {
            format!(
                "You are an expert AI assistant worker running on tier {} using model {}.\n\
                Begin with '# HEADLINE: [Concise 6-10 word headline]'\n\
                followed by your response.",
                self.tier, tier_config.model
            )
        };

        let messages = vec![
            ChatMessage::system(system_prompt),
            ChatMessage::user(augmented_prompt),
        ];

        // 3. Dispatch to LLM provider
        match self
            .llm_client
            .chat_completion(&tier_config, messages)
            .await
        {
            Ok(completion_text) => {
                let file_sink = FileSink::new(&engine_config.default_output_dir);
                if let Err(write_err) =
                    file_sink.write_result(&task, &completion_text, &tier_config.model)
                {
                    error!("Failed to write output: {}", write_err);
                    let _ = self
                        .queue
                        .fail_task(&task.id, &format!("Output write error: {}", write_err));
                    return;
                }

                // Complete task in SQLite queue
                if let Err(e) =
                    self.queue
                        .complete_task(&task.id, &completion_text, &tier_config.model)
                {
                    error!(
                        "Failed to mark task {} as completed in queue: {}",
                        task.id, e
                    );
                }

                // If this is a SAM.gov contract workflow task
                if is_sam_task {
                    let (sol_num, fallback_title, event_type) = Self::extract_sam_meta(&task);
                    let (headline, summary) =
                        Self::parse_headline_and_summary(&completion_text, &fallback_title);

                    let output_id =
                        format!("out-{}", sol_num.to_lowercase().replace(['/', ' '], "-"));

                    let sam_url = format!("https://sam.gov/opp/{}/view", sol_num);
                    let artifacts = serde_json::json!({
                        "sam_gov_url": sam_url,
                        "raw_title": fallback_title,
                        "attachments": [
                            {"title": "Solicitation Statement of Work.pdf", "url": format!("https://sam.gov/files/{}_sow.pdf", sol_num)},
                            {"title": "Section L & M Evaluation Criteria.docx", "url": format!("https://sam.gov/files/{}_eval.docx", sol_num)}
                        ],
                        "poc_email": "contracting.officer@agency.gov",
                        "naics_code": "541512",
                        "set_aside": "Total Small Business"
                    });

                    let record = SystemOutputRecord {
                        id: output_id.clone(),
                        workflow_id: "sam_gov_contracts".to_string(),
                        event_type,
                        title: headline.clone(),
                        summary: Some(summary),
                        status: "completed".to_string(),
                        assigned_tier: self.tier.as_str().to_string(),
                        payload: serde_json::json!({"solicitation_number": sol_num, "payload": task.payload}),
                        artifacts,
                        rich_content_markdown: Some(completion_text.clone()),
                        created_at: chrono::Utc::now().to_rfc3339(),
                    };

                    if let Err(e) = self.queue.upsert_system_output(&record) {
                        error!("Failed to upsert system output {}: {}", output_id, e);
                    } else {
                        info!(
                            "Saved SAM contract synthesis to system_outputs: {}",
                            output_id
                        );
                        if let Some(ref bcast) = self.ws_broadcast {
                            let frame = serde_json::json!({
                                "workflow_id": "sam_gov_contracts",
                                "action": "WORKER_COMPLETED",
                                "id": output_id,
                                "title": headline,
                                "assigned_tier": self.tier.as_str()
                            });
                            let _ = bcast.send(frame.to_string());
                        }
                    }
                }
                // If this is a patent workflow task, save to system_outputs & push via WebSocket
                else if is_patent_task {
                    let (patent_num, fallback_title, event_type) = Self::extract_patent_meta(&task);
                    let (headline, summary) =
                        Self::parse_headline_and_summary(&completion_text, &fallback_title);

                    let output_id = format!("out-{}", patent_num.to_lowercase().replace(' ', ""));
                    let google_url = format!("https://patents.google.com/patent/{}/en", patent_num);
                    let artifacts = serde_json::json!({
                        "google_patents": google_url,
                        "raw_title": fallback_title,
                        "uspto_url": "https://ppubs.uspto.gov/pubwebapp/static/pages/landing.html",
                        "ipc_codes": ["H01M", "G06F", "B64C"]
                    });

                    let record = SystemOutputRecord {
                        id: output_id.clone(),
                        workflow_id: "uspto_patents".to_string(),
                        event_type,
                        title: headline.clone(),
                        summary: Some(summary),
                        status: "completed".to_string(),
                        assigned_tier: self.tier.as_str().to_string(),
                        payload: serde_json::json!({"patent_number": patent_num, "payload": task.payload}),
                        artifacts,
                        rich_content_markdown: Some(completion_text.clone()),
                        created_at: chrono::Utc::now().to_rfc3339(),
                    };

                    if let Err(e) = self.queue.upsert_system_output(&record) {
                        error!("Failed to upsert system output {}: {}", output_id, e);
                    } else {
                        info!("Saved patent synthesis to system_outputs: {}", output_id);
                        if let Some(ref bcast) = self.ws_broadcast {
                            let frame = serde_json::json!({
                                "workflow_id": "uspto_patents",
                                "action": "WORKER_COMPLETED",
                                "id": output_id,
                                "title": headline,
                                "assigned_tier": self.tier.as_str()
                            });
                            let _ = bcast.send(frame.to_string());
                        }
                    }
                }
                // If this is a Hacker News workflow task, save to system_outputs & push via WebSocket
                else if is_hn_task {
                    let (hn_id, fallback_title, hn_url) = Self::extract_hn_meta(&task);
                    let (headline, summary) =
                        Self::parse_headline_and_summary(&completion_text, &fallback_title);

                    let output_id = format!("out-hn-{}", hn_id);
                    let hn_discussion_url =
                        format!("https://news.ycombinator.com/item?id={}", hn_id);
                    let artifacts = serde_json::json!({
                        "hn_url": hn_discussion_url,
                        "article_url": hn_url,
                        "raw_title": fallback_title,
                    });

                    let record = SystemOutputRecord {
                        id: output_id.clone(),
                        workflow_id: "hacker_news".to_string(),
                        event_type: "hn.story".to_string(),
                        title: headline.clone(),
                        summary: Some(summary),
                        status: "completed".to_string(),
                        assigned_tier: self.tier.as_str().to_string(),
                        payload: serde_json::json!({"hn_id": hn_id, "payload": task.payload}),
                        artifacts,
                        rich_content_markdown: Some(completion_text.clone()),
                        created_at: chrono::Utc::now().to_rfc3339(),
                    };

                    if let Err(e) = self.queue.upsert_system_output(&record) {
                        error!("Failed to upsert system output {}: {}", output_id, e);
                    } else {
                        info!(
                            "Saved Hacker News synthesis to system_outputs: {}",
                            output_id
                        );
                        if let Some(ref bcast) = self.ws_broadcast {
                            let frame = serde_json::json!({
                                "workflow_id": "hacker_news",
                                "action": "WORKER_COMPLETED",
                                "id": output_id,
                                "title": headline,
                                "assigned_tier": self.tier.as_str()
                            });
                            let _ = bcast.send(frame.to_string());
                        }
                    }
                }
            }
            Err(llm_err) => {
                let err_str = llm_err.to_string();
                warn!(
                    "Task {} failed on model {}: {}",
                    task.id, tier_config.model, err_str
                );

                // Check escalation
                if let Some(next_tier) =
                    EscalationManager::should_escalate(self.tier, &tier_config, &err_str)
                {
                    info!(
                        "Escalating task {} from {} to {}",
                        task.id, self.tier, next_tier
                    );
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

        info!(
            "Worker {} ({}) gracefully stopped",
            self.worker_id, self.tier
        );
    }

    /// Parses a headline and executive summary from model completion text.
    /// Supports "# HEADLINE: ...", "HEADLINE: ...", or uses fallback.
    fn parse_headline_and_summary(completion: &str, fallback_title: &str) -> (String, String) {
        let lines: Vec<&str> = completion
            .lines()
            .map(str::trim)
            .filter(|l| !l.is_empty())
            .collect();

        let mut headline = fallback_title.to_string();
        let mut summary = String::new();

        for (i, line) in lines.iter().enumerate() {
            let upper = line.to_uppercase();
            if upper.starts_with("# HEADLINE:") || upper.starts_with("HEADLINE:") {
                let clean = line
                    .trim_start_matches('#')
                    .trim()
                    .trim_start_matches("HEADLINE:")
                    .trim_start_matches("Headline:")
                    .trim_start_matches("headline:")
                    .trim();
                if !clean.is_empty() {
                    headline = clean.to_string();
                }

                // Look for next line as summary
                if let Some(next_line) = lines.get(i + 1) {
                    if !next_line.starts_with('#') {
                        summary = next_line.to_string();
                    }
                }
                break;
            }
        }

        if summary.is_empty() {
            summary = lines
                .iter()
                .find(|l| !l.starts_with('#'))
                .copied()
                .unwrap_or("Strategic analysis and intelligence report.")
                .to_string();
        }

        (headline, summary)
    }

    /// Extracts patent number, title, and event type from a patent task record.
    fn extract_patent_meta(task: &TaskRecord) -> (String, String, String) {
        let patent_num = task
            .payload
            .split_whitespace()
            .find(|w| {
                let clean = w.trim_matches(|c: char| !c.is_alphanumeric());
                clean.starts_with("US")
                    && clean.len() >= 8
                    && clean[2..].chars().all(|c| c.is_ascii_digit())
            })
            .map(|w| w.trim_matches(|c: char| !c.is_alphanumeric()).to_string())
            .unwrap_or_else(|| format!("US{}", &task.id.replace('-', "")[..8]));

        let title = if let Some(title_pos) = task.payload.find("Title: ") {
            let rem = &task.payload[title_pos + 7..];
            let end = rem.find('.').unwrap_or(rem.len().min(80));
            rem[..end].trim().to_string()
        } else {
            format!("{} - Public Domain Utility Patent", patent_num)
        };

        let event_type = if task.payload.to_lowercase().contains("expiring") {
            "patent.expiring_soon".to_string()
        } else {
            "patent.expired".to_string()
        };

        (patent_num, title, event_type)
    }

    /// Extracts solicitation number, title, and event type from a SAM.gov task record.
    fn extract_sam_meta(task: &TaskRecord) -> (String, String, String) {
        let sol_num = task
            .payload
            .split_whitespace()
            .find(|w| {
                let clean = w.trim_matches(|c: char| !c.is_alphanumeric() && c != '-');
                clean.len() >= 8
                    && clean.chars().any(|c| c.is_ascii_digit())
                    && clean.chars().any(|c| c.is_ascii_uppercase())
            })
            .map(|w| {
                w.trim_matches(|c: char| !c.is_alphanumeric() && c != '-')
                    .to_string()
            })
            .unwrap_or_else(|| format!("SOL-{}", &task.id.replace('-', "")[..8]));

        let title = if let Some(dash_pos) = task.payload.find(" - ") {
            let rem = &task.payload[dash_pos + 3..];
            let end = rem.find('.').unwrap_or(rem.len().min(90));
            format!("{} - {}", sol_num, rem[..end].trim())
        } else {
            format!("{} - Federal Contract Solicitation", sol_num)
        };

        let event_type = if task.payload.to_lowercase().contains("presolicitation")
            || task.payload.contains("Type: p")
        {
            "contract.presolicitation".to_string()
        } else {
            "contract.solicitation".to_string()
        };

        (sol_num, title, event_type)
    }

    /// Extracts story ID, title, and article URL from a Hacker News task record.
    fn extract_hn_meta(task: &TaskRecord) -> (String, String, String) {
        let hn_id = if let Some(pos) = task.payload.find("HN#") {
            let rem = &task.payload[pos + 3..];
            let end = rem.find(|c: char| !c.is_ascii_digit()).unwrap_or(rem.len());
            rem[..end].trim().to_string()
        } else {
            task.id.replace('-', "")[..8].to_string()
        };

        let title = if let Some(pos) = task.payload.find("Title: ") {
            let rem = &task.payload[pos + 7..];
            let end = rem
                .find('\n')
                .or_else(|| rem.find(". URL:"))
                .unwrap_or(rem.len().min(120));
            rem[..end].trim().to_string()
        } else {
            "Trending Hacker News Discussion".to_string()
        };

        let url = if let Some(pos) = task.payload.find("URL: ") {
            let rem = &task.payload[pos + 5..];
            let end = rem.find(|c: char| c.is_whitespace()).unwrap_or(rem.len());
            rem[..end].trim().to_string()
        } else {
            format!("https://news.ycombinator.com/item?id={}", hn_id)
        };

        (hn_id, title, url)
    }
}
