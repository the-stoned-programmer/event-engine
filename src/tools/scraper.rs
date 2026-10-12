use htmd::HtmlToMarkdown;
use reqwest::header::{HeaderMap, HeaderValue, USER_AGENT};
use reqwest::Client;
use scraper::{Html, Selector};
use serde::{Deserialize, Serialize};
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::process::Command;
use tracing::{debug, info, warn};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ScrapeStage {
    Lightweight,
    Playwright,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScrapeResult {
    pub stage: ScrapeStage,
    pub url: String,
    pub title: Option<String>,
    pub markdown: String,
}

#[derive(Debug, thiserror::Error)]
pub enum ScraperError {
    #[error("HTTP request error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Playwright execution error: {0}")]
    Playwright(String),
    #[error("Both Stage 1 and Stage 2 failed: {0}")]
    AllFailed(String),
}

pub type Result<T> = std::result::Result<T, ScraperError>;

#[derive(Clone)]
pub struct TwoStageScraper {
    http_client: Client,
    converter: Arc<HtmlToMarkdown>,
    playwright_timeout_secs: u64,
}

impl Default for TwoStageScraper {
    fn default() -> Self {
        Self::new(30)
    }
}

impl TwoStageScraper {
    pub fn new(playwright_timeout_secs: u64) -> Self {
        let mut headers = HeaderMap::new();
        headers.insert(
            USER_AGENT,
            HeaderValue::from_static(
                "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/122.0.0.0 Safari/537.36",
            ),
        );

        let http_client = Client::builder()
            .timeout(Duration::from_secs(15))
            .default_headers(headers)
            .redirect(reqwest::redirect::Policy::limited(5))
            .build()
            .unwrap_or_default();

        let converter = HtmlToMarkdown::builder()
            .skip_tags(vec!["script", "style", "nav", "svg", "noscript"])
            .build();

        Self {
            http_client,
            converter: Arc::new(converter),
            playwright_timeout_secs,
        }
    }

    /// Primary entry point: tries Stage 1 (lightweight) first; if insufficient or force_browser=true, escalates to Stage 2 (Playwright).
    pub async fn scrape(&self, url: &str, force_browser: bool) -> Result<ScrapeResult> {
        if force_browser {
            info!(
                "Force browser specified; executing Stage 2 (Playwright) directly for {}",
                url
            );
            return self.scrape_stage2_playwright(url).await;
        }

        debug!("Executing Stage 1 (Lightweight) for {}", url);
        match self.scrape_stage1_lightweight(url).await {
            Ok(result) => {
                // Check if Stage 1 content is rich enough or if dynamic JS is required
                if Self::is_content_sufficient(&result.markdown) {
                    info!(
                        "Stage 1 (Lightweight) succeeded for {} ({} chars extracted)",
                        url,
                        result.markdown.len()
                    );
                    return Ok(result);
                }
                warn!(
                    "Stage 1 yielded minimal/blocked content ({} chars); escalating to Stage 2 (Playwright) for {}",
                    result.markdown.len(),
                    url
                );
            }
            Err(e) => {
                warn!(
                    "Stage 1 failed ({}); escalating to Stage 2 (Playwright) for {}",
                    e, url
                );
            }
        }

        // Stage 2: Heavy Playwright scraper
        self.scrape_stage2_playwright(url).await
    }

    /// Stage 1: Reqwest fetch + HTML parsing + Markdown extraction.
    pub async fn scrape_stage1_lightweight(&self, url: &str) -> Result<ScrapeResult> {
        let resp = self.http_client.get(url).send().await?;
        let status = resp.status();

        if !status.is_success() {
            return Err(ScraperError::Http(resp.error_for_status().unwrap_err()));
        }

        let html_content = resp.text().await?;
        let (title, markdown) = self.clean_and_convert_html(&html_content);

        Ok(ScrapeResult {
            stage: ScrapeStage::Lightweight,
            url: url.to_string(),
            title,
            markdown,
        })
    }

    /// Stage 2: Headless Playwright browser runner.
    pub async fn scrape_stage2_playwright(&self, url: &str) -> Result<ScrapeResult> {
        // Node.js script executed with Playwright
        let node_script = r#"
const { chromium } = require('playwright');
(async () => {
  const url = process.argv[2];
  let browser;
  try {
    browser = await chromium.launch({ headless: true });
    const page = await browser.newPage();
    await page.goto(url, { waitUntil: 'networkidle', timeout: 25000 }).catch(async () => {
      // Fallback if networkidle times out
      await page.waitForLoadState('domcontentloaded');
    });
    const title = await page.title();
    const html = await page.content();
    console.log(JSON.stringify({ title, html }));
  } catch (err) {
    console.error(err.message);
    process.exit(1);
  } finally {
    if (browser) await browser.close();
  }
})();
"#;

        // Try node with script
        let child = Command::new("node")
            .arg("-e")
            .arg(node_script)
            .arg(url)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .map_err(|e| {
                ScraperError::Playwright(format!("Failed to spawn node for Playwright: {}", e))
            })?;

        let timeout = Duration::from_secs(self.playwright_timeout_secs);
        let output = tokio::time::timeout(timeout, child.wait_with_output())
            .await
            .map_err(|_| {
                ScraperError::Playwright(format!(
                    "Playwright timed out after {}s",
                    self.playwright_timeout_secs
                ))
            })?
            .map_err(|e| ScraperError::Playwright(format!("Playwright process error: {}", e)))?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(ScraperError::Playwright(format!(
                "Playwright returned exit error: {}",
                stderr.trim()
            )));
        }

        let stdout = String::from_utf8_lossy(&output.stdout);
        let parsed: serde_json::Value = serde_json::from_str(stdout.trim()).map_err(|e| {
            ScraperError::Playwright(format!("Failed to parse Playwright JSON output: {}", e))
        })?;

        let raw_title = parsed
            .get("title")
            .and_then(|v| v.as_str())
            .map(ToString::to_string);
        let raw_html = parsed
            .get("html")
            .and_then(|v| v.as_str())
            .unwrap_or_default();

        let (title, markdown) = self.clean_and_convert_html(raw_html);
        let final_title = title.or(raw_title);

        Ok(ScrapeResult {
            stage: ScrapeStage::Playwright,
            url: url.to_string(),
            title: final_title,
            markdown,
        })
    }

    /// Cleans HTML and extracts page title and markdown text.
    pub fn clean_and_convert_html(&self, html: &str) -> (Option<String>, String) {
        let document = Html::parse_document(html);
        let title_selector = Selector::parse("title").ok();
        let title = title_selector.and_then(|sel| {
            document
                .select(&sel)
                .next()
                .map(|el| el.text().collect::<Vec<_>>().join(" ").trim().to_string())
        });

        let markdown = match self.converter.convert(html) {
            Ok(md) => md.trim().to_string(),
            Err(_) => {
                // Fallback to bare text extraction if markdown conversion fails
                document
                    .root_element()
                    .text()
                    .collect::<Vec<_>>()
                    .join(" ")
                    .trim()
                    .to_string()
            }
        };

        (title, markdown)
    }

    /// Heuristic to detect whether extracted content is sufficient or a JS blocker/splash screen.
    fn is_content_sufficient(text: &str) -> bool {
        if text.len() < 80 {
            return false;
        }

        let lower = text.to_lowercase();
        let blocker_phrases = [
            "enable javascript",
            "please enable js",
            "checking your browser",
            "verify you are human",
            "cloudflare",
            "access denied",
            "403 forbidden",
            "security verification",
        ];

        !blocker_phrases.iter().any(|&phrase| lower.contains(phrase))
    }
}
