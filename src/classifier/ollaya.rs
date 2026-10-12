use crate::config::ClassifierConfig;
use crate::event::{ActionIntent, RawEvent, Tier};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::time::Duration;
use tracing::debug;

#[derive(Debug, thiserror::Error)]
pub enum OllayaError {
    #[error("HTTP request error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("Ollaya API error ({status}): {message}")]
    Api { status: u16, message: String },
    #[error("Deserialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    #[error("Missing or malformed answer in Ollaya response: {0}")]
    MissingAnswer(String),
}

pub type Result<T> = std::result::Result<T, OllayaError>;

#[derive(Debug, Clone, Serialize)]
struct DecideRequest<'a> {
    model: &'a str,
    state: &'a str,
    questions: HashMap<&'static str, QuestionSpec>,
}

#[derive(Debug, Clone, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum QuestionSpec {
    Choice {
        instructions: &'static str,
        criteria: HashMap<&'static str, &'static str>,
    },
    Noul {
        instructions: &'static str,
    },
}

#[derive(Debug, Clone, Deserialize)]
pub struct DecideResponse {
    pub model: String,
    pub answers: HashMap<String, Answer>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum Answer {
    Choice {
        choice: String,
        confidence: Option<f64>,
        probabilities: Option<HashMap<String, f64>>,
    },
    Score {
        score: f64,
        confidence: Option<f64>,
    },
    Noul {
        noul: f64,
    },
}

pub struct OllayaClassification {
    pub tier: Tier,
    pub intent: ActionIntent,
    pub confidence: f64,
    pub requires_browser: bool,
    pub raw_model: String,
}

#[derive(Clone)]
pub struct OllayaClient {
    client: Client,
    base_url: String,
    model: String,
    timeout: Duration,
}

impl OllayaClient {
    pub fn new(config: &ClassifierConfig) -> Self {
        let timeout = Duration::from_millis(config.timeout_ms);
        let client = Client::builder()
            .timeout(timeout)
            .build()
            .unwrap_or_default();

        Self {
            client,
            base_url: config.ollaya_url.trim_end_matches('/').to_string(),
            model: config.model.clone(),
            timeout,
        }
    }

    pub fn with_base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into().trim_end_matches('/').to_string();
        self
    }

    pub fn timeout(&self) -> Duration {
        self.timeout
    }

    /// Checks if Ollaya is alive and reachable.
    pub async fn is_available(&self) -> bool {
        let url = format!("{}/api/version", self.base_url);
        match self
            .client
            .get(&url)
            .timeout(Duration::from_millis(1000))
            .send()
            .await
        {
            Ok(res) => res.status().is_success(),
            Err(_) => false,
        }
    }

    /// Classifies an event using Ollaya's `/api/decide` decision endpoint.
    pub async fn decide(&self, event: &RawEvent) -> Result<OllayaClassification> {
        let url = format!("{}/api/decide", self.base_url);

        let mut questions = HashMap::new();

        // Tier question
        let mut tier_criteria = HashMap::new();
        tier_criteria.insert(
            "tier1_local",
            "Simple task for local model (basic summary, format, minor query)",
        );
        tier_criteria.insert(
            "tier2_fast",
            "Moderate complexity or time sensitive frontier task",
        );
        tier_criteria.insert(
            "tier3_heavy",
            "Complex reasoning, multimodal, web scraping, or heavy documents",
        );

        questions.insert(
            "tier",
            QuestionSpec::Choice {
                instructions: "Which execution tier should handle this task?",
                criteria: tier_criteria,
            },
        );

        // Intent question
        let mut intent_criteria = HashMap::new();
        intent_criteria.insert(
            "general",
            "General conversation or plain text transformation",
        );
        intent_criteria.insert("web_scrape", "Fetch URL or scrape content from the web");
        intent_criteria.insert(
            "document",
            "Document analysis, large report, or file processing",
        );
        intent_criteria.insert("code", "Code generation, refactoring, or script execution");

        questions.insert(
            "intent",
            QuestionSpec::Choice {
                instructions: "What is the primary action domain required?",
                criteria: intent_criteria,
            },
        );

        // Requires browser question
        questions.insert(
            "requires_browser",
            QuestionSpec::Noul {
                instructions: "The task requires a full browser to render JavaScript or interactive web pages.",
            },
        );

        let request = DecideRequest {
            model: &self.model,
            state: &event.payload,
            questions,
        };

        debug!("Sending classify request to Ollaya: {}", url);
        let resp = self.client.post(&url).json(&request).send().await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            return Err(OllayaError::Api {
                status,
                message: text,
            });
        }

        let body: DecideResponse = resp.json().await?;

        // Parse Tier
        let (tier, tier_conf) = match body.answers.get("tier") {
            Some(Answer::Choice {
                choice, confidence, ..
            }) => {
                let tier = choice.parse::<Tier>().unwrap_or(Tier::Tier1Local);
                (tier, confidence.unwrap_or(0.8))
            }
            _ => (Tier::Tier1Local, 0.5),
        };

        // Parse Intent
        let intent = match body.answers.get("intent") {
            Some(Answer::Choice { choice, .. }) => choice
                .parse::<ActionIntent>()
                .unwrap_or(ActionIntent::General),
            _ => ActionIntent::General,
        };

        // Parse Requires Browser
        let requires_browser = match body.answers.get("requires_browser") {
            Some(Answer::Noul { noul }) => *noul >= 0.5,
            _ => false,
        };

        Ok(OllayaClassification {
            tier,
            intent,
            confidence: tier_conf,
            requires_browser,
            raw_model: body.model,
        })
    }
}
