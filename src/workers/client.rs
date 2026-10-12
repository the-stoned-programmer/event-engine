use crate::config::TierConfig;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION, CONTENT_TYPE};
use reqwest::Client;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tracing::{debug, error};

#[derive(Debug, thiserror::Error)]
pub enum LlmError {
    #[error("HTTP request error: {0}")]
    Http(#[from] reqwest::Error),
    #[error("API returned error ({status}): {message}")]
    Api { status: u16, message: String },
    #[error("Empty completion response choices from model")]
    EmptyResponse,
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
}

pub type Result<T> = std::result::Result<T, LlmError>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ChatMessage {
    pub role: String,
    pub content: String,
}

impl ChatMessage {
    pub fn system(content: impl Into<String>) -> Self {
        Self {
            role: "system".to_string(),
            content: content.into(),
        }
    }

    pub fn user(content: impl Into<String>) -> Self {
        Self {
            role: "user".to_string(),
            content: content.into(),
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ChatCompletionRequest<'a> {
    pub model: &'a str,
    pub messages: Vec<ChatMessage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub temperature: Option<f32>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChatCompletionResponse {
    pub id: Option<String>,
    pub model: String,
    pub choices: Vec<ChatChoice>,
    pub usage: Option<ChatUsage>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChatChoice {
    pub index: usize,
    pub message: ChatMessage,
    pub finish_reason: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
pub struct ChatUsage {
    pub prompt_tokens: Option<u32>,
    pub completion_tokens: Option<u32>,
    pub total_tokens: Option<u32>,
}

#[derive(Clone)]
pub struct LlmClient {
    http_client: Client,
}

impl Default for LlmClient {
    fn default() -> Self {
        Self::new()
    }
}

impl LlmClient {
    pub fn new() -> Self {
        Self {
            http_client: Client::builder()
                .timeout(Duration::from_secs(120))
                .build()
                .unwrap_or_default(),
        }
    }

    /// Sends a chat completion request to any OpenAI-compatible provider (Ollama, OpenAI, OpenRouter, Groq).
    pub async fn chat_completion(
        &self,
        config: &TierConfig,
        messages: Vec<ChatMessage>,
    ) -> Result<String> {
        let endpoint = format!(
            "{}/chat/completions",
            config.provider_url.trim_end_matches('/')
        );

        let mut headers = HeaderMap::new();
        headers.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));

        if let Some(api_key) = config.resolved_api_key() {
            let auth_val = format!("Bearer {}", api_key);
            if let Ok(header_val) = HeaderValue::from_str(&auth_val) {
                headers.insert(AUTHORIZATION, header_val);
            }
            if let Ok(goog_val) = HeaderValue::from_str(&api_key) {
                headers.insert(
                    reqwest::header::HeaderName::from_static("x-goog-api-key"),
                    goog_val,
                );
            }
        }

        let request = ChatCompletionRequest {
            model: &config.model,
            messages,
            temperature: Some(0.7),
        };

        debug!(
            "Dispatching LLM request to {} (model: {})",
            endpoint, config.model
        );

        let timeout = Duration::from_secs(config.timeout_secs);
        let resp = self
            .http_client
            .post(&endpoint)
            .headers(headers)
            .timeout(timeout)
            .json(&request)
            .send()
            .await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            error!("LLM provider error ({}): {}", status, body);
            return Err(LlmError::Api {
                status,
                message: body,
            });
        }

        let completion: ChatCompletionResponse = resp.json().await?;

        let first_choice = completion
            .choices
            .into_iter()
            .next()
            .ok_or(LlmError::EmptyResponse)?;

        Ok(first_choice.message.content)
    }
}
