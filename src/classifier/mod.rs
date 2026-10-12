pub mod fallback;
pub mod ollaya;

pub use fallback::FallbackClassifier;
pub use ollaya::{OllayaClassification, OllayaClient, OllayaError};

use crate::config::ClassifierConfig;
use crate::event::{ClassifiedEvent, RawEvent};
use tracing::{info, warn};

/// High-level classifier orchestrating Ollaya decision engine with graceful fallback.
pub struct Classifier {
    ollaya: OllayaClient,
    fallback: FallbackClassifier,
}

impl Classifier {
    pub fn new(config: &ClassifierConfig) -> Self {
        Self {
            ollaya: OllayaClient::new(config),
            fallback: FallbackClassifier::new(config.fallback_tier),
        }
    }

    pub fn with_ollaya_client(ollaya: OllayaClient, fallback: FallbackClassifier) -> Self {
        Self { ollaya, fallback }
    }

    /// Classifies a raw event by querying Ollaya; if unavailable or failing, applies fallback heuristics.
    pub async fn classify(&self, event: &RawEvent) -> ClassifiedEvent {
        // Honor explicit metadata overrides if present
        if let Some(metadata) = &event.metadata {
            if let Some(tier_val) = metadata.get("tier").and_then(|v| v.as_str()) {
                if let Ok(tier) = tier_val.parse::<crate::event::Tier>() {
                    let intent = metadata
                        .get("intent")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse().ok())
                        .unwrap_or(crate::event::ActionIntent::General);

                    return ClassifiedEvent {
                        id: event.id.clone(),
                        raw_event: event.clone(),
                        tier,
                        intent,
                        confidence: 1.0,
                        requires_browser: metadata
                            .get("requires_browser")
                            .and_then(|v| v.as_bool())
                            .unwrap_or(false),
                        reasoning: Some("explicit_metadata_override".to_string()),
                    };
                }
            }
        }

        match self.ollaya.decide(event).await {
            Ok(decision) => {
                info!(
                    "Ollaya classified event {} -> tier: {}, intent: {}, conf: {:.2} (model: {})",
                    event.id,
                    decision.tier,
                    decision.intent,
                    decision.confidence,
                    decision.raw_model
                );
                ClassifiedEvent {
                    id: event.id.clone(),
                    raw_event: event.clone(),
                    tier: decision.tier,
                    intent: decision.intent,
                    confidence: decision.confidence,
                    requires_browser: decision.requires_browser,
                    reasoning: Some(format!("ollaya:{}", decision.raw_model)),
                }
            }
            Err(e) => {
                warn!(
                    "Ollaya classification failed for event {} ({}); engaging fallback classifier",
                    event.id, e
                );
                self.fallback.classify(event)
            }
        }
    }
}
