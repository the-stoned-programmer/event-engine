use crate::event::{ActionIntent, ClassifiedEvent, RawEvent, Tier};

/// Rule-based fallback classifier when Ollaya is unavailable or warming up.
#[derive(Debug, Clone)]
pub struct FallbackClassifier {
    default_tier: Tier,
}

impl FallbackClassifier {
    pub fn new(default_tier: Tier) -> Self {
        Self { default_tier }
    }

    pub fn classify(&self, raw: &RawEvent) -> ClassifiedEvent {
        let payload = &raw.payload;
        let payload_lower = payload.to_lowercase();

        // 1. Check explicit overrides in metadata
        if let Some(metadata) = &raw.metadata {
            if let Some(tier_val) = metadata.get("tier").and_then(|v| v.as_str()) {
                if let Ok(tier) = tier_val.parse::<Tier>() {
                    let intent = metadata
                        .get("intent")
                        .and_then(|v| v.as_str())
                        .and_then(|s| s.parse::<ActionIntent>().ok())
                        .unwrap_or(ActionIntent::General);

                    return ClassifiedEvent {
                        id: raw.id.clone(),
                        raw_event: raw.clone(),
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

        // 2. Web scraping detection
        let contains_url = payload.contains("http://") || payload.contains("https://");
        let scrape_keywords = [
            "scrape",
            "crawl",
            "fetch url",
            "extract web",
            "download page",
            "browse",
        ];
        let is_scrape_intent =
            contains_url || scrape_keywords.iter().any(|&k| payload_lower.contains(k));

        if is_scrape_intent {
            let browser_keywords = [
                "render",
                "javascript",
                "spa",
                "playwright",
                "dynamic",
                "wait for selector",
                "headless browser",
                "react app",
            ];
            let requires_browser = browser_keywords.iter().any(|&k| payload_lower.contains(k));

            let tier = if requires_browser {
                Tier::Tier3Heavy
            } else {
                Tier::Tier2Fast
            };

            return ClassifiedEvent {
                id: raw.id.clone(),
                raw_event: raw.clone(),
                tier,
                intent: ActionIntent::WebScrape,
                confidence: 0.85,
                requires_browser,
                reasoning: Some("heuristic_web_scrape_detected".to_string()),
            };
        }

        // 3. Document / Heavy analysis detection
        let doc_keywords = [
            ".pdf",
            ".docx",
            ".xlsx",
            "financial statement",
            "10-k",
            "legal contract",
            "medical record",
            "large document",
        ];
        if doc_keywords.iter().any(|&k| payload_lower.contains(k)) || payload.len() > 10_000 {
            return ClassifiedEvent {
                id: raw.id.clone(),
                raw_event: raw.clone(),
                tier: Tier::Tier3Heavy,
                intent: ActionIntent::Document,
                confidence: 0.80,
                requires_browser: false,
                reasoning: Some("heuristic_document_or_large_payload".to_string()),
            };
        }

        // 4. Code / Technical task detection
        let code_keywords = [
            "```",
            "fn ",
            "function ",
            "def ",
            "class ",
            "git diff",
            "impl ",
            "public static",
            "refactor",
            "bugfix",
            "unit test",
        ];
        if code_keywords.iter().any(|&k| payload_lower.contains(k)) {
            let tier = if payload.len() > 3000 {
                Tier::Tier2Fast
            } else {
                Tier::Tier1Local
            };
            return ClassifiedEvent {
                id: raw.id.clone(),
                raw_event: raw.clone(),
                tier,
                intent: ActionIntent::Code,
                confidence: 0.82,
                requires_browser: false,
                reasoning: Some("heuristic_code_detected".to_string()),
            };
        }

        // 5. Default General task
        ClassifiedEvent {
            id: raw.id.clone(),
            raw_event: raw.clone(),
            tier: self.default_tier,
            intent: ActionIntent::General,
            confidence: 0.70,
            requires_browser: false,
            reasoning: Some("heuristic_default_tier".to_string()),
        }
    }
}
