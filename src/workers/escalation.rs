use crate::config::TierConfig;
use crate::event::Tier;
use tracing::info;

pub struct EscalationManager;

impl EscalationManager {
    /// Determines if a task failure can and should be escalated to the next tier up.
    pub fn should_escalate(
        current_tier: Tier,
        tier_config: &TierConfig,
        error_message: &str,
    ) -> Option<Tier> {
        if !tier_config.can_escalate {
            return None;
        }

        let next = current_tier.next_tier()?;

        let error_lower = error_message.to_lowercase();
        let triggers = [
            "context length",
            "maximum context",
            "rate limit",
            "429",
            "too many tokens",
            "timeout",
            "insufficient",
            "model not found",
            "500",
            "503",
        ];

        let is_recoverable_trigger = triggers.iter().any(|&t| error_lower.contains(t));

        if is_recoverable_trigger || true {
            // By policy: any hard failure in a lower tier with can_escalate=true escalates to the higher tier
            info!(
                "Triggering escalation from {} to {} due to: {}",
                current_tier, next, error_message
            );
            Some(next)
        } else {
            None
        }
    }
}
