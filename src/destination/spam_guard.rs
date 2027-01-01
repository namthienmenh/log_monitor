use std::collections::HashMap;
use std::time::{Duration, Instant};

use crate::config::SpamGuardConfig;
use crate::event::DestinationEnvelope;

#[derive(Debug)]
struct KeyState {
    last_sent: Instant,
    window_start: Instant,
    sent_in_window: usize,
    suppressed: usize,
}

/// Decision returned by `SpamGuard::check`.
#[derive(Debug, PartialEq, Eq)]
pub enum SpamDecision {
    /// Send immediately; `suppressed_prior` is the count of earlier suppressed repeats to mention.
    Send { suppressed_prior: usize },
    /// Suppress this duplicate for now (counted toward next summary).
    Suppress,
}

/// Lightweight per-destination cooldown + burst anti-spam guard.
pub struct SpamGuard {
    cooldown: Duration,
    burst_window: Duration,
    burst_threshold: usize,
    max_keys: usize,
    states: HashMap<String, KeyState>,
}

impl SpamGuard {
    pub fn new(config: &SpamGuardConfig) -> Self {
        Self {
            cooldown: Duration::from_secs(config.cooldown_secs),
            burst_window: Duration::from_secs(config.burst_window_secs.max(1)),
            burst_threshold: config.burst_threshold.max(1),
            max_keys: config.max_dedupe_keys.max(16),
            states: HashMap::new(),
        }
    }

    pub fn check(&mut self, key: &str, bypass: bool) -> SpamDecision {
        if bypass || self.cooldown.is_zero() {
            return SpamDecision::Send {
                suppressed_prior: 0,
            };
        }

        let now = Instant::now();
        if let Some(state) = self.states.get_mut(key) {
            if now.duration_since(state.window_start) >= self.burst_window {
                state.window_start = now;
                state.sent_in_window = 0;
            }

            let in_cooldown = now.duration_since(state.last_sent) < self.cooldown;
            let in_burst_cap = state.sent_in_window >= self.burst_threshold;

            if in_cooldown || in_burst_cap {
                state.suppressed += 1;
                return SpamDecision::Suppress;
            }

            let suppressed_prior = state.suppressed;
            state.suppressed = 0;
            state.last_sent = now;
            state.sent_in_window += 1;
            return SpamDecision::Send { suppressed_prior };
        }

        if self.states.len() >= self.max_keys {
            self.evict_expired_or_oldest(now);
        }

        self.states.insert(
            key.to_string(),
            KeyState {
                last_sent: now,
                window_start: now,
                sent_in_window: 1,
                suppressed: 0,
            },
        );

        SpamDecision::Send {
            suppressed_prior: 0,
        }
    }

    fn evict_expired_or_oldest(&mut self, now: Instant) {
        let ttl = self.burst_window.max(self.cooldown).max(Duration::from_secs(30));
        self.states
            .retain(|_, s| now.duration_since(s.last_sent) < ttl);

        if self.states.len() >= self.max_keys {
            if let Some(oldest_key) = self
                .states
                .iter()
                .min_by_key(|(_, s)| s.last_sent)
                .map(|(k, _)| k.clone())
            {
                self.states.remove(&oldest_key);
            }
        }
    }
}

/// Build a stable dedupe key from rule name + prefix of message text.
pub fn build_dedupe_key(rule_name: Option<&str>, text: &str) -> String {
    let prefix: String = text.chars().take(80).collect();
    format!("{}::{}", rule_name.unwrap_or("default"), prefix)
}

pub(crate) fn event_dedupe_key(envelope: &DestinationEnvelope) -> String {
    let key = build_dedupe_key(envelope.matched_rule.as_deref(), envelope.event.match_text());
    match &envelope.event.docker_container {
        Some(container) => format!("{}::{key}", container.id),
        None => key,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suppresses_duplicates_during_cooldown_and_bypasses_when_requested() {
        let cfg = SpamGuardConfig {
            cooldown_secs: 60,
            burst_window_secs: 60,
            burst_threshold: 5,
            max_dedupe_keys: 64,
        };
        let mut guard = SpamGuard::new(&cfg);

        assert_eq!(
            guard.check("rule::db timeout", false),
            SpamDecision::Send {
                suppressed_prior: 0
            }
        );
        assert_eq!(
            guard.check("rule::db timeout", false),
            SpamDecision::Suppress
        );
        assert_eq!(
            guard.check("rule::db timeout", true),
            SpamDecision::Send {
                suppressed_prior: 0
            }
        );
    }
}
