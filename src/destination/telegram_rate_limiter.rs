use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use crate::config::TelegramRateLimitConfig;

const ONE_SECOND: Duration = Duration::from_secs(1);
const ONE_MINUTE: Duration = Duration::from_secs(60);

#[derive(Default)]
struct BotBucket {
    recent_sends: VecDeque<Instant>,
    blocked_until: Option<Instant>,
}

#[derive(Default)]
struct ChatBucket {
    recent_sec_sends: VecDeque<Instant>,
    recent_min_sends: VecDeque<Instant>,
}

#[derive(Default)]
struct LimiterState {
    bots: HashMap<String, BotBucket>,
    chats: HashMap<(String, String), ChatBucket>,
}

/// Shared multi-tier Telegram Bot API rate limiter coordinated across all Telegram destinations.
///
/// Enforces Telegram's documented limits:
/// - Global per `bot_token`: default 30 messages/second across all chats.
/// - Per `(bot_token, chat_id)`: default 1 message/second for any chat.
/// - Per `(bot_token, chat_id)` for groups/supergroups/channels (`-` or `@` prefix):
///   default 20 messages/minute in addition to the per-second limit.
/// - Shared `429 Too Many Requests` (`retry_after`) pause per `bot_token`.
#[derive(Default)]
pub struct TelegramRateLimiter {
    state: Mutex<LimiterState>,
}

impl TelegramRateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Reserve a send slot and sleep until the slot is open and any 429 block has elapsed.
    pub fn acquire(&self, bot_token: &str, chat_id: &str, config: &TelegramRateLimitConfig) {
        if !config.enabled {
            return;
        }

        let mut scheduled = self.reserve_at(bot_token, chat_id, config, Instant::now());
        loop {
            let now = Instant::now();
            if scheduled > now {
                thread::sleep(scheduled.duration_since(now));
                continue;
            }
            // If another worker recorded a 429 retry_after past our reserved slot while we waited,
            // re-reserve a fresh slot so concurrent workers stay properly spaced after the pause.
            if let Some(blocked_until) = self.bot_blocked_until(bot_token) {
                if blocked_until > scheduled {
                    scheduled = self.reserve_at(bot_token, chat_id, config, Instant::now());
                    continue;
                }
            }
            break;
        }
    }

    /// Record a Telegram HTTP 429 `retry_after` window for `bot_token` so all destinations
    /// sharing this bot pause together.
    pub fn record_retry_after(&self, bot_token: &str, retry_after: Duration) {
        self.record_retry_after_at(bot_token, retry_after, Instant::now());
    }

    pub(crate) fn record_retry_after_at(
        &self,
        bot_token: &str,
        retry_after: Duration,
        now: Instant,
    ) {
        let until = now + retry_after;
        let mut state = self.state.lock().unwrap();
        let bot = state.bots.entry(bot_token.to_string()).or_default();
        bot.blocked_until = Some(match bot.blocked_until {
            Some(existing) if existing > until => existing,
            _ => until,
        });
    }

    fn bot_blocked_until(&self, bot_token: &str) -> Option<Instant> {
        let state = self.state.lock().unwrap();
        state.bots.get(bot_token).and_then(|b| b.blocked_until)
    }

    pub(crate) fn reserve_at(
        &self,
        bot_token: &str,
        chat_id: &str,
        config: &TelegramRateLimitConfig,
        now: Instant,
    ) -> Instant {
        if !config.enabled {
            return now;
        }

        let normalized_chat = chat_id.trim();
        let is_group = is_group_or_channel_chat_id(normalized_chat);
        let global_limit = config.global_per_sec.max(1) as usize;
        let chat_sec_limit = config.per_chat_per_sec.max(1) as usize;
        let group_min_limit = config.per_group_per_min.max(1) as usize;

        let mut state = self.state.lock().unwrap();

        // Prune expired entries up to `now` before computing the next valid slot.
        {
            let bot = state.bots.entry(bot_token.to_string()).or_default();
            prune_expired(&mut bot.recent_sends, ONE_SECOND, now);
            if bot.blocked_until.is_some_and(|until| until <= now) {
                bot.blocked_until = None;
            }
        }
        let chat_key = (bot_token.to_string(), normalized_chat.to_string());
        {
            let chat = state.chats.entry(chat_key.clone()).or_default();
            prune_expired(&mut chat.recent_sec_sends, ONE_SECOND, now);
            if is_group {
                prune_expired(&mut chat.recent_min_sends, ONE_MINUTE, now);
            }
        }

        let mut scheduled = now;
        if let Some(blocked_until) = state.bots[bot_token].blocked_until {
            if blocked_until > scheduled {
                scheduled = blocked_until;
            }
        }

        // Converge across bot-global, per-chat/sec, and per-group/min constraints.
        loop {
            let prev = scheduled;
            scheduled = earliest_slot(
                &state.bots[bot_token].recent_sends,
                global_limit,
                ONE_SECOND,
                scheduled,
            );
            scheduled = earliest_slot(
                &state.chats[&chat_key].recent_sec_sends,
                chat_sec_limit,
                ONE_SECOND,
                scheduled,
            );
            if is_group {
                scheduled = earliest_slot(
                    &state.chats[&chat_key].recent_min_sends,
                    group_min_limit,
                    ONE_MINUTE,
                    scheduled,
                );
            }
            if scheduled == prev {
                break;
            }
        }

        insert_sorted(&mut state.bots.get_mut(bot_token).unwrap().recent_sends, scheduled);
        let chat = state.chats.get_mut(&chat_key).unwrap();
        insert_sorted(&mut chat.recent_sec_sends, scheduled);
        if is_group {
            insert_sorted(&mut chat.recent_min_sends, scheduled);
        }

        scheduled
    }
}

/// Telegram group IDs (`-...`), supergroup/channel IDs (`-100...`), and `@username` channels
/// are subject to the 20 messages/minute per-chat limit; positive numeric IDs are private chats.
pub fn is_group_or_channel_chat_id(chat_id: &str) -> bool {
    let trimmed = chat_id.trim();
    trimmed.starts_with('-') || trimmed.starts_with('@')
}

fn prune_expired(timestamps: &mut VecDeque<Instant>, window: Duration, now: Instant) {
    while let Some(&front) = timestamps.front() {
        if front + window <= now {
            timestamps.pop_front();
        } else {
            break;
        }
    }
}

/// Find the earliest `t >= candidate` such that adding `t` keeps every sliding window of length
/// `window` at or below `limit` entries. `timestamps` must be sorted ascending.
fn earliest_slot(
    timestamps: &VecDeque<Instant>,
    limit: usize,
    window: Duration,
    mut candidate: Instant,
) -> Instant {
    if limit == 0 || timestamps.len() < limit {
        return candidate;
    }

    loop {
        // Check the window ending at `candidate`: (candidate - window, candidate].
        if let Some(next_valid) = push_past_full_window(timestamps, limit, window, candidate) {
            candidate = next_valid;
            continue;
        }

        // Also check any already-reserved future timestamp `ts` within [candidate, candidate + window)
        // so inserting `candidate` cannot push that future window over `limit`.
        let mut bumped = None;
        for &ts in timestamps.iter() {
            if ts < candidate {
                continue;
            }
            if ts >= candidate + window {
                break;
            }
            if let Some(next_valid) = push_past_full_window(timestamps, limit, window, ts) {
                if next_valid > candidate {
                    bumped = Some(next_valid);
                    break;
                }
            }
        }

        match bumped {
            Some(next_valid) => candidate = next_valid,
            None => return candidate,
        }
    }
}

/// If `timestamps` already has `>= limit` entries in `(point - window, point]`, returns the
/// earliest time after the oldest entry in that window expires (`oldest + window`).
fn push_past_full_window(
    timestamps: &VecDeque<Instant>,
    limit: usize,
    window: Duration,
    point: Instant,
) -> Option<Instant> {
    let mut first_in_window = None;
    let mut count = 0usize;
    for &ts in timestamps.iter() {
        if ts > point {
            break;
        }
        if ts + window > point {
            if first_in_window.is_none() {
                first_in_window = Some(ts);
            }
            count += 1;
        }
    }
    if count >= limit {
        first_in_window.map(|oldest| oldest + window)
    } else {
        None
    }
}

fn insert_sorted(timestamps: &mut VecDeque<Instant>, value: Instant) {
    if timestamps.back().is_none_or(|&last| value >= last) {
        timestamps.push_back(value);
        return;
    }
    let idx = timestamps.partition_point(|&ts| ts <= value);
    timestamps.insert(idx, value);
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_group_and_private_chat_ids() {
        assert!(is_group_or_channel_chat_id("-1001234567890"));
        assert!(is_group_or_channel_chat_id("-123456"));
        assert!(is_group_or_channel_chat_id("@ops_alerts"));
        assert!(!is_group_or_channel_chat_id("123456789"));
    }

    #[test]
    fn private_chat_enforces_per_second_without_group_minute_cap() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig::default();
        let t0 = Instant::now();

        for i in 0..25u64 {
            let slot = limiter.reserve_at("botA", "123456", &cfg, t0);
            assert_eq!(slot.duration_since(t0), Duration::from_secs(i));
        }
    }

    #[test]
    fn group_chat_enforces_1_per_sec_and_20_per_min() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig::default();
        let t0 = Instant::now();

        for i in 0..20u64 {
            let slot = limiter.reserve_at("botA", "-1001", &cfg, t0);
            assert_eq!(slot.duration_since(t0), Duration::from_secs(i));
        }
        // 21st message must wait until 60s after the 1st message.
        let slot21 = limiter.reserve_at("botA", "-1001", &cfg, t0);
        assert_eq!(slot21.duration_since(t0), Duration::from_secs(60));

        // 22nd message must wait until 60s after the 2nd message (61s).
        let slot22 = limiter.reserve_at("botA", "-1001", &cfg, t0);
        assert_eq!(slot22.duration_since(t0), Duration::from_secs(61));
    }

    #[test]
    fn global_bot_token_limit_shares_quota_across_chats_and_isolates_bots() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig {
            enabled: true,
            global_per_sec: 3,
            per_chat_per_sec: 1,
            per_group_per_min: 20,
        };
        let t0 = Instant::now();

        // 3 distinct chats on botA can send immediately at t0.
        assert_eq!(limiter.reserve_at("botA", "1", &cfg, t0), t0);
        assert_eq!(limiter.reserve_at("botA", "2", &cfg, t0), t0);
        assert_eq!(limiter.reserve_at("botA", "3", &cfg, t0), t0);
        // 4th distinct chat on botA must wait 1s due to global_per_sec = 3.
        assert_eq!(
            limiter.reserve_at("botA", "4", &cfg, t0).duration_since(t0),
            Duration::from_secs(1)
        );
        // A different bot token has its own independent global bucket.
        assert_eq!(limiter.reserve_at("botB", "1", &cfg, t0), t0);
    }

    #[test]
    fn retry_after_blocks_all_chats_sharing_same_bot_token() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig::default();
        let t0 = Instant::now();

        limiter.record_retry_after_at("botA", Duration::from_secs(15), t0);

        let slot_a = limiter.reserve_at("botA", "-1001", &cfg, t0);
        let slot_b = limiter.reserve_at("botA", "-1002", &cfg, t0);
        let slot_other_bot = limiter.reserve_at("botB", "-1001", &cfg, t0);

        assert_eq!(slot_a.duration_since(t0), Duration::from_secs(15));
        assert_eq!(slot_b.duration_since(t0), Duration::from_secs(15));
        assert_eq!(slot_other_bot.duration_since(t0), Duration::ZERO);
    }

    #[test]
    fn disabled_rate_limit_does_not_delay() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig {
            enabled: false,
            ..Default::default()
        };
        let t0 = Instant::now();

        for _ in 0..5 {
            assert_eq!(limiter.reserve_at("botA", "-1001", &cfg, t0), t0);
        }
    }
}
