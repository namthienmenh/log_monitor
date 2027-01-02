use std::collections::{HashMap, VecDeque};
use std::sync::Mutex;
use std::thread;
use std::time::{Duration, Instant};

use crate::config::TelegramRateLimitConfig;
use crate::template::escape_html;

const ONE_SECOND: Duration = Duration::from_secs(1);
const ONE_MINUTE: Duration = Duration::from_secs(60);
pub const TELEGRAM_BATCH_SEPARATOR: &str = "\n---\n";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingTelegramBatch {
    pub text: String,
    pub retries_left: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct BatchQueueKey {
    bot_token: String,
    chat_id: String,
    parse_mode: String,
}

impl BatchQueueKey {
    fn new(bot_token: &str, chat_id: &str, parse_mode: Option<&str>) -> Self {
        Self {
            bot_token: bot_token.to_string(),
            chat_id: chat_id.trim().to_string(),
            parse_mode: parse_mode
                .map(|m| m.trim().to_ascii_lowercase())
                .unwrap_or_default(),
        }
    }

    fn is_html(&self) -> bool {
        self.parse_mode == "html"
    }
}

struct RuleBucket {
    rule: String,
    messages: VecDeque<String>,
}

#[derive(Default)]
struct ChatPendingQueue {
    retry_batch: Option<PendingTelegramBatch>,
    rule_buckets: VecDeque<RuleBucket>,
    total_messages: usize,
    overflow_count: usize,
}

impl ChatPendingQueue {
    fn is_empty(&self) -> bool {
        self.retry_batch.is_none() && self.total_messages == 0 && self.overflow_count == 0
    }

    fn enqueue(&mut self, rule: &str, message: String, max_pending: usize) {
        if self.total_messages >= max_pending.max(1) {
            self.overflow_count += 1;
            return;
        }
        if let Some(bucket) = self.rule_buckets.iter_mut().find(|b| b.rule == rule) {
            bucket.messages.push_back(message);
        } else {
            let mut messages = VecDeque::new();
            messages.push_back(message);
            self.rule_buckets.push_back(RuleBucket {
                rule: rule.to_string(),
                messages,
            });
        }
        self.total_messages += 1;
    }

    /// Pop and merge pending messages for this chat (grouped by rule in arrival order)
    /// into a single Telegram message within `max_chars`.
    fn pop_merged_batch(
        &mut self,
        max_chars: usize,
        default_retries: u32,
        is_html: bool,
    ) -> Option<PendingTelegramBatch> {
        let sep_chars = TELEGRAM_BATCH_SEPARATOR.chars().count();

        // If a previous batch was rejected with 429, prioritize retrying it and append any
        // newly queued messages that still fit within `max_chars`.
        if let Some(retry) = self.retry_batch.take() {
            let mut merged = retry.text;
            let mut current_chars = merged.chars().count();
            while let Some(front) = self.rule_buckets.front_mut() {
                let Some(next) = front.messages.front() else {
                    self.rule_buckets.pop_front();
                    continue;
                };
                let next_chars = next.chars().count();
                if current_chars + sep_chars + next_chars <= max_chars {
                    merged.push_str(TELEGRAM_BATCH_SEPARATOR);
                    merged.push_str(&front.messages.pop_front().unwrap());
                    self.total_messages -= 1;
                    current_chars += sep_chars + next_chars;
                    if front.messages.is_empty() {
                        self.rule_buckets.pop_front();
                    }
                } else {
                    break;
                }
            }
            self.append_overflow_note(&mut merged, &mut current_chars, max_chars);
            return Some(PendingTelegramBatch {
                text: merged,
                retries_left: retry.retries_left,
            });
        }

        if self.total_messages == 0 {
            if self.overflow_count > 0 {
                let count = self.overflow_count;
                self.overflow_count = 0;
                return Some(PendingTelegramBatch {
                    text: format!("(... and {count} more events)"),
                    retries_left: default_retries,
                });
            }
            return None;
        }

        // Fast path: only 1 message queued -> send verbatim with zero wrapper.
        if self.total_messages == 1 && self.overflow_count == 0 {
            let msg = self
                .rule_buckets
                .front_mut()
                .and_then(|b| b.messages.pop_front())?;
            self.total_messages = 0;
            if self
                .rule_buckets
                .front()
                .is_some_and(|b| b.messages.is_empty())
            {
                self.rule_buckets.pop_front();
            }
            return Some(PendingTelegramBatch {
                text: msg,
                retries_left: default_retries,
            });
        }

        // Collect grouped sections by rule until `max_chars` is reached.
        let mut sections: Vec<(String, Vec<String>)> = Vec::new();
        let mut used_chars = 0usize;
        let multiple_rules = self.rule_buckets.len() > 1;

        while let Some(bucket) = self.rule_buckets.front_mut() {
            let rule_name = bucket.rule.clone();
            let mut taken: Vec<String> = Vec::new();

            // Reserve space for section separator + rule header when multiple rules are queued.
            let section_overhead = if multiple_rules {
                let header_est = format_rule_header(&rule_name, bucket.messages.len(), is_html)
                    .chars()
                    .count()
                    + 1; // newline after header
                if sections.is_empty() {
                    header_est
                } else {
                    sep_chars + header_est
                }
            } else if sections.is_empty() {
                0
            } else {
                sep_chars
            };

            let mut section_chars = 0usize;
            while let Some(next) = bucket.messages.front() {
                let msg_chars = next.chars().count();
                let added = if taken.is_empty() {
                    section_overhead + msg_chars
                } else {
                    sep_chars + msg_chars
                };
                if !sections.is_empty() || !taken.is_empty() {
                    if used_chars + section_chars + added > max_chars {
                        break;
                    }
                }
                taken.push(bucket.messages.pop_front().unwrap());
                self.total_messages -= 1;
                section_chars += added;
            }

            if bucket.messages.is_empty() {
                self.rule_buckets.pop_front();
            }

            if taken.is_empty() {
                break;
            }
            used_chars += section_chars;
            sections.push((rule_name, taken));

            // If this bucket still has remaining messages, stop so we keep rule messages contiguous.
            if self
                .rule_buckets
                .front()
                .is_some_and(|b| b.rule == sections.last().unwrap().0)
            {
                break;
            }
        }

        let mut merged = String::new();
        let show_headers = sections.len() > 1;
        for (idx, (rule_name, msgs)) in sections.into_iter().enumerate() {
            if idx > 0 {
                merged.push_str(TELEGRAM_BATCH_SEPARATOR);
            }
            if show_headers {
                merged.push_str(&format_rule_header(&rule_name, msgs.len(), is_html));
                merged.push('\n');
            }
            merged.push_str(&msgs.join(TELEGRAM_BATCH_SEPARATOR));
        }

        let mut current_chars = merged.chars().count();
        self.append_overflow_note(&mut merged, &mut current_chars, max_chars);

        Some(PendingTelegramBatch {
            text: merged,
            retries_left: default_retries,
        })
    }

    fn append_overflow_note(&mut self, merged: &mut String, current_chars: &mut usize, max_chars: usize) {
        if self.total_messages == 0 && self.overflow_count > 0 {
            let note = format!("\n(... and {} more events)", self.overflow_count);
            let note_chars = note.chars().count();
            if *current_chars + note_chars <= max_chars {
                merged.push_str(&note);
                *current_chars += note_chars;
                self.overflow_count = 0;
            }
        }
    }
}

fn format_rule_header(rule: &str, count: usize, is_html: bool) -> String {
    if is_html {
        format!("<b>[{}] ({})</b>", escape_html(rule), count)
    } else {
        format!("[{rule}] ({count})")
    }
}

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
    pending: HashMap<BatchQueueKey, ChatPendingQueue>,
}

/// Shared multi-tier Telegram Bot API rate limiter and per-`chat_id` (rule-grouped) message
/// coalescer coordinated across all Telegram destinations in a pipeline.
///
/// Enforces Telegram's documented limits:
/// - Global per `bot_token`: default 30 messages/second across all chats.
/// - Per `(bot_token, chat_id)`: default 1 message/second for any chat.
/// - Per `(bot_token, chat_id)` for groups/supergroups/channels (`-` or `@` prefix):
///   default 20 messages/minute in addition to the per-second limit.
/// - Shared `429 Too Many Requests` (`retry_after`) pause per `bot_token`.
/// - When rate-limited, messages targeting the same `(bot_token, chat_id, parse_mode)` are
///   buffered, grouped by rule, and merged into a single message (up to `max_chars`) once the
///   next slot opens.
#[derive(Default)]
pub struct TelegramRateLimiter {
    state: Mutex<LimiterState>,
}

impl TelegramRateLimiter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueue a rendered message into the shared pending buffer for `(bot_token, chat_id, parse_mode)`,
    /// clustered by `rule`.
    pub fn enqueue(
        &self,
        bot_token: &str,
        chat_id: &str,
        parse_mode: Option<&str>,
        rule: &str,
        message: String,
        max_pending: usize,
    ) {
        let key = BatchQueueKey::new(bot_token, chat_id, parse_mode);
        let mut state = self.state.lock().unwrap();
        state
            .pending
            .entry(key)
            .or_default()
            .enqueue(rule, message, max_pending);
    }

    /// Non-blocking: if this `(bot_token, chat_id, parse_mode)` has pending messages AND a rate-limit
    /// slot is open right now, reserves the slot and returns a merged batch ready to send.
    pub fn try_pop_ready_batch(
        &self,
        bot_token: &str,
        chat_id: &str,
        parse_mode: Option<&str>,
        config: &TelegramRateLimitConfig,
        max_chars: usize,
        default_retries: u32,
    ) -> Option<PendingTelegramBatch> {
        self.try_pop_ready_batch_at(
            bot_token,
            chat_id,
            parse_mode,
            config,
            max_chars,
            default_retries,
            Instant::now(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn try_pop_ready_batch_at(
        &self,
        bot_token: &str,
        chat_id: &str,
        parse_mode: Option<&str>,
        config: &TelegramRateLimitConfig,
        max_chars: usize,
        default_retries: u32,
        now: Instant,
    ) -> Option<PendingTelegramBatch> {
        let key = BatchQueueKey::new(bot_token, chat_id, parse_mode);
        let is_html = key.is_html();
        let mut state = self.state.lock().unwrap();

        if state.pending.get(&key).is_none_or(ChatPendingQueue::is_empty) {
            return None;
        }

        if try_reserve_now_locked(&mut state, bot_token, chat_id, config, now).is_err() {
            return None;
        }

        let batch = state
            .pending
            .get_mut(&key)
            .and_then(|q| q.pop_merged_batch(max_chars, default_retries, is_html));
        if state.pending.get(&key).is_some_and(ChatPendingQueue::is_empty) {
            state.pending.remove(&key);
        }
        batch
    }

    /// Blocking flush helper for graceful shutdown: waits until a rate-limit slot opens and pops
    /// the next merged batch for `(bot_token, chat_id, parse_mode)`, returning `None` when empty.
    pub fn pop_batch_blocking(
        &self,
        bot_token: &str,
        chat_id: &str,
        parse_mode: Option<&str>,
        config: &TelegramRateLimitConfig,
        max_chars: usize,
        default_retries: u32,
    ) -> Option<PendingTelegramBatch> {
        let key = BatchQueueKey::new(bot_token, chat_id, parse_mode);
        let is_html = key.is_html();
        loop {
            let wait_until = {
                let mut state = self.state.lock().unwrap();
                if state.pending.get(&key).is_none_or(ChatPendingQueue::is_empty) {
                    return None;
                }
                let now = Instant::now();
                match try_reserve_now_locked(&mut state, bot_token, chat_id, config, now) {
                    Ok(()) => {
                        let batch = state
                            .pending
                            .get_mut(&key)
                            .and_then(|q| q.pop_merged_batch(max_chars, default_retries, is_html));
                        if state.pending.get(&key).is_some_and(ChatPendingQueue::is_empty) {
                            state.pending.remove(&key);
                        }
                        return batch;
                    }
                    Err(next_slot) => next_slot,
                }
            };

            let now = Instant::now();
            if wait_until > now {
                thread::sleep(wait_until.duration_since(now));
            }
        }
    }

    /// Record a Telegram HTTP 429 `retry_after` window for `bot_token` and optionally requeue
    /// the rejected batch at the front of this chat's queue if retries remain.
    /// Returns `true` if the batch was requeued for retry, `false` if retries were exhausted.
    pub fn handle_429(
        &self,
        bot_token: &str,
        chat_id: &str,
        parse_mode: Option<&str>,
        batch: PendingTelegramBatch,
        retry_after: Duration,
    ) -> bool {
        self.handle_429_at(
            bot_token,
            chat_id,
            parse_mode,
            batch,
            retry_after,
            Instant::now(),
        )
    }

    pub(crate) fn handle_429_at(
        &self,
        bot_token: &str,
        chat_id: &str,
        parse_mode: Option<&str>,
        batch: PendingTelegramBatch,
        retry_after: Duration,
        now: Instant,
    ) -> bool {
        let key = BatchQueueKey::new(bot_token, chat_id, parse_mode);
        let until = now + retry_after;
        let mut state = self.state.lock().unwrap();

        let bot = state.bots.entry(bot_token.to_string()).or_default();
        bot.blocked_until = Some(match bot.blocked_until {
            Some(existing) if existing > until => existing,
            _ => until,
        });

        if batch.retries_left == 0 {
            return false;
        }

        let requeued = PendingTelegramBatch {
            text: batch.text,
            retries_left: batch.retries_left - 1,
        };
        let queue = state.pending.entry(key).or_default();
        if let Some(existing) = queue.retry_batch.replace(requeued) {
            queue.enqueue("retry", existing.text, usize::MAX);
        }
        true
    }
}

/// Telegram group IDs (`-...`), supergroup/channel IDs (`-100...`), and `@username` channels
/// are subject to the 20 messages/minute per-chat limit; positive numeric IDs are private chats.
pub fn is_group_or_channel_chat_id(chat_id: &str) -> bool {
    let trimmed = chat_id.trim();
    trimmed.starts_with('-') || trimmed.starts_with('@')
}

fn try_reserve_now_locked(
    state: &mut LimiterState,
    bot_token: &str,
    chat_id: &str,
    config: &TelegramRateLimitConfig,
    now: Instant,
) -> Result<(), Instant> {
    if !config.enabled {
        if let Some(blocked_until) = state.bots.get(bot_token).and_then(|b| b.blocked_until) {
            if blocked_until > now {
                return Err(blocked_until);
            }
        }
        return Ok(());
    }

    let normalized_chat = chat_id.trim();
    let is_group = is_group_or_channel_chat_id(normalized_chat);
    let global_limit = config.global_per_sec.max(1) as usize;
    let chat_sec_limit = config.per_chat_per_sec.max(1) as usize;
    let group_min_limit = config.per_group_per_min.max(1) as usize;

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

    let mut next_allowed = now;
    if let Some(blocked_until) = state.bots[bot_token].blocked_until {
        if blocked_until > next_allowed {
            next_allowed = blocked_until;
        }
    }
    next_allowed = earliest_slot(
        &state.bots[bot_token].recent_sends,
        global_limit,
        ONE_SECOND,
        next_allowed,
    );
    next_allowed = earliest_slot(
        &state.chats[&chat_key].recent_sec_sends,
        chat_sec_limit,
        ONE_SECOND,
        next_allowed,
    );
    if is_group {
        next_allowed = earliest_slot(
            &state.chats[&chat_key].recent_min_sends,
            group_min_limit,
            ONE_MINUTE,
            next_allowed,
        );
    }

    if next_allowed > now {
        return Err(next_allowed);
    }

    state
        .bots
        .get_mut(bot_token)
        .unwrap()
        .recent_sends
        .push_back(now);
    let chat = state.chats.get_mut(&chat_key).unwrap();
    chat.recent_sec_sends.push_back(now);
    if is_group {
        chat.recent_min_sends.push_back(now);
    }
    Ok(())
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

/// Find the earliest `t >= candidate` such that adding `t` keeps the sliding window ending at `t`
/// at or below `limit` entries. `timestamps` is sorted ascending.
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
        let mut first_in_window = None;
        let mut count = 0usize;
        for &ts in timestamps.iter() {
            if ts > candidate {
                break;
            }
            if ts + window > candidate {
                if first_in_window.is_none() {
                    first_in_window = Some(ts);
                }
                count += 1;
            }
        }
        if count >= limit {
            candidate = first_in_window.unwrap() + window;
        } else {
            return candidate;
        }
    }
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
    fn coalesces_per_chat_id_grouped_by_rule_and_isolates_different_chats() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig::default();
        let t0 = Instant::now();

        // First message to chat A sends immediately verbatim.
        limiter.enqueue("botA", "-1001", Some("HTML"), "payment", "msg A1".into(), 100);
        let b1 = limiter
            .try_pop_ready_batch_at("botA", "-1001", Some("HTML"), &cfg, 3900, 3, t0)
            .expect("first send should be immediate");
        assert_eq!(b1.text, "msg A1");

        // Interleaved events from two rules for chat A arrive during rate-limit window.
        limiter.enqueue("botA", "-1001", Some("HTML"), "payment", "pay 1".into(), 100);
        limiter.enqueue("botA", "-1001", Some("HTML"), "db_slow", "db 1".into(), 100);
        limiter.enqueue("botA", "-1001", Some("HTML"), "payment", "pay 2".into(), 100);
        limiter.enqueue("botA", "-1001", Some("HTML"), "db_slow", "db 2".into(), 100);
        assert!(limiter
            .try_pop_ready_batch_at(
                "botA",
                "-1001",
                Some("HTML"),
                &cfg,
                3900,
                3,
                t0 + Duration::from_millis(500)
            )
            .is_none());

        // Different chat B is not blocked and does not mix with chat A.
        limiter.enqueue("botA", "-1002", Some("HTML"), "payment", "msg B1".into(), 100);
        let b_other = limiter
            .try_pop_ready_batch_at("botA", "-1002", Some("HTML"), &cfg, 3900, 3, t0)
            .expect("different chat_id should send immediately");
        assert_eq!(b_other.text, "msg B1");

        // At t0 + 1s, chat A's 4 messages merge into 1 message clustered by rule!
        let merged = limiter
            .try_pop_ready_batch_at(
                "botA",
                "-1001",
                Some("HTML"),
                &cfg,
                3900,
                3,
                t0 + Duration::from_secs(1),
            )
            .expect("merged batch should be ready at t0 + 1s");
        assert_eq!(
            merged.text,
            "<b>[payment] (2)</b>\npay 1\n---\npay 2\n---\n<b>[db_slow] (2)</b>\ndb 1\n---\ndb 2"
        );
    }

    #[test]
    fn splits_coalesced_batches_at_max_chars_and_tracks_overflow() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig::default();
        let t0 = Instant::now();

        limiter.enqueue("botA", "-1001", Some("HTML"), "err", "aaaa".into(), 3);
        limiter.enqueue("botA", "-1001", Some("HTML"), "err", "bbbb".into(), 3);
        limiter.enqueue("botA", "-1001", Some("HTML"), "err", "cccc".into(), 3);
        // 4th message exceeds max_pending=3 -> counted in overflow_count.
        limiter.enqueue("botA", "-1001", Some("HTML"), "err", "dddd".into(), 3);

        // Same rule -> no extra rule header. "aaaa\n---\nbbbb" is 13 chars <= 15.
        let first = limiter
            .try_pop_ready_batch_at("botA", "-1001", Some("HTML"), &cfg, 15, 3, t0)
            .unwrap();
        assert_eq!(first.text, "aaaa\n---\nbbbb");

        let second = limiter
            .try_pop_ready_batch_at(
                "botA",
                "-1001",
                Some("HTML"),
                &cfg,
                40,
                3,
                t0 + Duration::from_secs(1),
            )
            .unwrap();
        assert_eq!(second.text, "cccc\n(... and 1 more events)");
    }

    #[test]
    fn group_chat_enforces_20_per_minute_and_private_chat_does_not() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig::default();
        let t0 = Instant::now();

        for i in 0..20u64 {
            limiter.enqueue("botA", "-1001", None, "r", format!("g{i}"), 100);
            assert!(limiter
                .try_pop_ready_batch_at(
                    "botA",
                    "-1001",
                    None,
                    &cfg,
                    3900,
                    3,
                    t0 + Duration::from_secs(i)
                )
                .is_some());
        }
        limiter.enqueue("botA", "-1001", None, "r", "g20".into(), 100);
        assert!(limiter
            .try_pop_ready_batch_at(
                "botA",
                "-1001",
                None,
                &cfg,
                3900,
                3,
                t0 + Duration::from_secs(20)
            )
            .is_none());
        assert!(limiter
            .try_pop_ready_batch_at(
                "botA",
                "-1001",
                None,
                &cfg,
                3900,
                3,
                t0 + Duration::from_secs(60)
            )
            .is_some());

        for i in 0..25u64 {
            limiter.enqueue("botB", "123456", None, "r", format!("p{i}"), 100);
            assert!(limiter
                .try_pop_ready_batch_at(
                    "botB",
                    "123456",
                    None,
                    &cfg,
                    3900,
                    3,
                    t0 + Duration::from_secs(i)
                )
                .is_some());
        }
    }

    #[test]
    fn global_bot_token_limit_and_429_requeue_merge_new_messages() {
        let limiter = TelegramRateLimiter::new();
        let cfg = TelegramRateLimitConfig {
            enabled: true,
            global_per_sec: 2,
            per_chat_per_sec: 1,
            per_group_per_min: 20,
            max_pending_messages: 100,
        };
        let t0 = Instant::now();

        limiter.enqueue("botA", "1", None, "r1", "c1".into(), 100);
        limiter.enqueue("botA", "2", None, "r1", "c2".into(), 100);
        limiter.enqueue("botA", "3", None, "r1", "c3".into(), 100);
        let b1 = limiter
            .try_pop_ready_batch_at("botA", "1", None, &cfg, 3900, 2, t0)
            .unwrap();
        assert!(limiter
            .try_pop_ready_batch_at("botA", "2", None, &cfg, 3900, 2, t0)
            .is_some());
        assert!(limiter
            .try_pop_ready_batch_at("botA", "3", None, &cfg, 3900, 2, t0)
            .is_none());

        assert!(limiter.handle_429_at("botA", "1", None, b1, Duration::from_secs(5), t0));
        limiter.enqueue("botA", "1", None, "r1", "c1_second".into(), 100);

        assert!(limiter
            .try_pop_ready_batch_at("botA", "1", None, &cfg, 3900, 2, t0 + Duration::from_secs(4))
            .is_none());
        assert!(limiter
            .try_pop_ready_batch_at("botA", "3", None, &cfg, 3900, 2, t0 + Duration::from_secs(4))
            .is_none());

        let retried = limiter
            .try_pop_ready_batch_at("botA", "1", None, &cfg, 3900, 2, t0 + Duration::from_secs(5))
            .unwrap();
        assert_eq!(retried.text, "c1\n---\nc1_second");
        assert_eq!(retried.retries_left, 1);
    }
}
