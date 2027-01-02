use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use serde_json::json;

use crate::config::{TelegramDestinationConfig, TelegramRateLimitConfig};
use crate::destination::spam_guard::{event_dedupe_key, SpamDecision, SpamGuard};
use crate::destination::telegram_rate_limiter::{PendingTelegramBatch, TelegramRateLimiter};
use crate::destination::{resolve_secret, scrub_secret_in_text, LogDestination};
use crate::event::{DestinationEnvelope, EventKind};
use crate::json_extract::FieldSchema;
use crate::template::{escape_html, truncate_chars, CompiledTemplate};

const TELEGRAM_MAX_CHARS: usize = 3900;

/// Telegram Bot API destination with template rendering, HTML safety, anti-spam, and retry/429 backoff.
pub struct TelegramDestination {
    name: String,
    bot_token_env: Option<String>,
    bot_token_file: Option<PathBuf>,
    bot_token_inline: Option<String>,
    chat_id: String,
    api_base_url: String,
    parse_mode: Option<String>,
    template: Option<CompiledTemplate>,
    schema: Arc<FieldSchema>,
    max_retries: u32,
    agent: ureq::Agent,
    spam_guard: SpamGuard,
    rate_limit: TelegramRateLimitConfig,
    rate_limiter: Arc<TelegramRateLimiter>,
}

impl TelegramDestination {
    pub fn new(
        name: String,
        config: &TelegramDestinationConfig,
        schema: Arc<FieldSchema>,
        rate_limiter: Arc<TelegramRateLimiter>,
    ) -> Self {
        let template = config
            .template
            .as_deref()
            .map(|tpl| CompiledTemplate::compile(tpl, &schema));
        let agent = ureq::AgentBuilder::new()
            .timeout(Duration::from_secs(config.timeout_secs.max(1)))
            .build();

        Self {
            name,
            bot_token_env: config.bot_token_env.clone(),
            bot_token_file: config.bot_token_file.clone(),
            bot_token_inline: config.bot_token.clone(),
            chat_id: config.chat_id.clone(),
            api_base_url: config.api_base_url.trim_end_matches('/').to_string(),
            parse_mode: config.parse_mode.clone(),
            template,
            schema,
            max_retries: config.max_retries,
            agent,
            spam_guard: SpamGuard::new(&config.spam_guard),
            rate_limit: config.rate_limit.clone(),
            rate_limiter,
        }
    }

    fn format_message(&self, envelope: &DestinationEnvelope, suppressed_prior: usize) -> String {
        let is_html = self
            .parse_mode
            .as_deref()
            .map(|m| m.eq_ignore_ascii_case("HTML"))
            .unwrap_or(false);

        let mut text = if let Some(tpl) = &self.template {
            tpl.render(envelope, &self.schema, is_html)
        } else {
            let header = format!(
                "[{} | {}]",
                envelope.event.source_label(),
                envelope.matched_rule.as_deref().unwrap_or("alert")
            );
            let body = truncate_chars(envelope.event.match_text(), TELEGRAM_MAX_CHARS - 200);
            if is_html {
                format!("<b>{}</b>\n{}", escape_html(&header), escape_html(&body))
            } else {
                format!("{header}\n{body}")
            }
        };

        if suppressed_prior > 0 {
            let note = format!("\n(suppressed {suppressed_prior} similar events)");
            text.push_str(&note);
        }

        if !is_html {
            return truncate_chars(&text, TELEGRAM_MAX_CHARS);
        }

        // For HTML mode, avoid truncating mid-tag if template output exceeded limit.
        if text.chars().count() > TELEGRAM_MAX_CHARS {
            let plain = truncate_chars(envelope.event.match_text(), TELEGRAM_MAX_CHARS - 128);
            return format!(
                "<b>{}</b>\n{}",
                escape_html(envelope.matched_rule.as_deref().unwrap_or(&envelope.event.source)),
                escape_html(&plain)
            );
        }
        text
    }

    fn resolve_token(&self) -> Option<String> {
        resolve_secret(
            self.bot_token_env.as_deref(),
            self.bot_token_file.as_deref(),
            self.bot_token_inline.as_deref(),
        )
    }

    fn flush_ready(&self, token: &str) {
        while let Some(batch) = self.rate_limiter.try_pop_ready_batch(
            token,
            &self.chat_id,
            self.parse_mode.as_deref(),
            &self.rate_limit,
            TELEGRAM_MAX_CHARS,
            self.max_retries,
        ) {
            self.send_batch(token, batch);
        }
    }

    fn send_batch(&self, token: &str, batch: PendingTelegramBatch) {
        let url = format!("{}/bot{}/sendMessage", self.api_base_url, token);
        let mut payload = json!({
            "chat_id": self.chat_id,
            "text": batch.text,
            "disable_web_page_preview": true,
        });
        if let Some(mode) = &self.parse_mode {
            if !mode.is_empty() {
                payload["parse_mode"] = json!(mode);
            }
        }

        for attempt in 0..=batch.retries_left {
            match self.agent.post(&url).send_json(payload.clone()) {
                Ok(_) => return,
                Err(ureq::Error::Status(429, resp)) => {
                    let retry_after = resp
                        .into_json::<serde_json::Value>()
                        .ok()
                        .and_then(|v| v["parameters"]["retry_after"].as_u64())
                        .unwrap_or(2)
                        .clamp(1, 60);
                    let wait = Duration::from_secs(retry_after);
                    let requeued = self.rate_limiter.handle_429(
                        token,
                        &self.chat_id,
                        self.parse_mode.as_deref(),
                        batch,
                        wait,
                    );
                    if !requeued {
                        eprintln!(
                            "[logmon] telegram destination '{}' rate-limited (429) after retries",
                            self.name
                        );
                    }
                    return;
                }
                Err(ureq::Error::Status(code, resp)) if code >= 500 && attempt < batch.retries_left => {
                    let _ = resp.into_string();
                    thread::sleep(Duration::from_millis(500 * (1 << attempt.min(4))));
                }
                Err(err) => {
                    let safe_err = scrub_secret_in_text(&err.to_string(), token);
                    if attempt < batch.retries_left && matches!(err, ureq::Error::Transport(_)) {
                        thread::sleep(Duration::from_millis(500 * (1 << attempt.min(4))));
                        continue;
                    }
                    eprintln!(
                        "[logmon] telegram destination '{}' send failed: {safe_err}",
                        self.name
                    );
                    return;
                }
            }
        }
    }
}

impl LogDestination for TelegramDestination {
    fn name(&self) -> &str {
        &self.name
    }

    fn handle(&mut self, envelope: DestinationEnvelope) {
        let bypass = matches!(envelope.event.kind, EventKind::Alert { .. });
        let key = event_dedupe_key(&envelope);

        match self.spam_guard.check(&key, bypass) {
            SpamDecision::Suppress => {}
            SpamDecision::Send { suppressed_prior } => {
                let Some(token) = self.resolve_token() else {
                    eprintln!(
                        "[logmon] telegram destination '{}' skipped: bot token not available",
                        self.name
                    );
                    return;
                };
                let rule = envelope
                    .matched_rule
                    .as_deref()
                    .unwrap_or("alert")
                    .to_string();
                let text = self.format_message(&envelope, suppressed_prior);
                self.rate_limiter.enqueue(
                    &token,
                    &self.chat_id,
                    self.parse_mode.as_deref(),
                    &rule,
                    text,
                    self.rate_limit.max_pending_messages,
                );
                self.flush_ready(&token);
            }
        }
    }

    fn on_idle(&mut self) {
        if let Some(token) = self.resolve_token() {
            self.flush_ready(&token);
        }
    }

    fn shutdown(&mut self) {
        let Some(token) = self.resolve_token() else {
            return;
        };
        while let Some(batch) = self.rate_limiter.pop_batch_blocking(
            &token,
            &self.chat_id,
            self.parse_mode.as_deref(),
            &self.rate_limit,
            TELEGRAM_MAX_CHARS,
            self.max_retries,
        ) {
            self.send_batch(&token, batch);
        }
    }
}
