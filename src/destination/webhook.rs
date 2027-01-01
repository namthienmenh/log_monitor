use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use serde_json::json;

use crate::config::{WebhookDestinationConfig, WebhookProvider};
use crate::destination::spam_guard::{event_dedupe_key, SpamDecision, SpamGuard};
use crate::destination::{resolve_secret, scrub_secret_in_text, LogDestination};
use crate::event::{DestinationEnvelope, EventKind};
use crate::json_extract::FieldSchema;
use crate::template::{truncate_chars, CompiledTemplate};

/// HTTP Webhook destination supporting Generic JSON, Slack, and Discord formats.
pub struct WebhookDestination {
    name: String,
    url_env: Option<String>,
    url_file: Option<PathBuf>,
    url_inline: Option<String>,
    provider: WebhookProvider,
    headers: BTreeMap<String, String>,
    template: Option<CompiledTemplate>,
    schema: Arc<FieldSchema>,
    max_retries: u32,
    agent: ureq::Agent,
    spam_guard: SpamGuard,
}

impl WebhookDestination {
    pub fn new(
        name: String,
        config: &WebhookDestinationConfig,
        schema: Arc<FieldSchema>,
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
            url_env: config.url_env.clone(),
            url_file: config.url_file.clone(),
            url_inline: config.url.clone(),
            provider: config.provider,
            headers: config.headers.clone(),
            template,
            schema,
            max_retries: config.max_retries,
            agent,
            spam_guard: SpamGuard::new(&config.spam_guard),
        }
    }

    fn build_payload(
        &self,
        envelope: &DestinationEnvelope,
        suppressed_prior: usize,
    ) -> serde_json::Value {
        let mut text = if let Some(tpl) = &self.template {
            tpl.render(envelope, &self.schema, false)
        } else {
            format!(
                "[{} | {}] {}",
                envelope.event.source_label(),
                envelope.matched_rule.as_deref().unwrap_or("alert"),
                envelope.event.match_text()
            )
        };
        if suppressed_prior > 0 {
            text.push_str(&format!("\n(suppressed {suppressed_prior} similar events)"));
        }

        match self.provider {
            WebhookProvider::Slack => json!({ "text": truncate_chars(&text, 3800) }),
            WebhookProvider::Discord => json!({ "content": truncate_chars(&text, 1950) }),
            WebhookProvider::Generic => {
                let alert_kind = match &envelope.event.kind {
                    EventKind::Alert { alert_kind, .. } => Some(alert_kind.as_str()),
                    EventKind::Log => None,
                };
                let mut payload = json!({
                    "source": envelope.event.source.as_ref(),
                    "stream": envelope.event.stream.as_str(),
                    "rule": envelope.matched_rule.as_deref(),
                    "timestamp": envelope.event.timestamp_rfc3339(),
                    "alert_kind": alert_kind,
                    "suppressed_prior": suppressed_prior,
                    "text": text,
                    "raw": envelope.event.raw_line.as_str(),
                });
                if let Some(container) = &envelope.event.docker_container {
                    payload["docker_container"] = json!(&container.name);
                    payload["docker_container_id"] = json!(&container.id);
                }
                payload
            }
        }
    }

    fn send_payload(&self, payload: serde_json::Value) {
        let Some(url) = resolve_secret(
            self.url_env.as_deref(),
            self.url_file.as_deref(),
            self.url_inline.as_deref(),
        ) else {
            eprintln!(
                "[logmon] webhook destination '{}' skipped: webhook URL not available",
                self.name
            );
            return;
        };

        for attempt in 0..=self.max_retries {
            let mut req = self.agent.post(&url);
            for (k, v) in &self.headers {
                req = req.set(k, v);
            }

            match req.send_json(payload.clone()) {
                Ok(_) => return,
                Err(ureq::Error::Status(code, resp))
                    if (code == 429 || code >= 500) && attempt < self.max_retries =>
                {
                    let _ = resp.into_string();
                    thread::sleep(Duration::from_millis(500 * (1 << attempt.min(4))));
                }
                Err(err) => {
                    if attempt < self.max_retries && matches!(err, ureq::Error::Transport(_)) {
                        thread::sleep(Duration::from_millis(500 * (1 << attempt.min(4))));
                        continue;
                    }
                    let safe_err = scrub_secret_in_text(&err.to_string(), &url);
                    eprintln!(
                        "[logmon] webhook destination '{}' send failed: {safe_err}",
                        self.name
                    );
                    return;
                }
            }
        }
    }
}

impl LogDestination for WebhookDestination {
    fn name(&self) -> &str {
        &self.name
    }

    fn handle(&mut self, envelope: DestinationEnvelope) {
        let bypass = matches!(envelope.event.kind, EventKind::Alert { .. });
        let key = event_dedupe_key(&envelope);

        match self.spam_guard.check(&key, bypass) {
            SpamDecision::Suppress => {}
            SpamDecision::Send { suppressed_prior } => {
                let payload = self.build_payload(&envelope, suppressed_prior);
                self.send_payload(payload);
            }
        }
    }
}
