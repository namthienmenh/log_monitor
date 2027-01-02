use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::net::SocketAddr;
use std::num::{NonZeroU64, NonZeroUsize};
use std::path::{Path, PathBuf};
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, LocalResult, NaiveDate, NaiveTime, TimeZone, Utc};
use serde::Deserialize;
use thiserror::Error;

use crate::event::StreamKind;

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("failed to read config file {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },
    #[error("failed to parse TOML config: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid configuration: {0}")]
    Validation(String),
}

/// Top-level TOML configuration for `logmon`.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct MonitorConfig {
    #[serde(default)]
    pub general: GeneralConfig,
    #[serde(default)]
    pub sources: Vec<SourceConfig>,
    #[serde(default)]
    pub destinations: BTreeMap<String, DestinationConfig>,
    #[serde(default)]
    pub rules: Vec<RuleConfig>,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct GeneralConfig {
    #[serde(default = "default_ingest_queue_size")]
    pub ingest_queue_size: usize,
    #[serde(default = "default_matcher_workers")]
    pub matcher_workers: usize,
    #[serde(default = "default_true")]
    pub strip_ansi: bool,
    #[serde(default = "default_shutdown_timeout_secs")]
    pub shutdown_timeout_secs: u64,
    #[serde(default = "default_watchdog_tick_ms")]
    pub watchdog_tick_ms: u64,
    #[serde(default = "default_drop_report_interval_secs")]
    pub drop_report_interval_secs: u64,
    #[serde(default)]
    pub drop_alert_destinations: Vec<String>,
    #[serde(default = "default_source_alert_interval_secs")]
    pub source_alert_interval_secs: u64,
    #[serde(default)]
    pub source_alert_interval_ms: Option<NonZeroU64>,
    #[serde(default)]
    pub source_alert_destinations: Vec<String>,
}

impl GeneralConfig {
    pub fn effective_source_alert_interval(&self) -> Duration {
        if let Some(ms) = self.source_alert_interval_ms {
            return Duration::from_millis(ms.get());
        }
        Duration::from_secs(self.source_alert_interval_secs.max(1))
    }
}

impl Default for GeneralConfig {
    fn default() -> Self {
        Self {
            ingest_queue_size: default_ingest_queue_size(),
            matcher_workers: default_matcher_workers(),
            strip_ansi: true,
            shutdown_timeout_secs: default_shutdown_timeout_secs(),
            watchdog_tick_ms: default_watchdog_tick_ms(),
            drop_report_interval_secs: default_drop_report_interval_secs(),
            drop_alert_destinations: Vec::new(),
            source_alert_interval_secs: default_source_alert_interval_secs(),
            source_alert_interval_ms: None,
            source_alert_destinations: Vec::new(),
        }
    }
}

/// Log source configuration used in `logmon watch` mode.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum SourceConfig {
    Exec {
        name: String,
        command: String,
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        cwd: Option<PathBuf>,
        #[serde(default)]
        use_pty: bool,
        #[serde(default = "default_true")]
        passthrough: bool,
        #[serde(default)]
        restart_on_exit: bool,
        #[serde(default = "default_restart_delay_ms")]
        restart_delay_ms: u64,
    },
    File {
        name: String,
        path: PathBuf,
        #[serde(default)]
        from_beginning: bool,
    },
    Journald {
        name: String,
        unit: String,
        #[serde(default)]
        cursor_file: Option<PathBuf>,
    },
    Socket(SocketSourceConfig),
    Docker(DockerSourceConfig),
    Http(HttpSourceConfig),
}

impl SourceConfig {
    pub fn name(&self) -> &str {
        match self {
            SourceConfig::Exec { name, .. }
            | SourceConfig::File { name, .. }
            | SourceConfig::Journald { name, .. } => name,
            SourceConfig::Socket(socket) => &socket.name,
            SourceConfig::Docker(docker) => &docker.name,
            SourceConfig::Http(http) => &http.name,
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(try_from = "String")]
pub enum HttpMethod {
    #[default]
    Get,
    Head,
    Post,
}

impl HttpMethod {
    pub fn as_str(self) -> &'static str {
        match self {
            HttpMethod::Get => "GET",
            HttpMethod::Head => "HEAD",
            HttpMethod::Post => "POST",
        }
    }
}

impl TryFrom<String> for HttpMethod {
    type Error = String;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        match value.trim().to_ascii_uppercase().as_str() {
            "GET" => Ok(HttpMethod::Get),
            "HEAD" => Ok(HttpMethod::Head),
            "POST" => Ok(HttpMethod::Post),
            other => Err(format!(
                "unsupported http method '{other}' (expected GET, HEAD, or POST)"
            )),
        }
    }
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HttpEmitMode {
    #[default]
    Always,
    Unhealthy,
    OnChange,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct HttpSourceConfig {
    pub name: String,
    pub url: String,
    #[serde(default)]
    pub method: HttpMethod,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub body: Option<String>,
    #[serde(default)]
    pub interval_secs: Option<NonZeroU64>,
    #[serde(default)]
    pub interval_ms: Option<NonZeroU64>,
    #[serde(default)]
    pub timeout_secs: Option<NonZeroU64>,
    #[serde(default)]
    pub timeout_ms: Option<NonZeroU64>,
    #[serde(default)]
    pub expected_status: Vec<u16>,
    #[serde(default)]
    pub expected_body: Option<String>,
    #[serde(default)]
    pub expected_body_case_insensitive: bool,
    #[serde(default = "default_http_max_body_bytes")]
    pub max_body_bytes: NonZeroUsize,
    #[serde(default)]
    pub emit_mode: HttpEmitMode,
}

impl HttpSourceConfig {
    pub fn effective_interval(&self) -> Duration {
        if let Some(ms) = self.interval_ms {
            return Duration::from_millis(ms.get());
        }
        Duration::from_secs(self.interval_secs.map_or(10, NonZeroU64::get))
    }

    pub fn effective_timeout(&self) -> Duration {
        if let Some(ms) = self.timeout_ms {
            return Duration::from_millis(ms.get());
        }
        Duration::from_secs(self.timeout_secs.map_or(5, NonZeroU64::get))
    }
}

fn default_http_max_body_bytes() -> NonZeroUsize {
    NonZeroUsize::new(4 * 1024).unwrap()
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct DockerSourceConfig {
    pub name: String,
    #[serde(default)]
    pub containers: Vec<String>,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub from_beginning: bool,
    #[serde(default = "default_docker_discovery_interval_ms")]
    pub discovery_interval_ms: NonZeroU64,
}

fn default_docker_discovery_interval_ms() -> NonZeroU64 {
    NonZeroU64::new(2_000).unwrap()
}

#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum SocketProtocol {
    #[default]
    Tcp,
    Udp,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct SocketSourceConfig {
    pub name: String,
    pub listen: SocketAddr,
    #[serde(default)]
    pub protocol: SocketProtocol,
    #[serde(default = "default_socket_max_connections")]
    pub max_connections: NonZeroUsize,
    #[serde(default = "default_socket_max_line_bytes")]
    pub max_line_bytes: NonZeroUsize,
}

fn default_socket_max_connections() -> NonZeroUsize {
    NonZeroUsize::new(64).unwrap()
}

fn default_socket_max_line_bytes() -> NonZeroUsize {
    NonZeroUsize::new(256 * 1024).unwrap()
}

/// Destination configuration: File, Telegram, or Webhook.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DestinationConfig {
    File(FileDestinationConfig),
    Telegram(TelegramDestinationConfig),
    Webhook(WebhookDestinationConfig),
}

impl DestinationConfig {
    pub fn template(&self) -> Option<&str> {
        match self {
            DestinationConfig::File(c) => c.template.as_deref(),
            DestinationConfig::Telegram(c) => c.template.as_deref(),
            DestinationConfig::Webhook(c) => c.template.as_deref(),
        }
    }

    pub fn queue_size(&self) -> usize {
        match self {
            DestinationConfig::File(c) => c.queue_size,
            DestinationConfig::Telegram(c) => c.queue_size,
            DestinationConfig::Webhook(c) => c.queue_size,
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct FileDestinationConfig {
    pub path: PathBuf,
    #[serde(default)]
    pub archive_dir: Option<PathBuf>,
    #[serde(default)]
    pub archive_prefix: Option<String>,
    #[serde(default)]
    pub max_file_size_bytes: Option<u64>,
    #[serde(default)]
    pub max_file_size_mb: Option<u64>,
    #[serde(default = "default_retention_days")]
    pub retention_days: u32,
    #[serde(default = "default_file_queue_size")]
    pub queue_size: usize,
    #[serde(default = "default_flush_interval_ms")]
    pub flush_interval_ms: u64,
    #[serde(default)]
    pub template: Option<String>,
    #[serde(default)]
    pub use_utc: bool,
}

impl FileDestinationConfig {
    pub fn effective_max_file_size_bytes(&self) -> u64 {
        if let Some(bytes) = self.max_file_size_bytes {
            return bytes.max(1024);
        }
        let mb = self.max_file_size_mb.unwrap_or(50);
        mb.saturating_mul(1024 * 1024).max(1024)
    }

    pub fn effective_archive_dir(&self) -> PathBuf {
        if let Some(dir) = &self.archive_dir {
            return dir.clone();
        }
        self.path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .join("archive")
    }

    pub fn effective_archive_prefix(&self) -> String {
        if let Some(prefix) = &self.archive_prefix {
            return prefix.clone();
        }
        self.path
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("logs")
            .to_string()
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct SpamGuardConfig {
    #[serde(default = "default_cooldown_secs")]
    pub cooldown_secs: u64,
    #[serde(default = "default_burst_window_secs")]
    pub burst_window_secs: u64,
    #[serde(default = "default_burst_threshold")]
    pub burst_threshold: usize,
    #[serde(default = "default_max_dedupe_keys")]
    pub max_dedupe_keys: usize,
}

impl Default for SpamGuardConfig {
    fn default() -> Self {
        Self {
            cooldown_secs: default_cooldown_secs(),
            burst_window_secs: default_burst_window_secs(),
            burst_threshold: default_burst_threshold(),
            max_dedupe_keys: default_max_dedupe_keys(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct TelegramRateLimitConfig {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_telegram_global_per_sec")]
    pub global_per_sec: u32,
    #[serde(default = "default_telegram_per_chat_per_sec")]
    pub per_chat_per_sec: u32,
    #[serde(default = "default_telegram_per_group_per_min")]
    pub per_group_per_min: u32,
    #[serde(default = "default_telegram_max_pending_messages")]
    pub max_pending_messages: usize,
}

impl Default for TelegramRateLimitConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            global_per_sec: default_telegram_global_per_sec(),
            per_chat_per_sec: default_telegram_per_chat_per_sec(),
            per_group_per_min: default_telegram_per_group_per_min(),
            max_pending_messages: default_telegram_max_pending_messages(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct TelegramDestinationConfig {
    #[serde(default)]
    pub bot_token_env: Option<String>,
    #[serde(default)]
    pub bot_token_file: Option<PathBuf>,
    #[serde(default)]
    pub bot_token: Option<String>,
    pub chat_id: String,
    #[serde(default = "default_telegram_api_base")]
    pub api_base_url: String,
    #[serde(default = "default_telegram_parse_mode")]
    pub parse_mode: Option<String>,
    #[serde(default)]
    pub template: Option<String>,
    #[serde(default = "default_noti_queue_size")]
    pub queue_size: usize,
    #[serde(default = "default_http_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_http_max_retries")]
    pub max_retries: u32,
    #[serde(default)]
    pub spam_guard: SpamGuardConfig,
    #[serde(default)]
    pub rate_limit: TelegramRateLimitConfig,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum WebhookProvider {
    #[default]
    Generic,
    Slack,
    Discord,
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct WebhookDestinationConfig {
    #[serde(default)]
    pub url_env: Option<String>,
    #[serde(default)]
    pub url_file: Option<PathBuf>,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default)]
    pub provider: WebhookProvider,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    #[serde(default)]
    pub template: Option<String>,
    #[serde(default = "default_noti_queue_size")]
    pub queue_size: usize,
    #[serde(default = "default_http_timeout_secs")]
    pub timeout_secs: u64,
    #[serde(default = "default_http_max_retries")]
    pub max_retries: u32,
    #[serde(default)]
    pub spam_guard: SpamGuardConfig,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum MatchMode {
    #[default]
    Auto,
    Literal,
    Regex,
}

#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum StreamFilter {
    Stdout,
    Stderr,
    Combined,
    Journald,
    File,
    Socket,
    Http,
    All,
}

impl StreamFilter {
    pub fn matches(&self, stream: StreamKind) -> bool {
        match self {
            StreamFilter::All => true,
            StreamFilter::Stdout => matches!(stream, StreamKind::Stdout | StreamKind::Combined),
            StreamFilter::Stderr => matches!(stream, StreamKind::Stderr | StreamKind::Combined),
            StreamFilter::Combined => stream == StreamKind::Combined,
            StreamFilter::Journald => stream == StreamKind::Journald,
            StreamFilter::File => stream == StreamKind::File,
            StreamFilter::Socket => stream == StreamKind::Socket,
            StreamFilter::Http => stream == StreamKind::Http,
        }
    }
}

/// Field matcher definition: accepts either a shorthand string or a detailed table.
#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
#[serde(untagged)]
pub enum FieldMatchConfig {
    Simple(String),
    Detailed {
        pattern: String,
        #[serde(default)]
        mode: MatchMode,
        #[serde(default)]
        case_insensitive: bool,
    },
}

impl FieldMatchConfig {
    pub fn parts(&self) -> (&str, MatchMode, bool) {
        match self {
            FieldMatchConfig::Simple(pattern) => (pattern.as_str(), MatchMode::Auto, false),
            FieldMatchConfig::Detailed {
                pattern,
                mode,
                case_insensitive,
            } => (pattern.as_str(), *mode, *case_insensitive),
        }
    }
}

#[derive(Debug, Clone, Deserialize, PartialEq, Eq)]
pub struct RuleConfig {
    pub name: String,
    #[serde(default)]
    pub sources: Vec<String>,
    #[serde(default)]
    pub streams: Vec<StreamFilter>,
    #[serde(default)]
    pub match_all: bool,
    #[serde(default)]
    pub pattern: Option<String>,
    #[serde(default)]
    pub match_mode: MatchMode,
    #[serde(default)]
    pub case_insensitive: bool,
    #[serde(default)]
    pub fields: BTreeMap<String, FieldMatchConfig>,
    #[serde(default)]
    pub destinations: Vec<String>,
    #[serde(default)]
    pub stop_on_match: bool,
    #[serde(default)]
    pub silence_timeout_secs: Option<u64>,
    #[serde(default)]
    pub silence_max_missed_lines: Option<u64>,
    #[serde(default)]
    pub silence_active_hours: Option<ActiveHours>,
    #[serde(default)]
    pub silence_repeat_secs: Option<u64>,
    #[serde(default = "default_true")]
    pub silence_notify_recovered: bool,
    #[serde(default)]
    pub silence_destinations: Vec<String>,
}

/// Daily local-time window for silence alerts.
#[derive(Debug, Clone, Copy, Deserialize, PartialEq, Eq)]
#[serde(try_from = "String")]
pub struct ActiveHours {
    start: NaiveTime,
    end: NaiveTime,
}

impl TryFrom<String> for ActiveHours {
    type Error = &'static str;

    fn try_from(spec: String) -> Result<Self, Self::Error> {
        let error = "silence_active_hours must use HH:MM-HH:MM";
        let (start, end) = spec.split_once('-').ok_or(error)?;
        let start = parse_hh_mm(start.trim()).ok_or(error)?;
        let end = parse_hh_mm(end.trim()).ok_or(error)?;
        Ok(Self { start, end })
    }
}

fn parse_hh_mm(text: &str) -> Option<NaiveTime> {
    let bytes = text.as_bytes();
    if bytes.len() != 5
        || bytes[2] != b':'
        || !bytes[0].is_ascii_digit()
        || !bytes[1].is_ascii_digit()
        || !bytes[3].is_ascii_digit()
        || !bytes[4].is_ascii_digit()
    {
        return None;
    }
    let hour = (bytes[0] - b'0') as u32 * 10 + (bytes[1] - b'0') as u32;
    let minute = (bytes[3] - b'0') as u32 * 10 + (bytes[4] - b'0') as u32;
    NaiveTime::from_hms_opt(hour, minute, 0)
}

fn resolve_local_utc<Tz: TimeZone>(
    tz: &Tz,
    date: NaiveDate,
    time: NaiveTime,
) -> Option<DateTime<Utc>> {
    let naive = date.and_time(time);
    match tz.from_local_datetime(&naive) {
        LocalResult::Single(dt) => Some(dt.with_timezone(&Utc)),
        LocalResult::Ambiguous(earliest, _) => Some(earliest.with_timezone(&Utc)),
        LocalResult::None => {
            // Spring-forward DST gap: advance to the first valid local minute after the gap.
            for minutes in 1..=180 {
                let candidate = naive + ChronoDuration::minutes(minutes);
                match tz.from_local_datetime(&candidate) {
                    LocalResult::Single(dt) => return Some(dt.with_timezone(&Utc)),
                    LocalResult::Ambiguous(earliest, _) => {
                        return Some(earliest.with_timezone(&Utc))
                    }
                    LocalResult::None => {}
                }
            }
            None
        }
    }
}

impl ActiveHours {
    pub(crate) fn is_all_day(self) -> bool {
        self.start == self.end
    }

    /// Identifies the date the current window opened, including overnight windows and DST transitions.
    pub(crate) fn window_date<Tz: TimeZone>(self, local: DateTime<Tz>) -> Option<NaiveDate> {
        let now_utc = local.with_timezone(&Utc);
        let tz = local.timezone();
        let today = local.date_naive();

        for date in [today.pred_opt(), Some(today), today.succ_opt()]
            .into_iter()
            .flatten()
        {
            let end_date = if self.start < self.end {
                date
            } else {
                date.succ_opt()?
            };
            let start_utc = resolve_local_utc(&tz, date, self.start)?;
            let end_utc = resolve_local_utc(&tz, end_date, self.end)?;
            if start_utc <= now_utc && now_utc < end_utc {
                return Some(date);
            }
        }
        None
    }
}

impl MonitorConfig {
    pub fn from_file(path: &Path) -> Result<Self, ConfigError> {
        let content = fs::read_to_string(path).map_err(|source| ConfigError::Io {
            path: path.to_path_buf(),
            source,
        })?;
        Self::from_toml_str(&content)
    }

    pub fn from_toml_str(content: &str) -> Result<Self, ConfigError> {
        let config: MonitorConfig = toml::from_str(content)?;
        config.validate()?;
        Ok(config)
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self.general.ingest_queue_size == 0 {
            return Err(ConfigError::Validation(
                "general.ingest_queue_size must be > 0".into(),
            ));
        }

        if self.general.matcher_workers == 0 {
            return Err(ConfigError::Validation(
                "general.matcher_workers must be > 0".into(),
            ));
        }

        if self.destinations.is_empty() {
            return Err(ConfigError::Validation(
                "at least one destination must be configured".into(),
            ));
        }

        for (dest_name, dest) in &self.destinations {
            if dest.queue_size() == 0 {
                return Err(ConfigError::Validation(format!(
                    "destination '{dest_name}' queue_size must be > 0"
                )));
            }
            match dest {
                DestinationConfig::Telegram(tg) => {
                    if tg.bot_token.is_none()
                        && tg.bot_token_env.is_none()
                        && tg.bot_token_file.is_none()
                    {
                        return Err(ConfigError::Validation(format!(
                            "telegram destination '{dest_name}' requires bot_token_env, bot_token_file, or bot_token"
                        )));
                    }
                    if tg.chat_id.trim().is_empty() {
                        return Err(ConfigError::Validation(format!(
                            "telegram destination '{dest_name}' requires non-empty chat_id"
                        )));
                    }
                    if tg.rate_limit.enabled
                        && (tg.rate_limit.global_per_sec == 0
                            || tg.rate_limit.per_chat_per_sec == 0
                            || tg.rate_limit.per_group_per_min == 0
                            || tg.rate_limit.max_pending_messages == 0)
                    {
                        return Err(ConfigError::Validation(format!(
                            "telegram destination '{dest_name}' rate_limit values must be > 0 when enabled"
                        )));
                    }
                }
                DestinationConfig::Webhook(wh) => {
                    if wh.url.is_none() && wh.url_env.is_none() && wh.url_file.is_none() {
                        return Err(ConfigError::Validation(format!(
                            "webhook destination '{dest_name}' requires url_env, url_file, or url"
                        )));
                    }
                }
                DestinationConfig::File(_) => {}
            }
        }

        for dest_name in &self.general.drop_alert_destinations {
            if !self.destinations.contains_key(dest_name) {
                return Err(ConfigError::Validation(format!(
                    "general.drop_alert_destinations references unknown destination '{dest_name}'"
                )));
            }
        }

        if self.general.source_alert_interval_secs == 0
            && self.general.source_alert_interval_ms.is_none()
        {
            return Err(ConfigError::Validation(
                "general.source_alert_interval_secs must be > 0".into(),
            ));
        }

        for dest_name in &self.general.source_alert_destinations {
            if !self.destinations.contains_key(dest_name) {
                return Err(ConfigError::Validation(format!(
                    "general.source_alert_destinations references unknown destination '{dest_name}'"
                )));
            }
        }

        let mut rule_names = BTreeSet::new();
        for rule in &self.rules {
            if rule.name.trim().is_empty() {
                return Err(ConfigError::Validation("rule name cannot be empty".into()));
            }
            if !rule_names.insert(rule.name.as_str()) {
                return Err(ConfigError::Validation(format!(
                    "duplicate rule name '{}'",
                    rule.name
                )));
            }
            if !rule.match_all && rule.pattern.is_none() && rule.fields.is_empty() {
                return Err(ConfigError::Validation(format!(
                    "rule '{}' must set match_all = true, pattern, or fields",
                    rule.name
                )));
            }
            for dest_name in &rule.destinations {
                if !self.destinations.contains_key(dest_name) {
                    return Err(ConfigError::Validation(format!(
                        "rule '{}' references unknown destination '{dest_name}'",
                        rule.name
                    )));
                }
            }
            for dest_name in &rule.silence_destinations {
                if !self.destinations.contains_key(dest_name) {
                    return Err(ConfigError::Validation(format!(
                        "rule '{}' silence_destinations references unknown destination '{dest_name}'",
                        rule.name
                    )));
                }
            }
            for (setting, value) in [
                ("silence_timeout_secs", rule.silence_timeout_secs),
                ("silence_max_missed_lines", rule.silence_max_missed_lines),
            ] {
                let Some(value) = value else {
                    continue;
                };
                if value == 0 {
                    return Err(ConfigError::Validation(format!(
                        "rule '{}' {setting} must be > 0",
                        rule.name
                    )));
                }
                if rule.silence_destinations.is_empty() && rule.destinations.is_empty() {
                    return Err(ConfigError::Validation(format!(
                        "rule '{}' has {setting} but no destination configured",
                        rule.name
                    )));
                }
            }
        }

        let mut source_names = BTreeSet::new();
        for source in &self.sources {
            if !source_names.insert(source.name()) {
                return Err(ConfigError::Validation(format!(
                    "duplicate source name '{}'",
                    source.name()
                )));
            }
            if let SourceConfig::Docker(docker) = source {
                if docker.containers.iter().any(|value| value.trim().is_empty())
                    || docker
                        .label
                        .as_ref()
                        .is_some_and(|label| label.trim().is_empty())
                {
                    return Err(ConfigError::Validation(format!(
                        "docker source '{}' has an empty container selector or label",
                        docker.name
                    )));
                }
            }
            if let SourceConfig::Http(http) = source {
                if http.name.trim().is_empty() {
                    return Err(ConfigError::Validation(
                        "http source name cannot be empty".into(),
                    ));
                }
                let url = http.url.trim();
                if !(url.starts_with("http://") || url.starts_with("https://")) {
                    return Err(ConfigError::Validation(format!(
                        "http source '{}' url must start with http:// or https://",
                        http.name
                    )));
                }
                if http
                    .expected_status
                    .iter()
                    .any(|&code| !(100..=599).contains(&code))
                {
                    return Err(ConfigError::Validation(format!(
                        "http source '{}' expected_status codes must be between 100 and 599",
                        http.name
                    )));
                }
                if http.headers.keys().any(|k| k.trim().is_empty()) {
                    return Err(ConfigError::Validation(format!(
                        "http source '{}' contains an empty header name",
                        http.name
                    )));
                }
            }
        }

        Ok(())
    }
}

fn default_ingest_queue_size() -> usize {
    65_536
}
fn default_matcher_workers() -> usize {
    1
}
fn default_file_queue_size() -> usize {
    32_768
}
fn default_noti_queue_size() -> usize {
    4_096
}
fn default_shutdown_timeout_secs() -> u64 {
    10
}
fn default_watchdog_tick_ms() -> u64 {
    500
}
fn default_drop_report_interval_secs() -> u64 {
    30
}
fn default_source_alert_interval_secs() -> u64 {
    15
}
fn default_retention_days() -> u32 {
    90
}
fn default_flush_interval_ms() -> u64 {
    250
}
fn default_cooldown_secs() -> u64 {
    5
}
fn default_burst_window_secs() -> u64 {
    30
}
fn default_burst_threshold() -> usize {
    5
}
fn default_max_dedupe_keys() -> usize {
    2_048
}
fn default_telegram_api_base() -> String {
    "https://api.telegram.org".to_string()
}
fn default_telegram_parse_mode() -> Option<String> {
    Some("HTML".to_string())
}
fn default_telegram_global_per_sec() -> u32 {
    30
}
fn default_telegram_per_chat_per_sec() -> u32 {
    1
}
fn default_telegram_per_group_per_min() -> u32 {
    20
}
fn default_telegram_max_pending_messages() -> usize {
    1_000
}
fn default_http_timeout_secs() -> u64 {
    10
}
fn default_http_max_retries() -> u32 {
    3
}
fn default_restart_delay_ms() -> u64 {
    2_000
}
fn default_true() -> bool {
    true
}
