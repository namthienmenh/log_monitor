use std::borrow::Cow;
use std::sync::Arc;
use std::time::SystemTime;

use chrono::{DateTime, Local};

use crate::json_extract::ExtractedFields;

/// Origin stream of an ingested log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamKind {
    Stdout,
    Stderr,
    Combined,
    Journald,
    File,
    Socket,
    Http,
    System,
}

impl StreamKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            StreamKind::Stdout => "stdout",
            StreamKind::Stderr => "stderr",
            StreamKind::Combined => "combined",
            StreamKind::Journald => "journald",
            StreamKind::File => "file",
            StreamKind::Socket => "socket",
            StreamKind::Http => "http",
            StreamKind::System => "system",
        }
    }
}

/// Kind of synthetic alert generated internally by the monitor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AlertKind {
    SilenceTimeout,
    SilenceRecovered,
    QueueDropped,
    SourceUnavailable,
}

impl AlertKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            AlertKind::SilenceTimeout => "silence_timeout",
            AlertKind::SilenceRecovered => "silence_recovered",
            AlertKind::QueueDropped => "queue_dropped",
            AlertKind::SourceUnavailable => "source_unavailable",
        }
    }
}

/// Distinguishes regular ingested log lines from internal monitor alerts.
#[derive(Debug, Clone)]
pub enum EventKind {
    Log,
    Alert {
        rule_name: Arc<str>,
        alert_kind: AlertKind,
    },
}

/// Immutable, reference-counted log event shared across matcher and destinations without copying text.
#[derive(Debug, Clone)]
pub struct LogEvent {
    pub source: Arc<str>,
    pub stream: StreamKind,
    pub timestamp: SystemTime,
    pub raw_line: String,
    pub clean_line: Option<String>,
    pub fields: Option<Arc<ExtractedFields>>,
    pub kind: EventKind,
    pub docker_container: Option<Arc<DockerContainer>>,
}

#[derive(Debug, Clone)]
pub struct DockerContainer {
    pub id: String,
    pub name: String,
}

impl LogEvent {
    pub(crate) fn source_label(&self) -> Cow<'_, str> {
        match &self.docker_container {
            Some(container) => Cow::Owned(format!("{}/{}", self.source, container.name)),
            None => Cow::Borrowed(&self.source),
        }
    }

    /// Create a regular log event. Computes `clean_line` only if ANSI escape bytes are present.
    pub fn new_log(
        source: Arc<str>,
        stream: StreamKind,
        raw_line: String,
        strip_ansi: bool,
    ) -> Self {
        let clean_line = if strip_ansi && raw_line.as_bytes().contains(&0x1b) {
            Some(strip_ansi_codes(&raw_line))
        } else {
            None
        };
        Self {
            source,
            stream,
            timestamp: SystemTime::now(),
            raw_line,
            clean_line,
            fields: None,
            kind: EventKind::Log,
            docker_container: None,
        }
    }

    /// Create an internal alert event (e.g. watchdog silence timeout, recovered, queue drop notice).
    pub fn new_alert(
        source: Arc<str>,
        rule_name: Arc<str>,
        alert_kind: AlertKind,
        message: String,
    ) -> Self {
        Self {
            source,
            stream: StreamKind::System,
            timestamp: SystemTime::now(),
            raw_line: message,
            clean_line: None,
            fields: None,
            kind: EventKind::Alert {
                rule_name,
                alert_kind,
            },
            docker_container: None,
        }
    }

    /// Return the ANSI-stripped text when available, otherwise the raw line.
    #[inline]
    pub fn match_text(&self) -> &str {
        self.clean_line.as_deref().unwrap_or(&self.raw_line)
    }

    /// Format timestamp lazily to local RFC3339 (only called when needed by templates/webhooks).
    pub fn timestamp_rfc3339(&self) -> String {
        DateTime::<Local>::from(self.timestamp).to_rfc3339()
    }

    /// Clone this event with extracted JSON fields attached.
    pub fn with_fields(&self, fields: Arc<ExtractedFields>) -> Self {
        let mut cloned = self.clone();
        cloned.fields = Some(fields);
        cloned
    }
}

/// Envelope delivered to a specific destination worker queue.
#[derive(Debug, Clone)]
pub struct DestinationEnvelope {
    pub event: Arc<LogEvent>,
    pub matched_rule: Option<Arc<str>>,
}

/// Fast single-pass ANSI CSI / OSC escape sequence stripper.
/// Only called when the line contains byte 0x1b.
pub fn strip_ansi_codes(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == 0x1b {
            i += 1;
            if i < bytes.len() {
                match bytes[i] {
                    // CSI: ESC [ ... final byte 0x40..=0x7E
                    b'[' => {
                        i += 1;
                        while i < bytes.len() && !(0x40..=0x7E).contains(&bytes[i]) {
                            i += 1;
                        }
                        if i < bytes.len() {
                            i += 1;
                        }
                    }
                    // OSC: ESC ] ... BEL or ESC \
                    b']' => {
                        i += 1;
                        while i < bytes.len() {
                            if bytes[i] == 0x07 {
                                i += 1;
                                break;
                            }
                            if bytes[i] == 0x1b && i + 1 < bytes.len() && bytes[i + 1] == b'\\' {
                                i += 2;
                                break;
                            }
                            i += 1;
                        }
                    }
                    // Single-character escape
                    _ => {
                        i += 1;
                    }
                }
            }
        } else {
            let start = i;
            while i < bytes.len() && bytes[i] != 0x1b {
                i += 1;
            }
            out.push_str(&input[start..i]);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn strip_ansi_removes_color_sequences_and_preserves_utf8() {
        let input = "\x1b[31mERROR\x1b[0m kết nối thất bại \x1b[1;33mtimeout\x1b[0m";
        assert_eq!(strip_ansi_codes(input), "ERROR kết nối thất bại timeout");
    }

    #[test]
    fn new_log_skips_allocation_when_no_ansi() {
        let event = LogEvent::new_log(
            Arc::from("api"),
            StreamKind::Stdout,
            "plain log line".to_string(),
            true,
        );
        assert!(event.clean_line.is_none());
        assert_eq!(event.match_text(), "plain log line");
    }
}
