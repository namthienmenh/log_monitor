use std::collections::BTreeSet;

use crate::event::{DestinationEnvelope, EventKind};
use crate::json_extract::FieldSchema;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BuiltinField {
    Raw,
    Clean,
    Source,
    DockerContainer,
    DockerContainerId,
    Stream,
    Timestamp,
    Rule,
    AlertKind,
}

#[derive(Debug, Clone)]
enum Segment {
    Literal(String),
    Builtin(BuiltinField),
    JsonField {
        field_id: Option<usize>,
        fallback: Option<String>,
    },
}

/// Pre-compiled message template (e.g. `"<b>[{level}]</b> {component}: {message}"`).
#[derive(Debug, Clone)]
pub struct CompiledTemplate {
    segments: Vec<Segment>,
    uses_json_fields: bool,
}

impl CompiledTemplate {
    /// Collect all non-builtin JSON field paths referenced by a template string.
    pub fn collect_json_fields(template: &str, out: &mut BTreeSet<String>) {
        for placeholder in parse_placeholders(template) {
            let (name, _) = split_fallback(placeholder);
            if parse_builtin(name).is_none() && !name.is_empty() {
                out.insert(name.to_string());
            }
        }
    }

    /// Compile a template string against a `FieldSchema`.
    pub fn compile(template: &str, schema: &FieldSchema) -> Self {
        let mut segments = Vec::new();
        let mut uses_json_fields = false;
        let bytes = template.as_bytes();
        let mut i = 0;
        let mut literal_buf = String::new();

        while i < bytes.len() {
            if bytes[i] == b'{' {
                if i + 1 < bytes.len() && bytes[i + 1] == b'{' {
                    literal_buf.push('{');
                    i += 2;
                    continue;
                }
                if let Some(rel_end) = template[i + 1..].find('}') {
                    let placeholder = &template[i + 1..i + 1 + rel_end];
                    if !literal_buf.is_empty() {
                        segments.push(Segment::Literal(std::mem::take(&mut literal_buf)));
                    }
                    let (name, fallback) = split_fallback(placeholder);
                    if let Some(builtin) = parse_builtin(name) {
                        segments.push(Segment::Builtin(builtin));
                    } else {
                        uses_json_fields = true;
                        segments.push(Segment::JsonField {
                            field_id: schema.field_id(name),
                            fallback: fallback.map(str::to_string),
                        });
                    }
                    i += rel_end + 2;
                    continue;
                }
            } else if bytes[i] == b'}' && i + 1 < bytes.len() && bytes[i + 1] == b'}' {
                literal_buf.push('}');
                i += 2;
                continue;
            }

            let ch = template[i..].chars().next().unwrap();
            literal_buf.push(ch);
            i += ch.len_utf8();
        }

        if !literal_buf.is_empty() {
            segments.push(Segment::Literal(literal_buf));
        }

        Self {
            segments,
            uses_json_fields,
        }
    }

    #[inline]
    pub fn uses_json_fields(&self) -> bool {
        self.uses_json_fields
    }

    /// Render the template for an envelope.
    /// When `html_escape_values` is true, substituted dynamic values are HTML-escaped while
    /// static literal segments (such as `<b>...</b>`) remain intact.
    pub fn render(
        &self,
        envelope: &DestinationEnvelope,
        schema: &FieldSchema,
        html_escape_values: bool,
    ) -> String {
        // Lazy JSON parse if the event wasn't parsed during matching (e.g. text-only rule).
        let lazy_fields = if self.uses_json_fields && envelope.event.fields.is_none() {
            schema.extract(envelope.event.match_text())
        } else {
            None
        };
        let fields_ref = envelope.event.fields.as_deref().or(lazy_fields.as_ref());

        // If the template expects JSON fields but the line is not JSON (or is an internal alert),
        // fall back cleanly to raw/alert text when no JSON field resolved.
        let mut out = String::with_capacity(envelope.event.raw_line.len().min(512) + 64);
        let mut any_json_resolved = false;

        for segment in &self.segments {
            match segment {
                Segment::Literal(text) => out.push_str(text),
                Segment::Builtin(builtin) => {
                    let val: String;
                    let text = match builtin {
                        BuiltinField::Raw => envelope.event.raw_line.as_ref(),
                        BuiltinField::Clean => envelope.event.match_text(),
                        BuiltinField::Source => envelope.event.source.as_ref(),
                        BuiltinField::DockerContainer => envelope
                            .event
                            .docker_container
                            .as_ref()
                            .map_or("", |container| container.name.as_str()),
                        BuiltinField::DockerContainerId => envelope
                            .event
                            .docker_container
                            .as_ref()
                            .map_or("", |container| container.id.as_str()),
                        BuiltinField::Stream => envelope.event.stream.as_str(),
                        BuiltinField::Timestamp => {
                            val = envelope.event.timestamp_rfc3339();
                            &val
                        }
                        BuiltinField::Rule => envelope.matched_rule.as_deref().unwrap_or(""),
                        BuiltinField::AlertKind => match &envelope.event.kind {
                            EventKind::Alert { alert_kind, .. } => alert_kind.as_str(),
                            EventKind::Log => "log",
                        },
                    };
                    push_value(&mut out, text, html_escape_values);
                }
                Segment::JsonField { field_id, fallback } => {
                    let value = field_id.and_then(|id| fields_ref.and_then(|f| f.get(id)));
                    if let Some(v) = value {
                        any_json_resolved = true;
                        push_value(&mut out, v, html_escape_values);
                    } else if let Some(fb) = fallback {
                        push_value(&mut out, fb, html_escape_values);
                    }
                }
            }
        }

        if self.uses_json_fields && !any_json_resolved && fields_ref.is_none() {
            // Non-JSON line (or synthetic alert): return clean default message instead of empty brackets.
            let mut fallback = String::new();
            let prefix = format!(
                "[{}] ",
                envelope.matched_rule.as_deref().unwrap_or(&envelope.event.source)
            );
            push_value(&mut fallback, &prefix, html_escape_values);
            push_value(&mut fallback, envelope.event.match_text(), html_escape_values);
            return fallback;
        }

        out
    }
}

fn push_value(out: &mut String, value: &str, html_escape: bool) {
    if html_escape {
        escape_html_into(out, value);
    } else {
        out.push_str(value);
    }
}

pub fn escape_html_into(out: &mut String, input: &str) {
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            _ => out.push(ch),
        }
    }
}

pub fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len() + 16);
    escape_html_into(&mut out, input);
    out
}

/// Truncate a UTF-8 string cleanly at a character boundary so it fits within `max_chars`.
pub fn truncate_chars(input: &str, max_chars: usize) -> String {
    let mut chars = input.chars();
    let mut out = String::with_capacity(input.len().min(max_chars * 4));
    for _ in 0..max_chars {
        match chars.next() {
            Some(c) => out.push(c),
            None => return out,
        }
    }
    if chars.next().is_some() {
        out.push_str("...");
    }
    out
}

fn parse_placeholders(template: &str) -> Vec<&str> {
    let mut result = Vec::new();
    let bytes = template.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'{' {
            if i + 1 < bytes.len() && bytes[i + 1] == b'{' {
                i += 2;
                continue;
            }
            if let Some(rel_end) = template[i + 1..].find('}') {
                result.push(&template[i + 1..i + 1 + rel_end]);
                i += rel_end + 2;
                continue;
            }
        }
        i += 1;
    }
    result
}

fn split_fallback(placeholder: &str) -> (&str, Option<&str>) {
    match placeholder.split_once('|') {
        Some((name, fallback)) => (name.trim(), Some(fallback)),
        None => (placeholder.trim(), None),
    }
}

fn parse_builtin(name: &str) -> Option<BuiltinField> {
    match name {
        "raw" => Some(BuiltinField::Raw),
        "clean" => Some(BuiltinField::Clean),
        "source" => Some(BuiltinField::Source),
        "docker_container" => Some(BuiltinField::DockerContainer),
        "docker_container_id" => Some(BuiltinField::DockerContainerId),
        "stream" => Some(BuiltinField::Stream),
        "timestamp" => Some(BuiltinField::Timestamp),
        "rule" => Some(BuiltinField::Rule),
        "alert_kind" => Some(BuiltinField::AlertKind),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::event::{LogEvent, StreamKind};

    #[test]
    fn renders_json_template_with_html_escaping_and_lazy_parse() {
        let mut keys = BTreeSet::new();
        let tpl_str = "<b>[{level}]</b> ({source}/{component|unknown}): {message}";
        CompiledTemplate::collect_json_fields(tpl_str, &mut keys);
        let schema = FieldSchema::build(keys.iter().map(String::as_str));
        let tpl = CompiledTemplate::compile(tpl_str, &schema);

        let event = Arc::new(LogEvent::new_log(
            Arc::from("pay-svc"),
            StreamKind::Stdout,
            r#"{"level":"ERROR","component":"checkout","message":"x < 5 & y > 2"}"#.to_string(),
            true,
        ));
        let env = DestinationEnvelope {
            event,
            matched_rule: Some(Arc::from("err_rule")),
        };

        let rendered = tpl.render(&env, &schema, true);
        assert_eq!(
            rendered,
            "<b>[ERROR]</b> (pay-svc/checkout): x &lt; 5 &amp; y &gt; 2"
        );
    }

    #[test]
    fn falls_back_gracefully_for_non_json_lines() {
        let schema = FieldSchema::build(["level", "message"]);
        let tpl = CompiledTemplate::compile("[{level}] {message}", &schema);
        let event = Arc::new(LogEvent::new_log(
            Arc::from("worker"),
            StreamKind::Stderr,
            "plain crash <oops>".to_string(),
            true,
        ));
        let env = DestinationEnvelope {
            event,
            matched_rule: Some(Arc::from("crash")),
        };
        let rendered = tpl.render(&env, &schema, true);
        assert_eq!(rendered, "[crash] plain crash &lt;oops&gt;");
    }
}
