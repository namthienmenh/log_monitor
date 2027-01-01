use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use aho_corasick::{AhoCorasick, AhoCorasickBuilder, MatchKind};
use regex::{Regex, RegexBuilder, RegexSet};

use crate::config::{ConfigError, MatchMode, RuleConfig, StreamFilter};
use crate::event::{DestinationEnvelope, LogEvent};
use crate::json_extract::FieldSchema;

/// Returns true if a pattern string contains regex metacharacters.
#[inline]
pub fn looks_like_regex(pattern: &str) -> bool {
    pattern.bytes().any(|b| {
        matches!(
            b,
            b'.' | b'*' | b'+' | b'?' | b'[' | b']' | b'(' | b')' | b'{' | b'}' | b'|' | b'^' | b'$' | b'\\'
        )
    })
}

#[inline]
pub fn is_regex_pattern(pattern: &str, mode: MatchMode) -> bool {
    match mode {
        MatchMode::Literal => false,
        MatchMode::Regex => true,
        MatchMode::Auto => looks_like_regex(pattern),
    }
}

#[derive(Debug)]
enum LineCondition {
    Any,
    LiteralCs(usize),
    LiteralCi(usize),
    Regex(usize),
}

#[derive(Debug)]
enum FieldMatcher {
    LiteralCs(String),
    LiteralCi(String),
    Regex(Regex),
}

impl FieldMatcher {
    fn compile(pattern: &str, mode: MatchMode, case_insensitive: bool) -> Result<Self, ConfigError> {
        if is_regex_pattern(pattern, mode) {
            let re = RegexBuilder::new(pattern)
                .case_insensitive(case_insensitive)
                .build()
                .map_err(|e| ConfigError::Validation(format!("invalid field regex '{pattern}': {e}")))?;
            Ok(FieldMatcher::Regex(re))
        } else if case_insensitive {
            Ok(FieldMatcher::LiteralCi(pattern.to_lowercase()))
        } else {
            Ok(FieldMatcher::LiteralCs(pattern.to_string()))
        }
    }

    #[inline]
    fn is_match(&self, value: &str) -> bool {
        match self {
            FieldMatcher::LiteralCs(needle) => value.contains(needle.as_str()),
            FieldMatcher::LiteralCi(needle_lower) => value.to_lowercase().contains(needle_lower.as_str()),
            FieldMatcher::Regex(re) => re.is_match(value),
        }
    }
}

#[derive(Debug)]
struct CompiledFieldCondition {
    field_id: usize,
    matcher: FieldMatcher,
}

#[derive(Debug)]
struct CompiledRule {
    name: Arc<str>,
    sources: Vec<String>,
    streams: Vec<StreamFilter>,
    line_condition: LineCondition,
    field_conditions: Vec<CompiledFieldCondition>,
    dest_ids: Vec<usize>,
    watchdog_slot: Option<Arc<AtomicU64>>,
    stop_on_match: bool,
}

impl CompiledRule {
    #[inline]
    fn matches_source_and_stream(&self, event: &LogEvent) -> bool {
        if !self.sources.is_empty() && !self.sources.iter().any(|s| s == event.source.as_ref()) {
            return false;
        }
        if !self.streams.is_empty() && !self.streams.iter().any(|f| f.matches(event.stream)) {
            return false;
        }
        true
    }
}

/// Reusable scratch buffers to keep matching allocation-free on the hot path.
pub struct MatchScratch {
    lit_cs_hits: Vec<bool>,
    lit_ci_hits: Vec<bool>,
    regex_hits: Vec<bool>,
    dest_sent: Vec<bool>,
}

/// High-speed compiled rule matcher combining Aho-Corasick (literals), RegexSet (regexes),
/// and lazy selective JSON field matching.
pub struct MatcherEngine {
    literal_cs: Option<AhoCorasick>,
    literal_cs_count: usize,
    literal_ci: Option<AhoCorasick>,
    literal_ci_count: usize,
    regex_set: Option<RegexSet>,
    regex_count: usize,
    rules: Vec<CompiledRule>,
    schema: Arc<FieldSchema>,
    dest_count: usize,
}

impl MatcherEngine {
    pub fn compile(
        rules: &[RuleConfig],
        dest_name_to_id: &HashMap<String, usize>,
        schema: Arc<FieldSchema>,
        watchdog_slots: &HashMap<String, Arc<AtomicU64>>,
    ) -> Result<Self, ConfigError> {
        let mut lit_cs_patterns: Vec<String> = Vec::new();
        let mut lit_ci_patterns: Vec<String> = Vec::new();
        let mut regex_patterns: Vec<String> = Vec::new();
        let mut compiled_rules = Vec::with_capacity(rules.len());

        for rule in rules {
            let line_condition = if let Some(pattern) = &rule.pattern {
                if is_regex_pattern(pattern, rule.match_mode) {
                    let id = regex_patterns.len();
                    let full_pat = if rule.case_insensitive {
                        format!("(?i){pattern}")
                    } else {
                        pattern.clone()
                    };
                    // Validate regex individually for clear error messages.
                    Regex::new(&full_pat).map_err(|e| {
                        ConfigError::Validation(format!(
                            "rule '{}' has invalid regex '{pattern}': {e}",
                            rule.name
                        ))
                    })?;
                    regex_patterns.push(full_pat);
                    LineCondition::Regex(id)
                } else if rule.case_insensitive {
                    let id = lit_ci_patterns.len();
                    lit_ci_patterns.push(pattern.clone());
                    LineCondition::LiteralCi(id)
                } else {
                    let id = lit_cs_patterns.len();
                    lit_cs_patterns.push(pattern.clone());
                    LineCondition::LiteralCs(id)
                }
            } else {
                LineCondition::Any
            };

            let mut field_conditions = Vec::with_capacity(rule.fields.len());
            for (field_path, field_cfg) in &rule.fields {
                let (pat, mode, ci) = field_cfg.parts();
                let field_id = schema.field_id(field_path).ok_or_else(|| {
                    ConfigError::Validation(format!(
                        "internal error: field '{field_path}' missing from schema"
                    ))
                })?;
                let matcher = FieldMatcher::compile(pat, mode, ci)?;
                field_conditions.push(CompiledFieldCondition { field_id, matcher });
            }

            let mut dest_ids = Vec::with_capacity(rule.destinations.len());
            for name in &rule.destinations {
                let &id = dest_name_to_id.get(name).ok_or_else(|| {
                    ConfigError::Validation(format!(
                        "rule '{}' references unknown destination '{name}'",
                        rule.name
                    ))
                })?;
                if !dest_ids.contains(&id) {
                    dest_ids.push(id);
                }
            }

            compiled_rules.push(CompiledRule {
                name: Arc::from(rule.name.as_str()),
                sources: rule.sources.clone(),
                streams: rule.streams.clone(),
                line_condition,
                field_conditions,
                dest_ids,
                watchdog_slot: watchdog_slots.get(&rule.name).cloned(),
                stop_on_match: rule.stop_on_match,
            });
        }

        let literal_cs = if lit_cs_patterns.is_empty() {
            None
        } else {
            Some(
                AhoCorasickBuilder::new()
                    .match_kind(MatchKind::Standard)
                    .build(&lit_cs_patterns)
                    .map_err(|e| ConfigError::Validation(format!("aho-corasick build error: {e}")))?,
            )
        };

        let literal_ci = if lit_ci_patterns.is_empty() {
            None
        } else {
            Some(
                AhoCorasickBuilder::new()
                    .ascii_case_insensitive(true)
                    .match_kind(MatchKind::Standard)
                    .build(&lit_ci_patterns)
                    .map_err(|e| ConfigError::Validation(format!("aho-corasick build error: {e}")))?,
            )
        };

        let regex_set = if regex_patterns.is_empty() {
            None
        } else {
            Some(
                RegexSet::new(&regex_patterns)
                    .map_err(|e| ConfigError::Validation(format!("regex set build error: {e}")))?,
            )
        };

        Ok(Self {
            literal_cs,
            literal_cs_count: lit_cs_patterns.len(),
            literal_ci,
            literal_ci_count: lit_ci_patterns.len(),
            regex_set,
            regex_count: regex_patterns.len(),
            rules: compiled_rules,
            schema,
            dest_count: dest_name_to_id.len(),
        })
    }

    pub fn new_scratch(&self) -> MatchScratch {
        MatchScratch {
            lit_cs_hits: vec![false; self.literal_cs_count],
            lit_ci_hits: vec![false; self.literal_ci_count],
            regex_hits: vec![false; self.regex_count],
            dest_sent: vec![false; self.dest_count],
        }
    }

    /// Evaluate a single event against all compiled rules and invoke `dispatch(dest_id, envelope)`
    /// for every distinct matched destination (supporting multi-destination fan-out per line).
    pub fn evaluate<F>(&self, event: LogEvent, scratch: &mut MatchScratch, mut dispatch: F)
    where
        F: FnMut(usize, DestinationEnvelope),
    {
        scratch.lit_cs_hits.fill(false);
        scratch.lit_ci_hits.fill(false);
        scratch.regex_hits.fill(false);
        scratch.dest_sent.fill(false);

        let text = event.match_text();

        if let Some(ac) = &self.literal_cs {
            for m in ac.find_overlapping_iter(text) {
                scratch.lit_cs_hits[m.pattern().as_usize()] = true;
            }
        }
        if let Some(ac) = &self.literal_ci {
            for m in ac.find_overlapping_iter(text) {
                scratch.lit_ci_hits[m.pattern().as_usize()] = true;
            }
        }
        if let Some(re_set) = &self.regex_set {
            for idx in re_set.matches(text).into_iter() {
                scratch.regex_hits[idx] = true;
            }
        }

        let mut event_opt = Some(event);
        let mut shared_event: Option<Arc<LogEvent>> = None;
        let mut parsed_json_attempted = event_opt.as_ref().unwrap().fields.is_some();
        let mut extracted_fields = event_opt.as_ref().unwrap().fields.clone();
        let mut now_ms_cached: Option<u64> = None;

        for rule in &self.rules {
            let current_ref = shared_event
                .as_deref()
                .or(event_opt.as_ref())
                .expect("event always present");
            if !rule.matches_source_and_stream(current_ref) {
                continue;
            }

            let line_ok = match rule.line_condition {
                LineCondition::Any => true,
                LineCondition::LiteralCs(id) => scratch.lit_cs_hits[id],
                LineCondition::LiteralCi(id) => scratch.lit_ci_hits[id],
                LineCondition::Regex(id) => scratch.regex_hits[id],
            };
            if !line_ok {
                continue;
            }

            if !rule.field_conditions.is_empty() {
                if !parsed_json_attempted {
                    parsed_json_attempted = true;
                    extracted_fields = self.schema.extract(current_ref.match_text()).map(Arc::new);
                    if let Some(fields) = extracted_fields.clone() {
                        if let Some(ev) = event_opt.as_mut() {
                            ev.fields = Some(fields);
                        } else if let Some(arc) = shared_event.as_ref() {
                            shared_event = Some(Arc::new(arc.with_fields(fields)));
                        }
                    }
                }
                let Some(fields) = extracted_fields.as_deref() else {
                    continue;
                };
                let fields_ok = rule.field_conditions.iter().all(|cond| {
                    fields
                        .get(cond.field_id)
                        .map(|val| cond.matcher.is_match(val))
                        .unwrap_or(false)
                });
                if !fields_ok {
                    continue;
                }
            }

            // Rule matched! Update lock-free watchdog timestamp if configured.
            if let Some(slot) = &rule.watchdog_slot {
                let now = *now_ms_cached.get_or_insert_with(current_epoch_ms);
                slot.fetch_max(now, Ordering::Relaxed);
            }

            // Move `event` into Arc once without cloning its String payload.
            let arc_event = shared_event.get_or_insert_with(|| {
                let mut ev = event_opt.take().expect("event moved once");
                if ev.fields.is_none() {
                    ev.fields = extracted_fields.clone();
                }
                Arc::new(ev)
            });

            for &dest_id in &rule.dest_ids {
                if !scratch.dest_sent[dest_id] {
                    scratch.dest_sent[dest_id] = true;
                    dispatch(
                        dest_id,
                        DestinationEnvelope {
                            event: Arc::clone(arc_event),
                            matched_rule: Some(Arc::clone(&rule.name)),
                        },
                    );
                }
            }

            if rule.stop_on_match {
                break;
            }
        }
    }
}

#[inline]
pub fn current_epoch_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MonitorConfig;
    use crate::event::StreamKind;

    #[test]
    fn auto_detects_literal_vs_regex() {
        assert!(!looks_like_regex("ERROR"));
        assert!(!looks_like_regex("Connection refused"));
        assert!(looks_like_regex("ERROR|CRITICAL"));
        assert!(looks_like_regex("timeout.*ms"));
        assert!(looks_like_regex(r"\[ERROR\]"));
    }

    #[test]
    fn fan_out_single_log_to_multiple_destinations_without_duplicate_delivery() {
        let toml = r#"
[destinations.all_file]
type = "file"
path = "/tmp/all.log"

[destinations.err_file]
type = "file"
path = "/tmp/err.log"

[destinations.tg_ops]
type = "telegram"
bot_token = "dummy"
chat_id = "123"

[destinations.wh_pay]
type = "webhook"
url = "http://127.0.0.1:9999/hook"

[[rules]]
name = "all"
match_all = true
destinations = ["all_file"]

[[rules]]
name = "errors"
pattern = "ERROR"
destinations = ["err_file", "tg_ops"]

[[rules]]
name = "payment_timeout"
fields = { level = "ERROR|CRITICAL", component = "payment" }
pattern = "timeout"
destinations = ["err_file", "tg_ops", "wh_pay"]
"#;
        let cfg = MonitorConfig::from_toml_str(toml).unwrap();
        let dest_map: HashMap<String, usize> = cfg
            .destinations
            .keys()
            .enumerate()
            .map(|(i, k)| (k.clone(), i))
            .collect();
        let wh_pay_id = dest_map["wh_pay"];
        let schema = Arc::new(FieldSchema::build(["level", "component"]));
        let engine = MatcherEngine::compile(&cfg.rules, &dest_map, schema, &HashMap::new()).unwrap();
        let mut scratch = engine.new_scratch();

        let event = LogEvent::new_log(
            Arc::from("pay"),
            StreamKind::Stdout,
            r#"{"level":"ERROR","component":"payment","message":"gateway timeout"}"#.to_string(),
            true,
        );

        let mut delivered: Vec<usize> = Vec::new();
        engine.evaluate(event, &mut scratch, |dest_id, env| {
            delivered.push(dest_id);
            if dest_id == wh_pay_id {
                assert!(env.event.fields.is_some());
            }
        });

        // Should fan out to all 4 destinations, each exactly once (no duplicate on err_file / tg_ops).
        delivered.sort();
        assert_eq!(delivered, vec![0, 1, 2, 3]);
    }
}
