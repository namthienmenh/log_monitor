use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::Duration;

use crossbeam_channel::Receiver;

use crate::config::RuleConfig;
use crate::event::{AlertKind, DestinationEnvelope, LogEvent};
use crate::matcher::current_epoch_ms;

#[derive(Debug)]
struct WatchdogEntry {
    rule_name: Arc<str>,
    timeout_ms: u64,
    repeat_ms: Option<u64>,
    notify_recovered: bool,
    dest_ids: Vec<usize>,
    last_matched_ms: Arc<AtomicU64>,
    silenced: bool,
    last_alert_ms: u64,
}

/// Lock-free silence / heartbeat watchdog monitor.
/// Matcher threads update `AtomicU64` timestamps; this thread checks them periodically.
pub struct WatchdogSpec {
    entries: Vec<WatchdogEntry>,
    pub slots: HashMap<String, Arc<AtomicU64>>,
}

impl WatchdogSpec {
    pub fn from_rules(rules: &[RuleConfig], dest_name_to_id: &HashMap<String, usize>) -> Self {
        let now = current_epoch_ms();
        let mut entries = Vec::new();
        let mut slots = HashMap::new();

        for rule in rules {
            let Some(timeout_secs) = rule.silence_timeout_secs else {
                continue;
            };
            let dest_names = if rule.silence_destinations.is_empty() {
                &rule.destinations
            } else {
                &rule.silence_destinations
            };
            let mut dest_ids = Vec::with_capacity(dest_names.len());
            for name in dest_names {
                if let Some(&id) = dest_name_to_id.get(name) {
                    if !dest_ids.contains(&id) {
                        dest_ids.push(id);
                    }
                }
            }
            if dest_ids.is_empty() {
                continue;
            }

            let slot = Arc::new(AtomicU64::new(now));
            slots.insert(rule.name.clone(), Arc::clone(&slot));
            entries.push(WatchdogEntry {
                rule_name: Arc::from(rule.name.as_str()),
                timeout_ms: timeout_secs.saturating_mul(1000),
                repeat_ms: rule.silence_repeat_secs.map(|s| s.saturating_mul(1000)),
                notify_recovered: rule.silence_notify_recovered,
                dest_ids,
                last_matched_ms: slot,
                silenced: false,
                last_alert_ms: 0,
            });
        }

        Self { entries, slots }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Spawn the watchdog thread. It exits immediately when `shutdown_rx` receives or disconnects.
    pub fn spawn<F>(
        mut self,
        tick_ms: u64,
        shutdown_rx: Receiver<()>,
        mut send_to_dest: F,
    ) -> JoinHandle<()>
    where
        F: FnMut(usize, DestinationEnvelope) + Send + 'static,
    {
        let tick = Duration::from_millis(tick_ms.max(50));
        thread::Builder::new()
            .name("logmon-watchdog".to_string())
            .spawn(move || loop {
                match shutdown_rx.recv_timeout(tick) {
                    Ok(()) | Err(crossbeam_channel::RecvTimeoutError::Disconnected) => break,
                    Err(crossbeam_channel::RecvTimeoutError::Timeout) => {
                        let now = current_epoch_ms();
                        check_entries(&mut self.entries, now, &mut send_to_dest);
                    }
                }
            })
            .expect("failed to spawn watchdog thread")
    }
}

fn check_entries<F>(entries: &mut [WatchdogEntry], now_ms: u64, send_to_dest: &mut F)
where
    F: FnMut(usize, DestinationEnvelope),
{
    for entry in entries.iter_mut() {
        let last_seen = entry.last_matched_ms.load(Ordering::Relaxed);
        let elapsed_ms = now_ms.saturating_sub(last_seen);

        if elapsed_ms >= entry.timeout_ms {
            let should_alert = if !entry.silenced {
                entry.silenced = true;
                true
            } else if let Some(repeat_ms) = entry.repeat_ms {
                repeat_ms > 0 && now_ms.saturating_sub(entry.last_alert_ms) >= repeat_ms
            } else {
                false
            };

            if should_alert {
                entry.last_alert_ms = now_ms;
                let msg = format!(
                    "Watchdog silence alert: rule '{}' has not matched any log for {}s (threshold: {}s)",
                    entry.rule_name,
                    elapsed_ms / 1000,
                    entry.timeout_ms / 1000
                );
                let event = Arc::new(LogEvent::new_alert(
                    Arc::from("watchdog"),
                    Arc::clone(&entry.rule_name),
                    AlertKind::SilenceTimeout,
                    msg,
                ));
                for &dest_id in &entry.dest_ids {
                    send_to_dest(
                        dest_id,
                        DestinationEnvelope {
                            event: Arc::clone(&event),
                            matched_rule: Some(Arc::clone(&entry.rule_name)),
                        },
                    );
                }
            }
        } else if entry.silenced {
            entry.silenced = false;
            if entry.notify_recovered {
                let msg = format!(
                    "Watchdog recovered: rule '{}' received matching logs again",
                    entry.rule_name
                );
                let event = Arc::new(LogEvent::new_alert(
                    Arc::from("watchdog"),
                    Arc::clone(&entry.rule_name),
                    AlertKind::SilenceRecovered,
                    msg,
                ));
                for &dest_id in &entry.dest_ids {
                    send_to_dest(
                        dest_id,
                        DestinationEnvelope {
                            event: Arc::clone(&event),
                            matched_rule: Some(Arc::clone(&entry.rule_name)),
                        },
                    );
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::MonitorConfig;

    #[test]
    fn watchdog_triggers_silence_and_recovery_alerts() {
        let toml = r#"
[destinations.alerts]
type = "file"
path = "/tmp/alerts.log"

[[rules]]
name = "heartbeat"
pattern = "HEARTBEAT_OK"
destinations = ["alerts"]
silence_timeout_secs = 2
silence_repeat_secs = 3
silence_notify_recovered = true
"#;
        let cfg = MonitorConfig::from_toml_str(toml).unwrap();
        let mut dest_map = HashMap::new();
        dest_map.insert("alerts".to_string(), 0);
        let mut spec = WatchdogSpec::from_rules(&cfg.rules, &dest_map);

        let t0 = 10_000u64;
        spec.slots["heartbeat"].store(t0, Ordering::Relaxed);

        let mut alerts = Vec::new();

        // Before timeout -> no alert
        check_entries(&mut spec.entries, t0 + 1_500, &mut |_id, env| {
            alerts.push(env.event.raw_line.to_string());
        });
        assert!(alerts.is_empty());

        // Past timeout -> silence alert
        check_entries(&mut spec.entries, t0 + 2_100, &mut |_id, env| {
            alerts.push(env.event.raw_line.to_string());
        });
        assert_eq!(alerts.len(), 1);
        assert!(alerts[0].contains("Watchdog silence alert"));

        // Repeat after 3s
        check_entries(&mut spec.entries, t0 + 5_200, &mut |_id, env| {
            alerts.push(env.event.raw_line.to_string());
        });
        assert_eq!(alerts.len(), 2);

        // Log arrives -> recovery alert
        spec.slots["heartbeat"].store(t0 + 5_500, Ordering::Relaxed);
        check_entries(&mut spec.entries, t0 + 5_600, &mut |_id, env| {
            alerts.push(env.event.raw_line.to_string());
        });
        assert_eq!(alerts.len(), 3);
        assert!(alerts[2].contains("Watchdog recovered"));
    }
}
