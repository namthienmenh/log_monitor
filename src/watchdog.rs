use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use chrono::{DateTime, Local, NaiveDate, TimeZone};
use crossbeam_channel::{Receiver, RecvTimeoutError};

use crate::config::{ActiveHours, RuleConfig};
use crate::event::{AlertKind, DestinationEnvelope, LogEvent};

#[derive(Debug)]
struct WatchdogState {
    last_match: Instant,
    missed_lines: u64,
    last_alert: Option<Instant>,
    active_window: Option<NaiveDate>,
}

#[derive(Debug)]
pub struct WatchdogEntry {
    rule_name: Arc<str>,
    timeout: Option<Duration>,
    max_missed_lines: Option<u64>,
    active_hours: Option<ActiveHours>,
    repeat: Option<Duration>,
    notify_recovered: bool,
    dest_ids: Vec<usize>,
    state: Mutex<WatchdogState>,
}

impl WatchdogEntry {
    fn is_active<Tz: TimeZone>(
        &self,
        state: &mut WatchdogState,
        now: Instant,
        local: impl FnOnce() -> DateTime<Tz>,
    ) -> bool {
        let Some(hours) = self.active_hours else {
            return true;
        };
        let window = hours.window_date(local());
        if state.active_window != window {
            state.active_window = window;
            state.last_match = now;
            state.missed_lines = 0;
            state.last_alert = None;
        }
        window.is_some()
    }

    pub(crate) fn record_match(&self, dispatch: &mut impl FnMut(usize, DestinationEnvelope)) {
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        if !self.is_active(&mut state, now, local_now) {
            return;
        }
        state.last_match = now;
        state.missed_lines = 0;
        if state.last_alert.take().is_some() && self.notify_recovered {
            self.send(
                AlertKind::SilenceRecovered,
                format!(
                    "Watchdog recovered: rule '{}' received matching logs again",
                    self.rule_name,
                ),
                dispatch,
            );
        }
    }

    pub(crate) fn record_miss(&self, dispatch: &mut impl FnMut(usize, DestinationEnvelope)) {
        let Some(limit) = self.max_missed_lines else {
            return;
        };
        let mut state = self.state.lock().unwrap();
        let now = Instant::now();
        if !self.is_active(&mut state, now, local_now) {
            return;
        }
        state.missed_lines = state.missed_lines.saturating_add(1);
        if state.missed_lines == limit && state.last_alert.is_none() {
            self.alert_for_missed_lines(&mut state, now, limit, dispatch);
        }
    }

    fn check<Tz: TimeZone>(
        &self,
        now: Instant,
        local: impl FnOnce() -> DateTime<Tz>,
        dispatch: &mut impl FnMut(usize, DestinationEnvelope),
    ) {
        let mut state = self.state.lock().unwrap();
        if !self.is_active(&mut state, now, local) {
            return;
        }
        if let Some(last_alert) = state.last_alert {
            if !self
                .repeat
                .is_some_and(|repeat| now.duration_since(last_alert) >= repeat)
            {
                return;
            }
        }

        if let Some(limit) = self
            .max_missed_lines
            .filter(|&limit| state.missed_lines >= limit)
        {
            self.alert_for_missed_lines(&mut state, now, limit, dispatch);
        } else if let Some(timeout) = self.timeout {
            let elapsed = now.duration_since(state.last_match);
            if elapsed >= timeout {
                state.last_alert = Some(now);
                self.send(
                    AlertKind::SilenceTimeout,
                    format!(
                        "Watchdog silence alert: rule '{}' has not matched any log for {}s (threshold: {}s)",
                        self.rule_name,
                        elapsed.as_secs(),
                        timeout.as_secs(),
                    ),
                    dispatch,
                );
            }
        }
    }

    fn alert_for_missed_lines(
        &self,
        state: &mut WatchdogState,
        now: Instant,
        limit: u64,
        dispatch: &mut impl FnMut(usize, DestinationEnvelope),
    ) {
        state.last_alert = Some(now);
        self.send(
            AlertKind::SilenceTimeout,
            format!(
                "Watchdog silence alert: rule '{}' has not matched {} consecutive log lines (threshold: {})",
                self.rule_name, state.missed_lines, limit,
            ),
            dispatch,
        );
    }

    // Enqueue while the state is locked so concurrent alerts and recovery stay in order.
    fn send(
        &self,
        kind: AlertKind,
        message: String,
        dispatch: &mut impl FnMut(usize, DestinationEnvelope),
    ) {
        let event = Arc::new(LogEvent::new_alert(
            Arc::from("watchdog"),
            Arc::clone(&self.rule_name),
            kind,
            message,
        ));
        for &dest_id in &self.dest_ids {
            dispatch(
                dest_id,
                DestinationEnvelope {
                    event: Arc::clone(&event),
                    matched_rule: Some(Arc::clone(&self.rule_name)),
                },
            );
        }
    }
}

fn local_now() -> DateTime<Local> {
    Local::now()
}

/// Matcher workers update each rule's watchdog state. A background thread checks time thresholds.
pub struct WatchdogSpec {
    entries: Vec<Arc<WatchdogEntry>>,
    pub slots: HashMap<String, Arc<WatchdogEntry>>,
}

impl WatchdogSpec {
    pub fn from_rules(rules: &[RuleConfig], dest_name_to_id: &HashMap<String, usize>) -> Self {
        Self::build(rules, dest_name_to_id, &HashMap::new())
    }

    pub(crate) fn build(
        rules: &[RuleConfig],
        dest_name_to_id: &HashMap<String, usize>,
        reusable: &HashMap<&str, Arc<WatchdogEntry>>,
    ) -> Self {
        let now = Instant::now();
        let mut entries = Vec::new();
        let mut slots = HashMap::new();

        for rule in rules {
            if rule.silence_timeout_secs.is_none() && rule.silence_max_missed_lines.is_none() {
                continue;
            }
            if let Some(entry) = reusable.get(rule.name.as_str()) {
                entries.push(Arc::clone(entry));
                slots.insert(rule.name.clone(), Arc::clone(entry));
                continue;
            }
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

            let active_hours = rule
                .silence_active_hours
                .filter(|hours| !hours.is_all_day());
            let entry = Arc::new(WatchdogEntry {
                rule_name: Arc::from(rule.name.as_str()),
                timeout: rule.silence_timeout_secs.map(Duration::from_secs),
                max_missed_lines: rule.silence_max_missed_lines,
                active_hours,
                repeat: rule
                    .silence_repeat_secs
                    .filter(|&secs| secs > 0)
                    .map(Duration::from_secs),
                notify_recovered: rule.silence_notify_recovered,
                dest_ids,
                state: Mutex::new(WatchdogState {
                    last_match: now,
                    missed_lines: 0,
                    last_alert: None,
                    active_window: active_hours.and_then(|hours| hours.window_date(local_now())),
                }),
            });
            entries.push(Arc::clone(&entry));
            slots.insert(rule.name.clone(), entry);
        }

        Self { entries, slots }
    }

    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(crate) fn check(&self, mut dispatch: impl FnMut(usize, DestinationEnvelope)) {
        let now = Instant::now();
        for entry in &self.entries {
            entry.check(now, local_now, &mut dispatch);
        }
    }

    /// Spawn the watchdog thread. It exits immediately when `shutdown_rx` receives or disconnects.
    pub fn spawn<F>(
        self,
        tick_ms: u64,
        shutdown_rx: Receiver<()>,
        mut send_to_dest: F,
    ) -> JoinHandle<()>
    where
        F: FnMut(usize, DestinationEnvelope) + Send + 'static,
    {
        spawn_watchdog(tick_ms, shutdown_rx, move || self.check(&mut send_to_dest))
            .expect("failed to spawn watchdog thread")
    }
}

pub(crate) fn spawn_watchdog(
    tick_ms: u64,
    shutdown_rx: Receiver<()>,
    mut check: impl FnMut() + Send + 'static,
) -> std::io::Result<JoinHandle<()>> {
    let tick = Duration::from_millis(tick_ms.max(50));
    thread::Builder::new()
        .name("logmon-watchdog".to_string())
        .spawn(move || {
            while let Err(RecvTimeoutError::Timeout) = shutdown_rx.recv_timeout(tick) {
                check();
            }
        })
}

#[cfg(test)]
mod tests {
    use chrono::{FixedOffset, LocalResult, NaiveDateTime, Utc};

    use super::*;
    use crate::config::MonitorConfig;

    /// Minimal timezone simulating US Eastern fall-back on 2026-11-01:
    /// EDT (-04:00) until 06:00 UTC (02:00 EDT), then EST (-05:00) starting at 01:00 EST.
    #[derive(Clone, Copy)]
    struct FallBackTz;

    impl FallBackTz {
        fn fall_back_utc() -> NaiveDateTime {
            NaiveDateTime::parse_from_str("2026-11-01 06:00:00", "%Y-%m-%d %H:%M:%S").unwrap()
        }

        fn edt() -> FixedOffset {
            FixedOffset::west_opt(4 * 3600).unwrap()
        }

        fn est() -> FixedOffset {
            FixedOffset::west_opt(5 * 3600).unwrap()
        }
    }

    impl TimeZone for FallBackTz {
        type Offset = FixedOffset;

        fn from_offset(offset: &Self::Offset) -> Self {
            let _ = offset;
            FallBackTz
        }

        fn offset_from_local_date(&self, local: &NaiveDate) -> LocalResult<Self::Offset> {
            self.offset_from_local_datetime(&local.and_hms_opt(0, 0, 0).unwrap())
        }

        fn offset_from_local_datetime(&self, local: &NaiveDateTime) -> LocalResult<Self::Offset> {
            let edt_start =
                NaiveDateTime::parse_from_str("2026-11-01 01:00:00", "%Y-%m-%d %H:%M:%S").unwrap();
            let edt_end =
                NaiveDateTime::parse_from_str("2026-11-01 02:00:00", "%Y-%m-%d %H:%M:%S").unwrap();
            if *local < edt_start {
                LocalResult::Single(Self::edt())
            } else if *local < edt_end {
                LocalResult::Ambiguous(Self::edt(), Self::est())
            } else {
                LocalResult::Single(Self::est())
            }
        }

        fn offset_from_utc_date(&self, utc: &NaiveDate) -> Self::Offset {
            self.offset_from_utc_datetime(&utc.and_hms_opt(0, 0, 0).unwrap())
        }

        fn offset_from_utc_datetime(&self, utc: &NaiveDateTime) -> Self::Offset {
            if *utc < Self::fall_back_utc() {
                Self::edt()
            } else {
                Self::est()
            }
        }
    }

    #[test]
    fn active_hours_requires_strict_hh_mm_format() {
        assert!(ActiveHours::try_from("08:00-22:00".to_string()).is_ok());
        assert!(ActiveHours::try_from("8:5-9:0".to_string()).is_err());
        assert!(ActiveHours::try_from("08: 00-22: 00".to_string()).is_err());
        assert!(ActiveHours::try_from("24:00-06:00".to_string()).is_err());
    }

    #[test]
    fn dst_fallback_preserves_window_continuity_and_prevents_reopen() {
        let utc = |s: &str| {
            DateTime::<Utc>::from_naive_utc_and_offset(
                NaiveDateTime::parse_from_str(s, "%Y-%m-%d %H:%M:%S").unwrap(),
                Utc,
            )
            .with_timezone(&FallBackTz)
        };

        // Window "01:30-06:00" opens at 01:30 EDT (05:30 UTC) and must stay open across 01:00 EST (06:00 UTC).
        let morning = ActiveHours::try_from("01:30-06:00".to_string()).unwrap();
        let d = NaiveDate::from_ymd_opt(2026, 11, 1).unwrap();
        assert_eq!(morning.window_date(utc("2026-11-01 05:29:00")), None);
        assert_eq!(morning.window_date(utc("2026-11-01 05:30:00")), Some(d)); // 01:30 EDT
        assert_eq!(morning.window_date(utc("2026-11-01 06:00:00")), Some(d)); // 01:00 EST (fall-back)
        assert_eq!(morning.window_date(utc("2026-11-01 06:30:00")), Some(d)); // 01:30 EST
        assert_eq!(morning.window_date(utc("2026-11-01 11:00:00")), None); // 06:00 EST

        // Overnight window "22:00-01:30" closes at 01:30 EDT (05:30 UTC) and must not reopen at 01:00 EST (06:00 UTC).
        let overnight = ActiveHours::try_from("22:00-01:30".to_string()).unwrap();
        let prev = NaiveDate::from_ymd_opt(2026, 10, 31).unwrap();
        assert_eq!(overnight.window_date(utc("2026-11-01 05:29:00")), Some(prev)); // 01:29 EDT
        assert_eq!(overnight.window_date(utc("2026-11-01 05:30:00")), None); // 01:30 EDT
        assert_eq!(overnight.window_date(utc("2026-11-01 06:00:00")), None); // 01:00 EST
        assert_eq!(overnight.window_date(utc("2026-11-01 06:15:00")), None); // 01:15 EST
    }

    #[test]
    fn overnight_window_keeps_its_timer_at_midnight_and_resets_at_next_open() {
        let hours = ActiveHours::try_from("22:00-06:00".to_string()).unwrap();
        let start = Instant::now();
        let entry = WatchdogEntry {
            rule_name: Arc::from("heartbeat"),
            timeout: Some(Duration::from_secs(60)),
            max_missed_lines: Some(3),
            active_hours: Some(hours),
            repeat: None,
            notify_recovered: true,
            dest_ids: vec![0],
            state: Mutex::new(WatchdogState {
                last_match: start,
                missed_lines: 0,
                last_alert: None,
                active_window: None,
            }),
        };
        let mut alerts = Vec::new();
        let mut tick = |elapsed, local| {
            let dt = DateTime::<Utc>::from_naive_utc_and_offset(
                NaiveDateTime::parse_from_str(local, "%Y-%m-%d %H:%M:%S").unwrap(),
                Utc,
            );
            entry.check(
                start + Duration::from_secs(elapsed),
                || dt,
                &mut |_id, env| alerts.push(env),
            );
            alerts.len()
        };

        assert_eq!(tick(0, "2026-12-29 23:59:30"), 0);
        assert_eq!(tick(30, "2026-12-30 00:00:00"), 0);
        assert_eq!(tick(60, "2026-12-30 00:00:30"), 1);
        assert_eq!(tick(21_630, "2026-12-30 06:00:00"), 1);
        assert_eq!(tick(79_230, "2026-12-30 22:00:00"), 1);
        assert_eq!(tick(79_290, "2026-12-30 22:01:00"), 2);
    }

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
silence_max_missed_lines = 1
silence_repeat_secs = 3
silence_notify_recovered = true
"#;
        let cfg = MonitorConfig::from_toml_str(toml).unwrap();
        let mut dest_map = HashMap::new();
        dest_map.insert("alerts".to_string(), 0);
        let spec = WatchdogSpec::from_rules(&cfg.rules, &dest_map);
        let entry = &spec.slots["heartbeat"];
        let t0 = entry.state.lock().unwrap().last_match;

        let mut alerts = Vec::new();

        // Before timeout -> no alert
        entry.check(
            t0 + Duration::from_millis(1500),
            local_now,
            &mut |_id, env| {
                alerts.push(env.event.raw_line.to_string());
            },
        );
        assert!(alerts.is_empty());

        // Past timeout -> silence alert
        entry.check(t0 + Duration::from_secs(2), local_now, &mut |_id, env| {
            alerts.push(env.event.raw_line.to_string());
        });
        assert_eq!(alerts.len(), 1);
        assert!(alerts[0].contains("Watchdog silence alert"));

        // Reaching the other threshold during the same incident does not alert again.
        entry.record_miss(&mut |_id, env| alerts.push(env.event.raw_line.to_string()));
        assert_eq!(alerts.len(), 1);

        // Repeat after 3s
        entry.check(t0 + Duration::from_secs(5), local_now, &mut |_id, env| {
            alerts.push(env.event.raw_line.to_string());
        });
        assert_eq!(alerts.len(), 2);

        // Log arrives -> recovery alert
        entry.record_match(&mut |_id, env| {
            alerts.push(env.event.raw_line.to_string());
        });
        assert_eq!(alerts.len(), 3);
        assert!(alerts[2].contains("Watchdog recovered"));
    }
}
