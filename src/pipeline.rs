use std::collections::{BTreeSet, HashMap};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, RecvTimeoutError, Sender};
use thiserror::Error;

use crate::config::{ConfigError, DestinationConfig, MonitorConfig};
use crate::destination::file_rotator::FileDestination;
use crate::destination::telegram::TelegramDestination;
use crate::destination::telegram_rate_limiter::TelegramRateLimiter;
use crate::destination::webhook::WebhookDestination;
use crate::destination::{spawn_destination_worker, DestinationHandle, LogDestination};
use crate::event::{AlertKind, DestinationEnvelope, LogEvent};
use crate::json_extract::FieldSchema;
use crate::matcher::MatcherEngine;
use crate::reader::IngestSender;
use crate::template::CompiledTemplate;
use crate::watchdog::{spawn_watchdog, WatchdogSpec};

#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("configuration error: {0}")]
    Config(#[from] ConfigError),
    #[error("I/O error initializing destination '{name}': {source}")]
    DestinationIo { name: String, source: io::Error },
    #[error("failed to spawn matcher worker {worker}: {source}")]
    MatcherSpawn { worker: usize, source: io::Error },
    #[error("failed to spawn watchdog worker: {0}")]
    WatchdogSpawn(io::Error),
}

struct Routing {
    revision: u64,
    matcher: MatcherEngine,
    watchdog: WatchdogSpec,
}

/// Complete running log-monitoring pipeline:
/// `Ingest Queue -> Matcher Workers -> Per-Destination Bounded Queues & Worker Threads + Watchdog`.
pub struct Pipeline {
    config: MonitorConfig,
    dest_name_to_id: HashMap<String, usize>,
    template_fields: BTreeSet<String>,
    routing: Arc<RwLock<Routing>>,
    ingest_sender: Option<IngestSender>,
    ingest_dropped: Arc<AtomicU64>,
    dest_handles: Vec<DestinationHandle>,
    matcher_threads: Vec<JoinHandle<()>>,
    watchdog_shutdown_tx: Option<Sender<()>>,
    watchdog_thread: Option<JoinHandle<()>>,
    dest_threads: Vec<JoinHandle<()>>,
}

impl Pipeline {
    pub fn start(config: &MonitorConfig) -> Result<Self, PipelineError> {
        config.validate()?;

        let mut template_fields = BTreeSet::new();
        for dest in config.destinations.values() {
            if let Some(tpl) = dest.template() {
                CompiledTemplate::collect_json_fields(tpl, &mut template_fields);
            }
        }
        let dest_name_to_id: HashMap<_, _> = config
            .destinations
            .keys()
            .enumerate()
            .map(|(id, name)| (name.clone(), id))
            .collect();
        let watchdog = WatchdogSpec::from_rules(&config.rules, &dest_name_to_id);
        let matcher = MatcherEngine::compile(
            &config.rules,
            &dest_name_to_id,
            matcher_schema(config, &template_fields),
            &watchdog.slots,
        )?;
        let routing = Arc::new(RwLock::new(Routing {
            revision: 0,
            matcher,
            watchdog,
        }));

        // Template field IDs stay at the front of the matcher schema across reloads.
        let schema = Arc::new(FieldSchema::build(
            template_fields.iter().map(String::as_str),
        ));
        let telegram_rate_limiter = Arc::new(TelegramRateLimiter::new());
        let mut dest_handles = Vec::with_capacity(config.destinations.len());
        let mut dest_threads = Vec::with_capacity(config.destinations.len());

        for (dest_name, dest_cfg) in &config.destinations {
            let (dest_box, idle_tick): (Box<dyn LogDestination>, Duration) = match dest_cfg {
                DestinationConfig::File(file_cfg) => {
                    let d = FileDestination::new(dest_name.clone(), file_cfg, Arc::clone(&schema))
                        .map_err(|source| PipelineError::DestinationIo {
                            name: dest_name.clone(),
                            source,
                        })?;
                    (
                        Box::new(d),
                        Duration::from_millis(file_cfg.flush_interval_ms.max(50)),
                    )
                }
                DestinationConfig::Telegram(tg_cfg) => (
                    Box::new(TelegramDestination::new(
                        dest_name.clone(),
                        tg_cfg,
                        Arc::clone(&schema),
                        Arc::clone(&telegram_rate_limiter),
                    )),
                    Duration::from_millis(100),
                ),
                DestinationConfig::Webhook(wh_cfg) => (
                    Box::new(WebhookDestination::new(
                        dest_name.clone(),
                        wh_cfg,
                        Arc::clone(&schema),
                    )),
                    Duration::from_millis(500),
                ),
            };

            let (handle, thread_handle) =
                spawn_destination_worker(dest_box, dest_cfg.queue_size(), idle_tick);
            dest_handles.push(handle);
            dest_threads.push(thread_handle);
        }

        // All readers and matcher workers share a bounded MPMC ingest queue.
        let (ingest_tx, ingest_rx) = bounded::<LogEvent>(config.general.ingest_queue_size.max(64));
        let ingest_dropped = Arc::new(AtomicU64::new(0));
        let source_alert_handles: Vec<DestinationHandle> = config
            .general
            .source_alert_destinations
            .iter()
            .map(|name| dest_handles[dest_name_to_id[name]].clone())
            .collect();
        let ingest_sender = IngestSender::with_source_alerts(
            ingest_tx,
            Arc::clone(&ingest_dropped),
            config.general.strip_ansi,
            source_alert_handles,
            config.general.effective_source_alert_interval(),
        );

        let matcher_dests = Arc::new(dest_handles.clone());
        let drop_report_interval =
            Duration::from_secs(config.general.drop_report_interval_secs.max(5));
        let drop_alert_dest_ids: Vec<usize> = config
            .general
            .drop_alert_destinations
            .iter()
            .map(|name| dest_name_to_id[name])
            .collect();

        let mut pipeline = Self {
            config: config.clone(),
            dest_name_to_id,
            template_fields,
            routing: Arc::clone(&routing),
            ingest_sender: Some(ingest_sender),
            ingest_dropped,
            dest_handles,
            matcher_threads: Vec::new(),
            watchdog_shutdown_tx: None,
            watchdog_thread: None,
            dest_threads,
        };

        for worker in 0..config.general.matcher_workers {
            let rx = ingest_rx.clone();
            let routing = Arc::clone(&routing);
            let dests = Arc::clone(&matcher_dests);
            // Only one worker reports and resets the counters shared by the pipeline.
            let drop_reporter = (worker == 0).then(|| {
                (
                    Arc::clone(&pipeline.ingest_dropped),
                    drop_alert_dest_ids.clone(),
                )
            });
            let handle = thread::Builder::new()
                .name(format!("logmon-matcher-{worker}"))
                .spawn(move || {
                    let mut scratch = None;
                    let mut last_drop_report = Instant::now();
                    let dispatch = |dest_id: usize, env| {
                        dests[dest_id].try_send(env);
                    };

                    loop {
                        match rx.recv_timeout(Duration::from_millis(50)) {
                            Ok(event) => {
                                let routing = routing.read().unwrap();
                                let (revision, scratch) = scratch.get_or_insert_with(|| {
                                    (routing.revision, routing.matcher.new_scratch())
                                });
                                if *revision != routing.revision {
                                    *revision = routing.revision;
                                    *scratch = routing.matcher.new_scratch();
                                }
                                routing.matcher.evaluate(event, scratch, dispatch);
                                for event in rx.try_iter().take(255) {
                                    routing.matcher.evaluate(event, scratch, dispatch);
                                }
                            }
                            Err(RecvTimeoutError::Timeout) => {}
                            Err(RecvTimeoutError::Disconnected) => break,
                        }

                        if let Some((ingest_dropped, alert_dest_ids)) = &drop_reporter {
                            if last_drop_report.elapsed() >= drop_report_interval {
                                report_drops(ingest_dropped, &dests, alert_dest_ids);
                                last_drop_report = Instant::now();
                            }
                        }
                    }
                });
            match handle {
                Ok(handle) => pipeline.matcher_threads.push(handle),
                Err(source) => {
                    // Release this local copy too so destination queues can disconnect.
                    drop(matcher_dests);
                    pipeline.shutdown();
                    return Err(PipelineError::MatcherSpawn { worker, source });
                }
            }
        }

        let (wd_tx, wd_rx) = bounded::<()>(1);
        let watchdog_thread = spawn_watchdog(config.general.watchdog_tick_ms, wd_rx, move || {
            routing.read().unwrap().watchdog.check(|dest_id, env| {
                matcher_dests[dest_id].try_send(env);
            });
        });
        match watchdog_thread {
            Ok(handle) => {
                pipeline.watchdog_shutdown_tx = Some(wd_tx);
                pipeline.watchdog_thread = Some(handle);
            }
            Err(err) => {
                pipeline.shutdown();
                return Err(PipelineError::WatchdogSpawn(err));
            }
        }

        Ok(pipeline)
    }

    /// Replace the rules atomically. Existing inputs, destinations, and unchanged watchdogs stay live.
    pub fn reload_rules(&mut self, config: MonitorConfig) -> Result<bool, ConfigError> {
        config.validate()?;
        if config.sources != self.config.sources
            || config.destinations != self.config.destinations
            || config.general != self.config.general
        {
            return Err(ConfigError::Validation(
                "changes to sources, destinations, or general settings require a restart".into(),
            ));
        }
        if config.rules == self.config.rules {
            return Ok(false);
        }

        let (revision, reusable) = {
            let routing = self.routing.read().unwrap();
            let previous: HashMap<_, _> = self
                .config
                .rules
                .iter()
                .map(|r| (r.name.as_str(), r))
                .collect();
            let reusable = config
                .rules
                .iter()
                .filter_map(|rule| {
                    let name = rule.name.as_str();
                    if previous.get(name).copied() == Some(rule) {
                        routing
                            .watchdog
                            .slots
                            .get(name)
                            .map(|entry| (name, Arc::clone(entry)))
                    } else {
                        None
                    }
                })
                .collect();
            (routing.revision + 1, reusable)
        };
        let watchdog = WatchdogSpec::build(&config.rules, &self.dest_name_to_id, &reusable);
        let matcher = MatcherEngine::compile(
            &config.rules,
            &self.dest_name_to_id,
            matcher_schema(&config, &self.template_fields),
            &watchdog.slots,
        )?;
        *self.routing.write().unwrap() = Routing {
            revision,
            matcher,
            watchdog,
        };
        self.config = config;
        Ok(true)
    }

    pub fn ingest_sender(&self) -> IngestSender {
        self.ingest_sender
            .clone()
            .expect("pipeline already shut down")
    }

    pub fn ingest_dropped_count(&self) -> u64 {
        self.ingest_dropped.load(Ordering::Relaxed)
    }

    pub fn destination_dropped_counts(&self) -> Vec<(String, u64)> {
        self.dest_handles
            .iter()
            .map(|h| (h.name.to_string(), h.dropped_count()))
            .collect()
    }

    /// Gracefully drain all queues in order:
    /// 1. Close Ingest Queue -> wait for all matcher workers to finish dispatching.
    /// 2. Stop Watchdog thread.
    /// 3. Close Destination Queues -> wait for every Destination (and background zip archivers) to drain.
    pub fn shutdown(mut self) {
        if let Some(ingest) = self.ingest_sender.take() {
            ingest.close();
        }
        for handle in self.matcher_threads.drain(..) {
            let _ = handle.join();
        }

        // 2. Stop watchdog
        if let Some(tx) = self.watchdog_shutdown_tx.take() {
            let _ = tx.try_send(());
        }
        if let Some(h) = self.watchdog_thread.take() {
            let _ = h.join();
        }

        // 3. Close all destination queues and wait for flush / archive completion
        self.dest_handles.clear();
        for h in self.dest_threads.drain(..) {
            let _ = h.join();
        }
    }
}

fn matcher_schema(config: &MonitorConfig, template_fields: &BTreeSet<String>) -> Arc<FieldSchema> {
    let rule_fields: BTreeSet<_> = config
        .rules
        .iter()
        .flat_map(|rule| rule.fields.keys())
        .collect();
    Arc::new(FieldSchema::build(
        template_fields
            .iter()
            .chain(rule_fields)
            .map(String::as_str),
    ))
}

fn report_drops(ingest_dropped: &AtomicU64, dests: &[DestinationHandle], alert_dest_ids: &[usize]) {
    let mut parts = Vec::new();
    let ing = ingest_dropped.swap(0, Ordering::Relaxed);
    if ing > 0 {
        parts.push(format!("ingest={ing}"));
    }
    for dest in dests {
        let d = dest.swap_dropped_count();
        if d > 0 {
            parts.push(format!("dest:{}={d}", dest.name));
        }
    }
    if parts.is_empty() {
        return;
    }

    let msg = format!(
        "logmon backpressure drop notice: dropped lines ({})",
        parts.join(", ")
    );
    eprintln!("[logmon] {msg}");

    if !alert_dest_ids.is_empty() {
        let event = Arc::new(LogEvent::new_alert(
            Arc::from("logmon"),
            Arc::from("queue_dropped"),
            AlertKind::QueueDropped,
            msg,
        ));
        for &dest_id in alert_dest_ids {
            if let Some(dest) = dests.get(dest_id) {
                dest.try_send(DestinationEnvelope {
                    event: Arc::clone(&event),
                    matched_rule: Some(Arc::from("queue_dropped")),
                });
            }
        }
    }
}
