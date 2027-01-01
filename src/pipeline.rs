use std::collections::{BTreeSet, HashMap};
use std::io;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, RecvTimeoutError, Sender};
use thiserror::Error;

use crate::config::{ConfigError, DestinationConfig, MonitorConfig};
use crate::destination::file_rotator::FileDestination;
use crate::destination::telegram::TelegramDestination;
use crate::destination::webhook::WebhookDestination;
use crate::destination::{spawn_destination_worker, DestinationHandle, LogDestination};
use crate::event::{AlertKind, DestinationEnvelope, LogEvent};
use crate::json_extract::FieldSchema;
use crate::matcher::MatcherEngine;
use crate::reader::IngestSender;
use crate::template::CompiledTemplate;
use crate::watchdog::WatchdogSpec;

#[derive(Debug, Error)]
pub enum PipelineError {
    #[error("configuration error: {0}")]
    Config(#[from] ConfigError),
    #[error("I/O error initializing destination '{name}': {source}")]
    DestinationIo { name: String, source: io::Error },
    #[error("failed to spawn matcher worker {worker}: {source}")]
    MatcherSpawn { worker: usize, source: io::Error },
}

/// Complete running log-monitoring pipeline:
/// `Ingest Queue -> Matcher Workers -> Per-Destination Bounded Queues & Worker Threads + Watchdog`.
pub struct Pipeline {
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

        // 1. Collect all JSON fields required by rules and destination templates.
        let mut json_fields = BTreeSet::new();
        for rule in &config.rules {
            for field in rule.fields.keys() {
                json_fields.insert(field.clone());
            }
        }
        for dest in config.destinations.values() {
            if let Some(tpl) = dest.template() {
                CompiledTemplate::collect_json_fields(tpl, &mut json_fields);
            }
        }
        let schema = Arc::new(FieldSchema::build(json_fields.iter().map(String::as_str)));

        // 2. Spawn one dedicated worker thread + bounded queue per Destination.
        let mut dest_name_to_id = HashMap::with_capacity(config.destinations.len());
        let mut dest_handles = Vec::with_capacity(config.destinations.len());
        let mut dest_threads = Vec::with_capacity(config.destinations.len());

        for (dest_name, dest_cfg) in &config.destinations {
            let id = dest_handles.len();
            dest_name_to_id.insert(dest_name.clone(), id);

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
                    )),
                    Duration::from_millis(500),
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

        // 3. Build Watchdog spec (lock-free AtomicU64 slots shared with Matcher).
        let watchdog_spec = WatchdogSpec::from_rules(&config.rules, &dest_name_to_id);
        let matcher_engine = MatcherEngine::compile(
            &config.rules,
            &dest_name_to_id,
            Arc::clone(&schema),
            &watchdog_spec.slots,
        )?;

        let (watchdog_shutdown_tx, watchdog_thread) = if watchdog_spec.is_empty() {
            (None, None)
        } else {
            let (wd_tx, wd_rx) = bounded::<()>(1);
            let wd_dests = dest_handles.clone();
            let handle = watchdog_spec.spawn(
                config.general.watchdog_tick_ms,
                wd_rx,
                move |dest_id, env| {
                    if let Some(dest) = wd_dests.get(dest_id) {
                        dest.try_send(env);
                    }
                },
            );
            (Some(wd_tx), Some(handle))
        };

        // All readers and matcher workers share a bounded MPMC ingest queue.
        let (ingest_tx, ingest_rx) = bounded::<LogEvent>(config.general.ingest_queue_size.max(64));
        let ingest_dropped = Arc::new(AtomicU64::new(0));
        let ingest_sender = IngestSender::new(
            ingest_tx,
            Arc::clone(&ingest_dropped),
            config.general.strip_ansi,
        );

        let matcher_engine = Arc::new(matcher_engine);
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
            ingest_sender: Some(ingest_sender),
            ingest_dropped,
            dest_handles,
            matcher_threads: Vec::new(),
            watchdog_shutdown_tx,
            watchdog_thread,
            dest_threads,
        };

        for worker in 0..config.general.matcher_workers {
            let rx = ingest_rx.clone();
            let engine = Arc::clone(&matcher_engine);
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
                    let mut scratch = engine.new_scratch();
                    let mut last_drop_report = Instant::now();
                    let dispatch = |dest_id: usize, env| {
                        dests[dest_id].try_send(env);
                    };

                    loop {
                        match rx.recv_timeout(Duration::from_millis(50)) {
                            Ok(event) => {
                                engine.evaluate(event, &mut scratch, dispatch);
                                for event in rx.try_iter().take(255) {
                                    engine.evaluate(event, &mut scratch, dispatch);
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

        Ok(pipeline)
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

fn report_drops(
    ingest_dropped: &AtomicU64,
    dests: &[DestinationHandle],
    alert_dest_ids: &[usize],
) {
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
