pub mod file_rotator;
pub mod spam_guard;
pub mod telegram;
pub mod telegram_rate_limiter;
pub mod webhook;

use std::fs;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crossbeam_channel::{bounded, RecvTimeoutError, Sender, TrySendError};

use crate::event::DestinationEnvelope;

/// Unified trait implemented by every output destination (File, Telegram, Webhook, etc.).
pub trait LogDestination: Send + 'static {
    fn name(&self) -> &str;
    fn handle(&mut self, envelope: DestinationEnvelope);
    fn on_idle(&mut self) {}
    fn shutdown(&mut self) {}
}

/// Non-blocking handle used by the Matcher and Watchdog to push events into a destination's queue.
#[derive(Clone)]
pub struct DestinationHandle {
    pub name: Arc<str>,
    sender: Sender<DestinationEnvelope>,
    dropped_count: Arc<AtomicU64>,
}

impl DestinationHandle {
    /// Push an event without ever blocking the caller. Increments `dropped_count` if full.
    #[inline]
    pub fn try_send(&self, envelope: DestinationEnvelope) -> bool {
        match self.sender.try_send(envelope) {
            Ok(()) => true,
            Err(TrySendError::Full(_)) | Err(TrySendError::Disconnected(_)) => {
                self.dropped_count.fetch_add(1, Ordering::Relaxed);
                false
            }
        }
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped_count.load(Ordering::Relaxed)
    }

    pub fn swap_dropped_count(&self) -> u64 {
        self.dropped_count.swap(0, Ordering::Relaxed)
    }
}

/// Spawn a dedicated OS worker thread with a bounded queue for one `LogDestination`.
pub fn spawn_destination_worker(
    mut destination: Box<dyn LogDestination>,
    queue_size: usize,
    idle_interval: Duration,
) -> (DestinationHandle, JoinHandle<()>) {
    let (tx, rx) = bounded::<DestinationEnvelope>(queue_size.max(1));
    let name: Arc<str> = Arc::from(destination.name());
    let dropped_count = Arc::new(AtomicU64::new(0));
    let handle = DestinationHandle {
        name: Arc::clone(&name),
        sender: tx,
        dropped_count,
    };

    let thread_name = format!("logmon-dest-{}", name);
    let tick = idle_interval.max(Duration::from_millis(50));

    let join_handle = thread::Builder::new()
        .name(thread_name)
        .spawn(move || {
            let mut last_idle = Instant::now();
            loop {
                match rx.recv_timeout(tick) {
                    Ok(first) => {
                        destination.handle(first);
                        // Drain a burst batch before checking timers to maximize throughput.
                        for _ in 0..255 {
                            match rx.try_recv() {
                                Ok(next) => destination.handle(next),
                                Err(_) => break,
                            }
                        }
                        if last_idle.elapsed() >= tick {
                            destination.on_idle();
                            last_idle = Instant::now();
                        }
                    }
                    Err(RecvTimeoutError::Timeout) => {
                        destination.on_idle();
                        last_idle = Instant::now();
                    }
                    Err(RecvTimeoutError::Disconnected) => {
                        // All senders dropped: drain any remaining items cleanly and shut down.
                        while let Ok(rem) = rx.try_recv() {
                            destination.handle(rem);
                        }
                        destination.shutdown();
                        break;
                    }
                }
            }
        })
        .expect("failed to spawn destination worker thread");

    (handle, join_handle)
}

/// Resolve a secret string on demand from env var, file path, or inline config value.
pub fn resolve_secret(
    env_var: Option<&str>,
    file_path: Option<&Path>,
    inline: Option<&str>,
) -> Option<String> {
    if let Some(var) = env_var {
        if let Ok(val) = std::env::var(var) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    if let Some(path) = file_path {
        if let Ok(val) = fs::read_to_string(path) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    inline.map(|s| s.trim().to_string()).filter(|s| !s.is_empty())
}

/// Scrub Telegram bot tokens (`/bot<token>`) from error messages before printing to stderr.
pub fn scrub_secret_in_text(text: &str, secret: &str) -> String {
    if secret.is_empty() {
        return text.to_string();
    }
    text.replace(secret, "***")
}
