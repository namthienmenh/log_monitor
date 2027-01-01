pub mod docker_reader;
pub mod exec_reader;
pub mod file_reader;
pub mod http_reader;
pub mod journald_reader;
pub mod socket_reader;
pub mod stdin_reader;

use std::io::{self, BufRead, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::SystemTime;

use crossbeam_channel::Sender;

use crate::event::{DockerContainer, LogEvent, StreamKind};

/// Non-blocking handle used by all readers to push raw log lines into the Ingest Queue.
/// Never blocks the producer application: if full, drops the line and increments `dropped_count`.
#[derive(Clone)]
pub struct IngestSender {
    sender: Arc<RwLock<Option<Sender<LogEvent>>>>,
    dropped_count: Arc<AtomicU64>,
    strip_ansi: bool,
}

impl IngestSender {
    pub fn new(sender: Sender<LogEvent>, dropped_count: Arc<AtomicU64>, strip_ansi: bool) -> Self {
        Self {
            sender: Arc::new(RwLock::new(Some(sender))),
            dropped_count,
            strip_ansi,
        }
    }

    #[inline]
    pub fn push_line(&self, source: &Arc<str>, stream: StreamKind, line: String) -> bool {
        self.push_event(LogEvent::new_log(
            Arc::clone(source),
            stream,
            line,
            self.strip_ansi,
        ))
    }

    pub(crate) fn push_docker_line(
        &self,
        source: &Arc<str>,
        stream: StreamKind,
        line: String,
        timestamp: SystemTime,
        container: &Arc<DockerContainer>,
    ) {
        let mut event = LogEvent::new_log(Arc::clone(source), stream, line, self.strip_ansi);
        event.timestamp = timestamp;
        event.docker_container = Some(Arc::clone(container));
        self.push_event(event);
    }

    #[inline]
    fn push_event(&self, event: LogEvent) -> bool {
        if let Ok(sender) = self.sender.try_read() {
            if let Some(sender) = sender.as_ref() {
                if sender.try_send(event).is_ok() {
                    return true;
                }
            }
        }
        self.dropped_count.fetch_add(1, Ordering::Relaxed);
        false
    }

    /// Disconnect the queue even if readers still hold handles. Read locks cover only try_send.
    pub(crate) fn close(&self) {
        self.sender.write().unwrap().take();
    }

    pub fn dropped_count(&self) -> u64 {
        self.dropped_count.load(Ordering::Relaxed)
    }
}

/// Stream lines from any `BufRead`, optionally echoing raw bytes untouched to `passthrough`,
/// and pushing each line non-blockingly to `ingest`.
pub fn stream_lines<R, W>(
    mut reader: R,
    mut passthrough: Option<W>,
    source: Arc<str>,
    stream: StreamKind,
    ingest: IngestSender,
) -> io::Result<()>
where
    R: BufRead,
    W: Write,
{
    let mut buf = Vec::with_capacity(4096);
    loop {
        buf.clear();
        let bytes_read = reader.read_until(b'\n', &mut buf)?;
        if bytes_read == 0 {
            break;
        }

        if let Some(writer) = &mut passthrough {
            let _ = writer.write_all(&buf);
            let _ = writer.flush();
        }

        // Trim trailing '\n' and optional '\r'
        let mut end = buf.len();
        if end > 0 && buf[end - 1] == b'\n' {
            end -= 1;
        }
        if end > 0 && buf[end - 1] == b'\r' {
            end -= 1;
        }

        let line = match std::str::from_utf8(&buf[..end]) {
            Ok(s) => s.to_string(),
            Err(_) => String::from_utf8_lossy(&buf[..end]).into_owned(),
        };

        ingest.push_line(&source, stream, line);
    }
    Ok(())
}
