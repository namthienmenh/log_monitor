use std::fs;
use std::io::{self, BufRead, BufReader, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::event::StreamKind;
use crate::reader::{IngestSender, SourceAvailabilityTracker};

/// Follow a `systemd` unit via `journalctl -f -o json`, persisting the journal cursor
/// so restarts resume cleanly without missing or duplicating log entries.
/// If `journalctl` fails to start or exits unexpectedly, stays alive silently and retries
/// while emitting periodic `source_unavailable` alerts.
pub fn run_journald_reader(
    source_name: String,
    unit: String,
    cursor_file: Option<PathBuf>,
    ingest: IngestSender,
    stop_flag: Arc<AtomicBool>,
) -> io::Result<()> {
    let source = Arc::<str>::from(source_name);
    let mut availability = SourceAvailabilityTracker::new(Arc::clone(&source), ingest.clone());
    let mut latest_cursor: Option<String> = None;

    while !stop_flag.load(Ordering::Relaxed) {
        let mut cmd = Command::new("journalctl");
        cmd.args(["-f", "-o", "json", "-u", &unit, "--no-pager"]);

        let effective_cursor = latest_cursor.clone().or_else(|| {
            cursor_file
                .as_ref()
                .and_then(|p| fs::read_to_string(p).ok())
                .map(|c| c.trim().to_string())
                .filter(|c| !c.is_empty())
        });
        if let Some(cursor) = &effective_cursor {
            cmd.arg(format!("--after-cursor={cursor}"));
        } else {
            cmd.args(["-n", "0"]);
        }

        cmd.stdout(Stdio::piped()).stderr(Stdio::piped());
        let mut child = match cmd.spawn() {
            Ok(child) => child,
            Err(err) => {
                availability.mark_unavailable(&format!(
                    "failed to start journalctl for unit '{unit}': {err}"
                ));
                sleep_interruptible(Duration::from_secs(1), &stop_flag);
                continue;
            }
        };

        let Some(stdout) = child.stdout.take() else {
            let _ = child.kill();
            let _ = child.wait();
            availability.mark_unavailable(&format!(
                "journalctl stdout not piped for unit '{unit}'"
            ));
            sleep_interruptible(Duration::from_secs(1), &stop_flag);
            continue;
        };
        let mut stderr = child.stderr.take();

        availability.mark_available();
        let mut reader = BufReader::with_capacity(64 * 1024, stdout);
        let mut line_buf = String::with_capacity(4096);
        let mut last_cursor_save = Instant::now();
        let mut read_error: Option<String> = None;

        while !stop_flag.load(Ordering::Relaxed) {
            line_buf.clear();
            match reader.read_line(&mut line_buf) {
                Ok(0) => break,
                Ok(_) => {
                    let trimmed = line_buf.trim();
                    if trimmed.is_empty() {
                        continue;
                    }

                    if let Ok(val) = serde_json::from_str::<Value>(trimmed) {
                        if let Some(cursor) = val.get("__CURSOR").and_then(Value::as_str) {
                            latest_cursor = Some(cursor.to_string());
                        }
                        if let Some(message) = extract_journal_message(&val) {
                            ingest.push_line(&source, StreamKind::Journald, message);
                        }
                    } else {
                        ingest.push_line(&source, StreamKind::Journald, trimmed.to_string());
                    }

                    if let (Some(path), Some(cursor)) = (&cursor_file, &latest_cursor) {
                        if last_cursor_save.elapsed() >= Duration::from_secs(2) {
                            let _ = save_cursor_atomic(path, cursor);
                            last_cursor_save = Instant::now();
                        }
                    }
                }
                Err(err) => {
                    read_error = Some(err.to_string());
                    break;
                }
            }
        }

        if stop_flag.load(Ordering::Relaxed) {
            let _ = child.kill();
            let _ = child.wait();
            break;
        }

        let status_desc = match child.wait() {
            Ok(status) => format!("exit status {status}"),
            Err(err) => format!("wait error: {err}"),
        };
        let mut stderr_text = String::new();
        if let Some(err_pipe) = stderr.take() {
            let _ = err_pipe.take(512).read_to_string(&mut stderr_text);
        }
        let stderr_trimmed = stderr_text.trim();
        let reason = if let Some(err) = read_error {
            format!("journalctl read error for unit '{unit}': {err}")
        } else if !stderr_trimmed.is_empty() {
            format!(
                "journalctl exited unexpectedly for unit '{unit}' ({status_desc}): {stderr_trimmed}"
            )
        } else {
            format!("journalctl exited unexpectedly for unit '{unit}' ({status_desc})")
        };
        availability.mark_unavailable(&reason);
        sleep_interruptible(Duration::from_secs(1), &stop_flag);
    }

    if let (Some(path), Some(cursor)) = (&cursor_file, &latest_cursor) {
        let _ = save_cursor_atomic(path, cursor);
    }

    Ok(())
}

fn sleep_interruptible(duration: Duration, stop: &AtomicBool) {
    let deadline = Instant::now() + duration;
    while !stop.load(Ordering::Relaxed) {
        let now = Instant::now();
        if now >= deadline {
            break;
        }
        let remaining = deadline.saturating_duration_since(now);
        thread::sleep(remaining.min(Duration::from_millis(100)));
    }
}

fn extract_journal_message(val: &Value) -> Option<String> {
    match val.get("MESSAGE")? {
        Value::String(s) => Some(s.clone()),
        // journald encodes binary/non-UTF-8 messages as an array of byte integers.
        Value::Array(arr) => {
            let bytes: Vec<u8> = arr
                .iter()
                .filter_map(|v| v.as_u64().and_then(|n| u8::try_from(n).ok()))
                .collect();
            Some(String::from_utf8_lossy(&bytes).into_owned())
        }
        other => Some(other.to_string()),
    }
}

fn save_cursor_atomic(path: &Path, cursor: &str) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        if !parent.as_os_str().is_empty() {
            fs::create_dir_all(parent)?;
        }
    }
    let tmp = path.with_extension("cursor.tmp");
    fs::write(&tmp, cursor)?;
    fs::rename(&tmp, path)?;
    Ok(())
}
