use std::fs;
use std::io::{self, BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde_json::Value;

use crate::event::StreamKind;
use crate::reader::IngestSender;

/// Follow a `systemd` unit via `journalctl -f -o json`, persisting the journal cursor
/// so restarts resume cleanly without missing or duplicating log entries.
pub fn run_journald_reader(
    source_name: String,
    unit: String,
    cursor_file: Option<PathBuf>,
    ingest: IngestSender,
    stop_flag: Arc<AtomicBool>,
) -> io::Result<()> {
    let source = Arc::<str>::from(source_name);

    let mut cmd = Command::new("journalctl");
    cmd.args(["-f", "-o", "json", "-u", &unit, "--no-pager"]);

    if let Some(cursor_path) = &cursor_file {
        if let Ok(cursor) = fs::read_to_string(cursor_path) {
            let trimmed = cursor.trim();
            if !trimmed.is_empty() {
                cmd.arg(format!("--after-cursor={trimmed}"));
            }
        }
    } else {
        cmd.args(["-n", "0"]);
    }

    cmd.stdout(Stdio::piped()).stderr(Stdio::null());
    let mut child = cmd.spawn()?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| io::Error::new(io::ErrorKind::Other, "journalctl stdout not piped"))?;

    let mut reader = BufReader::with_capacity(64 * 1024, stdout);
    let mut line_buf = String::with_capacity(4096);
    let mut latest_cursor: Option<String> = None;
    let mut last_cursor_save = Instant::now();

    while !stop_flag.load(Ordering::Relaxed) {
        line_buf.clear();
        let n = reader.read_line(&mut line_buf)?;
        if n == 0 {
            break;
        }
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

    let _ = child.kill();
    let _ = child.wait();

    if let (Some(path), Some(cursor)) = (&cursor_file, &latest_cursor) {
        let _ = save_cursor_atomic(path, cursor);
    }

    Ok(())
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
