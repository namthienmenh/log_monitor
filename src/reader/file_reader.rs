use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::bounded;
use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};

use crate::event::StreamKind;
use crate::reader::IngestSender;

/// Event-driven (`inotify`) log file tail reader that handles file creation,
/// truncation, and log rotation (inode replacement) without busy-polling.
pub fn run_file_reader(
    source_name: String,
    path: PathBuf,
    from_beginning: bool,
    ingest: IngestSender,
    stop_flag: Arc<AtomicBool>,
) -> io::Result<()> {
    let source = Arc::<str>::from(source_name);
    let watch_dir = path
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .to_path_buf();

    if !watch_dir.exists() {
        fs::create_dir_all(&watch_dir)?;
    }

    let (ev_tx, ev_rx) = bounded::<notify::Result<Event>>(1024);
    let mut watcher = RecommendedWatcher::new(
        move |res| {
            let _ = ev_tx.try_send(res);
        },
        Config::default(),
    )
    .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    watcher
        .watch(&watch_dir, RecursiveMode::NonRecursive)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    let mut state = open_initial_state(&path, from_beginning);
    if let Some(st) = &mut state {
        read_available_lines(st, &source, &ingest);
    }

    let mut buf_check_interval = Duration::from_millis(250);
    while !stop_flag.load(Ordering::Relaxed) {
        let _ = ev_rx.recv_timeout(buf_check_interval);
        // Drain coalesced notify events
        while ev_rx.try_recv().is_ok() {}

        match &mut state {
            Some(st) => {
                if needs_reopen(&path, st) {
                    // Drain any final bytes from the old inode before switching
                    read_available_lines(st, &source, &ingest);
                    state = open_initial_state(&path, true);
                } else if let Ok(meta) = fs::metadata(&path) {
                    if meta.len() < st.position {
                        // File was truncated in-place
                        if st.reader.seek(SeekFrom::Start(0)).is_ok() {
                            st.position = 0;
                        }
                    }
                }
                if let Some(st_ref) = &mut state {
                    read_available_lines(st_ref, &source, &ingest);
                }
            }
            None => {
                if path.exists() {
                    state = open_initial_state(&path, true);
                    if let Some(st_ref) = &mut state {
                        read_available_lines(st_ref, &source, &ingest);
                    }
                }
            }
        }
        buf_check_interval = Duration::from_millis(250);
    }

    Ok(())
}

struct OpenFileState {
    reader: BufReader<File>,
    inode: u64,
    position: u64,
    partial_line: Vec<u8>,
}

fn open_initial_state(path: &Path, from_beginning: bool) -> Option<OpenFileState> {
    let mut file = File::open(path).ok()?;
    let meta = file.metadata().ok()?;
    let inode = meta.ino();
    let position = if from_beginning {
        0
    } else {
        file.seek(SeekFrom::End(0)).unwrap_or(0)
    };
    Some(OpenFileState {
        reader: BufReader::with_capacity(64 * 1024, file),
        inode,
        position,
        partial_line: Vec::new(),
    })
}

fn needs_reopen(path: &Path, state: &OpenFileState) -> bool {
    match fs::metadata(path) {
        Ok(meta) => meta.ino() != state.inode,
        Err(_) => false,
    }
}

fn read_available_lines(state: &mut OpenFileState, source: &Arc<str>, ingest: &IngestSender) {
    let mut chunk = Vec::with_capacity(4096);
    loop {
        chunk.clear();
        match state.reader.read_until(b'\n', &mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                state.position += n as u64;
                if chunk.last() == Some(&b'\n') {
                    let mut full = if state.partial_line.is_empty() {
                        std::mem::take(&mut chunk)
                    } else {
                        let mut combined = std::mem::take(&mut state.partial_line);
                        combined.extend_from_slice(&chunk);
                        combined
                    };
                    if full.last() == Some(&b'\n') {
                        full.pop();
                    }
                    if full.last() == Some(&b'\r') {
                        full.pop();
                    }
                    let line = match String::from_utf8(full) {
                        Ok(s) => s,
                        Err(e) => String::from_utf8_lossy(e.as_bytes()).into_owned(),
                    };
                    ingest.push_line(source, StreamKind::File, line);
                } else {
                    // Incomplete line at EOF: buffer until newline arrives
                    state.partial_line.extend_from_slice(&chunk);
                    break;
                }
            }
            Err(_) => break,
        }
    }
}
