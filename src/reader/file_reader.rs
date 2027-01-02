use std::fs::{self, File};
use std::io::{self, BufRead, BufReader, Seek, SeekFrom};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crossbeam_channel::{bounded, Sender};
use notify::{Config, Event, RecommendedWatcher, RecursiveMode, Watcher};

use crate::event::StreamKind;
use crate::reader::{IngestSender, SourceAvailabilityTracker};

struct DirWatcher {
    _watcher: RecommendedWatcher,
    dir_inode: u64,
}

/// Event-driven (`inotify`) log file tail reader that handles missing files or
/// parent directories (remaining silent until created), truncation, and log
/// rotation (inode replacement) without busy-polling.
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

    // Keep `ev_tx` alive so `recv_timeout` waits cleanly even before `watch_dir` exists.
    let (ev_tx, ev_rx) = bounded::<notify::Result<Event>>(1024);
    let mut dir_watcher = try_attach_watcher(&watch_dir, &ev_tx);
    let mut availability = SourceAvailabilityTracker::new(Arc::clone(&source), ingest.clone());

    let mut state = match open_initial_state(&path, &watch_dir, from_beginning) {
        Ok(st) => {
            availability.mark_available();
            Some(st)
        }
        Err(reason) => {
            availability.mark_unavailable(&reason);
            None
        }
    };
    if let Some(st) = &mut state {
        read_available_lines(st, &source, &ingest);
    }

    let poll_interval = Duration::from_millis(250);
    while !stop_flag.load(Ordering::Relaxed) {
        let _ = ev_rx.recv_timeout(poll_interval);
        // Drain coalesced notify events
        while ev_rx.try_recv().is_ok() {}

        sync_watcher(&watch_dir, &ev_tx, &mut dir_watcher);

        match &mut state {
            Some(st) => {
                if needs_reopen(&path, st) {
                    // Drain any final bytes from the old inode before switching
                    read_available_lines(st, &source, &ingest);
                    match open_initial_state(&path, &watch_dir, true) {
                        Ok(new_st) => {
                            availability.mark_available();
                            state = Some(new_st);
                        }
                        Err(reason) => {
                            availability.mark_unavailable(&reason);
                            state = None;
                        }
                    }
                } else {
                    match fs::metadata(&path) {
                        Ok(meta) => {
                            availability.mark_available();
                            if meta.len() < st.position {
                                // File was truncated in-place
                                if st.reader.seek(SeekFrom::Start(0)).is_ok() {
                                    st.position = 0;
                                }
                            }
                        }
                        Err(err) => {
                            availability.mark_unavailable(&format!(
                                "file '{}' is missing or inaccessible: {err}",
                                path.display()
                            ));
                        }
                    }
                }
                if let Some(st_ref) = &mut state {
                    read_available_lines(st_ref, &source, &ingest);
                }
            }
            None => match open_initial_state(&path, &watch_dir, true) {
                Ok(new_st) => {
                    availability.mark_available();
                    state = Some(new_st);
                    if let Some(st_ref) = &mut state {
                        read_available_lines(st_ref, &source, &ingest);
                    }
                }
                Err(reason) => {
                    availability.mark_unavailable(&reason);
                }
            },
        }
    }

    Ok(())
}

fn try_attach_watcher(watch_dir: &Path, ev_tx: &Sender<notify::Result<Event>>) -> Option<DirWatcher> {
    let meta = fs::metadata(watch_dir).ok()?;
    if !meta.is_dir() {
        return None;
    }
    let tx = ev_tx.clone();
    let mut watcher = RecommendedWatcher::new(
        move |res| {
            let _ = tx.try_send(res);
        },
        Config::default(),
    )
    .ok()?;
    watcher
        .watch(watch_dir, RecursiveMode::NonRecursive)
        .ok()?;
    Some(DirWatcher {
        _watcher: watcher,
        dir_inode: meta.ino(),
    })
}

fn sync_watcher(
    watch_dir: &Path,
    ev_tx: &Sender<notify::Result<Event>>,
    active: &mut Option<DirWatcher>,
) {
    match fs::metadata(watch_dir) {
        Ok(meta) if meta.is_dir() => {
            if active.as_ref().map(|w| w.dir_inode) != Some(meta.ino()) {
                *active = try_attach_watcher(watch_dir, ev_tx);
            }
        }
        _ => {
            *active = None;
        }
    }
}

struct OpenFileState {
    reader: BufReader<File>,
    inode: u64,
    position: u64,
    partial_line: Vec<u8>,
}

fn open_initial_state(
    path: &Path,
    watch_dir: &Path,
    from_beginning: bool,
) -> Result<OpenFileState, String> {
    if !watch_dir.exists() {
        return Err(format!(
            "parent directory '{}' does not exist",
            watch_dir.display()
        ));
    }
    let mut file = File::open(path).map_err(|err| {
        if err.kind() == io::ErrorKind::NotFound {
            format!("file '{}' does not exist", path.display())
        } else {
            format!("failed to open file '{}': {err}", path.display())
        }
    })?;
    let meta = file
        .metadata()
        .map_err(|err| format!("failed to inspect file '{}': {err}", path.display()))?;
    let inode = meta.ino();
    let position = if from_beginning {
        0
    } else {
        file.seek(SeekFrom::End(0)).unwrap_or(0)
    };
    Ok(OpenFileState {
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
