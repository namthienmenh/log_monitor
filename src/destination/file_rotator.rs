use std::fs::{self, File, OpenOptions};
use std::io::{self, BufWriter, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::thread::{self, JoinHandle};

use chrono::{DateTime, Local, NaiveDate, Utc};
use crossbeam_channel::{bounded, Sender};
use zip::write::SimpleFileOptions;
use zip::{CompressionMethod, ZipWriter};

use crate::config::FileDestinationConfig;
use crate::destination::LogDestination;
use crate::event::DestinationEnvelope;
use crate::json_extract::FieldSchema;
use crate::template::CompiledTemplate;

#[derive(Debug)]
struct ArchiveJob {
    date: NaiveDate,
    files: Vec<PathBuf>,
    archive_dir: PathBuf,
    archive_prefix: String,
    retention_days: u32,
}

/// High-throughput buffered file destination with:
/// - Within-day size rotation (`<file>.YYYY-MM-DD.<part>`)
/// - End-of-day rollover (at midnight or startup catch-up)
/// - Background atomic daily zip archiving (`<archive_dir>/<prefix>-YYYY-MM-DD.zip`)
/// - Automatic cleanup of zip archives older than `retention_days` (default 90)
pub struct FileDestination {
    name: String,
    path: PathBuf,
    archive_dir: PathBuf,
    archive_prefix: String,
    max_file_size_bytes: u64,
    retention_days: u32,
    use_utc: bool,
    template: Option<CompiledTemplate>,
    schema: Arc<FieldSchema>,

    active_date: NaiveDate,
    current_size: u64,
    lines_since_date_check: u32,
    writer: Option<BufWriter<File>>,
    dirty: bool,

    archive_tx: Option<Sender<ArchiveJob>>,
    archive_thread: Option<JoinHandle<()>>,
}

impl FileDestination {
    pub fn new(
        name: String,
        config: &FileDestinationConfig,
        schema: Arc<FieldSchema>,
    ) -> io::Result<Self> {
        let path = config.path.clone();
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                fs::create_dir_all(parent)?;
            }
        }

        let archive_dir = config.effective_archive_dir();
        fs::create_dir_all(&archive_dir)?;

        let archive_prefix = config.effective_archive_prefix();
        let max_file_size_bytes = config.effective_max_file_size_bytes();
        let retention_days = config.retention_days;
        let use_utc = config.use_utc;
        let template = config
            .template
            .as_deref()
            .map(|tpl| CompiledTemplate::compile(tpl, &schema));

        let (archive_tx, archive_rx) = bounded::<ArchiveJob>(128);
        let archiver_name = format!("logmon-zip-{name}");
        let archive_thread = thread::Builder::new()
            .name(archiver_name)
            .spawn(move || {
                while let Ok(job) = archive_rx.recv() {
                    if let Err(err) = execute_archive_job(&job) {
                        eprintln!(
                            "[logmon] archive error for {} ({}): {err}",
                            job.archive_prefix, job.date
                        );
                    }
                }
            })?;

        let today = current_date(use_utc);

        let mut dest = Self {
            name,
            path,
            archive_dir,
            archive_prefix,
            max_file_size_bytes,
            retention_days,
            use_utc,
            template,
            schema,
            active_date: today,
            current_size: 0,
            lines_since_date_check: 0,
            writer: None,
            dirty: false,
            archive_tx: Some(archive_tx),
            archive_thread: Some(archive_thread),
        };

        dest.startup_catchup(today)?;
        dest.open_active_file()?;
        Ok(dest)
    }

    fn startup_catchup(&mut self, today: NaiveDate) -> io::Result<()> {
        // 1. If the active log file exists and was last modified on an earlier date, rotate it first.
        if self.path.exists() {
            if let Ok(meta) = fs::metadata(&self.path) {
                if meta.len() > 0 {
                    if let Ok(modified) = meta.modified() {
                        let file_date = system_time_to_date(modified, self.use_utc);
                        if file_date < today {
                            let rotated = next_part_path(&self.path, file_date);
                            fs::rename(&self.path, &rotated)?;
                        }
                    }
                }
            }
        }

        // 2. Find any leftover rotated files from dates < today and queue them for archiving.
        let leftover = collect_dated_parts_before(&self.path, today);
        for (date, files) in leftover {
            self.enqueue_archive(date, files);
        }

        // 3. Also run retention cleanup on existing archives at startup.
        let _ = cleanup_expired_archives(
            &self.archive_dir,
            &self.archive_prefix,
            self.retention_days,
            today,
        );

        Ok(())
    }

    fn open_active_file(&mut self) -> io::Result<()> {
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)?;
        self.current_size = file.metadata().map(|m| m.len()).unwrap_or(0);
        self.writer = Some(BufWriter::with_capacity(256 * 1024, file));
        self.dirty = false;
        Ok(())
    }

    fn flush_writer(&mut self) {
        if self.dirty {
            if let Some(writer) = &mut self.writer {
                if let Err(err) = writer.flush() {
                    eprintln!("[logmon] flush error on {}: {err}", self.name);
                }
            }
            self.dirty = false;
        }
    }

    fn rotate_for_size(&mut self) -> io::Result<()> {
        self.flush_writer();
        self.writer = None;

        if self.path.exists() {
            let rotated = next_part_path(&self.path, self.active_date);
            fs::rename(&self.path, &rotated)?;
        }

        self.open_active_file()
    }

    /// Roll over when calendar date changes: finalize all files of `old_date`,
    /// queue atomic zip archive on the background thread, and open a fresh active file.
    pub fn rollover_to_date(&mut self, new_date: NaiveDate) -> io::Result<()> {
        if new_date <= self.active_date {
            return Ok(());
        }
        let old_date = self.active_date;
        self.flush_writer();
        self.writer = None;

        if self.path.exists() {
            let len = fs::metadata(&self.path).map(|m| m.len()).unwrap_or(0);
            if len > 0 {
                let rotated = next_part_path(&self.path, old_date);
                fs::rename(&self.path, &rotated)?;
            }
        }

        let files = collect_parts_for_date(&self.path, old_date);
        if !files.is_empty() {
            self.enqueue_archive(old_date, files);
        }

        self.active_date = new_date;
        self.open_active_file()
    }

    fn enqueue_archive(&self, date: NaiveDate, files: Vec<PathBuf>) {
        if files.is_empty() {
            return;
        }
        if let Some(tx) = &self.archive_tx {
            let job = ArchiveJob {
                date,
                files,
                archive_dir: self.archive_dir.clone(),
                archive_prefix: self.archive_prefix.clone(),
                retention_days: self.retention_days,
            };
            if let Err(err) = tx.send(job) {
                eprintln!("[logmon] failed to enqueue archive job for {}: {err}", self.name);
            }
        }
    }

    fn write_line_bytes(&mut self, line: &str) {
        // Check calendar date periodically (every 4096 lines + on_idle) instead of every line
        // to avoid expensive timezone lookups on the hot path.
        self.lines_since_date_check = self.lines_since_date_check.wrapping_add(1);
        if self.lines_since_date_check & 4095 == 0 {
            let today = current_date(self.use_utc);
            if today > self.active_date {
                if let Err(err) = self.rollover_to_date(today) {
                    eprintln!("[logmon] day rollover failed for {}: {err}", self.name);
                }
            }
        }

        let incoming_len = (line.len() + 1) as u64;
        if self.current_size > 0 && self.current_size + incoming_len > self.max_file_size_bytes {
            if let Err(err) = self.rotate_for_size() {
                eprintln!("[logmon] size rotation failed for {}: {err}", self.name);
            }
        }

        if let Some(writer) = &mut self.writer {
            if let Err(err) = writer.write_all(line.as_bytes()).and_then(|()| writer.write_all(b"\n")) {
                eprintln!("[logmon] write error for {}: {err}", self.name);
                return;
            }
            self.current_size += incoming_len;
            self.dirty = true;
        }
    }
}

impl LogDestination for FileDestination {
    fn name(&self) -> &str {
        &self.name
    }

    fn handle(&mut self, envelope: DestinationEnvelope) {
        if let Some(tpl) = &self.template {
            let rendered = tpl.render(&envelope, &self.schema, false);
            self.write_line_bytes(&rendered);
        } else {
            self.write_line_bytes(&envelope.event.raw_line);
        }
    }

    fn on_idle(&mut self) {
        self.flush_writer();
        let today = current_date(self.use_utc);
        if today > self.active_date {
            if let Err(err) = self.rollover_to_date(today) {
                eprintln!("[logmon] idle day rollover failed for {}: {err}", self.name);
            }
        }
    }

    fn shutdown(&mut self) {
        self.flush_writer();
        self.writer = None;
        // Close archive channel and wait for any in-flight zip jobs to finish cleanly.
        self.archive_tx.take();
        if let Some(handle) = self.archive_thread.take() {
            let _ = handle.join();
        }
    }
}

fn current_date(use_utc: bool) -> NaiveDate {
    if use_utc {
        Utc::now().date_naive()
    } else {
        Local::now().date_naive()
    }
}

fn system_time_to_date(time: std::time::SystemTime, use_utc: bool) -> NaiveDate {
    if use_utc {
        DateTime::<Utc>::from(time).date_naive()
    } else {
        DateTime::<Local>::from(time).date_naive()
    }
}

fn next_part_path(base_path: &Path, date: NaiveDate) -> PathBuf {
    let base_name = base_path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("app.log");
    let parent = base_path.parent().unwrap_or_else(|| Path::new("."));
    let date_str = date.format("%Y-%m-%d");

    let mut part = 1u32;
    loop {
        let candidate = parent.join(format!("{base_name}.{date_str}.{part}"));
        if !candidate.exists() {
            return candidate;
        }
        part += 1;
    }
}

fn collect_parts_for_date(base_path: &Path, date: NaiveDate) -> Vec<PathBuf> {
    let Some(base_name) = base_path.file_name().and_then(|s| s.to_str()) else {
        return Vec::new();
    };
    let parent = base_path.parent().unwrap_or_else(|| Path::new("."));
    let prefix = format!("{base_name}.{}.", date.format("%Y-%m-%d"));

    let mut found = Vec::new();
    if let Ok(entries) = fs::read_dir(parent) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if let Some(name_str) = name.to_str() {
                if name_str.starts_with(&prefix) {
                    found.push(entry.path());
                }
            }
        }
    }
    found.sort();
    found
}

fn collect_dated_parts_before(base_path: &Path, today: NaiveDate) -> Vec<(NaiveDate, Vec<PathBuf>)> {
    let Some(base_name) = base_path.file_name().and_then(|s| s.to_str()) else {
        return Vec::new();
    };
    let parent = base_path.parent().unwrap_or_else(|| Path::new("."));
    let prefix = format!("{base_name}.");

    let mut grouped: std::collections::BTreeMap<NaiveDate, Vec<PathBuf>> =
        std::collections::BTreeMap::new();

    if let Ok(entries) = fs::read_dir(parent) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            let Some(name_str) = name.to_str() else {
                continue;
            };
            let Some(rest) = name_str.strip_prefix(&prefix) else {
                continue;
            };
            // Expected rest: YYYY-MM-DD.<part>
            if let Some((date_str, part_str)) = rest.split_once('.') {
                if part_str.chars().all(|c| c.is_ascii_digit()) && !part_str.is_empty() {
                    if let Ok(date) = NaiveDate::parse_from_str(date_str, "%Y-%m-%d") {
                        if date < today {
                            grouped.entry(date).or_default().push(entry.path());
                        }
                    }
                }
            }
        }
    }

    for files in grouped.values_mut() {
        files.sort();
    }
    grouped.into_iter().collect()
}

fn execute_archive_job(job: &ArchiveJob) -> io::Result<()> {
    fs::create_dir_all(&job.archive_dir)?;

    let date_str = job.date.format("%Y-%m-%d");
    let target_zip = choose_archive_zip_path(&job.archive_dir, &job.archive_prefix, &date_str.to_string());
    let tmp_zip = target_zip.with_extension("zip.tmp");

    {
        let zip_file = File::create(&tmp_zip)?;
        let mut zip = ZipWriter::new(zip_file);
        let options = SimpleFileOptions::default()
            .compression_method(CompressionMethod::Deflated)
            .unix_permissions(0o644);

        for file_path in &job.files {
            if !file_path.exists() {
                continue;
            }
            let entry_name = file_path
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("part.log");
            zip.start_file(entry_name, options)
                .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
            let mut src = File::open(file_path)?;
            io::copy(&mut src, &mut zip)?;
        }

        let finished = zip
            .finish()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e))?;
        finished.sync_all()?;
    }

    // Atomic rename into place before removing source files.
    fs::rename(&tmp_zip, &target_zip)?;

    for file_path in &job.files {
        let _ = fs::remove_file(file_path);
    }

    let reference_date = Local::now().date_naive();
    cleanup_expired_archives(
        &job.archive_dir,
        &job.archive_prefix,
        job.retention_days,
        reference_date,
    )?;

    Ok(())
}

fn choose_archive_zip_path(archive_dir: &Path, prefix: &str, date_str: &str) -> PathBuf {
    let primary = archive_dir.join(format!("{prefix}-{date_str}.zip"));
    if !primary.exists() {
        return primary;
    }
    let mut seq = 2u32;
    loop {
        let candidate = archive_dir.join(format!("{prefix}-{date_str}-{seq}.zip"));
        if !candidate.exists() {
            return candidate;
        }
        seq += 1;
    }
}

/// Remove archive zips matching `<prefix>-YYYY-MM-DD*.zip` older than `retention_days`.
pub fn cleanup_expired_archives(
    archive_dir: &Path,
    prefix: &str,
    retention_days: u32,
    reference_date: NaiveDate,
) -> io::Result<usize> {
    if retention_days == 0 || !archive_dir.exists() {
        return Ok(0);
    }
    let cutoff = reference_date - chrono::Duration::days(i64::from(retention_days));
    let expected_prefix = format!("{prefix}-");
    let mut removed = 0usize;

    for entry in fs::read_dir(archive_dir)?.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        if !name_str.ends_with(".zip") {
            continue;
        }
        let Some(rest) = name_str.strip_prefix(&expected_prefix) else {
            continue;
        };
        // First 10 chars should be YYYY-MM-DD
        if rest.len() < 10 {
            continue;
        }
        let date_part = &rest[..10];
        if let Ok(archive_date) = NaiveDate::parse_from_str(date_part, "%Y-%m-%d") {
            if archive_date < cutoff && fs::remove_file(entry.path()).is_ok() {
                removed += 1;
            }
        }
    }

    Ok(removed)
}

#[cfg(test)]
mod tests {
    use std::io::Read;

    use tempfile::tempdir;

    use super::*;
    use crate::event::{LogEvent, StreamKind};

    #[test]
    fn rotates_by_size_archives_on_day_rollover_and_cleans_up_expired_zips() {
        let dir = tempdir().unwrap();
        let log_path = dir.path().join("app.log");
        let archive_dir = dir.path().join("archive");
        fs::create_dir_all(&archive_dir).unwrap();

        // Create an old zip (> 90 days) and a recent zip (< 90 days)
        let today = Local::now().date_naive();
        let old_date = today - chrono::Duration::days(95);
        let recent_date = today - chrono::Duration::days(10);
        let old_zip = archive_dir.join(format!("app-{}.zip", old_date.format("%Y-%m-%d")));
        let recent_zip = archive_dir.join(format!("app-{}.zip", recent_date.format("%Y-%m-%d")));
        fs::write(&old_zip, b"old").unwrap();
        fs::write(&recent_zip, b"recent").unwrap();

        let cfg = FileDestinationConfig {
            path: log_path.clone(),
            archive_dir: Some(archive_dir.clone()),
            archive_prefix: Some("app".to_string()),
            max_file_size_bytes: Some(1024),
            max_file_size_mb: None,
            retention_days: 90,
            queue_size: 128,
            flush_interval_ms: 50,
            template: None,
            use_utc: false,
        };

        let schema = Arc::new(FieldSchema::build([]));
        let mut dest = FileDestination::new("app_file".into(), &cfg, schema).unwrap();

        // Expired zip should already be cleaned at startup; recent zip preserved.
        assert!(!old_zip.exists());
        assert!(recent_zip.exists());

        // Write enough lines to trigger size rotation (> 1024 bytes).
        for i in 0..30 {
            let line = format!("log-line-{i:02}-{}", "x".repeat(60));
            let event = Arc::new(LogEvent::new_log(
                Arc::from("svc"),
                StreamKind::Stdout,
                line,
                false,
            ));
            dest.handle(DestinationEnvelope {
                event,
                matched_rule: Some(Arc::from("all")),
            });
        }

        // Simulate rollover to next day.
        let tomorrow = today + chrono::Duration::days(1);
        dest.rollover_to_date(tomorrow).unwrap();
        dest.shutdown();

        // Verify daily zip was created with multiple parts and original rotated parts were removed.
        let expected_zip = archive_dir.join(format!("app-{}.zip", today.format("%Y-%m-%d")));
        assert!(expected_zip.exists(), "expected daily zip at {expected_zip:?}");

        let zip_file = File::open(&expected_zip).unwrap();
        let mut archive = zip::ZipArchive::new(zip_file).unwrap();
        assert!(archive.len() >= 2, "expected >=2 rotated parts in zip");

        let mut combined = String::new();
        for idx in 0..archive.len() {
            let mut f = archive.by_index(idx).unwrap();
            f.read_to_string(&mut combined).unwrap();
        }
        assert!(combined.contains("log-line-00-"));
        assert!(combined.contains("log-line-29-"));

        // Ensure no rotated parts for today remain unzipped.
        assert!(collect_parts_for_date(&log_path, today).is_empty());
    }
}
