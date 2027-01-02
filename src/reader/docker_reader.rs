use std::collections::HashMap;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use bollard::container::LogOutput;
use bollard::errors::Error as DockerError;
use bollard::models::{ContainerSummary, ContainerSummaryStateEnum};
use bollard::query_parameters::{ListContainersOptionsBuilder, LogsOptionsBuilder};
use bollard::Docker;
use chrono::{DateTime, Utc};
use futures_util::TryStreamExt;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::{sleep, timeout};

use crate::config::DockerSourceConfig;
use crate::event::{DockerContainer, StreamKind};
use crate::reader::{IngestSender, SourceAvailabilityTracker};

const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone, Copy, Default)]
struct Cursor {
    timestamp: Option<DateTime<Utc>>,
    // Docker includes entries at the since boundary. Count frames to retain entries
    // that share a timestamp and were not yet read when the connection ended.
    count: usize,
}

#[derive(Default)]
struct LogStream {
    cursor: Cursor,
    pending: Vec<u8>,
    line_timestamp: Option<DateTime<Utc>>,
}

#[derive(Default)]
struct ContainerLogs {
    stdout: LogStream,
    stderr: LogStream,
}

#[derive(Default)]
struct Session {
    logs: ContainerLogs,
    follower: Option<Follower>,
    last_error: Option<String>,
}

struct Follower {
    container: watch::Sender<Arc<DockerContainer>>,
    handle: JoinHandle<(ContainerLogs, Result<(), DockerError>)>,
}

pub fn run_docker_reader(
    config: DockerSourceConfig,
    ingest: IngestSender,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        tokio::select! {
            _ = watch_containers(config, ingest) => {}
            _ = async {
                while !stop.load(Ordering::Relaxed) {
                    sleep(Duration::from_millis(50)).await;
                }
            } => {}
        }
    });
    Ok(())
}

async fn watch_containers(config: DockerSourceConfig, ingest: IngestSender) {
    let source: Arc<str> = Arc::from(config.name.as_str());
    let since = (!config.from_beginning).then(Utc::now);
    let interval = Duration::from_millis(config.discovery_interval_ms.get());
    // Include stopped containers so their cursors survive a subsequent docker start.
    let mut options = ListContainersOptionsBuilder::default().all(true);
    if let Some(label) = &config.label {
        options = options.filters(&HashMap::from([("label", vec![label.as_str()])]));
    }
    let options = options.build();
    let mut sessions: HashMap<String, Session> = HashMap::new();
    let mut availability = SourceAvailabilityTracker::new(Arc::clone(&source), ingest.clone());
    let mut docker = None;

    loop {
        let result = timeout(DISCOVERY_TIMEOUT, async {
            let client = match &docker {
                Some(client) => client,
                None => docker.insert(Docker::connect_with_defaults()?),
            };
            client.list_containers(Some(options.clone())).await
        })
        .await
        .map_err(|error| error.to_string())
        .and_then(|result| result.map_err(|error| error.to_string()));

        match result {
            Ok(listed) => {
                let mut selected = HashMap::new();
                let mut running_count = 0usize;
                for entry in listed {
                    if let Some(container) = selected_container(&config, &entry) {
                        let running = matches!(
                            entry.state,
                            Some(
                                ContainerSummaryStateEnum::RUNNING
                                    | ContainerSummaryStateEnum::PAUSED
                            )
                        );
                        if running {
                            running_count += 1;
                        }
                        selected.insert(container.id.clone(), (container, running));
                    }
                }

                sessions.retain(|id, session| {
                    if selected.contains_key(id) {
                        true
                    } else {
                        if let Some(follower) = &session.follower {
                            follower.handle.abort();
                        }
                        false
                    }
                });

                let mut stream_error: Option<String> = None;
                for (id, (container, running)) in selected {
                    if !running && !sessions.contains_key(&id) {
                        continue;
                    }
                    let container_name = container.name.clone();
                    let session = sessions.entry(id).or_default();
                    session.reap().await;
                    if stream_error.is_none() {
                        if let Some(err) = &session.last_error {
                            stream_error = Some(format!(
                                "container '{container_name}' log stream error: {err}"
                            ));
                        }
                    }
                    if let Some(follower) = &session.follower {
                        follower.container.send_if_modified(|current| {
                            if current.name == container.name {
                                return false;
                            }
                            *current = Arc::new(container);
                            true
                        });
                    } else if running {
                        session.follow(
                            docker.as_ref().unwrap().clone(),
                            container,
                            Arc::clone(&source),
                            since,
                            ingest.clone(),
                        );
                    }
                }

                if running_count == 0 {
                    let reason = if !config.containers.is_empty() {
                        format!(
                            "no matching running containers (configured: {})",
                            config.containers.join(", ")
                        )
                    } else if let Some(label) = &config.label {
                        format!("no running containers matching label '{label}'")
                    } else {
                        "no running containers found".to_string()
                    };
                    availability.mark_unavailable(&reason);
                } else if let Some(err) = stream_error {
                    availability.mark_unavailable(&err);
                } else {
                    availability.mark_available();
                }
            }
            Err(error) => {
                availability.mark_unavailable(&format!(
                    "failed to query docker daemon: {error}"
                ));
                docker = None;
            }
        }

        sleep(interval).await;
    }
}

fn selected_container(
    config: &DockerSourceConfig,
    entry: &ContainerSummary,
) -> Option<DockerContainer> {
    let id = entry.id.as_deref()?;
    let name = entry.names.as_ref()?.first()?.trim_start_matches('/');
    (config.containers.is_empty()
        || config
            .containers
            .iter()
            .any(|selector| selector == name || id.starts_with(selector)))
    .then(|| DockerContainer {
        id: id.to_owned(),
        name: name.to_owned(),
    })
}

impl Session {
    async fn reap(&mut self) {
        if self
            .follower
            .as_ref()
            .is_none_or(|follower| !follower.handle.is_finished())
        {
            return;
        }
        let follower = self.follower.take().unwrap();
        match follower.handle.await {
            Ok((logs, result)) => {
                self.logs = logs;
                self.last_error = result.err().map(|error| error.to_string());
            }
            Err(error) => {
                self.last_error = Some(error.to_string());
            }
        }
    }

    fn follow(
        &mut self,
        docker: Docker,
        container: DockerContainer,
        source: Arc<str>,
        since: Option<DateTime<Utc>>,
        ingest: IngestSender,
    ) {
        let id = container.id.clone();
        let (container, identity) = watch::channel(Arc::new(container));
        let mut logs = std::mem::take(&mut self.logs);
        let handle = tokio::spawn(async move {
            let result = logs
                .follow(&docker, &id, since, |stream, timestamp, text| {
                    ingest.push_docker_line(
                        &source,
                        stream,
                        text,
                        timestamp.into(),
                        &identity.borrow(),
                    );
                })
                .await;
            (logs, result)
        });
        self.follower = Some(Follower { container, handle });
    }
}

impl ContainerLogs {
    async fn follow(
        &mut self,
        docker: &Docker,
        id: &str,
        since: Option<DateTime<Utc>>,
        mut emit: impl FnMut(StreamKind, DateTime<Utc>, String),
    ) -> Result<(), DockerError> {
        let mut stdout_replay = self.stdout.cursor;
        let mut stderr_replay = self.stderr.cursor;
        let cutoff = stdout_replay
            .timestamp
            .max(stderr_replay.timestamp)
            .or(since);
        let options = LogsOptionsBuilder::default()
            .follow(true)
            .stdout(true)
            .stderr(true)
            .timestamps(true)
            .since(
                cutoff
                    .and_then(|stamp| i32::try_from(stamp.timestamp()).ok())
                    .unwrap_or_default(),
            )
            .build();
        let mut stream = docker.logs(id, Some(options));

        let mut console = Vec::new();
        while let Some(frame) = stream.try_next().await? {
            match frame {
                LogOutput::StdOut { message } => {
                    self.stdout
                        .frame(&message, cutoff, &mut stdout_replay, |stamp, text| {
                            emit(StreamKind::Stdout, stamp, text)
                        })
                }
                LogOutput::StdErr { message } => {
                    self.stderr
                        .frame(&message, cutoff, &mut stderr_replay, |stamp, text| {
                            emit(StreamKind::Stderr, stamp, text)
                        })
                }
                LogOutput::Console { message } => {
                    for part in message.split_inclusive(|byte| *byte == b'\n') {
                        console.extend_from_slice(part);
                        if part.ends_with(b"\n") {
                            self.stdout.frame(
                                &console,
                                cutoff,
                                &mut stdout_replay,
                                |stamp, text| emit(StreamKind::Stdout, stamp, text),
                            );
                            console.clear();
                        }
                    }
                }
                LogOutput::StdIn { .. } => {}
            }
        }

        if !console.is_empty() {
            self.stdout
                .frame(&console, cutoff, &mut stdout_replay, |stamp, text| {
                    emit(StreamKind::Stdout, stamp, text)
                });
            console.clear();
        }
        self.stdout
            .flush(|stamp, text| emit(StreamKind::Stdout, stamp, text));
        self.stderr
            .flush(|stamp, text| emit(StreamKind::Stderr, stamp, text));
        Ok(())
    }
}

impl LogStream {
    fn frame(
        &mut self,
        frame: &[u8],
        cutoff: Option<DateTime<Utc>>,
        replay: &mut Cursor,
        emit: impl FnMut(DateTime<Utc>, String),
    ) {
        let Some((stamp, message)) = parse_frame(frame) else {
            return;
        };
        if cutoff.is_some_and(|cutoff| stamp < cutoff) {
            return;
        }
        if replay.timestamp == Some(stamp) && replay.count > 0 {
            replay.count -= 1;
            return;
        }
        if self.cursor.timestamp.is_none_or(|latest| stamp > latest) {
            self.cursor = Cursor {
                timestamp: Some(stamp),
                count: 1,
            };
        } else if self.cursor.timestamp == Some(stamp) {
            self.cursor.count += 1;
        }

        self.line_timestamp.get_or_insert(stamp);
        self.pending.extend_from_slice(message);
        if message.ends_with(b"\n") {
            self.flush(emit);
        }
    }

    fn flush(&mut self, mut emit: impl FnMut(DateTime<Utc>, String)) {
        if let Some(stamp) = self.line_timestamp.take() {
            let line = self.pending.strip_suffix(b"\n").unwrap_or(&self.pending);
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            emit(stamp, String::from_utf8_lossy(line).into_owned());
            self.pending.clear();
        }
    }
}

fn parse_frame(frame: &[u8]) -> Option<(DateTime<Utc>, &[u8])> {
    let split = frame.iter().position(|byte| *byte == b' ')?;
    let stamp = std::str::from_utf8(&frame[..split]).ok()?;
    let stamp = DateTime::parse_from_rfc3339(stamp).ok()?.to_utc();
    Some((stamp, &frame[split + 1..]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn joins_partial_frames_and_skips_only_consumed_frames_on_reconnect() {
        let mut stream = LogStream::default();
        let mut lines = Vec::new();
        let mut replay = Cursor::default();
        let mut emit = |_, text| lines.push(text);
        let first = b"2026-01-01T00:00:00.000000001Z long ";
        let second = b"2026-01-01T00:00:00.000000002Z line\n";
        stream.frame(first, None, &mut replay, &mut emit);
        stream.frame(second, None, &mut replay, &mut emit);

        let mut replay = stream.cursor;
        let since = replay.timestamp;
        stream.frame(first, since, &mut replay, &mut emit);
        stream.frame(second, since, &mut replay, &mut emit);
        stream.frame(
            b"2026-01-01T00:00:00.000000002Z another\r\n",
            since,
            &mut replay,
            &mut emit,
        );
        assert_eq!(lines, ["long line", "another"]);
    }
}
