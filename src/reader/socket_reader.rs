use std::io::{self, Read};
use std::net::{SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread::{self, ScopedJoinHandle};
use std::time::{Duration, Instant};

use crate::config::{SocketProtocol, SocketSourceConfig};
use crate::event::StreamKind;
use crate::reader::{IngestSender, SourceAvailabilityTracker};

const POLL_INTERVAL: Duration = Duration::from_millis(100);

enum Listener {
    Tcp(TcpListener),
    Udp(UdpSocket),
}

pub struct SocketReader {
    listener: Listener,
    source: Arc<str>,
    listen_addr: SocketAddr,
    max_connections: usize,
    max_line_bytes: usize,
}

impl SocketReader {
    pub fn bind(config: &SocketSourceConfig) -> io::Result<Self> {
        let listener = match config.protocol {
            SocketProtocol::Tcp => {
                let listener = TcpListener::bind(config.listen)?;
                listener.set_nonblocking(true)?;
                Listener::Tcp(listener)
            }
            SocketProtocol::Udp => {
                let listener = UdpSocket::bind(config.listen)?;
                listener.set_read_timeout(Some(POLL_INTERVAL))?;
                Listener::Udp(listener)
            }
        };
        Ok(Self {
            listener,
            source: Arc::from(config.name.as_str()),
            listen_addr: config.listen,
            max_connections: config.max_connections.get(),
            max_line_bytes: config.max_line_bytes.get(),
        })
    }

    pub fn run(self, ingest: IngestSender, stop: &AtomicBool) -> io::Result<()> {
        let mut availability =
            SourceAvailabilityTracker::new(Arc::clone(&self.source), ingest.clone());
        match self.listener {
            Listener::Tcp(listener) => run_tcp(
                listener,
                &self.source,
                self.listen_addr,
                &ingest,
                stop,
                self.max_connections,
                self.max_line_bytes,
                &mut availability,
            ),
            Listener::Udp(listener) => {
                availability.mark_available();
                run_udp(listener, &self.source, &ingest, stop, self.max_line_bytes)
            }
        }
    }
}

/// Resilient socket reader loop: retries bind/listener errors silently and emits periodic
/// `source_unavailable` alerts until `stop` is signalled.
pub fn run_socket_reader(
    config: SocketSourceConfig,
    prebound: Option<SocketReader>,
    ingest: IngestSender,
    stop: &AtomicBool,
) -> io::Result<()> {
    let source: Arc<str> = Arc::from(config.name.as_str());
    let mut availability = SourceAvailabilityTracker::new(Arc::clone(&source), ingest.clone());
    let mut pending = prebound;

    while !stop.load(Ordering::Relaxed) {
        let reader = match pending.take() {
            Some(reader) => reader,
            None => match SocketReader::bind(&config) {
                Ok(reader) => reader,
                Err(err) => {
                    let proto = match config.protocol {
                        SocketProtocol::Tcp => "TCP",
                        SocketProtocol::Udp => "UDP",
                    };
                    availability.mark_unavailable(&format!(
                        "failed to bind {proto} socket at {}: {err}",
                        config.listen
                    ));
                    sleep_interruptible(Duration::from_secs(1), stop);
                    continue;
                }
            },
        };

        let run_result = match reader.listener {
            Listener::Tcp(listener) => run_tcp(
                listener,
                &reader.source,
                reader.listen_addr,
                &ingest,
                stop,
                reader.max_connections,
                reader.max_line_bytes,
                &mut availability,
            ),
            Listener::Udp(listener) => {
                availability.mark_available();
                run_udp(
                    listener,
                    &reader.source,
                    &ingest,
                    stop,
                    reader.max_line_bytes,
                )
            }
        };

        if stop.load(Ordering::Relaxed) {
            break;
        }
        if let Err(err) = run_result {
            availability.mark_unavailable(&format!(
                "socket listener error on {}: {err}",
                config.listen
            ));
            sleep_interruptible(Duration::from_secs(1), stop);
        }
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

#[allow(clippy::too_many_arguments)]
fn run_tcp(
    listener: TcpListener,
    source: &Arc<str>,
    listen_addr: SocketAddr,
    ingest: &IngestSender,
    stop: &AtomicBool,
    max_connections: usize,
    max_line_bytes: usize,
    availability: &mut SourceAvailabilityTracker,
) -> io::Result<()> {
    let stop_clients = AtomicBool::new(false);
    let mut no_clients_since: Option<Instant> = Some(Instant::now());
    thread::scope(|scope| {
        let mut clients: Vec<ScopedJoinHandle<'_, ()>> = Vec::new();
        let result = loop {
            if stop.load(Ordering::Relaxed) {
                break Ok(());
            }
            let mut index = 0;
            while index < clients.len() {
                if clients[index].is_finished() {
                    let _ = clients.swap_remove(index).join();
                } else {
                    index += 1;
                }
            }
            if clients.is_empty() {
                let since = *no_clients_since.get_or_insert_with(Instant::now);
                availability.mark_unavailable_after_grace(
                    since,
                    &format!("no active TCP clients connected on {listen_addr}"),
                );
            } else {
                no_clients_since = None;
                availability.mark_available();
            }
            if clients.len() >= max_connections {
                thread::sleep(POLL_INTERVAL);
                continue;
            }
            match listener.accept() {
                Ok((mut stream, _peer)) => {
                    let stop_client = &stop_clients;
                    match thread::Builder::new()
                        .name(format!("logmon-socket-{source}"))
                        .spawn_scoped(scope, move || {
                            let _ = stream
                                .set_nonblocking(false)
                                .and_then(|()| stream.set_read_timeout(Some(POLL_INTERVAL)))
                                .and_then(|()| {
                                    read_tcp(
                                        &mut stream,
                                        source,
                                        ingest,
                                        stop_client,
                                        max_line_bytes,
                                    )
                                });
                        }) {
                        Ok(client) => {
                            no_clients_since = None;
                            availability.mark_available();
                            clients.push(client);
                        }
                        Err(err) => break Err(err),
                    }
                }
                Err(err) if err.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(POLL_INTERVAL);
                }
                Err(err)
                    if matches!(
                        err.kind(),
                        io::ErrorKind::Interrupted | io::ErrorKind::ConnectionAborted
                    ) => {}
                Err(err) => break Err(err),
            }
        };
        stop_clients.store(true, Ordering::Relaxed);
        result
    })
}

fn read_tcp(
    stream: &mut TcpStream,
    source: &Arc<str>,
    ingest: &IngestSender,
    stop: &AtomicBool,
    max_line_bytes: usize,
) -> io::Result<()> {
    let mut buffer = [0; 8192];
    let mut line = Vec::new();
    let mut oversized = false;
    while !stop.load(Ordering::Relaxed) {
        let size = match stream.read(&mut buffer) {
            Ok(0) => break,
            Ok(size) => size,
            Err(err) if retry_read(&err) => continue,
            Err(err) if err.kind() == io::ErrorKind::ConnectionReset => break,
            Err(err) => return Err(err),
        };
        for chunk in buffer[..size].split_inclusive(|&byte| byte == b'\n') {
            let ended = chunk.last() == Some(&b'\n');
            let data = if ended {
                &chunk[..chunk.len() - 1]
            } else {
                chunk
            };
            if !oversized {
                if data.len() <= max_line_bytes - line.len() {
                    line.extend_from_slice(data);
                } else {
                    line.clear();
                    oversized = true;
                }
            }
            if ended {
                if !oversized {
                    send_line(&line, source, ingest);
                    line.clear();
                }
                oversized = false;
            }
        }
    }
    Ok(())
}

fn run_udp(
    listener: UdpSocket,
    source: &Arc<str>,
    ingest: &IngestSender,
    stop: &AtomicBool,
    max_line_bytes: usize,
) -> io::Result<()> {
    // A buffer large enough for any standard IPv4 or IPv6 UDP payload.
    let mut buffer = vec![0; 65_535];
    while !stop.load(Ordering::Relaxed) {
        match listener.recv_from(&mut buffer) {
            Ok((size, _)) => {
                for line in buffer[..size].split(|&byte| byte == b'\n') {
                    if line.len() <= max_line_bytes {
                        send_line(line, source, ingest);
                    }
                }
            }
            Err(err) if retry_read(&err) => {}
            Err(err) => return Err(err),
        }
    }
    Ok(())
}

fn send_line(line: &[u8], source: &Arc<str>, ingest: &IngestSender) {
    let line = line.strip_suffix(b"\r").unwrap_or(line);
    if !line.is_empty() && !line.contains(&0) {
        if let Ok(text) = std::str::from_utf8(line) {
            ingest.push_line(source, StreamKind::Socket, text.to_owned());
        }
    }
}

fn retry_read(err: &io::Error) -> bool {
    matches!(
        err.kind(),
        io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut | io::ErrorKind::Interrupted
    )
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::net::Shutdown;
    use std::sync::atomic::AtomicU64;

    use crossbeam_channel::bounded;

    use super::*;

    #[test]
    fn tcp_frames_each_connection_and_recovers_after_oversized_line() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let address = listener.local_addr().unwrap();
        let stop = AtomicBool::new(false);
        let source = Arc::from("log4j");
        let (tx, rx) = bounded(16);
        let ingest = IngestSender::new(tx, Arc::new(AtomicU64::new(0)), false);

        thread::scope(|scope| {
            let server = scope.spawn(|| {
                let mut availability =
                    SourceAvailabilityTracker::new(Arc::clone(&source), ingest.clone());
                run_tcp(
                    listener,
                    &source,
                    address,
                    &ingest,
                    &stop,
                    2,
                    64,
                    &mut availability,
                )
            });
            // Stop the server before asserting so a failed check cannot hang the test.
            let records = (|| -> io::Result<_> {
                let mut first = TcpStream::connect(address)?;
                first.write_all(br#"{"level":"ERROR","message":"#)?;
                let mut second = TcpStream::connect(address)?;
                second.write_all(b"second client\n")?;
                let independent = rx.recv_timeout(Duration::from_secs(3));
                first.write_all(b"\"connected\"}\r\n")?;
                first.write_all(&[b'x'; 8193])?;
                first.write_all(b"discard this tail\nnext line\nunfinished")?;
                first.shutdown(Shutdown::Write)?;
                let json = rx.recv_timeout(Duration::from_secs(3));
                let after_limit = rx.recv_timeout(Duration::from_secs(3));
                Ok([independent, json, after_limit])
            })();
            stop.store(true, Ordering::Relaxed);
            server.join().unwrap().unwrap();

            let logs = records.unwrap().map(|result| result.unwrap());
            assert_eq!(logs[0].raw_line, "second client");
            assert_eq!(
                logs[1].raw_line,
                r#"{"level":"ERROR","message":"connected"}"#
            );
            assert_eq!(logs[2].raw_line, "next line");
            assert_eq!(logs[1].stream, StreamKind::Socket);
            assert_eq!(logs[1].source.as_ref(), "log4j");
            assert!(rx.is_empty());
        });
    }

    #[test]
    fn udp_accepts_datagrams_with_or_without_a_final_newline() {
        let listener = UdpSocket::bind("127.0.0.1:0").unwrap();
        listener.set_read_timeout(Some(POLL_INTERVAL)).unwrap();
        let sender = UdpSocket::bind("127.0.0.1:0").unwrap();
        sender.connect(listener.local_addr().unwrap()).unwrap();
        let stop = AtomicBool::new(false);
        let source = Arc::from("log4j_udp");
        let (tx, rx) = bounded(16);
        let ingest = IngestSender::new(tx, Arc::new(AtomicU64::new(0)), false);

        sender
            .send("{\"message\":\"xin chào\"}".as_bytes())
            .unwrap();
        sender.send(b"\xff\nfirst\r\nsecond\n").unwrap();
        thread::scope(|scope| {
            let server = scope.spawn(|| run_udp(listener, &source, &ingest, &stop, 128));
            let logs = std::array::from_fn::<_, 3, _>(|_| rx.recv_timeout(Duration::from_secs(3)));
            stop.store(true, Ordering::Relaxed);
            server.join().unwrap().unwrap();

            let lines = logs.map(|result| result.unwrap().raw_line);
            assert_eq!(lines, [r#"{"message":"xin chào"}"#, "first", "second"]);
            assert!(rx.is_empty());
        });
    }
}
