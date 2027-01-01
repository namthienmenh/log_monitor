# logmon (`log_monitor`)

High-speed, non-blocking Rust log monitor for Docker containers and applications running through `systemd`, `pm2`, `tmux`, or standalone CLI processes.

## Architecture

```text
Reader(s): exec (pipe/PTY) | stdin | file (inotify) | journald | socket (TCP/UDP) | Docker
    │  try_send (non-blocking, drops + counts if full so the app never blocks)
    ▼
Ingest Queue (bounded MPMC channel)
    │
    ▼
Matcher worker(s)
  • Auto-detects literal (SIMD Aho-Corasick) vs regex (RegexSet)
  • Lazy selective JSON field extraction (skips unused keys)
  • Lock-free AtomicU64 updates for silence watchdogs
  • Zero-copy Arc<LogEvent> fan-out to multiple destinations
    │
    ├──► FileDestination Thread (+ background atomic .zip Archiver & 90-day cleanup)
    ├──► TelegramDestination Thread (HTML-safe pre-compiled template + anti-spam + retry/429)
    └──► WebhookDestination Thread (generic / slack / discord + anti-spam + retry)
```

## Quick Start

```bash
# Build release binary
cargo build --release

# Validate config
./target/release/logmon validate -c examples/config.example.toml

# Wrap a command (works with tmux, pm2, systemd)
./target/release/logmon run -c app.toml --source my-app -- python3 -u worker.py

# Wrap a command with a pseudo-terminal (avoids stdout block-buffering)
./target/release/logmon run -c app.toml --source my-app --pty -- ./my-binary

# Pipe mode
./my-app 2>&1 | ./target/release/logmon pipe -c app.toml --source my-app --passthrough

# Daemon mode watching the configured sources
./target/release/logmon watch -c examples/config.example.toml
```

## Multiple sources, rules, and destinations

Declare one `[[sources]]` entry per input in `watch` mode and one
`[destinations.NAME]` table per output. Each `[[rules]]` entry can select
multiple inputs with `sources = ["payment_systemd", "api_pm2"]` and fan out
to multiple outputs with `destinations = ["error_file", "telegram_ops"]`.
Omit `sources` to match any input. In `run` and `pipe`, rules use the name
passed via `--source`.

Rules run in TOML order for each log line. The first matching rule that names a
given destination supplies its `{rule}` template value. Each selected destination
gets one copy of the line. Set `stop_on_match = true` to skip subsequent rules for
that line.

Set `matcher_workers` in `[general]` to process lines in parallel. The
default is `1`, which preserves ingest order for log lines. With multiple
workers, lines can reach a destination out of order, even from the same source.
Each destination has its own bounded queue. If one fills up, that destination
drops and counts its events while dispatch to other destinations continues.

## Docker container logs

Add a Docker source to your `watch` configuration. This example routes matching
logs from the `api` and `worker` containers to a file.

```toml
[[sources]]
type = "docker"
name = "docker_apps"
containers = ["api", "worker"]
# label = "com.docker.compose.project=myapp"
# discovery_interval_ms = 2000
# from_beginning = false

[destinations.docker_errors]
type = "file"
path = "logs/docker-errors.log"
template = "[{timestamp}] {docker_container}/{stream} {raw}"

[[rules]]
name = "docker_errors"
sources = ["docker_apps"]
pattern = "ERROR|Exception|FATAL"
destinations = ["docker_errors"]
```

- Leave out `containers` to discover all running containers. The list accepts
  exact names and ID prefixes. The optional `label` accepts `key` or `key=value`
  and narrows discovery further.
- Give the account running `logmon` access to the Docker Engine API. The reader
  uses `DOCKER_HOST`, the Docker context, or the platform's default socket.
  Unix sockets, Windows named pipes, and HTTP(S) endpoints are supported.
  The container's logging driver must support reading logs from Docker.
  [Docker logs reference](https://docs.docker.com/reference/cli/docker/container/logs/)
- Logs stream live once attached. Discovery runs every two seconds by default,
  so a container that starts and stops between scans can be missed. The reader
  reattaches after container restarts and retries when the daemon is unavailable.
  It keeps its resume position in memory while `logmon` runs.
- By default, collection starts at source startup time. Set
  `from_beginning = true` to include retained history on the first attachment
  to each container. With a remote daemon, keep its clock synchronized with
  the host running `logmon`.
- Rules can filter with `streams = ["stdout"]` or `streams = ["stderr"]`.
  Docker merges the streams into stdout for TTY containers. When Docker splits a
  long line in a TTY stream, timestamp prefixes can appear within `{raw}`.
  The template's `{timestamp}` uses the Docker log timestamp.
  Templates and generic webhooks can use `docker_container` and `docker_container_id`.
  A rule scoped to this source watches the selected containers as a group.
  Use one source and rule per container for independent silence alerts.

## Log4j2 SocketAppender

Start the listener with the [socket example](examples/config.socket.toml).

```bash
cargo run --release -- watch -c examples/config.socket.toml
```

Use [examples/log4j2.xml](examples/log4j2.xml) in the Java application. Add
`org.apache.logging.log4j:log4j-layout-template-json` at the same version as
`log4j-core`. The example sends UTF-8 JSON to TCP port 4560 and uses a template
with top-level `level`, `logger_name`, and `message` fields. The sample rules
archive every event in `logs/java.log` and write `ERROR` and `FATAL` events to
`logs/java-errors.log`.
[SocketAppender](https://logging.apache.org/log4j/2.x/manual/appenders/network.html#SocketAppender)
· [JSON Template Layout](https://logging.apache.org/log4j/2.x/manual/json-template-layout.html)

- Add one `[[sources]]` with `type = "socket"` per listening address and protocol.
  Each event uses the configured source name and can match `streams = ["socket"]`.
- TCP expects one UTF-8 event per line, using LF or CRLF. Multiple clients can
  share a listener, and `max_connections` defaults to 64 per TCP source.
- For UDP set `protocol = "udp"` in TOML and `protocol="UDP"` in the appender.
  Each datagram can carry one event without a terminator or multiple newline-delimited
  events.
- `max_line_bytes` defaults to 262,144 bytes. Oversized lines, invalid UTF-8, and
  incomplete TCP lines are discarded. UDP payloads also have the protocol's
  datagram size limit.

Use plaintext TCP or UDP with a text layout. For Log4j2's `JsonLayout`, set
`compact="true"`, `eventEol="true"`, `complete="false"`, and `charset="UTF-8"`.
Keep the example's loopback bind when both processes run on the same host.
[Log4j2 Layouts](https://logging.apache.org/log4j/2.x/manual/layouts.html)
