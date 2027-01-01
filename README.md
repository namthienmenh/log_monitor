# logmon (`log_monitor`)

High-speed, non-blocking Rust log monitor for Docker containers and applications running through `systemd`, `pm2`, `tmux`, or standalone CLI processes.

## Architecture

```text
Reader(s): exec (pipe/PTY) | stdin | file (inotify) | journald | socket (TCP/UDP) | Docker | HTTP healthcheck
    │  try_send (non-blocking, drops + counts if full so the app never blocks)
    ▼
Ingest Queue (bounded MPMC channel)
    │
    ▼
Matcher worker(s)
  • Auto-detects literal (SIMD Aho-Corasick) vs regex (RegexSet)
  • Lazy selective JSON field extraction (skips unused keys)
  • Per-rule watchdogs for missing log matches
  • Zero-copy Arc<LogEvent> fan-out to multiple destinations
    │
    ├──► FileDestination Thread (+ background atomic .zip Archiver & 90-day cleanup)
    ├──► TelegramDestination Thread (HTML-safe pre-compiled template + anti-spam + retry/429)
    └──► WebhookDestination Thread (generic / slack / discord + anti-spam + retry)
```

## Quick Start

```bash
# Build optimized GNU release binary for Ubuntu (x86_64-unknown-linux-gnu via .cargo/config.toml)
cargo build --release

# Validate config
./target/x86_64-unknown-linux-gnu/release/logmon validate -c examples/config.example.toml

# Print full TOML schema & AI config reference (or starter samples) directly from the binary
./target/x86_64-unknown-linux-gnu/release/logmon config-guide
./target/x86_64-unknown-linux-gnu/release/logmon config-guide --sample http

# Wrap a command (works with tmux, pm2, systemd)
./target/x86_64-unknown-linux-gnu/release/logmon run -c app.toml --source my-app -- python3 -u worker.py

# Wrap a command with a pseudo-terminal (avoids stdout block-buffering)
./target/x86_64-unknown-linux-gnu/release/logmon run -c app.toml --source my-app --pty -- ./my-binary

# Pipe mode
./my-app 2>&1 | ./target/x86_64-unknown-linux-gnu/release/logmon pipe -c app.toml --source my-app --passthrough

# Daemon mode watching the configured sources
./target/x86_64-unknown-linux-gnu/release/logmon watch -c examples/config.example.toml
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

## Missing heartbeat alerts

Add a rule for the log line you expect from your application. This example
sends alerts to the configured `telegram_ops` destination.

```toml
[[rules]]
name = "payment_heartbeat"
sources = ["payment_systemd"]
pattern = "HEARTBEAT_OK"
silence_timeout_secs = 60
silence_max_missed_lines = 100
silence_destinations = ["telegram_ops"]
```

Set either threshold or both. The timer starts with the monitor and resets on
each match. The line threshold counts consecutive nonmatching lines that reach
the rule and pass its `sources` and `streams` filters. Both thresholds are tracked
per rule in matcher processing order. The first threshold reached sends a
`silence_timeout` alert. The next match resets both thresholds and sends a
`silence_recovered` alert unless `silence_notify_recovered = false`.

Set `silence_repeat_secs` to repeat an alert while the rule is still missing
matches. If you omit `silence_destinations`, alerts go to the rule's
`destinations`. In `run` and `pipe` modes, monitoring ends when the input closes.
Use a persistent source in `watch` mode to detect silence after an app exits.

To monitor only during certain hours, add `silence_active_hours = "08:00-22:00"`
to that rule. The window uses the monitor's local time, includes the start
time, and excludes the end time. Overnight windows such as `"22:00-06:00"`
are supported. Each window starts a fresh timeout and line count. Omit the
setting or use equal start and end times for 24-hour monitoring.

## Reload rules in watch mode

`logmon watch` checks its TOML file about once a second. Save changes to
`[[rules]]` to add, remove, reorder, or edit rules while sources keep running.
Invalid edits leave the last valid rules active. Unchanged rules retain any
watchdog timer and missed-line count. Changes to `[[sources]]`,
`[destinations.*]`, or `[general]` take effect on restart.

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

## HTTP healthcheck source

See [CONFIG_GUIDE.md](CONFIG_GUIDE.md) for the full TOML schema (also embedded in `logmon config-guide`) and [examples/config.http.toml](examples/config.http.toml) for a ready-to-use HTTP healthcheck starter.

Add an `http` source in `watch` mode to poll an application endpoint and alert
through the same silence watchdog flow when the app is down or unhealthy (for
example, alive with HTTP 200 but not returning `"UP"`).

```toml
[[sources]]
type = "http"
name = "api_health"
url = "http://127.0.0.1:8080/health"
method = "GET"
interval_secs = 10
timeout_secs = 5
expected_status = [200]
expected_body = "UP"
expected_body_case_insensitive = false
max_body_bytes = 4096
emit_mode = "always"

[[rules]]
name = "api_health_watchdog"
sources = ["api_health"]
streams = ["http"]
fields = { healthy = "true" }
silence_timeout_secs = 30
silence_max_missed_lines = 3
silence_active_hours = "08:00-22:00"
silence_repeat_secs = 300
silence_notify_recovered = true
silence_destinations = ["telegram_ops"]

[[rules]]
name = "api_health_failures"
sources = ["api_health"]
streams = ["http"]
fields = { healthy = "false" }
destinations = ["error_file"]
```

Each emitted event is a JSON line on `streams = ["http"]` with fields `url`,
`method`, `healthy`, `status` (`0` on connection/timeout error), `latency_ms`,
`error`, and `body`.

- `expected_status`: defaults to any `2xx` (`200..=299`) when omitted.
- `expected_body`: optional substring required in the response body (case-insensitive when `expected_body_case_insensitive = true`).
- `emit_mode`: `"always"` (default, works with both `silence_timeout_secs` and `silence_max_missed_lines`), `"unhealthy"`, or `"on_change"`.
- `interval_ms` / `timeout_ms` can be used instead of `interval_secs` / `timeout_secs` for sub-second polling or timeouts.
