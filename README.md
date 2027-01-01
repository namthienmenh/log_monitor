# logmon (`log_monitor`)

High-speed, non-blocking Rust log monitor for applications running outside Docker (`systemd`, `pm2`, `tmux`, or standalone CLI processes).

## Architecture

```text
Reader(s): exec (pipe/PTY) | stdin | file (inotify) | journald | socket (TCP/UDP)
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

# Daemon mode watching multiple systemd / pm2 file / exec sources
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
