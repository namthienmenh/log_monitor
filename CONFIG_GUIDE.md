# `logmon` Configuration Guide (AI & Operator Reference)

This document is the authoritative TOML configuration reference for `logmon` (`log_monitor`).
You can also print this guide or starter samples directly from the binary on any host:

```bash
logmon config-guide                  # Print this full guide
logmon config-guide --sample http    # Print HTTP healthcheck sample TOML
logmon config-guide --sample example # Print multi-source sample TOML
logmon config-guide --sample socket  # Print Log4j2 socket sample TOML
logmon validate -c /path/to/app.toml # Always validate after editing
```

---

## Mandatory Workflow for AI Agents

1. **Always validate** any generated or modified TOML file with `logmon validate -c <file>` before finishing.
2. **Never invent field names**: use only the exact keys documented below.
3. **Never hardcode secrets** when avoidable: prefer `bot_token_env` / `bot_token_file` (Telegram) and `url_env` / `url_file` (Webhook).
4. **In `watch` mode**, at least one `[[sources]]` entry and one `[destinations.<name>]` entry are required.
5. **For hot-reload**: `logmon watch` polls the TOML file ~every 1s and reloads `[[rules]]` live. Changes to `[general]`, `[[sources]]`, or `[destinations.*]` require restarting `logmon`.

---

## Top-Level Structure

```toml
[general]            # Optional (all fields have defaults)
[[sources]]          # Required in `watch` mode (repeatable)
[destinations.NAME]  # Required: at least one destination
[[rules]]            # Repeatable; evaluated in TOML order
```

---

## 1. `[general]`

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `ingest_queue_size` | integer (`> 0`) | `65536` | Bounded MPMC ingest queue size. Full queue drops lines non-blockingly. |
| `matcher_workers` | integer (`> 0`) | `1` | `1` preserves ingest order; `> 1` increases throughput but may reorder lines. |
| `strip_ansi` | bool | `true` | Strip ANSI color codes before matching (`{clean}`). `{raw}` stays untouched. |
| `shutdown_timeout_secs` | integer | `10` | Graceful drain timeout on shutdown. |
| `watchdog_tick_ms` | integer | `500` | Silence watchdog evaluation interval in milliseconds. |
| `drop_report_interval_secs` | integer | `30` | Interval for reporting dropped queue events. |
| `drop_alert_destinations` | array of strings | `[]` | Destination names notified when events are dropped. Must exist in `[destinations.*]`. |
| `source_alert_interval_secs` | integer (`> 0`) | `15` | Periodic interval (seconds) for `source_unavailable` alerts when a source endpoint/file/container/client is unavailable (overridden by `source_alert_interval_ms`). |
| `source_alert_interval_ms` | integer (`> 0`) | omitted | Sub-second override in milliseconds for `source_alert_interval_secs`. |
| `source_alert_destinations` | array of strings | `[]` | System alert destination names notified periodically (`alert_kind = "source_unavailable"`) when a source is unavailable. Must exist in `[destinations.*]`. |

---

## 2. `[[sources]]` (used by `logmon watch`)

Every source requires a unique `name` (no duplicates across all `[[sources]]`) and `type`.

### 2.1 `type = "http"` — HTTP(S) Healthcheck Poller

Periodically sends an HTTP request and emits a normalized JSON event on `streams = ["http"]`.

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `name` | string (required, non-empty) | — | Source identifier matched by `rules[].sources`. |
| `url` | string (required) | — | Must start with `http://` or `https://`. |
| `method` | string | `"GET"` | Case-insensitive: `GET`, `HEAD`, or `POST`. |
| `headers` | inline table `{ K = "V" }` | `{}` | Optional HTTP headers. Header names must be non-empty. |
| `body` | string | omitted | Optional request body (typically for `POST`). |
| `interval_secs` | integer (`> 0`) | `10` | Polling interval in seconds (overridden by `interval_ms` if set). |
| `interval_ms` | integer (`> 0`) | omitted | Polling interval in milliseconds (takes precedence over `interval_secs`). |
| `timeout_secs` | integer (`> 0`) | `5` | Per-request timeout in seconds (overridden by `timeout_ms` if set). |
| `timeout_ms` | integer (`> 0`) | omitted | Per-request timeout in milliseconds (takes precedence over `timeout_secs`). |
| `expected_status` | array of u16 (`100..=599`) | `[]` | Empty = accept any `2xx` (`200..=299`). Non-empty = exact allowlist (e.g. `[200, 204]`). |
| `expected_body` | string | omitted | If set, response body must contain this substring for `healthy = true`. |
| `expected_body_case_insensitive` | bool | `false` | Case-insensitive substring check for `expected_body`. |
| `max_body_bytes` | integer (`> 0`) | `4096` | Max bytes read from response body. |
| `emit_mode` | string | `"always"` | `"always"` (emit every poll; **required for `silence_max_missed_lines`**), `"unhealthy"` (emit only when `healthy = false`), `"on_change"` (emit on `healthy <-> unhealthy` transition, plus initial unhealthy). |

**Emitted JSON fields** (usable in `rules[].fields` and destination `template`):
- `url`: probed URL string
- `method`: `"GET"`, `"HEAD"`, or `"POST"`
- `healthy`: `"true"` or `"false"`
- `status`: HTTP status code (`"200"`, `"503"`, or `"0"` on transport/timeout/connection error)
- `latency_ms`: elapsed milliseconds
- `error`: empty string when healthy; error description when unhealthy
- `body`: response body (up to `max_body_bytes`)

### 2.2 `type = "file"` — File Tailer (`inotify`)

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `name` | string (required) | — | Source name. |
| `path` | string (required) | — | File path to follow (handles rotation/recreation; waits silently without error if file or parent directory does not exist yet). |
| `from_beginning` | bool | `false` | `false` = seek to EOF on startup; `true` = read from byte 0. |

Emits on `streams = ["file"]`.

### 2.3 `type = "journald"` — `systemd` Journal Unit

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `name` | string (required) | — | Source name. |
| `unit` | string (required) | — | systemd unit name (e.g. `"payment.service"`). |
| `cursor_file` | string | omitted | Optional file to persist journald cursor across restarts. |

Emits on `streams = ["journald"]`.

### 2.4 `type = "exec"` — Managed Child Process

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `name` | string (required) | — | Source name. |
| `command` | string (required) | — | Executable path or name. |
| `args` | array of strings | `[]` | Command arguments. |
| `cwd` | string | omitted | Working directory. |
| `use_pty` | bool | `false` | Allocate PTY to avoid stdout block-buffering (emits on `combined`). |
| `passthrough` | bool | `true` | Echo child output to parent terminal. |
| `restart_on_exit` | bool | `false` | Restart process automatically when it exits. |
| `restart_delay_ms` | integer | `2000` | Delay before restart (min 100ms). |

Emits on `streams = ["stdout"]`, `["stderr"]`, or `["combined"]` (when `use_pty = true`).

### 2.5 `type = "socket"` — TCP / UDP Line Listener

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `name` | string (required) | — | Source name. |
| `listen` | socket addr string (required) | — | e.g. `"127.0.0.1:4560"`. |
| `protocol` | string | `"tcp"` | `"tcp"` or `"udp"`. |
| `max_connections` | integer (`> 0`) | `64` | Max concurrent TCP connections. |
| `max_line_bytes` | integer (`> 0`) | `262144` | Max bytes per line/event. |

Emits on `streams = ["socket"]`.

### 2.6 `type = "docker"` — Docker Container Log Follower

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `name` | string (required) | — | Source name. |
| `containers` | array of strings | `[]` | Empty = follow all running containers. Accepts exact names or ID prefixes. Entries must be non-empty. |
| `label` | string | omitted | Optional Docker label filter (`"key"` or `"key=value"`, non-empty). |
| `from_beginning` | bool | `false` | `false` = start at source startup time. |
| `discovery_interval_ms` | integer (`> 0`) | `2000` | Container discovery polling interval. |

Emits on `streams = ["stdout"]` / `["stderr"]` and populates `{docker_container}` and `{docker_container_id}`.

---

## 3. `[destinations.<name>]`

Every destination has `type` (`"file"`, `"telegram"`, or `"webhook"`), `queue_size` (`> 0`), and optional `template`.

### 3.1 `type = "file"` — Rotating File + Zip Archiver

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `path` | string (required) | — | Active log file path. |
| `archive_dir` | string | `<parent>/archive` | Directory for `.zip` archives. |
| `archive_prefix` | string | file stem of `path` | Prefix for archive filenames. |
| `max_file_size_mb` | integer | `50` | Rotate when active file reaches this size (MB). |
| `max_file_size_bytes` | integer | omitted | Overrides `max_file_size_mb` (min `1024`). |
| `retention_days` | integer | `90` | Days to retain zip archives. |
| `queue_size` | integer (`> 0`) | `32768` | Per-destination bounded queue size. |
| `flush_interval_ms` | integer | `250` | Flush interval in milliseconds. |
| `template` | string | omitted | Default writes raw line. |
| `use_utc` | bool | `false` | Use UTC instead of local time for daily rotation. |

### 3.2 `type = "telegram"`

Requires at least one of `bot_token_env`, `bot_token_file`, or `bot_token`, plus non-empty `chat_id`.

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `bot_token_env` | string | omitted | Preferred: env var holding the Telegram bot token. |
| `bot_token_file` | string | omitted | File containing the Telegram bot token. |
| `bot_token` | string | omitted | Inline token (avoid in committed configs). |
| `chat_id` | string (required, non-empty) | — | Target chat or group ID (e.g. `"-1001234567890"`). |
| `api_base_url` | string | `"https://api.telegram.org"` | Override for proxies or local mocks. |
| `parse_mode` | string | `"HTML"` | Dynamic template values are HTML-escaped automatically when `"HTML"`. |
| `template` | string | omitted | Message template. |
| `queue_size` | integer (`> 0`) | `4096` | Per-destination queue size. |
| `timeout_secs` | integer | `10` | HTTP request timeout. |
| `max_retries` | integer | `3` | Retry count on 429/5xx/transport errors. |
| `spam_guard` | sub-table | defaults below | Deduplication & burst suppression. |
| `rate_limit` | sub-table | defaults below | Shared Telegram Bot API rate limiter (keyed by `bot_token` and `(bot_token, chat_id)`). |

### 3.3 `type = "webhook"`

Requires at least one of `url_env`, `url_file`, or `url`.

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `url_env` | string | omitted | Preferred: env var holding the webhook URL. |
| `url_file` | string | omitted | File containing the webhook URL. |
| `url` | string | omitted | Inline URL. |
| `provider` | string | `"generic"` | `"generic"`, `"slack"`, or `"discord"`. |
| `headers` | inline table | `{}` | Extra HTTP headers. |
| `template` | string | omitted | Rendered message text. |
| `queue_size` | integer (`> 0`) | `4096` | Per-destination queue size. |
| `timeout_secs` | integer | `10` | HTTP request timeout. |
| `max_retries` | integer | `3` | Retry count. |
| `spam_guard` | sub-table | defaults below | Deduplication & burst suppression. |

### 3.4 `spam_guard` Sub-Table (Telegram & Webhook)

Synthetic watchdog alerts (`silence_timeout`, `silence_recovered`) automatically bypass spam suppression.

| Key | Type | Default |
| --- | --- | --- |
| `cooldown_secs` | integer | `5` |
| `burst_window_secs` | integer | `30` |
| `burst_threshold` | integer | `5` |
| `max_dedupe_keys` | integer | `2048` |

### 3.5 `rate_limit` Sub-Table (Telegram Only)

Enforces Telegram Bot API rate limits across all Telegram destinations in the pipeline sharing the same `bot_token` or `(bot_token, chat_id)`, and coordinates HTTP `429` `retry_after` pauses across all destinations sharing that `bot_token`. When rate-limited, messages targeting the same `(bot_token, chat_id)` are buffered, grouped by rule, and coalesced into a single Telegram message (up to 3900 chars) once the next slot opens instead of dropping or blocking the pipeline.

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `enabled` | bool | `true` | Set to `false` to disable client-side pacing (e.g. local mock server). |
| `global_per_sec` | integer (`> 0`) | `30` | Max messages per second per `bot_token` across all chats. |
| `per_chat_per_sec` | integer (`> 0`) | `1` | Max messages per second per `(bot_token, chat_id)`. |
| `per_group_per_min` | integer (`> 0`) | `20` | Max messages per minute per `(bot_token, chat_id)` for groups, supergroups, and channels (`chat_id` starting with `-` or `@`). |
| `max_pending_messages` | integer (`> 0`) | `1000` | Max buffered messages per `(bot_token, chat_id)` while rate-limited; overflow is summarized as `(... and N more events)`. |

---

## 4. `[[rules]]`

Rules run in TOML order. Each rule must have a unique non-empty `name` and set at least one of:
- `match_all = true`
- `pattern = "..."`
- `fields = { ... }`

| Key | Type | Default | Notes |
| --- | --- | --- | --- |
| `name` | string (required, unique) | — | Rule identifier (`{rule}`). |
| `sources` | array of strings | `[]` | Empty = match all sources. |
| `streams` | array of strings | `[]` | Empty = match all streams. Valid values: `stdout`, `stderr`, `combined`, `journald`, `file`, `socket`, `http`, `all`. |
| `match_all` | bool | `false` | Match every line passing `sources`/`streams`. |
| `pattern` | string | omitted | Line matcher. |
| `match_mode` | string | `"auto"` | `"auto"` (detects regex metacharacters), `"literal"` (SIMD Aho-Corasick), `"regex"`. |
| `case_insensitive` | bool | `false` | Applies to `pattern`. |
| `fields` | table | `{}` | JSON field matchers (dot-notation supported, e.g. `"user.role"`). Each value is either `"pattern"` or `{ pattern = "...", mode = "auto|literal|regex", case_insensitive = false }`. |
| `destinations` | array of strings | `[]` | Destinations for matching log events. All names must exist in `[destinations.*]`. |
| `stop_on_match` | bool | `false` | Stop evaluating later rules for this event if this rule matches. |
| `silence_timeout_secs` | integer (`> 0`) | omitted | Alert if no match occurs within this many seconds. |
| `silence_max_missed_lines` | integer (`> 0`) | omitted | Alert after this many consecutive non-matching lines that pass `sources`/`streams`. |
| `silence_active_hours` | string | omitted | Local-time window `"HH:MM-HH:MM"` (start inclusive, end exclusive; supports overnight e.g. `"22:00-06:00"`). |
| `silence_repeat_secs` | integer | omitted | Repeat silence alert at this interval while still silent. |
| `silence_notify_recovered` | bool | `true` | Send `silence_recovered` alert on the next match after an alert. |
| `silence_destinations` | array of strings | `[]` | Destinations for silence alerts (falls back to `destinations` if empty). At least one of `silence_destinations` or `destinations` must be non-empty when any silence threshold is set. |

---

## 5. Template Placeholders

Templates support `{field}`, `{field|fallback}`, and literal braces `{{` / `}}`.

**Built-in placeholders:**
- `{raw}`: original log line
- `{clean}`: ANSI-stripped line
- `{source}`: source name
- `{stream}`: stream name (`stdout`, `stderr`, `combined`, `journald`, `file`, `socket`, `http`, `system`)
- `{timestamp}`: local RFC3339 timestamp
- `{rule}`: matched rule name
- `{alert_kind}`: `log`, `silence_timeout`, `silence_recovered`, `queue_dropped`, or `source_unavailable`
- `{docker_container}`, `{docker_container_id}`: Docker container metadata (empty for non-Docker sources)

Any other `{name}` extracts that JSON key (supports dot paths like `{service.name}`). If a line is not JSON (such as a synthetic watchdog alert), templates referencing JSON fields fall back cleanly to `[{rule}] {clean}`.

---

## 6. Common Recipes

### Recipe A: HTTP Healthcheck via Silence Watchdog (Dead OR Missing `"UP"`)

Both "app is dead / unreachable" and "app returns 200 but body does not contain `UP`" produce `healthy = false`, triggering the same silence watchdog flow and automatic recovery alert:

```toml
[[sources]]
type = "http"
name = "api_health"
url = "http://127.0.0.1:8080/health"
interval_secs = 10
timeout_secs = 5
expected_status = [200]
expected_body = "UP"
expected_body_case_insensitive = true
emit_mode = "always"

[[rules]]
name = "api_health_watchdog"
sources = ["api_health"]
streams = ["http"]
fields = { healthy = "true" }
silence_timeout_secs = 30
silence_max_missed_lines = 3
silence_repeat_secs = 300
silence_notify_recovered = true
silence_destinations = ["telegram_ops"]

[[rules]]
name = "api_health_failures"
sources = ["api_health"]
streams = ["http"]
fields = { healthy = "false" }
destinations = ["http_failures"]
```

### Recipe B: Validation Checklist (Common Mistakes to Avoid)

- `silence_timeout_secs = 0` or `silence_max_missed_lines = 0` → **invalid** (must be `> 0`).
- Silence rule with both `destinations = []` and `silence_destinations = []` → **invalid**.
- Rule without `match_all = true`, `pattern`, or `fields` → **invalid**.
- Duplicate `sources[].name` or `rules[].name` → **invalid**.
- `http` source `url` missing `http://` or `https://` → **invalid**.
- `http` source with `silence_max_missed_lines` but `emit_mode = "unhealthy"` or `"on_change"` → will **not** count healthy/unhealthy polls properly; keep `emit_mode = "always"`.
