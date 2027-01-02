use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use tempfile::tempdir;

use log_monitor::config::MonitorConfig;
use log_monitor::event::StreamKind;
use log_monitor::pipeline::Pipeline;
use log_monitor::reader::exec_reader::{run_exec_reader, ExecOptions};
use log_monitor::reader::file_reader::run_file_reader;
use log_monitor::reader::http_reader::run_http_reader;

/// Minimal local HTTP mock server capturing POST request bodies on a background thread.
fn start_mock_http_server(
    expected_requests: usize,
) -> (String, Arc<Mutex<Vec<String>>>, thread::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();

    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);

    let handle = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if cap_clone.lock().unwrap().len() >= expected_requests {
                break;
            }
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut buf = vec![0u8; 16 * 1024];
                    let mut total = 0;
                    // Read headers + body
                    loop {
                        match stream.read(&mut buf[total..]) {
                            Ok(0) => break,
                            Ok(n) => {
                                total += n;
                                let text = String::from_utf8_lossy(&buf[..total]);
                                if let Some(header_end) = text.find("\r\n\r\n") {
                                    let headers = &text[..header_end];
                                    let content_len = headers
                                        .lines()
                                        .find_map(|l| {
                                            let lower = l.to_ascii_lowercase();
                                            lower
                                                .strip_prefix("content-length:")
                                                .and_then(|v| v.trim().parse::<usize>().ok())
                                        })
                                        .unwrap_or(0);
                                    let body_start = header_end + 4;
                                    if total >= body_start + content_len {
                                        let body = String::from_utf8_lossy(
                                            &buf[body_start..body_start + content_len],
                                        )
                                        .into_owned();
                                        cap_clone.lock().unwrap().push(body);
                                        break;
                                    }
                                }
                                if total == buf.len() {
                                    break;
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    let resp = "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 11\r\nConnection: close\r\n\r\n{\"ok\":true}";
                    let _ = stream.write_all(resp.as_bytes());
                    let _ = stream.flush();
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    (format!("http://{addr}"), captured, handle)
}

#[test]
fn end_to_end_fan_out_json_template_file_telegram_and_webhook() {
    let dir = tempdir().unwrap();
    let all_log = dir.path().join("all.log");
    let err_log = dir.path().join("err.log");

    let (tg_url, tg_bodies, tg_srv) = start_mock_http_server(1);
    let (wh_url, wh_bodies, wh_srv) = start_mock_http_server(1);

    let toml = format!(
        r#"
[general]
matcher_workers = 2

[destinations.all_file]
type = "file"
path = "{all}"
flush_interval_ms = 50

[destinations.err_file]
type = "file"
path = "{err}"
flush_interval_ms = 50

[destinations.tg]
type = "telegram"
bot_token = "test_secret_token"
chat_id = "-1001"
api_base_url = "{tg_url}"
parse_mode = "HTML"
template = "<b>[{{level}}]</b> {{component}}: {{message}}"
timeout_secs = 2
max_retries = 0
[destinations.tg.spam_guard]
cooldown_secs = 0

[destinations.wh]
type = "webhook"
url = "{wh_url}/hook"
provider = "slack"
template = "[{{source}}/{{level}}] {{message}}"
timeout_secs = 2
max_retries = 0
[destinations.wh.spam_guard]
cooldown_secs = 0

[[rules]]
name = "all"
match_all = true
destinations = ["all_file"]

[[rules]]
name = "payment_err"
fields = {{ level = "ERROR|CRITICAL", component = "payment" }}
pattern = "timeout"
destinations = ["err_file", "tg", "wh"]
"#,
        all = all_log.display(),
        err = err_log.display(),
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let ingest = pipeline.ingest_sender();
    let src = Arc::<str>::from("pay-api");

    ingest.push_line(
        &src,
        StreamKind::Stdout,
        r#"{"level":"INFO","component":"payment","message":"order ok"}"#.to_string(),
    );
    ingest.push_line(
        &src,
        StreamKind::Stdout,
        r#"{"level":"ERROR","component":"payment","message":"bank <timeout> & retry"}"#.to_string(),
    );

    pipeline.shutdown();
    assert!(!ingest.push_line(
        &src,
        StreamKind::Stdout,
        "after shutdown".to_string()
    ));
    let _ = tg_srv.join();
    let _ = wh_srv.join();

    let all_content = fs::read_to_string(&all_log).unwrap();
    let err_content = fs::read_to_string(&err_log).unwrap();
    assert_eq!(all_content.lines().count(), 2);
    assert_eq!(err_content.lines().count(), 1);
    assert!(err_content.contains("bank <timeout> & retry"));

    let tg_reqs = tg_bodies.lock().unwrap();
    assert_eq!(tg_reqs.len(), 1);
    let tg_json: serde_json::Value = serde_json::from_str(&tg_reqs[0]).unwrap();
    assert_eq!(tg_json["chat_id"], "-1001");
    assert_eq!(
        tg_json["text"],
        "<b>[ERROR]</b> payment: bank &lt;timeout&gt; &amp; retry"
    );

    let wh_reqs = wh_bodies.lock().unwrap();
    assert_eq!(wh_reqs.len(), 1);
    let wh_json: serde_json::Value = serde_json::from_str(&wh_reqs[0]).unwrap();
    assert_eq!(wh_json["text"], "[pay-api/ERROR] bank <timeout> & retry");
}

#[test]
fn end_to_end_watchdog_silence_and_recovery_via_webhook() {
    let (wh_url, wh_bodies, wh_srv) = start_mock_http_server(2);

    let toml = format!(
        r#"
[general]
watchdog_tick_ms = 100
matcher_workers = 2

[destinations.wh]
type = "webhook"
url = "{wh_url}/watchdog"
provider = "generic"
timeout_secs = 2
max_retries = 0
[destinations.wh.spam_guard]
cooldown_secs = 0

[[rules]]
name = "hb"
pattern = "HEARTBEAT_OK"
destinations = []
silence_timeout_secs = 1
silence_notify_recovered = true
silence_destinations = ["wh"]
"#
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let ingest = pipeline.ingest_sender();
    let src = Arc::<str>::from("worker");

    // Wait for silence timeout (> 1s)
    thread::sleep(Duration::from_millis(1250));

    // Send matching heartbeat to trigger recovery alert
    ingest.push_line(&src, StreamKind::Stdout, "HEARTBEAT_OK seq=1".to_string());
    thread::sleep(Duration::from_millis(300));

    pipeline.shutdown();
    let _ = wh_srv.join();

    let reqs = wh_bodies.lock().unwrap();
    assert!(reqs.len() >= 2, "expected silence + recovery alerts, got {}", reqs.len());
    assert!(reqs[0].contains("silence_timeout"));
    assert!(reqs[1].contains("silence_recovered"));
}

#[test]
fn end_to_end_watchdog_counts_consecutive_misses_for_eligible_logs() {
    let dir = tempdir().unwrap();
    let alerts = dir.path().join("alerts.log");
    let toml = format!(
        r#"
[destinations.alerts]
type = "file"
path = "{}"

[[rules]]
name = "heartbeat"
sources = ["worker"]
streams = ["stdout"]
pattern = "HEARTBEAT"
fields = {{ status = "ready" }}
silence_max_missed_lines = 2
silence_destinations = ["alerts"]
"#,
        alerts.display()
    );
    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let ingest = pipeline.ingest_sender();
    let worker = Arc::<str>::from("worker");
    let other = Arc::<str>::from("other");
    let heartbeat = r#"{"message":"HEARTBEAT","status":"ready"}"#;

    for (source, stream, line) in [
        (&worker, StreamKind::Stdout, "starting"),
        (&other, StreamKind::Stdout, "unrelated source"),
        (&worker, StreamKind::Stderr, "unrelated stream"),
        (&worker, StreamKind::Stdout, heartbeat),
        (&worker, StreamKind::Stdout, "still working"),
        (
            &worker,
            StreamKind::Stdout,
            r#"{"message":"HEARTBEAT","status":"pending"}"#,
        ),
        (&worker, StreamKind::Stdout, "no duplicate alert"),
        (&worker, StreamKind::Stdout, heartbeat),
        (&worker, StreamKind::Stdout, "working"),
        (&worker, StreamKind::Stdout, "HEARTBEAT without JSON fields"),
    ] {
        ingest.push_line(source, stream, line.to_string());
    }
    pipeline.shutdown();

    let output = fs::read_to_string(alerts).unwrap();
    let lines: Vec<_> = output.lines().collect();
    assert_eq!(lines.len(), 3, "{output}");
    assert!(lines[0].contains("has not matched 2 consecutive log lines"));
    assert!(lines[1].contains("Watchdog recovered"));
    assert!(lines[2].contains("has not matched 2 consecutive log lines"));
}

#[test]
fn end_to_end_exec_reader_captures_stdout_stderr_and_exit_code() {
    let dir = tempdir().unwrap();
    let out_log = dir.path().join("out.log");
    let err_log = dir.path().join("err.log");

    let toml = format!(
        r#"
[destinations.out_file]
type = "file"
path = "{out}"
flush_interval_ms = 50

[destinations.err_file]
type = "file"
path = "{err}"
flush_interval_ms = 50

[[rules]]
name = "stdout_only"
streams = ["stdout"]
match_all = true
destinations = ["out_file"]

[[rules]]
name = "stderr_only"
streams = ["stderr"]
match_all = true
destinations = ["err_file"]
"#,
        out = out_log.display(),
        err = err_log.display(),
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();

    let opts = ExecOptions {
        source_name: "demo".to_string(),
        command: "/bin/sh".to_string(),
        args: vec![
            "-c".to_string(),
            "echo hello-stdout; echo oops-stderr >&2; exit 42".to_string(),
        ],
        cwd: None,
        use_pty: false,
        passthrough: false,
    };

    let code = run_exec_reader(&opts, pipeline.ingest_sender(), Arc::new(AtomicBool::new(false)))
        .unwrap();
    pipeline.shutdown();

    assert_eq!(code, 42);
    assert_eq!(fs::read_to_string(&out_log).unwrap().trim(), "hello-stdout");
    assert_eq!(fs::read_to_string(&err_log).unwrap().trim(), "oops-stderr");
}

#[test]
fn end_to_end_file_reader_handles_append_and_rotation() {
    let dir = tempdir().unwrap();
    let watched = dir.path().join("pm2-out.log");
    let captured = dir.path().join("captured.log");
    fs::write(&watched, "initial-line\n").unwrap();

    let toml = format!(
        r#"
[destinations.cap]
type = "file"
path = "{cap}"
flush_interval_ms = 50

[[rules]]
name = "all"
match_all = true
destinations = ["cap"]
"#,
        cap = captured.display()
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop);
    let watched_clone = watched.clone();
    let ingest = pipeline.ingest_sender();

    let reader_thread = thread::spawn(move || {
        run_file_reader("pm2".to_string(), watched_clone, true, ingest, stop_clone).unwrap();
    });

    thread::sleep(Duration::from_millis(200));

    // Append a line
    {
        let mut f = OpenOptions::new().append(true).open(&watched).unwrap();
        writeln!(f, "second-line").unwrap();
    }
    thread::sleep(Duration::from_millis(200));

    // Simulate external rotation (rename old file + create new inode)
    fs::rename(&watched, dir.path().join("pm2-out.log.1")).unwrap();
    fs::write(&watched, "after-rotate-line\n").unwrap();
    thread::sleep(Duration::from_millis(350));

    stop.store(true, Ordering::Relaxed);
    reader_thread.join().unwrap();
    pipeline.shutdown();

    let content = fs::read_to_string(&captured).unwrap();
    assert!(content.contains("initial-line"));
    assert!(content.contains("second-line"));
    assert!(content.contains("after-rotate-line"));
}

#[test]
fn watch_routes_concurrent_sources_through_parallel_matchers() {
    let dir = tempdir().unwrap();
    let config = dir.path().join("logmon.toml");
    let all = dir.path().join("all.log");
    let selected = dir.path().join("selected.log");

    fs::write(
        &config,
        format!(
            r#"
[general]
matcher_workers = 4

[[sources]]
type = "exec"
name = "api"
command = "/bin/sh"
args = ["-c", 'i=1; while [ "$i" -le 256 ]; do echo "ERROR $i"; i=$((i + 1)); done']
passthrough = false

[[sources]]
type = "exec"
name = "worker"
command = "/bin/sh"
args = ["-c", 'i=1; while [ "$i" -le 256 ]; do echo "ERROR $i"; i=$((i + 1)); done']
passthrough = false

[destinations.all]
type = "file"
path = "{all}"
template = "{{source}}/{{rule}} {{raw}}"

[destinations.selected]
type = "file"
path = "{selected}"
template = "{{source}}/{{rule}} {{raw}}"

[[rules]]
name = "api_errors"
sources = ["api"]
pattern = "ERROR"
destinations = ["selected", "all"]

[[rules]]
name = "archive"
match_all = true
destinations = ["all"]
stop_on_match = true

[[rules]]
name = "skipped"
pattern = "ERROR"
destinations = ["selected"]
"#,
            all = all.display(),
            selected = selected.display()
        ),
    )
    .unwrap();

    let output = Command::new(env!("CARGO_BIN_EXE_logmon"))
        .args(["watch", "-c"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );

    let expected_api: Vec<_> = (1..=256)
        .map(|i| format!("api/api_errors ERROR {i}"))
        .collect();
    let mut expected_all = expected_api.clone();
    expected_all.extend((1..=256).map(|i| format!("worker/archive ERROR {i}")));

    for (path, mut expected) in [(all, expected_all), (selected, expected_api)] {
        let written = fs::read_to_string(path).unwrap();
        let mut lines: Vec<_> = written.lines().collect();
        lines.sort_unstable();
        expected.sort_unstable();
        assert_eq!(lines, expected);
    }
}

#[test]
fn watch_reloads_rules_on_an_open_connection_and_keeps_last_valid_rules() {
    let dir = tempdir().unwrap();
    let config = dir.path().join("logmon.toml");
    let next_config = dir.path().join("logmon.next");
    let log = dir.path().join("out.log");
    let stderr = dir.path().join("stderr");
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);

    let save = |name: &str, condition: &str| {
        fs::write(
            &next_config,
            format!(
                r#"
[[sources]]
type = "socket"
name = "input"
listen = "{address}"

[destinations.out]
type = "file"
path = "{}"
template = "{{label}}/{{rule}}"
flush_interval_ms = 50

[[rules]]
name = "{name}"
{condition}
destinations = ["out"]
"#,
                log.display()
            ),
        )
        .unwrap();
        fs::rename(&next_config, &config).unwrap();
    };
    save("old", r#"pattern = "OLD""#);

    struct RunningWatch(Child);
    impl Drop for RunningWatch {
        fn drop(&mut self) {
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }
    let mut child = RunningWatch(
        Command::new(env!("CARGO_BIN_EXE_logmon"))
            .args(["watch", "-c"])
            .arg(&config)
            .stderr(Stdio::from(fs::File::create(&stderr).unwrap()))
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    let mut client = loop {
        if let Ok(client) = TcpStream::connect(address) {
            break client;
        }
        assert!(
            Instant::now() < deadline && child.0.try_wait().unwrap().is_none(),
            "watch did not listen: {}",
            fs::read_to_string(&stderr).unwrap()
        );
        thread::sleep(Duration::from_millis(25));
    };
    let wait_for = |path: &Path, expected: &str| {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let text = fs::read_to_string(path).unwrap_or_default();
            if text.contains(expected) {
                break;
            }
            assert!(Instant::now() < deadline, "missing {expected:?} in {text:?}");
            thread::sleep(Duration::from_millis(25));
        }
    };

    writeln!(client, "{}", r#"{"label":"OLD"}"#).unwrap();
    wait_for(&log, "OLD/old");

    save("bad", r#"pattern = "[""#);
    wait_for(&stderr, "rule reload rejected");
    writeln!(client, "{}", r#"{"label":"OLD-still-active"}"#).unwrap();
    wait_for(&log, "OLD-still-active/old");

    save(
        "new",
        r#"fields = { a = "ready" }
silence_timeout_secs = 1"#,
    );
    wait_for(&stderr, "reloaded rules from");
    writeln!(client, "{}", r#"{"label":"OLD-after-reload"}"#).unwrap();
    writeln!(client, "{}", r#"{"label":"NEW","a":"ready"}"#).unwrap();
    wait_for(&log, "NEW/new");
    assert!(!fs::read_to_string(&log).unwrap().contains("OLD-after-reload"));
    wait_for(&log, "Watchdog silence alert: rule 'new'");
}

#[test]
fn http_source_triggers_silence_alert_when_unhealthy_or_down_and_recovers() {
    use std::sync::atomic::AtomicU8;

    let dir = tempdir().unwrap();
    let alerts_log = dir.path().join("alerts.log");
    let unhealthy_log = dir.path().join("unhealthy.log");

    // Mode: 0 = 200 UP, 1 = 200 DOWN (alive but unhealthy), 2 = shutdown server (dead)
    let mode = Arc::new(AtomicU8::new(0));
    let mode_srv = Arc::clone(&mode);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();

    let server_handle = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            let current_mode = mode_srv.load(Ordering::Relaxed);
            if current_mode == 2 {
                break;
            }
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(1)));
                    let mut buf = [0u8; 2048];
                    let _ = stream.read(&mut buf);
                    let body = if current_mode == 0 {
                        r#"{"status":"UP"}"#
                    } else {
                        r#"{"status":"DOWN"}"#
                    };
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes());
                    let _ = stream.flush();
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    let toml = format!(
        r#"
[general]
watchdog_tick_ms = 50

[[sources]]
type = "http"
name = "api_health"
url = "http://{addr}/health"
method = "GET"
interval_ms = 50
timeout_ms = 500
expected_status = [200]
expected_body = "UP"
emit_mode = "always"

[destinations.alerts]
type = "file"
path = "{alerts}"
flush_interval_ms = 25

[destinations.unhealthy_log]
type = "file"
path = "{unhealthy}"
flush_interval_ms = 25
template = "status={{status}} error={{error}} body={{body}}"

[[rules]]
name = "api_health_watchdog"
sources = ["api_health"]
streams = ["http"]
fields = {{ healthy = "true" }}
silence_max_missed_lines = 2
silence_notify_recovered = true
silence_destinations = ["alerts"]

[[rules]]
name = "api_health_failures"
sources = ["api_health"]
streams = ["http"]
fields = {{ healthy = "false" }}
destinations = ["unhealthy_log"]
"#,
        alerts = alerts_log.display(),
        unhealthy = unhealthy_log.display(),
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let http_cfg = match cfg.sources[0].clone() {
        log_monitor::config::SourceConfig::Http(c) => c,
        _ => panic!("expected http source"),
    };
    let pipeline = Pipeline::start(&cfg).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_reader = Arc::clone(&stop);
    let ingest = pipeline.ingest_sender();

    let reader_handle = thread::spawn(move || {
        run_http_reader(http_cfg, ingest, stop_reader).unwrap();
    });

    let wait_for = |path: &Path, predicate: &dyn Fn(&str) -> bool, label: &str| {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let text = fs::read_to_string(path).unwrap_or_default();
            if predicate(&text) {
                return text;
            }
            assert!(
                Instant::now() < deadline,
                "timed out waiting for {label}; file content: {text:?}"
            );
            thread::sleep(Duration::from_millis(25));
        }
    };

    // 1. Healthy phase: wait a few polls and verify no silence alert fires.
    thread::sleep(Duration::from_millis(200));
    let initial_alerts = fs::read_to_string(&alerts_log).unwrap_or_default();
    assert!(
        initial_alerts.is_empty(),
        "unexpected alerts while healthy: {initial_alerts:?}"
    );

    // 2. Alive but not returning UP -> silence alert fires + unhealthy details recorded.
    mode.store(1, Ordering::Relaxed);
    wait_for(
        &alerts_log,
        &|t| t.contains("Watchdog silence alert: rule 'api_health_watchdog'"),
        "silence alert when body is DOWN",
    );
    wait_for(
        &unhealthy_log,
        &|t| t.contains("status=200 error=response body did not match expected_body"),
        "unhealthy log detail for missing UP",
    );

    // 3. Back to UP -> watchdog recovered alert fires.
    mode.store(0, Ordering::Relaxed);
    wait_for(
        &alerts_log,
        &|t| t.contains("Watchdog recovered: rule 'api_health_watchdog'"),
        "recovered alert",
    );

    // 4. App dies (listener closed) -> second silence alert fires + status=0 logged.
    mode.store(2, Ordering::Relaxed);
    server_handle.join().unwrap();
    wait_for(
        &alerts_log,
        &|t| t.matches("Watchdog silence alert: rule 'api_health_watchdog'").count() >= 2,
        "second silence alert when app is down",
    );
    wait_for(
        &unhealthy_log,
        &|t| t.contains("status=0 "),
        "unhealthy log detail for dead endpoint",
    );

    stop.store(true, Ordering::Relaxed);
    reader_handle.join().unwrap();
    pipeline.shutdown();
}

#[test]
fn http_source_config_validation_rejects_invalid_settings() {
    let base = r#"
[destinations.out]
type = "file"
path = "/tmp/out.log"

[[rules]]
name = "all"
match_all = true
destinations = ["out"]
"#;

    let bad_url = format!(
        "{base}\n[[sources]]\ntype = \"http\"\nname = \"api\"\nurl = \"ftp://127.0.0.1/health\"\n"
    );
    assert!(MonitorConfig::from_toml_str(&bad_url).is_err());

    let bad_status = format!(
        "{base}\n[[sources]]\ntype = \"http\"\nname = \"api\"\nurl = \"http://127.0.0.1/health\"\nexpected_status = [999]\n"
    );
    assert!(MonitorConfig::from_toml_str(&bad_status).is_err());

    let bad_method = format!(
        "{base}\n[[sources]]\ntype = \"http\"\nname = \"api\"\nurl = \"http://127.0.0.1/health\"\nmethod = \"DELETE\"\n"
    );
    assert!(MonitorConfig::from_toml_str(&bad_method).is_err());
}

#[test]
fn cli_help_and_config_guide_embed_valid_docs_and_samples() {
    let bin = env!("CARGO_BIN_EXE_logmon");

    let help = Command::new(bin).arg("--help").output().unwrap();
    assert!(help.status.success());
    let help_text = String::from_utf8(help.stdout).unwrap();
    assert!(help_text.contains("config-guide"));
    assert!(help_text.contains("logmon validate -c"));

    let guide = Command::new(bin).arg("config-guide").output().unwrap();
    assert!(guide.status.success());
    let guide_text = String::from_utf8(guide.stdout).unwrap();
    assert!(guide_text.contains("Mandatory Workflow for AI Agents"));
    assert!(guide_text.contains("type = \"http\""));
    assert!(guide_text.contains("silence_max_missed_lines"));

    for sample in ["example", "http", "socket"] {
        let out = Command::new(bin)
            .args(["config-guide", "--sample", sample])
            .output()
            .unwrap();
        assert!(out.status.success(), "sample {sample} failed");
        let toml_text = String::from_utf8(out.stdout).unwrap();
        MonitorConfig::from_toml_str(&toml_text)
            .unwrap_or_else(|err| panic!("embedded sample '{sample}' failed validation: {err}"));
    }
}

#[test]
fn file_reader_missing_file_and_parent_dir_triggers_silence_and_recovers() {
    let dir = tempdir().unwrap();
    let missing_dir = dir.path().join("not_created_yet");
    let watched = missing_dir.join("app.log");
    let alerts = dir.path().join("alerts.log");

    let toml = format!(
        r#"
[general]
watchdog_tick_ms = 100

[destinations.alerts]
type = "file"
path = "{alerts}"
flush_interval_ms = 50
template = "{{alert_kind}} {{rule}} {{clean}}"

[[rules]]
name = "file_heartbeat"
sources = ["missing_app"]
streams = ["file"]
pattern = "HEARTBEAT_OK"
silence_timeout_secs = 1
silence_notify_recovered = true
destinations = ["alerts"]
"#,
        alerts = alerts.display()
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let stop = Arc::new(AtomicBool::new(false));
    let stop_clone = Arc::clone(&stop);
    let watched_clone = watched.clone();
    let ingest = pipeline.ingest_sender();

    let reader_thread = thread::spawn(move || {
        run_file_reader(
            "missing_app".to_string(),
            watched_clone,
            false,
            ingest,
            stop_clone,
        )
        .unwrap();
    });

    // Wait long enough for silence_timeout to fire while both parent dir and file are absent.
    thread::sleep(Duration::from_millis(1350));
    assert!(
        !missing_dir.exists(),
        "file reader must not create missing parent directory"
    );

    let during_silence = fs::read_to_string(&alerts).unwrap_or_default();
    assert!(
        during_silence.contains("silence_timeout file_heartbeat"),
        "expected silence_timeout alert while file is missing, got: {during_silence}"
    );

    // Create the parent directory and file later; reader should attach and recover.
    fs::create_dir_all(&missing_dir).unwrap();
    fs::write(&watched, "HEARTBEAT_OK\n").unwrap();
    thread::sleep(Duration::from_millis(600));

    stop.store(true, Ordering::Relaxed);
    reader_thread.join().unwrap();
    pipeline.shutdown();

    let after_recovery = fs::read_to_string(&alerts).unwrap();
    assert!(
        after_recovery.contains("log file_heartbeat HEARTBEAT_OK"),
        "expected log line after file appeared, got: {after_recovery}"
    );
    assert!(
        after_recovery.contains("silence_recovered file_heartbeat"),
        "expected silence_recovered alert after file appeared, got: {after_recovery}"
    );
}

#[test]
fn source_unavailable_alerts_fire_periodically_for_file_http_and_tcp_socket() {
    use log_monitor::config::{HttpSourceConfig, SocketSourceConfig};
    use log_monitor::reader::http_reader::run_http_reader;
    use log_monitor::reader::socket_reader::run_socket_reader;

    let dir = tempdir().unwrap();
    let missing_file = dir.path().join("absent_dir/app.log");
    let sys_alerts = dir.path().join("sys-alerts.log");

    // Reserve a closed port for HTTP healthcheck and a free port for TCP socket listener.
    let dead_http_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let dead_http_addr = dead_http_listener.local_addr().unwrap();
    drop(dead_http_listener);

    let free_tcp_listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let tcp_addr = free_tcp_listener.local_addr().unwrap();
    drop(free_tcp_listener);

    let toml = format!(
        r#"
[general]
source_alert_interval_ms = 200
source_alert_destinations = ["sys_alerts"]

[destinations.sys_alerts]
type = "file"
path = "{sys_alerts}"
flush_interval_ms = 50
template = "{{alert_kind}}|{{source}}|{{clean}}"

[[rules]]
name = "noop"
match_all = true
destinations = []
"#,
        sys_alerts = sys_alerts.display()
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let stop = Arc::new(AtomicBool::new(false));

    let file_thread = {
        let ingest = pipeline.ingest_sender();
        let stop = Arc::clone(&stop);
        let path = missing_file.clone();
        thread::spawn(move || {
            run_file_reader("missing_file_src".to_string(), path, false, ingest, stop).unwrap();
        })
    };

    let http_cfg: HttpSourceConfig = toml::from_str(&format!(
        r#"
name = "dead_http_src"
url = "http://{dead_http_addr}/health"
interval_ms = 100
timeout_ms = 500
"#
    ))
    .unwrap();
    let http_thread = {
        let ingest = pipeline.ingest_sender();
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            run_http_reader(http_cfg, ingest, stop).unwrap();
        })
    };

    let socket_cfg: SocketSourceConfig = toml::from_str(&format!(
        r#"
name = "idle_tcp_src"
listen = "{tcp_addr}"
protocol = "tcp"
"#
    ))
    .unwrap();
    let socket_thread = {
        let ingest = pipeline.ingest_sender();
        let stop = Arc::clone(&stop);
        thread::spawn(move || {
            run_socket_reader(socket_cfg, None, ingest, &stop).unwrap();
        })
    };

    // Wait enough for >= 2 periodic alerts from each unavailable source.
    thread::sleep(Duration::from_millis(650));

    stop.store(true, Ordering::Relaxed);
    file_thread.join().unwrap();
    http_thread.join().unwrap();
    socket_thread.join().unwrap();
    pipeline.shutdown();

    let content = fs::read_to_string(&sys_alerts).unwrap_or_default();
    let file_alerts = content
        .lines()
        .filter(|line| {
            line.starts_with("source_unavailable|missing_file_src|")
                && line.contains("does not exist")
        })
        .count();
    let http_alerts = content
        .lines()
        .filter(|line| {
            line.starts_with("source_unavailable|dead_http_src|") && line.contains("HTTP GET")
        })
        .count();
    let tcp_alerts = content
        .lines()
        .filter(|line| {
            line.starts_with("source_unavailable|idle_tcp_src|")
                && line.contains("no active TCP clients connected")
        })
        .count();

    assert!(
        file_alerts >= 2,
        "expected >=2 periodic file source_unavailable alerts, got {file_alerts}:\n{content}"
    );
    assert!(
        http_alerts >= 2,
        "expected >=2 periodic http source_unavailable alerts, got {http_alerts}:\n{content}"
    );
    assert!(
        tcp_alerts >= 2,
        "expected >=2 periodic tcp socket source_unavailable alerts, got {tcp_alerts}:\n{content}"
    );
}

#[test]
fn telegram_rate_limit_validates_zero_values() {
    let invalid = r#"
[destinations.tg]
type = "telegram"
bot_token = "tok"
chat_id = "-1001"
[destinations.tg.rate_limit]
enabled = true
per_group_per_min = 0
"#;
    let err = MonitorConfig::from_toml_str(invalid).unwrap_err();
    assert!(err.to_string().contains("rate_limit"));
}

#[test]
fn telegram_rate_limit_coalesces_per_chat_grouped_by_rule_and_respects_429() {
    // Mock server that returns HTTP 429 (retry_after = 1) on the 1st request, then 200 OK
    // for subsequent requests, capturing timestamps and JSON bodies.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    listener.set_nonblocking(true).unwrap();

    let captured: Arc<Mutex<Vec<(Instant, serde_json::Value)>>> = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    let srv = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut count = 0usize;
        while Instant::now() < deadline && count < 2 {
            match listener.accept() {
                Ok((mut stream, _)) => {
                    let _ = stream.set_nonblocking(false);
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let mut buf = vec![0u8; 16 * 1024];
                    let mut total = 0;
                    loop {
                        match stream.read(&mut buf[total..]) {
                            Ok(0) => break,
                            Ok(n) => {
                                total += n;
                                if let Some(pos) =
                                    buf[..total].windows(4).position(|w| w == b"\r\n\r\n")
                                {
                                    let header = String::from_utf8_lossy(&buf[..pos]);
                                    let cl = header
                                        .lines()
                                        .find_map(|l| {
                                            let (k, v) = l.split_once(':')?;
                                            if k.eq_ignore_ascii_case("content-length") {
                                                v.trim().parse::<usize>().ok()
                                            } else {
                                                None
                                            }
                                        })
                                        .unwrap_or(0);
                                    if total >= pos + 4 + cl {
                                        let body =
                                            String::from_utf8_lossy(&buf[pos + 4..pos + 4 + cl]);
                                        if let Ok(json) =
                                            serde_json::from_str::<serde_json::Value>(&body)
                                        {
                                            cap_clone.lock().unwrap().push((Instant::now(), json));
                                        }
                                        break;
                                    }
                                }
                            }
                            Err(_) => break,
                        }
                    }
                    count += 1;
                    let response = if count == 1 {
                        let body = r#"{"ok":false,"error_code":429,"parameters":{"retry_after":1}}"#;
                        format!(
                            "HTTP/1.1 429 Too Many Requests\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    } else {
                        let body = r#"{"ok":true}"#;
                        format!(
                            "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                            body.len(),
                            body
                        )
                    };
                    let _ = stream.write_all(response.as_bytes());
                }
                Err(ref e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(10));
                }
                Err(_) => break,
            }
        }
    });

    let toml = format!(
        r#"
[destinations.tg_a]
type = "telegram"
bot_token = "shared_bot_token"
chat_id = "-100999"
api_base_url = "http://{addr}"
timeout_secs = 2
max_retries = 2
template = "A: {{clean}}"
[destinations.tg_a.spam_guard]
cooldown_secs = 0

[destinations.tg_b]
type = "telegram"
bot_token = "shared_bot_token"
chat_id = "-100999"
api_base_url = "http://{addr}"
timeout_secs = 2
max_retries = 2
template = "B: {{clean}}"
[destinations.tg_b.spam_guard]
cooldown_secs = 0

[[rules]]
name = "rule_a"
pattern = "alpha"
destinations = ["tg_a"]

[[rules]]
name = "rule_b"
pattern = "beta"
destinations = ["tg_b"]
"#
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let ingest = pipeline.ingest_sender();
    let src = Arc::<str>::from("app");

    // First message triggers 429 (retry_after = 1s); subsequent messages arrive while paused
    // and must be coalesced into 1 merged Telegram message for chat_id "-100999".
    ingest.push_line(&src, StreamKind::Stdout, "alpha-1".to_string());
    thread::sleep(Duration::from_millis(80));
    ingest.push_line(&src, StreamKind::Stdout, "beta-1".to_string());
    ingest.push_line(&src, StreamKind::Stdout, "alpha-2".to_string());

    pipeline.shutdown();
    srv.join().unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 2, "expected 1st 429 + 1 merged retry batch");
    assert!(
        reqs[1].0.duration_since(reqs[0].0) >= Duration::from_millis(900),
        "expected >=900ms after 429 retry_after, got {:?}",
        reqs[1].0.duration_since(reqs[0].0)
    );
    let merged_text = reqs[1].1["text"].as_str().unwrap();
    assert!(merged_text.contains("A: alpha-1"), "got: {merged_text}");
    assert!(merged_text.contains("B: beta-1"), "got: {merged_text}");
    assert!(merged_text.contains("A: alpha-2"), "got: {merged_text}");
    assert!(merged_text.contains("\n---\n"), "got: {merged_text}");
}
