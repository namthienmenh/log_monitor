use std::fs::{self, OpenOptions};
use std::io::{Read, Write};
use std::net::TcpListener;
use std::process::Command;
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
