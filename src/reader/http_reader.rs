use std::io::{self, Read};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use serde::Serialize;

use crate::config::{HttpEmitMode, HttpSourceConfig};
use crate::event::StreamKind;
use crate::reader::{IngestSender, SourceAvailabilityTracker};

#[derive(Debug, Clone, PartialEq, Eq)]
struct HttpProbeResult {
    healthy: bool,
    status: u16,
    latency_ms: u64,
    error: String,
    body: String,
}

#[derive(Serialize)]
struct HttpProbePayload<'a> {
    url: &'a str,
    method: &'static str,
    healthy: bool,
    status: u16,
    latency_ms: u64,
    error: &'a str,
    body: &'a str,
}

/// Periodically probes an HTTP(S) endpoint and emits normalized JSON events into the pipeline.
pub fn run_http_reader(
    config: HttpSourceConfig,
    ingest: IngestSender,
    stop: Arc<AtomicBool>,
) -> io::Result<()> {
    let source: Arc<str> = Arc::from(config.name.as_str());
    let interval = config.effective_interval();
    let timeout = config.effective_timeout();
    let agent = ureq::AgentBuilder::new().timeout(timeout).build();
    let mut last_healthy: Option<bool> = None;
    let mut availability = SourceAvailabilityTracker::new(Arc::clone(&source), ingest.clone());

    while !stop.load(Ordering::Relaxed) {
        let result = probe_once(&agent, &config);
        if result.healthy {
            availability.mark_available();
        } else {
            let reason = if result.status == 0 {
                format!(
                    "HTTP {} {} failed: {}",
                    config.method.as_str(),
                    config.url.trim(),
                    result.error
                )
            } else {
                format!(
                    "HTTP {} {} returned status {}: {}",
                    config.method.as_str(),
                    config.url.trim(),
                    result.status,
                    result.error
                )
            };
            availability.mark_unavailable(&reason);
        }
        if should_emit(config.emit_mode, result.healthy, &mut last_healthy) {
            let line = format_probe_json(&config, &result);
            ingest.push_line(&source, StreamKind::Http, line);
        }
        sleep_interruptible(interval, &stop);
    }

    Ok(())
}

fn probe_once(agent: &ureq::Agent, config: &HttpSourceConfig) -> HttpProbeResult {
    let started = Instant::now();
    let url = config.url.trim();
    let mut req = agent.request(config.method.as_str(), url);
    for (name, value) in &config.headers {
        req = req.set(name, value);
    }

    let response = match config.body.as_deref() {
        Some(body) => req.send_string(body),
        None => req.call(),
    };

    let latency_ms = started.elapsed().as_millis().min(u64::MAX as u128) as u64;
    let max_body_bytes = config.max_body_bytes.get();

    let (status, body) = match response {
        Ok(resp) => {
            let status = resp.status();
            let body = read_limited_body(resp, max_body_bytes);
            (status, body)
        }
        Err(ureq::Error::Status(code, resp)) => {
            let body = read_limited_body(resp, max_body_bytes);
            (code, body)
        }
        Err(ureq::Error::Transport(err)) => {
            return HttpProbeResult {
                healthy: false,
                status: 0,
                latency_ms,
                error: err.to_string(),
                body: String::new(),
            };
        }
    };

    let status_ok = if config.expected_status.is_empty() {
        (200..=299).contains(&status)
    } else {
        config.expected_status.contains(&status)
    };

    if !status_ok {
        return HttpProbeResult {
            healthy: false,
            status,
            latency_ms,
            error: format!("unexpected status {status}"),
            body,
        };
    }

    if let Some(expected_body) = config.expected_body.as_deref() {
        let matched = if config.expected_body_case_insensitive {
            body.to_lowercase().contains(&expected_body.to_lowercase())
        } else {
            body.contains(expected_body)
        };
        if !matched {
            return HttpProbeResult {
                healthy: false,
                status,
                latency_ms,
                error: "response body did not match expected_body".to_string(),
                body,
            };
        }
    }

    HttpProbeResult {
        healthy: true,
        status,
        latency_ms,
        error: String::new(),
        body,
    }
}

fn read_limited_body(resp: ureq::Response, max_bytes: usize) -> String {
    let mut buf = Vec::new();
    let _ = resp
        .into_reader()
        .take(max_bytes as u64)
        .read_to_end(&mut buf);
    String::from_utf8_lossy(&buf).into_owned()
}

fn should_emit(mode: HttpEmitMode, healthy: bool, last_healthy: &mut Option<bool>) -> bool {
    let emit = match mode {
        HttpEmitMode::Always => true,
        HttpEmitMode::Unhealthy => !healthy,
        HttpEmitMode::OnChange => match *last_healthy {
            None => !healthy,
            Some(prev) => prev != healthy,
        },
    };
    *last_healthy = Some(healthy);
    emit
}

fn format_probe_json(config: &HttpSourceConfig, result: &HttpProbeResult) -> String {
    let payload = HttpProbePayload {
        url: config.url.trim(),
        method: config.method.as_str(),
        healthy: result.healthy,
        status: result.status,
        latency_ms: result.latency_ms,
        error: &result.error,
        body: &result.body,
    };
    serde_json::to_string(&payload).expect("HttpProbePayload serialization cannot fail")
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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io::Write;
    use std::net::TcpListener;
    use std::num::{NonZeroU64, NonZeroUsize};

    use super::*;
    use crate::config::HttpMethod;

    fn sample_config(url: String) -> HttpSourceConfig {
        HttpSourceConfig {
            name: "api_health".to_string(),
            url,
            method: HttpMethod::Get,
            headers: BTreeMap::new(),
            body: None,
            interval_secs: None,
            interval_ms: Some(NonZeroU64::new(50).unwrap()),
            timeout_secs: None,
            timeout_ms: Some(NonZeroU64::new(2_000).unwrap()),
            expected_status: Vec::new(),
            expected_body: Some("UP".to_string()),
            expected_body_case_insensitive: false,
            max_body_bytes: NonZeroUsize::new(4096).unwrap(),
            emit_mode: HttpEmitMode::Always,
        }
    }

    fn spawn_single_response_server(status_line: &'static str, body: &'static str) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        thread::spawn(move || {
            if let Ok((mut stream, _)) = listener.accept() {
                let mut req_buf = [0u8; 4096];
                let _ = stream.read(&mut req_buf);
                let response = format!(
                    "HTTP/1.1 {status_line}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            }
        });
        format!("http://{addr}/health")
    }

    #[test]
    fn probe_marks_healthy_when_status_and_expected_body_match() {
        let url = spawn_single_response_server("200 OK", r#"{"status":"UP"}"#);
        let cfg = sample_config(url);
        let agent = ureq::AgentBuilder::new()
            .timeout(cfg.effective_timeout())
            .build();

        let res = probe_once(&agent, &cfg);
        assert!(res.healthy);
        assert_eq!(res.status, 200);
        assert!(res.error.is_empty());
        assert_eq!(res.body, r#"{"status":"UP"}"#);
    }

    #[test]
    fn probe_marks_unhealthy_when_alive_but_missing_expected_body() {
        let url = spawn_single_response_server("200 OK", r#"{"status":"DOWN"}"#);
        let cfg = sample_config(url);
        let agent = ureq::AgentBuilder::new()
            .timeout(cfg.effective_timeout())
            .build();

        let res = probe_once(&agent, &cfg);
        assert!(!res.healthy);
        assert_eq!(res.status, 200);
        assert_eq!(res.error, "response body did not match expected_body");
    }

    #[test]
    fn probe_supports_case_insensitive_expected_body() {
        let url = spawn_single_response_server("200 OK", r#"{"status":"up"}"#);
        let mut cfg = sample_config(url);
        cfg.expected_body_case_insensitive = true;
        let agent = ureq::AgentBuilder::new()
            .timeout(cfg.effective_timeout())
            .build();

        let res = probe_once(&agent, &cfg);
        assert!(res.healthy);
    }

    #[test]
    fn probe_marks_unhealthy_on_unexpected_status() {
        let url = spawn_single_response_server("503 Service Unavailable", r#"{"status":"UP"}"#);
        let cfg = sample_config(url);
        let agent = ureq::AgentBuilder::new()
            .timeout(cfg.effective_timeout())
            .build();

        let res = probe_once(&agent, &cfg);
        assert!(!res.healthy);
        assert_eq!(res.status, 503);
        assert_eq!(res.error, "unexpected status 503");
    }

    #[test]
    fn probe_marks_unhealthy_when_endpoint_is_down() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);

        let cfg = sample_config(format!("http://{addr}/health"));
        let agent = ureq::AgentBuilder::new()
            .timeout(cfg.effective_timeout())
            .build();

        let res = probe_once(&agent, &cfg);
        assert!(!res.healthy);
        assert_eq!(res.status, 0);
        assert!(!res.error.is_empty());
    }

    #[test]
    fn probe_truncates_body_to_max_body_bytes() {
        let url = spawn_single_response_server("200 OK", "UP_0123456789_extra");
        let mut cfg = sample_config(url);
        cfg.max_body_bytes = NonZeroUsize::new(5).unwrap();
        let agent = ureq::AgentBuilder::new()
            .timeout(cfg.effective_timeout())
            .build();

        let res = probe_once(&agent, &cfg);
        assert!(res.healthy);
        assert_eq!(res.body, "UP_01");
    }

    #[test]
    fn emit_modes_filter_as_expected() {
        let mut last = None;
        assert!(should_emit(HttpEmitMode::Always, true, &mut last));
        assert!(should_emit(HttpEmitMode::Always, false, &mut last));

        let mut last = None;
        assert!(!should_emit(HttpEmitMode::Unhealthy, true, &mut last));
        assert!(should_emit(HttpEmitMode::Unhealthy, false, &mut last));

        let mut last = None;
        assert!(!should_emit(HttpEmitMode::OnChange, true, &mut last));
        assert!(!should_emit(HttpEmitMode::OnChange, true, &mut last));
        assert!(should_emit(HttpEmitMode::OnChange, false, &mut last));
        assert!(!should_emit(HttpEmitMode::OnChange, false, &mut last));
        assert!(should_emit(HttpEmitMode::OnChange, true, &mut last));
    }
}
