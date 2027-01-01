use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use tempfile::tempdir;

use log_monitor::config::MonitorConfig;
use log_monitor::event::{LogEvent, StreamKind};
use log_monitor::json_extract::FieldSchema;
use log_monitor::matcher::MatcherEngine;
use log_monitor::pipeline::Pipeline;

fn main() {
    println!("=== logmon Rust Benchmark (release build) ===\n");
    bench_matcher_text_literal_and_regex();
    bench_matcher_text_pure_literal();
    bench_matcher_json_selective();
    bench_matcher_json_literal_level();
    bench_full_pipeline_end_to_end();
    bench_sparse_match_1_in_1000();
}

fn bench_matcher_text_literal_and_regex() {
    let toml = r#"
[destinations.all_file]
type = "file"
path = "/tmp/bench_all.log"

[destinations.err_file]
type = "file"
path = "/tmp/bench_err.log"

[destinations.ops_alert]
type = "webhook"
url = "http://127.0.0.1:9/hook"

[[rules]]
name = "all"
match_all = true
destinations = ["all_file"]

[[rules]]
name = "err_literal"
pattern = "ERROR"
destinations = ["err_file", "ops_alert"]

[[rules]]
name = "warn_literal"
pattern = "WARN"
destinations = ["err_file"]

[[rules]]
name = "timeout_literal"
pattern = "Connection refused"
destinations = ["err_file", "ops_alert"]

[[rules]]
name = "http_5xx_regex"
pattern = "HTTP/1\\.1\" 50[0-9]"
destinations = ["err_file", "ops_alert"]
"#;
    let cfg = MonitorConfig::from_toml_str(toml).unwrap();
    let dest_map: HashMap<String, usize> = cfg
        .destinations
        .keys()
        .enumerate()
        .map(|(i, k)| (k.clone(), i))
        .collect();
    let schema = Arc::new(FieldSchema::build([]));
    let engine = MatcherEngine::compile(&cfg.rules, &dest_map, schema, &HashMap::new()).unwrap();
    let mut scratch = engine.new_scratch();

    let samples = [
        "2026-12-31T10:00:00Z INFO gateway handled GET /api/v1/orders status=200 latency=4ms",
        "2026-12-31T10:00:00Z INFO worker processed batch=42 items=128 ok",
        "2026-12-31T10:00:00Z WARN cache miss key=user:987654 fallback=db",
        "2026-12-31T10:00:00Z ERROR payment upstream Connection refused HTTP/1.1\" 503",
    ];
    let src = Arc::<str>::from("api");
    let prebuilt: Vec<LogEvent> = samples
        .iter()
        .map(|s| LogEvent::new_log(Arc::clone(&src), StreamKind::Stdout, (*s).to_string(), false))
        .collect();

    let total_lines = 1_000_000usize;
    let mut total_dispatches = 0usize;
    let start = Instant::now();
    for i in 0..total_lines {
        let ev = prebuilt[i & 3].clone();
        engine.evaluate(ev, &mut scratch, |_dest_id, _env| {
            total_dispatches += 1;
        });
    }
    let elapsed = start.elapsed();
    let lps = total_lines as f64 / elapsed.as_secs_f64();
    println!(
        "[1] Matcher (Auto Aho-Corasick + RegexSet, 5 rules):\n    {total_lines} lines in {:.3}s => {:.0} lines/sec (dispatches: {total_dispatches})\n",
        elapsed.as_secs_f64(),
        lps
    );
}

fn bench_matcher_text_pure_literal() {
    let toml = r#"
[destinations.err_file]
type = "file"
path = "/tmp/bench_lit_err.log"

[[rules]]
name = "err_literal"
pattern = "ERROR"
destinations = ["err_file"]

[[rules]]
name = "warn_literal"
pattern = "WARN"
destinations = ["err_file"]

[[rules]]
name = "timeout_literal"
pattern = "Connection refused"
destinations = ["err_file"]
"#;
    let cfg = MonitorConfig::from_toml_str(toml).unwrap();
    let dest_map: HashMap<String, usize> = cfg
        .destinations
        .keys()
        .enumerate()
        .map(|(i, k)| (k.clone(), i))
        .collect();
    let schema = Arc::new(FieldSchema::build([]));
    let engine = MatcherEngine::compile(&cfg.rules, &dest_map, schema, &HashMap::new()).unwrap();
    let mut scratch = engine.new_scratch();

    let samples = [
        "2026-12-31T10:00:00Z INFO gateway handled GET /api/v1/orders status=200 latency=4ms",
        "2026-12-31T10:00:00Z INFO worker processed batch=42 items=128 ok",
        "2026-12-31T10:00:00Z INFO cache hit key=user:987654 latency=1ms",
        "2026-12-31T10:00:00Z ERROR payment upstream Connection refused",
    ];
    let src = Arc::<str>::from("api");
    let prebuilt: Vec<LogEvent> = samples
        .iter()
        .map(|s| LogEvent::new_log(Arc::clone(&src), StreamKind::Stdout, (*s).to_string(), false))
        .collect();

    let total_lines = 1_000_000usize;
    let mut total_dispatches = 0usize;
    let start = Instant::now();
    for i in 0..total_lines {
        let ev = prebuilt[i & 3].clone();
        engine.evaluate(ev, &mut scratch, |_dest_id, _env| {
            total_dispatches += 1;
        });
    }
    let elapsed = start.elapsed();
    let lps = total_lines as f64 / elapsed.as_secs_f64();
    println!(
        "[1b] Matcher PURE LITERAL (0 regex, auto Aho-Corasick only, 3 rules):\n    {total_lines} lines in {:.3}s => {:.0} lines/sec (dispatches: {total_dispatches})\n",
        elapsed.as_secs_f64(),
        lps
    );
}

fn bench_matcher_json_selective() {
    let toml = r#"
[destinations.err_file]
type = "file"
path = "/tmp/bench_json_err.log"

[destinations.tg]
type = "telegram"
bot_token = "dummy"
chat_id = "123"
template = "<b>[{level}]</b> {component}: {message}"

[[rules]]
name = "payment_err"
fields = { level = "ERROR|CRITICAL", component = "payment" }
destinations = ["err_file", "tg"]
"#;
    let cfg = MonitorConfig::from_toml_str(toml).unwrap();
    let dest_map: HashMap<String, usize> = cfg
        .destinations
        .keys()
        .enumerate()
        .map(|(i, k)| (k.clone(), i))
        .collect();
    let schema = Arc::new(FieldSchema::build(["level", "component", "message"]));
    let engine = MatcherEngine::compile(&cfg.rules, &dest_map, schema, &HashMap::new()).unwrap();
    let mut scratch = engine.new_scratch();

    let samples = [
        r#"{"ts":"2026-12-31T10:00:00Z","level":"INFO","component":"order","trace_id":"abc123def456","user_agent":"Mozilla/5.0","extra":{"a":1,"b":[1,2,3,4,5]},"message":"order created ok"}"#,
        r#"{"ts":"2026-12-31T10:00:00Z","level":"ERROR","component":"payment","trace_id":"xyz789uvw000","user_agent":"Mozilla/5.0","extra":{"a":2,"b":[9,8,7,6,5]},"message":"gateway timeout after 5000ms"}"#,
    ];
    let src = Arc::<str>::from("pay");
    let prebuilt: Vec<LogEvent> = samples
        .iter()
        .map(|s| LogEvent::new_log(Arc::clone(&src), StreamKind::Stdout, (*s).to_string(), false))
        .collect();

    let total_lines = 500_000usize;
    let mut total_dispatches = 0usize;
    let start = Instant::now();
    for i in 0..total_lines {
        let ev = prebuilt[i & 1].clone();
        engine.evaluate(ev, &mut scratch, |_dest_id, _env| {
            total_dispatches += 1;
        });
    }
    let elapsed = start.elapsed();
    let lps = total_lines as f64 / elapsed.as_secs_f64();
    println!(
        "[2] Matcher (Selective JSON field extraction + regex field, 50% match):\n    {total_lines} lines in {:.3}s => {:.0} lines/sec (dispatches: {total_dispatches})\n",
        elapsed.as_secs_f64(),
        lps
    );
}

fn bench_matcher_json_literal_level() {
    let toml = r#"
[destinations.err_file]
type = "file"
path = "/tmp/bench_json_lvl_err.log"

[[rules]]
name = "level_error_only"
fields = { level = "ERROR" }
destinations = ["err_file"]
"#;
    let cfg = MonitorConfig::from_toml_str(toml).unwrap();
    let dest_map: HashMap<String, usize> = cfg
        .destinations
        .keys()
        .enumerate()
        .map(|(i, k)| (k.clone(), i))
        .collect();
    let schema = Arc::new(FieldSchema::build(["level"]));
    let engine = MatcherEngine::compile(&cfg.rules, &dest_map, schema, &HashMap::new()).unwrap();
    let mut scratch = engine.new_scratch();

    let samples = [
        r#"{"ts":"2026-12-31T10:00:00Z","level":"INFO","component":"order","trace_id":"abc123def456","user_agent":"Mozilla/5.0","extra":{"a":1,"b":[1,2,3,4,5]},"message":"order created ok"}"#,
        r#"{"ts":"2026-12-31T10:00:00Z","level":"ERROR","component":"payment","trace_id":"xyz789uvw000","user_agent":"Mozilla/5.0","extra":{"a":2,"b":[9,8,7,6,5]},"message":"gateway timeout after 5000ms"}"#,
    ];
    let src = Arc::<str>::from("pay");
    let prebuilt: Vec<LogEvent> = samples
        .iter()
        .map(|s| LogEvent::new_log(Arc::clone(&src), StreamKind::Stdout, (*s).to_string(), false))
        .collect();

    let total_lines = 500_000usize;
    let mut total_dispatches = 0usize;
    let start = Instant::now();
    for i in 0..total_lines {
        let ev = prebuilt[i & 1].clone();
        engine.evaluate(ev, &mut scratch, |_dest_id, _env| {
            total_dispatches += 1;
        });
    }
    let elapsed = start.elapsed();
    let lps = total_lines as f64 / elapsed.as_secs_f64();
    println!(
        "[2b] Matcher JSON literal (`fields = {{ level = \"ERROR\" }}`, 0 regex, 1 field):\n    {total_lines} lines in {:.3}s => {:.0} lines/sec (dispatches: {total_dispatches})\n",
        elapsed.as_secs_f64(),
        lps
    );
}

fn bench_full_pipeline_end_to_end() {
    let dir = tempdir().unwrap();
    let all_log = dir.path().join("all.log");
    let err_log = dir.path().join("err.log");

    let toml = format!(
        r#"
[general]
ingest_queue_size = 131072
strip_ansi = true

[destinations.all_file]
type = "file"
path = "{all}"
max_file_size_mb = 500
queue_size = 131072
flush_interval_ms = 250

[destinations.err_file]
type = "file"
path = "{err}"
max_file_size_mb = 500
queue_size = 65536
flush_interval_ms = 250

[[rules]]
name = "all"
match_all = true
destinations = ["all_file"]

[[rules]]
name = "errors"
pattern = "ERROR"
destinations = ["err_file"]
"#,
        all = all_log.display(),
        err = err_log.display()
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let ingest = pipeline.ingest_sender();
    let src = Arc::<str>::from("bench-app");

    let total_lines = 500_000usize;
    let info_line = "2026-12-31T10:00:00Z INFO service request completed status=200 latency=3ms path=/api/v1/items";
    let err_line = "2026-12-31T10:00:00Z ERROR service database connection timeout after 5000ms retry=3";
    let total_bytes = (total_lines * 9 / 10) * (info_line.len() + 1)
        + (total_lines / 10) * (err_line.len() + 1);

    let start = Instant::now();
    for i in 0..total_lines {
        let line = if i % 10 == 0 {
            err_line.to_string()
        } else {
            info_line.to_string()
        };
        ingest.push_line(&src, StreamKind::Stdout, line);
    }
    let producer_elapsed = start.elapsed();

    drop(ingest);
    let ingest_dropped = pipeline.ingest_dropped_count();
    let dest_drops = pipeline.destination_dropped_counts();
    pipeline.shutdown();
    let total_elapsed = start.elapsed();

    let mb = total_bytes as f64 / (1024.0 * 1024.0);
    println!(
        "[3] Full End-to-End Pipeline (Ingest -> Matcher -> 2 FileDestinations on disk):\n    {total_lines} lines ({mb:.1} MB)\n    Producer push time : {:.3}s => {:.0} lines/sec (non-blocking)\n    Full drain to disk : {:.3}s => {:.0} lines/sec ({:.1} MB/sec)\n    Dropped counts     : ingest={ingest_dropped}, dests={dest_drops:?}\n",
        producer_elapsed.as_secs_f64(),
        total_lines as f64 / producer_elapsed.as_secs_f64(),
        total_elapsed.as_secs_f64(),
        total_lines as f64 / total_elapsed.as_secs_f64(),
        mb / total_elapsed.as_secs_f64(),
    );
}

fn bench_sparse_match_1_in_1000() {
    let dir = tempdir().unwrap();
    let err_log = dir.path().join("sparse_err.log");

    // Large ingest queue (1M) so 0 lines are dropped and we measure pure Matcher + Queue throughput.
    let toml = format!(
        r#"
[general]
ingest_queue_size = 1048576
strip_ansi = true

[destinations.err_file]
type = "file"
path = "{err}"
max_file_size_mb = 500
queue_size = 65536
flush_interval_ms = 250

[[rules]]
name = "err_literal"
pattern = "ERROR"
destinations = ["err_file"]

[[rules]]
name = "timeout_literal"
pattern = "Connection refused"
destinations = ["err_file"]

[[rules]]
name = "http_5xx_regex"
pattern = "HTTP/1\\.1\" 50[0-9]"
destinations = ["err_file"]
"#,
        err = err_log.display()
    );

    let cfg = MonitorConfig::from_toml_str(&toml).unwrap();
    let pipeline = Pipeline::start(&cfg).unwrap();
    let ingest = pipeline.ingest_sender();
    let src = Arc::<str>::from("sparse-app");

    let total_lines = 1_000_000usize;
    let info_line = "2026-12-31T10:00:00Z INFO service request completed status=200 latency=3ms path=/api/v1/items";
    let err_line = "2026-12-31T10:00:00Z ERROR service database Connection refused HTTP/1.1\" 503";

    let start = Instant::now();
    for i in 0..total_lines {
        let line = if i % 1000 == 0 {
            err_line.to_string()
        } else {
            info_line.to_string()
        };
        ingest.push_line(&src, StreamKind::Stdout, line);
    }
    let producer_elapsed = start.elapsed();

    drop(ingest);
    let ingest_dropped = pipeline.ingest_dropped_count();
    let dest_drops = pipeline.destination_dropped_counts();
    pipeline.shutdown();
    let total_elapsed = start.elapsed();

    let written_lines = std::fs::read_to_string(&err_log)
        .map(|s| s.lines().count())
        .unwrap_or(0);

    println!(
        "[4] Sparse Match 1/1000 (1,000,000 lines -> ~1,000 written to disk, 0 drop):\n    Producer push time : {:.3}s => {:.0} lines/sec\n    Full drain time    : {:.3}s => {:.0} lines/sec\n    Written to disk    : {written_lines} lines | Dropped: ingest={ingest_dropped}, dests={dest_drops:?}",
        producer_elapsed.as_secs_f64(),
        total_lines as f64 / producer_elapsed.as_secs_f64(),
        total_elapsed.as_secs_f64(),
        total_lines as f64 / total_elapsed.as_secs_f64(),
    );
}
