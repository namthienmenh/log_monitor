use std::io::{self, BufReader};
use std::sync::Arc;

use crate::event::StreamKind;
use crate::reader::{stream_lines, IngestSender};

/// Read log lines from standard input (`app 2>&1 | logmon pipe ...`),
/// optionally echoing lines back to stdout.
pub fn run_stdin_reader(
    source_name: String,
    passthrough: bool,
    ingest: IngestSender,
) -> io::Result<()> {
    let stdin = io::stdin();
    let reader = BufReader::with_capacity(64 * 1024, stdin.lock());
    let source = Arc::<str>::from(source_name);

    if passthrough {
        let stdout = io::stdout();
        stream_lines(reader, Some(stdout), source, StreamKind::Combined, ingest)
    } else {
        stream_lines::<_, io::Sink>(reader, None, source, StreamKind::Combined, ingest)
    }
}
