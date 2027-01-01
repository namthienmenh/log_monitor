use std::io::{self, BufReader};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use portable_pty::{native_pty_system, CommandBuilder, PtySize};

use crate::event::StreamKind;
use crate::reader::{stream_lines, IngestSender};

/// Options for executing and monitoring a child process.
#[derive(Debug, Clone)]
pub struct ExecOptions {
    pub source_name: String,
    pub command: String,
    pub args: Vec<String>,
    pub cwd: Option<PathBuf>,
    pub use_pty: bool,
    pub passthrough: bool,
}

/// Run a child command, stream its console output non-blockingly into `ingest`,
/// forward termination signals, and return the child's exit code.
pub fn run_exec_reader(
    opts: &ExecOptions,
    ingest: IngestSender,
    stop_flag: Arc<AtomicBool>,
) -> io::Result<i32> {
    if opts.use_pty {
        run_with_pty(opts, ingest, stop_flag)
    } else {
        run_with_pipes(opts, ingest, stop_flag)
    }
}

fn run_with_pipes(
    opts: &ExecOptions,
    ingest: IngestSender,
    stop_flag: Arc<AtomicBool>,
) -> io::Result<i32> {
    let mut cmd = Command::new(&opts.command);
    cmd.args(&opts.args)
        .stdin(Stdio::inherit())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    if let Some(cwd) = &opts.cwd {
        cmd.current_dir(cwd);
    }

    let mut child = cmd.spawn()?;
    let child_pid = child.id();
    let stdout = child.stdout.take();
    let stderr = child.stderr.take();
    let source = Arc::<str>::from(opts.source_name.as_str());
    let passthrough = opts.passthrough;

    let stdout_handle = stdout.map(|out| {
        let src = Arc::clone(&source);
        let ing = ingest.clone();
        thread::Builder::new()
            .name(format!("logmon-stdout-{}", opts.source_name))
            .spawn(move || {
                let reader = BufReader::with_capacity(64 * 1024, out);
                if passthrough {
                    let _ = stream_lines(reader, Some(io::stdout()), src, StreamKind::Stdout, ing);
                } else {
                    let _ = stream_lines::<_, io::Sink>(reader, None, src, StreamKind::Stdout, ing);
                }
            })
            .expect("failed to spawn stdout reader")
    });

    let stderr_handle = stderr.map(|err| {
        let src = Arc::clone(&source);
        let ing = ingest.clone();
        thread::Builder::new()
            .name(format!("logmon-stderr-{}", opts.source_name))
            .spawn(move || {
                let reader = BufReader::with_capacity(64 * 1024, err);
                if passthrough {
                    let _ = stream_lines(reader, Some(io::stderr()), src, StreamKind::Stderr, ing);
                } else {
                    let _ = stream_lines::<_, io::Sink>(reader, None, src, StreamKind::Stderr, ing);
                }
            })
            .expect("failed to spawn stderr reader")
    });

    let mut forwarded_term = false;
    let exit_code = loop {
        if let Some(status) = child.try_wait()? {
            break status.code().unwrap_or(1);
        }
        if stop_flag.load(Ordering::Relaxed) && !forwarded_term {
            forwarded_term = true;
            send_sigterm(child_pid);
        }
        thread::sleep(Duration::from_millis(50));
    };

    if let Some(h) = stdout_handle {
        let _ = h.join();
    }
    if let Some(h) = stderr_handle {
        let _ = h.join();
    }

    Ok(exit_code)
}

fn run_with_pty(
    opts: &ExecOptions,
    ingest: IngestSender,
    stop_flag: Arc<AtomicBool>,
) -> io::Result<i32> {
    let pty_system = native_pty_system();
    let pair = pty_system
        .openpty(PtySize {
            rows: 24,
            cols: 120,
            pixel_width: 0,
            pixel_height: 0,
        })
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;

    let mut cmd = CommandBuilder::new(&opts.command);
    cmd.args(&opts.args);
    if let Some(cwd) = &opts.cwd {
        cmd.cwd(cwd);
    }

    let mut child = pair
        .slave
        .spawn_command(cmd)
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
    // Drop slave side in parent so EOF is observed on master when child exits.
    drop(pair.slave);

    let reader_fd = pair
        .master
        .try_clone_reader()
        .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?;
    let source = Arc::<str>::from(opts.source_name.as_str());
    let passthrough = opts.passthrough;

    let reader_handle = thread::Builder::new()
        .name(format!("logmon-pty-{}", opts.source_name))
        .spawn(move || {
            let reader = BufReader::with_capacity(64 * 1024, reader_fd);
            if passthrough {
                let _ = stream_lines(reader, Some(io::stdout()), source, StreamKind::Combined, ingest);
            } else {
                let _ = stream_lines::<_, io::Sink>(reader, None, source, StreamKind::Combined, ingest);
            }
        })?;

    let mut killed = false;
    let exit_code = loop {
        if let Some(status) = child
            .try_wait()
            .map_err(|e| io::Error::new(io::ErrorKind::Other, e.to_string()))?
        {
            break status.exit_code() as i32;
        }
        if stop_flag.load(Ordering::Relaxed) && !killed {
            killed = true;
            let _ = child.kill();
        }
        thread::sleep(Duration::from_millis(50));
    };

    drop(pair.master);
    let _ = reader_handle.join();
    Ok(exit_code)
}

fn send_sigterm(pid: u32) {
    let _ = Command::new("kill")
        .args(["-TERM", &pid.to_string()])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
}
