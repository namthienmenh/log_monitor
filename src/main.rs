use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use signal_hook::consts::{SIGINT, SIGTERM};

use log_monitor::config::{ConfigError, MonitorConfig, SourceConfig};
use log_monitor::pipeline::Pipeline;
use log_monitor::reader::docker_reader::run_docker_reader;
use log_monitor::reader::exec_reader::{run_exec_reader, ExecOptions};
use log_monitor::reader::file_reader::run_file_reader;
use log_monitor::reader::http_reader::run_http_reader;
use log_monitor::reader::journald_reader::run_journald_reader;
use log_monitor::reader::socket_reader::SocketReader;
use log_monitor::reader::stdin_reader::run_stdin_reader;

#[derive(Debug, Parser)]
#[command(
    name = "logmon",
    version,
    about = "High-speed, non-blocking log monitor with pattern routing, JSON field matching, daily-size zip rotation, alerts, and watchdog."
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Wrap and run a command, streaming its stdout/stderr non-blockingly into the pipeline.
    Run {
        /// Path to TOML configuration file.
        #[arg(short, long)]
        config: PathBuf,
        /// Logical source name attached to emitted log events.
        #[arg(short, long, default_value = "app")]
        source: String,
        /// Allocate a pseudo-terminal (PTY) for the child process to avoid block-buffering.
        #[arg(long)]
        pty: bool,
        /// Do not echo child console output to the parent terminal.
        #[arg(long)]
        no_passthrough: bool,
        /// Command and arguments to execute (put after `--`).
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        cmd: Vec<String>,
    },
    /// Read log lines from stdin (e.g. `app 2>&1 | logmon pipe -c config.toml`).
    Pipe {
        /// Path to TOML configuration file.
        #[arg(short, long)]
        config: PathBuf,
        /// Logical source name attached to emitted log events.
        #[arg(short, long, default_value = "stdin")]
        source: String,
        /// Echo incoming stdin lines back to stdout.
        #[arg(long)]
        passthrough: bool,
    },
    /// Run in daemon mode monitoring all `[[sources]]` (exec, file, journald, socket, docker, http).
    Watch {
        /// Path to TOML configuration file.
        #[arg(short, long)]
        config: PathBuf,
    },
    /// Validate a TOML configuration file and exit.
    Validate {
        /// Path to TOML configuration file.
        #[arg(short, long)]
        config: PathBuf,
    },
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let stop_flag = Arc::new(AtomicBool::new(false));
    let _ = signal_hook::flag::register(SIGINT, Arc::clone(&stop_flag));
    let _ = signal_hook::flag::register(SIGTERM, Arc::clone(&stop_flag));

    match cli.command {
        Commands::Validate { config } => match MonitorConfig::from_file(&config) {
            Ok(cfg) => {
                println!(
                    "Config OK: {} source(s), {} destination(s), {} rule(s)",
                    cfg.sources.len(),
                    cfg.destinations.len(),
                    cfg.rules.len()
                );
                ExitCode::SUCCESS
            }
            Err(err) => {
                eprintln!("Config error: {err}");
                ExitCode::FAILURE
            }
        },
        Commands::Run {
            config,
            source,
            pty,
            no_passthrough,
            cmd,
        } => {
            let cfg = match MonitorConfig::from_file(&config) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("[logmon] {err}");
                    return ExitCode::FAILURE;
                }
            };
            let pipeline = match Pipeline::start(&cfg) {
                Ok(p) => p,
                Err(err) => {
                    eprintln!("[logmon] failed to start pipeline: {err}");
                    return ExitCode::FAILURE;
                }
            };

            let (program, args) = cmd.split_first().expect("clap requires >=1 command arg");
            let opts = ExecOptions {
                source_name: source,
                command: program.clone(),
                args: args.to_vec(),
                cwd: None,
                use_pty: pty,
                passthrough: !no_passthrough,
            };

            let exit_code = match run_exec_reader(&opts, pipeline.ingest_sender(), stop_flag) {
                Ok(code) => code,
                Err(err) => {
                    eprintln!("[logmon] failed to run command '{}': {err}", opts.command);
                    1
                }
            };

            pipeline.shutdown();
            ExitCode::from(u8::try_from(exit_code.clamp(0, 255)).unwrap_or(1))
        }
        Commands::Pipe {
            config,
            source,
            passthrough,
        } => {
            let cfg = match MonitorConfig::from_file(&config) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("[logmon] {err}");
                    return ExitCode::FAILURE;
                }
            };
            let pipeline = match Pipeline::start(&cfg) {
                Ok(p) => p,
                Err(err) => {
                    eprintln!("[logmon] failed to start pipeline: {err}");
                    return ExitCode::FAILURE;
                }
            };

            let res = run_stdin_reader(source, passthrough, pipeline.ingest_sender());
            pipeline.shutdown();

            match res {
                Ok(()) => ExitCode::SUCCESS,
                Err(err) => {
                    eprintln!("[logmon] stdin reader error: {err}");
                    ExitCode::FAILURE
                }
            }
        }
        Commands::Watch { config } => {
            let config_text = match fs::read_to_string(&config) {
                Ok(content) => content,
                Err(err) => {
                    eprintln!("[logmon] failed to read {}: {err}", config.display());
                    return ExitCode::FAILURE;
                }
            };
            let cfg = match MonitorConfig::from_toml_str(&config_text) {
                Ok(c) => c,
                Err(err) => {
                    eprintln!("[logmon] {err}");
                    return ExitCode::FAILURE;
                }
            };
            if cfg.sources.is_empty() {
                eprintln!("[logmon] watch mode requires at least one [[sources]] entry in config");
                return ExitCode::FAILURE;
            }
            let mut socket_readers = HashMap::new();
            for source in &cfg.sources {
                if let SourceConfig::Socket(socket) = source {
                    match SocketReader::bind(socket) {
                        Ok(reader) => {
                            socket_readers.insert(socket.name.clone(), reader);
                        }
                        Err(err) => {
                            eprintln!(
                                "[logmon] failed to bind socket source '{}' at {}: {err}",
                                socket.name, socket.listen
                            );
                            return ExitCode::FAILURE;
                        }
                    }
                }
            }
            let mut pipeline = match Pipeline::start(&cfg) {
                Ok(p) => p,
                Err(err) => {
                    eprintln!("[logmon] failed to start pipeline: {err}");
                    return ExitCode::FAILURE;
                }
            };

            let mut reader_threads = Vec::with_capacity(cfg.sources.len());
            for source_cfg in cfg.sources {
                let ingest = pipeline.ingest_sender();
                let stop = Arc::clone(&stop_flag);
                let name = source_cfg.name().to_string();
                let socket_reader = socket_readers.remove(&name);

                let handle = thread::Builder::new()
                    .name(format!("logmon-src-{name}"))
                    .spawn(move || match source_cfg {
                        SourceConfig::File {
                            name,
                            path,
                            from_beginning,
                        } => {
                            if let Err(err) =
                                run_file_reader(name.clone(), path, from_beginning, ingest, stop)
                            {
                                eprintln!("[logmon] file source '{name}' stopped with error: {err}");
                            }
                        }
                        SourceConfig::Journald {
                            name,
                            unit,
                            cursor_file,
                        } => {
                            if let Err(err) =
                                run_journald_reader(name.clone(), unit, cursor_file, ingest, stop)
                            {
                                eprintln!(
                                    "[logmon] journald source '{name}' stopped with error: {err}"
                                );
                            }
                        }
                        SourceConfig::Socket(socket) => {
                            let reader = socket_reader.expect("socket source was bound at startup");
                            if let Err(err) = reader.run(ingest, &stop) {
                                eprintln!(
                                    "[logmon] socket source '{}' stopped with error: {err}",
                                    socket.name
                                );
                            }
                        }
                        SourceConfig::Docker(docker) => {
                            if let Err(err) = run_docker_reader(docker, ingest, stop) {
                                eprintln!("[logmon] docker source '{name}' stopped with error: {err}");
                            }
                        }
                        SourceConfig::Http(http) => {
                            if let Err(err) = run_http_reader(http, ingest, stop) {
                                eprintln!("[logmon] http source '{name}' stopped with error: {err}");
                            }
                        }
                        SourceConfig::Exec {
                            name,
                            command,
                            args,
                            cwd,
                            use_pty,
                            passthrough,
                            restart_on_exit,
                            restart_delay_ms,
                        } => {
                            let opts = ExecOptions {
                                source_name: name.clone(),
                                command,
                                args,
                                cwd,
                                use_pty,
                                passthrough,
                            };
                            loop {
                                match run_exec_reader(&opts, ingest.clone(), Arc::clone(&stop)) {
                                    Ok(code) => {
                                        if stop.load(Ordering::Relaxed) || !restart_on_exit {
                                            break;
                                        }
                                        eprintln!(
                                            "[logmon] exec source '{name}' exited ({code}), restarting in {restart_delay_ms}ms"
                                        );
                                    }
                                    Err(err) => {
                                        eprintln!(
                                            "[logmon] exec source '{name}' failed: {err}"
                                        );
                                        if stop.load(Ordering::Relaxed) || !restart_on_exit {
                                            break;
                                        }
                                    }
                                }
                                thread::sleep(Duration::from_millis(restart_delay_ms.max(100)));
                            }
                        }
                    })
                    .expect("failed to spawn source reader thread");

                reader_threads.push(handle);
            }

            watch_config(
                &config,
                config_text,
                &mut pipeline,
                &reader_threads,
                &stop_flag,
            );
            for handle in reader_threads {
                let _ = handle.join();
            }

            pipeline.shutdown();
            ExitCode::SUCCESS
        }
    }
}

fn watch_config(
    path: &Path,
    mut last_seen: String,
    pipeline: &mut Pipeline,
    readers: &[thread::JoinHandle<()>],
    stop: &AtomicBool,
) {
    let mut last_check = Instant::now();
    let mut read_failed = false;
    while !stop.load(Ordering::Relaxed) && readers.iter().any(|reader| !reader.is_finished()) {
        if last_check.elapsed() >= Duration::from_secs(1) {
            last_check = Instant::now();
            match fs::read_to_string(path) {
                Ok(text) => {
                    read_failed = false;
                    if text != last_seen {
                        let result = MonitorConfig::from_toml_str(&text)
                            .and_then(|config| pipeline.reload_rules(config));
                        match result {
                            Ok(true) => {
                                eprintln!("[logmon] reloaded rules from {}", path.display())
                            }
                            Ok(false) => {}
                            Err(ConfigError::Parse(err)) => {
                                eprintln!("[logmon] rule reload rejected: {}", err.message());
                            }
                            Err(err) => eprintln!("[logmon] rule reload rejected: {err}"),
                        }
                        last_seen = text;
                    }
                }
                Err(err) if !read_failed => {
                    read_failed = true;
                    eprintln!(
                        "[logmon] failed to read {} for reload: {err}",
                        path.display()
                    );
                }
                Err(_) => {}
            }
        }
        thread::sleep(Duration::from_millis(100));
    }
}
