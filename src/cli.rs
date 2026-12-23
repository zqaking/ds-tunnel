use anyhow::{bail, Context, Result};
use clap::{Parser, Subcommand};
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::os::unix::fs::PermissionsExt;
use std::os::unix::process::CommandExt;
use std::path::{Path, PathBuf};
use std::process::{Command as ProcessCommand, Stdio};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::net::UnixStream;
use tokio::time::{sleep, timeout, Instant};

use crate::config::Config;
use crate::paths::AppPaths;
use crate::state::{ControlRequest, ControlResponse};

#[derive(Debug, Parser)]
#[command(
    name = "ds-tunnel",
    version,
    about = "VS Code-like resilient reverse tunnel + streaming HTTPS proxy for DeepSeek API"
)]
pub struct Cli {
    /// Path to config file (default: ~/.config/ds-tunnel/config.toml)
    #[arg(long, global = true, value_name = "PATH")]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

#[derive(Debug, Subcommand)]
pub enum Command {
    /// Create a default config file
    Init {
        /// Overwrite an existing config file
        #[arg(long)]
        force: bool,
    },
    /// Start the daemon in the background
    Start,
    /// Stop the background daemon
    Stop,
    /// Restart the background daemon
    Restart,
    /// Show daemon, proxy and tunnel status
    Status,
    /// Show or follow daemon logs
    Logs {
        /// Follow log output
        #[arg(short, long)]
        follow: bool,
        /// Number of lines to show
        #[arg(short = 'n', long, default_value_t = 50)]
        lines: usize,
    },
    /// Manage a systemd --user unit
    Service {
        #[command(subcommand)]
        action: ServiceAction,
    },
    /// Run the daemon in the foreground (for debugging/systemd)
    #[command(hide = true)]
    Run,
}

#[derive(Debug, Subcommand)]
pub enum ServiceAction {
    /// Write ~/.config/systemd/user/ds-tunnel.service
    Install,
    /// Remove the systemd user unit file
    Uninstall,
    /// Print the systemd unit to stdout
    Print,
}

const LOG_ROTATE_BYTES: u64 = 10 * 1024 * 1024;
const START_READY_TIMEOUT: Duration = Duration::from_secs(5);
const STOP_TIMEOUT: Duration = Duration::from_secs(5);
const CONTROL_CONNECT_TIMEOUT: Duration = Duration::from_secs(1);
const CONTROL_WRITE_TIMEOUT: Duration = Duration::from_secs(1);
const CONTROL_READ_TIMEOUT: Duration = Duration::from_secs(3);

pub async fn dispatch(cli: Cli) -> Result<()> {
    let mut paths = AppPaths::resolve(cli.config.as_deref())?;
    // Normalize the config path once so daemon/state/service always record
    // an absolute path regardless of the caller's working directory.
    paths.config_file = absolute_path(&paths.config_file)?;

    match cli.command {
        Command::Init { force } => do_init(&paths, force),
        Command::Start => do_start(&paths).await,
        Command::Stop => do_stop(&paths).await,
        Command::Restart => {
            if daemon_running(&paths).await? {
                do_stop(&paths).await?;
            }
            do_start(&paths).await
        }
        Command::Status => do_status(&paths).await,
        Command::Logs { follow, lines } => do_logs(&paths, lines, follow).await,
        Command::Service { action } => do_service(&paths, action),
        Command::Run => do_run(paths).await,
    }
}

fn absolute_path(path: &Path) -> Result<PathBuf> {
    if path.is_absolute() {
        Ok(path.to_path_buf())
    } else {
        let cwd = std::env::current_dir().context("failed to determine current directory")?;
        Ok(cwd.join(path))
    }
}

fn do_init(paths: &AppPaths, force: bool) -> Result<()> {
    let existed = paths.config_file.exists();
    let written = crate::config::write_default_config(&paths.config_file, force)?;
    if !written {
        println!(
            "ds-tunnel: config already exists at {}",
            paths.config_file.display()
        );
        println!("Use `ds-tunnel init --force` to overwrite it.");
    } else if existed {
        println!(
            "ds-tunnel: overwrote config at {}",
            paths.config_file.display()
        );
        println!("Edit it, then run: ds-tunnel restart");
    } else {
        println!(
            "ds-tunnel: created config at {}",
            paths.config_file.display()
        );
        println!("Edit it, then run: ds-tunnel start");
    }
    Ok(())
}

async fn do_run(paths: AppPaths) -> Result<()> {
    let cfg = Config::load(&paths.config_file)?;
    paths.ensure_state_dir()?;
    crate::daemon::run_daemon(cfg, paths).await
}

/// Connect to the control socket and issue one request.
/// Returns `Ok(None)` when the daemon is unreachable (not running / stale socket).
async fn try_control(paths: &AppPaths, req: ControlRequest) -> Result<Option<ControlResponse>> {
    let stream = match timeout(
        CONTROL_CONNECT_TIMEOUT,
        UnixStream::connect(&paths.socket_file),
    )
    .await
    {
        Ok(Ok(stream)) => stream,
        Ok(Err(_)) | Err(_) => return Ok(None),
    };

    let (read_half, mut write_half) = stream.into_split();
    let mut payload = serde_json::to_string(&req)?;
    payload.push('\n');

    match timeout(CONTROL_WRITE_TIMEOUT, write_half.write_all(payload.as_bytes())).await {
        Ok(Ok(())) => {}
        _ => return Ok(None),
    }

    let mut reader = TokioBufReader::new(read_half);
    let mut line = String::new();
    match timeout(CONTROL_READ_TIMEOUT, reader.read_line(&mut line)).await {
        Ok(Ok(n)) if n > 0 => {}
        _ => return Ok(None),
    }

    let response = serde_json::from_str::<ControlResponse>(line.trim())
        .context("invalid response from daemon control socket")?;
    Ok(Some(response))
}

/// Send a control request, returning a friendly error if the daemon isn't running.
async fn send_control(paths: &AppPaths, req: ControlRequest) -> Result<ControlResponse> {
    match try_control(paths, req).await? {
        Some(resp) => Ok(resp),
        None => bail!(
            "ds-tunnel is not running (cannot connect to control socket {})",
            paths.socket_file.display()
        ),
    }
}

async fn daemon_running(paths: &AppPaths) -> Result<bool> {
    Ok(match try_control(paths, ControlRequest::Ping).await? {
        Some(resp) => resp.ok,
        None => false,
    })
}

async fn do_start(paths: &AppPaths) -> Result<()> {
    let abs_config = absolute_path(&paths.config_file)?;
    if !abs_config.exists() {
        eprintln!(
            "ds-tunnel: config file {} not found; using built-in defaults (run `ds-tunnel init` to create one)",
            abs_config.display()
        );
    }
    // Load + validate even though `run` loads again; fail fast with a clear error.
    let _validated = Config::load(&abs_config)?;

    paths.ensure_state_dir()?;

    if daemon_running(paths).await? {
        let pid = match send_control(paths, ControlRequest::Status).await {
            Ok(resp) => resp.state.map(|state| state.pid),
            Err(_) => None,
        };
        match pid {
            Some(pid) => println!("ds-tunnel: already running (pid {pid})"),
            None => println!("ds-tunnel: already running"),
        }
        return Ok(());
    }

    AppPaths::rotate_log_if_needed(&paths.log_file, LOG_ROTATE_BYTES);

    let exe = std::env::current_exe().context("failed to determine current executable")?;
    let log = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&paths.log_file)
        .with_context(|| format!("failed to open log file {}", paths.log_file.display()))?;

    let mut command = ProcessCommand::new(&exe);
    command
        .arg("--config")
        .arg(&abs_config)
        .arg("run")
        .stdin(Stdio::null())
        .stdout(Stdio::from(log.try_clone().with_context(|| {
            format!("failed to duplicate log file {}", paths.log_file.display())
        })?))
        .stderr(Stdio::from(log));

    unsafe {
        command.pre_exec(|| {
            if libc::setsid() == -1 {
                return Err(std::io::Error::last_os_error());
            }
            Ok(())
        });
    }

    let mut child = command.spawn().with_context(|| {
        format!(
            "failed to spawn daemon {} --config {} run",
            exe.display(),
            abs_config.display()
        )
    })?;

    let deadline = Instant::now() + START_READY_TIMEOUT;
    loop {
        if let Some(status) = child.try_wait().context("failed to check daemon process")? {
            bail!(
                "daemon exited immediately with {status}\n{}",
                format_log_tail(paths, 20)
            );
        }

        if daemon_running(paths).await? {
            println!("ds-tunnel: started (pid {})", child.id());
            return Ok(());
        }

        if Instant::now() >= deadline {
            bail!(
                "timed out after {}s waiting for ds-tunnel daemon to become ready; check `ds-tunnel logs`\n{}",
                START_READY_TIMEOUT.as_secs(),
                format_log_tail(paths, 20)
            );
        }

        sleep(Duration::from_millis(100)).await;
    }
}

async fn do_stop(paths: &AppPaths) -> Result<()> {
    let response = match try_control(paths, ControlRequest::Stop).await? {
        Some(resp) => resp,
        None => {
            // Clean up a stale socket left behind by a crashed daemon.
            let _ = fs::remove_file(&paths.socket_file);
            println!("ds-tunnel: not running");
            return Ok(());
        }
    };

    if !response.ok {
        let msg = response
            .error
            .unwrap_or_else(|| "unknown error".to_string());
        bail!("failed to stop daemon: {msg}");
    }

    let deadline = Instant::now() + STOP_TIMEOUT;
    loop {
        if !paths.socket_file.exists() || !daemon_running(paths).await? {
            println!("ds-tunnel: stopped");
            return Ok(());
        }
        if Instant::now() >= deadline {
            println!(
                "ds-tunnel: warning: daemon did not stop within {}s; check `ds-tunnel logs`",
                STOP_TIMEOUT.as_secs()
            );
            return Ok(());
        }
        sleep(Duration::from_millis(100)).await;
    }
}

async fn do_status(paths: &AppPaths) -> Result<()> {
    let response = match try_control(paths, ControlRequest::Status).await? {
        Some(resp) if resp.ok => resp,
        Some(resp) => bail!(
            "daemon error: {}",
            resp.error.unwrap_or_else(|| "unknown error".to_string())
        ),
        None => {
            println!("ds-tunnel: not running");
            let _ = std::io::stdout().flush();
            // Exit code 3 lets scripts distinguish "not running" from errors (exit 1).
            std::process::exit(3);
        }
    };

    let state = response
        .state
        .context("daemon status response did not include state")?;
    let stats = response.stats.unwrap_or_default();
    let uptime = response.uptime_secs.unwrap_or(0);

    println!(
        "ds-tunnel: running (pid {}, uptime {})",
        state.pid,
        humanize_uptime(uptime)
    );
    if state.status != "running" {
        println!("  status:   {}", state.status);
    }

    let config_path = if state.config_path.trim().is_empty() {
        paths.config_file.display().to_string()
    } else {
        state.config_path.clone()
    };
    println!("  config:   {config_path}");

    let listen_host = &state.config.listen_host;
    let listen = if listen_host.contains(':') && !listen_host.starts_with('[') {
        format!("[{listen_host}]:{}", state.config.listen_port)
    } else {
        format!("{listen_host}:{}", state.config.listen_port)
    };
    let proxy_pid = state
        .proxy
        .pid
        .map(|pid| format!(" (pid {pid})"))
        .unwrap_or_default();
    println!(
        "  proxy:    {}{}, {} -> {}, requests total={} failed={} active={}",
        if state.proxy.running {
            "running"
        } else {
            "stopped"
        },
        proxy_pid,
        listen,
        state.config.target,
        stats.requests_total,
        stats.requests_failed,
        stats.active_requests
    );
    if let Some(err) = &state.proxy.last_error {
        println!("            last error: {err}");
    }

    let ssh_pid = state
        .tunnel
        .pid
        .map(|pid| pid.to_string())
        .unwrap_or_else(|| "-".to_string());
    println!(
        "  tunnel:   {}, ssh pid={}, restarts={}",
        if state.tunnel.running {
            "running"
        } else {
            "stopped"
        },
        ssh_pid,
        state.tunnel.restarts
    );
    println!("            ssh: {}", state.config.ssh_command_preview());
    if let Some(err) = &state.tunnel.last_error {
        println!("            last error: {err}");
    }

    println!(
        "  log:      {} (follow with: ds-tunnel logs -f)",
        paths.log_file.display()
    );
    Ok(())
}

async fn do_logs(paths: &AppPaths, lines: usize, follow: bool) -> Result<()> {
    if !paths.log_file.exists() {
        println!("ds-tunnel: no log file at {}", paths.log_file.display());
        return Ok(());
    }

    let mut stdout = std::io::stdout();
    for line in crate::logging::tail_lines(&paths.log_file, lines) {
        println!("{line}");
    }
    let _ = stdout.flush();

    if !follow {
        return Ok(());
    }

    // Follow from the current end of the file, handling truncation/rotation.
    let mut offset = fs::metadata(&paths.log_file).map(|m| m.len()).unwrap_or(0);
    let mut ctrl_c = Box::pin(tokio::signal::ctrl_c());
    loop {
        tokio::select! {
            _ = &mut ctrl_c => break,
            _ = sleep(Duration::from_millis(300)) => {}
        }

        let len = match fs::metadata(&paths.log_file) {
            Ok(meta) => meta.len(),
            Err(_) => continue,
        };
        if len < offset {
            println!("ds-tunnel: log file was rotated or truncated; following from start");
            let _ = stdout.flush();
            offset = 0;
        }
        if len <= offset {
            continue;
        }

        let mut file = match fs::File::open(&paths.log_file) {
            Ok(file) => file,
            Err(_) => continue,
        };
        if file.seek(SeekFrom::Start(offset)).is_err() {
            continue;
        }
        let to_read = (len - offset).min(1024 * 1024) as usize;
        let mut buf = vec![0u8; to_read];
        match file.read(&mut buf) {
            Ok(n) if n > 0 => {
                let text = String::from_utf8_lossy(&buf[..n]);
                print!("{text}");
                let _ = stdout.flush();
                offset += n as u64;
            }
            _ => {}
        }
    }
    Ok(())
}

fn do_service(paths: &AppPaths, action: ServiceAction) -> Result<()> {
    let unit_path = systemd_unit_path()?;
    match action {
        ServiceAction::Install => {
            let content = systemd_unit_content(paths)?;
            if let Some(dir) = unit_path.parent() {
                fs::create_dir_all(dir).with_context(|| {
                    format!("failed to create systemd user directory {}", dir.display())
                })?;
            }
            fs::write(&unit_path, content)
                .with_context(|| format!("failed to write {}", unit_path.display()))?;
            fs::set_permissions(&unit_path, fs::Permissions::from_mode(0o644))
                .with_context(|| format!("failed to chmod {}", unit_path.display()))?;

            println!(
                "ds-tunnel: installed systemd user unit at {}",
                unit_path.display()
            );
            println!();
            println!("Enable and start it with:");
            println!("  systemctl --user daemon-reload && systemctl --user enable --now ds-tunnel");
            println!();
            println!("View logs with:");
            println!("  journalctl --user -u ds-tunnel -f");
            println!("(or, for a daemon started via `ds-tunnel start`, use: ds-tunnel logs -f)");
            Ok(())
        }
        ServiceAction::Uninstall => {
            if unit_path.exists() {
                fs::remove_file(&unit_path)
                    .with_context(|| format!("failed to remove {}", unit_path.display()))?;
                println!("ds-tunnel: removed {}", unit_path.display());
            } else {
                println!("ds-tunnel: no unit file at {}", unit_path.display());
            }
            println!("Disable/stop it with: systemctl --user disable --now ds-tunnel");
            println!("Then reload with: systemctl --user daemon-reload");
            Ok(())
        }
        ServiceAction::Print => {
            let content = systemd_unit_content(paths)?;
            print!("{content}");
            let _ = std::io::stdout().flush();
            Ok(())
        }
    }
}

fn systemd_unit_path() -> Result<PathBuf> {
    let base = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|v| !v.is_empty())
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var_os("HOME")
                .filter(|v| !v.is_empty())
                .map(|home| PathBuf::from(home).join(".config"))
        })
        .context("neither XDG_CONFIG_HOME nor HOME is set")?;
    Ok(base.join("systemd").join("user").join("ds-tunnel.service"))
}

fn systemd_unit_content(paths: &AppPaths) -> Result<String> {
    let exe = absolute_path(
        &std::env::current_exe().context("failed to determine current executable")?,
    )?;
    let config = absolute_path(&paths.config_file)?;
    let exe = systemd_quote_arg(&exe.to_string_lossy());
    let config = systemd_quote_arg(&config.to_string_lossy());
    Ok(format!(
        "[Unit]\n\
         Description=ds-tunnel reverse tunnel and DeepSeek proxy\n\
         After=network-online.target\n\
         Wants=network-online.target\n\
         \n\
         [Service]\n\
         Type=simple\n\
         ExecStart={exe} --config {config} run\n\
         Restart=on-failure\n\
         RestartSec=3\n\
         \n\
         [Install]\n\
         WantedBy=default.target\n"
    ))
}

fn systemd_quote_arg(arg: &str) -> String {
    if arg
        .chars()
        .any(|c| c.is_whitespace() || c == '"' || c == '\\' || c == '\'')
    {
        let mut out = String::with_capacity(arg.len() + 2);
        out.push('"');
        for c in arg.chars() {
            if c == '"' || c == '\\' {
                out.push('\\');
            }
            out.push(c);
        }
        out.push('"');
        out
    } else {
        arg.to_string()
    }
}

fn format_log_tail(paths: &AppPaths, n: usize) -> String {
    let lines = crate::logging::tail_lines(&paths.log_file, n);
    if lines.is_empty() {
        format!(
            "--- no log output yet at {} ---",
            paths.log_file.display()
        )
    } else {
        format!(
            "--- last {} line(s) of {} ---\n{}",
            lines.len(),
            paths.log_file.display(),
            lines.join("\n")
        )
    }
}

fn humanize_uptime(secs: u64) -> String {
    let days = secs / 86_400;
    let hours = (secs % 86_400) / 3_600;
    let minutes = (secs % 3_600) / 60;
    let seconds = secs % 60;
    if days > 0 {
        format!("{days}d {hours}h {minutes}m {seconds}s")
    } else if hours > 0 {
        format!("{hours}h {minutes}m {seconds}s")
    } else if minutes > 0 {
        format!("{minutes}m {seconds}s")
    } else {
        format!("{seconds}s")
    }
}
