use crate::config::Config;
use crate::logging;
use crate::state::{now_rfc3339, SharedState};
use std::collections::VecDeque;
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, AsyncRead, BufReader};
use tokio::process::{Child, Command};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

/// Number of trailing stderr lines kept for error reporting.
const MAX_STDERR_LINES: usize = 5;
/// A run lasting at least this long is considered healthy and resets backoff.
const HEALTHY_RUN_SECS: u64 = 30;
/// How long to wait after `kill` before forcing termination / aborting readers.
const KILL_TIMEOUT_SECS: u64 = 5;
/// Grace period for reader tasks to drain after the ssh child exits.
const READER_DRAIN_TIMEOUT_MS: u64 = 1000;

/// Supervise the OpenSSH reverse tunnel: respawn with exponential backoff until cancelled.
pub async fn supervise_tunnel(cfg: Config, cancel: CancellationToken, state: SharedState) {
    let cap = cfg.max_backoff_secs.max(1);
    let mut backoff_secs: u64 = 1;

    loop {
        if cancel.is_cancelled() {
            break;
        }

        let args = cfg.ssh_args();
        let preview = cfg.ssh_command_preview();
        let spawn_started = Instant::now();

        let spawn_result = Command::new("ssh")
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true)
            .spawn();

        let mut child: Child = match spawn_result {
            Ok(child) => child,
            Err(err) => {
                let msg = format!("failed to spawn ssh: {err}");
                logging::error(format!("tunnel start failed: {msg}"));
                state.update(|s| {
                    s.tunnel.running = false;
                    s.tunnel.pid = None;
                    s.tunnel.detail = None;
                    s.tunnel.last_error = Some(msg);
                    s.tunnel.restarts = s.tunnel.restarts.saturating_add(1);
                });

                if wait_backoff(&mut backoff_secs, cap, spawn_started, &cancel).await {
                    logging::info("tunnel stopped");
                    break;
                }
                continue;
            }
        };

        let run_started = Instant::now();
        let pid = child.id();
        let stderr_tail: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(VecDeque::new()));
        let mut readers: Vec<JoinHandle<()>> = Vec::new();

        if let Some(stdout) = child.stdout.take() {
            readers.push(tokio::spawn(pump_lines(
                stdout,
                "[ssh]",
                false,
                Arc::clone(&stderr_tail),
            )));
        }
        if let Some(stderr) = child.stderr.take() {
            readers.push(tokio::spawn(pump_lines(
                stderr,
                "[ssh:err]",
                true,
                Arc::clone(&stderr_tail),
            )));
        }

        state.update(|s| {
            s.tunnel.running = true;
            s.tunnel.pid = pid;
            s.tunnel.since = Some(now_rfc3339());
            s.tunnel.last_error = None;
            s.tunnel.detail = Some(preview);
        });
        let pid_label = pid
            .map(|p| p.to_string())
            .unwrap_or_else(|| "unknown".to_string());
        logging::info(format!("tunnel started (pid {pid_label})"));

        // Wait for either the child to exit or shutdown to be requested.
        let wait_result = tokio::select! {
            biased;
            _ = cancel.cancelled() => None,
            res = child.wait() => Some(res),
        };

        match wait_result {
            None => {
                // Cancellation requested: ask ssh to exit, then reap it.
                // An error here is harmless (e.g. process exited between select and kill).
                let _ = child.start_kill();
                match tokio::time::timeout(
                    Duration::from_secs(KILL_TIMEOUT_SECS),
                    child.wait(),
                )
                .await
                {
                    Ok(Ok(_)) => {}
                    Ok(Err(err)) => {
                        logging::warn(format!("failed to reap ssh process: {err}"));
                    }
                    Err(_) => {
                        logging::warn("ssh did not exit after kill; forcing termination");
                        if let Err(err) = child.kill().await {
                            logging::warn(format!("failed to force-kill ssh process: {err}"));
                        }
                    }
                }

                stop_readers(&mut readers).await;
                state.update(|s| {
                    s.tunnel.running = false;
                    s.tunnel.pid = None;
                    s.tunnel.detail = None;
                });
                logging::info("tunnel stopped");
                break;
            }
            Some(result) => {
                // Give reader tasks a brief chance to flush remaining stderr
                // (often the most useful error line) before aborting them.
                stop_readers(&mut readers).await;

                let status_text = match result {
                    Ok(status) => match status.code() {
                        Some(code) => format!("ssh exited with code {code}"),
                        None => format!("ssh terminated by signal ({status})"),
                    },
                    Err(err) => format!("ssh wait failed: {err}"),
                };
                let last_line = last_stderr_line(&stderr_tail);
                let last_error = match &last_line {
                    Some(line) => format!("{status_text}: {line}"),
                    None => status_text.clone(),
                };

                match &last_line {
                    Some(line) => logging::warn(format!(
                        "tunnel exited: {status_text}; last stderr: {line}"
                    )),
                    None => logging::warn(format!("tunnel exited: {status_text}")),
                }

                state.update(|s| {
                    s.tunnel.running = false;
                    s.tunnel.pid = None;
                    s.tunnel.detail = None;
                    s.tunnel.last_error = Some(last_error);
                    s.tunnel.restarts = s.tunnel.restarts.saturating_add(1);
                });

                if wait_backoff(&mut backoff_secs, cap, run_started, &cancel).await {
                    logging::info("tunnel stopped");
                    break;
                }
            }
        }
    }
}

/// Log and sleep for the next reconnect delay. Returns `true` if cancelled during the wait.
async fn wait_backoff(
    backoff_secs: &mut u64,
    cap: u64,
    run_started: Instant,
    cancel: &CancellationToken,
) -> bool {
    // A long-lived connection that later drops should reconnect quickly.
    if run_started.elapsed() >= Duration::from_secs(HEALTHY_RUN_SECS) {
        *backoff_secs = 1;
    }

    let delay = (*backoff_secs).min(cap);
    logging::warn(format!("retrying ssh tunnel in {delay}s"));

    let cancelled = tokio::select! {
        _ = tokio::time::sleep(Duration::from_secs(delay)) => false,
        _ = cancel.cancelled() => true,
    };
    if cancelled {
        return true;
    }

    *backoff_secs = delay.saturating_mul(2).min(cap);
    false
}

/// Read lines from a child stream, log them, and remember the latest stderr lines.
async fn pump_lines<R>(
    reader: R,
    prefix: &'static str,
    is_stderr: bool,
    stderr_tail: Arc<Mutex<VecDeque<String>>>,
) where
    R: AsyncRead + Unpin,
{
    let mut lines = BufReader::new(reader).lines();
    loop {
        let line = match lines.next_line().await {
            Ok(Some(line)) => line,
            Ok(None) => break,
            Err(_) => break,
        };
        let line = line.trim_end_matches('\r');
        if line.trim().is_empty() {
            continue;
        }

        if is_stderr {
            record_stderr_line(&stderr_tail, line.trim());
            logging::warn(format!("{prefix} {line}"));
        } else {
            logging::info(format!("{prefix} {line}"));
        }
    }
}

fn record_stderr_line(tail: &Arc<Mutex<VecDeque<String>>>, line: &str) {
    let mut guard = tail.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    if guard.len() >= MAX_STDERR_LINES {
        guard.pop_front();
    }
    guard.push_back(line.to_string());
}

fn last_stderr_line(tail: &Arc<Mutex<VecDeque<String>>>) -> Option<String> {
    let guard = tail.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
    guard.back().cloned()
}

/// Wait briefly for reader tasks to finish, then abort any that are still running.
async fn stop_readers(handles: &mut Vec<JoinHandle<()>>) {
    let grace = Duration::from_millis(READER_DRAIN_TIMEOUT_MS);
    for mut handle in handles.drain(..) {
        match tokio::time::timeout(grace, &mut handle).await {
            Ok(_) => {}
            Err(_) => {
                handle.abort();
                let _ = handle.await;
            }
        }
    }
}
