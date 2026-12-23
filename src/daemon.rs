use crate::config::Config;
use crate::logging::{error, info, warn};
use crate::paths::AppPaths;
use crate::proxy;
use crate::state::{
    ControlRequest, ControlResponse, ProxyStats, RuntimeState, SharedState, StateStore,
};
use crate::tunnel;
use anyhow::{bail, Context, Result};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{
    AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader,
};
use tokio::net::{UnixListener, UnixStream};
use tokio_util::sync::CancellationToken;

const MAX_REQUEST_LINE_BYTES: usize = 64 * 1024;
const CONTROL_TIMEOUT: Duration = Duration::from_secs(5);
const PROBE_TIMEOUT: Duration = Duration::from_secs(1);
const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);

/// Run the long-lived daemon (foreground). Writes state/control socket/logs and
/// supervises both the proxy and the SSH tunnel until SIGTERM/SIGINT or control Stop.
pub async fn run_daemon(cfg: Config, paths: AppPaths) -> Result<()> {
    paths.ensure_state_dir()?;

    // Singleton check: if the control socket exists, probe it. A live daemon
    // answers ping; otherwise the socket file is stale and can be removed.
    if paths.socket_file.exists() {
        if probe_control_socket(&paths.socket_file).await {
            bail!(
                "ds-tunnel daemon is already running (control socket {} answered ping)",
                paths.socket_file.display()
            );
        }
        match fs::remove_file(&paths.socket_file) {
            Ok(()) => warn(format!(
                "removed stale control socket {}",
                paths.socket_file.display()
            )),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                return Err(err).with_context(|| {
                    format!(
                        "failed to remove stale control socket {}",
                        paths.socket_file.display()
                    )
                });
            }
        }
    }

    let listener = UnixListener::bind(&paths.socket_file).with_context(|| {
        format!(
            "failed to bind control socket {}",
            paths.socket_file.display()
        )
    })?;

    if let Err(err) = fs::set_permissions(&paths.socket_file, fs::Permissions::from_mode(0o600)) {
        let _ = fs::remove_file(&paths.socket_file);
        return Err(err).with_context(|| {
            format!(
                "failed to set permissions on control socket {}",
                paths.socket_file.display()
            )
        });
    }

    // Register signal handlers before starting supervisors/control loop.
    let mut sigterm = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
    {
        Ok(stream) => stream,
        Err(err) => {
            let _ = fs::remove_file(&paths.socket_file);
            return Err(err).context("failed to register SIGTERM handler");
        }
    };
    let mut sigint = match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
    {
        Ok(stream) => stream,
        Err(err) => {
            let _ = fs::remove_file(&paths.socket_file);
            return Err(err).context("failed to register SIGINT handler");
        }
    };

    let state = match StateStore::new(
        paths.state_file.clone(),
        RuntimeState::new(
            std::process::id(),
            paths.config_file.display().to_string(),
            cfg.clone(),
        ),
    ) {
        Ok(store) => store,
        Err(err) => {
            let _ = fs::remove_file(&paths.socket_file);
            return Err(err).context("failed to initialize state store");
        }
    };
    state.update(|s| {
        s.status = "running".to_string();
    });

    info(format!(
        "ds-tunnel daemon started (pid {}, socket {}, config {})",
        std::process::id(),
        paths.socket_file.display(),
        paths.config_file.display()
    ));

    let stats = Arc::new(ProxyStats::default());
    let cancel = CancellationToken::new();

    let mut proxy_handle = tokio::spawn(proxy::supervise_proxy(
        cfg.clone(),
        cancel.clone(),
        stats.clone(),
        state.clone(),
    ));
    let mut tunnel_handle = tokio::spawn(tunnel::supervise_tunnel(
        cfg.clone(),
        cancel.clone(),
        state.clone(),
    ));

    let signal_cancel = cancel.clone();
    let signal_task = tokio::spawn(async move {
        tokio::select! {
            _ = sigterm.recv() => info("received SIGTERM"),
            _ = sigint.recv() => info("received SIGINT"),
        }
        signal_cancel.cancel();
    });

    // Accept control connections until shutdown is requested.
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => break,
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _addr)) => {
                        let conn_state = state.clone();
                        let conn_stats = stats.clone();
                        let conn_cancel = cancel.clone();
                        tokio::spawn(async move {
                            if let Err(err) = handle_connection(
                                stream,
                                conn_state,
                                conn_stats,
                                conn_cancel,
                            )
                            .await
                            {
                                warn(format!("control connection error: {err:#}"));
                            }
                        });
                    }
                    Err(err) => {
                        error(format!("control socket accept error: {err}"));
                        tokio::time::sleep(Duration::from_millis(100)).await;
                    }
                }
            }
        }
    }

    info("shutting down");
    state.update(|s| {
        s.status = "stopping".to_string();
        s.proxy.running = false;
        s.tunnel.running = false;
    });

    cancel.cancel();
    signal_task.abort();

    let joined = tokio::time::timeout(SHUTDOWN_TIMEOUT, async {
        let _ = (&mut proxy_handle).await;
        let _ = (&mut tunnel_handle).await;
    })
    .await;

    if joined.is_err() {
        warn("supervisors did not exit within shutdown timeout; aborting");
        proxy_handle.abort();
        tunnel_handle.abort();
        let _ = tokio::time::timeout(Duration::from_secs(1), &mut proxy_handle).await;
        let _ = tokio::time::timeout(Duration::from_secs(1), &mut tunnel_handle).await;
    }

    state.update(|s| {
        s.status = "stopped".to_string();
        s.proxy.running = false;
        s.tunnel.running = false;
    });

    if let Err(err) = fs::remove_file(&paths.socket_file) {
        if err.kind() != std::io::ErrorKind::NotFound {
            warn(format!(
                "failed to remove control socket {}: {err}",
                paths.socket_file.display()
            ));
        }
    }
    if let Err(err) = fs::remove_file(&paths.state_file) {
        if err.kind() != std::io::ErrorKind::NotFound {
            warn(format!(
                "failed to remove state file {}: {err}",
                paths.state_file.display()
            ));
        }
    }

    info("daemon stopped");
    Ok(())
}

/// Return true if a daemon is listening on `socket_file` and answers a ping.
async fn probe_control_socket(socket_file: &Path) -> bool {
    let probe = async {
        let mut stream = UnixStream::connect(socket_file).await.ok()?;
        stream
            .write_all(b"{\"cmd\":\"ping\"}\n")
            .await
            .ok()?;
        stream.flush().await.ok()?;

        let mut reader = BufReader::new(stream);
        let line = read_limited_line(&mut reader, MAX_REQUEST_LINE_BYTES)
            .await
            .ok()??;
        serde_json::from_slice::<ControlResponse>(&line).ok()
    };

    matches!(
        tokio::time::timeout(PROBE_TIMEOUT, probe).await,
        Ok(Some(_))
    )
}

async fn handle_connection(
    stream: UnixStream,
    state: SharedState,
    stats: Arc<ProxyStats>,
    cancel: CancellationToken,
) -> Result<()> {
    let (reader, mut writer) = stream.into_split();
    let mut reader = BufReader::new(reader);

    let read = tokio::time::timeout(
        CONTROL_TIMEOUT,
        read_limited_line(&mut reader, MAX_REQUEST_LINE_BYTES),
    )
    .await;

    let line = match read {
        Ok(Ok(Some(line))) => line,
        Ok(Ok(None)) => return Ok(()),
        Ok(Err(err)) => {
            let resp = ControlResponse::error(format!("failed to read request: {err}"));
            let _ = write_control_response(&mut writer, &resp).await;
            return Ok(());
        }
        Err(_) => {
            let resp = ControlResponse::error("timed out reading request");
            let _ = write_control_response(&mut writer, &resp).await;
            return Ok(());
        }
    };

    let request: ControlRequest = match serde_json::from_slice(&line) {
        Ok(req) => req,
        Err(err) => {
            let resp = ControlResponse::error(format!("invalid request: {err}"));
            let _ = write_control_response(&mut writer, &resp).await;
            return Ok(());
        }
    };

    match request {
        ControlRequest::Ping => {
            write_control_response(&mut writer, &ControlResponse::ok_message("pong")).await?;
        }
        ControlRequest::Status => {
            let snapshot = state.snapshot();
            let uptime = uptime_secs(&snapshot.started_at);
            let resp = ControlResponse::status(snapshot, stats.snapshot(), uptime);
            write_control_response(&mut writer, &resp).await?;
        }
        ControlRequest::Stop => {
            // Write/flush the response before triggering cancellation so the
            // client reliably sees "stopping" before the daemon exits.
            let resp = ControlResponse::ok_message("stopping");
            if let Err(err) = write_control_response(&mut writer, &resp).await {
                warn(format!("failed to write stop response: {err:#}"));
            }
            info("stop requested via control socket");
            cancel.cancel();
        }
    }

    Ok(())
}

async fn read_limited_line<R>(reader: &mut R, limit: usize) -> std::io::Result<Option<Vec<u8>>>
where
    R: AsyncBufRead + Unpin,
{
    let mut buf = Vec::new();
    let mut limited = (&mut *reader).take((limit + 1) as u64);
    let n = limited.read_until(b'\n', &mut buf).await?;
    if n == 0 {
        return Ok(None);
    }
    if buf.len() > limit {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "control request line too long",
        ));
    }
    Ok(Some(buf))
}

async fn write_control_response<W>(writer: &mut W, resp: &ControlResponse) -> Result<()>
where
    W: AsyncWrite + Unpin,
{
    let mut payload = serde_json::to_vec(resp).context("failed to serialize control response")?;
    payload.push(b'\n');

    tokio::time::timeout(CONTROL_TIMEOUT, async {
        writer.write_all(&payload).await?;
        writer.flush().await?;
        Ok::<(), std::io::Error>(())
    })
    .await
    .context("timed out writing control response")?
    .context("failed to write control response")?;

    Ok(())
}

fn uptime_secs(started_at: &str) -> u64 {
    match chrono::DateTime::parse_from_rfc3339(started_at) {
        Ok(dt) => {
            let started_ms = dt.timestamp_millis();
            let now_ms = chrono::Utc::now().timestamp_millis();
            ((now_ms - started_ms) / 1000).max(0) as u64
        }
        Err(_) => 0,
    }
}
