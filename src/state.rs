use crate::config::Config;
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

pub type SharedState = Arc<StateStore>;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ComponentState {
    pub running: bool,
    pub pid: Option<u32>,
    pub restarts: u64,
    pub since: Option<String>,
    pub last_error: Option<String>,
    #[serde(default)]
    pub detail: Option<String>,
}

impl Default for ComponentState {
    fn default() -> Self {
        Self {
            running: false,
            pid: None,
            restarts: 0,
            since: None,
            last_error: None,
            detail: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeState {
    pub pid: u32,
    pub started_at: String,
    /// "starting" | "running" | "stopping" | "stopped"
    pub status: String,
    pub config_path: String,
    pub config: Config,
    pub proxy: ComponentState,
    pub tunnel: ComponentState,
}

impl RuntimeState {
    pub fn new(pid: u32, config_path: String, config: Config) -> Self {
        Self {
            pid,
            started_at: crate::state::now_rfc3339(),
            status: "starting".to_string(),
            config_path,
            config,
            proxy: ComponentState::default(),
            tunnel: ComponentState::default(),
        }
    }
}

pub fn now_rfc3339() -> String {
    chrono::Local::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, false)
}

/// Atomically updated, persisted daemon state.
pub struct StateStore {
    path: PathBuf,
    inner: Mutex<RuntimeState>,
}

impl StateStore {
    pub fn new(path: PathBuf, initial: RuntimeState) -> Result<Arc<Self>> {
        let store = Arc::new(Self {
            path,
            inner: Mutex::new(initial),
        });
        store.persist_snapshot()?;
        Ok(store)
    }

    pub fn snapshot(&self) -> RuntimeState {
        self.inner.lock().expect("state lock poisoned").clone()
    }

    pub fn update<F>(&self, f: F)
    where
        F: FnOnce(&mut RuntimeState),
    {
        // Hold the lock across the atomic temp-file write + rename so concurrent
        // supervisors cannot overwrite/remove the same temporary file.
        let mut guard = self.inner.lock().expect("state lock poisoned");
        f(&mut guard);
        if let Err(err) = persist_to(&self.path, &guard) {
            crate::logging::warn(format!("failed to persist state: {err:#}"));
        }
    }

    fn persist_snapshot(&self) -> Result<()> {
        let snapshot = self.snapshot();
        persist_to(&self.path, &snapshot)
    }
}

fn persist_to(path: &Path, state: &RuntimeState) -> Result<()> {
    let data = serde_json::to_vec_pretty(state)?;
    let tmp = path.with_extension("json.tmp");
    fs::write(&tmp, &data).with_context(|| format!("failed to write {}", tmp.display()))?;
    let _ = fs::set_permissions(&tmp, fs::Permissions::from_mode(0o600));
    fs::rename(&tmp, path).with_context(|| format!("failed to rename {}", tmp.display()))?;
    Ok(())
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct StatsSnapshot {
    pub requests_total: u64,
    pub requests_failed: u64,
    pub active_requests: u64,
}

#[derive(Default)]
pub struct ProxyStats {
    pub requests_total: AtomicU64,
    pub requests_failed: AtomicU64,
    pub active_requests: AtomicU64,
}

impl ProxyStats {
    pub fn snapshot(&self) -> StatsSnapshot {
        StatsSnapshot {
            requests_total: self.requests_total.load(Ordering::Relaxed),
            requests_failed: self.requests_failed.load(Ordering::Relaxed),
            active_requests: self.active_requests.load(Ordering::Relaxed),
        }
    }

    pub fn inc_total(&self) {
        self.requests_total.fetch_add(1, Ordering::Relaxed);
    }

    pub fn inc_failed(&self) {
        self.requests_failed.fetch_add(1, Ordering::Relaxed);
    }

    /// RAII guard tracking an in-flight request.
    pub fn begin_active(self: &Arc<Self>) -> ActiveGuard {
        self.active_requests.fetch_add(1, Ordering::Relaxed);
        ActiveGuard {
            stats: Arc::clone(self),
        }
    }
}

pub struct ActiveGuard {
    stats: Arc<ProxyStats>,
}

impl Drop for ActiveGuard {
    fn drop(&mut self) {
        self.stats.active_requests.fetch_sub(1, Ordering::Relaxed);
    }
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "cmd", rename_all = "snake_case")]
pub enum ControlRequest {
    Status,
    Stop,
    Ping,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ControlResponse {
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub state: Option<RuntimeState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stats: Option<StatsSnapshot>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub uptime_secs: Option<u64>,
}

impl ControlResponse {
    pub fn ok_message(msg: impl Into<String>) -> Self {
        Self {
            ok: true,
            error: None,
            message: Some(msg.into()),
            state: None,
            stats: None,
            uptime_secs: None,
        }
    }

    pub fn status(state: RuntimeState, stats: StatsSnapshot, uptime_secs: u64) -> Self {
        Self {
            ok: true,
            error: None,
            message: None,
            state: Some(state),
            stats: Some(stats),
            uptime_secs: Some(uptime_secs),
        }
    }

    pub fn error(msg: impl Into<String>) -> Self {
        Self {
            ok: false,
            error: Some(msg.into()),
            message: None,
            state: None,
            stats: None,
            uptime_secs: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    fn temp_state_dir(tag: &str) -> PathBuf {
        let dir = std::env::temp_dir().join(format!(
            "ds-tunnel-test-{}-{}-{}",
            tag,
            std::process::id(),
            now_rfc3339().replace(':', "-")
        ));
        fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[test]
    fn state_store_persists_updates() {
        let dir = temp_state_dir("persist");
        let path = dir.join("state.json");
        let cfg = Config::default();
        let store = StateStore::new(
            path.clone(),
            RuntimeState::new(std::process::id(), "/tmp/config.toml".to_string(), cfg),
        )
        .unwrap();
        store.update(|s| {
            s.status = "running".to_string();
            s.proxy.running = true;
            s.proxy.restarts = 3;
        });

        let snapshot = store.snapshot();
        assert_eq!(snapshot.status, "running");
        assert!(snapshot.proxy.running);
        assert_eq!(snapshot.proxy.restarts, 3);

        let persisted: RuntimeState =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(persisted.proxy.restarts, 3);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_state_updates_do_not_corrupt_file() {
        let dir = temp_state_dir("concurrent");
        let path = dir.join("state.json");
        let store = StateStore::new(
            path.clone(),
            RuntimeState::new(
                std::process::id(),
                "/tmp/config.toml".to_string(),
                Config::default(),
            ),
        )
        .unwrap();

        let mut handles = Vec::new();
        for _ in 0..8 {
            let s = Arc::clone(&store);
            handles.push(std::thread::spawn(move || {
                for _ in 0..25 {
                    s.update(|st| {
                        st.tunnel.restarts += 1;
                    });
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        assert_eq!(store.snapshot().tunnel.restarts, 200);
        let persisted: RuntimeState =
            serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
        assert_eq!(persisted.tunnel.restarts, 200);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn proxy_stats_track_active_requests() {
        let stats = Arc::new(ProxyStats::default());
        stats.inc_total();
        {
            let _guard = stats.begin_active();
            assert_eq!(stats.snapshot().active_requests, 1);
        }
        assert_eq!(stats.snapshot().active_requests, 0);
        stats.inc_failed();
        let snap = stats.snapshot();
        assert_eq!(snap.requests_total, 1);
        assert_eq!(snap.requests_failed, 1);
    }

    #[test]
    fn control_protocol_roundtrips() {
        let req: ControlRequest = serde_json::from_str(r#"{"cmd":"status"}"#).unwrap();
        assert!(matches!(req, ControlRequest::Status));
        let resp = ControlResponse::ok_message("pong");
        let json = serde_json::to_string(&resp).unwrap();
        assert!(json.contains(r#""ok":true"#));
        assert!(json.contains(r#""message":"pong""#));
    }
}
