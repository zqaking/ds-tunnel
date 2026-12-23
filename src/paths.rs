use anyhow::{Context, Result};
use std::fs;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone)]
pub struct AppPaths {
    pub config_file: PathBuf,
    pub state_dir: PathBuf,
    pub state_file: PathBuf,
    pub socket_file: PathBuf,
    pub log_file: PathBuf,
}

impl AppPaths {
    pub fn resolve(config_override: Option<&Path>) -> Result<Self> {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .context("HOME environment variable is not set")?;

        let config_dir = std::env::var_os("XDG_CONFIG_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".config"));

        let state_base = std::env::var_os("XDG_STATE_HOME")
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| home.join(".local/state"));

        let state_dir = state_base.join("ds-tunnel");

        let config_file = if let Some(p) = config_override {
            p.to_path_buf()
        } else if let Some(p) = std::env::var_os("DS_TUNNEL_CONFIG").filter(|v| !v.is_empty()) {
            PathBuf::from(p)
        } else {
            config_dir.join("ds-tunnel").join("config.toml")
        };

        let state_file = state_dir.join("state.json");
        let socket_file = state_dir.join("control.sock");
        let log_file = state_dir.join("daemon.log");

        Ok(Self {
            config_file,
            state_dir,
            state_file,
            socket_file,
            log_file,
        })
    }

    pub fn ensure_state_dir(&self) -> Result<()> {
        fs::create_dir_all(&self.state_dir).with_context(|| {
            format!(
                "failed to create state directory {}",
                self.state_dir.display()
            )
        })?;
        let _ = fs::set_permissions(&self.state_dir, fs::Permissions::from_mode(0o700));
        Ok(())
    }

    /// Rotate a log file if it grows past `max_bytes`.
    pub fn rotate_log_if_needed(path: &Path, max_bytes: u64) {
        if let Ok(meta) = fs::metadata(path) {
            if meta.len() > max_bytes {
                let rotated = path.with_extension("log.1");
                let _ = fs::rename(path, rotated);
            }
        }
    }
}
