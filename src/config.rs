use anyhow::{bail, Context, Result};
use serde::{Deserialize, Serialize};
use std::fs;
use std::path::Path;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(default)]
pub struct Config {
    /// Local reverse proxy listen address.
    pub listen_host: String,
    pub listen_port: u16,
    /// Upstream origin all proxied requests are forwarded to.
    pub target: String,

    /// Remote side address/port where sshd exposes the reverse tunnel.
    pub remote_bind_host: String,
    pub remote_port: u16,

    /// SSH destination, e.g. `user@your-server` or a ~/.ssh/config Host alias.
    pub ssh_host: String,
    pub ssh_port: u16,
    pub ssh_identity_file: Option<String>,
    pub ssh_extra_args: Vec<String>,

    pub ssh_connect_timeout_secs: u64,
    pub ssh_server_alive_interval_secs: u64,
    pub ssh_server_alive_count_max: u32,

    /// Maximum reconnect backoff in seconds.
    pub max_backoff_secs: u64,

    /// Log one line per proxied request.
    pub log_requests: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            listen_host: "127.0.0.1".to_string(),
            listen_port: 9000,
            target: "https://api.deepseek.com".to_string(),
            remote_bind_host: "127.0.0.1".to_string(),
            remote_port: 18900,
            ssh_host: "user@your-server".to_string(),
            ssh_port: 22,
            ssh_identity_file: None,
            ssh_extra_args: Vec::new(),
            ssh_connect_timeout_secs: 10,
            ssh_server_alive_interval_secs: 15,
            ssh_server_alive_count_max: 3,
            max_backoff_secs: 30,
            log_requests: true,
        }
    }
}

impl Config {
    /// Load config from `path`; missing file means built-in defaults.
    pub fn load(path: &Path) -> Result<Self> {
        let cfg = if path.exists() {
            let text = fs::read_to_string(path)
                .with_context(|| format!("failed to read config {}", path.display()))?;
            toml::from_str::<Config>(&text)
                .with_context(|| format!("failed to parse config {}", path.display()))?
        } else {
            Config::default()
        };
        cfg.validate()?;
        Ok(cfg)
    }

    pub fn validate(&self) -> Result<()> {
        if self.listen_host.trim().is_empty() {
            bail!("listen_host must not be empty");
        }
        if self.listen_port == 0 {
            bail!("listen_port must not be 0");
        }
        if self.remote_bind_host.trim().is_empty() {
            bail!("remote_bind_host must not be empty");
        }
        if self.remote_port == 0 {
            bail!("remote_port must not be 0");
        }
        if self.ssh_host.trim().is_empty() {
            bail!("ssh_host must not be empty");
        }
        if self.ssh_port == 0 {
            bail!("ssh_port must not be 0");
        }
        let target = self.target.trim();
        if !(target.starts_with("https://") || target.starts_with("http://")) {
            bail!("target must start with http:// or https://");
        }
        if target.parse::<hyper::Uri>().is_err() {
            bail!("target is not a valid URI: {}", self.target);
        }
        if self.ssh_connect_timeout_secs == 0 {
            bail!("ssh_connect_timeout_secs must be > 0");
        }
        if self.ssh_server_alive_interval_secs == 0 {
            bail!("ssh_server_alive_interval_secs must be > 0");
        }
        if self.ssh_server_alive_count_max == 0 {
            bail!("ssh_server_alive_count_max must be > 0");
        }
        if self.max_backoff_secs == 0 {
            bail!("max_backoff_secs must be > 0");
        }
        Ok(())
    }

    /// Host that the local proxy is reachable on from this machine (for `ssh -R`).
    pub fn local_forward_host(&self) -> &str {
        match self.listen_host.as_str() {
            "0.0.0.0" | "::" | "[::]" => "127.0.0.1",
            other => other,
        }
    }

    pub fn target_base(&self) -> &str {
        self.target.trim_end_matches('/')
    }

    /// Value for `ssh -R`.
    pub fn ssh_forward_spec(&self) -> String {
        format!(
            "{}:{}:{}:{}",
            self.remote_bind_host,
            self.remote_port,
            self.local_forward_host(),
            self.listen_port
        )
    }

    /// Full OpenSSH argument list (without the `ssh` program name).
    pub fn ssh_args(&self) -> Vec<String> {
        let mut args = vec![
            "-NT".to_string(),
            "-R".to_string(),
            self.ssh_forward_spec(),
            "-p".to_string(),
            self.ssh_port.to_string(),
            "-o".to_string(),
            "ExitOnForwardFailure=yes".to_string(),
            "-o".to_string(),
            format!(
                "ServerAliveInterval={}",
                self.ssh_server_alive_interval_secs
            ),
            "-o".to_string(),
            format!("ServerAliveCountMax={}", self.ssh_server_alive_count_max),
            "-o".to_string(),
            format!("ConnectTimeout={}", self.ssh_connect_timeout_secs),
            "-o".to_string(),
            "TCPKeepAlive=yes".to_string(),
            "-o".to_string(),
            "BatchMode=yes".to_string(),
            "-o".to_string(),
            "StrictHostKeyChecking=accept-new".to_string(),
            "-o".to_string(),
            "ControlMaster=no".to_string(),
            "-o".to_string(),
            "ControlPath=none".to_string(),
        ];
        if let Some(id) = &self.ssh_identity_file {
            if !id.trim().is_empty() {
                args.push("-i".to_string());
                args.push(id.clone());
            }
        }
        args.extend(self.ssh_extra_args.iter().cloned());
        args.push(self.ssh_host.clone());
        args
    }

    pub fn ssh_command_preview(&self) -> String {
        let mut out = String::from("ssh");
        for arg in self.ssh_args() {
            out.push(' ');
            if arg.contains(char::is_whitespace) {
                out.push('\'');
                out.push_str(&arg.replace('\'', "'\\''"));
                out.push('\'');
            } else {
                out.push_str(&arg);
            }
        }
        out
    }
}

/// Write a commented default config file. Returns `Ok(false)` if it already exists and `!force`.
pub fn write_default_config(path: &Path, force: bool) -> Result<bool> {
    if path.exists() && !force {
        return Ok(false);
    }
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)
            .with_context(|| format!("failed to create config directory {}", parent.display()))?;
    }
    let mut content = String::from(
        "# ds-tunnel configuration\n\
         # Edit and restart with: ds-tunnel restart\n\
         # Defaults mirror the original tunnel.sh (local 9000 -> ssh -R 18900 on server).\n\n",
    );
    content.push_str(&toml::to_string_pretty(&Config::default())?);
    fs::write(path, content).with_context(|| format!("failed to write {}", path.display()))?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        Config::default().validate().unwrap();
    }

    #[test]
    fn ssh_forward_spec_and_args() {
        let cfg = Config::default();
        assert_eq!(cfg.ssh_forward_spec(), "127.0.0.1:18900:127.0.0.1:9000");
        let args = cfg.ssh_args();
        assert!(args.windows(2).any(|w| w == ["-R", "127.0.0.1:18900:127.0.0.1:9000"]));
        assert!(args.iter().any(|a| a == "BatchMode=yes"));
        assert!(args.iter().any(|a| a == "ExitOnForwardFailure=yes"));
        assert_eq!(args.last().unwrap(), &cfg.ssh_host);
    }

    #[test]
    fn wildcard_listen_uses_loopback_for_forward() {
        let mut cfg = Config::default();
        cfg.listen_host = "0.0.0.0".to_string();
        assert_eq!(cfg.local_forward_host(), "127.0.0.1");
        assert_eq!(cfg.ssh_forward_spec(), "127.0.0.1:18900:127.0.0.1:9000");
    }

    #[test]
    fn invalid_config_is_rejected() {
        let mut cfg = Config::default();
        cfg.target = "ftp://example.com".to_string();
        assert!(cfg.validate().is_err());

        let mut cfg = Config::default();
        cfg.listen_port = 0;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn identity_file_and_extra_args_are_appended_before_host() {
        let mut cfg = Config::default();
        cfg.ssh_identity_file = Some("/tmp/id_test".to_string());
        cfg.ssh_extra_args = vec!["-o".to_string(), "LogLevel=ERROR".to_string()];
        let args = cfg.ssh_args();
        let n = args.len();
        assert_eq!(args[n - 1], cfg.ssh_host);
        assert!(args[..n - 1].windows(2).any(|w| w == ["-i", "/tmp/id_test"]));
        assert!(args[..n - 1].windows(2).any(|w| w == ["-o", "LogLevel=ERROR"]));
    }
}
