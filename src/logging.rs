use std::path::Path;

pub fn emit(level: &str, msg: &str) {
    eprintln!(
        "{} [{:<5}] {}",
        chrono::Local::now().format("%Y-%m-%d %H:%M:%S%.3f"),
        level,
        msg
    );
}

pub fn info(msg: impl AsRef<str>) {
    emit("INFO", msg.as_ref());
}

pub fn warn(msg: impl AsRef<str>) {
    emit("WARN", msg.as_ref());
}

pub fn error(msg: impl AsRef<str>) {
    emit("ERROR", msg.as_ref());
}

/// Return the last `n` lines of a text file (used by `ds-tunnel logs`).
pub fn tail_lines(path: &Path, n: usize) -> Vec<String> {
    let text = match std::fs::read_to_string(path) {
        Ok(t) => t,
        Err(_) => return Vec::new(),
    };
    let lines: Vec<&str> = text.lines().collect();
    let start = lines.len().saturating_sub(n);
    lines[start..].iter().map(|s| s.to_string()).collect()
}
