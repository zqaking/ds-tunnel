#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
BIN_DIR="${PREFIX:-$HOME/.local}/bin"
CARGO="${CARGO:-$(command -v cargo || true)}"
if [[ -z "$CARGO" && -x "$HOME/.cargo/bin/cargo" ]]; then
  CARGO="$HOME/.cargo/bin/cargo"
fi

cd "$ROOT"
if [[ "${1:-}" != "--no-build" ]]; then
  if [[ -z "$CARGO" ]]; then
    echo "error: cargo not found; install Rust first (https://rustup.rs)" >&2
    exit 1
  fi
  "$CARGO" build --release
fi

if [[ ! -x target/release/ds-tunnel ]]; then
  echo "error: target/release/ds-tunnel not found; build first with: cargo build --release" >&2
  exit 1
fi

install -d "$BIN_DIR"
install -m 0755 target/release/ds-tunnel "$BIN_DIR/ds-tunnel"
echo "Installed $BIN_DIR/ds-tunnel"

case ":$PATH:" in
  *":$BIN_DIR:"*) ;;
  *) echo "Note: $BIN_DIR is not in PATH; add it to your shell profile." ;;
esac

cat <<'EOF'

Next steps:
  ds-tunnel init     # create ~/.config/ds-tunnel/config.toml, then edit ssh_host/ssh_port
  ds-tunnel start
  ds-tunnel status
EOF
