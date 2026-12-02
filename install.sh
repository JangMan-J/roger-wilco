#!/usr/bin/env bash
# Install roger and roger-mcp-gateway for the current user, no root and no fixed paths:
#   binaries  $XDG_DATA_HOME/roger/bin/{roger,roger-mcp-gateway}  (default ~/.local/share/roger/bin/...)
#   links     ~/.local/bin/{roger,roger-mcp-gateway} -> those binaries (override the directory with BINDIR)
# Builds the release binaries from this checkout (no crates are fetched). It
# installs no services and no config; see deploy/README.md for those.
# Usage: ./install.sh
set -euo pipefail
if [[ "${1:-}" == --help || "${1:-}" == -h ]]; then
  echo "usage: $0 (build and install roger and roger-mcp-gateway under \${XDG_DATA_HOME:-~/.local/share}/roger, link them into \${BINDIR:-~/.local/bin})"
  exit 0
fi
[[ $# == 0 ]] || { echo "usage: $0" >&2; exit 2; }
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
: "${HOME:?HOME must be set}"
data="${XDG_DATA_HOME:-$HOME/.local/share}/roger"
bindir="${BINDIR:-$HOME/.local/bin}"

install_bin() {
  local manifest="$1" default_target="$2" name="$3"
  local dest="$data/bin/$name"
  local link="$bindir/$name"

  if [[ -d "$link" && ! -L "$link" ]]; then
    echo "install: $link is a directory; remove or move it, or set BINDIR" >&2
    exit 1
  fi

  cargo build --release --locked --offline --manifest-path "$manifest"
  local built="${CARGO_TARGET_DIR:-$default_target}/release/$name"
  mkdir -p "$data/bin" "$bindir"
  local tmp
  tmp="$(mktemp "$data/bin/$name.XXXXXX")"
  cp "$built" "$tmp"
  chmod 755 "$tmp"
  mv -f "$tmp" "$dest"
  if [[ -f "$link" && ! -L "$link" ]]; then
    cp -p "$link" "$link.prev"
    echo "backed up $link -> $link.prev"
  fi
  local tmp_link="$bindir/.$name.link.$$"
  rm -f "$tmp_link"
  ln -s "$dest" "$tmp_link"
  mv -f "$tmp_link" "$link"
  echo "installed $dest"
  echo "linked    $link"
}

install_bin "$ROOT/Cargo.toml" "$ROOT/target" roger
install_bin "$ROOT/modules/mcp-gateway/Cargo.toml" "$ROOT/modules/mcp-gateway/target" roger-mcp-gateway
case ":$PATH:" in *":$bindir:"*) ;; *) echo "note: $bindir is not on PATH" ;; esac
