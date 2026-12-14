#!/bin/sh
# Install wilco and roger binaries.
#
#   curl -fsSL https://raw.githubusercontent.com/JangMan-J/roger-wilco/main/install.sh | sh
#
# Environment overrides:
#   ROGER_INSTALL_DIR   Destination directory (default: $HOME/.local/bin)
#   ROGER_VERSION       Release tag to install (default: latest GitHub release, else build main)
#   ROGER_FROM_SOURCE   Set to 1 to build from source with cargo
#   ROGER_BASE_URL      Override release download base URL
set -eu

REPO="JangMan-J/roger-wilco"
INSTALL_DIR="${ROGER_INSTALL_DIR:-$HOME/.local/bin}"

die() {
  printf 'roger-wilco install: %s\n' "$*" >&2
  exit 1
}

detect_target() {
  os=$(uname -s)
  arch=$(uname -m)
  case "$os" in
    Linux)
      if ldd --version 2>&1 | grep -qi musl; then
        os_part="unknown-linux-musl"
      else
        os_part="unknown-linux-gnu"
      fi ;;
    Darwin)             os_part="apple-darwin" ;;
    MINGW*|MSYS*|CYGWIN*) os_part="pc-windows-msvc" ;;
    *)                  return 1 ;;
  esac
  case "$arch" in
    x86_64|amd64)  arch_part="x86_64" ;;
    aarch64|arm64) arch_part="aarch64" ;;
    *)             return 1 ;;
  esac
  printf '%s-%s' "$arch_part" "$os_part"
}

sha256_file() {
  if command -v sha256sum >/dev/null 2>&1; then
    sha256sum "$1" | awk '{print $1}'
  elif command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "$1" | awk '{print $1}'
  else
    die "neither sha256sum nor shasum found"
  fi
}

install_from_dir() {
  src_dir="$1"
  mkdir -p "$INSTALL_DIR"
  for bin in wilco roger; do
    if [ -f "$src_dir/$bin" ]; then
      install -m 755 "$src_dir/$bin" "$INSTALL_DIR/$bin"
    elif [ -f "$src_dir/$bin.exe" ]; then
      install -m 755 "$src_dir/$bin.exe" "$INSTALL_DIR/$bin.exe"
    else
      die "missing expected binary: $bin"
    fi
  done
}

build_and_install() {
  repo_dir="$1"
  command -v cargo >/dev/null 2>&1 || die "no prebuilt release for this platform and cargo is not installed (install Rust from https://rustup.rs)"
  printf 'Building wilco and roger from source...\n' >&2
  (cd "$repo_dir" && cargo build --release --locked --bin wilco --bin roger)
  install_from_dir "$repo_dir/target/release"
}

try_prebuilt() {
  target=$(detect_target) || return 1
  if [ -n "${ROGER_VERSION:-}" ]; then
    tag="$ROGER_VERSION"
    case "$tag" in
      v*) ;;
      *)  tag="v$tag" ;;
    esac
  else
    api_url="https://api.github.com/repos/$REPO/releases/latest"
    tag=$(curl -fsSL "$api_url" 2>/dev/null | sed -nE 's/.*"tag_name"[[:space:]]*:[[:space:]]*"([^"]+)".*/\1/p' | head -1 || true)
    [ -n "$tag" ] || return 1
  fi

  base_url="${ROGER_BASE_URL:-https://github.com/$REPO/releases/download/$tag}"
  case "$target" in
    *-windows-*) archive="roger-wilco-${tag}-${target}.zip" ;;
    *)           archive="roger-wilco-${tag}-${target}.tar.gz" ;;
  esac

  printf 'Downloading %s...\n' "$archive" >&2
  curl -fsSL --retry 3 "$base_url/$archive" -o "$tmp/$archive" 2>/dev/null || return 1
  curl -fsSL --retry 3 "$base_url/SHA256SUMS" -o "$tmp/SHA256SUMS" 2>/dev/null || return 1

  expected=$(awk -v f="$archive" '$2 == f || $2 == "*" f { print $1; exit }' "$tmp/SHA256SUMS")
  [ -n "$expected" ] || die "no SHA-256 entry for $archive in SHA256SUMS"
  actual=$(sha256_file "$tmp/$archive")
  [ "$actual" = "$expected" ] || die "SHA-256 mismatch for $archive (expected $expected, got $actual)"

  mkdir -p "$tmp/extract"
  case "$archive" in
    *.zip) command -v unzip >/dev/null 2>&1 || die "unzip is required for the Windows archive"
           unzip -q "$tmp/$archive" -d "$tmp/extract" ;;
    *)     tar -xzf "$tmp/$archive" -C "$tmp/extract" ;;
  esac
  install_from_dir "$tmp/extract"
  printf 'Installed wilco and roger (%s) to %s\n' "$tag" "$INSTALL_DIR" >&2
  return 0
}

# Local checkout invocation (`./install.sh`) builds directly from this tree.
if [ -f "$0" ]; then
  script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
  if [ -f "$script_dir/Cargo.toml" ] && grep -q 'name = "roger-wilco"' "$script_dir/Cargo.toml" 2>/dev/null; then
    build_and_install "$script_dir"
    printf 'Installed wilco and roger to %s\n' "$INSTALL_DIR" >&2
    exit 0
  fi
fi

command -v curl >/dev/null 2>&1 || die "curl is required"
command -v tar >/dev/null 2>&1 || die "tar is required"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT INT TERM

if [ "${ROGER_FROM_SOURCE:-0}" != "1" ] && try_prebuilt; then
  :
else
  ref="${ROGER_VERSION:-main}"
  case "$ref" in
    main) src_url="https://github.com/$REPO/archive/refs/heads/main.tar.gz" ;;
    v*)   src_url="https://github.com/$REPO/archive/refs/tags/$ref.tar.gz" ;;
    *)    src_url="https://github.com/$REPO/archive/refs/tags/v$ref.tar.gz" ;;
  esac
  printf 'Fetching source archive (%s)...\n' "$ref" >&2
  curl -fsSL --retry 3 "$src_url" -o "$tmp/src.tar.gz"
  mkdir -p "$tmp/src"
  tar -xzf "$tmp/src.tar.gz" -C "$tmp/src"
  src_root=$(find "$tmp/src" -mindepth 1 -maxdepth 1 -type d | head -1)
  [ -n "$src_root" ] || die "unexpected source archive layout"
  build_and_install "$src_root"
  printf 'Installed wilco and roger (%s) to %s\n' "$ref" "$INSTALL_DIR" >&2
fi

case ":${PATH:-}:" in
  *":$INSTALL_DIR:"*) ;;
  *) printf 'Note: add %s to your PATH.\n' "$INSTALL_DIR" >&2 ;;
esac
