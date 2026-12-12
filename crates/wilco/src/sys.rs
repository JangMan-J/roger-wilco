//! Data/runtime directory resolution and the `0600` exclusive `peer.lock`
//! (`implementation.md` §1).

use std::fs::{File, OpenOptions};
use std::io;
use std::path::{Path, PathBuf};

/// `--data-dir`, else `$ROGER_DATA_DIR`, `$XDG_DATA_HOME/roger`, `$HOME/.local/share/roger`.
pub fn resolve_data_dir(explicit: Option<PathBuf>) -> io::Result<PathBuf> {
    if let Some(dir) = explicit {
        return Ok(dir);
    }
    if let Some(dir) = non_empty_env("ROGER_DATA_DIR") {
        return Ok(PathBuf::from(dir));
    }
    #[cfg(windows)]
    if let Some(dir) = non_empty_env("LOCALAPPDATA") {
        return Ok(PathBuf::from(dir).join("roger"));
    }
    if let Some(dir) = non_empty_env("XDG_DATA_HOME") {
        return Ok(PathBuf::from(dir).join("roger"));
    }
    if let Some(home) = non_empty_env("HOME") {
        return Ok(PathBuf::from(home).join(".local/share/roger"));
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "no data directory: pass --data-dir or set ROGER_DATA_DIR, XDG_DATA_HOME or HOME",
    ))
}

/// `--socket`, else `$ROGER_SOCKET`, `$XDG_RUNTIME_DIR/roger/peer.sock`, `<data-dir>/peer.sock`.
pub fn resolve_socket_path(explicit: Option<PathBuf>, data_dir: &Path) -> PathBuf {
    if let Some(path) = explicit {
        return path;
    }
    if let Some(path) = non_empty_env("ROGER_SOCKET") {
        return PathBuf::from(path);
    }
    #[cfg(windows)]
    return roger_crypto::windows::pipe_path(data_dir);
    #[cfg(unix)]
    non_empty_env("XDG_RUNTIME_DIR").map_or_else(
        || data_dir.join("peer.sock"),
        |dir| PathBuf::from(dir).join("roger/peer.sock"),
    )
}

fn non_empty_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.is_empty())
}

/// Create `dir` (and parents) and restrict it to the owning user (`0700`).
pub fn create_private_dir(dir: &Path) -> io::Result<()> {
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

/// Hold a non-blocking exclusive OS lock on `path` (`0600`) for the life of the
/// returned file; a second daemon on the same data directory fails fast.
pub fn lock_exclusive(path: &Path) -> io::Result<File> {
    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.share_mode(0);
    }
    let file = opts.open(path)?;
    file.try_lock().map_err(|e| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("{} is held by another wilco: {e}", path.display()),
        )
    })?;
    Ok(file)
}
