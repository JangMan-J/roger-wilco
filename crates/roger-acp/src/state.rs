//! Local state shared by session records, prompt receipts and donor profiles.
use std::path::PathBuf;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(super) use windows::private_directory;

pub(crate) fn state_dir() -> Result<PathBuf, String> {
    let env = |name: &str| {
        std::env::var_os(name)
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
    };
    let root = env("XDG_STATE_HOME")
        .or_else(|| {
            if cfg!(windows) {
                env("LOCALAPPDATA")
            } else {
                None
            }
        })
        .or_else(|| env("HOME").map(|p| p.join(".local/state")))
        .ok_or_else(|| "missing ACP state directory".to_string())?;
    Ok(root.join("roger-acp"))
}

#[cfg(unix)]
pub(super) fn private_directory(dir: &std::path::Path) -> std::io::Result<std::fs::File> {
    use std::os::unix::fs::{DirBuilderExt, MetadataExt};
    use std::{fs, io};
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    let meta = fs::symlink_metadata(dir)?;
    // SAFETY: geteuid takes no pointers and cannot fail.
    if !meta.is_dir() || meta.uid() != unsafe { libc::geteuid() } || meta.mode() & 0o077 != 0 {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "ACP directory must be private",
        ));
    }
    fs::File::open(dir)
}
