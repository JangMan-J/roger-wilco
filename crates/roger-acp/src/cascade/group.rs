//! Process-group ownership for the cascade donor.
//!
//! The donor frontend starts its own children (session worker, language
//! server, and one process per registered MCP server). Terminating only the
//! frontend leaves those behind when the frontend cannot reap them, so the
//! donor gets its own group at spawn and teardown signals the group.
use std::time::Duration;

/// The donor's process group. The leader's pid is the group id; the group
/// stays addressable while any member remains, after the leader is reaped.
#[derive(Debug)]
pub(super) struct Group {
    pgid: i32,
}

#[cfg(unix)]
impl Group {
    /// Create the group for `child`. Call after `Command::process_group(0)`
    /// was applied at spawn, so the id is the group actually created.
    pub(super) fn new(child: &tokio::process::Child) -> Option<Self> {
        let pgid = i32::try_from(child.id()?).ok().filter(|id| *id > 1)?;
        Some(Self { pgid })
    }

    /// `Some(false)` while any member remains, `Some(true)` when none does
    /// (ESRCH), `None` when the probe cannot tell.
    pub(super) fn is_empty(&self) -> Option<bool> {
        // A non-positive ID would address every process the caller can
        // signal; it is never a group this type created.
        if self.pgid <= 1 {
            return None;
        }
        // SAFETY: signal 0 addresses only the group created at spawn.
        let sent = unsafe { libc::kill(-self.pgid, 0) };
        if sent == 0 {
            return Some(false);
        }
        (std::io::Error::last_os_error().raw_os_error() == Some(libc::ESRCH)).then_some(true)
    }

    /// TERM the group, allow a short grace period, then KILL what remains.
    /// Synchronous on purpose: this also runs from `Drop`, where no await
    /// is possible.
    pub(super) fn terminate(&self) {
        if self.pgid <= 1 {
            return;
        }
        // SAFETY: the negative ID addresses only the group created at spawn.
        if unsafe { libc::kill(-self.pgid, libc::SIGTERM) } != 0 {
            return;
        }
        std::thread::sleep(Duration::from_millis(100));
        if self.is_empty() == Some(false) {
            // SAFETY: as above.
            unsafe { libc::kill(-self.pgid, libc::SIGKILL) };
        }
    }
}

#[cfg(unix)]
impl Drop for Group {
    fn drop(&mut self) {
        // Clean teardown has already signalled the group and reaped the
        // leader; this catches members that outlived it, and every unclean
        // exit (error return, panic) that skipped the clean path.
        if self.is_empty() == Some(false) {
            self.terminate();
        }
    }
}

#[cfg(not(unix))]
impl Group {
    pub(super) fn new(_: &tokio::process::Child) -> Option<Self> {
        None
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[test]
    fn a_live_group_is_reported_present_and_an_unused_id_as_empty() {
        // The test process's own group exists; the guard is forgotten so its
        // drop never signals it.
        let ours = Group {
            pgid: unsafe { libc::getpgrp() },
        };
        assert_eq!(ours.is_empty(), Some(false));
        std::mem::forget(ours);
        assert_eq!(Group { pgid: i32::MAX }.is_empty(), Some(true));
        // An ID that would address every process is refused, not probed.
        assert_eq!(Group { pgid: 1 }.is_empty(), None);
        assert_eq!(Group { pgid: 0 }.is_empty(), None);
    }
}
