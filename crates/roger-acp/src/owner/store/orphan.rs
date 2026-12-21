//! Crash recovery cannot recover pipes or safely signal a numeric PGID.
//! Pin a surviving Linux leader with a pidfd before checking its identity.
//! No attempt to infer ownership of escaped descendants or reused numbers.
use super::Child;

#[cfg(target_os = "linux")]
pub(super) fn namespace() -> Option<String> {
    use std::{fs, os::unix::fs::MetadataExt};
    let boot = fs::read_to_string("/proc/sys/kernel/random/boot_id").ok()?;
    let ns = fs::metadata("/proc/self/ns/pid").ok()?.ino();
    Some(format!("{}:{ns}", boot.trim()))
}

#[cfg(not(target_os = "linux"))]
pub(super) fn namespace() -> Option<String> {
    None
}

#[cfg(not(target_os = "linux"))]
pub(super) fn stop(_child: &Child) -> bool {
    false
}

#[cfg(target_os = "linux")]
pub(super) fn stop(child: &Child) -> bool {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    let Ok(pid) = i32::try_from(child.pid) else {
        return false;
    };
    if pid <= 1
        || child.pgid != Some(pid)
        || child.namespace.is_none()
        || child.namespace != namespace()
        || child.start_ticks.is_none()
    {
        return false;
    }
    // SAFETY: pidfd_open takes a positive PID and flags 0. On success
    // ownership of the returned descriptor transfers to OwnedFd once.
    let raw = unsafe { libc::syscall(libc::SYS_pidfd_open, pid, 0u32) };
    if raw < 0 {
        return false;
    }
    let fd = unsafe { OwnedFd::from_raw_fd(raw as i32) };
    // SAFETY: getpgid is a query on the validated positive PID. Recheck
    // birth after pinning; a PID reuse after this point cannot retarget fd.
    if unsafe { libc::getpgid(pid) } != pid || super::start_ticks(child.pid) != child.start_ticks {
        return false;
    }
    for (sig, ms) in [(libc::SIGTERM, 100), (libc::SIGKILL, 1000)] {
        // SAFETY: a live pidfd, no siginfo, flags 0. poll borrows a single
        // initialized descriptor for one bounded exit wait per signal.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_pidfd_send_signal,
                fd.as_raw_fd(),
                sig,
                std::ptr::null::<libc::siginfo_t>(),
                0u32,
            )
        };
        if rc != 0 {
            return false;
        }
        let mut p = libc::pollfd {
            fd: fd.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        match unsafe { libc::poll(&mut p, 1, ms) } {
            1 if p.revents & libc::POLLIN != 0 => return true,
            0 => (),
            _ => return false,
        }
    }
    false
}
