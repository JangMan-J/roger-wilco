//! SIGKILL cannot run Drop. Keep the donor's group in a small child of
//! Roger. Its private socket reaches EOF on both shutdown and abrupt death.
//! It has no listener, protocol, persistent state or attachment mechanism.
use crate::group::Group;
use std::io;
use std::os::fd::{AsRawFd, FromRawFd, RawFd};
use std::os::unix::net::UnixStream;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use tokio::process::Command;

pub(super) fn command(program: &Path) -> io::Result<(Command, UnixStream)> {
    let (parent, child) = UnixStream::pair()?;
    let mut command = Command::new(std::env::current_exe()?);
    command
        .arg("acp")
        .arg("__donor")
        .arg(child.as_raw_fd().to_string())
        .arg(program);
    // SAFETY: fcntl is async-signal-safe. Only the child copy crosses exec;
    // the closure owns this endpoint until spawn completes.
    unsafe {
        command.pre_exec(move || set_flags(child.as_raw_fd(), 0));
    }
    Ok((command, parent))
}

fn set_flags(fd: RawFd, flags: i32) -> io::Result<()> {
    // SAFETY: F_SETFD takes only the supplied integer flags.
    if unsafe { libc::fcntl(fd, libc::F_SETFD, flags) } < 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(())
}

pub(crate) fn run(descriptor: &str, program: &str, args: &[String]) -> io::Result<i32> {
    let fd = descriptor.parse::<RawFd>().map_err(io::Error::other)?;
    set_flags(fd, libc::FD_CLOEXEC)?;
    // SAFETY: duplicate rather than taking ownership of a number from argv.
    // This process owns the new descriptor exclusively on success.
    let parent = unsafe {
        let copy = libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3);
        if copy < 0 {
            return Err(io::Error::last_os_error());
        }
        UnixStream::from_raw_fd(copy)
    };
    parent.set_nonblocking(true)?;
    #[cfg(target_os = "linux")]
    {
        // SAFETY: single-threaded child, before starting the donor. Orphans
        // are reparented here even when a command starts a new session.
        if unsafe { libc::prctl(libc::PR_SET_CHILD_SUBREAPER, 1, 0, 0, 0) } < 0 {
            return Err(io::Error::last_os_error());
        }
        std::fs::read_to_string(CHILDREN)?;
    }
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            use tokio::io::AsyncReadExt;
            let mut parent = tokio::net::UnixStream::from_std(parent)?;
            let mut byte = [0];
            let mut child = Command::new(program)
                .args(args)
                .process_group(0)
                .kill_on_drop(true)
                .spawn()?;
            let group = Group::new(&child);
            // Only the donor may keep the connection's pipes open.
            // SAFETY: these inherited descriptors are not used by the guard after spawn.
            unsafe {
                libc::close(0);
                libc::close(1);
            }
            let exit = tokio::select! {
                status = child.wait() => Some(status),
                _ = parent.read(&mut byte) => None,
            };
            drop(group);
            let status = match exit {
                Some(status) => status,
                None => child.wait().await,
            };
            #[cfg(target_os = "linux")]
            reap_commands()?;
            let status = status?;
            Ok(status
                .code()
                .unwrap_or_else(|| 128 + status.signal().unwrap_or_default()))
        })
}

#[cfg(target_os = "linux")]
const CHILDREN: &str = "/proc/thread-self/children";

#[cfg(target_os = "linux")]
fn reap_commands() -> io::Result<()> {
    // This is the only thread and the only reaper. An unreaped child keeps
    // its PID, so a signal cannot land on an unrelated process. Repeat for
    // descendants adopted as their parents exit.
    loop {
        let children = std::fs::read_to_string(CHILDREN)?;
        if children.trim().is_empty() {
            return Ok(());
        }
        for pid in children.split_whitespace() {
            let pid = pid.parse::<libc::pid_t>().map_err(io::Error::other)?;
            // SAFETY: one positive child PID read above; no status buffer.
            unsafe {
                libc::kill(pid, libc::SIGKILL);
                while libc::waitpid(pid, std::ptr::null_mut(), 0) < 0 {
                    let error = io::Error::last_os_error();
                    if error.kind() != io::ErrorKind::Interrupted {
                        return Err(error);
                    }
                }
            }
        }
    }
}
