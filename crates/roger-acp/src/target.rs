//! One child lifetime for discovery and live connections.

use crate::AcpAgentConfig;
use agent_client_protocol::{Channel, Client, ConnectTo, Error};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use tokio::process::{Child, Command};

#[cfg(windows)]
mod windows;
#[cfg(windows)]
pub(super) use windows::start_ticks;

/// What happened to the donor process when its connection ended. One record
/// per child lifetime, written when the lifetime is released: after the
/// protocol drained, after the leader exited first, on a protocol error, or
/// when the connection future is cancelled. "Exited on EOF" and "was
/// signalled" stay distinct here; nothing collapses them into success.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct TargetExit {
    pub pid: Option<u32>,
    pub start_ticks: Option<u64>,
    pub pgid: Option<i32>,
    /// The leader's status once reaped; `None` when it was not observed.
    pub exit: Option<std::process::ExitStatus>,
    /// Group signals or Windows job termination, in order (empty on a clean exit).
    pub signals: Vec<&'static str>,
    /// Process group probe or Windows job accounting: `Some(true)` no member remains,
    /// `Some(false)` members remain (reaped or not), `None` not probed.
    pub group_empty_after: Option<bool>,
}

/// The owner records the launch before protocol setup, and reads the
/// terminal observation after `connect` returns or is dropped.
type RecordLaunch = dyn Fn(u32, Option<u64>, Option<i32>) -> Result<(), String> + Send + Sync;

#[derive(Clone)]
pub(super) struct ExitObserver {
    exit: Arc<Mutex<Option<TargetExit>>>,
    launch: Arc<RecordLaunch>,
}

impl ExitObserver {
    pub(super) fn new(launch: Arc<RecordLaunch>) -> Self {
        Self {
            exit: Default::default(),
            launch,
        }
    }

    /// The record, once the child lifetime has been released.
    pub(super) fn get(&self) -> Option<TargetExit> {
        self.exit.lock().ok().and_then(|slot| slot.clone())
    }

    fn record(&self, exit: TargetExit) {
        if let Ok(mut slot) = self.exit.lock() {
            slot.get_or_insert(exit);
        }
    }
}

pub(super) struct Target {
    pub child: Child,
    // Keep the group ID even after wait() reaps the leader.
    #[cfg(unix)]
    group: Option<i32>,
    #[cfg(windows)]
    job: Option<windows::Job>,
    // Tokio forgets the pid once the child is reaped; keep identity for the record.
    pid: Option<u32>,
    start: Option<u64>,
    // Process group, kept for the record after `stop_group` consumes its copy.
    pgid: Option<i32>,
    exit: Option<std::process::ExitStatus>,
    signals: Vec<&'static str>,
    group_empty_after: Option<bool>,
    observer: Option<ExitObserver>,
}

impl Target {
    pub fn spawn(config: &AcpAgentConfig, stderr: Stdio) -> std::io::Result<Self> {
        Self::launch(config, stderr, None)
    }

    fn launch(
        config: &AcpAgentConfig,
        stderr: Stdio,
        observer: Option<ExitObserver>,
    ) -> std::io::Result<Self> {
        let mut command = Command::new(config.command());
        #[cfg(windows)]
        let job = observer
            .as_ref()
            .map(|_| windows::Job::prepare(&mut command))
            .transpose()?;
        #[cfg(unix)]
        command.process_group(0);
        let child = command
            .args(config.arguments())
            .envs(config.environment())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .kill_on_drop(true)
            .spawn()?;
        let start = child.id().and_then(start_ticks);
        if let Some(observer) = &observer {
            let pid = child
                .id()
                .ok_or_else(|| std::io::Error::other("missing donor pid"))?;
            (observer.launch)(pid, start, if cfg!(unix) { Some(pid as i32) } else { None })
                .map_err(std::io::Error::other)?;
        }
        #[cfg(windows)]
        if let Some(job) = &job {
            job.assign_and_resume(&child)?;
        }
        Ok(Self {
            #[cfg(windows)]
            job,
            #[cfg(unix)]
            group: child.id().map(|pid| pid as i32),
            pid: child.id(),
            start,
            #[cfg(unix)]
            pgid: child.id().map(|pid| pid as i32),
            #[cfg(not(unix))]
            pgid: None,
            exit: None,
            signals: Vec::new(),
            group_empty_after: None,
            observer,
            child,
        })
    }

    fn report(&mut self) {
        let Some(observer) = self.observer.take() else {
            return;
        };
        observer.record(TargetExit {
            pid: self.pid,
            start_ticks: self.start,
            pgid: self.pgid,
            exit: self.exit,
            signals: std::mem::take(&mut self.signals),
            group_empty_after: self.group_empty_after,
        });
    }
}

/// Start time of `pid` from its proc stat, so a reused PID is not mistaken
/// for the child that was spawned.
#[cfg(target_os = "linux")]
pub(super) fn start_ticks(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    if fields.next()? == "Z" {
        return None;
    }
    fields.nth(18)?.parse().ok()
}

#[cfg(target_os = "macos")]
pub(super) fn start_ticks(pid: u32) -> Option<u64> {
    let mut info = std::mem::MaybeUninit::<libc::proc_bsdinfo>::uninit();
    let size = size_of::<libc::proc_bsdinfo>() as i32;
    // SAFETY: the flavor and buffer match; only consume a complete result.
    let info = unsafe {
        if libc::proc_pidinfo(
            pid.try_into().ok()?,
            libc::PROC_PIDTBSDINFO,
            0,
            info.as_mut_ptr().cast(),
            size,
        ) != size
        {
            return None;
        }
        info.assume_init()
    };
    if info.pbi_status == libc::SZOMB || info.pbi_pid != pid {
        return None;
    }
    info.pbi_start_tvsec
        .checked_mul(1_000_000)?
        .checked_add(info.pbi_start_tvusec)
}

#[cfg(not(any(target_os = "linux", target_os = "macos", windows)))]
pub(super) fn start_ticks(_: u32) -> Option<u64> {
    None
}

impl Drop for Target {
    fn drop(&mut self) {
        self.stop_group();
        self.report();
    }
}

#[cfg(unix)]
impl Target {
    fn stop_group(&mut self) {
        use tokio::signal::unix::SignalKind;
        const SIGKILL: i32 = 9;
        unsafe extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        let Some(group) = self.group.take().filter(|id| *id > 1) else {
            return;
        };
        // SAFETY: the negative ID addresses only the group created at spawn.
        // ESRCH means no members remain; ECHILD means no leader left to reap.
        let signal = |sig| unsafe { kill(-group, sig) == 0 };
        if signal(SignalKind::terminate().as_raw_value()) {
            self.signals.push("TERM");
            // no-poll: single TERM grace period, including synchronous cancellation.
            std::thread::sleep(std::time::Duration::from_millis(100));
            let _ = self.child.try_wait();
            if signal(0) {
                signal(SIGKILL);
                self.signals.push("KILL");
            }
        }
        // One probe after the last signal. Members that have not been reaped
        // by their own parent still count as present.
        self.group_empty_after = self.group_empty();
    }

    /// Whether any process remains in the donor's process group. Only ESRCH
    /// counts as empty; any other error leaves the answer unknown.
    fn group_empty(&self) -> Option<bool> {
        unsafe extern "C" {
            fn kill(pid: i32, sig: i32) -> i32;
        }
        const ESRCH: i32 = 3; // Linux, and every Unix this crate targets
        let group = self.pgid.filter(|id| *id > 1)?;
        // SAFETY: signal 0 addresses only the group created at spawn.
        let sent = unsafe { kill(-group, 0) };
        match sent {
            0 => Some(false),
            _ if std::io::Error::last_os_error().raw_os_error() == Some(ESRCH) => Some(true),
            _ => None,
        }
    }
}

/// Signal whatever outlives the leader, reap the leader, then probe the
/// group. Awaited from `connect` so the record is complete before the
/// connection returns.
impl Target {
    async fn settle(mut self) -> Option<std::process::ExitStatus> {
        const REAP: std::time::Duration = std::time::Duration::from_secs(1);
        // Only members that outlive the leader (or a leader that ignored EOF)
        // are signalled. A leader that exited on EOF is never reported as forced.
        if self.group_empty() == Some(false) {
            self.stop_group();
            if self.exit.is_none() {
                self.exit = tokio::time::timeout(REAP, self.child.wait())
                    .await
                    .ok()
                    .and_then(|status| status.ok());
            }
        }
        self.group_empty_after = self.group_empty();
        self.exit
    }
}

pub(super) async fn connect(
    config: AcpAgentConfig,
    ingress: Channel,
    observer: Option<ExitObserver>,
    pid_slot: Option<Arc<std::sync::atomic::AtomicU32>>,
    records: Option<crate::records::Records>,
) -> Result<(), Error> {
    #[cfg(windows)]
    if records.is_none() && observer.is_none() && pid_slot.is_none() {
        return ConnectTo::<Client>::connect_to(
            agent_client_protocol::AcpAgent::new(config),
            ingress,
        )
        .await;
    }
    use crate::acp_error;
    use agent_client_protocol::ByteStreams;
    use std::time::Duration;
    use tokio::time::timeout;
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

    const GRACE: Duration = Duration::from_secs(1);
    let mut target = Target::launch(&config, Stdio::piped(), observer).map_err(acp_error)?;
    if let (Some(slot), Some(pid)) = (&pid_slot, target.pid) {
        slot.store(pid, std::sync::atomic::Ordering::Release);
    }
    let child = &mut target.child;
    let stdin = child.stdin.take().expect("piped stdin");
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    let streams = ByteStreams::new(stdin.compat_write(), stdout.compat());
    let (channel, driver) = ConnectTo::<Client>::into_channel_and_future(streams);
    let driver = driver.expect("byte stream driver");

    // Drain queued replies on a half-close, but bound an unresponsive writer
    // or a worker that inherited stdout and kept the pipe open.
    let protocol = async move {
        use crate::records::{Direction, forward};
        let send = forward(
            Channel::new(ingress.rx, channel.tx),
            records.as_ref(),
            Direction::ToDonor,
        );
        let receive = forward(
            Channel::new(channel.rx, ingress.tx),
            records.as_ref(),
            Direction::FromDonor,
        );
        tokio::pin!(receive);
        let drain = async {
            tokio::select! {
                result = driver => { result?; receive.await?; }
                result = &mut receive => result?,
            }
            Ok::<_, Error>(())
        };
        tokio::pin!(drain);
        tokio::select! {
            result = &mut drain => result,
            result = send => { result?; timeout(GRACE, drain).await.unwrap_or(Ok(())) },
        }
    };
    tokio::pin!(protocol);
    let supervise = async move {
        // True only when the leader ended before any teardown signal: on
        // its own, within the grace period or first. A leader that `settle`
        // had to signal is recorded in the exit observer, but it is not a
        // target failure: the connection was closing anyway.
        let leader_self_exited;
        tokio::select! {
            result = &mut protocol => {
                result?;
                // Give a leader that exits on EOF its grace period; one that
                // ignores EOF is signalled in `settle`, never reported as clean.
                target.exit = match timeout(GRACE, target.child.wait()).await {
                    Ok(status) => status.ok(),
                    Err(_) => None,
                };
                leader_self_exited = target.exit.is_some();
            }
            status = target.child.wait() => {
                target.exit = status.ok();
                leader_self_exited = target.exit.is_some();
                target.stop_group();
                timeout(GRACE, protocol).await.unwrap_or(Ok(()))?;
            }
        }
        let exit = target.settle().await;
        Ok::<_, Error>((exit, leader_self_exited))
    };
    tokio::pin!(supervise);
    let capture = stderr_tail(stderr);
    tokio::pin!(capture);
    let ((status, leader_self_exited), diagnostic) = tokio::select! {
        status = &mut supervise => (status?, timeout(GRACE, capture).await.unwrap_or_default()),
        diagnostic = &mut capture => (supervise.await?, diagnostic),
    };
    if let Some(status) = status
        && leader_self_exited
        && !status.success()
    {
        return Err(acp_error(format!(
            "target exited with {status}: {diagnostic}"
        )));
    }
    Ok(())
}

async fn stderr_tail(mut stderr: tokio::process::ChildStderr) -> String {
    use tokio::io::AsyncReadExt;
    const LIMIT: usize = 64 * 1024;
    let mut tail = std::collections::VecDeque::<u8>::new();
    let mut buf = vec![0; 8192];
    while let Ok(n) = stderr.read(&mut buf).await {
        if n == 0 {
            break;
        }
        tail.drain(..(tail.len() + n).saturating_sub(LIMIT));
        tail.extend(&buf[..n]);
    }
    String::from_utf8_lossy(tail.make_contiguous()).into_owned()
}
