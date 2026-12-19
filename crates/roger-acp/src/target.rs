//! One child lifetime for discovery and live connections.

use crate::AcpAgentConfig;
use agent_client_protocol::{Channel, Client, ConnectTo, Error};
use std::process::Stdio;
use tokio::process::{Child, Command};

pub(super) struct Target {
    pub child: Child,
    // Keep the group ID even after wait() reaps the leader.
    #[cfg(unix)]
    group: Option<i32>,
}

impl Target {
    pub fn spawn(config: &AcpAgentConfig, stderr: Stdio) -> std::io::Result<Self> {
        let mut command = Command::new(config.command());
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
        Ok(Self {
            #[cfg(unix)]
            group: child.id().map(|pid| pid as i32),
            child,
        })
    }
}

#[cfg(unix)]
impl Drop for Target {
    fn drop(&mut self) {
        self.stop_group();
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
            // no-poll: single TERM grace period, including synchronous cancellation.
            std::thread::sleep(std::time::Duration::from_millis(100));
            let _ = self.child.try_wait();
            if signal(0) {
                signal(SIGKILL);
            }
        }
    }
}

#[cfg(not(unix))]
pub(super) async fn connect(config: AcpAgentConfig, ingress: Channel) -> Result<(), Error> {
    ConnectTo::<Client>::connect_to(agent_client_protocol::AcpAgent::new(config), ingress).await
}

#[cfg(unix)]
pub(super) async fn connect(config: AcpAgentConfig, ingress: Channel) -> Result<(), Error> {
    use crate::acp_error;
    use agent_client_protocol::ByteStreams;
    use std::time::Duration;
    use tokio::time::timeout;
    use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

    const GRACE: Duration = Duration::from_secs(1);
    let mut target = Target::spawn(&config, Stdio::piped()).map_err(acp_error)?;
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
        let send = crate::forward(Channel::new(ingress.rx, channel.tx));
        let receive = crate::forward(Channel::new(channel.rx, ingress.tx));
        tokio::pin!(receive);
        let drain = async {
            tokio::select! {
                result = driver => { result?; receive.await; }
                _ = &mut receive => {}
            }
            Ok::<_, Error>(())
        };
        tokio::pin!(drain);
        tokio::select! {
            result = &mut drain => result,
            _ = send => timeout(GRACE, drain).await.unwrap_or(Ok(())),
        }
    };
    tokio::pin!(protocol);
    let supervise = async move {
        let status = tokio::select! {
            result = &mut protocol => {
                result?;
                let Ok(status) = timeout(GRACE, target.child.wait()).await else { return Ok(None) };
                status.map_err(acp_error)?
            }
            status = target.child.wait() => {
                target.stop_group();
                timeout(GRACE, protocol).await.unwrap_or(Ok(()))?;
                status.map_err(acp_error)?
            }
        };
        Ok::<_, Error>(Some(status))
    };
    tokio::pin!(supervise);
    let capture = stderr_tail(stderr);
    tokio::pin!(capture);
    let (status, diagnostic) = tokio::select! {
        status = &mut supervise => (status?, timeout(GRACE, capture).await.unwrap_or_default()),
        diagnostic = &mut capture => (supervise.await?, diagnostic),
    };
    if let Some(status) = status
        && !status.success()
    {
        return Err(acp_error(format!(
            "target exited with {status}: {diagnostic}"
        )));
    }
    Ok(())
}

#[cfg(unix)]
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
