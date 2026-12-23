//! The lifetime of one donor, from launch to the end of its connection.
use crate::AcpAgentConfig;
use agent_client_protocol::{Channel, Client, ConnectTo, Error};
use std::process::Stdio;
use std::sync::Arc;
use tokio::process::{Child, Command};

#[cfg(unix)]
pub(super) mod guard;
#[cfg(windows)]
mod windows;

pub(super) struct Target {
    #[cfg(unix)]
    group: Option<crate::group::Group>,
    #[cfg(unix)]
    lifetime: Option<std::os::unix::net::UnixStream>,
    #[cfg(windows)]
    job: Option<windows::Job>,
    pub child: Child,
}

impl Target {
    pub fn spawn(config: &AcpAgentConfig, stderr: Stdio) -> std::io::Result<Self> {
        Self::launch(config, stderr, false)
    }

    fn launch(
        config: &AcpAgentConfig,
        stderr: Stdio,
        #[cfg_attr(windows, allow(unused_variables))] local_open: bool,
    ) -> std::io::Result<Self> {
        #[cfg(unix)]
        let (mut command, lifetime) = if local_open {
            let (command, lifetime) = guard::command(config.command())?;
            (command, Some(lifetime))
        } else {
            (Command::new(config.command()), None)
        };
        #[cfg(unix)]
        command.process_group(0).kill_on_drop(!local_open);
        #[cfg(windows)]
        let mut command = Command::new(config.command());
        #[cfg(windows)]
        let job = windows::Job::prepare(command.kill_on_drop(true))?;
        command.args(config.arguments()).envs(config.environment());
        #[cfg(unix)]
        if let Some(profile) = crate::lend::Profile::from_config(config) {
            profile.launch(&mut command);
        }
        let child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(stderr)
            .spawn()?;
        #[cfg(windows)]
        job.assign_and_resume(&child)?;
        Ok(Self {
            #[cfg(windows)]
            job: Some(job),
            #[cfg(unix)]
            group: if local_open {
                None
            } else {
                crate::group::Group::new(&child)
            },
            #[cfg(unix)]
            lifetime,
            child,
        })
    }

    fn stop(&mut self) {
        #[cfg(unix)]
        {
            self.lifetime.take();
            self.group.take();
        }
        #[cfg(windows)]
        self.job.take();
    }
}

pub(super) async fn connect(
    config: AcpAgentConfig,
    ingress: Channel,
    pid_slot: Option<Arc<std::sync::atomic::AtomicU32>>,
    records: Option<crate::records::Records>,
) -> Result<(), Error> {
    #[cfg(windows)]
    if records.is_none() && pid_slot.is_none() {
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
    let mut target =
        Target::launch(&config, Stdio::piped(), records.is_some()).map_err(acp_error)?;
    if let (Some(slot), Some(pid)) = (&pid_slot, target.child.id()) {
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
        // A donor that exits on its own can report a failure. Do not
        // attribute a status caused by our teardown to the donor.
        let exit = tokio::select! {
            result = &mut protocol => {
                result?;
                timeout(GRACE, target.child.wait()).await.ok().transpose().map_err(acp_error)?
            }
            status = target.child.wait() => {
                target.stop();
                timeout(GRACE, protocol).await.unwrap_or(Ok(()))?;
                Some(status.map_err(acp_error)?)
            }
        };
        target.stop();
        if exit.is_none() {
            let _ = timeout(GRACE, target.child.wait()).await;
        }
        Ok::<_, Error>(exit)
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
