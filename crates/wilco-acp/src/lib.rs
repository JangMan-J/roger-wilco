//! ACP face over authenticated Wilco peer QUIC streams.
//!
//! Wilco's peer link already authenticates the remote daemon (KeyChain, owner
//! signature, TLS key binding) and checks `peer.redb` admission. This crate
//! adapts an [`AcpStream`] as an ACP transport for the official
//! `agent-client-protocol` SDK and exposes a [`AcpFace`] that accepts peer
//! streams and launches a local ACP agent process through an [`AcpLauncher`].

pub use agent_client_protocol::AcpAgentConfig;
use agent_client_protocol::{AcpAgent, BoxFuture, ByteStreams, ConnectTo, Error, Role};
use agent_client_protocol_conductor::{AgentOnly, ConductorImpl};
use std::sync::Arc;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
pub use wilco::peer::AcpStream;
use wilco::peer::Node;

/// ACP over one authenticated Wilco QUIC bidirectional stream.
pub struct WilcoAcpTransport {
    stream: AcpStream,
}

impl WilcoAcpTransport {
    pub fn new(stream: AcpStream) -> Self {
        Self { stream }
    }

    /// The authenticated remote peer daemon id carried by the Wilco link.
    pub fn peer(&self) -> &str {
        self.stream.peer()
    }
}

impl<Counterpart: Role> ConnectTo<Counterpart> for WilcoAcpTransport {
    async fn connect_to(self, peer: impl ConnectTo<Counterpart::Counterpart>) -> Result<(), Error> {
        let (send, recv) = self.stream.into_parts();
        ConnectTo::<Counterpart>::connect_to(
            ByteStreams::new(send.compat_write(), recv.compat()),
            peer,
        )
        .await
    }
}

/// Launcher boundary for a local ACP agent process.
///
/// Implement this to stage a sandbox, credentials, or a command wrapper; return
/// the process the SDK should spawn for a stream from `peer`.
pub trait AcpLauncher: Send + Sync + 'static {
    fn launch(&self, peer: &str) -> BoxFuture<'_, Result<AcpAgentConfig, Error>>;
}

/// Direct process launcher: runs the same command for every peer.
#[derive(Clone, Debug)]
pub struct ProcessLauncher {
    config: AcpAgentConfig,
}

impl ProcessLauncher {
    pub fn new(config: AcpAgentConfig) -> Self {
        Self { config }
    }
}

impl AcpLauncher for ProcessLauncher {
    fn launch(&self, _peer: &str) -> BoxFuture<'_, Result<AcpAgentConfig, Error>> {
        let config = self.config.clone();
        Box::pin(async move { Ok(config) })
    }
}

/// Serve one accepted peer ACP stream as a local agent process.
///
/// The conductor exposes the child process as the ACP agent to the authenticated
/// remote peer. The process is spawned per stream and torn down with the stream.
pub async fn serve_agent(stream: AcpStream, config: AcpAgentConfig) -> Result<(), Error> {
    let agent = AcpAgent::new(config);
    let conductor = ConductorImpl::new_agent("wilco-acp", AgentOnly(agent));
    conductor.run(WilcoAcpTransport::new(stream)).await
}

/// The ACP face attached to a Wilco node.
///
/// [`AcpFace::serve`] takes the node's inbound ACP stream receiver and runs one
/// agent process per accepted authenticated peer stream.
pub struct AcpFace {
    node: Arc<Node>,
    launcher: Arc<dyn AcpLauncher>,
}

impl AcpFace {
    pub fn new(node: Arc<Node>, launcher: impl AcpLauncher) -> Self {
        Self {
            node,
            launcher: Arc::new(launcher),
        }
    }

    pub fn with_launcher(node: Arc<Node>, launcher: Arc<dyn AcpLauncher>) -> Self {
        Self { node, launcher }
    }

    pub async fn serve(self) -> Result<(), Error> {
        let mut incoming = self
            .node
            .take_acp_streams()
            .ok_or_else(|| Error::internal_error().data("ACP stream receiver already taken"))?;
        while let Some(stream) = incoming.recv().await {
            let peer = stream.peer().to_string();
            let launcher = self.launcher.clone();
            tokio::spawn(async move {
                let config = match launcher.launch(&peer).await {
                    Ok(config) => config,
                    Err(e) => {
                        eprintln!("wilco-acp: launch for peer {peer}: {e}");
                        return;
                    }
                };
                if let Err(e) = serve_agent(stream, config).await {
                    eprintln!("wilco-acp: peer {peer}: {e}");
                }
            });
        }
        Ok(())
    }
}

/// Convenience: serve every inbound ACP stream on `node` with one fixed process
/// command.
pub async fn serve_peer_agent(node: Arc<Node>, config: AcpAgentConfig) -> Result<(), Error> {
    AcpFace::new(node, ProcessLauncher::new(config))
        .serve()
        .await
}
