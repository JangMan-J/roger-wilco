//! ACP face at the Wilco peer boundary.
//!
//! Wilco's peer link already authenticates the remote daemon (KeyChain, owner
//! signature, TLS key binding) and checks `peer.redb` admission. This crate
//! adapts an [`AcpStream`] as an ACP transport for the official
//! `agent-client-protocol` SDK and exposes [`AcpFace`] at the peer daemon
//! boundary. Local ACP processes are homed Roger clients and live in
//! `roger-acp`.

use agent_client_protocol::{ByteStreams, ConnectTo, Error, Role};
pub use roger_acp::{
    AcpAgentConfig, AcpLauncher, ProcessLauncher, serve_agent_stdio, serve_agent_with_transport,
};
use std::sync::Arc;
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
use wilco::link::Reject;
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

    /// Open an ACP stream to an admitted peer over its live Wilco link.
    pub async fn open(node: &Node, peer: &str) -> Result<Self, Reject> {
        Ok(Self::new(node.open_acp(peer).await?))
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

/// Serve one accepted peer ACP stream as a local agent process.
pub async fn serve_agent(stream: AcpStream, config: AcpAgentConfig) -> Result<(), Error> {
    serve_agent_with_transport(WilcoAcpTransport::new(stream), config).await
}

/// The ACP face attached to a Wilco node.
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
