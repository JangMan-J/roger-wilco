//! ACP transport face over authenticated Wilco peer QUIC streams.
//!
//! Wilco's peer link already authenticates the remote daemon (KeyChain, owner
//! signature, TLS key binding) and checks `peer.redb` admission. This crate
//! adapts an [`AcpStream`] as an ACP transport for the official
//! `agent-client-protocol` SDK and can proxy an accepted peer stream to a
//! locally launched ACP agent process.

pub use agent_client_protocol::AcpAgentConfig;
use agent_client_protocol::{AcpAgent, ByteStreams, ConnectTo, Error, Role};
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

/// Serve one accepted peer ACP stream as a local agent process.
///
/// The conductor exposes the child process as the ACP agent to the authenticated
/// remote peer. The process is spawned per stream and torn down with the stream.
pub async fn serve_agent(stream: AcpStream, config: AcpAgentConfig) -> Result<(), Error> {
    let agent = AcpAgent::new(config);
    let conductor = ConductorImpl::new_agent("wilco-acp", AgentOnly(agent));
    conductor.run(WilcoAcpTransport::new(stream)).await
}

/// Accept every inbound ACP stream on `node` and proxy each to a fresh instance
/// of the configured local ACP agent process.
pub async fn serve_peer_agent(node: Arc<Node>, config: AcpAgentConfig) -> Result<(), Error> {
    let mut incoming = node
        .take_acp_streams()
        .ok_or_else(|| Error::internal_error().data("ACP stream receiver already taken"))?;
    while let Some(stream) = incoming.recv().await {
        let peer = stream.peer().to_string();
        let config = config.clone();
        tokio::spawn(async move {
            if let Err(e) = serve_agent(stream, config).await {
                eprintln!("wilco-acp: peer {peer}: {e}");
            }
        });
    }
    Ok(())
}
