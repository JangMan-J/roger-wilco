//! ACP transport face over authenticated Wilco peer QUIC streams.
//!
//! Wilco's peer link already authenticates the remote daemon (KeyChain, owner
//! signature, TLS key binding) and checks `peer.redb` admission. This crate turns
//! an [`AcpStream`] into an ACP transport for the official
//! `agent-client-protocol` SDK: ACP NDJSON passes unchanged over the
//! bidirectional QUIC stream.

use agent_client_protocol::{ByteStreams, ConnectTo, Error, Role};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};
use wilco::peer::AcpStream;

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
