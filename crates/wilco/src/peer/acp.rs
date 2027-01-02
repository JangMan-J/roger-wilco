//! Authenticated bidirectional ACP streams over a Wilco peer's QUIC link.
//!
//! A stream is opened directly on the authenticated `quinn::Connection` of an
//! admitted peer link. It starts with [`ACP_STREAM_MAGIC`], then carries raw
//! ACP NDJSON (or any bidirectional byte stream) with no per-message Wilco
//! control framing. Authentication is the peer link's existing KeyChain/admission
//! identity: `AcpStream::peer` is the authenticated remote daemon peer id.

use super::Node;
use crate::link::{Reject, unauthorized, unavailable};
use quinn::{RecvStream, SendStream};

/// First bytes on every ACP bidirectional stream. Versioned so later framing
/// changes can coexist with this initial format.
pub(crate) const ACP_STREAM_MAGIC: &[u8; 8] = b"ACP1\0\0\0\0";
pub(crate) const ACP_TARGET_MAGIC: &[u8; 8] = b"ACP1\0\0\0\x01";

/// One authenticated bidirectional QUIC stream carrying an ACP connection.
pub struct AcpStream {
    peer: String,
    pub(crate) target: Option<String>,
    send: SendStream,
    recv: RecvStream,
}

impl AcpStream {
    /// The authenticated remote peer daemon id.
    pub fn peer(&self) -> &str {
        &self.peer
    }

    /// Split into the QUIC send/receive halves. The peer identity is retained separately
    /// by the caller (or read before splitting).
    pub fn into_parts(self) -> (SendStream, RecvStream) {
        (self.send, self.recv)
    }
}

impl Node {
    /// Take the receiver for ACP streams accepted on this node's authenticated peer links.
    /// Call once at startup before accepting ACP connections.
    pub fn take_acp_streams(&self) -> Option<tokio::sync::mpsc::UnboundedReceiver<AcpStream>> {
        self.acp_rx.lock().ok()?.take()
    }

    /// Open an ACP bidirectional stream to an admitted peer over its live QUIC link.
    /// The peer must be admitted in `peer.redb`; the link is already mutually authenticated.
    pub async fn open_acp(self: &std::sync::Arc<Self>, peer: &str) -> Result<AcpStream, Reject> {
        self.open_acp_to(peer, None).await
    }

    pub(crate) async fn open_acp_to(
        self: &std::sync::Arc<Self>,
        peer: &str,
        target: Option<&str>,
    ) -> Result<AcpStream, Reject> {
        if self.db.admission(peer).map_err(Reject::from)?.is_none() {
            return Err(unauthorized("peer is not admitted"));
        }
        self.ensure_peer_connected(peer).await;
        let link = self
            .link_to(peer)
            .ok_or_else(|| unavailable("no live link to peer"))?;
        let (send, recv) = link.open_acp_stream(target).await?;
        Ok(AcpStream {
            peer: peer.to_string(),
            target: None,
            send,
            recv,
        })
    }

    /// Deliver an accepted ACP stream to the node's receiver. Returns false if no receiver exists.
    pub(crate) fn deliver_acp_stream(
        &self,
        peer: String,
        target: Option<String>,
        send: SendStream,
        recv: RecvStream,
    ) -> bool {
        self.acp_tx
            .send(AcpStream {
                peer,
                target,
                send,
                recv,
            })
            .is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::Node;
    use crate::peer::Config;
    use roger_wire::wire::DEFAULT_OFFER_TTL_MS;
    use std::net::SocketAddr;
    use std::time::Duration;
    use tokio::io::AsyncBufReadExt;

    async fn start_node(root: &std::path::Path) -> std::sync::Arc<Node> {
        Node::start(Config {
            data_dir: root.to_path_buf(),
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            discovery: false,
            default_offer_ttl_ms: DEFAULT_OFFER_TTL_MS,
        })
        .await
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn acp_bidi_stream_over_authenticated_quic_link() {
        let tmp = tempfile::tempdir().unwrap();
        let a = start_node(&tmp.path().join("a")).await;
        let b = start_node(&tmp.path().join("b")).await;

        // Owner-side admission both ways, same records pass/join commits.
        for (from, to) in [(&a, &b), (&b, &a)] {
            from.db()
                .commit_admission(
                    to.identity().chain(),
                    &to.owner_chain().unwrap(),
                    &to.local_addr().to_string(),
                    1,
                )
                .unwrap();
        }

        let mut incoming = b.take_acp_streams().expect("acp receiver");
        // No startup dial was possible: admission happened after startup.
        // A verified roster advertises B's current endpoint; the local hint is stale.
        b.publish_board().await.unwrap();
        let board = b.db().board(b.id32()).unwrap().unwrap();
        a.db().put_board(b.id32(), &board, None).unwrap();
        a.db()
            .update_admission(b.id32(), Some("127.0.0.1:1"), Some("other"), true)
            .unwrap();

        let stream = a.open_acp(b.id32()).await.unwrap();
        assert_eq!(stream.peer(), b.id32());
        let record = a.db().admission(b.id32()).unwrap().unwrap();
        assert_eq!(
            record.get("endpoint"),
            Some(&roger_wire::canon::Value::str(b.local_addr().to_string()))
        );
        assert_eq!(
            record.get("alias"),
            Some(&roger_wire::canon::Value::str("other"))
        );

        let received = tokio::time::timeout(Duration::from_secs(10), incoming.recv())
            .await
            .unwrap()
            .expect("inbound acp stream");
        assert_eq!(received.peer(), a.id32());

        // ACP wire is NDJSON JSON-RPC both ways.
        let (mut a_send, a_recv) = stream.into_parts();
        let (mut b_send, b_recv) = received.into_parts();
        let mut a_recv = tokio::io::BufReader::new(a_recv);
        let mut b_recv = tokio::io::BufReader::new(b_recv);

        let request = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{}}\n";
        a_send.write_all(request).await.unwrap();
        let mut line = String::new();
        b_recv.read_line(&mut line).await.unwrap();
        assert_eq!(line.as_bytes(), request);

        let response = b"{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{}}\n";
        b_send.write_all(response).await.unwrap();
        let mut reply = String::new();
        a_recv.read_line(&mut reply).await.unwrap();
        assert_eq!(reply.as_bytes(), response);

        drop(a_send);
        drop(b_send);
    }
}
