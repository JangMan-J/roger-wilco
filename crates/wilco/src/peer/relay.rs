//! Pass-through `via` relays and bounded bulk piping (`protocol.md` §1,
//! `implementation.md` §3.2). A relay forwards the signed Mail and its replies
//! without taking persistent custody, and pipes matching unidirectional bulk
//! streams record-by-record in bounded buffers, touching no store lock or disk.
use super::Node;
use super::bulk::Link;
use crate::link::{Reject, frame_type, invalid_frame, req_field, req_str, unavailable};
use roger_wire::blob::{Digest, digest};
use roger_wire::canon::Value;
use roger_wire::cdc::CDC_MAX;
use roger_wire::wire::MAX_VIA_HOPS;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tokio::io::AsyncReadExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

/// Maximum concurrent pass-through pipes on one relay.
pub(crate) const MAX_ACTIVE_RELAY_PIPES: usize = 16;

pub(crate) struct Relay {
    pipes: Mutex<HashMap<Digest, PipeRoute>>,
    permits: Arc<Semaphore>,
}

struct PipeRoute {
    downstream: Arc<Link>,
    _permit: OwnedSemaphorePermit,
}

impl Relay {
    pub(crate) fn new() -> Self {
        Self {
            pipes: Mutex::default(),
            permits: Arc::new(Semaphore::new(MAX_ACTIVE_RELAY_PIPES)),
        }
    }
}

/// Append this peer to `via`, rejecting duplicate/malformed IDs, self-reference
/// and paths already at the transit cap (`protocol.md` §1).
pub(crate) fn append_via(node: &Node, frame: &Value) -> Result<Value, Reject> {
    let mut via: Vec<String> = Vec::new();
    if let Some(v) = frame.get("via") {
        for id in v
            .as_arr()
            .ok_or_else(|| invalid_frame("via must be an array"))?
        {
            let id = id
                .as_str()
                .ok_or_else(|| invalid_frame("via entries are id32 strings"))?;
            if !roger_wire::wire::is_id32(id) || via.iter().any(|p| p == id) {
                return Err(invalid_frame("malformed or duplicate via"));
            }
            via.push(id.to_string());
        }
    }
    if via.iter().any(|p| p == node.id32()) {
        return Err(invalid_frame("via already contains this peer"));
    }
    if via.len() >= MAX_VIA_HOPS {
        return Err(unavailable("via transit cap reached"));
    }
    via.push(node.id32().to_string());
    let mut out = frame.without_keys(&["via", "req"])?;
    if let Value::Obj(ref mut pairs) = out {
        pairs.push((
            "via".into(),
            Value::Arr(via.into_iter().map(Value::Str).collect()),
        ));
    }
    Ok(out)
}

/// Ensure a forwarded `send` carries the author's chain so the acceptor can verify.
pub(crate) fn with_author_chain(node: &Node, frame: &Value) -> Result<Value, Reject> {
    if frame.get("auth").and_then(|a| a.get("chain")).is_some() {
        return Ok(frame.clone());
    }
    let from = req_str(frame, "from")?;
    let chain = node
        .db()
        .pin(from)?
        .ok_or_else(|| unavailable("author chain not pinned for forwarding"))?;
    let mut out = frame.clone();
    if let Value::Obj(ref mut pairs) = out {
        for (k, v) in pairs.iter_mut() {
            if k == "auth"
                && let Value::Obj(auth) = v
            {
                auth.push(("chain".into(), chain.to_value()));
            }
        }
    }
    Ok(out)
}

impl Node {
    /// Register a pass-through pipe for `transfer_id` toward `downstream`.
    fn relay_register(&self, id: Digest, downstream: Arc<Link>) -> Result<(), Reject> {
        let permit = self
            .relay
            .permits
            .clone()
            .try_acquire_owned()
            .map_err(|_| unavailable("relay pipe capacity reached"))?;
        self.relay
            .pipes
            .lock()
            .map_err(|_| unavailable("relay lock"))?
            .insert(
                id,
                PipeRoute {
                    downstream,
                    _permit: permit,
                },
            );
        Ok(())
    }

    pub(crate) fn relay_has_route(&self, id: &Digest) -> bool {
        self.relay
            .pipes
            .lock()
            .is_ok_and(|pipes| pipes.contains_key(id))
    }

    fn relay_remove(&self, id: &Digest) {
        if let Ok(mut pipes) = self.relay.pipes.lock() {
            pipes.remove(id);
        }
    }

    /// Pipe an inbound bulk stream matching a registered relay route. Returns
    /// `Some(stream)` when no route matched (caller handles it locally), or `None`
    /// when the stream was consumed by a pipe. Bounded by one record buffer.
    pub(crate) async fn relay_pipe(
        &self,
        _upstream_peer: &str,
        id: Digest,
        mut incoming: quinn::RecvStream,
    ) -> Option<quinn::RecvStream> {
        let route = self.relay.pipes.lock().ok().and_then(|mut p| p.remove(&id));
        let Some(route) = route else {
            return Some(incoming);
        };
        let Ok(mut out) = route.downstream.conn.open_uni().await else {
            return None;
        };
        let _ = out.set_priority(0);
        if out.write_all(&id).await.is_err() {
            return None;
        }
        let mut buf = vec![0u8; 32 + CDC_MAX];
        while let Ok(n) = incoming.read_u32().await {
            if n == 0 {
                let _ = out.write_all(&[0; 4]).await;
                let _ = out.finish();
                break;
            }
            if !(1..=CDC_MAX as u32).contains(&n) {
                break;
            }
            let len = n as usize;
            if incoming.read_exact(&mut buf[..32 + len]).await.is_err() {
                break;
            }
            if out.write_all(&n.to_be_bytes()).await.is_err()
                || out.write_all(&buf[..32 + len]).await.is_err()
            {
                break;
            }
        }
        None
    }

    /// Forward an inbound `send` whose authority is remote: relay it toward the
    /// next hop, pipe any bulk transfer, and relay the terminal reply upstream.
    /// Writes replies directly to `upstream`; returns `Ok(None)`.
    pub(crate) async fn relay_send(
        self: &Arc<Self>,
        upstream: &Link,
        frame: &Value,
        req_up: i64,
    ) -> Result<Option<Value>, Reject> {
        let authority = req_str(frame, "authority")?;
        let next = self
            .route_next_hop(authority)?
            .ok_or_else(|| unavailable("no route to the accepting authority"))?;
        let downstream = self
            .link_to(&next)
            .ok_or_else(|| unavailable("no live link to the next hop"))?;
        let forwarded = with_author_chain(self, &append_via(self, frame)?)?;
        let mut rx = downstream.open_request(&forwarded).await?;
        let mut pipe_id: Option<Digest> = None;
        loop {
            let reply = downstream.reply(&mut rx).await?;
            let ty = frame_type(&reply);
            let mut out = reply.without_keys(&["req", "via"])?;
            if let Value::Obj(ref mut pairs) = out {
                pairs.push(("req".into(), Value::Int(req_up)));
            }
            match ty {
                "blob_need" => {
                    let id =
                        digest(&reply, "transfer_id").map_err(|e| invalid_frame(e.to_string()))?;
                    self.relay_register(id, downstream.clone())?;
                    pipe_id = Some(id);
                    upstream.write(&out).await?;
                }
                "accepted" | "queued" | "error" => {
                    if let Some(id) = pipe_id {
                        self.relay_remove(&id);
                    }
                    upstream.write(&out).await?;
                    return Ok(None);
                }
                _ => {
                    if let Some(id) = pipe_id {
                        self.relay_remove(&id);
                    }
                    return Err(invalid_frame(format!("unexpected relay reply {ty:?}")));
                }
            }
        }
    }

    /// Forward an inbound `op`/`op_status` whose host is remote and relay the reply
    /// (piping any `blob_need` bulk transfer on `op`, such as a blob-bearing offer).
    pub(crate) async fn relay_op(
        self: &Arc<Self>,
        upstream: &Link,
        frame: &Value,
        req_up: i64,
    ) -> Result<Option<Value>, Reject> {
        if frame_type(frame) != "op" {
            let host = req_str(frame, "host")?;
            return self.relay_query(upstream, frame, req_up, host).await;
        }
        let host = req_str(req_field(frame, "body")?, "host")?;
        let next = self
            .route_next_hop(host)?
            .ok_or_else(|| unavailable("no route to the decision host"))?;
        let downstream = self
            .link_to(&next)
            .ok_or_else(|| unavailable("no live link to the next hop"))?;
        let forwarded = append_via(self, frame)?;
        let mut rx = downstream.open_request(&forwarded).await?;
        let mut pipe_id: Option<Digest> = None;
        loop {
            let reply = downstream.reply(&mut rx).await?;
            let ty = frame_type(&reply);
            let mut out = reply.without_keys(&["req", "via"])?;
            if let Value::Obj(ref mut pairs) = out {
                pairs.push(("req".into(), Value::Int(req_up)));
            }
            match ty {
                "blob_need" => {
                    let id =
                        digest(&reply, "transfer_id").map_err(|e| invalid_frame(e.to_string()))?;
                    self.relay_register(id, downstream.clone())?;
                    pipe_id = Some(id);
                    upstream.write(&out).await?;
                }
                "op_result" | "queued" | "error" => {
                    if let Some(id) = pipe_id {
                        self.relay_remove(&id);
                    }
                    upstream.write(&out).await?;
                    return Ok(None);
                }
                _ => {
                    if let Some(id) = pipe_id {
                        self.relay_remove(&id);
                    }
                    return Err(invalid_frame(format!("unexpected relay op reply {ty:?}")));
                }
            }
        }
    }

    /// Forward an inbound `receipt` whose authority is remote and relay the reply.
    pub(crate) async fn relay_receipt(
        self: &Arc<Self>,
        upstream: &Link,
        frame: &Value,
        req_up: i64,
    ) -> Result<Option<Value>, Reject> {
        let authority = req_str(frame, "authority")?;
        self.relay_query(upstream, frame, req_up, authority).await
    }

    /// Forward an inbound `blob_fetch` whose `authority` is remote, registering
    /// a reverse bulk pipe back to `upstream` when `blob_ready` carries a stream.
    pub(crate) async fn relay_blob_fetch(
        self: &Arc<Self>,
        upstream: &Arc<Link>,
        frame: &Value,
        req_up: i64,
    ) -> Result<(), Reject> {
        let authority = req_str(frame, "authority")?;
        let next = self
            .route_next_hop(authority)?
            .ok_or_else(|| unavailable("no route to the blob authority"))?;
        let downstream = self
            .link_to(&next)
            .ok_or_else(|| unavailable("no live link to the next hop"))?;
        let forwarded = append_via(self, frame)?;
        let reply = downstream.request(&forwarded).await?;
        if frame_type(&reply) != "blob_ready" {
            return Err(invalid_frame("expected blob_ready"));
        }
        if reply.get("transfer_id").is_some_and(|v| !v.is_null()) {
            let id = digest(&reply, "transfer_id").map_err(|e| invalid_frame(e.to_string()))?;
            self.relay_register(id, upstream.clone())?;
            // The authority opens its bulk stream right after `blob_ready`, so it
            // can arrive (and be held as early) before this route existed.
            if let Some(stream) = downstream.take_early(&id) {
                let node = self.clone();
                let peer = downstream.peer.clone();
                tokio::spawn(async move {
                    node.relay_pipe(&peer, id, stream).await;
                });
            }
        }
        let mut out = reply.without_keys(&["req", "via"])?;
        if let Value::Obj(ref mut pairs) = out {
            pairs.push(("req".into(), Value::Int(req_up)));
        }
        upstream.write(&out).await?;
        Ok(())
    }

    async fn relay_query(
        self: &Arc<Self>,
        upstream: &Link,
        frame: &Value,
        req_up: i64,
        target: &str,
    ) -> Result<Option<Value>, Reject> {
        let next = self
            .route_next_hop(target)?
            .ok_or_else(|| unavailable("no route to the query target"))?;
        let downstream = self
            .link_to(&next)
            .ok_or_else(|| unavailable("no live link to the next hop"))?;
        let forwarded = append_via(self, frame)?;
        let reply = downstream.request(&forwarded).await?;
        let mut out = reply.without_keys(&["req", "via"])?;
        if let Value::Obj(ref mut pairs) = out {
            pairs.push(("req".into(), Value::Int(req_up)));
        }
        upstream.write(&out).await?;
        Ok(None)
    }
}
