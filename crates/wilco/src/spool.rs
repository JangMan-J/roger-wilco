//! Exit-safe origin spool and event-driven dispatch (`protocol.md` §3,
//! `implementation.md` §2.3, §3.2). The home daemon commits a client's pre-signed
//! submission into `ORIGIN_OUTBOX_*` before forwarding, returns a signed `queued`
//! receipt so the caller can exit, and dispatches without polling whenever a
//! usable route opens, recording the target's verified proof in `ORIGIN_PROOFS`.
use crate::link::{
    Code, Reject, frame_type, invalid_frame, obj, req_field, req_str, req_u64, unauthorized,
    unavailable,
};
use crate::mailbox::mail_record;
use crate::peer::Node;
use crate::peer::relay::{append_via, with_author_chain};
use crate::peer_db::{OutboxOp, OutboxSend};
use roger_crypto::ed25519_strict::b64_decode_fixed;
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::{
    attach_authority_sig, mail_signing_input, op_signing_input, validate_offer_body,
    verify_authority_sig, verify_mail, verify_op_result,
};
use roger_wire::blob::{Descriptor, digest};
use roger_wire::canon::Value;
use std::sync::Arc;

fn with_req(mut frame: Value, req: i64) -> Value {
    if let Value::Obj(ref mut pairs) = frame {
        pairs.retain(|(k, _)| k != "req");
        pairs.push(("req".into(), Value::Int(req)));
    }
    frame
}

fn queued_mail_receipt(
    node: &Node,
    authority: &str,
    from: &str,
    mail: &str,
    envelope_sha256: &str,
) -> Result<Value, Reject> {
    let hlc = node.tick_hlc()?;
    let queued = obj(vec![
        ("type", Value::str("queued")),
        ("kind", Value::str("mail")),
        ("target_peer", Value::str(authority)),
        ("from", Value::str(from)),
        ("mail", Value::str(mail)),
        ("envelope_sha256", Value::str(envelope_sha256)),
        ("hlc", Value::Int(hlc)),
    ]);
    let ident = node.identity();
    Ok(attach_authority_sig(&ident, &queued, false)?)
}

fn queued_op_receipt(
    node: &Node,
    host: &str,
    from: &str,
    id: &str,
    request_sha256: &str,
) -> Result<Value, Reject> {
    let hlc = node.tick_hlc()?;
    let queued = obj(vec![
        ("type", Value::str("queued")),
        ("kind", Value::str("op")),
        ("target_peer", Value::str(host)),
        ("from", Value::str(from)),
        ("id", Value::str(id)),
        ("request_sha256", Value::str(request_sha256)),
        ("hlc", Value::Int(hlc)),
    ]);
    let ident = node.identity();
    Ok(attach_authority_sig(&ident, &queued, false)?)
}

/// Spool before forwarding. Prefer the accepting authority's proof on a live link.
pub(crate) async fn queue_send(
    node: &Arc<Node>,
    caller: &KeyChain,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    let authority = req_str(frame, "authority")?.to_string();
    let record = mail_record(frame)?;
    let from = req_str(&record, "from")?.to_string();
    let mail = req_str(&record, "mail")?.to_string();
    if from != caller.id32() {
        return Err(unauthorized("from is not the authenticated client"));
    }
    let (_, envelope_sha256) =
        mail_signing_input(&record).map_err(|e| invalid_frame(e.to_string()))?;
    // A recorded target proof answers an identical retry before fresh checks.
    if let Some(proof) = node.db().origin_proof("mail", &from, &mail)?
        && let Some(proof_frame) = proof.get("proof_frame")
    {
        if req_str(&proof, "target_peer")? != authority
            || req_str(proof_frame, "envelope_sha256")? != envelope_sha256
        {
            return Err(Reject::new(
                Code::Conflict,
                "different Mail already accepted",
            ));
        }
        return Ok(with_req(proof_frame.clone(), req));
    }
    if let Some(item) = node
        .db()
        .outbox_sends()?
        .into_iter()
        .find(|s| s.from == from && s.mail == mail)
    {
        if item.target != authority || item.envelope_sha256 != envelope_sha256 {
            return Err(Reject::new(Code::Conflict, "different pending Mail"));
        }
        if let Some(proof) = inline(node, Submission::Mail(item)).await? {
            return Ok(with_req(proof, req));
        }
        let signed = queued_mail_receipt(node, &authority, &from, &mail, &envelope_sha256)?;
        return Ok(with_req(signed, req));
    }
    let (_, key_seq) =
        verify_mail(&record, caller).map_err(|e| unauthorized(format!("author signature: {e}")))?;
    if key_seq != caller.active_key_seq() {
        return Err(unauthorized(
            "unseen Mail must be signed under the current key",
        ));
    }
    let lease = if let Some(blob) = record.get("blob") {
        let d = Descriptor::parse(blob).map_err(|e| invalid_frame(e.to_string()))?;
        let node2 = node.clone();
        let id = from.clone();
        Some(
            tokio::task::spawn_blocking(move || node2.blobs.import(&id, d))
                .await
                .map_err(|e| unavailable(e.to_string()))??,
        )
    } else {
        None
    };
    let send_frame = frame.without_keys(&["req"])?;
    let order = node.db().spool_send(
        &authority,
        &from,
        &mail,
        &envelope_sha256,
        &send_frame,
        lease.as_ref(),
    )?;
    drop(lease);
    let item = OutboxSend {
        target: authority.clone(),
        order,
        from: from.clone(),
        mail: mail.clone(),
        envelope_sha256: envelope_sha256.clone(),
        send_frame,
    };
    if let Some(proof) = inline(node, Submission::Mail(item)).await? {
        return Ok(with_req(proof, req));
    }
    let signed = queued_mail_receipt(node, &authority, &from, &mail, &envelope_sha256)?;
    Ok(with_req(signed, req))
}

/// Spool a local client's pre-signed `op` to a remote decision host.
pub(crate) async fn queue_op(
    node: &Arc<Node>,
    caller: &KeyChain,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    let body = req_field(frame, "body")?;
    let host = req_str(body, "host")?.to_string();
    let from = req_str(body, "from")?.to_string();
    let id = req_str(body, "id")?.to_string();
    if from != caller.id32() {
        return Err(unauthorized("op.from is not the authenticated client"));
    }
    let (preimage, request_sha256) =
        op_signing_input(body).map_err(|e| invalid_frame(e.to_string()))?;
    if let Some(proof) = node.db().origin_proof("op", &from, &id)?
        && proof.get("target_peer").and_then(Value::as_str) == Some(host.as_str())
        && let Some(proof_frame) = proof.get("proof_frame")
    {
        verify_op_result(proof_frame, &host, &from, &id, Some(body)).map_err(|_| {
            Reject::new(
                Code::Conflict,
                "operation body conflicts with recorded proof",
            )
        })?;
        return Ok(with_req(proof_frame.clone(), req));
    }
    if let Some(held) = node
        .db()
        .outbox_ops()?
        .into_iter()
        .find(|o| o.from == from && o.id == id && o.host == host)
    {
        if held.request_sha256 != request_sha256 {
            return Err(Reject::new(
                Code::Conflict,
                "operation body conflicts with pending request",
            ));
        }
        if let Some(proof) = inline(node, Submission::Op(held)).await? {
            return Ok(with_req(proof, req));
        }
        let signed = queued_op_receipt(node, &host, &from, &id, &request_sha256)?;
        return Ok(with_req(signed, req));
    }
    let key_seq = req_u64(body, "key_seq")?;
    let sig = b64_decode_fixed::<64>(req_str(frame, "sig")?)
        .map_err(|e| invalid_frame(format!("sig: {e}")))?;
    caller
        .verify_sig_at(key_seq, &preimage, &sig)
        .map_err(|e| unauthorized(format!("op signature: {e}")))?;
    let lease = if body.get("op").and_then(Value::as_str) == Some("offer") {
        validate_offer_body(body).map_err(|e| invalid_frame(e.to_string()))?;
        if let Some(ttl_val) = body.get("ttl_ms")
            && ttl_val.as_i64().is_none_or(|n| n <= 0)
        {
            return Err(invalid_frame("ttl_ms must be positive"));
        }
        if let Some(blob) = body.get("blob") {
            let d = Descriptor::parse(blob).map_err(|e| invalid_frame(e.to_string()))?;
            let node2 = node.clone();
            let client_id = from.clone();
            Some(
                tokio::task::spawn_blocking(move || node2.blobs.import(&client_id, d))
                    .await
                    .map_err(|e| unavailable(e.to_string()))??,
            )
        } else {
            None
        }
    } else {
        None
    };
    let op_frame = frame.without_keys(&["req"])?;
    let order = node.db().spool_op(
        &host,
        &from,
        &id,
        &request_sha256,
        &op_frame,
        lease.as_ref(),
    )?;
    drop(lease);
    let item = OutboxOp {
        host: host.clone(),
        order,
        from: from.clone(),
        id: id.clone(),
        request_sha256: request_sha256.clone(),
        op_frame,
    };
    if let Some(proof) = inline(node, Submission::Op(item)).await? {
        return Ok(with_req(proof, req));
    }
    let signed = queued_op_receipt(node, &host, &from, &id, &request_sha256)?;
    Ok(with_req(signed, req))
}

enum Submission {
    Mail(OutboxSend),
    Op(OutboxOp),
}

// Both outboxes allocate from the same durable order counter. A route event
// arriving during a dispatch marks that row for one further attempt. A failed
// attempt alone is not a reason to redispatch.
impl Submission {
    fn start(
        self,
        node: &Arc<Node>,
        route_event: bool,
    ) -> Option<tokio::task::JoinHandle<Result<Value, Reject>>> {
        let order = match &self {
            Self::Mail(m) => m.order,
            Self::Op(o) => o.order,
        };
        {
            let mut flights = node.inflight.lock().unwrap();
            if let Some(dirty) = flights.get_mut(&order) {
                *dirty |= route_event;
                return None;
            }
            flights.insert(order, false);
        }
        let node = node.clone();
        Some(tokio::spawn(async move {
            if !route_event {
                let target = match &self {
                    Self::Mail(m) => &m.target,
                    Self::Op(op) => &op.host,
                };
                if let Ok(None) = node.route_next_hop(target)
                    && let Ok(Some(hop)) = node.next_hop(target, false)
                {
                    node.ensure_peer_connected(&hop).await;
                }
            }
            loop {
                let result = match &self {
                    Self::Mail(item) => dispatch_send(&node, item).await,
                    Self::Op(item) => dispatch_op(&node, item).await,
                };
                let mut flights = node.inflight.lock().unwrap();
                if flights.remove(&order) == Some(true)
                    && result.as_ref().is_err_and(|e| e.code == Code::Unavailable)
                {
                    flights.insert(order, false);
                    continue;
                }
                return result;
            }
        }))
    }
}

/// On a slow route the daemon retains both the in-progress transfer and the
/// durable intent. Dropping the JoinHandle does not cancel the transfer.
async fn inline(node: &Arc<Node>, item: Submission) -> Result<Option<Value>, Reject> {
    let Some(task) = item.start(node, false) else {
        return Ok(None);
    };
    match tokio::time::timeout(std::time::Duration::from_secs(2), task).await {
        Err(_) => Ok(None),
        Ok(Err(e)) => Err(unavailable(e.to_string())),
        Ok(Ok(Err(e))) if e.code == Code::Unavailable => Ok(None),
        Ok(Ok(result)) => result.map(Some),
    }
}

pub(crate) async fn dispatch_pending(node: Arc<Node>) {
    let sends = node
        .db()
        .outbox_sends()
        .unwrap_or_default()
        .into_iter()
        .map(Submission::Mail);
    let ops = node
        .db()
        .outbox_ops()
        .unwrap_or_default()
        .into_iter()
        .map(Submission::Op);
    for item in sends.chain(ops) {
        item.start(&node, true);
    }
}

/// Read a remote accepting authority's signed `receipt` by forwarding over the
/// peer graph and returning the reply to the local caller.
pub(crate) async fn remote_receipt(
    node: &Arc<Node>,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    let authority = req_str(frame, "authority")?;
    let next = node
        .route_next_hop(authority)?
        .ok_or_else(|| unavailable("no route to the accepting authority"))?;
    let link = node
        .link_to(&next)
        .ok_or_else(|| unavailable("no live link to the next hop"))?;
    let forwarded = append_via(node, frame)?;
    let reply = link.request(&forwarded).await?;
    Ok(with_req(reply.without_keys(&["via"])?, req))
}

/// Read a remote decision host's `op_status` by forwarding over the peer graph
/// and returning the verified-host reply to the local caller.
pub(crate) async fn remote_op_status(
    node: &Arc<Node>,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    let host = req_str(frame, "host")?;
    let next = node
        .route_next_hop(host)?
        .ok_or_else(|| unavailable("no route to the decision host"))?;
    let link = node
        .link_to(&next)
        .ok_or_else(|| unavailable("no live link to the next hop"))?;
    let forwarded = append_via(node, frame)?;
    let reply = link.request(&forwarded).await?;
    Ok(with_req(reply.without_keys(&["via"])?, req))
}

/// Stream the locally retained blob to satisfy one `blob_need` from the acceptor.
pub(crate) async fn fulfill_blob_need(
    node: &Node,
    link: &Arc<crate::peer::bulk::Link>,
    reply: &Value,
    lease: &crate::blob_store::TransferLease,
) -> Result<(), Reject> {
    let id = digest(reply, "transfer_id").map_err(|e| invalid_frame(e.to_string()))?;
    let want_manifest = reply.get("want_manifest").and_then(Value::as_bool) == Some(true);
    let ranges = if want_manifest {
        Vec::new()
    } else {
        let v = reply
            .get("missing_ranges")
            .ok_or_else(|| invalid_frame("blob_need lacks missing_ranges"))?;
        crate::peer::bulk::parse_ranges(v, lease.entries.len())?
    };
    link.stream(&node.blobs.files, lease, id, want_manifest, &ranges)
        .await
}

async fn dispatch_send(node: &Arc<Node>, item: &OutboxSend) -> Result<Value, Reject> {
    let next = node
        .route_next_hop(&item.target)?
        .ok_or_else(|| unavailable("no route to target"))?;
    let link = node
        .link_to(&next)
        .ok_or_else(|| unavailable("no live link to next hop"))?;
    let frame = with_author_chain(node, &append_via(node, &item.send_frame)?)?;
    let descriptor = match item.send_frame.get("blob") {
        Some(blob) => Some(Descriptor::parse(blob).map_err(|e| invalid_frame(e.to_string()))?),
        None => None,
    };
    let lease = match &descriptor {
        Some(d) => {
            let node2 = node.clone();
            let root = d.root;
            Some(
                tokio::task::spawn_blocking(move || node2.blobs.open(node2.db(), root))
                    .await
                    .map_err(|e| unavailable(e.to_string()))??,
            )
        }
        None => None,
    };
    let mut rx = link.open_request(&frame).await?;
    loop {
        let reply = link.reply(&mut rx).await?;
        match frame_type(&reply) {
            "blob_need" => {
                let lease = lease
                    .as_ref()
                    .ok_or_else(|| invalid_frame("blob_need for a body Mail"))?;
                fulfill_blob_need(node, &link, &reply, lease).await?;
            }
            "accepted" => {
                let pin = node.db().pin(&item.target)?;
                verify_authority_sig(&reply, &item.target, pin.as_ref())
                    .map_err(|e| unauthorized(format!("accepted proof: {e}")))?;
                if reply.get("from").and_then(Value::as_str) != Some(item.from.as_str())
                    || reply.get("mail").and_then(Value::as_str) != Some(item.mail.as_str())
                    || reply.get("envelope_sha256").and_then(Value::as_str)
                        != Some(item.envelope_sha256.as_str())
                {
                    return Err(invalid_frame("accepted proof names a different Mail"));
                }
                let proof = reply.without_keys(&["req", "via"])?;
                node.db().settle_outbox_send(
                    &item.target,
                    item.order,
                    &item.from,
                    &item.mail,
                    &proof,
                    descriptor.as_ref().map(|d| &d.value),
                )?;
                drop(lease);
                node.blobs.collect(node.db())?;
                return Ok(proof);
            }
            "error" => return Err(crate::peer::bulk::reject_from_frame(&reply)),
            other => {
                return Err(invalid_frame(format!(
                    "unexpected dispatch reply {other:?}"
                )));
            }
        }
    }
}

async fn dispatch_op(node: &Arc<Node>, item: &OutboxOp) -> Result<Value, Reject> {
    let next = node
        .route_next_hop(&item.host)?
        .ok_or_else(|| unavailable("no route to host"))?;
    let link = node
        .link_to(&next)
        .ok_or_else(|| unavailable("no live link to next hop"))?;
    let frame = append_via(node, &item.op_frame)?;
    let descriptor = match item.op_frame.get("body").and_then(|b| b.get("blob")) {
        Some(blob) => Some(Descriptor::parse(blob).map_err(|e| invalid_frame(e.to_string()))?),
        None => None,
    };
    let lease = match &descriptor {
        Some(d) => {
            let node2 = node.clone();
            let root = d.root;
            Some(
                tokio::task::spawn_blocking(move || node2.blobs.open(node2.db(), root))
                    .await
                    .map_err(|e| unavailable(e.to_string()))??,
            )
        }
        None => None,
    };
    let mut rx = link.open_request(&frame).await?;
    loop {
        let reply = link.reply(&mut rx).await?;
        match frame_type(&reply) {
            "blob_need" => {
                let lease = lease
                    .as_ref()
                    .ok_or_else(|| invalid_frame("blob_need for a blob-free op"))?;
                fulfill_blob_need(node, &link, &reply, lease).await?;
            }
            "op_result" => {
                verify_op_result(
                    &reply,
                    &item.host,
                    &item.from,
                    &item.id,
                    item.op_frame.get("body"),
                )
                .map_err(|e| unauthorized(format!("op_result: {e}")))?;
                let stored = reply.without_keys(&["req", "via"])?;
                node.db().settle_outbox_op(
                    &item.host,
                    item.order,
                    &item.from,
                    &item.id,
                    &stored,
                    descriptor.as_ref().map(|d| &d.value),
                )?;
                drop(lease);
                if descriptor.is_some() {
                    node.blobs.collect(node.db())?;
                }
                return Ok(stored);
            }
            "error" => return Err(crate::peer::bulk::reject_from_frame(&reply)),
            other => {
                return Err(invalid_frame(format!(
                    "unexpected dispatch op reply {other:?}"
                )));
            }
        }
    }
}
