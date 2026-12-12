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
use roger_crypto::ed25519_strict::b64_decode_fixed;
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::{
    attach_authority_sig, mail_signing_input, op_signing_input, verify_authority_sig, verify_mail,
    verify_op_result,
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

/// Spool a local client's pre-signed Mail to a remote authority and return a
/// daemon-signed `queued` receipt. The client process may then exit.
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
        return Ok(with_req(proof_frame.clone(), req));
    }
    // Already spooled and awaiting dispatch: re-issue the queued receipt.
    if node
        .db()
        .outbox_sends()?
        .iter()
        .any(|s| s.from == from && s.mail == mail && s.target == authority)
    {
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
    node.db().spool_send(
        &authority,
        &from,
        &mail,
        &envelope_sha256,
        &send_frame,
        lease.as_ref(),
    )?;
    let signed = queued_mail_receipt(node, &authority, &from, &mail, &envelope_sha256)?;
    node.dispatch_notify.notify_waiters();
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
        .iter()
        .find(|o| o.from == from && o.id == id && o.host == host)
    {
        if held.request_sha256 != request_sha256 {
            return Err(Reject::new(
                Code::Conflict,
                "operation body conflicts with pending request",
            ));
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
    let op_frame = frame.without_keys(&["req"])?;
    node.db()
        .spool_op(&host, &from, &id, &request_sha256, &op_frame)?;
    let signed = queued_op_receipt(node, &host, &from, &id, &request_sha256)?;
    node.dispatch_notify.notify_waiters();
    Ok(with_req(signed, req))
}

/// Rescan after a dispatch only when it succeeded or failed transiently; a
/// permanent rejection stays spooled without spinning until a new event arrives.
fn should_retry(result: &Result<(), Reject>) -> bool {
    match result {
        Ok(()) => true,
        Err(e) => e.code == Code::Unavailable,
    }
}

/// Scan the origin spool and dispatch every item whose target now has a usable
/// route. Items without a route stay spooled; a later board/reconnect signal
/// rescans. In-flight items are skipped so one submission dispatches once.
pub(crate) async fn dispatch_pending(node: Arc<Node>) {
    let sends = node.db().outbox_sends().unwrap_or_default();
    for item in sends {
        let key = ("mail".to_string(), item.from.clone(), item.mail.clone());
        let inserted = node
            .inflight
            .lock()
            .map(|mut s| s.insert(key.clone()))
            .unwrap_or(false);
        if !inserted {
            continue;
        }
        if node.route_next_hop(&item.target).ok().flatten().is_none() {
            if let Ok(mut s) = node.inflight.lock() {
                s.remove(&key);
            }
            continue;
        }
        let node2 = node.clone();
        tokio::spawn(async move {
            let result = dispatch_send(&node2, item).await;
            if let Err(e) = &result {
                eprintln!("wilco: dispatch send: {e:?}");
            }
            if let Ok(mut s) = node2.inflight.lock() {
                s.remove(&key);
            }
            if should_retry(&result) {
                node2.dispatch_notify.notify_waiters();
            }
        });
    }
    let ops = node.db().outbox_ops().unwrap_or_default();
    for item in ops {
        let key = ("op".to_string(), item.from.clone(), item.id.clone());
        let inserted = node
            .inflight
            .lock()
            .map(|mut s| s.insert(key.clone()))
            .unwrap_or(false);
        if !inserted {
            continue;
        }
        if node.route_next_hop(&item.host).ok().flatten().is_none() {
            if let Ok(mut s) = node.inflight.lock() {
                s.remove(&key);
            }
            continue;
        }
        let node2 = node.clone();
        tokio::spawn(async move {
            let result = dispatch_op(&node2, item).await;
            if let Err(e) = &result {
                eprintln!("wilco: dispatch op: {e:?}");
            }
            if let Ok(mut s) = node2.inflight.lock() {
                s.remove(&key);
            }
            if should_retry(&result) {
                node2.dispatch_notify.notify_waiters();
            }
        });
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

async fn dispatch_send(node: &Arc<Node>, item: crate::peer_db::OutboxSend) -> Result<(), Reject> {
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
                node.blobs.collect(node.db())?;
                return Ok(());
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

async fn dispatch_op(node: &Arc<Node>, item: crate::peer_db::OutboxOp) -> Result<(), Reject> {
    let next = node
        .route_next_hop(&item.host)?
        .ok_or_else(|| unavailable("no route to host"))?;
    let link = node
        .link_to(&next)
        .ok_or_else(|| unavailable("no live link to next hop"))?;
    let frame = append_via(node, &item.op_frame)?;
    let reply = link.request(&frame).await?;
    if frame_type(&reply) != "op_result" {
        return Err(invalid_frame("expected op_result"));
    }
    verify_op_result(
        &reply,
        &item.host,
        &item.from,
        &item.id,
        item.op_frame.get("body"),
    )
    .map_err(|e| unauthorized(format!("op_result: {e}")))?;
    let stored = reply.without_keys(&["req", "via"])?;
    node.db()
        .settle_outbox_op(&item.host, item.order, &item.from, &item.id, &stored)?;
    Ok(())
}
