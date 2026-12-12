//! Decision-host `op` handling and `op_status` reads (`protocol.md` §5).
//!
//! S5 carries the spooled `op` transport and verifies `op_result` proofs; the
//! single-decision offer state machine (claim/close/TTL) is refined in S7. This
//! slice opens offers with idempotent `(from, id)` decisions and signed outcomes.
use crate::link::{
    Code, Reject, invalid_frame, obj, req_field, req_str, req_u64, unauthorized, unavailable,
};
use crate::peer::Node;
use roger_crypto::ed25519_strict::{b64_decode_fixed, b64_encode};
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::{op_signing_input, outcome_signing_input};
use roger_wire::canon::Value;
use roger_wire::wire::{DEFAULT_OFFER_TTL_MS, now_unix_ms};
use std::sync::Arc;

fn with_req(mut frame: Value, req: i64) -> Value {
    if let Value::Obj(ref mut pairs) = frame {
        pairs.retain(|(k, _)| k != "req");
        pairs.push(("req".into(), Value::Int(req)));
    }
    frame
}

fn op_result_reply(proof: &Value, actor: Option<&KeyChain>, host: &KeyChain, req: i64) -> Value {
    let mut chains = vec![host.to_value()];
    if let Some(actor) = actor {
        chains.push(actor.to_value());
    }
    obj(vec![
        ("type", Value::str("op_result")),
        ("proof", proof.clone()),
        ("chains", Value::Arr(chains)),
        ("req", Value::Int(req)),
    ])
}

/// Decide an unseen `op` (or return its recorded proof on an identical retry).
pub(crate) async fn handle(node: &Arc<Node>, frame: &Value, req: i64) -> Result<Value, Reject> {
    let body = req_field(frame, "body")?;
    let op = req_str(body, "op")?;
    let host = req_str(body, "host")?;
    let from = req_str(body, "from")?;
    let id = req_str(body, "id")?;
    let key_seq = req_u64(body, "key_seq")?;
    if host != node.id32() {
        return Err(unavailable("op host is not this peer"));
    }
    let actor = match frame.get("chain") {
        Some(c) => KeyChain::from_value(c).map_err(|e| unauthorized(format!("chain: {e}")))?,
        None => node
            .db()
            .pin(from)?
            .ok_or_else(|| unauthorized("missing actor chain"))?,
    };
    if actor.id32() != from {
        return Err(unauthorized("op.from is not the authenticated actor"));
    }
    let (preimage, request_sha256) =
        op_signing_input(body).map_err(|e| invalid_frame(e.to_string()))?;
    let sig_b64 = req_str(frame, "sig")?;
    let sig = b64_decode_fixed::<64>(sig_b64).map_err(|e| invalid_frame(format!("sig: {e}")))?;
    actor
        .verify_sig_at(key_seq, &preimage, &sig)
        .map_err(|e| unauthorized(format!("op signature: {e}")))?;

    if let Some(existing) = node.db().op(from, id)? {
        let stored_sha = existing
            .get("request_sha256")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if stored_sha != request_sha256 {
            return Err(Reject::new(
                Code::Conflict,
                "different op body holds this identity",
            ));
        }
        let proof = existing
            .get("op_result")
            .cloned()
            .ok_or_else(|| unavailable("stored op lacks its proof"))?;
        return Ok(op_result_reply(&proof, Some(&actor), node.chain(), req));
    }

    if op == "group_create" {
        return group_create(node, body, sig_b64, &actor, &request_sha256, req);
    }
    if op != "offer" {
        return Err(invalid_frame("only offer opening is decided in this slice"));
    }
    let ttl_ms = match body.get("ttl_ms") {
        Some(v) => v
            .as_i64()
            .ok_or_else(|| invalid_frame("ttl_ms must be a positive integer"))?,
        None => DEFAULT_OFFER_TTL_MS,
    };
    if ttl_ms <= 0 {
        return Err(invalid_frame("ttl_ms must be positive"));
    }
    let at_ms = now_unix_ms()?;
    at_ms
        .checked_add(ttl_ms)
        .ok_or_else(|| invalid_frame("open_at_ms + ttl_ms overflows"))?;
    node.db().put_offer(
        from,
        id,
        &obj(vec![
            ("state", Value::str("open")),
            ("ttl_ms", Value::Int(ttl_ms)),
            ("open_at_ms", Value::Int(at_ms)),
        ]),
    )?;
    let decision = obj(vec![
        ("actor", Value::str(from)),
        ("at_ms", Value::Int(at_ms)),
        ("host", Value::str(node.id32())),
        ("id", Value::str(id)),
        (
            "key_seq",
            Value::Int(node.identity().active_key_seq() as i64),
        ),
        ("request_sha256", Value::str(request_sha256.clone())),
        ("status", Value::str("opened")),
        ("ttl_ms", Value::Int(ttl_ms)),
    ]);
    let outcome = outcome_signing_input(&decision).map_err(|e| invalid_frame(e.to_string()))?;
    let host_sig = b64_encode(&node.identity().sign(&outcome));
    let proof = obj(vec![
        (
            "request",
            obj(vec![("body", body.clone()), ("sig", Value::str(sig_b64))]),
        ),
        ("body", decision),
        ("sig", Value::str(host_sig)),
    ]);
    node.db().put_op(
        from,
        id,
        &obj(vec![
            ("request_sha256", Value::str(request_sha256)),
            ("op_result", proof.clone()),
            ("status", Value::str("opened")),
        ]),
    )?;
    Ok(op_result_reply(&proof, Some(&actor), node.chain(), req))
}

/// Read a recorded decision proof by `(host, from, id)`.
pub(crate) fn status(node: &Node, frame: &Value, req: i64) -> Result<Value, Reject> {
    let host = req_str(frame, "host")?;
    let from = req_str(frame, "from")?;
    let id = req_str(frame, "id")?;
    if host != node.id32() {
        return Err(unavailable("op_status host is not this peer"));
    }
    let Some(record) = node.db().op(from, id)? else {
        return Err(Reject::new(
            Code::NotFound,
            "no op committed under this identity",
        ));
    };
    let proof = record
        .get("op_result")
        .cloned()
        .ok_or_else(|| unavailable("stored op lacks its proof"))?;
    let actor = node.db().pin(from)?;
    Ok(with_req(
        op_result_reply(&proof, actor.as_ref(), node.chain(), req),
        req,
    ))
}

/// Sign the decision body `D` as `"rpp-outcome/1\n" || C(D)` and assemble the
/// three-field proof `{request:{body,sig},body:D,sig}` (`protocol.md` §5).
pub(crate) fn sign_proof(
    node: &Node,
    body: &Value,
    sig_b64: &str,
    decision: Value,
) -> std::io::Result<Value> {
    let outcome = outcome_signing_input(&decision)?;
    let host_sig = b64_encode(&node.identity().sign(&outcome));
    Ok(obj(vec![
        (
            "request",
            obj(vec![("body", body.clone()), ("sig", Value::str(sig_b64))]),
        ),
        ("body", decision),
        ("sig", Value::str(host_sig)),
    ]))
}

/// `group_create`: an enrolled home client reserves `<P>.<name>` once; the
/// reservation, request and signed `created` decision commit together.
fn group_create(
    node: &Arc<Node>,
    body: &Value,
    sig_b64: &str,
    actor: &KeyChain,
    request_sha256: &str,
    req: i64,
) -> Result<Value, Reject> {
    let from = req_str(body, "from")?;
    let id = req_str(body, "id")?;
    let name = req_str(body, "name")?;
    if !roger_wire::wire::is_valid_local_group_name(name) {
        return Err(invalid_frame("invalid local group name"));
    }
    if actor.home_peer() != Some(node.id32()) || !node.db().is_enrolled(from)? {
        return Err(unauthorized("group_create requires a principal homed here"));
    }
    let group = format!("{}.{name}", node.id32());
    if name == "peer" {
        return Err(Reject::new(Code::Conflict, "the .peer board is reserved"));
    }
    let created = node
        .db()
        .create_group(&group, from, id, request_sha256, || {
            let decision = obj(vec![
                ("actor", Value::str(from)),
                ("at_ms", Value::Int(now_unix_ms()?)),
                ("group", Value::str(group.clone())),
                ("host", Value::str(node.id32())),
                ("id", Value::str(id)),
                (
                    "key_seq",
                    Value::Int(node.identity().active_key_seq() as i64),
                ),
                ("request_sha256", Value::str(request_sha256)),
                ("status", Value::str("created")),
            ]);
            sign_proof(node, body, sig_b64, decision)
        })?;
    match created {
        Ok(proof) => Ok(op_result_reply(&proof, Some(actor), node.chain(), req)),
        Err(()) => Err(Reject::new(
            Code::Conflict,
            "the name is reserved by another creation, or this identity holds a different body",
        )),
    }
}
