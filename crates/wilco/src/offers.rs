//! Decision host (§5). The single redb writer serializes claim, close and custody checks.
use crate::link::{
    Code, Reject, invalid_frame, obj, req_field, req_str, req_u64, unauthorized, unavailable,
};
use crate::peer::Node;
use crate::peer_db::{META, OFFERS, OPS, PINS, db_err, decode, merge_pin};
use redb::{ReadableTable, WriteTransaction};
use roger_crypto::ed25519_strict::{b64_decode_fixed, b64_encode};
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::{MailClaimRef, op_signing_input, outcome_signing_input};
use roger_wire::canon::{Value, canon_bytes};
use roger_wire::wire::{check_id32, check_token_id, is_valid_local_group_name, now_unix_ms};
use std::io;

const CLOCK: &str = "host_clock_hwm_ms";
fn observe(txn: &WriteTransaction) -> io::Result<i64> {
    let mut meta = txn.open_table(META).map_err(db_err)?;
    let now = now_unix_ms()?;
    if let Some(row) = meta.get(CLOCK).map_err(db_err)?
        && now < i64::from_be_bytes(row.value().try_into().map_err(db_err)?)
    {
        return Err(io::Error::other(
            "host clock behind last decision or validity check",
        ));
    }
    meta.insert(CLOCK, now.to_be_bytes().as_slice())
        .map_err(db_err)?;
    Ok(now)
}

/// Called only for unseen, verified Mail after all file I/O. A false result
/// commits the observation alone, preventing a clock correction reopening a window.
pub(crate) fn check_claim(txn: &WriteTransaction, envelope: &Value) -> io::Result<bool> {
    let Some(claim) = envelope.get("claim") else {
        return Ok(true);
    };
    let claim = MailClaimRef::from_value(claim)?;
    let now = observe(txn)?;
    let offers = txn.open_table(OFFERS).map_err(db_err)?;
    let Some(row) = offers
        .get((claim.issuer.as_str(), claim.offer.as_str()))
        .map_err(db_err)?
    else {
        return Ok(false);
    };
    let offer = decode(row.value())?;
    let Some(d) = offer.get("proof").and_then(|p| p.get("body")) else {
        return Ok(false);
    };
    if d.get("status").and_then(Value::as_str) != Some("claimed") {
        return Ok(false);
    }
    let stamp = |k| {
        d.get(k)
            .and_then(Value::as_i64)
            .ok_or_else(|| db_err("invalid claim clock"))
    };
    if now < stamp("at_ms")? {
        return Err(io::Error::other("host clock before claim"));
    }
    Ok(d.get("actor") == envelope.get("from") && now < stamp("expires_ms")?)
}

fn result(node: &Node, proof: &Value, opening: Option<&Value>, req: i64) -> Result<Value, Reject> {
    let mut chains = vec![node.chain().to_value()];
    let mut actors = std::collections::HashSet::new();
    for p in std::iter::once(proof).chain(opening) {
        let actor = req_str(req_field(p, "body")?, "actor")?;
        if actors.insert(actor) {
            chains.push(
                node.db()
                    .pin(actor)?
                    .ok_or_else(|| unavailable("actor chain missing"))?
                    .to_value(),
            );
        }
    }
    let mut fields = vec![
        ("type", Value::str("op_result")),
        ("proof", proof.clone()),
        ("chains", Value::Arr(chains)),
        ("req", Value::Int(req)),
    ];
    if let Some(o) = opening {
        fields.push(("opening", o.clone()))
    }
    Ok(obj(fields))
}

fn stored(node: &Node, record: &Value, req: i64) -> Result<Value, Reject> {
    result(
        node,
        req_field(record, "op_result")?,
        record.get("opening"),
        req,
    )
}

/// The offer ID addresses its current terminal outcome. The accepted claim/close
/// ID addresses that same proof. A competing request created no OPS row.
pub(crate) fn status(node: &Node, frame: &Value, req: i64) -> Result<Value, Reject> {
    if req_str(frame, "host")? != node.id32() {
        return Err(unavailable("wrong decision host"));
    }
    let from = req_str(frame, "from")?;
    let id = req_str(frame, "id")?;
    if let Some(offer) = node.db().offer(from, id)?
        && let Some(proof) = offer.get("proof")
    {
        return result(node, proof, offer.get("opening"), req);
    }
    let record = node
        .db()
        .op(from, id)?
        .ok_or_else(|| Reject::new(Code::NotFound, "unknown operation"))?;
    stored(node, &record, req)
}

struct Request<'a> {
    node: &'a Node,
    body: &'a Value,
    sig: &'a str,
    from: &'a str,
    id: &'a str,
    hash: String,
}
impl Request<'_> {
    fn proof(&self, status: &str, now: i64, mut extra: Vec<(&str, Value)>) -> io::Result<Value> {
        extra.extend([
            ("host", Value::str(self.node.id32())),
            ("actor", Value::str(self.from)),
            ("id", Value::str(self.id)),
            ("at_ms", Value::Int(now)),
            (
                "key_seq",
                Value::Int(self.node.chain().active_key_seq() as i64),
            ),
            ("request_sha256", Value::str(&self.hash)),
            ("status", Value::str(status)),
        ]);
        let decision = obj(extra);
        let sig = self
            .node
            .identity()
            .sign(&outcome_signing_input(&decision)?);
        Ok(obj(vec![
            (
                "request",
                obj(vec![
                    ("body", self.body.clone()),
                    ("sig", Value::str(self.sig)),
                ]),
            ),
            ("body", decision),
            ("sig", Value::str(b64_encode(&sig))),
        ]))
    }
    fn replay(&self, existing: &Value, req: i64) -> Result<Value, Reject> {
        if req_str(existing, "request_sha256")? != self.hash {
            return Err(Reject::new(
                Code::Conflict,
                "operation ID already holds different content",
            ));
        }
        stored(self.node, existing, req)
    }
}

pub(crate) async fn handle(node: &Node, frame: &Value, req: i64) -> Result<Value, Reject> {
    let body = req_field(frame, "body")?;
    let op = req_str(body, "op")?;
    let from = req_str(body, "from")?;
    let id = req_str(body, "id")?;
    check_token_id(id, "operation")?;
    if req_str(body, "host")? != node.id32() {
        return Err(unavailable("wrong decision host"));
    }
    let actor = match frame.get("chain") {
        Some(c) => KeyChain::from_value(c)?,
        None => node
            .db()
            .pin(from)?
            .ok_or_else(|| unauthorized("missing actor chain"))?,
    };
    if actor.id32() != from || actor.home_peer().is_none() {
        return Err(unauthorized("expected client signer"));
    }
    let key_seq = req_u64(body, "key_seq")?;
    let (input, hash) = op_signing_input(body)?;
    let sig = req_str(frame, "sig")?;
    actor
        .verify_sig_at(key_seq, &input, &b64_decode_fixed(sig)?)
        .map_err(|e| unauthorized(e.to_string()))?;
    let request = Request {
        node,
        body,
        sig,
        from,
        id,
        hash,
    };
    if let Some(existing) = node.db().op(from, id)? {
        return request.replay(&existing, req);
    }
    if actor.active_key_seq() != key_seq {
        return Err(unauthorized(
            "unseen operation requires current signing key",
        ));
    }
    if op == "group_create" {
        let name = req_str(body, "name")?;
        if !is_valid_local_group_name(name) {
            return Err(invalid_frame("invalid local name"));
        }
        if actor.home_peer() != Some(node.id32()) || !node.db().is_enrolled(from)? {
            return Err(unauthorized("group creation requires home client"));
        }
        if name == "peer" {
            return Err(Reject::new(Code::Conflict, "board already reserved"));
        }
        let group = format!("{}.{name}", node.id32());
        let proof = node
            .db()
            .create_group(&group, from, id, &request.hash, || {
                request.proof(
                    "created",
                    now_unix_ms()?,
                    vec![("group", Value::str(&group))],
                )
            })?
            .map_err(|_| Reject::new(Code::Conflict, "group or operation ID already reserved"))?;
        return result(node, &proof, None, req);
    }
    let (issuer, offer) = match op {
        "claim" => (req_str(body, "issuer")?, req_str(body, "offer")?),
        "close" => (from, req_str(body, "offer")?),
        "offer" => (from, id),
        _ => return Err(invalid_frame("unknown operation")),
    };
    check_id32(issuer, "issuer")?;
    check_token_id(offer, "offer")?;
    let txn = node.db().db.begin_write().map_err(db_err)?;
    let (proof, opening) = {
        let mut ops = txn.open_table(OPS).map_err(db_err)?;
        if let Some(row) = ops.get((from, id)).map_err(db_err)? {
            return request.replay(&decode(row.value())?, req);
        }
        merge_pin(&mut txn.open_table(PINS).map_err(db_err)?, &actor)?;
        let mut offers = txn.open_table(OFFERS).map_err(db_err)?;
        let existing = offers
            .get((issuer, offer))
            .map_err(db_err)?
            .map(|r| decode(r.value()))
            .transpose()?;
        if op != "offer" && existing.is_none() {
            return Err(Reject::new(Code::NotFound, "offer not found"));
        }
        if let Some(held) = &existing
            && let Some(terminal) = held.get("proof")
        {
            return result(node, terminal, held.get("opening"), req);
        }
        let now = observe(&txn)?;
        let (proof, opening) = if op == "offer" {
            let ttl = if body.get("ttl_ms").is_some() {
                req_u64(body, "ttl_ms")? as i64
            } else {
                node.default_offer_ttl_ms
            };
            if ttl <= 0 || now.checked_add(ttl).is_none() {
                return Err(invalid_frame("invalid or overflowing ttl_ms"));
            }
            (
                request.proof("opened", now, vec![("ttl_ms", Value::Int(ttl))])?,
                None,
            )
        } else {
            let opening = req_field(existing.as_ref().unwrap(), "opening")?;
            let d = req_field(opening, "body")?;
            if now < req_u64(d, "at_ms")? as i64 {
                return Err(unavailable("host clock before opening"));
            }
            let mut fields = vec![("issuer", Value::str(issuer)), ("offer", Value::str(offer))];
            let status = if op == "claim" {
                let ttl = req_u64(d, "ttl_ms")? as i64;
                let expires = now
                    .checked_add(ttl)
                    .ok_or_else(|| invalid_frame("expiry overflow"))?;
                fields.extend([
                    ("ttl_ms", Value::Int(ttl)),
                    ("expires_ms", Value::Int(expires)),
                ]);
                "claimed"
            } else {
                "closed"
            };
            (request.proof(status, now, fields)?, Some(opening.clone()))
        };
        let mut record = vec![
            ("request_sha256", Value::str(&request.hash)),
            ("op_result", proof.clone()),
        ];
        let mut state = vec![("opening", opening.as_ref().unwrap_or(&proof).clone())];
        if let Some(open) = &opening {
            record.push(("opening", open.clone()));
            state.push(("proof", proof.clone()));
        }
        ops.insert((from, id), canon_bytes(&obj(record))?.as_slice())
            .map_err(db_err)?;
        offers
            .insert((issuer, offer), canon_bytes(&obj(state))?.as_slice())
            .map_err(db_err)?;
        (proof, opening)
    };
    txn.commit().map_err(db_err)?;
    result(node, &proof, opening.as_ref(), req)
}
