//! Decision host (§5). The single redb writer serializes claim, close and custody checks.
use crate::link::{
    Code, Reject, invalid_frame, obj, req_field, req_str, req_u64, unauthorized, unavailable,
};
use crate::peer::Node;
use crate::peer_db::{META, OFFER_BLOB_EXPIRY, OFFERS, OPS, PINS, db_err, decode, merge_pin};
use redb::{ReadableDatabase, ReadableTable, WriteTransaction};
use roger_crypto::ed25519_strict::{b64_decode_fixed, b64_encode};
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::{
    MailClaimRef, op_signing_input, outcome_signing_input, validate_offer_body,
};
use roger_wire::blob::Descriptor;
use roger_wire::canon::{Value, canon_bytes};
use roger_wire::wire::{check_id32, check_token_id, is_valid_local_group_name, now_unix_ms};
use std::io;
use std::sync::Arc;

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

/// Release blob references for claimed offers whose validity window `[at_ms, expires_ms)`
/// has elapsed on the host's clock, without background timers or failing reads on clock rollback.
pub(crate) fn reap_expired(node: &Node) -> io::Result<()> {
    let now = now_unix_ms().ok();
    let has_expired = {
        let txn = node.db().db.begin_read().map_err(db_err)?;
        let meta = txn.open_table(META).map_err(db_err)?;
        let hwm = match meta.get(CLOCK).map_err(db_err)? {
            Some(row) => Some(i64::from_be_bytes(row.value().try_into().map_err(db_err)?)),
            None => None,
        };
        let Some(cutoff) = (match (now, hwm) {
            (Some(n), Some(h)) if n >= h => Some(n),
            (_, Some(h)) => Some(h),
            (Some(n), None) => Some(n),
            (None, None) => None,
        }) else {
            return Ok(());
        };
        let expiry = txn.open_table(OFFER_BLOB_EXPIRY).map_err(db_err)?;
        let mut iter = expiry.iter().map_err(db_err)?;
        match iter.next() {
            Some(Ok((k, _))) => k.value().0 <= cutoff,
            Some(Err(e)) => return Err(db_err(e)),
            None => false,
        }
    };
    if !has_expired {
        return Ok(());
    }

    let txn = node.db().db.begin_write().map_err(db_err)?;
    let mut released_any = false;
    {
        let mut meta = txn.open_table(META).map_err(db_err)?;
        let hwm = match meta.get(CLOCK).map_err(db_err)? {
            Some(row) => Some(i64::from_be_bytes(row.value().try_into().map_err(db_err)?)),
            None => None,
        };
        let now = now_unix_ms().ok();
        let cutoff = match (now, hwm) {
            (Some(n), Some(h)) if n >= h => {
                meta.insert(CLOCK, n.to_be_bytes().as_slice())
                    .map_err(db_err)?;
                n
            }
            (Some(n), None) => {
                meta.insert(CLOCK, n.to_be_bytes().as_slice())
                    .map_err(db_err)?;
                n
            }
            (_, Some(h)) => h,
            (None, None) => return Ok(()),
        };
        drop(meta);

        let mut expired: Vec<(i64, String, String)> = Vec::new();
        {
            let expiry = txn.open_table(OFFER_BLOB_EXPIRY).map_err(db_err)?;
            for row in expiry.iter().map_err(db_err)? {
                let (k, _) = row.map_err(db_err)?;
                let (exp, issuer, offer) = k.value();
                if exp > cutoff {
                    break;
                }
                expired.push((exp, issuer.to_string(), offer.to_string()));
            }
        }
        if !expired.is_empty() {
            let mut expiry = txn.open_table(OFFER_BLOB_EXPIRY).map_err(db_err)?;
            for (exp, issuer, offer) in &expired {
                expiry
                    .remove((*exp, issuer.as_str(), offer.as_str()))
                    .map_err(db_err)?;
            }
            drop(expiry);

            let mut to_release = Vec::new();
            {
                let mut offers = txn.open_table(OFFERS).map_err(db_err)?;
                for (_, issuer, offer) in &expired {
                    let Some(state) = offers
                        .get((issuer.as_str(), offer.as_str()))
                        .map_err(db_err)?
                        .map(|row| decode(row.value()))
                        .transpose()?
                    else {
                        continue;
                    };
                    if state.get("blob_held").and_then(Value::as_bool) != Some(true) {
                        continue;
                    }
                    if let Some(blob) = state
                        .get("opening")
                        .and_then(|o| o.get("request"))
                        .and_then(|r| r.get("body"))
                        .and_then(|b| b.get("blob"))
                    {
                        to_release.push(blob.clone());
                    }
                    if let Value::Obj(mut pairs) = state {
                        pairs.retain(|(k, _)| k != "blob_held");
                        pairs.push(("blob_held".into(), Value::Bool(false)));
                        offers
                            .insert(
                                (issuer.as_str(), offer.as_str()),
                                canon_bytes(&Value::Obj(pairs))?.as_slice(),
                            )
                            .map_err(db_err)?;
                    }
                }
            }
            for blob in to_release {
                crate::blob_store::release(&txn, &blob)?;
                released_any = true;
            }
        }
    }
    txn.commit().map_err(db_err)?;
    if released_any {
        node.blobs.collect(node.db())?;
    }
    Ok(())
}

/// The offer ID addresses its current terminal outcome. The accepted claim/close
/// ID addresses that same proof. A competing request created no OPS row.
pub(crate) fn status(node: &Node, frame: &Value, req: i64) -> Result<Value, Reject> {
    if req_str(frame, "host")? != node.id32() {
        return Err(unavailable("wrong decision host"));
    }
    let _ = reap_expired(node);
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
        let ident = self.node.identity();
        extra.extend([
            ("host", Value::str(self.node.id32())),
            ("actor", Value::str(self.from)),
            ("id", Value::str(self.id)),
            ("at_ms", Value::Int(now)),
            ("key_seq", Value::Int(ident.active_key_seq() as i64)),
            ("request_sha256", Value::str(&self.hash)),
            ("status", Value::str(status)),
        ]);
        let decision = obj(extra);
        let sig = ident.sign(&outcome_signing_input(&decision)?);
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

pub(crate) async fn handle(
    node: &Arc<Node>,
    frame: &Value,
    req: i64,
    link: Option<&crate::peer::bulk::Link>,
) -> Result<Value, Reject> {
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

    let lease = if op == "offer" {
        validate_offer_body(body).map_err(|e| invalid_frame(e.to_string()))?;
        let ttl = if body.get("ttl_ms").is_some() {
            req_u64(body, "ttl_ms")? as i64
        } else {
            node.default_offer_ttl_ms
        };
        if ttl <= 0 || now_unix_ms()?.checked_add(ttl).is_none() {
            return Err(invalid_frame("invalid or overflowing ttl_ms"));
        }
        if let Some(blob) = body.get("blob") {
            let d = Descriptor::parse(blob).map_err(|e| invalid_frame(e.to_string()))?;
            Some(if let Some(link) = link {
                link.receive(node, req, d).await?
            } else {
                let node2 = node.clone();
                let client_id = from.to_owned();
                tokio::task::spawn_blocking(move || node2.blobs.import(&client_id, d))
                    .await
                    .map_err(|e| unavailable(e.to_string()))??
            })
        } else {
            None
        }
    } else {
        None
    };

    let mut released_blob = false;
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
        let held_blob = existing
            .as_ref()
            .and_then(|e| e.get("blob_held"))
            .and_then(Value::as_bool)
            == Some(true);
        let mut claim_expires: Option<i64> = None;
        let mut close_release_blob: Option<Value> = None;
        let (proof, opening, next_blob_held) = if op == "offer" {
            let ttl = if body.get("ttl_ms").is_some() {
                req_u64(body, "ttl_ms")? as i64
            } else {
                node.default_offer_ttl_ms
            };
            if ttl <= 0 || now.checked_add(ttl).is_none() {
                return Err(invalid_frame("invalid or overflowing ttl_ms"));
            }
            if let Some(lease) = &lease {
                lease.retain(&txn)?;
            }
            (
                request.proof("opened", now, vec![("ttl_ms", Value::Int(ttl))])?,
                None,
                lease.is_some(),
            )
        } else {
            let opening = req_field(existing.as_ref().unwrap(), "opening")?;
            let d = req_field(opening, "body")?;
            if now < req_u64(d, "at_ms")? as i64 {
                return Err(unavailable("host clock before opening"));
            }
            let mut fields = vec![("issuer", Value::str(issuer)), ("offer", Value::str(offer))];
            let (status, next_held) = if op == "claim" {
                let ttl = req_u64(d, "ttl_ms")? as i64;
                let expires = now
                    .checked_add(ttl)
                    .ok_or_else(|| invalid_frame("expiry overflow"))?;
                fields.extend([
                    ("ttl_ms", Value::Int(ttl)),
                    ("expires_ms", Value::Int(expires)),
                ]);
                if held_blob {
                    claim_expires = Some(expires);
                }
                ("claimed", held_blob)
            } else {
                if held_blob {
                    close_release_blob = opening
                        .get("request")
                        .and_then(|r| r.get("body"))
                        .and_then(|b| b.get("blob"))
                        .cloned();
                }
                ("closed", false)
            };
            (
                request.proof(status, now, fields)?,
                Some(opening.clone()),
                next_held,
            )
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
        if next_blob_held || held_blob {
            state.push(("blob_held", Value::Bool(next_blob_held)));
        }
        ops.insert((from, id), canon_bytes(&obj(record))?.as_slice())
            .map_err(db_err)?;
        offers
            .insert((issuer, offer), canon_bytes(&obj(state))?.as_slice())
            .map_err(db_err)?;
        drop(ops);
        drop(offers);
        if let Some(expires) = claim_expires {
            txn.open_table(OFFER_BLOB_EXPIRY)
                .map_err(db_err)?
                .insert((expires, issuer, offer), ())
                .map_err(db_err)?;
        }
        if let Some(blob) = close_release_blob {
            crate::blob_store::release(&txn, &blob)?;
            released_blob = true;
        }
        (proof, opening)
    };
    txn.commit().map_err(db_err)?;
    drop(lease);
    if released_blob {
        node.blobs.collect(node.db())?;
    }
    let _ = reap_expired(node);
    result(node, &proof, opening.as_ref(), req)
}
