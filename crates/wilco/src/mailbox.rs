//! Direct Mail custody at the accepting peer, mailbox reads, settlement and
//! signed receipts (`protocol.md` §3, `implementation.md` §2.3).

use crate::link::{Reject, invalid_frame, obj, req_str, req_u64, unauthorized, unavailable};
use crate::peer::Node;
use crate::peer_db::{Committed, RECEIPT_PAGE};
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::{attach_authority_sig, mail_signing_input, verify_mail};
use roger_wire::canon::{Value, canon_bytes};
use roger_wire::hlc::hlc_wall_ms;
use roger_wire::wire::{MAX_CLOCK_SKEW_MS, MAX_CONTROL_FRAME_BYTES, now_unix_ms};

/// Non-settling `pull` pages stop adding items past this many bytes after the first.
const PULL_PAGE_BYTES: usize = 200 * 1024;
const PULL_MAX_LIMIT: u64 = 200;

fn with_req(frame: &Value, req: i64) -> Value {
    let Value::Obj(mut pairs) = frame.clone() else {
        return frame.clone();
    };
    pairs.retain(|(k, _)| k != "req");
    pairs.push(("req".to_string(), Value::Int(req)));
    Value::Obj(pairs)
}

/// The Mail record carried by a `send` frame: routing fields removed and any
/// verifier `auth.chain` stripped, so it holds exactly the signed content.
pub(crate) fn mail_record(frame: &Value) -> Result<Value, Reject> {
    let Value::Obj(mut pairs) = frame.without_keys(&["type", "req", "authority", "via"])? else {
        return Err(invalid_frame("send must be an object"));
    };
    for (key, value) in &mut pairs {
        if key == "auth" {
            *value = value.without_keys(&["chain"])?;
        }
    }
    Ok(Value::Obj(pairs))
}

/// Accept a direct `send` from the authenticated home client `caller`.
pub(crate) async fn send(
    node: &std::sync::Arc<Node>,
    caller: &KeyChain,
    frame: &Value,
    req: i64,
    link: Option<&crate::peer::bulk::Link>,
) -> Result<Value, Reject> {
    let authority = req_str(frame, "authority")?;
    if authority != node.id32() {
        return crate::spool::queue_send(node, caller, frame, req).await;
    }
    let record = mail_record(frame)?;
    let group = match record.get("kind").and_then(Value::as_str) {
        Some("direct") => None,
        Some("group") => {
            let group = req_str(&record, "group")?;
            if crate::peer::groups::group_owner(group)? != authority {
                return Err(invalid_frame("a group post's authority is the group owner"));
            }
            if roger_wire::wire::is_peer_board_group(group) {
                return Err(unauthorized(
                    "only the owning peer posts to its .peer board",
                ));
            }
            Some(group.to_string())
        }
        _ => return Err(invalid_frame("mail.kind must be direct or group")),
    };
    let from = req_str(&record, "from")?;
    let mail = req_str(&record, "mail")?;
    if from != caller.id32() {
        return Err(unauthorized("from is not the authenticated client"));
    }
    let (_, envelope_sha256) = mail_signing_input(&record)?;

    // A committed identity answers before any current-key or clock check.
    match node.db().committed_mail(from, mail, &envelope_sha256)? {
        Committed::Same(accepted) => return Ok(with_req(&accepted, req)),
        Committed::Different => {
            return Err(Reject::new(
                crate::link::Code::Conflict,
                "different signed content already holds this (from, mail)",
            ));
        }
        Committed::Unseen => {}
    }

    let (_, key_seq) =
        verify_mail(&record, caller).map_err(|e| unauthorized(format!("author signature: {e}")))?;
    if key_seq != caller.active_key_seq() {
        return Err(unauthorized(
            "unseen Mail must be signed under the current key",
        ));
    }
    if let Some(claim) = record.get("claim")
        && req_str(claim, "host")? != node.id32()
    {
        return Err(unauthorized("claim is not hosted by this authority"));
    }
    let remote_hlc = record
        .get("hlc")
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid_frame("mail.hlc"))?;
    if hlc_wall_ms(remote_hlc) - now_unix_ms()? > MAX_CLOCK_SKEW_MS {
        return Err(invalid_frame("mail.hlc is more than 300,000 ms ahead"));
    }

    match &group {
        None => {
            if !node.db().is_enrolled(req_str(&record, "to")?)? {
                return Err(Reject::new(
                    crate::link::Code::NotFound,
                    "recipient is not enrolled",
                ));
            }
        }
        Some(group) => {
            let Some(rec) = node.db().group(group)? else {
                return Err(Reject::new(
                    crate::link::Code::NotFound,
                    "group is not reserved",
                ));
            };
            if rec.get("retired").and_then(Value::as_bool) == Some(true) {
                return Err(unauthorized("group is retired"));
            }
            if let Some(max_bytes) = rec.get("max_bytes").and_then(Value::as_u64) {
                let charged = crate::peer_db::article_charged_bytes(&record)?;
                if charged > max_bytes {
                    return Err(invalid_frame(format!(
                        "article size {charged} exceeds group max_bytes {max_bytes}"
                    )));
                }
            }
        }
    }
    let lease = if let Some(blob) = record.get("blob") {
        let d = roger_wire::blob::Descriptor::parse(blob)?;
        Some(if let Some(link) = link {
            link.receive(node, req, d).await?
        } else {
            let node = node.clone();
            let id = from.to_owned();
            tokio::task::spawn_blocking(move || node.blobs.import(&id, d))
                .await
                .map_err(|e| unavailable(e.to_string()))??
        })
    } else {
        None
    };
    if group.is_some() {
        let res = node
            .accept_group_post(
                &record,
                &envelope_sha256,
                caller,
                remote_hlc,
                lease.as_ref(),
                link.is_some(),
            )
            .await;
        drop(lease);
        if res.is_err() && record.get("claim").is_some() {
            let _ = crate::offers::reap_expired(node);
        }
        return Ok(with_req(&res?, req));
    }
    let outcome =
        node.db()
            .accept_direct(&record, &envelope_sha256, caller, lease.as_ref(), || {
                let ident = node.identity();
                let hlc = node.tick_hlc_with(Some(remote_hlc))?;
                let accepted = obj(vec![
                    ("envelope_sha256", Value::str(envelope_sha256.clone())),
                    ("from", Value::str(from)),
                    ("hlc", Value::Int(hlc)),
                    ("mail", Value::str(mail)),
                    ("type", Value::str("accepted")),
                ]);
                Ok((
                    hlc,
                    attach_authority_sig(&ident, &accepted, link.is_some())?,
                ))
            });
    drop(lease);
    let outcome = match outcome {
        Ok(o) => o,
        Err(e) => {
            if record.get("claim").is_some() {
                let _ = crate::offers::reap_expired(node);
            }
            return Err(e.into());
        }
    };
    match outcome {
        Committed::Same(accepted) => {
            node.commit_notify.notify_waiters();
            Ok(with_req(&accepted, req))
        }
        Committed::Different => Err(Reject::new(
            crate::link::Code::Conflict,
            "different signed content already holds this (from, mail)",
        )),
        Committed::Unseen => Err(unavailable("custody was not committed")),
    }
}

/// Report the accepting authority for a direct-Mail address known to this peer.
pub fn resolve(node: &Node, frame: &Value, req: i64) -> Result<Value, Reject> {
    let address = req_str(frame, "address")?;
    let authority = node.resolve_home(address)?.ok_or_else(|| {
        Reject::new(
            crate::link::Code::NotFound,
            "address has no known home peer",
        )
    })?;
    Ok(obj(vec![
        ("address", Value::str(address)),
        ("authority", Value::str(authority)),
        ("req", Value::Int(req)),
        ("type", Value::str("resolved")),
    ]))
}

fn own_mailbox<'a>(caller: Option<&KeyChain>, frame: &'a Value) -> Result<&'a str, Reject> {
    let address = req_str(frame, "address")?;
    match caller {
        Some(chain) if chain.id32() == address => Ok(address),
        _ => Err(unauthorized(
            "only the mailbox's client reads or settles it",
        )),
    }
}

pub(crate) fn format_delivery_item(
    node: &Node,
    address: &str,
    item: &crate::peer_db::MailboxItem,
) -> Result<Value, Reject> {
    let chain = node
        .db()
        .pin(&item.from)?
        .ok_or_else(|| unavailable("author chain missing"))?;
    let field = |k: &str| item.stored.get(k).cloned();
    let mut pairs = vec![
        ("chain", chain.to_value()),
        (
            "mail",
            field("envelope").ok_or_else(|| unavailable("stored envelope missing"))?,
        ),
        ("seq", Value::Int(item.seq as i64)),
        ("settled", Value::Bool(item.settled)),
        ("to", Value::str(address)),
    ];
    if let Some(hlc) = field("accepted_hlc") {
        pairs.push(("accepted_hlc", hlc));
    }
    // A group delivery carries its placement proof (`protocol.md` §4).
    if let Some(group) = field("group") {
        let owner = roger_wire::wire::validate_group_name(group.as_str().unwrap_or(""))?;
        let owner_chain = node
            .db()
            .pin(owner)?
            .ok_or_else(|| unavailable("group owner chain missing"))?;
        pairs.push(("group", group));
        for k in ["article", "owner_sig", "owner_signer_key_seq"] {
            pairs.push((k, field(k).ok_or_else(|| unavailable("placement missing"))?));
        }
        pairs.push(("group_owner_chain", owner_chain.to_value()));
    }
    Ok(obj(pairs))
}

/// `pull(address, after, limit)` → `pull_result(messages, next_after, high_water, has_more)`.
pub fn pull(
    node: &Node,
    caller: Option<&KeyChain>,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    let address = own_mailbox(caller, frame)?;
    let after = req_u64(frame, "after")?;
    let limit = req_u64(frame, "limit")?;
    if !(1..=PULL_MAX_LIMIT).contains(&limit) {
        return Err(invalid_frame("limit must be 1..=200"));
    }
    let (items, high_water) = node.db().mailbox_page(address, after, limit as usize)?;
    let mut messages = Vec::new();
    let mut bytes = 0usize;
    let mut next_after = after;
    for item in items {
        let message = format_delivery_item(node, address, &item)?;
        let size = canon_bytes(&message)?.len();
        if !messages.is_empty()
            && (bytes + size > PULL_PAGE_BYTES || bytes + size + 512 > MAX_CONTROL_FRAME_BYTES)
        {
            break;
        }
        bytes += size;
        next_after = item.seq;
        messages.push(message);
    }
    Ok(obj(vec![
        ("has_more", Value::Bool(next_after < high_water)),
        ("high_water", Value::Int(high_water as i64)),
        ("messages", Value::Arr(messages)),
        ("next_after", Value::Int(next_after as i64)),
        ("req", Value::Int(req)),
        ("type", Value::str("pull_result")),
    ]))
}

/// `ack(address, seq)` or `ack_through(address, through_seq)` → `acked`.
pub fn ack(
    node: &Node,
    caller: Option<&KeyChain>,
    frame: &Value,
    req: i64,
    through: bool,
) -> Result<Value, Reject> {
    let address = own_mailbox(caller, frame)?;
    let (key, first, last) = if through {
        let last = req_u64(frame, "through_seq")?;
        ("through_seq", 1, last)
    } else {
        let seq = req_u64(frame, "seq")?;
        ("seq", seq, seq)
    };
    if last == 0 {
        return Err(invalid_frame("mailbox sequences start at 1"));
    }
    let hlc = node.tick_hlc_with(None)?;
    node.db().settle(address, first, last, hlc)?;
    node.blobs.collect(node.db())?;
    Ok(obj(vec![
        ("address", Value::str(address)),
        (key, Value::Int(last as i64)),
        ("req", Value::Int(req)),
        ("type", Value::str("acked")),
    ]))
}

/// Signed `receipt` for a Mail identity accepted by this peer.
pub fn receipt(node: &Node, frame: &Value, req: i64) -> Result<Value, Reject> {
    let from = req_str(frame, "from")?;
    let mail = req_str(frame, "mail")?;
    if req_str(frame, "authority")? != node.id32() {
        return Err(unavailable(
            "no route to the accepting authority from this peer",
        ));
    }
    let after = match frame.get("after_recipient") {
        None => None,
        Some(v) => Some(v.as_str().ok_or_else(|| invalid_frame("after_recipient"))?),
    };
    let Some(page) = node.db().receipt(from, mail, after)? else {
        return Err(Reject::new(
            crate::link::Code::NotFound,
            "no Mail committed under this identity",
        ));
    };
    debug_assert!(page.settlements.len() <= RECEIPT_PAGE);
    let settlements = page
        .settlements
        .into_iter()
        .map(|(recipient, hlc)| {
            obj(vec![
                ("recipient", Value::str(recipient)),
                ("settled_hlc", Value::Int(hlc)),
            ])
        })
        .collect();
    let unsigned = obj(vec![
        ("accepted_hlc", Value::Int(page.accepted_hlc)),
        ("envelope_sha256", Value::str(page.envelope_sha256)),
        ("from", Value::str(from)),
        ("has_more", Value::Bool(page.has_more)),
        ("mail", Value::str(mail)),
        ("settlements", Value::Arr(settlements)),
        ("type", Value::str("receipt")),
    ]);
    let ident = node.identity();
    Ok(with_req(
        &attach_authority_sig(&ident, &unsigned, true)?,
        req,
    ))
}
