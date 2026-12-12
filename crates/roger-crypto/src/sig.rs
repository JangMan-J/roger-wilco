//! RPP domain-separated signing inputs and verifiers (`protocol.md` §§1–5, 7).

use crate::ed25519_strict::{b64_decode_fixed, b64_encode};
use crate::keychain::{KeyChain, SecretIdentity};
use roger_wire::canon::{Value, canon_bytes};
use roger_wire::sha256::{hex_decode_fixed, hex_encode, sha256, sha256_hex};
use roger_wire::wire::{
    IPC_VERSION, MAX_KEY_ROTATIONS, check_id32, check_token_id, validate_group_name,
};
use std::io;

fn invalid_sig(msg: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.into())
}

fn domain_canon(domain_with_lf: &[u8], obj: &Value) -> io::Result<Vec<u8>> {
    let canon = canon_bytes(obj)?;
    let mut out = Vec::with_capacity(domain_with_lf.len() + canon.len());
    out.extend_from_slice(domain_with_lf);
    out.extend_from_slice(&canon);
    Ok(out)
}

/// `"rpp-peer-owner/1\n" || C({next_pk_hash_0, owner, owner_key_seq, pk_0})` (`protocol.md` §2.1).
pub fn peer_owner_signing_input(
    pk_0: &[u8; 32],
    next_pk_hash_0: &[u8; 32],
    owner: &str,
    owner_key_seq: u64,
) -> io::Result<Vec<u8>> {
    check_id32(owner, "owner")?;
    if owner_key_seq > MAX_KEY_ROTATIONS {
        return Err(invalid_sig("owner_key_seq exceeds 64"));
    }
    let obj = Value::obj(vec![
        (
            "next_pk_hash_0".into(),
            Value::str(hex_encode(next_pk_hash_0)),
        ),
        ("owner".into(), Value::str(owner)),
        ("owner_key_seq".into(), Value::Int(owner_key_seq as i64)),
        ("pk_0".into(), Value::str(b64_encode(pk_0))),
    ]);
    domain_canon(b"rpp-peer-owner/1\n", &obj)
}

/// `"rpp-local-auth/1\n" || C({client, ipc_version: 1, key_seq, nonce, peer})` (`protocol.md` §1).
pub fn local_auth_signing_input(
    client: &str,
    peer: &str,
    key_seq: u64,
    nonce_b64: &str,
) -> io::Result<Vec<u8>> {
    check_id32(client, "client")?;
    check_id32(peer, "peer")?;
    let _ = b64_decode_fixed::<32>(nonce_b64)?;
    if key_seq > MAX_KEY_ROTATIONS {
        return Err(invalid_sig("key_seq exceeds 64"));
    }
    let obj = Value::obj(vec![
        ("client".into(), Value::str(client)),
        ("ipc_version".into(), Value::Int(IPC_VERSION)),
        ("key_seq".into(), Value::Int(key_seq as i64)),
        ("nonce".into(), Value::str(nonce_b64)),
        ("peer".into(), Value::str(peer)),
    ]);
    domain_canon(b"rpp-local-auth/1\n", &obj)
}

/// `"rpp-join/1\n" || C({from, hlc, key_seq, peer, target})` (`protocol.md` §1).
pub fn join_signing_input(
    from: &str,
    peer: &str,
    target: &str,
    key_seq: u64,
    hlc: i64,
) -> io::Result<Vec<u8>> {
    check_id32(from, "join.from")?;
    check_id32(peer, "join.peer")?;
    if target.is_empty() || hlc < 0 || key_seq > MAX_KEY_ROTATIONS {
        return Err(invalid_sig("invalid join fields"));
    }
    let obj = Value::obj(vec![
        ("from".into(), Value::str(from)),
        ("hlc".into(), Value::Int(hlc)),
        ("key_seq".into(), Value::Int(key_seq as i64)),
        ("peer".into(), Value::str(peer)),
        ("target".into(), Value::str(target)),
    ]);
    domain_canon(b"rpp-join/1\n", &obj)
}

/// `"rpp-leave/1\n" || C({hlc, owner_key_seq, peer, [target_peer]})` (`protocol.md` §1).
pub fn leave_signing_input(
    peer: &str,
    target_peer: Option<&str>,
    owner_key_seq: u64,
    hlc: i64,
) -> io::Result<Vec<u8>> {
    check_id32(peer, "leave.peer")?;
    if hlc < 0 || owner_key_seq > MAX_KEY_ROTATIONS {
        return Err(invalid_sig("invalid leave fields"));
    }
    let mut pairs = vec![
        ("hlc".into(), Value::Int(hlc)),
        ("owner_key_seq".into(), Value::Int(owner_key_seq as i64)),
        ("peer".into(), Value::str(peer)),
    ];
    if let Some(target) = target_peer {
        check_id32(target, "leave.target_peer")?;
        pairs.push(("target_peer".into(), Value::str(target)));
    }
    domain_canon(b"rpp-leave/1\n", &Value::Obj(pairs))
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MailClaimRef {
    pub host: String,
    pub issuer: String,
    pub offer: String,
}

impl MailClaimRef {
    pub fn validate(&self) -> io::Result<()> {
        check_id32(&self.host, "claim.host")?;
        check_id32(&self.issuer, "claim.issuer")?;
        check_token_id(&self.offer, "claim.offer")
    }

    pub fn to_value(&self) -> Value {
        Value::obj(vec![
            ("host".into(), Value::str(self.host.clone())),
            ("issuer".into(), Value::str(self.issuer.clone())),
            ("offer".into(), Value::str(self.offer.clone())),
        ])
    }

    pub fn from_value(val: &Value) -> io::Result<Self> {
        let Some(pairs) = val.as_obj() else {
            return Err(invalid_sig("claim must be a JSON object"));
        };
        if pairs.len() != 3 {
            return Err(invalid_sig("claim must contain exact host, issuer, offer"));
        }
        let host = val
            .get("host")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig("claim.host must be string"))?
            .to_string();
        let issuer = val
            .get("issuer")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig("claim.issuer must be string"))?
            .to_string();
        let offer = val
            .get("offer")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig("claim.offer must be string"))?
            .to_string();
        let claim = Self {
            host,
            issuer,
            offer,
        };
        claim.validate()?;
        Ok(claim)
    }
}

pub struct EnvelopeFields<'a> {
    pub from: &'a str,
    pub kind: &'a str,
    pub target: &'a str,
    pub mail: &'a str,
    pub claim: Option<&'a MailClaimRef>,
    pub hlc: i64,
    pub headers_sha256: &'a str,
    pub payload_kind: &'a str,
    pub payload_sha256: &'a str,
}

pub fn payload_sha256_body(body: &str) -> String {
    sha256_hex(body.as_bytes())
}

pub fn payload_sha256_blob(blob_descriptor: &Value) -> io::Result<String> {
    Ok(sha256_hex(&canon_bytes(blob_descriptor)?))
}

/// Build `"rpp-env/1\n" || C(E)` and its `envelope_sha256` hex digest (`protocol.md` §3).
pub fn envelope_signing_input(env: &EnvelopeFields<'_>) -> io::Result<(Vec<u8>, String)> {
    check_id32(env.from, "envelope.from")?;
    check_token_id(env.mail, "envelope.mail")?;
    match env.kind {
        "direct" => check_id32(env.target, "envelope.target")?,
        "group" => {
            validate_group_name(env.target)?;
        }
        other => return Err(invalid_sig(format!("invalid envelope.kind {other:?}"))),
    }
    if !matches!(env.payload_kind, "body" | "blob") {
        return Err(invalid_sig(format!(
            "invalid envelope.payload_kind {:?}",
            env.payload_kind
        )));
    }
    if env.hlc < 0 {
        return Err(invalid_sig("envelope.hlc must be nonnegative"));
    }
    let _ = hex_decode_fixed::<32>(env.headers_sha256)?;
    let _ = hex_decode_fixed::<32>(env.payload_sha256)?;

    let mut pairs = vec![
        ("from".into(), Value::str(env.from)),
        ("headers_sha256".into(), Value::str(env.headers_sha256)),
        ("hlc".into(), Value::Int(env.hlc)),
        ("kind".into(), Value::str(env.kind)),
        ("mail".into(), Value::str(env.mail)),
        ("payload_kind".into(), Value::str(env.payload_kind)),
        ("payload_sha256".into(), Value::str(env.payload_sha256)),
        ("target".into(), Value::str(env.target)),
    ];
    if let Some(claim) = env.claim {
        claim.validate()?;
        pairs.push(("claim".into(), claim.to_value()));
    }
    let preimage = domain_canon(b"rpp-env/1\n", &Value::Obj(pairs))?;
    let digest_hex = sha256_hex(&preimage);
    Ok((preimage, digest_hex))
}

/// The signed Mail fields of a record
/// `{from,kind,to|group,mail,[claim],hlc,headers,body|blob,auth}` (`protocol.md` §3).
/// Returns `"rpp-env/1\n" || C(E)` and `envelope_sha256`, checking that
/// `auth.payload_sha256` matches the carried payload.
pub fn mail_signing_input(record: &Value) -> io::Result<(Vec<u8>, String)> {
    let field = |k: &str| record.get(k);
    let str_field = |k: &str| {
        field(k)
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig(format!("mail.{k} must be a string")))
    };
    let kind = str_field("kind")?;
    let target = match kind {
        "direct" => str_field("to")?,
        "group" => str_field("group")?,
        other => return Err(invalid_sig(format!("invalid mail.kind {other:?}"))),
    };
    let hlc = field("hlc")
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid_sig("mail.hlc must be a nonnegative integer"))?;
    let headers = roger_wire::canon::parse_headers_value(field("headers"))?;
    let headers_sha256 = hex_encode(&roger_wire::canon::headers_sha256(&headers)?);
    let (payload_kind, payload_sha256) = match (field("body"), field("blob")) {
        (Some(body), None) => {
            let body = body
                .as_str()
                .ok_or_else(|| invalid_sig("mail.body must be a string"))?;
            if body.len() > roger_wire::wire::MAX_INLINE_BODY_BYTES {
                return Err(invalid_sig("mail.body exceeds 16,384 bytes"));
            }
            ("body", payload_sha256_body(body))
        }
        (None, Some(blob)) => ("blob", payload_sha256_blob(blob)?),
        _ => return Err(invalid_sig("mail carries exactly one of body or blob")),
    };
    let claim = field("claim").map(MailClaimRef::from_value).transpose()?;
    let auth = field("auth").ok_or_else(|| invalid_sig("mail.auth missing"))?;
    if auth.get("scheme").and_then(Value::as_str) != Some("rpp-env/1") {
        return Err(invalid_sig("mail.auth.scheme must be rpp-env/1"));
    }
    if auth.get("payload_sha256").and_then(Value::as_str) != Some(payload_sha256.as_str()) {
        return Err(invalid_sig(
            "mail.auth.payload_sha256 does not match the payload",
        ));
    }
    envelope_signing_input(&EnvelopeFields {
        from: str_field("from")?,
        kind,
        target,
        mail: str_field("mail")?,
        claim: claim.as_ref(),
        hlc,
        headers_sha256: &headers_sha256,
        payload_kind,
        payload_sha256: &payload_sha256,
    })
}

/// Build a Mail record signed by `author` under its active key.
pub fn sign_mail(author: &SecretIdentity, unsigned: &Value) -> io::Result<Value> {
    let Value::Obj(mut pairs) = unsigned.without_keys(&["auth"])? else {
        return Err(invalid_sig("mail record must be a JSON object"));
    };
    let payload_sha256 = match (unsigned.get("body"), unsigned.get("blob")) {
        (Some(Value::Str(body)), None) => payload_sha256_body(body),
        (None, Some(blob)) => payload_sha256_blob(blob)?,
        _ => return Err(invalid_sig("mail carries exactly one of body or blob")),
    };
    let mut auth = vec![
        ("payload_sha256".to_string(), Value::str(payload_sha256)),
        ("scheme".to_string(), Value::str("rpp-env/1")),
        (
            "signer_key_seq".to_string(),
            Value::Int(author.active_key_seq() as i64),
        ),
    ];
    pairs.push(("auth".to_string(), Value::Obj(auth.clone())));
    let (preimage, _) = mail_signing_input(&Value::Obj(pairs.clone()))?;
    auth.push((
        "sig".to_string(),
        Value::str(b64_encode(&author.sign(&preimage))),
    ));
    pairs.pop();
    pairs.push(("auth".to_string(), Value::Obj(auth)));
    Ok(Value::Obj(pairs))
}

/// Verify the author signature of a Mail record against `author` (whose `id32`
/// must equal `from`) at `auth.signer_key_seq`; returns `(envelope_sha256, key_seq)`.
pub fn verify_mail(record: &Value, author: &KeyChain) -> io::Result<(String, u64)> {
    if record.get("from").and_then(Value::as_str) != Some(author.id32()) {
        return Err(invalid_sig("mail.from does not match the author chain"));
    }
    let (preimage, envelope_sha256) = mail_signing_input(record)?;
    let auth = record
        .get("auth")
        .ok_or_else(|| invalid_sig("mail.auth missing"))?;
    let key_seq = auth
        .get("signer_key_seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_sig("mail.auth.signer_key_seq missing"))?;
    let sig = b64_decode_fixed::<64>(
        auth.get("sig")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig("mail.auth.sig missing"))?,
    )?;
    author.verify_sig_at(key_seq, &preimage, &sig)?;
    Ok((envelope_sha256, key_seq))
}

/// `"rpp-art/1\n" || C({article, envelope_sha256, group})` (`protocol.md` §4).
pub fn article_signing_input(
    group: &str,
    article: u64,
    envelope_sha256: &str,
) -> io::Result<Vec<u8>> {
    validate_group_name(group)?;
    if article == 0 || article > i64::MAX as u64 {
        return Err(invalid_sig("article must be in 1..=i64::MAX"));
    }
    let _ = hex_decode_fixed::<32>(envelope_sha256)?;
    let obj = Value::obj(vec![
        ("article".into(), Value::Int(article as i64)),
        ("envelope_sha256".into(), Value::str(envelope_sha256)),
        ("group".into(), Value::str(group)),
    ]);
    domain_canon(b"rpp-art/1\n", &obj)
}

/// `"rpp-head/1\n{group}\n{head_seq}\n{high_water}\n{pruned_through}\n{retired}\n{head_hlc}"`
/// (LF-joined with no trailing LF, `protocol.md` §4).
pub fn head_signing_input(
    group: &str,
    head_seq: u64,
    high_water: u64,
    pruned_through: u64,
    retired: bool,
    head_hlc: i64,
) -> io::Result<Vec<u8>> {
    validate_group_name(group)?;
    if head_seq == 0
        || head_seq > i64::MAX as u64
        || high_water > i64::MAX as u64
        || pruned_through > high_water
        || head_hlc < 0
    {
        return Err(invalid_sig("invalid rpp-head/1 bounds"));
    }
    let s = format!(
        "rpp-head/1\n{group}\n{head_seq}\n{high_water}\n{pruned_through}\n{retired}\n{head_hlc}"
    );
    Ok(s.into_bytes())
}

/// `"rpp-gap/1\n{group}\n{from_article}\n{through_article}\n{hlc}"`
/// (LF-joined with no trailing LF, `1 <= from_article <= through_article`, `protocol.md` §4).
pub fn gap_signing_input(
    group: &str,
    from_article: u64,
    through_article: u64,
    hlc: i64,
) -> io::Result<Vec<u8>> {
    validate_group_name(group)?;
    if from_article == 0
        || from_article > through_article
        || through_article > i64::MAX as u64
        || hlc < 0
    {
        return Err(invalid_sig("invalid rpp-gap/1 bounds"));
    }
    let s = format!("rpp-gap/1\n{group}\n{from_article}\n{through_article}\n{hlc}");
    Ok(s.into_bytes())
}

/// Validate optional payload (`body` or `blob`) and destination `group` fields
/// on an `offer` operation body (`protocol.md` §5).
pub fn validate_offer_body(body: &Value) -> io::Result<()> {
    match (body.get("body"), body.get("blob")) {
        (Some(_), Some(_)) => {
            return Err(invalid_sig("offer carries at most one of body or blob"));
        }
        (Some(text), None) => {
            let text = text
                .as_str()
                .ok_or_else(|| invalid_sig("offer.body must be a string"))?;
            if text.len() > roger_wire::wire::MAX_INLINE_BODY_BYTES {
                return Err(invalid_sig("offer.body exceeds 16,384 bytes"));
            }
        }
        (None, Some(blob)) => {
            roger_wire::blob::Descriptor::parse(blob)?;
        }
        (None, None) => {}
    }
    if let Some(group) = body.get("group") {
        let group = group
            .as_str()
            .ok_or_else(|| invalid_sig("offer.group must be a string"))?;
        validate_group_name(group)?;
        if roger_wire::wire::is_peer_board_group(group) {
            return Err(invalid_sig("offer.group cannot be a .peer board"));
        }
    }
    Ok(())
}

/// `"rpp-op/1\n" || C(body)` and `request_sha256 = hex(H(C(body)))` (`protocol.md` §5).
pub fn op_signing_input(body: &Value) -> io::Result<(Vec<u8>, String)> {
    if !matches!(body, Value::Obj(_)) {
        return Err(invalid_sig("op body must be a JSON object"));
    }
    let canon = canon_bytes(body)?;
    let request_sha256 = hex_encode(&sha256(&canon));
    let mut preimage = Vec::with_capacity(9 + canon.len());
    preimage.extend_from_slice(b"rpp-op/1\n");
    preimage.extend_from_slice(&canon);
    Ok((preimage, request_sha256))
}

/// `"rpp-outcome/1\n" || C(decision_body)` (`protocol.md` §5).
pub fn outcome_signing_input(decision_body: &Value) -> io::Result<Vec<u8>> {
    if !matches!(decision_body, Value::Obj(_)) {
        return Err(invalid_sig("decision body must be a JSON object"));
    }
    domain_canon(b"rpp-outcome/1\n", decision_body)
}

/// `C(frame without req, via and authority_sig)` with no prefix (`protocol.md` §3).
pub fn authority_signing_input(frame: &Value) -> io::Result<Vec<u8>> {
    let stripped = frame.without_keys(&["req", "via", "authority_sig"])?;
    canon_bytes(&stripped)
}

/// Attach `authority_sig: {signer, signer_key_seq, sig, [chain]}` to `frame`.
pub fn attach_authority_sig(
    identity: &SecretIdentity,
    frame: &Value,
    include_chain: bool,
) -> io::Result<Value> {
    let preimage = authority_signing_input(frame)?;
    let sig = identity.sign(&preimage);
    let mut sig_pairs = vec![
        ("sig".into(), Value::str(b64_encode(&sig))),
        ("signer".into(), Value::str(identity.id32())),
        (
            "signer_key_seq".into(),
            Value::Int(identity.active_key_seq() as i64),
        ),
    ];
    if include_chain {
        sig_pairs.push(("chain".into(), identity.chain().to_value()));
    }
    let Value::Obj(mut pairs) = frame.without_keys(&["authority_sig"])? else {
        return Err(invalid_sig("authority frame must be a JSON object"));
    };
    pairs.push(("authority_sig".into(), Value::Obj(sig_pairs)));
    Ok(Value::Obj(pairs))
}

/// Verify `frame.authority_sig` against `expected_signer` and an optional `known_pin`,
/// ignoring transit fields `req` and `via` (`protocol.md` §3).
pub fn verify_authority_sig(
    frame: &Value,
    expected_signer: &str,
    known_pin: Option<&KeyChain>,
) -> io::Result<KeyChain> {
    check_id32(expected_signer, "expected authority signer")?;
    let auth = frame
        .get("authority_sig")
        .ok_or_else(|| invalid_sig("missing authority_sig"))?;
    let signer = auth
        .get("signer")
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_sig("missing authority_sig.signer"))?;
    if signer != expected_signer {
        return Err(invalid_sig("authority_sig.signer mismatch"));
    }
    let key_seq = auth
        .get("signer_key_seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_sig("missing authority_sig.signer_key_seq"))?;
    let sig = b64_decode_fixed::<64>(
        auth.get("sig")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig("missing authority_sig.sig"))?,
    )?;

    let chain = match (auth.get("chain"), known_pin) {
        (Some(c), Some(pin)) => KeyChain::from_value(c)?.verify_against_pin(pin, false)?,
        (Some(c), None) => KeyChain::from_value(c)?,
        (None, Some(pin)) => pin.clone(),
        (None, None) => return Err(invalid_sig("missing KeyChain for authority_sig")),
    };
    if chain.id32() != expected_signer {
        return Err(invalid_sig("authority_sig chain id32 mismatch"));
    }
    let preimage = authority_signing_input(frame)?;
    chain.verify_sig_at(key_seq, &preimage, &sig)?;
    Ok(chain)
}

/// Verify a signed `op_result` proof `{request:{body,sig},body:D,sig}` against the
/// expected host, actor, id and request digest, using the supplied verified chains
/// (`protocol.md` §5). Returns the decision body `D`.
pub fn verify_op_proof(
    proof: &Value,
    chains: &[KeyChain],
    expected_host: &str,
    expected_actor: &str,
    expected_id: &str,
    request_sha256: &str,
) -> io::Result<Value> {
    let request = proof
        .get("request")
        .ok_or_else(|| invalid_sig("proof.request missing"))?;
    let body = request
        .get("body")
        .ok_or_else(|| invalid_sig("proof.request.body missing"))?;
    let decision = proof
        .get("body")
        .ok_or_else(|| invalid_sig("proof.body missing"))?;
    let str_field = |v: &Value, k: &str| {
        v.get(k)
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig(format!("proof field {k} missing")))
            .map(str::to_string)
    };
    let actor = str_field(decision, "actor")?;
    let id = str_field(decision, "id")?;
    let host = str_field(decision, "host")?;
    if actor != expected_actor || id != expected_id || host != expected_host {
        return Err(invalid_sig("op proof names a different request"));
    }
    if str_field(decision, "request_sha256")? != request_sha256 {
        return Err(invalid_sig("op proof request_sha256 mismatch"));
    }
    let (op_preimage, computed_sha) = op_signing_input(body)?;
    if computed_sha != request_sha256 {
        return Err(invalid_sig("op request digest mismatch"));
    }
    let actor_chain = chains
        .iter()
        .find(|c| c.id32() == actor)
        .ok_or_else(|| invalid_sig("op proof lacks the actor chain"))?;
    let key_seq = body
        .get("key_seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_sig("op body key_seq missing"))?;
    let req_sig = b64_decode_fixed::<64>(
        request
            .get("sig")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig("request.sig missing"))?,
    )?;
    actor_chain.verify_sig_at(key_seq, &op_preimage, &req_sig)?;
    let host_chain = chains
        .iter()
        .find(|c| c.id32() == host)
        .ok_or_else(|| invalid_sig("op proof lacks the host chain"))?;
    let host_key_seq = decision
        .get("key_seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_sig("decision key_seq missing"))?;
    let host_sig = b64_decode_fixed::<64>(
        proof
            .get("sig")
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_sig("proof.sig missing"))?,
    )?;
    let outcome_preimage = outcome_signing_input(decision)?;
    host_chain.verify_sig_at(host_key_seq, &outcome_preimage, &host_sig)?;
    if !host_chain.is_daemon()
        || str_field(body, "host")? != host
        || str_field(body, "from")? != actor
        || str_field(body, "id")? != id
    {
        return Err(invalid_sig(
            "decision and signed request identities disagree",
        ));
    }
    let at = proof_ms(decision, "at_ms")?;
    let status = str_field(decision, "status")?;
    match (str_field(body, "op")?.as_str(), status.as_str()) {
        ("group_create", "created")
            if str_field(decision, "group")? == format!("{host}.{}", str_field(body, "name")?) => {}
        ("offer", "opened") => {
            validate_offer_body(body)?;
            let ttl = proof_ms(decision, "ttl_ms")?;
            if ttl == 0
                || at.checked_add(ttl).is_none()
                || body.get("ttl_ms").is_some_and(|v| v.as_i64() != Some(ttl))
            {
                return Err(invalid_sig("invalid opening duration"));
            }
        }
        ("claim", "claimed") | ("close", "closed") => {
            let issuer = if status == "claimed" {
                str_field(body, "issuer")?
            } else {
                actor
            };
            if issuer != str_field(decision, "issuer")?
                || str_field(body, "offer")? != str_field(decision, "offer")?
            {
                return Err(invalid_sig("decision names another offer"));
            }
        }
        _ => return Err(invalid_sig("decision status does not match operation")),
    }
    Ok(decision.clone())
}

fn proof_ms(v: &Value, key: &str) -> io::Result<i64> {
    v.get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| invalid_sig(format!("missing decision {key}")))
}
fn proof_str<'a>(v: &'a Value, key: &str) -> io::Result<&'a str> {
    v.get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_sig(format!("missing decision {key}")))
}

/// Verify both signed records on a terminal result. A competing request may
/// receive the winner's proof, but only for the precise offer it addressed.
pub fn verify_op_result(
    reply: &Value,
    host: &str,
    from: &str,
    id: &str,
    pending: Option<&Value>,
) -> io::Result<()> {
    let chains = reply
        .get("chains")
        .and_then(Value::as_arr)
        .ok_or_else(|| invalid_sig("missing chains"))?
        .iter()
        .map(KeyChain::from_value)
        .collect::<io::Result<Vec<_>>>()?;
    let check = |proof: &Value| -> io::Result<Value> {
        let d = proof
            .get("body")
            .ok_or_else(|| invalid_sig("missing decision"))?;
        verify_op_proof(
            proof,
            &chains,
            host,
            proof_str(d, "actor")?,
            proof_str(d, "id")?,
            proof_str(d, "request_sha256")?,
        )
    };
    let decision = check(
        reply
            .get("proof")
            .ok_or_else(|| invalid_sig("missing proof"))?,
    )?;
    let exact = proof_str(&decision, "actor")? == from && proof_str(&decision, "id")? == id;
    let status = proof_str(&decision, "status")?;
    let terminal = matches!(status, "claimed" | "closed");
    if terminal {
        let opening = check(
            reply
                .get("opening")
                .ok_or_else(|| invalid_sig("missing opening"))?,
        )?;
        let issuer = proof_str(&decision, "issuer")?;
        let offer = proof_str(&decision, "offer")?;
        let at = proof_ms(&decision, "at_ms")?;
        if proof_str(&opening, "status")? != "opened"
            || proof_str(&opening, "actor")? != issuer
            || proof_str(&opening, "id")? != offer
            || proof_ms(&opening, "at_ms")? > at
        {
            return Err(invalid_sig("terminal result does not match opening"));
        }
        if status == "claimed" {
            let ttl = proof_ms(&opening, "ttl_ms")?;
            if proof_ms(&decision, "ttl_ms")? != ttl
                || at.checked_add(ttl) != Some(proof_ms(&decision, "expires_ms")?)
            {
                return Err(invalid_sig("invalid claim window"));
            }
        }
        if !exact {
            let matches = match pending {
                None => issuer == from && offer == id,
                Some(body) => {
                    let target = match proof_str(body, "op")? {
                        "close" => from,
                        "claim" => proof_str(body, "issuer")?,
                        _ => return Err(invalid_sig("unexpected terminal proof")),
                    };
                    target == issuer && proof_str(body, "offer")? == offer
                }
            };
            if !matches {
                return Err(invalid_sig("unexpected offer proof"));
            }
        }
    } else if !exact {
        return Err(invalid_sig("unexpected operation proof"));
    }
    if exact
        && let Some(body) = pending
        && op_signing_input(body)?.1 != proof_str(&decision, "request_sha256")?
    {
        return Err(invalid_sig("different request body"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use roger_wire::canon::headers_sha256;

    #[test]
    fn protocol_section_7_group_post_vectors_match_exact_digests() {
        let from = "11".repeat(32);
        let owner = "22".repeat(32);
        let group = format!("{owner}.ops.msg");
        let body_hash = payload_sha256_body("yes");

        let vectors = [
            (
                "q-1",
                "4a3fd373c03a8034cb153fdf603702bfd59f82b238ed4ea7cfba22f6081dc3ae",
                "1d56f4846571005812b999fc8a2d6acc54191fc430da892b2bff5b8b2284aa5d",
            ),
            (
                "q-2",
                "f6e82fc996b003210a35dcbd6dc7765f1d85038c405aaeae1f50b582b4a5fdcd",
                "1412fe501d818dc852d8e86a5084a49c514cc2b477e6ec0ff6352c0e3a187948",
            ),
            (
                "q-3\tcafé",
                "e2e1fd911b6651fc60e93494347f98e3ca0a21bfd0c25cc309f5e3e0d8ea874e",
                "51f0c1ffaa6637309b69e00248d167d6a9c7e9ce2c35de193d74b5d1ebe4ca63",
            ),
        ];

        for (ref_val, expected_env_hex, expected_art_hex) in vectors {
            let hdr_hash = hex_encode(&headers_sha256(&[("ref".into(), ref_val.into())]).unwrap());
            let (_, env_sha256) = envelope_signing_input(&EnvelopeFields {
                from: &from,
                kind: "group",
                target: &group,
                mail: "m-7",
                claim: None,
                hlc: 1,
                headers_sha256: &hdr_hash,
                payload_kind: "body",
                payload_sha256: &body_hash,
            })
            .unwrap();
            assert_eq!(
                env_sha256, expected_env_hex,
                "envelope mismatch for {ref_val:?}"
            );

            let art_input = article_signing_input(&group, 8, &env_sha256).unwrap();
            assert_eq!(
                sha256_hex(&art_input),
                expected_art_hex,
                "placement mismatch for {ref_val:?}"
            );
        }
    }

    #[test]
    fn authority_sig_ignores_req_and_via_and_head_gap_have_no_trailing_lf() {
        let owner = SecretIdentity::create_owner().unwrap();
        let peer = SecretIdentity::create_daemon(&owner).unwrap();
        let group = format!("{}.ops.msg", peer.id32());

        let head = head_signing_input(&group, 1, 80, 20, false, 999).unwrap();
        assert_eq!(
            std::str::from_utf8(&head).unwrap(),
            format!("rpp-head/1\n{group}\n1\n80\n20\nfalse\n999")
        );
        let gap = gap_signing_input(&group, 1, 20, 999).unwrap();
        assert_eq!(
            std::str::from_utf8(&gap).unwrap(),
            format!("rpp-gap/1\n{group}\n1\n20\n999")
        );
        assert!(gap_signing_input(&group, 21, 20, 999).is_err());

        let base_reply = Value::obj(vec![
            ("envelope_sha256".into(), Value::str("aa".repeat(32))),
            ("from".into(), Value::str("11".repeat(32))),
            ("hlc".into(), Value::Int(42)),
            ("mail".into(), Value::str("m-1")),
            ("req".into(), Value::Int(7)),
            ("type".into(), Value::str("accepted")),
            ("via".into(), Value::Arr(vec![Value::str("33".repeat(32))])),
        ]);
        let signed = attach_authority_sig(&peer, &base_reply, true).unwrap();

        // Relay strips `via` and restores caller's `req = 99` -> signature still verifies!
        let Value::Obj(mut pairs) = signed.without_keys(&["req", "via"]).unwrap() else {
            unreachable!()
        };
        pairs.push(("req".into(), Value::Int(99)));
        let relayed = Value::Obj(pairs);
        verify_authority_sig(&relayed, peer.id32(), None).unwrap();
    }

    #[test]
    fn validate_offer_body_enforces_payload_and_group_rules() {
        let host = "11".repeat(32);
        let base = |extra: Vec<(&str, Value)>| {
            let mut pairs = vec![
                ("op".to_string(), Value::str("offer")),
                ("host".to_string(), Value::str(&host)),
                ("from".to_string(), Value::str("22".repeat(32))),
                ("id".to_string(), Value::str("o-1")),
                ("key_seq".to_string(), Value::Int(0)),
            ];
            for (k, v) in extra {
                pairs.push((k.to_string(), v));
            }
            Value::Obj(pairs)
        };
        let chunk = b"hello offer";
        let chunk_hash = sha256(chunk);
        let root = roger_wire::cdc::blob_root_sha256(
            chunk.len() as u64,
            &[(chunk.len() as u32, chunk_hash)],
        );
        let valid_blob = Value::obj(vec![
            ("total_bytes".into(), Value::Int(chunk.len() as i64)),
            ("root_sha256".into(), Value::str(hex_encode(&root))),
            (
                "chunks".into(),
                Value::Arr(vec![Value::obj(vec![
                    ("len".into(), Value::Int(chunk.len() as i64)),
                    ("sha256".into(), Value::str(hex_encode(&chunk_hash))),
                ])]),
            ),
        ]);

        // Payload-free, inline body (at limit), blob descriptor, and concrete group are valid.
        validate_offer_body(&base(vec![])).unwrap();
        validate_offer_body(&base(vec![("body", Value::str("a".repeat(16_384)))])).unwrap();
        validate_offer_body(&base(vec![("blob", valid_blob.clone())])).unwrap();
        validate_offer_body(&base(vec![
            ("body", Value::str("details")),
            (
                "group",
                Value::str(format!("{host}.openweights.compute.gguf")),
            ),
        ]))
        .unwrap();

        // Both body and blob, oversized body, invalid blob, wildcard group, and .peer are invalid.
        assert!(
            validate_offer_body(&base(vec![
                ("body", Value::str("hi")),
                ("blob", valid_blob),
            ]))
            .is_err()
        );
        assert!(
            validate_offer_body(&base(vec![("body", Value::str("a".repeat(16_385)))])).is_err()
        );
        assert!(validate_offer_body(&base(vec![("blob", Value::obj(vec![]))])).is_err());
        assert!(
            validate_offer_body(&base(vec![("group", Value::str(format!("{host}.ops.*")))]))
                .is_err()
        );
        assert!(
            validate_offer_body(&base(vec![("group", Value::str(format!("{host}.peer")))]))
                .is_err()
        );

        // Changing body or group changes request_sha256.
        let (_, h1) = op_signing_input(&base(vec![("body", Value::str("v1"))])).unwrap();
        let (_, h2) = op_signing_input(&base(vec![("body", Value::str("v2"))])).unwrap();
        assert_ne!(h1, h2);
    }
}
