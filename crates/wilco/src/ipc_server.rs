//! Host-local `0600` `peer.sock` server (`ipc_version: 1`). The daemon greets with
//! `roger` and a random nonce; the caller answers with client-role `wilco` signed
//! under `rpp-local-auth/1` (`protocol.md` §1).
//!
//! A chain homed at this peer enrolls as a client. The daemon's own owner (an
//! unhomed chain named by `inception.owner`) may authenticate the same way; that
//! session is what authorizes `open`. It enrolls no mailbox.

use crate::link::{
    FrameReader, Reject, frame_req, frame_type, invalid_frame, obj, req_field, req_str, req_u64,
    unauthorized, unavailable, write_frame,
};
use crate::peer::Node;
use roger_crypto::ed25519_strict::{b64_decode_fixed, b64_encode, fill_os_random};
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::local_auth_signing_input;
use roger_wire::canon::Value;
use roger_wire::wire::{IPC_VERSION, RPP_PROTOCOL};
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::net::{UnixListener, UnixStream};

const GREETING_DEADLINE: Duration = Duration::from_secs(30);

enum Session {
    Client(KeyChain),
    Owner(KeyChain),
}

impl Session {
    fn chain(&self) -> &KeyChain {
        match self {
            Session::Client(c) | Session::Owner(c) => c,
        }
    }

    fn client(&self) -> Option<&KeyChain> {
        match self {
            Session::Client(c) => Some(c),
            Session::Owner(_) => None,
        }
    }
}

/// Bind `peer.sock` inside a `0700` directory and restrict the socket to `0600`.
/// The caller holds `peer.lock`, so an existing socket file is stale.
pub fn bind(path: &Path) -> io::Result<UnixListener> {
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        crate::sys::create_private_dir(parent)?;
    }
    match std::fs::remove_file(path) {
        Ok(()) => {}
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let listener = UnixListener::bind(path)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    Ok(listener)
}

pub async fn accept_loop(node: Arc<Node>, listener: UnixListener) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let node = node.clone();
                tokio::spawn(async move { serve(node, stream).await });
            }
            Err(e) => eprintln!("wilco: peer.sock accept: {e}"),
        }
    }
}

async fn serve(node: Arc<Node>, stream: UnixStream) {
    let (read, mut write) = stream.into_split();
    let mut reader = FrameReader::new(read);
    let session = match tokio::time::timeout(
        GREETING_DEADLINE,
        authenticate(&node, &mut reader, &mut write),
    )
    .await
    .unwrap_or_else(|_| Err(unavailable("greeting deadline elapsed")))
    {
        Ok(Some(session)) => session,
        Ok(None) => return,
        Err(rej) => {
            let _ = write_frame(&mut write, &rej.frame(None)).await;
            return;
        }
    };
    let client_id = match &session {
        Session::Client(c) => Some(c.id32().to_string()),
        Session::Owner(_) => None,
    };
    if let Some(id) = &client_id {
        node.presence.lock().unwrap().insert(id.clone());
        let n = node.clone();
        tokio::spawn(async move {
            let _ = n.publish_board().await;
        });
    }
    loop {
        let frame = match reader.next().await {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(rej) => {
                let _ = write_frame(&mut write, &rej.frame(None)).await;
                break;
            }
        };
        let req = frame_req(&frame);
        let reply = match req {
            None => Err(invalid_frame("requests carry an integer req")),
            Some(req) => dispatch(&node, &session, &frame, req).await,
        };
        let out = reply.unwrap_or_else(|rej| {
            let err = rej.frame(req);
            // An error rejecting a send names its Mail ID (`protocol.md` §1).
            match (frame_type(&frame), frame.get("mail"), err) {
                ("send", Some(mail), Value::Obj(mut pairs)) => {
                    pairs.push(("mail".to_string(), mail.clone()));
                    Value::Obj(pairs)
                }
                (_, _, err) => err,
            }
        });
        if write_frame(&mut write, &out).await.is_err() {
            break;
        }
    }
    if let Some(id) = &client_id {
        node.presence.lock().unwrap().remove(id);
        let n = node.clone();
        tokio::spawn(async move {
            let _ = n.publish_board().await;
        });
    }
}

async fn authenticate(
    node: &Node,
    reader: &mut FrameReader<tokio::net::unix::OwnedReadHalf>,
    write: &mut tokio::net::unix::OwnedWriteHalf,
) -> Result<Option<Session>, Reject> {
    let mut nonce = [0u8; 32];
    fill_os_random(&mut nonce)?;
    let nonce_b64 = b64_encode(&nonce);
    let greeting = obj(vec![
        ("chain", node.chain().to_value()),
        ("id", Value::str(node.id32())),
        ("ipc_version", Value::Int(IPC_VERSION)),
        ("key_seq", Value::Int(node.chain().active_key_seq() as i64)),
        ("nonce", Value::str(nonce_b64.clone())),
        ("owner_chain", node.owner_chain()?.to_value()),
        ("proto", Value::str(RPP_PROTOCOL)),
        ("type", Value::str("roger")),
    ]);
    write_frame(write, &greeting).await?;

    let Some(frame) = reader.next().await? else {
        return Ok(None);
    };
    if frame_type(&frame) != "wilco" || req_str(&frame, "proto")? != RPP_PROTOCOL {
        return Err(invalid_frame("expected wilco with proto rpp"));
    }
    if frame.get("ipc_version").and_then(Value::as_i64) != Some(IPC_VERSION) {
        return Err(invalid_frame("unsupported ipc_version"));
    }
    if req_str(&frame, "role")? != "client" {
        return Err(unauthorized("peer.sock accepts only client-role wilco"));
    }
    let chain = KeyChain::from_value(req_field(&frame, "chain")?)
        .map_err(|e| unauthorized(format!("chain: {e}")))?;
    if req_str(&frame, "id")? != chain.id32() {
        return Err(unauthorized("id does not match chain"));
    }
    let key_seq = req_u64(&frame, "key_seq")?;
    if key_seq != chain.active_key_seq() {
        return Err(unauthorized("key_seq is not the chain's active key"));
    }
    let sig = b64_decode_fixed::<64>(req_str(&frame, "auth_sig")?)
        .map_err(|e| invalid_frame(format!("auth_sig: {e}")))?;
    let input = local_auth_signing_input(chain.id32(), node.id32(), key_seq, &nonce_b64)?;
    chain
        .verify_sig_at(key_seq, &input, &sig)
        .map_err(|e| unauthorized(format!("auth_sig: {e}")))?;

    if chain.home_peer() == Some(node.id32()) {
        let hlc = node.tick_hlc()?;
        node.db().enroll_client(&chain, hlc)?;
        Ok(Some(Session::Client(chain)))
    } else if chain.id32() == node.owner_id32() {
        node.db().update_pin(&chain)?;
        Ok(Some(Session::Owner(chain)))
    } else {
        Err(unauthorized(
            "chain is neither homed at this peer nor its owner",
        ))
    }
}

async fn dispatch(
    node: &Arc<Node>,
    session: &Session,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    match frame_type(frame) {
        "status" => {
            let admitted = node
                .db()
                .admitted_peers()?
                .into_iter()
                .map(Value::Str)
                .collect();
            Ok(obj(vec![
                ("admitted", Value::Arr(admitted)),
                ("blob_dir", Value::str(node.blobs.files.0.to_string_lossy())),
                ("id", Value::str(node.id32())),
                ("owner", Value::str(node.owner_id32())),
                ("req", Value::Int(req)),
                ("state", Value::str(node.state()?)),
                ("type", Value::str("status")),
            ]))
        }
        "open" => {
            if !matches!(session, Session::Owner(_)) {
                return Err(unauthorized("only the owner opens a pass"));
            }
            let ttl_ms = match frame.get("ttl_ms") {
                None => None,
                Some(v) => Some(
                    v.as_i64()
                        .ok_or_else(|| invalid_frame("ttl_ms must be a positive integer"))?,
                ),
            };
            let pass = node.open_pass(ttl_ms)?;
            Ok(obj(vec![
                (
                    "code",
                    Value::str(roger_crypto::pake::format_pass_code(
                        pass.slot,
                        &pass.phrase,
                    )),
                ),
                ("expires_ms", Value::Int(pass.expires_ms)),
                ("phrase", Value::str(pass.phrase)),
                ("req", Value::Int(req)),
                ("slot", Value::Int(pass.slot as i64)),
                ("type", Value::str("opened")),
                ("uri", Value::str(pass.uri)),
            ]))
        }
        "join" => {
            let record = req_field(frame, "join")?;
            let sig = req_str(frame, "sig")?;
            let (peer, endpoint) = node.join(session.chain(), record, sig).await?;
            Ok(obj(vec![
                ("endpoint", Value::str(endpoint)),
                ("peer", Value::str(peer)),
                ("req", Value::Int(req)),
                ("state", Value::str(node.state()?)),
                ("type", Value::str("joined")),
            ]))
        }
        "leave" => {
            let record = req_field(frame, "leave")?;
            let sig = req_str(frame, "sig")?;
            let removed = node.leave(record, sig).await?;
            Ok(obj(vec![
                (
                    "removed",
                    Value::Arr(removed.into_iter().map(Value::Str).collect()),
                ),
                ("req", Value::Int(req)),
                ("state", Value::str(node.state()?)),
                ("type", Value::str("left")),
            ]))
        }
        "send" => match session {
            Session::Client(chain) => crate::mailbox::send(node, chain, frame, req, None).await,
            Session::Owner(_) => Err(unauthorized("the owner session holds no mailbox")),
        },
        "op" => match session {
            Session::Client(chain) => {
                let body = req_field(frame, "body")?;
                if req_str(body, "from")? != chain.id32() {
                    return Err(unauthorized("op.from differs from session principal"));
                }
                let host = req_str(body, "host")?;
                if host != node.id32() {
                    crate::spool::queue_op(node, chain, frame, req).await
                } else {
                    crate::offers::handle(node, frame, req).await
                }
            }
            Session::Owner(_) => Err(unauthorized("the owner session holds no mailbox")),
        },
        "op_status" => {
            let host = req_str(frame, "host")?;
            if host != node.id32() {
                crate::spool::remote_op_status(node, frame, req).await
            } else {
                crate::offers::status(node, frame, req)
            }
        }
        "blob_fetch" => {
            if frame.get("authority").is_some() && req_str(frame, "authority")? != node.id32() {
                return Err(unavailable("remote blob authority"));
            }
            let root = roger_wire::blob::digest(frame, "root_sha256")?;
            let node = node.clone();
            let local = node.blobs.local(session.chain().id32());
            let blob = tokio::task::spawn_blocking(move || -> io::Result<_> {
                let lease = node.blobs.open(node.db(), root)?;
                local.import(&node.blobs.files, &lease.descriptor, &lease.entries)?;
                Ok(lease.descriptor.value.clone())
            })
            .await
            .map_err(|e| unavailable(e.to_string()))??;
            Ok(obj(vec![
                ("type", Value::str("blob_ready")),
                ("blob", blob),
                ("req", Value::Int(req)),
                ("transfer_id", Value::Null),
            ]))
        }
        "resolve" => crate::mailbox::resolve(node, frame, req),
        "peers" => {
            let boards: Vec<Value> = node
                .db()
                .boards()?
                .into_iter()
                .map(|(owner, rec)| {
                    obj(vec![
                        ("peer", Value::str(owner)),
                        (
                            "article",
                            rec.get("article").cloned().unwrap_or(Value::Null),
                        ),
                        ("board", rec.get("board").cloned().unwrap_or(Value::Null)),
                    ])
                })
                .collect();
            let admitted = node
                .db()
                .admitted_peers()?
                .into_iter()
                .map(Value::Str)
                .collect();
            Ok(obj(vec![
                ("type", Value::str("peers")),
                ("self", Value::str(node.id32())),
                ("admitted", Value::Arr(admitted)),
                ("boards", Value::Arr(boards)),
                ("req", Value::Int(req)),
            ]))
        }
        "pull" => crate::mailbox::pull(node, session.client(), frame, req),
        "ack" => crate::mailbox::ack(node, session.client(), frame, req, false),
        "ack_through" => crate::mailbox::ack(node, session.client(), frame, req, true),
        "receipt" => {
            if req_str(frame, "authority")? != node.id32() {
                crate::spool::remote_receipt(node, frame, req).await
            } else {
                crate::mailbox::receipt(node, frame, req)
            }
        }
        "subscribe" | "unsubscribe" | "subscriptions" => {
            let client = session
                .client()
                .ok_or_else(|| unauthorized("the owner session holds no mailbox"))?;
            if req_str(frame, "address")? != client.id32() {
                return Err(unauthorized(
                    "subscriptions belong to the authenticated client",
                ));
            }
            match frame_type(frame) {
                "subscribe" => node.subscribe_local(client.id32(), frame, req).await,
                "unsubscribe" => node.unsubscribe_local(client.id32(), frame, req).await,
                _ => Ok(obj(vec![
                    (
                        "patterns",
                        Value::Arr(
                            node.db()
                                .subscriptions(client.id32())?
                                .into_iter()
                                .map(Value::Str)
                                .collect(),
                        ),
                    ),
                    ("req", Value::Int(req)),
                    ("type", Value::str("subscriptions")),
                ])),
            }
        }
        "ack_gap" => node.ack_gap(frame, req),
        "articles" => node.articles(frame, req).await,
        "groups" => node.groups_list(frame, req),
        "gap" => node.ingest_gap(None, frame, req).await,
        "retain" | "retire" => {
            if !matches!(session, Session::Owner(_)) {
                return Err(unauthorized("only the owner changes retention"));
            }
            node.owner_retention(frame, req, frame_type(frame) == "retire")
                .await
        }
        other => Err(invalid_frame(format!("unsupported request type {other:?}"))),
    }
}
