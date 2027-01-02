//! Host-local `0600` `peer.sock` server (`ipc_version: 1`). The daemon greets with
//! `roger` and a random nonce; the caller answers with client-role `wilco` signed
//! under `rpp-local-auth/1` (`protocol.md` §§1, 6).
//!
//! Multiplexes concurrent requests and native `follow` streams over one socket
//! session, refcounting client presence so `connected:false` publishes only when
//! the last open session for that client closes.

use crate::link::{
    Code, FrameReader, Reject, frame_req, frame_type, invalid_frame, obj, req_field, req_str,
    req_u64, unauthorized, unavailable, write_frame,
};
use crate::peer::{AcpStream, Node};
use roger_crypto::ed25519_strict::{b64_decode_fixed, b64_encode, fill_os_random};
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::local_auth_signing_input;
use roger_wire::canon::Value;
use roger_wire::hlc::hlc_wall_ms;
use roger_wire::wire::{
    IPC_VERSION, RPP_PROTOCOL, group_matches_pattern, now_unix_ms, validate_group_name,
    validate_group_pattern,
};
use std::collections::HashMap;
use std::io;
#[cfg(unix)]
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
#[cfg(windows)]
use tokio::net::windows::named_pipe::NamedPipeServer as Transport;
#[cfg(unix)]
use tokio::net::{UnixListener, UnixStream as Transport};
#[cfg(windows)]
mod pipe;
#[cfg(windows)]
pub use pipe::{accept_loop, bind};
use tokio::io::AsyncBufReadExt;
use tokio::sync::mpsc;
use tokio::task::{AbortHandle, JoinSet};

mod retire;

const GREETING_DEADLINE: Duration = Duration::from_secs(30);
const DEFAULT_HEARTBEAT_MS: u64 = 15_000;

#[derive(Clone)]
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
#[cfg(unix)]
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

type FrameTx = mpsc::UnboundedSender<Value>;
type AcpInputs = Arc<Mutex<HashMap<i64, FrameTx>>>;

// Local clients are already authenticated and framed. Cross their input queues
// rather than turning frames back into bytes or opening a QUIC link to ourselves.
enum AcpRoute {
    Remote(AcpStream),
    Local {
        peer: String,
        send: FrameTx,
        recv: mpsc::UnboundedReceiver<Value>,
    },
}

impl AcpRoute {
    fn peer(&self) -> &str {
        match self {
            Self::Remote(stream) => stream.peer(),
            Self::Local { peer, .. } => peer,
        }
    }
}

struct AcpListener {
    client: String,
    req: i64,
    tx: FrameTx,
    pending: HashMap<u64, AcpRoute>,
}

struct AcpBroker {
    listeners: Mutex<Vec<AcpListener>>,
    next_stream: AtomicU64,
    inbound_started: Mutex<bool>,
}

impl AcpBroker {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            listeners: Mutex::new(Vec::new()),
            next_stream: AtomicU64::new(1),
            inbound_started: Mutex::new(false),
        })
    }

    fn subscribe(
        self: &Arc<Self>,
        node: &Arc<Node>,
        client: &str,
        req: i64,
        tx: FrameTx,
    ) -> Result<(), Reject> {
        let incoming = {
            let mut started = self.inbound_started.lock().unwrap();
            if *started {
                None
            } else {
                let incoming = node
                    .take_acp_streams()
                    .ok_or_else(|| unavailable("ACP stream receiver already taken"))?;
                *started = true;
                Some(incoming)
            }
        };
        let mut listeners = self.listeners.lock().unwrap();
        listeners.push(AcpListener {
            client: client.to_owned(),
            req,
            tx: tx.clone(),
            pending: HashMap::new(),
        });
        let _ = tx.send(obj(vec![
            ("req", Value::Int(req)),
            ("type", Value::str("acp_serving")),
        ]));
        if let Some(mut incoming) = incoming {
            let broker = self.clone();
            tokio::spawn(async move {
                while let Some(mut stream) = incoming.recv().await {
                    let target = stream.target.take();
                    let _ = broker.offer(AcpRoute::Remote(stream), target.as_deref());
                }
            });
        }
        Ok(())
    }

    // A stream has one acceptor. Keep the offer on that socket until accepted
    // so disconnecting a server also closes its outstanding offers.
    fn offer(&self, route: AcpRoute, target: Option<&str>) -> Result<(), Reject> {
        let id = self.next_stream.fetch_add(1, Ordering::Relaxed);
        let mut listeners = self.listeners.lock().unwrap();
        for listener in listeners
            .iter_mut()
            .filter(|l| target.is_none_or(|id| id == l.client))
        {
            let frame = obj(vec![
                ("peer", Value::str(route.peer())),
                ("req", Value::Int(listener.req)),
                ("stream", Value::Int(id as i64)),
                ("type", Value::str("acp_incoming")),
            ]);
            if listener.tx.send(frame).is_ok() {
                listener.pending.insert(id, route);
                return Ok(());
            }
        }
        Err(unavailable(
            "no ACP server on this peer.sock; start roger acp serve",
        ))
    }

    async fn open(&self, node: &Arc<Node>, peer: &str) -> Result<AcpRoute, Reject> {
        let (peer, target) = match peer.split_once('/') {
            Some((peer, id)) if roger_wire::wire::is_id32(id) => (peer, Some(id)),
            Some(_) => return Err(invalid_frame("expected ACP target client ID32")),
            None => (peer, None),
        };
        if peer != "local" && peer != node.id32() {
            return node.open_acp_to(peer, target).await.map(AcpRoute::Remote);
        }
        let (a, from_a) = mpsc::unbounded_channel();
        let (b, from_b) = mpsc::unbounded_channel();
        let local = |send, recv| AcpRoute::Local {
            peer: node.id32().to_string(),
            send,
            recv,
        };
        self.offer(local(b, from_a), target)?;
        Ok(local(a, from_b))
    }

    fn accept(&self, tx: &FrameTx, id: u64) -> Option<AcpRoute> {
        self.listeners
            .lock()
            .unwrap()
            .iter_mut()
            .filter(|listener| listener.tx.same_channel(tx))
            .find_map(|listener| listener.pending.remove(&id))
    }

    // Request numbers are local to a socket, not unique across clients.
    fn unsubscribe(&self, tx: &FrameTx, req: Option<i64>) {
        self.listeners.lock().unwrap().retain(|listener| {
            !listener.tx.same_channel(tx) || req.is_some_and(|r| listener.req != r)
        });
    }
}

#[cfg(unix)]
pub async fn accept_loop(node: Arc<Node>, listener: UnixListener) {
    let broker = AcpBroker::new();
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let node = node.clone();
                let broker = broker.clone();
                tokio::spawn(async move { serve(node, stream, broker).await });
            }
            Err(e) => eprintln!("wilco: peer.sock accept: {e}"),
        }
    }
}

async fn serve(node: Arc<Node>, stream: Transport, broker: Arc<AcpBroker>) {
    let (read, mut write) = tokio::io::split(stream);
    let mut reader = FrameReader::new(read);
    let (session, transient) = match tokio::time::timeout(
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

    let client_id = session
        .client()
        .filter(|_| !transient)
        .map(|c| c.id32().to_owned());
    if client_id
        .as_ref()
        .is_some_and(|id| node.presence.lock().unwrap().get(id) == Some(&1))
    {
        let n = node.clone();
        tokio::spawn(async move {
            let _ = n.publish_board().await;
        });
    }

    let (tx, mut rx) = mpsc::unbounded_channel::<Value>();
    let writer_task = tokio::spawn(async move {
        while let Some(frame) = rx.recv().await {
            if write_frame(&mut write, &frame).await.is_err() {
                break;
            }
        }
    });

    let follows: Arc<Mutex<HashMap<i64, AbortHandle>>> = Arc::new(Mutex::new(HashMap::new()));
    let acp_inputs: Arc<Mutex<HashMap<i64, mpsc::UnboundedSender<Value>>>> =
        Arc::new(Mutex::new(HashMap::new()));
    let mut tasks = JoinSet::new();
    let mut retirement = None;

    loop {
        while tasks.try_join_next().is_some() {}
        let frame = match reader.next().await {
            Ok(Some(frame)) => frame,
            Ok(None) => break,
            Err(rej) => {
                let _ = tx.send(rej.frame(None));
                break;
            }
        };
        let Some(req) = frame_req(&frame) else {
            let _ = tx.send(invalid_frame("requests carry an integer req").frame(None));
            continue;
        };
        if transient
            && !matches!(
                frame_type(&frame),
                "status"
                    | "peers"
                    | "alias"
                    | "resolve"
                    | "groups"
                    | "articles"
                    | "op_status"
                    | "unenroll"
                    | "follow"
                    | "unfollow"
            )
        {
            let _ = tx.send(unauthorized("transient session").frame(Some(req)));
            continue;
        }
        // A client can retire itself as its final operation. Drain tasks and
        // release presence first, then perform the same checks as the owner.
        if client_id.is_some() && frame_type(&frame) == "unenroll" {
            retirement = Some((frame, req));
            break;
        }
        if frame_type(&frame) == "unfollow" {
            let target = frame.get("target_req").and_then(Value::as_i64).unwrap_or(0);
            if let Some(handle) = follows.lock().unwrap().remove(&target) {
                handle.abort();
            }
            acp_inputs.lock().unwrap().remove(&target);
            broker.unsubscribe(&tx, Some(target));
            let _ = tx.send(obj(vec![
                ("req", Value::Int(req)),
                ("target_req", Value::Int(target)),
                ("type", Value::str("unfollowed")),
            ]));
            continue;
        }
        if transient
            && frame_type(&frame) == "follow"
            && frame.get("channel").and_then(Value::as_str) != Some("articles")
        {
            let _ = tx.send(unauthorized("transient session").frame(Some(req)));
            continue;
        }
        if frame_type(&frame) == "follow" {
            let node2 = node.clone();
            let session2 = session.clone();
            let tx2 = tx.clone();
            let follows2 = follows.clone();
            let abort = tasks.spawn(async move {
                if let Err(rej) = run_follow(&node2, &session2, &frame, req, &tx2).await {
                    let _ = tx2.send(rej.frame(Some(req)));
                }
                follows2.lock().unwrap().remove(&req);
            });
            follows.lock().unwrap().insert(req, abort);
            continue;
        }
        if frame_type(&frame) == "acp_serve" {
            let result = client_id
                .as_deref()
                .ok_or_else(|| unauthorized("ACP serve requires a client identity"))
                .and_then(|id| broker.subscribe(&node, id, req, tx.clone()));
            if let Err(rej) = result {
                let _ = tx.send(rej.frame(Some(req)));
            }
            continue;
        }
        if matches!(frame_type(&frame), "acp_data" | "acp_close") {
            let target = frame_req(&frame).unwrap_or(0);
            let input = acp_inputs.lock().unwrap().get(&target).cloned();
            if let Some(input) = input {
                let _ = input.send(frame);
            }
            continue;
        }
        if frame_type(&frame) == "acp_accept" {
            let stream_id = frame.get("stream").and_then(Value::as_u64);
            let stream = stream_id.and_then(|id| broker.accept(&tx, id));
            let Some(stream) = stream else {
                let _ = tx.send(unavailable("unknown ACP stream").frame(Some(req)));
                continue;
            };
            let tx2 = tx.clone();
            let inputs2 = acp_inputs.clone();
            let follows2 = follows.clone();
            let abort = tasks.spawn(async move {
                relay_acp_stream(stream, req, tx2, inputs2).await;
                follows2.lock().unwrap().remove(&req);
            });
            follows.lock().unwrap().insert(req, abort);
            continue;
        }
        if frame_type(&frame) == "acp_open" {
            let broker = broker.clone();
            let node2 = node.clone();
            let tx2 = tx.clone();
            let inputs2 = acp_inputs.clone();
            let follows2 = follows.clone();
            let abort = tasks.spawn(async move {
                let peer = match req_str(&frame, "peer") {
                    Ok(peer) => peer,
                    Err(rej) => {
                        let _ = tx2.send(rej.frame(Some(req)));
                        return;
                    }
                };
                match broker.open(&node2, peer).await {
                    Ok(stream) => relay_acp_stream(stream, req, tx2, inputs2).await,
                    Err(rej) => {
                        let _ = tx2.send(rej.frame(Some(req)));
                    }
                }
                follows2.lock().unwrap().remove(&req);
            });
            follows.lock().unwrap().insert(req, abort);
            continue;
        }

        let node2 = node.clone();
        let session2 = session.clone();
        let tx2 = tx.clone();
        let broker2 = broker.clone();
        tasks.spawn(async move {
            let reply = dispatch(&node2, &session2, &broker2, &frame, req).await;
            let out = reply.unwrap_or_else(|rej| {
                let err = rej.frame(Some(req));
                match (frame_type(&frame), frame.get("mail"), err) {
                    ("send", Some(mail), Value::Obj(mut pairs)) => {
                        pairs.push(("mail".to_string(), mail.clone()));
                        Value::Obj(pairs)
                    }
                    (_, _, err) => err,
                }
            });
            let _ = tx2.send(out);
        });
    }

    broker.unsubscribe(&tx, None);
    for (_, handle) in follows.lock().unwrap().drain() {
        handle.abort();
    }
    while tasks.join_next().await.is_some() {}
    drop(acp_inputs);

    if let Some(id) = &client_id {
        let departed = {
            let mut presence = node.presence.lock().unwrap();
            match presence.get_mut(id) {
                Some(c) if *c > 1 => {
                    *c -= 1;
                    false
                }
                Some(_) => {
                    presence.remove(id);
                    true
                }
                None => false,
            }
        };
        if departed {
            let n = node.clone();
            tokio::spawn(async move {
                let _ = n.publish_board().await;
            });
        }
    }
    if let Some((frame, req)) = retirement {
        let reply = retire::remove(&node, &session, &frame, req)
            .await
            .unwrap_or_else(|e| e.frame(Some(req)));
        let _ = tx.send(reply);
    }
    drop(tx);
    let _ = writer_task.await;
}

async fn relay_acp_stream(route: AcpRoute, req: i64, tx: FrameTx, inputs: AcpInputs) {
    let opened = obj(vec![
        ("peer", Value::str(route.peer())),
        ("req", Value::Int(req)),
        ("type", Value::str("acp_opened")),
    ]);
    match route {
        AcpRoute::Local { send, mut recv, .. } => {
            inputs.lock().unwrap().insert(req, send);
            let _ = tx.send(opened);
            while let Some(frame) = recv.recv().await {
                if frame_type(&frame) == "acp_close" {
                    break;
                }
                if let Some(data) = frame.get("data").and_then(Value::as_str) {
                    let frame = obj(vec![
                        ("data", Value::str(data)),
                        ("req", Value::Int(req)),
                        ("type", Value::str("acp_data")),
                    ]);
                    if tx.send(frame).is_err() {
                        break;
                    }
                }
            }
        }
        AcpRoute::Remote(stream) => {
            let (send, recv) = mpsc::unbounded_channel();
            inputs.lock().unwrap().insert(req, send);
            let _ = tx.send(opened);
            relay_quic(stream, req, &tx, recv).await;
        }
    }
    inputs.lock().unwrap().remove(&req);
    let _ = tx.send(obj(vec![
        ("req", Value::Int(req)),
        ("type", Value::str("acp_closed")),
    ]));
}

async fn relay_quic(
    stream: AcpStream,
    req: i64,
    tx: &FrameTx,
    mut in_rx: mpsc::UnboundedReceiver<Value>,
) {
    let (mut send, recv) = stream.into_parts();
    let mut reader = tokio::io::BufReader::new(recv);
    let mut buf = Vec::new();
    loop {
        buf.clear();
        tokio::select! {
            read = reader.read_until(b'\n', &mut buf) => match read {
                Ok(0) | Err(_) => break,
                Ok(_) => {
                    while buf.last() == Some(&b'\n') || buf.last() == Some(&b'\r') {
                        buf.pop();
                    }
                    let text = String::from_utf8_lossy(&buf).into_owned();
                    let frame = obj(vec![
                        ("data", Value::str(text)),
                        ("req", Value::Int(req)),
                        ("type", Value::str("acp_data")),
                    ]);
                    if tx.send(frame).is_err() {
                        break;
                    }
                }
            },
            frame = in_rx.recv() => match frame {
                Some(frame) => {
                    if frame_type(&frame) == "acp_close" {
                        let _ = send.finish();
                        break;
                    }
                    if let Some(data) = frame.get("data").and_then(Value::as_str)
                        && (send.write_all(data.as_bytes()).await.is_err()
                            || send.write_all(b"\n").await.is_err())
                    {
                        break;
                    }
                }
                None => break,
            },
        }
    }
    let _ = send.finish();
}

async fn authenticate(
    node: &Node,
    reader: &mut FrameReader<tokio::io::ReadHalf<Transport>>,
    write: &mut tokio::io::WriteHalf<Transport>,
) -> Result<Option<(Session, bool)>, Reject> {
    let mut nonce = [0u8; 32];
    fill_os_random(&mut nonce)?;
    let nonce_b64 = b64_encode(&nonce);
    let self_chain = node.chain();
    let greeting = obj(vec![
        ("chain", self_chain.to_value()),
        ("id", Value::str(node.id32())),
        ("ipc_version", Value::Int(IPC_VERSION)),
        ("key_seq", Value::Int(self_chain.active_key_seq() as i64)),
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

    let nick = match frame.get("nick") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_str()
                .ok_or_else(|| invalid_frame("nick must be string"))?,
        ),
    };

    let transient = frame.get("transient").and_then(Value::as_bool) == Some(true);
    if chain.home_peer() == Some(node.id32()) {
        let mut presence = node.presence.lock().unwrap();
        if transient {
            if !node.db().is_enrolled(chain.id32())?
                || node.db().pin(chain.id32())?.is_none_or(|p| {
                    p.active_key_seq() != key_seq || p.to_value() != chain.to_value()
                })
            {
                return Err(unauthorized("not the enrolled client key"));
            }
        } else {
            let hlc = node.tick_hlc()?;
            node.db().enroll_client_with_nick(&chain, hlc, nick)?;
            *presence.entry(chain.id32().to_owned()).or_default() += 1;
        }
        Ok(Some((Session::Client(chain), transient)))
    } else if chain.id32() == node.owner_id32() {
        if transient {
            chain
                .verify_against_pin(&node.owner_chain()?, true)
                .map_err(|_| unauthorized("owner key does not match"))?;
        } else {
            let self_chain = node.chain();
            node.db().init_identity(&self_chain, &chain)?;
        }
        Ok(Some((Session::Owner(chain), transient)))
    } else {
        Err(unauthorized(
            "chain is neither homed at this peer nor its owner",
        ))
    }
}

async fn dispatch(
    node: &Arc<Node>,
    session: &Session,
    broker: &AcpBroker,
    frame: &Value,
    req: i64,
) -> Result<Value, Reject> {
    match frame_type(frame) {
        "unenroll" => retire::remove(node, session, frame, req).await,
        "alias" => {
            if !matches!(session, Session::Owner(_)) {
                return Err(unauthorized("only the owner sets peer aliases"));
            }
            let peer = req_str(frame, "peer")?;
            let alias = req_str(frame, "alias")?;
            if alias.is_empty()
                || alias.len() > 255
                || alias.contains(['@', '/'])
                || alias.chars().any(|c| c.is_control() || c.is_whitespace())
            {
                return Err(invalid_frame("invalid alias"));
            }
            node.db().update_admission(peer, None, Some(alias), true)?;
            Ok(obj(vec![
                ("type", Value::str("alias")),
                ("peer", Value::str(peer)),
                ("alias", Value::str(alias)),
                ("req", Value::Int(req)),
            ]))
        }
        "status" => {
            let admitted = node
                .db()
                .admitted_peers()?
                .into_iter()
                .map(Value::Str)
                .collect();
            let clients = node
                .db()
                .enrolled_clients()?
                .into_iter()
                .map(|(id, rec)| {
                    obj(vec![
                        (
                            "connected",
                            Value::Bool(node.presence.lock().unwrap().contains_key(&id)),
                        ),
                        (
                            "acp_serving",
                            Value::Bool(
                                broker
                                    .listeners
                                    .lock()
                                    .unwrap()
                                    .iter()
                                    .any(|l| l.client == id),
                            ),
                        ),
                        ("last_seen_ms", Value::Int(crate::peer_db::last_seen(&rec))),
                        ("id", Value::str(id)),
                        ("nick", rec.get("nick").cloned().unwrap_or(Value::Null)),
                    ])
                })
                .collect();
            Ok(obj(vec![
                ("admitted", Value::Arr(admitted)),
                ("blob_dir", Value::str(node.blobs.files.0.to_string_lossy())),
                ("clients", Value::Arr(clients)),
                ("endpoint", Value::str(node.advertised_addr().to_string())),
                ("id", Value::str(node.id32())),
                ("key_seq", Value::Int(node.chain().active_key_seq() as i64)),
                ("owner", Value::str(node.owner_id32())),
                ("req", Value::Int(req)),
                ("state", Value::str(node.state()?)),
                ("type", Value::str("status")),
            ]))
        }
        "rotate_peer" => {
            if !matches!(session, Session::Owner(_)) {
                return Err(unauthorized("only the owner rotates the peer daemon key"));
            }
            let updated = node.rotate_peer()?;
            let _ = node.publish_board().await;
            Ok(obj(vec![
                ("chain", updated.to_value()),
                ("id", Value::str(node.id32())),
                ("key_seq", Value::Int(updated.active_key_seq() as i64)),
                ("req", Value::Int(req)),
                ("type", Value::str("rotated")),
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
                    crate::offers::handle(node, frame, req, None).await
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
            let root = roger_wire::blob::digest(frame, "root_sha256")?;
            let _ = crate::offers::reap_expired(node);
            let remote_authority = match frame.get("authority") {
                None | Some(Value::Null) => None,
                Some(v) => {
                    let a = v
                        .as_str()
                        .ok_or_else(|| invalid_frame("authority must be string"))?;
                    (a != node.id32()).then(|| a.to_string())
                }
            };
            let local = node.blobs.local(session.chain().id32());
            let node_local = node.clone();
            let local_clone = local.clone();
            let try_local = tokio::task::spawn_blocking(move || -> io::Result<_> {
                let lease = node_local.blobs.open(node_local.db(), root)?;
                local_clone.import(&node_local.blobs.files, &lease.descriptor, &lease.entries)?;
                Ok(lease.descriptor.value.clone())
            })
            .await
            .map_err(|e| unavailable(e.to_string()))?;

            let blob = match (try_local, remote_authority) {
                (Ok(desc), _) => desc,
                (Err(e), None) => return Err(e.into()),
                (Err(_), Some(authority)) => {
                    let next = node
                        .route_next_hop(&authority)?
                        .ok_or_else(|| unavailable("no route to the blob authority"))?;
                    let link = node
                        .link_to(&next)
                        .ok_or_else(|| unavailable("no live link to the next hop"))?;
                    let lease = link.fetch_remote(node, root, &authority).await?;
                    let node_imp = node.clone();
                    tokio::task::spawn_blocking(move || -> io::Result<_> {
                        local.import(&node_imp.blobs.files, &lease.descriptor, &lease.entries)?;
                        Ok(lease.descriptor.value.clone())
                    })
                    .await
                    .map_err(|e| unavailable(e.to_string()))??
                }
            };
            Ok(obj(vec![
                ("type", Value::str("blob_ready")),
                ("blob", blob),
                ("req", Value::Int(req)),
                ("transfer_id", Value::Null),
            ]))
        }
        "resolve" => crate::mailbox::resolve(node, frame, req),
        "peers" => {
            if frame.get("reconnect").and_then(Value::as_bool) == Some(true) {
                if let Some(peer) = frame.get("peer").and_then(Value::as_str) {
                    node.ensure_peer_connected(peer).await;
                    node.wait_roster(peer, frame.get("nick").and_then(Value::as_str))
                        .await?;
                } else {
                    node.clone().reconnect_admitted().await;
                }
            }
            let admissions = node
                .db()
                .admitted_records()?
                .into_iter()
                .map(|(peer, rec)| {
                    obj(vec![
                        ("connected", Value::Bool(node.link_to(&peer).is_some())),
                        ("peer", Value::str(peer)),
                        ("alias", rec.get("alias").cloned().unwrap_or(Value::Null)),
                        (
                            "endpoint",
                            rec.get("endpoint").cloned().unwrap_or(Value::Null),
                        ),
                    ])
                })
                .collect();
            let boards: Vec<Value> = node
                .reachable_boards()?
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
                ("state", Value::str(node.state()?)),
                ("admitted", Value::Arr(admitted)),
                ("boards", Value::Arr(boards)),
                ("admissions", Value::Arr(admissions)),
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
        "groups" => node.groups_list(frame, req).await,
        "gap" => node.ingest_gap(None, frame, req).await,
        other => Err(invalid_frame(format!("unsupported request type {other:?}"))),
    }
}

struct MailFilter {
    kind: Option<String>,
    from: Option<String>,
    pattern: Option<String>,
}

impl MailFilter {
    fn parse(filter: Option<&Value>) -> Result<Self, Reject> {
        let Some(f) = filter.filter(|v| !v.is_null()) else {
            return Ok(Self {
                kind: None,
                from: None,
                pattern: None,
            });
        };
        let opt_str = |k: &str| -> Result<Option<String>, Reject> {
            match f.get(k) {
                None | Some(Value::Null) => Ok(None),
                Some(v) => v
                    .as_str()
                    .map(|s| Some(s.to_string()))
                    .ok_or_else(|| invalid_frame(format!("filter.{k} must be string"))),
            }
        };
        let kind = opt_str("kind")?;
        if let Some(k) = &kind
            && !matches!(k.as_str(), "direct" | "group")
        {
            return Err(invalid_frame("filter.kind must be direct or group"));
        }
        let from = opt_str("from")?;
        if let Some(id) = &from
            && !roger_wire::wire::is_id32(id)
        {
            return Err(invalid_frame("filter.from must be id32"));
        }
        let pattern = opt_str("pattern")?;
        if let Some(p) = &pattern {
            validate_group_pattern(p).map_err(|e| invalid_frame(e.to_string()))?;
        }
        Ok(Self {
            kind,
            from,
            pattern,
        })
    }

    fn matches(&self, delivery: &Value) -> bool {
        let Some(mail) = delivery.get("mail") else {
            return false;
        };
        if let Some(k) = &self.kind
            && mail.get("kind").and_then(Value::as_str) != Some(k.as_str())
        {
            return false;
        }
        if let Some(f) = &self.from
            && mail.get("from").and_then(Value::as_str) != Some(f.as_str())
        {
            return false;
        }
        if let Some(pat) = &self.pattern {
            let Some(group) = mail.get("group").and_then(Value::as_str) else {
                return false;
            };
            if !group_matches_pattern(group, pat) {
                return false;
            }
        }
        true
    }
}

/// Native `follow` stream over `peer.sock` (`protocol.md` §6, `implementation.md` §4.2).
/// Registers `commit_notify` *before* reading `watermark` when live (`!bounded`),
/// emits `follow_active`, drains `(after, watermark]`, and either terminates with
/// `follow_done` (`bounded:true`) or streams subsequent commits + `scanned` heartbeats.
async fn run_follow(
    node: &Arc<Node>,
    session: &Session,
    frame: &Value,
    req: i64,
    tx: &mpsc::UnboundedSender<Value>,
) -> Result<(), Reject> {
    let channel = req_str(frame, "channel")?;
    let bounded = frame.get("bounded").and_then(Value::as_bool) == Some(true);
    let heartbeat_ms = match frame.get("heartbeat_ms") {
        None | Some(Value::Null) => DEFAULT_HEARTBEAT_MS,
        Some(v) => {
            let ms = v
                .as_u64()
                .ok_or_else(|| invalid_frame("heartbeat_ms must be positive integer"))?;
            if ms == 0 {
                return Err(invalid_frame("heartbeat_ms must be positive"));
            }
            ms
        }
    };
    let after_opt = match frame.get("after") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_u64()
                .ok_or_else(|| invalid_frame("after must be nonnegative integer"))?,
        ),
    };
    let lookback_ms = match frame.get("lookback_ms") {
        None | Some(Value::Null) => None,
        Some(v) => Some(
            v.as_i64()
                .filter(|n| *n >= 0)
                .ok_or_else(|| invalid_frame("lookback_ms must be nonnegative integer"))?,
        ),
    };
    let filter = frame.get("filter");

    // 1. Validate channel & filter before attaching commit listener.
    let mail_filter = if channel == "mail" {
        let _ = session
            .client()
            .ok_or_else(|| unauthorized("the owner session holds no mailbox"))?;
        Some(MailFilter::parse(filter)?)
    } else {
        None
    };
    let gap_filter = if channel == "gap" {
        parse_gap_filter(filter)?
    } else {
        (None, None)
    };
    let board_peer_filter = if channel == "board" {
        match filter.and_then(|f| f.get("peer")) {
            None | Some(Value::Null) => None,
            Some(v) => {
                let p = v
                    .as_str()
                    .ok_or_else(|| invalid_frame("filter.peer must be id32"))?;
                if !roger_wire::wire::is_id32(p) {
                    return Err(invalid_frame("filter.peer must be id32"));
                }
                Some(p.to_string())
            }
        }
    } else {
        None
    };
    let articles_group = if channel == "articles" {
        let g = filter
            .and_then(|f| f.get("group"))
            .and_then(Value::as_str)
            .ok_or_else(|| invalid_frame("articles follow requires filter.group"))?;
        validate_group_name(g).map_err(|e| invalid_frame(e.to_string()))?;
        if node.db().group(g)?.is_none() {
            return Err(Reject::new(Code::NotFound, "group is not held locally"));
        }
        Some(g.to_string())
    } else {
        None
    };
    if !matches!(channel, "mail" | "gap" | "board" | "articles") {
        return Err(invalid_frame(format!(
            "unsupported follow channel {channel:?}"
        )));
    }

    // 2. Register commit listener BEFORE reading `watermark` (`protocol.md` §6.1).
    let changed = node.commit_notify.notified();
    tokio::pin!(changed);
    if !bounded {
        changed.as_mut().enable();
    }

    // 3. Capture watermark & effective `after`.
    let (effective_after, watermark, truncated) = match channel {
        "mail" => {
            let client_id = session.client().unwrap().id32();
            let wm = node.db().mailbox_watermark(client_id)?;
            let eff = match (after_opt, lookback_ms) {
                (Some(a), _) => a,
                (None, Some(age_ms)) => mail_lookback_after(node, client_id, wm, age_ms)?,
                (None, None) => wm,
            };
            (eff, wm, false)
        }
        "gap" => {
            let wm = node.db().gap_watermark()?;
            let eff = match after_opt {
                Some(a) => a,
                None if lookback_ms.is_some() => 0,
                None => wm,
            };
            (eff, wm, false)
        }
        "board" => {
            let wm = node.db().board_watermark()?;
            let eff = after_opt.unwrap_or(wm);
            (eff, wm, false)
        }
        "articles" => {
            let g = articles_group.as_deref().unwrap();
            let rec = node
                .db()
                .group(g)?
                .ok_or_else(|| Reject::new(Code::NotFound, "group is not held locally"))?;
            let wm = rec.get("high_water").and_then(Value::as_u64).unwrap_or(0);
            let pruned = rec
                .get("pruned_through")
                .and_then(Value::as_u64)
                .unwrap_or(0);
            let eff = after_opt.unwrap_or(0);
            (eff.max(pruned), wm, eff < pruned)
        }
        _ => unreachable!(),
    };

    if tx
        .send(obj(vec![
            ("after", Value::Int(effective_after as i64)),
            ("req", Value::Int(req)),
            ("truncated", Value::Bool(truncated)),
            ("type", Value::str("follow_active")),
            ("watermark", Value::Int(watermark as i64)),
        ]))
        .is_err()
    {
        return Ok(());
    }

    // On current-state `board` with omitted `after`, emit current reachable snapshots.
    if channel == "board" && after_opt.is_none() {
        for (owner, rec) in node.reachable_boards()? {
            if board_peer_filter
                .as_deref()
                .is_some_and(|want| want != owner)
            {
                continue;
            }
            if !emit_board_item(tx, req, watermark, &owner, &rec) {
                return Ok(());
            }
        }
    }

    let mut last_scanned = effective_after;
    let (alive, _) = drain_channel(
        node,
        session,
        channel,
        req,
        &mut last_scanned,
        Some(watermark),
        mail_filter.as_ref(),
        &gap_filter,
        board_peer_filter.as_deref(),
        articles_group.as_deref(),
        tx,
    )?;
    if !alive {
        return Ok(());
    }

    if bounded {
        let _ = tx.send(obj(vec![
            ("position", Value::Int(last_scanned as i64)),
            ("req", Value::Int(req)),
            ("type", Value::str("follow_done")),
        ]));
        return Ok(());
    }

    let heartbeat = Duration::from_millis(heartbeat_ms);
    // Only a commit resumes reads. Re-arm before scanning for concurrent commits.
    // no-poll: heartbeat reports the cursor without scanning storage.
    let hb_timer = tokio::time::sleep(heartbeat);
    tokio::pin!(hb_timer);
    loop {
        tokio::select! {
            _ = &mut hb_timer => {
                if tx.send(obj(vec![
                    ("position", Value::Int(last_scanned as i64)),
                    ("req", Value::Int(req)),
                    ("type", Value::str("scanned")),
                ])).is_err() {
                    return Ok(());
                }
                hb_timer.as_mut().reset(tokio::time::Instant::now() + heartbeat);
                continue;
            }
            _ = &mut changed => {}
        }
        changed.set(node.commit_notify.notified());
        changed.as_mut().enable();
        let (alive, emitted) = drain_channel(
            node,
            session,
            channel,
            req,
            &mut last_scanned,
            None,
            mail_filter.as_ref(),
            &gap_filter,
            board_peer_filter.as_deref(),
            articles_group.as_deref(),
            tx,
        )?;
        if !alive {
            return Ok(());
        }
        if emitted {
            hb_timer
                .as_mut()
                .reset(tokio::time::Instant::now() + heartbeat);
        }
    }
}

fn mail_lookback_after(
    node: &Node,
    client_id: &str,
    watermark: u64,
    lookback_ms: i64,
) -> Result<u64, Reject> {
    if watermark == 0 {
        return Ok(0);
    }
    let cutoff_ms = now_unix_ms()?.saturating_sub(lookback_ms);
    let mut cursor = 0u64;
    while cursor < watermark {
        let (items, _) = node.db().mailbox_page(client_id, cursor, 200)?;
        if items.is_empty() {
            break;
        }
        for item in items {
            cursor = item.seq;
            let hlc = item
                .stored
                .get("envelope")
                .and_then(|e| e.get("hlc"))
                .and_then(Value::as_i64)
                .unwrap_or(0);
            if hlc_wall_ms(hlc) >= cutoff_ms {
                return Ok(item.seq - 1);
            }
        }
    }
    Ok(watermark)
}

fn parse_gap_filter(filter: Option<&Value>) -> Result<(Option<String>, Option<String>), Reject> {
    let Some(f) = filter.filter(|v| !v.is_null()) else {
        return Ok((None, None));
    };
    let group = match f.get("group") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let g = v
                .as_str()
                .ok_or_else(|| invalid_frame("filter.group must be string"))?;
            validate_group_name(g).map_err(|e| invalid_frame(e.to_string()))?;
            Some(g.to_string())
        }
    };
    let pattern = match f.get("pattern") {
        None | Some(Value::Null) => None,
        Some(v) => {
            let p = v
                .as_str()
                .ok_or_else(|| invalid_frame("filter.pattern must be string"))?;
            validate_group_pattern(p).map_err(|e| invalid_frame(e.to_string()))?;
            Some(p.to_string())
        }
    };
    Ok((group, pattern))
}

#[allow(clippy::too_many_arguments)]
fn drain_channel(
    node: &Node,
    session: &Session,
    channel: &str,
    req: i64,
    last_scanned: &mut u64,
    cap: Option<u64>,
    mail_filter: Option<&MailFilter>,
    gap_filter: &(Option<String>, Option<String>),
    board_peer_filter: Option<&str>,
    articles_group: Option<&str>,
    tx: &mpsc::UnboundedSender<Value>,
) -> Result<(bool, bool), Reject> {
    let mut emitted = false;
    match channel {
        "mail" => {
            let client_id = session.client().unwrap().id32();
            let target = cap.unwrap_or(node.db().mailbox_watermark(client_id)?);
            let mf = mail_filter.unwrap();
            while *last_scanned < target {
                let batch_limit = (target - *last_scanned).min(100) as usize;
                let (items, _) = node
                    .db()
                    .mailbox_page(client_id, *last_scanned, batch_limit)?;
                if items.is_empty() {
                    break;
                }
                for item in items {
                    if item.seq > target {
                        break;
                    }
                    *last_scanned = item.seq;
                    let delivery = crate::mailbox::format_delivery_item(node, client_id, &item)?;
                    if mf.matches(&delivery) {
                        emitted = true;
                        let item_id = format!("mail:{client_id}:{}", item.seq);
                        if tx
                            .send(obj(vec![
                                ("channel", Value::str("mail")),
                                ("item", delivery),
                                ("item_id", Value::str(item_id)),
                                ("position", Value::Int(item.seq as i64)),
                                ("req", Value::Int(req)),
                                ("type", Value::str("follow_item")),
                            ]))
                            .is_err()
                        {
                            return Ok((false, emitted));
                        }
                    }
                }
            }
            Ok((true, emitted))
        }
        "gap" => {
            let target = cap.unwrap_or(node.db().gap_watermark()?);
            for (seq, gap) in node.db().gaps_since(*last_scanned, target)? {
                *last_scanned = seq;
                let group = gap.get("group").and_then(Value::as_str).unwrap_or("");
                if let Some(want_g) = &gap_filter.0
                    && group != want_g
                {
                    continue;
                }
                if let Some(pat) = &gap_filter.1
                    && !group_matches_pattern(group, pat)
                {
                    continue;
                }
                let Ok(owner) = validate_group_name(group) else {
                    continue;
                };
                let Some(owner_chain) = node.db().pin(owner)? else {
                    continue;
                };
                let from_art = gap.get("from_article").and_then(Value::as_u64).unwrap_or(0);
                let through_art = gap
                    .get("through_article")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let item_id = format!("gap:{group}:{from_art}-{through_art}");
                let item = obj(vec![
                    ("gap", gap),
                    ("group_owner_chain", owner_chain.to_value()),
                ]);
                emitted = true;
                if tx
                    .send(obj(vec![
                        ("channel", Value::str("gap")),
                        ("item", item),
                        ("item_id", Value::str(item_id)),
                        ("position", Value::Int(seq as i64)),
                        ("req", Value::Int(req)),
                        ("type", Value::str("follow_item")),
                    ]))
                    .is_err()
                {
                    return Ok((false, emitted));
                }
            }
            *last_scanned = (*last_scanned).max(target);
            Ok((true, emitted))
        }
        "board" => {
            let target = cap.unwrap_or(node.db().board_watermark()?);
            let reachable = node.reachable_boards()?;
            for (seq, owner, rec) in node.db().boards_since(*last_scanned, target)? {
                *last_scanned = seq;
                if board_peer_filter.is_some_and(|want| want != owner)
                    || !reachable.iter().any(|(id, _)| id == &owner)
                {
                    continue;
                }
                emitted = true;
                if !emit_board_item(tx, req, seq, &owner, &rec) {
                    return Ok((false, emitted));
                }
            }
            *last_scanned = (*last_scanned).max(target);
            Ok((true, emitted))
        }
        "articles" => {
            let group = articles_group.unwrap();
            let owner = validate_group_name(group).map_err(|e| invalid_frame(e.to_string()))?;
            let Some(rec) = node.db().group(group)? else {
                return Ok((true, false));
            };
            let target = cap.unwrap_or(rec.get("high_water").and_then(Value::as_u64).unwrap_or(0));
            let owner_chain = node
                .db()
                .pin(owner)?
                .ok_or_else(|| unavailable("group owner chain missing"))?;
            while *last_scanned < target {
                let batch_limit = (target - *last_scanned).min(100) as usize;
                let placements = node.db().articles_page(group, *last_scanned, batch_limit)?;
                if placements.is_empty() {
                    let pruned = rec
                        .get("pruned_through")
                        .and_then(Value::as_u64)
                        .unwrap_or(0);
                    if pruned > *last_scanned {
                        *last_scanned = pruned.min(target);
                        continue;
                    }
                    break;
                }
                for p in placements {
                    if p.article > target {
                        break;
                    }
                    *last_scanned = p.article;
                    let from = req_str(&p.envelope, "from")?;
                    let chain = node
                        .db()
                        .pin(from)?
                        .ok_or_else(|| unavailable("author chain missing"))?;
                    let item = obj(vec![
                        ("article", Value::Int(p.article as i64)),
                        ("chain", chain.to_value()),
                        ("group", Value::str(group)),
                        ("group_owner_chain", owner_chain.to_value()),
                        ("mail", p.envelope),
                        ("owner_sig", Value::str(p.owner_sig)),
                        (
                            "owner_signer_key_seq",
                            Value::Int(p.owner_signer_key_seq as i64),
                        ),
                    ]);
                    let item_id = format!("article:{group}:{}", p.article);
                    emitted = true;
                    if tx
                        .send(obj(vec![
                            ("channel", Value::str("articles")),
                            ("item", item),
                            ("item_id", Value::str(item_id)),
                            ("position", Value::Int(p.article as i64)),
                            ("req", Value::Int(req)),
                            ("type", Value::str("follow_item")),
                        ]))
                        .is_err()
                    {
                        return Ok((false, emitted));
                    }
                }
            }
            Ok((true, emitted))
        }
        _ => Ok((true, false)),
    }
}

fn emit_board_item(
    tx: &mpsc::UnboundedSender<Value>,
    req: i64,
    position: u64,
    owner: &str,
    rec: &Value,
) -> bool {
    let article = rec.get("article").and_then(Value::as_u64).unwrap_or(0);
    let item_id = format!("board:{owner}:{article}");
    let item = obj(vec![
        ("article", Value::Int(article as i64)),
        ("board", rec.get("board").cloned().unwrap_or(Value::Null)),
        (
            "envelope",
            rec.get("envelope").cloned().unwrap_or(Value::Null),
        ),
        (
            "group_owner_chain",
            rec.get("group_owner_chain").cloned().unwrap_or(Value::Null),
        ),
        (
            "owner_sig",
            rec.get("owner_sig").cloned().unwrap_or(Value::Null),
        ),
        (
            "owner_signer_key_seq",
            rec.get("owner_signer_key_seq")
                .cloned()
                .unwrap_or(Value::Null),
        ),
        ("peer", Value::str(owner)),
    ]);
    tx.send(obj(vec![
        ("channel", Value::str("board")),
        ("item", item),
        ("item_id", Value::str(item_id)),
        ("position", Value::Int(position as i64)),
        ("req", Value::Int(req)),
        ("type", Value::str("follow_item")),
    ]))
    .is_ok()
}
