//! Authenticated Stream 0 dispatch and correlated, ordered, unidirectional bulk streams.
//!
//! A [`Link`] is one persistent authenticated QUIC connection to a peer, used
//! symmetrically: it dispatches inbound requests, matches replies to outbound
//! requests by link-local `req`, applies unsolicited board pushes, and correlates
//! inbound bulk streams by `transfer_id` (holding an early stream briefly pending
//! `blob_ready`). Stream 0 keeps priority over bulk (`implementation.md` §3).
use super::Node;
use super::acp::{ACP_STREAM_MAGIC, ACP_TARGET_MAGIC};
use crate::blob_store::TransferLease;
use crate::link::{
    FrameReader, Reject, frame_req, frame_type, invalid_frame, obj, req_str, unauthorized,
    unavailable, write_frame,
};
use crate::mailbox;
use bytes::Bytes;
use quinn::{Connection, RecvStream, SendStream};
use roger_crypto::{ed25519_strict::fill_os_random, keychain::KeyChain};
use roger_wire::blob::{BlobFiles, Descriptor, Digest, digest};
use roger_wire::canon::Value;
use roger_wire::cdc::CDC_MAX;
use roger_wire::manifest::MANIFEST_ENTRY_BYTES;
use roger_wire::sha256::{hex_encode, sha256};
use roger_wire::wire::{atomic_write_file, encode_bulk_record};
use std::collections::{HashMap, HashSet};
use std::io;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncReadExt;
use tokio::sync::{OwnedSemaphorePermit, Semaphore, mpsc, oneshot};
use tokio::task::JoinSet;

const MAX_RANGES: usize = 4096;
const STREAM_DEADLINE: Duration = Duration::from_secs(30);
/// Deadline for one outbound request to receive its (first) reply.
const REQUEST_DEADLINE: Duration = Duration::from_secs(30);
type Ranges = Vec<(usize, usize)>;

pub(crate) struct Link {
    pub(crate) conn: Connection,
    control: tokio::sync::Mutex<SendStream>,
    /// Inbound bulk streams we requested with `blob_need`, by `transfer_id`.
    waiting: Mutex<HashMap<Digest, oneshot::Sender<RecvStream>>>,
    /// Inbound bulk streams that arrived before their `blob_need`/`blob_ready`.
    early: Mutex<HashMap<Digest, RecvStream>>,
    /// Outbound requests awaiting replies, by link-local `req`. A request such as
    /// `send` draws several replies (`blob_need` then `accepted`), so this is a
    /// channel rather than a one-shot.
    pending: Mutex<HashMap<i64, mpsc::UnboundedSender<Value>>>,
    next_req: AtomicI64,
    outgoing: Arc<Semaphore>,
    incoming: Semaphore,
    pub(crate) peer: String,
}

fn transport(e: impl std::fmt::Display) -> Reject {
    unavailable(e.to_string())
}
fn new_id() -> io::Result<Digest> {
    let mut id = [0; 32];
    fill_os_random(&mut id)?;
    Ok(id)
}
async fn disk<T: Send + 'static>(
    f: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, Reject> {
    Ok(tokio::task::spawn_blocking(f).await.map_err(transport)??)
}

/// How an inbound Stream 0 frame is routed after the greeting.
enum Incoming {
    /// A request from the peer; dispatch and reply.
    Request,
    /// A reply to one of our outbound requests; route by `req`.
    Reply,
    /// An unsolicited push (board delivery); no `req`.
    Push,
}

fn classify(frame: &Value) -> Incoming {
    if frame_req(frame).is_none() {
        return Incoming::Push;
    }
    match frame_type(frame) {
        "accepted" | "queued" | "blob_need" | "blob_ready" | "op_result" | "error" | "resolved"
        | "pull_result" | "acked" | "peer_ack" | "subscribed" | "unsubscribed"
        | "subscriptions" | "group_list" | "article_page" | "acked_gap" | "listening"
        | "unlistened" => Incoming::Reply,
        "receipt" if frame.get("authority_sig").is_some() => Incoming::Reply,
        _ => Incoming::Request,
    }
}

/// Serve one authenticated inbound connection: register its persistent [`Link`],
/// then run the Stream 0 read loop and the bulk accept loop until either ends.
pub(super) async fn serve(
    node: Arc<Node>,
    peer: String,
    conn: Connection,
    send: SendStream,
    reader: FrameReader<RecvStream>,
) -> io::Result<()> {
    let link = Arc::new(Link::new(conn, send, peer));
    node.register_link(&link).await?;
    let result = link.clone().run(node.clone(), reader).await;
    node.unregister_link(&link);
    result
}

impl Link {
    pub(crate) fn new(conn: Connection, control: SendStream, peer: String) -> Self {
        Self {
            conn,
            control: tokio::sync::Mutex::new(control),
            waiting: Mutex::default(),
            early: Mutex::default(),
            pending: Mutex::default(),
            next_req: AtomicI64::new(1),
            outgoing: Arc::new(Semaphore::new(4)),
            incoming: Semaphore::new(8),
            peer,
        }
    }

    pub(crate) fn close(&self) {
        self.conn.close(0u32.into(), b"closed");
    }

    /// Run the read loop and bulk accept loop until the connection ends.
    pub(crate) async fn run(
        self: Arc<Self>,
        node: Arc<Node>,
        mut reader: FrameReader<RecvStream>,
    ) -> io::Result<()> {
        let mut tasks = JoinSet::new();
        let accept = async {
            let mut headers = JoinSet::new();
            while let Ok(mut stream) = self.conn.accept_uni().await {
                while headers.try_join_next().is_some() {}
                let link = self.clone();
                let node = node.clone();
                headers.spawn(async move {
                    let mut id = [0; 32];
                    if let Ok(Ok(())) =
                        tokio::time::timeout(STREAM_DEADLINE, stream.read_exact(&mut id)).await
                    {
                        link.deliver_incoming_uni(&node, id, stream).await;
                    }
                });
            }
        };
        let requests = async {
            while let Ok(Some(frame)) = reader.next().await {
                while tasks.try_join_next().is_some() {}
                match classify(&frame) {
                    Incoming::Push => {
                        let node = node.clone();
                        let link = self.clone();
                        tasks.spawn(async move {
                            if let Err(e) = node.handle_push(&link, &frame).await {
                                eprintln!("wilco: push from {}: {e:?}", link.peer);
                            }
                        });
                    }
                    Incoming::Reply => {
                        if let Some(req) = frame_req(&frame) {
                            // A `send` draws several replies on one `req`
                            // (`blob_need` then `accepted`); keep the channel
                            // open until a terminal reply arrives.
                            let terminal = frame_type(&frame) != "blob_need";
                            let mut pending = self.pending.lock().unwrap();
                            if terminal {
                                if let Some(tx) = pending.remove(&req) {
                                    let _ = tx.send(frame);
                                }
                            } else if let Some(tx) = pending.get(&req) {
                                let _ = tx.send(frame);
                            }
                        }
                    }
                    Incoming::Request => {
                        let link = self.clone();
                        let node = node.clone();
                        tasks.spawn(async move {
                            let reply = match link.dispatch(&node, &frame).await {
                                Ok(Some(reply)) => reply,
                                Ok(None) => return,
                                Err(e) => {
                                    let mut reply = e.frame(frame_req(&frame));
                                    if frame_type(&frame) == "send"
                                        && let Some(mail) = frame.get("mail")
                                        && let Value::Obj(ref mut fields) = reply
                                    {
                                        fields.push(("mail".into(), mail.clone()));
                                    }
                                    reply
                                }
                            };
                            let _ = link.write(&reply).await;
                        });
                    }
                }
            }
        };
        let acp = async {
            let mut streams = JoinSet::new();
            while let Ok((send, mut recv)) = self.conn.accept_bi().await {
                while streams.try_join_next().is_some() {}
                let link = self.clone();
                let node = node.clone();
                streams.spawn(async move {
                    let mut magic = [0u8; ACP_STREAM_MAGIC.len()];
                    let read =
                        tokio::time::timeout(STREAM_DEADLINE, recv.read_exact(&mut magic)).await;
                    if !matches!(read, Ok(Ok(()))) {
                        return;
                    }
                    let _ = send.set_priority(50);
                    if node.db.admission(&link.peer).ok().flatten().is_none() {
                        return;
                    }
                    let target = if magic == *ACP_TARGET_MAGIC {
                        let mut raw = [0; 64];
                        if !matches!(
                            tokio::time::timeout(STREAM_DEADLINE, recv.read_exact(&mut raw)).await,
                            Ok(Ok(()))
                        ) {
                            return;
                        }
                        let Ok(id) = String::from_utf8(raw.to_vec()) else {
                            return;
                        };
                        if !roger_wire::wire::is_id32(&id) {
                            return;
                        }
                        Some(id)
                    } else if magic == *ACP_STREAM_MAGIC {
                        None
                    } else {
                        return;
                    };
                    let _ = node.deliver_acp_stream(link.peer.clone(), target, send, recv);
                });
            }
        };
        tokio::select! {_=accept=>{},_=requests=>{},_=acp=>{}}
        Ok(())
    }

    /// Route an inbound bulk stream: a relay pipe first, then a locally requested
    /// transfer, then hold it briefly pending its `blob_need`/`blob_ready`.
    async fn deliver_incoming_uni(&self, node: &Arc<Node>, id: Digest, stream: RecvStream) {
        if let Some(stream) = node.relay_pipe(&self.peer, id, stream).await {
            {
                let mut waiting = self.waiting.lock().unwrap();
                if let Some(wait) = waiting.remove(&id) {
                    let _ = wait.send(stream);
                    return;
                }
                self.early.lock().unwrap().insert(id, stream);
            }
            // A relay route registered between the check above and the hold
            // would otherwise never see this stream: re-check and pipe it.
            if node.relay_has_route(&id)
                && let Some(stream) = self.take_early(&id)
            {
                node.relay_pipe(&self.peer, id, stream).await;
            }
        }
    }

    /// Remove a held early bulk stream for `id`, if one arrived.
    pub(crate) fn take_early(&self, id: &Digest) -> Option<RecvStream> {
        self.early.lock().unwrap().remove(id)
    }

    /// Open an authenticated ACP data stream over this peer link. The peer must have been
    /// admitted when the link was registered; the receiver rechecks admission before delivery.
    pub(crate) async fn open_acp_stream(
        &self,
        target: Option<&str>,
    ) -> Result<(SendStream, RecvStream), Reject> {
        let (mut send, recv) = self.conn.open_bi().await.map_err(transport)?;
        let _ = send.set_priority(50);
        if let Some(id) = target {
            send.write_all(ACP_TARGET_MAGIC).await.map_err(transport)?;
            send.write_all(id.as_bytes()).await.map_err(transport)?;
        } else {
            send.write_all(ACP_STREAM_MAGIC).await.map_err(transport)?;
        }
        Ok((send, recv))
    }

    pub(crate) async fn write(&self, v: &Value) -> Result<(), Reject> {
        write_frame(&mut *self.control.lock().await, v).await
    }

    /// Send an outbound request and return its first reply. Further replies for
    /// the same `req` (e.g. `accepted` after `blob_need`) are read with
    /// [`Link::reply`]. An `error` reply becomes a rejection.
    pub(crate) async fn request(&self, frame: &Value) -> Result<Value, Reject> {
        let mut rx = self.open_request(frame).await?;
        let reply = tokio::time::timeout(REQUEST_DEADLINE, rx.recv())
            .await
            .map_err(|_| unavailable("request deadline elapsed"))?
            .ok_or_else(|| unavailable("link closed before reply"))?;
        if frame_type(&reply) == "error" {
            return Err(reject_from_frame(&reply));
        }
        Ok(reply)
    }

    /// Register an outbound request, write it, and return its reply channel.
    pub(crate) async fn open_request(
        &self,
        frame: &Value,
    ) -> Result<mpsc::UnboundedReceiver<Value>, Reject> {
        let req = self.next_req.fetch_add(1, Ordering::Relaxed);
        let mut framed = frame.without_keys(&["req"])?;
        if let Value::Obj(ref mut pairs) = framed {
            pairs.push(("req".into(), Value::Int(req)));
        }
        let (tx, rx) = mpsc::unbounded_channel();
        self.pending.lock().unwrap().insert(req, tx);
        if let Err(e) = self.write(&framed).await {
            self.pending.lock().unwrap().remove(&req);
            return Err(e);
        }
        Ok(rx)
    }

    /// Await the next reply on an open outbound request channel.
    pub(crate) async fn reply(
        &self,
        rx: &mut mpsc::UnboundedReceiver<Value>,
    ) -> Result<Value, Reject> {
        let reply = tokio::time::timeout(REQUEST_DEADLINE, rx.recv())
            .await
            .map_err(|_| unavailable("request deadline elapsed"))?
            .ok_or_else(|| unavailable("link closed before reply"))?;
        if frame_type(&reply) == "error" {
            return Err(reject_from_frame(&reply));
        }
        Ok(reply)
    }

    /// Write an unsolicited push (no `req`), e.g. a board delivery.
    pub(crate) async fn push(&self, frame: &Value) -> Result<(), Reject> {
        self.write(frame).await
    }

    async fn dispatch(
        self: &Arc<Self>,
        node: &Arc<Node>,
        frame: &Value,
    ) -> Result<Option<Value>, Reject> {
        let req = frame_req(frame).ok_or_else(|| invalid_frame("missing req"))?;
        let reply = match frame_type(frame) {
            "send" => {
                if req_str(frame, "authority")? != node.id32() {
                    return node.relay_send(self, frame, req).await;
                }
                let author = match frame.get("auth").and_then(|a| a.get("chain")) {
                    Some(chain) => KeyChain::from_value(chain)?,
                    None => node
                        .db()
                        .pin(req_str(frame, "from")?)?
                        .ok_or_else(|| unauthorized("missing author chain"))?,
                };
                node.verify_author_home(&author, &self.peer).await?;
                mailbox::send(node, &author, frame, req, Some(self)).await?
            }
            "receipt" => {
                if req_str(frame, "authority")? != node.id32() {
                    return node.relay_receipt(self, frame, req).await;
                }
                mailbox::receipt(node, frame, req)?
            }
            "blob_fetch" => {
                self.fetch(node, frame, req).await?;
                return Ok(None);
            }
            "op" => {
                if req_str(frame.get("body").unwrap_or(&Value::Null), "host").unwrap_or("")
                    != node.id32()
                {
                    return node.relay_op(self, frame, req).await;
                }
                crate::offers::handle(node, frame, req, Some(self)).await?
            }
            "op_status" => {
                if req_str(frame, "host")? != node.id32() {
                    return node.relay_op(self, frame, req).await;
                }
                crate::offers::status(node, frame, req)?
            }
            "replicate" => node.handle_replicate(self, frame, Some(req)).await?,
            "peer_subscribe" => node.peer_subscription(self, frame, req, true).await?,
            "peer_unsubscribe" => node.peer_subscription(self, frame, req, false).await?,
            "gap" => node.ingest_gap(Some(&self.peer), frame, req).await?,
            "articles" => node.articles(frame, req).await?,
            "groups" => node.groups_list(frame, req).await?,
            _ => return Err(invalid_frame("unknown peer request")),
        };
        Ok(Some(reply))
    }

    async fn need(
        &self,
        req: Option<i64>,
        root: Digest,
        ranges: Option<&[(usize, usize)]>,
        authority: Option<&str>,
    ) -> Result<RecvStream, Reject> {
        let mut fields = Vec::new();
        if let Some(ranges) = ranges {
            fields.push((
                if req.is_some() {
                    "missing_ranges"
                } else {
                    "ranges"
                },
                Value::Arr(
                    ranges
                        .iter()
                        .map(|&(a, b)| Value::Arr(vec![Value::Int(a as i64), Value::Int(b as i64)]))
                        .collect(),
                ),
            ));
        }
        let id = if let Some(req) = req {
            let id = new_id()?;
            fields.extend([
                ("type", Value::str("blob_need")),
                ("req", Value::Int(req)),
                ("transfer_id", Value::str(hex_encode(&id))),
                ("want_manifest", Value::Bool(ranges.is_none())),
            ]);
            id
        } else {
            fields.extend([
                ("type", Value::str("blob_fetch")),
                ("root_sha256", Value::str(hex_encode(&root))),
                ("manifest_only", Value::Bool(ranges.is_none())),
            ]);
            if let Some(auth) = authority {
                fields.push(("authority", Value::str(auth)));
            }
            let ready = self.request(&obj(std::mem::take(&mut fields))).await?;
            if frame_type(&ready) != "blob_ready"
                || digest(
                    ready
                        .get("blob")
                        .ok_or_else(|| invalid_frame("missing descriptor"))?,
                    "root_sha256",
                )? != root
            {
                return Err(invalid_frame("wrong blob_ready"));
            }
            digest(&ready, "transfer_id")?
        };
        let (tx, rx) = oneshot::channel();
        {
            let mut waiting = self.waiting.lock().unwrap();
            if let Some(stream) = self.early.lock().unwrap().remove(&id) {
                let _ = tx.send(stream);
            } else {
                waiting.insert(id, tx);
            }
        }
        let result = async {
            if req.is_some() {
                self.write(&obj(fields)).await?;
            }
            tokio::time::timeout(STREAM_DEADLINE, rx)
                .await
                .map_err(transport)?
                .map_err(transport)
        }
        .await;
        self.waiting.lock().unwrap().remove(&id);
        result
    }

    pub async fn receive(
        &self,
        node: &Node,
        req: impl Into<Option<i64>>,
        d: Descriptor,
    ) -> Result<TransferLease, Reject> {
        self.receive_with_authority(node, req.into(), d, None, None)
            .await
    }

    /// Fetch a blob by `root` from a remote `authority` (across 1 or more hops)
    /// when this peer does not yet hold the descriptor locally.
    pub async fn fetch_remote(
        &self,
        node: &Node,
        root: Digest,
        authority: &str,
    ) -> Result<TransferLease, Reject> {
        let ready = self
            .request(&obj(vec![
                ("authority", Value::str(authority)),
                ("manifest_only", Value::Bool(true)),
                ("root_sha256", Value::str(hex_encode(&root))),
                ("type", Value::str("blob_fetch")),
            ]))
            .await?;
        if frame_type(&ready) != "blob_ready" {
            return Err(invalid_frame("expected blob_ready"));
        }
        let d = Descriptor::parse(
            ready
                .get("blob")
                .ok_or_else(|| invalid_frame("missing descriptor"))?,
        )?;
        if d.root != root {
            return Err(invalid_frame("wrong blob_ready root_sha256"));
        }
        let initial_stream = if ready.get("transfer_id").is_some_and(|v| !v.is_null()) {
            let id = digest(&ready, "transfer_id")?;
            let (tx, rx) = oneshot::channel();
            {
                let mut waiting = self.waiting.lock().unwrap();
                if let Some(stream) = self.early.lock().unwrap().remove(&id) {
                    let _ = tx.send(stream);
                } else {
                    waiting.insert(id, tx);
                }
            }
            let res = tokio::time::timeout(STREAM_DEADLINE, rx)
                .await
                .map_err(transport)?
                .map_err(transport);
            self.waiting.lock().unwrap().remove(&id);
            Some(res?)
        } else {
            None
        };
        self.receive_with_authority(node, None, d, Some(authority), initial_stream)
            .await
    }

    async fn receive_with_authority(
        &self,
        node: &Node,
        req: Option<i64>,
        d: Descriptor,
        authority: Option<&str>,
        initial_manifest_stream: Option<RecvStream>,
    ) -> Result<TransferLease, Reject> {
        let root = d.root;
        let _permit = self.incoming.acquire().await.map_err(transport)?;
        let mut lease = node.blobs.lease(d);
        let files = &node.blobs.files;
        let store = files.clone();
        let (back, existing) = disk(move || {
            let existing = store.entries(&lease.descriptor);
            Ok((lease, existing))
        })
        .await?;
        lease = back;
        let entries = match existing {
            Ok(entries) => entries,
            Err(_) if lease.descriptor.indirect() => {
                let mut pages = lease.descriptor.pages()?;
                let mut stream = match initial_manifest_stream {
                    Some(s) => s,
                    None => self.need(req, root, None, authority).await?,
                };
                while !pages.is_complete() {
                    pages.push_page(&record(&mut stream).await?)?;
                }
                end(&mut stream).await?;
                let path = files.manifest(&lease.descriptor.root);
                disk(move || {
                    let (raw, entries) = pages.finish()?;
                    atomic_write_file(&path, &raw, true)?;
                    Ok(entries)
                })
                .await?
            }
            Err(e) => return Err(e.into()),
        };
        let store = files.clone();
        let (lease, ranges) = disk(move || {
            lease.pin(entries)?;
            let ranges = missing(&store, &lease);
            Ok((lease, ranges))
        })
        .await?;
        for batch in ranges.chunks(MAX_RANGES) {
            let mut stream = self.need(req, root, Some(batch), authority).await?;
            for &(start, through) in batch {
                for &entry in &lease.entries[start..=through] {
                    let data = record(&mut stream).await?;
                    let store = files.clone();
                    disk(move || store.put(entry, &data)).await?;
                }
            }
            end(&mut stream).await?;
        }
        files.sync(&lease.descriptor)?;
        Ok(lease)
    }

    async fn fetch(
        self: &Arc<Self>,
        node: &Arc<Node>,
        frame: &Value,
        req: i64,
    ) -> Result<(), Reject> {
        if frame.get("authority").is_some() && req_str(frame, "authority")? != node.id32() {
            return node.relay_blob_fetch(self, frame, req).await;
        }
        let root = digest(frame, "root_sha256")?;
        let _ = crate::offers::reap_expired(node);
        let holder = node.clone();
        let lease = disk(move || holder.blobs.open(holder.db(), root)).await?;
        let d = &lease.descriptor;
        let only = match frame.get("manifest_only") {
            Some(v) => v.as_bool().ok_or_else(|| invalid_frame("manifest_only"))?,
            None => false,
        };
        let ranges = match frame.get("ranges") {
            Some(_) if only => return Err(invalid_frame("manifest_only with ranges")),
            Some(v) => parse_ranges(v, d.count)?,
            None if only => vec![],
            None => vec![(0, d.count - 1)],
        };
        let manifest = d.indirect() && frame.get("ranges").is_none();
        let id = new_id()?;
        let empty = only && !manifest;
        let reply = obj(vec![
            ("type", Value::str("blob_ready")),
            ("req", Value::Int(req)),
            ("blob", d.value.clone()),
            (
                "transfer_id",
                if empty {
                    Value::Null
                } else {
                    Value::str(hex_encode(&id))
                },
            ),
        ]);
        self.write(&reply).await?;
        if !empty {
            self.stream(&node.blobs.files, &lease, id, manifest, &ranges)
                .await?;
        }
        Ok(())
    }

    pub async fn stream(
        &self,
        files: &BlobFiles,
        lease: &TransferLease,
        id: Digest,
        manifest: bool,
        ranges: &Ranges,
    ) -> Result<(), Reject> {
        let mut out = self.conn.open_uni().await.map_err(transport)?;
        out.set_priority(0).map_err(transport)?;
        out.write_all(&id).await.map_err(transport)?;
        if manifest {
            let path = files.manifest(&lease.descriptor.root);
            let mut file = disk(move || std::fs::File::open(path)).await?;
            let size = lease.entries.len() * MANIFEST_ENTRY_BYTES;
            for offset in (0..size).step_by(CDC_MAX) {
                let len = CDC_MAX.min(size - offset);
                let permit = self
                    .outgoing
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(transport)?;
                let (back, data) = disk(move || {
                    let mut page = vec![0; len];
                    std::io::Read::read_exact(&mut file, &mut page)?;
                    Ok((file, encode_bulk_record(&page)?))
                })
                .await?;
                file = back;
                self.send_record(&mut out, data, permit).await?;
            }
        }
        for &(a, b) in ranges {
            for &entry in &lease.entries[a..=b] {
                let permit = self
                    .outgoing
                    .clone()
                    .acquire_owned()
                    .await
                    .map_err(transport)?;
                let files = files.clone();
                let data = disk(move || encode_bulk_record(&files.read(entry)?)).await?;
                self.send_record(&mut out, data, permit).await?;
            }
        }
        out.write_all(&[0; 4]).await.map_err(transport)?;
        out.finish().map_err(transport)?;
        Ok(())
    }

    async fn send_record(
        &self,
        out: &mut SendStream,
        data: Vec<u8>,
        permit: OwnedSemaphorePermit,
    ) -> Result<(), Reject> {
        // Queue behind ready Stream 0 writers at each scheduling boundary. Never
        // keep that lock while a bulk write waits for stream credit.
        drop(self.control.lock().await);
        out.write_chunk(Bytes::from_owner(InFlight {
            data,
            _permit: permit,
        }))
        .await
        .map_err(transport)
    }
}

pub(crate) fn reject_from_frame(frame: &Value) -> Reject {
    use crate::link::Code;
    let code = match frame.get("code").and_then(Value::as_str) {
        Some("unauthorized") => Code::Unauthorized,
        Some("invalid_frame") => Code::InvalidFrame,
        Some("not_found") => Code::NotFound,
        Some("conflict") => Code::Conflict,
        _ => Code::Unavailable,
    };
    let reason = frame
        .get("reason")
        .and_then(Value::as_str)
        .unwrap_or("remote error");
    Reject::new(code, format!("remote: {reason}"))
}

// Quinn keeps slices for retransmission until acknowledged; attach the credit
// to their backing allocation rather than returning it when write_chunk returns.
struct InFlight {
    data: Vec<u8>,
    _permit: OwnedSemaphorePermit,
}
impl AsRef<[u8]> for InFlight {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

fn missing(files: &BlobFiles, lease: &TransferLease) -> Ranges {
    let mut absent: HashSet<_> = lease
        .unique
        .iter()
        .filter_map(|(&hash, &len)| files.read((len, hash)).is_err().then_some(hash))
        .collect();
    let mut ranges: Ranges = Vec::new();
    for (i, (_, hash)) in lease.entries.iter().enumerate() {
        if !absent.remove(hash) {
            continue;
        }
        if let Some((_, through)) = ranges.last_mut()
            && *through + 1 == i
        {
            *through = i;
        } else {
            ranges.push((i, i));
        }
    }
    ranges
}

pub(crate) fn parse_ranges(v: &Value, count: usize) -> Result<Ranges, Reject> {
    let bad = || invalid_frame("invalid blob ranges");
    let ranges = v.as_arr().ok_or_else(bad)?;
    if !(1..=MAX_RANGES).contains(&ranges.len()) {
        return Err(bad());
    }
    let mut last = 0;
    let mut out = Vec::new();
    for range in ranges {
        let [a, b] = range.as_arr().ok_or_else(bad)? else {
            return Err(bad());
        };
        let start = a.as_u64().ok_or_else(bad)?;
        let through = b.as_u64().ok_or_else(bad)?;
        if start < last || through < start || through >= count as u64 {
            return Err(bad());
        }
        last = through + 1;
        out.push((start as usize, through as usize));
    }
    Ok(out)
}

async fn record(stream: &mut RecvStream) -> Result<Vec<u8>, Reject> {
    let n = stream.read_u32().await? as usize;
    if !(1..=CDC_MAX).contains(&n) {
        return Err(invalid_frame("invalid bulk length or early terminator"));
    }
    let mut hash = [0; 32];
    stream.read_exact(&mut hash).await.map_err(transport)?;
    let mut data = vec![0; n];
    stream.read_exact(&mut data).await.map_err(transport)?;
    disk(move || {
        if sha256(&data) != hash {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "bulk digest mismatch",
            ));
        }
        Ok(data)
    })
    .await
}

async fn end(stream: &mut RecvStream) -> Result<(), Reject> {
    if stream.read_u32().await? != 0 {
        return Err(invalid_frame("expected end of bulk stream"));
    }
    Ok(())
}
