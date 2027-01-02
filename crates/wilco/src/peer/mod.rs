//! Peer daemon node: QUIC UDP peer-only listener and dialer, `wilco`/`roger`
//! greetings, the one-shot pass slot table and `join`/`leave` admission
//! mutations serialized under `admission_lock` (`protocol.md` §1,
//! `implementation.md` §2.3).

pub mod acp;
pub(crate) mod bulk;
mod discovery;
pub(crate) mod graph;
pub(crate) mod groups;
pub(crate) mod relay;

use crate::link::{
    Code, FrameReader, Reject, frame_type, invalid_frame, obj, req_field, req_str, req_u64,
    unauthorized, unavailable, write_frame,
};
use crate::peer_db::PeerDb;
use crate::tls;
pub use acp::AcpStream;
use roger_crypto::ed25519_strict::{KeyPair, b64_decode_fixed};
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use roger_crypto::pake::{
    PakeClient, ParsedPass, generate_pass_phrase, pake_server_respond, parse_pass_target,
    verify_pass_confirm,
};
use roger_crypto::sig::{join_signing_input, leave_signing_input};
use roger_wire::canon::Value;
use roger_wire::hlc::next_hlc;
use roger_wire::sha256::sha256_hex;
use roger_wire::wire::{DEFAULT_PASS_TTL_MS, MAX_PASS_ATTEMPTS, RPP_PROTOCOL, now_unix_ms};
use std::collections::{HashMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::AsyncWrite;
use tokio::sync::Notify;

/// Deadline for a pairing or greeting exchange on one connection.
const HANDSHAKE_DEADLINE: Duration = Duration::from_secs(30);
/// Deadline for the remote end to read a final error frame before close.
const CLOSE_DEADLINE: Duration = Duration::from_secs(5);

pub struct Config {
    pub data_dir: PathBuf,
    pub bind: SocketAddr,
    pub discovery: bool,
    pub default_offer_ttl_ms: i64,
}

struct Slot {
    phrase: String,
    expires_ms: i64,
    remaining: u8,
}

/// A pass opened by the owner (`protocol.md` §1).
pub struct OpenedPass {
    pub slot: u64,
    pub phrase: String,
    pub uri: String,
    pub expires_ms: i64,
}

pub struct Node {
    id32: String,
    pub(crate) data_dir: PathBuf,
    identity: Mutex<SecretIdentity>,
    rpk: tls::LiveRpkResolver,
    owner_id: String,
    db: PeerDb,
    pub(crate) default_offer_ttl_ms: i64,
    pub(crate) blobs: crate::blob_store::BlobStore,
    endpoint: quinn::Endpoint,
    local_addr: SocketAddr,
    discovery: bool,
    /// Serializes `join`, listener pass step 4 and `leave`.
    admission_lock: tokio::sync::Mutex<()>,
    slots: Mutex<HashMap<u64, Slot>>,
    hlc: Mutex<i64>,
    board_lock: tokio::sync::Mutex<()>,
    inflight_dials: Mutex<HashMap<String, tokio::sync::watch::Sender<()>>>,
    /// Live authenticated peer links, closed when their admission is removed.
    links: Mutex<HashMap<String, Vec<Arc<bulk::Link>>>>,
    /// Open authenticated `peer.sock` session counts per home client (presence).
    pub(crate) presence: Mutex<HashMap<String, usize>>,
    /// Signals the event-driven origin dispatcher (board update, link up/down).
    pub(crate) dispatch_notify: Notify,
    /// Signals local `follow` streams when `peer.redb` commits new history/state.
    pub(crate) commit_notify: Notify,
    /// Pass-through relay pipes.
    pub(crate) relay: relay::Relay,
    /// Origin submissions currently dispatching, to avoid duplicate sends.
    pub(crate) inflight: Mutex<HashMap<u64, bool>>,
    /// Current upstream next hop per subscribed pattern (`peer_subscribe` binding).
    pub(crate) upstream: Mutex<HashMap<String, String>>,
    /// Inbound ACP streams accepted on authenticated peer links.
    acp_tx: tokio::sync::mpsc::UnboundedSender<acp::AcpStream>,
    acp_rx: Mutex<Option<tokio::sync::mpsc::UnboundedReceiver<acp::AcpStream>>>,
    _lock: std::fs::File,
}

/// Load `peer.key`, or provision it on first start by signing a daemon inception
/// with `owner.key` (created when absent).
fn load_or_provision(data_dir: &Path) -> io::Result<(SecretIdentity, Option<KeyChain>)> {
    let peer_key = data_dir.join("peer.key");
    if peer_key.exists() {
        return Ok((SecretIdentity::load(&peer_key)?, None));
    }
    let owner_key = data_dir.join("owner.key");
    let owner = if owner_key.exists() {
        SecretIdentity::load(&owner_key)?
    } else {
        let owner = SecretIdentity::create_owner()?;
        owner.save_0600(&owner_key)?;
        owner
    };
    let daemon = SecretIdentity::create_daemon(&owner)?;
    daemon.save_0600(&peer_key)?;
    Ok((daemon, Some(owner.chain().clone())))
}

fn reject_from_frame(frame: &Value) -> Reject {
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

async fn send_reject<W: AsyncWrite + Unpin>(send: &mut W, rej: &Reject) {
    let _ = write_frame(send, &rej.frame(None)).await;
}

async fn finish_stream(mut send: quinn::SendStream) {
    let _ = send.finish();
    let _ = tokio::time::timeout(CLOSE_DEADLINE, send.stopped()).await;
}

impl Node {
    pub async fn start(cfg: Config) -> io::Result<Arc<Self>> {
        crate::sys::create_private_dir(&cfg.data_dir)?;
        let lock = crate::sys::lock_exclusive(&cfg.data_dir.join("peer.lock"))?;
        let (identity, provisioned_owner) = load_or_provision(&cfg.data_dir)?;
        let db = PeerDb::open(&cfg.data_dir.join("peer.redb"))?;
        let owner_id = identity
            .chain()
            .owner_id32()
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "peer.key is not a daemon"))?
            .to_string();
        let owner_chain = match provisioned_owner {
            Some(chain) => chain,
            None => db.pin(&owner_id)?.ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::NotFound,
                    "owner chain missing from peer.redb",
                )
            })?,
        };
        identity.chain().verify_daemon_owner(&owner_chain)?;
        db.init_identity(identity.chain(), &owner_chain)?;

        let tls_key = Arc::new(KeyPair::from_secret_bytes(
            *identity.active_keypair().as_secret_bytes(),
        ));
        let rpk = tls::LiveRpkResolver::new(&tls_key);
        let mut endpoint = quinn::Endpoint::server(tls::server_config_live(&rpk)?, cfg.bind)?;
        endpoint.set_default_client_config(tls::client_config_live(&rpk)?);
        let local_addr = endpoint.local_addr()?;
        let hlc = db.hlc_last()?;
        let id32 = identity.id32().to_string();
        let canon_data_dir = cfg.data_dir.canonicalize()?;
        let (acp_tx, acp_rx) = tokio::sync::mpsc::unbounded_channel();

        let node = Arc::new(Self {
            id32,
            data_dir: canon_data_dir.clone(),
            identity: Mutex::new(identity),
            rpk,
            owner_id,
            db,
            default_offer_ttl_ms: cfg.default_offer_ttl_ms,
            blobs: crate::blob_store::BlobStore::new(roger_wire::blob::BlobFiles(
                canon_data_dir.join("blobs"),
            )),
            endpoint,
            local_addr,
            discovery: cfg.discovery,
            admission_lock: tokio::sync::Mutex::new(()),
            slots: Mutex::new(HashMap::new()),
            hlc: Mutex::new(hlc),
            board_lock: tokio::sync::Mutex::new(()),
            inflight_dials: Mutex::default(),
            links: Mutex::new(HashMap::new()),
            presence: Mutex::new(HashMap::new()),
            dispatch_notify: Notify::new(),
            commit_notify: Notify::new(),
            relay: relay::Relay::new(),
            inflight: Mutex::new(HashMap::new()),
            upstream: Mutex::new(HashMap::new()),
            acp_tx,
            acp_rx: Mutex::new(Some(acp_rx)),
            _lock: lock,
        });
        roger_wire::wire::atomic_write_file(
            &cfg.data_dir.join("peer.addr"),
            format!("{} {}\n", node.local_addr, node.id32()).as_bytes(),
            true,
        )?;
        if cfg.discovery
            && let Err(e) = discovery::listen(&node)
        {
            eprintln!("wilco: discovery: {e}; use the rpp:// URI");
        }
        let _ = crate::offers::reap_expired(&node);
        tokio::spawn(node.clone().accept_loop());
        tokio::spawn(node.clone().dispatcher_loop());
        tokio::spawn(node.clone().reconnect_admitted());
        Ok(node)
    }

    /// Event-driven origin dispatch: rescan the spool on every signal, never poll.
    async fn dispatcher_loop(self: Arc<Self>) {
        loop {
            // Register before scanning so a signal raised during the scan is kept.
            let notified = self.dispatch_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            crate::spool::dispatch_pending(self.clone()).await;
            self.rebind_all().await;
            notified.await;
        }
    }

    /// All live peer links across every admitted peer.
    pub(crate) fn live_links(&self) -> Vec<Arc<bulk::Link>> {
        self.links
            .lock()
            .map(|l| l.values().flatten().cloned().collect())
            .unwrap_or_default()
    }

    /// Admitted peers with at least one live link.
    pub(crate) fn live_peer_ids(&self) -> HashSet<String> {
        self.links
            .lock()
            .map(|l| {
                l.iter()
                    .filter(|(_, v)| !v.is_empty())
                    .map(|(k, _)| k.clone())
                    .collect()
            })
            .unwrap_or_default()
    }

    /// One live link to `peer`, if any.
    pub(crate) fn link_to(&self, peer: &str) -> Option<Arc<bulk::Link>> {
        self.links
            .lock()
            .ok()
            .and_then(|l| l.get(peer).and_then(|v| v.first().cloned()))
    }

    pub fn id32(&self) -> &str {
        &self.id32
    }

    pub fn owner_id32(&self) -> &str {
        &self.owner_id
    }

    pub fn chain(&self) -> KeyChain {
        self.identity
            .lock()
            .expect("daemon identity lock")
            .chain()
            .clone()
    }

    pub fn identity(&self) -> SecretIdentity {
        self.identity.lock().expect("daemon identity lock").clone()
    }

    /// Dialable UDP endpoint for URIs and `.peer` boards: resolves a routable or
    /// loopback IP when bound to `0.0.0.0` / `::`.
    pub fn advertised_addr(&self) -> SocketAddr {
        if !self.local_addr.ip().is_unspecified() {
            return self.local_addr;
        }
        use std::net::{IpAddr, Ipv4Addr, UdpSocket};
        let route = |dst: Ipv4Addr| -> Option<Ipv4Addr> {
            let sock = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
            sock.connect((dst, 9)).ok()?;
            match sock.local_addr().ok()? {
                SocketAddr::V4(v4) => Some(*v4.ip()),
                SocketAddr::V6(_) => None,
            }
        };
        let ip = route(Ipv4Addr::new(100, 100, 100, 100))
            .filter(|ip| ip.octets()[0] == 100 && (ip.octets()[1] & 0xc0) == 64)
            .or_else(|| route(Ipv4Addr::new(192, 0, 2, 1)).filter(Ipv4Addr::is_private))
            .unwrap_or(Ipv4Addr::LOCALHOST);
        SocketAddr::new(IpAddr::V4(ip), self.local_addr.port())
    }

    /// Rotate `peer.key` (`0600` file-before-redb, `implementation.md` §1) and
    /// update the live QUIC TLS Raw Public Key resolver.
    pub fn rotate_peer(&self) -> Result<KeyChain, Reject> {
        let owner_chain = self.owner_chain()?;
        let hlc = self.tick_hlc()?;
        let mut guard = self
            .identity
            .lock()
            .map_err(|_| unavailable("identity lock"))?;
        guard.rotate(hlc)?;
        guard.save_0600(&self.data_dir.join("peer.key"))?;
        let new_chain = guard.chain().clone();
        self.db.init_identity(&new_chain, &owner_chain)?;
        let next_tls = Arc::new(KeyPair::from_secret_bytes(
            *guard.active_keypair().as_secret_bytes(),
        ));
        self.rpk.update(&next_tls);
        Ok(new_chain)
    }

    pub fn db(&self) -> &PeerDb {
        &self.db
    }

    pub fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    pub fn tick_hlc(&self) -> io::Result<i64> {
        self.tick_hlc_with(None)
    }

    /// Advance the local HLC past `remote` when receiving (`protocol.md` §3).
    pub fn tick_hlc_with(&self, remote: Option<i64>) -> io::Result<i64> {
        let mut last = self.hlc.lock().map_err(|_| io::Error::other("hlc lock"))?;
        let next = next_hlc(*last, now_unix_ms()?, remote)?;
        *last = next;
        Ok(next)
    }

    pub fn owner_chain(&self) -> io::Result<KeyChain> {
        self.db
            .pin(&self.owner_id)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "owner chain not pinned"))
    }

    pub fn state(&self) -> io::Result<&'static str> {
        Ok(if self.db.admitted_count()? == 0 {
            "free"
        } else {
            "bound"
        })
    }

    /// `wilco` (peer role) or `roger` greeting carrying this daemon's chains.
    fn daemon_greeting(&self, ty: &str, pass_confirm: Option<&str>) -> Result<Value, Reject> {
        let mut pairs = vec![
            ("chain", self.chain().to_value()),
            ("id", Value::str(self.id32())),
            ("key_seq", Value::Int(self.chain().active_key_seq() as i64)),
            ("owner_chain", self.owner_chain()?.to_value()),
            ("proto", Value::str(RPP_PROTOCOL)),
            ("type", Value::str(ty)),
        ];
        if ty == "wilco" {
            pairs.push(("role", Value::str("peer")));
        }
        if let Some(confirm) = pass_confirm {
            pairs.push(("pass_confirm", Value::str(confirm)));
        }
        Ok(obj(pairs))
    }

    /// Verify a daemon greeting against the TLS-authenticated key: full `id`,
    /// active `key_seq`, daemon `chain` matching the key, and `owner_chain`
    /// verifying `inception.owner_sig`.
    fn verify_daemon_greeting(
        &self,
        frame: &Value,
        tls_pk: &[u8; 32],
    ) -> Result<(KeyChain, KeyChain), Reject> {
        if req_str(frame, "proto")? != RPP_PROTOCOL {
            return Err(unauthorized("expected proto rpp"));
        }
        let chain = KeyChain::from_value(req_field(frame, "chain")?)
            .map_err(|e| unauthorized(format!("chain: {e}")))?;
        if !chain.is_daemon() {
            return Err(unauthorized("expected a peer daemon chain"));
        }
        if req_str(frame, "id")? != chain.id32() {
            return Err(unauthorized("id does not match chain"));
        }
        if req_u64(frame, "key_seq")? != chain.active_key_seq() {
            return Err(unauthorized("key_seq is not the chain's active key"));
        }
        if &chain.active_public_key() != tls_pk {
            return Err(unauthorized("chain active key does not match the TLS key"));
        }
        if chain.id32() == self.id32() {
            return Err(unauthorized("refusing a link to self"));
        }
        let owner_chain = KeyChain::from_value(req_field(frame, "owner_chain")?)
            .map_err(|e| unauthorized(format!("owner_chain: {e}")))?;
        chain
            .verify_daemon_owner(&owner_chain)
            .map_err(|e| unauthorized(format!("owner_sig: {e}")))?;
        Ok((chain, owner_chain))
    }

    async fn accept_loop(self: Arc<Self>) {
        while let Some(incoming) = self.endpoint.accept().await {
            let node = self.clone();
            tokio::spawn(async move {
                if let Err(e) = node.serve_incoming(incoming).await {
                    eprintln!("wilco: inbound link: {e}");
                }
            });
        }
    }

    async fn serve_incoming(self: Arc<Self>, incoming: quinn::Incoming) -> io::Result<()> {
        let conn = incoming.await?;
        let remote = conn.remote_address();
        let tls_pk = tls::remote_public_key(&conn)?;
        let (mut send, recv) = conn.accept_bi().await?;
        send.set_priority(100).map_err(io::Error::other)?;
        let mut reader = FrameReader::new(recv);
        let greeted = tokio::time::timeout(
            HANDSHAKE_DEADLINE,
            self.greet_inbound(&conn, &tls_pk, remote, &mut send, &mut reader),
        )
        .await
        .unwrap_or_else(|_| Err(unavailable("greeting deadline elapsed")));
        let peer = match greeted {
            Ok(Some(peer)) => peer,
            Ok(None) => return Ok(()),
            Err(rej) => {
                send_reject(&mut send, &rej).await;
                finish_stream(send).await;
                conn.close(0u32.into(), b"rejected");
                return Ok(());
            }
        };
        bulk::serve(self.clone(), peer.clone(), conn.clone(), send, reader).await
    }

    /// Handle the first frame on Stream 0: `pass` (pairing) or peer-role `wilco`.
    /// Returns the authenticated peer ID, or `None` if the stream ended first.
    /// Registration rechecks admission after the greeting write, under the
    /// same lock that serializes removal and closure by `leave`.
    async fn greet_inbound(
        &self,
        conn: &quinn::Connection,
        tls_pk: &[u8; 32],
        remote: SocketAddr,
        send: &mut quinn::SendStream,
        reader: &mut FrameReader<quinn::RecvStream>,
    ) -> Result<Option<String>, Reject> {
        let Some(first) = reader.next().await? else {
            return Ok(None);
        };
        match frame_type(&first) {
            "pass" => {
                self.listen_pass(&first, conn, tls_pk, remote, send, reader)
                    .await
            }
            "wilco" => {
                if req_str(&first, "role")? != "peer" {
                    return Err(unauthorized("QUIC accepts only peer-role wilco"));
                }
                let (chain, owner_chain) = self.verify_daemon_greeting(&first, tls_pk)?;
                {
                    let _admission = self.admission_lock.lock().await;
                    if self.db.admission(chain.id32())?.is_none() {
                        return Err(unauthorized("peer is not admitted"));
                    }
                    self.db.update_pin(&chain)?;
                    self.db.update_pin(&owner_chain)?;
                }
                self.send_roger(chain.id32(), conn, send).await
            }
            other => Err(invalid_frame(format!(
                "expected pass or wilco, saw {other:?}"
            ))),
        }
    }

    /// Listener side of the pass exchange (`protocol.md` §1 steps 2 and 4).
    async fn listen_pass(
        &self,
        first: &Value,
        conn: &quinn::Connection,
        tls_pk: &[u8; 32],
        remote: SocketAddr,
        send: &mut quinn::SendStream,
        reader: &mut FrameReader<quinn::RecvStream>,
    ) -> Result<Option<String>, Reject> {
        let slot = req_u64(first, "slot")?;
        let msg_a = req_str(first, "msg_a")?;

        // Step 2: charge one attempt under the slot lock.
        let phrase = {
            let now = now_unix_ms()?;
            let mut slots = self.slots.lock().map_err(|_| unavailable("slot lock"))?;
            let Some(entry) = slots.get_mut(&slot) else {
                return Err(unauthorized("pass slot is not open"));
            };
            if now >= entry.expires_ms {
                slots.remove(&slot);
                return Err(unauthorized("pass slot expired"));
            }
            if entry.remaining == 0 {
                // Uncharged: leave the slot to attempts already in flight.
                return Err(unauthorized("pass slot has no attempts left"));
            }
            entry.remaining -= 1;
            entry.phrase.clone()
        };
        // Any charged connection that closes before step 4 while no attempts
        // remain deletes the slot; the guard checks `remaining` when dropped.
        let _guard = SlotGuard { node: self, slot };

        let own_pk = self.rpk.public_bytes();
        let step = pake_server_respond(slot, &phrase, tls_pk, &own_pk, msg_a)
            .map_err(|e| unauthorized(format!("pass: {e}")))?;
        let reply = obj(vec![
            ("confirm_s", Value::str(step.confirm_s.clone())),
            ("msg_b", Value::str(step.msg_b.clone())),
            ("type", Value::str("pass_reply")),
        ]);
        write_frame(send, &reply).await?;

        // Step 4: verify wilco and the confirmation, then commit the pin.
        let Some(greeting) = reader.next().await? else {
            return Ok(None);
        };
        if frame_type(&greeting) != "wilco" || req_str(&greeting, "role")? != "peer" {
            return Err(unauthorized("expected peer-role wilco after pass_reply"));
        }
        let (chain, owner_chain) = self.verify_daemon_greeting(&greeting, tls_pk)?;
        let confirm = req_str(&greeting, "pass_confirm")?;

        let _admission = self.admission_lock.lock().await;
        {
            let now = now_unix_ms()?;
            let mut slots = self.slots.lock().map_err(|_| unavailable("slot lock"))?;
            let open = slots.get(&slot).map(|s| (now < s.expires_ms, s.remaining));
            let matched = verify_pass_confirm(confirm, &step.confirm_c);
            match open {
                Some((true, _)) if matched => {
                    slots.remove(&slot);
                }
                Some((unexpired, remaining)) => {
                    if !unexpired || remaining == 0 {
                        slots.remove(&slot);
                    }
                    return Err(unauthorized("pass confirmation failed"));
                }
                None => return Err(unauthorized("pass slot is no longer open")),
            }
        }
        let hlc = self.tick_hlc()?;
        self.db
            .commit_admission(&chain, &owner_chain, &remote.to_string(), hlc)?;
        drop(_admission);
        self.learn_alias(chain.id32(), remote).await;
        self.send_roger(chain.id32(), conn, send).await
    }

    async fn send_roger(
        &self,
        peer: &str,
        _conn: &quinn::Connection,
        send: &mut quinn::SendStream,
    ) -> Result<Option<String>, Reject> {
        let sent = match self.daemon_greeting("roger", None) {
            Ok(roger) => write_frame(send, &roger).await,
            Err(rej) => Err(rej),
        };
        sent?;
        Ok(Some(peer.to_string()))
    }

    pub(crate) async fn register_link(self: &Arc<Self>, link: &Arc<bulk::Link>) -> io::Result<()> {
        let _guard = self.admission_lock.lock().await;
        if self.db.admission(&link.peer)?.is_none() {
            link.close();
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "peer left during greeting",
            ));
        }
        {
            let mut links = self
                .links
                .lock()
                .map_err(|_| io::Error::other("link table"))?;
            links
                .entry(link.peer.clone())
                .or_default()
                .push(link.clone());
        }
        let node = self.clone();
        let new_link = link.clone();
        tokio::spawn(async move {
            let _ = node.publish_board().await;
            if let Ok(boards) = node.reachable_boards() {
                for (owner, rec) in boards {
                    if owner == node.id32() || owner == new_link.peer {
                        continue;
                    }
                    if let (
                        Some(mail),
                        Some(article),
                        Some(owner_sig),
                        Some(key_seq),
                        Some(owner_chain),
                    ) = (
                        rec.get("envelope"),
                        rec.get("article"),
                        rec.get("owner_sig"),
                        rec.get("owner_signer_key_seq"),
                        rec.get("group_owner_chain"),
                    ) {
                        let deliver = obj(vec![
                            ("article", article.clone()),
                            ("chain", owner_chain.clone()),
                            ("group_owner_chain", owner_chain.clone()),
                            ("mail", mail.clone()),
                            ("owner_sig", owner_sig.clone()),
                            ("owner_signer_key_seq", key_seq.clone()),
                            ("type", Value::str("deliver")),
                        ]);
                        let _ = new_link.push(&deliver).await;
                    }
                }
            }
            node.dispatch_notify.notify_waiters();
        });
        Ok(())
    }

    pub(crate) fn unregister_link(self: &Arc<Self>, link: &Arc<bulk::Link>) {
        if let Ok(mut links) = self.links.lock()
            && let Some(list) = links.get_mut(&link.peer)
        {
            list.retain(|c| c.conn.stable_id() != link.conn.stable_id());
            if list.is_empty() {
                links.remove(&link.peer);
                self.upstream
                    .lock()
                    .unwrap()
                    .retain(|_, peer| peer != &link.peer);
            }
        }
        let node = self.clone();
        tokio::spawn(async move {
            let _ = node.publish_board().await;
            node.dispatch_notify.notify_waiters();
        });
    }

    /// Dial an admitted peer's endpoint and keep a persistent authenticated link
    /// (no pass: admission is already pinned). Used on startup and reconnect.
    pub(crate) async fn dial_peer(
        self: &Arc<Self>,
        endpoint: &str,
        peer_id: &str,
    ) -> Result<(), Reject> {
        if self.link_to(peer_id).is_some() {
            return Ok(());
        }
        let addr = tokio::net::lookup_host(endpoint)
            .await
            .ok()
            .and_then(|mut a| a.next())
            .ok_or_else(|| unavailable(format!("cannot resolve {endpoint}")))?;
        let conn = self
            .endpoint
            .connect(addr, tls::TLS_SERVER_NAME)
            .map_err(|e| unavailable(format!("dial {endpoint}: {e}")))?
            .await
            .map_err(|e| unavailable(format!("dial {endpoint}: {e}")))?;
        let pk_s = tls::remote_public_key(&conn)?;
        let (mut send, recv) = conn
            .open_bi()
            .await
            .map_err(|e| unavailable(format!("open Stream 0: {e}")))?;
        send.set_priority(100).map_err(io::Error::other)?;
        let mut reader = FrameReader::new(recv);
        write_frame(&mut send, &self.daemon_greeting("wilco", None)?).await?;
        let roger = reader
            .next()
            .await?
            .ok_or_else(|| unavailable("peer closed before roger"))?;
        if frame_type(&roger) != "roger" {
            return Err(reject_from_frame(&roger));
        }
        let (chain, owner_chain) = self.verify_daemon_greeting(&roger, &pk_s)?;
        if chain.id32() != peer_id {
            return Err(unauthorized("dialed peer identity mismatch"));
        }
        self.db.update_pin(&chain)?;
        self.db.update_pin(&owner_chain)?;
        self.db
            .update_admission(peer_id, Some(&addr.to_string()), None, false)?;
        let link = Arc::new(bulk::Link::new(conn, send, peer_id.to_string()));
        self.register_link(&link).await?;
        let node = self.clone();
        let run_link = link.clone();
        let reg_link = link.clone();
        tokio::spawn(async move {
            let _ = run_link.run(node.clone(), reader).await;
            node.unregister_link(&reg_link);
        });
        self.learn_alias(peer_id, addr).await;
        Ok(())
    }

    async fn learn_alias(&self, peer: &str, addr: SocketAddr) {
        if let Some(alias) = discovery::host_name(addr).await {
            let _ = self.db.update_admission(peer, None, Some(&alias), false);
        }
    }

    pub(crate) async fn ensure_peer_connected(self: &Arc<Self>, peer: &str) {
        if self.link_to(peer).is_some() || !matches!(self.db.admission(peer), Ok(Some(_))) {
            return;
        }
        // Closing the sender releases all current waiters, including on failure.
        // The next independent demand may immediately try again.
        let mut done = {
            let mut flights = self.inflight_dials.lock().unwrap();
            if let Some(active) = flights.get(peer) {
                active.subscribe()
            } else {
                let (tx, rx) = tokio::sync::watch::channel(());
                flights.insert(peer.to_owned(), tx);
                let node = self.clone();
                let id = peer.to_owned();
                tokio::spawn(async move {
                    node.dial_candidates(&id).await;
                    node.inflight_dials.lock().unwrap().remove(&id);
                });
                rx
            }
        };
        let _ = done.changed().await;
    }

    async fn dial_candidates(self: &Arc<Self>, peer: &str) {
        let Ok(Some(record)) = self.db.admission(peer) else {
            return;
        };
        let mut endpoints = Vec::new();
        if let Ok(Some(board)) = self.db.board(peer)
            && let Some(addrs) = board
                .get("board")
                .and_then(|b| b.get("endpoints"))
                .and_then(Value::as_arr)
        {
            for addr in addrs
                .iter()
                .filter_map(Value::as_str)
                .filter_map(|a| a.parse::<SocketAddr>().ok())
                .take(8)
            {
                if !addr.ip().is_unspecified() && !endpoints.contains(&addr.to_string()) {
                    endpoints.push(addr.to_string());
                }
            }
        }
        if let Some(addr) = record.get("endpoint").and_then(Value::as_str)
            && !endpoints.iter().any(|s| s == addr)
        {
            endpoints.push(addr.to_owned());
        }
        for addr in endpoints {
            if matches!(
                tokio::time::timeout(Duration::from_secs(3), self.dial_peer(&addr, peer)).await,
                Ok(Ok(()))
            ) {
                return;
            }
        }
    }

    pub(crate) async fn reconnect_admitted(self: Arc<Self>) {
        let mut tasks = tokio::task::JoinSet::new();
        for peer in self.db.admitted_peers().unwrap_or_default() {
            let node = self.clone();
            tasks.spawn(async move {
                node.ensure_peer_connected(&peer).await;
            });
        }
        while tasks.join_next().await.is_some() {}
    }

    /// Owner `open`: allocate a monotonic slot and an in-memory pass.
    pub fn open_pass(&self, ttl_ms: Option<i64>) -> Result<OpenedPass, Reject> {
        let ttl_ms = ttl_ms.unwrap_or(DEFAULT_PASS_TTL_MS);
        if ttl_ms <= 0 {
            return Err(invalid_frame("ttl_ms must be positive"));
        }
        let expires_ms = now_unix_ms()?
            .checked_add(ttl_ms)
            .ok_or_else(|| invalid_frame("ttl_ms overflows"))?;
        let slot = self.db.allocate_slot()?;
        let phrase = generate_pass_phrase()?;
        self.slots
            .lock()
            .map_err(|_| unavailable("slot lock"))?
            .insert(
                slot,
                Slot {
                    phrase: phrase.clone(),
                    expires_ms,
                    remaining: MAX_PASS_ATTEMPTS,
                },
            );
        let uri =
            roger_crypto::pake::format_pass_uri(&self.advertised_addr().to_string(), slot, &phrase);
        Ok(OpenedPass {
            slot,
            phrase,
            uri,
            expires_ms,
        })
    }

    /// Redeem a pass for a signed `rpp-join/1` record from `signer` (the
    /// authenticated session principal). Returns `(peer, endpoint)` once both
    /// pins are committed.
    pub async fn join(
        self: &Arc<Self>,
        signer: &KeyChain,
        record: &Value,
        sig_b64: &str,
    ) -> Result<(String, String), Reject> {
        let from = req_str(record, "from")?;
        let hlc = record
            .get("hlc")
            .and_then(Value::as_i64)
            .ok_or_else(|| invalid_frame("join.hlc"))?;
        let key_seq = req_u64(record, "key_seq")?;
        let peer = req_str(record, "peer")?;
        let target = req_str(record, "target")?;
        if record.as_obj().map_or(0, <[_]>::len) != 5 {
            return Err(invalid_frame(
                "join record has exactly from,hlc,key_seq,peer,target",
            ));
        }
        if from != signer.id32() {
            return Err(unauthorized("join.from is not the authenticated caller"));
        }
        if peer != self.id32() {
            return Err(unauthorized("join.peer names a different daemon"));
        }
        let input = join_signing_input(from, peer, target, key_seq, hlc)?;
        let sig =
            b64_decode_fixed::<64>(sig_b64).map_err(|e| invalid_frame(format!("sig: {e}")))?;
        signer
            .verify_sig_at(key_seq, &input, &sig)
            .map_err(|e| unauthorized(format!("join signature: {e}")))?;
        let by_owner = from == self.owner_id;
        let by_client = signer.home_peer() == Some(self.id32()) && self.db.is_enrolled(from)?;
        if !by_owner && !by_client {
            return Err(unauthorized(
                "join requires the owner or an enrolled home client",
            ));
        }
        let pass = parse_pass_target(target).map_err(|e| invalid_frame(format!("target: {e}")))?;

        // Store before act: authorize, then commit the signed record before dialing.
        {
            let _admission = self.admission_lock.lock().await;
            if !by_owner && self.db.admitted_count()? > 0 {
                return Err(unauthorized(
                    "a bound peer accepts join only from its owner",
                ));
            }
            if pass.endpoint.is_none() && !self.discovery {
                return Err(unavailable("discovery disabled; use the rpp:// URI"));
            }
            let signed = obj(vec![
                ("record", record.clone()),
                ("sig", Value::str(sig_b64)),
            ]);
            self.db.commit_join_record(&sha256_hex(&input), &signed)?;
        }
        let endpoint = match &pass.endpoint {
            Some(addr) => addr.clone(),
            None => discovery::resolve(self, pass.slot).await?.to_string(),
        };

        let (conn, mut send, reader, chain, owner_chain) =
            tokio::time::timeout(HANDSHAKE_DEADLINE, self.dial_pass(&endpoint, &pass))
                .await
                .unwrap_or_else(|_| Err(unavailable("pairing deadline elapsed")))?;

        let committed = {
            let _admission = self.admission_lock.lock().await;
            let others = self
                .db
                .admitted_peers()?
                .into_iter()
                .filter(|p| p != chain.id32())
                .count();
            if !by_owner && others > 0 {
                Err(unauthorized("this peer became bound during a client join"))
            } else {
                let hlc = self.tick_hlc()?;
                self.db
                    .commit_admission(&chain, &owner_chain, &endpoint, hlc)
                    .map_err(Reject::from)
            }
        };
        if let Err(rej) = committed {
            let _ = send.finish();
            conn.close(0u32.into(), b"rejected");
            return Err(rej);
        }
        let peer_id = chain.id32().to_string();
        let remote = conn.remote_address();
        let link = Arc::new(bulk::Link::new(conn, send, peer_id.clone()));
        self.register_link(&link).await?;
        let node = self.clone();
        let run_link = link.clone();
        tokio::spawn(async move {
            let _ = run_link.run(node.clone(), reader).await;
            node.unregister_link(&link);
        });
        self.learn_alias(&peer_id, remote).await;
        self.wait_roster(&peer_id, None).await?;
        Ok((peer_id, endpoint))
    }

    /// Joiner side of the pass exchange (`protocol.md` §1 steps 1 and 3).
    async fn dial_pass(
        &self,
        endpoint: &str,
        pass: &ParsedPass,
    ) -> Result<
        (
            quinn::Connection,
            quinn::SendStream,
            FrameReader<quinn::RecvStream>,
            KeyChain,
            KeyChain,
        ),
        Reject,
    > {
        let addr = tokio::net::lookup_host(endpoint)
            .await
            .ok()
            .and_then(|mut addrs| addrs.next())
            .ok_or_else(|| unavailable(format!("cannot resolve {endpoint}")))?;
        let conn = self
            .endpoint
            .connect(addr, tls::TLS_SERVER_NAME)
            .map_err(|e| unavailable(format!("dial {endpoint}: {e}")))?
            .await
            .map_err(|e| unavailable(format!("dial {endpoint}: {e}")))?;
        let pk_s = tls::remote_public_key(&conn)?;
        let (mut send, recv) = conn
            .open_bi()
            .await
            .map_err(|e| unavailable(format!("open Stream 0: {e}")))?;
        send.set_priority(100).map_err(io::Error::other)?;
        let mut reader = FrameReader::new(recv);

        let (pake, msg_a) =
            PakeClient::start(pass.slot, &pass.phrase, self.rpk.public_bytes(), pk_s)?;
        let pass_frame = obj(vec![
            ("msg_a", Value::str(msg_a)),
            ("slot", Value::Int(pass.slot as i64)),
            ("type", Value::str("pass")),
        ]);
        write_frame(&mut send, &pass_frame).await?;
        let reply = reader
            .next()
            .await?
            .ok_or_else(|| unavailable("listener closed before pass_reply"))?;
        match frame_type(&reply) {
            "pass_reply" => {}
            "error" => return Err(reject_from_frame(&reply)),
            other => return Err(invalid_frame(format!("expected pass_reply, saw {other:?}"))),
        }
        let confirm_c = pake
            .finish(req_str(&reply, "msg_b")?, req_str(&reply, "confirm_s")?)
            .map_err(|e| unauthorized(format!("pass: {e}")))?;
        write_frame(&mut send, &self.daemon_greeting("wilco", Some(&confirm_c))?).await?;
        let greeting = reader
            .next()
            .await?
            .ok_or_else(|| unavailable("listener closed before roger"))?;
        match frame_type(&greeting) {
            "roger" => {}
            "error" => return Err(reject_from_frame(&greeting)),
            other => return Err(invalid_frame(format!("expected roger, saw {other:?}"))),
        }
        let (chain, owner_chain) = self.verify_daemon_greeting(&greeting, &pk_s)?;
        Ok((conn, send, reader, chain, owner_chain))
    }

    /// Owner-signed `rpp-leave/1`: remove one or all admissions, advance
    /// `last_leave_hlc`, and close affected links before returning.
    pub async fn leave(&self, record: &Value, sig_b64: &str) -> Result<Vec<String>, Reject> {
        let hlc = record
            .get("hlc")
            .and_then(Value::as_i64)
            .ok_or_else(|| invalid_frame("leave.hlc"))?;
        let owner_key_seq = req_u64(record, "owner_key_seq")?;
        let peer = req_str(record, "peer")?;
        let target = match record.get("target_peer") {
            None => None,
            Some(v) => Some(
                v.as_str()
                    .ok_or_else(|| invalid_frame("leave.target_peer"))?,
            ),
        };
        let expected_len = 3 + usize::from(target.is_some());
        if record.as_obj().map_or(0, <[_]>::len) != expected_len {
            return Err(invalid_frame(
                "leave record has exactly hlc,owner_key_seq,peer,[target_peer]",
            ));
        }
        if peer != self.id32() {
            return Err(unauthorized("leave.peer names a different daemon"));
        }
        let input = leave_signing_input(peer, target, owner_key_seq, hlc)?;
        let sig =
            b64_decode_fixed::<64>(sig_b64).map_err(|e| invalid_frame(format!("sig: {e}")))?;
        self.owner_chain()?
            .verify_sig_at(owner_key_seq, &input, &sig)
            .map_err(|e| unauthorized(format!("leave signature: {e}")))?;

        let _admission = self.admission_lock.lock().await;
        let removed = self.db.apply_leave(hlc, target)?;
        let closing: Vec<Arc<bulk::Link>> = {
            let mut links = self.links.lock().map_err(|_| unavailable("link table"))?;
            removed
                .iter()
                .filter_map(|p| links.remove(p))
                .flatten()
                .collect()
        };
        for link in closing {
            link.close();
        }
        drop(_admission);
        let _ = self.publish_board().await;
        self.dispatch_notify.notify_waiters();
        Ok(removed)
    }
}

struct SlotGuard<'a> {
    node: &'a Node,
    slot: u64,
}

impl Drop for SlotGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut slots) = self.node.slots.lock()
            && slots.get(&self.slot).is_some_and(|s| s.remaining == 0)
        {
            slots.remove(&self.slot);
        }
    }
}
