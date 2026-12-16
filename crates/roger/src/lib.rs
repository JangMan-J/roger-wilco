//! Embeddable Roger participant client and local `OwnerAuthority` over the home
//! peer's `0600` `peer.sock` (`protocol.md` §§1–6, `implementation.md` §§4–5).
//!
//! Every mutation commits locally before acting: an outbound Mail/op/join is
//! signed and stored in `clients/<id32>.redb` before its first submission and
//! cleared only with a verified proof; a delivery is verified and stored before
//! its `ack`.

mod client_db;
mod ipc_client;

use client_db::{ClientDb, CommitSend, PendingOp, PendingSend};
use ipc_client::{Greeted, Ipc, RawStream, frame_to_result, obj};
pub use roger_crypto::ed25519_strict::{b64_decode, b64_encode, fill_os_random};
use roger_crypto::keychain::{KeyChain, SecretIdentity};
pub use roger_crypto::pake::{ParsedPass, format_pass_code, format_pass_uri, parse_pass_target};
pub use roger_crypto::sig::MailClaimRef;
use roger_crypto::sig::{
    article_signing_input, gap_signing_input, join_signing_input, leave_signing_input,
    mail_signing_input, op_signing_input, sign_mail, verify_authority_sig, verify_mail,
    verify_op_result,
};
use roger_wire::blob::BlobFiles;
pub use roger_wire::blob::Descriptor;
pub use roger_wire::canon::{
    Value, canon_bytes, canon_string, headers_to_value, parse_headers_value, parse_json_value,
};
use roger_wire::hlc::next_hlc;
pub use roger_wire::sha256::{hex_decode_fixed, hex_encode, sha256, sha256_hex};
pub use roger_wire::wire::{
    MAX_INLINE_BODY_BYTES, check_id32, check_token_id, group_matches_pattern, is_id32,
    is_peer_board_group, is_valid_local_group_name, is_valid_token_id, now_unix_ms,
    peer_board_group, validate_group_name, validate_group_pattern,
};
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;
use tokio::sync::broadcast;

pub const MAX_BLOB_SLICE_BYTES: usize = 65_536;

#[derive(Debug)]
pub enum Error {
    Io(io::Error),
    /// An unsigned `{type:"error",code,reason}` from the home peer, or a local
    /// refusal using the same codes.
    Rejected {
        code: String,
        reason: String,
    },
}

impl Error {
    pub fn code(&self) -> Option<&str> {
        match self {
            Error::Rejected { code, .. } => Some(code),
            Error::Io(_) => None,
        }
    }

    pub fn local(code: &str, reason: impl Into<String>) -> Self {
        Error::Rejected {
            code: code.to_string(),
            reason: reason.into(),
        }
    }
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Io(e) => write!(f, "{e}"),
            Error::Rejected { code, reason } => write!(f, "{code}: {reason}"),
        }
    }
}

impl std::error::Error for Error {}

impl From<io::Error> for Error {
    fn from(e: io::Error) -> Self {
        if e.kind() == io::ErrorKind::AlreadyExists {
            return Error::local("conflict", e.to_string());
        }
        Error::Io(e)
    }
}

pub type Result<T> = std::result::Result<T, Error>;

pub enum Destination<'a> {
    Direct(&'a str),
    Group(&'a str),
}

pub enum Payload<'a> {
    Body(&'a str),
    File(&'a Path),
    Blob(&'a str),
}

/// Summary of a locally enrolled client identity in `<data-dir>/clients/`.
#[derive(Debug, Clone)]
pub struct IdentitySummary {
    pub id: String,
    pub key_seq: u64,
    pub home_peer: Option<String>,
    pub nick: Option<String>,
}

/// Resolve `<data-dir>` (`--data-dir`, `$ROGER_DATA_DIR`, `$XDG_DATA_HOME/roger`,
/// `$HOME/.local/share/roger`, `%LOCALAPPDATA%\roger`).
pub fn resolve_data_dir(explicit: Option<PathBuf>) -> io::Result<PathBuf> {
    if let Some(dir) = explicit {
        return Ok(dir);
    }
    let env_var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    if let Some(dir) = env_var("ROGER_DATA_DIR") {
        return Ok(PathBuf::from(dir));
    }
    #[cfg(windows)]
    if let Some(dir) = env_var("LOCALAPPDATA") {
        return Ok(PathBuf::from(dir).join("roger"));
    }
    if let Some(dir) = env_var("XDG_DATA_HOME") {
        return Ok(PathBuf::from(dir).join("roger"));
    }
    if let Some(home) = env_var("HOME") {
        return Ok(PathBuf::from(home).join(".local/share/roger"));
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        "no data directory: pass --data-dir or set ROGER_DATA_DIR, XDG_DATA_HOME or HOME",
    ))
}

/// Resolve `peer.sock` (`--socket`, `$ROGER_SOCKET`, `$XDG_RUNTIME_DIR/roger/peer.sock`,
/// `<data-dir>/peer.sock`).
pub fn resolve_socket_path(explicit: Option<PathBuf>, data_dir: &Path) -> PathBuf {
    if let Some(path) = explicit {
        return path;
    }
    let env_var = |k: &str| std::env::var(k).ok().filter(|v| !v.is_empty());
    if let Some(path) = env_var("ROGER_SOCKET") {
        return PathBuf::from(path);
    }
    #[cfg(windows)]
    return roger_crypto::windows::pipe_path(data_dir);
    #[cfg(unix)]
    env_var("XDG_RUNTIME_DIR").map_or_else(
        || data_dir.join("peer.sock"),
        |dir| PathBuf::from(dir).join("roger/peer.sock"),
    )
}

pub fn has_owner_key(data_dir: &Path) -> bool {
    data_dir.join("owner.key").is_file()
}

/// List local client identities under `<data-dir>/clients/`, enriching `nick`
/// from the running daemon when `socket` is reachable.
pub async fn list_identities(
    data_dir: &Path,
    socket: Option<&Path>,
) -> Result<Vec<IdentitySummary>> {
    let clients_dir = data_dir.join("clients");
    let mut out = Vec::new();
    if clients_dir.is_dir() {
        for entry in std::fs::read_dir(&clients_dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) != Some("key") {
                continue;
            }
            let ident = SecretIdentity::load(&path)?;
            out.push(IdentitySummary {
                id: ident.id32().to_string(),
                key_seq: ident.active_key_seq(),
                home_peer: ident.chain().home_peer().map(str::to_string),
                nick: None,
            });
        }
    }
    out.sort_by(|a, b| a.id.cmp(&b.id));

    if let Some(sock) = socket
        && let Ok(status) = daemon_status(data_dir, sock).await
        && let Some(clients) = status.get("clients").and_then(Value::as_arr)
    {
        let mut nicks: HashMap<&str, &str> = HashMap::new();
        for c in clients {
            if let (Some(id), Some(nick)) = (
                c.get("id").and_then(Value::as_str),
                c.get("nick").and_then(Value::as_str),
            ) {
                nicks.insert(id, nick);
            }
        }
        for item in &mut out {
            if let Some(&nick) = nicks.get(item.id.as_str()) {
                item.nick = Some(nick.to_string());
            }
        }
    }
    Ok(out)
}

/// Query home-daemon `status` using `owner.key` if mounted, else any local client
/// identity, falling back to the verified `roger` greeting if no local key exists yet.
pub async fn daemon_status(data_dir: &Path, socket: &Path) -> Result<Value> {
    if has_owner_key(data_dir) {
        let owner = OwnerAuthority::open(data_dir, socket).await?;
        return owner.status().await;
    }
    if let Some(first_id) = first_client_id(data_dir)? {
        let client = Client::open(data_dir, socket, &first_id).await?;
        return client.status().await;
    }
    let greeted = Greeted::connect(socket).await?;
    Ok(obj(vec![
        ("admitted", Value::Arr(Vec::new())),
        ("clients", Value::Arr(Vec::new())),
        ("id", Value::str(greeted.home.id32())),
        ("key_seq", Value::Int(greeted.home.active_key_seq() as i64)),
        ("owner", Value::str(greeted.home_owner.id32())),
        ("state", Value::str("unknown")),
        ("type", Value::str("status")),
    ]))
}

/// Query home-daemon `peers` using `owner.key` if mounted, else any local client identity.
pub async fn daemon_peers(data_dir: &Path, socket: &Path) -> Result<Value> {
    if has_owner_key(data_dir) {
        let owner = OwnerAuthority::open(data_dir, socket).await?;
        return owner.peers().await;
    }
    if let Some(first_id) = first_client_id(data_dir)? {
        let client = Client::open(data_dir, socket, &first_id).await?;
        return client.peers().await;
    }
    Err(Error::local(
        "unauthorized",
        "create a client identity or mount owner.key to query peers",
    ))
}

fn first_client_id(data_dir: &Path) -> io::Result<Option<String>> {
    let dir = data_dir.join("clients");
    if !dir.is_dir() {
        return Ok(None);
    }
    let mut ids = Vec::new();
    for entry in std::fs::read_dir(&dir)? {
        let path = entry?.path();
        if path.extension().and_then(|s| s.to_str()) == Some("key")
            && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
            && is_id32(stem)
        {
            ids.push(stem.to_string());
        }
    }
    ids.sort();
    Ok(ids.into_iter().next())
}

/// Replace any inline `blob.chunks` array in a Mail record with a compact
/// `{root_sha256, total_bytes, chunk_count}` descriptor (`protocol.md` §6.3).
pub fn compact_mail_record(record: &Value) -> Value {
    let Some(pairs) = record.as_obj() else {
        return record.clone();
    };
    let mut out = Vec::with_capacity(pairs.len());
    for (k, v) in pairs {
        if k == "blob"
            && let Ok(desc) = Descriptor::parse(v)
        {
            out.push((
                "blob".to_string(),
                obj(vec![
                    ("chunk_count", Value::Int(desc.count as i64)),
                    ("root_sha256", Value::str(hex_encode(&desc.root))),
                    ("total_bytes", Value::Int(desc.total as i64)),
                ]),
            ));
        } else {
            out.push((k.clone(), v.clone()));
        }
    }
    Value::Obj(out)
}

/// Owner signing authority backed by `<data-dir>/owner.key` (`protocol.md` §1, §6).
pub struct OwnerAuthority {
    data_dir: PathBuf,
    socket: PathBuf,
    identity: SecretIdentity,
    home: KeyChain,
    ipc: Ipc,
    _lock: File,
}

impl OwnerAuthority {
    pub async fn open(data_dir: &Path, socket: &Path) -> Result<Self> {
        let key_path = data_dir.join("owner.key");
        if !key_path.is_file() {
            return Err(Error::local(
                "unauthorized",
                "owner.key is not present in data directory",
            ));
        }
        std::fs::create_dir_all(data_dir)?;
        let lock = lock_file(&data_dir.join("owner.lock"))?;
        let identity = SecretIdentity::load(&key_path)?;
        let greeted = Greeted::connect(socket).await?;
        if greeted.home.owner_id32() != Some(identity.id32()) {
            return Err(Error::local(
                "unauthorized",
                "owner.key is not the owner of the daemon serving peer.sock",
            ));
        }
        let home = greeted.home.clone();
        let ipc = greeted.authenticate(&identity, None).await?;
        let _ = ipc
            .request(obj(vec![("type", Value::str("status"))]))
            .await?;
        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            socket: socket.to_path_buf(),
            identity,
            home,
            ipc,
            _lock: lock,
        })
    }

    pub fn id(&self) -> &str {
        self.identity.id32()
    }

    pub fn peer_id(&self) -> &str {
        self.home.id32()
    }

    pub fn key_seq(&self) -> u64 {
        self.identity.active_key_seq()
    }

    pub async fn status(&self) -> Result<Value> {
        Ok(self
            .ipc
            .request(obj(vec![("type", Value::str("status"))]))
            .await?
            .without_keys(&["req"])?)
    }

    pub async fn peers(&self) -> Result<Value> {
        Ok(self
            .ipc
            .request(obj(vec![("type", Value::str("peers"))]))
            .await?
            .without_keys(&["req"])?)
    }

    pub async fn open_pass(&self, ttl_ms: Option<i64>) -> Result<Value> {
        let mut pairs = vec![("type", Value::str("open"))];
        if let Some(ttl) = ttl_ms {
            pairs.push(("ttl_ms", Value::Int(ttl)));
        }
        Ok(self.ipc.request(obj(pairs)).await?.without_keys(&["req"])?)
    }

    pub async fn join(&self, pass_or_uri: &str) -> Result<Value> {
        let hlc = next_hlc(0, now_unix_ms()?, None).map_err(io::Error::from)?;
        let key_seq = self.identity.active_key_seq();
        let input = join_signing_input(self.id(), self.peer_id(), pass_or_uri, key_seq, hlc)?;
        let sig = b64_encode(&self.identity.sign(&input));
        let record = obj(vec![
            ("from", Value::str(self.id())),
            ("hlc", Value::Int(hlc)),
            ("key_seq", Value::Int(key_seq as i64)),
            ("peer", Value::str(self.peer_id())),
            ("target", Value::str(pass_or_uri)),
        ]);
        let reply = self
            .ipc
            .request(obj(vec![
                ("join", record),
                ("sig", Value::str(sig)),
                ("type", Value::str("join")),
            ]))
            .await?;
        Ok(reply.without_keys(&["req"])?)
    }

    pub async fn leave(&self, target_peer: Option<&str>) -> Result<Value> {
        let hlc = next_hlc(0, now_unix_ms()?, None).map_err(io::Error::from)?;
        let key_seq = self.identity.active_key_seq();
        let input = leave_signing_input(self.peer_id(), target_peer, key_seq, hlc)?;
        let sig = b64_encode(&self.identity.sign(&input));
        let mut pairs = vec![
            ("hlc", Value::Int(hlc)),
            ("owner_key_seq", Value::Int(key_seq as i64)),
            ("peer", Value::str(self.peer_id())),
        ];
        if let Some(target) = target_peer {
            pairs.push(("target_peer", Value::str(target)));
        }
        let reply = self
            .ipc
            .request(obj(vec![
                ("leave", obj(pairs)),
                ("sig", Value::str(sig)),
                ("type", Value::str("leave")),
            ]))
            .await?;
        Ok(reply.without_keys(&["req"])?)
    }

    pub async fn retain_group(
        &self,
        group: &str,
        keep_last: Option<u64>,
        ttl_ms: Option<i64>,
        max_bytes: Option<u64>,
    ) -> Result<Value> {
        let reply = self
            .ipc
            .request(obj(vec![
                ("group", Value::str(group)),
                (
                    "keep_last",
                    keep_last.map_or(Value::Null, |n| Value::Int(n as i64)),
                ),
                (
                    "max_bytes",
                    max_bytes.map_or(Value::Null, |n| Value::Int(n as i64)),
                ),
                ("ttl_ms", ttl_ms.map_or(Value::Null, Value::Int)),
                ("type", Value::str("retain")),
            ]))
            .await?;
        Ok(reply.without_keys(&["req"])?)
    }

    pub async fn retire_group(&self, group: &str) -> Result<Value> {
        let reply = self
            .ipc
            .request(obj(vec![
                ("group", Value::str(group)),
                ("type", Value::str("retire")),
            ]))
            .await?;
        Ok(reply.without_keys(&["req"])?)
    }

    /// Rotate `<data-dir>/owner.key` (`0600`) and push the extended chain to the
    /// home daemon over a fresh authenticated `peer.sock` greeting.
    pub async fn rotate_owner(&mut self) -> Result<u64> {
        let hlc = next_hlc(0, now_unix_ms()?, None).map_err(io::Error::from)?;
        let seq = self.identity.rotate(hlc)?;
        self.identity.save_0600(&self.data_dir.join("owner.key"))?;
        let greeted = Greeted::connect(&self.socket).await?;
        self.home = greeted.home.clone();
        self.ipc = greeted.authenticate(&self.identity, None).await?;
        let _ = self
            .ipc
            .request(obj(vec![("type", Value::str("status"))]))
            .await?;
        Ok(seq)
    }

    /// Instruct the home daemon to rotate `peer.key` and its live QUIC TLS key.
    pub async fn rotate_peer(&self) -> Result<Value> {
        let reply = self
            .ipc
            .request(obj(vec![("type", Value::str("rotate_peer"))]))
            .await?;
        Ok(reply.without_keys(&["req"])?)
    }
}

/// Options for opening an offer (`offers-and-retention.md` §§1–2).
#[derive(Default)]
pub struct OfferOptions<'a> {
    pub id: Option<&'a str>,
    pub ttl_ms: Option<i64>,
    pub payload: Option<Payload<'a>>,
    pub group: Option<&'a str>,
    /// Whether to post an ordinary signed listing article to `group` after opening.
    /// Defaults to `true` when `group` is `Some`; ignored when `None`.
    pub publish: Option<bool>,
    /// Optional explicit Mail ID for the listing article (reused on retry without
    /// issuing another grant). Defaults to `"offer-<opening_sha256[..24]>"`.
    pub publish_mail: Option<&'a str>,
}

/// Result of publishing an offer listing article to its destination group.
#[derive(Debug, Clone)]
pub struct OfferPublication {
    pub group: String,
    pub mail: String,
    /// `Ok(accepted_or_queued_proof)` when posting succeeded or queued, or
    /// `Err((code, reason))` if posting failed after opening.
    pub result: std::result::Result<Value, (String, String)>,
}

impl OfferPublication {
    pub fn to_value(&self) -> Value {
        match &self.result {
            Ok(proof) => obj(vec![
                ("group", Value::str(&self.group)),
                ("mail", Value::str(&self.mail)),
                ("proof", proof.clone()),
                (
                    "status",
                    Value::str(
                        proof
                            .get("type")
                            .and_then(Value::as_str)
                            .unwrap_or("accepted"),
                    ),
                ),
            ]),
            Err((code, reason)) => obj(vec![
                (
                    "error",
                    obj(vec![
                        ("code", Value::str(code)),
                        ("reason", Value::str(reason)),
                    ]),
                ),
                ("group", Value::str(&self.group)),
                ("mail", Value::str(&self.mail)),
                ("status", Value::str("error")),
            ]),
        }
    }
}

/// Separate report of offer opening and optional group publication.
#[derive(Debug, Clone)]
pub struct OfferOutcome {
    pub opening: Value,
    pub publication: Option<OfferPublication>,
}

impl OfferOutcome {
    pub fn to_value(&self) -> Value {
        obj(vec![
            ("opening", self.opening.clone()),
            (
                "publication",
                self.publication
                    .as_ref()
                    .map_or(Value::Null, OfferPublication::to_value),
            ),
        ])
    }
}

/// Offer listing advertised in an ordinary signed group article (`offers-and-retention.md` §2).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OfferListing {
    pub host: String,
    pub issuer: String,
    pub offer: String,
    pub opening_sha256: String,
}

impl OfferListing {
    pub fn to_canonical_body(&self) -> io::Result<String> {
        canon_string(&obj(vec![
            ("host", Value::str(&self.host)),
            ("issuer", Value::str(&self.issuer)),
            ("offer", Value::str(&self.offer)),
            ("opening_sha256", Value::str(&self.opening_sha256)),
        ]))
    }

    pub fn default_mail_id(&self) -> String {
        format!("offer-{}", &self.opening_sha256[..24])
    }
}

/// Parse an offer listing from an ordinary group article's inline JSON body.
pub fn parse_offer_listing(body: &str) -> Result<OfferListing> {
    let v = parse_json_value(body).map_err(|e| Error::local("invalid_frame", e.to_string()))?;
    let host = reply_str(&v, "host")?.to_string();
    let issuer = reply_str(&v, "issuer")?.to_string();
    let offer = reply_str(&v, "offer")?.to_string();
    let opening_sha256 = reply_str(&v, "opening_sha256")?.to_string();
    check_id32(&host, "listing.host")?;
    check_id32(&issuer, "listing.issuer")?;
    check_token_id(&offer, "listing.offer")?;
    let _ = hex_decode_fixed::<32>(&opening_sha256)?;
    Ok(OfferListing {
        host,
        issuer,
        offer,
        opening_sha256,
    })
}

/// Verify that a listing article's author, destination group and opening digest
/// match the signed opening proof inside a verified `op_status` result
/// (`offers-and-retention.md` §2). Returns the verified opening proof.
pub fn verify_offer_listing(
    article_from: &str,
    article_group: &str,
    listing: &OfferListing,
    op_result: &Value,
) -> Result<Value> {
    if article_from != listing.issuer {
        return Err(Error::local(
            "unauthorized",
            "listing author does not match offer issuer",
        ));
    }
    let open_proof = op_result
        .get("opening")
        .or_else(|| op_result.get("proof"))
        .ok_or_else(|| Error::local("invalid_frame", "op_result lacks opening proof"))?;
    let decision = open_proof
        .get("body")
        .ok_or_else(|| Error::local("invalid_frame", "opening lacks body"))?;
    let req_body = open_proof
        .get("request")
        .and_then(|r| r.get("body"))
        .ok_or_else(|| Error::local("invalid_frame", "opening lacks request.body"))?;
    if reply_str(decision, "status")? != "opened"
        || reply_str(decision, "host")? != listing.host
        || reply_str(decision, "actor")? != listing.issuer
        || reply_str(decision, "id")? != listing.offer
    {
        return Err(Error::local(
            "unauthorized",
            "signed opening identity does not match listing",
        ));
    }
    if reply_str(decision, "request_sha256")? != listing.opening_sha256 {
        return Err(Error::local(
            "unauthorized",
            "signed opening digest does not match listing",
        ));
    }
    if req_body.get("group").and_then(Value::as_str) != Some(article_group) {
        return Err(Error::local(
            "unauthorized",
            "signed opening destination group does not match article group",
        ));
    }
    Ok(open_proof.clone())
}

/// A verified mailbox delivery.
#[derive(Debug, Clone)]
pub struct Delivery {
    pub seq: u64,
    pub from: String,
    pub mail: String,
    pub envelope_sha256: String,
    pub settled: bool,
    /// `(group, article)` for a verified group delivery.
    pub placement: Option<(String, u64)>,
    /// The signed Mail record as delivered.
    pub record: Value,
}

impl Delivery {
    pub fn body(&self) -> Option<&str> {
        self.record.get("body").and_then(Value::as_str)
    }
}

/// A verified retained group article (author and owner placement signatures).
#[derive(Debug, Clone)]
pub struct Article {
    pub group: String,
    pub article: u64,
    pub from: String,
    pub mail: String,
    pub envelope_sha256: String,
    pub record: Value,
}

impl Article {
    pub fn body(&self) -> Option<&str> {
        self.record.get("body").and_then(Value::as_str)
    }
}

/// Filter options for [`Client::follow`].
#[derive(Debug, Clone, Default)]
pub struct FollowFilter {
    pub kind: Option<String>,
    pub from: Option<String>,
    pub pattern: Option<String>,
    pub group: Option<String>,
    pub peer: Option<String>,
}

impl FollowFilter {
    pub fn to_value(&self) -> Value {
        let mut pairs = Vec::new();
        if let Some(k) = &self.kind {
            pairs.push(("kind", Value::str(k)));
        }
        if let Some(f) = &self.from {
            pairs.push(("from", Value::str(f)));
        }
        if let Some(p) = &self.pattern {
            pairs.push(("pattern", Value::str(p)));
        }
        if let Some(g) = &self.group {
            pairs.push(("group", Value::str(g)));
        }
        if let Some(p) = &self.peer {
            pairs.push(("peer", Value::str(p)));
        }
        obj(pairs)
    }
}

#[derive(Debug, Clone)]
pub struct FollowOptions {
    pub after: Option<u64>,
    pub lookback_ms: Option<i64>,
    pub bounded: bool,
    pub heartbeat_ms: u64,
}

impl Default for FollowOptions {
    fn default() -> Self {
        Self {
            after: None,
            lookback_ms: None,
            bounded: false,
            heartbeat_ms: 15_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FollowActive {
    pub after: u64,
    pub watermark: u64,
    pub truncated: bool,
}

#[derive(Debug, Clone)]
pub enum FollowEvent {
    Mail {
        item_id: String,
        position: u64,
        delivery: Delivery,
    },
    Article {
        item_id: String,
        position: u64,
        article: Article,
    },
    Gap {
        item_id: String,
        position: u64,
        group: String,
        from_article: u64,
        through_article: u64,
        hlc: i64,
        gap: Value,
    },
    Board {
        item_id: String,
        position: u64,
        peer: String,
        article: u64,
        board: Value,
    },
    Transfer {
        item_id: String,
        position: u64,
        transfer: Value,
    },
    Scanned {
        position: u64,
    },
    Done {
        position: u64,
    },
}

enum StreamBackend {
    Daemon {
        client_id: String,
        raw: RawStream,
        done: bool,
    },
    Transfers {
        backlog: std::collections::VecDeque<(u64, String, Value)>,
        rx: Option<broadcast::Receiver<(u64, String, Value)>>,
        last_scanned: u64,
        bounded: bool,
        heartbeat: Duration,
        next_deadline: tokio::time::Instant,
        done: bool,
    },
}

pub struct FollowStream {
    backend: StreamBackend,
}

impl FollowStream {
    pub async fn next(&mut self) -> Result<Option<FollowEvent>> {
        match &mut self.backend {
            StreamBackend::Daemon {
                client_id,
                raw,
                done,
            } => {
                if *done {
                    return Ok(None);
                }
                let Some(item) = raw.next().await else {
                    *done = true;
                    return Ok(None);
                };
                let frame = frame_to_result(item?)?;
                match frame.get("type").and_then(Value::as_str) {
                    Some("follow_item") => {
                        let channel = reply_str(&frame, "channel")?;
                        let item_id = reply_str(&frame, "item_id")?.to_string();
                        let position = frame
                            .get("position")
                            .and_then(Value::as_u64)
                            .ok_or_else(|| Error::local("invalid_frame", "missing position"))?;
                        let payload = frame
                            .get("item")
                            .ok_or_else(|| Error::local("invalid_frame", "missing item"))?;
                        match channel {
                            "mail" => {
                                let delivery = verify_delivery_item(client_id, payload)?;
                                Ok(Some(FollowEvent::Mail {
                                    item_id,
                                    position,
                                    delivery,
                                }))
                            }
                            "articles" => {
                                let group = reply_str(payload, "group")?;
                                let owner = KeyChain::from_value(
                                    payload.get("group_owner_chain").ok_or_else(|| {
                                        Error::local("invalid_frame", "no group_owner_chain")
                                    })?,
                                )?;
                                let article = verify_article_item(group, payload, &owner)?;
                                Ok(Some(FollowEvent::Article {
                                    item_id,
                                    position,
                                    article,
                                }))
                            }
                            "gap" => {
                                let gap = payload
                                    .get("gap")
                                    .ok_or_else(|| Error::local("invalid_frame", "no gap"))?;
                                let owner = KeyChain::from_value(
                                    payload.get("group_owner_chain").ok_or_else(|| {
                                        Error::local("invalid_frame", "no group_owner_chain")
                                    })?,
                                )?;
                                let (group, from_article, through_article, hlc) =
                                    verify_gap_record(gap, &owner)?;
                                Ok(Some(FollowEvent::Gap {
                                    item_id,
                                    position,
                                    group,
                                    from_article,
                                    through_article,
                                    hlc,
                                    gap: gap.clone(),
                                }))
                            }
                            "board" => {
                                let (peer, article, board) = verify_board_item(payload)?;
                                Ok(Some(FollowEvent::Board {
                                    item_id,
                                    position,
                                    peer,
                                    article,
                                    board,
                                }))
                            }
                            other => Err(Error::local(
                                "invalid_frame",
                                format!("unexpected follow channel {other:?}"),
                            )),
                        }
                    }
                    Some("scanned") => {
                        let position = frame
                            .get("position")
                            .and_then(Value::as_u64)
                            .ok_or_else(|| Error::local("invalid_frame", "missing position"))?;
                        Ok(Some(FollowEvent::Scanned { position }))
                    }
                    Some("follow_done") => {
                        *done = true;
                        let position = frame
                            .get("position")
                            .and_then(Value::as_u64)
                            .ok_or_else(|| Error::local("invalid_frame", "missing position"))?;
                        Ok(Some(FollowEvent::Done { position }))
                    }
                    other => Err(Error::local(
                        "invalid_frame",
                        format!("unexpected follow frame {other:?}"),
                    )),
                }
            }
            StreamBackend::Transfers {
                backlog,
                rx,
                last_scanned,
                bounded,
                heartbeat,
                next_deadline,
                done,
            } => {
                if *done {
                    return Ok(None);
                }
                if let Some((pos, key, rec)) = backlog.pop_front() {
                    *last_scanned = (*last_scanned).max(pos);
                    *next_deadline = tokio::time::Instant::now() + *heartbeat;
                    return Ok(Some(FollowEvent::Transfer {
                        item_id: format!("transfer:{key}:{pos}"),
                        position: pos,
                        transfer: rec,
                    }));
                }
                if *bounded {
                    *done = true;
                    return Ok(Some(FollowEvent::Done {
                        position: *last_scanned,
                    }));
                }
                let Some(receiver) = rx.as_mut() else {
                    *done = true;
                    return Ok(None);
                };
                loop {
                    tokio::select! {
                        biased;
                        // no-poll: stream scanned-cursor heartbeat
                        _ = tokio::time::sleep_until(*next_deadline) => {
                            *next_deadline = tokio::time::Instant::now() + *heartbeat;
                            return Ok(Some(FollowEvent::Scanned {
                                position: *last_scanned,
                            }));
                        }
                        msg = receiver.recv() => {
                            match msg {
                                Ok((pos, key, rec)) => {
                                    if pos <= *last_scanned {
                                        continue;
                                    }
                                    *last_scanned = pos;
                                    *next_deadline = tokio::time::Instant::now() + *heartbeat;
                                    return Ok(Some(FollowEvent::Transfer {
                                        item_id: format!("transfer:{key}:{pos}"),
                                        position: pos,
                                        transfer: rec,
                                    }));
                                }
                                Err(broadcast::error::RecvError::Lagged(_)) => continue,
                                Err(broadcast::error::RecvError::Closed) => {
                                    *done = true;
                                    return Ok(None);
                                }
                            }
                        }
                    }
                }
            }
        }
    }
}

/// Verify `"rpp-art/1\n" || C({group,article,envelope_sha256})` under the owner
/// named by `group` (`protocol.md` §4).
fn verify_placement(
    group: &str,
    article: u64,
    envelope_sha256: &str,
    item: &Value,
    owner_chain: &KeyChain,
) -> Result<()> {
    let bad = |why: &str| Error::local("unauthorized", format!("placement: {why}"));
    if owner_chain.id32() != validate_group_name(group)? {
        return Err(bad("signer is not the group owner"));
    }
    let key_seq = item
        .get("owner_signer_key_seq")
        .and_then(Value::as_u64)
        .ok_or_else(|| bad("no owner_signer_key_seq"))?;
    let sig = roger_crypto::ed25519_strict::b64_decode_fixed::<64>(
        item.get("owner_sig")
            .and_then(Value::as_str)
            .ok_or_else(|| bad("no owner_sig"))?,
    )?;
    let input = article_signing_input(group, article, envelope_sha256)?;
    owner_chain
        .verify_sig_at(key_seq, &input, &sig)
        .map_err(|e| bad(&e.to_string()))
}

fn verify_delivery_item(client_id: &str, item: &Value) -> Result<Delivery> {
    let bad = |why: &str| Error::local("invalid_frame", format!("delivery: {why}"));
    let record = item.get("mail").ok_or_else(|| bad("no mail"))?;
    let chain = KeyChain::from_value(item.get("chain").ok_or_else(|| bad("no chain"))?)?;
    if item.get("to").and_then(Value::as_str) != Some(client_id) {
        return Err(bad("not delivered to this client"));
    }
    let (envelope_sha256, _) = verify_mail(record, &chain)?;
    let placement = match record.get("kind").and_then(Value::as_str) {
        Some("direct") if record.get("to").and_then(Value::as_str) == Some(client_id) => None,
        Some("group") => {
            let group = reply_str(record, "group")?;
            if item.get("group").and_then(Value::as_str) != Some(group) {
                return Err(bad("placement names a different group"));
            }
            let article = item
                .get("article")
                .and_then(Value::as_u64)
                .ok_or_else(|| bad("no article"))?;
            let owner = KeyChain::from_value(
                item.get("group_owner_chain")
                    .ok_or_else(|| bad("no group_owner_chain"))?,
            )?;
            verify_placement(group, article, &envelope_sha256, item, &owner)?;
            Some((group.to_string(), article))
        }
        _ => return Err(bad("not Mail addressed to this client")),
    };
    Ok(Delivery {
        seq: item
            .get("seq")
            .and_then(Value::as_u64)
            .ok_or_else(|| bad("no seq"))?,
        from: chain.id32().to_string(),
        mail: reply_str(record, "mail")?.to_string(),
        envelope_sha256,
        settled: item.get("settled").and_then(Value::as_bool) == Some(true),
        placement,
        record: record.clone(),
    })
}

fn verify_article_item(group: &str, item: &Value, owner: &KeyChain) -> Result<Article> {
    let bad = |why: &str| Error::local("invalid_frame", format!("articles: {why}"));
    let record = item.get("mail").ok_or_else(|| bad("no mail"))?;
    if record.get("group").and_then(Value::as_str) != Some(group) {
        return Err(bad("article Mail targets a different group"));
    }
    let chain = KeyChain::from_value(item.get("chain").ok_or_else(|| bad("no chain"))?)?;
    let (envelope_sha256, _) = verify_mail(record, &chain)?;
    let article = item
        .get("article")
        .and_then(Value::as_u64)
        .ok_or_else(|| bad("no article"))?;
    verify_placement(group, article, &envelope_sha256, item, owner)?;
    Ok(Article {
        group: group.to_string(),
        article,
        from: chain.id32().to_string(),
        mail: reply_str(record, "mail")?.to_string(),
        envelope_sha256,
        record: record.clone(),
    })
}

fn verify_gap_record(gap: &Value, owner: &KeyChain) -> Result<(String, u64, u64, i64)> {
    let bad = || Error::local("unauthorized", "invalid gap proof");
    let group = reply_str(gap, "group")?.to_string();
    if owner.id32() != validate_group_name(&group)? {
        return Err(bad());
    }
    let num = |k: &str| gap.get(k).and_then(Value::as_u64).ok_or_else(bad);
    let from = num("from_article")?;
    let through = num("through_article")?;
    let hlc = num("hlc")? as i64;
    let input = gap_signing_input(&group, from, through, hlc)?;
    owner.verify_sig_at(
        num("owner_signer_key_seq")?,
        &input,
        &roger_crypto::ed25519_strict::b64_decode_fixed(reply_str(gap, "owner_sig")?)?,
    )?;
    Ok((group, from, through, hlc))
}

fn verify_board_item(item: &Value) -> Result<(String, u64, Value)> {
    let bad = |why: &str| Error::local("unauthorized", format!("board: {why}"));
    let peer = reply_str(item, "peer")?.to_string();
    let article = item
        .get("article")
        .and_then(Value::as_u64)
        .ok_or_else(|| bad("missing article"))?;
    let board = item
        .get("board")
        .cloned()
        .ok_or_else(|| bad("missing board"))?;
    if let (Some(env), Some(chain_val)) = (
        item.get("envelope").filter(|v| !v.is_null()),
        item.get("group_owner_chain").filter(|v| !v.is_null()),
    ) {
        let owner_chain = KeyChain::from_value(chain_val)?;
        if owner_chain.id32() != peer {
            return Err(bad("owner_chain id32 mismatch"));
        }
        let (env_sha256, _) = verify_mail(env, &owner_chain)?;
        let group = peer_board_group(&peer);
        verify_placement(&group, article, &env_sha256, item, &owner_chain)?;
    }
    Ok((peer, article, board))
}

#[derive(Debug, Clone)]
pub struct Page {
    pub messages: Vec<Delivery>,
    pub next_after: u64,
    pub high_water: u64,
    pub has_more: bool,
}

/// A local participant identity homed at one peer daemon.
pub struct Client {
    data_dir: PathBuf,
    socket: PathBuf,
    identity: SecretIdentity,
    home: KeyChain,
    db: ClientDb,
    ipc: Arc<Ipc>,
    peer_files: BlobFiles,
    local_files: BlobFiles,
    transfer_seq: AtomicU64,
    transfer_tx: broadcast::Sender<(u64, String, Value)>,
    _lock: File,
}

fn client_paths(data_dir: &Path, id: &str) -> (PathBuf, PathBuf, PathBuf) {
    let dir = data_dir.join("clients");
    (
        dir.join(format!("{id}.key")),
        dir.join(format!("{id}.lock")),
        dir.join(format!("{id}.redb")),
    )
}

fn lock_file(path: &Path) -> io::Result<File> {
    let mut opts = std::fs::OpenOptions::new();
    opts.read(true).write(true).create(true).truncate(false);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        opts.share_mode(0);
    }
    let file = opts.open(path)?;
    file.try_lock().map_err(|e| {
        io::Error::new(
            io::ErrorKind::WouldBlock,
            format!("{} is held by another process: {e}", path.display()),
        )
    })?;
    Ok(file)
}

fn random_mail_id() -> io::Result<String> {
    let mut raw = [0u8; 12];
    fill_os_random(&mut raw)?;
    Ok(format!("m-{}", hex_encode(&raw)))
}

fn reply_str<'a>(reply: &'a Value, key: &str) -> Result<&'a str> {
    reply
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| Error::local("invalid_frame", format!("reply lacks {key}")))
}

impl Client {
    /// Create a new client identity homed at the daemon behind `socket` and enroll it.
    pub async fn create(data_dir: &Path, socket: &Path) -> Result<Self> {
        Self::create_with_nick(data_dir, socket, None).await
    }

    /// Create and enroll a new client identity with an optional `nick` (`<= 1,024` B).
    pub async fn create_with_nick(
        data_dir: &Path,
        socket: &Path,
        nick: Option<&str>,
    ) -> Result<Self> {
        let greeted = Greeted::connect(socket).await?;
        let identity = SecretIdentity::create_client(greeted.home.id32())?;
        let (key, lock, db) = client_paths(data_dir, identity.id32());
        std::fs::create_dir_all(data_dir.join("clients"))?;
        let lock = lock_file(&lock)?;
        identity.save_0600(&key)?;
        Self::finish(data_dir, socket, identity, greeted, lock, &db, nick).await
    }

    /// Open an existing client identity `id`.
    pub async fn open(data_dir: &Path, socket: &Path, id: &str) -> Result<Self> {
        check_id32(id, "client id")?;
        let (key, lock, db) = client_paths(data_dir, id);
        if !key.is_file() {
            return Err(Error::local(
                "not_found",
                format!("unknown local client identity {id}"),
            ));
        }
        let lock = lock_file(&lock)?;
        let identity = SecretIdentity::load(&key)?;
        let greeted = Greeted::connect(socket).await?;
        Self::finish(data_dir, socket, identity, greeted, lock, &db, None).await
    }

    async fn finish(
        data_dir: &Path,
        socket: &Path,
        identity: SecretIdentity,
        greeted: Greeted,
        lock: File,
        db_path: &Path,
        nick: Option<&str>,
    ) -> Result<Self> {
        if identity.chain().home_peer() != Some(greeted.home.id32()) {
            return Err(Error::local(
                "unauthorized",
                "peer.sock is served by a daemon other than this identity's home peer",
            ));
        }
        let home = greeted.home.clone();
        let db = ClientDb::open(db_path)?;
        db.save_chain(&identity.chain().to_canon_bytes()?)?;
        let ipc = greeted.authenticate(&identity, nick).await?;
        let status = ipc
            .request(obj(vec![("type", Value::str("status"))]))
            .await?;
        let peer_files = BlobFiles(PathBuf::from(reply_str(&status, "blob_dir")?));
        let local_files = BlobFiles(peer_files.0.join("local").join(identity.id32()));
        let (transfer_tx, _) = broadcast::channel(128);
        Ok(Self {
            data_dir: data_dir.to_path_buf(),
            socket: socket.to_path_buf(),
            peer_files,
            local_files,
            identity,
            home,
            db,
            ipc: Arc::new(ipc),
            transfer_seq: AtomicU64::new(1),
            transfer_tx,
            _lock: lock,
        })
    }

    /// A terminated IPC reader cannot deliver further replies. A pool can
    /// drop this client and open a new authenticated session for the next call.
    pub fn is_closed(&self) -> bool {
        self.ipc.is_closed()
    }

    pub fn id(&self) -> &str {
        self.identity.id32()
    }

    pub fn home_peer(&self) -> &str {
        self.home.id32()
    }

    pub fn key_seq(&self) -> u64 {
        self.identity.active_key_seq()
    }

    async fn request(&self, frame: Value) -> Result<Value> {
        self.ipc.request(frame).await
    }

    pub async fn status(&self) -> Result<Value> {
        Ok(self
            .request(obj(vec![("type", Value::str("status"))]))
            .await?
            .without_keys(&["req"])?)
    }

    /// Rotate `<data-dir>/clients/<id>.key` (`0600` file-before-redb) and re-greet
    /// `peer.sock` to advance the home daemon's pinned `KeyChain`.
    pub async fn rotate(&mut self) -> Result<u64> {
        let hlc = self.db.tick_hlc()?;
        let seq = self.identity.rotate(hlc)?;
        let (key_path, _, _) = client_paths(&self.data_dir, self.id());
        self.identity.save_0600(&key_path)?;
        self.db
            .save_chain(&self.identity.chain().to_canon_bytes()?)?;
        let greeted = Greeted::connect(&self.socket).await?;
        self.home = greeted.home.clone();
        let ipc = greeted.authenticate(&self.identity, None).await?;
        let _ = ipc
            .request(obj(vec![("type", Value::str("status"))]))
            .await?;
        self.ipc = Arc::new(ipc);
        Ok(seq)
    }

    /// Redeem a pass from a free peer using this client's signing authority,
    /// committing `PENDING_JOINS` before submitting (`protocol.md` §1).
    pub async fn join(&self, pass_or_uri: &str) -> Result<Value> {
        let home_id = self.home_peer().to_string();
        let client_id = self.id().to_string();
        let key_seq = self.identity.active_key_seq();
        let (hlc, join_frame) = self.db.commit_pending_join(pass_or_uri, |hlc| {
            let input = join_signing_input(&client_id, &home_id, pass_or_uri, key_seq, hlc)?;
            let sig = b64_encode(&self.identity.sign(&input));
            let record = obj(vec![
                ("from", Value::str(&client_id)),
                ("hlc", Value::Int(hlc)),
                ("key_seq", Value::Int(key_seq as i64)),
                ("peer", Value::str(&home_id)),
                ("target", Value::str(pass_or_uri)),
            ]);
            Ok(obj(vec![
                ("join", record),
                ("sig", Value::str(sig)),
                ("type", Value::str("join")),
            ]))
        })?;
        let reply = self.request(join_frame).await?;
        self.db.clear_pending_join(hlc)?;
        Ok(reply.without_keys(&["req"])?)
    }

    /// The accepting authority (home peer) for a direct-Mail recipient.
    pub async fn resolve(&self, address: &str) -> Result<String> {
        let reply = self
            .request(obj(vec![
                ("address", Value::str(address)),
                ("type", Value::str("resolve")),
            ]))
            .await?;
        Ok(reply_str(&reply, "authority")?.to_string())
    }

    /// Admitted peers and the reachable `.peer` board snapshots known to the home
    /// peer (`protocol.md` §4).
    pub async fn peers(&self) -> Result<Value> {
        let reply = self
            .request(obj(vec![("type", Value::str("peers"))]))
            .await?;
        Ok(reply.without_keys(&["req"])?)
    }

    /// Sign and durably store a direct body Mail without sending it. Returns
    /// the Mail ID; [`Client::submit_pending`] delivers it.
    pub async fn prepare_body(
        &self,
        to: &str,
        mail: Option<&str>,
        headers: &[(String, String)],
        body: &str,
    ) -> Result<String> {
        match self
            .prepare_signed(
                Destination::Direct(to),
                Payload::Body(body),
                mail,
                headers,
                None,
            )
            .await?
        {
            CommitSend::Pending(p) => Ok(p.mail),
            CommitSend::Proven(p) => Ok(reply_str(&p, "mail")?.to_string()),
        }
    }

    pub async fn send(
        &self,
        dest: Destination<'_>,
        payload: Payload<'_>,
        mail: Option<&str>,
        headers: &[(String, String)],
        claim: Option<&MailClaimRef>,
    ) -> Result<Value> {
        match self
            .prepare_signed(dest, payload, mail, headers, claim)
            .await?
        {
            CommitSend::Pending(pending) => self.submit(&pending).await,
            CommitSend::Proven(proof) => Ok(proof),
        }
    }

    async fn prepare_payload(&self, payload: Payload<'_>) -> Result<(&'static str, Value)> {
        Ok(match payload {
            Payload::Body(body) if body.len() <= MAX_INLINE_BODY_BYTES => {
                ("body", Value::str(body))
            }
            Payload::Body(body) => {
                let bytes = body.as_bytes().to_vec();
                let files = self.local_files.clone();
                (
                    "blob",
                    tokio::task::spawn_blocking(move || files.ingest(&bytes[..]))
                        .await
                        .map_err(io::Error::other)??,
                )
            }
            Payload::File(path) => self.file_payload(path).await?,
            Payload::Blob(root) => ("blob", self.blob(root).await?.value),
        })
    }

    async fn prepare_signed(
        &self,
        dest: Destination<'_>,
        payload: Payload<'_>,
        mail: Option<&str>,
        headers: &[(String, String)],
        claim: Option<&MailClaimRef>,
    ) -> Result<CommitSend> {
        let (kind, field, to, authority) = match dest {
            Destination::Direct(to) => ("direct", "to", to, self.resolve(to).await?),
            Destination::Group(group) => (
                "group",
                "group",
                group,
                validate_group_name(group)?.to_string(),
            ),
        };
        if let Some(c) = claim
            && c.host != authority
        {
            return Err(Error::local(
                "unauthorized",
                "claim and destination have different authorities",
            ));
        }
        let payload = self.prepare_payload(payload).await?;
        let mail = match mail {
            Some(m) => m.to_string(),
            None => random_mail_id()?,
        };
        let committed = self.db.commit_pending(&authority, |hlc| {
            let mut fields = vec![
                payload,
                ("from", Value::str(self.id())),
                ("headers", headers_to_value(headers)),
                ("hlc", Value::Int(hlc)),
                ("kind", Value::str(kind)),
                ("mail", Value::str(mail.clone())),
                (field, Value::str(to)),
            ];
            if let Some(c) = claim {
                fields.push(("claim", c.to_value()))
            }
            let record = sign_mail(&self.identity, &obj(fields))?;
            let (_, envelope_sha256) = mail_signing_input(&record)?;
            let Value::Obj(mut frame) = record else {
                return Err(io::Error::other("signed Mail is not an object"));
            };
            frame.push(("authority".to_string(), Value::str(authority.clone())));
            frame.push(("type".to_string(), Value::str("send")));
            Ok((
                self.id().to_string(),
                mail.clone(),
                envelope_sha256,
                Value::Obj(frame),
            ))
        })?;
        Ok(committed)
    }

    /// Snapshot a file before committing a Mail intent. Short UTF-8 files use inline bodies.
    pub async fn send_file(
        &self,
        to: &str,
        mail: Option<&str>,
        headers: &[(String, String)],
        path: &Path,
    ) -> Result<Value> {
        self.send(
            Destination::Direct(to),
            Payload::File(path),
            mail,
            headers,
            None,
        )
        .await
    }

    async fn file_payload(&self, path: &Path) -> Result<(&'static str, Value)> {
        let files = self.local_files.clone();
        let path = path.to_owned();
        let payload = tokio::task::spawn_blocking(move || -> io::Result<_> {
            use std::io::Read;
            let mut file = File::open(path)?;
            let mut head = Vec::new();
            file.by_ref()
                .take(MAX_INLINE_BODY_BYTES as u64 + 1)
                .read_to_end(&mut head)?;
            if head.len() <= MAX_INLINE_BODY_BYTES
                && let Ok(text) = std::str::from_utf8(&head)
            {
                return Ok(("body", Value::str(text)));
            }
            Ok(("blob", files.ingest(head.as_slice().chain(file))?))
        })
        .await
        .map_err(io::Error::other)??;
        Ok(payload)
    }

    /// Resolve a locally retained descriptor, taking a verified disk copy on first use.
    pub async fn blob(&self, root: &str) -> Result<Descriptor> {
        self.blob_at(root, None).await
    }

    /// Resolve a blob descriptor locally or from an optional remote `authority`.
    pub async fn blob_at(&self, root: &str, authority: Option<&str>) -> Result<Descriptor> {
        let hash = hex_decode_fixed(root)?;
        if let Ok(d) = self.local_files.descriptor(&hash) {
            return Ok(d);
        }
        let mut pairs = vec![
            ("root_sha256", Value::str(root)),
            ("type", Value::str("blob_fetch")),
        ];
        if let Some(auth) = authority {
            check_id32(auth, "blob authority")?;
            pairs.push(("authority", Value::str(auth)));
        }
        let ready = self.request(obj(pairs)).await?;
        let d = Descriptor::parse(
            ready
                .get("blob")
                .ok_or_else(|| Error::local("invalid_frame", "missing descriptor"))?,
        )?;
        if d.root != hash {
            return Err(Error::local("invalid_frame", "wrong blob root"));
        }
        Ok(d)
    }

    pub async fn send_blob(
        &self,
        to: &str,
        mail: Option<&str>,
        headers: &[(String, String)],
        root: &str,
    ) -> Result<Value> {
        self.send(
            Destination::Direct(to),
            Payload::Blob(root),
            mail,
            headers,
            None,
        )
        .await
    }

    pub async fn export_blob(&self, root: &str, path: &Path) -> Result<()> {
        let _ = self.export_blob_at(root, None, path).await?;
        Ok(())
    }

    pub async fn export_blob_at(
        &self,
        root: &str,
        authority: Option<&str>,
        path: &Path,
    ) -> Result<u64> {
        let d = self.blob_at(root, authority).await?;
        let total = d.total;
        let files = self.local_files.clone();
        let path = path.to_owned();
        tokio::task::spawn_blocking(move || files.export(&d, &path))
            .await
            .map_err(io::Error::other)??;
        Ok(total)
    }

    pub async fn read_blob(&self, root: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        self.read_blob_at(root, None, offset, len).await
    }

    pub async fn read_blob_at(
        &self,
        root: &str,
        authority: Option<&str>,
        offset: u64,
        len: usize,
    ) -> Result<Vec<u8>> {
        let d = self.blob_at(root, authority).await?;
        let files = self.local_files.clone();
        Ok(
            tokio::task::spawn_blocking(move || files.slice(&d, offset, len))
                .await
                .map_err(io::Error::other)??,
        )
    }

    /// Sign, store, then send a direct body Mail; returns the verified `accepted` proof.
    pub async fn send_body(
        &self,
        to: &str,
        mail: Option<&str>,
        headers: &[(String, String)],
        body: &str,
    ) -> Result<Value> {
        self.send(
            Destination::Direct(to),
            Payload::Body(body),
            mail,
            headers,
            None,
        )
        .await
    }

    /// Resend every stored submission that lacks a custody proof, identical to
    /// its first send. Returns `(mail, outcome)` per submission.
    pub async fn submit_pending(&self) -> Result<Vec<(String, Result<Value>)>> {
        let mut out = Vec::new();
        for pending in self.db.pending_sends()? {
            let outcome = self.submit(&pending).await;
            out.push((pending.mail.clone(), outcome));
        }
        Ok(out)
    }

    async fn submit(&self, pending: &PendingSend) -> Result<Value> {
        let reply = self.request(pending.send_frame.clone()).await?;
        match reply.get("type").and_then(Value::as_str) {
            Some("accepted") => {
                self.verify_custody(&reply, &pending.target, &pending.from, &pending.mail)?;
                if reply_str(&reply, "envelope_sha256")? != pending.envelope_sha256 {
                    return Err(Error::local(
                        "invalid_frame",
                        "accepted proof names a different envelope",
                    ));
                }
                let proof = reply.without_keys(&["req"])?;
                self.db.record_proof(pending, &proof)?;
                Ok(proof)
            }
            Some("queued") => {
                self.verify_queued_mail(&reply, pending)?;
                Ok(reply.without_keys(&["req"])?)
            }
            _ => Err(Error::local("invalid_frame", "expected accepted or queued")),
        }
    }

    /// Verify a home-peer-signed `queued` Mail receipt naming this submission.
    fn verify_queued_mail(&self, reply: &Value, pending: &PendingSend) -> Result<()> {
        verify_authority_sig(reply, self.home.id32(), Some(&self.home))?;
        if reply_str(reply, "kind")? != "mail"
            || reply_str(reply, "target_peer")? != pending.target
            || reply_str(reply, "from")? != pending.from
            || reply_str(reply, "mail")? != pending.mail
            || reply_str(reply, "envelope_sha256")? != pending.envelope_sha256
        {
            return Err(Error::local(
                "invalid_frame",
                "queued receipt names a different submission",
            ));
        }
        Ok(())
    }

    pub async fn offer(&self, host: &str, id: Option<&str>, ttl_ms: Option<i64>) -> Result<Value> {
        Ok(self
            .open_offer(
                host,
                OfferOptions {
                    id,
                    ttl_ms,
                    ..OfferOptions::default()
                },
            )
            .await?
            .opening)
    }

    /// Open an offer with optional payload (`body`, `file` or `blob`) and
    /// optional destination `group` (`offers-and-retention.md` §§1–2).
    /// Naming a `group` publishes an ordinary signed listing article there by
    /// default; opening and publication are reported separately.
    pub async fn open_offer(&self, host: &str, opts: OfferOptions<'_>) -> Result<OfferOutcome> {
        check_id32(host, "offer host")?;
        if let Some(group) = opts.group {
            validate_group_name(group)?;
            if is_peer_board_group(group) {
                return Err(Error::local(
                    "invalid_frame",
                    "offer destination group cannot be a .peer board",
                ));
            }
        } else {
            if opts.publish == Some(true) {
                return Err(Error::local(
                    "invalid_frame",
                    "publish requires a destination group",
                ));
            }
            if opts.publish_mail.is_some() {
                return Err(Error::local(
                    "invalid_frame",
                    "publish_mail requires a destination group",
                ));
            }
        }
        if let Some(m) = opts.publish_mail {
            check_token_id(m, "mail")?;
        }
        let mut fields = Vec::new();
        if let Some(n) = opts.ttl_ms {
            fields.push(("ttl_ms".to_string(), Value::Int(n)));
        }
        if let Some(group) = opts.group {
            fields.push(("group".to_string(), Value::str(group)));
        }
        if let Some(payload) = opts.payload {
            let (k, v) = self.prepare_payload(payload).await?;
            fields.push((k.to_string(), v));
        }
        let opening = self.submit_op(host, "offer", opts.id, fields).await?;
        let should_publish = opts.group.is_some() && opts.publish.unwrap_or(true);
        let publication = if let (true, Some(group)) = (should_publish, opts.group) {
            Some(
                self.publish_offer_internal(&opening, group, opts.publish_mail)
                    .await,
            )
        } else {
            None
        };
        Ok(OfferOutcome {
            opening,
            publication,
        })
    }

    /// Post (or retry posting) an offer's listing article to its destination
    /// group using the same Mail ID without issuing another grant.
    pub async fn publish_offer(
        &self,
        opening: &Value,
        group: Option<&str>,
        mail: Option<&str>,
    ) -> Result<OfferPublication> {
        if let Some(m) = mail {
            check_token_id(m, "mail")?;
        }
        let signed_group = opening
            .get("opening")
            .or_else(|| opening.get("proof"))
            .and_then(|p| p.get("request"))
            .and_then(|r| r.get("body"))
            .and_then(|b| b.get("group"))
            .and_then(Value::as_str);
        let dest = match (group, signed_group) {
            (Some(g), Some(sg)) if g != sg => {
                return Err(Error::local(
                    "invalid_frame",
                    "group differs from signed opening destination group",
                ));
            }
            (Some(g), _) | (None, Some(g)) => g,
            (None, None) => {
                return Err(Error::local(
                    "invalid_frame",
                    "no destination group on offer opening",
                ));
            }
        };
        validate_group_name(dest)?;
        if is_peer_board_group(dest) {
            return Err(Error::local(
                "invalid_frame",
                "offer destination group cannot be a .peer board",
            ));
        }
        Ok(self.publish_offer_internal(opening, dest, mail).await)
    }

    async fn publish_offer_internal(
        &self,
        opening: &Value,
        group: &str,
        explicit_mail: Option<&str>,
    ) -> OfferPublication {
        if opening.get("type").and_then(Value::as_str) == Some("queued") {
            let req_sha = opening
                .get("request_sha256")
                .and_then(Value::as_str)
                .unwrap_or("");
            let mail = explicit_mail.map(str::to_string).unwrap_or_else(|| {
                if req_sha.len() >= 24 {
                    format!("offer-{}", &req_sha[..24])
                } else {
                    format!(
                        "offer-{}",
                        opening.get("id").and_then(Value::as_str).unwrap_or("0")
                    )
                }
            });
            return OfferPublication {
                group: group.to_string(),
                mail,
                result: Err((
                    "unavailable".to_string(),
                    "opening is queued at home peer; publish once opened".to_string(),
                )),
            };
        }
        let extract = || -> Result<(OfferListing, String)> {
            let open_proof = opening
                .get("opening")
                .or_else(|| opening.get("proof"))
                .ok_or_else(|| Error::local("invalid_frame", "opening lacks proof"))?;
            let decision = open_proof
                .get("body")
                .ok_or_else(|| Error::local("invalid_frame", "opening lacks decision body"))?;
            let listing = OfferListing {
                host: reply_str(decision, "host")?.to_string(),
                issuer: reply_str(decision, "actor")?.to_string(),
                offer: reply_str(decision, "id")?.to_string(),
                opening_sha256: reply_str(decision, "request_sha256")?.to_string(),
            };
            let mail = explicit_mail
                .map(str::to_string)
                .unwrap_or_else(|| listing.default_mail_id());
            Ok((listing, mail))
        };
        let (listing, mail) = match extract() {
            Ok(v) => v,
            Err(e) => {
                return OfferPublication {
                    group: group.to_string(),
                    mail: explicit_mail.unwrap_or("").to_string(),
                    result: Err((
                        e.code().unwrap_or("invalid_frame").to_string(),
                        e.to_string(),
                    )),
                };
            }
        };
        let body = match listing.to_canonical_body() {
            Ok(b) => b,
            Err(e) => {
                return OfferPublication {
                    group: group.to_string(),
                    mail,
                    result: Err(("invalid_frame".to_string(), e.to_string())),
                };
            }
        };
        let result = self
            .send(
                Destination::Group(group),
                Payload::Body(&body),
                Some(&mail),
                &[],
                None,
            )
            .await
            .map_err(|e| (e.code().unwrap_or("unavailable").to_string(), e.to_string()));
        OfferPublication {
            group: group.to_string(),
            mail,
            result,
        }
    }

    pub async fn claim(
        &self,
        host: &str,
        issuer: &str,
        offer: &str,
        id: Option<&str>,
    ) -> Result<Value> {
        self.submit_op(
            host,
            "claim",
            id,
            vec![
                ("issuer".into(), Value::str(issuer)),
                ("offer".into(), Value::str(offer)),
            ],
        )
        .await
    }

    pub async fn close(&self, host: &str, offer: &str, id: Option<&str>) -> Result<Value> {
        self.submit_op(host, "close", id, vec![("offer".into(), Value::str(offer))])
            .await
    }

    /// Sign and commit an outbound `op`, then submit it; returns the verified
    /// `op_result` proof, or a home-signed `queued` receipt (pending kept).
    pub async fn submit_op(
        &self,
        host: &str,
        op: &str,
        id: Option<&str>,
        extra: Vec<(String, Value)>,
    ) -> Result<Value> {
        let pending = self.prepare_op(host, op, id, extra).await?;
        self.dispatch_op(&pending).await
    }

    async fn prepare_op(
        &self,
        host: &str,
        op: &str,
        id: Option<&str>,
        extra: Vec<(String, Value)>,
    ) -> Result<PendingOp> {
        let id = match id {
            Some(i) => i.to_string(),
            None => random_mail_id()?,
        };
        let mut pairs = vec![
            ("op".to_string(), Value::str(op)),
            ("host".to_string(), Value::str(host)),
            ("from".to_string(), Value::str(self.id())),
            ("id".to_string(), Value::str(id.clone())),
            (
                "key_seq".to_string(),
                Value::Int(self.identity.active_key_seq() as i64),
            ),
        ];
        pairs.extend(extra);
        let body = Value::Obj(pairs);
        let (preimage, request_sha256) = op_signing_input(&body)?;
        let sig = b64_encode(&self.identity.sign(&preimage));
        let op_frame = obj(vec![
            ("type", Value::str("op")),
            ("body", body),
            ("sig", Value::str(sig)),
            ("chain", self.identity.chain().to_value()),
        ]);
        let from = self.id().to_string();
        Ok(self
            .db
            .commit_pending_op(host, || Ok((from, id, request_sha256, op_frame)))?)
    }

    async fn dispatch_op(&self, pending: &PendingOp) -> Result<Value> {
        let reply = self.request(pending.op_frame.clone()).await?;
        match reply.get("type").and_then(Value::as_str) {
            Some("op_result") => {
                verify_op_result(
                    &reply,
                    &pending.host,
                    &pending.from,
                    &pending.id,
                    pending.op_frame.get("body"),
                )?;
                let stored = reply.without_keys(&["req"])?;
                self.db.record_op_proof(pending, &stored)?;
                Ok(stored)
            }
            Some("queued") => {
                verify_authority_sig(&reply, self.home.id32(), Some(&self.home))?;
                if reply_str(&reply, "kind")? != "op"
                    || reply_str(&reply, "target_peer")? != pending.host
                    || reply_str(&reply, "from")? != pending.from
                    || reply_str(&reply, "id")? != pending.id
                    || reply_str(&reply, "request_sha256")? != pending.request_sha256
                {
                    return Err(Error::local(
                        "invalid_frame",
                        "queued op receipt names a different request",
                    ));
                }
                Ok(reply.without_keys(&["req"])?)
            }
            _ => Err(Error::local(
                "invalid_frame",
                "expected op_result or queued",
            )),
        }
    }

    /// Resend every stored `op` that lacks a decision proof.
    pub async fn submit_pending_ops(&self) -> Result<Vec<(String, Result<Value>)>> {
        let mut out = Vec::new();
        for pending in self.db.pending_ops()? {
            let outcome = self.dispatch_op(&pending).await;
            out.push((pending.id.clone(), outcome));
        }
        Ok(out)
    }

    /// Reserve `<home>.<name>` with a signed `group_create` at the home peer.
    pub async fn create_group(&self, name: &str, op_id: Option<&str>) -> Result<Value> {
        let home = self.home.id32().to_string();
        self.submit_op(
            &home,
            "group_create",
            op_id,
            vec![("name".to_string(), Value::str(name))],
        )
        .await
    }

    /// Sign, store, then post to a concrete group at its owner.
    pub async fn post_body(
        &self,
        group: &str,
        mail: Option<&str>,
        headers: &[(String, String)],
        body: &str,
    ) -> Result<Value> {
        self.send(
            Destination::Group(group),
            Payload::Body(body),
            mail,
            headers,
            None,
        )
        .await
    }

    /// Post a file to a concrete group (snapshot first; short UTF-8 inline).
    pub async fn post_file(
        &self,
        group: &str,
        mail: Option<&str>,
        headers: &[(String, String)],
        path: &Path,
    ) -> Result<Value> {
        self.send(
            Destination::Group(group),
            Payload::File(path),
            mail,
            headers,
            None,
        )
        .await
    }

    /// Register a durable `<peer>.*` subscription pattern at the home peer.
    pub async fn subscribe(&self, pattern: &str) -> Result<Value> {
        Ok(self
            .request(obj(vec![
                ("address", Value::str(self.id())),
                ("pattern", Value::str(pattern)),
                ("type", Value::str("subscribe")),
            ]))
            .await?
            .without_keys(&["req"])?)
    }

    pub async fn unsubscribe(&self, pattern: &str) -> Result<Value> {
        Ok(self
            .request(obj(vec![
                ("address", Value::str(self.id())),
                ("pattern", Value::str(pattern)),
                ("type", Value::str("unsubscribe")),
            ]))
            .await?
            .without_keys(&["req"])?)
    }

    pub async fn subscriptions(&self) -> Result<Vec<String>> {
        let reply = self
            .request(obj(vec![
                ("address", Value::str(self.id())),
                ("type", Value::str("subscriptions")),
            ]))
            .await?;
        Ok(reply
            .get("patterns")
            .and_then(Value::as_arr)
            .unwrap_or_default()
            .iter()
            .filter_map(|v| v.as_str().map(str::to_string))
            .collect())
    }

    /// Verify a pruned range and advance only the concrete history cursor.
    pub async fn ack_gap(&self, group: &str, through: u64) -> Result<Value> {
        let reply = self
            .request(obj(vec![
                ("type", Value::str("ack_gap")),
                ("group", Value::str(group)),
                ("through_article", Value::Int(through as i64)),
            ]))
            .await?;
        let bad = || Error::local("unauthorized", "invalid gap proof");
        let gap = reply.get("gap").ok_or_else(bad)?;
        let chain = KeyChain::from_value(reply.get("group_owner_chain").ok_or_else(bad)?)?;
        let (verified_group, from, verified_through, _) = verify_gap_record(gap, &chain)?;
        if verified_group != group || verified_through != through {
            return Err(bad());
        }
        self.db.ack_gap(group, from, through)?;
        Ok(reply.without_keys(&["req"])?)
    }

    /// Groups (reservations and replicas) held at the home peer.
    pub async fn groups(&self, prefix: Option<&str>, include_retired: bool) -> Result<Value> {
        let mut pairs = vec![
            ("include_retired", Value::Bool(include_retired)),
            ("type", Value::str("groups")),
        ];
        if let Some(prefix) = prefix {
            pairs.push(("prefix", Value::str(prefix)));
        }
        Ok(self.request(obj(pairs)).await?.without_keys(&["req"])?)
    }

    /// List groups filtered by optional `peer` and segment `prefix`.
    pub async fn groups_for_peer(
        &self,
        peer: Option<&str>,
        seg_prefix: Option<&str>,
        include_retired: bool,
    ) -> Result<Value> {
        if let Some(p) = peer {
            check_id32(p, "peer")?;
        }
        let combined = match (peer, seg_prefix) {
            (Some(p), Some(s)) => {
                let prefix_dot = format!("{p}.");
                let rest = s
                    .strip_prefix(&prefix_dot)
                    .unwrap_or(s)
                    .trim_start_matches('.');
                Some(format!("{p}.{rest}"))
            }
            (Some(p), None) => Some(format!("{p}.")),
            (None, Some(s)) => {
                if s.split_once('.').is_some_and(|(h, _)| is_id32(h)) {
                    Some(s.to_string())
                } else {
                    Some(format!(
                        "{}.{}",
                        self.home_peer(),
                        s.trim_start_matches('.')
                    ))
                }
            }
            (None, None) => None,
        };
        self.groups(combined.as_deref(), include_retired).await
    }

    /// Read retained articles of `group` after `after` at the home peer (or its
    /// owner) and verify both signatures on each.
    pub async fn articles(&self, group: &str, after: u64, limit: u64) -> Result<Vec<Article>> {
        let reply = self
            .request(obj(vec![
                ("after", Value::Int(after as i64)),
                ("group", Value::str(group)),
                ("limit", Value::Int(limit as i64)),
                ("type", Value::str("articles")),
            ]))
            .await?;
        let bad = |why: &str| Error::local("invalid_frame", format!("articles: {why}"));
        let owner = KeyChain::from_value(
            reply
                .get("group_owner_chain")
                .ok_or_else(|| bad("no group_owner_chain"))?,
        )?;
        let mut out = Vec::new();
        for item in reply
            .get("articles")
            .and_then(Value::as_arr)
            .ok_or_else(|| bad("no articles"))?
        {
            out.push(verify_article_item(group, item, &owner)?);
        }
        Ok(out)
    }

    /// Attach a native `follow` stream (`"mail"`, `"gap"`, `"board"`, `"articles"`,
    /// or `"transfers"`) over `0600` `peer.sock` (`protocol.md` §6).
    pub async fn follow(
        &self,
        channel: &str,
        filter: FollowFilter,
        opts: FollowOptions,
    ) -> Result<(FollowActive, FollowStream)> {
        if channel == "transfers" {
            let rx = (!opts.bounded).then(|| self.transfer_tx.subscribe());
            let list = self.db.list_transfers()?;
            let watermark = list.len() as u64;
            let after = opts.after.unwrap_or(0);
            let mut backlog = std::collections::VecDeque::new();
            for (idx, (key, rec)) in list.into_iter().enumerate() {
                let pos = (idx + 1) as u64;
                if pos > after {
                    backlog.push_back((pos, key, rec));
                }
            }
            let active = FollowActive {
                after,
                watermark,
                truncated: false,
            };
            let heartbeat = Duration::from_millis(opts.heartbeat_ms.max(1));
            let stream = FollowStream {
                backend: StreamBackend::Transfers {
                    backlog,
                    rx,
                    last_scanned: after.max(watermark),
                    bounded: opts.bounded,
                    heartbeat,
                    next_deadline: tokio::time::Instant::now() + heartbeat,
                    done: false,
                },
            };
            return Ok((active, stream));
        }

        if channel == "mail"
            && !opts.bounded
            && let Some(pat) = &filter.pattern
        {
            self.subscribe(pat).await?;
        }

        let mut pairs = vec![
            ("bounded", Value::Bool(opts.bounded)),
            ("channel", Value::str(channel)),
            ("filter", filter.to_value()),
            ("heartbeat_ms", Value::Int(opts.heartbeat_ms.max(1) as i64)),
            ("type", Value::str("follow")),
        ];
        if let Some(after) = opts.after {
            pairs.push(("after", Value::Int(after as i64)));
        }
        if let Some(lookback) = opts.lookback_ms {
            pairs.push(("lookback_ms", Value::Int(lookback)));
        }

        let raw = self.ipc.open_stream(obj(pairs)).await?;
        let first = raw.next().await.ok_or_else(|| {
            Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "peer.sock closed before follow_active",
            ))
        })??;
        let first = frame_to_result(first)?;
        if first.get("type").and_then(Value::as_str) != Some("follow_active") {
            return Err(Error::local("invalid_frame", "expected follow_active"));
        }
        let int = |k: &str| {
            first
                .get(k)
                .and_then(Value::as_u64)
                .ok_or_else(|| Error::local("invalid_frame", format!("follow_active lacks {k}")))
        };
        let active = FollowActive {
            after: int("after")?,
            watermark: int("watermark")?,
            truncated: first.get("truncated").and_then(Value::as_bool) == Some(true),
        };
        let stream = FollowStream {
            backend: StreamBackend::Daemon {
                client_id: self.id().to_string(),
                raw,
                done: false,
            },
        };
        Ok((active, stream))
    }

    pub fn save_stream_cursor(
        &self,
        stream_key: &str,
        after: u64,
        filter: &FollowFilter,
    ) -> Result<()> {
        Ok(self
            .db
            .save_stream_cursor(stream_key, after, &filter.to_value())?)
    }

    pub fn load_stream_cursor(&self, stream_key: &str) -> Result<Option<(u64, Value)>> {
        Ok(self.db.load_stream_cursor(stream_key)?)
    }

    pub fn record_transfer(&self, key: &str, record: &Value) -> Result<u64> {
        self.db.put_transfer(key, record)?;
        let pos = self.transfer_seq.fetch_add(1, Ordering::Relaxed);
        let _ = self
            .transfer_tx
            .send((pos, key.to_string(), record.clone()));
        Ok(pos)
    }

    pub fn get_transfer(&self, key: &str) -> Result<Option<Value>> {
        Ok(self.db.get_transfer(key)?)
    }

    pub fn list_transfers(&self) -> Result<Vec<(String, Value)>> {
        Ok(self.db.list_transfers()?)
    }

    /// Read and verify a decision proof by `(host, from, id)`.
    pub async fn op_status(&self, host: &str, from: &str, id: &str) -> Result<Value> {
        let reply = self
            .request(obj(vec![
                ("type", Value::str("op_status")),
                ("host", Value::str(host)),
                ("from", Value::str(from)),
                ("id", Value::str(id)),
            ]))
            .await?;
        if reply.get("type").and_then(Value::as_str) != Some("op_result") {
            return Err(Error::local("invalid_frame", "expected op_result"));
        }
        verify_op_result(&reply, host, from, id, None)?;
        Ok(reply.without_keys(&["req"])?)
    }

    /// Verify a signed `accepted` or `receipt` from `authority` for `(from, mail)`.
    fn verify_custody(&self, reply: &Value, authority: &str, from: &str, mail: &str) -> Result<()> {
        let pin = (authority == self.home.id32()).then_some(&self.home);
        verify_authority_sig(reply, authority, pin)?;
        if reply_str(reply, "from")? != from || reply_str(reply, "mail")? != mail {
            return Err(Error::local(
                "invalid_frame",
                "custody proof names a different Mail identity",
            ));
        }
        Ok(())
    }

    /// Read a non-settling mailbox page and verify every item.
    pub async fn pull(&self, after: u64, limit: u64) -> Result<Page> {
        let reply = self
            .request(obj(vec![
                ("address", Value::str(self.id())),
                ("after", Value::Int(after as i64)),
                ("limit", Value::Int(limit as i64)),
                ("type", Value::str("pull")),
            ]))
            .await?;
        let int = |k: &str| {
            reply
                .get(k)
                .and_then(Value::as_u64)
                .ok_or_else(|| Error::local("invalid_frame", format!("pull_result lacks {k}")))
        };
        let mut messages = Vec::new();
        for item in reply
            .get("messages")
            .and_then(Value::as_arr)
            .ok_or_else(|| Error::local("invalid_frame", "pull_result lacks messages"))?
        {
            messages.push(verify_delivery_item(self.id(), item)?);
        }
        Ok(Page {
            messages,
            next_after: int("next_after")?,
            high_water: int("high_water")?,
            has_more: reply.get("has_more").and_then(Value::as_bool) == Some(true),
        })
    }

    /// Durably store a verified delivery (idempotent per Mail identity).
    pub fn store(&self, delivery: &Delivery) -> Result<bool> {
        if let Some(value) = delivery.record.get("blob") {
            let d = Descriptor::parse(value)?;
            let source = if self.local_files.descriptor(&d.root).is_ok() {
                &self.local_files
            } else {
                &self.peer_files
            };
            self.local_files.import(source, &d, &source.entries(&d)?)?;
        }
        Ok(self.db.store_delivery(
            delivery.seq,
            &delivery.from,
            &delivery.mail,
            &delivery.envelope_sha256,
            &delivery.record,
        )?)
    }

    /// Locally stored deliveries: `(seq, ack_confirmed, record)`.
    pub fn inbox(&self) -> Result<Vec<(u64, bool, Value)>> {
        Ok(self.db.inbox()?)
    }

    /// Settle one already-stored delivery at the home peer.
    pub async fn ack(&self, seq: u64) -> Result<()> {
        self.ack_range(seq, seq).await
    }

    /// Settle `1..=through_seq` at once; every sequence in that prefix must be
    /// stored locally first.
    pub async fn ack_through(&self, through_seq: u64) -> Result<()> {
        self.ack_range(1, through_seq).await
    }

    /// CLI/MCP settlement (`implementation.md` §4.2, `defense-ledger.md` G-28):
    /// ensures the verified record is stored in `<id>.redb` and any required blob
    /// bytes were already fetched locally (`local_files`) before sending `ack`.
    pub async fn settle_ack(&self, seq: u64) -> Result<()> {
        self.ensure_durable_for_ack(seq, seq).await?;
        self.ack_range(seq, seq).await
    }

    pub async fn settle_ack_through(&self, through_seq: u64) -> Result<()> {
        self.ensure_durable_for_ack(1, through_seq).await?;
        self.ack_range(1, through_seq).await
    }

    async fn ensure_durable_for_ack(&self, first: u64, through: u64) -> Result<()> {
        if through == 0 || first == 0 || first > through {
            return Err(Error::local(
                "invalid_frame",
                "mailbox sequences start at 1",
            ));
        }
        let stored: BTreeSet<u64> = self
            .db
            .inbox()?
            .into_iter()
            .map(|(seq, _, _)| seq)
            .collect();
        let mut cursor = first - 1;
        while cursor < through {
            if stored.contains(&(cursor + 1)) {
                cursor += 1;
                continue;
            }
            let limit = (through - cursor).min(200);
            let page = self.pull(cursor, limit).await?;
            if page.messages.is_empty() {
                return Err(Error::local(
                    "not_found",
                    format!("mailbox has no sequence {}", cursor + 1),
                ));
            }
            for delivery in page.messages {
                if delivery.seq > through {
                    break;
                }
                if !stored.contains(&delivery.seq) {
                    if let Some(blob_val) = delivery.record.get("blob") {
                        let d = Descriptor::parse(blob_val)?;
                        if self.local_files.descriptor(&d.root).is_err() {
                            return Err(Error::local(
                                "not_found",
                                format!(
                                    "blob {} for seq {} must be fetched locally via blob before ack",
                                    hex_encode(&d.root),
                                    delivery.seq
                                ),
                            ));
                        }
                    }
                    self.db.store_delivery(
                        delivery.seq,
                        &delivery.from,
                        &delivery.mail,
                        &delivery.envelope_sha256,
                        &delivery.record,
                    )?;
                }
                cursor = delivery.seq;
            }
        }
        Ok(())
    }

    async fn ack_range(&self, first: u64, through: u64) -> Result<()> {
        let stored: BTreeSet<u64> = self
            .db
            .inbox()?
            .into_iter()
            .map(|(seq, _, _)| seq)
            .collect();
        if through == 0 || !(first..=through).all(|s| stored.contains(&s)) {
            return Err(Error::local(
                "not_found",
                "acknowledge only deliveries already stored locally",
            ));
        }
        let frame = if first == through {
            obj(vec![
                ("address", Value::str(self.id())),
                ("seq", Value::Int(through as i64)),
                ("type", Value::str("ack")),
            ])
        } else {
            obj(vec![
                ("address", Value::str(self.id())),
                ("through_seq", Value::Int(through as i64)),
                ("type", Value::str("ack_through")),
            ])
        };
        let reply = self.request(frame).await?;
        if reply.get("type").and_then(Value::as_str) != Some("acked") {
            return Err(Error::local("invalid_frame", "expected acked"));
        }
        self.db.confirm_acks(first, through)?;
        Ok(())
    }

    /// Resend every stored acknowledgment the home peer has not confirmed
    /// (after a restart), one sequence at a time.
    pub async fn resend_unconfirmed_acks(&self) -> Result<Vec<u64>> {
        let mut settled = Vec::new();
        for (seq, confirmed, _) in self.db.inbox()? {
            if !confirmed {
                self.ack(seq).await?;
                settled.push(seq);
            }
        }
        Ok(settled)
    }

    /// Query and verify the signed `receipt` for `(from, mail)` at `authority`.
    pub async fn receipt(
        &self,
        from: &str,
        mail: &str,
        authority: &str,
        after_recipient: Option<&str>,
    ) -> Result<Value> {
        let mut pairs = vec![
            ("authority", Value::str(authority)),
            ("from", Value::str(from)),
            ("mail", Value::str(mail)),
            ("type", Value::str("receipt")),
        ];
        if let Some(after) = after_recipient {
            pairs.push(("after_recipient", Value::str(after)));
        }
        let reply = self.request(obj(pairs)).await?;
        if reply.get("type").and_then(Value::as_str) != Some("receipt") {
            return Err(Error::local("invalid_frame", "expected receipt"));
        }
        self.verify_custody(&reply, authority, from, mail)?;
        Ok(reply.without_keys(&["req"])?)
    }
}

/// One line-oriented ACP stream tunneled through the home peer's `peer.sock`.
pub struct AcpStream {
    raw: RawStream,
    peer: Option<String>,
}

impl AcpStream {
    /// The authenticated remote peer daemon id, when known.
    pub fn peer(&self) -> Option<&str> {
        self.peer.as_deref()
    }

    /// Receive the next ACP line (without its trailing newline), or `None` at close.
    pub async fn next_line(&self) -> Result<Option<String>> {
        loop {
            let Some(frame) = self.raw.next().await else {
                return Ok(None);
            };
            let frame = frame_to_result(frame?)?;
            match frame.get("type").and_then(Value::as_str) {
                Some("acp_data") => {
                    let data = frame
                        .get("data")
                        .and_then(Value::as_str)
                        .ok_or_else(|| Error::local("invalid_frame", "acp_data lacks data"))?;
                    return Ok(Some(data.to_string()));
                }
                Some("acp_closed") | Some("acp_close") => return Ok(None),
                Some("acp_opened") | Some("acp_serving") => continue,
                _ => {
                    return Err(Error::local(
                        "invalid_frame",
                        "unexpected frame on ACP stream",
                    ));
                }
            }
        }
    }

    /// Send one ACP line to the peer; the home peer appends the newline.
    pub async fn send_line(&self, line: &str) -> Result<()> {
        self.raw
            .send(obj(vec![
                ("data", Value::str(line)),
                ("type", Value::str("acp_data")),
            ]))
            .await
    }

    /// Half-close the outbound side of this ACP stream.
    pub async fn close(&self) -> Result<()> {
        self.raw
            .send(obj(vec![("type", Value::str("acp_close"))]))
            .await
    }
}

/// One inbound ACP stream offered by the home peer.
#[derive(Debug, Clone)]
pub struct IncomingAcp {
    pub peer: String,
    pub stream: u64,
}

/// Subscription to inbound ACP streams routed to this home client.
pub struct AcpServe {
    raw: RawStream,
    ipc: Arc<Ipc>,
}

impl AcpServe {
    /// Wait for the next inbound ACP stream from an admitted remote peer.
    pub async fn next_incoming(&mut self) -> Result<Option<IncomingAcp>> {
        loop {
            let Some(frame) = self.raw.next().await else {
                return Ok(None);
            };
            let frame = frame_to_result(frame?)?;
            match frame.get("type").and_then(Value::as_str) {
                Some("acp_incoming") => {
                    let peer = frame
                        .get("peer")
                        .and_then(Value::as_str)
                        .ok_or_else(|| Error::local("invalid_frame", "acp_incoming lacks peer"))?
                        .to_string();
                    let stream = frame.get("stream").and_then(Value::as_u64).ok_or_else(|| {
                        Error::local("invalid_frame", "acp_incoming lacks stream")
                    })?;
                    return Ok(Some(IncomingAcp { peer, stream }));
                }
                Some("acp_serving") | Some("acp_closed") => continue,
                _ => {
                    return Err(Error::local(
                        "invalid_frame",
                        "unexpected frame on ACP serve subscription",
                    ));
                }
            }
        }
    }

    /// Accept one inbound stream offered by [`Self::next_incoming`].
    pub async fn accept(&self, stream: u64) -> Result<AcpStream> {
        let raw = self
            .ipc
            .open_stream(obj(vec![
                ("stream", Value::Int(stream as i64)),
                ("type", Value::str("acp_accept")),
            ]))
            .await?;
        let first = raw.next().await.ok_or_else(|| {
            Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "peer.sock closed before acp_opened",
            ))
        })??;
        let first = frame_to_result(first)?;
        if first.get("type").and_then(Value::as_str) != Some("acp_opened") {
            return Err(Error::local("invalid_frame", "expected acp_opened"));
        }
        let peer = first
            .get("peer")
            .and_then(Value::as_str)
            .map(str::to_string);
        Ok(AcpStream { raw, peer })
    }
}

impl Client {
    /// Open an ACP stream through the home peer to an admitted remote peer.
    pub async fn open_acp(&self, peer: &str) -> Result<AcpStream> {
        let raw = self
            .ipc
            .open_stream(obj(vec![
                ("peer", Value::str(peer)),
                ("type", Value::str("acp_open")),
            ]))
            .await?;
        let first = raw.next().await.ok_or_else(|| {
            Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "peer.sock closed before acp_opened",
            ))
        })??;
        let first = frame_to_result(first)?;
        if first.get("type").and_then(Value::as_str) != Some("acp_opened") {
            return Err(Error::local("invalid_frame", "expected acp_opened"));
        }
        let peer = first
            .get("peer")
            .and_then(Value::as_str)
            .map(str::to_string);
        Ok(AcpStream { raw, peer })
    }

    /// Subscribe to inbound ACP streams routed through the home peer.
    pub async fn serve_acp(&self) -> Result<AcpServe> {
        let raw = self
            .ipc
            .open_stream(obj(vec![("type", Value::str("acp_serve"))]))
            .await?;
        Ok(AcpServe {
            raw,
            ipc: self.ipc.clone(),
        })
    }
}
