//! Embeddable Roger participant client over the home peer's `0600` `peer.sock`.
//!
//! Every mutation commits locally before acting: an outbound Mail is signed and
//! stored in `clients/<id32>.redb` before its first send and cleared only with a
//! verified custody proof; a delivery is verified and stored before its `ack`.

mod client_db;
mod ipc_client;

use client_db::{ClientDb, PendingOp, PendingSend};
use ipc_client::{Greeted, Ipc, obj};
use roger_crypto::ed25519_strict::{b64_encode, fill_os_random};
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use roger_crypto::sig::{
    article_signing_input, mail_signing_input, op_signing_input, sign_mail, verify_authority_sig,
    verify_mail, verify_op_result,
};
use roger_wire::blob::{BlobFiles, Descriptor};
use roger_wire::canon::{Value, headers_to_value};
use roger_wire::sha256::{hex_decode_fixed, hex_encode};
use roger_wire::wire::{MAX_INLINE_BODY_BYTES, validate_group_name};
use std::fmt;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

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

    fn local(code: &str, reason: impl Into<String>) -> Self {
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
pub use roger_crypto::sig::MailClaimRef;
pub enum Destination<'a> {
    Direct(&'a str),
    Group(&'a str),
}
pub enum Payload<'a> {
    Body(&'a str),
    File(&'a Path),
    Blob(&'a str),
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

impl Delivery {
    pub fn body(&self) -> Option<&str> {
        self.record.get("body").and_then(Value::as_str)
    }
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
    identity: SecretIdentity,
    home: KeyChain,
    db: ClientDb,
    ipc: tokio::sync::Mutex<Ipc>,
    peer_files: BlobFiles,
    local_files: BlobFiles,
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
    /// Create a new client identity homed at the daemon behind `socket` and
    /// enroll it.
    pub async fn create(data_dir: &Path, socket: &Path) -> Result<Self> {
        let greeted = Greeted::connect(socket).await?;
        let identity = SecretIdentity::create_client(greeted.home.id32())?;
        let (key, lock, db) = client_paths(data_dir, identity.id32());
        std::fs::create_dir_all(data_dir.join("clients"))?;
        let lock = lock_file(&lock)?;
        identity.save_0600(&key)?;
        Self::finish(identity, greeted, lock, &db).await
    }

    /// Open an existing client identity `id`.
    pub async fn open(data_dir: &Path, socket: &Path, id: &str) -> Result<Self> {
        let (key, lock, db) = client_paths(data_dir, id);
        let lock = lock_file(&lock)?;
        let identity = SecretIdentity::load(&key)?;
        let greeted = Greeted::connect(socket).await?;
        Self::finish(identity, greeted, lock, &db).await
    }

    async fn finish(
        identity: SecretIdentity,
        greeted: Greeted,
        lock: File,
        db: &Path,
    ) -> Result<Self> {
        if identity.chain().home_peer() != Some(greeted.home.id32()) {
            return Err(Error::local(
                "unauthorized",
                "peer.sock is served by a daemon other than this identity's home peer",
            ));
        }
        let home = greeted.home.clone();
        let db = ClientDb::open(db)?;
        let mut ipc = greeted.authenticate(&identity).await?;
        // The daemon admits requests only after verifying the greeting; a
        // status round trip surfaces a refusal here rather than on first use.
        let status = ipc
            .request(obj(vec![("type", Value::str("status"))]))
            .await?;
        let peer_files = BlobFiles(PathBuf::from(reply_str(&status, "blob_dir")?));
        let local_files = BlobFiles(peer_files.0.join("local").join(identity.id32()));
        Ok(Self {
            peer_files,
            local_files,
            identity,
            home,
            db,
            ipc: tokio::sync::Mutex::new(ipc),
            _lock: lock,
        })
    }

    pub fn id(&self) -> &str {
        self.identity.id32()
    }

    pub fn home_peer(&self) -> &str {
        self.home.id32()
    }

    async fn request(&self, frame: Value) -> Result<Value> {
        self.ipc.lock().await.request(frame).await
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
        Ok(self
            .prepare_signed(
                Destination::Direct(to),
                Payload::Body(body),
                mail,
                headers,
                None,
            )
            .await?
            .mail)
    }

    pub async fn send(
        &self,
        dest: Destination<'_>,
        payload: Payload<'_>,
        mail: Option<&str>,
        headers: &[(String, String)],
        claim: Option<&MailClaimRef>,
    ) -> Result<Value> {
        let pending = self
            .prepare_signed(dest, payload, mail, headers, claim)
            .await?;
        self.submit(&pending).await
    }
    async fn prepare_signed(
        &self,
        dest: Destination<'_>,
        payload: Payload<'_>,
        mail: Option<&str>,
        headers: &[(String, String)],
        claim: Option<&MailClaimRef>,
    ) -> Result<PendingSend> {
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
        let payload = match payload {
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
        };
        let mail = match mail {
            Some(m) => m.to_string(),
            None => random_mail_id()?,
        };
        let pending = self.db.commit_pending(&authority, |hlc| {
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
        Ok(pending)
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
        let hash = hex_decode_fixed(root)?;
        if let Ok(d) = self.local_files.descriptor(&hash) {
            return Ok(d);
        }
        let ready = self
            .request(obj(vec![
                ("type", Value::str("blob_fetch")),
                ("root_sha256", Value::str(root)),
            ]))
            .await?;
        let d = Descriptor::parse(
            ready
                .get("blob")
                .ok_or_else(|| Error::local("invalid_frame", "missing descriptor"))?,
        )?;
        if d.root != hash {
            return Err(Error::local("invalid_frame", "wrong blob root"));
        }
        // blob_ready is sent after the daemon has cloned the verified chunks
        // into this client's directory under its transfer lease.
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
        let d = self.blob(root).await?;
        let files = self.local_files.clone();
        let path = path.to_owned();
        Ok(tokio::task::spawn_blocking(move || files.export(&d, &path))
            .await
            .map_err(io::Error::other)??)
    }
    pub async fn read_blob(&self, root: &str, offset: u64, len: usize) -> Result<Vec<u8>> {
        let d = self.blob(root).await?;
        let files = self.local_files.clone();
        Ok(
            tokio::task::spawn_blocking(move || files.slice(&d, offset, len))
                .await
                .map_err(io::Error::other)??,
        )
    }

    /// Sign, store, then send a direct body Mail; returns the verified
    /// `accepted` proof.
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
                // The home peer took spool custody; the target proof is still
                // pending, so PENDING_SENDS stays intact until it arrives.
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
        let fields = ttl_ms
            .map(|n| vec![("ttl_ms".into(), Value::Int(n))])
            .unwrap_or_default();
        self.submit_op(host, "offer", id, fields).await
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

    /// Sign, store, then post to a concrete group at its owner. Bodies over
    /// 16,384 bytes travel as a blob.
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
        self.request(obj(vec![
            ("address", Value::str(self.id())),
            ("pattern", Value::str(pattern)),
            ("type", Value::str("subscribe")),
        ]))
        .await
    }

    pub async fn unsubscribe(&self, pattern: &str) -> Result<Value> {
        self.request(obj(vec![
            ("address", Value::str(self.id())),
            ("pattern", Value::str(pattern)),
            ("type", Value::str("unsubscribe")),
        ]))
        .await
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
        let number = |k| gap.get(k).and_then(Value::as_u64).ok_or_else(bad);
        if chain.id32() != validate_group_name(group)?
            || reply_str(gap, "group")? != group
            || number("through_article")? != through
        {
            return Err(bad());
        }
        let from = number("from_article")?;
        let input =
            roger_crypto::sig::gap_signing_input(group, from, through, number("hlc")? as i64)?;
        chain.verify_sig_at(
            number("owner_signer_key_seq")?,
            &input,
            &roger_crypto::ed25519_strict::b64_decode_fixed(reply_str(gap, "owner_sig")?)?,
        )?;
        self.db.ack_gap(group, from, through)?;
        Ok(reply)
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
        self.request(obj(pairs)).await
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
            verify_placement(group, article, &envelope_sha256, item, &owner)?;
            out.push(Article {
                group: group.to_string(),
                article,
                from: chain.id32().to_string(),
                mail: reply_str(record, "mail")?.to_string(),
                envelope_sha256,
                record: record.clone(),
            });
        }
        Ok(out)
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
            messages.push(self.verify_delivery(item)?);
        }
        Ok(Page {
            messages,
            next_after: int("next_after")?,
            high_water: int("high_water")?,
            has_more: reply.get("has_more").and_then(Value::as_bool) == Some(true),
        })
    }

    fn verify_delivery(&self, item: &Value) -> Result<Delivery> {
        let bad = |why: &str| Error::local("invalid_frame", format!("delivery: {why}"));
        let record = item.get("mail").ok_or_else(|| bad("no mail"))?;
        let chain = KeyChain::from_value(item.get("chain").ok_or_else(|| bad("no chain"))?)?;
        if item.get("to").and_then(Value::as_str) != Some(self.id()) {
            return Err(bad("not delivered to this client"));
        }
        let (envelope_sha256, _) = verify_mail(record, &chain)?;
        let placement = match record.get("kind").and_then(Value::as_str) {
            Some("direct") if record.get("to").and_then(Value::as_str) == Some(self.id()) => None,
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

    /// Settle one stored delivery at the home peer.
    pub async fn ack(&self, seq: u64) -> Result<()> {
        self.ack_range(seq, seq).await
    }

    /// Settle `1..=through_seq` at once; every sequence in that prefix must be
    /// stored locally first.
    pub async fn ack_through(&self, through_seq: u64) -> Result<()> {
        self.ack_range(1, through_seq).await
    }

    async fn ack_range(&self, first: u64, through: u64) -> Result<()> {
        let stored: std::collections::BTreeSet<u64> = self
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
