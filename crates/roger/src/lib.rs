//! Embeddable Roger participant client over the home peer's `0600` `peer.sock`.
//!
//! Every mutation commits locally before acting: an outbound Mail is signed and
//! stored in `clients/<id32>.redb` before its first send and cleared only with a
//! verified custody proof; a delivery is verified and stored before its `ack`.

mod client_db;
mod ipc_client;

use client_db::{ClientDb, PendingSend};
use ipc_client::{Greeted, Ipc, obj};
use roger_crypto::ed25519_strict::fill_os_random;
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use roger_crypto::sig::{mail_signing_input, sign_mail, verify_authority_sig, verify_mail};
use roger_wire::canon::{Value, headers_to_value};
use roger_wire::sha256::hex_encode;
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

/// A verified mailbox delivery.
#[derive(Debug, Clone)]
pub struct Delivery {
    pub seq: u64,
    pub from: String,
    pub mail: String,
    pub envelope_sha256: String,
    pub settled: bool,
    /// The signed Mail record as delivered.
    pub record: Value,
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
        ipc.request(obj(vec![("type", Value::str("status"))]))
            .await?;
        Ok(Self {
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

    /// Sign and durably store a direct body Mail without sending it. Returns
    /// the Mail ID; [`Client::submit_pending`] delivers it.
    pub async fn prepare_body(
        &self,
        to: &str,
        mail: Option<&str>,
        headers: &[(String, String)],
        body: &str,
    ) -> Result<String> {
        let authority = self.resolve(to).await?;
        let mail = match mail {
            Some(m) => m.to_string(),
            None => random_mail_id()?,
        };
        let pending = self.db.commit_pending(&authority, |hlc| {
            let unsigned = obj(vec![
                ("body", Value::str(body)),
                ("from", Value::str(self.id())),
                ("headers", headers_to_value(headers)),
                ("hlc", Value::Int(hlc)),
                ("kind", Value::str("direct")),
                ("mail", Value::str(mail.clone())),
                ("to", Value::str(to)),
            ]);
            let record = sign_mail(&self.identity, &unsigned)?;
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
        Ok(pending.mail)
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
        let mail = self.prepare_body(to, mail, headers, body).await?;
        let pending = self
            .db
            .pending_sends()?
            .into_iter()
            .find(|p| p.mail == mail)
            .ok_or_else(|| Error::local("not_found", "prepared Mail vanished"))?;
        self.submit(&pending).await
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
        if reply.get("type").and_then(Value::as_str) != Some("accepted") {
            return Err(Error::local("invalid_frame", "expected accepted"));
        }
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
        if record.get("kind").and_then(Value::as_str) != Some("direct")
            || record.get("to").and_then(Value::as_str) != Some(self.id())
        {
            return Err(bad("not direct Mail addressed to this client"));
        }
        let (envelope_sha256, _) = verify_mail(record, &chain)?;
        Ok(Delivery {
            seq: item
                .get("seq")
                .and_then(Value::as_u64)
                .ok_or_else(|| bad("no seq"))?,
            from: chain.id32().to_string(),
            mail: reply_str(record, "mail")?.to_string(),
            envelope_sha256,
            settled: item.get("settled").and_then(Value::as_bool) == Some(true),
            record: record.clone(),
        })
    }

    /// Durably store a verified delivery (idempotent per Mail identity).
    pub fn store(&self, delivery: &Delivery) -> Result<bool> {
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
