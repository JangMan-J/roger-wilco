//! `clients/<id32>.redb`: pending outbound Mail/ops/joins, custody proofs,
//! locally stored deliveries with acknowledgment state, group/stream cursors,
//! and local file-transfer records (`implementation.md` §2.2).

use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use roger_wire::canon::{Value, canon_bytes, parse_json_value};
use roger_wire::hlc::next_hlc;
use roger_wire::sha256::sha256_hex;
use roger_wire::wire::now_unix_ms;
use std::io;
use std::path::Path;

pub(super) const CLIENT_META: TableDefinition<&str, &[u8]> = TableDefinition::new("CLIENT_META");
/// `(target_peer, order)` -> `C({blob_source,envelope_sha256,from,mail,send_frame})`.
const PENDING_SENDS: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("PENDING_SENDS");
/// `(from, mail)` -> `(target_peer, order)`.
const SEND_OUTBOX_INDEX: TableDefinition<(&str, &str), (&str, u64)> =
    TableDefinition::new("SEND_OUTBOX_INDEX");
/// `(from, mail)` -> `C({accepted_or_receipt,envelope_sha256,target_peer})`.
const SENT_PROOFS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("SENT_PROOFS");
/// `(host_peer, order)` -> `C({from,id,op_frame,request_sha256})`.
const PENDING_OPS: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("PENDING_OPS");
/// `(host, from, id)` -> `C({request_sha256,op_result,target_peer})`.
const OP_PROOFS: TableDefinition<(&str, &str, &str), &[u8]> = TableDefinition::new("OP_PROOFS");
/// `hlc` -> `C({join_record,target})`.
const PENDING_JOINS: TableDefinition<i64, &[u8]> = TableDefinition::new("PENDING_JOINS");
/// `seq` -> `C({ack_confirmed,delivery_frame,envelope_sha256})`.
const INBOX_LOCAL: TableDefinition<u64, &[u8]> = TableDefinition::new("INBOX_LOCAL");
/// `(from, mail)` -> `seq`.
const INBOX_DEDUP: TableDefinition<(&str, &str), u64> = TableDefinition::new("INBOX_DEDUP");
/// `(reader_key, group)` -> `C({last_article,missed_ranges})`.
const GROUP_CURSORS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("GROUP_CURSORS");
/// `stream_key` -> `C({after,filter,updated_ms})`.
const STREAM_CURSORS: TableDefinition<&str, &[u8]> = TableDefinition::new("STREAM_CURSORS");
/// `transfer_key` -> `C({bytes_done,created_ms,error,kind,result,state,total_bytes,updated_ms})`.
const TRANSFERS: TableDefinition<&str, &[u8]> = TableDefinition::new("TRANSFERS");

// Positions belong to transitions, not to the sorted set of task IDs.
// Retaining recent frames is independent of retaining the latest result.
const TRANSFER_EVENTS: TableDefinition<u64, (&str, &[u8])> =
    TableDefinition::new("TRANSFER_EVENTS");
const TRANSFER_HISTORY: u64 = 1024;

pub(super) const META_CHAIN: &str = "chain";
const META_NICK: &str = "nick";
const META_HLC_LAST: &str = "hlc_last";
const META_NEXT_OUT_ORDER: &str = "next_out_order";

fn db_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("client store: {e}"))
}

fn decode(bytes: &[u8]) -> io::Result<Value> {
    parse_json_value(std::str::from_utf8(bytes).map_err(db_err)?)
}

fn meta_i64(table: &impl ReadableTable<&'static str, &'static [u8]>, key: &str) -> io::Result<i64> {
    match table.get(key).map_err(db_err)? {
        Some(v) => Ok(i64::from_be_bytes(v.value().try_into().map_err(db_err)?)),
        None => Ok(0),
    }
}

/// A committed outbound submission awaiting a custody proof.
pub(crate) struct PendingSend {
    pub target: String,
    pub order: u64,
    pub from: String,
    pub mail: String,
    pub envelope_sha256: String,
    pub send_frame: Value,
}

/// Outcome of committing an outbound send into `clients/<id>.redb`.
pub(crate) enum CommitSend {
    Pending(PendingSend),
    Proven(Value),
}

/// Logical submission fingerprint independent of `hlc` and `auth`, so retrying
/// the same Mail ID with identical logical content reuses the committed intent
/// while reusing that ID for different content is refused as `conflict`.
fn send_content_sha256(send_frame: &Value) -> io::Result<String> {
    let mut pairs = Vec::new();
    for key in [
        "authority",
        "blob",
        "body",
        "claim",
        "from",
        "group",
        "headers",
        "kind",
        "mail",
        "to",
    ] {
        if let Some(v) = send_frame.get(key) {
            pairs.push((key.to_string(), v.clone()));
        }
    }
    Ok(sha256_hex(&canon_bytes(&Value::Obj(pairs))?))
}

/// A committed outbound `op` awaiting a decision proof.
pub(crate) struct PendingOp {
    pub host: String,
    pub order: u64,
    pub from: String,
    pub id: String,
    pub request_sha256: String,
    pub op_frame: Value,
}

pub(crate) struct ClientDb {
    pub(super) db: Database,
    // Drop redb before releasing the interprocess lock.
    _lock: Option<std::fs::File>,
}

impl ClientDb {
    pub fn existing(path: &Path) -> io::Result<Self> {
        Ok(Self {
            db: Database::open(path).map_err(db_err)?,
            _lock: None,
        })
    }

    pub fn acquire(path: &Path) -> io::Result<Self> {
        let lock = super::wait_lock(&path.with_extension("lock"))?;
        let db = Database::open(path).map_err(db_err)?;
        Ok(Self {
            db,
            _lock: Some(lock),
        })
    }

    pub fn nick(&self) -> io::Result<Option<String>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let meta = txn.open_table(CLIENT_META).map_err(db_err)?;
        meta.get(META_NICK)
            .map_err(db_err)?
            .map(|v| String::from_utf8(v.value().to_vec()).map_err(db_err))
            .transpose()
    }

    pub fn cache_nick(&self, nick: &str) -> io::Result<()> {
        if self.nick()?.as_deref() != Some(nick) {
            let txn = self.db.begin_write().map_err(db_err)?;
            txn.open_table(CLIENT_META)
                .map_err(db_err)?
                .insert(META_NICK, nick.as_bytes())
                .map_err(db_err)?;
            txn.commit().map_err(db_err)?;
        }
        Ok(())
    }

    pub fn open(path: &Path) -> io::Result<Self> {
        Self::initialize(Database::create(path).map_err(db_err)?)
    }

    pub(super) fn open_local(path: &Path) -> io::Result<Self> {
        // Local services may run N isolated databases in parallel.
        let db = Database::builder()
            .set_cache_size(16 << 20)
            .create(path)
            .map_err(db_err)?;
        Self::initialize(db)
    }

    fn initialize(db: Database) -> io::Result<Self> {
        let txn = db.begin_write().map_err(db_err)?;
        txn.open_table(CLIENT_META).map_err(db_err)?;
        txn.open_table(PENDING_SENDS).map_err(db_err)?;
        txn.open_table(SEND_OUTBOX_INDEX).map_err(db_err)?;
        txn.open_table(SENT_PROOFS).map_err(db_err)?;
        txn.open_table(PENDING_OPS).map_err(db_err)?;
        txn.open_table(OP_PROOFS).map_err(db_err)?;
        txn.open_table(PENDING_JOINS).map_err(db_err)?;
        txn.open_table(INBOX_LOCAL).map_err(db_err)?;
        txn.open_table(INBOX_DEDUP).map_err(db_err)?;
        txn.open_table(GROUP_CURSORS).map_err(db_err)?;
        txn.open_table(STREAM_CURSORS).map_err(db_err)?;
        {
            let current = txn.open_table(TRANSFERS).map_err(db_err)?;
            let mut events = txn.open_table(TRANSFER_EVENTS).map_err(db_err)?;
            if events.last().map_err(db_err)?.is_none() {
                // Upgrade the previous key-ordered snapshot at its old positions.
                for (index, row) in current.iter().map_err(db_err)?.enumerate() {
                    let (key, value) = row.map_err(db_err)?;
                    let pos = index as u64 + 1;
                    events
                        .insert(pos, (key.value(), value.value()))
                        .map_err(db_err)?;
                    if pos > TRANSFER_HISTORY {
                        events.remove(pos - TRANSFER_HISTORY).map_err(db_err)?;
                    }
                }
            }
        }
        txn.commit().map_err(db_err)?;
        Ok(Self { db, _lock: None })
    }

    pub fn tick_hlc(&self) -> io::Result<i64> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let hlc = {
            let mut meta = txn.open_table(CLIENT_META).map_err(db_err)?;
            let next = next_hlc(meta_i64(&meta, META_HLC_LAST)?, now_unix_ms()?, None)?;
            meta.insert(META_HLC_LAST, next.to_be_bytes().as_slice())
                .map_err(db_err)?;
            next
        };
        txn.commit().map_err(db_err)?;
        Ok(hlc)
    }

    pub fn save_chain(&self, chain_canon: &[u8]) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(CLIENT_META)
            .map_err(db_err)?
            .insert(META_CHAIN, chain_canon)
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    /// Commit a signed `rpp-join/1` record before submitting `join` (store before act).
    pub fn commit_pending_join(
        &self,
        target: &str,
        build: impl FnOnce(i64) -> io::Result<Value>,
    ) -> io::Result<(i64, Value)> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let (hlc, join_frame) = {
            let mut meta = txn.open_table(CLIENT_META).map_err(db_err)?;
            let hlc = next_hlc(meta_i64(&meta, META_HLC_LAST)?, now_unix_ms()?, None)?;
            let join_frame = build(hlc)?;
            let row = Value::obj(vec![
                ("join_record".into(), join_frame.clone()),
                ("target".into(), Value::str(target)),
            ]);
            txn.open_table(PENDING_JOINS)
                .map_err(db_err)?
                .insert(hlc, canon_bytes(&row)?.as_slice())
                .map_err(db_err)?;
            meta.insert(META_HLC_LAST, hlc.to_be_bytes().as_slice())
                .map_err(db_err)?;
            (hlc, join_frame)
        };
        txn.commit().map_err(db_err)?;
        Ok((hlc, join_frame))
    }

    pub fn clear_pending_join(&self, hlc: i64) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(PENDING_JOINS)
            .map_err(db_err)?
            .remove(hlc)
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    /// Sign and commit one outbound submission before it is first sent (store
    /// before act). `build` receives the send HLC and returns
    /// `(from, mail, envelope_sha256, send_frame)`. Retrying an existing Mail ID
    /// with identical logical content reuses the committed intent or returns its
    /// proven receipt; reusing that ID for different content is refused.
    pub fn commit_pending(
        &self,
        target: &str,
        build: impl FnOnce(i64) -> io::Result<(String, String, String, Value)>,
    ) -> io::Result<CommitSend> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let committed = {
            let mut meta = txn.open_table(CLIENT_META).map_err(db_err)?;
            let hlc = next_hlc(meta_i64(&meta, META_HLC_LAST)?, now_unix_ms()?, None)?;
            let order = u64::try_from(meta_i64(&meta, META_NEXT_OUT_ORDER)?).map_err(db_err)?;
            let (from, mail, envelope_sha256, send_frame) = build(hlc)?;
            let content_sha256 = send_content_sha256(&send_frame)?;
            let mut index = txn.open_table(SEND_OUTBOX_INDEX).map_err(db_err)?;
            let mut pending_tbl = txn.open_table(PENDING_SENDS).map_err(db_err)?;
            if let Some(existing_loc) = index.get((from.as_str(), mail.as_str())).map_err(db_err)? {
                let (prev_target, prev_order) = existing_loc.value();
                let prev_target = prev_target.to_string();
                if let Some(row) = pending_tbl
                    .get((prev_target.as_str(), prev_order))
                    .map_err(db_err)?
                {
                    let rec = decode(row.value())?;
                    let prev_frame = rec
                        .get("send_frame")
                        .cloned()
                        .ok_or_else(|| db_err("pending send lacks send_frame"))?;
                    let prev_content = match rec.get("content_sha256").and_then(Value::as_str) {
                        Some(s) => s.to_string(),
                        None => send_content_sha256(&prev_frame)?,
                    };
                    if prev_target == target && prev_content == content_sha256 {
                        let text = |k: &str| {
                            rec.get(k)
                                .and_then(Value::as_str)
                                .map(str::to_string)
                                .ok_or_else(|| db_err(format!("pending send lacks {k}")))
                        };
                        return Ok(CommitSend::Pending(PendingSend {
                            target: prev_target,
                            order: prev_order,
                            from: text("from")?,
                            mail: text("mail")?,
                            envelope_sha256: text("envelope_sha256")?,
                            send_frame: prev_frame,
                        }));
                    }
                }
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("Mail ID {mail:?} is already used by this sender"),
                ));
            }
            let proofs = txn.open_table(SENT_PROOFS).map_err(db_err)?;
            if let Some(row) = proofs.get((from.as_str(), mail.as_str())).map_err(db_err)? {
                let rec = decode(row.value())?;
                if rec.get("target_peer").and_then(Value::as_str) == Some(target)
                    && rec.get("content_sha256").and_then(Value::as_str)
                        == Some(content_sha256.as_str())
                    && let Some(proof) = rec.get("accepted_or_receipt").cloned()
                {
                    return Ok(CommitSend::Proven(proof));
                }
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("Mail ID {mail:?} is already used by this sender"),
                ));
            }
            drop(proofs);
            let record = Value::Obj(vec![
                (
                    "blob_source".to_string(),
                    send_frame
                        .get("blob")
                        .and_then(|b| b.get("root_sha256"))
                        .cloned()
                        .unwrap_or(Value::Null),
                ),
                ("content_sha256".to_string(), Value::str(content_sha256)),
                (
                    "envelope_sha256".to_string(),
                    Value::str(envelope_sha256.clone()),
                ),
                ("from".to_string(), Value::str(from.clone())),
                ("mail".to_string(), Value::str(mail.clone())),
                ("send_frame".to_string(), send_frame.clone()),
            ]);
            pending_tbl
                .insert((target, order), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            index
                .insert((from.as_str(), mail.as_str()), (target, order))
                .map_err(db_err)?;
            meta.insert(META_HLC_LAST, hlc.to_be_bytes().as_slice())
                .map_err(db_err)?;
            meta.insert(
                META_NEXT_OUT_ORDER,
                (order as i64 + 1).to_be_bytes().as_slice(),
            )
            .map_err(db_err)?;
            CommitSend::Pending(PendingSend {
                target: target.to_string(),
                order,
                from,
                mail,
                envelope_sha256,
                send_frame,
            })
        };
        txn.commit().map_err(db_err)?;
        Ok(committed)
    }

    pub fn pending_sends(&self) -> io::Result<Vec<PendingSend>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(PENDING_SENDS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            let (target, order) = key.value();
            let record = decode(value.value())?;
            let text = |k: &str| {
                record
                    .get(k)
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .ok_or_else(|| db_err(format!("pending send lacks {k}")))
            };
            out.push(PendingSend {
                target: target.to_string(),
                order,
                from: text("from")?,
                mail: text("mail")?,
                envelope_sha256: text("envelope_sha256")?,
                send_frame: record
                    .get("send_frame")
                    .cloned()
                    .ok_or_else(|| db_err("pending send lacks send_frame"))?,
            });
        }
        Ok(out)
    }

    /// Clear a pending submission only together with its verified proof.
    pub fn record_proof(&self, pending: &PendingSend, proof: &Value) -> io::Result<()> {
        let content_sha256 = send_content_sha256(&pending.send_frame)?;
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let record = Value::Obj(vec![
                ("accepted_or_receipt".to_string(), proof.clone()),
                ("content_sha256".to_string(), Value::str(content_sha256)),
                (
                    "envelope_sha256".to_string(),
                    Value::str(pending.envelope_sha256.clone()),
                ),
                (
                    "target_peer".to_string(),
                    Value::str(pending.target.clone()),
                ),
            ]);
            let id = (pending.from.as_str(), pending.mail.as_str());
            txn.open_table(SENT_PROOFS)
                .map_err(db_err)?
                .insert(id, canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            txn.open_table(SEND_OUTBOX_INDEX)
                .map_err(db_err)?
                .remove(id)
                .map_err(db_err)?;
            txn.open_table(PENDING_SENDS)
                .map_err(db_err)?
                .remove((pending.target.as_str(), pending.order))
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    /// Sign and commit one outbound `op` before it is first sent (store before act).
    pub fn commit_pending_op(
        &self,
        host: &str,
        build: impl FnOnce() -> io::Result<(String, String, String, Value)>,
    ) -> io::Result<PendingOp> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let pending = {
            let mut meta = txn.open_table(CLIENT_META).map_err(db_err)?;
            let order = u64::try_from(meta_i64(&meta, META_NEXT_OUT_ORDER)?).map_err(db_err)?;
            let (from, id, request_sha256, op_frame) = build()?;
            let proofs = txn.open_table(OP_PROOFS).map_err(db_err)?;
            if let Some(prior) = proofs
                .get((host, from.as_str(), id.as_str()))
                .map_err(db_err)?
                && decode(prior.value())?
                    .get("request_sha256")
                    .and_then(Value::as_str)
                    != Some(&request_sha256)
            {
                return Err(io::Error::new(
                    io::ErrorKind::AlreadyExists,
                    format!("op ID {id:?} is already proven by this actor"),
                ));
            }
            drop(proofs);
            let mut pending_tbl = txn.open_table(PENDING_OPS).map_err(db_err)?;
            for entry in pending_tbl
                .range((host, 0)..=(host, u64::MAX))
                .map_err(db_err)?
            {
                let (key, value) = entry.map_err(db_err)?;
                let rec = decode(value.value())?;
                if rec.get("from").and_then(Value::as_str) == Some(from.as_str())
                    && rec.get("id").and_then(Value::as_str) == Some(id.as_str())
                {
                    if rec.get("request_sha256").and_then(Value::as_str)
                        == Some(request_sha256.as_str())
                    {
                        return Ok(PendingOp {
                            host: host.to_string(),
                            order: key.value().1,
                            from,
                            id,
                            request_sha256,
                            op_frame: rec
                                .get("op_frame")
                                .cloned()
                                .ok_or_else(|| db_err("pending op lacks op_frame"))?,
                        });
                    }
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        format!("op ID {id:?} is already pending with different content"),
                    ));
                }
            }
            let record = Value::Obj(vec![
                ("from".to_string(), Value::str(from.clone())),
                ("id".to_string(), Value::str(id.clone())),
                (
                    "request_sha256".to_string(),
                    Value::str(request_sha256.clone()),
                ),
                ("op_frame".to_string(), op_frame.clone()),
            ]);
            pending_tbl
                .insert((host, order), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            meta.insert(
                META_NEXT_OUT_ORDER,
                (order as i64 + 1).to_be_bytes().as_slice(),
            )
            .map_err(db_err)?;
            PendingOp {
                host: host.to_string(),
                order,
                from,
                id,
                request_sha256,
                op_frame,
            }
        };
        txn.commit().map_err(db_err)?;
        Ok(pending)
    }

    pub fn pending_ops(&self) -> io::Result<Vec<PendingOp>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(PENDING_OPS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            let (host, order) = key.value();
            let record = decode(value.value())?;
            let text = |k: &str| {
                record
                    .get(k)
                    .and_then(Value::as_str)
                    .map(str::to_string)
                    .ok_or_else(|| db_err(format!("pending op lacks {k}")))
            };
            out.push(PendingOp {
                host: host.to_string(),
                order,
                from: text("from")?,
                id: text("id")?,
                request_sha256: text("request_sha256")?,
                op_frame: record
                    .get("op_frame")
                    .cloned()
                    .ok_or_else(|| db_err("pending op lacks op_frame"))?,
            });
        }
        Ok(out)
    }

    /// Clear a pending `op` only together with its verified decision proof.
    pub fn record_op_proof(&self, pending: &PendingOp, proof: &Value) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let record = Value::Obj(vec![
                ("op_result".to_string(), proof.clone()),
                ("request_sha256".into(), Value::str(&pending.request_sha256)),
                ("target_peer".to_string(), Value::str(pending.host.clone())),
            ]);
            txn.open_table(OP_PROOFS)
                .map_err(db_err)?
                .insert(
                    (
                        pending.host.as_str(),
                        pending.from.as_str(),
                        pending.id.as_str(),
                    ),
                    canon_bytes(&record)?.as_slice(),
                )
                .map_err(db_err)?;
            txn.open_table(PENDING_OPS)
                .map_err(db_err)?
                .remove((pending.host.as_str(), pending.order))
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    /// Store a verified delivery before acknowledging it. Returns `false` when
    /// this Mail is already stored (at any sequence).
    pub fn store_delivery(
        &self,
        seq: u64,
        from: &str,
        mail: &str,
        envelope_sha256: &str,
        delivery: &Value,
    ) -> io::Result<bool> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let fresh = {
            let mut dedup = txn.open_table(INBOX_DEDUP).map_err(db_err)?;
            let mut inbox = txn.open_table(INBOX_LOCAL).map_err(db_err)?;
            if dedup.get((from, mail)).map_err(db_err)?.is_some()
                || inbox.get(seq).map_err(db_err)?.is_some()
            {
                false
            } else {
                let record = Value::Obj(vec![
                    ("ack_confirmed".to_string(), Value::Bool(false)),
                    ("delivery_frame".to_string(), delivery.clone()),
                    ("envelope_sha256".to_string(), Value::str(envelope_sha256)),
                ]);
                inbox
                    .insert(seq, canon_bytes(&record)?.as_slice())
                    .map_err(db_err)?;
                dedup.insert((from, mail), seq).map_err(db_err)?;
                true
            }
        };
        txn.commit().map_err(db_err)?;
        Ok(fresh)
    }

    pub fn ack_gap(&self, group: &str, from: u64, through: u64) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut cursors = txn.open_table(GROUP_CURSORS).map_err(db_err)?;
            let key = ("default", group);
            let prev = cursors
                .get(key)
                .map_err(db_err)?
                .map(|r| decode(r.value()))
                .transpose()?
                .unwrap_or(Value::Null);
            let last = prev
                .get("last_article")
                .and_then(Value::as_u64)
                .unwrap_or_default();
            if through <= last {
                return Ok(());
            }
            if from > last + 1 {
                return Err(db_err("gap does not cover the next unread article"));
            }
            let mut missed = prev
                .get("missed_ranges")
                .and_then(Value::as_arr)
                .unwrap_or_default()
                .to_vec();
            missed.push(Value::Arr(vec![
                Value::Int((last + 1) as i64),
                Value::Int(through as i64),
            ]));
            let next = Value::obj(vec![
                ("last_article".into(), Value::Int(through as i64)),
                ("missed_ranges".into(), Value::Arr(missed)),
            ]);
            cursors
                .insert(key, canon_bytes(&next)?.as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    pub fn inbox(&self) -> io::Result<Vec<(u64, bool, Value)>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(INBOX_LOCAL).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            let record = decode(value.value())?;
            out.push((
                key.value(),
                record.get("ack_confirmed").and_then(Value::as_bool) == Some(true),
                record
                    .get("delivery_frame")
                    .cloned()
                    .ok_or_else(|| db_err("stored delivery lacks its frame"))?,
            ));
        }
        Ok(out)
    }

    pub fn confirm_acks(&self, first: u64, through: u64) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut table = txn.open_table(INBOX_LOCAL).map_err(db_err)?;
            let mut updates = Vec::new();
            for entry in table.range(first..=through).map_err(db_err)? {
                let (key, value) = entry.map_err(db_err)?;
                let Value::Obj(mut pairs) = decode(value.value())? else {
                    return Err(db_err("stored delivery is not an object"));
                };
                for (k, v) in &mut pairs {
                    if k == "ack_confirmed" {
                        *v = Value::Bool(true);
                    }
                }
                updates.push((key.value(), Value::Obj(pairs)));
            }
            for (seq, record) in updates {
                table
                    .insert(seq, canon_bytes(&record)?.as_slice())
                    .map_err(db_err)?;
            }
        }
        txn.commit().map_err(db_err)
    }

    pub fn save_stream_cursor(
        &self,
        stream_key: &str,
        after: u64,
        filter: &Value,
    ) -> io::Result<()> {
        let record = Value::obj(vec![
            ("after".into(), Value::Int(after as i64)),
            ("filter".into(), filter.clone()),
            ("updated_ms".into(), Value::Int(now_unix_ms()?)),
        ]);
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(STREAM_CURSORS)
            .map_err(db_err)?
            .insert(stream_key, canon_bytes(&record)?.as_slice())
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    pub fn load_stream_cursor(&self, stream_key: &str) -> io::Result<Option<(u64, Value)>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(STREAM_CURSORS).map_err(db_err)?;
        let Some(row) = table.get(stream_key).map_err(db_err)? else {
            return Ok(None);
        };
        let rec = decode(row.value())?;
        let after = rec
            .get("after")
            .and_then(Value::as_u64)
            .ok_or_else(|| db_err("stream cursor lacks after"))?;
        let filter = rec.get("filter").cloned().unwrap_or(Value::Null);
        Ok(Some((after, filter)))
    }

    pub fn put_transfer(&self, transfer_key: &str, record: &Value) -> io::Result<u64> {
        let bytes = canon_bytes(record)?;
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(TRANSFERS)
            .map_err(db_err)?
            .insert(transfer_key, bytes.as_slice())
            .map_err(db_err)?;
        let pos = {
            let mut events = txn.open_table(TRANSFER_EVENTS).map_err(db_err)?;
            let pos = events
                .last()
                .map_err(db_err)?
                .map_or(1, |(p, _)| p.value() + 1);
            events
                .insert(pos, (transfer_key, bytes.as_slice()))
                .map_err(db_err)?;
            if pos > TRANSFER_HISTORY {
                events.remove(pos - TRANSFER_HISTORY).map_err(db_err)?;
            }
            pos
        };
        txn.commit().map_err(db_err)?;
        Ok(pos)
    }

    /// Pin the retention floor, initial lookback and high-water mark to one snapshot.
    pub fn transfer_window(
        &self,
        after: Option<u64>,
        lookback_ms: Option<i64>,
    ) -> io::Result<crate::FollowActive> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let events = txn.open_table(TRANSFER_EVENTS).map_err(db_err)?;
        let watermark = events.last().map_err(db_err)?.map_or(0, |(p, _)| p.value());
        let floor = watermark.saturating_sub(TRANSFER_HISTORY);
        let mut start = after.unwrap_or(watermark);
        if let (None, Some(age)) = (after, lookback_ms) {
            let cutoff = now_unix_ms()?.saturating_sub(age);
            for row in events.iter().map_err(db_err)? {
                let (position, event) = row.map_err(db_err)?;
                let record = decode(event.value().1)?;
                if record
                    .get("updated_ms")
                    .and_then(Value::as_i64)
                    .is_some_and(|ms| ms >= cutoff)
                {
                    start = position.value() - 1;
                    break;
                }
            }
        }
        Ok(crate::FollowActive {
            after: start.max(floor),
            watermark,
            truncated: start < floor || (after.is_none() && floor > 0 && start == floor),
        })
    }

    pub fn transfer_at(&self, pos: u64) -> io::Result<(String, Value)> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(TRANSFER_EVENTS).map_err(db_err)?;
        let row = table
            .get(pos)
            .map_err(db_err)?
            .ok_or_else(|| db_err("transfer history pruned; resume from last cursor"))?;
        let (key, bytes) = row.value();
        Ok((key.to_owned(), decode(bytes)?))
    }

    pub fn get_transfer(&self, transfer_key: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(TRANSFERS).map_err(db_err)?;
        table
            .get(transfer_key)
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    pub fn list_transfers(&self) -> io::Result<Vec<(String, Value)>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(TRANSFERS).map_err(db_err)?;
        let mut out = Vec::new();
        for row in table.iter().map_err(db_err)? {
            let (k, v) = row.map_err(db_err)?;
            out.push((k.value().to_string(), decode(v.value())?));
        }
        Ok(out)
    }
}
