//! `peer.redb` admission, enrollment and pin tables (`implementation.md` §2.1).
//! Structured values are stored as canonical `C(x)` bytes.

use redb::{Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition};
use roger_crypto::keychain::KeyChain;
use roger_wire::canon::{Value, canon_bytes, parse_json_value};
use std::io;
use std::path::Path;

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("META");
const ADMITTED_PEERS: TableDefinition<&str, &[u8]> = TableDefinition::new("ADMITTED_PEERS");
const ENROLLED_CLIENTS: TableDefinition<&str, &[u8]> = TableDefinition::new("ENROLLED_CLIENTS");
const PINS: TableDefinition<&str, &[u8]> = TableDefinition::new("PINS");
/// Signed `rpp-join/1` records committed before dialing (`protocol.md` §1), keyed by
/// `hex(H(signing input))`.
const JOIN_RECORDS: TableDefinition<&str, &[u8]> = TableDefinition::new("JOIN_RECORDS");
/// `(from, mail)` -> `C({accepted_hlc,accepted_reply,envelope,envelope_sha256})`.
const ENVELOPES: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("ENVELOPES");
/// `(client, seq)` -> `C({from,mail,settled_hlc})`.
const MAILBOX_QUEUE: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("MAILBOX_QUEUE");
/// `(client, from, mail)` -> `seq`.
const MAILBOX_DEDUP: TableDefinition<(&str, &str, &str), u64> =
    TableDefinition::new("MAILBOX_DEDUP");
/// `(from, mail, recipient)` -> `settled_hlc`.
const SETTLEMENTS: TableDefinition<(&str, &str, &str), i64> = TableDefinition::new("SETTLEMENTS");
/// `group` -> `C({high_water,head_seq,keep_last,ttl_ms,retired,pruned_through})`.
const GROUPS: TableDefinition<&str, &[u8]> = TableDefinition::new("GROUPS");
/// `(group, article)` -> `C({envelope,envelope_sha256,owner_sig,owner_signer_key_seq})`.
const ARTICLES: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("ARTICLES");
/// `owner_id32` -> `C({article,board,envelope,owner_sig,owner_signer_key_seq,group_owner_chain})`.
const PEER_BOARDS: TableDefinition<&str, &[u8]> = TableDefinition::new("PEER_BOARDS");
/// `(target_peer, order)` -> `C({envelope_sha256,from,mail,send_frame})`.
const ORIGIN_OUTBOX_SENDS: TableDefinition<(&str, u64), &[u8]> =
    TableDefinition::new("ORIGIN_OUTBOX_SENDS");
/// `(host_peer, order)` -> `C({from,id,op_frame,request_sha256})`.
const ORIGIN_OUTBOX_OPS: TableDefinition<(&str, u64), &[u8]> =
    TableDefinition::new("ORIGIN_OUTBOX_OPS");
/// `(kind, from, id_or_mail)` -> `C({proof_frame,target_peer})`.
const ORIGIN_PROOFS: TableDefinition<(&str, &str, &str), &[u8]> =
    TableDefinition::new("ORIGIN_PROOFS");
/// `(from, id)` -> `C({request_sha256,op_result,status})` (op idempotency).
const OPS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("OPS");
/// `(issuer, offer)` -> `C({state,ttl_ms,open_at_ms})` (offer state; S7 refines).
const OFFERS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("OFFERS");
/// `target_peer` -> next spool order.
const META_NEXT_SPOOL_ORDER: &str = "next_spool_order";

/// Maximum settlements in one `receipt` page (`protocol.md` §3).
pub const RECEIPT_PAGE: usize = 1_000;

const META_SELF_CHAIN: &str = "self_chain";
const META_OWNER_CHAIN: &str = "owner_chain";
const META_HLC_LAST: &str = "hlc_last";
const META_LAST_LEAVE_HLC: &str = "last_leave_hlc";
const META_NEXT_SLOT: &str = "next_slot";

pub(crate) fn db_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("peer.redb: {e}"))
}

pub(crate) fn decode(bytes: &[u8]) -> io::Result<Value> {
    let text = std::str::from_utf8(bytes).map_err(db_err)?;
    parse_json_value(text)
}

fn i64_bytes(v: i64) -> [u8; 8] {
    v.to_be_bytes()
}

fn bytes_i64(b: &[u8]) -> io::Result<i64> {
    Ok(i64::from_be_bytes(b.try_into().map_err(db_err)?))
}

/// Merge `seen` into the stored pin for its `id32`, rejecting forks and live rollbacks.
fn merge_pin(table: &mut redb::Table<&str, &[u8]>, seen: &KeyChain) -> io::Result<KeyChain> {
    let merged = match table.get(seen.id32()).map_err(db_err)? {
        Some(stored) => {
            let pinned = KeyChain::from_canon_bytes(stored.value())?;
            seen.verify_against_pin(&pinned, true)
                .map_err(|e| io::Error::new(io::ErrorKind::PermissionDenied, e.to_string()))?
        }
        None => seen.clone(),
    };
    table
        .insert(merged.id32(), merged.to_canon_bytes()?.as_slice())
        .map_err(db_err)?;
    Ok(merged)
}

pub struct PeerDb {
    pub(crate) db: Database,
}

impl PeerDb {
    pub fn open(path: &Path) -> io::Result<Self> {
        let db = Database::create(path).map_err(db_err)?;
        let txn = db.begin_write().map_err(db_err)?;
        for def in [META, ADMITTED_PEERS, ENROLLED_CLIENTS, PINS, JOIN_RECORDS] {
            txn.open_table(def).map_err(db_err)?;
        }
        crate::blob_store::init(&txn)?;
        txn.open_table(ENVELOPES).map_err(db_err)?;
        txn.open_table(MAILBOX_QUEUE).map_err(db_err)?;
        txn.open_table(MAILBOX_DEDUP).map_err(db_err)?;
        txn.open_table(SETTLEMENTS).map_err(db_err)?;
        for def in [GROUPS, PEER_BOARDS] {
            txn.open_table(def).map_err(db_err)?;
        }
        for def in [OPS, OFFERS] {
            txn.open_table(def).map_err(db_err)?;
        }
        txn.open_table(ARTICLES).map_err(db_err)?;
        txn.open_table(ORIGIN_OUTBOX_SENDS).map_err(db_err)?;
        txn.open_table(ORIGIN_OUTBOX_OPS).map_err(db_err)?;
        txn.open_table(ORIGIN_PROOFS).map_err(db_err)?;
        txn.commit().map_err(db_err)?;
        Ok(Self { db })
    }

    fn meta(&self, key: &str) -> io::Result<Option<Vec<u8>>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(META).map_err(db_err)?;
        Ok(table.get(key).map_err(db_err)?.map(|v| v.value().to_vec()))
    }

    /// Record (or check) this daemon's own chain and owner chain; both are pinned.
    pub fn init_identity(&self, self_chain: &KeyChain, owner_chain: &KeyChain) -> io::Result<()> {
        if let Some(stored) = self.meta(META_SELF_CHAIN)? {
            let stored = KeyChain::from_canon_bytes(&stored)?;
            if stored.id32() != self_chain.id32() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "peer.key does not match the identity recorded in peer.redb",
                ));
            }
        }
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut meta = txn.open_table(META).map_err(db_err)?;
            let mut pins = txn.open_table(PINS).map_err(db_err)?;
            let self_chain = merge_pin(&mut pins, self_chain)?;
            let owner_chain = merge_pin(&mut pins, owner_chain)?;
            meta.insert(META_SELF_CHAIN, self_chain.to_canon_bytes()?.as_slice())
                .map_err(db_err)?;
            meta.insert(META_OWNER_CHAIN, owner_chain.to_canon_bytes()?.as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    pub fn hlc_last(&self) -> io::Result<i64> {
        self.meta(META_HLC_LAST)?.map_or(Ok(0), |b| bytes_i64(&b))
    }

    /// Allocate the next monotonic, never-reused pass slot (starting at 1).
    pub fn allocate_slot(&self) -> io::Result<u64> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let slot = {
            let mut meta = txn.open_table(META).map_err(db_err)?;
            let next = match meta.get(META_NEXT_SLOT).map_err(db_err)? {
                Some(v) => bytes_i64(v.value())?,
                None => 1,
            };
            meta.insert(META_NEXT_SLOT, i64_bytes(next + 1).as_slice())
                .map_err(db_err)?;
            next
        };
        txn.commit().map_err(db_err)?;
        u64::try_from(slot).map_err(db_err)
    }

    pub fn pin(&self, id32: &str) -> io::Result<Option<KeyChain>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(PINS).map_err(db_err)?;
        table
            .get(id32)
            .map_err(db_err)?
            .map(|v| KeyChain::from_canon_bytes(v.value()))
            .transpose()
    }

    /// Merge a live chain into its pin (owner sessions, re-greeting peers).
    pub fn update_pin(&self, chain: &KeyChain) -> io::Result<KeyChain> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let merged = {
            let mut pins = txn.open_table(PINS).map_err(db_err)?;
            merge_pin(&mut pins, chain)?
        };
        txn.commit().map_err(db_err)?;
        Ok(merged)
    }

    pub fn admitted_peers(&self) -> io::Result<Vec<String>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ADMITTED_PEERS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (k, _) = entry.map_err(db_err)?;
            out.push(k.value().to_string());
        }
        Ok(out)
    }

    pub fn admitted_count(&self) -> io::Result<u64> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ADMITTED_PEERS).map_err(db_err)?;
        table.len().map_err(db_err)
    }

    pub fn admission(&self, peer: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ADMITTED_PEERS).map_err(db_err)?;
        table
            .get(peer)
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    /// Commit a mutual-admission entry and the peer's and owner's verified chains
    /// in one write transaction (idempotent for an existing pin).
    pub fn commit_admission(
        &self,
        peer_chain: &KeyChain,
        owner_chain: &KeyChain,
        endpoint: &str,
        hlc: i64,
    ) -> io::Result<()> {
        let record = Value::obj(vec![
            ("admitted_hlc".to_string(), Value::Int(hlc)),
            ("endpoint".to_string(), Value::str(endpoint)),
            ("peer".to_string(), Value::str(peer_chain.id32())),
        ]);
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut pins = txn.open_table(PINS).map_err(db_err)?;
            merge_pin(&mut pins, peer_chain)?;
            merge_pin(&mut pins, owner_chain)?;
            let mut peers = txn.open_table(ADMITTED_PEERS).map_err(db_err)?;
            peers
                .insert(peer_chain.id32(), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            let mut meta = txn.open_table(META).map_err(db_err)?;
            meta.insert(META_HLC_LAST, i64_bytes(hlc).as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    /// Enroll (or refresh the pin of) a home client; `ENROLLED_CLIENTS` starts
    /// `next_seq` at 1 and is never reset.
    pub fn enroll_client(&self, chain: &KeyChain, hlc: i64) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut pins = txn.open_table(PINS).map_err(db_err)?;
            merge_pin(&mut pins, chain)?;
            let mut clients = txn.open_table(ENROLLED_CLIENTS).map_err(db_err)?;
            if clients.get(chain.id32()).map_err(db_err)?.is_none() {
                let inception = chain.inception().to_value();
                let field = |k: &str| inception.get(k).cloned().unwrap_or(Value::Null);
                let record = Value::obj(vec![
                    ("enrolled_hlc".to_string(), Value::Int(hlc)),
                    ("next_pk_hash_0".to_string(), field("next_pk_hash_0")),
                    ("next_seq".to_string(), Value::Int(1)),
                    ("nick".to_string(), Value::Null),
                    ("pk_0".to_string(), field("pk_0")),
                ]);
                clients
                    .insert(chain.id32(), canon_bytes(&record)?.as_slice())
                    .map_err(db_err)?;
                let mut meta = txn.open_table(META).map_err(db_err)?;
                meta.insert(META_HLC_LAST, i64_bytes(hlc).as_slice())
                    .map_err(db_err)?;
            }
        }
        txn.commit().map_err(db_err)
    }

    pub fn is_enrolled(&self, client: &str) -> io::Result<bool> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ENROLLED_CLIENTS).map_err(db_err)?;
        Ok(table.get(client).map_err(db_err)?.is_some())
    }

    /// All enrolled home clients with their stored enrollment records.
    pub fn enrolled_clients(&self) -> io::Result<Vec<(String, Value)>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ENROLLED_CLIENTS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            out.push((key.value().to_string(), decode(value.value())?));
        }
        Ok(out)
    }

    /// All admitted peers with their admission records (endpoint, admitted_hlc).
    pub fn admitted_records(&self) -> io::Result<Vec<(String, Value)>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ADMITTED_PEERS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            out.push((key.value().to_string(), decode(value.value())?));
        }
        Ok(out)
    }

    /// Store a verified signed join record before dialing its target (store before act).
    pub fn commit_join_record(&self, key: &str, signed: &Value) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut joins = txn.open_table(JOIN_RECORDS).map_err(db_err)?;
            joins
                .insert(key, canon_bytes(signed)?.as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    /// Apply an owner-signed leave: require `hlc > last_leave_hlc`, remove one or
    /// all admissions and advance `last_leave_hlc` in one commit.
    pub fn apply_leave(&self, hlc: i64, target: Option<&str>) -> io::Result<Vec<String>> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let removed = {
            let mut meta = txn.open_table(META).map_err(db_err)?;
            let last = match meta.get(META_LAST_LEAVE_HLC).map_err(db_err)? {
                Some(v) => bytes_i64(v.value())?,
                None => -1,
            };
            if hlc <= last {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!("leave hlc {hlc} is not greater than last applied {last}"),
                ));
            }
            let mut peers = txn.open_table(ADMITTED_PEERS).map_err(db_err)?;
            let removed: Vec<String> = match target {
                Some(peer) => {
                    if peers.remove(peer).map_err(db_err)?.is_some() {
                        vec![peer.to_string()]
                    } else {
                        Vec::new()
                    }
                }
                None => {
                    let mut all = Vec::new();
                    for entry in peers.iter().map_err(db_err)? {
                        let (k, _) = entry.map_err(db_err)?;
                        all.push(k.value().to_string());
                    }
                    for peer in &all {
                        peers.remove(peer.as_str()).map_err(db_err)?;
                    }
                    all
                }
            };
            meta.insert(META_LAST_LEAVE_HLC, i64_bytes(hlc).as_slice())
                .map_err(db_err)?;
            removed
        };
        txn.commit().map_err(db_err)?;
        Ok(removed)
    }
}

/// One committed mailbox entry read by `pull`.
pub struct MailboxItem {
    pub seq: u64,
    pub from: String,
    pub envelope: Value,
    pub accepted_hlc: i64,
    pub settled: bool,
}

/// A page of settlements recorded for one Mail identity.
pub struct ReceiptPage {
    pub envelope_sha256: String,
    pub accepted_hlc: i64,
    pub settlements: Vec<(String, i64)>,
    pub has_more: bool,
}

/// Outcome of looking up a Mail identity before admitting a send.
pub enum Committed {
    /// Identical signed content: the stored `accepted` reply (without `req`).
    Same(Value),
    /// Different signed content at the same `(from, mail)`.
    Different,
    Unseen,
}

fn set_field(record: &Value, key: &str, value: Value) -> io::Result<Value> {
    let Value::Obj(mut pairs) = record.clone() else {
        return Err(db_err("stored record is not an object"));
    };
    match pairs.iter_mut().find(|(k, _)| k == key) {
        Some(slot) => slot.1 = value,
        None => pairs.push((key.to_string(), value)),
    }
    Ok(Value::Obj(pairs))
}

fn int_field(record: &Value, key: &str) -> io::Result<i64> {
    record
        .get(key)
        .and_then(Value::as_i64)
        .ok_or_else(|| db_err(format!("stored record lacks integer {key}")))
}

fn str_field<'a>(record: &'a Value, key: &str) -> io::Result<&'a str> {
    record
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| db_err(format!("stored record lacks string {key}")))
}

fn committed_in(
    table: &impl ReadableTable<(&'static str, &'static str), &'static [u8]>,
    from: &str,
    mail: &str,
    envelope_sha256: &str,
) -> io::Result<Committed> {
    let Some(stored) = table.get((from, mail)).map_err(db_err)? else {
        return Ok(Committed::Unseen);
    };
    let stored = decode(stored.value())?;
    if str_field(&stored, "envelope_sha256")? != envelope_sha256 {
        return Ok(Committed::Different);
    }
    stored
        .get("accepted_reply")
        .cloned()
        .map(Committed::Same)
        .ok_or_else(|| db_err("stored envelope lacks accepted_reply"))
}

impl PeerDb {
    pub fn committed_mail(
        &self,
        from: &str,
        mail: &str,
        envelope_sha256: &str,
    ) -> io::Result<Committed> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ENVELOPES).map_err(db_err)?;
        committed_in(&table, from, mail, envelope_sha256)
    }

    /// Commit custody of a verified direct Mail for enrolled recipient `to`:
    /// envelope, deduplication key and queue entry together. `sign_accepted`
    /// produces the signed `accepted` reply for the assigned HLC. A concurrent
    /// commit of the same identity is re-checked inside the write transaction.
    pub fn accept_direct(
        &self,
        envelope: &Value,
        envelope_sha256: &str,
        author: &KeyChain,
        lease: Option<&crate::blob_store::TransferLease>,
        sign_accepted: impl FnOnce() -> io::Result<(i64, Value)>,
    ) -> io::Result<Committed> {
        let from = str_field(envelope, "from")?;
        let mail = str_field(envelope, "mail")?;
        let to = str_field(envelope, "to")?;
        let txn = self.db.begin_write().map_err(db_err)?;
        let accepted = {
            let mut envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
            match committed_in(&envelopes, from, mail, envelope_sha256)? {
                Committed::Unseen => {}
                other => return Ok(other),
            }
            let mut clients = txn.open_table(ENROLLED_CLIENTS).map_err(db_err)?;
            let client = match clients.get(to).map_err(db_err)? {
                Some(v) => decode(v.value())?,
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "recipient is not enrolled at this peer",
                    ));
                }
            };
            merge_pin(&mut txn.open_table(PINS).map_err(db_err)?, author)?;
            if let Some(lease) = lease {
                lease.retain(&txn)?;
            }
            let seq = int_field(&client, "next_seq")?;
            let (hlc, accepted) = sign_accepted()?;
            let client = set_field(&client, "next_seq", Value::Int(seq + 1))?;
            clients
                .insert(to, canon_bytes(&client)?.as_slice())
                .map_err(db_err)?;
            let seq = u64::try_from(seq).map_err(db_err)?;
            let stored = Value::obj(vec![
                ("accepted_hlc".to_string(), Value::Int(hlc)),
                ("accepted_reply".to_string(), accepted.clone()),
                ("envelope".to_string(), envelope.clone()),
                ("envelope_sha256".to_string(), Value::str(envelope_sha256)),
            ]);
            envelopes
                .insert((from, mail), canon_bytes(&stored)?.as_slice())
                .map_err(db_err)?;
            let entry = Value::obj(vec![
                ("from".to_string(), Value::str(from)),
                ("mail".to_string(), Value::str(mail)),
                ("settled_hlc".to_string(), Value::Null),
            ]);
            txn.open_table(MAILBOX_QUEUE)
                .map_err(db_err)?
                .insert((to, seq), canon_bytes(&entry)?.as_slice())
                .map_err(db_err)?;
            txn.open_table(MAILBOX_DEDUP)
                .map_err(db_err)?
                .insert((to, from, mail), seq)
                .map_err(db_err)?;
            txn.open_table(META)
                .map_err(db_err)?
                .insert(META_HLC_LAST, i64_bytes(hlc).as_slice())
                .map_err(db_err)?;
            accepted
        };
        txn.commit().map_err(db_err)?;
        Ok(Committed::Same(accepted))
    }

    /// Mailbox entries of `client` with `seq > after` (at most `limit`), plus the
    /// mailbox high-water mark.
    pub fn mailbox_page(
        &self,
        client: &str,
        after: u64,
        limit: usize,
    ) -> io::Result<(Vec<MailboxItem>, u64)> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let clients = txn.open_table(ENROLLED_CLIENTS).map_err(db_err)?;
        let high_water = match clients.get(client).map_err(db_err)? {
            Some(v) => {
                u64::try_from(int_field(&decode(v.value())?, "next_seq")? - 1).map_err(db_err)?
            }
            None => 0,
        };
        let queue = txn.open_table(MAILBOX_QUEUE).map_err(db_err)?;
        let envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
        let mut items = Vec::new();
        let start = after.saturating_add(1);
        for entry in queue
            .range((client, start)..=(client, u64::MAX))
            .map_err(db_err)?
            .take(limit)
        {
            let (key, value) = entry.map_err(db_err)?;
            let seq = key.value().1;
            let queued = decode(value.value())?;
            let from = str_field(&queued, "from")?;
            let mail = str_field(&queued, "mail")?;
            let stored = envelopes
                .get((from, mail))
                .map_err(db_err)?
                .ok_or_else(|| db_err("queued Mail lacks its envelope"))?;
            let stored = decode(stored.value())?;
            items.push(MailboxItem {
                seq,
                from: from.to_string(),
                envelope: stored
                    .get("envelope")
                    .cloned()
                    .ok_or_else(|| db_err("stored envelope missing"))?,
                accepted_hlc: int_field(&stored, "accepted_hlc")?,
                settled: !queued.get("settled_hlc").is_none_or(Value::is_null),
            });
        }
        Ok((items, high_water))
    }

    /// Settle mailbox entries `first..=through` of `client` and record their
    /// receipts in one commit. Already-settled entries keep their settlement.
    /// Fails with `NotFound` if `through` names no committed entry.
    pub fn settle(&self, client: &str, first: u64, through: u64, hlc: i64) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut queue = txn.open_table(MAILBOX_QUEUE).map_err(db_err)?;
            if queue.get((client, through)).map_err(db_err)?.is_none() {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("mailbox has no sequence {through}"),
                ));
            }
            let mut pending = Vec::new();
            for entry in queue
                .range((client, first)..=(client, through))
                .map_err(db_err)?
            {
                let (key, value) = entry.map_err(db_err)?;
                let queued = decode(value.value())?;
                if queued.get("settled_hlc").is_none_or(Value::is_null) {
                    pending.push((key.value().1, queued));
                }
            }
            let mut settlements = txn.open_table(SETTLEMENTS).map_err(db_err)?;
            let envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
            for (seq, queued) in pending {
                let from = str_field(&queued, "from")?;
                let mail = str_field(&queued, "mail")?;
                let saved = decode(
                    envelopes
                        .get((from, mail))
                        .map_err(db_err)?
                        .ok_or_else(|| db_err("missing envelope"))?
                        .value(),
                )?;
                if let Some(blob) = saved.get("envelope").and_then(|m| m.get("blob")) {
                    crate::blob_store::release(&txn, blob)?;
                }
                settlements
                    .insert((from, mail, client), hlc)
                    .map_err(db_err)?;
                let settled = set_field(&queued, "settled_hlc", Value::Int(hlc))?;
                queue
                    .insert((client, seq), canon_bytes(&settled)?.as_slice())
                    .map_err(db_err)?;
            }
            txn.open_table(META)
                .map_err(db_err)?
                .insert(META_HLC_LAST, i64_bytes(hlc).as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    /// Settlements recorded for `(from, mail)` ordered by recipient, after
    /// `after_recipient`, at most [`RECEIPT_PAGE`] per page.
    pub fn receipt(
        &self,
        from: &str,
        mail: &str,
        after_recipient: Option<&str>,
    ) -> io::Result<Option<ReceiptPage>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
        let Some(stored) = envelopes.get((from, mail)).map_err(db_err)? else {
            return Ok(None);
        };
        let stored = decode(stored.value())?;
        let table = txn.open_table(SETTLEMENTS).map_err(db_err)?;
        let lower = match after_recipient {
            Some(r) => std::ops::Bound::Excluded((from, mail, r)),
            None => std::ops::Bound::Included((from, mail, "")),
        };
        let mut settlements = Vec::new();
        let mut has_more = false;
        for entry in table
            .range((lower, std::ops::Bound::Unbounded))
            .map_err(db_err)?
        {
            let (key, value) = entry.map_err(db_err)?;
            let (f, m, recipient) = key.value();
            if f != from || m != mail {
                break;
            }
            if settlements.len() == RECEIPT_PAGE {
                has_more = true;
                break;
            }
            settlements.push((recipient.to_string(), value.value()));
        }
        Ok(Some(ReceiptPage {
            envelope_sha256: str_field(&stored, "envelope_sha256")?.to_string(),
            accepted_hlc: int_field(&stored, "accepted_hlc")?,
            settlements,
            has_more,
        }))
    }
}

/// One pre-signed outbound submission spooled by the home daemon.
pub struct OutboxSend {
    pub target: String,
    pub order: u64,
    pub from: String,
    pub mail: String,
    pub envelope_sha256: String,
    pub send_frame: Value,
}

pub struct OutboxOp {
    pub host: String,
    pub order: u64,
    pub from: String,
    pub id: String,
    pub request_sha256: String,
    pub op_frame: Value,
}

impl PeerDb {
    fn allocate_spool_order(&self) -> io::Result<u64> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let order = {
            let mut meta = txn.open_table(META).map_err(db_err)?;
            let next = match meta.get(META_NEXT_SPOOL_ORDER).map_err(db_err)? {
                Some(v) => bytes_i64(v.value())?,
                None => 0,
            };
            meta.insert(META_NEXT_SPOOL_ORDER, i64_bytes(next + 1).as_slice())
                .map_err(db_err)?;
            next
        };
        txn.commit().map_err(db_err)?;
        u64::try_from(order).map_err(db_err)
    }

    /// Commit a pre-signed outbound Mail into the origin spool, pinning its blob
    /// references, before any forwarding attempt (store before act).
    pub fn spool_send(
        &self,
        target: &str,
        from: &str,
        mail: &str,
        envelope_sha256: &str,
        send_frame: &Value,
        lease: Option<&crate::blob_store::TransferLease>,
    ) -> io::Result<u64> {
        let order = self.allocate_spool_order()?;
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            if let Some(lease) = lease {
                lease.retain(&txn)?;
            }
            let record = Value::obj(vec![
                ("envelope_sha256".into(), Value::str(envelope_sha256)),
                ("from".into(), Value::str(from)),
                ("mail".into(), Value::str(mail)),
                ("send_frame".into(), send_frame.clone()),
            ]);
            txn.open_table(ORIGIN_OUTBOX_SENDS)
                .map_err(db_err)?
                .insert((target, order), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)?;
        Ok(order)
    }

    pub fn spool_op(
        &self,
        host: &str,
        from: &str,
        id: &str,
        request_sha256: &str,
        op_frame: &Value,
    ) -> io::Result<u64> {
        let order = self.allocate_spool_order()?;
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let record = Value::obj(vec![
                ("from".into(), Value::str(from)),
                ("id".into(), Value::str(id)),
                ("request_sha256".into(), Value::str(request_sha256)),
                ("op_frame".into(), op_frame.clone()),
            ]);
            txn.open_table(ORIGIN_OUTBOX_OPS)
                .map_err(db_err)?
                .insert((host, order), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)?;
        Ok(order)
    }

    pub fn outbox_sends(&self) -> io::Result<Vec<OutboxSend>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ORIGIN_OUTBOX_SENDS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            let (target, order) = key.value();
            let record = decode(value.value())?;
            out.push(OutboxSend {
                target: target.to_string(),
                order,
                from: str_field(&record, "from")?.to_string(),
                mail: str_field(&record, "mail")?.to_string(),
                envelope_sha256: str_field(&record, "envelope_sha256")?.to_string(),
                send_frame: record
                    .get("send_frame")
                    .cloned()
                    .ok_or_else(|| db_err("outbox send lacks frame"))?,
            });
        }
        Ok(out)
    }

    pub fn outbox_ops(&self) -> io::Result<Vec<OutboxOp>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ORIGIN_OUTBOX_OPS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            let (host, order) = key.value();
            let record = decode(value.value())?;
            out.push(OutboxOp {
                host: host.to_string(),
                order,
                from: str_field(&record, "from")?.to_string(),
                id: str_field(&record, "id")?.to_string(),
                request_sha256: str_field(&record, "request_sha256")?.to_string(),
                op_frame: record
                    .get("op_frame")
                    .cloned()
                    .ok_or_else(|| db_err("outbox op lacks frame"))?,
            });
        }
        Ok(out)
    }

    /// Move a spooled Mail to `ORIGIN_PROOFS` and release its blob reference in
    /// one write transaction, only once a verified target proof is recorded.
    pub fn settle_outbox_send(
        &self,
        target: &str,
        order: u64,
        from: &str,
        mail: &str,
        proof: &Value,
        blob: Option<&Value>,
    ) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            txn.open_table(ORIGIN_OUTBOX_SENDS)
                .map_err(db_err)?
                .remove((target, order))
                .map_err(db_err)?;
            if let Some(blob) = blob {
                crate::blob_store::release(&txn, blob)?;
            }
            let record = Value::obj(vec![
                ("proof_frame".into(), proof.clone()),
                ("target_peer".into(), Value::str(target)),
            ]);
            txn.open_table(ORIGIN_PROOFS)
                .map_err(db_err)?
                .insert(("mail", from, mail), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    pub fn settle_outbox_op(
        &self,
        host: &str,
        order: u64,
        from: &str,
        id: &str,
        proof: &Value,
    ) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            txn.open_table(ORIGIN_OUTBOX_OPS)
                .map_err(db_err)?
                .remove((host, order))
                .map_err(db_err)?;
            let record = Value::obj(vec![
                ("proof_frame".into(), proof.clone()),
                ("target_peer".into(), Value::str(host)),
            ]);
            txn.open_table(ORIGIN_PROOFS)
                .map_err(db_err)?
                .insert(("op", from, id), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)
    }

    pub fn origin_proof(&self, kind: &str, from: &str, id: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(ORIGIN_PROOFS).map_err(db_err)?;
        table
            .get((kind, from, id))
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    /// Store (or replace latest-wins) a verified peer board snapshot.
    pub fn put_board(&self, owner: &str, record: &Value) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(PEER_BOARDS)
            .map_err(db_err)?
            .insert(owner, canon_bytes(record)?.as_slice())
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    pub fn board(&self, owner: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(PEER_BOARDS).map_err(db_err)?;
        table
            .get(owner)
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    pub fn boards(&self) -> io::Result<Vec<(String, Value)>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(PEER_BOARDS).map_err(db_err)?;
        let mut out = Vec::new();
        for entry in table.iter().map_err(db_err)? {
            let (key, value) = entry.map_err(db_err)?;
            out.push((key.value().to_string(), decode(value.value())?));
        }
        Ok(out)
    }

    /// Assign the next article number for `group`, creating its reservation.
    pub fn next_article(&self, group: &str) -> io::Result<u64> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let article = {
            let mut groups = txn.open_table(GROUPS).map_err(db_err)?;
            let mut record = match groups.get(group).map_err(db_err)? {
                Some(v) => decode(v.value())?,
                None => Value::obj(vec![
                    ("high_water".into(), Value::Int(0)),
                    ("head_seq".into(), Value::Int(0)),
                    ("keep_last".into(), Value::Int(1)),
                    ("ttl_ms".into(), Value::Null),
                    ("retired".into(), Value::Bool(false)),
                    ("pruned_through".into(), Value::Int(0)),
                ]),
            };
            let hw = int_field(&record, "high_water")?;
            record = set_field(&record, "high_water", Value::Int(hw + 1))?;
            groups
                .insert(group, canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            u64::try_from(hw + 1).map_err(db_err)?
        };
        txn.commit().map_err(db_err)?;
        Ok(article)
    }

    pub fn put_article(&self, group: &str, article: u64, record: &Value) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(ARTICLES)
            .map_err(db_err)?
            .insert((group, article), canon_bytes(record)?.as_slice())
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    pub fn op(&self, from: &str, id: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(OPS).map_err(db_err)?;
        table
            .get((from, id))
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    pub fn put_op(&self, from: &str, id: &str, record: &Value) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(OPS)
            .map_err(db_err)?
            .insert((from, id), canon_bytes(record)?.as_slice())
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    pub fn offer(&self, issuer: &str, offer: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(OFFERS).map_err(db_err)?;
        table
            .get((issuer, offer))
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    pub fn put_offer(&self, issuer: &str, offer: &str, record: &Value) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(OFFERS)
            .map_err(db_err)?
            .insert((issuer, offer), canon_bytes(record)?.as_slice())
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }
}
