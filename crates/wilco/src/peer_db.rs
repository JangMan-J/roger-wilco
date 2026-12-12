//! `peer.redb` admission, enrollment and pin tables (`implementation.md` §2.1).
//! Structured values are stored as canonical `C(x)` bytes.

use redb::{
    Database, ReadableDatabase, ReadableTable, ReadableTableMetadata, TableDefinition,
    WriteTransaction,
};
use roger_crypto::keychain::KeyChain;
use roger_wire::canon::{Value, canon_bytes, parse_json_value};
use std::io;
use std::path::Path;

pub(crate) const META: TableDefinition<&str, &[u8]> = TableDefinition::new("META");
const ADMITTED_PEERS: TableDefinition<&str, &[u8]> = TableDefinition::new("ADMITTED_PEERS");
const ENROLLED_CLIENTS: TableDefinition<&str, &[u8]> = TableDefinition::new("ENROLLED_CLIENTS");
pub(crate) const PINS: TableDefinition<&str, &[u8]> = TableDefinition::new("PINS");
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
pub(crate) const OPS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("OPS");
/// `(issuer, offer)` -> `C({opening,[proof],[blob_held]})`. Absence of a terminal proof means open.
pub(crate) const OFFERS: TableDefinition<(&str, &str), &[u8]> = TableDefinition::new("OFFERS");
/// `(expires_ms, issuer, offer)` -> `()` for claimed offers still holding a blob reference.
pub(crate) const OFFER_BLOB_EXPIRY: TableDefinition<(i64, &str, &str), ()> =
    TableDefinition::new("OFFER_BLOB_EXPIRY");
/// `(group, through_article)` -> `C({from_article,hlc,owner_sig,owner_signer_key_seq})`.
const GAPS: TableDefinition<(&str, u64), &[u8]> = TableDefinition::new("GAPS");
/// Monotonic gap sequence -> `C({from_article,group,hlc,owner_sig,owner_signer_key_seq,through_article})`.
const GAP_LOG: TableDefinition<u64, &[u8]> = TableDefinition::new("GAP_LOG");
/// Monotonic board sequence -> UTF-8 `owner_id32`.
const BOARD_LOG: TableDefinition<u64, &str> = TableDefinition::new("BOARD_LOG");
const PROGRESS: TableDefinition<&str, u64> = TableDefinition::new("REPLICA_PROGRESS");
const CONFLICTS: TableDefinition<(&str, u64, &str), &[u8]> =
    TableDefinition::new("PLACEMENT_CONFLICTS");
/// `(client, pattern)` -> `hlc`: durable home-client subscriptions.
const SUBS_LOCAL: TableDefinition<(&str, &str), i64> = TableDefinition::new("SUBS_LOCAL");
/// `(peer, pattern)` -> `hlc`: durable downstream `peer_subscribe` interest.
const SUBS_DOWNSTREAM: TableDefinition<(&str, &str), i64> = TableDefinition::new("SUBS_DOWNSTREAM");
/// `target_peer` -> next spool order.
const META_NEXT_SPOOL_ORDER: &str = "next_spool_order";
const META_NEXT_GAP_SEQ: &str = "next_gap_seq";
const META_NEXT_BOARD_SEQ: &str = "next_board_seq";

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
pub(crate) fn merge_pin(
    table: &mut redb::Table<&str, &[u8]>,
    seen: &KeyChain,
) -> io::Result<KeyChain> {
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
        txn.open_table(OFFER_BLOB_EXPIRY).map_err(db_err)?;
        txn.open_table(ARTICLES).map_err(db_err)?;
        txn.open_table(GAPS).map_err(db_err)?;
        txn.open_table(GAP_LOG).map_err(db_err)?;
        txn.open_table(BOARD_LOG).map_err(db_err)?;
        txn.open_table(PROGRESS).map_err(db_err)?;
        txn.open_table(SUBS_LOCAL).map_err(db_err)?;
        txn.open_table(SUBS_DOWNSTREAM).map_err(db_err)?;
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

    pub fn enroll_client(&self, chain: &KeyChain, hlc: i64) -> io::Result<()> {
        self.enroll_client_with_nick(chain, hlc, None)
    }

    /// Enroll (or refresh the pin/nick of) a home client; `ENROLLED_CLIENTS` starts
    /// `next_seq` at 1 and is never reset.
    pub fn enroll_client_with_nick(
        &self,
        chain: &KeyChain,
        hlc: i64,
        nick: Option<&str>,
    ) -> io::Result<()> {
        if let Some(n) = nick
            && (n.is_empty() || n.len() > roger_wire::wire::MAX_NICK_BYTES)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "nick must be 1..=1024 UTF-8 bytes",
            ));
        }
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let mut pins = txn.open_table(PINS).map_err(db_err)?;
            merge_pin(&mut pins, chain)?;
            let mut clients = txn.open_table(ENROLLED_CLIENTS).map_err(db_err)?;
            let existing = clients
                .get(chain.id32())
                .map_err(db_err)?
                .map(|v| decode(v.value()))
                .transpose()?;
            match existing {
                None => {
                    let inception = chain.inception().to_value();
                    let field = |k: &str| inception.get(k).cloned().unwrap_or(Value::Null);
                    let record = Value::obj(vec![
                        ("enrolled_hlc".to_string(), Value::Int(hlc)),
                        ("next_pk_hash_0".to_string(), field("next_pk_hash_0")),
                        ("next_seq".to_string(), Value::Int(1)),
                        ("nick".to_string(), nick.map_or(Value::Null, Value::str)),
                        ("pk_0".to_string(), field("pk_0")),
                    ]);
                    clients
                        .insert(chain.id32(), canon_bytes(&record)?.as_slice())
                        .map_err(db_err)?;
                    let mut meta = txn.open_table(META).map_err(db_err)?;
                    meta.insert(META_HLC_LAST, i64_bytes(hlc).as_slice())
                        .map_err(db_err)?;
                }
                Some(rec) => {
                    if let Some(n) = nick {
                        let updated = set_field(&rec, "nick", Value::str(n))?;
                        clients
                            .insert(chain.id32(), canon_bytes(&updated)?.as_slice())
                            .map_err(db_err)?;
                    }
                }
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
    /// The `ENVELOPES` record: `envelope`, `envelope_sha256`, and for direct
    /// Mail `accepted_hlc`, for group Mail `group,article,owner_sig,owner_signer_key_seq`.
    pub stored: Value,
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
    // A replica holds the envelope without this peer's custody proof.
    Ok(stored
        .get("accepted_reply")
        .cloned()
        .map_or(Committed::Different, Committed::Same))
}

/// Append `(from, mail)` to `to`'s mailbox inside `txn` unless that Mail is
/// already queued for `to` (overlapping patterns enqueue once). Returns the new
/// sequence, or `None` when already queued.
fn enqueue_in(
    txn: &WriteTransaction,
    to: &str,
    from: &str,
    mail: &str,
    placement: Option<(&str, u64)>,
) -> io::Result<Option<u64>> {
    let mut dedup = txn.open_table(MAILBOX_DEDUP).map_err(db_err)?;
    if dedup.get((to, from, mail)).map_err(db_err)?.is_some() {
        return Ok(None);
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
    let seq = int_field(&client, "next_seq")?;
    let client = set_field(&client, "next_seq", Value::Int(seq + 1))?;
    clients
        .insert(to, canon_bytes(&client)?.as_slice())
        .map_err(db_err)?;
    let seq = u64::try_from(seq).map_err(db_err)?;
    let mut entry = vec![
        ("from".to_string(), Value::str(from)),
        ("mail".to_string(), Value::str(mail)),
        ("settled_hlc".to_string(), Value::Null),
    ];
    if let Some((group, article)) = placement {
        entry.push(("group".to_string(), Value::str(group)));
        entry.push(("article".to_string(), Value::Int(article as i64)));
    }
    txn.open_table(MAILBOX_QUEUE)
        .map_err(db_err)?
        .insert((to, seq), canon_bytes(&Value::Obj(entry))?.as_slice())
        .map_err(db_err)?;
    dedup.insert((to, from, mail), seq).map_err(db_err)?;
    Ok(Some(seq))
}

/// Home clients whose durable patterns match `group`.
fn subscribers_in(txn: &WriteTransaction, group: &str) -> io::Result<Vec<String>> {
    let table = txn.open_table(SUBS_LOCAL).map_err(db_err)?;
    let mut out: Vec<String> = Vec::new();
    for row in table.iter().map_err(db_err)? {
        let (key, _) = row.map_err(db_err)?;
        let (client, pattern) = key.value();
        if roger_wire::wire::group_matches_pattern(group, pattern)
            && !out.iter().any(|c| c == client)
        {
            out.push(client.to_string());
        }
    }
    Ok(out)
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
            let envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
            match committed_in(&envelopes, from, mail, envelope_sha256)? {
                Committed::Unseen => {}
                other => return Ok(other),
            }
            drop(envelopes);
            if txn
                .open_table(ENROLLED_CLIENTS)
                .map_err(db_err)?
                .get(to)
                .map_err(db_err)?
                .is_none()
            {
                return Err(io::Error::new(
                    io::ErrorKind::NotFound,
                    "recipient is not enrolled at this peer",
                ));
            }
            if !crate::offers::check_claim(&txn, envelope)? {
                txn.commit().map_err(db_err)?;
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "no live claim for sender",
                ));
            }
            merge_pin(&mut txn.open_table(PINS).map_err(db_err)?, author)?;
            if let Some(lease) = lease {
                lease.retain(&txn)?;
            }
            let (hlc, accepted) = sign_accepted()?;
            enqueue_in(&txn, to, from, mail, None)?;
            let stored = Value::obj(vec![
                ("accepted_hlc".to_string(), Value::Int(hlc)),
                ("accepted_reply".to_string(), accepted.clone()),
                ("envelope".to_string(), envelope.clone()),
                ("envelope_sha256".to_string(), Value::str(envelope_sha256)),
            ]);
            txn.open_table(ENVELOPES)
                .map_err(db_err)?
                .insert((from, mail), canon_bytes(&stored)?.as_slice())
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
                stored,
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
        lease: Option<&crate::blob_store::TransferLease>,
    ) -> io::Result<u64> {
        let order = self.allocate_spool_order()?;
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            if let Some(lease) = lease {
                lease.retain(&txn)?;
            }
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
            if txn
                .open_table(ORIGIN_OUTBOX_SENDS)
                .map_err(db_err)?
                .remove((target, order))
                .map_err(db_err)?
                .is_none()
            {
                return Ok(());
            }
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
        blob: Option<&Value>,
    ) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            if txn
                .open_table(ORIGIN_OUTBOX_OPS)
                .map_err(db_err)?
                .remove((host, order))
                .map_err(db_err)?
                .is_none()
            {
                return Ok(());
            }
            if let Some(blob) = blob {
                crate::blob_store::release(&txn, blob)?;
            }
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
    pub fn put_board(
        &self,
        owner: &str,
        record: &Value,
        lease: Option<&crate::blob_store::TransferLease>,
    ) -> io::Result<bool> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let article = int_field(record, "article")?;
        let group = roger_wire::wire::peer_board_group(owner);
        {
            let mut boards = txn.open_table(PEER_BOARDS).map_err(db_err)?;
            let mut articles = txn.open_table(ARTICLES).map_err(db_err)?;
            if let Some(row) = boards.get(owner).map_err(db_err)? {
                let old = decode(row.value())?;
                let previous = int_field(&old, "article")?;
                if previous >= article {
                    return Ok(false);
                }
                articles
                    .remove((group.as_str(), previous as u64))
                    .map_err(db_err)?;
                if let Some(blob) = old.get("envelope").and_then(|e| e.get("blob")) {
                    crate::blob_store::release(&txn, blob)?;
                }
            }
            if let Some(lease) = lease {
                lease.retain(&txn)?;
            }
            let bytes = canon_bytes(record)?;
            articles
                .insert((group.as_str(), article as u64), bytes.as_slice())
                .map_err(db_err)?;
            boards.insert(owner, bytes.as_slice()).map_err(db_err)?;
            let mut meta = txn.open_table(META).map_err(db_err)?;
            let seq = match meta.get(META_NEXT_BOARD_SEQ).map_err(db_err)? {
                Some(v) => bytes_i64(v.value())? as u64,
                None => 1,
            };
            meta.insert(META_NEXT_BOARD_SEQ, i64_bytes(seq as i64 + 1).as_slice())
                .map_err(db_err)?;
            txn.open_table(BOARD_LOG)
                .map_err(db_err)?
                .insert(seq, owner)
                .map_err(db_err)?;
        }
        txn.commit().map_err(db_err)?;
        Ok(true)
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
                    ("max_bytes".into(), Value::Null),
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

    pub fn op(&self, from: &str, id: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(OPS).map_err(db_err)?;
        table
            .get((from, id))
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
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
}

/// Result of committing an owner-signed placement received from upstream.
pub enum Replica {
    /// Newly committed; local subscribers enqueued.
    New,
    /// The identical placement was already held.
    Duplicate,
    /// A different placement (or Mail content) already holds this position.
    Conflict,
}

/// A retained placement read by `articles`.
pub struct Placement {
    pub article: u64,
    pub envelope: Value,
    pub owner_sig: String,
    pub owner_signer_key_seq: u64,
}

/// Charged history bytes for one article: canonical Mail record size plus
/// any blob's `total_bytes`, regardless of chunk sharing.
pub(crate) fn article_charged_bytes(envelope: &Value) -> io::Result<u64> {
    let record_bytes = canon_bytes(envelope)?.len() as u64;
    let blob_bytes = match envelope.get("blob") {
        Some(blob) => blob
            .get("total_bytes")
            .and_then(Value::as_u64)
            .ok_or_else(|| db_err("blob descriptor lacks total_bytes"))?,
        None => 0,
    };
    record_bytes
        .checked_add(blob_bytes)
        .ok_or_else(|| db_err("article byte charge overflow"))
}

fn new_group_record(creator: Option<(&str, &str)>, high_water: u64) -> Value {
    let (creator, create_id) = match creator {
        Some((c, id)) => (Value::str(c), Value::str(id)),
        None => (Value::Null, Value::Null),
    };
    Value::obj(vec![
        ("create_id".into(), create_id),
        ("creator".into(), creator),
        ("head_hlc".into(), Value::Int(0)),
        ("head_seq".into(), Value::Int(1)),
        ("high_water".into(), Value::Int(high_water as i64)),
        ("keep_last".into(), Value::Null),
        ("max_bytes".into(), Value::Null),
        ("pruned_through".into(), Value::Int(0)),
        ("retired".into(), Value::Bool(false)),
        ("ttl_ms".into(), Value::Null),
    ])
}

fn bump_head(record: &Value, hlc: i64) -> io::Result<Value> {
    let seq = record.get("head_seq").and_then(Value::as_i64).unwrap_or(0);
    set_field(
        &set_field(record, "head_seq", Value::Int(seq + 1))?,
        "head_hlc",
        Value::Int(hlc),
    )
}

impl PeerDb {
    pub fn group(&self, group: &str) -> io::Result<Option<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(GROUPS).map_err(db_err)?;
        table
            .get(group)
            .map_err(db_err)?
            .map(|v| decode(v.value()))
            .transpose()
    }

    /// Reserve `group` for `(from, id)` together with the signed `created`
    /// decision. An identical retry returns the stored proof; a different body
    /// at the same identity, or any other creation of the name, is `Conflict`.
    pub fn create_group(
        &self,
        group: &str,
        from: &str,
        id: &str,
        request_sha256: &str,
        make_proof: impl FnOnce() -> io::Result<Value>,
    ) -> io::Result<Result<Value, ()>> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let proof = {
            let mut ops = txn.open_table(OPS).map_err(db_err)?;
            if let Some(stored) = ops.get((from, id)).map_err(db_err)? {
                let stored = decode(stored.value())?;
                if str_field(&stored, "request_sha256")? != request_sha256 {
                    return Ok(Err(()));
                }
                return stored
                    .get("op_result")
                    .cloned()
                    .map(Ok)
                    .ok_or_else(|| db_err("stored op lacks its proof"));
            }
            let mut groups = txn.open_table(GROUPS).map_err(db_err)?;
            if groups.get(group).map_err(db_err)?.is_some() {
                return Ok(Err(()));
            }
            let proof = make_proof()?;
            let record = Value::obj(vec![
                ("op_result".into(), proof.clone()),
                ("request_sha256".into(), Value::str(request_sha256)),
                ("status".into(), Value::str("created")),
            ]);
            ops.insert((from, id), canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            groups
                .insert(
                    group,
                    canon_bytes(&new_group_record(Some((from, id)), 0))?.as_slice(),
                )
                .map_err(db_err)?;
            proof
        };
        txn.commit().map_err(db_err)?;
        Ok(Ok(proof))
    }

    /// Commit an owner-side group post: check `max_bytes` before pruning anything,
    /// assign the next article, store the envelope, placement and signed `accepted`,
    /// enqueue matching home subscribers, and atomically prune the shortest oldest-first
    /// prefix satisfying all configured limits (releasing pruned history references and
    /// recording the owner-signed `rpp-gap/1`) in one write transaction.
    pub fn accept_group(
        &self,
        envelope: &Value,
        envelope_sha256: &str,
        author: &KeyChain,
        lease: Option<&crate::blob_store::TransferLease>,
        sign: impl FnOnce(u64) -> io::Result<(i64, Value, String, u64)>,
        sign_gap: impl FnOnce(u64, u64, i64) -> io::Result<Value>,
    ) -> io::Result<(Committed, Option<u64>, Option<Value>)> {
        let from = str_field(envelope, "from")?;
        let mail = str_field(envelope, "mail")?;
        let group = str_field(envelope, "group")?;
        let charged = article_charged_bytes(envelope)?;
        let txn = self.db.begin_write().map_err(db_err)?;
        let (accepted, article, gap) = {
            match committed_in(
                &txn.open_table(ENVELOPES).map_err(db_err)?,
                from,
                mail,
                envelope_sha256,
            )? {
                Committed::Unseen => {}
                other => return Ok((other, None, None)),
            }
            let record = match txn
                .open_table(GROUPS)
                .map_err(db_err)?
                .get(group)
                .map_err(db_err)?
            {
                Some(v) => decode(v.value())?,
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "group is not reserved",
                    ));
                }
            };
            if record.get("retired").and_then(Value::as_bool) == Some(true) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "group is retired",
                ));
            }
            if let Some(max_bytes) = record.get("max_bytes").and_then(Value::as_u64)
                && charged > max_bytes
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("article size {charged} exceeds group max_bytes {max_bytes}"),
                ));
            }
            if !crate::offers::check_claim(&txn, envelope)? {
                txn.commit().map_err(db_err)?;
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "no live claim for sender",
                ));
            }
            let article = u64::try_from(int_field(&record, "high_water")? + 1).map_err(db_err)?;
            merge_pin(&mut txn.open_table(PINS).map_err(db_err)?, author)?;
            let (hlc, accepted, owner_sig, key_seq) = sign(article)?;
            let committed_ms = roger_wire::wire::now_unix_ms()
                .unwrap_or_else(|_| roger_wire::hlc::hlc_wall_ms(hlc));
            let placement = Value::obj(vec![
                ("charged_bytes".into(), Value::Int(charged as i64)),
                ("committed_ms".into(), Value::Int(committed_ms)),
                ("envelope_sha256".into(), Value::str(envelope_sha256)),
                ("from".into(), Value::str(from)),
                ("mail".into(), Value::str(mail)),
                ("owner_sig".into(), Value::str(owner_sig.clone())),
                ("owner_signer_key_seq".into(), Value::Int(key_seq as i64)),
            ]);
            txn.open_table(ARTICLES)
                .map_err(db_err)?
                .insert((group, article), canon_bytes(&placement)?.as_slice())
                .map_err(db_err)?;
            let stored = Value::obj(vec![
                ("accepted_hlc".into(), Value::Int(hlc)),
                ("accepted_reply".into(), accepted.clone()),
                ("article".into(), Value::Int(article as i64)),
                ("envelope".into(), envelope.clone()),
                ("envelope_sha256".into(), Value::str(envelope_sha256)),
                ("group".into(), Value::str(group)),
                ("owner_sig".into(), Value::str(owner_sig)),
                ("owner_signer_key_seq".into(), Value::Int(key_seq as i64)),
            ]);
            txn.open_table(ENVELOPES)
                .map_err(db_err)?
                .insert((from, mail), canon_bytes(&stored)?.as_slice())
                .map_err(db_err)?;
            self.place_locally(&txn, group, article, from, mail, lease)?;
            let record = set_field(&record, "high_water", Value::Int(article as i64))?;
            let (record, gap) =
                Self::apply_retention_in_txn(&txn, group, record, |from_a, to_a| {
                    sign_gap(from_a, to_a, hlc)
                })?;
            let record = bump_head(&record, hlc)?;
            txn.open_table(GROUPS)
                .map_err(db_err)?
                .insert(group, canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            txn.open_table(META)
                .map_err(db_err)?
                .insert(META_HLC_LAST, i64_bytes(hlc).as_slice())
                .map_err(db_err)?;
            (accepted, article, gap)
        };
        txn.commit().map_err(db_err)?;
        Ok((Committed::Same(accepted), Some(article), gap))
    }

    /// One blob reference for the retained article plus one per newly enqueued
    /// home subscriber (each settled or pruned independently).
    fn place_locally(
        &self,
        txn: &WriteTransaction,
        group: &str,
        article: u64,
        from: &str,
        mail: &str,
        lease: Option<&crate::blob_store::TransferLease>,
    ) -> io::Result<()> {
        if let Some(lease) = lease {
            lease.retain(txn)?;
        }
        for client in subscribers_in(txn, group)? {
            if enqueue_in(txn, &client, from, mail, Some((group, article)))?.is_some()
                && let Some(lease) = lease
            {
                lease.retain(txn)?;
            }
        }
        Ok(())
    }

    /// Commit a verified replica placement `(group, article)` and enqueue
    /// matching home subscribers. Identical placements are reused.
    #[allow(clippy::too_many_arguments)]
    pub fn commit_replica(
        &self,
        envelope: &Value,
        envelope_sha256: &str,
        article: u64,
        owner_sig: &str,
        owner_signer_key_seq: u64,
        author: &KeyChain,
        owner_chain: &KeyChain,
        lease: Option<&crate::blob_store::TransferLease>,
    ) -> io::Result<Replica> {
        let from = str_field(envelope, "from")?;
        let mail = str_field(envelope, "mail")?;
        let group = str_field(envelope, "group")?;
        let txn = self.db.begin_write().map_err(db_err)?;
        {
            let held = txn
                .open_table(ARTICLES)
                .map_err(db_err)?
                .get((group, article))
                .map_err(db_err)?
                .map(|v| decode(v.value()))
                .transpose()?;
            if let Some(held) = held {
                if held.get("envelope_sha256").and_then(Value::as_str) == Some(envelope_sha256) {
                    return Ok(Replica::Duplicate);
                }
                let competing = Value::obj(vec![
                    ("mail".into(), envelope.clone()),
                    ("chain".into(), author.to_value()),
                    ("group_owner_chain".into(), owner_chain.to_value()),
                    (
                        "owner_signer_key_seq".into(),
                        Value::Int(owner_signer_key_seq as i64),
                    ),
                    ("owner_sig".into(), Value::str(owner_sig)),
                ]);
                txn.open_table(CONFLICTS)
                    .map_err(db_err)?
                    .insert(
                        (group, article, envelope_sha256),
                        canon_bytes(&competing)?.as_slice(),
                    )
                    .map_err(db_err)?;
                txn.commit().map_err(db_err)?;
                return Ok(Replica::Conflict);
            }
            if let Some(held) = txn
                .open_table(ENVELOPES)
                .map_err(db_err)?
                .get((from, mail))
                .map_err(db_err)?
                && decode(held.value())?
                    .get("envelope_sha256")
                    .and_then(Value::as_str)
                    != Some(envelope_sha256)
            {
                return Ok(Replica::Conflict);
            }
            {
                let mut pins = txn.open_table(PINS).map_err(db_err)?;
                merge_pin(&mut pins, author)?;
                merge_pin(&mut pins, owner_chain)?;
            }
            let record = match txn
                .open_table(GROUPS)
                .map_err(db_err)?
                .get(group)
                .map_err(db_err)?
            {
                Some(v) => {
                    let r = decode(v.value())?;
                    let hw = int_field(&r, "high_water")?.max(article as i64);
                    set_field(&r, "high_water", Value::Int(hw))?
                }
                None => new_group_record(None, article),
            };
            txn.open_table(GROUPS)
                .map_err(db_err)?
                .insert(group, canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            let placement = Value::obj(vec![
                (
                    "committed_ms".into(),
                    Value::Int(roger_wire::wire::now_unix_ms()?),
                ),
                ("envelope_sha256".into(), Value::str(envelope_sha256)),
                ("from".into(), Value::str(from)),
                ("mail".into(), Value::str(mail)),
                ("owner_sig".into(), Value::str(owner_sig)),
                (
                    "owner_signer_key_seq".into(),
                    Value::Int(owner_signer_key_seq as i64),
                ),
            ]);
            txn.open_table(ARTICLES)
                .map_err(db_err)?
                .insert((group, article), canon_bytes(&placement)?.as_slice())
                .map_err(db_err)?;
            let stored = Value::obj(vec![
                ("article".into(), Value::Int(article as i64)),
                ("envelope".into(), envelope.clone()),
                ("envelope_sha256".into(), Value::str(envelope_sha256)),
                ("group".into(), Value::str(group)),
                ("owner_sig".into(), Value::str(owner_sig)),
                (
                    "owner_signer_key_seq".into(),
                    Value::Int(owner_signer_key_seq as i64),
                ),
            ]);
            txn.open_table(ENVELOPES)
                .map_err(db_err)?
                .insert((from, mail), canon_bytes(&stored)?.as_slice())
                .map_err(db_err)?;
            self.place_locally(&txn, group, article, from, mail, lease)?;
        }
        Self::advance_replica(&txn, group)?;
        txn.commit().map_err(db_err)?;
        Ok(Replica::New)
    }

    /// Retained placements of `group` after `after` (at most `limit`).
    pub fn articles_page(
        &self,
        group: &str,
        after: u64,
        limit: usize,
    ) -> io::Result<Vec<Placement>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let articles = txn.open_table(ARTICLES).map_err(db_err)?;
        let envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
        let mut out = Vec::new();
        for row in articles
            .range((group, after.saturating_add(1))..=(group, u64::MAX))
            .map_err(db_err)?
            .take(limit)
        {
            let (key, value) = row.map_err(db_err)?;
            let rec = decode(value.value())?;
            // `.peer` board articles keep their envelope inline.
            let envelope = match rec.get("envelope") {
                Some(e) => e.clone(),
                None => {
                    let stored = envelopes
                        .get((str_field(&rec, "from")?, str_field(&rec, "mail")?))
                        .map_err(db_err)?
                        .ok_or_else(|| db_err("article lacks its envelope"))?;
                    decode(stored.value())?
                        .get("envelope")
                        .cloned()
                        .ok_or_else(|| db_err("stored envelope missing"))?
                }
            };
            out.push(Placement {
                article: key.value().1,
                envelope,
                owner_sig: str_field(&rec, "owner_sig")?.to_string(),
                owner_signer_key_seq: u64::try_from(int_field(&rec, "owner_signer_key_seq")?)
                    .map_err(db_err)?,
            });
        }
        Ok(out)
    }

    /// Reservations and replicas held here, filtered by prefix.
    pub fn groups(
        &self,
        prefix: Option<&str>,
        include_retired: bool,
    ) -> io::Result<Vec<(String, Value)>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(GROUPS).map_err(db_err)?;
        let mut out = Vec::new();
        for row in table.iter().map_err(db_err)? {
            let (key, value) = row.map_err(db_err)?;
            let name = key.value();
            if prefix.is_some_and(|p| !name.starts_with(p)) {
                continue;
            }
            let rec = decode(value.value())?;
            if !include_retired && rec.get("retired").and_then(Value::as_bool) == Some(true) {
                continue;
            }
            out.push((name.to_string(), rec));
        }
        Ok(out)
    }

    /// Update owner retention or retirement, atomically pruning the shortest
    /// oldest-first prefix that satisfies all configured limits, releasing
    /// pruned history references, recording any owner-signed `rpp-gap/1`, and
    /// advancing the head revision in one write transaction.
    pub fn update_retention(
        &self,
        group: &str,
        hlc: i64,
        prune: bool,
        edit: impl FnOnce(&Value) -> io::Result<Value>,
        sign_gap: impl FnOnce(u64, u64) -> io::Result<Value>,
    ) -> io::Result<(Value, Option<Value>)> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let (record, gap) = {
            let current = match txn
                .open_table(GROUPS)
                .map_err(db_err)?
                .get(group)
                .map_err(db_err)?
            {
                Some(v) => decode(v.value())?,
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        "group is not reserved",
                    ));
                }
            };
            let edited = edit(&current)?;
            let (record, gap) = if prune {
                Self::apply_retention_in_txn(&txn, group, edited, sign_gap)?
            } else {
                (edited, None)
            };
            let record = bump_head(&record, hlc)?;
            txn.open_table(GROUPS)
                .map_err(db_err)?
                .insert(group, canon_bytes(&record)?.as_slice())
                .map_err(db_err)?;
            txn.open_table(META)
                .map_err(db_err)?
                .insert(META_HLC_LAST, i64_bytes(hlc).as_slice())
                .map_err(db_err)?;
            (record, gap)
        };
        txn.commit().map_err(db_err)?;
        Ok((record, gap))
    }

    /// Prune the shortest oldest-first prefix of `group`'s retained articles
    /// satisfying `keep_last`, `ttl_ms`, and `max_bytes` inside `txn`, releasing
    /// pruned article blob references and recording the owner-signed `rpp-gap/1`.
    /// Only reads the wall clock when `ttl_ms` is configured.
    fn apply_retention_in_txn(
        txn: &WriteTransaction,
        group: &str,
        mut record: Value,
        sign_gap: impl FnOnce(u64, u64) -> io::Result<Value>,
    ) -> io::Result<(Value, Option<Value>)> {
        if roger_wire::wire::is_peer_board_group(group) {
            return Ok((record, None));
        }
        let high = int_field(&record, "high_water")? as u64;
        let pruned = int_field(&record, "pruned_through")? as u64;
        let keep_last = record.get("keep_last").and_then(Value::as_u64);
        let ttl_ms = record.get("ttl_ms").and_then(Value::as_i64);
        let max_bytes = record.get("max_bytes").and_then(Value::as_u64);

        let mut through = pruned;
        if let Some(keep) = keep_last {
            through = through.max(high.saturating_sub(keep));
        }
        if ttl_ms.is_some() || max_bytes.is_some() {
            let now_ms = match ttl_ms {
                Some(_) => Some(roger_wire::wire::now_unix_ms()?),
                None => None,
            };
            let articles = txn.open_table(ARTICLES).map_err(db_err)?;
            let envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
            let mut entries: Vec<(u64, Option<i64>, u64)> = Vec::new();
            for row in articles
                .range((group, through.saturating_add(1))..=(group, high))
                .map_err(db_err)?
            {
                let (key, value) = row.map_err(db_err)?;
                let art_no = key.value().1;
                let rec = decode(value.value())?;
                let committed = rec.get("committed_ms").and_then(Value::as_i64);
                let charged = if let Some(b) = rec.get("charged_bytes").and_then(Value::as_u64) {
                    b
                } else if max_bytes.is_some() {
                    let from = str_field(&rec, "from")?;
                    let mail = str_field(&rec, "mail")?;
                    let env_stored = envelopes
                        .get((from, mail))
                        .map_err(db_err)?
                        .ok_or_else(|| db_err("article lacks its envelope"))?;
                    let env = decode(env_stored.value())?
                        .get("envelope")
                        .cloned()
                        .ok_or_else(|| db_err("stored envelope missing"))?;
                    article_charged_bytes(&env)?
                } else {
                    0
                };
                entries.push((art_no, committed, charged));
            }
            if let (Some(ttl), Some(now)) = (ttl_ms, now_ms) {
                for &(art_no, committed, _) in &entries {
                    if committed.is_some_and(|c| c.saturating_add(ttl) <= now) {
                        through = through.max(art_no);
                    }
                }
            }
            if let Some(budget) = max_bytes {
                let budget = u128::from(budget);
                let mut total: u128 = entries
                    .iter()
                    .filter(|&&(art_no, _, _)| art_no > through)
                    .map(|&(_, _, b)| u128::from(b))
                    .sum();
                for &(art_no, _, b) in &entries {
                    if art_no <= through {
                        continue;
                    }
                    if total <= budget {
                        break;
                    }
                    through = art_no;
                    total = total.saturating_sub(u128::from(b));
                }
            }
        }
        if through <= pruned {
            return Ok((record, None));
        }

        let from_article = pruned + 1;
        let mut released = Vec::new();
        {
            let mut articles = txn.open_table(ARTICLES).map_err(db_err)?;
            let envelopes = txn.open_table(ENVELOPES).map_err(db_err)?;
            for row in articles
                .extract_if((group, from_article)..=(group, through), |_, _| true)
                .map_err(db_err)?
            {
                let (_, value) = row.map_err(db_err)?;
                let rec = decode(value.value())?;
                if let (Ok(from), Ok(mail)) = (str_field(&rec, "from"), str_field(&rec, "mail"))
                    && let Some(stored) = envelopes.get((from, mail)).map_err(db_err)?
                    && let Some(blob) = decode(stored.value())?
                        .get("envelope")
                        .and_then(|e| e.get("blob"))
                {
                    released.push(blob.clone());
                }
            }
        }
        for blob in released {
            crate::blob_store::release(txn, &blob)?;
        }
        let gap = sign_gap(from_article, through)?;
        Self::insert_gap_in(txn, group, through, &gap)?;
        record = set_field(&record, "pruned_through", Value::Int(through as i64))?;
        let full_gap = set_field(
            &set_field(&gap, "through_article", Value::Int(through as i64))?,
            "group",
            Value::str(group),
        )?;
        Ok((record, Some(full_gap)))
    }

    /// Record a verified owner-signed gap notice for a replica.
    pub fn put_gap(&self, group: &str, through: u64, gap: &Value) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        Self::insert_gap_in(&txn, group, through, gap)?;
        Self::advance_replica(&txn, group)?;
        txn.commit().map_err(db_err)
    }

    fn insert_gap_in(
        txn: &WriteTransaction,
        group: &str,
        through: u64,
        gap: &Value,
    ) -> io::Result<()> {
        let mut gaps = txn.open_table(GAPS).map_err(db_err)?;
        let is_new = gaps.get((group, through)).map_err(db_err)?.is_none();
        gaps.insert((group, through), canon_bytes(gap)?.as_slice())
            .map_err(db_err)?;
        if is_new {
            let mut meta = txn.open_table(META).map_err(db_err)?;
            let seq = match meta.get(META_NEXT_GAP_SEQ).map_err(db_err)? {
                Some(v) => bytes_i64(v.value())? as u64,
                None => 1,
            };
            meta.insert(META_NEXT_GAP_SEQ, i64_bytes(seq as i64 + 1).as_slice())
                .map_err(db_err)?;
            let entry = set_field(
                &set_field(gap, "through_article", Value::Int(through as i64))?,
                "group",
                Value::str(group),
            )?;
            txn.open_table(GAP_LOG)
                .map_err(db_err)?
                .insert(seq, canon_bytes(&entry)?.as_slice())
                .map_err(db_err)?;
        }
        Ok(())
    }

    pub fn mailbox_watermark(&self, client: &str) -> io::Result<u64> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let clients = txn.open_table(ENROLLED_CLIENTS).map_err(db_err)?;
        match clients.get(client).map_err(db_err)? {
            Some(v) => {
                u64::try_from(int_field(&decode(v.value())?, "next_seq")? - 1).map_err(db_err)
            }
            None => Ok(0),
        }
    }

    pub fn gap_watermark(&self) -> io::Result<u64> {
        Ok(self
            .meta(META_NEXT_GAP_SEQ)?
            .map(|b| bytes_i64(&b))
            .transpose()?
            .map_or(0, |n| (n - 1).max(0) as u64))
    }

    pub fn gaps_since(&self, after: u64, through: u64) -> io::Result<Vec<(u64, Value)>> {
        if after >= through {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(GAP_LOG).map_err(db_err)?;
        let mut out = Vec::new();
        for row in table.range((after + 1)..=through).map_err(db_err)? {
            let (k, v) = row.map_err(db_err)?;
            out.push((k.value(), decode(v.value())?));
        }
        Ok(out)
    }

    pub fn board_watermark(&self) -> io::Result<u64> {
        Ok(self
            .meta(META_NEXT_BOARD_SEQ)?
            .map(|b| bytes_i64(&b))
            .transpose()?
            .map_or(0, |n| (n - 1).max(0) as u64))
    }

    pub fn boards_since(&self, after: u64, through: u64) -> io::Result<Vec<(u64, String, Value)>> {
        if after >= through {
            return Ok(Vec::new());
        }
        let txn = self.db.begin_read().map_err(db_err)?;
        let log = txn.open_table(BOARD_LOG).map_err(db_err)?;
        let boards = txn.open_table(PEER_BOARDS).map_err(db_err)?;
        let mut latest_seq: std::collections::BTreeMap<u64, String> =
            std::collections::BTreeMap::new();
        let mut last_for_owner: std::collections::HashMap<String, u64> =
            std::collections::HashMap::new();
        for row in log.range((after + 1)..=through).map_err(db_err)? {
            let (k, v) = row.map_err(db_err)?;
            let seq = k.value();
            let owner = v.value().to_string();
            if let Some(prev) = last_for_owner.insert(owner.clone(), seq) {
                latest_seq.remove(&prev);
            }
            latest_seq.insert(seq, owner);
        }
        let mut out = Vec::new();
        for (seq, owner) in latest_seq {
            if let Some(rec) = boards.get(owner.as_str()).map_err(db_err)? {
                out.push((seq, owner, decode(rec.value())?));
            }
        }
        Ok(out)
    }

    fn advance_replica(txn: &WriteTransaction, group: &str) -> io::Result<()> {
        let mut progress = txn.open_table(PROGRESS).map_err(db_err)?;
        let mut after = progress
            .get(group)
            .map_err(db_err)?
            .map_or(0, |v| v.value());
        let articles = txn.open_table(ARTICLES).map_err(db_err)?;
        let gaps = txn.open_table(GAPS).map_err(db_err)?;
        loop {
            if articles.get((group, after + 1)).map_err(db_err)?.is_some() {
                after += 1;
                continue;
            }
            let Some(row) = gaps
                .range((group, after + 1)..=(group, u64::MAX))
                .map_err(db_err)?
                .next()
            else {
                break;
            };
            let (key, v) = row.map_err(db_err)?;
            if int_field(&decode(v.value())?, "from_article")? as u64 > after + 1 {
                break;
            }
            after = key.value().1;
        }
        progress.insert(group, after).map_err(db_err)?;
        Ok(())
    }
    pub fn replica_after(&self, group: &str) -> io::Result<u64> {
        let txn = self.db.begin_read().map_err(db_err)?;
        Ok(txn
            .open_table(PROGRESS)
            .map_err(db_err)?
            .get(group)
            .map_err(db_err)?
            .map_or(0, |v| v.value()))
    }
    pub fn gaps(&self, group: &str, after: u64) -> io::Result<Vec<Value>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(GAPS).map_err(db_err)?;
        let mut gaps = Vec::new();
        for row in table
            .range((group, after + 1)..=(group, u64::MAX))
            .map_err(db_err)?
        {
            let (key, v) = row.map_err(db_err)?;
            let g = set_field(
                &decode(v.value())?,
                "through_article",
                Value::Int(key.value().1 as i64),
            )?;
            gaps.push(set_field(&g, "group", Value::str(group))?);
        }
        Ok(gaps)
    }

    pub fn subscribe_local(&self, client: &str, pattern: &str, hlc: i64) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(SUBS_LOCAL)
            .map_err(db_err)?
            .insert((client, pattern), hlc)
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    pub fn unsubscribe_local(&self, client: &str, pattern: &str) -> io::Result<bool> {
        let txn = self.db.begin_write().map_err(db_err)?;
        let removed = txn
            .open_table(SUBS_LOCAL)
            .map_err(db_err)?
            .remove((client, pattern))
            .map_err(db_err)?
            .is_some();
        txn.commit().map_err(db_err)?;
        Ok(removed)
    }

    pub fn subscriptions(&self, client: &str) -> io::Result<Vec<String>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(SUBS_LOCAL).map_err(db_err)?;
        let mut out = Vec::new();
        for row in table.range((client, "")..).map_err(db_err)? {
            let (key, _) = row.map_err(db_err)?;
            let (c, pattern) = key.value();
            if c != client {
                break;
            }
            out.push(pattern.to_string());
        }
        Ok(out)
    }

    pub fn subscribe_downstream(&self, peer: &str, pattern: &str, hlc: i64) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(SUBS_DOWNSTREAM)
            .map_err(db_err)?
            .insert((peer, pattern), hlc)
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    pub fn unsubscribe_downstream(&self, peer: &str, pattern: &str) -> io::Result<()> {
        let txn = self.db.begin_write().map_err(db_err)?;
        txn.open_table(SUBS_DOWNSTREAM)
            .map_err(db_err)?
            .remove((peer, pattern))
            .map_err(db_err)?;
        txn.commit().map_err(db_err)
    }

    /// Downstream peers whose exact patterns match `group`.
    pub fn downstream_for(&self, group: &str) -> io::Result<Vec<String>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let table = txn.open_table(SUBS_DOWNSTREAM).map_err(db_err)?;
        let mut out: Vec<String> = Vec::new();
        for row in table.iter().map_err(db_err)? {
            let (key, _) = row.map_err(db_err)?;
            let (peer, pattern) = key.value();
            if roger_wire::wire::group_matches_pattern(group, pattern)
                && !out.iter().any(|p| p == peer)
            {
                out.push(peer.to_string());
            }
        }
        Ok(out)
    }

    /// Every distinct pattern with durable local or downstream interest.
    pub fn active_patterns(&self) -> io::Result<Vec<String>> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let mut out: Vec<String> = Vec::new();
        for def in [SUBS_LOCAL, SUBS_DOWNSTREAM] {
            let table = txn.open_table(def).map_err(db_err)?;
            for row in table.iter().map_err(db_err)? {
                let (key, _) = row.map_err(db_err)?;
                let pattern = key.value().1;
                if !out.iter().any(|p| p == pattern) {
                    out.push(pattern.to_string());
                }
            }
        }
        Ok(out)
    }
}
