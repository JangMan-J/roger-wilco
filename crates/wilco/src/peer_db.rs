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

const META_SELF_CHAIN: &str = "self_chain";
const META_OWNER_CHAIN: &str = "owner_chain";
const META_HLC_LAST: &str = "hlc_last";
const META_LAST_LEAVE_HLC: &str = "last_leave_hlc";
const META_NEXT_SLOT: &str = "next_slot";

fn db_err(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("peer.redb: {e}"))
}

fn decode(bytes: &[u8]) -> io::Result<Value> {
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
    db: Database,
}

impl PeerDb {
    pub fn open(path: &Path) -> io::Result<Self> {
        let db = Database::create(path).map_err(db_err)?;
        let txn = db.begin_write().map_err(db_err)?;
        for def in [META, ADMITTED_PEERS, ENROLLED_CLIENTS, PINS, JOIN_RECORDS] {
            txn.open_table(def).map_err(db_err)?;
        }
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
