//! Blob custody. File verification and publication happen before the caller's
//! write transaction. A lease bridges the manifest diff and that commit.
use crate::peer_db::{PeerDb, db_err, decode};
use redb::{ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use roger_wire::blob::{BlobFiles, Descriptor, Digest, digest};
use roger_wire::canon::{Value, canon_bytes};
use roger_wire::manifest::ManifestEntry;
use std::collections::HashMap;
use std::io;
use std::sync::{Arc, Mutex};

const ROOTS: TableDefinition<Digest, &[u8]> = TableDefinition::new("BLOB_MANIFESTS");
const REFS: TableDefinition<Digest, (u32, u64)> = TableDefinition::new("BLOB_CHUNK_REFS");
// A root's distinct digests allow settlement without reading manifest files in a transaction.
const MEMBERS: TableDefinition<(Digest, Digest), ()> = TableDefinition::new("BLOB_MEMBERS");
type Active = Arc<Mutex<HashMap<Digest, usize>>>;

pub struct BlobStore {
    pub files: BlobFiles,
    active: Active,
}

impl BlobStore {
    pub fn new(files: BlobFiles) -> Self {
        Self {
            files,
            active: Active::default(),
        }
    }
    pub fn local(&self, client: &str) -> BlobFiles {
        BlobFiles(self.files.0.join("local").join(client))
    }
    pub fn lease(&self, d: Descriptor) -> TransferLease {
        *self.active.lock().unwrap().entry(d.root).or_default() += 1;
        TransferLease {
            active: self.active.clone(),
            descriptor: d,
            entries: Vec::new(),
            unique: HashMap::new(),
        }
    }
    pub fn open(&self, db: &PeerDb, root: Digest) -> io::Result<TransferLease> {
        let mut lease = self.lease(db.blob(root)?);
        lease.pin(self.files.entries(&lease.descriptor)?)?;
        // Settlement might have removed the last reference while reading the
        // manifest. Re-check under the newly acquired chunk pins before ready.
        db.blob(root)?;
        Ok(lease)
    }
    pub fn import(&self, client: &str, d: Descriptor) -> io::Result<TransferLease> {
        let mut lease = self.lease(d);
        let source = self.local(client);
        lease.pin(source.entries(&lease.descriptor)?)?;
        self.files
            .import(&source, &lease.descriptor, &lease.entries)?;
        Ok(lease)
    }
    /// Retirement is event-driven by settlement. A transfer pins incoming and
    /// matched files before checking them, under this same mutex.
    pub fn collect(&self, db: &PeerDb) -> io::Result<()> {
        let active = self.active.lock().unwrap();
        let txn = db.db.begin_write().map_err(db_err)?;
        {
            let mut refs = txn.open_table(REFS).map_err(db_err)?;
            let mut unused = Vec::new();
            for row in refs.iter().map_err(db_err)? {
                let (hash, v) = row.map_err(db_err)?;
                if v.value().1 == 0 && !active.contains_key(&hash.value()) {
                    unused.push(hash.value());
                }
            }
            for hash in unused {
                refs.remove(hash).map_err(db_err)?;
                match std::fs::remove_file(self.files.chunk(&hash)) {
                    Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
                    _ => {}
                }
            }
        }
        txn.commit().map_err(db_err)
    }
}

pub struct TransferLease {
    active: Active,
    pub descriptor: Descriptor,
    pub entries: Vec<ManifestEntry>,
    pub unique: HashMap<Digest, u32>,
}
impl TransferLease {
    pub fn pin(&mut self, entries: Vec<ManifestEntry>) -> io::Result<()> {
        let mut unique = HashMap::new();
        for &(len, hash) in &entries {
            if unique.insert(hash, len).is_some_and(|prev| prev != len) {
                return Err(db_err("inconsistent chunk lengths"));
            }
        }
        let mut active = self.active.lock().unwrap();
        for &h in unique.keys() {
            *active.entry(h).or_default() += 1;
        }
        self.entries = entries;
        self.unique = unique;
        Ok(())
    }
    pub fn retain(&self, txn: &WriteTransaction) -> io::Result<()> {
        let d = &self.descriptor;
        let mut roots = txn.open_table(ROOTS).map_err(db_err)?;
        let count = match roots.get(d.root).map_err(db_err)? {
            Some(v) => decode(v.value())?
                .get("ref_count")
                .and_then(Value::as_i64)
                .ok_or_else(|| db_err("missing blob count"))?,
            None => 0,
        };
        if count == 0 {
            let mut refs = txn.open_table(REFS).map_err(db_err)?;
            let mut members = txn.open_table(MEMBERS).map_err(db_err)?;
            for (&hash, &len) in &self.unique {
                let n = refs.get(hash).map_err(db_err)?.map_or(0, |v| v.value().1);
                refs.insert(hash, (len, n + 1)).map_err(db_err)?;
                members.insert((d.root, hash), ()).map_err(db_err)?;
            }
        }
        let record = Value::obj(vec![
            ("blob".into(), d.value.clone()),
            ("ref_count".into(), Value::Int(count + 1)),
        ]);
        roots
            .insert(d.root, canon_bytes(&record)?.as_slice())
            .map_err(db_err)?;
        Ok(())
    }
}
impl Drop for TransferLease {
    fn drop(&mut self) {
        let mut active = self.active.lock().unwrap();
        for hash in self
            .unique
            .keys()
            .chain(std::iter::once(&self.descriptor.root))
        {
            if let Some(n) = active.get_mut(hash) {
                *n -= 1;
                if *n == 0 {
                    active.remove(hash);
                }
            }
        }
    }
}

pub fn release(txn: &WriteTransaction, blob: &Value) -> io::Result<()> {
    let root = digest(blob, "root_sha256")?;
    let mut roots = txn.open_table(ROOTS).map_err(db_err)?;
    let record = decode(
        roots
            .get(root)
            .map_err(db_err)?
            .ok_or_else(|| db_err("missing blob reference"))?
            .value(),
    )?;
    let count = record
        .get("ref_count")
        .and_then(Value::as_i64)
        .ok_or_else(|| db_err("missing blob count"))?;
    if count > 1 {
        let next = Value::obj(vec![
            ("blob".into(), blob.clone()),
            ("ref_count".into(), Value::Int(count - 1)),
        ]);
        roots
            .insert(root, canon_bytes(&next)?.as_slice())
            .map_err(db_err)?;
    } else {
        roots.remove(root).map_err(db_err)?;
        let mut refs = txn.open_table(REFS).map_err(db_err)?;
        let mut members = txn.open_table(MEMBERS).map_err(db_err)?;
        for entry in members
            .extract_if((root, [0; 32])..=(root, [255; 32]), |_, _| true)
            .map_err(db_err)?
        {
            let hash = entry.map_err(db_err)?.0.value().1;
            let (len, n) = refs
                .get(hash)
                .map_err(db_err)?
                .ok_or_else(|| db_err("missing chunk reference"))?
                .value();
            refs.insert(hash, (len, n - 1)).map_err(db_err)?;
        }
    }
    Ok(())
}

impl PeerDb {
    pub fn blob(&self, root: Digest) -> io::Result<Descriptor> {
        let txn = self.db.begin_read().map_err(db_err)?;
        let t = txn.open_table(ROOTS).map_err(db_err)?;
        let row = t
            .get(root)
            .map_err(db_err)?
            .ok_or_else(|| io::Error::new(io::ErrorKind::NotFound, "unknown blob"))?;
        Descriptor::parse(
            decode(row.value())?
                .get("blob")
                .ok_or_else(|| db_err("missing blob descriptor"))?,
        )
    }
}

pub fn init(txn: &WriteTransaction) -> io::Result<()> {
    txn.open_table(ROOTS).map_err(db_err)?;
    txn.open_table(REFS).map_err(db_err)?;
    txn.open_table(MEMBERS).map_err(db_err)?;
    Ok(())
}
