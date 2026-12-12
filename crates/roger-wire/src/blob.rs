//! Shared §3 blob descriptor and immutable on-disk encoding. No socket or DB I/O.
use crate::canon::{Value, canon_bytes, parse_json_value};
use crate::cdc::{
    CDC_MAX, MAX_BLOB_CHUNKS, MAX_INLINE_BLOB_CHUNKS, blob_root_sha256, chunk_reader_with,
};
use crate::manifest::{MANIFEST_ENTRY_BYTES, ManifestEntry, ManifestPages, encode_manifest};
use crate::sha256::{hex_decode_fixed, hex_encode, sha256, sha256_hex};
use crate::wire::{atomic_write_file, atomic_write_with, sync_dir};
use std::collections::HashSet;
use std::fs::{self, File};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};

pub type Digest = [u8; 32];
fn invalid() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidData,
        "invalid blob descriptor or content",
    )
}
fn number(v: &Value, k: &str) -> io::Result<u64> {
    v.get(k).and_then(Value::as_u64).ok_or_else(invalid)
}
pub fn digest(v: &Value, k: &str) -> io::Result<Digest> {
    hex_decode_fixed(v.get(k).and_then(Value::as_str).ok_or_else(invalid)?)
}

/// Metadata validated before accepting any manifest bytes.
pub struct Descriptor {
    pub root: Digest,
    pub total: u64,
    pub count: usize,
    pub value: Value,
    inline: Vec<ManifestEntry>,
    manifest_hash: Option<Digest>,
}
impl Descriptor {
    pub fn parse(v: &Value) -> io::Result<Self> {
        let root = digest(v, "root_sha256")?;
        let total = number(v, "total_bytes")?;
        let mut inline = Vec::new();
        let fields = v.as_obj().ok_or_else(invalid)?.len();
        let (count, manifest_hash) = if let Some(chunks) = v.get("chunks") {
            let chunks = chunks.as_arr().ok_or_else(invalid)?;
            if fields != 3 || !(1..=MAX_INLINE_BLOB_CHUNKS).contains(&chunks.len()) {
                return Err(invalid());
            }
            let mut sum = 0;
            for chunk in chunks {
                let len = number(chunk, "len")?;
                if !(1..=CDC_MAX as u64).contains(&len)
                    || chunk.as_obj().ok_or_else(invalid)?.len() != 2
                {
                    return Err(invalid());
                }
                sum += len;
                inline.push((len as u32, digest(chunk, "sha256")?));
            }
            if sum != total || blob_root_sha256(total, &inline) != root {
                return Err(invalid());
            }
            (inline.len(), None)
        } else {
            let n = usize::try_from(number(v, "chunk_count")?).map_err(|_| invalid())?;
            if fields != 5
                || !(MAX_INLINE_BLOB_CHUNKS + 1..=MAX_BLOB_CHUNKS).contains(&n)
                || number(v, "manifest_bytes")? != (n * MANIFEST_ENTRY_BYTES) as u64
                || !(n as u64..=n as u64 * CDC_MAX as u64).contains(&total)
            {
                return Err(invalid());
            }
            (n, Some(digest(v, "manifest_sha256")?))
        };
        Ok(Self {
            root,
            total,
            count,
            value: v.clone(),
            inline,
            manifest_hash,
        })
    }
    pub fn pages(&self) -> io::Result<ManifestPages> {
        ManifestPages::new(
            self.total,
            self.count,
            self.count * MANIFEST_ENTRY_BYTES,
            self.manifest_hash.ok_or_else(invalid)?,
            self.root,
        )
    }
    pub fn indirect(&self) -> bool {
        self.manifest_hash.is_some()
    }
    pub fn summary(&self) -> Value {
        Value::obj(vec![
            ("total_bytes".into(), Value::Int(self.total as i64)),
            ("chunk_count".into(), Value::Int(self.count as i64)),
            ("root_sha256".into(), Value::str(hex_encode(&self.root))),
        ])
    }
}

#[derive(Clone)]
pub struct BlobFiles(pub PathBuf);
impl BlobFiles {
    pub fn chunk(&self, hash: &Digest) -> PathBuf {
        let hex = hex_encode(hash);
        self.0.join("chunks").join(&hex[..2]).join(hex)
    }
    pub fn manifest(&self, root: &Digest) -> PathBuf {
        self.0.join("manifests").join(hex_encode(root))
    }
    fn metadata(&self, root: &Digest) -> PathBuf {
        self.0.join("descriptors").join(hex_encode(root))
    }
    pub fn descriptor(&self, root: &Digest) -> io::Result<Descriptor> {
        let d = Descriptor::parse(&parse_json_value(&fs::read_to_string(
            self.metadata(root),
        )?)?)?;
        if d.root != *root {
            return Err(invalid());
        }
        Ok(d)
    }
    pub fn entries(&self, d: &Descriptor) -> io::Result<Vec<ManifestEntry>> {
        if !d.indirect() {
            return Ok(d.inline.clone());
        }
        let mut pages = d.pages()?;
        let mut file = File::open(self.manifest(&d.root))?;
        let mut buf = vec![0; CDC_MAX];
        loop {
            let n = file.read(&mut buf)?;
            if n == 0 {
                break;
            }
            pages.push_page(&buf[..n])?;
        }
        Ok(pages.finish()?.1)
    }
    pub fn read(&self, entry: ManifestEntry) -> io::Result<Vec<u8>> {
        read_verified(&mut File::open(self.chunk(&entry.1))?, entry)
    }
    pub fn put(&self, entry: ManifestEntry, data: &[u8]) -> io::Result<()> {
        if data.len() != entry.0 as usize || sha256(data) != entry.1 {
            return Err(invalid());
        }
        atomic_write_file(&self.chunk(&entry.1), data, true)
    }
    pub fn sync(&self, d: &Descriptor) -> io::Result<()> {
        // The final file's parent was synced on publication. Persist new fanout directories too.
        sync_dir(&self.0.join("chunks"))?;
        if d.indirect() {
            sync_dir(&self.0.join("manifests"))?;
        }
        sync_dir(&self.0)?;
        sync_dir(self.0.parent().ok_or_else(invalid)?)
    }
    fn remember(&self, d: &Descriptor) -> io::Result<()> {
        atomic_write_file(&self.metadata(&d.root), &canon_bytes(&d.value)?, true)?;
        self.sync(d)
    }
    /// Local immutable source for a pending send; no later access to the original file is needed.
    pub fn ingest(&self, reader: impl Read) -> io::Result<Value> {
        let mut entries = Vec::new();
        let total = chunk_reader_with(reader, |len, hash, data| {
            if self.read((len, hash)).is_err() {
                atomic_write_file(&self.chunk(&hash), data, true)?;
            }
            entries.push((len, hash));
            Ok(())
        })?;
        let root = blob_root_sha256(total, &entries);
        let mut fields = vec![
            ("root_sha256".into(), Value::str(hex_encode(&root))),
            ("total_bytes".into(), Value::Int(total as i64)),
        ];
        if entries.len() <= MAX_INLINE_BLOB_CHUNKS {
            fields.push((
                "chunks".into(),
                Value::Arr(
                    entries
                        .iter()
                        .map(|(len, h)| {
                            Value::obj(vec![
                                ("len".into(), Value::Int(*len as i64)),
                                ("sha256".into(), Value::str(hex_encode(h))),
                            ])
                        })
                        .collect(),
                ),
            ));
        } else {
            let raw = encode_manifest(&entries)?;
            fields.extend([
                ("chunk_count".into(), Value::Int(entries.len() as i64)),
                ("manifest_bytes".into(), Value::Int(raw.len() as i64)),
                ("manifest_sha256".into(), Value::str(sha256_hex(&raw))),
            ]);
            atomic_write_file(&self.manifest(&root), &raw, true)?;
        }
        let value = Value::obj(fields);
        self.remember(&Descriptor::parse(&value)?)?;
        Ok(value)
    }
    /// Clone immutable chunks into a separately retained local store, falling back to a verified copy.
    pub fn import(
        &self,
        source: &Self,
        d: &Descriptor,
        entries: &[ManifestEntry],
    ) -> io::Result<()> {
        let mut seen = HashSet::new();
        for &entry in entries {
            if !seen.insert(entry) || self.read(entry).is_ok() {
                continue;
            }
            let mut from = File::open(source.chunk(&entry.1))?;
            atomic_write_with(&self.chunk(&entry.1), true, |out| {
                clone_or_copy(&mut from, out, entry)
            })?;
        }
        if d.indirect() {
            atomic_write_file(&self.manifest(&d.root), &encode_manifest(entries)?, true)?;
        }
        self.remember(d)
    }
    pub fn export(&self, d: &Descriptor, path: &Path) -> io::Result<()> {
        let entries = self.entries(d)?;
        atomic_write_with(path, true, |out| {
            if let [entry] = entries.as_slice() {
                return clone_or_copy(&mut File::open(self.chunk(&entry.1))?, out, *entry);
            }
            for entry in entries {
                out.write_all(&self.read(entry)?)?;
            }
            Ok(())
        })
    }
    pub fn slice(&self, d: &Descriptor, offset: u64, len: usize) -> io::Result<Vec<u8>> {
        if !(1..=65536).contains(&len) || offset > d.total {
            return Err(invalid());
        }
        let mut data = Vec::with_capacity(len);
        let mut pos = 0;
        for entry in self.entries(d)? {
            if pos + u64::from(entry.0) > offset {
                let chunk = self.read(entry)?;
                let start = offset.saturating_sub(pos) as usize;
                data.extend_from_slice(&chunk[start..chunk.len().min(start + len - data.len())]);
                if data.len() == len {
                    break;
                }
            }
            pos += u64::from(entry.0);
        }
        Ok(data)
    }
}
fn read_verified(file: &mut File, (len, hash): ManifestEntry) -> io::Result<Vec<u8>> {
    let mut data = Vec::with_capacity(len as usize);
    file.take(u64::from(len) + 1).read_to_end(&mut data)?;
    if data.len() != len as usize || sha256(&data) != hash {
        return Err(invalid());
    }
    Ok(data)
}
fn clone_or_copy(from: &mut File, to: &mut File, entry: ManifestEntry) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        use std::io::Seek;
        use std::os::fd::AsRawFd;
        unsafe extern "C" {
            fn ioctl(fd: i32, request: std::ffi::c_ulong, ...) -> i32;
        }
        // SAFETY: Linux FICLONE takes two live file descriptors, not a pointer.
        if unsafe { ioctl(to.as_raw_fd(), 0x40049409, from.as_raw_fd()) } == 0 {
            to.rewind()?;
            read_verified(to, entry)?;
            return Ok(());
        }
    }
    to.write_all(&read_verified(from, entry)?)
}
