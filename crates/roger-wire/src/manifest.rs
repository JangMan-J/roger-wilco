//! 36-byte binary blob manifest codec and page-boundary verifier (`protocol.md` §3).

use crate::cdc::{CDC_MAX, MAX_BLOB_CHUNKS, blob_root_sha256};
use crate::sha256::sha256;
use std::io;

pub const MANIFEST_ENTRY_BYTES: usize = 36;
pub type ManifestEntry = (u32, [u8; 32]);

pub fn encode_manifest(chunks: &[ManifestEntry]) -> io::Result<Vec<u8>> {
    if chunks.is_empty() || chunks.len() > MAX_BLOB_CHUNKS {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "expected 1..={MAX_BLOB_CHUNKS} manifest chunks, got {}",
                chunks.len()
            ),
        ));
    }
    let mut out = Vec::with_capacity(chunks.len() * MANIFEST_ENTRY_BYTES);
    for &(len, ref digest) in chunks {
        if len == 0 || (len as usize) > CDC_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("chunk length {len} outside 1..={CDC_MAX}"),
            ));
        }
        out.extend_from_slice(&len.to_be_bytes());
        out.extend_from_slice(digest);
    }
    Ok(out)
}

pub fn decode_manifest(
    raw: &[u8],
    expected_total_bytes: u64,
    expected_chunk_count: usize,
    expected_root: &[u8; 32],
) -> io::Result<Vec<ManifestEntry>> {
    if !(1..=MAX_BLOB_CHUNKS).contains(&expected_chunk_count) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("manifest chunk_count {expected_chunk_count} outside 1..={MAX_BLOB_CHUNKS}"),
        ));
    }
    let expected_bytes = expected_chunk_count
        .checked_mul(MANIFEST_ENTRY_BYTES)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "manifest_bytes overflow"))?;
    if raw.len() != expected_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "expected {expected_bytes} manifest bytes, got {}",
                raw.len()
            ),
        ));
    }

    let mut chunks = Vec::with_capacity(expected_chunk_count);
    let mut sum_bytes = 0u64;
    for entry in raw.as_chunks::<MANIFEST_ENTRY_BYTES>().0 {
        let len = u32::from_be_bytes([entry[0], entry[1], entry[2], entry[3]]);
        if len == 0 || (len as usize) > CDC_MAX {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("manifest entry length {len} outside 1..={CDC_MAX}"),
            ));
        }
        sum_bytes = sum_bytes.checked_add(u64::from(len)).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "manifest total_bytes overflow")
        })?;
        let mut digest = [0u8; 32];
        digest.copy_from_slice(&entry[4..36]);
        chunks.push((len, digest));
    }

    if sum_bytes != expected_total_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("manifest sum {sum_bytes} != expected {expected_total_bytes}"),
        ));
    }
    if blob_root_sha256(expected_total_bytes, &chunks) != *expected_root {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "manifest root_sha256 mismatch",
        ));
    }
    Ok(chunks)
}

/// Page-fed verifier for out-of-line binary manifests (`<= 36 MiB`, `protocol.md` §3).
/// Handles 36-byte entries crossing 4 MiB bulk record boundaries cleanly.
pub struct ManifestPages {
    total_bytes: u64,
    chunk_count: usize,
    manifest_bytes: usize,
    manifest_sha256: [u8; 32],
    root_sha256: [u8; 32],
    buf: Vec<u8>,
}

impl ManifestPages {
    pub fn new(
        total_bytes: u64,
        chunk_count: usize,
        manifest_bytes: usize,
        manifest_sha256: [u8; 32],
        root_sha256: [u8; 32],
    ) -> io::Result<Self> {
        if !(1..=MAX_BLOB_CHUNKS).contains(&chunk_count) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("chunk_count {chunk_count} outside 1..={MAX_BLOB_CHUNKS}"),
            ));
        }
        let expected_bytes = chunk_count
            .checked_mul(MANIFEST_ENTRY_BYTES)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "manifest_bytes overflow"))?;
        if manifest_bytes != expected_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("manifest_bytes {manifest_bytes} != 36 * {chunk_count}"),
            ));
        }
        Ok(Self {
            total_bytes,
            chunk_count,
            manifest_bytes,
            manifest_sha256,
            root_sha256,
            buf: Vec::with_capacity(manifest_bytes.min(CDC_MAX)),
        })
    }

    pub fn bytes_received(&self) -> usize {
        self.buf.len()
    }

    pub fn is_complete(&self) -> bool {
        self.buf.len() == self.manifest_bytes
    }

    pub fn push_page(&mut self, page: &[u8]) -> io::Result<()> {
        if page.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "empty manifest bulk record",
            ));
        }
        if self.buf.len() + page.len() > self.manifest_bytes {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest page overruns expected manifest_bytes",
            ));
        }
        self.buf.extend_from_slice(page);
        Ok(())
    }

    /// Verify `manifest_sha256`, entry bounds, `total_bytes`, and `root_sha256`,
    /// returning `(verified_raw_manifest, decoded_chunks)`.
    pub fn finish(self) -> io::Result<(Vec<u8>, Vec<ManifestEntry>)> {
        if self.buf.len() != self.manifest_bytes {
            return Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "incomplete manifest: got {} of {} bytes",
                    self.buf.len(),
                    self.manifest_bytes
                ),
            ));
        }
        if sha256(&self.buf) != self.manifest_sha256 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "manifest_sha256 mismatch",
            ));
        }
        let entries = decode_manifest(
            &self.buf,
            self.total_bytes,
            self.chunk_count,
            &self.root_sha256,
        )?;
        Ok((self.buf, entries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_entry_pages_and_nine_page_1m_chunk_ceiling() {
        // Small split case across 108 bytes ([1, 35, 36, 35, 1]).
        let small = vec![
            (100u32, sha256(b"c0")),
            (200u32, sha256(b"c1")),
            (300u32, sha256(b"c2")),
        ];
        let raw_small = encode_manifest(&small).unwrap();
        assert_eq!(raw_small.len(), 108);
        let root_small = blob_root_sha256(600, &small);
        let digest_small = sha256(&raw_small);

        let mut verifier =
            ManifestPages::new(600, 3, raw_small.len(), digest_small, root_small).unwrap();
        let mut cursor = 0usize;
        for step in [1usize, 35, 36, 35, 1] {
            verifier
                .push_page(&raw_small[cursor..cursor + step])
                .unwrap();
            cursor += step;
        }
        assert!(verifier.push_page(b"x").is_err());
        let (_, parsed_small) = verifier.finish().unwrap();
        assert_eq!(parsed_small, small);

        // Short finish rejected.
        let mut short_v =
            ManifestPages::new(600, 3, raw_small.len(), digest_small, root_small).unwrap();
        short_v.push_page(&raw_small[..50]).unwrap();
        assert!(short_v.finish().is_err());

        // Exact 1,048,576-chunk ceiling = 36 MiB across nine 4 MiB records
        // (4,194,304 % 36 == 16, so entries split across every page boundary).
        let entry = (1u32, sha256(b"x"));
        let max_chunks = vec![entry; MAX_BLOB_CHUNKS];
        let raw_max = encode_manifest(&max_chunks).unwrap();
        assert_eq!(raw_max.len(), 9 * CDC_MAX);
        let total = MAX_BLOB_CHUNKS as u64;
        let root_max = blob_root_sha256(total, &max_chunks);
        let digest_max = sha256(&raw_max);

        let mut nine_page =
            ManifestPages::new(total, MAX_BLOB_CHUNKS, raw_max.len(), digest_max, root_max)
                .unwrap();
        for page in raw_max.chunks(CDC_MAX) {
            nine_page.push_page(page).unwrap();
        }
        let (_, decoded_max) = nine_page.finish().unwrap();
        assert_eq!(decoded_max.len(), MAX_BLOB_CHUNKS);
        assert_eq!(decoded_max[0], entry);
        assert_eq!(decoded_max[MAX_BLOB_CHUNKS - 1], entry);

        // 1,048,577 chunks rejected on encode, decode, and ManifestPages::new.
        let over = vec![entry; MAX_BLOB_CHUNKS + 1];
        assert!(encode_manifest(&over).is_err());
        assert!(decode_manifest(&raw_max, total, MAX_BLOB_CHUNKS + 1, &root_max).is_err());
        assert!(
            ManifestPages::new(
                total,
                MAX_BLOB_CHUNKS + 1,
                (MAX_BLOB_CHUNKS + 1) * MANIFEST_ENTRY_BYTES,
                digest_max,
                root_max,
            )
            .is_err()
        );
    }
}
