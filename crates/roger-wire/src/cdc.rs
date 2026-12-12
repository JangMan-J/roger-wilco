//! Gear-hash normalized FastCDC (`256 KiB..=4 MiB`, `<= 1,048,576` chunks) and
//! `roger-blob-root/1` digest (`protocol.md` §3).

use crate::sha256::{Sha256, sha256};
use std::io;

pub const CDC_MIN: usize = 262_144;
pub const CDC_TARGET: usize = 1_048_576;
pub const CDC_MAX: usize = 4_194_304;

pub const MAX_INLINE_BLOB_CHUNKS: usize = 500;
pub const MAX_BLOB_CHUNKS: usize = 1_048_576;

const WARMUP_BYTES: usize = 64;

/// 19-bit mask tested across candidate chunk lengths `1,048,577..=4,194,304` (`protocol.md` §3).
const MASK_L: u64 = (1 << 18)
    | (1 << 20)
    | (1 << 23)
    | (1 << 25)
    | (1 << 28)
    | (1 << 30)
    | (1 << 33)
    | (1 << 35)
    | (1 << 38)
    | (1 << 40)
    | (1 << 43)
    | (1 << 45)
    | (1 << 48)
    | (1 << 50)
    | (1 << 53)
    | (1 << 55)
    | (1 << 58)
    | (1 << 60)
    | (1 << 63);

/// 21-bit mask tested across candidate chunk lengths `262,144..=1,048,576` (`protocol.md` §3).
const MASK_S: u64 = MASK_L | (1 << 13) | (1 << 15);

const _: () = {
    assert!(CDC_MIN >= WARMUP_BYTES);
    assert!(CDC_MIN < CDC_TARGET && CDC_TARGET < CDC_MAX);
    assert!(MASK_L.count_ones() == 19);
    assert!(MASK_S.count_ones() == 21);
    assert!((MASK_S & MASK_L) == MASK_L);
};

const fn splitmix64(i: u64) -> u64 {
    let mut x = i.wrapping_add(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^ (x >> 31)
}

const GEAR: [u64; 256] = {
    let mut table = [0u64; 256];
    let mut i = 0usize;
    while i < 256 {
        table[i] = splitmix64(i as u64);
        i += 1;
    }
    table
};

/// Select the next FastCDC cut length in `1..=window.len().min(CDC_MAX)` (`protocol.md` §3).
pub fn next_chunk_len(window: &[u8]) -> usize {
    let limit = window.len().min(CDC_MAX);
    if limit <= CDC_MIN {
        return limit;
    }

    let mut fp = 0u64;
    for &byte in &window[(CDC_MIN - WARMUP_BYTES)..(CDC_MIN - 1)] {
        fp = (fp << 1).wrapping_add(GEAR[byte as usize]);
    }

    let small_end = limit.min(CDC_TARGET);
    for (idx, &byte) in window.iter().enumerate().take(small_end).skip(CDC_MIN - 1) {
        fp = (fp << 1).wrapping_add(GEAR[byte as usize]);
        if (fp & MASK_S) == 0 {
            return idx + 1;
        }
    }

    for (idx, &byte) in window.iter().enumerate().take(limit).skip(small_end) {
        fp = (fp << 1).wrapping_add(GEAR[byte as usize]);
        if (fp & MASK_L) == 0 {
            return idx + 1;
        }
    }

    limit
}

/// Stream chunks from `reader` in bounded memory (`<= CDC_MAX`), invoking `on_chunk`
/// with `(chunk_len, chunk_sha256, chunk_bytes)` and enforcing `<= 1,048,576` chunks.
pub fn chunk_reader_with<R, F>(mut reader: R, mut on_chunk: F) -> io::Result<u64>
where
    R: io::Read,
    F: FnMut(u32, [u8; 32], &[u8]) -> io::Result<()>,
{
    let mut window = Vec::new();
    let mut read_buf = vec![0u8; 65_536];
    let mut total_bytes = 0u64;
    let mut chunk_count = 0usize;
    let mut eof = false;

    loop {
        while !eof && window.len() < CDC_MAX {
            let need = (CDC_MAX - window.len()).min(read_buf.len());
            match reader.read(&mut read_buf[..need]) {
                Ok(0) => eof = true,
                Ok(n) => window.extend_from_slice(&read_buf[..n]),
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            }
        }
        if window.is_empty() {
            break;
        }
        chunk_count += 1;
        if chunk_count > MAX_BLOB_CHUNKS {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("blob exceeds {MAX_BLOB_CHUNKS} chunks"),
            ));
        }
        let cut = next_chunk_len(&window);
        let slice = &window[..cut];
        let digest = sha256(slice);
        let len = cut as u32;
        on_chunk(len, digest, slice)?;
        total_bytes = total_bytes.checked_add(u64::from(len)).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "blob total_bytes overflow")
        })?;
        window.drain(..cut);
    }

    Ok(total_bytes)
}

/// Chunk `reader` into `(len, sha256)` descriptors (`&[u8]` implements `io::Read`).
pub fn chunk_reader<R: io::Read>(reader: R) -> io::Result<Vec<(u32, [u8; 32])>> {
    let mut chunks = Vec::new();
    chunk_reader_with(reader, |len, digest, _| {
        chunks.push((len, digest));
        Ok(())
    })?;
    Ok(chunks)
}

/// Compute `H("roger-blob-root/1\n" || u64be(total_bytes) || concat(u32be(len) || sha256))`.
pub fn blob_root_sha256(total_bytes: u64, chunks: &[(u32, [u8; 32])]) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"roger-blob-root/1\n");
    hasher.update(&total_bytes.to_be_bytes());
    for &(len, ref digest) in chunks {
        hasher.update(&len.to_be_bytes());
        hasher.update(digest);
    }
    hasher.finalize()
}

#[cfg(test)]
mod tests {
    use super::*;

    struct DripReader<'a> {
        data: &'a [u8],
        pos: usize,
        step: usize,
    }

    impl io::Read for DripReader<'_> {
        fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
            if self.pos >= self.data.len() {
                return Ok(0);
            }
            let n = out.len().min(self.step).min(self.data.len() - self.pos);
            out[..n].copy_from_slice(&self.data[self.pos..self.pos + n]);
            self.pos += n;
            Ok(n)
        }
    }

    /// Naive byte-at-a-time reference implementation from `protocol.md` §3
    /// (updating `fp` from byte 0 of each chunk without windowing optimizations).
    fn reference_chunks(data: &[u8]) -> Vec<(u32, [u8; 32])> {
        let mut out = Vec::new();
        let mut start = 0usize;
        while start < data.len() {
            let rem = &data[start..];
            let max_len = rem.len().min(CDC_MAX);
            let cut = if max_len <= CDC_MIN {
                max_len
            } else {
                let mut fp = 0u64;
                let mut chosen = max_len;
                for (i, &b) in rem[..max_len].iter().enumerate() {
                    fp = (fp << 1).wrapping_add(GEAR[b as usize]);
                    let candidate_len = i + 1;
                    if (CDC_MIN..=CDC_TARGET).contains(&candidate_len) && (fp & MASK_S) == 0 {
                        chosen = candidate_len;
                        break;
                    }
                    if candidate_len > CDC_TARGET && (fp & MASK_L) == 0 {
                        chosen = candidate_len;
                        break;
                    }
                }
                chosen
            };
            out.push((cut as u32, sha256(&rem[..cut])));
            start += cut;
        }
        out
    }

    #[test]
    fn fastcdc_matches_naive_spec_and_drip_reader_and_caps_at_max() {
        assert!(chunk_reader(&b""[..]).unwrap().is_empty());

        let short = b"hello blob";
        assert_eq!(
            chunk_reader(&short[..]).unwrap(),
            vec![(short.len() as u32, sha256(short))]
        );

        let zeros = vec![0u8; CDC_MAX + 500];
        let zero_chunks = chunk_reader(&zeros[..]).unwrap();
        assert_eq!(zero_chunks.len(), 2);
        assert_eq!(zero_chunks[0].0 as usize, CDC_MAX);
        assert_eq!(zero_chunks[1].0 as usize, 500);

        let mut sample = vec![0u8; 2_600_000];
        let mut state = 1u64;
        for chunk8 in sample.as_chunks_mut::<8>().0 {
            state = splitmix64(state);
            chunk8.copy_from_slice(&state.to_le_bytes());
        }

        let expected = reference_chunks(&sample);
        assert!(expected.len() >= 2);
        let direct = chunk_reader(&sample[..]).unwrap();
        let dripped = chunk_reader(DripReader {
            data: &sample,
            pos: 0,
            step: 137,
        })
        .unwrap();
        assert_eq!(direct, expected);
        assert_eq!(dripped, expected);
        assert_eq!(
            direct.iter().map(|(l, _)| u64::from(*l)).sum::<u64>(),
            sample.len() as u64
        );
    }
}
