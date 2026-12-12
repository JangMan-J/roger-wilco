//! RPP protocol constants, identifier/group validators, framing, and
//! crash-safe atomic file writes (`protocol.md` §§1–5, `implementation.md` §§1, 5).

use crate::canon::{Value, canon_bytes};
use crate::sha256::sha256;
use std::fs::{File, OpenOptions};
use std::io::{self, Write as _};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

pub const RPP_PROTOCOL: &str = "rpp";
pub const RPP_ALPN: &[u8] = b"rpp";
pub const DEFAULT_QUIC_PORT: u16 = 9420;
pub const IPC_VERSION: i64 = 1;

pub const MAX_CONTROL_FRAME_BYTES: usize = 524_288;
pub const MAX_HEADERS: usize = 32;
pub const MAX_SERIALIZED_HEADERS: usize = 131_072;
pub const MAX_INLINE_BODY_BYTES: usize = 16_384;
pub const MAX_NICK_BYTES: usize = 1_024;
pub const MAX_ID_TOKEN_BYTES: usize = 128;

pub const ID32_HEX_LEN: usize = 64;
pub const MAX_KEY_ROTATIONS: u64 = 64;
pub const MAX_VIA_HOPS: usize = 64;

pub const MAX_CLOCK_SKEW_MS: i64 = 300_000;
pub const DEFAULT_PASS_TTL_MS: i64 = 600_000;
pub const MAX_PASS_ATTEMPTS: u8 = 3;
pub const DEFAULT_OFFER_TTL_MS: i64 = 300_000;

pub const MAX_BULK_RECORD_DATA_BYTES: usize = 4_194_304;
pub const MAX_BULK_RECORD_FRAME_BYTES: usize = 4 + 32 + MAX_BULK_RECORD_DATA_BYTES;
pub const BULK_STREAM_TERMINATOR: [u8; 4] = [0, 0, 0, 0];

static TEMP_FILE_SEQ: AtomicU64 = AtomicU64::new(0);

pub fn now_unix_ms() -> io::Result<i64> {
    let dur = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|e| io::Error::other(format!("system clock before UNIX_EPOCH: {e}")))?;
    i64::try_from(dur.as_millis())
        .map_err(|_| io::Error::other("system clock overflows i64 milliseconds"))
}

/// True iff `raw` is a 64-character lowercase hexadecimal `id32` (`protocol.md` §2).
pub fn is_id32(raw: &str) -> bool {
    raw.len() == ID32_HEX_LEN
        && raw
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

pub fn check_id32(raw: &str, context: &str) -> io::Result<()> {
    if is_id32(raw) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected 64-char lowercase hex id32 for {context}, got {raw:?}"),
        ))
    }
}

/// Validate a `mail` ID or `op` `id` (`1..=128` ASCII bytes in `0x21..=0x7e` excluding `/`).
pub fn is_valid_token_id(s: &str) -> bool {
    !s.is_empty()
        && s.len() <= MAX_ID_TOKEN_BYTES
        && s.bytes().all(|b| (0x21..=0x7e).contains(&b) && b != b'/')
}

pub fn check_token_id(s: &str, context: &str) -> io::Result<()> {
    if is_valid_token_id(s) {
        Ok(())
    } else {
        Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid {context} identifier {s:?}"),
        ))
    }
}

fn is_valid_segment(seg: &str) -> bool {
    !seg.is_empty()
        && seg
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// Validate an unqualified local group name (`ops`, `ops.msg`, `a.b.c`, `protocol.md` §4).
pub fn is_valid_local_group_name(local: &str) -> bool {
    !local.is_empty() && local.split('.').all(is_valid_segment)
}

fn validate_qualified_group(input: &str, allow_wildcards: bool) -> io::Result<(&str, bool)> {
    let Some((owner, rest)) = input.split_once('.') else {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("expected '<id32>.<segments>', got {input:?}"),
        ));
    };
    check_id32(owner, "group owner")?;
    if rest.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("empty group local name in {input:?}"),
        ));
    }
    let mut has_wildcard = false;
    for seg in rest.split('.') {
        if allow_wildcards && seg == "*" {
            has_wildcard = true;
        } else if !is_valid_segment(seg) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid group segment {seg:?} in {input:?}"),
            ));
        }
    }
    Ok((owner, has_wildcard))
}

/// Validate concrete qualified group `<peer_id32>.<seg>[.<seg>]*`, returning `<peer_id32>`.
pub fn validate_group_name(group: &str) -> io::Result<&str> {
    validate_qualified_group(group, false).map(|(owner, _)| owner)
}

/// Validate subscription pattern `<peer_id32>.<seg_or_star>[.<seg_or_star>]*`.
pub fn validate_group_pattern(pattern: &str) -> io::Result<(&str, bool)> {
    validate_qualified_group(pattern, true)
}

/// Whole-segment pattern match within one peer's namespace (`protocol.md` §4).
pub fn group_matches_pattern(group: &str, pattern: &str) -> bool {
    let Ok(g_owner) = validate_group_name(group) else {
        return false;
    };
    let Ok((p_owner, _)) = validate_group_pattern(pattern) else {
        return false;
    };
    if g_owner != p_owner {
        return false;
    }
    let g_rest = &group[ID32_HEX_LEN + 1..];
    let p_rest = &pattern[ID32_HEX_LEN + 1..];
    let g_segs: Vec<&str> = g_rest.split('.').collect();
    let p_segs: Vec<&str> = p_rest.split('.').collect();
    g_segs.len() == p_segs.len()
        && g_segs
            .iter()
            .zip(p_segs.iter())
            .all(|(g, p)| *p == "*" || g == p)
}

pub fn peer_board_group(peer_id32: &str) -> String {
    format!("{peer_id32}.peer")
}

pub fn is_peer_board_group(group: &str) -> bool {
    group.strip_suffix(".peer").is_some_and(is_id32)
}

/// Strip optional trailing `\r` from an LF-delimited control frame, returning `Ok(None)`
/// on empty lines and enforcing `<= 524,288` serialized bytes before the terminator.
pub fn strip_control_line(line_without_lf: &[u8]) -> io::Result<Option<&str>> {
    let trimmed = line_without_lf
        .strip_suffix(b"\r")
        .unwrap_or(line_without_lf);
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!(
                "control frame length {} exceeds {MAX_CONTROL_FRAME_BYTES}",
                trimmed.len()
            ),
        ));
    }
    std::str::from_utf8(trimmed)
        .map(Some)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, format!("malformed UTF-8: {e}")))
}

/// Encode `val` as a canonical LF-terminated control line (`<= 524,288` bytes before `\n`).
pub fn encode_control_line(val: &Value) -> io::Result<Vec<u8>> {
    let mut line = canon_bytes(val)?;
    if line.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "serialized control frame {} exceeds {MAX_CONTROL_FRAME_BYTES}",
                line.len()
            ),
        ));
    }
    line.push(b'\n');
    Ok(line)
}

/// Encode one QUIC bulk stream record `u32be(len) || sha256(data) || data` (`1..=4,194,304` B).
pub fn encode_bulk_record(data: &[u8]) -> io::Result<Vec<u8>> {
    if data.is_empty() || data.len() > MAX_BULK_RECORD_DATA_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!(
                "bulk record payload {} outside 1..={MAX_BULK_RECORD_DATA_BYTES}",
                data.len()
            ),
        ));
    }
    let mut out = Vec::with_capacity(4 + 32 + data.len());
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(&sha256(data));
    out.extend_from_slice(data);
    Ok(out)
}

/// Fsync `dir` on Unix (`implementation.md` §1). Propagates I/O errors.
pub fn sync_dir(dir: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let target = if dir.as_os_str().is_empty() {
            Path::new(".")
        } else {
            dir
        };
        File::open(target)?.sync_all()?;
    }
    #[cfg(not(unix))]
    {
        let _ = dir;
    }
    Ok(())
}

/// Write `bytes` atomically to `path` via `<dir>/.<filename>.tmp.<pid>.<seq>`,
/// `File::sync_data()`, `rename`, and `sync_dir` (`implementation.md` §1, §5).
pub fn atomic_write_file(path: &Path, bytes: &[u8], private_0600: bool) -> io::Result<()> {
    atomic_write_with(path, private_0600, |file| file.write_all(bytes))
}

/// Stream or clone a file into an unpublished temporary inode before syncing it.
pub fn atomic_write_with(
    path: &Path,
    private_0600: bool,
    write: impl FnOnce(&mut File) -> io::Result<()>,
) -> io::Result<()> {
    #[cfg(not(unix))]
    let _ = private_0600; // Private files inherit the ACL of the data directory.
    let file_name = path
        .file_name()
        .and_then(|n| n.to_str())
        .filter(|n| !n.is_empty())
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "atomic_write_file target missing filename: {}",
                    path.display()
                ),
            )
        })?;
    let parent = match path.parent() {
        Some(p) if !p.as_os_str().is_empty() => {
            std::fs::create_dir_all(p)?;
            p
        }
        _ => Path::new("."),
    };

    let seq = TEMP_FILE_SEQ.fetch_add(1, Ordering::Relaxed);
    let tmp_path = parent.join(format!(".{file_name}.tmp.{}.{seq}", std::process::id()));

    let mut opts = OpenOptions::new();
    opts.read(true).write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(if private_0600 { 0o600 } else { 0o644 });
    }

    let mut file = opts.open(&tmp_path)?;
    let write_res = (|| -> io::Result<()> {
        write(&mut file)?;
        file.sync_data()?;
        Ok(())
    })();
    drop(file);
    if let Err(err) = write_res {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }

    #[cfg(unix)]
    if private_0600 {
        use std::os::unix::fs::PermissionsExt as _;
        if let Err(err) =
            std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o600))
        {
            let _ = std::fs::remove_file(&tmp_path);
            return Err(err);
        }
    }

    if let Err(err) = std::fs::rename(&tmp_path, path) {
        let _ = std::fs::remove_file(&tmp_path);
        return Err(err);
    }
    sync_dir(parent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn group_patterns_framing_and_atomic_write_preserve_extensions() {
        let p = "11".repeat(32);
        let h = "22".repeat(32);
        assert_eq!(validate_group_name(&format!("{p}.ops.msg")).unwrap(), p);
        assert!(validate_group_name(&format!("{p}.ops.*")).is_err());
        assert_eq!(
            validate_group_pattern(&format!("{p}.*.msg")).unwrap(),
            (p.as_str(), true)
        );
        assert!(validate_group_pattern(&format!("{p}.m*")).is_err());
        assert!(validate_group_pattern(&format!("{p}.**")).is_err());

        assert!(group_matches_pattern(
            &format!("{p}.ops.msg"),
            &format!("{p}.*.msg")
        ));
        assert!(group_matches_pattern(
            &format!("{p}.ops.eu.msg"),
            &format!("{p}.ops.*.msg")
        ));
        assert!(!group_matches_pattern(
            &format!("{p}.ops.eu.msg"),
            &format!("{p}.*.msg")
        ));
        assert!(!group_matches_pattern(
            &format!("{h}.ops.msg"),
            &format!("{p}.*.msg")
        ));

        assert!(is_valid_token_id("m-7"));
        assert!(!is_valid_token_id("a/b"));
        assert!(!is_valid_token_id(""));

        assert_eq!(strip_control_line(b"\r").unwrap(), None);
        assert_eq!(
            strip_control_line(b"{\"type\":\"roger\"}\r").unwrap(),
            Some("{\"type\":\"roger\"}")
        );
        let over = vec![b'a'; MAX_CONTROL_FRAME_BYTES + 1];
        assert!(strip_control_line(&over).is_err());

        let dir = tempfile::tempdir().unwrap();
        let a = dir.path().join("client.key");
        let b = dir.path().join("client.redb");
        atomic_write_file(&a, b"secret", true).unwrap();
        atomic_write_file(&b, b"db", false).unwrap();
        assert_eq!(std::fs::read(&a).unwrap(), b"secret");
        assert_eq!(std::fs::read(&b).unwrap(), b"db");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt as _;
            assert_eq!(
                std::fs::metadata(&a).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }
}
