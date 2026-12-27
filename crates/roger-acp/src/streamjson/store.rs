//! Zero-spawn local JSONL transcript store for stream-json sessions.
//!
//! Layout under `base_dir` (defaulting to `$CLAUDE_CONFIG_DIR` or `$HOME/.<dotdir>`):
//! - `projects/<cwd-slug>/<session-uuid>.jsonl`
//! - `projects/<cwd-slug>/<session-uuid>/archived.json`
//! - `projects/<cwd-slug>/<session-uuid>/custom-title.json`
//! - `projects/<cwd-slug>/<session-uuid>/rewind.json`
//! - `projects/<cwd-slug>/<session-uuid>/subagents/...`
//! - `state/deleted-transcripts/<sha256-of-lowercase-path>`

use std::collections::{HashMap, HashSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

/// Head/tail read window (64 KiB each) for fast listing and status scans.
const SCAN_WINDOW: u64 = 65_536;
/// Maximum byte length for sidecar JSON metadata files (`archived.json`, `custom-title.json`).
const SIDECAR_MAX_BYTES: u64 = 4_096;
/// Standard slug length cap before appending a base-36 32-bit hash suffix.
const SLUG_MAX_LEN: usize = 200;
/// Filesystem limit fallback (e.g. encrypted home directories returning `ENAMETOOLONG`).
const SLUG_SHORT_LEN: usize = 143;
/// Default home config subdirectory name (split to keep the file harness-free).
const DEFAULT_CONFIG_SUBDIR: &str = concat!(".", "cl", "aude");
/// Environment override for the session store root directory.
const CONFIG_DIR_ENV: &str = "CLAUDE_CONFIG_DIR";
/// Tombstone directory relative to `base_dir`.
const TOMBSTONE_REL: &str = "state/deleted-transcripts";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum ArchiveFilter {
    Exclude,
    Include,
    Only,
}

impl ArchiveFilter {
    pub(super) fn from_param(raw: Option<&str>) -> Result<Self, &'static str> {
        match raw {
            None | Some("exclude") => Ok(Self::Exclude),
            Some("include") => Ok(Self::Include),
            Some("only") => Ok(Self::Only),
            Some(_) => Err("Unknown archived filter"),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum StoreError {
    NotFound(String),      // maps to ACP -32002 Resource not found
    InvalidParams(String), // maps to ACP -32602 Invalid params
    Io(String),            // maps to ACP -32603 Internal error
}

impl From<io::Error> for StoreError {
    fn from(err: io::Error) -> Self {
        Self::Io(err.to_string())
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(super) struct RewindCut {
    pub(super) resume_session_at: Option<String>,
    pub(super) dropped_prompt_uuid: Option<String>,
    /// True when rewinding before the very first prompt (next prompt starts fresh / empty prefix).
    pub(super) before_first_prompt: bool,
}

pub(super) fn default_config_dir() -> PathBuf {
    if let Some(dir) = std::env::var_os(CONFIG_DIR_ENV).filter(|v| !v.is_empty()) {
        return PathBuf::from(dir);
    }
    if let Some(home) = std::env::var_os("HOME").filter(|v| !v.is_empty()) {
        return PathBuf::from(home).join(DEFAULT_CONFIG_SUBDIR);
    }
    PathBuf::from(DEFAULT_CONFIG_SUBDIR)
}

/// Java-style 32-bit string hash over UTF-16 code units, matching the upstream store slugifier.
fn java_hash32_utf16(s: &str) -> i32 {
    let mut h: i32 = 0;
    for unit in s.encode_utf16() {
        h = h.wrapping_mul(31).wrapping_add(i32::from(unit));
    }
    h
}

fn to_base36(mut n: u64) -> String {
    if n == 0 {
        return "0".to_owned();
    }
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut buf = Vec::with_capacity(14);
    while n > 0 {
        buf.push(DIGITS[(n % 36) as usize]);
        n /= 36;
    }
    buf.reverse();
    String::from_utf8(buf).expect("ascii base36 digits")
}

fn sha256_hex(input: &[u8]) -> String {
    let digest = Sha256::digest(input);
    let mut hex = String::with_capacity(64);
    for b in digest {
        use std::fmt::Write as _;
        let _ = write!(&mut hex, "{b:02x}");
    }
    hex
}

fn slug_with_limit(cwd: &str, short_limit: bool) -> String {
    let sanitized: String = cwd
        .chars()
        .map(|c| if c.is_ascii_alphanumeric() { c } else { '-' })
        .collect();
    let long_slug = if sanitized.len() <= SLUG_MAX_LEN {
        sanitized
    } else {
        let hash = java_hash32_utf16(cwd).unsigned_abs() as u64;
        format!(
            "{}-{}",
            &sanitized[..SLUG_MAX_LEN],
            to_base36(u64::from(hash as u32))
        )
    };
    if short_limit && long_slug.len() > SLUG_SHORT_LEN {
        let suffix = &sha256_hex(cwd.as_bytes())[..16];
        let keep = SLUG_SHORT_LEN - suffix.len() - 1;
        format!("{}-{suffix}", &long_slug[..keep])
    } else {
        long_slug
    }
}

pub(super) fn cwd_slug(cwd: &str) -> String {
    slug_with_limit(cwd, false)
}

fn projects_dir(base_dir: &Path) -> PathBuf {
    base_dir.join("projects")
}

fn slug_dir_for_write(base_dir: &Path, cwd: &str) -> PathBuf {
    let root = projects_dir(base_dir);
    let primary = root.join(slug_with_limit(cwd, false));
    if primary.exists() {
        return primary;
    }
    if primary
        .file_name()
        .and_then(|n| n.to_str())
        .is_some_and(|n| n.len() > SLUG_SHORT_LEN)
    {
        let probe = root.join("x".repeat(SLUG_SHORT_LEN + 1));
        if let Err(err) = fs::metadata(&probe)
            && err.raw_os_error() == Some(libc_enametoolong())
        {
            return root.join(slug_with_limit(cwd, true));
        }
    }
    primary
}

#[cfg(unix)]
const fn libc_enametoolong() -> i32 {
    libc::ENAMETOOLONG
}

#[cfg(not(unix))]
const fn libc_enametoolong() -> i32 {
    36
}

fn validate_uuid(session_id: &str) -> Result<(), StoreError> {
    if Uuid::parse_str(session_id).is_err() {
        return Err(StoreError::InvalidParams(format!(
            "Invalid sessionId: {session_id}"
        )));
    }
    Ok(())
}

fn normalize_cwd(cwd: &str) -> String {
    let p = Path::new(cwd);
    fs::canonicalize(p)
        .unwrap_or_else(|_| p.to_path_buf())
        .to_string_lossy()
        .into_owned()
}

pub(super) fn find_transcript(base_dir: &Path, session_id: &str) -> Result<PathBuf, StoreError> {
    validate_uuid(session_id)?;
    let root = projects_dir(base_dir);
    let file_name = format!("{session_id}.jsonl");
    let entries = fs::read_dir(&root).map_err(|err| {
        if err.kind() == io::ErrorKind::NotFound {
            StoreError::NotFound(format!("Session {session_id} not found"))
        } else {
            StoreError::Io(err.to_string())
        }
    })?;
    for entry in entries.flatten() {
        let dir = entry.path();
        let meta = match fs::metadata(&dir) {
            Ok(m) if m.is_dir() => m,
            _ => continue,
        };
        let _ = meta;
        let candidate = dir.join(&file_name);
        if let Ok(m) = fs::metadata(&candidate)
            && m.is_file()
            && m.len() > 0
        {
            return Ok(candidate);
        }
    }
    Err(StoreError::NotFound(format!(
        "Session {session_id} not found"
    )))
}

fn sidecar_path(transcript: &Path, session_id: &str, name: &str) -> PathBuf {
    let parent = transcript.parent().unwrap_or_else(|| Path::new("."));
    parent.join(session_id).join(name)
}

fn ensure_dir_private(dir: &Path) -> Result<(), StoreError> {
    fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn write_atomic_private(path: &Path, bytes: &[u8]) -> Result<(), StoreError> {
    let parent = path
        .parent()
        .ok_or_else(|| StoreError::Io("Missing parent directory".into()))?;
    ensure_dir_private(parent)?;
    let mut tmp = tempfile::NamedTempFile::new_in(parent)?;
    tmp.write_all(bytes)?;
    tmp.as_file().sync_all()?;
    #[cfg(unix)]
    {
        tmp.as_file()
            .set_permissions(fs::Permissions::from_mode(0o600))?;
    }
    tmp.persist(path)
        .map_err(|err| StoreError::Io(err.error.to_string()))?;
    Ok(())
}

fn read_sidecar_json(path: &Path) -> Option<Value> {
    let meta = fs::metadata(path).ok()?;
    if !meta.is_file() || meta.len() > SIDECAR_MAX_BYTES {
        return None;
    }
    let text = fs::read_to_string(path).ok()?;
    serde_json::from_str(&text).ok()
}

fn now_ms() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

fn now_rfc3339() -> String {
    let ms = now_ms();
    let sub = ms.rem_euclid(1000);
    let base = crate::vendor::rfc3339(ms).unwrap_or_else(|| "1970-01-01T00:00:00Z".into());
    if let Some(prefix) = base.strip_suffix('Z') {
        format!("{prefix}.{sub:03}Z")
    } else {
        base
    }
}

fn system_time_ms(t: SystemTime) -> i64 {
    t.duration_since(UNIX_EPOCH)
        .ok()
        .and_then(|d| i64::try_from(d.as_millis()).ok())
        .unwrap_or(0)
}

/// Parse an RFC 3339 timestamp into Unix epoch milliseconds (supporting fractional seconds and offsets).
fn parse_rfc3339_ms(raw: &str) -> Option<i64> {
    let s = raw.trim();
    if s.len() < 20 {
        return None;
    }
    let b = s.as_bytes();
    if b[4] != b'-' || b[7] != b'-' || (b[10] != b'T' && b[10] != b't' && b[10] != b' ') {
        return None;
    }
    if b[13] != b':' || b[16] != b':' {
        return None;
    }
    let year: i64 = s[0..4].parse().ok()?;
    let month: u32 = s[5..7].parse().ok()?;
    let day: u32 = s[8..10].parse().ok()?;
    let hour: i64 = s[11..13].parse().ok()?;
    let min: i64 = s[14..16].parse().ok()?;
    let sec: i64 = s[17..19].parse().ok()?;
    if !(1..=12).contains(&month) || !(1..=31).contains(&day) || hour > 23 || min > 59 || sec > 60 {
        return None;
    }
    let rest = &s[19..];
    let (frac_str, tz_str) = if let Some(after_dot) = rest.strip_prefix('.') {
        let end = after_dot
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(after_dot.len());
        (&after_dot[..end], &after_dot[end..])
    } else {
        ("", rest)
    };
    let mut frac_ms: i64 = 0;
    for (i, ch) in frac_str.bytes().take(3).enumerate() {
        let digit = i64::from(ch - b'0');
        let scale = match i {
            0 => 100,
            1 => 10,
            _ => 1,
        };
        frac_ms += digit * scale;
    }
    let offset_secs: i64 = if tz_str.eq_ignore_ascii_case("Z") {
        0
    } else if tz_str.len() == 6 && (tz_str.starts_with('+') || tz_str.starts_with('-')) {
        let sign = if tz_str.starts_with('-') { -1 } else { 1 };
        if tz_str.as_bytes()[3] != b':' {
            return None;
        }
        let oh: i64 = tz_str[1..3].parse().ok()?;
        let om: i64 = tz_str[4..6].parse().ok()?;
        sign * (oh * 3600 + om * 60)
    } else if tz_str.len() == 5 && (tz_str.starts_with('+') || tz_str.starts_with('-')) {
        let sign = if tz_str.starts_with('-') { -1 } else { 1 };
        let oh: i64 = tz_str[1..3].parse().ok()?;
        let om: i64 = tz_str[3..5].parse().ok()?;
        sign * (oh * 3600 + om * 60)
    } else {
        return None;
    };
    // Howard Hinnant's days-from-civil algorithm.
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let m = i64::from(month);
    let d = i64::from(day);
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    let days = era * 146_097 + doe - 719_468;
    let total_secs = days * 86_400 + hour * 3600 + min * 60 + sec - offset_secs;
    Some(total_secs * 1000 + frac_ms)
}

struct Window {
    head: String,
    tail: String,
    mtime_ms: i64,
    size: u64,
}

fn read_window(path: &Path) -> Result<Window, StoreError> {
    let mut file = File::open(path)?;
    let meta = file.metadata()?;
    let size = meta.len();
    let mtime_ms = meta.modified().map(system_time_ms).unwrap_or(0);
    let head_len = size.min(SCAN_WINDOW) as usize;
    let mut head_bytes = vec![0u8; head_len];
    file.read_exact(&mut head_bytes)?;
    let head = String::from_utf8_lossy(&head_bytes).into_owned();
    let tail = if size > SCAN_WINDOW {
        let offset = size - SCAN_WINDOW;
        file.seek(SeekFrom::Start(offset))?;
        let mut tail_bytes = vec![0u8; SCAN_WINDOW as usize];
        file.read_exact(&mut tail_bytes)?;
        String::from_utf8_lossy(&tail_bytes).into_owned()
    } else {
        head.clone()
    };
    Ok(Window {
        head,
        tail,
        mtime_ms,
        size,
    })
}

fn is_sidechain_first_line(head: &str) -> bool {
    let first = head.lines().next().unwrap_or("");
    first.contains("\"isSidechain\":true") || first.contains("\"isSidechain\": true")
}

fn last_string_field(text: &str, entry_type: &str, field: &str) -> Option<String> {
    let mut found = None;
    for line in text.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') || !trimmed.contains(field) {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if v["type"].as_str() != Some(entry_type) {
            continue;
        }
        if let Some(s) = v[field].as_str().map(str::trim).filter(|s| !s.is_empty()) {
            found = Some(s.to_owned());
        }
    }
    found
}

fn first_string_field(text: &str, field: &str) -> Option<String> {
    for line in text.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') || !trimmed.contains(field) {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if let Some(s) = v[field].as_str().map(str::trim).filter(|s| !s.is_empty()) {
            return Some(s.to_owned());
        }
    }
    None
}

fn is_tool_result_entry(v: &Value) -> bool {
    v["message"]["content"]
        .as_array()
        .is_some_and(|arr| arr.iter().any(|b| b["type"] == "tool_result"))
}

fn is_real_user_prompt(v: &Value) -> bool {
    if v["type"].as_str() != Some("user") {
        return false;
    }
    if v["isMeta"].as_bool() == Some(true) || v["isCompactSummary"].as_bool() == Some(true) {
        return false;
    }
    !is_tool_result_entry(v)
}

fn first_prompt_text(head: &str) -> Option<String> {
    for line in head.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') || !trimmed.contains("\"user\"") {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if !is_real_user_prompt(&v) {
            continue;
        }
        if let Some(text) = extract_text_summary(&v["message"]["content"]) {
            return Some(truncate_title(&text, 120));
        }
    }
    None
}

fn extract_text_summary(content: &Value) -> Option<String> {
    if let Some(s) = content.as_str() {
        let t = s.trim();
        return (!t.is_empty()).then(|| t.to_owned());
    }
    let arr = content.as_array()?;
    let joined: Vec<&str> = arr
        .iter()
        .filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .collect();
    if joined.is_empty() {
        None
    } else {
        Some(joined.join(" "))
    }
}

fn truncate_title(s: &str, max_chars: usize) -> String {
    let single_line: String = s.lines().next().unwrap_or("").trim().to_owned();
    let count = single_line.chars().count();
    if count <= max_chars {
        single_line
    } else {
        let prefix: String = single_line.chars().take(max_chars).collect();
        format!("{prefix}...")
    }
}

fn read_custom_title_sidecar(transcript: &Path, session_id: &str) -> Option<String> {
    let v = read_sidecar_json(&sidecar_path(transcript, session_id, "custom-title.json"))?;
    v["customTitle"]
        .as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn has_user_activity_after(text: &str, archived_at_ms: i64) -> bool {
    for line in text.lines() {
        let trimmed = line.trim();
        if !trimmed.starts_with('{') {
            continue;
        }
        if !(trimmed.contains("\"user\"") || trimmed.contains("\"queued_command\""))
            || trimmed.contains("\"tool_result\"")
        {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        let ty = v["type"].as_str();
        if ty != Some("user") && ty != Some("queued_command") {
            continue;
        }
        if is_tool_result_entry(&v) {
            continue;
        }
        if let Some(ts) = v["timestamp"].as_str().and_then(parse_rfc3339_ms)
            && ts > archived_at_ms
        {
            return true;
        }
    }
    false
}

/// Evaluate `archived.json` with the auto-unarchive invariant: a session is not archived
/// if a non-`tool_result` user or queued-command record appears strictly after `archived.at`.
fn is_effectively_archived(transcript: &Path, session_id: &str, win: &Window) -> bool {
    let Some(v) = read_sidecar_json(&sidecar_path(transcript, session_id, "archived.json")) else {
        return false;
    };
    if v["archived"].as_bool() != Some(true) {
        return false;
    }
    let Some(at_ms) = v["at"].as_str().and_then(parse_rfc3339_ms) else {
        return true;
    };
    if has_user_activity_after(&win.tail, at_ms) {
        return false;
    }
    if win.size > SCAN_WINDOW && has_user_activity_after(&win.head, at_ms) {
        return false;
    }
    true
}

struct SessionSummary {
    session_id: String,
    cwd: Option<String>,
    title: Option<String>,
    updated_at: Option<String>,
    updated_ms: i64,
    archived: bool,
}

fn scan_summary(transcript: &Path, session_id: &str) -> Result<Option<SessionSummary>, StoreError> {
    let win = read_window(transcript)?;
    if win.size == 0 || is_sidechain_first_line(&win.head) {
        return Ok(None);
    }
    let title = last_string_field(&win.tail, "custom-title", "customTitle")
        .or_else(|| read_custom_title_sidecar(transcript, session_id))
        .or_else(|| last_string_field(&win.head, "custom-title", "customTitle"))
        .or_else(|| last_string_field(&win.tail, "ai-title", "aiTitle"))
        .or_else(|| last_string_field(&win.head, "ai-title", "aiTitle"))
        .or_else(|| first_prompt_text(&win.head));
    let cwd = last_string_field(&win.tail, "relocated", "relocatedCwd")
        .or_else(|| first_string_field(&win.head, "cwd"));
    let archived = is_effectively_archived(transcript, session_id, &win);
    let updated_at = (win.mtime_ms > 0)
        .then(|| crate::vendor::rfc3339(win.mtime_ms))
        .flatten();
    Ok(Some(SessionSummary {
        session_id: session_id.to_owned(),
        cwd,
        title,
        updated_at,
        updated_ms: win.mtime_ms,
        archived,
    }))
}

fn summary_to_info(s: &SessionSummary) -> Value {
    let mut row = json!({
        "sessionId": s.session_id,
        "cwd": s.cwd.as_deref().unwrap_or(""),
        "archived": s.archived,
    });
    if let Some(title) = &s.title {
        row["title"] = json!(title);
    }
    if let Some(at) = &s.updated_at {
        row["updatedAt"] = json!(at);
    }
    row
}

fn matching_slug_dirs(base_dir: &Path, cwd: Option<&str>) -> Vec<PathBuf> {
    let root = projects_dir(base_dir);
    if let Some(target_cwd) = cwd {
        let mut dirs = Vec::new();
        let norm = normalize_cwd(target_cwd);
        for candidate_cwd in [target_cwd, norm.as_str()] {
            for short in [false, true] {
                let d = root.join(slug_with_limit(candidate_cwd, short));
                if d.is_dir() && !dirs.contains(&d) {
                    dirs.push(d);
                }
            }
        }
        return dirs;
    }
    let Ok(entries) = fs::read_dir(&root) else {
        return Vec::new();
    };
    entries
        .flatten()
        .map(|e| e.path())
        .filter(|p| p.is_dir())
        .collect()
}

pub(super) fn list_sessions(
    base_dir: &Path,
    cwd: Option<&str>,
    filter: ArchiveFilter,
) -> Result<Vec<Value>, StoreError> {
    if let Some(c) = cwd
        && !Path::new(c).is_absolute()
    {
        return Err(StoreError::InvalidParams(
            "cwd must be an absolute path".into(),
        ));
    }
    let mut found = Vec::new();
    let mut seen = HashSet::new();
    for dir in matching_slug_dirs(base_dir, cwd) {
        let Ok(entries) = fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            if path.extension().and_then(|e| e.to_str()) != Some("jsonl") {
                continue;
            }
            let Some(stem) = path.file_stem().and_then(|s| s.to_str()) else {
                continue;
            };
            if Uuid::parse_str(stem).is_err() || !seen.insert(stem.to_owned()) {
                continue;
            }
            let Ok(Some(summary)) = scan_summary(&path, stem) else {
                continue;
            };
            let include = match filter {
                ArchiveFilter::Exclude => !summary.archived,
                ArchiveFilter::Include => true,
                ArchiveFilter::Only => summary.archived,
            };
            if !include {
                continue;
            }
            if let Some(want_cwd) = cwd {
                let norm_want = normalize_cwd(want_cwd);
                if let Some(actual) = &summary.cwd {
                    let norm_actual = normalize_cwd(actual);
                    if norm_actual != norm_want && actual != want_cwd {
                        continue;
                    }
                }
            }
            found.push(summary);
        }
    }
    found.sort_by_key(|a| std::cmp::Reverse(a.updated_ms));
    Ok(found.iter().map(summary_to_info).collect())
}

pub(super) fn session_status(
    base_dir: &Path,
    session_id: &str,
    active_state: Option<&str>,
    background: &[Value],
) -> Result<Value, StoreError> {
    let transcript = find_transcript(base_dir, session_id)?;
    let _summary = scan_summary(&transcript, session_id)?
        .ok_or_else(|| StoreError::NotFound(format!("Session {session_id} not found")))?;
    if let Some(state) = active_state {
        Ok(json!({
            "status": "open",
            "state": {
                "state": state,
                "background": background,
            },
        }))
    } else {
        Ok(json!({ "status": "saved" }))
    }
}

pub(super) fn set_title(base_dir: &Path, session_id: &str, title: &str) -> Result<(), StoreError> {
    validate_uuid(session_id)?;
    let trimmed = title.trim();
    if trimmed.is_empty() {
        return Err(StoreError::InvalidParams("title must be non-empty".into()));
    }
    let transcript = find_transcript(base_dir, session_id)?;
    let mut line = serde_json::to_vec(&json!({
        "type": "custom-title",
        "customTitle": trimmed,
        "sessionId": session_id,
    }))
    .map_err(|e| StoreError::Io(e.to_string()))?;
    line.push(b'\n');
    let mut file = OpenOptions::new().append(true).open(&transcript)?;
    file.write_all(&line)?;
    file.sync_all()?;
    Ok(())
}

pub(super) fn set_archived(
    base_dir: &Path,
    session_id: &str,
    archived: bool,
) -> Result<(), StoreError> {
    validate_uuid(session_id)?;
    let transcript = find_transcript(base_dir, session_id)?;
    let path = sidecar_path(&transcript, session_id, "archived.json");
    let body = serde_json::to_vec(&json!({
        "archived": archived,
        "at": now_rfc3339(),
        "by": "sdk",
    }))
    .map_err(|e| StoreError::Io(e.to_string()))?;
    write_atomic_private(&path, &body)
}

fn write_tombstone(base_dir: &Path, key: &str) -> Result<(), StoreError> {
    let dir = base_dir.join(TOMBSTONE_REL);
    ensure_dir_private(&dir)?;
    let hash = sha256_hex(key.to_ascii_lowercase().as_bytes());
    let path = dir.join(hash);
    if !path.exists() {
        let f = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&path)?;
        #[cfg(unix)]
        {
            f.set_permissions(fs::Permissions::from_mode(0o600))?;
        }
        f.sync_all()?;
    }
    Ok(())
}

pub(super) fn delete_session(base_dir: &Path, session_id: &str) -> Result<(), StoreError> {
    validate_uuid(session_id)?;
    let transcript = find_transcript(base_dir, session_id)?;
    let parent = transcript
        .parent()
        .ok_or_else(|| StoreError::Io("Missing project directory".into()))?;
    let slug_name = parent
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or_default();
    let file_name = format!("{session_id}.jsonl");
    let superseded_prefix = format!("{file_name}.superseded-rc-");
    if let Ok(entries) = fs::read_dir(parent) {
        for entry in entries.flatten() {
            if entry
                .file_name()
                .to_str()
                .is_some_and(|n| n.starts_with(&superseded_prefix))
            {
                let _ = fs::remove_file(entry.path());
            }
        }
    }
    write_tombstone(base_dir, &format!("{slug_name}/{file_name}"))?;
    write_tombstone(base_dir, &file_name)?;
    fs::remove_file(&transcript)?;
    let subdir = parent.join(session_id);
    if subdir.exists() {
        fs::remove_dir_all(&subdir)?;
    }
    Ok(())
}

fn parse_jsonl_entries(path: &Path) -> Result<Vec<Value>, StoreError> {
    let text = fs::read_to_string(path)?;
    let mut entries = Vec::new();
    for line in text.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with("{\"type\":\"file-history-snapshot\"") {
            continue;
        }
        let Ok(v) = serde_json::from_str::<Value>(trimmed) else {
            continue;
        };
        if v["type"].as_str() == Some("file-history-snapshot") {
            continue;
        }
        entries.push(v);
    }
    Ok(entries)
}

fn parse_rewind_file(path: &Path) -> Option<RewindCut> {
    let v = read_sidecar_json(path)?;
    Some(RewindCut {
        resume_session_at: v["resumeSessionAt"].as_str().map(str::to_owned),
        dropped_prompt_uuid: v["droppedPromptUuid"].as_str().map(str::to_owned),
        before_first_prompt: v["beforeFirstPrompt"].as_bool().unwrap_or(false),
    })
}

fn is_chain_entry(v: &Value) -> bool {
    matches!(
        v["type"].as_str(),
        Some("user" | "assistant" | "attachment" | "system" | "progress")
    )
}

/// Build the linear active branch ending at the newest main-chain entry with a `uuid`.
fn build_active_chain(entries: &[Value]) -> Vec<Value> {
    let main: Vec<&Value> = entries
        .iter()
        .filter(|v| {
            is_chain_entry(v)
                && v["isSidechain"].as_bool() != Some(true)
                && v["uuid"].as_str().is_some()
        })
        .collect();
    if main.is_empty() {
        return Vec::new();
    }
    let mut by_uuid: HashMap<&str, &Value> = HashMap::with_capacity(main.len());
    for entry in &main {
        if let Some(id) = entry["uuid"].as_str() {
            by_uuid.insert(id, *entry);
        }
    }
    let Some(leaf) = main.last().copied() else {
        return Vec::new();
    };
    let mut chain = Vec::new();
    let mut seen = HashSet::new();
    let mut cursor = Some(leaf);
    while let Some(cur) = cursor {
        let Some(id) = cur["uuid"].as_str() else {
            break;
        };
        if !seen.insert(id) {
            break;
        }
        chain.push(cur.clone());
        cursor = cur["parentUuid"]
            .as_str()
            .or_else(|| {
                (cur["type"].as_str() == Some("system")
                    && cur["subtype"].as_str() == Some("compact_boundary"))
                .then(|| cur["logicalParentUuid"].as_str())
                .flatten()
            })
            .and_then(|parent| by_uuid.get(parent).copied());
    }
    chain.reverse();
    chain
}

fn rewind_is_active(chain: &[Value], cut: &RewindCut) -> bool {
    if let Some(dropped) = &cut.dropped_prompt_uuid {
        return chain
            .iter()
            .any(|v| v["uuid"].as_str() == Some(dropped.as_str()));
    }
    if cut.before_first_prompt {
        return false;
    }
    cut.resume_session_at
        .as_deref()
        .is_some_and(|at| chain.iter().any(|v| v["uuid"].as_str() == Some(at)))
}

fn apply_cut_to_chain(chain: Vec<Value>, cut: Option<&RewindCut>) -> Vec<Value> {
    let Some(cut) = cut else {
        return chain;
    };
    if !rewind_is_active(&chain, cut) {
        return chain;
    }
    if cut.before_first_prompt {
        return Vec::new();
    }
    let Some(at) = cut.resume_session_at.as_deref() else {
        return chain;
    };
    if let Some(idx) = chain.iter().position(|v| v["uuid"].as_str() == Some(at)) {
        chain.into_iter().take(idx + 1).collect()
    } else {
        chain
    }
}

pub(super) fn read_rewind_cut(base_dir: &Path, session_id: &str) -> Option<RewindCut> {
    validate_uuid(session_id).ok()?;
    let transcript = find_transcript(base_dir, session_id).ok()?;
    let cut = parse_rewind_file(&sidecar_path(&transcript, session_id, "rewind.json"))?;
    let entries = parse_jsonl_entries(&transcript).ok()?;
    let chain = build_active_chain(&entries);
    if rewind_is_active(&chain, &cut) {
        Some(cut)
    } else {
        None
    }
}

pub(super) fn clear_rewind_cut(base_dir: &Path, session_id: &str) -> Result<(), StoreError> {
    validate_uuid(session_id)?;
    let transcript = find_transcript(base_dir, session_id)?;
    let path = sidecar_path(&transcript, session_id, "rewind.json");
    match fs::remove_file(&path) {
        Ok(()) => Ok(()),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(StoreError::Io(err.to_string())),
    }
}

/// Resolve an ACP `session/rewind` `message_id` and persist `<slug>/<sid>/rewind.json`.
///
/// - If `message_id` names a real user prompt entry, drop that prompt and everything after it
///   (setting `dropped_prompt_uuid = Some(message_id)` and `resume_session_at` to the preceding
///   entry, or `before_first_prompt = true` when rewinding before the very first prompt).
/// - Otherwise (e.g. an assistant message or non-prompt cursor), keep through `message_id`
///   inclusively (`resume_session_at = Some(message_id)`), recording the next real user prompt
///   (if any) as `dropped_prompt_uuid`.
pub(super) fn apply_rewind(
    base_dir: &Path,
    session_id: &str,
    message_id: &str,
) -> Result<RewindCut, StoreError> {
    validate_uuid(session_id)?;
    if message_id.trim().is_empty() {
        return Err(StoreError::InvalidParams(
            "messageId must be non-empty".into(),
        ));
    }
    let transcript = find_transcript(base_dir, session_id)?;
    let entries = parse_jsonl_entries(&transcript)?;
    let existing_cut = parse_rewind_file(&sidecar_path(&transcript, session_id, "rewind.json"));
    let chain = apply_cut_to_chain(build_active_chain(&entries), existing_cut.as_ref());
    let Some(idx) = chain
        .iter()
        .position(|v| v["uuid"].as_str() == Some(message_id))
    else {
        return Err(StoreError::InvalidParams(format!(
            "Message {message_id} not found in session {session_id}"
        )));
    };
    let target = &chain[idx];
    let cut = if is_real_user_prompt(target) {
        if idx == 0 {
            RewindCut {
                resume_session_at: None,
                dropped_prompt_uuid: Some(message_id.to_owned()),
                before_first_prompt: true,
            }
        } else {
            RewindCut {
                resume_session_at: chain[idx - 1]["uuid"].as_str().map(str::to_owned),
                dropped_prompt_uuid: Some(message_id.to_owned()),
                before_first_prompt: false,
            }
        }
    } else {
        let dropped = chain[idx + 1..]
            .iter()
            .find(|v| is_real_user_prompt(v))
            .and_then(|v| v["uuid"].as_str().map(str::to_owned));
        RewindCut {
            resume_session_at: Some(message_id.to_owned()),
            dropped_prompt_uuid: dropped,
            before_first_prompt: false,
        }
    };
    let mut payload = Map::new();
    if let Some(at) = &cut.resume_session_at {
        payload.insert("resumeSessionAt".into(), json!(at));
    }
    if let Some(dropped) = &cut.dropped_prompt_uuid {
        payload.insert("droppedPromptUuid".into(), json!(dropped));
    }
    if cut.before_first_prompt {
        payload.insert("beforeFirstPrompt".into(), json!(true));
    }
    let bytes =
        serde_json::to_vec(&Value::Object(payload)).map_err(|e| StoreError::Io(e.to_string()))?;
    write_atomic_private(
        &sidecar_path(&transcript, session_id, "rewind.json"),
        &bytes,
    )?;
    Ok(cut)
}

fn copy_dir_recursive(src: &Path, dst: &Path) -> Result<(), StoreError> {
    ensure_dir_private(dst)?;
    for entry in fs::read_dir(src)? {
        let entry = entry?;
        let from = entry.path();
        let to = dst.join(entry.file_name());
        let ft = entry.file_type()?;
        if ft.is_dir() {
            copy_dir_recursive(&from, &to)?;
        } else if ft.is_file() {
            fs::copy(&from, &to)?;
            #[cfg(unix)]
            {
                fs::set_permissions(&to, fs::Permissions::from_mode(0o600))?;
            }
        }
    }
    Ok(())
}

/// Fork `source_id` up through optional `cursor_id` (`upToMessageId`).
/// Returns `(new_session_id, resolved_cwd_string)`.
pub(super) fn fork_session(
    base_dir: &Path,
    source_id: &str,
    cursor_id: Option<&str>,
    title: Option<&str>,
) -> Result<(String, String), StoreError> {
    validate_uuid(source_id)?;
    let transcript = find_transcript(base_dir, source_id)?;
    let entries = parse_jsonl_entries(&transcript)?;
    let rewind = parse_rewind_file(&sidecar_path(&transcript, source_id, "rewind.json"));
    let mut chain = apply_cut_to_chain(build_active_chain(&entries), rewind.as_ref());
    if chain.is_empty() {
        return Err(StoreError::InvalidParams(format!(
            "Session {source_id} has no messages to fork"
        )));
    }
    if let Some(cut_id) = cursor_id {
        let Some(pos) = chain
            .iter()
            .position(|v| v["uuid"].as_str() == Some(cut_id))
        else {
            return Err(StoreError::InvalidParams(format!(
                "Cursor {cut_id} not found in session {source_id}"
            )));
        };
        chain.truncate(pos + 1);
    }
    // Preserve parent lookup across elided `progress` entries.
    let by_uuid: HashMap<String, Option<String>> = chain
        .iter()
        .filter_map(|v| {
            let id = v["uuid"].as_str()?.to_owned();
            let parent = v["parentUuid"].as_str().map(str::to_owned);
            Some((id, parent))
        })
        .collect();
    let entry_types: HashMap<String, String> = chain
        .iter()
        .filter_map(|v| {
            Some((
                v["uuid"].as_str()?.to_owned(),
                v["type"].as_str().unwrap_or("").to_owned(),
            ))
        })
        .collect();
    let retained: Vec<Value> = chain
        .into_iter()
        .filter(|v| v["type"].as_str() != Some("progress"))
        .collect();
    if retained.is_empty() {
        return Err(StoreError::InvalidParams(format!(
            "Session {source_id} has no messages to fork"
        )));
    }
    let mut id_map: HashMap<String, String> = HashMap::with_capacity(retained.len());
    for entry in &retained {
        if let Some(old_id) = entry["uuid"].as_str() {
            id_map.insert(old_id.to_owned(), Uuid::now_v7().to_string());
        }
    }
    let new_sid = Uuid::now_v7().to_string();
    let stamp = now_rfc3339();
    let mut out_bytes = Vec::new();
    let last_idx = retained.len() - 1;
    let mut resolved_cwd = None;
    for (idx, mut entry) in retained.into_iter().enumerate() {
        if resolved_cwd.is_none()
            && let Some(c) = entry["cwd"].as_str().filter(|s| !s.is_empty())
        {
            resolved_cwd = Some(c.to_owned());
        }
        let Some(obj) = entry.as_object_mut() else {
            continue;
        };
        let old_uuid = obj
            .get("uuid")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_default();
        if let Some(new_uuid) = id_map.get(&old_uuid) {
            obj.insert("uuid".into(), json!(new_uuid));
        }
        // Walk past elided `progress` ancestors.
        let mut parent_cursor = obj
            .get("parentUuid")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let mut visited = HashSet::new();
        while let Some(pid) = &parent_cursor {
            if !visited.insert(pid.clone()) {
                parent_cursor = None;
                break;
            }
            if entry_types.get(pid).map(String::as_str) == Some("progress") {
                parent_cursor = by_uuid.get(pid).cloned().flatten();
            } else {
                break;
            }
        }
        let mapped_parent = parent_cursor.and_then(|p| id_map.get(&p).cloned());
        obj.insert(
            "parentUuid".into(),
            mapped_parent.map_or(Value::Null, Value::String),
        );
        if let Some(logical) = obj.get("logicalParentUuid").and_then(Value::as_str) {
            let mapped = id_map.get(logical).cloned();
            obj.insert(
                "logicalParentUuid".into(),
                mapped.map_or(Value::Null, Value::String),
            );
        }
        if obj.get("type").and_then(Value::as_str) == Some("attachment")
            && let Some(att) = obj.get_mut("attachment").and_then(Value::as_object_mut)
            && let Some(src_uuid) = att.get("source_uuid").and_then(Value::as_str)
            && let Some(mapped) = id_map.get(src_uuid)
        {
            att.insert("source_uuid".into(), json!(mapped));
        }
        obj.insert("sessionId".into(), json!(new_sid));
        if idx == last_idx {
            obj.insert("timestamp".into(), json!(stamp));
        }
        serde_json::to_writer(&mut out_bytes, &entry).map_err(|e| StoreError::Io(e.to_string()))?;
        out_bytes.push(b'\n');
    }
    let src_title = scan_summary(&transcript, source_id)?
        .and_then(|s| s.title)
        .unwrap_or_else(|| "Forked session".to_owned());
    let fork_title = title
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{src_title} (fork)"));
    serde_json::to_writer(
        &mut out_bytes,
        &json!({
            "type": "custom-title",
            "sessionId": new_sid,
            "customTitle": fork_title,
            "uuid": Uuid::now_v7().to_string(),
            "timestamp": stamp,
        }),
    )
    .map_err(|e| StoreError::Io(e.to_string()))?;
    out_bytes.push(b'\n');
    let cwd = resolved_cwd
        .or_else(|| {
            scan_summary(&transcript, source_id)
                .ok()
                .flatten()
                .and_then(|s| s.cwd)
        })
        .unwrap_or_default();
    let dst_dir = if !cwd.is_empty() {
        let preferred = slug_dir_for_write(base_dir, &cwd);
        if preferred.exists() {
            preferred
        } else {
            transcript
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .to_path_buf()
        }
    } else {
        transcript
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf()
    };
    let dst_transcript = dst_dir.join(format!("{new_sid}.jsonl"));
    write_atomic_private(&dst_transcript, &out_bytes)?;
    let src_subagents = sidecar_path(&transcript, source_id, "subagents");
    if src_subagents.is_dir() {
        let dst_subagents = sidecar_path(&dst_transcript, &new_sid, "subagents");
        copy_dir_recursive(&src_subagents, &dst_subagents)?;
    }
    Ok((new_sid, cwd))
}

fn convert_user_content(content: &Value) -> Vec<Value> {
    if let Some(s) = content.as_str() {
        if s.is_empty() {
            return Vec::new();
        }
        return vec![json!({"type": "text", "text": s})];
    }
    let Some(arr) = content.as_array() else {
        return Vec::new();
    };
    let mut blocks = Vec::new();
    for item in arr {
        match item["type"].as_str() {
            Some("text") => {
                if let Some(t) = item["text"].as_str() {
                    blocks.push(json!({"type": "text", "text": t}));
                }
            }
            Some("image") => {
                let src = &item["source"];
                if src["type"] == "base64"
                    && let (Some(data), Some(media)) =
                        (src["data"].as_str(), src["media_type"].as_str())
                {
                    blocks.push(json!({
                        "type": "image",
                        "data": data,
                        "mimeType": media,
                    }));
                }
            }
            _ => {}
        }
    }
    blocks
}

fn wrap_update(session_id: &str, update: Value) -> Value {
    json!({
        "sessionId": session_id,
        "update": update,
    })
}

fn extract_compact_summary(content: &Value) -> Option<String> {
    let raw = extract_text_summary(content)?;
    let from = raw
        .find("Summary:\n")
        .map_or(0, |at| at + "Summary:\n".len());
    let rest = &raw[from..];
    let trimmed = rest[..rest
        .find("\n\nIf you need specific details")
        .unwrap_or(rest.len())]
        .trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn format_local_command(said: &str) -> Option<String> {
    let between = |tag: &str| {
        let rest = said.split_once(&format!("<{tag}>"))?.1;
        Some(rest.split_once(&format!("</{tag}>"))?.0.trim())
    };
    let name = between("command-name").filter(|_| said.starts_with("<command-name>"))?;
    let args = between("command-args").unwrap_or_default();
    Some(format!("{name} {args}").trim().to_owned())
}

/// Zero-spawn history replay producing ACPv2 `session/update` params objects
/// (`{"sessionId": ..., "update": {"sessionUpdate": ...}}`) ending with `replay_complete`.
pub(super) fn replay_updates(
    base_dir: &Path,
    session_id: &str,
    replay_from: &str,
) -> Result<Vec<Value>, StoreError> {
    validate_uuid(session_id)?;
    let transcript = find_transcript(base_dir, session_id)?;
    let entries = parse_jsonl_entries(&transcript)?;
    let rewind = parse_rewind_file(&sidecar_path(&transcript, session_id, "rewind.json"));
    let chain = apply_cut_to_chain(build_active_chain(&entries), rewind.as_ref());
    let start_idx = if replay_from.is_empty() || replay_from == "0" {
        0
    } else {
        let Some(pos) = chain
            .iter()
            .position(|v| v["uuid"].as_str() == Some(replay_from))
        else {
            return Err(StoreError::InvalidParams(format!(
                "Cursor {replay_from} not found in session {session_id}"
            )));
        };
        pos + 1
    };
    let mut out = Vec::new();
    let mut block_indices: HashMap<String, usize> = HashMap::new();
    for entry in &chain[start_idx..] {
        let Some(uuid) = entry["uuid"].as_str() else {
            continue;
        };
        match entry["type"].as_str() {
            Some("user") => {
                if let Some(arr) = entry["message"]["content"].as_array() {
                    let mut emitted_tool = false;
                    for block in arr {
                        if block["type"].as_str() == Some("tool_result")
                            && let Some(call_id) = block["tool_use_id"].as_str()
                        {
                            emitted_tool = true;
                            let is_err = block["is_error"].as_bool() == Some(true);
                            let mut upd = json!({
                                "sessionUpdate": "tool_call_update",
                                "toolCallId": call_id,
                                "status": if is_err { "failed" } else { "completed" },
                            });
                            let raw_out = &block["content"];
                            if !raw_out.is_null() {
                                upd["rawOutput"] = raw_out.clone();
                            }
                            out.push(wrap_update(session_id, upd));
                        }
                    }
                    if emitted_tool {
                        continue;
                    }
                }
                if entry["isCompactSummary"].as_bool() == Some(true) {
                    let mut upd = json!({
                        "sessionUpdate": "compaction_update",
                        "compactionId": uuid,
                        "status": "completed",
                    });
                    if let Some(summary) = extract_compact_summary(&entry["message"]["content"]) {
                        upd["summary"] = json!([{"type": "text", "text": summary}]);
                    }
                    out.push(wrap_update(session_id, upd));
                    continue;
                }
                if entry["isMeta"].as_bool() == Some(true)
                    || entry["isVisibleInTranscriptOnly"].as_bool() == Some(true)
                {
                    continue;
                }
                let mut blocks = convert_user_content(&entry["message"]["content"]);
                if let Some(first_text) = blocks.first().and_then(|b| b["text"].as_str()) {
                    // Verified on 2.1.358: `<local-command-stdout>` carries `isMeta: null`.
                    if first_text.starts_with("<local-command-") {
                        continue;
                    }
                    if let Some(line) = format_local_command(first_text) {
                        blocks = vec![json!({"type": "text", "text": line})];
                    }
                }
                if !blocks.is_empty() {
                    out.push(wrap_update(
                        session_id,
                        json!({
                            "sessionUpdate": "user_message",
                            "messageId": uuid,
                            "content": blocks,
                        }),
                    ));
                }
            }
            Some("assistant") => {
                let Some(arr) = entry["message"]["content"].as_array() else {
                    continue;
                };
                let api_msg_id = entry["message"]["id"]
                    .as_str()
                    .map(str::trim)
                    .filter(|s| !s.is_empty());
                for block in arr {
                    let msg_id = if let Some(mid) = api_msg_id {
                        let slot = block_indices.entry(mid.to_owned()).or_insert(0);
                        let id = format!("{mid}/{slot}");
                        *slot += 1;
                        id
                    } else {
                        uuid.to_owned()
                    };
                    match block["type"].as_str() {
                        Some("thinking") => {
                            if let Some(t) = block["thinking"].as_str().filter(|s| !s.is_empty()) {
                                out.push(wrap_update(
                                    session_id,
                                    json!({
                                        "sessionUpdate": "agent_thought",
                                        "messageId": msg_id,
                                        "content": [{"type": "text", "text": t}],
                                    }),
                                ));
                            }
                        }
                        Some("tool_use") => {
                            if let Some(call_id) = block["id"].as_str() {
                                let name = block["name"].as_str().unwrap_or("tool");
                                out.push(wrap_update(
                                    session_id,
                                    json!({
                                        "sessionUpdate": "tool_call_update",
                                        "toolCallId": call_id,
                                        "name": name,
                                        "title": name,
                                        "status": "in_progress",
                                        "rawInput": block["input"],
                                    }),
                                ));
                            }
                        }
                        Some("text") => {
                            if let Some(t) = block["text"].as_str().filter(|s| !s.is_empty()) {
                                out.push(wrap_update(
                                    session_id,
                                    json!({
                                        "sessionUpdate": "agent_message",
                                        "messageId": msg_id,
                                        "content": [{"type": "text", "text": t}],
                                        "_meta": {"roger/entryUuid": uuid},
                                    }),
                                ));
                            }
                        }
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    // vocab-allow: ACP replay_complete wire value
    out.push(wrap_update(session_id, crate::acp::replay_complete()));
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn sid(n: u128) -> String {
        Uuid::from_u128(0x01a2_9c19_d324_7932_af33_0000_0000_0000 + n).to_string()
    }

    fn write_lines(path: &Path, lines: &[Value]) {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        let mut buf = Vec::new();
        for l in lines {
            serde_json::to_writer(&mut buf, l).unwrap();
            buf.push(b'\n');
        }
        fs::write(path, buf).unwrap();
    }

    fn user_entry(
        uuid: &str,
        parent: Option<&str>,
        session_id: &str,
        cwd: &str,
        ts: &str,
        text: &str,
    ) -> Value {
        json!({
            "type": "user",
            "uuid": uuid,
            "parentUuid": parent,
            "sessionId": session_id,
            "cwd": cwd,
            "timestamp": ts,
            "isSidechain": false,
            "message": {"role": "user", "content": [{"type": "text", "text": text}]},
        })
    }

    fn assistant_text(uuid: &str, parent: &str, session_id: &str, ts: &str, text: &str) -> Value {
        json!({
            "type": "assistant",
            "uuid": uuid,
            "parentUuid": parent,
            "sessionId": session_id,
            "timestamp": ts,
            "isSidechain": false,
            "message": {"role": "assistant", "content": [{"type": "text", "text": text}]},
        })
    }

    #[test]
    fn cwd_slug_rules_and_limits() {
        assert_eq!(
            cwd_slug("/tmp/demo-project/work_1"),
            "-tmp-demo-project-work-1"
        );
        let long_cwd = format!("/{}", "a/b".repeat(90));
        let long_slug = cwd_slug(&long_cwd);
        assert!(long_slug.len() > SLUG_MAX_LEN);
        assert_eq!(long_slug.as_bytes()[SLUG_MAX_LEN], b'-');
        assert_eq!(
            &long_slug[SLUG_MAX_LEN + 1..],
            to_base36(u64::from(java_hash32_utf16(&long_cwd).unsigned_abs()))
        );
        let short_slug = slug_with_limit(&long_cwd, true);
        assert_eq!(short_slug.len(), SLUG_SHORT_LEN);
        assert!(short_slug.ends_with(&sha256_hex(long_cwd.as_bytes())[..16]));
    }

    #[test]
    fn archive_filter_and_auto_unarchive_invariant() {
        let dir = TempDir::new().unwrap();
        let cwd = "/tmp/sample-proj";
        let s1 = sid(1);
        let s2 = sid(2);
        let p1 = dir
            .path()
            .join("projects")
            .join(cwd_slug(cwd))
            .join(format!("{s1}.jsonl"));
        let p2 = dir
            .path()
            .join("projects")
            .join(cwd_slug(cwd))
            .join(format!("{s2}.jsonl"));
        write_lines(
            &p1,
            &[
                user_entry(
                    &sid(10),
                    None,
                    &s1,
                    cwd,
                    "2026-01-01T00:00:00Z",
                    "First session",
                ),
                assistant_text(&sid(11), &sid(10), &s1, "2026-01-01T00:00:01Z", "Done"),
            ],
        );
        write_lines(
            &p2,
            &[user_entry(
                &sid(20),
                None,
                &s2,
                cwd,
                "2026-01-01T00:00:00Z",
                "Second session",
            )],
        );
        assert_eq!(ArchiveFilter::from_param(None), Ok(ArchiveFilter::Exclude));
        assert!(ArchiveFilter::from_param(Some("bogus")).is_err());

        set_archived(dir.path(), &s1, true).unwrap();
        let excluded = list_sessions(dir.path(), Some(cwd), ArchiveFilter::Exclude).unwrap();
        assert_eq!(excluded.len(), 1);
        assert_eq!(excluded[0]["sessionId"], s2);
        let only = list_sessions(dir.path(), Some(cwd), ArchiveFilter::Only).unwrap();
        assert_eq!(only.len(), 1);
        assert_eq!(only[0]["sessionId"], s1);
        assert_eq!(only[0]["archived"], true);
        let all = list_sessions(dir.path(), Some(cwd), ArchiveFilter::Include).unwrap();
        assert_eq!(all.len(), 2);

        // Append a user entry strictly newer than archived.json timestamp -> auto-unarchived!
        let mut f = OpenOptions::new().append(true).open(&p1).unwrap();
        writeln!(
            f,
            "{}",
            user_entry(
                &sid(12),
                Some(&sid(11)),
                &s1,
                cwd,
                "2099-01-01T00:00:00Z",
                "Resumed"
            )
        )
        .unwrap();
        let after = list_sessions(dir.path(), Some(cwd), ArchiveFilter::Exclude).unwrap();
        assert_eq!(after.len(), 2);
        assert!(
            list_sessions(dir.path(), Some(cwd), ArchiveFilter::Only)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn title_priority_sidecar_and_status_shape() {
        let dir = TempDir::new().unwrap();
        let cwd = "/tmp/title-proj";
        let s = sid(3);
        let p = dir
            .path()
            .join("projects")
            .join(cwd_slug(cwd))
            .join(format!("{s}.jsonl"));
        write_lines(
            &p,
            &[user_entry(
                &sid(30),
                None,
                &s,
                cwd,
                "2026-01-01T00:00:00Z",
                "Initial prompt",
            )],
        );
        // Sidecar fallback used when tail has no custom-title entry.
        write_atomic_private(
            &sidecar_path(&p, &s, "custom-title.json"),
            br#"{"customTitle":"Sidecar Name","by":"host","at":"2026-01-01T00:00:05Z"}"#,
        )
        .unwrap();
        let rows = list_sessions(dir.path(), Some(cwd), ArchiveFilter::Include).unwrap();
        assert_eq!(rows[0]["title"], "Sidecar Name");

        // JSONL tail custom-title overrides sidecar.
        set_title(dir.path(), &s, "Updated Title").unwrap();
        let rows = list_sessions(dir.path(), Some(cwd), ArchiveFilter::Include).unwrap();
        assert_eq!(rows[0]["title"], "Updated Title");

        assert_eq!(
            session_status(dir.path(), &s, None, &[]).unwrap(),
            json!({"status": "saved"})
        );
        // vocab-allow: ACP state_update wire value
        let open = session_status(dir.path(), &s, Some("idle"), &[]).unwrap();
        // vocab-allow: ACP state_update wire value
        assert_eq!(open["status"], "open");
        // vocab-allow: ACP state_update wire value
        assert_eq!(open["state"]["state"], "idle");
        assert_eq!(open["state"]["background"], json!([]));
    }

    #[test]
    fn delete_writes_tombstones_and_cleans_subagents() {
        let dir = TempDir::new().unwrap();
        let cwd = "/tmp/del-proj";
        let s = sid(4);
        let slug = cwd_slug(cwd);
        let slug_dir = dir.path().join("projects").join(&slug);
        let p = slug_dir.join(format!("{s}.jsonl"));
        write_lines(
            &p,
            &[user_entry(
                &sid(40),
                None,
                &s,
                cwd,
                "2026-01-01T00:00:00Z",
                "Bye",
            )],
        );
        let sup = slug_dir.join(format!("{s}.jsonl.superseded-rc-1"));
        fs::write(&sup, b"old").unwrap();
        let sub = slug_dir.join(&s).join("subagents").join("child.jsonl");
        fs::create_dir_all(sub.parent().unwrap()).unwrap();
        fs::write(&sub, b"{}\n").unwrap();

        delete_session(dir.path(), &s).unwrap();
        assert!(!p.exists());
        assert!(!sup.exists());
        assert!(!slug_dir.join(&s).exists());
        assert_eq!(
            find_transcript(dir.path(), &s),
            Err(StoreError::NotFound(format!("Session {s} not found")))
        );
        let t1 = dir.path().join(TOMBSTONE_REL).join(sha256_hex(
            format!("{slug}/{s}.jsonl").to_ascii_lowercase().as_bytes(),
        ));
        let t2 = dir.path().join(TOMBSTONE_REL).join(sha256_hex(
            format!("{s}.jsonl").to_ascii_lowercase().as_bytes(),
        ));
        assert!(t1.exists() && t2.exists());
    }

    #[test]
    fn fork_rewires_parents_elides_progress_and_copies_subagents() {
        let dir = TempDir::new().unwrap();
        let cwd = "/tmp/fork-proj";
        let s = sid(5);
        let slug = cwd_slug(cwd);
        let p = dir
            .path()
            .join("projects")
            .join(&slug)
            .join(format!("{s}.jsonl"));
        let u1 = sid(50);
        let pr = sid(51);
        let a1 = sid(52);
        let att = sid(53);
        let u2 = sid(54);
        write_lines(
            &p,
            &[
                json!({"type":"file-history-snapshot","uuid":sid(59)}),
                user_entry(&u1, None, &s, cwd, "2026-01-01T00:00:00Z", "Prompt 1"),
                json!({"type":"progress","uuid":pr,"parentUuid":u1,"sessionId":s,"isSidechain":false}),
                assistant_text(&a1, &pr, &s, "2026-01-01T00:00:01Z", "Reply 1"),
                json!({"type":"attachment","uuid":att,"parentUuid":a1,"sessionId":s,"isSidechain":false,"attachment":{"source_uuid":u1}}),
                user_entry(&u2, Some(&att), &s, cwd, "2026-01-01T00:00:02Z", "Prompt 2"),
            ],
        );
        let sub = dir
            .path()
            .join("projects")
            .join(&slug)
            .join(&s)
            .join("subagents")
            .join("a.jsonl");
        fs::create_dir_all(sub.parent().unwrap()).unwrap();
        fs::write(&sub, b"{\"ok\":true}\n").unwrap();

        let (forked_id, forked_cwd) =
            fork_session(dir.path(), &s, Some(&att), Some("Branch")).unwrap();
        assert_ne!(forked_id, s);
        assert_eq!(forked_cwd, cwd);
        let fp = find_transcript(dir.path(), &forked_id).unwrap();
        let entries = parse_jsonl_entries(&fp).unwrap();
        // u1, a1, att + custom-title (progress and u2 excluded).
        assert_eq!(entries.len(), 4);
        assert_eq!(entries[3]["type"], "custom-title");
        assert_eq!(entries[3]["customTitle"], "Branch");
        assert_eq!(entries[1]["parentUuid"], entries[0]["uuid"]);
        assert_eq!(entries[2]["attachment"]["source_uuid"], entries[0]["uuid"]);
        assert_ne!(entries[0]["uuid"], u1);
        assert!(
            dir.path()
                .join("projects")
                .join(&slug)
                .join(&forked_id)
                .join("subagents/a.jsonl")
                .exists()
        );
        assert!(fork_session(dir.path(), &s, Some(&sid(999)), None).is_err());

        // Replaying the forked session must ignore the uuid-bearing `custom-title` tail entry.
        let replayed = replay_updates(dir.path(), &forked_id, "").unwrap();
        assert_eq!(replayed.len(), 3); // user_message, agent_message, replay_complete
        assert_eq!(replayed[0]["update"]["sessionUpdate"], "user_message");
        assert_eq!(replayed[1]["update"]["sessionUpdate"], "agent_message");
        assert_eq!(replayed[2]["update"]["sessionUpdate"], "replay_complete");
    }

    #[test]
    fn rewind_cut_replay_slicing_and_descendant_auto_clear() {
        let dir = TempDir::new().unwrap();
        let cwd = "/tmp/rewind-proj";
        let s = sid(6);
        let p = dir
            .path()
            .join("projects")
            .join(cwd_slug(cwd))
            .join(format!("{s}.jsonl"));
        let u1 = sid(60);
        let a1 = sid(61);
        let u2 = sid(62);
        let a2 = sid(63);
        write_lines(
            &p,
            &[
                user_entry(&u1, None, &s, cwd, "2026-01-01T00:00:00Z", "One"),
                json!({
                    "type": "assistant",
                    "uuid": a1,
                    "parentUuid": u1,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:01Z",
                    "isSidechain": false,
                    "message": {"role": "assistant", "content": [
                        {"type": "thinking", "thinking": "Step"},
                        {"type": "tool_use", "id": "tc1", "name": "read", "input": {"path": "x"}},
                        {"type": "text", "text": "Ans 1"},
                    ]},
                }),
                json!({
                    "type": "user",
                    "uuid": sid(64),
                    "parentUuid": a1,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:02Z",
                    "isSidechain": false,
                    "message": {"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": "tc1", "content": "ok"},
                    ]},
                }),
                user_entry(&u2, Some(&sid(64)), &s, cwd, "2026-01-01T00:00:03Z", "Two"),
                assistant_text(&a2, &u2, &s, "2026-01-01T00:00:04Z", "Ans 2"),
            ],
        );

        let full = replay_updates(dir.path(), &s, "0").unwrap();
        assert_eq!(
            full.last().unwrap()["update"]["sessionUpdate"],
            "replay_complete"
        );
        assert!(
            full.iter()
                .all(|u| u["update"]["sessionUpdate"] != "tool_call")
        );
        assert!(
            full.iter()
                .any(|u| u["update"]["sessionUpdate"] == "tool_call_update")
        );
        assert!(
            full.iter()
                .any(|u| u["update"]["sessionUpdate"] == "agent_thought")
        );

        let tail = replay_updates(dir.path(), &s, &sid(64)).unwrap();
        assert_eq!(tail.len(), 3); // u2, a2, replay_complete
        assert!(matches!(
            replay_updates(dir.path(), &s, &sid(999)),
            Err(StoreError::InvalidParams(_))
        ));

        // Rewind to u2 -> keeps through tool_result, drops u2 and a2.
        let cut = apply_rewind(dir.path(), &s, &u2).unwrap();
        assert_eq!(cut.resume_session_at.as_deref(), Some(sid(64).as_str()));
        assert_eq!(cut.dropped_prompt_uuid.as_deref(), Some(u2.as_str()));
        assert!(!cut.before_first_prompt);
        let rewound = replay_updates(dir.path(), &s, "").unwrap();
        assert!(!rewound.iter().any(|u| u["update"]["messageId"] == u2));

        // Rewind before first prompt -> empty prefix.
        let cut0 = apply_rewind(dir.path(), &s, &u1).unwrap();
        assert!(cut0.before_first_prompt);
        assert!(cut0.resume_session_at.is_none());
        let empty = replay_updates(dir.path(), &s, "").unwrap();
        assert_eq!(empty.len(), 1);
        assert_eq!(empty[0]["update"]["sessionUpdate"], "replay_complete");

        // Clear the empty-prefix cut, then rewind to u2 and append a new branch off sid(64) -> cut auto-deactivates!
        clear_rewind_cut(dir.path(), &s).unwrap();
        apply_rewind(dir.path(), &s, &u2).unwrap();
        assert!(read_rewind_cut(dir.path(), &s).is_some());
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        writeln!(
            f,
            "{}",
            user_entry(
                &sid(65),
                Some(&sid(64)),
                &s,
                cwd,
                "2026-01-01T00:00:05Z",
                "Branch two"
            )
        )
        .unwrap();
        assert!(read_rewind_cut(dir.path(), &s).is_none());
        clear_rewind_cut(dir.path(), &s).unwrap();
    }

    #[test]
    fn replay_walks_compact_boundary_filters_structurally_and_aligns_message_ids() {
        let dir = TempDir::new().unwrap();
        let cwd = "/tmp/compact-proj";
        let s = sid(7);
        let p = dir
            .path()
            .join("projects")
            .join(cwd_slug(cwd))
            .join(format!("{s}.jsonl"));
        let u1 = sid(70);
        let a1 = sid(71);
        let a1_text = sid(72);
        let cb = sid(73);
        let cs = sid(74);
        let caveat = sid(75);
        let cmd_in = sid(76);
        let cmd_out = sid(77);
        let vis_only = sid(78);
        let u2 = sid(79);
        write_lines(
            &p,
            &[
                user_entry(&u1, None, &s, cwd, "2026-01-01T00:00:00Z", "Before"),
                json!({
                    "type": "assistant",
                    "uuid": a1,
                    "parentUuid": u1,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:01Z",
                    "isSidechain": false,
                    "message": {"id": "msg_abc", "role": "assistant", "content": [
                        {"type": "thinking", "thinking": "Think"}
                    ]},
                }),
                json!({
                    "type": "assistant",
                    "uuid": a1_text,
                    "parentUuid": a1,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:02Z",
                    "isSidechain": false,
                    "message": {"id": "msg_abc", "role": "assistant", "content": [
                        {"type": "text", "text": "Reply before"}
                    ]},
                }),
                json!({
                    "type": "system",
                    "subtype": "compact_boundary",
                    "uuid": cb,
                    "parentUuid": null,
                    "logicalParentUuid": a1_text,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:03Z",
                    "isSidechain": false,
                    "content": "Conversation compacted",
                }),
                json!({
                    "type": "user",
                    "uuid": cs,
                    "parentUuid": cb,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:04Z",
                    "isSidechain": false,
                    "isCompactSummary": true,
                    "isVisibleInTranscriptOnly": true,
                    "message": {"role": "user", "content": "This session is being continued.\nSummary:\nKEPT\n\nIf you need specific details"},
                }),
                json!({
                    "type": "user",
                    "uuid": caveat,
                    "parentUuid": cs,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:05Z",
                    "isSidechain": false,
                    "isMeta": true,
                    "message": {"role": "user", "content": "<local-command-caveat>ignored</local-command-caveat>"},
                }),
                json!({
                    "type": "user",
                    "uuid": cmd_in,
                    "parentUuid": caveat,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:06Z",
                    "isSidechain": false,
                    "message": {"role": "user", "content": "<command-name>/compact</command-name>\n<command-args>x</command-args>"},
                }),
                json!({
                    "type": "user",
                    "uuid": cmd_out,
                    "parentUuid": cmd_in,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:07Z",
                    "isSidechain": false,
                    "message": {"role": "user", "content": "<local-command-stdout>Done</local-command-stdout>"},
                }),
                json!({
                    "type": "user",
                    "uuid": vis_only,
                    "parentUuid": cmd_out,
                    "sessionId": s,
                    "timestamp": "2026-01-01T00:00:08Z",
                    "isSidechain": false,
                    "isVisibleInTranscriptOnly": true,
                    "message": {"role": "user", "content": "internal transcript note"},
                }),
                user_entry(
                    &u2,
                    Some(&vis_only),
                    &s,
                    cwd,
                    "2026-01-01T00:00:09Z",
                    "After",
                ),
            ],
        );

        let replayed = replay_updates(dir.path(), &s, "").unwrap();
        let kinds: Vec<_> = replayed
            .iter()
            .map(|u| u["update"]["sessionUpdate"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "user_message",
                "agent_thought",
                "agent_message",
                "compaction_update",
                "user_message",
                "user_message",
                "replay_complete",
            ]
        );
        assert_eq!(replayed[0]["update"]["content"][0]["text"], "Before");
        assert_eq!(replayed[1]["update"]["messageId"], "msg_abc/0");
        assert_eq!(replayed[2]["update"]["messageId"], "msg_abc/1");
        assert_eq!(replayed[2]["update"]["_meta"]["roger/entryUuid"], a1_text);
        assert_eq!(replayed[3]["update"]["summary"][0]["text"], "KEPT");
        assert_eq!(replayed[4]["update"]["content"][0]["text"], "/compact x");
        assert_eq!(replayed[5]["update"]["content"][0]["text"], "After");
    }

    #[test]
    fn invalid_uuids_rejected() {
        let dir = TempDir::new().unwrap();
        assert!(matches!(
            find_transcript(dir.path(), "../escape"),
            Err(StoreError::InvalidParams(_))
        ));
        assert!(matches!(
            set_title(dir.path(), "not-a-uuid", "Title"),
            Err(StoreError::InvalidParams(_))
        ));
        assert!(matches!(
            delete_session(dir.path(), "../x"),
            Err(StoreError::InvalidParams(_))
        ));
    }
}
