//! Declarative post-completion outcome verification and diagnostic classification.
//! All target paths, JSON pointers, and rules come from `TargetSpec`; no vendor
//! identifiers or fixed-interval polling loops exist here.

use agent_client_protocol::{RawJsonRpcNotification as Notification, RawJsonRpcParams as Params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs::File;
use std::io::{Read, Seek, SeekFrom};
use std::path::{Component, Path, PathBuf};
use std::time::Duration;

fn default_settle_timeout_ms() -> u64 {
    2000
}

/// Declarative log-based outcome check for agents that report a nominal stop
/// on the wire before recording an asynchronous failure in their session log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct OutcomeSpec {
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_env: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fallback_dir: Option<String>,
    pub path_glob: String,
    pub match_pointer: String,
    pub match_equals: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_pointer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter_equals: Option<String>,
    pub outcome_pointer: String,
    pub failure_values: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code_pointer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_message_pointer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retryable_pointer: Option<String>,
    #[serde(default = "default_settle_timeout_ms")]
    pub settle_timeout_ms: u64,
}

impl OutcomeSpec {
    pub fn validate(&self) -> Result<(), String> {
        if self.source != "session_log" {
            return Err(format!(
                "unsupported outcome check source {:?}",
                self.source
            ));
        }
        if self.path_glob.trim().is_empty() || !self.path_glob.contains("{session_id}") {
            return Err("path_glob requires a relative pattern containing {session_id}".into());
        }
        let sample = self.path_glob.replace("{session_id}", "s");
        let p = Path::new(&sample);
        if p.is_absolute()
            || p.components().any(|c| {
                matches!(
                    c,
                    Component::ParentDir | Component::RootDir | Component::Prefix(_)
                )
            })
        {
            return Err("path_glob cannot be absolute or traverse parent directories".into());
        }
        for ptr in [
            Some(self.match_pointer.as_str()),
            self.filter_pointer.as_deref(),
            Some(self.outcome_pointer.as_str()),
            self.error_code_pointer.as_deref(),
            self.error_message_pointer.as_deref(),
            self.retryable_pointer.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if !ptr.starts_with('/') {
                return Err(format!("JSON pointer {ptr:?} must begin with '/'"));
            }
        }
        if self.failure_values.is_empty() {
            return Err("failure_values cannot be empty".into());
        }
        if self.settle_timeout_ms == 0 || self.settle_timeout_ms > 15_000 {
            return Err("settle_timeout_ms must be between 1 and 15000".into());
        }
        Ok(())
    }

    fn base_dir(&self) -> Option<PathBuf> {
        if let Some(env_key) = &self.base_env
            && let Some(val) = std::env::var_os(env_key).filter(|v| !v.is_empty())
        {
            return Some(PathBuf::from(val));
        }
        let fallback = self.fallback_dir.as_deref()?;
        if let Some(rest) = fallback.strip_prefix("~/") {
            let home = std::env::var_os("HOME")?;
            return Some(PathBuf::from(home).join(rest));
        }
        Some(PathBuf::from(fallback))
    }
}

/// Declarative classification rule mapping error codes or messages to structured
/// failure classes and optional quota exhaustion notifications.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DiagnosticRule {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub code_equals: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_contains: Option<String>,
    pub class: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_pool_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_label: Option<String>,
}

impl DiagnosticRule {
    pub fn validate(&self) -> Result<(), String> {
        if self.code_equals.is_none() && self.message_contains.is_none() {
            return Err("diagnostic rule requires code_equals or message_contains".into());
        }
        if self.class.trim().is_empty() {
            return Err("diagnostic rule class cannot be empty".into());
        }
        Ok(())
    }

    fn matches(&self, code: Option<&str>, message: &str) -> bool {
        let code_ok = self
            .code_equals
            .as_deref()
            .is_none_or(|expected| code == Some(expected));
        let msg_ok = self.message_contains.as_deref().is_none_or(|needle| {
            message
                .to_ascii_lowercase()
                .contains(&needle.to_ascii_lowercase())
        });
        code_ok && msg_ok
    }
}

#[derive(Default)]
pub(crate) struct OutcomeTracker {
    spec: Option<OutcomeSpec>,
    rules: Vec<DiagnosticRule>,
    offsets: HashMap<String, u64>,
}

impl OutcomeTracker {
    pub fn new(spec: Option<OutcomeSpec>, rules: Vec<DiagnosticRule>) -> Self {
        Self {
            spec,
            rules,
            offsets: HashMap::new(),
        }
    }

    pub fn enabled(&self) -> bool {
        self.spec.is_some()
    }

    pub fn begin_prompt(&mut self, session_id: &str) {
        let Some(spec) = &self.spec else {
            return;
        };
        if !valid_session_id(session_id) {
            return;
        }
        let offset = spec
            .base_dir()
            .and_then(|base| resolve_log_file(&base, &spec.path_glob, session_id))
            .and_then(|file| std::fs::metadata(file).ok())
            .map_or(0, |meta| meta.len());
        self.offsets.insert(session_id.to_owned(), offset);
    }

    pub async fn inspect_completion(
        &mut self,
        session_id: &str,
        update: &mut Value,
    ) -> Option<Notification> {
        let spec = self.spec.clone()?;
        if !valid_session_id(session_id) {
            return None;
        }
        // vocab-allow: ACP state_update wire literal
        let is_terminal = update["sessionUpdate"] == "state_update" && update["state"] == "idle";
        if !is_terminal {
            return None;
        }
        let start_offset = self.offsets.remove(session_id).unwrap_or(0);
        // vocab-allow: ACP stopReason wire literal
        if update["stopReason"] != "end_turn" {
            return None;
        }
        let base_dir = spec.base_dir()?;
        if !base_dir.is_dir() {
            return None;
        }
        let record = wait_for_record(&base_dir, &spec, session_id, start_offset).await?;
        let outcome = record
            .pointer(&spec.outcome_pointer)
            .and_then(Value::as_str)?;
        if !spec.failure_values.iter().any(|f| f == outcome) {
            return None;
        }
        let code = spec
            .error_code_pointer
            .as_deref()
            .and_then(|ptr| record.pointer(ptr))
            .and_then(Value::as_str);
        let message = spec
            .error_message_pointer
            .as_deref()
            .and_then(|ptr| record.pointer(ptr))
            .and_then(Value::as_str)
            .filter(|m| !m.is_empty())
            .unwrap_or("Agent stopped because of an error.");
        let retryable = spec.error_retryable(&record);
        // A provider may use one rate-limit code for throttling and exhaustion.
        // A retryable stop is not proof that the account has run out.
        let matched = self
            .rules
            .iter()
            .find(|r| r.matches(code, message))
            .filter(|r| r.class != "usage_limit" || retryable != Some(true));
        let class = matched
            .map(|r| r.class.as_str())
            .unwrap_or("provider_error");

        let mut data = serde_json::Map::new();
        data.insert("class".into(), json!(class));
        if let Some(c) = code {
            data.insert("code".into(), json!(c));
        }
        if let Some(r) = retryable {
            data.insert("retryable".into(), json!(r));
        }
        update["stopReason"] = json!("error");
        update["error"] = json!({
            "code": -32603,
            "message": message,
            "data": Value::Object(data),
        });

        let rule = matched.filter(|r| r.class == "usage_limit")?;
        let pool_id = rule.quota_pool_id.as_deref().unwrap_or("usage-limit");
        let label = rule.quota_label.as_deref().unwrap_or("Usage limit");
        let params = json!({
            "pools": [{
                "poolId": pool_id,
                "label": label,
                "state": "exhausted",
                "meters": [{
                    "meterId": "session",
                    "usedPercent": 100
                }]
            }]
        });
        Some(Notification {
            method: "quota/status_update".into(),
            params: Params::from_value(params).expect("quota params are an object"),
        })
    }
}

impl OutcomeSpec {
    fn error_retryable(&self, record: &Value) -> Option<bool> {
        self.retryable_pointer
            .as_deref()
            .and_then(|ptr| record.pointer(ptr))
            .and_then(Value::as_bool)
    }

    fn matches_record(&self, record: &Value) -> bool {
        let primary = record.pointer(&self.match_pointer).and_then(Value::as_str)
            == Some(self.match_equals.as_str());
        if !primary {
            return false;
        }
        match (&self.filter_pointer, &self.filter_equals) {
            (Some(ptr), Some(expected)) => {
                record.pointer(ptr).and_then(Value::as_str) == Some(expected.as_str())
            }
            _ => true,
        }
    }
}

fn valid_session_id(sid: &str) -> bool {
    !sid.is_empty()
        && sid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_'))
}

fn pattern_segments(path_glob: &str, session_id: &str) -> Vec<String> {
    path_glob
        .replace("{session_id}", session_id)
        .split('/')
        .filter(|s| !s.is_empty() && *s != ".")
        .map(str::to_owned)
        .collect()
}

fn resolve_log_file(base: &Path, path_glob: &str, session_id: &str) -> Option<PathBuf> {
    let segments = pattern_segments(path_glob, session_id);
    find_in_segments(base, &segments)
}

fn find_in_segments(current: &Path, segments: &[String]) -> Option<PathBuf> {
    let Some((first, rest)) = segments.split_first() else {
        return current.is_file().then(|| current.to_path_buf());
    };
    if first == "*" {
        let entries = std::fs::read_dir(current).ok()?;
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with('.') {
                continue;
            }
            let path = entry.path();
            if let Some(found) = find_in_segments(&path, rest) {
                return Some(found);
            }
        }
        None
    } else {
        find_in_segments(&current.join(first), rest)
    }
}

fn existing_watch_dirs(base: &Path, path_glob: &str, session_id: &str) -> Vec<PathBuf> {
    let segments = pattern_segments(path_glob, session_id);
    let mut dirs = Vec::new();
    collect_watch_dirs(base, &segments, &mut dirs);
    dirs
}

fn collect_watch_dirs(current: &Path, segments: &[String], out: &mut Vec<PathBuf>) {
    if !current.exists() {
        return;
    }
    out.push(current.to_path_buf());
    let Some((first, rest)) = segments.split_first() else {
        return;
    };
    if first == "*" {
        if let Ok(entries) = std::fs::read_dir(current) {
            for entry in entries.flatten() {
                if !entry.file_name().to_string_lossy().starts_with('.') {
                    collect_watch_dirs(&entry.path(), rest, out);
                }
            }
        }
    } else {
        collect_watch_dirs(&current.join(first), rest, out);
    }
}

fn scan_from_offset(path: &Path, spec: &OutcomeSpec, offset: &mut u64) -> Option<Value> {
    let mut file = File::open(path).ok()?;
    file.seek(SeekFrom::Start(*offset)).ok()?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes).ok()?;
    let last_nl = bytes.iter().rposition(|&b| b == b'\n')?;
    let complete = &bytes[..=last_nl];
    *offset += complete.len() as u64;
    let mut matched = None;
    for line in std::str::from_utf8(complete).ok()?.lines() {
        if line.trim().is_empty() {
            continue;
        }
        if let Ok(val) = serde_json::from_str::<Value>(line)
            && spec.matches_record(&val)
        {
            matched = Some(val);
        }
    }
    matched
}

#[cfg(target_os = "linux")]
async fn wait_for_record(
    base: &Path,
    spec: &OutcomeSpec,
    session_id: &str,
    mut offset: u64,
) -> Option<Value> {
    use std::os::fd::{FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;
    use tokio::io::unix::AsyncFd;

    if let Some(file) = resolve_log_file(base, &spec.path_glob, session_id)
        && let Some(found) = scan_from_offset(&file, spec, &mut offset)
    {
        return Some(found);
    }

    // Check that the top-level directory segment exists (e.g. `sessions/`) before waiting;
    // an uninitialized directory means this session creates no log file.
    let segments = pattern_segments(&spec.path_glob, session_id);
    if let Some(first) = segments.first()
        && first != "*"
        && !base.join(first).exists()
    {
        return None;
    }

    let raw_fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
    if raw_fd < 0 {
        return None;
    }
    let owned = unsafe { OwnedFd::from_raw_fd(raw_fd) };
    #[allow(deprecated)]
    let Ok(async_fd) = AsyncFd::new(owned) else {
        return None;
    };

    let add_watches = |fd: i32| {
        let mask = libc::IN_MODIFY | libc::IN_CLOSE_WRITE | libc::IN_CREATE | libc::IN_MOVED_TO;
        for path in existing_watch_dirs(base, &spec.path_glob, session_id) {
            if let Ok(cstr) = std::ffi::CString::new(path.as_os_str().as_bytes()) {
                unsafe {
                    libc::inotify_add_watch(fd, cstr.as_ptr(), mask);
                }
            }
        }
    };

    let deadline = Duration::from_millis(spec.settle_timeout_ms);
    Box::pin(tokio::time::timeout(deadline, async move {
        let mut buf = vec![0u8; 1024];
        loop {
            add_watches(raw_fd);
            if let Some(file) = resolve_log_file(base, &spec.path_glob, session_id)
                && let Some(found) = scan_from_offset(&file, spec, &mut offset)
            {
                return Some(found);
            }
            let Ok(mut guard) = async_fd.readable().await else {
                return None;
            };
            loop {
                let n = unsafe {
                    libc::read(raw_fd, buf.as_mut_ptr().cast::<libc::c_void>(), buf.len())
                };
                if n <= 0 {
                    break;
                }
            }
            guard.clear_ready();
        }
    }))
    .await
    .ok()
    .flatten()
}

#[cfg(not(target_os = "linux"))]
async fn wait_for_record(
    base: &Path,
    spec: &OutcomeSpec,
    session_id: &str,
    mut offset: u64,
) -> Option<Value> {
    let file = resolve_log_file(base, &spec.path_glob, session_id)?;
    scan_from_offset(&file, spec, &mut offset)
}
