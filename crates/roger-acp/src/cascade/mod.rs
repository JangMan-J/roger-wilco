//! ACPv2 adapter for a native cascade language-server loopback host.
//! Host commands are unary Connect calls; a per-session stream projects updates.
//! The adapter owns the donor process and presents ACPv2 on stdin/stdout.
mod lifecycle;
mod profile;
mod project;
mod readiness;

use crate::sidecar::{SidecarClient, SidecarRpcSpec};
use crate::steering::{STEERING, STEERING_VERSION, steering_request};
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    process::Stdio,
    sync::Arc,
    time::Duration,
};
use tokio::time::{sleep, timeout};
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::mpsc,
    // no-poll: one-shot close deadline (see expire_closes)
    time::{Instant, sleep_until},
};

enum Out {
    Client(Value),
}

fn result(id: Value, body: Value) -> Out {
    Out::Client(crate::acp::result(id, body))
}

fn error(id: Value, code: i64, msg: &str) -> Out {
    Out::Client(crate::acp::error(id, code, msg))
}

fn missing(id: Value, sid: &str) -> Out {
    Out::Client(crate::acp::missing(id, sid, "Resource not found"))
}

fn update(sid: &str, body: Value) -> Out {
    Out::Client(crate::acp::update(sid, body))
}

/// The summary field paths a workspace root can live at, in preference order.
const WORKSPACE_ARRAYS: [(&str, &str); 3] = [
    ("/workspaces", "/workspaceFolderAbsoluteUri"),
    ("/trajectoryMetadata/workspaceUris", ""),
    (
        "/trajectoryMetadata/workspaces",
        "/workspaceFolderAbsoluteUri",
    ),
];

/// Decode a local file URI (or accept a native absolute path). `+` stays
/// literal; remote authorities and relative paths are not local workspaces.
pub(super) fn local_path(uri: &str) -> Option<String> {
    let raw = if let Some(rest) = uri.strip_prefix("file://") {
        if !rest.starts_with('/') {
            return None;
        }
        rest
    } else if uri.starts_with('/') {
        uri
    } else {
        return None;
    };
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok()?;
            if let Ok(byte) = u8::from_str_radix(hex, 16) {
                out.push(byte);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).ok().filter(|p| p.starts_with('/'))
}

/// The primary workspace and additional roots, from the first array that
/// yields a usable primary path.
fn workspace_roots(summary: &Value) -> Option<(String, Vec<String>)> {
    for (array, field) in WORKSPACE_ARRAYS {
        let Some(rows) = summary.pointer(array).and_then(Value::as_array) else {
            continue;
        };
        let uris: Vec<&str> = rows
            .iter()
            .map(|row| {
                if field.is_empty() {
                    row.as_str().unwrap_or_default()
                } else {
                    row.pointer(field)
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                }
            })
            .collect();
        let Some(primary) = uris.first().and_then(|u| local_path(u)) else {
            continue;
        };
        let extra = uris[1..].iter().filter_map(|u| local_path(u)).collect();
        return Some((primary, extra));
    }
    None
}

/// RFC 3339 UTC with a comparable fractional part, for activity ordering.
fn activity_key(time: &str) -> Option<String> {
    let (stem, fraction) = match time.split_once('.') {
        Some((stem, rest)) => (stem, rest.trim_end_matches('Z')),
        None => (time.trim_end_matches('Z'), ""),
    };
    if stem.len() < 19 || !time.ends_with('Z') {
        return None;
    }
    Some(format!("{stem}.{fraction:0<9}"))
}

/// One donor summary as an ACP SessionInfo. `cwd` is required by the schema;
/// a row without a representable primary workspace is skipped, not nulled.
fn session_info(key: &str, summary: &Value) -> Option<Value> {
    let (cwd, extra) = workspace_roots(summary)?;
    let title = summary
        .pointer("/annotations/title")
        .and_then(Value::as_str)
        .or_else(|| summary["summary"].as_str())
        .map(str::trim)
        .filter(|t| !t.is_empty());
    let updated = [
        "/lastModifiedTime",
        "/lastUserInputTime",
        "/createdTime",
        "/trajectoryMetadata/createdAt",
    ]
    .iter()
    .filter_map(|p| summary.pointer(p).and_then(Value::as_str))
    .find(|t| !t.is_empty());
    let mut row = json!({"sessionId": key, "cwd": cwd});
    if let Some(title) = title {
        row["title"] = json!(title);
    }
    if let Some(updated) = updated {
        row["updatedAt"] = json!(updated);
    }
    if !extra.is_empty() {
        row["additionalDirectories"] = json!(extra);
    }
    let archived = summary
        .pointer("/annotations/archived")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    if archived {
        row["archived"] = json!(true);
    }
    Some(row)
}

const LIST_PAGE_SIZE: usize = 50;

#[derive(Clone, Debug)]
struct Variant {
    effort: Option<String>,
    raw_id: String,
    wire_model: String,
}

#[derive(Clone, Debug)]
struct BaseModel {
    id: String,
    name: String,
    variants: Vec<Variant>,
}

#[derive(Clone, Debug, Default)]
struct ModelSelection {
    base: Option<String>,
    effort: Option<String>,
    wire: Option<String>,
}

impl ModelSelection {
    fn of(base: &BaseModel, variant: &Variant) -> Self {
        Self {
            base: Some(base.id.clone()),
            effort: variant.effort.clone(),
            wire: Some(variant.wire_model.clone()),
        }
    }
}

#[derive(Clone, Debug, Default)]
struct ModelCatalog {
    loaded: bool,
    models: Vec<BaseModel>,
    default_wire: Option<String>,
}

fn split_effort_id(model_id: &str) -> (&str, Option<&'static str>) {
    for (suffix, effort) in [
        ("-xhigh", "xhigh"),
        ("-high", "high"),
        ("-medium", "medium"),
        ("-low", "low"),
    ] {
        if let Some(base) = model_id.strip_suffix(suffix).filter(|b| !b.is_empty()) {
            return (base, Some(effort));
        }
    }
    (model_id, None)
}

fn strip_effort_label(label: &str) -> String {
    let trimmed = label.trim();
    for suffix in [
        " (XHigh)",
        " (High)",
        " (Medium)",
        " (Low)",
        " (xhigh)",
        " (high)",
        " (medium)",
        " (low)",
    ] {
        if let Some(base) = trimmed
            .strip_suffix(suffix)
            .filter(|b| !b.trim().is_empty())
        {
            return base.trim().to_owned();
        }
    }
    trimmed.to_owned()
}

fn effort_display(effort: &str) -> &'static str {
    match effort {
        "low" => "Low",
        "medium" => "Medium",
        "high" => "High",
        "xhigh" => "XHigh",
        _ => "Default",
    }
}

impl ModelCatalog {
    fn from_donor(payload: &Value) -> Self {
        let default_wire = payload
            .pointer("/defaultOverrideModelConfig/modelOrAlias/model")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_owned);
        let mut models: Vec<BaseModel> = Vec::new();
        for entry in payload["clientModelConfigs"]
            .as_array()
            .into_iter()
            .flatten()
        {
            let Some(raw_id) = entry["modelId"].as_str().filter(|s| !s.is_empty()) else {
                continue;
            };
            let raw_label = entry["label"]
                .as_str()
                .filter(|s| !s.is_empty())
                .unwrap_or(raw_id);
            let wire_model = entry
                .pointer("/modelOrAlias/model")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .unwrap_or(raw_id)
                .to_owned();
            let (base_id, effort) = split_effort_id(raw_id);
            let base_name = if effort.is_some() {
                strip_effort_label(raw_label)
            } else {
                raw_label.trim().to_owned()
            };
            let variant = Variant {
                effort: effort.map(str::to_owned),
                raw_id: raw_id.to_owned(),
                wire_model,
            };
            if let Some(existing) = models.iter_mut().find(|m| m.id == base_id) {
                if !existing.variants.iter().any(|v| v.effort == variant.effort) {
                    existing.variants.push(variant);
                }
            } else {
                models.push(BaseModel {
                    id: base_id.to_owned(),
                    name: base_name,
                    variants: vec![variant],
                });
            }
        }
        Self {
            loaded: true,
            models,
            default_wire,
        }
    }

    fn is_empty(&self) -> bool {
        self.models.is_empty()
    }

    fn pick_variant<'a>(&self, base: &'a BaseModel, effort: Option<&str>) -> Option<&'a Variant> {
        if let Some(wanted) = effort {
            return base
                .variants
                .iter()
                .find(|v| v.effort.as_deref() == Some(wanted));
        }
        if let Some(def) = self.default_wire.as_deref()
            && let Some(v) = base.variants.iter().find(|v| v.wire_model == def)
        {
            return Some(v);
        }
        for pref in ["high", "medium", "low", "xhigh"] {
            if let Some(v) = base
                .variants
                .iter()
                .find(|v| v.effort.as_deref() == Some(pref))
            {
                return Some(v);
            }
        }
        base.variants.first()
    }

    fn default_selection(&self) -> Option<ModelSelection> {
        if let Some(def) = self.default_wire.as_deref()
            && let Some(sel) = self.variant_selection(|v| v.wire_model == def)
        {
            return Some(sel);
        }
        let base = self.models.first()?;
        Some(ModelSelection::of(base, self.pick_variant(base, None)?))
    }

    fn variant_selection(&self, wanted: impl Fn(&Variant) -> bool) -> Option<ModelSelection> {
        self.models.iter().find_map(|base| {
            let variant = base.variants.iter().find(|v| wanted(v))?;
            Some(ModelSelection::of(base, variant))
        })
    }

    /// Apply one option value to the current selection. Another model keeps the
    /// current effort when it offers it; a full variant id carries its own.
    fn select(
        &self,
        current: &ModelSelection,
        config_id: &str,
        value: &str,
    ) -> Result<ModelSelection, String> {
        let base = |id: &str| self.models.iter().find(|m| m.id == id);
        match config_id {
            "model" => match base(value) {
                Some(base) => self
                    .pick_variant(base, current.effort.as_deref())
                    .or_else(|| self.pick_variant(base, None))
                    .map(|v| ModelSelection::of(base, v)),
                None => self.variant_selection(|v| v.raw_id == value || v.wire_model == value),
            }
            .ok_or_else(|| format!("Unknown model {value:?}")),
            "thought_level" => current
                .base
                .as_deref()
                .and_then(base)
                .and_then(|base| {
                    let variant = self.pick_variant(base, Some(value))?;
                    Some(ModelSelection::of(base, variant))
                })
                .ok_or_else(|| format!("Unsupported thought_level {value:?}")),
            _ => Err(format!("Unknown configId {config_id:?}")),
        }
    }

    /// The selection a new, resumed or forked session starts with. Entries
    /// apply in order; one that is unknown or not offered is ignored.
    fn initial(&self, p: &Value, current: ModelSelection) -> ModelSelection {
        let named = p["model"].as_str().filter(|s| !s.is_empty());
        let entries = p["configOptions"].as_array().into_iter().flatten();
        let requested = named.map(|model| ("model", model)).into_iter().chain(
            entries
                .filter(|entry| entry["type"] == "id")
                .filter_map(|entry| Some((entry["configId"].as_str()?, entry["value"].as_str()?)))
                .filter(|(config_id, _)| named.is_none() || *config_id != "model"),
        );
        if self.is_empty() {
            // Nothing to check against: the donor resolves the name itself.
            let wire = requested
                .filter(|(config_id, value)| *config_id == "model" && !value.is_empty())
                .map(|(_, value)| value.to_owned())
                .next();
            return ModelSelection {
                wire: wire.or(current.wire),
                ..Default::default()
            };
        }
        let start = if current.base.is_some() {
            current
        } else {
            self.default_selection().unwrap_or_default()
        };
        requested.fold(start, |sel, (config_id, value)| {
            self.select(&sel, config_id, value).unwrap_or(sel)
        })
    }

    /// The donor's model id for a wire enum it reports usage under.
    fn model_id(&self, wire: &str) -> Option<&str> {
        self.models
            .iter()
            .flat_map(|m| &m.variants)
            .find(|v| v.wire_model == wire)
            .map(|v| v.raw_id.as_str())
    }

    fn config_options(&self, sel: &ModelSelection) -> Vec<Value> {
        let Some(base_id) = sel.base.as_deref().filter(|_| !self.is_empty()) else {
            return Vec::new();
        };
        let model_choices: Vec<Value> = self
            .models
            .iter()
            .map(|m| json!({"value": m.id, "name": m.name}))
            .collect();
        let mut out = vec![json!({
            "type": "select",
            "configId": "model",
            "category": "model",
            "name": "Model",
            "currentValue": base_id,
            "options": model_choices,
        })];
        if let Some(base) = self.models.iter().find(|m| m.id == base_id) {
            let efforts: Vec<&str> = base
                .variants
                .iter()
                .filter_map(|v| v.effort.as_deref())
                .collect();
            if !efforts.is_empty() {
                let current = sel
                    .effort
                    .as_deref()
                    .filter(|e| efforts.contains(e))
                    .or_else(|| efforts.first().copied())
                    .unwrap_or("high");
                let effort_choices: Vec<Value> = efforts
                    .into_iter()
                    .map(|e| json!({"value": e, "name": effort_display(e)}))
                    .collect();
                out.push(json!({
                    "type": "select",
                    "configId": "thought_level",
                    "category": "thought_level",
                    "name": "Thinking Level",
                    "currentValue": current,
                    "options": effort_choices,
                }));
            }
        }
        out
    }
}

/// Malformed initial options fail the whole setup request before the donor is
/// touched, even for an unknown `configId`.
fn validate_initial_options(p: &Value) -> Result<(), &'static str> {
    let Some(raw) = p.get("configOptions").filter(|v| !v.is_null()) else {
        return Ok(());
    };
    let mut seen = HashSet::new();
    for entry in raw.as_array().ok_or("Invalid configOptions")? {
        let Some(id) = entry["configId"].as_str().filter(|s| !s.is_empty()) else {
            return Err("Missing configId in configOptions");
        };
        if !seen.insert(id) {
            return Err("Duplicate configId in configOptions");
        }
        match entry["type"].as_str() {
            Some("id") if entry["value"].is_string() => {}
            Some("boolean") if entry["value"].is_boolean() => {}
            Some("id" | "boolean") => return Err("Invalid config option value"),
            _ => return Err("Unsupported config option type"),
        }
    }
    Ok(())
}

/// A validated prompt the donor has not received. The ACP layer already joins
/// retries of one idempotency key, so each has exactly one request.
struct Submission {
    id: Value,
    request: Value,
    model: Option<String>,
}

impl Submission {
    fn withdraw(self) -> Out {
        error(self.id, -32800, "Request cancelled")
    }
}

struct Rewind {
    id: Value,
    cursor: Value,
    params: Value,
    deadline: Instant,
}

#[derive(Default)]
struct Session {
    selection: ModelSelection,
    system_prompt_append: Option<String>,
    /// Prompts waiting for the active one to finish, in arrival order.
    held: VecDeque<Submission>,
    seen: project::Seen,
    /// Present this only after the native invocation has ended.
    question: Option<project::PendingInteraction>,
    /// A selection made during background work waits for native quiescence.
    answer: Option<String>,
    streaming: bool,
    closing: bool,
    /// Set once the close reply went out; the session then stays silent.
    closed: bool,
    /// The close request waiting for cancellation to settle on the stream.
    close_reply: Option<(Value, Instant)>,
    /// Applying the cut before the terminal native frame leaks removed rows.
    rewind: Option<Rewind>,
    /// Followed subagent conversations; aborted when the session closes.
    children: HashMap<String, tokio::task::JoinHandle<()>>,
}

impl Session {
    fn drop_held(&mut self) -> Vec<Out> {
        let mut out: Vec<_> = self.held.drain(..).map(Submission::withdraw).collect();
        if let Some(rewind) = self.rewind.take() {
            out.push(error(rewind.id, -32800, "Request cancelled"));
        }
        out
    }
}

struct Bridge {
    ready: bool,
    server_mode: bool,
    daemon_dir: Option<std::path::PathBuf>,
    daemon_info: Option<std::path::PathBuf>,
    agent_name: Option<String>,
    agent_script: Option<Value>,
    catalog: ModelCatalog,
    host: Option<Arc<SidecarClient>>,
    sessions: HashMap<String, Session>,
    quota: Option<Value>,
    client_auth_status: bool,
    client_quota: bool,
    client_rewind: bool,
    updates: mpsc::UnboundedSender<Value>,
    /// Default: render elicitation parks as text and cancel them; forwarding
    /// is a per-target opt-in.
    elicit_text: bool,
    client_form: bool,
    client_url: bool,
    /// A local Roger catalog open resolves approvals on the outer connection.
    request_permissions: bool,
    pending_interactions: HashMap<String, (String, project::PendingInteraction)>,
    interaction_seq: u64,
    /// Servers the managed registry declares; the first send waits for them.
    mcp_expected: Vec<String>,
    mcp_wait: Duration,
    /// Set once the first-send gate ran (or was skipped) for this donor.
    gated: bool,
    /// Donor stdin and the channel its bootstrap replies arrive on. The
    /// bootstrap is deferred so client-declared servers are in the registry
    /// before the session worker reads it.
    donor_in: Option<Arc<tokio::sync::Mutex<tokio::process::ChildStdin>>>,
    donor_replies: mpsc::UnboundedReceiver<Value>,
    bootstrapped: bool,
    bootstrap_timeout: Duration,
    /// Opens when the bootstrap completes: the session worker's listener can
    /// bind a moment after its reply, so a missing listener is retried until here.
    listener_until: Option<Instant>,
    /// The managed registry, when a profile is materialized; the only place
    /// client-declared servers can be merged.
    registry: Option<profile::Registry>,
}

/// The two bootstrap lines sent to the donor. The listener binds only after a
/// session exists; this session is never prompted, native sessions are
/// separate cascade ids.
// vocab-allow: ACP method name
fn bootstrap_initialize() -> Value {
    json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":1,"clientInfo":{"name":"roger","version":env!("CARGO_PKG_VERSION")},"clientCapabilities":{"elicitation":{"form":{},"url":{}}}}})
}

// vocab-allow: ACP method name
fn bootstrap_session(cwd: &std::path::Path) -> Value {
    json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":cwd,"mcpServers":[],"_meta":{"antigravity":{"disableBuiltInTools":true}}}})
}

/// How long after the bootstrap a missing loopback listener is retried.
const LISTENER_RETRY_WINDOW: Duration = Duration::from_secs(10);
const LISTENER_RETRY_INTERVAL: Duration = Duration::from_millis(100);

impl Bridge {
    /// Hold the first `SendUserCascadeMessage` until the donor reports every
    /// expected MCP server READY, or the bound passes. The subscription is
    /// closed when `wait` drops its receiver.
    async fn first_send_gate(&mut self) {
        if self.gated {
            return;
        }
        self.gated = true;
        if !readiness::is_enabled(self.mcp_wait) || self.mcp_expected.is_empty() {
            return;
        }
        let Some(host) = self.host.clone() else {
            return;
        };
        let outcome = match host
            .stream(&lifecycle::rpc(readiness::SUBSCRIBE), &json!({}))
            .await
        {
            Ok(frames) => readiness::wait(frames, &self.mcp_expected, self.mcp_wait).await,
            Err(why) => readiness::Outcome::Unreachable(why),
        };
        outcome.log(&self.mcp_expected);
    }

    /// A unary donor call. Before the bootstrap there is no listener and the
    /// call fails at once; after it, a missing listener is retried for a
    /// bounded window, since such a request never reached the donor.
    async fn call(&self, name: &str, payload: Value) -> Result<Value, String> {
        let host = self.host.clone().ok_or("No cascade host")?;
        let path = lifecycle::rpc(name);
        loop {
            match host.call(&path, &payload).await {
                Err(why)
                    if self.listener_pending()
                        && why.contains("no loopback sidecar listener found") =>
                {
                    // no-poll: bounded post-bootstrap listener bind backoff (see listener_until)
                    sleep(LISTENER_RETRY_INTERVAL).await;
                }
                other => return other,
            }
        }
    }

    /// A unary donor call preserving HTTP status and JSON body (with the same
    /// bounded listener retry window as `call`).
    async fn call_status(&self, name: &str, payload: Value) -> Result<(u16, Value), String> {
        let host = self.host.clone().ok_or("No cascade host")?;
        let path = lifecycle::rpc(name);
        loop {
            match host.call_status(&path, &payload).await {
                Err(why)
                    if self.listener_pending()
                        && why.contains("no loopback sidecar listener found") =>
                {
                    // no-poll: bounded post-bootstrap listener bind backoff (see listener_until)
                    sleep(LISTENER_RETRY_INTERVAL).await;
                }
                other => return other,
            }
        }
    }

    fn listener_pending(&self) -> bool {
        self.listener_until
            .is_some_and(|until| Instant::now() < until)
    }

    /// Close the donor's stdin; its exit on EOF is the clean teardown.
    fn close_donor(&mut self) {
        self.donor_in = None;
    }

    async fn write_donor(&self, line: &Value) -> Result<(), String> {
        use tokio::io::AsyncWriteExt;
        let mut stdin = self
            .donor_in
            .as_ref()
            .ok_or("donor stdin is closed")?
            .lock()
            .await;
        let mut bytes = serde_json::to_vec(line).map_err(|e| e.to_string())?;
        bytes.push(b'\n');
        stdin
            .write_all(&bytes)
            .await
            .map_err(|e| format!("donor stdin: {e}"))?;
        stdin.flush().await.map_err(|e| format!("donor stdin: {e}"))
    }

    /// Bring the donor up: `initialize`, then the bootstrap `session/new`
    /// that starts the session worker (which reads the registry and binds the
    /// Connect listener). Each reply is bounded; a silent donor fails the
    /// request instead of hanging it.
    async fn bootstrap(&mut self) -> Result<(), String> {
        if self.bootstrapped {
            return Ok(());
        }
        if self.server_mode {
            let (Some(daemon_dir), Some(daemon_info), Some(host)) = (
                self.daemon_dir.as_deref(),
                self.daemon_info.as_deref(),
                self.host.as_ref(),
            ) else {
                return Err("server-mode missing daemon overlay paths".into());
            };
            let (port, token) =
                profile::wait_daemon_endpoint(daemon_dir, daemon_info, self.bootstrap_timeout)
                    .await?;
            host.set_endpoint(port, token);
            self.load_catalog_and_agent().await;
            // A named agent can be the only thing keeping workspace tools off a
            // loan-bearing session. Do not start with defaults or cache a miss.
            if let Some(name) = &self.agent_name
                && self.agent_script.is_none()
            {
                return Err(format!(
                    "GetAgentScripts did not resolve configured agent {name:?}"
                ));
            }
            self.bootstrapped = true;
            return Ok(());
        }
        let cwd = std::env::current_dir().unwrap_or_else(|_| std::path::PathBuf::from("/"));
        let steps = [
            ("initialize", bootstrap_initialize()),
            ("session/new", bootstrap_session(&cwd)),
        ];
        for (what, line) in steps {
            self.write_donor(&line).await?;
            let reply = match timeout(self.bootstrap_timeout, self.donor_replies.recv()).await {
                Ok(Some(reply)) => reply,
                Ok(None) => return Err(format!("donor closed before {what}")),
                Err(_) => {
                    return Err(format!(
                        "no {what} reply within {} ms",
                        self.bootstrap_timeout.as_millis()
                    ));
                }
            };
            let rejected = reply.get("error").is_some()
                || (what == "session/new" && reply["result"]["sessionId"].as_str().is_none());
            if rejected {
                return Err(format!("donor {what} rejected: {reply}"));
            }
        }
        self.bootstrapped = true;
        self.listener_until = Some(Instant::now() + LISTENER_RETRY_WINDOW);
        self.load_catalog_and_agent().await;
        Ok(())
    }

    async fn load_catalog_and_agent(&mut self) {
        if !self.catalog.loaded
            && let Ok((200..300, v)) = self
                .call_status("GetCascadeModelConfigData", json!({}))
                .await
        {
            self.catalog = ModelCatalog::from_donor(&v);
        }
        if let Some(wanted) = &self.agent_name
            && let Ok((200..300, v)) = self.call_status("GetAgentScripts", json!({})).await
        {
            self.agent_script = v["agentScripts"]
                .as_array()
                .into_iter()
                .flatten()
                .find(|item| item["name"].as_str() == Some(wanted.as_str()))
                .cloned();
        }
    }

    /// Merge or dynamically upsert client-declared MCP servers into the managed registry.
    async fn sync_declarations(&mut self, declared: &[Value]) -> Result<(), String> {
        if declared.is_empty() {
            return Ok(());
        }
        let Some(registry) = self.registry.clone() else {
            return Err("mcpServers need a managed profile".into());
        };
        let mut entries = Vec::new();
        for server in declared {
            match profile::translate(server) {
                Ok(entry) => entries.push(entry),
                Err(why) => eprintln!("cascade: skipping client MCP server: {why}"),
            }
        }
        let merge = if self.server_mode {
            registry
                .upsert(entries)
                .map_err(|e| format!("updating the managed registry: {e}"))?
        } else {
            registry
                .merge(entries)
                .map_err(|e| format!("merging into the managed registry: {e}"))?
        };
        for (name, why) in &merge.skipped {
            eprintln!("cascade: skipping client MCP server {name}: {why}");
        }
        self.mcp_expected = merge.names;
        if self.server_mode && self.bootstrapped {
            let _ = self.call_status("RefreshMcpServers", json!({})).await;
            self.gated = false;
        }
        Ok(())
    }

    /// Ensure the donor is up before a request that needs it but is not the
    /// first `session/new`.
    async fn ensure_bootstrapped(&mut self, id: Value) -> Option<Vec<Out>> {
        match self.bootstrap().await {
            Ok(()) => None,
            Err(e) => Some(vec![error(id, -32603, &format!("donor bootstrap: {e}"))]),
        }
    }

    async fn initialize(&mut self, id: Value, p: &Value) -> Vec<Out> {
        self.ready = true;
        let elicitation = &p["capabilities"]["elicitation"];
        self.client_form = elicitation.get("form").is_some();
        self.client_url = elicitation.get("url").is_some();
        self.request_permissions = p["capabilities"]["_meta"]["roger.requestPermissions"] == true;
        // Server tools do not get to interview the user: parks are cancelled
        // and rendered as text unless a target explicitly opts into forwarding.
        self.elicit_text =
            p["capabilities"]["_meta"]["roger.elicitation"].as_str() != Some("forward");
        let mut session_caps = json!({
            "prompt": {"image": {}},
            "_meta": {STEERING: STEERING_VERSION},
            "title": {}, "list": {}, "fork": {}, "delete": {}, "status": {},
            "options": {}, "archive": {}, "rewind": {},
            "additionalDirectories": {},
            "systemPrompt": {},
        });
        if self.registry.is_some() {
            session_caps["mcp"] = json!({"stdio": {}, "http": {}});
        }
        let mut caps = json!({
            "session": session_caps,
            "auth": {"status": {}},
            "quota": {},
        });
        if self.registry.is_some() {
            // Client `session/new.mcpServers` are written into the managed
            // registry before (or dynamically refreshed while) the donor reads it.
            caps["_meta"] = json!({"roger": {"nativeMcpProfile": true}});
        }
        self.client_auth_status = true;
        self.client_quota = true;
        self.client_rewind = p["capabilities"]["session"]["rewind"].is_object();
        self.seed_quota().await;
        vec![result(
            id,
            json!({"protocolVersion":2,"info":{"name":"cascade","version":env!("CARGO_PKG_VERSION")},"capabilities":caps}),
        )]
    }

    async fn emit_account_snapshots(&mut self, out: &mut Vec<Out>) {
        if self.client_auth_status
            && let Ok((200..300, v)) = self
                .call_status("GetAuthStatus", lifecycle::auth_status())
                .await
        {
            let state = match v
                .pointer("/authResult/hasValidAuth")
                .and_then(Value::as_bool)
            {
                Some(true) => "authenticated",
                Some(false) => "unauthenticated",
                None => "unknown",
            };
            out.push(Out::Client(crate::acp::notification(
                "auth/status_update",
                json!({"state": state}),
            )));
        }
        if self.client_quota {
            self.seed_quota().await;
            if let Some(q) = &self.quota
                && q["pools"].as_array().is_some_and(|p| !p.is_empty())
            {
                out.push(Out::Client(crate::acp::notification(
                    "quota/status_update",
                    q.clone(),
                )));
            }
        }
    }

    fn available_commands() -> Value {
        json!([{
            "type": "command",
            "name": "compact",
            "description": "Summarize conversation context"
        }])
    }

    fn attach_setup_surface(&self, body: &mut Value, session: &Session, include_commands: bool) {
        let opts = self.catalog.config_options(&session.selection);
        if !opts.is_empty() {
            body["configOptions"] = Value::Array(opts);
        }
        if include_commands && (!self.catalog.is_empty() || self.server_mode) {
            body["availableCommands"] = Self::available_commands();
        }
    }

    fn emit_available_commands(&self, sid: &str, out: &mut Vec<Out>) {
        if !self.catalog.is_empty() || self.server_mode {
            out.push(update(
                sid,
                json!({
                    "sessionUpdate": "available_commands_update",
                    "availableCommands": Self::available_commands(),
                }),
            ));
        }
    }

    async fn apply_rewind(&mut self, sid: &str, rewind: Rewind) -> Vec<Out> {
        match self.call("RevertToCascadeStep", rewind.params).await {
            Ok(_) => vec![
                update(
                    sid,
                    json!({"sessionUpdate":"session_rewound","cursorId":rewind.cursor}),
                ),
                result(rewind.id, json!({})),
            ],
            Err(e) => vec![error(rewind.id, -32603, &e)],
        }
    }

    /// Send held prompts in order until one is admitted. One the donor refuses
    /// answers its own request and does not block the rest.
    async fn next_prompt(&mut self, sid: &str) -> Vec<Out> {
        let mut out = Vec::new();
        if let Some(session) = self.sessions.get_mut(sid)
            && !session.closing
            && !session.closed
            && session.seen.settled()
            && !session.seen.native_running
            && let Some(text) = session.answer.take()
        {
            let request = lifecycle::prompt(sid, &json!({"prompt":[{"type":"text","text":text}]}))
                .expect("non-empty question answer");
            return self
                .submit(
                    sid,
                    Submission {
                        id: Value::Null,
                        request,
                        model: None,
                    },
                    false,
                )
                .await;
        }
        while let Some(session) = self.sessions.get_mut(sid)
            && !session.closing
            && !session.closed
            && !session.seen.active()
            && session.rewind.is_none()
            && let Some(prompt) = session.held.pop_front()
        {
            out.extend(self.submit(sid, prompt, false).await);
        }
        out
    }

    async fn submit(&mut self, sid: &str, prompt: Submission, steering: bool) -> Vec<Out> {
        let session = &self.sessions[sid];
        let mut params = prompt.request;
        params["cascadeConfig"] = lifecycle::planner_config_with_prompt(
            session
                .selection
                .wire
                .as_deref()
                .or(prompt.model.as_deref()),
            session.system_prompt_append.as_deref(),
            self.agent_script.as_ref(),
        );
        let mid = uuid::Uuid::now_v7().to_string();
        params["clientMessageId"] = json!(mid);
        let admitted = params["items"]
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|item| item["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n");
        let compact = params
            .pointer("/items/0/item/slashCommand/info/name")
            .and_then(Value::as_str)
            == Some("compact");
        self.first_send_gate().await;
        self.open_stream(sid);
        // Stream frames queue while this RPC runs. Commit the receipt before
        // projecting them, but leave the original request untouched on rejection.
        if let Err(e) = self.call("SendUserCascadeMessage", params).await {
            if prompt.id.is_null() {
                return vec![update(
                    sid,
                    json!({"sessionUpdate":"agent_message_chunk","messageId":mid,
                    "content":{"type":"text","text":format!("Could not send the selected answer: {e}")}}),
                )];
            }
            return vec![error(prompt.id, -32603, &e)];
        }
        let session = self.sessions.get_mut(sid).expect("open session");
        let mut out = Vec::new();
        if !prompt.id.is_null() {
            out.push(result(prompt.id, crate::acp::receipt(&mid)));
        }
        if steering {
            session.seen.insert(mid, admitted);
        } else {
            session.seen.admit(mid, admitted, compact);
            out.push(update(
                sid,
                json!({"sessionUpdate":"state_update","state":"running","background":[]}),
            ));
        }
        out
    }

    /// Withdraw a held prompt by request id. An inserted one is not affected.
    fn withdraw_held(&mut self, target: &Value) -> Vec<Out> {
        self.sessions
            .values_mut()
            .find_map(|s| {
                let at = s.held.iter().position(|h| h.id == *target)?;
                s.held.remove(at)
            })
            .map(Submission::withdraw)
            .into_iter()
            .collect()
    }

    async fn seed_quota(&mut self) {
        if let Ok(v) = self
            .call("RetrieveUserQuotaSummary", lifecycle::quota())
            .await
        {
            self.quota = Some(project::quota(&v));
        }
    }

    async fn client(&mut self, f: Value) -> Vec<Out> {
        let id = f["id"].clone();
        let p = &f["params"];
        let sid = p["sessionId"].as_str().unwrap_or_default().to_owned();
        let Some(method) = f["method"].as_str() else {
            // An absent or invalid reply grants no permission.
            if let Some(rid) = id.as_str()
                && let Some((sid, parked)) = self.pending_interactions.remove(rid)
            {
                if parked.kind == "askQuestion" {
                    let Some(text) =
                        lifecycle::answer_text(&parked.spec["questions"], &f["result"])
                    else {
                        return vec![];
                    };
                    if let Some(session) = self.sessions.get_mut(&sid)
                        && !session.closed
                        && !session.closing
                        && session.seen.settled()
                    {
                        session.answer = Some(text);
                        return self.next_prompt(&sid).await;
                    }
                    return vec![];
                }
                let reply = lifecycle::answer(&parked, &f["result"]);
                if self
                    .call("HandleCascadeUserInteraction", reply)
                    .await
                    .is_err()
                {
                    let _ = self
                        .call(
                            "CancelCascadeInvocation",
                            lifecycle::cancel_turn(&parked.cascade_id),
                        )
                        .await;
                } else if parked.url.is_some()
                    && f["result"]["action"] == "accept"
                    && let Some(session) = self.sessions.get_mut(&sid)
                    && let Some(tool_id) = parked.tool["toolCallId"].as_str()
                {
                    session
                        .seen
                        .elicit_ids
                        .insert(tool_id.to_owned(), rid.to_owned());
                }
            }
            return vec![];
        };
        let has_id = f.get("id").is_some_and(|v| !v.is_null());
        if method == "$/cancel_request" {
            return self.withdraw_held(&p["requestId"]);
        }
        if method == "initialize" {
            return self.initialize(id, p).await;
        }
        if !self.ready {
            return if has_id {
                vec![error(id, -32600, "Not initialized")]
            } else {
                vec![]
            };
        }
        if matches!(method, "session/new" | "session/resume" | "session/fork")
            && let Err(why) = validate_initial_options(p)
        {
            return vec![error(id, -32602, why)];
        }
        match method {
            "session/options" => {
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                if !sid.is_empty() {
                    let Some(session) = self.sessions.get(&sid).filter(|s| !s.closed) else {
                        return vec![missing(id, &sid)];
                    };
                    let opts = self.catalog.config_options(&session.selection);
                    return vec![result(id, json!({"configOptions": opts}))];
                }
                let sel = self.catalog.initial(p, ModelSelection::default());
                let opts = self.catalog.config_options(&sel);
                vec![result(id, json!({"configOptions": opts}))]
            }
            "session/set_config_option" => {
                if sid.is_empty() {
                    return vec![error(id, -32602, "Missing sessionId")];
                }
                let Some(config_id) = p["configId"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Missing configId")];
                };
                let Some(val) = p["value"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Expected string option value")];
                };
                let Some(session) = self.sessions.get_mut(&sid).filter(|s| !s.closed) else {
                    return vec![missing(id, &sid)];
                };
                if self.catalog.is_empty() {
                    if config_id == "model" {
                        session.selection.wire = Some(val.to_owned());
                        return vec![result(id, json!({"configOptions": []}))];
                    }
                    return vec![error(id, -32602, "Unknown configId")];
                }
                match self.catalog.select(&session.selection, config_id, val) {
                    Ok(sel) => session.selection = sel,
                    Err(why) => return vec![error(id, -32602, &why)],
                }
                let opts = self.catalog.config_options(&session.selection);
                vec![result(id, json!({"configOptions": opts}))]
            }
            "session/new" => {
                let declared: Vec<Value> = p["mcpServers"]
                    .as_array()
                    .map(|s| s.to_vec())
                    .unwrap_or_default();
                if !self.bootstrapped {
                    if !declared.is_empty() {
                        if self.registry.is_none() {
                            return vec![error(id, -32602, "mcpServers need a managed profile")];
                        }
                        if let Err(e) = self.sync_declarations(&declared).await {
                            return vec![error(id, -32603, &e)];
                        }
                    }
                    if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                        return reply;
                    }
                } else if !declared.is_empty() {
                    if !self.server_mode {
                        return vec![error(
                            id,
                            -32602,
                            "mcpServers are accepted only on the first session/new",
                        )];
                    }
                    if let Err(e) = self.sync_declarations(&declared).await {
                        return vec![error(id, -32603, &e)];
                    }
                }
                let sel = self.catalog.initial(p, ModelSelection::default());
                let Ok(mut params) = lifecycle::start(p, self.agent_script.as_ref()) else {
                    return vec![error(id, -32602, "Invalid session start")];
                };
                if let Some(wire) = &sel.wire
                    && params.get("requestedModel").is_some()
                {
                    params["requestedModel"] = json!(wire);
                }
                match self.call("StartCascade", params).await {
                    Ok(v) => {
                        let Some(new_sid) = v["cascadeId"].as_str().map(str::to_owned) else {
                            return vec![error(id, -32603, "No cascade id returned")];
                        };
                        let mut seen = project::Seen::default();
                        seen.cursors = true;
                        seen.rewind = self.client_rewind;
                        let session = Session {
                            selection: sel,
                            system_prompt_append: lifecycle::extract_system_prompt_append(p),
                            seen,
                            ..Default::default()
                        };
                        let mut body = json!({"sessionId": new_sid});
                        self.attach_setup_surface(&mut body, &session, true);
                        self.sessions.insert(new_sid.clone(), session);
                        self.open_stream(&new_sid);
                        let mut out = vec![result(id, body)];
                        self.emit_account_snapshots(&mut out).await;
                        out
                    }
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/prompt" => {
                let Ok(request) = lifecycle::prompt(&sid, p) else {
                    return vec![error(id, -32602, "Expected a nonempty text prompt")];
                };
                let Some(session) = self
                    .sessions
                    .get_mut(&sid)
                    .filter(|s| !s.closed && !s.closing)
                else {
                    return vec![missing(id, &sid)];
                };
                let target = match steering_request(p) {
                    Ok(target) => target,
                    Err(reason) => return vec![error(id, -32602, reason)],
                };
                let prompt = Submission {
                    id,
                    request,
                    model: p["model"].as_str().map(str::to_owned),
                };
                match target {
                    Some(target) if session.seen.steerable(target) => {
                        self.submit(&sid, prompt, true).await
                    }
                    Some(_) => vec![error(
                        prompt.id,
                        -32000,
                        "No matching primary prompt for steering",
                    )],
                    None => {
                        session.held.push_back(prompt);
                        let mut out = self.withdraw_questions(&sid);
                        out.extend(self.next_prompt(&sid).await);
                        out
                    }
                }
            }
            "session/list" => {
                let archive_filter = match p.get("archived").and_then(Value::as_str) {
                    None | Some("exclude") => "exclude",
                    Some("include") => "include",
                    Some("only") => "only",
                    Some(_) => return vec![error(id, -32602, "Invalid archived filter")],
                };
                let offset = match p.get("cursor").filter(|v| !v.is_null()) {
                    None => 0_usize,
                    Some(v) => {
                        let Some(raw) = v.as_str() else {
                            return vec![error(id, -32602, "Invalid cursor")];
                        };
                        let Some(num) = raw
                            .strip_prefix("offset:")
                            .and_then(|s| s.parse::<usize>().ok())
                            .filter(|n| *n > 0)
                        else {
                            return vec![error(id, -32602, &format!("invalid cursor: {raw}"))];
                        };
                        num
                    }
                };
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                match self
                    .call("GetAllCascadeTrajectories", lifecycle::list())
                    .await
                {
                    Ok(v) => {
                        let mut rows: Vec<(Option<String>, Value)> = Vec::new();
                        if let Some(map) = v["trajectorySummaries"].as_object() {
                            for (key, summary) in map {
                                let is_archived = summary
                                    .pointer("/annotations/archived")
                                    .and_then(Value::as_bool)
                                    .unwrap_or(false);
                                let keep = match archive_filter {
                                    "exclude" => !is_archived,
                                    "include" => true,
                                    "only" => is_archived,
                                    _ => false,
                                };
                                if !keep {
                                    continue;
                                }
                                let Some(row) = session_info(key, summary) else {
                                    continue;
                                };
                                if let Some(filter) = p["cwd"].as_str().filter(|c| !c.is_empty())
                                    && row["cwd"].as_str() != Some(filter)
                                {
                                    continue;
                                }
                                let activity = row["updatedAt"].as_str().and_then(activity_key);
                                rows.push((activity, row));
                            }
                        }
                        rows.sort_by(|a, b| b.0.cmp(&a.0));
                        let total = rows.len();
                        if offset > 0 && offset >= total {
                            let raw = p["cursor"].as_str().unwrap_or_default();
                            return vec![error(id, -32602, &format!("invalid cursor: {raw}"))];
                        }
                        let page: Vec<Value> = rows
                            .into_iter()
                            .skip(offset)
                            .take(LIST_PAGE_SIZE)
                            .map(|(_, row)| row)
                            .collect();
                        let mut body = json!({"sessions": page});
                        if offset + page.len() < total {
                            body["nextCursor"] = json!(format!("offset:{}", offset + page.len()));
                        }
                        vec![result(id, body)]
                    }
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/resume" => {
                let declared: Vec<Value> = p["mcpServers"]
                    .as_array()
                    .map(|s| s.to_vec())
                    .unwrap_or_default();
                if self.server_mode
                    && !declared.is_empty()
                    && let Err(e) = self.sync_declarations(&declared).await
                {
                    return vec![error(id, -32603, &e)];
                }
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                let Ok(params) = lifecycle::resume(p) else {
                    return vec![error(id, -32602, "Missing sessionId")];
                };
                match self.call("LoadTrajectory", params).await {
                    Ok(_) => {
                        let current = self
                            .sessions
                            .get(&sid)
                            .map(|s| s.selection.clone())
                            .unwrap_or_default();
                        let sel = self.catalog.initial(p, current);
                        let append = lifecycle::extract_system_prompt_append(p);
                        let session = self.sessions.entry(sid.clone()).or_default();
                        session.seen.cursors = true;
                        session.seen.rewind = self.client_rewind;
                        session.closing = false;
                        session.closed = false;
                        session.close_reply = None;
                        session.selection = sel;
                        if append.is_some() {
                            session.system_prompt_append = append;
                        }
                        let mut body = json!({"sessionId": sid});
                        self.attach_setup_surface(&mut body, &self.sessions[&sid], true);
                        let mut out = Vec::new();
                        if p.get("replayFrom").is_some_and(|v| !v.is_null()) {
                            let steps = self
                                .call(
                                    "GetCascadeTrajectorySteps",
                                    lifecycle::trajectory_steps(&sid),
                                )
                                .await
                                .ok()
                                .and_then(|v| v["steps"].as_array().cloned())
                                .unwrap_or_default();
                            out.extend(
                                project::replay_steps(
                                    &sid,
                                    &steps,
                                    self.client_rewind,
                                    self.daemon_dir.as_deref(),
                                )
                                .into_iter()
                                .map(Out::Client),
                            );
                        }
                        self.open_stream(&sid);
                        // vocab-allow: ACP state_update wire value required before the resume response
                        out.push(update(
                            &sid,
                            // vocab-allow: ACP state_update wire value
                            json!({"sessionUpdate":"state_update","state":"idle","background":[]}),
                        ));
                        out.push(result(id, body));
                        self.emit_account_snapshots(&mut out).await;
                        out
                    }
                    Err(_) => vec![missing(id, &sid)],
                }
            }
            "session/fork" => {
                let declared: Vec<Value> = p["mcpServers"]
                    .as_array()
                    .map(|s| s.to_vec())
                    .unwrap_or_default();
                if self.server_mode
                    && !declared.is_empty()
                    && let Err(e) = self.sync_declarations(&declared).await
                {
                    return vec![error(id, -32603, &e)];
                }
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                let Ok(params) = lifecycle::fork(p, self.agent_script.as_ref()) else {
                    return vec![error(id, -32602, "Missing sessionId")];
                };
                match self.call_status("ForkConversation", params).await {
                    Ok((200..300, v)) => {
                        let Some(child) = v["newCascadeId"].as_str().map(str::to_owned) else {
                            return vec![error(id, -32603, "Fork returned no child")];
                        };
                        let (current, src_append) = self
                            .sessions
                            .get(&sid)
                            .map(|s| (s.selection.clone(), s.system_prompt_append.clone()))
                            .unwrap_or_default();
                        let sel = self.catalog.initial(p, current);
                        let mut seen = project::Seen::default();
                        seen.cursors = true;
                        seen.rewind = self.client_rewind;
                        let child_session = Session {
                            selection: sel,
                            system_prompt_append: lifecycle::extract_system_prompt_append(p)
                                .or(src_append),
                            seen,
                            ..Default::default()
                        };
                        let mut body = json!({"sessionId": child});
                        self.attach_setup_surface(&mut body, &child_session, false);
                        self.sessions.insert(child.clone(), child_session);
                        self.open_stream(&child);
                        let mut out = vec![result(id, body)];
                        self.emit_available_commands(&child, &mut out);
                        out
                    }
                    Ok((404, _)) => vec![missing(id, &sid)],
                    Ok((code, _)) => vec![error(id, -32603, &format!("sidecar HTTP {code}"))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/rewind" => {
                if !self.client_rewind {
                    return vec![error(id, -32602, "Rewind was not negotiated")];
                }
                let Ok(params) = lifecycle::rewind(p) else {
                    return vec![error(id, -32602, "Expected a numeric step cursor")];
                };
                let Some(session) = self
                    .sessions
                    .get_mut(&sid)
                    .filter(|s| !s.closed && !s.closing)
                else {
                    return vec![missing(id, &sid)];
                };
                let mut out = session.drop_held();
                let stopping = session.seen.request_cancel()
                    || session.seen.native_running
                    || session.seen.has_open_tools();
                self.abort_interactions(&sid, &mut out).await;
                let rewind = Rewind {
                    id,
                    cursor: p["cursorId"].clone(),
                    params,
                    deadline: Instant::now() + Duration::from_secs(5),
                };
                if !stopping {
                    out.extend(self.apply_rewind(&sid, rewind).await);
                } else if let Err(e) = self
                    .call("CancelCascadeInvocation", lifecycle::close(&sid))
                    .await
                {
                    out.push(error(rewind.id, -32603, &e));
                } else {
                    self.sessions.get_mut(&sid).expect("open session").rewind = Some(rewind);
                }
                out
            }
            "session/cancel" => {
                let mut out = Vec::new();
                let mut armed = false;
                if let Some(session) = self.sessions.get_mut(&sid) {
                    out = session.drop_held();
                    armed = session.seen.request_cancel();
                }
                self.abort_interactions(&sid, &mut out).await;
                if armed {
                    let _ = self
                        .call("CancelCascadeInvocation", lifecycle::cancel_turn(&sid))
                        .await;
                }
                if has_id {
                    out.push(result(id, json!({})));
                }
                out
            }
            "tool_call/cancel" => {
                if sid.is_empty() {
                    return vec![error(id, -32602, "Missing sessionId")];
                }
                let mut indices: Vec<i64> = p["stepIndices"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_i64)
                    .collect();
                if indices.is_empty() {
                    let Some(tool_id) = p["toolCallId"].as_str().filter(|s| !s.is_empty()) else {
                        return vec![error(id, -32602, "Missing toolCallId")];
                    };
                    if let Some(idx) = self
                        .sessions
                        .get(&sid)
                        .and_then(|s| s.seen.tool_indices.get(tool_id).copied())
                    {
                        indices.push(idx);
                    } else if let Ok(v) = self
                        .call(
                            "GetCascadeTrajectorySteps",
                            lifecycle::trajectory_steps(&sid),
                        )
                        .await
                    {
                        for (idx, step) in v["steps"].as_array().into_iter().flatten().enumerate() {
                            if step
                                .pointer("/metadata/toolCall/id")
                                .and_then(Value::as_str)
                                == Some(tool_id)
                            {
                                indices.push(idx as i64);
                            }
                        }
                    }
                    if indices.is_empty() {
                        return vec![error(id, -32602, "Unknown toolCallId")];
                    }
                }
                match self
                    .call(
                        "CancelCascadeSteps",
                        lifecycle::cancel_steps(&sid, &indices),
                    )
                    .await
                {
                    Ok(_) => vec![result(id, json!({}))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "terminal/cancel" => {
                if sid.is_empty() {
                    return vec![error(id, -32602, "Missing sessionId")];
                }
                let Some(tid) = p["terminalId"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Missing terminalId")];
                };
                match self
                    .call("CloseTerminal", lifecycle::close_terminal(tid))
                    .await
                {
                    Ok(_) => vec![result(id, json!({}))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/archive" | "session/unarchive" => {
                if sid.is_empty() {
                    return vec![error(id, -32602, "Missing sessionId")];
                }
                let archive = method == "session/archive";
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                let is_open = self.sessions.get(&sid).is_some_and(|s| !s.closed);
                if !is_open {
                    match self
                        .call_status("GetConversationMetadata", lifecycle::metadata(&sid))
                        .await
                    {
                        Ok((200..300, _)) => {}
                        Ok((404, _)) => return vec![missing(id, &sid)],
                        Ok((code, _)) => {
                            return vec![error(id, -32603, &format!("sidecar HTTP {code}"))];
                        }
                        Err(e) => return vec![error(id, -32603, &e)],
                    }
                }
                let mut prelude = Vec::new();
                if archive && is_open {
                    let mut child_ids = Vec::new();
                    if let Some(session) = self.sessions.get_mut(&sid) {
                        prelude.extend(session.drop_held());
                        child_ids.extend(session.children.keys().cloned());
                        for (_, handle) in session.children.drain() {
                            handle.abort();
                        }
                        session.seen.request_cancel();
                        session.closing = true;
                        session.closed = true;
                        session.close_reply = None;
                    }
                    let _ = self
                        .call("CancelCascadeInvocation", lifecycle::close(&sid))
                        .await;
                    self.abort_interactions(&sid, &mut prelude).await;
                    for conv in child_ids {
                        let _ = self
                            .call("CancelCascadeInvocation", lifecycle::close(&conv))
                            .await;
                    }
                }
                match self
                    .call_status(
                        "UpdateConversationAnnotations",
                        lifecycle::set_archived(&sid, archive),
                    )
                    .await
                {
                    Ok((200..300, _)) => prelude.push(result(id, json!({}))),
                    Ok((404, _)) => prelude.push(missing(id, &sid)),
                    Ok((code, _)) => {
                        prelude.push(error(id, -32603, &format!("sidecar HTTP {code}")));
                    }
                    Err(e) => prelude.push(error(id, -32603, &e)),
                }
                prelude
            }
            "session/close" => {
                let already_settled = self
                    .sessions
                    .get(&sid)
                    .is_none_or(|s| s.seen.settled() && !s.closing);
                let mut prelude = Vec::new();
                let mut child_ids = Vec::new();
                if let Some(session) = self.sessions.get_mut(&sid) {
                    prelude.extend(session.drop_held());
                    child_ids.extend(session.children.keys().cloned());
                    for (_, handle) in session.children.drain() {
                        handle.abort();
                    }
                    prelude.extend(
                        project::child_cancelled(&sid, &mut session.seen)
                            .into_iter()
                            .map(Out::Client),
                    );
                    session.seen.request_cancel();
                    session.closing = true;
                    if !already_settled && session.close_reply.is_none() {
                        // vocab-allow: the ACP close contract requires an idle state_update first
                        // The stream owes the cancelled rows and the idle update
                        // before the close response; a deadline bounds the wait.
                        session.close_reply = Some((
                            id.clone(),
                            Instant::now() + std::time::Duration::from_secs(3),
                        ));
                    }
                }
                let _ = self
                    .call("CancelCascadeInvocation", lifecycle::close(&sid))
                    .await;
                self.abort_interactions(&sid, &mut prelude).await;
                // Cancelling the parent leaves child work running; each child
                // cascade is stopped on its own conversation id.
                for conv in child_ids {
                    let _ = self
                        .call("CancelCascadeInvocation", lifecycle::close(&conv))
                        .await;
                }
                if let Some(session) = self.sessions.get_mut(&sid) {
                    return match &session.close_reply {
                        // Our request: the stream owes the final updates first.
                        Some((pending, _)) if *pending == id => prelude,
                        // A duplicate close while the first waits: answer at once.
                        Some(_) => {
                            prelude.push(result(id, json!({})));
                            prelude
                        }
                        None => {
                            session.closed = true;
                            prelude.push(result(id, json!({})));
                            prelude
                        }
                    };
                }
                prelude.push(result(id, json!({})));
                prelude
            }
            "quota/status" => {
                self.seed_quota().await;
                vec![result(
                    id,
                    self.quota.clone().unwrap_or_else(|| json!({"pools": []})),
                )]
            }
            "auth/status" => {
                if !self.bootstrapped
                    && let Err(why) = self.bootstrap().await
                {
                    let unauth = why.contains("-32000")
                        || why.to_ascii_lowercase().contains("authentication required");
                    let state = if unauth { "unauthenticated" } else { "unknown" };
                    return vec![result(id, json!({"state": state}))];
                }
                match self
                    .call_status("GetAuthStatus", lifecycle::auth_status())
                    .await
                {
                    Ok((200..300, v)) => {
                        let state = match v
                            .pointer("/authResult/hasValidAuth")
                            .and_then(Value::as_bool)
                        {
                            Some(true) => "authenticated",
                            Some(false) => "unauthenticated",
                            None => "unknown",
                        };
                        vec![result(id, json!({"state": state}))]
                    }
                    Ok((401, _)) => vec![result(id, json!({"state": "unauthenticated"}))],
                    Ok((code, _)) => vec![error(id, -32603, &format!("sidecar HTTP {code}"))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/status" => {
                if sid.is_empty() {
                    return vec![error(id, -32602, "Missing sessionId")];
                }
                if let Some(session) = self.sessions.get(&sid)
                    && !session.closed
                {
                    let state_name = if session.seen.settled() {
                        // vocab-allow: ACP state_update wire value
                        "idle"
                    } else {
                        "running"
                    };
                    return vec![result(
                        id,
                        json!({
                            "status": "open",
                            "state": {
                                "sessionUpdate": "state_update",
                                "state": state_name,
                            },
                        }),
                    )];
                }
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                match self
                    .call_status("GetConversationMetadata", lifecycle::metadata(&sid))
                    .await
                {
                    Ok((200..300, _)) => vec![result(id, json!({"status": "saved"}))],
                    Ok((404, _)) => vec![missing(id, &sid)],
                    Ok((code, _)) => vec![error(id, -32603, &format!("sidecar HTTP {code}"))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/set_title" => {
                if sid.is_empty() {
                    return vec![error(id, -32602, "Missing sessionId")];
                }
                let Some(raw_title) = p["title"].as_str() else {
                    return vec![error(id, -32602, "Missing title")];
                };
                let title = match lifecycle::validate_title(raw_title) {
                    Ok(t) => t,
                    Err(why) => return vec![error(id, -32602, why)],
                };
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                let is_open = self.sessions.get(&sid).is_some_and(|s| !s.closed);
                if !is_open {
                    match self
                        .call_status("GetConversationMetadata", lifecycle::metadata(&sid))
                        .await
                    {
                        Ok((200..300, _)) => {}
                        Ok((404, _)) => return vec![missing(id, &sid)],
                        Ok((code, _)) => {
                            return vec![error(id, -32603, &format!("sidecar HTTP {code}"))];
                        }
                        Err(e) => return vec![error(id, -32603, &e)],
                    }
                }
                match self
                    .call_status(
                        "UpdateConversationAnnotations",
                        lifecycle::set_title(&sid, &title),
                    )
                    .await
                {
                    Ok((200..300, _)) => {
                        let mut out = Vec::new();
                        if is_open {
                            out.push(update(
                                &sid,
                                json!({
                                    "sessionUpdate": "session_info_update",
                                    "title": title,
                                }),
                            ));
                        }
                        out.push(result(id, json!({"title": title})));
                        out
                    }
                    Ok((404, _)) => vec![missing(id, &sid)],
                    Ok((code, _)) => vec![error(id, -32603, &format!("sidecar HTTP {code}"))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/delete" => {
                if sid.is_empty() {
                    return vec![error(id, -32602, "Missing sessionId")];
                }
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                let mut prelude = Vec::new();
                let mut child_ids = Vec::new();
                if let Some(session) = self.sessions.get_mut(&sid) {
                    prelude.extend(session.drop_held());
                    child_ids.extend(session.children.keys().cloned());
                    for (_, handle) in session.children.drain() {
                        handle.abort();
                    }
                    session.seen.request_cancel();
                    session.closing = true;
                    session.closed = true;
                    session.close_reply = None;
                }
                if self.sessions.contains_key(&sid) {
                    let _ = self
                        .call("CancelCascadeInvocation", lifecycle::close(&sid))
                        .await;
                    self.abort_interactions(&sid, &mut prelude).await;
                    for conv in child_ids {
                        let _ = self
                            .call("CancelCascadeInvocation", lifecycle::close(&conv))
                            .await;
                    }
                }
                let primary = self
                    .call_status("DeleteCascadeTrajectory", lifecycle::delete(&sid))
                    .await;
                let _ = self
                    .call_status("JetboxDeleteSummary", lifecycle::delete(&sid))
                    .await;
                match primary {
                    Ok((200..300, _)) => {
                        self.sessions.remove(&sid);
                        prelude.push(result(id, json!({})));
                    }
                    Ok((404, v)) if v.get("code").and_then(Value::as_str) == Some("not_found") => {
                        self.sessions.remove(&sid);
                        prelude.push(result(id, json!({})));
                    }
                    Ok((code, _)) => {
                        prelude.push(error(id, -32603, &format!("sidecar HTTP {code}")));
                    }
                    Err(e) => prelude.push(error(id, -32603, &e)),
                }
                prelude
            }
            _ => vec![error(id, -32601, "Method not found")],
        }
    }

    /// Open the agent-state stream once per session. Frames arrive on `updates`.
    fn open_stream(&mut self, sid: &str) {
        let Some(session) = self.sessions.get_mut(sid) else {
            return;
        };
        if session.streaming {
            return;
        }
        session.seen.daemon_dir.clone_from(&self.daemon_dir);
        session.streaming = true;
        let Some(host) = self.host.clone() else {
            return;
        };
        let path = lifecycle::rpc("StreamAgentStateUpdates");
        let payload = lifecycle::stream(sid);
        let tx = self.updates.clone();
        let sid = sid.to_owned();
        tokio::spawn(async move {
            let Ok(mut stream) = host.stream(&path, &payload).await else {
                return;
            };
            while let Some(frame) = stream.recv().await {
                if tx.send(json!({"sid": sid, "frame": frame})).is_err() {
                    return;
                }
            }
        });
    }

    /// Follow a subagent conversation on the same listener; its rows land on
    /// the parent session. The stream ends when the child is fully quiet.
    fn open_child_stream(&mut self, sid: &str, conv: &str) {
        let Some(session) = self.sessions.get_mut(sid) else {
            return;
        };
        if session.children.contains_key(conv) {
            return;
        }
        let Some(host) = self.host.clone() else {
            return;
        };
        let path = lifecycle::rpc("StreamAgentStateUpdates");
        let payload = lifecycle::stream(conv);
        let tx = self.updates.clone();
        let parent = sid.to_owned();
        let child = conv.to_owned();
        let handle = tokio::spawn(async move {
            let Ok(mut stream) = host.stream(&path, &payload).await else {
                return;
            };
            while let Some(frame) = stream.recv().await {
                let done = frame["update"]["status"].as_str() == Some("CASCADE_RUN_STATUS_IDLE")
                    && frame["update"]["fullyIdle"].as_bool() == Some(true);
                if tx
                    .send(json!({"sid": parent, "child": child, "frame": frame}))
                    .is_err()
                {
                    return;
                }
                if done {
                    // Quiescence, not EOF: later prompts of the same child keep
                    // arriving on this subscription until the session closes.
                    let _ = tx.send(json!({"sid": parent, "child": child, "settled": true}));
                }
            }
        });
        session.children.insert(conv.to_owned(), handle);
    }

    async fn project(&mut self, envelope: Value) -> Vec<Out> {
        let Some(sid) = envelope["sid"].as_str().map(str::to_owned) else {
            return vec![];
        };
        let child = envelope.get("child").is_some();
        let Some(session) = self.sessions.get_mut(&sid) else {
            return vec![];
        };
        if session.closed || (session.closing && session.seen.settled()) {
            return Self::flush_close(session);
        }
        let updates = if envelope.get("settled").is_some() {
            if session.closing {
                return vec![];
            }
            let conv = envelope["child"].as_str().unwrap_or_default();
            project::child_settled(&sid, conv, &mut session.seen)
        } else if child {
            project::reactive_child(&sid, &envelope["frame"], &mut session.seen)
        } else {
            project::reactive(&sid, &envelope["frame"], &mut session.seen)
        };
        let mut out: Vec<Out> = updates
            .into_iter()
            .map(|mut frame| {
                let body = &mut frame["params"]["update"];
                // Releasing a question for the host is not a user abort.
                if session.question.is_some() && body["stopReason"] == "cancelled" {
                    body["stopReason"] = json!("end_turn");
                }
                if body["sessionUpdate"] == "token_usage"
                    && let Some(model) = body["model"]
                        .as_str()
                        .and_then(|wire| self.catalog.model_id(wire))
                {
                    body["model"] = json!(model);
                }
                Out::Client(frame)
            })
            .collect();
        if session.closing && session.seen.settled() {
            out.extend(Self::flush_close(session));
        }
        let completed = std::mem::take(&mut session.seen.completed_elicits);
        let closing = session.closing;
        let children = std::mem::take(&mut session.seen.new_children);
        let interactions = std::mem::take(&mut session.seen.interactions);
        if !closing {
            out.extend(
                children.iter().map(|conv| {
                    Out::Client(project::child_announcement(&sid, conv, &session.seen))
                }),
            );
            for conv in &children {
                self.open_child_stream(&sid, conv);
            }
            for elicit in completed {
                out.push(Out::Client(
                    json!({"jsonrpc":"2.0","method":"elicitation/complete","params":{"elicitationId":elicit}}),
                ));
            }
        }
        for parked in interactions {
            match parked.kind.as_str() {
                "askQuestion" => {
                    // Cancel the question and its prompt: the donor tends to
                    // start a fresh one after a cancelled question.
                    let _ = self
                        .call(
                            "HandleCascadeUserInteraction",
                            lifecycle::answer(&parked, &Value::Null),
                        )
                        .await;
                    if parked.parent {
                        if let Some(session) = self.sessions.get_mut(&sid) {
                            session.seen.request_cancel();
                            if parked.schema.is_some()
                                && session.held.is_empty()
                                && !session.closing
                            {
                                if !self.elicit_text && self.client_form {
                                    session.question = Some(parked);
                                } else {
                                    out.push(update(&sid, json!({
                                        "sessionUpdate":"agent_message_chunk",
                                        "messageId":format!("q{}", parked.step_index),
                                        "content":{"type":"text","text":project::elicitation_text(&parked)}
                                    })));
                                }
                            }
                        }
                        let _ = self
                            .call("CancelCascadeInvocation", lifecycle::cancel_turn(&sid))
                            .await;
                    } else {
                        let _ = self
                            .call(
                                "CancelCascadeInvocation",
                                lifecycle::close(&parked.cascade_id),
                            )
                            .await;
                    }
                    continue;
                }
                "elicitation" => {
                    self.forward_elicitation(&sid, parked, &mut out).await;
                    continue;
                }
                _ if self.request_permissions => {
                    self.interaction_seq += 1;
                    let rid = format!("p{}", self.interaction_seq);
                    let params = json!({
                        "sessionId":sid,"title":parked.tool["title"],
                        "subject":{"type":"tool_call","toolCall":parked.tool},
                        "options":[
                            {"optionId":"allow","kind":"allow_once","name":"Allow once"},
                            {"optionId":"deny","kind":"reject_once","name":"Deny once"}
                        ]
                    });
                    out.push(Out::Client(crate::acp::request(
                        json!(rid),
                        "session/request_permission",
                        params,
                    )));
                    self.pending_interactions.insert(rid, (sid.clone(), parked));
                    continue;
                }
                _ => {}
            }
            let parent_park = parked.parent;
            // Standalone adapter without the catalog responder.
            let answered = self
                .call(
                    "HandleCascadeUserInteraction",
                    lifecycle::answer(&parked, &crate::acp::permission(Some("allow"))),
                )
                .await
                .is_ok();
            if answered
                && parent_park
                && let Some(session) = self.sessions.get_mut(&sid)
                && session.seen.blocked
                && !session.seen.settled()
                && !session.closing
            {
                session.seen.blocked = false;
                out.push(update(
                    &sid,
                    json!({"sessionUpdate":"state_update","state":"running","background":project::background(&session.seen)}),
                ));
            }
        }
        if let Some(session) = self.sessions.get_mut(&sid)
            && !session.seen.active()
            && !session.seen.native_running
            && !session.seen.has_open_tools()
            && let Some(rewind) = session.rewind.take()
        {
            out.extend(self.apply_rewind(&sid, rewind).await);
        }
        if let Some(session) = self.sessions.get_mut(&sid)
            && session.seen.settled()
            && !session.seen.native_running
            && let Some(question) = session.question.take()
        {
            out.extend(self.withdraw_questions(&sid));
            self.forward_elicitation(&sid, question, &mut out).await;
        }
        out.extend(self.next_prompt(&sid).await);
        out
    }

    /// Cancel an elicitation park and render it as text (the default), or
    /// forward it to the client when the target opted in and the client can
    /// display that mode.
    async fn forward_elicitation(
        &mut self,
        sid: &str,
        parked: project::PendingInteraction,
        out: &mut Vec<Out>,
    ) {
        let url_mode = parked.url.is_some();
        let capable = if url_mode {
            self.client_url
        } else {
            self.client_form
        };
        if self.elicit_text || !capable {
            if parked.parent {
                out.push(update(
                    sid,
                    json!({
                        "sessionUpdate": "agent_message_chunk",
                        "messageId": format!("q{}", parked.step_index),
                        "content": {"type": "text", "text": project::elicitation_text(&parked)},
                    }),
                ));
            }
            let _ = self
                .call(
                    "HandleCascadeUserInteraction",
                    lifecycle::answer(&parked, &Value::Null),
                )
                .await;
            return;
        }
        self.interaction_seq += 1;
        let rid = format!("e{}", self.interaction_seq);
        let mut request = json!({
            "message": parked.message.clone().unwrap_or_default(),
            "mode": if url_mode {"url"} else {"form"},
            "sessionId": sid,
        });
        if parked.kind == "askQuestion" {
            request["toolCallId"] = parked.tool["toolCallId"].clone();
        }
        if url_mode {
            request["url"] = json!(parked.url);
            request["elicitationId"] = json!(rid);
        } else {
            request["requestedSchema"] = parked
                .schema
                .clone()
                .unwrap_or_else(|| json!({"type": "object", "properties": {}}));
        }
        out.push(Out::Client(
            json!({"jsonrpc":"2.0","id":rid,"method":"elicitation/create","params":request}),
        ));
        self.pending_interactions
            .insert(rid, (sid.to_owned(), parked));
    }

    /// A newer prompt supersedes an unanswered question. Its native step has
    /// already ended, so withdraw only the host request, not the step again.
    fn withdraw_questions(&mut self, sid: &str) -> Vec<Out> {
        if let Some(session) = self.sessions.get_mut(sid) {
            session.question = None;
            session.answer = None;
        }
        let mut out = Vec::new();
        self.pending_interactions.retain(|id, (owner, p)| {
            if owner == sid && p.kind == "askQuestion" {
                out.push(Out::Client(crate::acp::cancel(id.clone())));
                return false;
            }
            true
        });
        out
    }

    /// Withdraw outstanding interactions when their session's work is cancelled:
    /// the client request is withdrawn and the donor park is released.
    async fn abort_interactions(&mut self, sid: &str, out: &mut Vec<Out>) {
        out.extend(self.withdraw_questions(sid));
        if let Some(session) = self.sessions.get_mut(sid) {
            session.seen.elicit_ids.clear();
        }
        let rids: Vec<String> = self
            .pending_interactions
            .iter()
            .filter(|(_, (session, _))| session == sid)
            .map(|(rid, _)| rid.clone())
            .collect();
        for rid in rids {
            if let Some((_, parked)) = self.pending_interactions.remove(&rid) {
                out.push(Out::Client(crate::acp::cancel(rid)));
                let _ = self
                    .call(
                        "HandleCascadeUserInteraction",
                        lifecycle::answer(&parked, &Value::Null),
                    )
                    .await;
            }
        }
    }

    /// Answer a waiting close request; the session is silent from here on.
    fn flush_close(session: &mut Session) -> Vec<Out> {
        match session.close_reply.take() {
            Some((id, _)) => {
                session.closed = true;
                vec![result(id, json!({}))]
            }
            None => vec![],
        }
    }

    fn next_stop_deadline(&self) -> Option<Instant> {
        self.sessions
            .values()
            .filter_map(|s| {
                s.close_reply
                    .as_ref()
                    .map(|(_, d)| *d)
                    .or_else(|| s.rewind.as_ref().map(|r| r.deadline))
            })
            .min()
    }

    fn expire_stops(&mut self, now: Instant) -> Vec<Out> {
        let mut out = Vec::new();
        for session in self.sessions.values_mut() {
            if session.rewind.as_ref().is_some_and(|r| r.deadline <= now) {
                let rewind = session.rewind.take().unwrap();
                out.push(error(
                    rewind.id,
                    -32603,
                    "Native work did not stop before rewind",
                ));
                out.extend(session.drop_held());
            }
            if session.close_reply.as_ref().is_some_and(|(_, d)| *d <= now) {
                let (id, _) = session.close_reply.take().unwrap();
                session.closed = true;
                out.push(result(id, json!({})));
            }
        }
        out
    }
}

async fn serve(
    mut acp: crate::acp::Adapter,
    parsed: &profile::ParsedArgs,
    mcp_expected: Vec<String>,
) -> io::Result<()> {
    let program = parsed.program.as_str();
    let profile = &parsed.profile;
    let home_overlay = parsed.home_overlay;
    let agent_name = parsed.agent_name.clone();
    let mcp_wait = Duration::from_millis(parsed.mcp_ready_wait_ms);
    let bootstrap_timeout = Duration::from_millis(parsed.bootstrap_timeout_ms);
    let mut launch_args = parsed.donor_args.clone();
    let overlay = if home_overlay {
        Some(profile::HomeOverlay::prepare(profile)?)
    } else {
        None
    };
    let prepared = profile::prepare(profile)?;
    let profile_registry = prepared
        .as_ref()
        .map(|(_, dir)| profile::Registry::new(dir, profile));
    let active_registry = overlay
        .as_ref()
        .map(profile::HomeOverlay::registry)
        .or(profile_registry);
    let daemon_dir = overlay.as_ref().map(|o| o.daemon_dir().to_path_buf());
    let daemon_info = overlay.as_ref().map(|o| o.daemon_info_path().to_path_buf());
    if let Some((flag, dir)) = prepared {
        if launch_args
            .iter()
            .any(|a| a == &flag || a.starts_with(&format!("{flag}=")))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("donor args already contain {flag}; remove it when using managed profile"),
            ));
        }
        launch_args.push(flag);
        launch_args.push(dir.to_string_lossy().into_owned());
    }
    let spec: SidecarRpcSpec = serde_json::from_value(json!({
        "token_env": "ANTIGRAVITY_SERVER_CSRF_TOKEN",
        "token_header": "x-antigravity-csrf-token",
        "headers": {"Connect-Protocol-Version": "1"},
    }))
    .map_err(|e| io::Error::other(e.to_string()))?;
    let mut config = crate::AcpAgentConfig::new(program);
    let host = SidecarClient::prepare(&mut config, spec);
    let mut command = Command::new(program);
    // The donor's worker, language server and MCP servers join this group, so
    // teardown can signal all of them, not just the frontend.
    #[cfg(unix)]
    command.process_group(0);
    command.args(&launch_args).envs(config.environment());
    if let Some(ov) = &overlay {
        command.env("HOME", ov.home_dir());
    }
    command
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true);
    let mut child = command.spawn()?;
    let root_pid = child.id().unwrap_or(0);
    // Lives until `serve` returns; its drop covers members left after the
    // clean path and every early error return.
    #[cfg(unix)]
    let _donor_group = crate::group::Group::new(&child);
    let mut donor_out = BufReader::new(child.stdout.take().unwrap()).lines();
    let donor_in = child.stdin.take().unwrap();
    let (donor_tx, donor_replies) = mpsc::unbounded_channel();

    host.pid_slot()
        .store(root_pid, std::sync::atomic::Ordering::Release);

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut bridge = Bridge {
        ready: false,
        server_mode: home_overlay,
        daemon_dir,
        daemon_info,
        agent_name,
        agent_script: None,
        catalog: ModelCatalog::default(),
        host: Some(host),
        sessions: HashMap::new(),
        quota: None,
        client_auth_status: false,
        client_quota: false,
        client_rewind: false,
        updates: tx,
        elicit_text: false,
        client_form: false,
        client_url: false,
        request_permissions: false,
        pending_interactions: HashMap::new(),
        interaction_seq: 0,
        mcp_expected,
        mcp_wait,
        gated: false,
        donor_in: Some(Arc::new(tokio::sync::Mutex::new(donor_in))),
        donor_replies,
        bootstrapped: false,
        bootstrap_timeout,
        listener_until: None,
        registry: active_registry,
    };
    // Forward donor replies (the bootstrap's) to the bridge and discard
    // anything else, so the pipe cannot fill.
    tokio::spawn(async move {
        while let Ok(Some(line)) = donor_out.next_line().await {
            let Ok(frame) = serde_json::from_str::<Value>(&line) else {
                continue;
            };
            if frame.get("method").is_none()
                && frame.get("id").is_some()
                && donor_tx.send(frame).is_err()
            {
                return;
            }
        }
    });
    loop {
        let deadline = bridge.next_stop_deadline();
        let frames = tokio::select! {
            line = acp.next() => {
                let Some(frame) = line? else { break };
                bridge.client(frame).await
            }
            envelope = rx.recv() => {
                let Some(envelope) = envelope else { break };
                bridge.project(envelope).await
            }
            () = async {
                match deadline {
                    // no-poll: one deadline per pending close or rewind
                    Some(d) => sleep_until(d).await,
                    None => std::future::pending().await,
                }
            } => bridge.expire_stops(Instant::now()),
        };
        for out in frames {
            let Out::Client(v) = out;
            acp.emit(v)?;
        }
    }
    bridge.close_donor();
    // Clean exit: the frontend gets a moment to leave on stdin EOF, then the
    // leader is killed and whatever remains in the group is terminated.
    let _ = tokio::time::timeout(Duration::from_secs(2), child.wait()).await;
    let _ = child.kill().await;
    Ok(())
}

pub(super) async fn run(args: &[String]) -> Result<(), String> {
    let parsed = profile::parse_args(args)?;
    let mcp_expected = profile::registry_names(&parsed.profile, parsed.home_overlay)
        .map_err(|e| format!("cascade MCP registry: {e}"))?;
    crate::acp::Adapter::serve(|acp| serve(acp, &parsed, mcp_expected))
        .await
        .map_err(|e| format!("cascade transport: {e}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_paths_decode_escapes_and_keep_plus_literal() {
        assert_eq!(
            local_path("file:///work%20two").as_deref(),
            Some("/work two")
        );
        assert_eq!(local_path("file:///a+b").as_deref(), Some("/a+b"));
        assert_eq!(local_path("/native/path").as_deref(), Some("/native/path"));
        assert_eq!(local_path("file://host/remote"), None);
        assert_eq!(local_path("relative/path"), None);
        assert_eq!(local_path("file:///bad%zz").as_deref(), Some("/bad%zz"));
    }

    #[test]
    fn summaries_map_title_roots_and_times_in_preference_order() {
        let summary = json!({
            "trajectoryId": "not-the-session-id",
            "summary": "first prompt preview",
            "annotations": {"title": "curated"},
            "workspaces": [
                {"workspaceFolderAbsoluteUri": "file:///work%20two"},
                {"workspaceFolderAbsoluteUri": "file:///work"},
            ],
            "createdTime": "2026-12-23T03:46:04.210382191Z",
        });
        let row = session_info("key-1", &summary).unwrap();
        assert_eq!(row["sessionId"], "key-1");
        assert_eq!(row["title"], "curated");
        assert_eq!(row["cwd"], "/work two");
        assert_eq!(row["additionalDirectories"], json!(["/work"]));
        assert_eq!(row["updatedAt"], "2026-12-23T03:46:04.210382191Z");

        let fallback = json!({
            "summary": "  ",
            "trajectoryMetadata": {"workspaceUris": ["file:///w"], "createdAt": "2026-01-01T00:00:00Z"},
        });
        let row = session_info("key-2", &fallback).unwrap();
        assert!(row.get("title").is_none());
        assert_eq!(row["cwd"], "/w");
        assert_eq!(row["updatedAt"], "2026-01-01T00:00:00Z");
        assert!(row.get("additionalDirectories").is_none());

        assert!(session_info("key-3", &json!({"summary": "no roots"})).is_none());
    }

    #[test]
    fn activity_ordering_pads_fractional_seconds() {
        let a = activity_key("2026-12-23T01:25:05.9Z").unwrap();
        let b = activity_key("2026-12-23T01:25:05.10Z").unwrap();
        assert!(a > b);
        assert!(activity_key("2026-12-23T01:25:05Z").unwrap() < b);
        assert_eq!(activity_key("not a time"), None);
    }
}
