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
use std::{collections::HashMap, io, process::Stdio, sync::Arc, time::Duration};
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

    fn default_selection(&self) -> Option<(String, Option<String>, String)> {
        if let Some(def) = self.default_wire.as_deref() {
            for base in &self.models {
                if let Some(v) = base.variants.iter().find(|v| v.wire_model == def) {
                    return Some((base.id.clone(), v.effort.clone(), v.wire_model.clone()));
                }
            }
        }
        let base = self.models.first()?;
        let v = self.pick_variant(base, None)?;
        Some((base.id.clone(), v.effort.clone(), v.wire_model.clone()))
    }

    fn resolve(
        &self,
        requested_model: Option<&str>,
        requested_effort: Option<&str>,
    ) -> Result<Option<(String, Option<String>, String)>, String> {
        if self.models.is_empty() {
            return Ok(None);
        }
        let Some(req) = requested_model.filter(|m| !m.is_empty()) else {
            let (base_id, def_effort, _) = self
                .default_selection()
                .ok_or_else(|| "No models in catalog".to_owned())?;
            let base = self
                .models
                .iter()
                .find(|m| m.id == base_id)
                .ok_or_else(|| "Unknown default model".to_owned())?;
            let chosen = if requested_effort.is_some() {
                self.pick_variant(base, requested_effort)
                    .ok_or_else(|| format!("Unsupported thought_level for {base_id}"))?
            } else {
                self.pick_variant(base, def_effort.as_deref())
                    .ok_or_else(|| "No model variant".to_owned())?
            };
            return Ok(Some((
                base.id.clone(),
                chosen.effort.clone(),
                chosen.wire_model.clone(),
            )));
        };
        if let Some(base) = self.models.iter().find(|m| m.id == req) {
            let v = self
                .pick_variant(base, requested_effort)
                .or_else(|| {
                    // When switching models, clamp a previous model's effort if unsupported.
                    self.pick_variant(base, None)
                })
                .ok_or_else(|| format!("No variant for model {req}"))?;
            if let Some(explicit) = requested_effort
                && v.effort.as_deref() != Some(explicit)
                && base.variants.iter().any(|cand| cand.effort.is_some())
            {
                return Err(format!("Unsupported thought_level {explicit:?} for {req}"));
            }
            return Ok(Some((
                base.id.clone(),
                v.effort.clone(),
                v.wire_model.clone(),
            )));
        }
        for base in &self.models {
            if let Some(v) = base
                .variants
                .iter()
                .find(|v| v.raw_id == req || v.wire_model == req)
            {
                let chosen = if let Some(explicit) = requested_effort {
                    self.pick_variant(base, Some(explicit))
                        .ok_or_else(|| format!("Unsupported thought_level {explicit:?}"))?
                } else {
                    v
                };
                return Ok(Some((
                    base.id.clone(),
                    chosen.effort.clone(),
                    chosen.wire_model.clone(),
                )));
            }
        }
        Err(format!("Unknown model {req:?}"))
    }

    fn config_options(&self, base_id: &str, effort: Option<&str>) -> Vec<Value> {
        if self.models.is_empty() {
            return Vec::new();
        }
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
                let current = effort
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

fn requested_setup_options(p: &Value) -> (Option<String>, Option<String>) {
    let mut model = p["model"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let mut effort = None;
    if let Some(list) = p["configOptions"].as_array() {
        for item in list {
            let id = item["configId"]
                .as_str()
                .or_else(|| item["category"].as_str());
            let val = item["value"].as_str().filter(|s| !s.is_empty());
            match (id, val) {
                (Some("model"), Some(v)) if model.is_none() => model = Some(v.to_owned()),
                (Some("thought_level"), Some(v)) => effort = Some(v.to_owned()),
                _ => {}
            }
        }
    } else if let Some(map) = p["configOptions"].as_object() {
        if model.is_none()
            && let Some(v) = map
                .get("model")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
        {
            model = Some(v.to_owned());
        }
        if let Some(v) = map
            .get("thought_level")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
        {
            effort = Some(v.to_owned());
        }
    }
    (model, effort)
}

#[derive(Default)]
struct Session {
    model: Option<String>,
    base_model: Option<String>,
    thought_level: Option<String>,
    system_prompt_append: Option<String>,
    seen: project::Seen,
    streaming: bool,
    closing: bool,
    /// Set once the close reply went out; the session then stays silent.
    closed: bool,
    /// The close request waiting for cancellation to settle on the stream.
    close_reply: Option<(Value, Instant)>,
    /// Followed subagent conversations; aborted when the session closes.
    children: HashMap<String, tokio::task::JoinHandle<()>>,
}

struct Bridge {
    ready: bool,
    server_mode: bool,
    daemon_dir: Option<std::path::PathBuf>,
    daemon_info: Option<std::path::PathBuf>,
    agent_name: Option<String>,
    agent_script: Option<Value>,
    agent_script_checked: bool,
    catalog: ModelCatalog,
    host: Option<Arc<SidecarClient>>,
    sessions: HashMap<String, Session>,
    quota: Option<Value>,
    client_auth_status: bool,
    client_quota: bool,
    updates: mpsc::UnboundedSender<Value>,
    /// Default: render elicitation parks as text and cancel them; forwarding
    /// is a per-target opt-in.
    elicit_text: bool,
    client_form: bool,
    client_url: bool,
    /// Outstanding elicitation/create requests, by request id, with their session.
    pending_elicits: HashMap<String, (String, project::PendingInteraction)>,
    elicit_seq: u64,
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
            self.bootstrapped = true;
            self.load_catalog_and_agent().await;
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
        if !self.agent_script_checked {
            self.agent_script_checked = true;
            if let Some(wanted) = self.agent_name.clone()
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
        if let Some(base_id) = session.base_model.as_deref() {
            let opts = self
                .catalog
                .config_options(base_id, session.thought_level.as_deref());
            if !opts.is_empty() {
                body["configOptions"] = Value::Array(opts);
            }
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

    fn configure_session_model(
        &self,
        p: &Value,
        fallback_base: Option<&str>,
        fallback_effort: Option<&str>,
        fallback_wire: Option<&str>,
    ) -> Result<ModelSelection, String> {
        let (req_model, req_effort) = requested_setup_options(p);
        if self.catalog.is_empty() {
            let wire = req_model.or_else(|| fallback_wire.map(str::to_owned));
            return Ok(ModelSelection {
                base: None,
                effort: None,
                wire,
            });
        }
        let chosen = self.catalog.resolve(
            req_model.as_deref().or(fallback_base),
            req_effort.as_deref().or(fallback_effort),
        )?;
        Ok(match chosen {
            Some((base, effort, wire)) => ModelSelection {
                base: Some(base),
                effort,
                wire: Some(wire),
            },
            None => ModelSelection::default(),
        })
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
            // A response to a forwarded elicitation goes back to the donor.
            if let Some(rid) = id.as_str()
                && let Some((_, parked)) = self.pending_elicits.remove(rid)
            {
                let (action, content) = match f.get("result") {
                    Some(r) => (
                        r["action"].as_str().unwrap_or("cancel").to_owned(),
                        r.get("content").cloned(),
                    ),
                    None => ("cancel".to_owned(), None),
                };
                let _ = self
                    .call(
                        "HandleCascadeUserInteraction",
                        lifecycle::elicitation_answer(&parked, &action, content.as_ref()),
                    )
                    .await;
            }
            return vec![];
        };
        let has_id = f.get("id").is_some_and(|v| !v.is_null());
        if method == "$/cancel_request" {
            return vec![];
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
        match method {
            "session/options" => {
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                if !sid.is_empty() {
                    let Some(session) = self.sessions.get(&sid).filter(|s| !s.closed) else {
                        return vec![missing(id, &sid)];
                    };
                    let opts = session
                        .base_model
                        .as_deref()
                        .map(|b| {
                            self.catalog
                                .config_options(b, session.thought_level.as_deref())
                        })
                        .unwrap_or_default();
                    return vec![result(id, json!({"configOptions": opts}))];
                }
                let sel = match self.configure_session_model(p, None, None, None) {
                    Ok(v) => v,
                    Err(why) => return vec![error(id, -32602, &why)],
                };
                let opts = sel
                    .base
                    .as_deref()
                    .map(|b| self.catalog.config_options(b, sel.effort.as_deref()))
                    .unwrap_or_default();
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
                if !self.sessions.get(&sid).is_some_and(|s| !s.closed) {
                    return vec![missing(id, &sid)];
                }
                if self.catalog.is_empty() {
                    if config_id == "model"
                        && let Some(session) = self.sessions.get_mut(&sid)
                    {
                        session.model = Some(val.to_owned());
                        return vec![result(id, json!({"configOptions": []}))];
                    }
                    return vec![error(id, -32602, "Unknown configId")];
                }
                let (cur_base, cur_effort) = {
                    let s = &self.sessions[&sid];
                    (s.base_model.clone(), s.thought_level.clone())
                };
                let resolved = match config_id {
                    "model" => self.catalog.resolve(Some(val), cur_effort.as_deref()),
                    "thought_level" => self.catalog.resolve(cur_base.as_deref(), Some(val)),
                    _ => Err(format!("Unknown configId {config_id:?}")),
                };
                let (base, effort, wire) = match resolved {
                    Ok(Some(found)) => found,
                    Ok(None) => return vec![error(id, -32602, "No options available")],
                    Err(why) => return vec![error(id, -32602, &why)],
                };
                let opts = self.catalog.config_options(&base, effort.as_deref());
                if let Some(session) = self.sessions.get_mut(&sid) {
                    session.base_model = Some(base);
                    session.thought_level = effort;
                    session.model = Some(wire);
                }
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
                let sel = match self.configure_session_model(p, None, None, None) {
                    Ok(v) => v,
                    Err(why) => return vec![error(id, -32602, &why)],
                };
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
                        let session = Session {
                            model: sel.wire,
                            base_model: sel.base,
                            thought_level: sel.effort,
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
                let Ok(mut params) = lifecycle::prompt(&sid, p) else {
                    return vec![error(id, -32602, "Expected a nonempty text prompt")];
                };
                let Some(session) = self.sessions.get(&sid).filter(|s| !s.closed && !s.closing)
                else {
                    return vec![missing(id, &sid)];
                };
                let target = match steering_request(p) {
                    Ok(target) => target,
                    Err(reason) => return vec![error(id, -32602, reason)],
                };
                if let Err(reason) = session.seen.check_target(target) {
                    return vec![error(id, -32000, reason)];
                }
                let prompt_model = session.model.as_deref().or_else(|| p["model"].as_str());
                params["cascadeConfig"] = lifecycle::planner_config_with_prompt(
                    prompt_model,
                    session.system_prompt_append.as_deref(),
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
                let manual_compact = params
                    .pointer("/items/0/item/slashCommand/info/name")
                    .and_then(Value::as_str)
                    == Some("compact");
                self.first_send_gate().await;
                self.open_stream(&sid);
                // Stream frames queue while this RPC runs. Commit the receipt before
                // projecting them, but leave the original request untouched on rejection.
                if let Err(e) = self.call("SendUserCascadeMessage", params).await {
                    return vec![error(id, -32603, &e)];
                }
                let seen = &mut self.sessions.get_mut(&sid).expect("open session").seen;
                let mut out = vec![result(id, crate::acp::receipt(&mid))];
                if target.is_some() {
                    seen.insert(mid, admitted);
                } else {
                    seen.admit(mid, admitted);
                    seen.manual_compact = manual_compact;
                    out.push(update(
                        &sid,
                        json!({"sessionUpdate":"state_update","state":"running","background":[]}),
                    ));
                }
                out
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
                        let (prev_base, prev_effort, prev_wire) = self
                            .sessions
                            .get(&sid)
                            .map(|s| {
                                (
                                    s.base_model.clone(),
                                    s.thought_level.clone(),
                                    s.model.clone(),
                                )
                            })
                            .unwrap_or((None, None, None));
                        let sel = match self.configure_session_model(
                            p,
                            prev_base.as_deref(),
                            prev_effort.as_deref(),
                            prev_wire.as_deref(),
                        ) {
                            Ok(v) => v,
                            Err(why) => return vec![error(id, -32602, &why)],
                        };
                        let append = lifecycle::extract_system_prompt_append(p);
                        let session = self.sessions.entry(sid.clone()).or_default();
                        session.seen.cursors = true;
                        session.closing = false;
                        session.closed = false;
                        session.close_reply = None;
                        if sel.base.is_some() || sel.wire.is_some() {
                            session.base_model = sel.base;
                            session.thought_level = sel.effort;
                            session.model = sel.wire;
                        }
                        if append.is_some() {
                            session.system_prompt_append = append;
                        }
                        let mut body = json!({"sessionId": sid});
                        let snapshot_session = Session {
                            base_model: session.base_model.clone(),
                            thought_level: session.thought_level.clone(),
                            ..Default::default()
                        };
                        self.attach_setup_surface(&mut body, &snapshot_session, true);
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
                                project::replay_steps(&sid, &steps)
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
                        let (src_base, src_effort, src_wire, src_append) = self
                            .sessions
                            .get(&sid)
                            .map(|s| {
                                (
                                    s.base_model.clone(),
                                    s.thought_level.clone(),
                                    s.model.clone(),
                                    s.system_prompt_append.clone(),
                                )
                            })
                            .unwrap_or((None, None, None, None));
                        let sel = match self.configure_session_model(
                            p,
                            src_base.as_deref(),
                            src_effort.as_deref(),
                            src_wire.as_deref(),
                        ) {
                            Ok(v) => v,
                            Err(why) => return vec![error(id, -32602, &why)],
                        };
                        let mut seen = project::Seen::default();
                        seen.cursors = true;
                        let child_session = Session {
                            model: sel.wire,
                            base_model: sel.base,
                            thought_level: sel.effort,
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
                let Ok(params) = lifecycle::rewind(p) else {
                    return vec![error(id, -32602, "Expected a numeric step cursor")];
                };
                match self.call("RevertToCascadeStep", params).await {
                    Ok(_) => vec![
                        update(
                            &sid,
                            json!({"sessionUpdate":"session_rewound","cursorId":p["cursorId"]}),
                        ),
                        result(id, json!({})),
                    ],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/cancel" => {
                let armed = self
                    .sessions
                    .get_mut(&sid)
                    .is_some_and(|s| s.seen.request_cancel());
                let mut out = Vec::new();
                self.abort_elicitations(&sid, &mut out).await;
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
                    self.abort_elicitations(&sid, &mut prelude).await;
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
                    Ok((200..300, _)) => {
                        prelude.push(result(id, json!({})));
                        prelude
                    }
                    Ok((404, _)) => vec![missing(id, &sid)],
                    Ok((code, _)) => vec![error(id, -32603, &format!("sidecar HTTP {code}"))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/close" => {
                let already_settled = self
                    .sessions
                    .get(&sid)
                    .is_none_or(|s| s.seen.settled() && !s.closing);
                let mut prelude = Vec::new();
                let mut child_ids = Vec::new();
                if let Some(session) = self.sessions.get_mut(&sid) {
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
                self.abort_elicitations(&sid, &mut prelude).await;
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
                    self.abort_elicitations(&sid, &mut prelude).await;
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
                        prelude
                    }
                    Ok((404, v)) if v.get("code").and_then(Value::as_str) == Some("not_found") => {
                        self.sessions.remove(&sid);
                        prelude.push(result(id, json!({})));
                        prelude
                    }
                    Ok((code, _)) => vec![error(id, -32603, &format!("sidecar HTTP {code}"))],
                    Err(e) => vec![error(id, -32603, &e)],
                }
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
        let mut out: Vec<Out> = updates.into_iter().map(Out::Client).collect();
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
                        .call("HandleCascadeUserInteraction", lifecycle::answer(&parked))
                        .await;
                    if parked.parent {
                        if let Some(session) = self.sessions.get_mut(&sid) {
                            session.seen.request_cancel();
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
                _ => {}
            }
            let parent_park = parked.parent;
            let answered = self
                .call("HandleCascadeUserInteraction", lifecycle::answer(&parked))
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
                .call("HandleCascadeUserInteraction", lifecycle::answer(&parked))
                .await;
            return;
        }
        self.elicit_seq += 1;
        let rid = format!("e{}", self.elicit_seq);
        let mut request = json!({
            "message": parked.message.clone().unwrap_or_default(),
            "mode": if url_mode {"url"} else {"form"},
            "sessionId": sid,
        });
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
        if url_mode && let Some(session) = self.sessions.get_mut(sid) {
            session.seen.elicit_ids.insert(
                format!("{}:{}", parked.cascade_id, parked.step_index),
                rid.clone(),
            );
        }
        self.pending_elicits.insert(rid, (sid.to_owned(), parked));
    }

    /// Cancel forwarded elicitations when their session's work is cancelled:
    /// the client request is withdrawn and the donor park is released.
    async fn abort_elicitations(&mut self, sid: &str, out: &mut Vec<Out>) {
        let rids: Vec<String> = self
            .pending_elicits
            .iter()
            .filter(|(_, (session, _))| session == sid)
            .map(|(rid, _)| rid.clone())
            .collect();
        for rid in rids {
            if let Some((_, parked)) = self.pending_elicits.remove(&rid) {
                out.push(Out::Client(crate::acp::cancel(rid)));
                let _ = self
                    .call(
                        "HandleCascadeUserInteraction",
                        lifecycle::elicitation_answer(&parked, "cancel", None),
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

    fn next_close_deadline(&self) -> Option<Instant> {
        self.sessions
            .values()
            .filter_map(|s| s.close_reply.as_ref().map(|(_, d)| *d))
            .min()
    }

    fn expire_closes(&mut self, now: Instant) -> Vec<Out> {
        let mut out = Vec::new();
        for session in self.sessions.values_mut() {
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
        agent_script_checked: false,
        catalog: ModelCatalog::default(),
        host: Some(host),
        sessions: HashMap::new(),
        quota: None,
        client_auth_status: false,
        client_quota: false,
        updates: tx,
        elicit_text: false,
        client_form: false,
        client_url: false,
        pending_elicits: HashMap::new(),
        elicit_seq: 0,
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
        let deadline = bridge.next_close_deadline();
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
                    // no-poll: close deadline; fires once per pending close
                    Some(d) => sleep_until(d).await,
                    None => std::future::pending().await,
                }
            } => bridge.expire_closes(Instant::now()),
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
