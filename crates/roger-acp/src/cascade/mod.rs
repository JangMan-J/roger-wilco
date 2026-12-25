//! ACPv2 adapter for a native cascade language-server loopback host.
//! Host commands are unary Connect calls; a per-session stream projects updates.
//! The adapter owns the donor process and presents ACPv2 on stdin/stdout.
mod lifecycle;
mod profile;
mod project;
mod readiness;

use crate::sidecar::{SidecarClient, SidecarRpcSpec};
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
    Some(row)
}

#[derive(Default)]
struct Session {
    model: Option<String>,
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
    host: Option<Arc<SidecarClient>>,
    sessions: HashMap<String, Session>,
    quota: Option<Value>,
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
        Ok(())
    }

    /// Merge client-declared servers into the managed registry. Entries that
    /// cannot be translated, carry an OAuth hint, or collide with a
    /// profile-declared name are skipped with a stderr line.
    fn merge_declarations(
        &mut self,
        declared: &[Value],
        registry: &profile::Registry,
    ) -> Result<(), String> {
        let mut entries = Vec::new();
        for server in declared {
            match profile::translate(server) {
                Ok(entry) => entries.push(entry),
                Err(why) => eprintln!("cascade: skipping client MCP server: {why}"),
            }
        }
        let merge = registry
            .merge(entries)
            .map_err(|e| format!("merging into the managed registry: {e}"))?;
        for (name, why) in &merge.skipped {
            eprintln!("cascade: skipping client MCP server {name}: {why}");
        }
        // The readiness gate waits on what the donor will actually read.
        self.mcp_expected = merge.names;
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
        let caps = json!({
            "session": {
                "prompt": {"image": {}},
                "title": {}, "list": {}, "fork": {}, "delete": {}, "status": {},
                "additionalDirectories": {},
                "systemPrompt": {},
            },
            "auth": {"status": {}},
            "quota": {},
        });
        let mut caps = caps;
        if self.registry.is_some() {
            // Client `session/new.mcpServers` are written into the managed
            // registry before the donor reads it.
            caps["_meta"] = json!({"roger": {"nativeMcpProfile": true}});
        }
        self.seed_quota().await;
        vec![result(
            id,
            json!({"protocolVersion":2,"info":{"name":"cascade","version":env!("CARGO_PKG_VERSION")},"capabilities":caps}),
        )]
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
        if method == "initialize" {
            return self.initialize(id, p).await;
        }
        if !self.ready {
            return vec![error(id, -32600, "Not initialized")];
        }
        match method {
            "session/new" => {
                let declared: Vec<Value> = p["mcpServers"]
                    .as_array()
                    .map(|s| s.to_vec())
                    .unwrap_or_default();
                if !self.bootstrapped {
                    if !declared.is_empty() {
                        let Some(registry) = self.registry.clone() else {
                            return vec![error(id, -32602, "mcpServers need a managed profile")];
                        };
                        if let Err(e) = self.merge_declarations(&declared, &registry) {
                            return vec![error(id, -32603, &e)];
                        }
                    }
                    if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                        return reply;
                    }
                } else if !declared.is_empty() {
                    // The worker has read the registry; a later declaration
                    // would be silently ignored by the donor.
                    return vec![error(
                        id,
                        -32602,
                        "mcpServers are accepted only on the first session/new",
                    )];
                }
                let Ok(params) = lifecycle::start(p) else {
                    return vec![error(id, -32602, "Invalid session start")];
                };
                match self.call("StartCascade", params).await {
                    Ok(v) => {
                        let Some(new_sid) = v["cascadeId"].as_str().map(str::to_owned) else {
                            return vec![error(id, -32603, "No cascade id returned")];
                        };
                        self.sessions.insert(
                            new_sid.clone(),
                            Session {
                                model: p["model"].as_str().map(str::to_owned),
                                ..Default::default()
                            },
                        );
                        self.open_stream(&new_sid);
                        vec![result(id, json!({"sessionId": new_sid}))]
                    }
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/prompt" => {
                let Ok(mut params) = lifecycle::prompt(&sid, p) else {
                    return vec![error(id, -32602, "Expected a nonempty text prompt")];
                };
                if !self.sessions.contains_key(&sid) {
                    return vec![error(id, -32002, "Session not found")];
                }
                self.first_send_gate().await;
                let Some(session) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session not found")];
                };
                if let Some(model) = session.model.clone() {
                    params["cascadeConfig"] = lifecycle::planner_config(Some(&model));
                }
                let mid = uuid::Uuid::now_v7().to_string();
                params["clientMessageId"] = json!(mid);
                let admitted = params["items"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|item| item["text"].as_str())
                    .collect::<Vec<_>>()
                    .join("\n");
                session.seen.admit(mid.clone(), admitted);
                if !session.streaming {
                    self.open_stream(&sid);
                }
                match self.call("SendUserCascadeMessage", params).await {
                    Ok(_) => vec![
                        result(id, crate::acp::receipt(&mid)),
                        // Just admitted: no open tool calls can be listed yet.
                        update(
                            &sid,
                            json!({"sessionUpdate":"state_update","state":"running","background":[]}),
                        ),
                    ],
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/list" => {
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
                        let sessions: Vec<Value> = rows.into_iter().map(|(_, row)| row).collect();
                        vec![result(id, json!({"sessions": sessions}))]
                    }
                    Err(e) => vec![error(id, -32603, &e)],
                }
            }
            "session/resume" => {
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                let Ok(params) = lifecycle::resume(p) else {
                    return vec![error(id, -32602, "Missing sessionId")];
                };
                match self.call("LoadTrajectory", params).await {
                    Ok(_) => {
                        let session = self.sessions.entry(sid.clone()).or_default();
                        session.closing = false;
                        session.closed = false;
                        session.close_reply = None;
                        self.open_stream(&sid);
                        vec![
                            // vocab-allow: ACP state_update wire value required before the resume response
                            update(
                                &sid,
                                // vocab-allow: ACP state_update wire value
                                json!({"sessionUpdate":"state_update","state":"idle","background":[]}),
                            ),
                            result(id, json!({"sessionId": sid})),
                        ]
                    }
                    Err(_) => vec![missing(id, &sid)],
                }
            }
            "session/fork" => {
                if let Some(reply) = self.ensure_bootstrapped(id.clone()).await {
                    return reply;
                }
                let Ok(params) = lifecycle::fork(p) else {
                    return vec![error(id, -32602, "Missing sessionId")];
                };
                match self.call("ForkConversation", params).await {
                    Ok(v) => {
                        let Some(child) = v["newCascadeId"].as_str().map(str::to_owned) else {
                            return vec![error(id, -32603, "Fork returned no child")];
                        };
                        self.sessions.insert(child.clone(), Session::default());
                        self.open_stream(&child);
                        vec![result(id, json!({"sessionId": child}))]
                    }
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
                out.push(result(id, json!({})));
                out
            }
            "tool_call/cancel" => {
                let indices: Vec<i64> = p["stepIndices"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_i64)
                    .collect();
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
                match self
                    .call_status("DeleteCascadeTrajectory", lifecycle::delete(&sid))
                    .await
                {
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
    program: &str,
    args: &[String],
    profile: &profile::ProfileSpec,
    mcp_expected: Vec<String>,
    mcp_wait: Duration,
    bootstrap_timeout: Duration,
) -> io::Result<()> {
    let mut launch_args = args.to_vec();
    let prepared = profile::prepare(profile)?;
    let registry = prepared.clone();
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
    command
        .args(&launch_args)
        .envs(config.environment())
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
    // The donor is not bootstrapped here: the session worker reads the
    // managed registry once, when the bootstrap session/new starts it, so the
    // bootstrap waits for the first client request that needs the donor
    // (see `Bridge::bootstrap`).

    // Port discovery walks the whole tree from the spawned process: the
    // listener may bind in that process itself or in a session worker, and
    // registered MCP servers add unrelated children, so no child is a safe guess.
    host.pid_slot()
        .store(root_pid, std::sync::atomic::Ordering::Release);

    let (tx, mut rx) = mpsc::unbounded_channel();
    let mut bridge = Bridge {
        ready: false,
        host: Some(host),
        sessions: HashMap::new(),
        quota: None,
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
        registry: registry
            .as_ref()
            .map(|(_, dir)| profile::Registry::new(dir, profile)),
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
    let mcp_expected = profile::registry_names(&parsed.profile)
        .map_err(|e| format!("cascade MCP registry: {e}"))?;
    crate::acp::Adapter::serve(|acp| {
        serve(
            acp,
            &parsed.program,
            &parsed.donor_args,
            &parsed.profile,
            mcp_expected,
            Duration::from_millis(parsed.mcp_ready_wait_ms),
            Duration::from_millis(parsed.bootstrap_timeout_ms),
        )
    })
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
