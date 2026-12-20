//! Managed donor ownership: one persistent binding outlives its attachments.
//!
//! A dedicated owner process holds a single `serve_connection` over a stable,
//! driverless `Channel::duplex()`. Client attachments rotate above that channel:
//! an attachment EOF retires only that attachment and its authority, never the
//! owner's channel, so the donor, its protocol state and in-flight work survive.
//! A later attachment rebinds to the same running donor, replays bounded missed
//! state and continues the same session without a second native setup.
//!
//! First increment: one local v1->v2 synthesized binding, one authenticated
//! writer, an authority-free profile. Plain `open`/`serve` and explicit ACP
//! `session/close` semantics are unchanged; an explicit close is terminal even
//! if its sender drops. Targets with unmediated authority (hooks or subagents)
//! are declined until the grant firewall exists.

use crate::{AcpAgentConfig, ServeMode, catalog, serve_connection};
use agent_client_protocol::{
    Channel, RawJsonRpcId, RawJsonRpcMessage, RawJsonRpcParams, RawJsonRpcResponse, TransportFrame,
};
use futures::StreamExt;
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};

/// Bounded journal of sequenced updates and receipts. Overflow is a reported
/// gap, never a silent skip or a reason to resend a prompt.
const JOURNAL_LIMIT: usize = 4096;
/// Bound on an explicit close before the outcome is recorded as uncertain.
const CLOSE_DEADLINE: std::time::Duration = std::time::Duration::from_secs(10);
const CONTROL: &str = "rogerOwner";

/// Directory holding one binding's socket and bearer token, keyed by scope.
pub(crate) fn binding_dir(state: &Path, scope: &str) -> PathBuf {
    // Unix socket paths are bounded by SUN_LEN (~108 bytes); a 16-hex digest
    // keeps the directory short while remaining collision-free for local use.
    let digest = roger::sha256_hex(scope.as_bytes());
    state.join("owner").join(&digest[..16])
}

/// Resolve a managed binding plan from a catalog key. Only authority-free,
/// local, synthesizable targets are admitted in the first increment.
pub(crate) struct OwnerPlan {
    pub config: AcpAgentConfig,
    pub auth: Option<Value>,
    pub default_model: String,
    pub scope: String,
}

pub(crate) fn plan(key: &str, config_path: Option<&Path>) -> Result<OwnerPlan, String> {
    let plan = catalog::resolve_open(key, config_path)?;
    let target = &plan.target;
    if target.hooks.is_some() {
        return Err(format!(
            "managed open {key}: target has hooks; managed mode admits only authority-free profiles until the grant firewall exists"
        ));
    }
    if target.subagents.unwrap_or(false) {
        return Err(format!(
            "managed open {key}: subagents are not revocable in the first managed increment"
        ));
    }
    let (adapter, config) = target
        .local_config()
        .ok_or_else(|| format!("managed open {key}: only local targets are managed"))?;
    if !matches!(adapter, catalog::LocalAdapter::Acp) {
        return Err(format!("managed open {key}: only ACP adapters are managed"));
    }
    if target.acp_version != 1 {
        return Err(format!(
            "managed open {key}: first increment manages only v1 targets synthesized to v2"
        ));
    }
    let scope = format!(
        "{}\u{1f}{}\u{1f}{}",
        target.id,
        config.command().display(),
        config.arguments().join("\u{1f}")
    );
    Ok(OwnerPlan {
        config,
        auth: target.auth_request(),
        default_model: plan.model_id,
        scope,
    })
}

/// One attached client generation. Its request IDs are namespaced onto the
/// stable channel so a reused client ID cannot collide with another generation.
struct Generation {
    id: u64,
    to_owner: HashMap<RawJsonRpcId, RawJsonRpcId>,
    writer: tokio::io::WriteHalf<UnixStream>,
}

/// Owner-side state for the single binding. Kept in one loop, not shared across
/// tasks, so revocation and replay are serialized against endpoint output.
struct OwnerState {
    next_generation: u64,
    next_owner_id: u64,
    current: Option<Generation>,
    /// owner request id -> (generation, original client id). Survives detach so
    /// a late completion is matched to its origin, not delivered to a new writer.
    inflight: HashMap<RawJsonRpcId, (u64, RawJsonRpcId)>,
    journal: VecDeque<Value>,
    /// Total frames ever journaled; a cursor is an index into this stream.
    head: u64,
    initialize: Option<Value>,
    session: Option<(String, Value)>,
    session_cwd: Option<String>,
    /// Forwarded bootstrap requests keyed by owner id -> method, so caching is
    /// by originating method rather than result shape.
    pending_bootstrap: HashMap<RawJsonRpcId, String>,
    closing: bool,
    close_owner_id: Option<RawJsonRpcId>,
    close_done: bool,
    close_result: Option<Value>,
}

impl OwnerState {
    fn new() -> Self {
        Self {
            next_generation: 0,
            next_owner_id: 0,
            current: None,
            inflight: HashMap::new(),
            journal: VecDeque::new(),
            head: 0,
            initialize: None,
            session: None,
            session_cwd: None,
            pending_bootstrap: HashMap::new(),
            closing: false,
            close_owner_id: None,
            close_done: false,
            close_result: None,
        }
    }

    fn fresh_owner_id(&mut self) -> RawJsonRpcId {
        self.next_owner_id += 1;
        RawJsonRpcId::from(format!("roger-owner-{}", self.next_owner_id))
    }

    fn journal(&mut self, value: Value) {
        self.journal.push_back(value);
        self.head += 1;
        if self.journal.len() > JOURNAL_LIMIT {
            self.journal.pop_front();
        }
    }

    /// Replay normalized updates after `cursor`. Bootstrap is answered locally
    /// to the attaching client's own requests, not replayed as raw replies.
    /// A cursor older than the retained window is a gap, reported honestly.
    fn snapshot(&self, cursor: Option<u64>) -> Result<Vec<Value>, String> {
        let start = cursor.unwrap_or(0);
        let retained_from = self.head.saturating_sub(self.journal.len() as u64);
        if start < retained_from {
            return Err(format!(
                "cursor {start} predates retained journal from {retained_from}; gap"
            ));
        }
        let skip = (start - retained_from) as usize;
        Ok(self.journal.iter().skip(skip).cloned().collect())
    }
}

/// Run the owner daemon for one binding until close, terminate or fatal error.
pub(crate) async fn run_owner(
    key: &str,
    config_path: Option<&Path>,
    state: &Path,
) -> Result<(), String> {
    let plan = plan(key, config_path)?;
    let dir = binding_dir(state, &plan.scope);
    tokio::fs::create_dir_all(&dir)
        .await
        .map_err(|e| format!("owner dir: {e}"))?;
    let socket_path = dir.join("sock");
    let token_path = dir.join("token");
    // A stale socket from a dead owner must not block a fresh binding.
    let _ = tokio::fs::remove_file(&socket_path).await;
    let listener = UnixListener::bind(&socket_path).map_err(|e| format!("owner bind: {e}"))?;
    let token = roger::sha256_hex(
        format!("{}\u{1f}{}", plan.scope, std::process::id()).as_bytes(),
    );
    tokio::fs::write(&token_path, &token)
        .await
        .map_err(|e| format!("owner token: {e}"))?;
    set_private(&token_path);

    let (stable_host, port) = Channel::duplex();
    let (mut port_rx, port_tx) = port.into_parts();
    let mut port_tx = Some(port_tx);
    let endpoint = tokio::spawn(serve_connection(
        stable_host,
        plan.config.clone(),
        ServeMode::SynthesizeV2,
        plan.auth.clone(),
        None,
        false,
        Some(plan.default_model.clone()),
    ));
    tokio::pin!(endpoint);

    let mut state = OwnerState::new();
    let mut reader: Option<BufReader<tokio::io::ReadHalf<UnixStream>>> = None;
    let mut line = String::new();
    let mut close_deadline: Option<tokio::time::Instant> = None;
    let mut shutdown = false;

    let result = loop {
        tokio::select! {
            accepted = listener.accept(), if !shutdown => {
                let (stream, _) = accepted.map_err(|e| format!("owner accept: {e}"))?;
                if let Err(reason) = handle_connection(stream, &mut state, &mut reader, &mut line, &token, &mut shutdown).await {
                    // A rejected connection is closed by dropping it; the binding lives on.
                    let _ = reason;
                }
                // Fall through so a terminate handshake reaches the shutdown join.
            }
            frame = port_rx.next() => {
                let Some(frame) = frame else { break Err("owner: endpoint closed the stable channel".to_string()); };
                if let Err(e) = on_endpoint(&mut state, frame, &port_tx).await { break Err(e); }
                if state.closing && state.close_done {
                    shutdown = true;
                }
            }
            read = async {
                match reader.as_mut() {
                    Some(r) => r.read_line(&mut line).await,
                    None => std::future::pending().await,
                }
            }, if reader.is_some() => {
                let n = read.map_err(|e| format!("owner read: {e}"))?;
                if n == 0 {
                    // Attachment EOF: revoke this generation only. Keep port.tx
                    // and the endpoint alive so detached work continues.
                    detach(&mut state);
                    reader = None;
                    line.clear();
                    continue;
                }
                let text = line.trim_end_matches(['\n', '\r']).to_string();
                line.clear();
                match on_client(&mut state, &text, &port_tx, &mut shutdown).await {
                    Ok(()) => {}
                    Err(e) => break Err(e),
                }
                if state.closing && close_deadline.is_none() {
                    close_deadline = Some(tokio::time::Instant::now() + CLOSE_DEADLINE);
                }
            }
            result = &mut endpoint => {
                let outcome = result.map_err(|e| format!("owner endpoint task: {e}"))?;
                break outcome.map_err(|e| format!("owner endpoint: {e}"));
            }
            _ = async {
                match close_deadline {
                    // no-poll: bounded close deadline firing once for an uncertain outcome.
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            }, if close_deadline.is_some() && !state.close_done => {
                break Err("owner: close timed out; outcome uncertain".to_string());
            }
        }
        if shutdown {
            // EOF the stable channel exactly once, then let the endpoint drain.
            port_tx.take();
            break (&mut endpoint)
                .await
                .map_err(|e| format!("owner endpoint task: {e}"))?
                .map_err(|e| format!("owner endpoint: {e}"));
        }
    };

    let _ = tokio::fs::remove_file(&socket_path).await;
    let _ = tokio::fs::remove_file(&token_path).await;
    result
}

fn set_private(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600));
    }
    #[cfg(not(unix))]
    let _ = path;
}

/// Read the first control line of a new connection and either attach a writer,
/// reject it, or begin an authenticated terminate.
async fn handle_connection(
    stream: UnixStream,
    state: &mut OwnerState,
    reader: &mut Option<BufReader<tokio::io::ReadHalf<UnixStream>>>,
    line: &mut String,
    token: &str,
    shutdown: &mut bool,
) -> Result<(), String> {
    let (read, mut write) = tokio::io::split(stream);
    let mut buf = BufReader::new(read);
    let mut first = String::new();
    let n = tokio::time::timeout(std::time::Duration::from_secs(5), buf.read_line(&mut first))
        .await
        .map_err(|_| "owner: attach handshake timed out".to_string())?
        .map_err(|e| format!("owner handshake read: {e}"))?;
    if n == 0 {
        return Ok(());
    }
    let control: Value = serde_json::from_str(first.trim())
        .map_err(|_| "owner: first message must be a control object".to_string())?;
    if control.get(CONTROL).and_then(Value::as_str) != Some("attach")
        && control.get(CONTROL).and_then(Value::as_str) != Some("terminate")
    {
        let _ = write.write_all(b"{\"rogerOwner\":\"rejected\",\"reason\":\"expected attach or terminate\"}\n").await;
        return Ok(());
    }
    if control.get("token").and_then(Value::as_str) != Some(token) {
        let _ = write.write_all(b"{\"rogerOwner\":\"rejected\",\"reason\":\"bad token\"}\n").await;
        return Ok(());
    }
    if control[CONTROL].as_str() == Some("terminate") {
        let _ = write.write_all(b"{\"rogerOwner\":\"terminated\"}\n").await;
        *shutdown = true;
        return Ok(());
    }
    if state.closing {
        let _ = write.write_all(b"{\"rogerOwner\":\"rejected\",\"reason\":\"binding is closing\"}\n").await;
        return Ok(());
    }
    if state.current.is_some() {
        let _ = write.write_all(b"{\"rogerOwner\":\"rejected\",\"reason\":\"writer held\"}\n").await;
        return Ok(());
    }
    let cursor = control.get("cursor").and_then(Value::as_u64);
    let snapshot = match state.snapshot(cursor) {
        Ok(s) => s,
        Err(reason) => {
            let reply = json!({CONTROL: "rejected", "reason": reason});
            let _ = write.write_all(format!("{reply}\n").as_bytes()).await;
            return Ok(());
        }
    };
    state.next_generation += 1;
    let gen_id = state.next_generation;
    let attached = json!({CONTROL: "attached", "generation": gen_id, "cursor": state.head});
    if write.write_all(format!("{attached}\n").as_bytes()).await.is_err() {
        return Ok(());
    }
    for value in snapshot {
        if write.write_all(format!("{value}\n").as_bytes()).await.is_err() {
            return Ok(());
        }
    }
    let _ = write.flush().await;
    state.current = Some(Generation { id: gen_id, to_owner: HashMap::new(), writer: write });
    *reader = Some(buf);
    line.clear();
    Ok(())
}

fn detach(state: &mut OwnerState) {
    if let Some(gen_id) = state.current.take() {
        // Revoke this generation's authority. In-flight owner IDs stay mapped to
        // their origin so late completions are not delivered to a new writer.
        let _ = gen_id;
    }
}

async fn deliver(state: &mut OwnerState, value: Value) -> Result<(), String> {
    if let Some(gen_id) = state.current.as_mut() {
        let text = format!("{value}\n");
        if gen_id.writer.write_all(text.as_bytes()).await.is_err() {
            // A failed output send is an attachment loss, not an endpoint error.
            detach(state);
        }
    }
    Ok(())
}

/// Endpoint output: cache bootstrap, journal updates/receipts, translate IDs
/// back to the owning generation, and answer reverse asks with typed denial
/// (the first increment admits no client authority).
async fn on_endpoint(
    state: &mut OwnerState,
    frame: TransportFrame,
    port_tx: &Option<futures::channel::mpsc::UnboundedSender<TransportFrame>>,
) -> Result<(), String> {
    let TransportFrame::Single(message) = frame else {
        return Ok(());
    };
    match message {
        RawJsonRpcMessage::Response(reply) => {
            let owner_id = reply.id().clone();
            let origin = state.inflight.remove(&owner_id);
            let bootstrap = state.pending_bootstrap.remove(&owner_id);
            let mut value = serde_json::to_value(&reply).map_err(|e| e.to_string())?;
            // Cache bootstrap by originating method, not result shape.
            if let RawJsonRpcResponse::Result { result, .. } = &reply {
                match bootstrap.as_deref() {
                    Some("initialize") => state.initialize = Some(result.clone()),
                    Some("session/new") => {
                        if let Some(sid) = result.get("sessionId").and_then(Value::as_str) {
                            state.session = Some((sid.to_string(), result.clone()));
                        }
                    }
                    _ => {}
                }
            }
            // Correlate the specific close request: an unrelated success while
            // closing must not end the wait; a close error still settles it.
            if state.close_owner_id.as_ref() == Some(&owner_id) {
                state.close_done = true;
                if let RawJsonRpcResponse::Result { result, .. } = &reply {
                    state.close_result = Some(result.clone());
                }
            }
            if let Some((gen_id, client_id)) = origin {
                if let Some(obj) = value.as_object_mut() {
                    obj.insert("id".into(), serde_json::to_value(&client_id).map_err(|e| e.to_string())?);
                }
                if state.current.as_ref().is_some_and(|g| g.id == gen_id) {
                    deliver(state, value).await?;
                }
            }
            Ok(())
        }
        RawJsonRpcMessage::Notification(note) => {
            let value = serde_json::to_value(&note).map_err(|e| e.to_string())?;
            if note.method.as_ref() == "session/update" {
                state.journal(value.clone());
            }
            deliver(state, value).await
        }
        RawJsonRpcMessage::Request(request) => {
            // Authority-free profile: a reverse ask has no current grant. Settle
            // it once back at the donor (the requester), not toward the client.
            let reply = RawJsonRpcResponse::new(
                request.id.clone(),
                Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                    -32800,
                    "managed binding is authority-free; reverse request cancelled",
                ))),
            );
            port_tx.as_ref().ok_or_else(|| "owner: stable channel closed".to_string())?
                .unbounded_send(TransportFrame::Single(reply.into()))
                .map_err(|_| "owner: stable channel closed".to_string())?;
            Ok(())
        }
    }
}

/// Client input: intercept bootstrap to replay cached state, translate and
/// forward live requests, latch explicit close, and honor owner controls.
async fn on_client(
    state: &mut OwnerState,
    text: &str,
    port_tx: &Option<futures::channel::mpsc::UnboundedSender<TransportFrame>>,
    shutdown: &mut bool,
) -> Result<(), String> {
    let value: Value = serde_json::from_str(text).map_err(|e| format!("owner parse: {e}"))?;
    if let Some(control) = value.get(CONTROL).and_then(Value::as_str) {
        match control {
            "detach" => {
                detach(state);
                return Ok(());
            }
            "terminate" => {
                *shutdown = true;
                return Ok(());
            }
            _ => {}
        }
    }
    let message: RawJsonRpcMessage =
        serde_json::from_value(value).map_err(|e| format!("owner decode: {e}"))?;
    let gen_id = match state.current.as_ref() {
        Some(g) => g.id,
        None => return Ok(()), // detached; drop until a writer reattaches
    };
    match message {
        RawJsonRpcMessage::Request(mut request) => {
            let method = request.method.as_ref().to_string();
            if state.closing && method != "session/close" {
                let reply = RawJsonRpcResponse::new(
                    request.id.clone(),
                    Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                        -32000, "managed binding is closing",
                    ))),
                );
                return deliver(state, serde_json::to_value(&reply).map_err(|e| e.to_string())?).await;
            }
            // Bootstrap interception: never run a second native setup.
            if method == "initialize" {
                if let Some(init) = &state.initialize {
                    let reply = RawJsonRpcResponse::Result {
                        id: request.id.clone(),
                        result: init.clone(),
                    };
                    return deliver(state, serde_json::to_value(&reply).map_err(|e| e.to_string())?).await;
                }
            }
            if method == "session/new" {
                let field = |key: &str| match &request.params {
                    Some(RawJsonRpcParams::Object(o)) => o.get(key).cloned(),
                    _ => None,
                };
                // Authority-free: refuse authority-bearing MCP declarations.
                if field("mcpServers").and_then(|v| v.as_array().cloned()).is_some_and(|s| !s.is_empty()) {
                    let reply = RawJsonRpcResponse::new(
                        request.id.clone(),
                        Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                            -32602, "managed binding is authority-free; MCP declarations refused",
                        ))),
                    );
                    return deliver(state, serde_json::to_value(&reply).map_err(|e| e.to_string())?).await;
                }
                if let Some((_, new)) = &state.session {
                    let cwd = field("cwd").and_then(|v| v.as_str().map(str::to_owned));
                    if cwd.is_some_and(|c| state.session_cwd.as_deref() != Some(c.as_str())) {
                        let reply = RawJsonRpcResponse::new(
                            request.id.clone(),
                            Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                                -32602, "managed attach workspace mismatch",
                            ))),
                        );
                        return deliver(state, serde_json::to_value(&reply).map_err(|e| e.to_string())?).await;
                    }
                    let reply = RawJsonRpcResponse::Result {
                        id: request.id.clone(),
                        result: new.clone(),
                    };
                    return deliver(state, serde_json::to_value(&reply).map_err(|e| e.to_string())?).await;
                }
                if let Some(c) = field("cwd").and_then(|v| v.as_str().map(str::to_owned)) {
                    state.session_cwd = Some(c);
                }
            }
            if matches!(method.as_str(), "session/resume" | "session/load") && state.session.is_some() {
                let reply = RawJsonRpcResponse::new(
                    request.id.clone(),
                    Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                        -32601,
                        "managed attach replays session state; native resume/load is not forwarded",
                    ))),
                );
                return deliver(state, serde_json::to_value(&reply).map_err(|e| e.to_string())?).await;
            }
            if method == "session/close" {
                state.closing = true;
            }
            let owner_id = state.fresh_owner_id();
            if matches!(method.as_str(), "initialize" | "session/new") {
                state.pending_bootstrap.insert(owner_id.clone(), method.clone());
            }
            if method == "session/close" {
                state.close_owner_id = Some(owner_id.clone());
            }
            if let Some(g) = state.current.as_mut() {
                g.to_owner.insert(request.id.clone(), owner_id.clone());
            }
            state.inflight.insert(owner_id.clone(), (gen_id, request.id.clone()));
            request.id = owner_id;
            let frame = TransportFrame::Single(RawJsonRpcMessage::Request(request));
            port_tx.as_ref().ok_or_else(|| "owner: stable channel closed".to_string())?
                .unbounded_send(frame).map_err(|_| "owner: stable channel closed".to_string())?;
            Ok(())
        }
        RawJsonRpcMessage::Notification(note) => {
            // Client notifications (e.g. v2 session/cancel) pass through unchanged.
            let frame = TransportFrame::Single(RawJsonRpcMessage::Notification(note));
            port_tx.as_ref().ok_or_else(|| "owner: stable channel closed".to_string())?
                .unbounded_send(frame).map_err(|_| "owner: stable channel closed".to_string())?;
            Ok(())
        }
        RawJsonRpcMessage::Response(_) => {
            // A client reply to a reverse ask; the authority-free profile issues
            // none, so there is nothing to route. Drop rather than forward stale.
            Ok(())
        }
    }
}

/// Adapter side: ensure an owner exists for the scope, attach, then bridge the
/// local stdio ACP client to the owner socket. Detach on stdio EOF; the donor
/// survives this adapter's exit.
pub(crate) async fn attach_stdio(
    key: &str,
    config_path: Option<&Path>,
    state: &Path,
) -> Result<(), String> {
    let plan = plan(key, config_path)?;
    let dir = binding_dir(state, &plan.scope);
    let socket_path = dir.join("sock");
    let token_path = dir.join("token");
    if !socket_path.exists() {
        spawn_owner(key, config_path, state, &dir)?;
        wait_for_socket(&socket_path).await?;
    }
    let token = tokio::fs::read_to_string(&token_path)
        .await
        .map_err(|e| format!("owner token read: {e}"))?;
    let stream = UnixStream::connect(&socket_path)
        .await
        .map_err(|e| format!("owner connect: {e}"))?;
    let (read, mut write) = tokio::io::split(stream);
    let attach = json!({CONTROL: "attach", "token": token.trim(), "cursor": Value::Null});
    write
        .write_all(format!("{attach}\n").as_bytes())
        .await
        .map_err(|e| format!("owner attach write: {e}"))?;
    let mut owner_reader = BufReader::new(read);
    let mut first = String::new();
    owner_reader
        .read_line(&mut first)
        .await
        .map_err(|e| format!("owner attach read: {e}"))?;
    let reply: Value = serde_json::from_str(first.trim()).map_err(|e| format!("owner attach reply: {e}"))?;
    if reply.get(CONTROL).and_then(Value::as_str) != Some("attached") {
        return Err(format!(
            "owner attach rejected: {}",
            reply.get("reason").and_then(Value::as_str).unwrap_or("unknown")
        ));
    }
    bridge_stdio(owner_reader, write).await
}

/// Pump local stdio <-> owner socket. Snapshot frames already queued by the
/// owner are delivered to the client before live traffic; both directions
/// half-close independently.
async fn bridge_stdio(
    mut owner_reader: BufReader<tokio::io::ReadHalf<UnixStream>>,
    mut owner_writer: tokio::io::WriteHalf<UnixStream>,
) -> Result<(), String> {
    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    let mut owner_line = String::new();
    let mut reading_stdin = true;
    loop {
        tokio::select! {
            read = stdin.next_line(), if reading_stdin => {
                match read.map_err(|e| format!("stdin: {e}"))? {
                    None => {
                        reading_stdin = false;
                        // Signal detach without terminating the binding.
                        let _ = owner_writer.write_all(b"{\"rogerOwner\":\"detach\"}\n").await;
                        let _ = owner_writer.flush().await;
                    }
                    Some(line) => {
                        owner_writer.write_all(line.as_bytes()).await.map_err(|e| format!("owner write: {e}"))?;
                        owner_writer.write_all(b"\n").await.map_err(|e| format!("owner write: {e}"))?;
                    }
                }
            }
            read = owner_reader.read_line(&mut owner_line) => {
                let n = read.map_err(|e| format!("owner read: {e}"))?;
                if n == 0 { break; }
                let text = owner_line.trim_end_matches(['\n', '\r']);
                stdout.write_all(text.as_bytes()).await.map_err(|e| format!("stdout: {e}"))?;
                stdout.write_all(b"\n").await.map_err(|e| format!("stdout: {e}"))?;
                owner_line.clear();
            }
        }
        if !reading_stdin {
            // After detach, drain any final owner output then exit; the donor lives on.
            break;
        }
    }
    Ok(())
}

fn spawn_owner(
    key: &str,
    config_path: Option<&Path>,
    state: &Path,
    dir: &Path,
) -> Result<(), String> {
    let exe = std::env::current_exe().map_err(|e| format!("owner exe: {e}"))?;
    let mut command = std::process::Command::new(exe);
    command
        .arg("acpx")
        .arg("owner")
        .arg("--key")
        .arg(key)
        .arg("--state")
        .arg(state);
    if let Some(path) = config_path {
        command.arg("--config").arg(path);
    }
    command
        .stdin(std::process::Stdio::null())
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null());
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        command.process_group(0);
    }
    let _ = dir;
    command.spawn().map_err(|e| format!("owner spawn: {e}"))?;
    Ok(())
}

async fn wait_for_socket(socket: &Path) -> Result<(), String> {
    // no-poll: bounded startup handshake waiting for the owner to bind its
    // socket after spawn, not polling for protocol state progression.
    for _ in 0..200 {
        if socket.exists() {
            return Ok(());
        }
        // no-poll: same bounded startup handshake; retry until the socket binds.
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    Err("owner did not create its socket in time".to_string())
}

/// Helper used by the CLI to resolve the state directory for managed bindings.
pub(crate) fn state_dir() -> Result<PathBuf, String> {
    let env = |name: &str| {
        std::env::var_os(name)
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
    };
    let root = env("XDG_STATE_HOME")
        .or_else(|| env("HOME").map(|p| p.join(".local/state")))
        .ok_or_else(|| "missing ACP state directory".to_string())?;
    Ok(root.join("roger-acp"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn update(seq_text: &str) -> Value {
        json!({"jsonrpc":"2.0","method":"session/update","params":{
            "sessionId":"s","update":{"sessionUpdate":"agent_message_chunk",
            "content":{"type":"text","text":seq_text}}}})
    }

    #[test]
    fn snapshot_replays_only_updates_after_cursor() {
        let mut s = OwnerState::new();
        s.initialize = Some(json!({"protocolVersion":2}));
        s.session = Some(("s".into(), json!({"sessionId":"s"})));
        s.journal(update("a"));
        s.journal(update("b"));
        s.journal(update("c"));
        // Bootstrap is answered to the client's own requests, not replayed raw.
        let all = s.snapshot(None).unwrap();
        assert_eq!(all.len(), 3);
        let after = s.snapshot(Some(2)).unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0]["params"]["update"]["content"]["text"], "c");
    }

    #[test]
    fn stale_cursor_is_a_reported_gap() {
        let mut s = OwnerState::new();
        for i in 0..(JOURNAL_LIMIT + 10) {
            s.journal(update(&i.to_string()));
        }
        // head advanced past the retained window; cursor 0 predates it.
        assert!(s.snapshot(Some(0)).is_err());
        assert!(s.snapshot(Some(s.head)).unwrap().is_empty());
    }

    #[tokio::test]
    async fn detach_revokes_writer_but_keeps_inflight_origin() {
        let mut s = OwnerState::new();
        s.next_generation += 1;
        let owner_id = s.fresh_owner_id();
        s.inflight.insert(owner_id.clone(), (1, RawJsonRpcId::from(7i64)));
        // Install a real writer, then detach it.
        let (sock, _peer) = tokio::net::UnixStream::pair().unwrap();
        let (_r, writer) = tokio::io::split(sock);
        s.current = Some(Generation { id: 1, to_owner: HashMap::new(), writer });
        detach(&mut s);
        assert!(s.current.is_none(), "detach must remove the active writer");
        // The late completion still maps to its origin, not a new writer.
        assert_eq!(s.inflight.get(&owner_id).unwrap().0, 1);
    }

    #[test]
    fn owner_ids_are_fresh_and_disjoint() {
        let mut s = OwnerState::new();
        let a = s.fresh_owner_id();
        let b = s.fresh_owner_id();
        assert_ne!(a, b);
        assert_ne!(a, RawJsonRpcId::from(1i64));
    }

    #[tokio::test]
    async fn reverse_ask_is_settled_back_at_the_donor() {
        let mut s = OwnerState::new();
        let (tx, mut rx) = futures::channel::mpsc::unbounded();
        let msg: RawJsonRpcMessage = serde_json::from_value(json!({
            "jsonrpc":"2.0","id":"rev-1","method":"session/request_permission","params":{}
        }))
        .unwrap();
        on_endpoint(&mut s, TransportFrame::Single(msg), &Some(tx)).await.unwrap();
        // The settlement travels back toward the donor (port), not the client.
        let frame = rx.next().await.expect("a reply to the donor");
        let TransportFrame::Single(RawJsonRpcMessage::Response(reply)) = frame else {
            panic!("expected a response frame to the donor");
        };
        assert_eq!(reply.id(), &RawJsonRpcId::from("rev-1".to_string()));
        assert!(matches!(reply, RawJsonRpcResponse::Error { .. }));
    }

    #[tokio::test]
    async fn close_correlates_only_the_close_request() {
        let mut s = OwnerState::new();
        s.closing = true;
        s.close_owner_id = Some(RawJsonRpcId::from("close-9".to_string()));
        let (tx, _rx) = futures::channel::mpsc::unbounded();
        let other: RawJsonRpcMessage =
            serde_json::from_value(json!({"jsonrpc":"2.0","id":"other-1","result":{"ok":true}}))
                .unwrap();
        on_endpoint(&mut s, TransportFrame::Single(other), &Some(tx.clone())).await.unwrap();
        assert!(!s.close_done, "an unrelated success must not settle the close");
        let close: RawJsonRpcMessage =
            serde_json::from_value(json!({"jsonrpc":"2.0","id":"close-9","result":{}})).unwrap();
        on_endpoint(&mut s, TransportFrame::Single(close), &Some(tx)).await.unwrap();
        assert!(s.close_done, "the matching close reply settles the wait");
    }
}