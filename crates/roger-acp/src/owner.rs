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

use crate::target::{ExitObserver, TargetExit};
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
/// Bound on the endpoint join once the owner has EOFed the stable channel.
const JOIN_LIMIT: std::time::Duration = std::time::Duration::from_secs(5);
const RECORD: &str = "teardown.json";
const PID_FILE: &str = "pid";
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

/// Why an owner run ended. Every run records exactly one of these.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reason {
    /// The forwarded close request was answered with a result.
    CloseAcked,
    /// The forwarded close request was answered with an error.
    CloseError,
    /// The forwarded close request had no answer within `CLOSE_DEADLINE`.
    CloseTimeout,
    /// A private terminate control from an attachment or the socket handshake.
    Terminate,
    /// The endpoint finished on its own: the donor or the protocol ended.
    EndpointClosed,
    /// SIGTERM or SIGINT reached the owner process.
    Signal,
    /// The owner itself failed (accept, read, decode or channel error).
    OwnerError,
}

impl Reason {
    fn label(self) -> &'static str {
        match self {
            Self::CloseAcked => "close-acked",
            Self::CloseError => "close-error",
            Self::CloseTimeout => "close-timeout",
            Self::Terminate => "terminate",
            Self::EndpointClosed => "endpoint-closed",
            Self::Signal => "signal",
            Self::OwnerError => "owner-error",
        }
    }

    fn close_settled(self) -> &'static str {
        match self {
            Self::CloseAcked => "result",
            Self::CloseError => "error",
            _ => "none",
        }
    }
}

/// What ended the run, for the record and for the owner's exit status.
struct Outcome {
    reason: Reason,
    /// The record cannot say whether the donor finished its work.
    uncertain: bool,
    /// Returned by the owner process (exit status 2) when present.
    error: Option<String>,
    endpoint_result: String,
    /// Owner generations that attached during this run.
    generations: u64,
    /// Client requests still without a reply when the stable channel was EOFed.
    inflight: usize,
    /// Session methods the owner itself sent for teardown. It never sends a
    /// cancel; only a client's forwarded `session/close` appears here.
    teardown_requests: Vec<&'static str>,
}

/// Run the owner daemon for one binding until close, terminate, signal or
/// fatal error, then record how the donor ended before removing the binding.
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
    let pid_path = dir.join(PID_FILE);
    let identity = own_identity()
        .ok_or_else(|| "owner: cannot read its own process start time".to_string())?;
    if let Ok(text) = tokio::fs::read_to_string(&pid_path).await
        && let Some(pid) = live_owner(&text)
    {
        return Err(format!(
            "owner: binding already held by live owner pid {pid}"
        ));
    }
    // No live owner holds the binding: a leftover socket must not block it.
    let _ = tokio::fs::remove_file(&socket_path).await;
    let token = roger::sha256_hex(format!("{}\u{1f}{}", plan.scope, std::process::id()).as_bytes());
    // Token and pid exist before the socket, so an adapter that sees the
    // socket finds both.
    tokio::fs::write(&token_path, &token)
        .await
        .map_err(|e| format!("owner token: {e}"))?;
    set_private(&token_path);
    tokio::fs::write(&pid_path, identity.to_string())
        .await
        .map_err(|e| format!("owner pid file: {e}"))?;
    set_private(&pid_path);
    let listener = match UnixListener::bind(&socket_path) {
        Ok(listener) => listener,
        Err(e) => {
            let _ = tokio::fs::remove_file(&pid_path).await;
            let _ = tokio::fs::remove_file(&token_path).await;
            return Err(format!("owner bind: {e}"));
        }
    };
    let exit = ExitObserver::new();
    let outcome = serve_binding(listener, &token, &plan, exit.clone()).await;
    let record = teardown_record(&identity, &outcome, exit.get());
    let recorded = serde_json::to_vec_pretty(&record)
        .map_err(|e| e.to_string())
        .and_then(|bytes| std::fs::write(dir.join(RECORD), bytes).map_err(|e| e.to_string()));
    // The record exists before anything that identifies the binding is removed.
    let _ = tokio::fs::remove_file(&socket_path).await;
    let _ = tokio::fs::remove_file(&pid_path).await;
    let _ = tokio::fs::remove_file(&token_path).await;
    recorded.map_err(|e| format!("owner: teardown record: {e}"))?;
    outcome.error.map_or(Ok(()), Err)
}

/// The owner's loop. Ends with the stable channel EOFed and the endpoint
/// joined on every path, so the donor's exit is observed and recorded.
async fn serve_binding(
    listener: UnixListener,
    token: &str,
    plan: &OwnerPlan,
    exit: ExitObserver,
) -> Outcome {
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
        Some(exit),
    ));
    tokio::pin!(endpoint);

    let mut state = OwnerState::new();
    let mut reader: Option<BufReader<tokio::io::ReadHalf<UnixStream>>> = None;
    let mut line = String::new();
    let mut close_deadline: Option<tokio::time::Instant> = None;
    let mut shutdown = false;
    let mut reason: Option<Reason> = None;
    let mut error = None;
    let mut endpoint_result: Option<String> = None;

    loop {
        tokio::select! {
            accepted = listener.accept(), if !shutdown => {
                match accepted {
                    Ok((stream, _)) => {
                        // A rejected connection is closed by dropping it; the binding lives on.
                        let _ = handle_connection(stream, &mut state, &mut reader, &mut line, token, &mut shutdown).await;
                        // A terminate handshake sets shutdown and reaches the join below.
                    }
                    Err(e) => {
                        reason.get_or_insert(Reason::OwnerError);
                        error = Some(format!("owner accept: {e}"));
                    }
                }
            }
            frame = port_rx.next() => {
                let Some(frame) = frame else {
                    reason.get_or_insert(Reason::EndpointClosed);
                    break;
                };
                if let Err(e) = on_endpoint(&mut state, frame, &port_tx).await {
                    reason.get_or_insert(Reason::OwnerError);
                    error = Some(e);
                    break;
                }
                if state.closing && state.close_done {
                    reason.get_or_insert(if state.close_result.is_some() {
                        Reason::CloseAcked
                    } else {
                        Reason::CloseError
                    });
                    shutdown = true;
                }
            }
            read = async {
                match reader.as_mut() {
                    Some(r) => r.read_line(&mut line).await,
                    None => std::future::pending().await,
                }
            }, if reader.is_some() => {
                match read {
                    Err(e) => {
                        reason.get_or_insert(Reason::OwnerError);
                        error = Some(format!("owner read: {e}"));
                        break;
                    }
                    Ok(0) => {
                        // Attachment EOF: revoke this generation only. Keep port.tx
                        // and the endpoint alive so detached work continues.
                        detach(&mut state);
                        reader = None;
                        line.clear();
                        continue;
                    }
                    Ok(_) => {
                        let text = line.trim_end_matches(['\n', '\r']).to_string();
                        line.clear();
                        if let Err(e) = on_client(&mut state, &text, &port_tx, &mut shutdown).await {
                            reason.get_or_insert(Reason::OwnerError);
                            error = Some(e);
                            break;
                        }
                        if state.closing && close_deadline.is_none() {
                            close_deadline = Some(tokio::time::Instant::now() + CLOSE_DEADLINE);
                        }
                    }
                }
            }
            result = &mut endpoint => {
                endpoint_result = Some(match result {
                    Ok(Ok(())) => "ok".to_string(),
                    Ok(Err(e)) => format!("error: owner endpoint: {e}"),
                    Err(e) => format!("error: owner endpoint task: {e}"),
                });
                reason.get_or_insert(Reason::EndpointClosed);
                break;
            }
            _ = crate::cli::shutdown_signal() => {
                reason.get_or_insert(Reason::Signal);
                shutdown = true;
            }
            _ = async {
                match close_deadline {
                    // no-poll: bounded close deadline firing once for an uncertain outcome.
                    Some(d) => tokio::time::sleep_until(d).await,
                    None => std::future::pending().await,
                }
            }, if close_deadline.is_some() && !state.close_done => {
                reason.get_or_insert(Reason::CloseTimeout);
                error = Some("owner: close timed out; outcome uncertain".to_string());
                shutdown = true;
            }
        }
        if shutdown {
            break;
        }
    }
    // A terminate control set shutdown without a reason of its own.
    let reason = reason.unwrap_or(Reason::Terminate);
    let mut uncertain = reason == Reason::CloseTimeout;
    // EOF the stable channel exactly once, then let the endpoint drain.
    port_tx.take();
    let endpoint_result = match endpoint_result {
        Some(result) => result,
        None => match tokio::time::timeout(JOIN_LIMIT, &mut endpoint).await {
            Ok(Ok(Ok(()))) => "ok".to_string(),
            Ok(Ok(Err(e))) => format!("error: owner endpoint: {e}"),
            Ok(Err(e)) => format!("error: owner endpoint task: {e}"),
            Err(_) => {
                uncertain = true;
                "not-joined: endpoint still draining".to_string()
            }
        },
    };
    Outcome {
        reason,
        uncertain,
        error,
        endpoint_result,
        generations: state.next_generation,
        inflight: state.inflight.len(),
        teardown_requests: if state.closing {
            vec!["session/close"]
        } else {
            Vec::new()
        },
    }
}

/// The record written once per owner run. The child fields are null when the
/// donor process was never observed. Descendants that left the donor's
/// process group are not checked; the record says so rather than "gone".
fn teardown_record(identity: &Value, outcome: &Outcome, exit: Option<TargetExit>) -> Value {
    let (child, exit_status, signals, group_empty_after) = match exit {
        Some(TargetExit {
            pid,
            start_ticks,
            pgid,
            exit,
            signals,
            group_empty_after,
        }) => (
            json!({"pid": pid, "start_ticks": start_ticks, "pgid": pgid}),
            exit.map(|status| exit_json(&status)),
            signals,
            group_empty_after,
        ),
        None => (Value::Null, None, Vec::new(), None),
    };
    json!({
        "reason": outcome.reason.label(),
        "owner": identity,
        "child": child,
        "eof_sent": true,
        "close_settled": outcome.reason.close_settled(),
        "exit": exit_status,
        "signals_sent": signals,
        "group_empty_after": group_empty_after,
        "descendants_outside_group": "not-checked",
        "endpoint_result": outcome.endpoint_result,
        "generations": outcome.generations,
        "inflight_at_teardown": outcome.inflight,
        "teardown_requests": outcome.teardown_requests,
        "uncertain": outcome.uncertain,
        "error": outcome.error,
    })
}

fn exit_json(status: &std::process::ExitStatus) -> Value {
    #[cfg(unix)]
    {
        use std::os::unix::process::ExitStatusExt;
        if let Some(signal) = status.signal() {
            return json!({"signal": signal});
        }
    }
    #[cfg(not(unix))]
    let _ = status;
    json!({"code": status.code()})
}

/// The owner's own pid and start time, as written to the pid file.
fn own_identity() -> Option<Value> {
    let pid = std::process::id();
    live_start_ticks(pid).map(|start_ticks| json!({"pid": pid, "start_ticks": start_ticks}))
}

/// The pid named by a pid file, when a process with that start time runs now.
fn live_owner(pid_file: &str) -> Option<u32> {
    let value: Value = serde_json::from_str(pid_file).ok()?;
    let pid = value.get("pid").and_then(Value::as_u64)? as u32;
    let start_ticks = value.get("start_ticks").and_then(Value::as_u64)?;
    (live_start_ticks(pid) == Some(start_ticks)).then_some(pid)
}

/// Start time of `pid` when it exists and is not a zombie.
#[cfg(unix)]
fn live_start_ticks(pid: u32) -> Option<u64> {
    let stat = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let mut fields = stat.rsplit_once(')')?.1.split_whitespace();
    if fields.next()? == "Z" {
        return None;
    }
    fields.nth(18).and_then(|field| field.parse().ok())
}

#[cfg(not(unix))]
fn live_start_ticks(_pid: u32) -> Option<u64> {
    None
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
        let _ = write
            .write_all(
                b"{\"rogerOwner\":\"rejected\",\"reason\":\"expected attach or terminate\"}\n",
            )
            .await;
        return Ok(());
    }
    if control.get("token").and_then(Value::as_str) != Some(token) {
        let _ = write
            .write_all(b"{\"rogerOwner\":\"rejected\",\"reason\":\"bad token\"}\n")
            .await;
        return Ok(());
    }
    if control[CONTROL].as_str() == Some("terminate") {
        let _ = write.write_all(b"{\"rogerOwner\":\"terminated\"}\n").await;
        *shutdown = true;
        return Ok(());
    }
    if state.closing {
        let _ = write
            .write_all(b"{\"rogerOwner\":\"rejected\",\"reason\":\"binding is closing\"}\n")
            .await;
        return Ok(());
    }
    if state.current.is_some() {
        let _ = write
            .write_all(b"{\"rogerOwner\":\"rejected\",\"reason\":\"writer held\"}\n")
            .await;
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
    if write
        .write_all(format!("{attached}\n").as_bytes())
        .await
        .is_err()
    {
        return Ok(());
    }
    for value in snapshot {
        if write
            .write_all(format!("{value}\n").as_bytes())
            .await
            .is_err()
        {
            return Ok(());
        }
    }
    let _ = write.flush().await;
    state.current = Some(Generation {
        id: gen_id,
        to_owner: HashMap::new(),
        writer: write,
    });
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
                    obj.insert(
                        "id".into(),
                        serde_json::to_value(&client_id).map_err(|e| e.to_string())?,
                    );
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
            // Authority-free profile: no attachment may decide a reverse ask.
            // Settle it once, back at the donor, with the terminal result its
            // method defines, so a donor waiting for the reply can continue.
            let settled: Result<Value, Box<agent_client_protocol::RawJsonRpcError>> = match request
                .method
                .as_ref()
            {
                "session/request_permission" => Ok(json!({"outcome": {"outcome": "cancelled"}})),
                "elicitation/create" => Ok(json!({"action": "cancel"})),
                _ => Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                    -32800,
                    "managed binding is authority-free; reverse request cancelled",
                ))),
            };
            let reply = RawJsonRpcResponse::new(request.id.clone(), settled);
            port_tx
                .as_ref()
                .ok_or_else(|| "owner: stable channel closed".to_string())?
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
                        -32000,
                        "managed binding is closing",
                    ))),
                );
                return deliver(
                    state,
                    serde_json::to_value(&reply).map_err(|e| e.to_string())?,
                )
                .await;
            }
            // Bootstrap interception: never run a second native setup.
            if method == "initialize"
                && let Some(init) = &state.initialize
            {
                let reply = RawJsonRpcResponse::Result {
                    id: request.id.clone(),
                    result: init.clone(),
                };
                return deliver(
                    state,
                    serde_json::to_value(&reply).map_err(|e| e.to_string())?,
                )
                .await;
            }
            if method == "session/new" {
                let field = |key: &str| match &request.params {
                    Some(RawJsonRpcParams::Object(o)) => o.get(key).cloned(),
                    _ => None,
                };
                // Authority-free: refuse authority-bearing MCP declarations.
                if field("mcpServers")
                    .and_then(|v| v.as_array().cloned())
                    .is_some_and(|s| !s.is_empty())
                {
                    let reply = RawJsonRpcResponse::new(
                        request.id.clone(),
                        Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                            -32602,
                            "managed binding is authority-free; MCP declarations refused",
                        ))),
                    );
                    return deliver(
                        state,
                        serde_json::to_value(&reply).map_err(|e| e.to_string())?,
                    )
                    .await;
                }
                if let Some((_, new)) = &state.session {
                    let cwd = field("cwd").and_then(|v| v.as_str().map(str::to_owned));
                    if cwd.is_some_and(|c| state.session_cwd.as_deref() != Some(c.as_str())) {
                        let reply = RawJsonRpcResponse::new(
                            request.id.clone(),
                            Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                                -32602,
                                "managed attach workspace mismatch",
                            ))),
                        );
                        return deliver(
                            state,
                            serde_json::to_value(&reply).map_err(|e| e.to_string())?,
                        )
                        .await;
                    }
                    let reply = RawJsonRpcResponse::Result {
                        id: request.id.clone(),
                        result: new.clone(),
                    };
                    return deliver(
                        state,
                        serde_json::to_value(&reply).map_err(|e| e.to_string())?,
                    )
                    .await;
                }
                if let Some(c) = field("cwd").and_then(|v| v.as_str().map(str::to_owned)) {
                    state.session_cwd = Some(c);
                }
            }
            if matches!(method.as_str(), "session/resume" | "session/load")
                && state.session.is_some()
            {
                let reply = RawJsonRpcResponse::new(
                    request.id.clone(),
                    Err(Box::new(agent_client_protocol::RawJsonRpcError::new(
                        -32601,
                        "managed attach replays session state; native resume/load is not forwarded",
                    ))),
                );
                return deliver(
                    state,
                    serde_json::to_value(&reply).map_err(|e| e.to_string())?,
                )
                .await;
            }
            if method == "session/close" {
                state.closing = true;
            }
            let owner_id = state.fresh_owner_id();
            if matches!(method.as_str(), "initialize" | "session/new") {
                state
                    .pending_bootstrap
                    .insert(owner_id.clone(), method.clone());
            }
            if method == "session/close" {
                state.close_owner_id = Some(owner_id.clone());
            }
            if let Some(g) = state.current.as_mut() {
                g.to_owner.insert(request.id.clone(), owner_id.clone());
            }
            state
                .inflight
                .insert(owner_id.clone(), (gen_id, request.id.clone()));
            request.id = owner_id;
            let frame = TransportFrame::Single(RawJsonRpcMessage::Request(request));
            port_tx
                .as_ref()
                .ok_or_else(|| "owner: stable channel closed".to_string())?
                .unbounded_send(frame)
                .map_err(|_| "owner: stable channel closed".to_string())?;
            Ok(())
        }
        RawJsonRpcMessage::Notification(note) => {
            // Client notifications (e.g. v2 session/cancel) pass through unchanged.
            let frame = TransportFrame::Single(RawJsonRpcMessage::Notification(note));
            port_tx
                .as_ref()
                .ok_or_else(|| "owner: stable channel closed".to_string())?
                .unbounded_send(frame)
                .map_err(|_| "owner: stable channel closed".to_string())?;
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
    let pid_path = dir.join(PID_FILE);
    // One respawn is allowed: for a socket left behind by an owner that is
    // no longer running. An owner this adapter started and then lost is an
    // error, not a reason to start another.
    let mut spawned = false;
    loop {
        if !socket_path.exists() {
            spawn_owner(key, config_path, state, &dir)?;
            wait_for_socket(&socket_path).await?;
            spawned = true;
        }
        let stream = match UnixStream::connect(&socket_path).await {
            Ok(stream) => stream,
            Err(e) if e.kind() == std::io::ErrorKind::ConnectionRefused => {
                let holder = tokio::fs::read_to_string(&pid_path)
                    .await
                    .ok()
                    .and_then(|text| live_owner(&text));
                return Err(match holder {
                    Some(pid) if spawned => format!(
                        "owner connect: {e}; owner pid {pid} started by this adapter is not serving"
                    ),
                    Some(pid) => format!(
                        "owner connect: {e}; pid file names live owner pid {pid}, which is not serving; not respawning"
                    ),
                    None if spawned => format!(
                        "owner connect: {e}; owner started by this adapter exited before serving"
                    ),
                    None => {
                        // Stale socket, token and pid file from a dead owner:
                        // clear them and start a fresh owner for this binding.
                        for name in ["sock", "token", PID_FILE] {
                            let _ = tokio::fs::remove_file(dir.join(name)).await;
                        }
                        continue;
                    }
                });
            }
            Err(e) => return Err(format!("owner connect: {e}")),
        };
        let (read, mut write) = tokio::io::split(stream);
        let token = tokio::fs::read_to_string(dir.join("token"))
            .await
            .map_err(|e| format!("owner token read: {e}"))?;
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
        let reply: Value =
            serde_json::from_str(first.trim()).map_err(|e| format!("owner attach reply: {e}"))?;
        if reply.get(CONTROL).and_then(Value::as_str) != Some("attached") {
            return Err(format!(
                "owner attach rejected: {}",
                reply
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            ));
        }
        return bridge_stdio(owner_reader, write).await;
    }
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
        s.inflight
            .insert(owner_id.clone(), (1, RawJsonRpcId::from(7i64)));
        // Install a real writer, then detach it.
        let (sock, _peer) = tokio::net::UnixStream::pair().unwrap();
        let (_r, writer) = tokio::io::split(sock);
        s.current = Some(Generation {
            id: 1,
            to_owner: HashMap::new(),
            writer,
        });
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
        on_endpoint(&mut s, TransportFrame::Single(msg), &Some(tx))
            .await
            .unwrap();
        // The settlement travels back toward the donor (port), not the client.
        let frame = rx.next().await.expect("a reply to the donor");
        let TransportFrame::Single(RawJsonRpcMessage::Response(reply)) = frame else {
            panic!("expected a response frame to the donor");
        };
        assert_eq!(reply.id(), &RawJsonRpcId::from("rev-1".to_string()));
        assert!(
            matches!(reply, RawJsonRpcResponse::Result { .. }),
            "a permission ask gets a result, not an error"
        );
        assert!(rx.try_recv().is_err(), "exactly one reply per ask");
    }

    #[tokio::test]
    async fn reverse_asks_get_the_typed_terminal_result() {
        async fn settle(method: &str) -> Value {
            let mut s = OwnerState::new();
            let (tx, mut rx) = futures::channel::mpsc::unbounded();
            let msg: RawJsonRpcMessage = serde_json::from_value(json!({
                "jsonrpc":"2.0","id":"rev-7","method":method,"params":{}
            }))
            .unwrap();
            on_endpoint(&mut s, TransportFrame::Single(msg), &Some(tx))
                .await
                .unwrap();
            let Some(TransportFrame::Single(RawJsonRpcMessage::Response(reply))) = rx.next().await
            else {
                panic!("expected a response frame to the donor");
            };
            assert!(rx.try_recv().is_err(), "exactly one reply per ask");
            serde_json::to_value(&reply).unwrap()
        }
        let permission = settle("session/request_permission").await;
        assert_eq!(permission["id"], "rev-7");
        assert_eq!(
            permission["result"],
            json!({"outcome": {"outcome": "cancelled"}})
        );
        let form = settle("elicitation/create").await;
        assert_eq!(form["result"], json!({"action": "cancel"}));
        let other = settle("session/unknown").await;
        assert_eq!(other["error"]["code"], -32800);
        assert!(other.get("result").is_none());
    }

    #[test]
    fn stale_pid_file_is_not_a_live_owner() {
        let me = own_identity().expect("this process has a start time");
        assert_eq!(
            live_owner(me.to_string().as_str()),
            Some(std::process::id())
        );
        // Same pid, different start time: the pid was reused.
        let reused = json!({"pid": std::process::id(), "start_ticks": 1});
        assert_eq!(live_owner(reused.to_string().as_str()), None);
        assert_eq!(live_owner("not json"), None);
        assert_eq!(live_owner(r#"{"pid": 99999999, "start_ticks": 1}"#), None);
    }

    #[cfg(unix)]
    #[test]
    fn teardown_record_keeps_forced_and_clean_apart() {
        use std::os::unix::process::ExitStatusExt;
        let identity = json!({"pid": 7, "start_ticks": 11});
        let clean = TargetExit {
            pid: Some(42),
            start_ticks: Some(99),
            pgid: Some(42),
            exit: Some(std::process::ExitStatus::from_raw(0x100)),
            signals: Vec::new(),
            group_empty_after: Some(true),
        };
        let record = |reason: Reason, exit: Option<TargetExit>| {
            let client_closed = matches!(
                reason,
                Reason::CloseAcked | Reason::CloseError | Reason::CloseTimeout
            );
            teardown_record(
                &identity,
                &Outcome {
                    reason,
                    uncertain: reason == Reason::CloseTimeout,
                    error: None,
                    endpoint_result: "ok".to_string(),
                    generations: 2,
                    inflight: 1,
                    teardown_requests: if client_closed {
                        vec!["session/close"]
                    } else {
                        Vec::new()
                    },
                },
                exit,
            )
        };
        let closed = record(Reason::CloseAcked, Some(clean.clone()));
        assert_eq!(closed["child"]["pid"], 42);
        assert_eq!(closed["child"]["start_ticks"], 99);
        assert_eq!(closed["child"]["pgid"], 42);
        assert_eq!(closed["exit"], json!({"code": 1}));
        assert_eq!(closed["signals_sent"], json!([]));
        assert_eq!(closed["group_empty_after"], true);
        assert_eq!(closed["close_settled"], "result");
        assert_eq!(closed["eof_sent"], true);
        assert_eq!(closed["uncertain"], false);
        assert_eq!(closed["teardown_requests"], json!(["session/close"]));
        assert_eq!(closed["generations"], 2);
        assert_eq!(closed["inflight_at_teardown"], 1);
        assert_eq!(closed["descendants_outside_group"], "not-checked");

        let mut forced = clean.clone();
        forced.exit = Some(std::process::ExitStatus::from_raw(9));
        forced.signals = vec!["TERM", "KILL"];
        forced.group_empty_after = Some(false);
        let killed = record(Reason::CloseTimeout, Some(forced));
        assert_eq!(killed["exit"], json!({"signal": 9}));
        assert_eq!(killed["signals_sent"], json!(["TERM", "KILL"]));
        assert_eq!(killed["group_empty_after"], false);
        assert_eq!(killed["close_settled"], "none");
        assert_eq!(killed["uncertain"], true);
        assert_eq!(killed["teardown_requests"], json!(["session/close"]));

        // Terminate sends no session method of its own.
        let terminated = record(Reason::Terminate, None);
        assert_eq!(terminated["teardown_requests"], json!([]));
        assert_eq!(terminated["close_settled"], "none");
        assert_eq!(terminated["child"], Value::Null);
        assert_eq!(terminated["exit"], Value::Null);
        assert_eq!(terminated["group_empty_after"], Value::Null);
        assert_eq!(terminated["uncertain"], false);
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
        on_endpoint(&mut s, TransportFrame::Single(other), &Some(tx.clone()))
            .await
            .unwrap();
        assert!(
            !s.close_done,
            "an unrelated success must not settle the close"
        );
        let close: RawJsonRpcMessage =
            serde_json::from_value(json!({"jsonrpc":"2.0","id":"close-9","result":{}})).unwrap();
        on_endpoint(&mut s, TransportFrame::Single(close), &Some(tx))
            .await
            .unwrap();
        assert!(s.close_done, "the matching close reply settles the wait");
    }
}
