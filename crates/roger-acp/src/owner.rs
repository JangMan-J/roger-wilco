//! Managed donor ownership: one persistent binding outlives its attachments.
//!
//! A dedicated owner process holds a single `serve_connection` over a stable,
//! driverless `Channel::duplex()`. Client attachments rotate above that channel:
//! an attachment EOF retires only that attachment and its authority, never the
//! owner's channel, so the donor, its protocol state and in-flight work survive.
//! A later attachment rebinds to the same running donor, replays bounded missed
//! state and continues the same session without a second native setup.
//!
//! A local v2-first binding starts without host authority. An explicit
//! read profile can negotiate one revocable provider per attachment.
mod auth;
mod firewall;
mod store;
use std::sync::Arc;
use store::Store;
#[cfg_attr(unix, path = "owner/unix.rs")]
#[cfg_attr(windows, path = "owner/windows.rs")]
mod local;
use firewall::{Action, Firewall};

use crate::target::start_ticks;
use crate::target::{ExitObserver, TargetExit};
use crate::{AcpAgentConfig, ServeMode, catalog, serve_connection};
use agent_client_protocol::{
    Channel, RawJsonRpcId, RawJsonRpcMessage, RawJsonRpcResponse, TransportFrame,
};
use futures::StreamExt;
use local::{Client, Listener, SocketReader, SocketWriter, Stream};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::fs::{self, File};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::time::{Duration, Instant, timeout};

const WRITE_LIMIT: Duration = Duration::from_millis(500);
const SETUP_LIMIT: Duration = Duration::from_secs(20);
const FRAME_LIMIT: usize = 1 << 20;
const JOURNAL_BYTES: usize = 8 << 20;

/// Bounded journal of sequenced updates. Overflow is a reported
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
    // locates the socket. Admission compares the full profile separately.
    let digest = roger::sha256_hex(scope.as_bytes());
    state.join("owner").join(&digest[..16])
}

fn client_dir(state: &Path, scope: &str) -> PathBuf {
    state
        .join("clients")
        .join(&roger::sha256_hex(scope.as_bytes())[..16])
}

/// Resolve the immutable managed profile before launching or attaching.
pub(crate) struct OwnerPlan {
    pub config: AcpAgentConfig,
    mode: ServeMode,
    pub auth: Option<Value>,
    pub open_policy: crate::open_model::OpenPolicy,
    pub scope: String,
    read: Option<catalog::ManagedRead>,
    v1_steering: bool,
}

pub(crate) fn plan(
    key: &str,
    config_path: Option<&Path>,
    binding: Option<&str>,
) -> Result<OwnerPlan, String> {
    let plan = catalog::resolve_open(key, config_path)?;
    let target = &plan.target;
    target.validate()?;
    if target.hooks.is_some() {
        return Err(format!(
            "managed open {key}: target has hooks; managed mode admits no hook authority"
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
    // A lender is pinned to the donor launch environment, not just a
    // catalog key. Hash the effective byte strings without publishing them.
    let environment = target.managed_read.as_ref().map(|_| {
        use std::ffi::OsString;
        let mut env: std::collections::BTreeMap<_, _> = std::env::vars_os().collect();
        env.remove(std::ffi::OsStr::new("ROGER_ACP_OWNER_EPOCH"));
        for (k, v) in config.environment() {
            env.insert(OsString::from(k), OsString::from(v));
        }
        let mut bytes = Vec::new();
        for (key, value) in env {
            for field in [key, value] {
                bytes.extend_from_slice(field.as_encoded_bytes());
                bytes.push(0);
            }
        }
        roger::sha256_hex(&bytes)
    });
    let scope = roger::sha256_hex(
        json!([target, target.fingerprint(), plan.model_id, environment])
            .to_string()
            .as_bytes(),
    );
    // The full binding fingerprint is the partition key. Default opens
    // retain the existing scope. A name is data, not a filesystem path.
    let scope = match binding {
        None => scope,
        Some(name) if name.trim().is_empty() => return Err("empty managed binding".into()),
        Some(name) => roger::sha256_hex(json!(["binding/1", scope, name]).to_string().as_bytes()),
    };
    let open_policy = target.open_policy(Some(plan.model_id), config_path);
    Ok(OwnerPlan {
        config,
        mode: if target.acp_version == 2 {
            ServeMode::Pinned(2)
        } else {
            ServeMode::AdaptiveV2
        },
        auth: target.auth_request(),
        open_policy,
        read: target.managed_read.clone(),
        v1_steering: target.managed_v1_steering == Some(true),
        scope,
    })
}

/// One attached client generation. Its request IDs are namespaced onto the
/// stable channel so a reused client ID cannot collide with another generation.
struct Generation {
    id: u64,
    to_owner: HashMap<RawJsonRpcId, RawJsonRpcId>,
    writer: SocketWriter,
    initialized: bool,
    requested_steering: bool,
    bound: bool,
    cursor: Option<u64>,
}

struct Inflight {
    generation: u64,
    client: RawJsonRpcId,
    config_setter: bool,
}

/// Owner-side state for the single binding. Kept in one loop, not shared across
/// tasks, so revocation and replay are serialized against endpoint output.
struct OwnerState {
    store: Arc<Store>,
    generations: u64,
    next_owner_id: u64,
    /// Transport and correlation for the committed lease, not admission state.
    current: Option<Generation>,
    /// Survives detach so a late completion is matched to its origin, not
    /// delivered to a new writer.
    inflight: HashMap<RawJsonRpcId, Inflight>,

    firewall: Firewall,
    setup_deadline: Option<Instant>,
    lost: bool,
    teardown_requests: Vec<&'static str>,

    policy: Option<crate::interaction::Policy>,
    initialize: Option<Value>,
    session: Option<(String, Value)>,
    latest_quota: Option<Value>,
    // Compare workspace roots and instructions before resuming a live donor in place.
    session_setup: Value,
    /// Forwarded bootstrap requests keyed by owner id -> method, so caching is
    /// by originating method rather than result shape.
    pending_bootstrap: HashMap<RawJsonRpcId, String>,
    closing: bool,
    close_owner_id: Option<RawJsonRpcId>,
    close_done: bool,
    close_result: Option<Value>,
}

impl OwnerState {
    fn new(store: Arc<Store>) -> Self {
        Self {
            store,
            generations: 0,
            next_owner_id: 0,
            current: None,
            inflight: HashMap::new(),

            firewall: Firewall::default(),
            setup_deadline: None,
            lost: false,
            teardown_requests: Vec::new(),
            policy: None,
            initialize: None,
            session: None,
            latest_quota: None,
            session_setup: Value::Null,
            pending_bootstrap: HashMap::new(),
            closing: false,
            close_owner_id: None,
            close_done: false,
            close_result: None,
        }
    }

    // Cache the endpoint's safe projection, not an attachment's opt-in.
    // This clone is the only place where the negotiated marker is added.
    fn initialize_for(&self, mut result: Value, requested_steering: bool) -> Value {
        if requested_steering && self.firewall.link.supports_steering() {
            result["capabilities"]["session"]["_meta"][crate::synthesis::managed::STEERING] =
                json!(crate::synthesis::managed::STEERING_VERSION);
        }
        result
    }

    // Reattachment sends the setup result *after* journal replay. Keep its
    // replaceable fields current, including explicit empty inventories.
    fn replace_inventory(&mut self, source: &Value, key: &str) {
        if let Some((_, setup)) = self.session.as_mut()
            && source[key].is_array()
        {
            setup[key] = source[key].clone();
        }
    }

    fn next_id(&self) -> RawJsonRpcId {
        RawJsonRpcId::from(format!("roger-owner-{}", self.next_owner_id + 1))
    }

    fn fresh_owner_id(&mut self) -> RawJsonRpcId {
        let id = self.next_id();
        self.next_owner_id += 1;
        id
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
    /// Outstanding reverse occurrences after the endpoint drain.
    reverse_pending: usize,
    teardown_requests: Vec<&'static str>,
}

/// Run the owner daemon for one binding until close, terminate, signal or
/// fatal error, then record how the donor ended before removing the binding.
pub(crate) async fn run_owner(
    key: &str,
    config_path: Option<&Path>,
    state: &Path,
    binding: Option<&str>,
) -> Result<(), String> {
    let plan = plan(key, config_path, binding)?;
    let dir = binding_dir(state, &plan.scope);
    let _binding = local::create_dir(&dir).map_err(|e| format!("owner directory: {e}"))?;
    let data = client_dir(state, &plan.scope);
    let _private = local::create_dir(&data).map_err(|e| format!("owner data directory: {e}"))?;
    let socket_path = dir.join("sock");
    let token_path = dir.join("token");
    let pid_path = dir.join(PID_FILE);
    let mut identity = own_identity()
        .ok_or_else(|| "owner: cannot read its own process start time".to_string())?;
    if let Ok(text) = tokio::fs::read_to_string(&pid_path).await
        && let Some(pid) = live_owner(&text)
    {
        return Err(format!(
            "owner: binding already held by live owner pid {pid}"
        ));
    }
    let token = random_id()?;
    let epoch = random_id()?;
    let store = Store::open(&data, &plan.scope, &epoch)?;
    // Only the exclusive redb holder can remove stale readiness markers.
    let _ = tokio::fs::remove_file(&socket_path).await;
    let _ = tokio::fs::remove_file(dir.join(RECORD)).await;
    identity["epoch"] = json!(epoch);
    identity["profile"] = json!(plan.scope);
    identity["client"] = json!(store.client.id());
    identity["peer"] = json!(store.client.home_peer());
    identity["enroller"] = json!(store.enroller.id32());
    private_write(
        &data.join("client.pub"),
        &store
            .client
            .chain()
            .to_canon_bytes()
            .map_err(|e| e.to_string())?,
    )?;
    private_write(&token_path, token.as_bytes())?;
    private_write(&pid_path, identity.to_string().as_bytes())?;
    let listener = match local::bind(&socket_path) {
        Ok(listener) => listener,
        Err(e) => {
            let _ = tokio::fs::remove_file(&pid_path).await;
            let _ = tokio::fs::remove_file(&token_path).await;
            return Err(format!("owner bind: {e}"));
        }
    };
    let ledger = store.clone();
    let exit = ExitObserver::new(Arc::new(move |pid, start, group| {
        ledger.launched(pid, start, group)
    }));
    let outcome = serve_binding(listener, &token, store.clone(), &plan, &data, exit.clone()).await;
    let mut record = teardown_record(&identity, &outcome, exit.get());
    record["previous"] = json!(store.recovery);
    let recorded = store.finish(&record).and_then(|()| {
        let bytes = serde_json::to_vec_pretty(&record).map_err(|e| e.to_string())?;
        private_write(&dir.join(RECORD), &bytes)
    });
    // Commit before publishing the mirror and retiring the readiness files.
    let _ = tokio::fs::remove_file(&socket_path).await;
    let _ = tokio::fs::remove_file(&pid_path).await;
    let _ = tokio::fs::remove_file(&token_path).await;
    let _ = tokio::fs::remove_file(data.join("enroller.key")).await;
    recorded.map_err(|e| format!("owner: teardown record: {e}"))?;
    outcome.error.map_or(Ok(()), Err)
}

/// The owner's loop. Ends with the stable channel EOFed and the endpoint
/// joined on every path, so the donor's exit is observed and recorded.
async fn serve_binding(
    mut listener: Listener,
    token: &str,
    store: Arc<Store>,
    plan: &OwnerPlan,
    data: &Path,
    exit: ExitObserver,
) -> Outcome {
    let (stable_host, port) = Channel::duplex();
    let (mut port_rx, port_tx) = port.into_parts();
    let mut port_tx = Some(port_tx);
    let mut state = OwnerState::new(store.clone());
    state.firewall = Firewall::new(plan.read.clone(), &store.epoch);
    state.firewall.resume_serial(store.initial_serial);
    state.firewall.link.v1_steering = plan.v1_steering;
    let mut link = state.firewall.link.clone();
    link.history_root = Some(data.join("synthesis"));
    let endpoint = tokio::spawn(serve_connection(
        stable_host,
        plan.config.clone(),
        plan.mode,
        plan.auth.clone(),
        None,
        false,
        plan.open_policy.clone(),
        Some(crate::ManagedEndpoint {
            exit,
            link: link.clone(),
        }),
    ));
    tokio::pin!(endpoint);

    let mut reader: Option<Reader> = None;
    let mut handshakes = tokio::task::JoinSet::new();
    let mut close_deadline: Option<tokio::time::Instant> = None;
    let mut shutdown = false;
    let mut reason: Option<Reason> = None;
    let mut error = None;
    let mut endpoint_result: Option<String> = None;

    loop {
        let lease_deadline = state
            .setup_deadline
            .into_iter()
            .chain(state.firewall.deadline())
            .min();
        tokio::select! {
            accepted = local::accept(&mut listener), if handshakes.len() < 8 => {
                match accepted {
                    Ok(stream) => { handshakes.spawn(auth::handshake(stream,store.clone(),token.into())); }
                    Err(e) => {
                        reason = Some(Reason::OwnerError);
                        error = Some(format!("owner accept: {e}"));
                        break;
                    }
                }
            }
            Some(incoming) = handshakes.join_next(), if !handshakes.is_empty() => {
                if let Ok(Some(incoming)) = incoming {
                    match handle_connection(incoming,&mut state).await {
                        Admission::Rejected => {}
                        Admission::Failed(e) => { reason=Some(Reason::OwnerError); error=Some(e); break; }
                        Admission::Writer(r) => reader=Some(r),
                        Admission::Terminate => shutdown=true,
                    }
                }
            }
            _ = async {
                // no-poll: expire the earliest pending setup or callback once.
                if let Some(d)=lease_deadline {tokio::time::sleep_until(d).await;}
                else {std::future::pending::<()>().await;}
            } => {
                if !state.pending_bootstrap.is_empty() {
                    reason=Some(Reason::OwnerError);
                    error=Some("owner: native setup timed out".into());
                    break;
                }
                state.lost=true;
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
                    Some(r) => (r.id, r.receive().await),
                    None => std::future::pending().await,
                }
            } => {
                if let Err(e) = on_client(&mut state, read, &port_tx, &mut shutdown).await {
                    reason = Some(Reason::OwnerError);
                    error = Some(e);
                    break;
                }
                if state.closing && close_deadline.is_none() {
                    close_deadline = Some(Instant::now() + CLOSE_DEADLINE);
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
        if state.lost {
            if let Some(old) = reader.take()
                && let Err(e) = detach(&mut state, old.id, &port_tx)
            {
                reason = Some(Reason::OwnerError);
                error = Some(e);
                break;
            }
            state.lost = false;
        }
    }
    handshakes.abort_all();
    if let Some(generation) = state.current.as_ref().map(|g| g.id)
        && let Err(e) = detach(&mut state, generation, &port_tx)
    {
        error.get_or_insert(e);
    }
    drop(reader);
    // A terminate control set shutdown without a reason of its own.
    let reason = reason.unwrap_or(Reason::Terminate);
    // Closing the transport does not settle work for a detached caller.
    // In the steering profile, a primary can still be active after both
    // submission receipts, or a steering receipt can still be outstanding.
    let mut uncertain = reason == Reason::CloseTimeout
        || (plan.v1_steering
            && !link.native_v2()
            && (link.active().is_some() || !state.inflight.is_empty()));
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
    let reverse_pending = link.outstanding();
    Outcome {
        reason,
        uncertain: uncertain || reverse_pending > 0 || endpoint_result != "ok",
        error,
        endpoint_result,
        generations: state.generations,
        inflight: state.inflight.len(),
        reverse_pending,
        teardown_requests: state.teardown_requests,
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
        "reverse_pending_after_drain": outcome.reverse_pending,
        "reverse_delivery": "no-donor-ack",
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
    start_ticks(pid).map(|start_ticks| json!({"pid": pid, "start_ticks": start_ticks}))
}

/// The pid named by a pid file, when a process with that start time runs now.
fn live_owner(pid_file: &str) -> Option<u32> {
    let value: Value = serde_json::from_str(pid_file).ok()?;
    let pid = value.get("pid").and_then(Value::as_u64)? as u32;
    let expected = value.get("start_ticks").and_then(Value::as_u64)?;
    (start_ticks(pid) == Some(expected)).then_some(pid)
}

fn private_write(path: &Path, bytes: &[u8]) -> Result<(), String> {
    use std::io::Write;
    let _ = fs::remove_file(path);
    let mut options = File::options();
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options
        .create_new(true)
        .write(true)
        .open(path)
        .and_then(|mut file| file.write_all(bytes))
        .map_err(|e| e.to_string())
}

fn random_id() -> Result<String, String> {
    let mut bytes = [0; 32];
    roger::fill_os_random(&mut bytes).map_err(|e| e.to_string())?;
    Ok(roger::hex_encode(&bytes))
}

type Port = Option<futures::channel::mpsc::UnboundedSender<TransportFrame>>;

/// read_until retains partial data when the owner selects another event.
/// A partial line at EOF is not a request.
async fn line<R: tokio::io::AsyncBufRead + Unpin>(
    r: &mut R,
    buf: &mut Vec<u8>,
) -> std::io::Result<bool> {
    let room = FRAME_LIMIT.saturating_sub(buf.len());
    let n = r.take(room as u64).read_until(b'\n', buf).await?;
    if n == 0 && buf.is_empty() {
        return Ok(false);
    }
    if buf.last() != Some(&b'\n') {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "oversized or incomplete frame",
        ));
    }
    Ok(true)
}

struct Reader {
    id: u64,
    socket: BufReader<SocketReader>,
    buf: Vec<u8>,
}

impl Reader {
    async fn receive(&mut self) -> std::io::Result<Option<Value>> {
        if !line(&mut self.socket, &mut self.buf).await? {
            return Ok(None);
        }
        let value = serde_json::from_slice(&self.buf)?;
        self.buf.clear();
        Ok(Some(value))
    }
}

enum Admission {
    Rejected,
    Failed(String),
    Writer(Reader),
    Terminate,
}

async fn write_frame(w: &mut SocketWriter, frame: &Value) -> bool {
    let mut bytes = frame.to_string().into_bytes();
    bytes.push(b'\n');
    bytes.len() <= FRAME_LIMIT
        && matches!(timeout(WRITE_LIMIT, w.write_all(&bytes)).await, Ok(Ok(())))
}

async fn handle_connection(
    auth::Authenticated {
        reader: mut r,
        writer: mut w,
        control,
        client,
    }: auth::Authenticated,
    state: &mut OwnerState,
) -> Admission {
    if control[CONTROL] == "terminate" {
        if let Err(reason) = state.store.terminate(&client) {
            write_frame(&mut w, &json!({CONTROL:"rejected","reason":reason})).await;
            return Admission::Rejected;
        }
        write_frame(&mut w, &json!({CONTROL:"terminated"})).await;
        return Admission::Terminate;
    }
    let cursor = control.get("cursor").and_then(Value::as_u64);
    let claim = if state.closing {
        Err("binding is closing".into())
    } else if !state.pending_bootstrap.is_empty() {
        Err("native setup pending".into())
    } else if !control["cursor"].is_null() && cursor.is_none() {
        Err("invalid cursor".into())
    } else {
        state.store.acquire(&client, cursor)
    };
    let (id, head) = match claim {
        Ok(lease) => lease,
        Err(reason) => {
            write_frame(&mut w, &json!({CONTROL:"rejected","reason":reason})).await;
            return Admission::Rejected;
        }
    };
    state.generations = id;
    r.id = id;
    if !write_frame(
        &mut w,
        &json!({CONTROL:"attached","epoch":state.store.epoch,"client":client.id32(),"generation":r.id,"cursor":head}),
    )
    .await
    {
        return match state.store.revoke(id) {
            Ok(()) => Admission::Rejected,
            Err(e) => Admission::Failed(e),
        };
    }
    state.firewall.attach(r.id);
    state.current = Some(Generation {
        id: r.id,
        to_owner: HashMap::new(),
        writer: w,
        initialized: false,
        requested_steering: false,
        bound: false,
        cursor,
    });
    state.setup_deadline = Some(Instant::now() + SETUP_LIMIT);
    Admission::Writer(r)
}

fn endpoint(port: &Port, frame: Value) -> Result<(), String> {
    let frame = crate::synthesis::to_frame(frame).map_err(|e| e.to_string())?;
    port.as_ref()
        .ok_or("owner: stable channel closed")?
        .unbounded_send(frame)
        .map_err(|_| "owner: stable channel closed".into())
}

fn detach(state: &mut OwnerState, generation: u64, port: &Port) -> Result<(), String> {
    if state.current.as_ref().is_none_or(|g| g.id != generation) {
        return Ok(());
    }
    state.current = None;
    if state.pending_bootstrap.is_empty() {
        state.setup_deadline = None;
    }
    let dismiss = state.firewall.revoke();
    state.store.revoke(generation)?;
    for action in dismiss {
        if let Action::Endpoint(frame) = action {
            if frame["method"] == "session/cancel" {
                state.teardown_requests.push("session/cancel");
            }
            endpoint(port, frame)?;
        }
    }
    Ok(())
}

async fn deliver(state: &mut OwnerState, mut frame: Value) {
    if let Some(g) = &mut state.current
        && !state.lost
    {
        // The ACP envelope is independent of this attachment's tool grants.
        frame["jsonrpc"] = json!("2.0");
        if !write_frame(&mut g.writer, &frame).await {
            state.lost = true;
        }
    }
}

/// Replay and live cutover are serialized with endpoint output. One deadline
/// bounds the whole replay, not a separate timeout per retained update.
async fn bind(state: &mut OwnerState, sid: &str) -> Result<(), String> {
    let Some(g) = state.current.as_mut() else {
        return Ok(());
    };
    let Ok(snapshot) = state.store.snapshot(g.cursor) else {
        state.lost = true;
        return Ok(());
    };
    if !matches!(
        timeout(WRITE_LIMIT, async {
            for frame in snapshot {
                if !write_frame(&mut g.writer, &frame).await {
                    return false;
                }
            }
            true
        })
        .await,
        Ok(true)
    ) {
        state.lost = true;
        return Ok(());
    }
    bind_live(state, sid)
}

fn bind_live(state: &mut OwnerState, sid: &str) -> Result<(), String> {
    let g = state.current.as_mut().ok_or("missing writer")?;
    state.firewall.bind(sid);
    state.store.bind(g.id, sid, state.firewall.stamp())?;
    g.bound = true;
    state.setup_deadline = None;
    Ok(())
}

/// An unbound, no-loan writer may resume this owner's session without replay.
/// Only a fresh owner can report a missing session: a different live ID is not
/// permission to fall back to session/new and adopt someone else's conversation.
fn resume(state: &mut OwnerState, id: &Value, p: &Value) -> Result<Value, String> {
    let reject = |why| firewall::error(id, why);
    let Some(sid) = p["sessionId"].as_str().filter(|s| !s.is_empty()) else {
        return Ok(reject("Missing managed session ID"));
    };
    if !p["cwd"].as_str().is_some_and(|s| !s.is_empty())
        || !p["replayFrom"].is_null()
        || !p["configOptions"].is_null()
        || p.get("mcpServers")
            .is_some_and(|v| !v.as_array().is_some_and(Vec::is_empty))
        || p.get("mcp_servers").is_some()
    {
        return Ok(reject("Unsupported managed resume parameters"));
    }
    let Some((active, setup)) = &state.session else {
        return Ok(crate::synthesis::missing(id.clone(), sid));
    };
    let original = &state.session_setup;
    let empty = json!([]);
    if active != sid
        || p["cwd"] != original["cwd"]
        || p.get("additionalDirectories").unwrap_or(&empty)
            != original.get("additionalDirectories").unwrap_or(&empty)
        || (!p["systemPrompt"].is_null() && p["systemPrompt"] != original["systemPrompt"])
    {
        return Ok(reject("Managed session or workspace mismatch"));
    }
    let mut result = json!({});
    for field in ["configOptions", "availableCommands", "_meta"] {
        if let Some(value) = setup.get(field) {
            result[field] = value.clone();
        }
    }
    bind_live(state, sid)?;
    Ok(json!({"id":id,"result":result}))
}

fn forward(state: &mut OwnerState, mut frame: Value, port: &Port) -> Result<(), String> {
    let method = frame["method"].as_str().ok_or("missing method")?;
    let client: RawJsonRpcId =
        serde_json::from_value(frame["id"].clone()).map_err(|e| e.to_string())?;
    let owner = state.fresh_owner_id();
    let g = state.current.as_mut().ok_or("missing writer")?;
    if matches!(method, "initialize" | "session/new") {
        state.pending_bootstrap.insert(owner.clone(), method.into());
        state.setup_deadline = Some(Instant::now() + SETUP_LIMIT);
    }
    if method == "session/close" {
        state.closing = true;
        state.close_owner_id = Some(owner.clone());
        state.teardown_requests.push("session/close");
    }
    g.to_owner.insert(client.clone(), owner.clone());
    state.inflight.insert(
        owner.clone(),
        Inflight {
            generation: g.id,
            client,
            config_setter: method == "session/set_config_option",
        },
    );
    frame["id"] = json!(owner);
    endpoint(port, frame)
}

async fn apply(state: &mut OwnerState, action: Action, port: &Port) -> Result<(), String> {
    match action {
        Action::Endpoint(frame) => endpoint(port, frame)?,
        Action::Host(frame) => deliver(state, frame).await,
        Action::Callback(alias, frame) => {
            let Some(g) = state.current.as_mut() else {
                return Ok(());
            };
            let mut bytes = frame.to_string().into_bytes();
            bytes.push(b'\n');
            // Serialize the single nonblocking send with Synth withdrawal.
            // A partial line is unusable; retire the transport rather than
            // queue its remainder past a cancellation.
            if !state.firewall.link.send_if_pending(&alias, || {
                bytes.len() <= FRAME_LIMIT && local::try_send(&mut g.writer, &bytes)
            }) {
                state.lost = true;
            }
        }
        Action::Ready(frame) => {
            if let Some((sid, session)) = state.session.clone() {
                bind(state, &sid).await?;
                deliver(state, json!({"id":frame["id"],"result":session})).await;
                if let Some(quota) = state.latest_quota.clone() {
                    deliver(state, quota).await;
                }
            } else {
                state.session_setup = frame["params"].clone();
                forward(state, frame, port)?;
            }
        }
    }
    Ok(())
}

async fn on_endpoint(
    state: &mut OwnerState,
    frame: TransportFrame,
    port: &Port,
) -> Result<(), String> {
    let TransportFrame::Single(message) = frame else {
        return Err("managed batches unsupported".into());
    };
    let mut value = serde_json::to_value(&message).map_err(|e| e.to_string())?;
    value["jsonrpc"] = json!("2.0");
    match message {
        RawJsonRpcMessage::Response(reply) => {
            let id = reply.id();
            state.firewall.receipt(&json!(id));
            if state.close_owner_id.as_ref() == Some(id) {
                state.close_done = true;
                if let RawJsonRpcResponse::Result { result, .. } = &reply {
                    state.close_result = Some(result.clone());
                }
            }
            let Some(Inflight {
                generation,
                client,
                config_setter,
            }) = state.inflight.remove(id)
            else {
                return Ok(());
            };
            let current = state.current.as_ref().is_some_and(|g| g.id == generation);
            let bootstrap = state.pending_bootstrap.remove(id);
            if bootstrap.is_some() && state.current.is_none() {
                state.setup_deadline = None;
            }
            if let RawJsonRpcResponse::Result { result, .. } = &reply {
                // A successful setter may be the only report of a model's new
                // options. A session/options preview does not change the session.
                if config_setter {
                    state.replace_inventory(result, "configOptions");
                }
                match bootstrap.as_deref() {
                    Some("initialize") => {
                        let wire = if state.firewall.link.native_v2() {
                            2
                        } else {
                            1
                        };
                        let mut caps = json!({"_meta":{"roger.managed":{"protocolVersion":wire}}});
                        // An omitted session marker doesn't prevent a setup attempt,
                        // but isn't evidence for advertising session operations.
                        if let Some(mut session) =
                            result["capabilities"]["session"].as_object().cloned()
                        {
                            let read = state.firewall.ceiling.is_some();
                            session.retain(|key, marker| {
                                marker.is_object()
                                    && (matches!(key.as_str(), "prompt" | "status" | "options")
                                        || (!read
                                            && matches!(
                                                key.as_str(),
                                                "systemPrompt" | "additionalDirectories"
                                            )))
                            });
                            session.insert(
                                "mcp".into(),
                                if read { json!({"acp":{}}) } else { json!({}) },
                            );
                            caps["session"] = Value::Object(session);
                        }
                        value["result"]["capabilities"] = caps;
                        value["result"]["authMethods"] = json!([]);
                        state.initialize = Some(value["result"].clone());
                        if current {
                            let generation = state.current.as_mut().unwrap();
                            generation.initialized = true;
                            let requested = generation.requested_steering;
                            value["result"] =
                                state.initialize_for(value["result"].take(), requested);
                        }
                    }
                    Some("session/new") => {
                        let sid = result["sessionId"]
                            .as_str()
                            .filter(|s| !s.is_empty())
                            .ok_or("missing session ID")?;
                        state.session = Some((sid.into(), result.clone()));
                        if current {
                            bind(state, sid).await?;
                        }
                    }
                    _ => {}
                }
            }
            if current {
                state.current.as_mut().unwrap().to_owner.remove(&client);
                value["id"] = json!(client);
                deliver(state, value).await;
                if bootstrap.is_some() && matches!(reply, RawJsonRpcResponse::Error { .. }) {
                    state.lost = true;
                } else if bootstrap.as_deref() == Some("session/new")
                    && let Some(quota) = state.latest_quota.clone()
                {
                    deliver(state, quota).await;
                }
            }
        }
        RawJsonRpcMessage::Notification(note) => {
            if note.method.as_ref() == "$/cancel_request" {
                if let Some(action) = state.firewall.withdraw(&value["params"]["requestId"]) {
                    apply(state, action, port).await?;
                }
            } else if note.method.as_ref() == "session/update" {
                if state
                    .session
                    .as_ref()
                    .is_some_and(|(sid, _)| value["params"]["sessionId"] != *sid)
                {
                    return Ok(());
                }
                state.store.append(&value)?;
                let update = &value["params"]["update"];
                match update["sessionUpdate"].as_str() {
                    Some("config_option_update") => {
                        state.replace_inventory(update, "configOptions")
                    }
                    Some("available_commands_update") => {
                        state.replace_inventory(update, "availableCommands")
                    }
                    _ => {}
                }
                if state.current.as_ref().is_some_and(|g| g.bound) {
                    deliver(state, value).await;
                }
            } else if note.method.as_ref() == "quota/status_update" {
                state.latest_quota = Some(value.clone());
                if state.current.as_ref().is_some_and(|g| g.bound) {
                    deliver(state, value).await;
                }
            } else if note.method.as_ref() != "mcp/message"
                && state.current.as_ref().is_some_and(|g| g.bound)
            {
                deliver(state, value).await;
            }
        }
        RawJsonRpcMessage::Request(_) => {
            let action = state.firewall.endpoint_request(value);
            apply(state, action, port).await?;
        }
    }
    Ok(())
}

async fn on_client(
    state: &mut OwnerState,
    (generation, message): (u64, std::io::Result<Option<Value>>),
    port: &Port,
    shutdown: &mut bool,
) -> Result<(), String> {
    let Some(g) = &state.current else {
        return Ok(());
    };
    if generation != g.id {
        return Ok(());
    }
    let Ok(Some(mut frame)) = message else {
        state.lost = true;
        return Ok(());
    };
    if state
        .firewall
        .deadline()
        .is_some_and(|d| Instant::now() >= d)
    {
        state.lost = true;
        return Ok(());
    }
    if let Some(ctrl) = frame.get(CONTROL) {
        if ctrl == "terminate" {
            *shutdown = true;
        } else {
            state.lost = true;
        }
        return Ok(());
    }
    if frame.get("jsonrpc").is_some_and(|v| v != "2.0")
        || frame.get("method").is_some()
            == (frame.get("result").is_some() || frame.get("error").is_some())
        || (frame.get("result").is_some() && frame.get("error").is_some())
    {
        state.lost = true;
        return Ok(());
    }
    let Ok(message) = serde_json::from_value::<RawJsonRpcMessage>(frame.clone()) else {
        state.lost = true;
        return Ok(());
    };
    let sid_matches = state
        .session
        .as_ref()
        .is_some_and(|(sid, _)| frame["params"]["sessionId"] == *sid);
    match message {
        RawJsonRpcMessage::Request(request) => {
            let id = frame["id"].clone();
            let reject = |why| firewall::error(&id, why);
            let method = request.method.as_ref();
            if state.closing
                || state.inflight.len() >= 256
                || g.to_owner.contains_key(&request.id)
                || !state.pending_bootstrap.is_empty()
                || state.firewall.registering()
            {
                deliver(state, reject("Managed request unavailable")).await;
                return Ok(());
            }
            match method {
                "initialize" => {
                    if g.initialized
                        || frame["params"]["protocolVersion"] != 2
                        || ["clientCapabilities", "capabilities"]
                            .iter()
                            .any(|key| frame["params"].get(key).is_some_and(|v| !v.is_object()))
                    {
                        deliver(state, reject("Expected one ACP v2 initialize")).await;
                    } else {
                        // A later writer cannot change permissions for already running work.
                        let params = frame["params"]
                            .as_object_mut()
                            .expect("validated initialize");
                        let policy = match crate::interaction::Policy::take(params) {
                            Ok(value) => value.unwrap_or_default(),
                            Err(why) => {
                                deliver(state, reject(why)).await;
                                return Ok(());
                            }
                        };
                        // The managed owner runs without a command-hook overlay.
                        if !policy.denied().is_empty() {
                            deliver(
                                state,
                                reject(
                                    "Roger cannot enforce requested tool bans on a managed binding",
                                ),
                            )
                            .await;
                            return Ok(());
                        }
                        if state.policy.as_ref().is_some_and(|old| old != &policy) {
                            deliver(state, reject("Tool policy differs from managed binding"))
                                .await;
                            return Ok(());
                        }
                        let requested = frame["params"]["capabilities"]["_meta"]
                            [crate::synthesis::managed::STEERING]
                            == crate::synthesis::managed::STEERING_VERSION;
                        state.current.as_mut().unwrap().requested_steering = requested;
                        if let Some(init) = &state.initialize {
                            let init = state.initialize_for(init.clone(), requested);
                            state.current.as_mut().unwrap().initialized = true;
                            deliver(state, json!({"id":id,"result":init})).await;
                        } else {
                            // The opt-in belongs to this writer, not the donor or future writers.
                            frame["params"] = policy.owner_offer();
                            state.policy = Some(policy);
                            forward(state, frame, port)?;
                        }
                    }
                }
                "session/resume"
                    if g.initialized && !g.bound && state.firewall.ceiling.is_none() =>
                {
                    let reply = resume(state, &id, &frame["params"])?;
                    let bound_now = state.current.as_ref().is_some_and(|g| g.bound);
                    deliver(state, reply).await;
                    if bound_now && let Some(quota) = state.latest_quota.clone() {
                        deliver(state, quota).await;
                    }
                }
                "quota/status" | "auth/status" if g.initialized => forward(state, frame, port)?,
                "session/new" if g.initialized && !g.bound => {
                    let cwd = frame["params"]["cwd"].as_str();
                    if state.session_setup["cwd"]
                        .as_str()
                        .is_some_and(|s| Some(s) != cwd)
                    {
                        deliver(state, reject("Managed attach workspace mismatch")).await;
                    } else {
                        let action = state.firewall.begin_registration(frame);
                        if state.firewall.registering() {
                            state
                                .store
                                .registration(generation, state.firewall.stamp())?;
                        }
                        apply(state, action, port).await?;
                    }
                }
                _ if !g.bound || !sid_matches => {
                    deliver(state, reject("Managed session mismatch")).await
                }
                "session/prompt" => {
                    use crate::synthesis::managed::{steering_request, strip_steering_marker};
                    match steering_request(&frame["params"]) {
                        Err(reason) => {
                            deliver(state, reject(reason)).await;
                            return Ok(());
                        }
                        Ok(Some(_))
                            if !(g.requested_steering
                                && state.firewall.link.supports_steering()) =>
                        {
                            deliver(state, reject("Same-turn steering not negotiated")).await;
                            return Ok(());
                        }
                        Ok(None) => strip_steering_marker(&mut frame["params"]),
                        Ok(Some(_)) => {}
                    }
                    if state
                        .firewall
                        .submit(json!(state.next_id()), &frame["params"])
                    {
                        forward(state, frame, port)?;
                    } else {
                        deliver(state, reject("Managed work still active")).await;
                    }
                }
                "session/cancel" | "session/close" => {
                    let dismiss = state.firewall.cancel();
                    if method == "session/close" {
                        state.firewall.revoke();
                        state.store.revoke(generation)?;
                    }
                    forward(state, frame, port)?;
                    for action in dismiss {
                        apply(state, action, port).await?;
                    }
                }
                "session/status" | "session/options" | "tool_call/cancel" | "terminal/cancel" => {
                    forward(state, frame, port)?
                }
                "session/set_config_option" | "session/fork" | "session/set_title"
                    if state.firewall.ceiling.is_none() =>
                {
                    forward(state, frame, port)?
                }
                _ => deliver(state, reject("Unsupported managed method")).await,
            }
        }
        RawJsonRpcMessage::Response(_) => {
            if !state.closing {
                let registering = state.firewall.registering();
                if let Some(action) = state.firewall.host_reply(frame) {
                    if registering && state.firewall.stamp().is_none() {
                        state.store.registration(generation, None)?;
                    }
                    apply(state, action, port).await?;
                }
            }
        }
        RawJsonRpcMessage::Notification(note) if !state.closing => match note.method.as_ref() {
            "session/cancel" if g.bound && sid_matches => {
                let dismiss = state.firewall.cancel();
                endpoint(port, frame)?;
                for action in dismiss {
                    apply(state, action, port).await?;
                }
            }
            "$/cancel_request" => {
                if let Ok(id) =
                    serde_json::from_value::<RawJsonRpcId>(frame["params"]["requestId"].clone())
                    && let Some(owner) = g.to_owner.get(&id)
                {
                    frame["params"]["requestId"] = json!(owner);
                    endpoint(port, frame)?;
                }
            }
            "mcp/message" if frame["params"]["method"] == "notifications/tools/list_changed" => {
                state.lost = true
            }
            _ => {}
        },
        _ => {}
    }
    Ok(())
}

/// Authenticate either an attachment or a one-shot terminate request.
/// Termination only targets an existing owner; it does not spawn a donor.
pub(crate) async fn connect_owner(
    key: &str,
    config_path: Option<&Path>,
    state: &Path,
    binding: Option<&str>,
    terminate: bool,
) -> Result<(), String> {
    let plan = plan(key, config_path, binding)?;
    let dir = binding_dir(state, &plan.scope);
    let socket_path = dir.join("sock");
    let pid_path = dir.join(PID_FILE);
    // One respawn is allowed: for a socket left behind by an owner that is
    // no longer running. An owner this adapter started and then lost is an
    // error, not a reason to start another.
    let pin = std::env::var("ROGER_ACP_OWNER_EPOCH").ok();
    if plan.read.is_some() && pin.is_none() {
        return Err("managed read requires an explicit ROGER_ACP_OWNER_EPOCH".into());
    }
    let existing = pin.is_some() || terminate;
    let mut spawned = false;
    loop {
        if !socket_path.exists() {
            if existing || spawned {
                return Err("managed owner absent; reattach refused".into());
            }
            spawn_owner(key, config_path, state, binding)?;
            wait_for_socket(&socket_path, None).await?;
            spawned = true;
        }
        let _directory = local::private_dir(&dir).map_err(|e| format!("owner directory: {e}"))?;
        let stream = match local::connect(&socket_path).await {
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
                    None if spawned || existing => format!(
                        "owner connect: {e}; owner started by this adapter exited before serving"
                    ),
                    None => {
                        let prior = fs::read(&pid_path).ok();
                        spawn_owner(key, config_path, state, binding)?;
                        wait_for_socket(&socket_path, prior.as_deref()).await?;
                        spawned = true;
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
        let identity: Value =
            serde_json::from_slice(&fs::read(&pid_path).map_err(|e| e.to_string())?)
                .map_err(|e| e.to_string())?;
        let epoch = identity["epoch"].as_str().ok_or("missing owner epoch")?;
        if pin.as_deref().is_some_and(|s| s != epoch) || identity["profile"] != plan.scope {
            return Err("owner epoch or profile mismatch".into());
        }
        let op = if terminate { "terminate" } else { "attach" };
        let control = json!({CONTROL:op,"token":token.trim(),"epoch":epoch,
            "profile":plan.scope,"cursor":Value::Null});
        let mut owner_reader = BufReader::new(read);
        let reply = timeout(
            Duration::from_secs(6),
            auth::request(
                &client_dir(state, &plan.scope),
                &identity,
                control,
                &mut owner_reader,
                &mut write,
            ),
        )
        .await
        .map_err(|_| "attach timeout")??;
        if terminate {
            return if reply == json!({CONTROL:"terminated"}) {
                Ok(())
            } else {
                Err("terminate rejected".into())
            };
        }
        if reply.get(CONTROL).and_then(Value::as_str) != Some("attached") {
            return Err(format!(
                "owner attach rejected: {}",
                reply
                    .get("reason")
                    .and_then(Value::as_str)
                    .unwrap_or("unknown")
            ));
        }
        if reply["epoch"] != epoch {
            return Err("owner epoch changed".into());
        }
        return bridge_stdio(owner_reader, write).await;
    }
}

/// Pump local stdio <-> owner socket. After an explicit detach, retire the
/// socket independently of the host finishing its half of stdio.
async fn bridge_stdio(
    mut owner_reader: BufReader<tokio::io::ReadHalf<Client>>,
    mut owner_writer: tokio::io::WriteHalf<Client>,
) -> Result<(), String> {
    let mut stdin = BufReader::new(tokio::io::stdin());
    let mut stdout = tokio::io::stdout();
    let mut input = Vec::new();
    let mut output = Vec::new();
    loop {
        tokio::select! {
            read=line(&mut stdin,&mut input)=>{
                if !read.map_err(|e|e.to_string())? {
                    let _=timeout(WRITE_LIMIT,owner_writer.write_all(b"{\"rogerOwner\":\"detach\"}\n")).await;
                    break;
                }
                timeout(WRITE_LIMIT,owner_writer.write_all(&input)).await
                    .map_err(|_|"owner write timeout")?.map_err(|e|e.to_string())?;
                if serde_json::from_slice::<Value>(&input).is_ok_and(|v|v[CONTROL]=="detach") {
                    drop((owner_reader, owner_writer));
                    let _ = timeout(SETUP_LIMIT, tokio::io::copy(&mut stdin, &mut tokio::io::sink())).await;
                    break;
                }
                input.clear();
            }
            read=line(&mut owner_reader,&mut output)=>{
                if !read.map_err(|e|e.to_string())? {break}
                // Tokio stdout queues a blocking write. Finish it before a
                // following socket EOF can shut down the adapter runtime.
                timeout(WRITE_LIMIT, async {
                    stdout.write_all(&output).await?;
                    stdout.flush().await
                }).await.map_err(|_|"host write timeout")?.map_err(|e|e.to_string())?;
                output.clear();
            }
        }
    }
    Ok(())
}

fn spawn_owner(
    key: &str,
    config_path: Option<&Path>,
    state: &Path,
    binding: Option<&str>,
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
    if let Some(name) = binding {
        command.arg("--binding").arg(name);
    }
    command.spawn().map_err(|e| format!("owner spawn: {e}"))?;
    Ok(())
}

async fn wait_for_socket(socket: &Path, prior: Option<&[u8]>) -> Result<(), String> {
    // no-poll: bounded startup handshake waiting for the owner to bind its
    // socket after spawn, not polling for protocol state progression.
    for _ in 0..200 {
        if socket.exists()
            && fs::read(socket.with_file_name(PID_FILE)).is_ok_and(|p| Some(p.as_slice()) != prior)
        {
            return Ok(());
        }
        // no-poll: same bounded startup handshake; retry until the socket binds.
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    Err("owner did not create its socket in time".to_string())
}

pub(super) fn private_directory(dir: &Path) -> std::io::Result<File> {
    local::create_dir(dir)
}

/// Helper used by the CLI to resolve the ACP state directory.
pub(crate) fn state_dir() -> Result<PathBuf, String> {
    let env = |name: &str| {
        std::env::var_os(name)
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
    };
    let root = env("XDG_STATE_HOME")
        .or_else(|| {
            if cfg!(windows) {
                env("LOCALAPPDATA")
            } else {
                None
            }
        })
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

    fn test_state() -> (tempfile::TempDir, OwnerState) {
        let root = tempfile::tempdir().unwrap();
        let store = Store::open(root.path(), "p", "e").unwrap();
        (root, OwnerState::new(store))
    }

    #[test]
    fn binding_lock_excludes_a_second_owner_and_releases() {
        let (root, first) = test_state();
        assert!(Store::open(root.path(), "p", "other").is_err());
        drop(first);
        Store::open(root.path(), "p", "other").unwrap();
    }

    #[test]
    fn snapshot_replays_only_updates_after_cursor() {
        let (_dir, mut s) = test_state();
        s.initialize = Some(json!({"protocolVersion":2}));
        s.session = Some(("s".into(), json!({"sessionId":"s"})));
        s.store.append(&update("a")).unwrap();
        s.store.append(&update("b")).unwrap();
        s.store.append(&update("c")).unwrap();
        // Bootstrap is answered to the client's own requests, not replayed raw.
        let all = s.store.snapshot(None).unwrap();
        assert_eq!(all.len(), 3);
        let after = s.store.snapshot(Some(2)).unwrap();
        assert_eq!(after.len(), 1);
        assert_eq!(after[0]["params"]["update"]["content"]["text"], "c");
    }

    #[test]
    fn stale_cursor_is_a_reported_gap() {
        let (_dir, s) = test_state();
        for i in 0..(JOURNAL_LIMIT + 10) {
            s.store.append(&update(&i.to_string())).unwrap();
        }
        // head advanced past the retained window; cursor 0 predates it.
        assert!(s.store.snapshot(Some(0)).is_err());
        assert!(
            s.store
                .snapshot(Some((JOURNAL_LIMIT + 10) as u64))
                .unwrap()
                .is_empty()
        );
    }

    pub(super) async fn pair() -> (Stream, Client) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sock");
        private_write(
            &dir.path().join(PID_FILE),
            own_identity().unwrap().to_string().as_bytes(),
        )
        .unwrap();
        let mut listener = local::bind(&path).unwrap();
        let (server, peer) = tokio::join!(local::accept(&mut listener), local::connect(&path));
        (server.unwrap(), peer.unwrap())
    }

    #[tokio::test]
    async fn detach_revokes_writer_but_keeps_inflight_origin() {
        let (_dir, mut s) = test_state();
        let actor =
            roger_crypto::keychain::SecretIdentity::create_client(s.store.client.home_peer())
                .unwrap();
        s.store.acquire(actor.chain(), None).unwrap();
        let owner_id = s.fresh_owner_id();
        s.inflight.insert(
            owner_id.clone(),
            Inflight {
                generation: 1,
                client: RawJsonRpcId::from(7i64),
                config_setter: false,
            },
        );
        // Install a real writer, then detach it.
        let (sock, _peer) = pair().await;
        let (_r, writer) = local::admit(sock).unwrap();
        s.current = Some(Generation {
            id: 1,
            to_owner: HashMap::new(),
            writer,
            initialized: true,
            requested_steering: false,
            bound: true,
            cursor: None,
        });
        s.firewall.attach(1);
        detach(&mut s, 1, &None).unwrap();
        assert!(s.current.is_none(), "detach must remove the active writer");
        // The late completion still maps to its origin, not a new writer.
        assert_eq!(s.inflight.get(&owner_id).unwrap().generation, 1);
    }

    #[tokio::test]
    async fn client_list_changed_notification_is_dropped_not_forwarded() {
        let (_dir, mut s) = test_state();
        let (sock, _peer) = pair().await;
        let (_r, writer) = local::admit(sock).unwrap();
        s.current = Some(Generation {
            id: 1,
            to_owner: HashMap::new(),
            writer,
            initialized: true,
            requested_steering: false,
            bound: true,
            cursor: None,
        });
        s.firewall.attach(1);
        let (port, mut forwarded) = futures::channel::mpsc::unbounded();
        let event = |method: &str| {
            (
                1u64,
                Ok(Some(json!({
                    "jsonrpc": "2.0",
                    "method": "mcp/message",
                    "params": {"method": method, "serverId": "one", "params": {}}
                }))),
            )
        };
        let port = Some(port);
        let mut shutdown = false;
        // Positive control: an ordinary MCP notification falls through without
        // touching the owner, so the assertions below test the list_changed arm.
        on_client(&mut s, event("notifications/progress"), &port, &mut shutdown)
            .await
            .unwrap();
        assert!(!s.lost && !shutdown);
        // The owner path has no MCP forwarding: the list-change notification is
        // swallowed (and marks the generation lost) rather than reaching the donor.
        on_client(&mut s, event("notifications/tools/list_changed"), &port, &mut shutdown)
            .await
            .unwrap();
        assert!(s.lost, "a client list_changed must not pass through the owner");
        assert!(!shutdown);
        drop(port);
        assert!(forwarded.next().await.is_none(), "nothing may reach the donor port");
    }

    #[tokio::test]
    async fn queued_old_socket_control_and_eof_cannot_retire_b() {
        let (_dir, mut state) = test_state();
        let mut shutdown = false;
        let control = json!({CONTROL:"attach","token":"t","profile":"p","epoch":"e"});
        let mut queued = Vec::new();
        for id in [1, 2] {
            let (sock, mut peer) = pair().await;
            let (read, writer) = local::admit(sock).unwrap();
            let reader = Reader {
                id: 0,
                socket: BufReader::new(read),
                buf: Vec::new(),
            };
            let authenticated = auth::Authenticated {
                client: roger_crypto::keychain::SecretIdentity::create_client(
                    state.store.client.home_peer(),
                )
                .unwrap()
                .chain()
                .clone(),
                reader,
                writer,
                control: control.clone(),
            };
            let Admission::Writer(mut r) = handle_connection(authenticated, &mut state).await
            else {
                panic!()
            };
            assert_eq!(r.id, id);
            if id == 1 {
                // Consume the ACK before closing both halves, so the queued
                // EOF is orderly even on streams without half-close.
                let mut ack = String::new();
                BufReader::new(&mut peer).read_line(&mut ack).await.unwrap();
                assert_eq!(
                    serde_json::from_str::<Value>(&ack).unwrap()[CONTROL],
                    "attached"
                );
                peer.write_all(b"{\"rogerOwner\":\"terminate\"}\n")
                    .await
                    .unwrap();
                queued.push((r.id, r.receive().await));
                drop(peer);
                queued.push((r.id, r.receive().await));
                assert!(matches!(queued[1], (_, Ok(None))));
                detach(&mut state, id, &None).unwrap();
            } else {
                for event in queued.drain(..) {
                    on_client(&mut state, event, &None, &mut shutdown)
                        .await
                        .unwrap();
                }
                assert!(!state.lost && !shutdown);
                assert_eq!(state.current.as_ref().unwrap().id, 2);
                deliver(&mut state, json!({"id":7,"result":{}})).await;
                let mut lines = BufReader::new(peer).lines();
                lines.next_line().await.unwrap().unwrap();
                let reply = lines.next_line().await.unwrap().unwrap();
                assert_eq!(serde_json::from_str::<Value>(&reply).unwrap()["id"], 7);
            }
        }
    }

    #[test]
    fn owner_ids_are_fresh_and_disjoint() {
        let (_dir, mut s) = test_state();
        let a = s.fresh_owner_id();
        let b = s.fresh_owner_id();
        assert_ne!(a, b);
        assert_ne!(a, RawJsonRpcId::from(1i64));
    }

    #[tokio::test]
    async fn reverse_ask_is_settled_back_at_the_donor() {
        let (_dir, mut s) = test_state();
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
            let (_dir, mut s) = test_state();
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
                    reverse_pending: 0,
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
        let (_dir, mut s) = test_state();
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
