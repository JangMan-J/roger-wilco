//! Local ACP face over the home Roger peer.
//!
//! Local ACP processes are homed Roger clients: they reach the network only
//! through their home peer's `peer.sock`. This crate launches the local ACP
//! agent process and bridges it over `roger::Client`
//! ACP streams, or bridges a local stdio ACP client to a local or remote agent.

mod acp;
mod appserver;
mod cascade;
pub mod catalog;
mod cli;
mod compaction;
#[cfg(unix)]
mod group;
mod hooks;
mod http_mcp;
mod interaction;
#[cfg(unix)]
mod lend;
mod model_error;
mod msp;
mod observation;
mod open_model;
pub mod outcome;
mod probe;
mod proxy;
mod records;
mod recovery;
pub mod sidecar;
mod state;
mod steering;
mod streamjson;
mod synthesis;
mod target;
mod vendor;

pub use agent_client_protocol::AcpAgentConfig;
use agent_client_protocol::{
    Agent, BoxFuture, ByteStreams, Channel, ConnectTo, Error, RawJsonRpcError, RawJsonRpcId,
    RawJsonRpcMessage, RawJsonRpcNotification, RawJsonRpcParams, RawJsonRpcRequest,
    RawJsonRpcResponse, Role, TransportFrame,
    schema::{MaybeUndefined, ProtocolVersion},
    v2,
};
pub use cli::run;
use futures::StreamExt;
pub use hooks::{
    HookBinding, HookConfigFormat, HookEndpoint, HookEvent, HookEventKind, HookMount, HookOutcome,
    HookReplyStyle, HookRequest, HookServer, HookSpec, HookTransport, OverlaySpec, PendingHookCall,
    PendingHookCalls, SessionStager,
};
use roger::Client;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

/// Launcher boundary for a local ACP agent process.
pub trait AcpLauncher: Send + Sync + 'static {
    fn launch(&self, peer: &str) -> BoxFuture<'_, Result<AcpAgentConfig, Error>>;
}

/// Direct process launcher: runs the same command for every peer.
#[derive(Clone, Debug)]
pub struct ProcessLauncher {
    config: AcpAgentConfig,
}

impl ProcessLauncher {
    pub fn new(config: AcpAgentConfig) -> Self {
        Self { config }
    }
}

impl AcpLauncher for ProcessLauncher {
    fn launch(&self, _peer: &str) -> BoxFuture<'_, Result<AcpAgentConfig, Error>> {
        let config = self.config.clone();
        Box::pin(async move { Ok(config) })
    }
}

fn acp_error(error: impl std::fmt::Display) -> Error {
    Error::internal_error().data(error.to_string())
}

fn client_info() -> Value {
    json!({"name":"roger-acp","version":env!("CARGO_PKG_VERSION")})
}

/// Roger's own offer, independent of an attachment's optional authority.
fn local_offer() -> Value {
    json!(v2::schema::InitializeRequest::new(
        ProtocolVersion::V2,
        v2::schema::Implementation::new("roger-acp", env!("CARGO_PKG_VERSION"))
    ))
}

// A legacy client or a v1 response pin does not change the outbound offer.
fn complete_v2(request: &mut RawJsonRpcRequest) {
    if let Some(RawJsonRpcParams::Object(params)) = &mut request.params {
        match params.get("protocolVersion").and_then(Value::as_u64) {
            Some(1) => {
                params.insert("protocolVersion".into(), json!(2));
                if let Some(info) = params.get("clientInfo").cloned() {
                    params.entry("info").or_insert(info);
                }
                params
                    .entry("clientCapabilities")
                    .or_insert_with(|| json!({}));
            }
            Some(2) => {}
            _ => return,
        }
        params.entry("info").or_insert_with(client_info);
        params.entry("capabilities").or_insert_with(|| json!({}));
        // The host addresses an insertion to a Roger receipt, not a donor ID.
        for name in ["capabilities", "clientCapabilities"] {
            if let Some(caps) = params.get_mut(name) {
                steering::strip_steering_marker(caps);
            }
        }
    }
}

/// Serve one ACP transport, correcting only recognized native protocol errors.
pub async fn serve_agent_with_transport<T: ConnectTo<Agent>>(
    transport: T,
    config: AcpAgentConfig,
) -> Result<(), Error> {
    serve_connection(transport, config, ServeMode::Auto, None, None, true, None).await
}

// The SDK's Stdio wrapper hides the line driver's cooperative finish hook.
// Use its byte transport directly so donor EOF drains replies and closes the
// editor's input even when the editor has not closed its own writer.
fn stdio() -> impl ConnectTo<Agent> {
    // Keep the SDK's I/O adapters: a blocking stdin read on Tokio's pool
    // would hold an embedding application's runtime open during shutdown.
    ByteStreams::new(
        blocking::Unblock::new(std::io::stdout()),
        blocking::Unblock::new(std::io::stdin()),
    )
}

/// Keep the catalog key's protocol on repeated initialization as well as the first offer.
pub async fn serve_catalog_stdio(config: AcpAgentConfig, version: u8) -> Result<(), Error> {
    serve_catalog_stdio_with_auth(config, version, None).await
}

pub async fn serve_catalog_stdio_with_auth(
    config: AcpAgentConfig,
    version: u8,
    auth: Option<Value>,
) -> Result<(), Error> {
    serve_connection(
        stdio(),
        config,
        ServeMode::Pinned(version),
        auth,
        None,
        false,
        None,
    )
    .await
}

/// Present a v2 face, synthesizing only when the live target needs v1.
pub async fn serve_synthesized_stdio(config: AcpAgentConfig) -> Result<(), Error> {
    serve_synthesized_with_transport(stdio(), config).await
}

/// Compatibility entry point for v2-first service over any transport.
pub async fn serve_synthesized_with_transport<T: ConnectTo<Agent>>(
    transport: T,
    config: AcpAgentConfig,
) -> Result<(), Error> {
    serve_connection(
        transport,
        config,
        ServeMode::SynthesizeV2,
        None,
        None,
        true,
        None,
    )
    .await
}

/// How inbound peer streams are served: native negotiation, one pinned
/// protocol, or v1-to-v2 synthesis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServeMode {
    Auto,
    Pinned(u8),
    /// Compatibility spelling of AdaptiveV2 for callers requesting synthesis.
    SynthesizeV2,
    AdaptiveV2,
}

/// Probe v2 first on the live connection and serve native v2 or splice
/// synthesis in-band, without respawning the target.
pub async fn serve_adaptive_v2_with_transport<T: ConnectTo<Agent>>(
    transport: T,
    config: AcpAgentConfig,
) -> Result<(), Error> {
    serve_connection(
        transport,
        config,
        ServeMode::AdaptiveV2,
        None,
        None,
        true,
        None,
    )
    .await
}

/// Stdio face of the adaptive v2-first handshake.
pub async fn serve_adaptive_v2_stdio(config: AcpAgentConfig) -> Result<(), Error> {
    serve_adaptive_v2_stdio_with_auth(config, None).await
}

pub async fn serve_adaptive_v2_stdio_with_auth(
    config: AcpAgentConfig,
    auth: Option<Value>,
) -> Result<(), Error> {
    serve_connection(
        stdio(),
        config,
        ServeMode::AdaptiveV2,
        auth,
        None,
        true,
        None,
    )
    .await
}

/// Serve one ACP transport with explicit mode, hook overlay specification, and subagent policy.
pub async fn serve_with_hooks<T: ConnectTo<Agent>>(
    transport: T,
    config: AcpAgentConfig,
    mode: ServeMode,
    hooks: Option<&HookSpec>,
    allow_subagents: bool,
) -> Result<(), Error> {
    serve_connection(transport, config, mode, None, hooks, allow_subagents, None).await
}

fn replay(channel: Channel, frames: Vec<TransportFrame>) -> Channel {
    if frames.is_empty() {
        return channel;
    }
    let (wrap, peer) = Channel::duplex();
    tokio::spawn(replay_pump(channel, peer, frames));
    wrap
}

async fn forward(mut pipe: Channel) {
    while let Some(frame) = pipe.rx.next().await {
        if pipe.tx.unbounded_send(frame).is_err() {
            break;
        }
    }
}

/// Replay buffered frames into a wrapped channel, then pump both directions.
async fn replay_pump(real: Channel, peer: Channel, injected: Vec<TransportFrame>) {
    for frame in injected {
        if peer.tx.unbounded_send(frame).is_err() {
            return;
        }
    }
    // Half-close each direction independently: EOF on stdin can arrive
    // before the agent flushes replies to requests queued during login.
    tokio::join!(
        forward(Channel::new(real.rx, peer.tx)),
        forward(Channel::new(peer.rx, real.tx))
    );
}

// Only a live endpoint gets an overlay. Discovery and advertisement rechecks
// use the original configuration, without hook arguments or credentials.
pub(crate) async fn serve_connection(
    transport: impl ConnectTo<Agent>,
    config: AcpAgentConfig,
    mode: ServeMode,
    auth: Option<Value>,
    spec: Option<&HookSpec>,
    allow_subagents: bool,
    open_policy: impl Into<open_model::OpenPolicy>,
) -> Result<(), Error> {
    let (host, driver) = transport.into_channel_and_future();
    drive_endpoint(
        driver,
        acp::run(host, |peer| {
            ingest(
                peer,
                config,
                mode,
                auth,
                spec,
                allow_subagents,
                open_policy.into(),
            )
        }),
    )
    .await
}

// One donor lifetime. A recorded open keeps the host's SDK connection
// outside recovery, which may start more than one ingestion lifetime.
async fn ingest(
    mut host: Channel,
    config: AcpAgentConfig,
    mode: ServeMode,
    auth: Option<Value>,
    spec: Option<&HookSpec>,
    allow_subagents: bool,
    mut open_policy: open_model::OpenPolicy,
) -> Result<(), Error> {
    let mut state = Ingress::native(allow_subagents);
    state.msp_adapter = open_policy.msp_adapter;
    state.own_adapter = open_policy.own_adapter;
    state.elicitation = open_policy.elicitation;
    state.permission_policy = open_policy.permission_policy;
    let accepts_policy =
        open_policy.tool_policy.is_some() || spec.is_some_and(|s| s.deny_policy.is_some());
    state.policy = open_policy
        .local_interactions
        .then(|| open_policy.tool_policy.take().unwrap_or_default());
    // Resolve the client's override once, before staging any startup hook.
    // Without an offer the configured permission policy remains in force.
    let mut initialize_id = None;
    if state.policy.is_some() && accepts_policy {
        let Some(first) = host.rx.next().await else {
            return Ok(());
        };
        if let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = &first
            && request.method.as_ref() == "initialize"
        {
            initialize_id = Some(request.id.clone());
            match interaction::Policy::from_offer(request) {
                Ok(Some(policy)) => state.policy = Some(policy),
                Ok(None) => {}
                Err(error) => return reject_offer(&host, request.id.clone(), error),
            }
        }
        host = replay(host, vec![first]);
    }
    let mut child = config.clone();
    if let Some(spec) = open_policy.sidecar_rpc.clone() {
        open_policy.sidecar_client = Some(sidecar::SidecarClient::prepare(&mut child, spec));
    }
    let _lifetime = if let Some(spec) = spec {
        let (server, endpoint, pending, rx) = HookServer::bind(spec).await?;
        let exe = std::env::current_exe().map_err(acp_error)?;
        let result = match state.policy.as_ref() {
            Some(policy) => HookMount::stage_with_policy(spec, &endpoint, &exe, policy.denied()),
            None => HookMount::stage(spec, &endpoint, &exe),
        };
        let mount = match result {
            Ok(mount) => mount,
            Err(error) => {
                return match initialize_id {
                    Some(id) => reject_offer(&host, id, error),
                    None => Err(error),
                };
            }
        };
        let (name, value) = mount.env();
        child = child
            .env(name, value)
            .args(mount.extra_args().iter().cloned());
        state.tools.pending_hooks = Some(pending);
        state.hooks = Some(rx);
        state.session_stager = mount.session_stager();
        Some((server, mount))
    } else {
        None
    };
    if matches!(mode, ServeMode::AdaptiveV2 | ServeMode::SynthesizeV2) {
        return serve_adaptive_endpoint(host, config, auth, child, state, open_policy).await;
    }
    serve_endpoint(host, config, mode, auth, child, state, open_policy).await
}

fn reject_offer(host: &Channel, id: RawJsonRpcId, error: Error) -> Result<(), Error> {
    let reply = RawJsonRpcResponse::new(id, Err(Box::new(error.into())));
    host.tx
        .unbounded_send(TransportFrame::Single(reply.into()))
        .map_err(acp_error)
}

async fn serve_adaptive_endpoint(
    host: Channel,
    config: AcpAgentConfig,
    auth: Option<Value>,
    endpoint: AcpAgentConfig,
    mut state: Ingress,
    open_policy: open_model::OpenPolicy,
) -> Result<(), Error> {
    let detected = Arc::new(std::sync::atomic::AtomicU8::new(2));
    let detected_for_serve = detected.clone();
    let (mut client, observer) = Channel::duplex();
    let (mut agent, ingress) = Channel::duplex();
    let pid_slot = open_policy
        .sidecar_client
        .as_ref()
        .map(|client| client.pid_slot());
    let connect = target::connect(endpoint, ingress, pid_slot, open_policy.records.clone());
    let vendor_rpc = open_policy.vendor_rpc.clone();
    let wire_events = open_policy.wire_events.clone();
    let context_usage = open_policy.context_usage.clone();
    let compaction = open_policy
        .sidecar_client
        .clone()
        .and_then(compaction::start);
    let mut steering = open_policy.v1_steering;
    let serve = async move {
        let Some(mut first) = client.rx.next().await else {
            return Ok(());
        };
        let init_request = match &mut first {
            TransportFrame::Single(RawJsonRpcMessage::Request(request))
                if request.method.as_ref() == "initialize" =>
            {
                if let Err(error) = state.prepare_offer(request) {
                    let reply =
                        RawJsonRpcResponse::new(request.id.clone(), Err(Box::new(error.into())));
                    client
                        .tx
                        .unbounded_send(TransportFrame::Single(reply.into()))
                        .map_err(acp_error)?;
                    return Ok(());
                }
                steering &= matches!(&request.params, Some(RawJsonRpcParams::Object(p))
                    if p.get("capabilities").is_some_and(|caps|
                       caps["_meta"][steering::STEERING] == steering::STEERING_VERSION));
                complete_v2(request);
                if let Some(RawJsonRpcParams::Object(params)) = &mut request.params {
                    synthesis::offer_compatibility(params);
                }
                request.clone()
            }
            _ => {
                let wrap = replay(client, vec![first]);
                return negotiate(wrap, agent, None, &config, state, auth).await;
            }
        };
        agent.tx.unbounded_send(first).map_err(acp_error)?;
        let mut agent_buffer = Vec::new();
        let mut client_buffer = Vec::new();
        let mut plain_retry = None;
        let reply = loop {
            tokio::select! {
                frame = state.next_agent(&mut agent) => {
                    let Some(frame) = frame else { return Ok(()) };
                    if let TransportFrame::Single(RawJsonRpcMessage::Response(response)) = &frame
                        && response.id() == &init_request.id
                    {
                        // A strict decoder may reject legacy aliases. Retry v2 without them.
                        if plain_retry.is_none()
                            && matches!(response, RawJsonRpcResponse::Error { error, .. } if error.code == -32602)
                            && let Some(RawJsonRpcParams::Object(params)) = &init_request.params
                            && params.get("protocolVersion").and_then(Value::as_u64) == Some(2)
                        {
                            let mut plain = init_request.clone();
                            if let Some(RawJsonRpcParams::Object(params)) = &mut plain.params {
                                params.remove("clientCapabilities");
                                params.remove("clientInfo");
                            }
                            agent.tx.unbounded_send(TransportFrame::Single(plain.clone().into())).map_err(acp_error)?;
                            plain_retry = Some(plain);
                            continue;
                        }
                        break frame;
                    }
                    agent_buffer.push(frame);
                }
                // With configured auth, keep even a half-close behind login.
                frame = client.rx.next(), if auth.is_none() => {
                    let Some(frame) = frame else { return Ok(()) };
                    client_buffer.push(frame);
                }
            }
        };
        // The selected version decides the wire, not an optional session marker.
        // Keep malformed replies and unrelated errors on the original request.
        let legacy = matches!(&reply,
            TransportFrame::Single(RawJsonRpcMessage::Response(
                RawJsonRpcResponse::Result { result, .. }
            )) if result["protocolVersion"] == 1
        );
        if !legacy {
            detected_for_serve.store(2, std::sync::atomic::Ordering::Relaxed);
            state.pending.insert(
                init_request.id.clone(),
                Pending::Initialize(Some(plain_retry.unwrap_or(init_request))),
            );
            agent_buffer.push(reply);
            let wrap = replay(agent, agent_buffer);
            let client = replay(client, client_buffer);
            negotiate(
                client,
                wrap,
                Some(&[ProtocolVersion::V2]),
                &config,
                state,
                auth,
            )
            .await
        } else {
            detected_for_serve.store(1, std::sync::atomic::Ordering::Relaxed);
            // Reuse the negotiated connection. Synthesis consumes the saved reply.
            let mut injected = vec![TransportFrame::Single(RawJsonRpcMessage::Request(
                init_request,
            ))];
            injected.extend(client_buffer);
            let client_wrap = replay(client, injected);
            let (outer, inner) = Channel::duplex();
            let (wrap, peer) = Channel::duplex();
            tokio::spawn(swallow_initialize_pump(agent, peer, reply, agent_buffer));
            state.setup_init = None;
            tokio::try_join!(
                synthesis::run(
                    client_wrap,
                    outer,
                    state.hooks.take(),
                    state.session_stager.take(),
                    std::mem::take(&mut state.subagents),
                    steering,
                    vendor_rpc,
                    wire_events,
                    context_usage,
                    compaction,
                ),
                negotiate(
                    inner,
                    wrap,
                    Some(&[ProtocolVersion::V1]),
                    &config,
                    state,
                    auth
                )
            )?;
            Ok(())
        }
    };
    observation::run(host, observer, open_policy, Some(detected), async {
        tokio::try_join!(connect, serve)?;
        Ok(())
    })
    .await
}

/// The target already answered the v2 offer with a v1 Result: swallow the
/// lowered initialize synthesis emits, answer it with the tap reply re-anchored
/// to the lowered id, then pump the live connection bidirectionally.
async fn swallow_initialize_pump(
    real: Channel,
    mut peer: Channel,
    reply: TransportFrame,
    mut buffer: Vec<TransportFrame>,
) {
    if let Some(frame) = peer.rx.next().await {
        let lowered_id = match &frame {
            TransportFrame::Single(RawJsonRpcMessage::Request(request))
                if request.method.as_ref() == "initialize" =>
            {
                Some(request.id.clone())
            }
            _ => {
                let _ = real.tx.unbounded_send(frame);
                None
            }
        };
        let mut rewritten = reply;
        if let Some(id) = lowered_id {
            match &mut rewritten {
                TransportFrame::Single(RawJsonRpcMessage::Response(
                    RawJsonRpcResponse::Result { id: rid, .. },
                )) => *rid = id,
                TransportFrame::Single(RawJsonRpcMessage::Response(
                    RawJsonRpcResponse::Error { id: rid, .. },
                )) => *rid = id,
                _ => {}
            }
        }
        // Keep pre-initialize notifications ahead of the reply, not in the
        // following session's setup stream.
        buffer.push(rewritten);
        replay_pump(real, peer, buffer).await;
    }
}

async fn serve_endpoint(
    host: Channel,
    config: AcpAgentConfig,
    mode: ServeMode,
    auth: Option<Value>,
    endpoint: AcpAgentConfig,
    state: Ingress,
    open_policy: open_model::OpenPolicy,
) -> Result<(), Error> {
    let detected = Arc::new(std::sync::atomic::AtomicU8::new(match mode {
        ServeMode::Pinned(1) => 1,
        _ => 2,
    }));
    let versions: Option<&[ProtocolVersion]> = match mode {
        ServeMode::Auto => None,
        ServeMode::Pinned(1) => Some(&[ProtocolVersion::V1]),
        ServeMode::Pinned(2) => Some(&[ProtocolVersion::V2]),
        _ => return Err(Error::invalid_params().data("unknown ACP catalog version")),
    };
    let (client, observer) = Channel::duplex();
    let (agent, ingress) = Channel::duplex();
    let pid_slot = open_policy
        .sidecar_client
        .as_ref()
        .map(|client| client.pid_slot());
    let records = open_policy.records.clone();
    let serve = async move {
        tokio::try_join!(
            target::connect(endpoint, ingress, pid_slot, records),
            negotiate(client, agent, versions, &config, state, auth)
        )?;
        Ok::<(), Error>(())
    };
    observation::run(host, observer, open_policy, Some(detected), serve).await
}

// A clean transport EOF can precede both the child's exit and its final
// diagnostic. Keep the supervisor alive; it owns the bounded shutdown.
async fn drive_endpoint(
    driver: Option<agent_client_protocol::ConnectionDriver>,
    serve: impl Future<Output = Result<(), Error>>,
) -> Result<(), Error> {
    let Some(mut driver) = driver else {
        return serve.await;
    };
    tokio::pin!(serve);
    tokio::select! {
        result = &mut driver => {
            result?;
            serve.await
        }
        result = &mut serve => {
            result?;
            let _ = driver.request_finish();
            driver.await
        }
    }
}

// Correlate setup, listing and repair with client requests only. Agent-issued
// requests use a separate ID space.
enum Pending {
    Initialize(Option<RawJsonRpcRequest>),
    Status,
    List {
        cursor: Option<String>,
        filter_cwd: Option<String>,
        archived: v2::schema::SessionArchiveFilter,
    },
    New(String),
    Fork {
        source: String,
        cwd: String,
    },
    Archive(String, bool),
    Title(String),
    Close(String),
    Delete(String),
    Restore {
        id: String,
        cwd: String,
        snapshot: Option<v2::schema::StateUpdate>,
        title: MaybeUndefined<String>,
    },
}

// Only observed identities, not a second history. Only active sessions can
// supplement a page; the peer owns saved rows and pagination.
#[derive(Default)]
struct NativeSession {
    open: Option<OpenSession>,
    archived: bool,
    title: Option<String>,
}

struct OpenSession {
    cwd: String,
    state: Option<v2::schema::StateUpdate>,
}

// One connection can host several parents. A child hook can precede the
// setup reply, so the warning budget cannot depend on an open-session row.
// Keep it through close/resume and share it between hook and wire reports.
#[derive(Default)]
enum Subagents {
    #[default]
    Allowed,
    Disabled(HashSet<String>),
}

impl Subagents {
    fn new(allow_subagents: bool) -> Self {
        if allow_subagents {
            Self::Allowed
        } else {
            Self::Disabled(HashSet::new())
        }
    }

    fn allowed(&self) -> bool {
        matches!(self, Self::Allowed)
    }

    fn filter_background(state: &mut Value) {
        if let Some(background) = state.get_mut("background").and_then(Value::as_array_mut) {
            background.retain(|item| item["type"] != "subagent");
        }
    }

    fn retain_params(&mut self, params: &mut Value) -> bool {
        params.as_object_mut().is_none_or(|p| self.retain(p))
    }

    // Hide disabled children in both announcements and background snapshots.
    // Leave tool patches (including child references) and usage untouched.
    fn retain(&mut self, params: &mut serde_json::Map<String, Value>) -> bool {
        let Self::Disabled(warned) = self else {
            return true;
        };
        if let Some(update) = params.get_mut("update")
            && update["sessionUpdate"] == "state_update"
        {
            Self::filter_background(update);
            return true;
        }
        let Some(parent) = params.get("sessionId").and_then(Value::as_str) else {
            return true;
        };
        let Some(update) = params.get("update") else {
            return true;
        };
        if update["sessionUpdate"] != "subagent_update"
            || !update["sessionId"]
                .as_str()
                .is_some_and(|child| !child.is_empty() && child != parent)
        {
            return true;
        }
        if !warned.insert(parent.to_owned()) {
            return false;
        }
        params.insert(
            "update".into(),
            json!({
                "sessionUpdate": "notice", "severity": "warning",
                "title": "Child subagent observed while subagents are disabled"
            }),
        );
        true
    }
}

#[derive(Default)]
struct Ingress {
    policy: Option<interaction::Policy>,
    permission_policy: catalog::PermissionPolicy,
    elicitation: Option<catalog::ElicitationPolicy>,
    forward_forms: bool,
    question_serial: u64,
    msp_adapter: bool,
    own_adapter: bool,
    subagents: Subagents,
    version: Option<u64>,
    started: bool,
    pending: HashMap<RawJsonRpcId, Pending>,
    tools: observation::Tools,
    hooks: Option<tokio::sync::mpsc::UnboundedReceiver<HookRequest>>,
    session_stager: Option<SessionStager>,
    // Only native ingress uses this slot. Synthesis lowers its own setup.
    setup_init: Option<Value>,
    sessions: BTreeMap<String, NativeSession>,
    local_status: bool,
}

impl Ingress {
    fn native(allow_subagents: bool) -> Self {
        Self {
            subagents: Subagents::new(allow_subagents),
            setup_init: Some(Value::Null),
            ..Self::default()
        }
    }

    fn status(&self, frame: &TransportFrame) -> Option<RawJsonRpcResponse> {
        if !self.local_status {
            return None;
        }
        let TransportFrame::Single(RawJsonRpcMessage::Request(r)) = frame else {
            return None;
        };
        if r.method.as_ref() != "session/status" {
            return None;
        }
        let sid = match &r.params {
            Some(RawJsonRpcParams::Object(p)) => p.get("sessionId").and_then(Value::as_str),
            _ => None,
        };
        let answer = match sid {
            None => Err(RawJsonRpcError::new(-32602, "Invalid params")),
            Some(sid) => match self.sessions.get(sid) {
                Some(session) => {
                    use v2::schema::{SessionStatus, SessionStatusResponse};
                    Ok(match &session.open {
                        Some(open) => json!(
                            SessionStatusResponse::new(SessionStatus::Open)
                                .state(open.state.clone())
                        ),
                        None => json!(SessionStatusResponse::new(SessionStatus::Saved)),
                    })
                }
                None => Err(Error::from(v2::schema::Error::session_not_found(sid)).into()),
            },
        };
        Some(RawJsonRpcResponse::new(
            r.id.clone(),
            answer.map_err(Box::new),
        ))
    }

    fn restoring(&mut self, sid: &str) -> Option<&mut Pending> {
        self.pending
            .values_mut()
            .find(|item| matches!(item, Pending::Restore { id, .. } if id == sid))
    }

    fn close(&mut self, sid: &str) {
        if let Some(session) = self.sessions.get_mut(sid) {
            session.open = None;
        }
    }

    fn supplement_list(
        &mut self,
        result: &mut Value,
        filter_cwd: Option<&str>,
        archived: v2::schema::SessionArchiveFilter,
    ) {
        use v2::schema::{SessionArchiveFilter, SessionInfo};
        let Some(rows) = result.get_mut("sessions").and_then(Value::as_array_mut) else {
            return;
        };
        let reports_archive = self
            .setup_init
            .as_ref()
            .is_some_and(|init| init["capabilities"]["session"]["archive"].is_object());
        let mut listed = HashSet::new();
        for row in rows.iter_mut() {
            let Some(id) = row["sessionId"].as_str() else {
                continue;
            };
            listed.insert(id.to_owned());
            // A listed identity is enough for fallback status, not a reason to
            // retain the peer's catalog when it already answers status itself.
            if !self.local_status && !self.sessions.contains_key(id) {
                continue;
            }
            let session = self.sessions.entry(id.to_owned()).or_default();
            if let Some(flag) = row["archived"].as_bool() {
                session.archived = flag;
            }
            if row.get("title").is_none()
                && let Some(title) = &session.title
            {
                row["title"] = json!(title);
            }
        }
        rows.extend(self.sessions.iter().filter_map(|(id, session)| {
            let active = session.open.as_ref()?;
            let matches = match archived {
                SessionArchiveFilter::Only => session.archived,
                SessionArchiveFilter::Include => true,
                SessionArchiveFilter::Exclude => !session.archived,
                _ => false,
            };
            if !matches || listed.contains(id) || filter_cwd.is_some_and(|cwd| cwd != active.cwd) {
                return None;
            }
            Some(json!(
                SessionInfo::new(id.as_str(), active.cwd.as_str())
                    .title(session.title.clone())
                    .archived(reports_archive.then_some(session.archived))
            ))
        }));
    }

    fn deliver(&mut self, client: &Channel, mut frame: TransportFrame) -> Result<(), Error> {
        if let TransportFrame::Single(RawJsonRpcMessage::Notification(n)) = &mut frame
            && n.method.as_ref() == "session/update"
            && let Some(RawJsonRpcParams::Object(params)) = &mut n.params
            && !self.subagents.retain(params)
        {
            return Ok(());
        }
        self.tools.deliver(client, frame)
    }

    fn lower_setup(&self, frame: &mut TransportFrame) {
        if let Some(init) = &self.setup_init
            && init.is_object()
            && let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = frame
            && matches!(
                request.method.as_ref(),
                "session/new" | "session/resume" | "session/load" | "session/fork"
            )
            && let Some(RawJsonRpcParams::Object(params)) = &mut request.params
        {
            let mut setup = Value::Object(std::mem::take(params));
            synthesis::lower_setup(init, &mut setup, self.subagents.allowed());
            *params = setup
                .as_object_mut()
                .map(std::mem::take)
                .expect("setup stays an object");
        }
    }

    fn request(
        &mut self,
        request: &mut RawJsonRpcRequest,
        versions: Option<&[ProtocolVersion]>,
    ) -> Result<(), Error> {
        if request.method.as_ref() == "initialize" {
            self.prepare_offer(request)?;
        }
        let initializing = !self.started && request.method.as_ref() == "initialize";
        if initializing && let Some(versions) = versions {
            select_version(request, versions)?;
        }
        if request.method.as_ref() == "initialize" {
            complete_v2(request);
        }
        // A reused in-flight id cannot unambiguously identify a repair.
        if self.pending.remove(&request.id).is_some() {
            return Ok(());
        }
        let pending = if initializing {
            let first = self.version.is_none() && self.pending.is_empty();
            Pending::Initialize(first.then(|| request.clone()))
        } else {
            self.started |= self.version.is_some();
            let field = |key: &str| match &request.params {
                Some(RawJsonRpcParams::Object(params)) => {
                    params.get(key).and_then(Value::as_str).map(str::to_owned)
                }
                _ => None,
            };
            let v2 = self.version == Some(2);
            let tracked = match request.method.as_ref() {
                "session/new" if v2 || self.session_stager.is_some() => {
                    Some(Pending::New(field("cwd").unwrap_or_default()))
                }
                "session/fork" if v2 => field("sessionId").map(|source| Pending::Fork {
                    source,
                    cwd: field("cwd").unwrap_or_default(),
                }),
                "session/archive" | "session/unarchive" if v2 => field("sessionId")
                    .map(|id| Pending::Archive(id, request.method.as_ref() == "session/archive")),
                "session/set_title" if v2 => field("sessionId").map(Pending::Title),
                "session/status" if v2 => Some(Pending::Status),
                "session/close" if v2 => field("sessionId").map(Pending::Close),
                "session/delete" if v2 => field("sessionId").map(Pending::Delete),
                "session/list" => {
                    let cursor = field("cursor");
                    (v2 || cursor.is_some()).then(|| Pending::List {
                        cursor,
                        filter_cwd: field("cwd"),
                        archived: field("archived")
                            .and_then(|s| serde_json::from_value(json!(s)).ok())
                            .unwrap_or(v2::schema::SessionArchiveFilter::Exclude),
                    })
                }
                "session/load" | "session/resume" if matches!(self.version, Some(1 | 2)) => {
                    field("sessionId").map(|id| Pending::Restore {
                        id,
                        cwd: field("cwd").unwrap_or_default(),
                        snapshot: None,
                        title: MaybeUndefined::Undefined,
                    })
                }
                _ => None,
            };
            let Some(pending) = tracked else {
                return Ok(());
            };
            pending
        };
        self.pending.insert(request.id.clone(), pending);
        Ok(())
    }

    async fn response(
        &mut self,
        frame: &mut TransportFrame,
        config: &AcpAgentConfig,
        versions: Option<&[ProtocolVersion]>,
    ) -> Option<http_mcp::Handshake> {
        use serde::Deserialize;
        use v2::schema::{
            ForkSessionResponse, IdleStateUpdate, SetSessionTitleResponse, StateUpdate,
        };
        if self.version == Some(2)
            && !self.subagents.allowed()
            && let TransportFrame::Single(RawJsonRpcMessage::Notification(n)) = &mut *frame
            && n.method.as_ref() == "session/update"
            && let Some(RawJsonRpcParams::Object(p)) = &mut n.params
            && let Some(update) = p.get_mut("update")
            && update["sessionUpdate"] == "state_update"
        {
            Subagents::filter_background(update);
        }
        if self.version == Some(2)
            && let TransportFrame::Single(RawJsonRpcMessage::Notification(n)) = &*frame
            && let Some(RawJsonRpcParams::Object(p)) = &n.params
            && let Some(sid) = p.get("sessionId").and_then(Value::as_str)
        {
            match n.method.as_ref() {
                "session/close" => self.close(sid),
                "session/delete" => {
                    self.sessions.remove(sid);
                }
                "session/update" if let Some(update) = p.get("update") => {
                    // Current state and metadata can precede the resume ACK.
                    // Commit them only on success, including an explicit title clear.
                    match update["sessionUpdate"].as_str() {
                        Some("session_info_update") if update.get("title").is_some() => {
                            if let Ok(info) = v2::schema::SessionInfoUpdate::deserialize(update)
                                && !info.title.is_undefined()
                            {
                                if let Some(Pending::Restore { title, .. }) = self.restoring(sid) {
                                    *title = info.title;
                                } else if let Some(session) = self.sessions.get_mut(sid) {
                                    session.title = info.title.take();
                                }
                            }
                        }
                        Some("state_update") if self.local_status => {
                            let state = v2::schema::StateUpdate::deserialize(update).ok();
                            if let Some(Pending::Restore { snapshot, .. }) = self.restoring(sid) {
                                *snapshot = state;
                            } else if let Some(open) =
                                self.sessions.get_mut(sid).and_then(|s| s.open.as_mut())
                            {
                                open.state = state;
                            }
                        }
                        _ => {}
                    }
                }
                _ => {}
            }
        }
        let TransportFrame::Single(RawJsonRpcMessage::Response(reply)) = frame else {
            return None;
        };
        let pending = self.pending.remove(reply.id())?;
        // A successful lower-version reply is legal on an open negotiation, but
        // not on a native catalog key. A v1 prompt result isn't a v2 receipt.
        if let (Pending::Initialize(_), Some([pinned]), RawJsonRpcResponse::Result { result, id }) =
            (&pending, versions, &*reply)
            && let supported = probe::negotiated(result)
            && supported != Some(*pinned)
        {
            let error: Error = match supported {
                Some(version) => {
                    v2::schema::Error::unsupported_protocol_version(*pinned, &[version]).into()
                }
                None => Error::invalid_request().data("Missing or invalid protocolVersion"),
            };
            *reply = RawJsonRpcResponse::new(id.clone(), Err(Box::new(error.into())));
            return None;
        }
        if let (Pending::New(_) | Pending::Fork { .. }, RawJsonRpcResponse::Result { result, id }) =
            (&pending, &*reply)
            && let Some(sid) = result.get("sessionId").and_then(Value::as_str)
            && let Some(stager) = &self.session_stager
            && let Err(err) = stager.stage_session(sid)
        {
            *reply = RawJsonRpcResponse::new(id.clone(), Err(Box::new(err.into())));
            return None;
        }
        match (pending, reply) {
            (Pending::Initialize(offer), RawJsonRpcResponse::Result { result, .. }) => {
                // Only Roger's own v2 adapters address steering to the ACP receipt.
                // External native peers cannot opt into this contract via metadata.
                if !self.own_adapter
                    && let Some(session) = result.pointer_mut("/capabilities/session")
                {
                    steering::strip_steering_marker(session);
                }
                if let Some(init) = &mut self.setup_init {
                    init.clone_from(result);
                }
                drop_snake_case_twins(result);
                self.version = result["protocolVersion"].as_u64();
                self.sessions.clear();
                if self.version == Some(2)
                    && result["capabilities"]["session"].is_object()
                    && result["capabilities"]["session"]["status"].is_null()
                {
                    result["capabilities"]["session"]["status"] = json!({});
                    self.local_status = true;
                } else {
                    self.local_status = false;
                }
                #[cfg(unix)]
                if lend::Profile::from_config(config).is_some() {
                    lend::advertise(result);
                    return None;
                }
                if self.pending.is_empty()
                    && let Some(request) = offer
                    && let Some(bridge) = http_mcp::Handshake::capture(request, result)
                {
                    return Some(bridge);
                }
                probe::expand_advertisement(config, result).await;
            }
            (request, RawJsonRpcResponse::Result { result, .. }) if self.version == Some(2) => {
                match request {
                    Pending::New(cwd) => {
                        if let Some(id) = result["sessionId"].as_str() {
                            // vocab-allow: ACP StateUpdate variant
                            let state = Some(StateUpdate::Idle(IdleStateUpdate::new()));
                            self.sessions.entry(id.to_owned()).or_default().open =
                                Some(OpenSession { cwd, state });
                        }
                    }
                    Pending::Fork { source, cwd } => {
                        if let Ok(fork) = ForkSessionResponse::deserialize(&*result)
                            && fork.session_id.0.as_ref() != source
                        {
                            // A fork copies history, not live work or background entities.
                            let id = fork.session_id.to_string();
                            let stopped = IdleStateUpdate::new().background(Vec::new());
                            // vocab-allow: ACP StateUpdate variant
                            let state = Some(StateUpdate::Idle(stopped));
                            self.sessions.entry(id).or_default().open =
                                Some(OpenSession { cwd, state });
                        }
                    }
                    Pending::Restore {
                        id,
                        cwd,
                        snapshot,
                        title,
                    } => {
                        let session = self.sessions.entry(id).or_default();
                        session.open = Some(OpenSession {
                            cwd,
                            state: snapshot,
                        });
                        if !title.is_undefined() {
                            session.title = title.take();
                        }
                    }
                    Pending::Archive(id, archived) => {
                        let session = self.sessions.entry(id).or_default();
                        session.archived = archived;
                        if archived {
                            session.open = None;
                        }
                    }
                    Pending::Title(id) => {
                        if let Ok(stored) = SetSessionTitleResponse::deserialize(&*result) {
                            self.sessions.entry(id).or_default().title = Some(stored.title);
                        }
                    }
                    Pending::Status => {
                        if !self.subagents.allowed()
                            && let Some(state) = result.get_mut("state")
                        {
                            Subagents::filter_background(state);
                        }
                    }
                    Pending::Close(sid) => self.close(&sid),
                    Pending::Delete(sid) => {
                        self.sessions.remove(&sid);
                    }
                    Pending::List {
                        filter_cwd,
                        archived,
                        ..
                    } => self.supplement_list(result, filter_cwd.as_deref(), archived),
                    Pending::Initialize(_) => unreachable!(),
                }
            }
            (request, RawJsonRpcResponse::Error { error, .. })
                if error.code == -32603
                    || (error.code == -32602 && matches!(request, Pending::Restore { .. })) =>
            {
                request.repair(error);
            }
            _ => {}
        }
        None
    }
}

impl Pending {
    fn repair(self, error: &mut RawJsonRpcError) {
        let existing = match &error.data {
            MaybeUndefined::Value(serde_json::Value::Object(data)) => Some(data.clone()),
            _ => None,
        };
        let data_details = existing
            .as_ref()
            .and_then(|data| data.get("details"))
            .and_then(|d| d.as_str())
            .map(str::to_owned);
        let message = (*error.message).to_owned();
        // Prefer the structured diagnostic; fall back to a non-generic message
        // so backends that report lookup failures without data still repair.
        let diagnostic = match data_details.clone() {
            Some(details) => details,
            None if message != "Internal error" => message.clone(),
            None => return,
        };
        // A backend failure on the same method is not a bad cursor or a
        // missing session. Require a specific diagnostic, not just -32603.
        match self {
            Self::List {
                cursor: Some(cursor),
                ..
            } if message == "Internal error"
                && data_details.is_some()
                && diagnostic.strip_prefix("invalid cursor: ") == Some(&cursor)
                && existing
                    .as_ref()
                    .and_then(|data| data.get("cursor"))
                    .is_none_or(|v| v == &cursor) =>
            {
                error.code = -32602;
                error.message = "Invalid params".into();
            }
            Self::Restore { id, .. }
                if !id.is_empty()
                    && existing
                        .as_ref()
                        .and_then(|data| data.get("sessionId"))
                        .is_none_or(|v| v == &id)
                    && missing_session(&diagnostic, &id) =>
            {
                error.code = -32002;
                error.message = "Resource not found".into();
                let mut data = existing.unwrap_or_default();
                data.insert("sessionId".into(), id.into());
                data.insert("details".into(), diagnostic.into());
                error.data = MaybeUndefined::Value(serde_json::Value::Object(data));
            }
            _ => {}
        }
    }
}

// The session id is opaque to the ACP client. Recognize the backend's lookup
// diagnostics only when they identify this particular requested id.
// ACP reserves every root name of a specification type for future versions;
// custom data belongs in `_meta`. Some agents repeat capability keys in
// snake_case next to the camelCase original. Drop only such exact twins, so a
// newer camelCase field Roger does not know yet still passes through, and a
// snake_case key without a twin, which carries data, is left as sent.
fn drop_snake_case_twins(value: &mut serde_json::Value) {
    let serde_json::Value::Object(map) = value else {
        return;
    };
    let twins: Vec<String> = map
        .keys()
        .filter(|key| !key.starts_with('_') && key.contains('_'))
        .filter(|key| map.contains_key(&snake_to_camel(key)))
        .cloned()
        .collect();
    for key in twins {
        map.remove(&key);
    }
    for (key, child) in map.iter_mut() {
        if key != "_meta" {
            drop_snake_case_twins(child);
        }
    }
}

fn snake_to_camel(key: &str) -> String {
    let mut out = String::with_capacity(key.len());
    let mut upper = false;
    for ch in key.chars() {
        if ch == '_' {
            upper = true;
        } else if upper {
            out.extend(ch.to_uppercase());
            upper = false;
        } else {
            out.push(ch);
        }
    }
    out
}

fn missing_session(details: &str, id: &str) -> bool {
    if details.strip_prefix("Invalid params: Unknown sessionId: ") == Some(id) {
        return true;
    }
    if details
        .strip_prefix("Failed to read session ")
        .and_then(|rest| rest.strip_suffix("; retry, or load it with session/load"))
        == Some(id)
    {
        return true;
    }
    if details.strip_prefix("no rollout found for thread id ") == Some(id) {
        return true;
    }
    if let Some((_, value)) = details.split_once(". Provided value \"") {
        return value.strip_suffix("\" is not a UUID and does not match any session title.")
            == Some(id);
    }
    if let Some(suffix) = details.strip_prefix(
        "invalid session id: invalid character: expected an optional prefix of `urn:uuid:` followed by [0-9a-fA-F-], found ",
    ) && let Some((index, ch)) = id.strip_prefix("urn:uuid:").unwrap_or(id).char_indices()
        .find(|(_, ch)| !ch.is_ascii_hexdigit() && *ch != '-')
    {
        return suffix == format!("`{ch}` at {}", index + 1);
    }
    id.len() != 32
        && id.bytes().all(|b| b.is_ascii_hexdigit())
        && details
            == format!(
                "invalid session id: invalid length: expected length 32 for simple format, found {}",
                id.len()
            )
}

fn headless_method(version: u8, init: &Value, params: &Value) -> Result<&'static str, String> {
    let (method, key) = if version == 1 {
        ("authenticate", "id")
    } else {
        ("auth/login", "methodId")
    };
    let advertised = init["authMethods"].as_array().is_some_and(|methods| {
        methods.iter().any(|m| {
            m[key] == params["methodId"]
                && (m["type"] == "agent" || (version == 1 && m.get("type").is_none()))
        })
    });
    if !advertised {
        return Err(format!(
            "{method}: configured method not advertised for agent auth"
        ));
    }
    Ok(method)
}

async fn matching_response(
    ingress: &mut Ingress,
    agent: &mut Channel,
    id: &RawJsonRpcId,
    buffered: &mut Vec<TransportFrame>,
) -> Option<RawJsonRpcResponse> {
    while let Some(frame) = ingress.next_agent(agent).await {
        match frame {
            TransportFrame::Single(RawJsonRpcMessage::Response(response))
                if response.id() == id =>
            {
                return Some(response);
            }
            other => buffered.push(other),
        }
    }
    None
}

async fn perform_headless_auth(
    ingress: &mut Ingress,
    agent: &mut Channel,
    version: u8,
    init: &Value,
    params: Value,
    buffered: &mut Vec<TransportFrame>,
) -> Result<(), Box<RawJsonRpcError>> {
    let internal = |why: String| Box::new(RawJsonRpcError::from(acp_error(why)));
    let method = headless_method(version, init, &params).map_err(internal)?;
    let id = RawJsonRpcId::from("roger-headless-auth".to_owned());
    let request = RawJsonRpcRequest {
        id: id.clone(),
        method: method.into(),
        params: RawJsonRpcParams::from_value(params).map_err(|e| Box::new(e.into()))?,
    };
    let closed = || internal(format!("{method}: agent closed during authentication"));
    agent
        .tx
        .unbounded_send(TransportFrame::Single(request.into()))
        .map_err(|_| closed())?;
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(15),
        matching_response(ingress, agent, &id, buffered),
    )
    .await
    .map_err(|_| internal(format!("{method}: authentication timed out")))?
    .ok_or_else(closed)?;
    match response {
        RawJsonRpcResponse::Result { .. } => Ok(()),
        RawJsonRpcResponse::Error { error, .. } => Err(error),
    }
}

async fn negotiate(
    mut client: Channel,
    mut agent: Channel,
    versions: Option<&[ProtocolVersion]>,
    config: &AcpAgentConfig,
    mut ingress: Ingress,
    mut auth: Option<Value>,
) -> Result<(), Error> {
    let mut service = tokio::task::JoinSet::new();
    let mut bridge_tag: Option<String> = None;
    #[cfg(unix)]
    let mut lend = lend::Profile::from_config(config)
        .map(|p| lend::Relay::new(p, ingress.tools.pending_hooks.clone()))
        .transpose()?;
    let mut hooks = ingress.hooks.take();
    loop {
        // Leave pipelined requests in the client FIFO until login completes.
        let waiting = auth.is_some()
            && ingress
                .pending
                .values()
                .any(|p| matches!(p, Pending::Initialize(_)));
        // Capture the instant before selecting: the event receiver borrows the relay mutably.
        #[cfg(unix)]
        let lend_at = lend.as_ref().map(lend::Relay::deadline);
        #[cfg(not(unix))]
        let lend_at: Option<tokio::time::Instant> = None;
        let lend_timer = async {
            match lend_at {
                // no-poll: expire pending MCP requests at the earliest call deadline.
                Some(at) => tokio::time::sleep_until(at).await,
                None => std::future::pending().await,
            }
        };
        #[cfg(unix)]
        let lend_event = async {
            match &mut lend {
                Some(relay) => relay.events.recv().await,
                None => std::future::pending().await,
            }
        };
        #[cfg(not(unix))]
        let lend_event = std::future::pending::<Option<()>>();
        tokio::select! {
            _ = lend_timer => {
                #[cfg(unix)]
                if let Some(relay) = &mut lend { relay.expire(&client)?; }
            }
            event = lend_event => {
                #[cfg(unix)]
                if let (Some(relay), Some(event)) = (&mut lend, event)
                    && let Some(frame) = relay.event(event, &client)? {
                    ingress.deliver(&client, frame)?;
                }
                #[cfg(not(unix))]
                let _ = event;
            }
            hook = async { hooks.as_mut()?.recv().await }, if hooks.is_some() => {
                let Some(hook) = hook else { hooks=None; continue };
                if let Some(reply)=hook.reply { let _=reply.send(HookOutcome::None); }
                if ingress.version==Some(2) {
                    for mut msg in ingress.tools.hook(hook.event) {
                        if ingress.subagents.retain_params(&mut msg["params"]) {
                            client.tx.unbounded_send(synthesis::to_frame(msg)?).map_err(acp_error)?;
                        }
                    }
                }
            }
            frame = client.rx.next(), if !waiting => {
                let Some(mut frame) = frame else {
                    drop(agent.tx);
                    while let Some(mut reply) = agent.rx.next().await {
                        ingress.response(&mut reply, config, versions).await;
                        ingress.deliver(&client, reply)?;
                    }
                    break;
                };
                // A request-form cancel is acknowledged locally. Only the notification
                // belongs on the native v2 wire; it has no pending response.
                if ingress.version == Some(2)
                    && let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = &mut frame
                    && request.method.as_ref() == "session/cancel"
                {
                    let reply = RawJsonRpcResponse::Result { id: request.id.clone(), result: json!({}) };
                    #[cfg(unix)]
                    if let Some(relay) = &mut lend
                        && let Some(RawJsonRpcParams::Object(p)) = &request.params
                        && let Some(sid) = p.get("sessionId").and_then(Value::as_str) {
                        relay.cancel_session(&client, sid)?;
                    }
                    let cancel = RawJsonRpcNotification { method: request.method.clone(), params: request.params.take() };
                    agent.tx.unbounded_send(TransportFrame::Single(cancel.into())).map_err(acp_error)?;
                    client.tx.unbounded_send(TransportFrame::Single(reply.into())).map_err(acp_error)?;
                    continue;
                }
                if let Some(reply)=ingress.status(&frame) {
                    client.tx.unbounded_send(TransportFrame::Single(reply.into())).map_err(acp_error)?;
                    continue;
                }
                if let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = &mut frame
                    && let Err(error) = ingress.request(request, versions)
                {
                    let reply = RawJsonRpcResponse::new(request.id.clone(), Err(Box::new(error.into())));
                    client.tx.unbounded_send(TransportFrame::Single(reply.into())).map_err(acp_error)?;
                    continue;
                }
                if http_mcp::is_tools_list_changed(&frame) {
                    // Keep donor-declared tool listings and Roger's attribution inventory
                    // pinned for the session; dropping here covers native v2 and the HTTP proxy.
                    continue;
                }
                ingress.tools.client(&frame, ingress.version);
                #[cfg(unix)]
                if let Some(relay) = &mut lend && relay.intercept(&frame) { continue; }
                ingress.lower_setup(&mut frame);
                #[cfg(unix)]
                if let Some(relay) = &mut lend { relay.setup(&mut frame, &client)?; }
                if let Some(tag) = &bridge_tag {
                    http_mcp::mark_declarations(tag, &mut frame);
                }
                agent.tx.unbounded_send(frame).map_err(acp_error)?;
            }
            frame = ingress.next_agent(&mut agent) => {
                let Some(mut frame) = frame else {
                    drop(agent.tx);
                    break;
                };
                let bridge = ingress.response(&mut frame, config, versions).await;
                #[cfg(unix)]
                if let Some(relay) = &mut lend { relay.downstream(&frame); }
                // Both adaptive replay paths and direct negotiation pass the first
                // successful initialize through here, before the HTTP proxy attaches.
                let mut buffered = Vec::new();
                let login_id = if let Some(version) = ingress.version
                    && let Some(params) = auth.take()
                    && let TransportFrame::Single(RawJsonRpcMessage::Response(
                        RawJsonRpcResponse::Result { id, result }
                    )) = &frame
                {
                    if let Err(error) = perform_headless_auth(&mut ingress, &mut agent, version as u8, result, params, &mut buffered).await {
                        let reply = RawJsonRpcResponse::Error { id: id.clone(), error };
                        ingress.deliver(&client, TransportFrame::Single(reply.into()))?;
                        for frame in buffered {
                            ingress.deliver(&client, frame)?;
                        }
                        break;
                    }
                    Some(id.clone())
                } else {
                    None
                };
                if let Some(bridge) = bridge {
                    let (channel, tag) = bridge.attach_with_hooks(agent, &mut service, ingress.tools.pending_hooks.clone())?;
                    agent = channel;
                    bridge_tag = tag;
                    let Some(id) = login_id else { continue };
                    // The bridge replays initialize internally. Do not let login
                    // notifications overtake its rewritten response.
                    let Some(reply) = matching_response(&mut ingress, &mut agent, &id, &mut buffered).await else { break };
                    frame = TransportFrame::Single(reply.into());
                }
                ingress.deliver(&client, frame)?;
                for frame in buffered {
                    ingress.deliver(&client, frame)?;
                }
            }
        }
    }
    if let Some(done) = service.join_next().await {
        done.map_err(acp_error)??;
    }
    Ok(())
}

fn select_version(
    request: &mut RawJsonRpcRequest,
    versions: &[ProtocolVersion],
) -> Result<(), Error> {
    let Some(RawJsonRpcParams::Object(params)) = &mut request.params else {
        return Err(Error::invalid_params());
    };
    let requested: ProtocolVersion = params
        .get("protocolVersion")
        .and_then(|v| serde_json::from_value(v.clone()).ok())
        .ok_or_else(Error::invalid_params)?;
    let selected = versions
        .iter()
        .rev()
        .find(|&&v| v <= requested)
        .copied()
        .ok_or_else(|| v2::schema::Error::unsupported_protocol_version(requested, versions))?;
    // Pins constrain the reply; they do not authorize sending an older offer.
    if selected == ProtocolVersion::V1 {
        if let Some(RawJsonRpcParams::Object(params)) = &mut request.params {
            synthesis::offer_compatibility(params);
        }
    } else if selected < requested {
        let original = serde_json::Value::Object(std::mem::take(params));
        *params = agent_client_protocol::util::initialize_params_for_version(&original, selected)?;
    }
    Ok(())
}

/// Serve a local ACP agent process over stdio.
pub async fn serve_agent_stdio(config: AcpAgentConfig) -> Result<(), Error> {
    serve_agent_with_transport(stdio(), config).await
}

/// ACP transport over one ACP stream tunneled through the home peer.
pub struct PeerAcpTransport {
    stream: roger::AcpStream,
}

impl PeerAcpTransport {
    pub fn new(stream: roger::AcpStream) -> Self {
        Self { stream }
    }
}

impl<Counterpart: Role> ConnectTo<Counterpart> for PeerAcpTransport {
    async fn connect_to(self, peer: impl ConnectTo<Counterpart::Counterpart>) -> Result<(), Error> {
        let stream = Arc::new(self.stream);
        let (sdk_io, bridge_io) = tokio::io::duplex(64 * 1024);
        let bridge_stream = stream.clone();
        let bridge = tokio::spawn(async move {
            let (read, mut write) = tokio::io::split(bridge_io);
            let mut reader = BufReader::new(read);
            let mut line = String::new();
            loop {
                tokio::select! {
                    read_result = reader.read_line(&mut line) => {
                        match read_result {
                            Ok(0) | Err(_) => {
                                let _ = bridge_stream.close().await;
                                break;
                            }
                            Ok(_) => {
                                let text = line.trim_end_matches(['\n', '\r']);
                                if bridge_stream.send_line(text).await.is_err() {
                                    break;
                                }
                                line.clear();
                            }
                        }
                    }
                    incoming = bridge_stream.next_line() => {
                        match incoming {
                            Ok(Some(line)) => {
                                if write.write_all(line.as_bytes()).await.is_err()
                                    || write.write_all(b"\n").await.is_err()
                                {
                                    break;
                                }
                            }
                            _ => break,
                        }
                    }
                }
            }
        });
        let (read, write) = tokio::io::split(sdk_io);
        let result = ConnectTo::<Counterpart>::connect_to(
            ByteStreams::new(write.compat_write(), read.compat()),
            peer,
        )
        .await;
        bridge.abort();
        result
    }
}

/// Serve inbound ACP streams routed through the home peer to a local agent process.
pub async fn serve_local_agent(client: &Client, launcher: impl AcpLauncher) -> Result<(), Error> {
    serve_local_agent_with_mode(client, launcher, ServeMode::Auto).await
}

/// Accept inbound peer streams and serve each launched agent in `mode`.
pub async fn serve_local_agent_with_mode(
    client: &Client,
    launcher: impl AcpLauncher,
    mode: ServeMode,
) -> Result<(), Error> {
    serve_local(client, launcher, mode, None, None, true).await
}

async fn serve_local(
    client: &Client,
    launcher: impl AcpLauncher,
    mode: ServeMode,
    auth: Option<Value>,
    hooks: Option<HookSpec>,
    allow_subagents: bool,
) -> Result<(), Error> {
    let launcher: Arc<dyn AcpLauncher> = Arc::new(launcher);
    let mut serve = client.serve_acp().await.map_err(acp_error)?;
    // The listener owns its connections; cancelling it drops their targets too.
    let mut connections = futures::stream::FuturesUnordered::new();
    loop {
        let incoming = tokio::select! {
            next = serve.next_incoming() => next.map_err(acp_error)?,
            _ = connections.next(), if !connections.is_empty() => continue,
        };
        let Some(incoming) = incoming else { break };
        let peer = incoming.peer.clone();
        let stream = serve.accept(incoming.stream).await.map_err(acp_error)?;
        let launcher = launcher.clone();
        let hooks = hooks.clone();
        let auth = auth.clone();
        connections.push(async move {
            let config = match launcher.launch(&peer).await {
                Ok(config) => config,
                Err(e) => {
                    eprintln!("roger acpx: launch for peer {peer}: {e}");
                    return;
                }
            };
            let outcome = serve_connection(
                PeerAcpTransport::new(stream),
                config,
                mode,
                auth,
                hooks.as_ref(),
                allow_subagents,
                None,
            )
            .await;
            if let Err(e) = outcome {
                eprintln!("roger acpx: peer {peer}: {e}");
            }
        });
    }
    Ok(())
}

/// Bridge stdio to a served agent. `"local"` or the home ID stays on peer.sock.
pub async fn connect_peer_stdio(client: &Client, peer: &str) -> Result<(), String> {
    connect_with_policy(client, peer, true, None).await
}

async fn connect_with_policy(
    client: &Client,
    peer: &str,
    allow_subagents: bool,
    default_model: Option<String>,
) -> Result<(), String> {
    let stream = client
        .open_acp(peer)
        .await
        .map_err(|e| format!("open ACP stream to {peer}: {e}"))?;
    bridge_with_policy(stream, allow_subagents, default_model)
        .await
        .map_err(|e| format!("ACP stream to {peer}: {e}"))
}

/// Bridge local stdio ACP lines directly to one tunneled ACP stream.
pub async fn bridge_stdio(stream: roger::AcpStream) -> std::io::Result<()> {
    bridge_with_policy(stream, true, None).await
}

// A remote picker route tunnels lines rather than running local negotiation.
// Leave unrelated lines opaque, including MCP messages nested in ACP.
struct RemotePolicy {
    subagents: Subagents,
    model: open_model::OpenModel,
    initialize: Option<RawJsonRpcId>,
    caps: Value,
}

impl RemotePolicy {
    fn request(&mut self, line: String) -> std::io::Result<String> {
        if self.subagents.allowed() && !self.model.enabled() && !line.contains("initialize") {
            return Ok(line);
        }
        let Ok(RawJsonRpcMessage::Request(mut request)) = serde_json::from_str(&line) else {
            return Ok(line);
        };
        let before = request.params.clone();
        self.model.request(&mut request);
        if request.method.as_ref() == "initialize" {
            if matches!(&request.params, Some(RawJsonRpcParams::Object(p)) if p.get("protocolVersion") == Some(&json!(1)))
            {
                complete_v2(&mut request);
            }
            self.initialize = Some(request.id.clone());
            self.caps = Value::Null;
        } else if !self.subagents.allowed()
            && matches!(
                request.method.as_ref(),
                "session/new" | "session/resume" | "session/load"
            )
            && let Some(RawJsonRpcParams::Object(params)) = &mut request.params
            && synthesis::restrict_subagents(&self.caps, params)
        {
            return Ok(serde_json::to_string(&RawJsonRpcMessage::Request(request))?);
        }
        if request.params != before {
            return Ok(serde_json::to_string(&RawJsonRpcMessage::Request(request))?);
        }
        Ok(line)
    }

    async fn response(
        &mut self,
        stream: &roger::AcpStream,
        line: String,
    ) -> std::io::Result<Option<String>> {
        if self.subagents.allowed() && !self.model.enabled() {
            return Ok(Some(line));
        }
        let Ok(mut msg) = serde_json::from_str::<RawJsonRpcMessage>(&line) else {
            return Ok(Some(line));
        };
        if let RawJsonRpcMessage::Response(reply) = &msg {
            if Some(reply.id()) == self.initialize.as_ref() {
                self.initialize = None;
                if let RawJsonRpcResponse::Result { result, .. } = reply {
                    self.caps = if result["protocolVersion"] == 1 {
                        result["agentCapabilities"].clone()
                    } else {
                        result["capabilities"].clone()
                    };
                }
            }
            if let Some(next) = self.model.response(reply).await {
                let text = serde_json::to_string(&next)?;
                if matches!(next, RawJsonRpcMessage::Request(_)) {
                    stream
                        .send_line(&text)
                        .await
                        .map_err(std::io::Error::other)?;
                    return Ok(None);
                }
                return Ok(Some(text));
            }
        } else if let RawJsonRpcMessage::Notification(note) = &mut msg
            && note.method.as_ref() == "session/update"
            && let Some(RawJsonRpcParams::Object(params)) = &mut note.params
            && params
                .get("update")
                .is_some_and(|u| u["sessionUpdate"] == "subagent_update")
        {
            if !self.subagents.retain(params) {
                return Ok(None);
            }
            if params["update"]["sessionUpdate"] == "notice" {
                return Ok(Some(serde_json::to_string(&msg)?));
            }
        }
        Ok(Some(line))
    }
}

async fn bridge_with_policy(
    stream: roger::AcpStream,
    allow_subagents: bool,
    default_model: Option<String>,
) -> std::io::Result<()> {
    let mut policy = RemotePolicy {
        model: open_model::OpenModel::new(default_model.into(), None),
        subagents: Subagents::new(allow_subagents),
        initialize: None,
        caps: Value::Null,
    };
    let stream = Arc::new(stream);
    let mut reader = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    let mut received = false;
    let mut reading = true;
    let mut closed = false;
    loop {
        if !reading && !closed && !policy.model.awaiting_setup() {
            let _ = stream.close().await;
            closed = true;
        }
        tokio::select! {
            read_result = reader.next_line(), if reading => {
                match read_result? {
                    None => reading = false,
                    Some(line) => {
                        stream.send_line(&policy.request(line)?).await.map_err(std::io::Error::other)?;
                    }
                }
            }
            incoming = stream.next_line() => {
                match incoming.map_err(std::io::Error::other)? {
                    Some(text) => {
                        received = true;
                        let Some(text) = policy.response(&stream, text).await? else { continue };
                        stdout.write_all(text.as_bytes()).await?;
                        stdout.write_all(b"\n").await?;
                    }
                    None if !received && reading => {
                        return Err(std::io::Error::new(
                            std::io::ErrorKind::UnexpectedEof,
                            "peer closed before the first ACP reply",
                        ));
                    }
                    None => break,
                }
            }
        }
    }
    Ok(())
}
