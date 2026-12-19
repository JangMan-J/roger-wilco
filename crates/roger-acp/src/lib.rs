//! Local ACP face over the home Roger peer.
//!
//! Local ACP processes are homed Roger clients: they reach the network only
//! through their home peer's `peer.sock`. This crate launches the local ACP
//! agent process and bridges it over `roger::Client`
//! ACP streams, or bridges a local stdio ACP client to a local or remote agent.

pub mod catalog;
mod cli;
mod http_mcp;
mod probe;
mod synthesis;

pub use agent_client_protocol::AcpAgentConfig;
use agent_client_protocol::{
    AcpAgent, Agent, BoxFuture, ByteStreams, Channel, ConnectTo, Error, RawJsonRpcError,
    RawJsonRpcId, RawJsonRpcMessage, RawJsonRpcParams, RawJsonRpcRequest, RawJsonRpcResponse, Role,
    Stdio, TransportFrame,
    schema::{MaybeUndefined, ProtocolVersion},
    v2,
};
pub use cli::run;
use futures::StreamExt;
use roger::Client;
use std::collections::HashMap;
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

/// Serve one ACP transport, correcting only recognized native protocol errors.
pub async fn serve_agent_with_transport<T: ConnectTo<Agent>>(
    transport: T,
    config: AcpAgentConfig,
) -> Result<(), Error> {
    serve_endpoint(
        transport,
        config,
        &[ProtocolVersion::V1, ProtocolVersion::V2],
        false,
    )
    .await
}

/// Keep the catalog key's protocol on repeated initialization as well as the first offer.
pub async fn serve_catalog_stdio(config: AcpAgentConfig, version: u8) -> Result<(), Error> {
    let versions: &[ProtocolVersion] = match version {
        1 => &[ProtocolVersion::V1],
        2 => &[ProtocolVersion::V2],
        _ => return Err(Error::invalid_params().data("unknown ACP catalog version")),
    };
    serve_endpoint(Stdio::new(), config, versions, false).await
}

/// Present a v1 catalog target to a v2 client: `synthesis` sits on the client
/// side of `negotiate()`, which keeps the agent side, including the MCP
/// bridge, on v1.
pub async fn serve_synthesized_stdio(config: AcpAgentConfig) -> Result<(), Error> {
    serve_endpoint(Stdio::new(), config, &[ProtocolVersion::V1], true).await
}

/// Present a v1 agent to a v2 client over any transport, not only stdio.
pub async fn serve_synthesized_with_transport<T: ConnectTo<Agent>>(
    transport: T,
    config: AcpAgentConfig,
) -> Result<(), Error> {
    serve_endpoint(transport, config, &[ProtocolVersion::V1], true).await
}

/// How inbound peer streams are served: native negotiation, one pinned
/// protocol, or v1-to-v2 synthesis.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ServeMode {
    Auto,
    Pinned(u8),
    SynthesizeV2,
}

async fn serve_endpoint(
    transport: impl ConnectTo<Agent>,
    config: AcpAgentConfig,
    versions: &[ProtocolVersion],
    synthesize: bool,
) -> Result<(), Error> {
    let endpoint = AcpAgent::new(config.clone());
    let versions = (versions.len() == 1).then_some(versions);
    let (client, driver) = transport.into_channel_and_future();
    let (agent, ingress) = Channel::duplex();
    let serve = async move {
        if synthesize {
            let (outer, inner) = Channel::duplex();
            tokio::try_join!(
                ConnectTo::<agent_client_protocol::Client>::connect_to(endpoint, ingress),
                synthesis::run(client, outer),
                negotiate(inner, agent, versions, &config)
            )?;
        } else {
            tokio::try_join!(
                ConnectTo::<agent_client_protocol::Client>::connect_to(endpoint, ingress),
                negotiate(client, agent, versions, &config)
            )?;
        }
        Ok::<(), Error>(())
    };
    let Some(mut driver) = driver else {
        return serve.await;
    };
    tokio::select! {
        result = &mut driver => result,
        result = serve => {
            result?;
            let _ = driver.request_finish();
            driver.await
        }
    }
}

// Retain only the initial handshake and parameters needed to disambiguate
// native errors. Agent-issued requests use a separate ID space.
enum Pending {
    Initialize(Option<RawJsonRpcRequest>),
    List(String),
    Restore(String),
}

#[derive(Default)]
struct Ingress {
    version: Option<u64>,
    started: bool,
    pending: HashMap<RawJsonRpcId, Pending>,
}

impl Ingress {
    fn request(
        &mut self,
        request: &mut RawJsonRpcRequest,
        versions: Option<&[ProtocolVersion]>,
    ) -> Result<(), Error> {
        let initializing = !self.started && request.method.as_ref() == "initialize";
        if initializing && let Some(versions) = versions {
            select_version(request, versions)?;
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
            let Some(RawJsonRpcParams::Object(params)) = &request.params else {
                return Ok(());
            };
            let tracked = match request.method.as_ref() {
                "session/list" => params
                    .get("cursor")
                    .and_then(|v| v.as_str())
                    .map(|s| Pending::List(s.to_owned())),
                "session/load" | "session/resume" if matches!(self.version, Some(1 | 2)) => params
                    .get("sessionId")
                    .and_then(|v| v.as_str())
                    .map(|s| Pending::Restore(s.to_owned())),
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
        match (pending, reply) {
            (Pending::Initialize(offer), RawJsonRpcResponse::Result { result, .. }) => {
                drop_snake_case_twins(result);
                self.version = result["protocolVersion"].as_u64();
                if self.pending.is_empty()
                    && let Some(request) = offer
                    && let Some(bridge) = http_mcp::Handshake::capture(request, result)
                {
                    return Some(bridge);
                }
                probe::expand_advertisement(config, result).await;
            }
            (request, RawJsonRpcResponse::Error { error, .. })
                if error.code == -32603 && error.message == "Internal error" =>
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
        let MaybeUndefined::Value(serde_json::Value::Object(data)) = &mut error.data else {
            return;
        };
        let Some(details) = data.get("details").and_then(|d| d.as_str()) else {
            return;
        };
        // A backend failure on the same method is not a bad cursor or a
        // missing session. Require a specific diagnostic, not just -32603.
        match self {
            Self::List(cursor)
                if details.strip_prefix("invalid cursor: ") == Some(&cursor)
                    && data.get("cursor").is_none_or(|v| v == &cursor) =>
            {
                error.code = -32602;
                error.message = "Invalid params".into();
            }
            Self::Restore(id)
                if !id.is_empty()
                    && data.get("sessionId").is_none_or(|v| v == &id)
                    && missing_session(details, &id) =>
            {
                error.code = -32002;
                error.message = "Resource not found".into();
                data.insert("sessionId".into(), id.into());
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

async fn negotiate(
    mut client: Channel,
    mut agent: Channel,
    versions: Option<&[ProtocolVersion]>,
    config: &AcpAgentConfig,
) -> Result<(), Error> {
    let mut ingress = Ingress::default();
    let mut service = tokio::task::JoinSet::new();
    let mut bridge_tag: Option<String> = None;
    loop {
        tokio::select! {
            frame = client.rx.next() => {
                let Some(mut frame) = frame else {
                    drop(agent.tx);
                    while let Some(mut reply) = agent.rx.next().await {
                        ingress.response(&mut reply, config, versions).await;
                        client.tx.unbounded_send(reply).map_err(acp_error)?;
                    }
                    break;
                };
                if let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = &mut frame
                    && let Err(error) = ingress.request(request, versions)
                {
                    let reply = RawJsonRpcResponse::new(request.id.clone(), Err(Box::new(error.into())));
                    client.tx.unbounded_send(TransportFrame::Single(reply.into())).map_err(acp_error)?;
                    continue;
                }
                if let Some(tag) = &bridge_tag {
                    http_mcp::mark_declarations(tag, &mut frame);
                }
                agent.tx.unbounded_send(frame).map_err(acp_error)?;
            }
            frame = agent.rx.next() => {
                let Some(mut frame) = frame else {
                    drop(agent.tx);
                    break;
                };
                if let Some(bridge) = ingress.response(&mut frame, config, versions).await {
                    let (channel, tag) = bridge.attach(agent, &mut service)?;
                    agent = channel;
                    bridge_tag = tag;
                } else {
                    client.tx.unbounded_send(frame).map_err(acp_error)?;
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
    if selected < requested {
        let original = serde_json::Value::Object(std::mem::take(params));
        *params = agent_client_protocol::util::initialize_params_for_version(&original, selected)?;
    }
    Ok(())
}

/// Serve a local ACP agent process over stdio.
pub async fn serve_agent_stdio(config: AcpAgentConfig) -> Result<(), Error> {
    serve_agent_with_transport(Stdio::new(), config).await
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
    let launcher: Arc<dyn AcpLauncher> = Arc::new(launcher);
    let mut serve = client.serve_acp().await.map_err(acp_error)?;
    while let Some(incoming) = serve.next_incoming().await.map_err(acp_error)? {
        let peer = incoming.peer.clone();
        let stream = serve.accept(incoming.stream).await.map_err(acp_error)?;
        let launcher = launcher.clone();
        tokio::spawn(async move {
            let config = match launcher.launch(&peer).await {
                Ok(config) => config,
                Err(e) => {
                    eprintln!("roger acp: launch for peer {peer}: {e}");
                    return;
                }
            };
            let outcome = match mode {
                ServeMode::SynthesizeV2 => {
                    serve_synthesized_with_transport(PeerAcpTransport::new(stream), config).await
                }
                ServeMode::Pinned(1) => {
                    serve_endpoint(
                        PeerAcpTransport::new(stream),
                        config,
                        &[ProtocolVersion::V1],
                        false,
                    )
                    .await
                }
                ServeMode::Pinned(2) => {
                    serve_endpoint(
                        PeerAcpTransport::new(stream),
                        config,
                        &[ProtocolVersion::V2],
                        false,
                    )
                    .await
                }
                ServeMode::Pinned(_) => {
                    Err(Error::invalid_params().data("unknown ACP catalog version"))
                }
                ServeMode::Auto => {
                    serve_agent_with_transport(PeerAcpTransport::new(stream), config).await
                }
            };
            if let Err(e) = outcome {
                eprintln!("roger acp: peer {peer}: {e}");
            }
        });
    }
    Ok(())
}

/// Bridge stdio to a served agent. `"local"` or the home ID stays on peer.sock.
pub async fn connect_peer_stdio(client: &Client, peer: &str) -> Result<(), String> {
    let stream = client
        .open_acp(peer)
        .await
        .map_err(|e| format!("open ACP stream to {peer}: {e}"))?;
    bridge_stdio(stream)
        .await
        .map_err(|e| format!("ACP stream to {peer}: {e}"))
}

/// Bridge local stdio ACP lines directly to one tunneled ACP stream.
pub async fn bridge_stdio(stream: roger::AcpStream) -> std::io::Result<()> {
    let stream = Arc::new(stream);
    let mut reader = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    let mut received = false;
    loop {
        tokio::select! {
            read_result = reader.next_line() => {
                match read_result? {
                    None => {
                        let _ = stream.close().await;
                        while let Some(text) = stream.next_line().await.map_err(std::io::Error::other)? {
                            stdout.write_all(text.as_bytes()).await?;
                            stdout.write_all(b"\n").await?;
                        }
                        break;
                    }
                    Some(line) => {
                        stream.send_line(&line).await.map_err(std::io::Error::other)?;
                    }
                }
            }
            incoming = stream.next_line() => {
                match incoming.map_err(std::io::Error::other)? {
                    Some(text) => {
                        received = true;
                        stdout.write_all(text.as_bytes()).await?;
                        stdout.write_all(b"\n").await?;
                    }
                    None if !received => {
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
