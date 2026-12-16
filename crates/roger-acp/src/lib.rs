//! Local ACP face over the home Roger peer.
//!
//! Local ACP processes are homed Roger clients: they reach the network only
//! through their home peer's `peer.sock`. This crate launches the local ACP
//! agent process through the SDK conductor and bridges it over `roger::Client`
//! ACP streams, or bridges a local stdio ACP client to a local or remote agent.

pub use agent_client_protocol::AcpAgentConfig;
use agent_client_protocol::{
    AcpAgent, Agent, BoxFuture, ByteStreams, ConnectTo, Error, Role, Stdio,
};
use agent_client_protocol_conductor::{ConductorImpl, ProxiesAndAgent};
use agent_client_protocol_polyfill::mcp_over_acp::McpOverAcpPolyfill;
use roger::Client;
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

/// Run the SDK conductor for one ACP transport and local agent config.
pub async fn serve_agent_with_transport<T: ConnectTo<Agent>>(
    transport: T,
    config: AcpAgentConfig,
) -> Result<(), Error> {
    let agent = AcpAgent::new(config);
    // Keep the MCP 2026-07-28 HTTP adapter on the agent host. Agents that
    // support native MCP-over-ACP pass through without a loopback server.
    let chain = ProxiesAndAgent::new(agent).proxy(McpOverAcpPolyfill::http());
    let conductor = ConductorImpl::new_agent("roger-acp", chain);
    conductor.run(transport).await
}

/// Serve a local ACP agent process over stdio through the SDK conductor.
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
                    eprintln!("roger-acp: launch for peer {peer}: {e}");
                    return;
                }
            };
            if let Err(e) = serve_agent_with_transport(PeerAcpTransport::new(stream), config).await
            {
                eprintln!("roger-acp: peer {peer}: {e}");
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
    bridge_stdio(stream).await.map_err(|e| e.to_string())
}

/// Bridge local stdio ACP lines directly to one tunneled ACP stream.
pub async fn bridge_stdio(stream: roger::AcpStream) -> std::io::Result<()> {
    let stream = Arc::new(stream);
    let mut reader = BufReader::new(tokio::io::stdin());
    let mut stdout = tokio::io::stdout();
    let mut line = String::new();
    loop {
        tokio::select! {
            read_result = reader.read_line(&mut line) => {
                match read_result {
                    Ok(0) | Err(_) => {
                        let _ = stream.close().await;
                        while let Some(text) = stream.next_line().await.map_err(std::io::Error::other)? {
                            stdout.write_all(text.as_bytes()).await?;
                            stdout.write_all(b"\n").await?;
                        }
                        break;
                    }
                    Ok(_) => {
                        let text = line.trim_end_matches(['\n', '\r']);
                        stream.send_line(text).await.map_err(std::io::Error::other)?;
                        line.clear();
                    }
                }
            }
            incoming = stream.next_line() => {
                match incoming.map_err(std::io::Error::other)? {
                    Some(text) => {
                        stdout.write_all(text.as_bytes()).await?;
                        stdout.write_all(b"\n").await?;
                    }
                    None => break,
                }
            }
        }
    }
    Ok(())
}
