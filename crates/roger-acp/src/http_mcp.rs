//! Attach the SDK's authenticated HTTP adapter only to a verified ACP1 handshake.

use crate::acp_error;
use agent_client_protocol::{
    Channel, Error, RawJsonRpcMessage, RawJsonRpcParams, RawJsonRpcRequest, RawJsonRpcResponse,
    TransportFrame,
};
use agent_client_protocol_conductor::{ConductorImpl, ProxiesAndAgent};
use agent_client_protocol_polyfill::mcp_over_acp::McpOverAcpPolyfill;
use futures::StreamExt;
use serde_json::Value;
use tokio::task::JoinSet;

/// A successful native handshake, awaiting adaptation before delivery.
pub(super) struct Handshake {
    request: RawJsonRpcRequest,
    result: Value,
}

impl Handshake {
    pub(super) fn capture(request: RawJsonRpcRequest, result: &Value) -> Option<Self> {
        let Some(RawJsonRpcParams::Object(params)) = &request.params else {
            return None;
        };
        if params.get("protocolVersion")?.as_u64()? != 1 || !eligible(result) {
            return None;
        }
        Some(Self {
            request,
            result: result.clone(),
        })
    }

    pub(super) fn attach(
        self,
        agent: Channel,
        service: &mut JoinSet<Result<(), Error>>,
    ) -> Result<Channel, Error> {
        let (next, endpoint) = Channel::duplex();
        let params = self.request.params.clone();
        next.tx
            .unbounded_send(TransportFrame::Single(self.request.into()))
            .map_err(acp_error)?;
        service.spawn(serve(endpoint, agent, params, self.result));
        Ok(next)
    }
}

// Only releases verified with real stateless HTTP tool calls on both new
// and resumed sessions. Accepting an HTTP declaration is insufficient.
const QUALIFIED_ACP1_HTTP: &[(&str, &str)] = &[("Antigravity ACP Server", "1.5.32")];

fn eligible(init: &Value) -> bool {
    let info = &init["agentInfo"];
    let caps = &init["agentCapabilities"];
    let mcp = &caps["mcpCapabilities"];
    init["protocolVersion"] == 1
        && QUALIFIED_ACP1_HTTP
            .iter()
            .any(|&(name, version)| info["name"] == name && info["version"] == version)
        && caps["sessionCapabilities"]["resume"].is_object()
        && mcp["http"] == true
        && mcp["acp"].is_null()
}

// The adapter is selected by the real reply, not a program name or a
// second agent process. Give the SDK both halves of that same handshake;
// only subsequent messages cross the native process boundary.
async fn serve(
    ingress: Channel,
    agent: Channel,
    params: Option<RawJsonRpcParams>,
    result: Value,
) -> Result<(), Error> {
    let (endpoint, mut downstream) = Channel::duplex();
    let chain = ProxiesAndAgent::new(endpoint).proxy(McpOverAcpPolyfill::http());
    let proxy = ConductorImpl::new_agent("roger-acp", chain);
    let connect = async move {
        let Some(TransportFrame::Single(RawJsonRpcMessage::Request(first))) =
            downstream.rx.next().await
        else {
            return Err(Error::invalid_request());
        };
        if first.method.as_ref() != "initialize" || first.params != params {
            return Err(Error::invalid_request());
        }
        let response = RawJsonRpcResponse::Result {
            id: first.id,
            result,
        };
        downstream
            .tx
            .unbounded_send(TransportFrame::Single(response.into()))
            .map_err(acp_error)?;
        forward(downstream, agent).await
    };
    tokio::try_join!(proxy.run(ingress), connect)?;
    Ok(())
}

async fn forward(mut downstream: Channel, mut agent: Channel) -> Result<(), Error> {
    let requests = async move {
        while let Some(frame) = downstream.rx.next().await {
            agent.tx.unbounded_send(frame).map_err(acp_error)?;
        }
        Ok::<(), Error>(())
    };
    let replies = async move {
        // The proxy can finish at client EOF while the process is still
        // flushing final updates. Keep draining until the process exits.
        while let Some(frame) = agent.rx.next().await {
            let _ = downstream.tx.unbounded_send(frame);
        }
    };
    let (sent, ()) = tokio::join!(requests, replies);
    sent
}
