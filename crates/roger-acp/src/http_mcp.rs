//! Adapt HTTP-only MCP on either ACP handshake, independently of the catalog alias.

mod legacy;

use crate::{acp_error, hooks::PendingHookCalls};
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
    pub(super) fn capture(mut request: RawJsonRpcRequest, result: &Value) -> Option<Self> {
        let Some(RawJsonRpcParams::Object(params)) = &mut request.params else {
            return None;
        };
        let version = result["protocolVersion"].as_u64()?;
        let offered = params.get("protocolVersion")?.as_u64()?;
        if offered == 2 && version == 1 {
            // The in-process polyfill replays the selected dialect locally.
            // Its initialize is consumed in serve(), not sent to the donor.
            *params = agent_client_protocol::util::initialize_params_for_version(
                &Value::Object(std::mem::take(params)),
                crate::ProtocolVersion::V1,
            )
            .ok()?;
        } else if offered != version {
            return None;
        }
        let mcp = match version {
            1 => &result["agentCapabilities"]["mcpCapabilities"],
            2 => &result["capabilities"]["session"]["mcp"],
            _ => return None,
        };
        let http = if version == 1 {
            mcp["http"] == true
        } else {
            mcp["http"].is_object()
        };
        let acp = if version == 1 {
            mcp["acp"] == true
        } else {
            mcp["acp"].is_object()
        };
        if !http || acp {
            return None;
        }
        Some(Self {
            request,
            result: result.clone(),
        })
    }

    /// Adapt with a ledger of hook-observed tool calls, used to link bridged
    /// `tools/call` requests that carry no call id of their own.
    pub(super) fn attach_with_hooks(
        self,
        agent: Channel,
        service: &mut JoinSet<Result<(), Error>>,
        pending: Option<PendingHookCalls>,
    ) -> Result<(Channel, Option<String>), Error> {
        let (next, endpoint) = Channel::duplex();
        let params = self.request.params.clone();
        next.tx
            .unbounded_send(TransportFrame::Single(self.request.into()))
            .map_err(acp_error)?;
        // Every bridged client goes through the version adapter, which relays
        // 2026-07-28 requests unchanged; no agent name or version is special.
        let mut bytes = [0; 32];
        roger::fill_os_random(&mut bytes).map_err(acp_error)?;
        let tag = roger::hex_encode(&bytes);
        service.spawn(serve(
            endpoint,
            agent,
            params,
            self.result,
            tag.clone(),
            pending,
        ));
        Ok((next, Some(tag)))
    }
}

fn servers(frame: &mut TransportFrame) -> Option<&mut Vec<Value>> {
    let TransportFrame::Single(RawJsonRpcMessage::Request(request)) = frame else {
        return None;
    };
    if !matches!(
        request.method.as_ref(),
        "session/new" | "session/load" | "session/resume" | "session/fork"
    ) {
        return None;
    }
    let Some(RawJsonRpcParams::Object(params)) = &mut request.params else {
        return None;
    };
    params.get_mut("mcpServers")?.as_array_mut()
}

/// Whether a client-to-agent frame is an MCP `notifications/tools/list_changed`
/// notification, which would make donors re-list and rewrite their prompt prefix.
pub(super) fn is_tools_list_changed(frame: &TransportFrame) -> bool {
    let TransportFrame::Single(RawJsonRpcMessage::Notification(note)) = frame else {
        return false;
    };
    note.method.as_ref() == "mcp/message"
        && matches!(
            &note.params,
            Some(RawJsonRpcParams::Object(params))
                if params.get("method").and_then(Value::as_str)
                    == Some("notifications/tools/list_changed")
        )
}

// The SDK retains extra declaration fields. A per-connection private key
// distinguishes its loopback URLs from arbitrary client-supplied HTTP URLs.
pub(super) fn mark_declarations(tag: &str, frame: &mut TransportFrame) {
    for server in servers(frame).into_iter().flatten() {
        if server["type"] == "acp" {
            server[tag] = Value::Bool(true);
        }
    }
}

// The adapter is selected by the real reply, not a program name or a
// second agent process. Give the SDK both halves of that same handshake;
// only subsequent messages cross the native process boundary.
async fn serve(
    ingress: Channel,
    agent: Channel,
    params: Option<RawJsonRpcParams>,
    result: Value,
    tag: String,
    pending: Option<PendingHookCalls>,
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
        forward(downstream, agent, tag, pending).await
    };
    tokio::try_join!(proxy.run(ingress), connect)?;
    Ok(())
}

async fn forward(
    mut downstream: Channel,
    mut agent: Channel,
    tag: String,
    pending: Option<PendingHookCalls>,
) -> Result<(), Error> {
    let requests = async move {
        let mut adapter = legacy::Adapter::with_pending(pending);
        while let Some(mut frame) = downstream.rx.next().await {
            for server in servers(&mut frame).into_iter().flatten() {
                if server
                    .as_object_mut()
                    .and_then(|s| s.remove(&tag))
                    .is_some()
                    && server["type"] == "http"
                {
                    adapter.wrap(server).await?;
                }
            }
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
