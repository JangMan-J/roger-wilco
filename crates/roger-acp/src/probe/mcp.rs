//! Bounded inventory probes. Each transport terminates here: HTTP and SSE
//! traffic cannot become ACP messages or count as evidence for an ACP marker.

use super::{Capability, Outcome, Probe};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Sse, sse::Event};
use axum::{
    Json as Body, Router,
    routing::{get, post},
};
use futures::stream;
use serde_json::{Value as Json, json};
use std::convert::Infallible;
use std::path::Path;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio::time::timeout;

const MCP_VERSION: &str = "2026-07-28";
const SERVER: &str = "roger-probe";

impl Probe {
    pub(super) async fn probe_mcp(
        &mut self,
        feature: Capability,
        cwd: &Path,
        close: bool,
    ) -> Outcome {
        let mut session = None;
        let exchange = async {
            if feature == Capability::Acp {
                let mut server = Registration::default();
                let declaration = json!({"type":"acp","name":SERVER,"serverId":SERVER});
                let params = json!({"cwd":cwd,"mcpServers":[declaration]});
                let opened = self
                    .exchange("session/new", params, Some(&mut server))
                    .await?;
                session = Some(session_id(&opened)?);
                // Discovery may precede the session result or come after it.
                while !server.listed {
                    let frame = self.next().await.ok_or(Outcome::Accepted)?;
                    if frame.get("id").is_some() {
                        let reply = server.reply(&frame).ok_or(Outcome::Accepted)?;
                        self.send(reply).await.ok_or(Outcome::Accepted)?;
                    }
                }
            } else {
                let (declaration, inventory) =
                    loopback(feature, cwd).await.ok_or(Outcome::Inconclusive)?;
                let setup = async {
                    let params = json!({"cwd":cwd,"mcpServers":[declaration]});
                    let opened = self.exchange("session/new", params, None).await?;
                    session = Some(session_id(&opened)?);
                    Ok(())
                };
                tokio::try_join!(setup, inventory)?;
            }
            Ok(())
        };
        let result = timeout(Duration::from_secs(5), exchange).await;
        let outcome = match result {
            Ok(Ok(())) => Outcome::Observed,
            Ok(Err(error)) => error,
            Err(_) if session.is_some() => Outcome::Accepted,
            Err(_) => Outcome::Inconclusive,
        };
        if close && let Some(id) = session {
            self.close(&id).await;
        }
        outcome
    }
}

fn session_id(result: &Json) -> Result<String, Outcome> {
    result["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
        .ok_or(Outcome::Inconclusive)
}

#[derive(Default)]
pub(super) struct Registration {
    discovery: Option<String>,
    listed: bool,
}

impl Registration {
    pub(super) fn reply(&mut self, frame: &Json) -> Option<Json> {
        let p = &frame["params"];
        let meta = &p["params"]["_meta"];
        let request = p["requestId"].as_str()?;
        if frame["method"] != "mcp/message"
            || p["serverId"] != SERVER
            || !(frame["id"].is_string() || frame["id"].is_i64())
            || meta["io.modelcontextprotocol/protocolVersion"] != MCP_VERSION
            || !meta["io.modelcontextprotocol/clientCapabilities"].is_object()
        {
            return None;
        }
        let mut result = json!({
            "resultType":"complete","cacheScope":"private","ttlMs":0,
            "_meta":{"io.modelcontextprotocol/serverInfo":{"name":SERVER,"version":env!("CARGO_PKG_VERSION")}}
        });
        match p["method"].as_str()? {
            "server/discover" if self.discovery.is_none() => {
                self.discovery = Some(request.to_owned());
                result["supportedVersions"] = json!([MCP_VERSION]);
                result["capabilities"] = json!({"tools":{}});
            }
            "tools/list" if self.discovery.as_deref().is_some_and(|id| id != request) => {
                result["tools"] = json!([]);
                self.listed = true;
            }
            _ => return None,
        }
        Some(json!({"jsonrpc":"2.0","id":frame["id"],"result":{"result":result}}))
    }
}

// Serve only an empty inventory on a per-probe loopback URL. No tool calls,
// filesystem access, credentials or external MCP server configuration.
async fn loopback(
    feature: Capability,
    cwd: &Path,
) -> Option<(Json, impl Future<Output = Result<(), Outcome>>)> {
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.ok()?;
    let path = format!("/{}", cwd.file_name()?.to_str()?);
    let url = format!("http://{}{path}", listener.local_addr().ok()?);
    let (events, receiver) = mpsc::channel::<Event>(4);
    let (listed, mut observed) = mpsc::channel(1);
    let mut app = Router::new();
    let (transport, messages, events) = if feature == Capability::Sse {
        let messages = format!("{path}/messages");
        let endpoint = Event::default().event("endpoint").data(messages.clone());
        events.try_send(endpoint).ok()?;
        let slot = Arc::new(Mutex::new(Some(receiver)));
        app = app.route(
            &path,
            get(move || async move {
                let rx = slot.lock().unwrap().take().ok_or(StatusCode::CONFLICT)?;
                Ok::<_, StatusCode>(Sse::new(stream::unfold(rx, |mut rx| async move {
                    Some((Ok::<_, Infallible>(rx.recv().await?), rx))
                })))
            }),
        );
        ("sse", messages, Some(events))
    } else {
        ("http", path, None)
    };
    let initialized = Arc::new(AtomicBool::new(false));
    let app = app.route(
        &messages,
        post(move |Body(request): Body<Json>| async move {
            if request["jsonrpc"] != "2.0" {
                return StatusCode::BAD_REQUEST.into_response();
            }
            if request.get("id").is_none() {
                return StatusCode::ACCEPTED.into_response();
            }
            if !(request["id"].is_string() || request["id"].is_i64()) {
                return StatusCode::BAD_REQUEST.into_response();
            }
            let mut reply = json!({"jsonrpc":"2.0","id":request["id"]});
            match request["method"].as_str() {
                Some("initialize") if request["params"]["protocolVersion"].is_string() => {
                    initialized.store(true, Ordering::Relaxed);
                    reply["result"] = json!({
                        "protocolVersion":"2025-06-18",
                        "capabilities":{"tools":{}},
                        "serverInfo":{"name":SERVER,"version":env!("CARGO_PKG_VERSION")}
                    });
                }
                Some("tools/list") if initialized.load(Ordering::Relaxed) => {
                    reply["result"] = json!({"tools":[]});
                }
                _ => reply["error"] = json!({"code":-32601,"message":"Method not found"}),
            }
            let inventory = reply["result"]["tools"].is_array();
            let response = if let Some(tx) = events {
                let event = Event::default().event("message").data(reply.to_string());
                if tx.try_send(event).is_err() {
                    return StatusCode::CONFLICT.into_response();
                }
                StatusCode::ACCEPTED.into_response()
            } else {
                Body(reply).into_response()
            };
            if inventory {
                let _ = listed.try_send(());
            }
            response
        }),
    );
    let declaration = json!({"type":transport,"name":SERVER,"url":url,"headers":[]});
    let run = async move {
        tokio::select! {
            _ = axum::serve(listener, app) => Err(Outcome::Inconclusive),
            event = observed.recv() => event.ok_or(Outcome::Inconclusive),
        }
    };
    Some((declaration, run))
}
