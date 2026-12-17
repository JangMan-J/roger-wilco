//! A version adapter in front of the SDK's authenticated loopback listener.
//! Native 2026 requests (including MRTR and streaming) pass through unchanged.
//! For initialization-based clients translate just discovery and tools. No
//! client URL is dialed; only the SDK's loopback socket can be the upstream.

use crate::acp_error;
use agent_client_protocol::Error;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::post,
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    net::SocketAddr,
    sync::{Arc, Mutex},
};
use tokio::{
    net::{TcpListener, TcpStream},
    task::JoinSet,
};

const VERSION: &str = "2026-07-28";
const LEGACY: &str = "2025-11-25";
const PROTOCOL: &str = "io.modelcontextprotocol/protocolVersion";
const CAPS: &str = "io.modelcontextprotocol/clientCapabilities";

type Routes = Arc<Mutex<HashMap<HeaderValue, (SocketAddr, Uri)>>>;

#[derive(Default)]
pub(super) struct Adapter {
    routes: Routes,
    listener: JoinSet<std::io::Result<()>>,
    url: Option<String>,
}

impl Adapter {
    pub(super) async fn wrap(&mut self, server: &mut Value) -> Result<(), Error> {
        let uri: Uri = server["url"]
            .as_str()
            .ok_or_else(Error::invalid_params)?
            .parse()
            .map_err(acp_error)?;
        let addr: SocketAddr = uri
            .authority()
            .ok_or_else(Error::invalid_params)?
            .as_str()
            .parse()
            .map_err(acp_error)?;
        if !addr.ip().is_loopback() {
            return Err(Error::invalid_params());
        }
        let auth: HeaderValue = server["headers"][0]["value"]
            .as_str()
            .ok_or_else(Error::invalid_params)?
            .parse()
            .map_err(acp_error)?;
        if self.url.is_none() {
            let listener = TcpListener::bind("127.0.0.1:0").await.map_err(acp_error)?;
            self.url = Some(format!(
                "http://{}",
                listener.local_addr().map_err(acp_error)?
            ));
            let app = Router::new()
                .route("/{server}", post(handle))
                .with_state(self.routes.clone());
            self.listener
                .spawn(async move { axum::serve(listener, app).await });
        }
        server["url"] = json!(format!("{}{}", self.url.as_ref().unwrap(), uri.path()));
        self.routes.lock().unwrap().insert(auth, (addr, uri));
        Ok(())
    }
}

async fn handle(State(routes): State<Routes>, request: Request) -> Result<Response, StatusCode> {
    let headers = request.headers();
    if headers.contains_key(header::ORIGIN) {
        return Err(StatusCode::FORBIDDEN);
    }
    let auth = headers
        .get(header::AUTHORIZATION)
        .ok_or(StatusCode::UNAUTHORIZED)?
        .clone();
    let (addr, uri) = routes
        .lock()
        .unwrap()
        .get(&auth)
        .cloned()
        .ok_or(StatusCode::UNAUTHORIZED)?;
    if request.uri().path() != uri.path() {
        return Err(StatusCode::FORBIDDEN);
    }
    if headers
        .get("mcp-protocol-version")
        .is_some_and(|v| v == VERSION)
    {
        return relay(addr, request).await;
    }
    let mut rpc: Value = serde_json::from_slice(
        &to_bytes(request.into_body(), 2 << 20)
            .await
            .map_err(|_| StatusCode::PAYLOAD_TOO_LARGE)?,
    )
    .map_err(|_| StatusCode::BAD_REQUEST)?;
    if rpc["jsonrpc"] != "2.0" {
        return Err(StatusCode::BAD_REQUEST);
    }
    let id = rpc["id"].clone();
    let fail = |code: i32, message: &str| {
        Ok(
            Json(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}))
                .into_response(),
        )
    };
    if rpc["method"] == "notifications/initialized" && rpc.get("id").is_none() {
        return Ok(StatusCode::ACCEPTED.into_response());
    }
    if !id.is_string() && !id.is_i64() {
        return fail(-32600, "Invalid request");
    }
    let mut builder = Request::post(uri.path())
        .header(header::AUTHORIZATION, auth)
        .header(header::ACCEPT, "application/json, text/event-stream")
        .header(header::CONTENT_TYPE, "application/json")
        .header("MCP-Protocol-Version", VERSION);
    let method = match rpc["method"].as_str() {
        Some("initialize") => {
            rpc["method"] = json!("server/discover");
            rpc["params"] = json!({});
            "server/discover"
        }
        Some("ping") => {
            return Ok(Json(json!({"jsonrpc":"2.0","id":id,"result":{}})).into_response());
        }
        Some("tools/list") => "tools/list",
        Some("tools/call") => {
            let Some(name) = rpc["params"]["name"].as_str() else {
                return fail(-32602, "Missing tool name");
            };
            builder = builder.header("MCP-Name", name);
            "tools/call"
        }
        _ => return fail(-32601, "Method not found"),
    };
    if rpc["params"].is_null() {
        rpc["params"] = json!({});
    }
    let Some(params) = rpc["params"].as_object_mut() else {
        return fail(-32602, "Invalid params");
    };
    let Some(meta) = params
        .entry("_meta")
        .or_insert_with(|| json!({}))
        .as_object_mut()
    else {
        return fail(-32602, "Invalid metadata");
    };
    meta.insert(PROTOCOL.into(), json!(VERSION));
    // This dialect cannot continue an input_required response.
    meta.insert(CAPS.into(), json!({}));
    let req = builder
        .header("MCP-Method", method)
        .body(Body::from(rpc.to_string()))
        .map_err(|_| StatusCode::BAD_REQUEST)?;
    let response = relay(addr, req).await?;
    if method != "server/discover" || !response.status().is_success() {
        return Ok(response);
    }
    let mut reply: Value = serde_json::from_slice(
        &to_bytes(response.into_body(), 2 << 20)
            .await
            .map_err(|_| StatusCode::BAD_GATEWAY)?,
    )
    .map_err(|_| StatusCode::BAD_GATEWAY)?;
    if let Some(result) = reply.get_mut("result") {
        if !result["capabilities"]["tools"].is_object() {
            return fail(-32603, "No tool provider");
        }
        *result = json!({"protocolVersion":LEGACY,"capabilities":{"tools":{}},
            "serverInfo":{"name":"roger-acp","version":env!("CARGO_PKG_VERSION")}});
    }
    Ok(Json(reply).into_response())
}

async fn relay(addr: SocketAddr, mut request: Request) -> Result<Response, StatusCode> {
    request.headers_mut().insert(
        header::HOST,
        addr.to_string()
            .parse()
            .map_err(|_| StatusCode::BAD_GATEWAY)?,
    );
    let stream = TcpStream::connect(addr)
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|_| StatusCode::BAD_GATEWAY)?;
    tokio::spawn(connection);
    sender
        .send_request(request)
        .await
        .map(|r| r.map(Body::new))
        .map_err(|_| StatusCode::BAD_GATEWAY)
}
