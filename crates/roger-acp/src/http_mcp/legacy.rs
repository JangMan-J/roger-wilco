//! A version adapter in front of the SDK's authenticated loopback listener.
//! Native 2026 requests of any method (including MRTR and streaming) pass
//! through unchanged. For initialization-based clients translate just
//! discovery and tools; their other HTTP methods get 405. No client URL is
//! dialed; only the SDK's loopback socket can be the upstream.

use crate::acp_error;
use agent_client_protocol::Error;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{HeaderValue, Method, StatusCode, Uri, header},
    response::{IntoResponse, Response},
    routing::any,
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
                .route("/{server}", any(handle))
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
    // A 2025-11-25 client may open a GET event stream; this dialect only posts.
    if request.method() != Method::POST {
        return Ok((StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "POST")]).into_response());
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
    let mut legacy_version = LEGACY;
    let method = match rpc["method"].as_str() {
        Some("initialize") => {
            let requested_version = rpc["params"]["protocolVersion"].as_str().map(str::to_owned);
            if requested_version.as_deref() == Some("2025-06-18") {
                legacy_version = "2025-06-18";
            }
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
        *result = json!({"protocolVersion":legacy_version,"capabilities":{"tools":{}},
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

#[cfg(test)]
mod tests {
    use super::*;

    async fn wrap(adapter: &mut Adapter, app: Router) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await });
        let mut server = json!({"type":"http","url":format!("http://{origin}/mcp"),
            "headers":[{"name":"Authorization","value":"Bearer key"}]});
        adapter.wrap(&mut server).await.unwrap();
        let url: Uri = server["url"].as_str().unwrap().parse().unwrap();
        assert_eq!(url.path(), "/mcp");
        let local: SocketAddr = url.authority().unwrap().as_str().parse().unwrap();
        assert_ne!(local, origin);
        local
    }

    async fn send(
        addr: SocketAddr,
        method: Method,
        headers: &[(&str, &str)],
        body: &str,
    ) -> Response {
        let mut request = Request::builder().method(method).uri("/mcp");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        relay(addr, request.body(Body::from(body.to_owned())).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn native_requests_of_any_method_pass_and_legacy_ones_only_post() {
        // Distinct answers per method show what reached the upstream unchanged.
        async fn answer(request: Request) -> Response {
            match *request.method() {
                Method::GET => (StatusCode::IM_A_TEAPOT, [("x-upstream", "get")]).into_response(),
                Method::DELETE => StatusCode::NO_CONTENT.into_response(),
                _ => {
                    let header = request.headers().get("mcp-protocol-version").cloned();
                    let body = to_bytes(request.into_body(), 1 << 16).await.unwrap();
                    let mut response = Response::new(Body::from(body));
                    if let Some(value) = header {
                        response.headers_mut().insert("x-version", value);
                    }
                    response
                }
            }
        }
        let mut adapter = Adapter::default();
        let local = wrap(&mut adapter, Router::new().route("/mcp", any(answer))).await;
        let auth = ("authorization", "Bearer key");
        let native = ("mcp-protocol-version", VERSION);

        let got = send(local, Method::GET, &[auth, native], "").await;
        assert_eq!(got.status(), StatusCode::IM_A_TEAPOT);
        assert_eq!(got.headers()["x-upstream"], "get");
        let got = send(local, Method::DELETE, &[auth, native], "").await;
        assert_eq!(got.status(), StatusCode::NO_CONTENT);
        let body = r#"{"jsonrpc":"2.0","id":1,"method":"resources/list"}"#;
        let got = send(local, Method::POST, &[auth, native], body).await;
        assert_eq!(got.headers()["x-version"], VERSION);
        assert_eq!(to_bytes(got.into_body(), 1 << 16).await.unwrap(), body);

        for method in [Method::GET, Method::DELETE, Method::PUT] {
            let got = send(local, method, &[auth], "").await;
            assert_eq!(got.status(), StatusCode::METHOD_NOT_ALLOWED);
            assert_eq!(got.headers()[header::ALLOW], "POST");
        }
        let origin_header = ("origin", "http://example.invalid");
        let got = send(local, Method::GET, &[auth, native, origin_header], "").await;
        assert_eq!(got.status(), StatusCode::FORBIDDEN);
        for headers in [
            &[][..],
            &[("authorization", "Bearer other")][..],
            &[native][..],
        ] {
            let got = send(local, Method::GET, headers, "").await;
            assert_eq!(got.status(), StatusCode::UNAUTHORIZED);
        }
    }

    #[tokio::test]
    async fn june_client_negotiates_and_calls_a_listed_tool() {
        async fn answer(Json(rpc): Json<Value>) -> Json<Value> {
            assert_eq!(rpc["params"]["_meta"][PROTOCOL], VERSION);
            let result = match rpc["method"].as_str().unwrap() {
                "server/discover" => json!({"capabilities":{"tools":{}}}),
                "tools/list" => json!({"tools":[{"name":"read","inputSchema":{"type":"object"}}]}),
                "tools/call" => {
                    assert_eq!(rpc["params"]["name"], "read");
                    json!({"content":[{"type":"text","text":"ok"}]})
                }
                method => panic!("unexpected upstream method: {method}"),
            };
            Json(json!({"jsonrpc":"2.0","id":rpc["id"],"result":result}))
        }
        let mut adapter = Adapter::default();
        let local = wrap(&mut adapter, Router::new().route("/mcp", any(answer))).await;
        let version = "2025-06-18";
        let headers = [
            ("authorization", "Bearer key"),
            ("mcp-protocol-version", version),
        ];
        let post = async |rpc: Value| {
            let response = send(local, Method::POST, &headers, &rpc.to_string()).await;
            if rpc.get("id").is_none() {
                assert_eq!(response.status(), StatusCode::ACCEPTED);
                return Value::Null;
            }
            assert_eq!(response.status(), StatusCode::OK);
            let body = to_bytes(response.into_body(), 1 << 16).await.unwrap();
            let reply: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(reply["id"], rpc["id"]);
            reply["result"].clone()
        };

        let init = post(json!({"jsonrpc":"2.0","id":1,"method":"initialize",
            "params":{"protocolVersion":version,"capabilities":{}}}))
        .await;
        assert_eq!(init["protocolVersion"], version);
        post(json!({"jsonrpc":"2.0","method":"notifications/initialized"})).await;
        let list = post(json!({"jsonrpc":"2.0","id":2,"method":"tools/list"})).await;
        let call = post(json!({"jsonrpc":"2.0","id":3,"method":"tools/call",
            "params":{"name":list["tools"][0]["name"],"arguments":{}}}))
        .await;
        assert_eq!(call["content"][0]["text"], "ok");
    }
}
