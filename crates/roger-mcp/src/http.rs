//! Local Streamable HTTP (`HTTP/1.1` and `h2c` prior knowledge). Each POST carries one JSON-RPC
//! message; requests answer with JSON, `events/stream` answers with an SSE body that ends after
//! its final response. Only loopback peers are admitted: the sandbox + loopback bind is the
//! security boundary for local clients (e.g. leashed vendor agents). Remote access is a Roger
//! peer (owner-signed `pass`/`join` admission over QUIC), not this endpoint — so there is no
//! bearer-token gate here.

use crate::{McpEngine, Reply};
use bytes::Bytes;
use http_body_util::combinators::BoxBody;
use http_body_util::{BodyExt, Full, Limited};
use hyper::body::{Body, Frame, Incoming};
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo};
use serde_json::{Value, json};
use std::convert::Infallible;
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::mpsc::UnboundedReceiver;

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

type HttpBody = BoxBody<Bytes, Infallible>;

struct Gate {
    endpoint: String,
    allow_origins: Vec<String>,
    local: SocketAddr,
}

fn plain(status: StatusCode, text: &'static str) -> Response<HttpBody> {
    let mut resp = Response::new(Full::new(Bytes::from_static(text.as_bytes())).boxed());
    *resp.status_mut() = status;
    resp
}

fn json_response(v: &Value) -> Response<HttpBody> {
    let mut resp = Response::new(Full::new(Bytes::from(v.to_string())).boxed());
    resp.headers_mut().insert(
        hyper::header::CONTENT_TYPE,
        hyper::header::HeaderValue::from_static("application/json"),
    );
    resp
}

impl Gate {
    /// Path, Origin, locality, method. The peer address (not the spoofable Host header) decides
    /// locality: only loopback peers are admitted. Remote callers go through Roger peer admission.
    fn check(&self, req: &Request<Incoming>, peer: SocketAddr) -> Result<(), Response<HttpBody>> {
        if let Some(origin) = req.headers().get(hyper::header::ORIGIN) {
            let origin = origin.to_str().unwrap_or("");
            if !self.allow_origins.iter().any(|o| o == origin) {
                return Err(plain(StatusCode::FORBIDDEN, "origin not allowed"));
            }
        }
        if !peer.ip().is_loopback() {
            return Err(plain(StatusCode::FORBIDDEN, "local clients only"));
        }
        if req.method() == Method::GET
            && (req.uri().path() == self.card_path()
                || req.uri().path() == "/.well-known/ai-catalog.json")
        {
            return Ok(());
        }
        if req.uri().path() != self.endpoint {
            return Err(plain(StatusCode::NOT_FOUND, "not found"));
        }
        if req.method() != Method::POST {
            return Err(plain(StatusCode::METHOD_NOT_ALLOWED, "POST only"));
        }
        let accepts = |media: &str| {
            req.headers().get_all("accept").iter().any(|value| {
                value.to_str().unwrap_or("").split(',').any(|range| {
                    let mut parts = range.trim().split(';');
                    let kind = parts.next().unwrap_or("").trim();
                    (kind.eq_ignore_ascii_case(media)
                        || kind == "*/*"
                        || (kind == "application/*" && media == "application/json")
                        || (kind == "text/*" && media == "text/event-stream"))
                        && !parts.any(|v| {
                            v.trim()
                                .strip_prefix("q=")
                                .is_some_and(|q| q.parse::<f32>().unwrap_or(0.0) <= 0.0)
                        })
                })
            })
        };
        if !accepts("application/json") || !accepts("text/event-stream") {
            return Err(plain(
                StatusCode::NOT_ACCEPTABLE,
                "Accept must allow JSON and event streams",
            ));
        }
        if !req
            .headers()
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|s| {
                s.split(';')
                    .next()
                    .unwrap_or("")
                    .trim()
                    .eq_ignore_ascii_case("application/json")
            })
        {
            return Err(plain(
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                "expected application/json",
            ));
        }
        Ok(())
    }

    fn card_path(&self) -> String {
        format!("{}/server-card", self.endpoint.trim_end_matches('/'))
    }

    fn metadata(&self, path: &str) -> Response<HttpBody> {
        let (kind, doc) = if path == self.card_path() {
            (
                "application/mcp-server-card+json",
                json!({
                    "$schema":"https://modelcontextprotocol.io/schemas/server-card.json",
                    "name":"roger","version":env!("CARGO_PKG_VERSION"),
                    "description":"Local Roger mail, groups, offers, and event subscriptions.",
                    "remotes":[{"type":"streamable-http","url":format!("http://{}{}",self.local,self.endpoint),
                        "supportedVersions":[crate::PROTOCOL_VERSION,crate::LEGACY_PROTOCOL_VERSION]}]
                }),
            )
        } else {
            (
                "application/ai-catalog+json",
                json!({"entries":[{"type":"application/mcp-server-card+json","url":self.card_path()}]}),
            )
        };
        let mut response = json_response(&doc);
        response.headers_mut().insert(
            "content-type",
            hyper::header::HeaderValue::from_static(kind),
        );
        response
    }
}

// Legacy callers explicitly select their binding. Modern routing hints must
// agree with the message the adapter will actually execute.
fn headers(headers: &hyper::HeaderMap, msg: &Value) -> Result<bool, &'static str> {
    let header = |k: &str| headers.get(k).and_then(|v| v.to_str().ok());
    let params = &msg["params"];
    let method = msg["method"].as_str().unwrap_or("");
    let legacy = header("mcp-protocol-version") == Some(crate::LEGACY_PROTOCOL_VERSION);
    if (legacy || matches!(method, "initialize" | "ping"))
        && params.get("_meta").is_none()
        && header("mcp-method").is_none()
    {
        return Ok(legacy);
    }
    let version = header("mcp-protocol-version").ok_or("missing MCP-Protocol-Version")?;
    if headers.get_all("mcp-method").iter().count() != 1 || header("mcp-method") != Some(method) {
        return Err("missing or mismatched Mcp-Method");
    }
    if headers.get_all("mcp-protocol-version").iter().count() != 1
        || params["_meta"]["io.modelcontextprotocol/protocolVersion"]
            .as_str()
            .is_some_and(|v| v != version)
    {
        return Err("MCP-Protocol-Version mismatch");
    }
    let field = match method {
        "tools/call" | "prompts/get" | "events/poll" | "events/stream" | "events/subscribe"
        | "events/unsubscribe" => "name",
        "resources/read" => "uri",
        "tasks/get" | "tasks/update" | "tasks/cancel" => "taskId",
        _ => return Ok(legacy),
    };
    let raw = header("mcp-name").ok_or("missing Mcp-Name")?;
    let decoded = if let Some(enc) = raw
        .strip_prefix("=?base64?")
        .and_then(|v| v.strip_suffix("?="))
    {
        String::from_utf8(roger::b64_decode(enc).map_err(|_| "invalid Mcp-Name")?)
            .map_err(|_| "invalid Mcp-Name")?
    } else {
        raw.to_owned()
    };
    if headers.get_all("mcp-name").iter().count() != 1
        || decoded.is_empty()
        || params[field] != decoded
    {
        return Err("Mcp-Name mismatch");
    }
    Ok(legacy)
}

/// SSE body draining one stream's messages until its final JSON-RPC response.
struct SseBody {
    rx: UnboundedReceiver<Value>,
    stream: tokio::task::JoinHandle<()>,
    done: bool,
}

// HTTP request IDs are not unique across clients. Disconnect cancels only
// this response's work, even when another HTTP client reused the same ID.
impl Drop for SseBody {
    fn drop(&mut self) {
        self.stream.abort();
    }
}

impl Body for SseBody {
    type Data = Bytes;
    type Error = Infallible;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Infallible>>> {
        if self.done {
            return Poll::Ready(None);
        }
        match self.rx.poll_recv(cx) {
            Poll::Ready(Some(msg)) => {
                // A message carrying an id is the stream's final response.
                if msg.get("id").is_some() && msg.get("method").is_none() {
                    self.done = true;
                }
                Poll::Ready(Some(Ok(Frame::data(Bytes::from(format!(
                    "data: {msg}\n\n"
                ))))))
            }
            Poll::Ready(None) => {
                self.done = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

async fn route(
    engine: Arc<McpEngine>,
    gate: Arc<Gate>,
    peer: SocketAddr,
    req: Request<Incoming>,
) -> Result<Response<HttpBody>, Infallible> {
    if let Err(resp) = gate.check(&req, peer) {
        return Ok(resp);
    }
    if req.method() == Method::GET {
        return Ok(gate.metadata(req.uri().path()));
    }
    let (parts, body) = req.into_parts();
    let body = match Limited::new(body, MAX_REQUEST_BYTES).collect().await {
        Ok(b) => b.to_bytes(),
        Err(_) => return Ok(plain(StatusCode::PAYLOAD_TOO_LARGE, "request too large")),
    };
    let msg: Value = match serde_json::from_slice(&body) {
        Ok(v @ Value::Object(_)) => v,
        _ => {
            return Ok(json_response(&crate::rpc_error(
                &Value::Null,
                -32700,
                "expected one JSON-RPC object",
            )));
        }
    };
    let legacy = match headers(&parts.headers, &msg) {
        Ok(v) => v,
        Err(reason) => {
            let mut res = json_response(&crate::rpc_error(&msg["id"], -32020, reason));
            *res.status_mut() = StatusCode::BAD_REQUEST;
            return Ok(res);
        }
    };
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    Ok(match engine.handle(msg, tx, legacy).await {
        Reply::Now(v) => json_response(&v),
        Reply::None => {
            let mut resp = Response::new(Full::new(Bytes::new()).boxed());
            *resp.status_mut() = StatusCode::ACCEPTED;
            resp
        }
        Reply::Stream(stream) => {
            let mut resp = Response::new(
                SseBody {
                    rx,
                    stream,
                    done: false,
                }
                .boxed(),
            );
            let headers = resp.headers_mut();
            headers.insert(
                hyper::header::CONTENT_TYPE,
                hyper::header::HeaderValue::from_static("text/event-stream"),
            );
            headers.insert(
                hyper::header::CACHE_CONTROL,
                hyper::header::HeaderValue::from_static("no-store"),
            );
            resp
        }
    })
}

pub async fn serve(
    engine: Arc<McpEngine>,
    bind: &str,
    endpoint: String,
    allow_origins: Vec<String>,
) -> io::Result<()> {
    let addr: SocketAddr = bind
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("--http {bind}: {e}")))?;
    if !addr.ip().is_loopback() || !endpoint.starts_with('/') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected loopback --http and absolute endpoint path",
        ));
    }
    let listener = tokio::net::TcpListener::bind(addr).await?;
    let local = listener.local_addr()?;
    {
        let mut out = io::stdout().lock();
        writeln!(out, "http://{local}{endpoint}")?;
        out.flush()?;
    }
    let gate = Arc::new(Gate {
        endpoint,
        allow_origins,
        local,
    });
    loop {
        let (stream, peer) = listener.accept().await?;
        let engine = engine.clone();
        let gate = gate.clone();
        tokio::spawn(async move {
            let service = hyper::service::service_fn(move |req| {
                route(engine.clone(), gate.clone(), peer, req)
            });
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}
