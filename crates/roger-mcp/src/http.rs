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
use serde_json::Value;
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
        if req.uri().path() != self.endpoint {
            return Err(plain(StatusCode::NOT_FOUND, "not found"));
        }
        if let Some(origin) = req.headers().get(hyper::header::ORIGIN) {
            let origin = origin.to_str().unwrap_or("");
            if !self.allow_origins.iter().any(|o| o == origin) {
                return Err(plain(StatusCode::FORBIDDEN, "origin not allowed"));
            }
        }
        if !peer.ip().is_loopback() {
            return Err(plain(StatusCode::FORBIDDEN, "local clients only"));
        }
        if req.method() != Method::POST {
            return Err(plain(StatusCode::METHOD_NOT_ALLOWED, "POST only"));
        }
        Ok(())
    }
}

/// SSE body draining one stream's messages until its final JSON-RPC response.
struct SseBody {
    rx: UnboundedReceiver<Value>,
    done: bool,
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
    let body = match Limited::new(req.into_body(), MAX_REQUEST_BYTES)
        .collect()
        .await
    {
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
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    Ok(match engine.handle(msg, tx).await {
        Reply::Now(v) => json_response(&v),
        Reply::None => {
            let mut resp = Response::new(Full::new(Bytes::new()).boxed());
            *resp.status_mut() = StatusCode::ACCEPTED;
            resp
        }
        Reply::Stream => {
            let mut resp = Response::new(SseBody { rx, done: false }.boxed());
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
