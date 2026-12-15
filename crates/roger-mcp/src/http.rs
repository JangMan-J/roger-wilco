//! Loopback Streamable HTTP (`HTTP/1.1` and `h2c` prior knowledge). Each POST
//! carries one JSON-RPC message; requests answer with JSON, `events/stream`
//! answers with an SSE body that ends after its final response. Callers must
//! present a loopback `Host`, an allowed (or absent) `Origin` and the `0600`
//! bearer secret (`implementation.md` §4.2).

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
use std::path::Path;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::sync::mpsc::UnboundedReceiver;

const MAX_REQUEST_BYTES: usize = 4 * 1024 * 1024;

type HttpBody = BoxBody<Bytes, Infallible>;

/// Read the bearer secret, minting a random `0600` one on first use.
pub(crate) fn load_or_mint_token(path: &Path) -> io::Result<String> {
    match std::fs::read_to_string(path) {
        Ok(text) => {
            let token = text.trim().to_string();
            if token.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "empty MCP token file",
                ));
            }
            Ok(token)
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {
            let mut raw = [0u8; 32];
            roger::fill_os_random(&mut raw)?;
            let token = roger::hex_encode(&raw);
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent)?;
            }
            let mut opts = std::fs::OpenOptions::new();
            opts.write(true).create_new(true);
            #[cfg(unix)]
            {
                use std::os::unix::fs::OpenOptionsExt as _;
                opts.mode(0o600);
            }
            let mut file = opts.open(path)?;
            file.write_all(token.as_bytes())?;
            file.sync_all()?;
            Ok(token)
        }
        Err(e) => Err(e),
    }
}

/// Load every per-client bearer token from a directory (one token per file). Each file is a
/// distinct admitted client credential; the file name is a human label. A missing dir admits no
/// clients yet.
pub fn load_client_tokens(dir: &Path) -> io::Result<Vec<String>> {
    let mut tokens = Vec::new();
    match std::fs::read_dir(dir) {
        Ok(entries) => {
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_file() {
                    let token = std::fs::read_to_string(&path)?.trim().to_string();
                    if !token.is_empty() {
                        tokens.push(token);
                    }
                }
            }
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    Ok(tokens)
}

/// Mint a fresh per-client bearer token into `dir/<label>` (`0600`) and return it. The label names
/// the client (e.g. a leash worker); each minted token is a distinct admitted credential, so no
/// shared secret exists to migrate away from later.
pub fn mint_client_token(dir: &Path, label: &str) -> io::Result<String> {
    if label.is_empty() || label.contains('/') || label.contains('\\') || label == "." || label == ".." {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "invalid token label"));
    }
    std::fs::create_dir_all(dir)?;
    let mut raw = [0u8; 32];
    roger::fill_os_random(&mut raw)?;
    let token = roger::hex_encode(&raw);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        opts.mode(0o600);
    }
    let mut file = opts.open(dir.join(label))?;
    file.write_all(token.as_bytes())?;
    file.sync_all()?;
    Ok(token)
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

struct Gate {
    endpoint: String,
    tokens: Vec<String>,
    allow_origins: Vec<String>,
}

fn plain(status: StatusCode, text: &'static str) -> Response<HttpBody> {
    let mut resp = Response::new(Full::new(Bytes::from_static(text.as_bytes())).boxed());
    *resp.status_mut() = status;
    if status == StatusCode::UNAUTHORIZED {
        resp.headers_mut().insert(
            "www-authenticate",
            hyper::header::HeaderValue::from_static("Bearer"),
        );
    }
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

fn is_loopback_host(host: &str) -> bool {
    let name = if let Some(rest) = host.strip_prefix('[') {
        rest.split_once(']').map_or(rest, |(h, _)| h)
    } else {
        host.rsplit_once(':').map_or(host, |(h, _)| h)
    };
    matches!(name, "127.0.0.1" | "localhost" | "::1")
        || name
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
}

impl Gate {
    /// Host, then Origin, then Bearer: a cross-origin caller is refused (403)
    /// whether or not it holds the secret; a same-origin caller without it gets 401.
    fn check(&self, req: &Request<Incoming>) -> Result<(), Response<HttpBody>> {
        if req.uri().path() != self.endpoint {
            return Err(plain(StatusCode::NOT_FOUND, "not found"));
        }
        let host = req
            .headers()
            .get(hyper::header::HOST)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
            .or_else(|| req.uri().authority().map(|a| a.to_string()));
        if !host.as_deref().is_some_and(is_loopback_host) {
            return Err(plain(StatusCode::FORBIDDEN, "loopback Host required"));
        }
        if let Some(origin) = req.headers().get(hyper::header::ORIGIN) {
            let origin = origin.to_str().unwrap_or("");
            if !self.allow_origins.iter().any(|o| o == origin) {
                return Err(plain(StatusCode::FORBIDDEN, "origin not allowed"));
            }
        }
        let presented = req
            .headers()
            .get(hyper::header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "))
            .unwrap_or("");
        if !self
            .tokens
            .iter()
            .any(|t| constant_time_eq(presented.as_bytes(), t.as_bytes()))
        {
            return Err(plain(StatusCode::UNAUTHORIZED, "bearer token required"));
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
    req: Request<Incoming>,
) -> Result<Response<HttpBody>, Infallible> {
    if let Err(resp) = gate.check(&req) {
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
    tokens: Vec<String>,
    allow_origins: Vec<String>,
) -> io::Result<()> {
    let addr: SocketAddr = bind
        .parse()
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, format!("--http {bind}: {e}")))?;
    if !addr.ip().is_loopback() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "--http must bind a loopback address",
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
        tokens,
        allow_origins,
    });
    loop {
        let (stream, _) = listener.accept().await?;
        let engine = engine.clone();
        let gate = gate.clone();
        tokio::spawn(async move {
            let service =
                hyper::service::service_fn(move |req| route(engine.clone(), gate.clone(), req));
            let _ = hyper_util::server::conn::auto::Builder::new(TokioExecutor::new())
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });
    }
}

#[cfg(test)]
mod token_store_tests {
    use super::{load_client_tokens, mint_client_token};

    #[test]
    fn per_client_tokens_are_distinct_and_reloadable() {
        let dir = tempfile::tempdir().unwrap();
        let d = dir.path();
        assert!(load_client_tokens(d).unwrap().is_empty(), "missing dir admits none");
        let a = mint_client_token(d, "worker-a").unwrap();
        let b = mint_client_token(d, "worker-b").unwrap();
        assert_ne!(a, b, "each client gets a distinct credential");
        assert_eq!(a.len(), 64, "32 random bytes hex-encoded");
        let mut loaded = load_client_tokens(d).unwrap();
        loaded.sort();
        let mut want = vec![a.clone(), b.clone()];
        want.sort();
        assert_eq!(loaded, want, "both admitted on reload");
        // Re-minting the same label is refused (credential already exists).
        assert!(mint_client_token(d, "worker-a").is_err());
        // Path-traversal labels are refused.
        assert!(mint_client_token(d, "../escape").is_err());
        assert!(mint_client_token(d, "").is_err());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(d.join("worker-a")).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "token file is 0600");
        }
    }
}
