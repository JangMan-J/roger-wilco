//! Loopback Connect-RPC HTTP/1.1 client for the Cascade language-server host.

use crate::AcpAgentConfig;
use axum::{
    body::{Body, to_bytes},
    http::{Method, header},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering},
};
use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};

const SIDECAR_BODY_LIMIT: usize = 2 * 1024 * 1024;
const SIDECAR_RPC_TIMEOUT: Duration = Duration::from_secs(3);

/// Authentication headers and token env var for the Cascade loopback HTTP server.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SidecarRpcSpec {
    pub(crate) token_env: String,
    pub(crate) token_header: String,
    #[serde(default)]
    pub(crate) headers: BTreeMap<String, String>,
}

#[derive(Debug)]
pub(crate) struct SidecarClient {
    spec: SidecarRpcSpec,
    token: Mutex<String>,
    pid: Arc<AtomicU32>,
    pinned_port: Mutex<Option<u16>>,
    cached_port: Mutex<Option<u16>>,
}

impl SidecarClient {
    pub(crate) fn prepare(config: &mut AcpAgentConfig, spec: SidecarRpcSpec) -> Arc<Self> {
        let token = mint_token();
        *config = config.clone().env(&spec.token_env, &token);
        Arc::new(Self {
            spec,
            token: Mutex::new(token),
            pid: Arc::new(AtomicU32::new(0)),
            pinned_port: Mutex::new(None),
            cached_port: Mutex::new(None),
        })
    }

    pub(crate) fn pid_slot(&self) -> Arc<AtomicU32> {
        self.pid.clone()
    }

    /// Pin an explicitly discovered server endpoint (`daemon/cli-server.json`),
    /// bypassing `/proc` socket table discovery and replacing the minted token.
    pub(crate) fn set_endpoint(&self, port: u16, token: String) {
        if let Ok(mut g) = self.token.lock() {
            *g = token;
        }
        if let Ok(mut g) = self.pinned_port.lock() {
            *g = Some(port);
        }
        if let Ok(mut g) = self.cached_port.lock() {
            *g = Some(port);
        }
    }

    fn current_token(&self) -> String {
        self.token.lock().map(|g| g.clone()).unwrap_or_default()
    }

    /// Issue one unary Connect call to the donor's loopback language server.
    pub(crate) async fn call(&self, path: &str, payload: &Value) -> Result<Value, String> {
        self.post_json(path, payload).await
    }

    /// Unary POST preserving the HTTP status and decoded JSON body. A Connect
    /// `404` carrying `{"code":"not_found"}` is a resource miss on the active
    /// listener, so it does not evict `cached_port`.
    pub(crate) async fn call_status(
        &self,
        path: &str,
        payload: &Value,
    ) -> Result<(u16, Value), String> {
        let is_resource_miss = |status: u16, value: &Value| {
            status == 404 && value.get("code").and_then(Value::as_str) == Some("not_found")
        };
        if let Some(port) = self.pinned_port.lock().ok().and_then(|g| *g) {
            return self.post_to_port(port, path, payload).await;
        }
        let cached = self.cached_port.lock().ok().and_then(|g| *g);
        if let Some(port) = cached {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value))
                    if (200..300).contains(&status) || is_resource_miss(status, &value) =>
                {
                    return Ok((status, value));
                }
                Ok((404, _)) | Err(_) => {
                    if let Ok(mut g) = self.cached_port.lock()
                        && *g == Some(port)
                    {
                        *g = None;
                    }
                }
                Ok((status, value)) => return Ok((status, value)),
            }
        }

        let root_pid = self.pid.load(Ordering::Acquire);
        if root_pid == 0 {
            return Err("sidecar donor process is not running".into());
        }
        let candidates = discover_loopback_ports(root_pid);
        if candidates.is_empty() {
            return Err(format!(
                "no loopback sidecar listener found for donor pid {root_pid}"
            ));
        }

        let mut last_err = String::from("no sidecar candidate accepted request");
        for port in candidates {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value))
                    if (200..300).contains(&status) || is_resource_miss(status, &value) =>
                {
                    if let Ok(mut g) = self.cached_port.lock() {
                        *g = Some(port);
                    }
                    return Ok((status, value));
                }
                Ok((404, _)) => {
                    last_err = format!("sidecar port {port} returned HTTP 404");
                }
                Ok((status, value)) => {
                    return Ok((status, value));
                }
                Err(err) => {
                    last_err = err;
                }
            }
        }
        Err(last_err)
    }

    /// Open a server-streaming Connect call and yield each frame's JSON message.
    /// Frames are the Connect envelope: 1 flag byte, 4-byte big-endian length,
    /// then a JSON message body.
    pub(crate) async fn stream(
        self: Arc<Self>,
        path: &str,
        payload: &Value,
    ) -> Result<tokio::sync::mpsc::UnboundedReceiver<Value>, String> {
        if let Some(port) = self.pinned_port.lock().ok().and_then(|g| *g) {
            return self.stream_port(port, path, payload).await;
        }
        let root_pid = self.pid.load(Ordering::Acquire);
        if root_pid == 0 {
            return Err("sidecar donor process is not running".into());
        }
        let cached = self.cached_port.lock().ok().and_then(|g| *g);
        let candidates = match cached {
            Some(port) => vec![port],
            None => discover_loopback_ports(root_pid),
        };
        if candidates.is_empty() {
            return Err(format!(
                "no loopback sidecar listener found for donor pid {root_pid}"
            ));
        }
        self.stream_port(candidates[0], path, payload).await
    }

    async fn stream_port(
        &self,
        port: u16,
        path: &str,
        payload: &Value,
    ) -> Result<tokio::sync::mpsc::UnboundedReceiver<Value>, String> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
        let stream = match timeout(SIDECAR_RPC_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => {
                if let Ok(mut g) = self.cached_port.lock()
                    && *g == Some(port)
                {
                    *g = None;
                }
                return Err(format!("sidecar connect {addr}: {err}"));
            }
            Err(_) => return Err(format!("sidecar connect {addr} timed out")),
        };
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|err| format!("sidecar handshake {addr}: {err}"))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let token = self.current_token();
        let mut builder = hyper::Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/connect+json")
            .header(header::HOST, format!("127.0.0.1:{port}"))
            .header(self.spec.token_header.as_str(), token.as_str());
        for (name, value) in &self.spec.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        let message = payload.to_string().into_bytes();
        let mut framed = Vec::with_capacity(5 + message.len());
        framed.push(0);
        framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
        framed.extend_from_slice(&message);
        let request = builder
            .body(Body::from(framed))
            .map_err(|err| err.to_string())?;
        let response = match timeout(SIDECAR_RPC_TIMEOUT, sender.send_request(request)).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(err)) => return Err(format!("sidecar stream {addr}: {err}")),
            Err(_) => return Err(format!("sidecar stream {addr} timed out")),
        };
        if !(200..300).contains(&response.status().as_u16()) {
            return Err(format!("sidecar stream HTTP {}", response.status()));
        }
        tokio::spawn(async move {
            use http_body_util::BodyExt as _;
            let mut body = response.into_body();
            let mut buf: Vec<u8> = Vec::new();
            loop {
                let frame = tokio::select! {
                    frame = body.frame() => frame,
                    _ = tx.closed() => break,
                };
                let Some(frame) = frame else { break };
                let Ok(frame) = frame else { break };
                let Some(chunk) = frame.data_ref() else {
                    continue;
                };
                buf.extend_from_slice(chunk);
                loop {
                    if buf.len() < 5 {
                        break;
                    }
                    let flags = buf[0];
                    let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                    if buf.len() < 5 + len {
                        break;
                    }
                    let message = &buf[5..5 + len];
                    if flags & 0x02 == 0
                        && let Ok(value) = serde_json::from_slice::<Value>(message)
                    {
                        let _ = tx.send(value);
                    }
                    let end = flags & 0x02 != 0;
                    buf.drain(..5 + len);
                    if end {
                        return;
                    }
                }
            }
        });
        Ok(rx)
    }

    async fn post_json(&self, path: &str, payload: &Value) -> Result<Value, String> {
        if let Some(port) = self.pinned_port.lock().ok().and_then(|g| *g) {
            return match self.post_to_port(port, path, payload).await {
                Ok((status, value)) if (200..300).contains(&status) => Ok(value),
                Ok((status, _)) => Err(format!("sidecar HTTP {status}")),
                Err(err) => Err(err),
            };
        }
        let cached = self.cached_port.lock().ok().and_then(|g| *g);
        if let Some(port) = cached {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value)) if (200..300).contains(&status) => return Ok(value),
                Ok((404, _)) | Err(_) => {
                    if let Ok(mut g) = self.cached_port.lock()
                        && *g == Some(port)
                    {
                        *g = None;
                    }
                }
                Ok((status, _)) => return Err(format!("sidecar HTTP {status}")),
            }
        }

        let root_pid = self.pid.load(Ordering::Acquire);
        if root_pid == 0 {
            return Err("sidecar donor process is not running".into());
        }
        let candidates = discover_loopback_ports(root_pid);
        if candidates.is_empty() {
            return Err(format!(
                "no loopback sidecar listener found for donor pid {root_pid}"
            ));
        }

        let mut last_err = String::from("no sidecar candidate accepted request");
        for port in candidates {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value)) if (200..300).contains(&status) => {
                    if let Ok(mut g) = self.cached_port.lock() {
                        *g = Some(port);
                    }
                    return Ok(value);
                }
                Ok((404, _)) => {
                    last_err = format!("sidecar port {port} returned HTTP 404");
                }
                Ok((status, _)) => {
                    last_err = format!("sidecar port {port} returned HTTP {status}");
                }
                Err(err) => {
                    last_err = err;
                }
            }
        }
        Err(last_err)
    }

    async fn post_to_port(
        &self,
        port: u16,
        path: &str,
        payload: &Value,
    ) -> Result<(u16, Value), String> {
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
        let stream = match timeout(SIDECAR_RPC_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => return Err(format!("sidecar connect {addr}: {err}")),
            Err(_) => return Err(format!("sidecar connect {addr} timed out")),
        };
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|err| format!("sidecar handshake {addr}: {err}"))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let token = self.current_token();
        let mut builder = hyper::Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::HOST, format!("127.0.0.1:{port}"))
            .header(self.spec.token_header.as_str(), token.as_str());
        for (name, value) in &self.spec.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        let request = builder
            .body(Body::from(payload.to_string()))
            .map_err(|err| err.to_string())?;
        let response = match timeout(SIDECAR_RPC_TIMEOUT, sender.send_request(request)).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(err)) => return Err(format!("sidecar request {addr}: {err}")),
            Err(_) => return Err(format!("sidecar request {addr} timed out")),
        };
        let status = response.status().as_u16();
        let bytes = match timeout(
            SIDECAR_RPC_TIMEOUT,
            to_bytes(Body::new(response.into_body()), SIDECAR_BODY_LIMIT),
        )
        .await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(err)) => return Err(format!("sidecar body {addr}: {err}")),
            Err(_) => return Err(format!("sidecar body {addr} timed out")),
        };
        if !(200..300).contains(&status) {
            return Ok((
                status,
                serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            ));
        }
        if bytes.iter().all(|b| b.is_ascii_whitespace()) {
            return Ok((status, json!({})));
        }
        let parsed = serde_json::from_slice(&bytes)
            .map_err(|err| format!("sidecar invalid JSON from {addr}: {err}"))?;
        Ok((status, parsed))
    }
}

fn mint_token() -> String {
    let mut bytes = [0u8; 16];
    let _ = getrandom::fill(&mut bytes);
    let mut out = String::with_capacity(32);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

#[cfg(target_os = "linux")]
fn process_tree(root_pid: u32) -> Vec<u32> {
    const MAX_TREE_PIDS: usize = 64;
    let mut pids = Vec::new();
    let mut visited = HashSet::new();
    let mut queue = VecDeque::from([root_pid]);
    while let Some(pid) = queue.pop_front() {
        if pids.len() >= MAX_TREE_PIDS || !visited.insert(pid) {
            continue;
        }
        pids.push(pid);
        let task_dir = format!("/proc/{pid}/task");
        let Ok(tasks) = std::fs::read_dir(task_dir) else {
            continue;
        };
        for task in tasks.flatten() {
            let children_path = task.path().join("children");
            let Ok(contents) = std::fs::read_to_string(children_path) else {
                continue;
            };
            for token in contents.split_whitespace() {
                if let Ok(child_pid) = token.parse::<u32>()
                    && !visited.contains(&child_pid)
                {
                    queue.push_back(child_pid);
                }
            }
        }
    }
    pids
}

#[cfg(target_os = "linux")]
fn listening(root_pid: u32, pids: &[u32]) -> Vec<u16> {
    let mut inodes = HashSet::new();
    for pid in pids {
        let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
            continue;
        };
        for entry in fds.flatten() {
            let Ok(target) = std::fs::read_link(entry.path()) else {
                continue;
            };
            let text = target.to_string_lossy();
            if let Some(inode) = text
                .strip_prefix("socket:[")
                .and_then(|s| s.strip_suffix(']'))
            {
                inodes.insert(inode.to_owned());
            }
        }
    }
    if inodes.is_empty() {
        return Vec::new();
    }

    let mut ports = Vec::new();
    let mut seen_ports = HashSet::new();
    for (table, loopback_ips) in [
        (
            format!("/proc/{root_pid}/net/tcp"),
            &["0100007F", "00000000"][..],
        ),
        (
            format!("/proc/{root_pid}/net/tcp6"),
            &[
                "00000000000000000000000001000000",
                "0000000000000000FFFF00000100007F",
                "00000000000000000000000000000000",
            ][..],
        ),
    ] {
        let Ok(raw) = std::fs::read_to_string(table) else {
            continue;
        };
        for line in raw.lines().skip(1) {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() < 10 || cols[3] != "0A" || !inodes.contains(cols[9]) {
                continue;
            }
            let Some((ip_hex, port_hex)) = cols[1].split_once(':') else {
                continue;
            };
            if !loopback_ips
                .iter()
                .any(|ip| ip.eq_ignore_ascii_case(ip_hex))
            {
                continue;
            }
            if let Ok(port) = u16::from_str_radix(port_hex, 16)
                && port > 0
                && seen_ports.insert(port)
            {
                ports.push(port);
            }
        }
    }
    ports
}

#[cfg(target_os = "linux")]
fn discover_loopback_ports(root_pid: u32) -> Vec<u16> {
    listening(root_pid, &process_tree(root_pid))
}

#[cfg(not(target_os = "linux"))]
fn discover_loopback_ports(_root_pid: u32) -> Vec<u16> {
    Vec::new()
}
