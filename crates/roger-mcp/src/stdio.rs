//! Newline-delimited JSON-RPC 2.0 on stdin/stdout; diagnostics go to stderr.

use crate::{McpEngine, Reply, rpc_error};
use serde_json::Value;
use std::io;
use std::sync::Arc;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const PARSE_ERROR: i64 = -32700;

pub(crate) async fn serve(engine: Arc<McpEngine>) -> io::Result<()> {
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<Value>();
    let writer = tokio::spawn(async move {
        let mut out = tokio::io::stdout();
        while let Some(msg) = rx.recv().await {
            let mut line = msg.to_string().into_bytes();
            line.push(b'\n');
            if out.write_all(&line).await.is_err() || out.flush().await.is_err() {
                break;
            }
        }
    });
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut legacy = false;
    let mut requests = tokio::task::JoinSet::new();
    let mut pending = std::collections::HashMap::<String, tokio::sync::oneshot::Sender<()>>::new();
    let (open, _) = tokio::sync::watch::channel(());
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                let _ = tx.send(rpc_error(&Value::Null, PARSE_ERROR, e.to_string()));
                continue;
            }
        };
        // Register cancellation in input order, before dispatching work. An
        // immediately following cancellation can otherwise overtake setup.
        if msg["jsonrpc"] == "2.0"
            && msg.get("id").is_none()
            && msg["method"] == "notifications/cancelled"
        {
            if let Some(cancel) = pending.remove(&msg["params"]["requestId"].to_string()) {
                let _ = cancel.send(());
            }
            continue;
        }
        if msg["method"] == "initialize" {
            legacy = msg["params"]["protocolVersion"] == crate::LEGACY_PROTOCOL_VERSION;
        }
        let engine = engine.clone();
        let tx = tx.clone();
        while requests.try_join_next().is_some() {}
        pending.retain(|_, sender| !sender.is_closed());
        let (cancel, mut cancelled) = tokio::sync::oneshot::channel();
        let mut closed = open.subscribe();
        if let Some(id) = msg.get("id") {
            let key = id.to_string();
            if pending.contains_key(&key) {
                let _ = tx.send(rpc_error(id, -32600, "duplicate in-flight request ID"));
                continue;
            }
            pending.insert(key, cancel);
        }
        requests.spawn(async move {
            let reply = tokio::select! {
                biased;
                _ = &mut cancelled => return,
                value = engine.handle(msg,tx.clone(),legacy) => value,
            };
            match reply {
                Reply::Now(response) => {
                    let _ = tx.send(response);
                }
                Reply::Stream(mut stream) => tokio::select! {
                    _ = &mut stream => {},
                    _ = closed.changed() => stream.abort(),
                    _ = cancelled => stream.abort(),
                },
                Reply::None => {}
            }
        });
    }
    drop(open);
    while requests.join_next().await.is_some() {}
    drop(tx);
    let _ = writer.await;
    Ok(())
}
