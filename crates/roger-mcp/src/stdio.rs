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
        // Requests run concurrently so a long-lived events/stream never holds
        // up other calls on the same pipe.
        if msg["method"] == "initialize" {
            legacy = msg["params"]["protocolVersion"] == crate::LEGACY_PROTOCOL_VERSION;
        }
        let engine = engine.clone();
        let tx = tx.clone();
        while requests.try_join_next().is_some() {}
        requests.spawn(async move {
            if let Reply::Now(response) = engine.handle(msg, tx.clone(), legacy).await {
                let _ = tx.send(response);
            }
        });
    }
    // stdin closed: end the streams so their sinks release the writer.
    while requests.join_next().await.is_some() {}
    engine.abort_streams();
    drop(tx);
    let _ = writer.await;
    Ok(())
}
