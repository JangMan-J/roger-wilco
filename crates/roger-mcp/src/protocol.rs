//! Stateless MCP envelopes and catalog pages, shared by both transports.
use crate::{INVALID_PARAMS, LEGACY_PROTOCOL_VERSION, PROTOCOL_VERSION};
use serde_json::{Value, json};
use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant},
};

// Short-lived random handles keep the pass and original arguments out of
// requestState. Consume once, only for a well-formed reply to this join.
#[derive(Default)]
pub(crate) struct Joins(Mutex<HashMap<String, (Instant, String)>>);

fn argument_digest(args: &Value) -> String {
    let mut args = args.clone();
    args.sort_all_objects();
    roger::sha256_hex(args.to_string().as_bytes())
}

impl Joins {
    pub(crate) fn issue(&self, args: &Value) -> std::result::Result<String, String> {
        let mut raw = [0; 32];
        roger::fill_os_random(&mut raw).map_err(|e| e.to_string())?;
        let token = roger::hex_encode(&raw);
        let mut pending = self.0.lock().unwrap();
        let now = Instant::now();
        pending.retain(|_, (expiry, _)| *expiry > now);
        if pending.len() >= 1024 {
            return Err("too many pending joins".into());
        }
        pending.insert(
            token.clone(),
            (now + Duration::from_secs(300), argument_digest(args)),
        );
        Ok(token)
    }

    pub(crate) fn consume(&self, params: &Value, args: &Value) -> Result<()> {
        let token = required(params, "requestState")?;
        let pass = &params["inputResponses"]["pass"];
        match required(pass, "action")? {
            "accept" => {
                required(&pass["content"], "pass")?;
            }
            "cancel" | "decline" => {}
            _ => return Err(invalid("invalid pass response")),
        }
        let mut pending = self.0.lock().unwrap();
        if !pending.get(token).is_some_and(|(expires, digest)| {
            *expires > Instant::now() && digest == &argument_digest(args)
        }) {
            return Err(invalid("unknown, expired or mismatched join state"));
        }
        pending.remove(token);
        Ok(())
    }
}

pub(crate) type RpcError = (i64, String);
pub(crate) type Result<T = Value> = std::result::Result<T, RpcError>;

pub(crate) fn invalid(reason: impl Into<String>) -> RpcError {
    (INVALID_PARAMS, reason.into())
}

pub(crate) fn required<'a>(params: &'a Value, key: &str) -> Result<&'a str> {
    params[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("{key} is required")))
}

/// Reject malformed envelopes before a transport uses the ID or method for routing.
pub(crate) fn parse_message(bytes: &[u8]) -> std::result::Result<Value, Value> {
    use crate::rpc_error;
    let msg: Value = serde_json::from_slice(bytes)
        .map_err(|e| rpc_error(&Value::Null, -32700, e.to_string()))?;
    if let Some(id) = msg.get("id")
        && !id.as_str().is_some_and(|s| !s.is_empty())
        && !id
            .as_i64()
            .is_some_and(|n| n.unsigned_abs() <= 9_007_199_254_740_991)
    {
        return Err(rpc_error(&Value::Null, -32600, "invalid request ID"));
    }
    if msg["jsonrpc"] != "2.0" || msg["method"].as_str().is_none_or(str::is_empty) {
        return Err(rpc_error(&msg["id"], -32600, "invalid request"));
    }
    if msg.get("params").is_some_and(|p| !p.is_object()) {
        return Err(rpc_error(
            &msg["id"],
            INVALID_PARAMS,
            "params must be an object",
        ));
    }
    Ok(msg)
}

pub(crate) fn validate(method: &str, params: &Value, legacy: bool) -> Result<()> {
    let meta = &params["_meta"];
    if params.get("_meta").is_none() && (legacy || matches!(method, "initialize" | "ping")) {
        return Ok(());
    }
    match required(meta, "io.modelcontextprotocol/protocolVersion")? {
        PROTOCOL_VERSION | LEGACY_PROTOCOL_VERSION => {}
        _ => return Err((-32022, "unsupported protocol version".into())),
    }
    if !meta["io.modelcontextprotocol/clientCapabilities"].is_object()
        || meta
            .get("io.modelcontextprotocol/clientInfo")
            .is_some_and(|v| !v.is_object())
    {
        return Err(invalid(
            "expected _meta clientCapabilities and optional clientInfo objects",
        ));
    }
    Ok(())
}

pub(crate) fn cache(mut result: Value) -> Value {
    result["cacheScope"] = json!("private");
    result["ttlMs"] = json!(0);
    result
}

pub(crate) fn page(params: &Value, key: &str, entries: Vec<Value>) -> Result {
    let start = match params.get("cursor") {
        None | Some(Value::Null) => 0,
        Some(Value::String(s)) if s.bytes().all(|b| b.is_ascii_digit()) => s
            .parse::<usize>()
            .ok()
            .filter(|&n| n <= entries.len())
            .ok_or_else(|| invalid("invalid cursor"))?,
        _ => return Err(invalid("invalid cursor")),
    };
    let end = (start + 100).min(entries.len());
    let mut out = json!({(key): &entries[start..end]});
    if end < entries.len() {
        out["nextCursor"] = json!(end.to_string());
    }
    Ok(cache(out))
}
