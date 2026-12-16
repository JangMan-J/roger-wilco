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
            (
                now + Duration::from_secs(300),
                roger::sha256_hex(args.to_string().as_bytes()),
            ),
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
            *expires > Instant::now() && digest == &roger::sha256_hex(args.to_string().as_bytes())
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

pub(crate) fn validate(method: &str, params: &Value, legacy: bool) -> Result<()> {
    if !params.is_object() {
        return Err(invalid("params must be an object"));
    }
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
