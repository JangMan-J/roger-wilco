//! Stateless MCP envelopes and catalog pages, shared by both transports.
use crate::{INVALID_PARAMS, LEGACY_PROTOCOL_VERSION, PROTOCOL_VERSION};
use serde_json::{Value, json};

pub(crate) type RpcError = (i64, String);
pub(crate) type Result<T = Value> = std::result::Result<T, RpcError>;

pub(crate) fn invalid(reason: impl Into<String>) -> RpcError {
    (INVALID_PARAMS, reason.into())
}

pub(crate) fn required<'a>(params: &'a Value, key: &str) -> Result<&'a str> {
    params[key].as_str().filter(|s| !s.is_empty()).ok_or_else(|| invalid(format!("{key} is required")))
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
        || meta.get("io.modelcontextprotocol/clientInfo").is_some_and(|v| !v.is_object()) {
        return Err(invalid("expected _meta clientCapabilities and optional clientInfo objects"));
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
        Some(Value::String(s)) if s.bytes().all(|b| b.is_ascii_digit()) => {
            s.parse::<usize>().ok().filter(|&n| n <= entries.len()).ok_or_else(||invalid("invalid cursor"))?
        }
        _ => return Err(invalid("invalid cursor")),
    };
    let end = (start + 100).min(entries.len());
    let mut out = json!({(key): &entries[start..end]});
    if end < entries.len() {
        out["nextCursor"] = json!(end.to_string());
    }
    Ok(cache(out))
}
