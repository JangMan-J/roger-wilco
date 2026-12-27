//! The client's tools for a donor that speaks MCP over its control channel. No port is
//! opened: each `tools/*` message goes to the client as `mcp/message` and back.
use serde_json::{Map, Value, json};

/// The version the client's own servers speak, and the one the donor initializes with.
const VERSION: &str = "2026-07-28";
const DONOR_VERSION: &str = "2025-11-25";
/// The model's id for a call, as the donor sends it along.
const CALL_ID: &str = "claudecode/toolUseId";

/// Where a message from the donor goes.
pub(super) enum Route {
    /// Answered here.
    Reply(Value),
    /// The client's to answer.
    Forward {
        method: &'static str,
        params: Map<String, Value>,
        call: Option<String>,
    },
    /// The donor stopped waiting for this request.
    Withdraw(Value),
}

/// The donor waits for an answer to every message, including notifications.
pub(super) fn reply(message: &Value, outcome: Result<Value, Value>) -> Value {
    let mut body = match outcome {
        Ok(result) => json!({"jsonrpc":"2.0","result":result}),
        Err(error) => json!({"jsonrpc":"2.0","error":error}),
    };
    if let Some(id) = message.get("id").filter(|id| !id.is_null()) {
        body["id"] = id.clone();
    }
    json!({"mcp_response":body})
}

pub(super) fn failed(message: &Value, why: &str) -> Value {
    reply(message, Err(json!({"code":-32603,"message":why})))
}

pub(super) fn route(name: &str, message: &Value) -> Route {
    if message.get("id").is_none_or(Value::is_null) {
        return if message["method"] == "notifications/cancelled" {
            Route::Withdraw(message["params"]["requestId"].clone())
        } else {
            Route::Reply(reply(message, Ok(json!({}))))
        };
    }
    let method = match message["method"].as_str() {
        Some("initialize") => {
            let asked = message["params"]["protocolVersion"].as_str();
            return Route::Reply(reply(
                message,
                Ok(
                    json!({"protocolVersion":asked.unwrap_or(DONOR_VERSION),"capabilities":{"tools":{}},
                    "serverInfo":{"name":name,"version":env!("CARGO_PKG_VERSION")}}),
                ),
            ));
        }
        Some("ping") => return Route::Reply(reply(message, Ok(json!({})))),
        Some("tools/list") => "tools/list",
        Some("tools/call") => "tools/call",
        _ => {
            let error = json!({"code":-32601,"message":"Method not found"});
            return Route::Reply(reply(message, Err(error)));
        }
    };
    let mut params = message["params"].as_object().cloned().unwrap_or_default();
    let mut meta = match params.remove("_meta") {
        Some(Value::Object(meta)) => meta,
        _ => Map::new(),
    };
    let call = meta.get(CALL_ID).and_then(Value::as_str).map(str::to_owned);
    for (key, value) in [
        ("protocolVersion", json!(VERSION)),
        ("clientCapabilities", json!({})),
        (
            "clientInfo",
            json!({"name":"roger","version":env!("CARGO_PKG_VERSION")}),
        ),
    ] {
        meta.insert(format!("io.modelcontextprotocol/{key}"), value);
    }
    params.insert("_meta".into(), Value::Object(meta));
    Route::Forward {
        method,
        params,
        call,
    }
}

/// The request to the client. A call names its session and tool row, so the client can
/// attribute it without guessing.
pub(super) fn request(
    key: &str,
    server: &str,
    method: &str,
    params: Map<String, Value>,
    session: &str,
    call: Option<&str>,
) -> Value {
    use agent_client_protocol::v2::schema::{CLIENT_METHOD_NAMES, MessageMcpRequest};
    let message =
        MessageMcpRequest::new(server.to_owned(), key.to_owned(), method).params(Some(params));
    let mut request =
        crate::acp::request(json!(key), CLIENT_METHOD_NAMES.mcp_message, json!(message));
    if let Some(call) = call {
        request["params"]["sessionId"] = json!(session);
        request["params"]["toolCallId"] = json!(call);
    }
    request
}

/// The client's answer as the donor's MCP client takes it.
pub(super) fn answered(message: &Value, frame: &Value) -> Value {
    if let Some(error) = frame.get("error").filter(|e| !e.is_null()) {
        return failed(
            message,
            error["message"].as_str().unwrap_or("The client failed"),
        );
    }
    let inner = &frame["result"];
    match inner.get("error").filter(|e| !e.is_null()) {
        Some(error) => reply(message, Err(error.clone())),
        None => reply(message, Ok(inner["result"].clone())),
    }
}

/// The client's progress on a call, as the donor's MCP client takes it. `None` unless the
/// donor offered a token with that very call, a string or an integer, and this names it.
/// Tokens repeat between donors, so the token never selects the call.
pub(super) fn progress(ask: &Value, note: &Value) -> Option<Value> {
    let offered = ask
        .pointer("/message/params/_meta/progressToken")
        .filter(|t| t.is_string() || t.is_i64() || t.is_u64())?;
    if note["method"] != "notifications/progress"
        || note.pointer("/params/progressToken") != Some(offered)
    {
        return None;
    }
    let message =
        json!({"jsonrpc":"2.0","method":"notifications/progress","params":note["params"]});
    Some(json!({"server_name":ask["server_name"],"message":message}))
}

/// The bare tool behind the donor's name for one the client lends.
pub(super) fn lent<'a>(tool: &'a str, servers: &[String]) -> Option<&'a str> {
    let rest = tool.strip_prefix("mcp__")?;
    servers.iter().find_map(|name| {
        let safe: String = name
            .chars()
            .map(|c| {
                if c.is_ascii_alphanumeric() || c == '-' {
                    c
                } else {
                    '_'
                }
            })
            .collect();
        rest.strip_prefix(&safe)?.strip_prefix("__")
    })
}
