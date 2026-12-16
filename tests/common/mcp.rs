//! Modern per-request wire metadata for the raw transport tests.
use serde_json::{Value, json};

pub fn request(mut msg: Value) -> (String, Value) {
    let method = msg["method"].as_str().unwrap();
    let mut headers = format!("MCP-Protocol-Version: 2026-07-28\r\nMcp-Method: {method}\r\n");
    let field = match method {
        "resources/read" => "uri",
        "tasks/get" | "tasks/update" | "tasks/cancel" => "taskId",
        _ => "name",
    };
    if let Some(name) = msg["params"][field].as_str() {
        headers.push_str(&format!("Mcp-Name: {name}\r\n"));
    }
    if msg["params"].get("_meta").is_none() {
        msg["params"]["_meta"] = json!({
            "io.modelcontextprotocol/protocolVersion":"2026-07-28",
            "io.modelcontextprotocol/clientCapabilities":{},
        });
    }
    (headers, msg)
}
