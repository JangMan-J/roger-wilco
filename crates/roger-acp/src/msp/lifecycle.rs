//! Translate ACP session lifecycle requests and replay native MSP history.
use super::{Out, command, update};
use serde_json::{Value, json};

fn item_text(item: &Value) -> Option<&str> {
    item["text"]
        .as_str()
        .or_else(|| item["message"].as_str())
        .filter(|t| !t.is_empty())
}

/// Replay a served inline history envelope as ACP session updates, in order.
pub(super) fn history(sid: &str, history: &Value) -> Vec<Out> {
    let Some(items) = history["items"].as_array() else {
        return vec![];
    };
    let mut out = vec![];
    for item in items {
        let Some(id) = item["itemId"].as_str() else {
            continue;
        };
        let body = match item["kind"].as_str() {
            Some("userMessage") => item_text(item).map(|t| {
                json!({"sessionUpdate":"user_message","messageId":id,"content":[{"type":"text","text":t}]})
            }),
            Some("agentMessage") => item_text(item).map(|t| {
                json!({"sessionUpdate":"agent_message","messageId":id,"content":[{"type":"text","text":t}]})
            }),
            Some("toolCall") => {
                let status = match item["status"].as_str() {
                    Some("completed") => "completed",
                    Some("cancelled") | Some("failed") | Some("rejected") => "failed",
                    _ => "in_progress",
                };
                let mut body = json!({
                    "sessionUpdate":"tool_call_update","toolCallId":id,
                    "name":item["tool"].as_str().or_else(|| item["displayLabel"].as_str()).unwrap_or("tool"),
                    "status":status,
                });
                if let Some(args) = item["args"].as_str().and_then(|a| serde_json::from_str::<Value>(a).ok()) {
                    body["rawInput"] = args;
                }
                if let Some(output) = item["visibleOutput"].as_str().or_else(|| item["result"].as_str()) {
                    body["rawOutput"] = json!(output);
                }
                Some(body)
            }
            _ => None,
        };
        if let Some(body) = body {
            out.push(update(sid, body));
        }
    }
    out
}

/// `session/resume` client request -> native resume params. Replay only when the
/// client asks for it (`replayFrom`); otherwise exclude history entirely.
pub(super) fn resume_params(p: &Value) -> Result<Value, &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let mut params = json!({"sessionId":sid,"commandId":command()});
    if p.get("replayFrom").is_some_and(|v| !v.is_null()) {
        params["history"] = json!("inline");
    } else {
        params["excludeItems"] = json!(true);
    }
    Ok(params)
}

/// `session/fork` client request -> native fork params, optional cut point.
pub(super) fn fork_params(p: &Value) -> Result<Value, &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let mut params = json!({"sessionId":sid,"commandId":command()});
    if let Some(cut) = p["cursorId"].as_str() {
        params["cutPoint"] = json!(cut);
    }
    Ok(params)
}
