//! Translate ACP session lifecycle requests and replay native MSP history.
use super::{Out, command, update};
use serde_json::{Value, json};

fn item_text(item: &Value) -> Option<&str> {
    item["text"]
        .as_str()
        .or_else(|| item["message"].as_str())
        .filter(|t| !t.is_empty())
}

/// MSP can downgrade an inline request to a folded snapshot to fit its budget.
pub(super) fn history(sid: &str, history: &Value) -> Vec<Out> {
    let rows = match history["mode"].as_str() {
        Some("snapshot" | "anchoredSnapshot") => &history["snapshot"]["state"]["items"],
        _ => &history["items"],
    };
    let Some(items) = rows.as_array() else {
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
                let mut body = super::updates::tool_update(id, item);
                // Replayed history alone doesn't establish live cancel eligibility.
                body["capabilities"]["cancel"] = Value::Null;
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

/// Silent resume still needs the snapshot's standing effort, not its messages.
pub(super) fn resume_params(p: &Value, mcp: bool) -> Result<(Value, bool), &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let mut params = json!({"sessionId":sid,"commandId":command()});
    let servers = super::setup::mcp_servers(p, mcp)?;
    if !servers.is_empty() {
        params["config"]["mcpServers"] = Value::Object(servers);
    }
    let replay = p.get("replayFrom").is_some_and(|v| !v.is_null());
    params["history"] = json!(if replay { "inline" } else { "snapshot" });
    Ok((params, replay))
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
