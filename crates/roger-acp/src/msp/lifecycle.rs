//! Translate ACP session lifecycle requests and replay native MSP history.
use super::{Out, command, update};
use serde_json::{Value, json};

fn item_text(item: &Value) -> Option<&str> {
    item["text"]
        .as_str()
        .or_else(|| item["message"].as_str())
        .filter(|t| !t.is_empty())
}

/// An empty item array is valid history; missing or unsupported envelopes are not.
pub(super) fn has_history(history: &Value) -> bool {
    match history["mode"].as_str() {
        Some("inline") => history["items"].is_array(),
        Some("snapshot" | "anchoredSnapshot") => history["snapshot"]["state"]["items"].is_array(),
        _ => false,
    }
}

/// MSP can downgrade an inline request to a folded snapshot to fit its budget.
pub(super) fn items(history: &Value) -> &[Value] {
    let rows = match history["mode"].as_str() {
        Some("snapshot" | "anchoredSnapshot") => &history["snapshot"]["state"]["items"],
        _ => &history["items"],
    };
    rows.as_array().map_or(&[], Vec::as_slice)
}

pub(super) fn history(sid: &str, history: &Value) -> Vec<Out> {
    let mut out = vec![];
    for item in items(history) {
        let Some(id) = item["itemId"].as_str() else {
            continue;
        };
        let body = match item["kind"].as_str() {
            Some("userMessage") => item_text(item).map(|t| {
                // ACP receipts identify submissions, not their materialized items.
                let receipt = item["commandId"].as_str().filter(|s| !s.is_empty()).unwrap_or(id);
                json!({"sessionUpdate":"user_message","messageId":receipt,"content":[{"type":"text","text":t}]})
            }),
            Some("agentMessage") => item_text(item).map(|t| {
                json!({"sessionUpdate":"agent_message","messageId":id,"content":[{"type":"text","text":t}]})
            }),
            Some("reasoning" | "compaction") => super::updates::retained(id, item),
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
    // A folded view retains the current todo list separately from its items.
    // Inline history contains no todo fact; do not fabricate one.
    let todo = &history["snapshot"]["state"]["todoList"];
    if todo["items"].is_array()
        && let Some(plan) = super::project::plan(&json!({"sessionId":sid,"items":todo["items"]}))
    {
        out.push(update(sid, plan));
    }
    out
}

/// Silent resume still needs the snapshot's standing effort, not its messages.
pub(super) fn resume_params(
    p: &Value,
    mcp: bool,
) -> Result<(Value, bool, super::setup::SetupExtras), &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let extras = super::setup::extract_extras(p, mcp, false)?;
    let mut params = json!({"sessionId":sid,"commandId":command()});
    if let Some(cwd) = extras.workspace_roots.first() {
        params["workspaceRoot"] = cwd.clone();
    }
    if extras.workspace_roots.len() > 1 {
        params["workspaceRoots"] = Value::Array(extras.workspace_roots.clone());
    }
    super::setup::apply_config(&mut params, &extras);
    let replay = match p.get("replayFrom") {
        None | Some(Value::Null) => false,
        Some(cursor) if cursor.is_object() && cursor["type"] == "start" => true,
        Some(_) => return Err("Unsupported replay cursor"),
    };
    // Anchored snapshots carry both folded items and the retained todo list.
    // MSP may still downgrade the preference under its response budget.
    params["history"] = json!(if replay { "anchored" } else { "snapshot" });
    Ok((params, replay, extras))
}

/// `session/fork` client request -> native fork params, optional cut point.
pub(super) fn fork_params(
    p: &Value,
    session: Option<&super::Session>,
    mcp: bool,
) -> Result<(Value, super::setup::SetupExtras), &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let extras = super::setup::extract_extras(p, mcp, false)?;
    let mut params = json!({"sessionId":sid,"commandId":command()});
    if !p["cursorId"].is_null() {
        let cut = p["cursorId"]
            .as_str()
            .filter(|cut| session.is_some_and(|s| s.fork_points.contains(*cut)))
            .ok_or("Unknown fork cursor")?;
        // vocab-allow: MSP cutPoint field name
        params["cutPoint"] = json!({"lastTurnId":cut});
    }
    super::setup::apply_config(&mut params, &extras);
    params["history"] = json!("snapshot");
    Ok((params, extras))
}
