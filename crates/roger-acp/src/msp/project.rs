//! Project native MSP plans, subagents, and questions into ACP client updates.
use serde_json::{Value, json};

/// `session/todoListChanged` -> ACP `plan_update` (a whole-plan items object).
pub(super) fn plan(p: &Value) -> Option<Value> {
    let items = p["items"].as_array()?;
    let plan_id = p["sessionId"].as_str()?;
    let entries: Vec<_> = items
        .iter()
        .filter_map(|t| {
            let text = t["text"].as_str()?;
            let status = match t["status"].as_str()? {
                "pending" => "pending",
                "inProgress" => "in_progress",
                "completed" => "completed",
                "cancelled" => "cancelled",
                _ => return None,
            };
            Some(json!({"content":text,"status":status,"priority":"medium"}))
        })
        .collect();
    Some(json!({
        "sessionUpdate":"plan_update",
        "plan":{"type":"items","planId":plan_id,"entries":entries},
    }))
}

/// A native `subagent` item -> ACP `subagent_update` on its child session.
pub(super) fn subagent(item: &Value) -> Option<Value> {
    let child = item["childSessionId"].as_str()?;
    let state = match item["status"].as_str() {
        Some("completed") => json!({"state":"idle","stopReason":"end_turn"}), // vocab-allow: ACP state_update wire value
        Some("cancelled") | Some("failed") => json!({"state":"idle","stopReason":"cancelled"}), // vocab-allow: ACP state_update wire value
        _ => json!({"state":"running"}),
    };
    let mut body = json!({"sessionUpdate":"subagent_update","sessionId":child,"state":state});
    if let Some(name) = item["name"]
        .as_str()
        .or_else(|| item["displayLabel"].as_str())
    {
        body["title"] = json!(name);
    }
    if let Some(objective) = item["objective"].as_str() {
        body["description"] = json!(objective);
    }
    Some(body)
}

/// Render a native user-input prompt as ordinary conversational text. Roger's
/// local policy presents questions as text and declines the form immediately.
pub(super) fn question_text(p: &Value) -> String {
    let mut text = String::from("The agent asks:\n");
    for q in p["questions"].as_array().into_iter().flatten() {
        if let Some(question) = q["question"].as_str() {
            text.push_str(question);
            text.push('\n');
        }
        for opt in q["options"].as_array().into_iter().flatten() {
            if let Some(label) = opt["label"].as_str() {
                text.push_str("  - ");
                text.push_str(label);
                text.push('\n');
            }
        }
    }
    text
}
