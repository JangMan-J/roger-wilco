//! What the donor reports, as ACP session updates.
use serde_json::{Value, json};
use std::collections::HashSet;

/// A provider's JSON error body passed on as the message: the sentence in it.
pub(super) fn plain(message: &Value) -> String {
    let sent = message.as_str().unwrap_or("The donor failed");
    serde_json::from_str::<Value>(sent)
        .ok()
        .and_then(|body| body["error"]["message"].as_str().map(str::to_owned))
        .unwrap_or_else(|| sent.to_owned())
}

pub(super) fn counts(last: &Value) -> Value {
    if !last["totalTokens"].is_u64() {
        return Value::Null;
    }
    // The native input count includes cache reads; Roger reports those separately.
    json!({"inputTokens":last["inputTokens"].as_u64().unwrap_or(0).saturating_sub(
            last["cachedInputTokens"].as_u64().unwrap_or(0)),
        "cachedReadTokens":last["cachedInputTokens"],
        "outputTokens":last["outputTokens"],
        "totalTokens":last["totalTokens"]})
}

/// The final state, from how the donor says the work ended.
pub(super) fn ended(sid: &str, activity: &Value, usage: Value) -> Value {
    let mut state = json!({"sessionUpdate":"state_update","state":"idle"}); // vocab-allow: ACP state value
    match activity["status"].as_str() {
        Some("completed") => state["stopReason"] = json!("end_turn"),
        Some("interrupted") => state["stopReason"] = json!("cancelled"),
        _ => {
            let error = &activity["error"];
            // The protocol's own code for a refused sign-in; otherwise the receiver failed.
            let code = if error["codexErrorInfo"] == "unauthorized" {
                -32000
            } else {
                -32603
            };
            state["stopReason"] = json!("error");
            state["error"] = json!({"code":code,"message":plain(&error["message"]),
                "data":{"sessionId":sid,"reason":error["codexErrorInfo"]}});
        }
    }
    if usage.is_object() {
        state["usage"] = usage;
    }
    state
}

/// A cursor before the user message that began the work, keyed by the donor's
/// activity ID. A replay restores the client's message ID when one was saved.
pub(super) fn cursor(activity: &str, message: &str, rewind: bool) -> Value {
    let mut capabilities = json!({"fork":{}});
    if rewind {
        capabilities["rewind"] = json!({});
    }
    json!({"sessionUpdate":"cursor_update","cursorId":activity,"capabilities":capabilities,
        "anchor":{"type":"user_message","messageId":message,"position":"before"}})
}

/// Replay retained messages and observations, without executing a tool again. The
/// message that began the work is followed by its cursor.
pub(super) fn history(thread: &Value, rewind: bool, skills: bool) -> Vec<Value> {
    let streamed = HashSet::new();
    let mut updates = Vec::new();
    // vocab-allow: donor field
    for activity in thread["turns"].as_array().into_iter().flatten() {
        let entries = activity["items"].as_array().into_iter().flatten();
        for (position, entry) in entries.enumerate() {
            if entry["type"] != "userMessage" {
                updates.extend(item(entry, entry["status"] != "inProgress", &streamed));
                continue;
            }
            let message = entry["clientId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| entry["id"].as_str());
            let Some(message) = message else {
                continue;
            };
            let content: Vec<_> = entry["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|block| match block["type"].as_str()? {
                    "text" => Some(json!({"type":"text","text":block["text"].as_str()?})),
                    "skill" => {
                        let name = block["name"].as_str()?;
                        Some(if skills {
                            json!({"type":"skill","name":name})
                        } else {
                            json!({"type":"text","text":format!("/{name}")})
                        })
                    }
                    _ => None,
                })
                .collect();
            updates.push(json!({"sessionUpdate":"user_message","messageId":message,
                "content":content}));
            if let (0, Some(cut)) = (position, activity["id"].as_str()) {
                updates.push(cursor(cut, message, rewind));
            }
        }
    }
    updates
}

pub(super) fn questions(questions: &Value) -> String {
    questions
        .as_array()
        .into_iter()
        .flatten()
        .map(|q| {
            let mut text = q["question"].as_str().unwrap_or_default().to_owned();
            for option in q["options"].as_array().into_iter().flatten() {
                text.push_str("\n- ");
                text.push_str(option["label"].as_str().unwrap_or_default());
            }
            text
        })
        .collect::<Vec<_>>()
        .join("\n\n")
}

/// Updates for one item that started or completed.
pub(super) fn item(item: &Value, done: bool, streamed: &HashSet<String>) -> Vec<Value> {
    let (Some(kind), Some(id)) = (item["type"].as_str(), item["id"].as_str()) else {
        return Vec::new();
    };
    match kind {
        "userMessage" | "hookPrompt" | "functionCallOutput" | "plan" | "enteredReviewMode"
        | "exitedReviewMode" => Vec::new(),
        // Text that streamed is already there.
        "agentMessage" if done && !streamed.contains(id) => vec![json!({
            "sessionUpdate":"agent_message","messageId":id,
            "content":[{"type":"text","text":item["text"]}]})],
        "agentMessage" => Vec::new(),
        "reasoning" => {
            // The item can begin and end without a public summary. Omit content
            // rather than clearing earlier chunks or inventing text.
            let phase = if done { "completed" } else { "started" };
            let mut thought = json!({"sessionUpdate":"agent_thought","messageId":id,
                "_meta":{"roger/thought":phase}});
            if done && !streamed.contains(id) {
                let content: Vec<_> = item["summary"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .map(|text| json!({"type":"text","text":text}))
                    .collect();
                if !content.is_empty() {
                    thought["content"] = Value::Array(content);
                }
            }
            vec![thought]
        }
        "contextCompaction" => vec![
            json!({"sessionUpdate":"compaction_update","compactionId":id,
            "status": if done { "completed" } else { "in_progress" }}),
        ],
        _ => {
            let tool = item["tool"].as_str().map(|name| match kind {
                "dynamicToolCall" => super::lent::host_name(name),
                _ => name,
            });
            let title = match (item["namespace"].as_str().or(item["server"].as_str()), tool) {
                (Some(space), Some(tool)) => format!("{space}: {tool}"),
                (_, Some(tool)) => tool.to_owned(),
                _ => kind.to_owned(),
            };
            let status = match item["status"].as_str() {
                _ if !done => "in_progress",
                Some("failed" | "declined") => "failed",
                _ if item["success"] == false => "failed",
                _ => "completed",
            };
            let mut update = json!({"sessionUpdate":"tool_call_update","toolCallId":id,
                "title":title,"kind":"other","status":status});
            if let Some(tool) = tool {
                // A host tool can itself start with mcp__. Only its qualified
                // name identifies the lending server on the observation.
                update["name"] = match (kind, item["namespace"].as_str()) {
                    ("dynamicToolCall", Some(space)) => json!(format!("{space}/{tool}")),
                    _ => json!(tool),
                };
            }
            if done {
                update["rawOutput"] = item.clone();
            }
            if !done || item.get("arguments").is_some() {
                update["rawInput"] = item.get("arguments").unwrap_or(item).clone();
            }
            vec![update]
        }
    }
}
