//! What the donor reports, as ACP session updates.
use serde_json::{Value, json};
use std::{collections::HashSet, io};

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
    json!({"inputTokens":last["inputTokens"].as_u64().unwrap_or(0).saturating_sub(
            last["cachedInputTokens"].as_u64().unwrap_or(0)),
        "cachedReadTokens":last["cachedInputTokens"],
        "outputTokens":last["outputTokens"],
        "totalTokens":last["totalTokens"]})
}

/// The state after a turn, from how the donor says it ended.
pub(super) fn ended(sid: &str, turn: &Value, usage: Value) -> Value {
    let mut state = json!({"sessionUpdate":"state_update","state":"idle"});
    match turn["status"].as_str() {
        Some("completed") => state["stopReason"] = json!("end_turn"),
        Some("interrupted") => state["stopReason"] = json!("cancelled"),
        _ => {
            let error = &turn["error"];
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

/// Whether the thread was started with tools of the client's. Only `thread/start`
/// takes them, so a thread begun without has none for good.
pub(super) fn has_lent_tools(thread: &Value) -> bool {
    let Some(path) = thread["path"].as_str() else {
        return false;
    };
    let mut first = String::new();
    std::fs::File::open(path)
        .and_then(|file| io::BufRead::read_line(&mut io::BufReader::new(file), &mut first))
        .is_ok()
        && serde_json::from_str::<Value>(&first).is_ok_and(|meta| {
            meta["payload"]["dynamic_tools"]
                .as_array()
                .is_some_and(|tools| !tools.is_empty())
        })
}

/// The messages of a resumed thread, for a client that asked for its history.
pub(super) fn history(thread: &Value) -> Vec<Value> {
    thread["turns"]
        .as_array()
        .into_iter()
        .flatten()
        .flat_map(|turn| turn["items"].as_array().into_iter().flatten())
        .filter_map(|item| {
            let (kind, content) = match item["type"].as_str()? {
                "userMessage" => (
                    "user_message",
                    item["content"]
                        .as_array()?
                        .iter()
                        .filter(|block| block["type"] == "text")
                        .map(|block| json!({"type":"text","text":block["text"]}))
                        .collect(),
                ),
                "agentMessage" => (
                    "agent_message",
                    vec![json!({"type":"text","text":item["text"]})],
                ),
                _ => return None,
            };
            Some(json!({"sessionUpdate":kind,"messageId":item["id"],"content":content}))
        })
        .collect()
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
        "userMessage" | "hookPrompt" | "plan" | "enteredReviewMode" | "exitedReviewMode" => {
            Vec::new()
        }
        // Text that streamed is already there.
        "agentMessage" if done && !streamed.contains(id) => vec![json!({
            "sessionUpdate":"agent_message","messageId":id,
            "content":[{"type":"text","text":item["text"]}]})],
        "agentMessage" | "reasoning" => Vec::new(),
        "contextCompaction" => vec![
            json!({"sessionUpdate":"compaction_update","compactionId":id,
            "status": if done { "completed" } else { "in_progress" }}),
        ],
        _ => {
            let title = match (
                item["namespace"].as_str().or(item["server"].as_str()),
                item["tool"].as_str(),
            ) {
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
            if let Some(tool) = item["tool"].as_str() {
                update["name"] = json!(tool);
            }
            if done {
                update["rawOutput"] = item.clone();
            } else {
                update["rawInput"] = item.get("arguments").unwrap_or(item).clone();
            }
            vec![update]
        }
    }
}
