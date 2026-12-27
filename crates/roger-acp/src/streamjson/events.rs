//! The donor's messages as ACPv2 session updates, and prompts as the donor takes them.
use super::mcp_bridge;
use serde_json::{Value, json};
use std::collections::HashMap;

const SUMMARY: &str = "Summary:\n";
const SUMMARY_END: &str = "\n\nIf you need specific details";
const CONTINUED: &str = "This session is being continued from a previous conversation";

fn text(text: &str) -> Value {
    json!({"type":"text","text":text})
}

/// The prompt's blocks as the donor takes them.
pub(super) fn content(prompt: &Value) -> Result<Vec<Value>, &'static str> {
    let mut content = Vec::new();
    for block in prompt.as_array().ok_or("Expected a prompt")? {
        let media = |kind: &str, media: &Value, data: &Value| json!({"type":kind,"source":{"type":"base64","media_type":media,"data":data}});
        content.push(match block["type"].as_str() {
            Some("text") => match block["text"].as_str().filter(|t| !t.is_empty()) {
                Some(words) => text(words),
                None => continue,
            },
            Some("image") if block["data"].is_string() && block["mimeType"].is_string() => {
                media("image", &block["mimeType"], &block["data"])
            }
            Some("resource_link") => match (block["name"].as_str(), block["uri"].as_str()) {
                (Some(name), Some(uri)) => text(&format!("[{name}]({uri})")),
                _ => return Err("Invalid resource link"),
            },
            Some("resource") => {
                let resource = &block["resource"];
                match resource["text"].as_str() {
                    Some(words) => text(&format!(
                        "Resource {}:\n{words}",
                        resource["uri"].as_str().unwrap_or_default()
                    )),
                    None if resource["mimeType"] == "application/pdf"
                        && resource["blob"].is_string() =>
                    {
                        media("document", &resource["mimeType"], &resource["blob"])
                    }
                    None => return Err("Unsupported resource type"),
                }
            }
            _ => return Err("Unsupported prompt block"),
        });
    }
    if content.is_empty() {
        return Err("Expected a nonempty prompt");
    }
    Ok(content)
}

/// The slash command a prompt consists of, if any.
pub(super) fn command(content: &[Value]) -> Option<&str> {
    let [only] = content else { return None };
    let line = only["text"].as_str()?.trim().strip_prefix('/')?;
    line.split_whitespace().next()
}

/// Token counts of one model call or of a whole prompt. The donor reports cached input
/// apart from `input_tokens`; ACP counts it as part of the input.
pub(super) fn counts(usage: &Value) -> Option<Value> {
    let count = |key: &str| usage[key].as_u64().unwrap_or(0);
    let (read, write) = (
        count("cache_read_input_tokens"),
        count("cache_creation_input_tokens"),
    );
    let input = count("input_tokens") + read + write;
    let output = count("output_tokens");
    let thought = usage["output_tokens_details"]["thinking_tokens"]
        .as_u64()
        .unwrap_or(0);
    (input + output > 0).then(|| {
        json!({"inputTokens":input,"outputTokens":output,"totalTokens":input + output,
            "cachedReadTokens":read,"cachedWriteTokens":write,"thoughtTokens":thought.min(output)})
    })
}

struct Task {
    call: String,
    /// It outlives the prompt that started it.
    background: bool,
}

/// What has been told about a session's messages, tools and tasks.
#[derive(Default)]
pub(super) struct Live {
    /// The message streaming now, its open block, and what it has used so far.
    message: Option<String>,
    block: Option<(u64, String)>,
    usage: Value,
    model: Value,
    /// Rows that have not ended.
    tools: HashMap<String, Value>,
    tasks: HashMap<String, Task>,
    /// The last answer: its message and the position after it.
    answer: Option<(String, String)>,
    /// A compaction in progress, and whether the donor said it succeeded.
    compaction: Option<(String, bool)>,
    size: Option<u64>,
}

fn kind(tool: &str) -> &'static str {
    match tool {
        "Bash" | "bash" | "PowerShell" => "execute",
        "Edit" | "Write" | "NotebookEdit" | "edit" | "write" => "edit",
        "Read" | "read" => "read",
        "Grep" | "Glob" | "WebSearch" | "ToolSearch" | "ast_search" => "search",
        "WebFetch" => "fetch",
        _ => "other",
    }
}

/// A row's presentation once the call's arguments are known.
fn describe(tool: &str, input: &Value) -> Value {
    let mut row = json!({"rawInput":input});
    let path = ["file_path", "notebook_path", "path"]
        .iter()
        .find_map(|key| input[key].as_str());
    let title = ["description", "command", "pattern", "url", "query"]
        .iter()
        .find_map(|key| input[key].as_str())
        .or(path)
        .and_then(|s| s.lines().next())
        .filter(|s| !s.is_empty());
    if let Some(title) = title {
        row["title"] = json!(format!("{tool}: {title}"));
    }
    if let Some(path) = path.filter(|p| p.starts_with('/')) {
        row["locations"] = json!([{"path":path}]);
    }
    row
}

/// The donor marks both refusals and interrupted calls as errors. Only the
/// latter carry its explicit correction, including in stored tool results.
pub(super) fn tool_status(block: &Value) -> &'static str {
    if block["is_error"] != true {
        return "completed";
    }
    if block["content"].as_str().is_some_and(|s| {
        s.starts_with("The user doesn't want to proceed with this tool use.")
            && s.contains("this call was stopped while running, not refused before it ran.")
    }) {
        return "cancelled";
    }
    "failed"
}

fn output(content: &Value) -> Vec<Value> {
    let block = |inner: Value| json!({"type":"content","content":inner});
    match content {
        Value::String(words) if !words.is_empty() => vec![block(text(words))],
        Value::Array(blocks) => blocks
            .iter()
            .filter_map(|b| match b["type"].as_str()? {
                "text" => Some(block(text(b["text"].as_str()?))),
                "image" => Some(block(
                    json!({"type":"image","data":b["source"]["data"].as_str()?,
                    "mimeType":b["source"]["media_type"]}),
                )),
                _ => None,
            })
            .collect(),
        _ => Vec::new(),
    }
}

fn summary(words: &str) -> &str {
    let from = words.find(SUMMARY).map_or(0, |at| at + SUMMARY.len());
    let rest = &words[from..];
    rest[..rest.find(SUMMARY_END).unwrap_or(rest.len())].trim()
}

impl Live {
    /// Work that outlives the prompt, for every state update.
    pub fn background(&self) -> Value {
        self.tasks
            .values()
            .filter(|t| t.background)
            .map(|t| json!({"type":"tool_call","toolCallId":t.call}))
            .collect()
    }

    /// The rows behind it, for a client that takes the session up again.
    pub fn listed(&self) -> Vec<Value> {
        let kept = self.tasks.values().filter(|t| t.background);
        kept.map(|t| {
            json!({"sessionUpdate":"tool_call_update","toolCallId":t.call,
                "status":"in_progress","capabilities":{"cancel":{}}})
        })
        .collect()
    }

    pub fn tasks(&self) -> impl Iterator<Item = &str> {
        self.tasks.keys().map(String::as_str)
    }

    /// The donor's id for the work behind a tool row.
    pub fn task(&self, call: &str) -> Option<&str> {
        self.tasks
            .iter()
            .find_map(|(id, task)| (task.call == call).then_some(id.as_str()))
    }

    pub fn frame(&mut self, v: &Value, lent: &[String]) -> Vec<Value> {
        let main = v["parent_tool_use_id"].is_null();
        match v["type"].as_str() {
            Some("stream_event") if main => self.stream(&v["event"], lent),
            Some("assistant") => self.assistant(v, main, lent),
            Some("user") => self.results(v),
            Some("system") => self.system(v),
            _ => Vec::new(),
        }
    }

    fn stream(&mut self, event: &Value, lent: &[String]) -> Vec<Value> {
        match event["type"].as_str() {
            Some("message_start") => {
                let message = &event["message"];
                self.message = message["id"].as_str().map(str::to_owned);
                self.usage = message["usage"].clone();
                self.model = message["model"].clone();
                self.block = None;
                Vec::new()
            }
            Some("content_block_start") => {
                let index = event["index"].as_u64().unwrap_or(0);
                let id = self.message.as_deref().unwrap_or_default();
                self.block = Some((index, format!("{id}/{index}")));
                let block = &event["content_block"];
                if block["type"] == "tool_use" {
                    self.call(block, lent, "pending")
                } else {
                    Vec::new()
                }
            }
            Some("content_block_delta") => {
                let Some((_, id)) = &self.block else {
                    return Vec::new();
                };
                let delta = &event["delta"];
                let (update, words) = match delta["type"].as_str() {
                    Some("text_delta") => ("agent_message_chunk", &delta["text"]),
                    Some("thinking_delta") => ("agent_thought_chunk", &delta["thinking"]),
                    _ => return Vec::new(),
                };
                match words.as_str().filter(|w| !w.is_empty()) {
                    Some(words) => {
                        vec![json!({"sessionUpdate":update,"messageId":id,"content":text(words)})]
                    }
                    None => Vec::new(),
                }
            }
            Some("message_delta") => {
                // Later counts replace the first ones; what it leaves out still stands.
                for (key, value) in event["usage"].as_object().into_iter().flatten() {
                    if !value.is_null() {
                        self.usage[key] = value.clone();
                    }
                }
                let Some(usage) = counts(&self.usage) else {
                    return Vec::new();
                };
                let mut occupancy =
                    json!({"sessionUpdate":"usage_update","used":usage["totalTokens"]});
                if let Some(size) = self.size {
                    occupancy["size"] = json!(size);
                }
                vec![
                    json!({"sessionUpdate":"token_usage","usage":usage,"model":self.model}),
                    occupancy,
                ]
            }
            Some("message_stop") => {
                self.message = None;
                self.block = None;
                Vec::new()
            }
            _ => Vec::new(),
        }
    }

    fn call(&mut self, block: &Value, lent: &[String], status: &str) -> Vec<Value> {
        let (Some(id), Some(full)) = (block["id"].as_str(), block["name"].as_str()) else {
            return Vec::new();
        };
        // The client knows its own tools by their own names.
        let name = mcp_bridge::lent(full, lent).unwrap_or(full);
        let mut row = json!({"sessionUpdate":"tool_call_update","toolCallId":id,"name":name,
            "title":name,"kind":kind(name),"status":status});
        if status != "pending"
            && let Value::Object(more) = describe(name, &block["input"])
        {
            row.as_object_mut().expect("object").extend(more);
        }
        self.tools.insert(id.into(), json!(name));
        vec![row]
    }

    /// One finished block of a message. Its text has usually streamed already.
    fn assistant(&mut self, v: &Value, main: bool, lent: &[String]) -> Vec<Value> {
        let message = &v["message"];
        let mut out = Vec::new();
        let streamed =
            message["id"].is_string() && message["id"].as_str() == self.message.as_deref();
        for block in message["content"].as_array().into_iter().flatten() {
            match block["type"].as_str() {
                Some("tool_use") => out.extend(self.call(block, lent, "in_progress")),
                // The end of the work carries the error itself.
                Some("text") if main && v["error"].is_null() => {
                    let uuid = v["uuid"].as_str().unwrap_or_default();
                    let id = match &self.block {
                        Some((_, id)) if streamed => id.clone(),
                        _ => {
                            out.push(json!({"sessionUpdate":"agent_message","messageId":uuid,
                                "content":[block]}));
                            uuid.into()
                        }
                    };
                    self.answer = Some((id, uuid.into()));
                }
                _ => {}
            }
        }
        out
    }

    fn results(&mut self, v: &Value) -> Vec<Value> {
        let content = &v["message"]["content"];
        if v["isSynthetic"] == true
            && let Some(words) = content.as_str().filter(|w| w.starts_with(CONTINUED))
        {
            return self.compacted("completed", Some(summary(words)), None);
        }
        let mut out = Vec::new();
        for block in content.as_array().into_iter().flatten() {
            let Some(call) = block["tool_use_id"].as_str() else {
                continue;
            };
            let mut row = json!({"sessionUpdate":"tool_call_update","toolCallId":call,
                "content":output(&block["content"]),"rawOutput":block["content"]});
            // A command sent to the background answers at once and goes on.
            if self.task(call).is_none_or(|id| !self.tasks[id].background) {
                row["status"] = json!(tool_status(block));
                self.tools.remove(call);
                if self.task(call).is_some() {
                    row["capabilities"] = Value::Null;
                    self.tasks.retain(|_, task| task.call != call);
                }
            }
            out.push(row);
        }
        out
    }

    fn system(&mut self, v: &Value) -> Vec<Value> {
        let task = v["task_id"].as_str().unwrap_or_default();
        match v["subtype"].as_str() {
            Some("status") if v["status"] == "compacting" => self.compact(),
            Some("status") if v["compact_result"] == "failed" => {
                self.compacted("failed", None, v["compact_error"].as_str())
            }
            Some("compact_boundary") => {
                let mut out = self.compact();
                if let Some((_, done)) = &mut self.compaction {
                    *done = true;
                }
                if let Some(used) = v["compact_metadata"]["post_tokens"].as_u64() {
                    out.push(json!({"sessionUpdate":"usage_update","used":used}));
                }
                out
            }
            Some("task_started") => {
                let Some(call) = v["tool_use_id"].as_str() else {
                    return Vec::new();
                };
                self.tasks.insert(
                    task.into(),
                    Task {
                        call: call.into(),
                        background: v["is_backgrounded"] == true,
                    },
                );
                vec![json!({"sessionUpdate":"tool_call_update","toolCallId":call,
                    "capabilities":{"cancel":{}}})]
            }
            Some("task_updated") => {
                if let Some(held) = self.tasks.get_mut(task)
                    && v["patch"]["is_backgrounded"] == true
                {
                    held.background = true;
                }
                Vec::new()
            }
            Some("task_notification") => {
                let Some(held) = self.tasks.remove(task) else {
                    return Vec::new();
                };
                let mut row = json!({"sessionUpdate":"tool_call_update","toolCallId":held.call,
                    "capabilities":null});
                if held.background {
                    row["status"] = json!(match v["status"].as_str() {
                        Some("stopped") => "cancelled",
                        Some("failed") => "failed",
                        _ => "completed",
                    });
                    self.tools.remove(&held.call);
                }
                vec![row]
            }
            Some("session_title_changed") => {
                vec![json!({"sessionUpdate":"session_info_update","title":v["title"]})]
            }
            Some("api_retry") => {
                let why = v["error"].as_str().unwrap_or("unknown");
                vec![json!({"sessionUpdate":"notice","severity":"warning",
                    "title":"The model request failed and will be retried",
                    "description":format!("{why}, attempt {} of {}", v["attempt"], v["max_retries"])})]
            }
            _ => Vec::new(),
        }
    }

    fn compact(&mut self) -> Vec<Value> {
        if self.compaction.is_some() {
            return Vec::new();
        }
        let id = uuid::Uuid::now_v7().to_string();
        let row =
            json!({"sessionUpdate":"compaction_update","compactionId":id,"status":"in_progress"});
        self.compaction = Some((id, false));
        vec![row]
    }

    fn compacted(&mut self, status: &str, words: Option<&str>, why: Option<&str>) -> Vec<Value> {
        let Some((id, _)) = self.compaction.take() else {
            return Vec::new();
        };
        let mut row =
            json!({"sessionUpdate":"compaction_update","compactionId":id,"status":status});
        if let Some(words) = words.filter(|w| !w.is_empty()) {
            row["summary"] = json!([text(words)]);
        }
        if let Some(why) = why {
            row["error"] = json!(why);
        }
        vec![row]
    }

    /// The foreground work is over: close what it left open, then say where the session
    /// can be cut. `died` also ends the background work, which went with the donor.
    pub fn settle(&mut self, reason: &str, rewind: bool, died: bool) -> Vec<Value> {
        let status = match &self.compaction {
            Some((_, true)) => "completed",
            _ if reason == "cancelled" => "cancelled",
            _ => "failed",
        };
        let mut out = self.compacted(status, None, None);
        if died {
            self.tasks.clear();
        }
        let kept: Vec<&String> = self.tasks.values().map(|t| &t.call).collect();
        let open: Vec<String> = self
            .tools
            .keys()
            .filter(|c| !kept.contains(c))
            .cloned()
            .collect();
        let status = if reason == "cancelled" {
            "cancelled"
        } else {
            "failed"
        };
        for call in open {
            self.tools.remove(&call);
            out.push(
                json!({"sessionUpdate":"tool_call_update","toolCallId":call,"status":status,
                "capabilities":null}),
            );
        }
        self.message = None;
        self.block = None;
        if let Some((message, cursor)) = self.answer.take()
            && !died
        {
            out.push(cursor_after(&message, &cursor, rewind));
        }
        out
    }

    /// Context occupancy and running cost from a `result`.
    pub fn totals(&mut self, v: &Value) -> Value {
        let size = self
            .model
            .as_str()
            .and_then(|m| v["modelUsage"][m]["contextWindow"].as_u64());
        self.size = size.or(self.size);
        let mut update = json!({"sessionUpdate":"usage_update"});
        if let Some(size) = self.size {
            update["size"] = json!(size);
        }
        if let Some(cost) = v["total_cost_usd"].as_f64() {
            update["cost"] = json!({"amount":cost,"currency":"USD"});
        }
        update
    }
}

fn cursor_after(message: &str, cursor: &str, rewind: bool) -> Value {
    let mut capabilities = json!({"fork":{}});
    if rewind {
        capabilities["rewind"] = json!({});
    }
    json!({"sessionUpdate":"cursor_update","cursorId":cursor,"capabilities":capabilities,
        "anchor":{"type":"agent_message","messageId":message,"position":"after"}})
}

/// The position before a prompt. A fork there would keep the prompt, so only a rewind is
/// offered, and not before the first one: the donor cannot reopen an empty conversation.
pub(super) fn cursor_before(prompt: &str) -> Value {
    json!({"sessionUpdate":"cursor_update","cursorId":prompt,"capabilities":{"rewind":{}},
        "anchor":{"type":"user_message","messageId":prompt,"position":"before"}})
}

/// The stored conversation as a client replays it, with the positions it can use.
pub(super) fn history(rows: Vec<Value>, rewind: bool) -> Vec<Value> {
    let mut out: Vec<Value> = Vec::new();
    let mut open: Vec<String> = Vec::new();
    let mut first = true;
    // Only the last words before the next prompt end the work, so only they are a position.
    let mut answer: Option<(String, String)> = None;
    for row in rows {
        let mut update = row["update"].clone();
        if matches!(
            update["sessionUpdate"].as_str(),
            Some("user_message" | "compaction_update" | "replay_complete")
        ) && let Some((msg, cur)) = answer.take()
        {
            out.push(cursor_after(&msg, &cur, rewind));
        }
        match update["sessionUpdate"].as_str() {
            Some("compaction_update") => {
                first = false;
            }
            Some("user_message") => {
                let id = update["messageId"].as_str().unwrap_or_default().to_owned();
                out.push(update);
                if rewind && !std::mem::take(&mut first) {
                    out.push(cursor_before(&id));
                }
                continue;
            }
            Some("agent_message") => {
                let msg = update["messageId"].as_str().unwrap_or_default().to_owned();
                let cur = update["_meta"]["roger/entryUuid"]
                    .as_str()
                    .unwrap_or(&msg)
                    .to_owned();
                answer = Some((msg, cur));
                if let Some(obj) = update.as_object_mut()
                    && let Some(meta) = obj.get_mut("_meta").and_then(Value::as_object_mut)
                {
                    meta.remove("roger/entryUuid");
                    if meta.is_empty() {
                        obj.remove("_meta");
                    }
                }
            }
            Some("tool_call_update") => {
                if let Some(call) = update["toolCallId"].as_str() {
                    open.retain(|c| c != call);
                    if update["status"] == "in_progress" {
                        open.push(call.into());
                    }
                }
            }
            Some("replay_complete") => out.extend(open.drain(..).map(|call| {
                // Nothing of a stored conversation is still running.
                json!({"sessionUpdate":"tool_call_update","toolCallId":call,"status":"cancelled"})
            })),
            _ => {}
        }
        out.push(update);
    }
    out
}

/// Why the donor's work ended, as an ACP stop.
pub(super) fn stop(v: &Value, cancelled: bool) -> Value {
    let aborted = v["terminal_reason"]
        .as_str()
        .is_some_and(|r| r.starts_with("aborted"));
    if cancelled || aborted {
        return json!({"stopReason":"cancelled"});
    }
    if v["subtype"] == "error_max_turns" {
        // vocab-allow: ACP stop reason
        return json!({"stopReason":"max_turn_requests"});
    }
    if v["is_error"] == true {
        let said = v["result"].as_str().filter(|s| !s.is_empty());
        let message = said
            .or_else(|| v["errors"][0].as_str())
            .unwrap_or("The agent failed");
        let code = match v["api_error_status"].as_i64() {
            Some(401 | 403) => -32000,
            _ => -32603,
        };
        return json!({"stopReason":"error","error":{"code":code,"message":message}});
    }
    json!({"stopReason":match v["stop_reason"].as_str() {
        Some("max_tokens") => "max_tokens",
        Some("refusal") => "refusal",
        _ => "end_turn",
    }})
}

/// The donor's multiple-choice question as an ACP form, one field for each.
pub(super) fn form(input: &Value) -> (String, Value) {
    let mut properties = serde_json::Map::new();
    let mut said = Vec::new();
    for asked in input["questions"].as_array().into_iter().flatten() {
        let Some(question) = asked["question"].as_str() else {
            continue;
        };
        let options: Vec<Value> = asked["options"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|o| json!({"const":o["label"],"title":match o["description"].as_str() {
                Some(more) if !more.is_empty() => format!("{}: {more}", o["label"].as_str().unwrap_or_default()),
                _ => o["label"].as_str().unwrap_or_default().to_owned(),
            }}))
            .collect();
        let mut field = json!({"title":asked["header"],"description":question});
        if asked["multiSelect"] == true {
            field["type"] = json!("array");
            field["items"] = json!({"anyOf":options});
        } else {
            field["type"] = json!("string");
            field["oneOf"] = json!(options);
        }
        said.push(question.to_owned());
        properties.insert(format!("q{}", properties.len()), field);
    }
    let required: Vec<&String> = properties.keys().collect();
    let schema = json!({"type":"object","properties":properties,"required":required});
    (said.join("\n"), schema)
}

/// The accepted form as the answers the donor's question tool takes.
pub(super) fn form_answers(input: &Value, content: &Value) -> Value {
    let mut answers = serde_json::Map::new();
    let questions = input["questions"].as_array().into_iter().flatten();
    for (at, asked) in questions.filter(|q| q["question"].is_string()).enumerate() {
        let given = &content[format!("q{at}")];
        let given = match given {
            Value::String(one) => one.clone(),
            Value::Array(many) => many
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join(", "),
            _ => continue,
        };
        answers.insert(
            asked["question"].as_str().unwrap_or_default().into(),
            json!(given),
        );
    }
    let mut updated = input.clone();
    updated["answers"] = Value::Object(answers);
    updated
}

/// A question as words, for a client without forms.
pub(super) fn question_text(input: &Value) -> String {
    let mut lines = Vec::new();
    for asked in input["questions"].as_array().into_iter().flatten() {
        lines.push(asked["question"].as_str().unwrap_or_default().to_owned());
        for option in asked["options"].as_array().into_iter().flatten() {
            lines.push(format!(
                "- {}",
                option["label"].as_str().unwrap_or_default()
            ));
        }
    }
    lines.join("\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_stored_conversation_replays_as_the_client_saw_it() {
        let row = |update: Value| json!({"sessionId":"s","update":update});
        let user = |id: &str, said: &str| {
            row(json!({"sessionUpdate":"user_message","messageId":id,"content":[text(said)]}))
        };
        let rows = vec![
            user("u1", "hi"),
            row(
                json!({"sessionUpdate":"tool_call_update","toolCallId":"c1","status":"in_progress"}),
            ),
            row(json!({
                "sessionUpdate":"agent_message",
                "messageId":"msg_1/0",
                "content":[text("yo")],
                "_meta":{"roger/entryUuid":"entry-a1"},
            })),
            row(json!({
                "sessionUpdate":"compaction_update",
                "compactionId":"k",
                "status":"completed",
                "summary":[text("KEPT")],
            })),
            user("u2", "/compact x"),
            row(crate::acp::replay_complete()),
        ];
        let out = history(rows, true);
        let kinds: Vec<_> = out
            .iter()
            .map(|u| u["sessionUpdate"].as_str().unwrap())
            .collect();
        assert_eq!(
            kinds,
            [
                "user_message",
                "tool_call_update",
                "agent_message",
                "cursor_update",
                "compaction_update",
                "user_message",
                "cursor_update",
                "tool_call_update",
                "replay_complete"
            ]
        );
        assert_eq!(out[2]["messageId"], "msg_1/0");
        assert!(out[2].get("_meta").is_none());
        assert_eq!(out[3]["cursorId"], "entry-a1");
        assert_eq!(out[3]["anchor"]["messageId"], "msg_1/0");
        assert_eq!(out[4]["summary"][0]["text"], "KEPT");
        assert_eq!(out[5]["content"][0]["text"], "/compact x");
        assert_eq!(out[6]["cursorId"], "u2");
        assert_eq!(out[7]["status"], "cancelled");
    }
}
