//! Native item notifications translated into ACPv2 `session/update` objects.
//! Item traffic only: `item/started`, `item/updated`, `item/completed` and
//! `item/delta`. The bridge feeds its cancel book only for revisions this
//! translator accepts, so every fresh `toolCall` revision must emit.

use std::collections::HashMap;

use serde_json::{Map, Value, json};

/// The translated item kind, kept so a later delta with no
/// `item/started` can still be classified.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Message,
    Thought,
    Tool,
    Subagent,
    Compaction,
}

impl Kind {
    fn of(item: &Value) -> Option<Self> {
        match item["kind"].as_str()? {
            "toolCall" => Some(Self::Tool),
            "subagent" => Some(Self::Subagent),
            "agentMessage" => Some(Self::Message),
            "reasoning" => Some(Self::Thought),
            "compaction" => Some(Self::Compaction),
            _ => None,
        }
    }
}

/// Per-item translation state.
#[derive(Default)]
struct Item {
    /// Set by the first classified revision and by text deltas.
    kind: Option<Kind>,
    /// Exactly the text already streamed, so completion cannot repeat it.
    streamed: String,
    /// The summary line the last delta belonged to, for line breaks.
    line: Option<usize>,
    /// Highest revision accepted for this item.
    revision: Option<u64>,
    /// Whether a terminal revision was accepted.
    done: bool,
}

/// Ordered translator: the state stops a terminal revision from repeating
/// streamed text, and makes a repeat or rewind revision a drop.
#[derive(Default)]
pub(super) struct Updates {
    items: HashMap<String, Item>,
    /// Live child session -> durable owner-command target. Reset with the request.
    pub(super) children: HashMap<String, String>,
    /// Only anchor a completed request to an answer the client actually received.
    pub(super) last_answer: Option<String>,
}

impl Updates {
    pub(super) fn is_compaction_item(&self, id: &str) -> bool {
        self.items
            .get(id)
            .is_some_and(|item| item.kind == Some(Kind::Compaction) && !item.done)
    }

    pub(super) fn has_active_compaction(&self) -> bool {
        self.items
            .values()
            .any(|item| item.kind == Some(Kind::Compaction) && !item.done)
    }

    /// Retain in-flight compactions across a request completion while dropping
    /// request-scoped items and children.
    pub(super) fn finish_request(&mut self) {
        self.items
            .retain(|_, item| item.kind == Some(Kind::Compaction) && !item.done);
        self.children.clear();
        self.last_answer = None;
    }

    /// One native notification in, zero or more complete JSON-RPC
    /// `session/update` notification objects out.
    pub(super) fn updates(&mut self, method: &str, p: &Value) -> Vec<Value> {
        let Some(session) = p["sessionId"].as_str() else {
            return vec![];
        };
        match method {
            "item/delta" => self.delta(session, p),
            "item/started" | "item/updated" | "item/completed" => self.item(session, method, p),
            // vocab-allow: MSP method name
            "session/contextUsage" => super::account::context(p)
                .map(|body| vec![send(session, body)])
                .unwrap_or_default(),
            _ => vec![],
        }
    }

    /// On active resume, a notification can describe the very revision
    /// already rendered from history. Seed the live revision check first.
    pub(super) fn restore(&mut self, item: &Value) {
        let (Some(id), Some(revision)) = (item["itemId"].as_str(), item["revision"].as_u64())
        else {
            return;
        };
        let Some(kind) = Kind::of(item) else { return };
        let entry = self.items.entry(id.to_owned()).or_default();
        if entry.done || entry.revision.is_some_and(|r| r >= revision) {
            return;
        }
        entry.kind = Some(kind);
        entry.revision = Some(revision);
        entry.done = item["status"]
            .as_str()
            .is_some_and(|status| status != "inProgress");
    }

    fn item(&mut self, session: &str, method: &str, p: &Value) -> Vec<Value> {
        let item = &p["item"];
        let Some(id) = item["itemId"].as_str() else {
            return vec![];
        };
        let Some(kind) = Kind::of(item) else {
            return vec![];
        };
        // Revision order: a terminal item, a repeated revision or a rewind is
        // dropped, so the bridge never shows an item going backwards.
        let entry = self.items.entry(id.to_owned()).or_default();
        let revision = item["revision"].as_u64();
        if entry.done || revision.is_some_and(|r| entry.revision.is_some_and(|seen| r <= seen)) {
            return vec![];
        }
        if revision.is_some() {
            entry.revision = revision;
        }
        entry.kind = Some(kind);
        if kind == Kind::Subagent {
            entry.done = method == "item/completed";
            let Some(child) =
                super::session_info::nonblank(&item["childSessionId"]).filter(|c| *c != session)
            else {
                return vec![];
            };
            let mut body = super::setup::subagent(item, child);
            if !entry.done
                && item["depth"] == 1
                && item["status"] == "inProgress"
                && item["controlStatus"] == "running"
                && let Some(target) = super::session_info::nonblank(&item["subagentId"])
            {
                self.children.insert(child.to_owned(), target.to_owned());
                body["capabilities"] = json!({"cancel":{}});
            } else {
                self.children.remove(child);
                body["capabilities"] = Value::Null;
            }
            return vec![send(session, body)];
        }
        if kind != Kind::Compaction {
            self.last_answer = None;
        }
        match kind {
            Kind::Tool => {
                // Every accepted revision is emitted; the cancel book reads
                // the status and eligibility off these updates.
                if item["status"]
                    .as_str()
                    .is_some_and(|status| status != "inProgress")
                {
                    entry.done = true;
                }
                vec![send(session, tool_update(id, item))]
            }
            Kind::Compaction => {
                if method == "item/completed" {
                    entry.done = true;
                    let status = match item["outcome"].as_str().or_else(|| item["status"].as_str())
                    {
                        Some("failed") | Some("rejected") => "failed",
                        Some("cancelled") => "cancelled",
                        _ => "completed",
                    };
                    let summary = whole_text(item);
                    vec![send(session, compaction_update(id, status, &summary))]
                } else if method == "item/started" {
                    vec![send(session, compaction_update(id, "in_progress", ""))]
                } else {
                    vec![]
                }
            }
            Kind::Thought if method == "item/started" || method == "item/completed" => {
                entry.done = method == "item/completed";
                let phase = if entry.done { "completed" } else { "started" };
                let mut thought = json!({"sessionUpdate":"agent_thought","messageId":id,
                    "_meta":{"roger/thought":phase}});
                // Only summary[] is public. Neither text nor a fallback is a summary.
                if entry.done
                    && let Some(summary) = summary_text(item)
                    && summary != entry.streamed
                {
                    thought["content"] = json!([{"type":"text","text":summary}]);
                }
                vec![send(session, thought)]
            }
            _ if method != "item/completed" => vec![],
            _ => {
                // Text is delivered once, whole, at completion: either nothing
                // was streamed or the completion carries more than was.
                entry.done = true;
                let whole = whole_text(item);
                if kind == Kind::Message && (!whole.is_empty() || !entry.streamed.is_empty()) {
                    self.last_answer = Some(id.to_owned());
                }
                if whole.is_empty() || whole == entry.streamed {
                    return vec![];
                }
                vec![send(
                    session,
                    text_update("agent_message", id, &whole, true),
                )]
            }
        }
    }

    fn delta(&mut self, session: &str, p: &Value) -> Vec<Value> {
        let (Some(id), Some(text)) = (p["itemId"].as_str(), p["delta"].as_str()) else {
            return vec![];
        };
        // A bare text delta can be private reasoning. Until the item kind is
        // known, only an explicit summary is safe; completed messages carry text.
        let field = p["field"].as_str().unwrap_or("text");
        let slot = field
            .strip_prefix("summary.")
            .and_then(|i| i.parse::<usize>().ok());
        let entry = self.items.entry(id.to_owned()).or_default();
        let kind = match entry.kind {
            Some(kind) => kind,
            None if slot.is_some() => Kind::Thought,
            None => return vec![],
        };
        // Tool output belongs on the item revisions, not on a text chunk.
        // A thought is its summary parts; any other field is not for the host.
        if entry.done
            || matches!(kind, Kind::Tool | Kind::Subagent)
            || (kind == Kind::Thought && slot.is_none())
        {
            return vec![];
        }
        entry.kind = Some(kind);
        let mut piece = text.to_owned();
        if slot.is_some() {
            if !entry.streamed.is_empty() && entry.line.is_some() && entry.line != slot {
                piece.insert(0, '\n');
            }
            entry.line = slot;
        }
        if piece.is_empty() {
            return vec![];
        }
        entry.streamed.push_str(&piece);
        if kind == Kind::Compaction {
            return vec![send(session, compaction_chunk(id, &piece))];
        }
        let name = if kind == Kind::Thought {
            "agent_thought_chunk"
        } else {
            "agent_message_chunk"
        };
        vec![send(session, text_update(name, id, &piece, false))]
    }
}

/// A retained item is a whole snapshot, so replay replaces prior content.
/// Reasoning exposes only provider summary parts, never raw committed text.
pub(super) fn retained(id: &str, item: &Value) -> Option<Value> {
    match item["kind"].as_str()? {
        "reasoning" => {
            let content = summary_text(item)
                .map(|text| vec![json!({"type":"text","text":text})])
                .unwrap_or_default();
            let phase = if item["status"] == "inProgress" {
                "started"
            } else {
                "completed"
            };
            Some(
                json!({"sessionUpdate":"agent_thought","messageId":id,"content":content,
                "_meta":{"roger/thought":phase}}),
            )
        }
        "compaction" => {
            let status = match item["status"].as_str()? {
                "inProgress" => "in_progress",
                "failed" | "rejected" | "timedOut" => "failed",
                "cancelled" => "cancelled",
                "completed" => match item["outcome"].as_str() {
                    Some("failed") => "failed",
                    Some("cancelled") => "cancelled",
                    _ => "completed",
                },
                other => other,
            };
            let mut result = compaction_update(id, status, &whole_text(item));
            if result.get("summary").is_none() {
                result["summary"] = json!([]);
            }
            Some(result)
        }
        _ => None,
    }
}

/// A running foreground task must first admit manual backgrounding.
/// A presentation-only background status is not a durable transition.
pub(super) fn eligible(item: &Value) -> bool {
    let target = &item["backgroundTarget"];
    item["kind"] == "toolCall"
        && item["status"] == "inProgress"
        && (item["background"] == true
            || (target["manualReleaseAdmissible"] == true
                && target["foregroundWaitActive"] == true
                && target["backgroundRequested"] == false))
}

fn field<'a>(item: &'a Value, key: &str) -> Option<&'a str> {
    // Empty strings are treated as absent.
    item[key].as_str().filter(|value| !value.is_empty())
}

/// A string field that may carry JSON; a non-JSON string stays a string.
fn decode(raw: &str) -> Value {
    serde_json::from_str(raw).unwrap_or_else(|_| Value::String(raw.to_owned()))
}

fn summary_text(item: &Value) -> Option<String> {
    item["summary"]
        .as_array()
        .map(|lines| {
            lines
                .iter()
                .filter_map(Value::as_str)
                .collect::<Vec<_>>()
                .join("\n")
        })
        .filter(|joined| !joined.is_empty())
}

fn whole_text(item: &Value) -> String {
    field(item, "text")
        .map(str::to_owned)
        .or_else(|| summary_text(item))
        .or_else(|| field(item, "fallbackText").map(str::to_owned))
        .unwrap_or_default()
}

/// The ACP tool kind inferred from the native tool name.
fn tool_kind(item: &Value) -> &'static str {
    let name = field(item, "tool").unwrap_or_default().to_ascii_lowercase();
    for (kind, keys) in [
        ("execute", "bash shell exec"),
        ("search", "search grep glob"),
        ("read", "read"),
        ("edit", "write edit patch"),
        ("fetch", "fetch http curl"),
    ] {
        if keys.split(' ').any(|key| name.contains(key)) {
            return kind;
        }
    }
    "other"
}

/// Native tool status to ACP status; unknown statuses pass through.
fn tool_status(status: &str) -> &str {
    match status {
        "inProgress" => "in_progress",
        "completed" | "cancelled" => status,
        "failed" | "rejected" | "timedOut" => "failed",
        other => other,
    }
}

/// The first present output field, as an object or a decoded string.
fn raw_output(item: &Value) -> Option<Value> {
    ["result", "visibleOutput", "failureReason"]
        .iter()
        .find_map(|key| match &item[*key] {
            Value::Object(map) => Some(Value::Object(map.clone())),
            Value::String(raw) if !raw.is_empty() => Some(decode(raw)),
            _ => None,
        })
}

/// One `tool_call_update` for a tool item revision.
pub(super) fn tool_update(id: &str, item: &Value) -> Value {
    let mut update = Map::new();
    update.insert("sessionUpdate".into(), json!("tool_call_update"));
    // Cancellation targets the task. The provider id can independently link
    // a reverse MCP request to this report, in either arrival order.
    update.insert("toolCallId".into(), json!(id));
    if let Some(call) = field(item, "callId") {
        update.insert("_meta".into(), json!({"providerToolCallId":call}));
    }
    let title = ["bashTitle", "commandText", "label"]
        .iter()
        .find_map(|key| field(item, key))
        .or_else(|| field(item, "tool"));
    if let Some(name) = field(item, "tool").or_else(|| field(item, "displayLabel")) {
        update.insert("name".into(), json!(name));
    }
    if let Some(title) = title {
        update.insert("title".into(), json!(title));
    }
    update.insert("kind".into(), json!(tool_kind(item)));
    if let Some(status) = item["status"].as_str() {
        update.insert("status".into(), json!(tool_status(status)));
    }
    if let Some(args) = item["args"].as_str() {
        update.insert("rawInput".into(), decode(args));
    }
    if let Some(output) = raw_output(item) {
        update.insert("rawOutput".into(), output);
    }
    // Supported is an object, unsupported is null: additive and revocable.
    let cancel = if eligible(item) {
        json!({})
    } else {
        Value::Null
    };
    update.insert("capabilities".into(), json!({ "cancel": cancel }));
    Value::Object(update)
}

/// A `agent_message_chunk` or `agent_thought_chunk` update. `whole` wraps
/// the text as a content array; a chunk sends the block itself.
fn text_update(name: &str, id: &str, text: &str, whole: bool) -> Value {
    let block = json!({"type": "text", "text": text});
    let content = if whole { json!([block]) } else { block };
    json!({"sessionUpdate": name, "messageId": id, "content": content})
}

/// A `compaction_update` patch. An empty summary omits the field so the client
/// keeps any streamed text; a terminal status always closes the compaction.
fn compaction_update(id: &str, status: &str, summary: &str) -> Value {
    let mut update =
        json!({"sessionUpdate": "compaction_update", "compactionId": id, "status": status});
    if !summary.is_empty() {
        update["summary"] = json!([{"type": "text", "text": summary}]);
    }
    update
}

/// A `compaction_summary_chunk` appending streamed summary text.
fn compaction_chunk(id: &str, text: &str) -> Value {
    json!({
        "sessionUpdate": "compaction_summary_chunk",
        "compactionId": id,
        "content": {"type": "text", "text": text},
    })
}

/// Wrap an update object as a `session/update` notification.
fn send(session: &str, update: Value) -> Value {
    json!({
        "jsonrpc": "2.0",
        "method": "session/update",
        "params": {"sessionId": session, "update": update},
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn item(id: &str, kind: &str, status: &str, revision: u64) -> Value {
        json!({"itemId": id, "kind": kind, "status": status, "revision": revision})
    }

    fn note(item: &Value) -> Value {
        json!({"sessionId": "s", "viewCursor": "v", "item": item})
    }

    fn delta(id: &str, field: &str, text: &str) -> Value {
        json!({"sessionId": "s", "viewCursor": "v", "itemId": id, "field": field, "delta": text})
    }

    fn feed(updates: &mut Updates, lines: &[(&str, Value)]) -> Vec<Value> {
        lines
            .iter()
            .flat_map(|(method, p)| updates.updates(method, p))
            .collect()
    }

    fn body(notification: &Value) -> &Value {
        &notification["params"]["update"]
    }

    #[test]
    fn streamed_text_is_never_repeated() {
        let mut u = Updates::default();
        let started = note(&item("m1", "agentMessage", "inProgress", 1));
        assert!(feed(&mut u, &[("item/started", started)]).is_empty());
        let chunks = feed(
            &mut u,
            &[
                ("item/delta", delta("m1", "text", "do")),
                ("item/delta", delta("m1", "text", "ne")),
            ],
        );
        assert_eq!(chunks.len(), 2);
        assert_eq!(body(&chunks[0])["sessionUpdate"], "agent_message_chunk");
        assert_eq!(body(&chunks[0])["messageId"], "m1");
        assert_eq!(body(&chunks[1])["content"]["text"], "ne");
        let mut done = note(&item("m1", "agentMessage", "completed", 2));
        done["item"]["text"] = json!("done");
        assert!(feed(&mut u, &[("item/completed", done)]).is_empty());
    }

    #[test]
    fn completion_only_text_is_one_agent_message() {
        let mut u = Updates::default();
        let mut done = note(&item("m2", "agentMessage", "completed", 1));
        done["item"]["text"] = json!("done");
        let out = feed(&mut u, &[("item/completed", done)]);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["jsonrpc"], "2.0");
        assert_eq!(out[0]["method"], "session/update");
        assert_eq!(out[0]["params"]["sessionId"], "s");
        let update = body(&out[0]);
        assert_eq!(update["sessionUpdate"], "agent_message");
        assert_eq!(update["messageId"], "m2");
        assert_eq!(update["content"][0]["text"], "done");
        let repeat = note(&item("m2", "agentMessage", "completed", 1));
        assert!(feed(&mut u, &[("item/completed", repeat)]).is_empty());
    }

    #[test]
    fn thought_lines_stream_and_complete_once() {
        let mut u = Updates::default();
        let started = note(&item("t1", "reasoning", "inProgress", 1));
        feed(&mut u, &[("item/started", started)]);
        let chunks = feed(
            &mut u,
            &[
                ("item/delta", delta("t1", "summary.0", "one")),
                ("item/delta", delta("t1", "summary.1", "two")),
            ],
        );
        assert_eq!(chunks.len(), 2);
        assert_eq!(body(&chunks[0])["sessionUpdate"], "agent_thought_chunk");
        assert_eq!(body(&chunks[1])["content"]["text"], "\ntwo");
        let mut done = note(&item("t1", "reasoning", "completed", 2));
        done["item"]["summary"] = json!(["one", "two"]);
        let ended = feed(&mut u, &[("item/completed", done)]);
        assert_eq!(body(&ended[0])["_meta"]["roger/thought"], "completed");
        assert!(body(&ended[0]).get("content").is_none());
    }

    #[test]
    fn tool_revisions_carry_pi_fields_and_cancel_capability() {
        let mut u = Updates::default();
        let mut start = note(&item("c1", "toolCall", "inProgress", 1));
        start["item"]["tool"] = json!("bash");
        start["item"]["bashTitle"] = json!("Write marker files");
        start["item"]["args"] = json!("{\"command\":\"sleep 1\"}");
        start["item"]["backgroundTarget"] = json!({"backgroundRequested": false,
            "foregroundWaitActive": true, "manualReleaseAdmissible": true});
        let first = feed(&mut u, &[("item/started", start)]);
        let update = body(&first[0]);
        assert_eq!(update["sessionUpdate"], "tool_call_update");
        assert_eq!(update["toolCallId"], "c1");
        assert_eq!(update["title"], "Write marker files");
        assert_eq!(update["kind"], "execute");
        assert_eq!(update["status"], "in_progress");
        assert_eq!(update["rawInput"]["command"], "sleep 1");
        assert!(update["capabilities"]["cancel"].is_object());
        let mut done = note(&item("c1", "toolCall", "cancelled", 2));
        done["item"]["visibleOutput"] = json!("{\"output\":\"\"}");
        let last = feed(&mut u, &[("item/completed", done)]);
        assert_eq!(body(&last[0])["status"], "cancelled");
        assert_eq!(body(&last[0])["rawOutput"]["output"], "");
        assert!(body(&last[0])["capabilities"]["cancel"].is_null());
        let late = note(&item("c1", "toolCall", "inProgress", 3));
        assert!(feed(&mut u, &[("item/updated", late)]).is_empty());
    }

    #[test]
    fn eligible_needs_manual_release_or_durable_background() {
        let mut tool = item("c2", "toolCall", "inProgress", 1);
        assert!(!eligible(&tool));
        tool["backgroundTarget"] = json!({"backgroundRequested": false,
            "foregroundWaitActive": true, "manualReleaseAdmissible": true});
        assert!(eligible(&tool));
        tool["background"] = json!(true);
        tool["backgroundTarget"] = json!({});
        assert!(eligible(&tool));
        tool["status"] = json!("cancelled");
        assert!(!eligible(&tool));
        assert!(!eligible(&item("c3", "subagent", "inProgress", 1)));
    }

    #[test]
    fn non_item_traffic_is_ignored() {
        let mut u = Updates::default();
        let params = json!({"sessionId": "s", "viewCursor": "v"});
        for method in [
            // vocab-allow: MSP wire method
            "turn/completed",
            "session/started",
            "view/gap",
            "item/renamed",
        ] {
            assert!(u.updates(method, &params).is_empty());
        }
        assert!(
            u.updates("item/started", &json!({"viewCursor": "v"}))
                .is_empty()
        );
        let started = note(&item("c4", "toolCall", "inProgress", 1));
        feed(&mut u, &[("item/started", started)]);
        assert!(
            u.updates("item/delta", &delta("c4", "visibleOutput", "x"))
                .is_empty()
        );
    }
}
