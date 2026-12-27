//! Native cascade agent-state projection into ACPv2 session updates.
//! Step patches carry the full planner text each time, so already-emitted text
//! is remembered per step and only the new suffix is forwarded.
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};

fn text_block(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

/// What we already told the client about one tool call, so unchanged frames stay quiet.
#[derive(Default)]
struct ToolState {
    status: String,
    cancel_index: Option<i64>,
    output: String,
    input: Option<Value>,
    input_sent: bool,
    titled: bool,
    scope: String,
}

#[derive(Default)]
pub(super) struct Seen {
    text: HashMap<i64, String>,
    thinking: HashMap<i64, String>,
    /// Keep only native identities across admissions, not old response text.
    finished_planners: HashMap<i64, String>,
    tools: HashMap<String, ToolState>,
    pub(super) daemon_dir: Option<std::path::PathBuf>,
    primary: String,
    pending_user: VecDeque<(String, String)>,
    active: bool,
    saw_turn: bool,
    settled: bool,
    /// Native work can resume without a new foreground prompt.
    pub(super) native_running: bool,
    cancel_requested: bool,
    terminal_error: Option<String>,
    pub(super) cursors: bool,
    pub(super) rewind: bool,
    last_anchor: Option<(i64, String, bool)>,
    last_usage: Option<u64>,
    /// Step index of the admitted prompt's own echo. A new subscription replays
    /// the whole conversation, so only later steps are charged to the prompt.
    primary_index: Option<i64>,
    charged: HashSet<i64>,
    tokens: Tokens,
    manual_compact: bool,
    /// The admitted prompt is a local command that cannot take an insertion.
    command: bool,
    compaction_id: Option<String>,
    compaction_done: HashSet<i64>,
    children_seen: HashSet<String>,
    /// Display names for child conversations, from the dispatch step.
    child_names: HashMap<String, String>,
    /// Dispatch call id owning each child conversation.
    dispatch_for: HashMap<String, String>,
    /// Terminal errors seen on child streams, by conversation.
    pub(super) child_errors: HashMap<String, String>,
    /// Parent step indices currently parked for permission.
    waiting: HashSet<i64>,
    /// Accepted URL interactions, keyed by the owning native call.
    pub(super) elicit_ids: HashMap<String, String>,
    /// Accepted URLs whose server has returned the final result.
    pub(super) completed_elicits: Vec<String>,
    /// Subagent conversations published since the last drain.
    pub(super) new_children: Vec<String>,
    /// Native requests waiting for a decision.
    pub(super) interactions: Vec<PendingInteraction>,
    answered: HashSet<String>,
    /// A requires_action state update is outstanding for a parent park.
    pub(super) blocked: bool,
}

/// A parked permission step and where its answer must be addressed.
pub(super) struct PendingInteraction {
    pub cascade_id: String,
    pub trajectory_id: String,
    pub step_index: i64,
    pub kind: String,
    pub spec: Value,
    pub tool: Value,
    pub parent: bool,
    pub message: Option<String>,
    pub schema: Option<Value>,
    pub url: Option<String>,
}

impl Seen {
    /// One admitted prompt. The id is the receipt and the later `user_message`.
    pub(super) fn admit(&mut self, id: String, text: String, compact: bool) {
        self.text.clear();
        self.thinking.clear();
        // An outstanding background call keeps its grant across prompt admission.
        self.tools.retain(|_, tool| tool.cancel_index.is_some());
        self.pending_user.clear();
        self.primary = id.clone();
        self.pending_user.push_back((id, text));
        self.active = true;
        self.saw_turn = false;
        self.settled = false;
        self.cancel_requested = false;
        self.terminal_error = None;
        self.last_anchor = None;
        self.primary_index = None;
        self.charged.clear();
        self.tokens = Tokens::default();
        self.manual_compact = compact;
        self.command = compact;
        self.interactions.clear();
        self.blocked = false;
        self.waiting.clear();
    }

    pub(super) fn steerable(&self, target: &str) -> bool {
        self.active
            && !self.command
            && !self.cancel_requested
            && self.terminal_error.is_none()
            && target == self.primary
    }

    /// Whether an admitted prompt, including its compaction, is unfinished.
    pub(super) fn active(&self) -> bool {
        self.active
    }

    pub(super) fn cancel_index(&self, id: &str) -> Option<i64> {
        self.tools.get(id)?.cancel_index
    }

    pub(super) fn has_open_tools(&self) -> bool {
        self.tools
            .values()
            .any(|t| matches!(t.status.as_str(), "pending" | "in_progress"))
    }

    pub(super) fn insert(&mut self, id: String, text: String) {
        self.pending_user.push_back((id, text));
    }

    /// Arm a cancel. A prompt that already finished emits nothing.
    pub(super) fn request_cancel(&mut self) -> bool {
        if !self.active || self.settled {
            return false;
        }
        self.cancel_requested = true;
        true
    }

    fn begin_compaction(&mut self, sid: &str, out: &mut Vec<Value>) {
        if self.compaction_id.is_some() {
            return;
        }
        // vocab-allow: existing Seen field name
        self.saw_turn = true;
        let id = uuid::Uuid::now_v7().to_string();
        out.push(update(
            sid,
            json!({
                "sessionUpdate":"compaction_update", "compactionId":id, "status":"in_progress",
            }),
        ));
        self.compaction_id = Some(id);
    }

    fn end_compaction(
        &mut self,
        sid: &str,
        status: &str,
        summary: Option<&str>,
        out: &mut Vec<Value>,
    ) {
        let Some(id) = self.compaction_id.take() else {
            return;
        };
        self.manual_compact = false;
        let mut body = json!({
            "sessionUpdate":"compaction_update", "compactionId":id, "status":status,
        });
        if status == "completed"
            && let Some(text) = summary.filter(|s| !s.trim().is_empty())
        {
            body["summary"] = json!([text_block(text)]);
        }
        out.push(update(sid, body));
    }

    /// Whether the current prompt has emitted its terminal state update.
    pub(super) fn settled(&self) -> bool {
        self.settled
    }
}

fn collect_strings(prefix: &str, value: &Value, out: &mut Vec<String>) {
    if out.len() >= 6 {
        return;
    }
    if let Some(text) = value.as_str() {
        if !prefix.is_empty() && !text.is_empty() && text.len() < 200 {
            out.push(format!("{prefix}={text}"));
        }
        return;
    }
    let Some(object) = value.as_object() else {
        return;
    };
    for (key, child) in object {
        if key == "plannerResponse" || key == "metadata" {
            continue;
        }
        let next = if prefix.is_empty() {
            key.clone()
        } else {
            format!("{prefix}.{key}")
        };
        if next.matches('.').count() > 2 {
            continue;
        }
        collect_strings(&next, child, out);
    }
}

/// A `StreamAgentStateUpdates` frame -> zero or more ACP session updates.
/// Each frame carries `{update:{conversationId,status,fullyIdle,mainTrajectoryUpdate}}`.
/// Planner text lives at `mainTrajectoryUpdate.stepsUpdate.steps[i].plannerResponse.response`.
pub(super) fn reactive(sid: &str, frame: &Value, seen: &mut Seen) -> Vec<Value> {
    let mut out = Vec::new();
    let frame_update = &frame["update"];
    let main = &frame_update["mainTrajectoryUpdate"];
    if let Some(trace) = std::env::var_os("CASCADE_TRACE") {
        let raw = trace.to_str().is_some_and(|v| v == "2" || v == "raw");
        let steps: Vec<String> = main["stepsUpdate"]["steps"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|step| {
                if raw {
                    return step.to_string();
                }
                let kind = step["type"].as_str().unwrap_or("-");
                let status = step["status"].as_str().unwrap_or("-");
                let text = step["plannerResponse"]["response"].as_str().map(str::len);
                let mut bits = Vec::new();
                collect_strings("", step, &mut bits);
                format!("{kind}/{status}/text={text:?} {bits:?}")
            })
            .collect();
        eprintln!(
            "cascade-trace status={} full={} steps={steps:?}",
            frame_update["status"].as_str().unwrap_or("-"),
            frame_update["fullyIdle"],
        );
    }
    // context_summary also runs as a pre-invocation check on ordinary
    // messages. Only an explicit /compact makes that hook evidence of work.
    if seen.active
        && seen.manual_compact
        && frame_update["activeHook"]["hookName"].as_str() == Some("context_summary")
    {
        seen.begin_compaction(sid, &mut out);
    }
    let indices = main["stepsUpdate"]["indices"].as_array();
    for (position, step) in main["stepsUpdate"]["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let index = indices
            .and_then(|rows| rows.get(position))
            .and_then(Value::as_i64)
            .unwrap_or(position as i64);
        if step["type"].as_str() == Some("CORTEX_STEP_TYPE_USER_INPUT")
            && let Some(message) = take_user(seen, step)
        {
            // vocab-allow: existing Seen field name
            seen.saw_turn = true;
            if let Some(mid) = message["messageId"].as_str() {
                if mid == seen.primary {
                    seen.primary_index = Some(index);
                }
                if seen.last_anchor.is_none() {
                    seen.last_anchor = Some((index, mid.to_owned(), false));
                }
            }
            out.push(update(sid, message));
        }
        if step["type"].as_str() == Some("CORTEX_STEP_TYPE_CHECKPOINT")
            && seen.active
            && !seen.compaction_done.contains(&index)
        {
            seen.begin_compaction(sid, &mut out);
            let status = step_status(step);
            if matches!(status, "completed" | "failed" | "cancelled") {
                seen.compaction_done.insert(index);
                let summary = step
                    .pointer("/checkpoint/sessionSummary")
                    .and_then(Value::as_str);
                seen.end_compaction(sid, status, summary, &mut out);
            }
        }
        if let Some(call) = Tokens::of(step) {
            let used = call.total();
            if seen.last_usage != Some(used) {
                seen.last_usage = Some(used);
                out.push(update(
                    sid,
                    json!({
                        "sessionUpdate": "usage_update",
                        "used": used,
                        "size": CONTEXT_WINDOW_SIZE,
                    }),
                ));
            }
            // A step is patched repeatedly; its counts are final once it is.
            if seen.primary_index.is_some_and(|first| index > first)
                && step["status"].as_str() != Some("CORTEX_STEP_STATUS_GENERATING")
                && !matches!(step_status(step), "in_progress")
                && seen.charged.insert(index)
            {
                seen.tokens.add(&call);
                let mut body = json!({"sessionUpdate": "token_usage", "usage": call.counts()});
                if let Some(model) = step
                    .pointer("/metadata/modelUsage/model")
                    .and_then(Value::as_str)
                {
                    body["model"] = json!(model);
                }
                out.push(update(sid, body));
            }
        }
        if let Some(message) = terminal_error(step) {
            seen.saw_turn = true;
            seen.terminal_error = Some(message);
        }
        out.extend(tool_updates(sid, "", index, step, seen));
        discover_children(step, seen);
        surface_interaction(sid, frame_update, index, step, seen, true, &mut out);

        let waiting_now = step["status"].as_str() == Some("CORTEX_STEP_STATUS_WAITING");
        if waiting_now {
            seen.waiting.insert(index);
        } else if seen.waiting.remove(&index)
            && seen.blocked
            && seen.active
            && !seen.settled
            && !seen.cancel_requested
            && frame_update["status"].as_str() == Some("CASCADE_RUN_STATUS_RUNNING")
        {
            // The park resolved (by our answer or otherwise); work continues.
            seen.blocked = false;
            out.push(update(
                sid,
                json!({"sessionUpdate": "state_update", "state": "running", "background": background(seen)}),
            ));
        }
        // A new admission or RevertToCascadeStep can resend retained
        // planner steps. Their text is already on the client.
        let native_id = step["plannerResponse"]["messageId"]
            .as_str()
            .filter(|id| !id.is_empty());
        if let Some(id) = native_id
            && step["status"] == "CORTEX_STEP_STATUS_DONE"
        {
            if seen
                .finished_planners
                .get(&index)
                .is_some_and(|old| old == id)
            {
                continue;
            }
            seen.finished_planners.insert(index, id.to_owned());
        }
        if let Some(thought) = step["plannerResponse"]["thinking"]
            .as_str()
            .filter(|t| !t.is_empty())
        {
            let prior = seen.thinking.get(&index).map(String::as_str).unwrap_or("");
            let delta = thought.strip_prefix(prior).unwrap_or(thought);
            if !delta.is_empty() {
                seen.thinking.insert(index, thought.to_owned());
                let thought_id = native_id
                    .map(str::to_owned)
                    .unwrap_or_else(|| format!("th{index}"));
                out.push(update(
                    sid,
                    json!({
                        "sessionUpdate": "agent_thought_chunk",
                        "messageId": thought_id,
                        "content": text_block(delta),
                    }),
                ));
            }
        }
        let Some(text) = step["plannerResponse"]["response"]
            .as_str()
            .filter(|t| !t.is_empty())
        else {
            continue;
        };
        let prior = seen.text.get(&index).map(String::as_str).unwrap_or("");
        let delta = text.strip_prefix(prior).unwrap_or(text);
        if delta.is_empty() {
            continue;
        }
        seen.text.insert(index, text.to_owned());
        let message_id = native_id
            .map(str::to_owned)
            .unwrap_or_else(|| format!("a{index}"));
        seen.last_anchor = Some((index, message_id.clone(), true));
        out.push(update(
            sid,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "messageId": message_id,
                "content": text_block(delta),
            }),
        ));
    }
    if let Some(used) =
        json_u64(frame_update.pointer("/contextWindowUsage/estimatedTokensUsed")).filter(|u| *u > 0)
        && seen.last_usage != Some(used)
    {
        seen.last_usage = Some(used);
        out.push(update(
            sid,
            json!({
                "sessionUpdate": "usage_update",
                "used": used,
                "size": CONTEXT_WINDOW_SIZE,
            }),
        ));
    }
    let running = frame_update["status"].as_str() == Some("CASCADE_RUN_STATUS_RUNNING");
    if running {
        seen.native_running = true;
        // vocab-allow: existing Seen field name
        seen.saw_turn = true;
    }
    let quiet = !running
        && (frame_update["fullyIdle"].as_bool() == Some(true)
            || frame_update["status"].as_str() == Some("CASCADE_RUN_STATUS_IDLE"));
    if quiet {
        seen.native_running = false;
    }
    // An old quiet frame can race the insertion. Wait for its clientMessageId
    // unless the request failed or was cancelled.
    let pending_insert = seen.pending_user.iter().any(|(id, _)| id != &seen.primary);
    if quiet
        && seen.active
        && !seen.settled
        // vocab-allow: existing Seen field name
        && (seen.saw_turn || seen.cancel_requested)
        && (!pending_insert || seen.cancel_requested || seen.terminal_error.is_some())
    {
        // A dropped checkpoint is not proof of successful compaction.
        let status = if seen.cancel_requested {
            "cancelled"
        } else {
            "failed"
        };
        seen.end_compaction(sid, status, None, &mut out);
        seen.settled = true;
        seen.active = false;
        let reason = if seen.cancel_requested {
            "cancelled"
        } else if seen.terminal_error.is_some() {
            "error"
        } else {
            // vocab-allow: ACP stopReason literal
            "end_turn"
        };
        seen.cancel_requested = false;
        // vocab-allow: ACP stopReason literal
        if seen.cursors
            && reason == "end_turn"
            && let Some((anchor_idx, anchor_mid, is_agent)) = seen.last_anchor.take()
        {
            let anchor_kind = if is_agent {
                "agent_message"
            } else {
                "user_message"
            };
            let position = if is_agent { "after" } else { "before" };
            let mut cursor_caps = json!({"fork": {}});
            if seen.rewind {
                cursor_caps["rewind"] = json!({});
            }
            out.push(update(
                sid,
                json!({
                    "sessionUpdate": "cursor_update",
                    "cursorId": anchor_idx.to_string(),
                    "capabilities": cursor_caps,
                    "anchor": {
                        "type": anchor_kind,
                        "messageId": anchor_mid,
                        "position": position,
                    },
                }),
            ));
        }
        let mut body = json!({
            "sessionUpdate": "state_update",
            // vocab-allow: ACP state
            "state": "idle",
            "stopReason": reason,
        });
        if reason == "error" {
            body["error"] =
                json!({"code": -32603, "message": seen.terminal_error.clone().unwrap_or_default()});
        }
        if seen.tokens.total() > 0 {
            body["usage"] = seen.tokens.counts();
        }
        body["background"] = background(seen);
        // vocab-allow: ACP state and stop reason
        out.push(update(sid, body));
    }
    out
}

/// Child conversation frames: tool rows and parks only, on the parent session.
/// Child planner text and state never leak into the parent's reply or lifecycle.
pub(super) fn reactive_child(sid: &str, frame: &Value, seen: &mut Seen) -> Vec<Value> {
    let mut out = Vec::new();
    let frame_update = &frame["update"];
    let main = &frame_update["mainTrajectoryUpdate"];
    let scope = format!(
        "{}:",
        frame_update["conversationId"].as_str().unwrap_or_default()
    );
    let indices = main["stepsUpdate"]["indices"].as_array();
    for (position, step) in main["stepsUpdate"]["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let index = indices
            .and_then(|rows| rows.get(position))
            .and_then(Value::as_i64)
            .unwrap_or(position as i64);
        out.extend(tool_updates(sid, &scope, index, step, seen));
        discover_children(step, seen);
        surface_interaction(sid, frame_update, index, step, seen, false, &mut out);

        if let Some(message) = step
            .pointer("/errorMessage/error/userErrorMessage")
            .and_then(Value::as_str)
        {
            seen.child_errors.insert(
                frame_update["conversationId"]
                    .as_str()
                    .unwrap_or_default()
                    .to_owned(),
                message.to_owned(),
            );
        }
    }
    out
}

/// The child subscription ended: close its dispatch row and any open child
/// rows with the child's own outcome. Child state never drives parent state.
pub(super) fn child_settled(sid: &str, conv: &str, seen: &mut Seen) -> Vec<Value> {
    let mut out = Vec::new();
    let error = seen.child_errors.remove(conv);
    let status = if error.is_some() {
        "failed"
    } else {
        "completed"
    }; // vocab-allow: ACP tool status
    let scope = format!("{conv}:");
    for (id, state) in seen.tools.iter_mut() {
        if state.scope == scope
            && !matches!(state.status.as_str(), "completed" | "failed" | "cancelled")
        {
            state.status = status.to_owned();
            out.push(update(
                sid,
                json!({"sessionUpdate": "tool_call_update", "toolCallId": id, "status": status}),
            ));
        }
    }
    if let Some(dispatch) = seen.dispatch_for.get(conv) {
        // The row may predate the current prompt's state; the id still patches it.
        let already = seen
            .tools
            .get_mut(dispatch)
            .map(|state| {
                let skip = state.status == status;
                state.cancel_index = None;
                state.status = status.to_owned();
                skip
            })
            .unwrap_or(false);
        if !already {
            let mut body = json!({"sessionUpdate": "tool_call_update", "toolCallId": dispatch, "status": status, "capabilities": null});
            if let Some(message) = error {
                body["rawOutput"] = json!({"error": message});
            }
            out.push(update(sid, body));
        }
    }
    out
}

/// Closing the session cancels child rows the donor will no longer report.
pub(super) fn child_cancelled(sid: &str, seen: &mut Seen) -> Vec<Value> {
    let mut out = Vec::new();
    for (id, state) in seen.tools.iter_mut() {
        if !state.scope.is_empty()
            && !matches!(state.status.as_str(), "completed" | "failed" | "cancelled")
        {
            state.status = "cancelled".to_owned();
            out.push(update(sid, json!({"sessionUpdate": "tool_call_update", "toolCallId": id, "status": "cancelled"})));
        }
    }
    out
}

/// A dispatch step publishes its children's conversation ids; follow each once.
fn discover_children(step: &Value, seen: &mut Seen) {
    let Some(invoke) = step.get("invokeSubagent") else {
        return;
    };
    for (position, result) in invoke["results"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if let Some(conv) = result["conversationId"].as_str().filter(|c| !c.is_empty())
            && seen.children_seen.insert(conv.to_owned())
        {
            let spec = invoke["subagents"]
                .as_array()
                .and_then(|rows| rows.get(position));
            let label = spec
                .and_then(|s| {
                    s["typeName"]
                        .as_str()
                        .filter(|t| !t.is_empty())
                        .or_else(|| s["role"].as_str())
                })
                .unwrap_or("subagent");
            seen.child_names.insert(conv.to_owned(), label.to_owned());
            if let Some(dispatch) = step
                .pointer("/metadata/toolCall/id")
                .and_then(Value::as_str)
            {
                seen.dispatch_for
                    .insert(conv.to_owned(), dispatch.to_owned());
            }
            seen.new_children.push(conv.to_owned());
        }
    }
}

/// Announce a followed child so the client can group its rows.
pub(super) fn child_announcement(sid: &str, conv: &str, seen: &Seen) -> Value {
    let mut body = json!({"sessionUpdate": "subagent_update", "sessionId": conv});
    if let Some(label) = seen.child_names.get(conv) {
        body["title"] = json!(label);
    }
    update(sid, body)
}

/// Native choice IDs are opaque. The host sees their labels and sends IDs
/// back, so duplicate labels and translated text do not change the answer.
fn question_form(questions: &Value) -> Option<(String, Value)> {
    let mut prompts = Vec::new();
    let mut fields = serde_json::Map::new();
    for (i, q) in questions.as_array()?.iter().enumerate() {
        let prompt = q["question"].as_str()?;
        prompts.push(prompt);
        let mut field = json!({"title":prompt,"type":"string"});
        let mut options = Vec::new();
        for option in q["options"].as_array().into_iter().flatten() {
            options.push(json!({"const":option["id"].as_str()?, "title":option["text"].as_str()?}));
        }
        if !options.is_empty() {
            if q["isMultiSelect"] == true {
                field["type"] = json!("array");
                field["items"] = json!({"anyOf":options});
            } else {
                field["oneOf"] = json!(options);
            }
        }
        fields.insert(format!("q{i}"), field);
    }
    if fields.is_empty() {
        return None;
    }
    let required: Vec<_> = fields.keys().collect();
    Some((
        prompts.join("\n"),
        json!({"type":"object","properties":fields,"required":required}),
    ))
}

/// Surface a waiting step once, addressed to its originating conversation.
fn surface_interaction(
    sid: &str,
    frame_update: &Value,
    index: i64,
    step: &Value,
    seen: &mut Seen,
    parent: bool,
    out: &mut Vec<Value>,
) {
    if step["status"].as_str() != Some("CORTEX_STEP_STATUS_WAITING") {
        return;
    }
    // A live background task can ask for its own decision after foreground
    // settlement. Ignore replay, quiet snapshots and work being cancelled.
    let background_call = seen.settled && frame_update["status"] == "CASCADE_RUN_STATUS_RUNNING";
    if (!seen.active && !background_call) || seen.cancel_requested {
        return;
    }
    let Some(req) = step.get("requestedInteraction") else {
        return;
    };
    let Some(kind) = [
        "permission",
        "mcp",
        "runCommand",
        "filePermission",
        "askQuestion",
        "elicitation",
    ]
    .into_iter()
    .find(|k| req.get(*k).is_some()) else {
        return;
    };
    let trajectory_id = frame_update["trajectoryId"]
        .as_str()
        .unwrap_or_default()
        .to_owned();
    let cascade_id = if parent {
        sid.to_owned()
    } else {
        frame_update["conversationId"]
            .as_str()
            .unwrap_or(sid)
            .to_owned()
    };
    let scope = if parent {
        String::new()
    } else {
        format!("{cascade_id}:")
    };
    let (call_id, name) = tool_identity(
        step.pointer("/metadata/toolCall"),
        step["type"].as_str().unwrap_or(""),
        &scope,
        index,
    );
    let key = format!("{cascade_id}:{trajectory_id}:{index}:{kind}:{call_id}");
    if !seen.answered.insert(key) {
        return;
    }
    let input = seen.tools.get(&call_id).and_then(|t| t.input.as_ref());
    let (message, schema) = if kind == "askQuestion" {
        question_form(&req[kind]["questions"]).unzip()
    } else {
        (
            req[kind]["message"].as_str().map(str::to_owned),
            req[kind]["requestedSchemaJson"]
                .as_str()
                .and_then(|s| serde_json::from_str(s).ok()),
        )
    };
    seen.interactions.push(PendingInteraction {
        cascade_id,
        trajectory_id,
        step_index: index,
        kind: kind.to_owned(),
        spec: req[kind].clone(),
        tool: json!({"toolCallId":call_id,"name":name,"title":name,"rawInput":input}),
        parent,
        message,
        schema,
        url: req
            .pointer("/elicitation/url")
            .and_then(Value::as_str)
            .filter(|u| !u.is_empty())
            .map(str::to_owned),
    });
    if parent && !seen.blocked && !seen.settled {
        seen.blocked = true;
        out.push(update(
            sid,
            json!({"sessionUpdate": "state_update", "state": "requires_action", "background": background(seen)}),
        ));
    }
}

/// The legacy text rendering of an elicitation: message plus field names.
pub(super) fn elicitation_text(parked: &PendingInteraction) -> String {
    let mut text = parked
        .message
        .clone()
        .unwrap_or_else(|| "The agent requests input.".to_owned());
    if parked.kind == "askQuestion" {
        return parked.spec["questions"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|q| {
                let mut lines = vec![q["question"].as_str().unwrap_or_default().to_owned()];
                for option in q["options"].as_array().into_iter().flatten() {
                    if let Some(label) = option["text"].as_str() {
                        lines.push(format!("- {label}"));
                    }
                }
                lines.join("\n")
            })
            .collect::<Vec<_>>()
            .join("\n");
    }
    if let Some(url) = &parked.url {
        text.push_str(&format!("\n{url}"));
    }
    if let Some(fields) = parked
        .schema
        .as_ref()
        .and_then(|s| s["properties"].as_object())
    {
        let names: Vec<&str> = fields.keys().map(String::as_str).collect();
        if !names.is_empty() {
            text.push_str(&format!("\nRequested: {}", names.join(", ")));
        }
    }
    text
}

/// Steps that are conversation, not execution. Everything else must surface.
const QUIET_STEPS: &[&str] = &[
    "CORTEX_STEP_TYPE_PLANNER_RESPONSE",
    "CORTEX_STEP_TYPE_USER_INPUT",
    "CORTEX_STEP_TYPE_ERROR_MESSAGE",
    "CORTEX_STEP_TYPE_CHECKPOINT",
    "CORTEX_STEP_TYPE_FINISH",
    "CORTEX_STEP_TYPE_DUMMY",
    "CORTEX_STEP_TYPE_CONVERSATION_HISTORY",
    "CORTEX_STEP_TYPE_CONFIG",
    "CORTEX_STEP_TYPE_EPHEMERAL_MESSAGE",
];

// vocab-allow: ACP tool status wire vocabulary
fn step_status(step: &Value) -> &'static str {
    match step["status"].as_str().unwrap_or("") {
        "CORTEX_STEP_STATUS_RUNNING" | "CORTEX_STEP_STATUS_WAITING" => "in_progress",
        "CORTEX_STEP_STATUS_DONE" => "completed",
        "CORTEX_STEP_STATUS_ERROR" | "CORTEX_STEP_STATUS_INVALID" => "failed",
        "CORTEX_STEP_STATUS_CANCELED" | "CORTEX_STEP_STATUS_CLEARED" => "cancelled",
        _ => "pending",
    }
}

// vocab-allow: ACP tool kind wire vocabulary
fn tool_kind(name: &str, step_type: &str) -> &'static str {
    let n = name.rsplit('/').next().unwrap_or(name);
    if n.contains("run_command")
        || n.contains("shell")
        || n.contains("command_input")
        || n.contains("terminal")
    {
        return "execute";
    }
    if n.contains("write")
        || n.contains("edit")
        || n.contains("propose_code")
        || step_type == "CORTEX_STEP_TYPE_CODE_ACTION"
    {
        return "edit";
    }
    if n.contains("read_file")
        || n.contains("view_file")
        || n.contains("list_dir")
        || n.contains("read_resource")
    {
        return "read";
    }
    if n.contains("grep") || n.contains("search") || n.contains("find") {
        return "search";
    }
    if n.contains("url") || n.contains("web") || n.contains("fetch") {
        return "fetch";
    }
    "other"
}

fn strip_file_uri(path: &str) -> &str {
    path.strip_prefix("file://").unwrap_or(path)
}

/// Terminal content blocks render as plain output text.
fn terminal_output(blocks: &Value) -> Option<String> {
    let mut text = String::new();
    for block in blocks.as_array().into_iter().flatten() {
        if let Some(out) = block["terminal"]["output"].as_str() {
            text.push_str(out);
        }
    }
    (!text.is_empty()).then_some(text)
}

/// Tool payload -> (rawOutput, locations); rawOutput keys match what the client renders.
fn tool_output(step: &Value) -> (Option<Value>, Vec<Value>) {
    let mut locations = Vec::new();
    if let Some(mcp) = step.get("mcpTool")
        && step_status(step) == "in_progress"
    {
        // Changes on the same running step need a patch. Leave the complete
        // donor payload to the terminal update, including its result or error.
        let mut progress = serde_json::Map::new();
        for key in ["progress", "progressTotal", "progressMessage"] {
            if let Some(value) = mcp.get(key) {
                progress.insert(key.to_owned(), value.clone());
            }
        }
        return (
            (!progress.is_empty()).then_some(Value::Object(progress)),
            locations,
        );
    }
    if let Some(path) = step
        .pointer("/viewFile/absolutePathUri")
        .and_then(Value::as_str)
    {
        locations.push(json!({"path": strip_file_uri(path)}));
        let out = step
            .pointer("/viewFile/content")
            .and_then(Value::as_str)
            .unwrap_or("");
        return (Some(json!({"output": out})), locations);
    }
    if let Some(action) = step.pointer("/codeAction") {
        let path = action
            .pointer("/actionResult/edit/absoluteUri")
            .and_then(Value::as_str)
            .or_else(|| {
                action
                    .pointer("/actionSpec/createFile/path/absoluteUri")
                    .and_then(Value::as_str)
            });
        if let Some(path) = path {
            locations.push(json!({"path": strip_file_uri(path)}));
        }
        let mut diff = String::new();
        for line in action
            .pointer("/actionResult/edit/diff/unifiedDiff/lines")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
        {
            if let Some(text) = line["text"].as_str() {
                let marker = match line["type"].as_str().unwrap_or("") {
                    "UNIFIED_DIFF_LINE_TYPE_INSERT" => "+",
                    "UNIFIED_DIFF_LINE_TYPE_DELETE" => "-",
                    _ => " ",
                };
                diff.push_str(marker);
                diff.push_str(text);
                diff.push('\n');
            }
        }
        let stats = &action["diffStats"];
        let out = if diff.is_empty() {
            stats.to_string()
        } else {
            diff
        };
        return (Some(json!({"output": out})), locations);
    }
    if let Some(command) = step.pointer("/runCommand") {
        if let Some(cwd) = command["cwd"].as_str().filter(|c| !c.is_empty()) {
            locations.push(json!({"path": cwd}));
        }
        let output = command
            .pointer("/combinedOutput/full")
            .and_then(Value::as_str)
            .or_else(|| command["stdout"].as_str())
            .unwrap_or("");
        let mut out = json!({"output": output});
        if let Some(code) = command["exitCode"].as_i64() {
            out["exitCode"] = json!(code);
        }
        if let Some(err) = command["stderr"].as_str().filter(|e| !e.is_empty()) {
            out["stderr"] = json!(err);
        }
        return (Some(out), locations);
    }
    if let Some(blocks) = step.pointer("/generic/result/stepRenderInfo/contentBlocks") {
        if let Some(out) = terminal_output(blocks) {
            return (Some(json!({"output": out})), locations);
        }
        if let Some(result) = step
            .pointer("/generic/result/result")
            .and_then(Value::as_str)
            .filter(|r| !r.is_empty())
        {
            return (Some(json!({"output": result})), locations);
        }
    }
    if let Some(message) = step.pointer("/systemMessage") {
        if let Some(blocks) = message.pointer("/renderInfo/contentBlocks")
            && let Some(out) = terminal_output(blocks)
        {
            return (Some(json!({"output": out})), locations);
        }
        if let Some(text) = message["message"].as_str() {
            return (Some(json!({"output": text})), locations);
        }
    }
    if let Some(details) = step.pointer("/errorMessage/error") {
        let text = details["shortError"]
            .as_str()
            .or_else(|| details["userErrorMessage"].as_str())
            .unwrap_or("failed");
        return (Some(json!({"error": text})), locations);
    }
    (None, locations)
}

/// Open tool calls, as the v2 background snapshot carried on every state update.
// vocab-allow: ACP background wire vocabulary
pub(super) fn background(seen: &Seen) -> Value {
    let rows: Vec<Value> = seen
        .tools
        .iter()
        .filter(|(_, state)| matches!(state.status.as_str(), "pending" | "in_progress"))
        .map(|(id, _)| json!({"type": "tool_call", "toolCallId": id}))
        .collect();
    Value::Array(rows)
}

fn tool_identity(
    call: Option<&Value>,
    step_type: &str,
    scope: &str,
    index: i64,
) -> (String, String) {
    let id = call
        .and_then(|c| c["id"].as_str())
        .filter(|id| !id.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("t{scope}{index}"));
    let name = call
        .and_then(|c| c["name"].as_str())
        .filter(|n| !n.is_empty())
        .map(str::to_owned)
        .unwrap_or_else(|| {
            step_type
                .trim_start_matches("CORTEX_STEP_TYPE_")
                .to_ascii_lowercase()
        });
    (id, name)
}

/// Project one executing step as an ACPv2 `tool_call_update` upsert.
/// Identity is the donor's own `metadata.toolCall.id`; task notifications carry
/// the originating id in `agentMessage.sourceMetadata.tool.toolCall.id`, so background
/// results land on the original row even after the prompt settled.
fn tool_updates(sid: &str, scope: &str, index: i64, step: &Value, seen: &mut Seen) -> Vec<Value> {
    let step_type = step["type"].as_str().unwrap_or("");
    if QUIET_STEPS.contains(&step_type)
        || step.get("plannerResponse").is_some()
        || step.get("userInput").is_some()
        || step.get("errorMessage").is_some()
    {
        return Vec::new();
    }
    let meta_call = step.pointer("/metadata/toolCall");
    let has_payload = step.as_object().is_some_and(|o| {
        o.keys()
            .any(|k| !matches!(k.as_str(), "type" | "status" | "metadata"))
    });
    if !has_payload && meta_call.is_none() {
        return Vec::new();
    }
    let source_call = step.pointer("/systemMessage/agentMessage/sourceMetadata/tool/toolCall");
    let call = meta_call.or(source_call);
    if step_type == "CORTEX_STEP_TYPE_SYSTEM_MESSAGE" && call.is_none() {
        return Vec::new();
    }
    let (id, name) = tool_identity(call, step_type, scope, index);
    if source_call.is_some() && meta_call.is_none() && seen.dispatch_for.values().any(|d| *d == id)
    {
        // The child's received-prompt echo reuses the dispatch call id; it is
        // not the dispatch's outcome and must not close its row.
        return Vec::new();
    }
    let status = if source_call.is_some() && meta_call.is_none() {
        // A task notification reports the finished background result.
        "completed" // vocab-allow: ACP tool status
    } else {
        step_status(step)
    };
    // agy acknowledges CancelCascadeSteps for queued work but still runs it.
    // Grant only an active native step, not a dispatch already handed off.
    let cancel_index =
        (scope.is_empty() && status == "in_progress" && name != "ask_question").then_some(index);
    let status = if step_type == "CORTEX_STEP_TYPE_INVOKE_SUBAGENT"
        && status == "completed"
        && step
            .pointer("/invokeSubagent/results")
            .and_then(Value::as_array)
            .is_some_and(|r| !r.is_empty())
    {
        // DONE on a dispatch means handed off; the child's own stream closes the row.
        "in_progress"
    } else {
        status
    };
    // In MCP 2026-07-28, URL consent retries tools/call. The retry can
    // still be waiting on the external action until the server returns.
    if matches!(status, "completed" | "failed" | "cancelled")
        && let Some(elicitation) = seen.elicit_ids.remove(&id)
        && status == "completed"
        && let Some(mcp) = step.get("mcpTool")
        && mcp["userRejected"] != true
        && (mcp["resultString"].is_string() || mcp["resultUri"].is_string())
    {
        seen.completed_elicits.push(elicitation);
    }
    let (mut output, locations) = tool_output(step);
    if output.is_none() && matches!(status, "completed" | "failed" | "cancelled") {
        // Unknown payload kinds still surface their body on the final update.
        output = step.as_object().and_then(|o| {
            o.iter()
                .filter(|(k, _)| !matches!(k.as_str(), "type" | "status" | "metadata"))
                .map(|(_, v)| v.clone())
                .next()
        });
        // Give the client a readable body when no known output key exists.
        if let Some(obj) = output.as_mut().and_then(Value::as_object_mut)
            && ![
                "output",
                "stdout",
                "stderr",
                "text",
                "error",
                "exit_code",
                "exitCode",
            ]
            .iter()
            .any(|k| obj.contains_key(*k))
        {
            let rendered = Value::Object(obj.clone()).to_string();
            obj.insert("text".to_owned(), json!(rendered));
        }
    }
    let output_text = output.as_ref().map(Value::to_string).unwrap_or_default();

    let state = seen.tools.entry(id.clone()).or_default();
    state.scope = scope.to_owned();
    let first = state.status.is_empty();
    if state.input.is_none() {
        state.input = call
            .and_then(|c| c["argumentsJson"].as_str())
            .and_then(|args| serde_json::from_str::<Value>(args).ok())
            .or_else(|| step.pointer("/generic/args").cloned());
    }
    let input = state.input.clone();
    let args_title = input
        .as_ref()
        .and_then(|args| {
            args["toolSummary"]
                .as_str()
                .or_else(|| args["CommandLine"].as_str())
        })
        .map(str::to_owned);
    let render_title = step
        .pointer("/generic/result/stepRenderInfo/titleParts")
        .and_then(Value::as_array)
        .and_then(|parts| parts.first())
        .and_then(|part| part["text"].as_str())
        .map(str::to_owned)
        .or_else(|| {
            step.pointer("/systemMessage/renderInfo/title")
                .and_then(Value::as_str)
                .map(str::to_owned)
        });
    let title = args_title.or(render_title);
    let title = if scope.is_empty() {
        title
    } else {
        // Child rows carry their subagent's name so the parent view stays legible.
        let label = scope
            .strip_suffix(':')
            .and_then(|conv| seen.child_names.get(conv))
            .map(String::as_str)
            .unwrap_or("subagent");
        Some(format!(
            "{label}: {}",
            title.unwrap_or_else(|| name.clone())
        ))
    };
    let new_input = state.input.is_some() && !state.input_sent;
    let new_title = !state.titled && title.is_some();
    if !first
        && state.status == status
        && state.cancel_index == cancel_index
        && state.output == output_text
        && !new_input
        && !new_title
    {
        return Vec::new();
    }

    // vocab-allow: ACP tool update wire vocabulary
    let mut body = json!({"sessionUpdate": "tool_call_update", "toolCallId": id, "status": status});
    if cancel_index.is_some() {
        body["capabilities"] = json!({"cancel": {}});
    } else if state.cancel_index.is_some() {
        // An omitted patch would preserve the previous offer.
        body["capabilities"] = Value::Null;
    }
    state.cancel_index = cancel_index;
    if first {
        body["name"] = json!(name);
        body["kind"] = json!(tool_kind(&name, step_type));
    }
    if new_input {
        let input = state.input.clone().unwrap_or(Value::Null);
        if let Some(path) = input["Path"]
            .as_str()
            .or_else(|| input["AbsolutePath"].as_str())
        {
            body["locations"] = json!([{"path": strip_file_uri(path)}]);
        }
        body["rawInput"] = input;
        state.input_sent = true;
    }
    if new_title {
        body["title"] = json!(title.unwrap_or_default());
        state.titled = true;
    }
    if !locations.is_empty() {
        body["locations"] = json!(locations);
    }
    if scope.is_empty()
        && step_type == "CORTEX_STEP_TYPE_GENERATE_IMAGE"
        && status == "completed"
        && let Some(image) = generated_image(
            seen.daemon_dir.as_deref(),
            sid,
            &step["generateImage"]["generatedMedia"],
        )
    {
        body["content"] = json!([{"type":"content", "content":image}]);
    }
    if let Some(output) = output {
        body["rawOutput"] = output;
    }
    state.status = status.to_owned();
    state.output = output_text;
    vec![update(sid, body)]
}

// Preserve the raw receipt even when the generated file is gone. The URI often
// names a previous temporary HOME, so it cannot be the authority for a read.
fn generated_image(daemon: Option<&std::path::Path>, sid: &str, media: &Value) -> Option<Value> {
    use base64::{Engine, engine::general_purpose::STANDARD};
    const MAX_BYTES: u64 = 8 << 20;
    let bytes = if let Some(data) = media["inlineData"].as_str().filter(|s| !s.is_empty()) {
        if data.len() as u64 > MAX_BYTES.div_ceil(3) * 4 {
            return None;
        }
        STANDARD.decode(data).ok()?
    } else {
        #[cfg(not(unix))]
        return None;
        #[cfg(unix)]
        {
            use rustix::fs::{Mode, OFlags, openat};
            use std::{fs::File, io::Read, path::Path};
            let path = Path::new(media["uri"].as_str()?.strip_prefix("file://")?);
            if !path.is_absolute()
                || Path::new(sid).file_name()? != sid
                || !path.parent()?.ends_with(Path::new("brain").join(sid))
            {
                return None;
            }
            // The overlay links brain to the saved store. Below that trusted
            // directory, open exactly two components and follow no links.
            let root = File::open(daemon?.parent()?.join("brain")).ok()?;
            let flags = OFlags::RDONLY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
            let dir = openat(root, sid, flags | OFlags::DIRECTORY, Mode::empty()).ok()?;
            let name = path.file_name()?;
            let fd = openat(dir, name, flags | OFlags::NONBLOCK, Mode::empty()).ok()?;
            let file = File::from(fd);
            let meta = file.metadata().ok()?;
            if !meta.is_file() || meta.len() > MAX_BYTES {
                return None;
            }
            let mut bytes = Vec::new();
            file.take(MAX_BYTES + 1).read_to_end(&mut bytes).ok()?;
            bytes
        }
    };
    if bytes.len() as u64 > MAX_BYTES {
        return None;
    }
    let mime = if bytes.starts_with(b"\xff\xd8\xff") {
        "image/jpeg"
    } else if bytes.starts_with(b"\x89PNG\r\n\x1a\n") {
        "image/png"
    } else if bytes.starts_with(b"RIFF") && bytes.get(8..12) == Some(b"WEBP") {
        "image/webp"
    } else {
        return None;
    };
    Some(json!({"type":"image", "mimeType": mime, "data":STANDARD.encode(bytes)}))
}

fn take_user(seen: &mut Seen, step: &Value) -> Option<Value> {
    let echoed = step
        .pointer("/userInput/clientMessageId")
        .and_then(Value::as_str);
    let pos = echoed.and_then(|id| seen.pending_user.iter().position(|(have, _)| have == id));
    let (id, fallback) = if let Some(pos) = pos {
        seen.pending_user.remove(pos)?
    } else if echoed.is_none() && seen.pending_user.front()?.0 == seen.primary {
        seen.pending_user.pop_front()?
    } else {
        return None;
    };
    let mut blocks = Vec::new();
    for item in step
        .pointer("/userInput/items")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
    {
        if let Some(text) = item["text"].as_str().filter(|t| !t.is_empty()) {
            blocks.push(text_block(text));
        }
    }
    if blocks.is_empty() && !fallback.is_empty() {
        blocks.push(text_block(&fallback));
    }
    Some(json!({"sessionUpdate": "user_message", "messageId": id, "content": blocks}))
}

fn terminal_error(step: &Value) -> Option<String> {
    if step["type"].as_str() != Some("CORTEX_STEP_TYPE_ERROR_MESSAGE") {
        return None;
    }
    let effect = step.pointer("/errorMessage/effect");
    let retry = effect
        .and_then(Value::as_str)
        .is_some_and(|name| name.contains("RETRY"))
        || matches!(effect.and_then(Value::as_i64), Some(2..=4));
    if retry {
        return None;
    }
    let details = &step["errorMessage"]["error"];
    Some(
        details["userErrorMessage"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| details["shortError"].as_str().filter(|s| !s.is_empty()))
            .or_else(|| {
                details["modelErrorMessage"]
                    .as_str()
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("Agent execution failed")
            .to_owned(),
    )
}

const CONTEXT_WINDOW_SIZE: u64 = 1_048_576;

fn json_u64(v: Option<&Value>) -> Option<u64> {
    v.and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
}

/// Token counts of one or more model calls, from `metadata.modelUsage`. The
/// donor reports uncached input apart from the cache counts, and reasoning as
/// part of `outputTokens`; ACP counts cached input as part of the input.
#[derive(Default)]
struct Tokens {
    uncached: u64,
    cache_read: u64,
    cache_write: u64,
    output: u64,
    thought: u64,
}

impl Tokens {
    fn of(step: &Value) -> Option<Self> {
        let usage = step.pointer("/metadata/modelUsage")?;
        let count = |name: &str| json_u64(usage.get(name));
        let thought = count("thinkingOutputTokens").unwrap_or(0);
        let output = count("outputTokens").unwrap_or_else(|| {
            count("responseOutputTokens")
                .unwrap_or(0)
                .saturating_add(thought)
        });
        let call = Self {
            uncached: count("inputTokens").unwrap_or(0),
            cache_read: count("cacheReadTokens").unwrap_or(0),
            cache_write: count("cacheWriteTokens").unwrap_or(0),
            output,
            thought: thought.min(output),
        };
        (call.total() > 0).then_some(call)
    }

    fn add(&mut self, call: &Self) {
        self.uncached = self.uncached.saturating_add(call.uncached);
        self.cache_read = self.cache_read.saturating_add(call.cache_read);
        self.cache_write = self.cache_write.saturating_add(call.cache_write);
        self.output = self.output.saturating_add(call.output);
        self.thought = self.thought.saturating_add(call.thought);
    }

    fn input(&self) -> u64 {
        self.uncached
            .saturating_add(self.cache_read)
            .saturating_add(self.cache_write)
    }

    fn total(&self) -> u64 {
        self.input().saturating_add(self.output)
    }

    fn counts(&self) -> Value {
        json!({
            "inputTokens": self.input(),
            "outputTokens": self.output,
            "totalTokens": self.total(),
            "cachedReadTokens": self.cache_read,
            "cachedWriteTokens": self.cache_write,
            "thoughtTokens": self.thought,
        })
    }
}

/// Replay historical steps on `session/resume` with `replayFrom`, ending with `replay_complete`.
pub(super) fn replay_steps(
    sid: &str,
    steps: &[Value],
    rewind: bool,
    daemon_dir: Option<&std::path::Path>,
) -> Vec<Value> {
    let mut out = Vec::new();
    let mut seen = Seen {
        daemon_dir: daemon_dir.map(ToOwned::to_owned),
        ..Default::default()
    };
    for (idx, step) in steps.iter().enumerate() {
        let index = idx as i64;
        if step["type"].as_str() == Some("CORTEX_STEP_TYPE_USER_INPUT") {
            let mid = step
                .pointer("/userInput/clientMessageId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("u{index}"));
            let mut blocks = Vec::new();
            for item in step
                .pointer("/userInput/items")
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
            {
                if let Some(t) = item["text"].as_str().filter(|t| !t.is_empty()) {
                    blocks.push(text_block(t));
                }
            }
            if !blocks.is_empty() {
                out.push(update(
                    sid,
                    json!({
                        "sessionUpdate": "user_message",
                        "messageId": mid,
                        "content": blocks,
                    }),
                ));
            }
            continue;
        }
        if let Some(thought) = step["plannerResponse"]["thinking"]
            .as_str()
            .filter(|t| !t.is_empty())
        {
            out.push(update(
                sid,
                json!({
                    "sessionUpdate": "agent_thought_chunk",
                    "messageId": format!("th{index}"),
                    "content": text_block(thought),
                }),
            ));
        }
        if let Some(text) = step["plannerResponse"]["response"]
            .as_str()
            .filter(|t| !t.is_empty())
        {
            let mid = step["plannerResponse"]["messageId"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
                .unwrap_or_else(|| format!("a{index}"));
            out.push(update(
                sid,
                json!({
                    "sessionUpdate": "agent_message_chunk",
                    "messageId": mid.clone(),
                    "content": text_block(text),
                }),
            ));
            let mut cursor_caps = json!({"fork": {}});
            if rewind {
                cursor_caps["rewind"] = json!({});
            }
            out.push(update(
                sid,
                json!({
                    "sessionUpdate": "cursor_update",
                    "cursorId": index.to_string(),
                    "capabilities": cursor_caps,
                    "anchor": {
                        "type": "agent_message",
                        "messageId": mid,
                        "position": "after",
                    },
                }),
            ));
            continue;
        }
        for mut row in tool_updates(sid, "", index, step, &mut seen) {
            if let Some(obj) = row
                .pointer_mut("/params/update")
                .and_then(Value::as_object_mut)
            {
                obj.remove("capabilities");
            }
            out.push(row);
        }
    }
    out.push(update(sid, crate::acp::replay_complete()));
    out
}

/// `quota/status` groups/buckets -> ACP quota pools (with unique poolId/meterId keys).
pub(super) fn quota(result: &Value) -> Value {
    let mut pools = Vec::new();
    let mut used_pool_ids = HashSet::new();
    for (g_idx, group) in result
        .pointer("/response/groups")
        .and_then(|g| g.as_array())
        .into_iter()
        .flatten()
        .enumerate()
    {
        let label = group["displayName"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or("Plan");
        let base_pool_id = group["groupId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(label);
        let pool_id = if used_pool_ids.insert(base_pool_id.to_owned()) {
            base_pool_id.to_owned()
        } else {
            let candidate = format!("{base_pool_id}-{g_idx}");
            used_pool_ids.insert(candidate.clone());
            candidate
        };
        let mut meters = Vec::new();
        let mut used_meter_ids = HashSet::new();
        for (b_idx, bucket) in group["buckets"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
        {
            let raw_id = bucket["bucketId"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| bucket["window"].as_str().filter(|s| !s.is_empty()))
                .unwrap_or("usage");
            let id = if used_meter_ids.insert(raw_id.to_owned()) {
                raw_id.to_owned()
            } else {
                let candidate = format!("{raw_id}-{b_idx}");
                used_meter_ids.insert(candidate.clone());
                candidate
            };
            let meter_label = bucket["displayName"]
                .as_str()
                .filter(|s| !s.is_empty())
                .or_else(|| bucket["window"].as_str().filter(|s| !s.is_empty()))
                .unwrap_or(&id);
            let mut meter = json!({"meterId": id, "label": meter_label});
            if let Some(frac) = bucket["remainingFraction"].as_f64() {
                let clamped = frac.clamp(0.0, 1.0);
                meter["usedPercent"] = json!((((1.0 - clamped) * 10_000.0).round()) / 100.0);
            } else if bucket["resetTime"].as_str().is_some_and(|s| !s.is_empty()) {
                meter["usedPercent"] = json!(100.0);
            }
            if let Some(resets_at) = bucket["resetTime"].as_str().filter(|s| !s.is_empty()) {
                meter["resetsAt"] = json!(resets_at);
            }
            meters.push(meter);
        }
        pools.push(json!({"poolId": pool_id, "label": label, "meters": meters}));
    }
    json!({"pools": pools})
}

fn update(sid: &str, body: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": body}})
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(status: &str, fully_idle: bool, steps: Value) -> Value {
        json!({
            "update": {
                "status": status,
                "fullyIdle": fully_idle,
                "mainTrajectoryUpdate": {"stepsUpdate": {"steps": steps}},
            }
        })
    }

    fn child_frame(conv: &str, status: &str, steps: Value) -> Value {
        json!({
            "update": {
                "conversationId": conv,
                "trajectoryId": "traj-child",
                "status": status,
                "mainTrajectoryUpdate": {"stepsUpdate": {"steps": steps}},
            }
        })
    }

    fn dispatch_step(conv: &str) -> Value {
        json!({
            "type": "CORTEX_STEP_TYPE_INVOKE_SUBAGENT",
            "status": "CORTEX_STEP_STATUS_DONE",
            "metadata": {"toolCall": {"id": "call_dispatch", "name": "invoke_subagent"}},
            "invokeSubagent": {
                "subagents": [{"typeName": "researcher", "role": "coder"}],
                "results": [{"conversationId": conv}],
            },
        })
    }

    #[test]
    fn dispatch_publishes_the_child_once_and_announces_it() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        let out = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([dispatch_step("conv-1")]),
            ),
            &mut seen,
        );
        assert_eq!(seen.new_children, vec!["conv-1"]);
        let announce = child_announcement("s", "conv-1", &seen);
        assert_eq!(
            announce["params"]["update"]["sessionUpdate"],
            "subagent_update"
        );
        assert_eq!(announce["params"]["update"]["sessionId"], "conv-1");
        assert_eq!(announce["params"]["update"]["title"], "researcher");
        assert!(
            out.iter()
                .any(|u| u["params"]["update"]["toolCallId"] == "call_dispatch")
        );
        seen.new_children.clear();
        reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([dispatch_step("conv-1")]),
            ),
            &mut seen,
        );
        assert!(seen.new_children.is_empty());
    }

    #[test]
    fn child_rows_land_on_the_parent_and_never_touch_its_lifecycle() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([dispatch_step("conv-1")]),
            ),
            &mut seen,
        );
        let step = json!({
            "type": "CORTEX_STEP_TYPE_RUN_COMMAND",
            "status": "CORTEX_STEP_STATUS_DONE",
            "runCommand": {"commandLine": "echo CHILD", "exitCode": 0, "combinedOutput": {"full": "CHILD"}},
        });
        let out = reactive_child(
            "s",
            &child_frame("conv-1", "CASCADE_RUN_STATUS_IDLE", json!([step.clone()])),
            &mut seen,
        );
        assert_eq!(out.len(), 1);
        let u = &out[0]["params"]["update"];
        assert_eq!(out[0]["params"]["sessionId"], "s");
        // No donor call id: the fallback stays namespaced to the child.
        assert_eq!(u["toolCallId"], "tconv-1:0");
        assert_eq!(u["title"], "researcher: run_command");
        assert_eq!(u["status"], "completed");
        assert!(!seen.settled());
        // Child planner text never reaches the parent's reply.
        let talk = reactive_child(
            "s",
            &child_frame(
                "conv-1",
                "CASCADE_RUN_STATUS_RUNNING",
                json!([{"plannerResponse": {"response": "child thinking"}}]),
            ),
            &mut seen,
        );
        assert!(talk.is_empty());
    }

    #[test]
    fn dispatch_stays_open_until_the_child_settles() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        let out = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([dispatch_step("conv-1")]),
            ),
            &mut seen,
        );
        let dispatch = out
            .iter()
            .find(|u| u["params"]["update"]["toolCallId"] == "call_dispatch")
            .unwrap();
        assert_eq!(dispatch["params"]["update"]["status"], "in_progress");
        let step = json!({
            "type": "CORTEX_STEP_TYPE_RUN_COMMAND",
            "status": "CORTEX_STEP_STATUS_RUNNING",
            "metadata": {"toolCall": {"id": "call_child_cmd", "name": "run_command"}},
            "runCommand": {"commandLine": "sleep 6"},
        });
        reactive_child(
            "s",
            &child_frame("conv-1", "CASCADE_RUN_STATUS_RUNNING", json!([step])),
            &mut seen,
        );
        let settled = child_settled("s", "conv-1", &mut seen);
        let by_id = |id: &str| {
            settled
                .iter()
                .find(|u| u["params"]["update"]["toolCallId"] == id)
                .unwrap()["params"]["update"]["status"]
                .clone()
        };
        assert_eq!(by_id("call_child_cmd"), "completed");
        assert_eq!(by_id("call_dispatch"), "completed");
        assert!(!seen.settled());
    }

    #[test]
    fn child_prompt_echo_does_not_close_the_dispatch_row() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([dispatch_step("conv-1")]),
            ),
            &mut seen,
        );
        // The child's received-prompt notification reuses the dispatch call id.
        let echo = json!({
            "type": "CORTEX_STEP_TYPE_SYSTEM_MESSAGE",
            "status": "CORTEX_STEP_STATUS_DONE",
            "systemMessage": {
                "eventType": "agent_message",
                "agentMessage": {
                    "content": "task prompt",
                    "sourceMetadata": {"tool": {"toolCall": {"id": "call_dispatch", "name": "send_message"}}},
                },
            },
        });
        let out = reactive_child(
            "s",
            &child_frame("conv-1", "CASCADE_RUN_STATUS_RUNNING", json!([echo])),
            &mut seen,
        );
        assert!(out.is_empty());
        assert_eq!(seen.tools["call_dispatch"].status, "in_progress");
    }

    #[test]
    fn child_error_fails_the_dispatch_row() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([dispatch_step("conv-2")]),
            ),
            &mut seen,
        );
        let bad = json!({
            "type": "CORTEX_STEP_TYPE_ERROR_MESSAGE",
            "status": "CORTEX_STEP_STATUS_DONE",
            "errorMessage": {"error": {"userErrorMessage": "child exploded"}},
        });
        reactive_child(
            "s",
            &child_frame("conv-2", "CASCADE_RUN_STATUS_IDLE", json!([bad])),
            &mut seen,
        );
        let settled = child_settled("s", "conv-2", &mut seen);
        let dispatch = settled
            .iter()
            .find(|u| u["params"]["update"]["toolCallId"] == "call_dispatch")
            .unwrap();
        assert_eq!(dispatch["params"]["update"]["status"], "failed");
        assert_eq!(
            dispatch["params"]["update"]["rawOutput"]["error"],
            "child exploded"
        );
    }

    #[test]
    fn question_park_queues_a_cancel_answer() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        let parked = json!({
            "type": "CORTEX_STEP_TYPE_GENERIC",
            "status": "CORTEX_STEP_STATUS_WAITING",
            "metadata": {"toolCall": {"id": "call_q", "name": "ask_question"}},
            "generic": {"args": {"Questions": "[{\"question\":\"color?\"}]"}},
            "requestedInteraction": {"askQuestion": {"questions": [{"question": "color?", "options": [{"id": "r", "text": "red"}]}]}},
        });
        let mut f = frame("CASCADE_RUN_STATUS_RUNNING", false, json!([parked]));
        f["update"]["trajectoryId"] = json!("traj-main");
        reactive("s", &f, &mut seen);
        assert_eq!(seen.interactions.len(), 1);
        let answer = super::super::lifecycle::answer(&seen.interactions[0], &Value::Null);
        assert_eq!(answer["interaction"]["askQuestion"]["cancelled"], true);
        assert!(seen.blocked);
    }

    #[test]
    fn elicitation_park_carries_the_full_payload_and_answers_round_trip() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        let parked = json!({
            "type": "CORTEX_STEP_TYPE_GENERIC",
            "status": "CORTEX_STEP_STATUS_WAITING",
            "metadata": {"toolCall": {"id": "call_e", "name": "call_mcp_tool"}},
            "generic": {"args": {"ServerName": "fixture"}},
            "requestedInteraction": {"elicitation": {
                "serverName": "fixture",
                "mode": "form",
                "message": "Which account?",
                "requestedSchemaJson": "{\"type\":\"object\",\"properties\":{\"account\":{\"type\":\"string\"}}}",
            }},
        });
        let mut f = frame("CASCADE_RUN_STATUS_RUNNING", false, json!([parked]));
        f["update"]["trajectoryId"] = json!("traj-main");
        reactive("s", &f, &mut seen);
        let pending = &seen.interactions[0];
        assert_eq!(pending.kind, "elicitation");
        assert_eq!(pending.message.as_deref(), Some("Which account?"));
        assert_eq!(
            pending.schema.as_ref().unwrap()["properties"]["account"]["type"],
            "string"
        );
        assert!(pending.url.is_none());
        let text = elicitation_text(pending);
        assert!(text.contains("Which account?"));
        assert!(text.contains("account"));
        // The client's accept goes back with the content as JSON text.
        let answer = super::super::lifecycle::answer(
            pending,
            &json!({"action":"accept","content":{"account":"main"}}),
        );
        assert_eq!(answer["interaction"]["elicitation"]["action"], "accept");
        let content: Value = serde_json::from_str(
            answer["interaction"]["elicitation"]["contentJson"]
                .as_str()
                .unwrap(),
        )
        .unwrap();
        assert_eq!(content["account"], "main");
        // The legacy text option answers cancel with no content.
        let legacy = super::super::lifecycle::answer(pending, &Value::Null);
        assert_eq!(legacy["interaction"]["elicitation"]["action"], "cancel");
        assert!(
            legacy["interaction"]["elicitation"]
                .get("contentJson")
                .is_none()
        );
    }

    #[test]
    fn permission_park_surfaces_once_and_queues_the_allow_once_answer() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        let parked = json!({
            "type": "CORTEX_STEP_TYPE_GENERIC",
            "status": "CORTEX_STEP_STATUS_WAITING",
            "metadata": {"toolCall": {"id": "call_w", "name": "write_file", "argumentsJson": "{\"Path\":\"/w/f\"}"}},
            "generic": {"args": {"Path": "/w/f"}},
            "requestedInteraction": {"permission": {"resource": {"action": "write", "target": "/w/f"}}},
        });
        let mut f = frame("CASCADE_RUN_STATUS_RUNNING", false, json!([parked.clone()]));
        f["update"]["trajectoryId"] = json!("traj-main");
        let out = reactive("s", &f, &mut seen);
        let states: Vec<&Value> = out
            .iter()
            .map(|u| &u["params"]["update"])
            .filter(|u| u["sessionUpdate"] == "state_update")
            .collect();
        assert_eq!(states.len(), 1);
        assert_eq!(states[0]["state"], "requires_action");
        assert!(seen.blocked);
        assert_eq!(seen.interactions.len(), 1);
        let answer = super::super::lifecycle::answer(
            &seen.interactions[0],
            &crate::acp::permission(Some("allow")),
        );
        assert_eq!(answer["cascadeId"], "s");
        assert_eq!(answer["interaction"]["trajectoryId"], "traj-main");
        assert_eq!(answer["interaction"]["stepIndex"], 0);
        assert_eq!(answer["interaction"]["permission"]["allow"], true);
        assert_eq!(
            answer["interaction"]["permission"]["scope"],
            "PERMISSION_SCOPE_ONCE"
        );
        seen.interactions.clear();
        let again = reactive("s", &f, &mut seen);
        assert!(
            again
                .iter()
                .all(|u| u["params"]["update"]["sessionUpdate"] != "state_update")
        );
        assert!(seen.interactions.is_empty());
    }

    #[test]
    fn child_park_answers_the_child_conversation_without_parent_action_state() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        let parked = json!({
            "type": "CORTEX_STEP_TYPE_MCP_TOOL",
            "status": "CORTEX_STEP_STATUS_WAITING",
            "metadata": {"toolCall": {"id": "call_m", "name": "call_mcp_tool"}},
            "mcpTool": {"serverName": "fixture"},
            "requestedInteraction": {"mcp": {}},
        });
        let out = reactive_child(
            "s",
            &child_frame("conv-9", "CASCADE_RUN_STATUS_RUNNING", json!([parked])),
            &mut seen,
        );
        assert!(
            out.iter()
                .all(|u| u["params"]["update"]["sessionUpdate"] != "state_update")
        );
        assert!(!seen.blocked);
        assert_eq!(seen.interactions.len(), 1);
        let answer = super::super::lifecycle::answer(
            &seen.interactions[0],
            &crate::acp::permission(Some("allow")),
        );
        assert_eq!(answer["cascadeId"], "conv-9");
        assert_eq!(answer["interaction"]["mcp"]["confirm"], true);
    }

    #[test]
    fn unknown_payload_final_update_gains_a_readable_text_key() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "go".into(), false);
        let step = json!({
            "type": "CORTEX_STEP_TYPE_TELEPORT_WIDGET",
            "status": "CORTEX_STEP_STATUS_DONE",
            "teleportWidget": {"query": "otters", "matches": 3},
        });
        let out = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([step])),
            &mut seen,
        );
        let u = &out[0]["params"]["update"];
        assert_eq!(u["toolCallId"], "t0");
        assert_eq!(u["kind"], "other");
        assert!(u["rawOutput"]["text"].as_str().unwrap().contains("otters"));
        assert_eq!(u["rawOutput"]["query"], "otters");
    }

    #[test]
    fn planner_text_is_forwarded_once_and_completion_closes_the_prompt() {
        let mut seen = Seen::default();
        seen.admit("user-1".into(), "hi".into(), false);
        let first = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([{"plannerResponse": {"response": "A1_"}}]),
            ),
            &mut seen,
        );
        assert_eq!(first.len(), 1);
        assert_eq!(first[0]["params"]["update"]["content"]["text"], "A1_");
        assert_eq!(first[0]["params"]["update"]["messageId"], "a0");

        let grown = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([{"plannerResponse": {"response": "A1_NATIVE_OK"}}]),
            ),
            &mut seen,
        );
        assert_eq!(grown.len(), 1);
        assert_eq!(grown[0]["params"]["update"]["content"]["text"], "NATIVE_OK");

        let repeated = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([{"plannerResponse": {"response": "A1_NATIVE_OK"}}]),
            ),
            &mut seen,
        );
        assert!(repeated.is_empty());

        let done = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])),
            &mut seen,
        );
        assert_eq!(done.len(), 1);
        assert_eq!(done[0]["params"]["update"]["stopReason"], "end_turn");

        let again = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])),
            &mut seen,
        );
        assert!(again.is_empty());
    }

    #[test]
    fn a_quiet_frame_before_any_text_does_not_close_the_prompt() {
        let mut seen = Seen::default();
        let quiet = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])),
            &mut seen,
        );
        assert!(quiet.is_empty());
    }

    #[test]
    fn user_step_echoes_the_admitted_id_and_an_error_ends_idle() {
        let mut seen = Seen::default();
        seen.admit("mid".into(), "prompt".into(), false);
        let frame = json!({
            "update": {
                "status": "CASCADE_RUN_STATUS_IDLE",
                "fullyIdle": true,
                "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [0, 1], "steps": [
                    {"type": "CORTEX_STEP_TYPE_USER_INPUT", "userInput": {"clientMessageId": "mid", "items": [{"text": "prompt"}]}},
                    {"type": "CORTEX_STEP_TYPE_ERROR_MESSAGE", "errorMessage": {"effect": "ERROR_EFFECT_TERMINAL", "error": {"userErrorMessage": "plan model not specified"}}},
                ]}},
            }
        });
        let out = reactive("s", &frame, &mut seen);
        assert_eq!(out[0]["params"]["update"]["sessionUpdate"], "user_message");
        assert_eq!(out[0]["params"]["update"]["messageId"], "mid");
        assert_eq!(out[1]["params"]["update"]["stopReason"], "error");
        assert_eq!(
            out[1]["params"]["update"]["error"]["message"],
            "plan model not specified"
        );
    }

    #[test]
    fn cancel_flag_closes_idle_as_cancelled() {
        let mut seen = Seen::default();
        seen.admit("mid".into(), "count".into(), false);
        assert!(seen.request_cancel());
        let out = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])),
            &mut seen,
        );
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["params"]["update"]["stopReason"], "cancelled");
        assert!(!seen.request_cancel());
    }

    fn command_step(status: &str, payload: Value) -> Value {
        let mut step = json!({
            "type": "CORTEX_STEP_TYPE_GENERIC",
            "status": status,
            "metadata": {"toolCall": {
                "id": "call_1",
                "name": "run_command",
                "argumentsJson": "{\"CommandLine\":\"echo OBS_FG_71\",\"toolSummary\":\"Echo OBS_FG_71\"}",
            }},
        });
        for (key, value) in payload.as_object().unwrap() {
            step[key] = value.clone();
        }
        step
    }

    #[test]
    fn command_steps_upsert_one_row_through_the_lifecycle() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "run it".into(), false);
        let pending = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([command_step(
                    "CORTEX_STEP_STATUS_PENDING",
                    json!({"generic": {"args": {"CommandLine": "echo OBS_FG_71", "toolSummary": "Echo OBS_FG_71"}}})
                ),]),
            ),
            &mut seen,
        );
        assert_eq!(pending.len(), 1);
        let u = &pending[0]["params"]["update"];
        assert_eq!(u["sessionUpdate"], "tool_call_update");
        assert_eq!(u["toolCallId"], "call_1");
        assert_eq!(u["name"], "run_command");
        assert_eq!(u["kind"], "execute");
        assert_eq!(u["status"], "pending");
        assert_eq!(u["title"], "Echo OBS_FG_71");
        assert_eq!(u["rawInput"]["CommandLine"], "echo OBS_FG_71");

        let running = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([command_step(
                    "CORTEX_STEP_STATUS_RUNNING",
                    json!({"generic": {"result": {"stepRenderInfo": {"contentBlocks": [{"terminal": {"output": "OBS_FG_71\r\n"}}]}}} })
                ),]),
            ),
            &mut seen,
        );
        assert_eq!(running.len(), 1);
        let u = &running[0]["params"]["update"];
        assert_eq!(u["toolCallId"], "call_1");
        assert_eq!(u["status"], "in_progress");
        assert_eq!(u["rawOutput"]["output"], "OBS_FG_71\r\n");

        let mut done_step = command_step(
            "CORTEX_STEP_STATUS_DONE",
            json!({"runCommand": {
                "commandLine": "echo OBS_FG_71", "cwd": "/work", "exitCode": 0,
                "combinedOutput": {"full": "OBS_FG_71\r\n"},
            }}),
        );
        done_step["type"] = json!("CORTEX_STEP_TYPE_RUN_COMMAND");
        let done = reactive(
            "s",
            &frame(
                "CASCADE_RUN_STATUS_RUNNING",
                false,
                json!([done_step.clone()]),
            ),
            &mut seen,
        );
        assert_eq!(done.len(), 1);
        let u = &done[0]["params"]["update"];
        assert_eq!(u["status"], "completed");
        assert_eq!(u["rawOutput"]["exitCode"], 0);

        let repeated = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([done_step])),
            &mut seen,
        );
        assert!(repeated.is_empty());
    }

    #[test]
    fn background_notification_completes_the_original_row_after_idle() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "sleep".into(), false);
        let mut pending_step = command_step(
            "CORTEX_STEP_STATUS_RUNNING",
            json!({"generic": {"args": {"CommandLine": "sleep 8; echo OBS_BG_71"}}}),
        );
        pending_step["metadata"]["toolCall"]["id"] = json!("call_B");
        pending_step["metadata"]["toolCall"]["argumentsJson"] =
            json!("{\"CommandLine\":\"sleep 8; echo OBS_BG_71\"}");
        reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([pending_step])),
            &mut seen,
        );
        let settled = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])),
            &mut seen,
        );
        assert_eq!(
            settled.last().unwrap()["params"]["update"]["stopReason"],
            "end_turn"
        );

        let restart_banner = json!({
            "type": "CORTEX_STEP_TYPE_SYSTEM_MESSAGE",
            "status": "CORTEX_STEP_STATUS_DONE",
            "systemMessage": {
                "message": "[Notice] All your subagents and background tasks have been stopped due to server restart.",
                "renderInfo": {"title": "System Message"},
            },
        });
        assert!(
            reactive(
                "s",
                &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([restart_banner])),
                &mut seen,
            )
            .is_empty()
        );

        let notification = json!({
            "type": "CORTEX_STEP_TYPE_SYSTEM_MESSAGE",
            "status": "CORTEX_STEP_STATUS_DONE",
            "systemMessage": {
                "message": "Task finished",
                "eventType": "task_notification",
                "renderInfo": {"title": "Sleep and echo OBS_BG_71 finished", "contentBlocks": [{"terminal": {"output": "OBS_BG_71\r\n", "exitCode": 0}}]},
                "agentMessage": {"sourceMetadata": {"tool": {"toolCall": {"id": "call_B", "name": "run_command"}}}},
            },
        });
        let out = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([notification])),
            &mut seen,
        );
        assert_eq!(out.len(), 1);
        let u = &out[0]["params"]["update"];
        assert_eq!(u["sessionUpdate"], "tool_call_update");
        assert_eq!(u["toolCallId"], "call_B");
        assert_eq!(u["status"], "completed");
        assert_eq!(u["rawOutput"]["output"], "OBS_BG_71\r\n");
    }

    #[test]
    fn write_and_read_steps_surface_paths_and_payloads() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "write".into(), false);
        let write = json!({
            "type": "CORTEX_STEP_TYPE_CODE_ACTION",
            "status": "CORTEX_STEP_STATUS_DONE",
            "metadata": {"toolCall": {"id": "call_W", "name": "write_file", "argumentsJson": "{\"Path\":\"/work/obs.txt\",\"Content\":\"OBS_WRITE_71\"}"}},
            "codeAction": {
                "actionSpec": {"createFile": {"path": {"absoluteUri": "file:///work/obs.txt"}}},
                "actionResult": {"edit": {"absoluteUri": "file:///work/obs.txt", "diff": {"unifiedDiff": {"lines": [{"text": "OBS_WRITE_71", "type": "UNIFIED_DIFF_LINE_TYPE_INSERT"}]}}}},
            },
        });
        let read = json!({
            "type": "CORTEX_STEP_TYPE_VIEW_FILE",
            "status": "CORTEX_STEP_STATUS_DONE",
            "metadata": {"toolCall": {"id": "call_R", "name": "read_file", "argumentsJson": "{\"Path\":\"/work/obs.txt\"}"}},
            "viewFile": {"absolutePathUri": "file:///work/obs.txt", "content": "1: OBS_WRITE_71"},
        });
        let out = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([write, read])),
            &mut seen,
        );
        assert_eq!(out.len(), 2);
        let w = &out[0]["params"]["update"];
        assert_eq!(w["kind"], "edit");
        assert_eq!(w["locations"][0]["path"], "/work/obs.txt");
        assert_eq!(w["rawOutput"]["output"], "+OBS_WRITE_71\n");
        let r = &out[1]["params"]["update"];
        assert_eq!(r["kind"], "read");
        assert_eq!(r["rawOutput"]["output"], "1: OBS_WRITE_71");
    }

    #[test]
    fn unknown_execution_steps_still_surface() {
        let mut seen = Seen::default();
        seen.admit("u".into(), "mcp".into(), false);
        let step = json!({
            "type": "CORTEX_STEP_TYPE_MCP_TOOL",
            "status": "CORTEX_STEP_STATUS_RUNNING",
            "mcpTool": {"serverName": "tui", "toolName": "snapshot"},
        });
        let out = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([step])),
            &mut seen,
        );
        assert_eq!(out.len(), 1);
        let u = &out[0]["params"]["update"];
        assert_eq!(u["toolCallId"], "t0");
        assert_eq!(u["name"], "mcp_tool");
        assert_eq!(u["kind"], "other");
        assert_eq!(u["status"], "in_progress");
    }
}
