//! ACPv2 adapter for a single MSP stdio host. Host commands have their own
//! UUIDs; neither a provider call id nor a client RPC id is a task id.
mod account;
mod cancel;
mod lifecycle;
mod login;
mod project;
mod queue;
mod receipts;
mod session_info;
mod setup;
mod updates;

use crate::steering::{STEERING, STEERING_VERSION};
use agent_client_protocol::v2::schema::{AuthStatusResponse, AuthStatusUpdateNotification};
use serde_json::{Value, json};
use std::{collections::HashMap, io, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    process::Command,
    time::{Instant, timeout},
};

enum Out {
    Client(Value),
    Host(Value),
}

fn command() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn result(id: Value, body: Value) -> Out {
    Out::Client(crate::acp::result(id, body))
}

fn error(id: Value, code: i64, msg: &str) -> Out {
    Out::Client(crate::acp::error(id, code, msg))
}

fn missing(id: Value, sid: &str) -> Out {
    Out::Client(crate::acp::missing(id, sid, "Session not found"))
}

fn update(sid: &str, body: Value) -> Out {
    Out::Client(crate::acp::update(sid, body))
}

fn host(method: &str, params: Value) -> Out {
    let id = params["commandId"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(command);
    Out::Host(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
}

#[derive(Default)]
struct SetupPlan {
    from_new: bool,
    desired_model: Option<String>,
    desired_effort: Option<String>,
    desired_mode: Option<String>,
    apply_mode_after_load: bool,
    has_mcp: bool,
    pending_roots: Option<Vec<Value>>,
    replay: bool,
    deferred_updates: Vec<Out>,
    release_prompts: bool,
}

impl SetupPlan {
    fn has_post_load_options(&self) -> bool {
        self.desired_model.is_some()
            || self.desired_effort.is_some()
            || (self.apply_mode_after_load && self.desired_mode.is_some())
    }
}

enum Pending {
    Init,
    HookDeclare(Value),
    IgnoreRead,
    New(SetupPlan),
    Models(Value, Option<String>, SetupPlan),
    SetupModel {
        sid: String,
        model: String,
        plan: SetupPlan,
    },
    SetupEffort {
        sid: String,
        level: String,
        tier: String,
        plan: SetupPlan,
    },
    SetupMode {
        sid: String,
        mode: String,
        plan: SetupPlan,
    },
    SetupSkills {
        sid: String,
        plan: SetupPlan,
    },
    RefreshSkills(String),
    Select(String, String),
    Prompt(String, queue::Submission),
    Steer(String, queue::Submission, String),
    Effort(String, String, String),
    Fit(String, String),
    Auth,
    Login,
    Logout,
    Mode(String),
    QuotaSeed,
    Quota,
    List,
    Status(String),
    Preview(String),
    EffortPage {
        sid: String,
        model: String,
        cursor: Option<String>,
        mode: Option<String>,
    },
    Options {
        model: Option<String>,
        standing: Option<String>,
        mode: Option<String>,
    },
    Resume(String, Option<Vec<Value>>, SetupPlan),
    Fork(SetupPlan),
    Compact(String),
    Recap(String, String),
    Roster(String),
    Rename(String),
    Close(String),
}

// A manual compaction has no MSP turnId. Its items can name the
// previous request, which is not the target of a stop or steering request.
#[derive(Default)]
enum Work {
    #[default]
    Ready,
    Starting {
        cancel: bool,
        early: Vec<Value>,
    },
    Running(String),
    Compact,
}

impl Work {
    fn active_id(&self) -> Option<&str> {
        match self {
            Self::Running(id) => Some(id),
            _ => None,
        }
    }

    fn cancel(&mut self, sid: &str) -> Option<Out> {
        let mut params = json!({"commandId":command(),"sessionId":sid});
        match self {
            Self::Ready => return None,
            Self::Starting { cancel, .. } => {
                *cancel = true;
                return None;
            }
            Self::Running(id) => params["turnId"] = json!(id),
            Self::Compact => {}
        }
        // vocab-allow: MSP method name
        Some(host("turn/interrupt", params))
    }
}

fn compact_noop(sid: &str, result: &Value) -> [Out; 2] {
    let reason = result["reason"].as_str().unwrap_or("Nothing to compact");
    [
        update(
            sid,
            json!({"sessionUpdate":"agent_message","messageId":command(),
            "content":[{"type":"text","text":reason}]}),
        ),
        update(
            sid,
            // vocab-allow: ACP state_update wire value
            json!({"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}),
        ),
    ]
}

pub(super) fn compact_instructions(content: &Value, experimental: bool) -> Option<Option<String>> {
    let blocks = content.as_array().filter(|blocks| blocks.len() == 1)?;
    if blocks[0]["type"] != "text" {
        return None;
    }
    let text = blocks[0]["text"].as_str()?.trim();
    if text == "/compact" {
        return Some(None);
    }
    if experimental
        && let Some(rest) = text.strip_prefix("/compact")
        && rest.starts_with(char::is_whitespace)
    {
        let guidance = rest.trim();
        return Some((!guidance.is_empty()).then(|| guidance.to_owned()));
    }
    None
}

fn base_commands(experimental: bool) -> Vec<Value> {
    let mut compact = json!({
        "type": "command",
        "name": "compact",
        "description": "Compact the conversation context"
    });
    if experimental {
        compact["input"] = json!({
            "type": "text",
            "hint": "Optional summary guidance"
        });
    }
    vec![compact]
}

fn merge_skill_commands(mut commands: Vec<Value>, skills: &Value) -> Vec<Value> {
    let mut seen: std::collections::HashSet<String> = commands
        .iter()
        .filter_map(|c| c["name"].as_str().map(str::to_owned))
        .collect();
    for entry in skills["skills"].as_array().into_iter().flatten() {
        let Some(selector) = entry["selector"]
            .as_str()
            .filter(|s| !s.is_empty() && !s.chars().any(char::is_whitespace))
        else {
            continue;
        };
        if !seen.insert(selector.to_owned()) {
            continue;
        }
        let desc = entry["description"]
            .as_str()
            .filter(|d| !d.is_empty())
            .or_else(|| entry["displayName"].as_str())
            .unwrap_or(selector);
        commands.push(json!({
            "type": "skill",
            "name": selector,
            "description": desc
        }));
    }
    commands
}

fn is_overlapping_workspace_tool(tool: &str) -> bool {
    matches!(
        tool,
        "shell"
            | "bash"
            | "bash_input"
            | "read_file"
            | "search"
            | "write_file"
            | "edit_file"
            | "web_fetch"
            | "web_search"
            | "monitor"
            | "work_stop"
            | "work_list"
            | "read_memory"
            | "add_memory"
            | "edit_memory"
            | "cron_create"
            | "cron_delete"
            | "cron_list"
            | "get_goal"
            | "create_goal"
            | "update_goal"
            | "report_progress"
            | "workflow"
            | "subagent_spawn"
            | "subagent_status"
            | "subagent_send_message"
            | "subagent_wait"
            | "subagent_read_result"
            | "subagent_cancel"
    )
}

#[derive(Default)]
struct Session {
    bound: bool,
    configuring: usize,
    has_mcp: bool,
    pending_roots: Option<Vec<Value>>,
    asks: Vec<Value>,
    deferred_release: Option<Value>,
    options: Value,
    commands: Value,
    title: Option<String>,
    /// The host's `model/list` for this session, and its standing effort tier.
    catalog: Value,
    standing: Option<String>,
    /// The host's effective approval mode, where it reports one.
    mode: Option<String>,
    work: Work,
    held: std::collections::VecDeque<(queue::Submission, Vec<Value>)>,
    message_id: Option<String>,
    tokens: account::Tokens,
    updates: updates::Updates,
    fork_points: std::collections::HashSet<String>,
    receipts: receipts::Receipts,
}

impl Session {
    /// Rebuild selectors for `model`.
    fn reselect(&mut self, model: &str) {
        self.options = setup::models(
            &json!({"modelId":model}),
            &self.catalog,
            self.standing.as_deref(),
            self.mode.as_deref(),
        );
    }
}

fn selector<'a>(options: &'a Value, config: &str) -> Option<&'a Value> {
    options.as_array()?.iter().find(|o| o["configId"] == config)
}

fn current<'a>(options: &'a Value, config: &str) -> Option<&'a str> {
    selector(options, config)?["currentValue"].as_str()
}

fn current_model(options: &Value) -> &str {
    current(options, "model").unwrap_or_default()
}

fn offers(options: &Value, config: &str, value: &str) -> bool {
    selector(options, config)
        .and_then(|o| o["options"].as_array())
        .is_some_and(|a| a.iter().any(|o| o["value"] == value))
}

fn config_update(sid: &str, options: &Value) -> Out {
    update(
        sid,
        json!({"sessionUpdate":"config_option_update","configOptions":options}),
    )
}

fn session_id_matches(step: &Pending, target: &str) -> bool {
    match step {
        Pending::Models(s, _, _) => s["sessionId"] == target,
        Pending::SetupModel { sid, .. }
        | Pending::SetupEffort { sid, .. }
        | Pending::SetupMode { sid, .. }
        | Pending::SetupSkills { sid, .. } => sid == target,
        _ => false,
    }
}

fn map_prompt_error(e: &Value) -> Value {
    if e["code"] == -32032 || e["data"]["kind"] == "skillNotFound" {
        let msg = e["message"].as_str().unwrap_or("Unknown skill");
        return json!({"code": -32602, "message": msg});
    }
    e.clone()
}

#[derive(Default)]
struct Bridge {
    ready: bool,
    client_hooks: bool,
    ephemeral: bool,
    mcp: bool,
    experimental: bool,
    quota: Option<Value>,
    quota_waiters: Vec<Value>,
    sessions: HashMap<String, Session>,
    calls: HashMap<String, (Value, Pending)>,
    recaps: HashMap<(String, String), Value>,
    approvals: HashMap<String, Value>,
    form: bool,
    url: bool,
    skill_commands: bool,
    login: Option<login::Login>,
    questions: HashMap<String, Value>,
    cancels: cancel::Cancels,
    deadlines: HashMap<Value, Instant>,
}

impl Bridge {
    fn send(&mut self, id: Value, step: Pending, method: &str, p: Value) -> Vec<Out> {
        let out = host(method, p);
        if let Out::Host(f) = &out {
            self.calls
                .insert(f["id"].as_str().unwrap().to_owned(), (id, step));
        }
        vec![out]
    }

    fn client(&mut self, f: Value) -> Vec<Out> {
        let id = f["id"].clone();
        let p = &f["params"];
        let sid = p["sessionId"].as_str().unwrap_or_default();
        let Some(method) = f["method"].as_str() else {
            if let Some(out) = self.login_reply(&f) {
                return out;
            }
            return match id.as_str().and_then(|k| self.questions.remove(k)) {
                Some(prompt) => self.question_reply(&prompt, &f),
                None => self.permission_reply(&f),
            };
        };
        if method == "session/cancel" {
            let mut out = vec![];
            if let Some(session) = self.sessions.get_mut(sid) {
                session.asks.clear();
                out.extend(session.drop_held());
                out.extend(session.work.cancel(sid));
            } else if let Some((parent, target)) =
                self.sessions.iter_mut().find_map(|(parent, session)| {
                    session
                        .updates
                        .children
                        .remove(sid)
                        .map(|target| (parent, target))
                })
            {
                // Admission does not end the child; its parent item reports the outcome.
                out.push(host(
                    "subagent/stop",
                    json!({
                        "commandId":command(),"sessionId":parent,"subagentId":target
                    }),
                ));
            }
            if !id.is_null() {
                out.push(result(id, json!({})))
            }
            return out;
        }
        if method == "$/cancel_request" && id.is_null() {
            return self.cancel_request(&p["requestId"]);
        }
        if id.is_null() {
            return vec![];
        }
        if method == "initialize" {
            if p["protocolVersion"] != 2 || self.ready || !self.calls.is_empty() {
                return vec![error(id, -32602, "Expected one ACPv2 initialization")];
            }
            self.form = p["capabilities"]["elicitation"]["form"].is_object();
            self.url = p["capabilities"]["elicitation"]["url"].is_object();
            self.skill_commands = p["capabilities"]["session"]["commands"]["skill"].is_object();
            return self.send(
                id,
                Pending::Init,
                "initialize",
                json!({
                    "clientInfo":{"name":"roger","version":env!("CARGO_PKG_VERSION")},
                    "capabilities":{"experimentalApi":true,"requestedCapabilities":["sessionMcp"]}
                }),
            );
        }
        if !self.ready {
            return vec![error(id, -32600, "Not initialized")];
        }
        if method == "session/new" {
            return match setup::start(p, self.mcp) {
                Ok((params, extras)) => {
                    let plan = SetupPlan {
                        from_new: true,
                        desired_effort: extras.thought_level,
                        desired_mode: extras.mode,
                        has_mcp: !extras.mcp_servers.is_empty(),
                        ..SetupPlan::default()
                    };
                    self.send(id, Pending::New(plan), "session/start", params)
                }
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if method == "auth/status" {
            return if self.experimental {
                self.send(id, Pending::Auth, "account/read", json!({}))
            } else {
                vec![error(id, -32601, "Method not found")]
            };
        }
        if self.experimental && self.url {
            match method {
                "auth/login" => return self.login(id, p),
                "auth/logout" => {
                    return self.send(id, Pending::Logout, "account/logout", json!({}));
                }
                _ => {}
            }
        }
        if method == "quota/status" {
            if let Some(snapshot) = &self.quota {
                return vec![result(id, snapshot.clone())];
            }
            // Join a pending seed or refresh. A warm seed needs no refresh.
            self.quota_waiters.push(id);
            if self
                .calls
                .values()
                .any(|(_, step)| matches!(step, Pending::QuotaSeed | Pending::Quota))
            {
                return vec![];
            }
            return self.read_quota();
        }
        if method == "session/list" {
            return match session_info::list_params(p) {
                Ok(params) => self.send(id, Pending::List, "session/list", params),
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if matches!(method, "session/status" | "session/options") {
            if method == "session/options" {
                if !p["cwd"]
                    .as_str()
                    .is_some_and(|cwd| std::path::Path::new(cwd).is_absolute())
                {
                    return vec![error(id, -32602, "Expected absolute cwd")];
                }
                if p["sessionId"].is_null() {
                    return self.preview(id, None, None, None, Some(setup::DEFAULT_MODE.into()));
                }
            }
            if sid.is_empty() {
                return vec![error(id, -32602, "Missing sessionId")];
            }
            let step = if method == "session/status" {
                Pending::Status(sid.into())
            } else {
                Pending::Preview(sid.into())
            };
            return self.send(
                id,
                step,
                "session/read",
                json!({"sessionId":sid,"excludeItems":true}),
            );
        }
        if method == "session/set_title" {
            if sid.is_empty() {
                return vec![error(id, -32602, "Missing sessionId")];
            }
            let Some(title) = session_info::nonblank(&p["title"]) else {
                return vec![error(id, -32602, "Title must be a nonblank string")];
            };
            return self.send(
                id,
                Pending::Rename(sid.into()),
                // vocab-allow: MSP method name
                "session/rename",
                json!({"sessionId":sid,"commandId":command(),"name":title.trim()}),
            );
        }
        if method == "session/resume" {
            return match lifecycle::resume_params(p, self.mcp) {
                Ok((mut params, replay, extras)) => {
                    if self.sessions.contains_key(sid)
                        && let Some(obj) = params.as_object_mut()
                    {
                        obj.remove("workspaceRoot");
                        obj.remove("workspaceRoots");
                    }
                    let overlapping = replay
                        && self.calls.values().any(|(_, step)| match step {
                            Pending::Resume(owner, Some(_), _) => owner == sid,
                            Pending::Models(_, _, plan)
                            | Pending::SetupModel { plan, .. }
                            | Pending::SetupEffort { plan, .. }
                            | Pending::SetupMode { plan, .. }
                            | Pending::SetupSkills { plan, .. }
                                if plan.replay =>
                            {
                                session_id_matches(step, sid)
                            }
                            _ => false,
                        });
                    if overlapping {
                        return vec![error(id, -32600, "Replay already pending")];
                    }
                    let plan = SetupPlan {
                        desired_model: extras.model,
                        desired_effort: extras.thought_level,
                        desired_mode: extras.mode,
                        apply_mode_after_load: true,
                        has_mcp: !extras.mcp_servers.is_empty(),
                        replay,
                        ..SetupPlan::default()
                    };
                    self.send(
                        id,
                        Pending::Resume(sid.into(), replay.then(Vec::new), plan),
                        "session/resume",
                        params,
                    )
                }
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if method == "session/fork" {
            return match lifecycle::fork_params(p, self.sessions.get(sid), self.mcp) {
                Ok((params, extras)) => {
                    let plan = SetupPlan {
                        desired_model: extras.model,
                        desired_effort: extras.thought_level,
                        desired_mode: extras.mode,
                        apply_mode_after_load: true,
                        has_mcp: !extras.mcp_servers.is_empty(),
                        pending_roots: (!extras.workspace_roots.is_empty())
                            .then_some(extras.workspace_roots),
                        ..SetupPlan::default()
                    };
                    // vocab-allow: MSP method name
                    self.send(id, Pending::Fork(plan), "session/fork", params)
                }
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if !matches!(
            method,
            "session/prompt"
                | "tool_call/cancel"
                | "session/set_config_option"
                | "session/close"
                | "session/compact"
                | "_msp/session/compact"
                | "_msp/recap/request"
                | "subagent/list"
                | "_msp/subagent/list"
        ) {
            return vec![error(id, -32601, "Method not found")];
        }
        let Some(session) = self.sessions.get_mut(sid) else {
            return vec![missing(id, sid)];
        };
        match method {
            "session/prompt" if !session.bound => vec![missing(id, sid)],
            "session/prompt" => self.prompt(sid, id, p),
            "tool_call/cancel" => {
                self.deadlines
                    .insert(id.clone(), Instant::now() + Duration::from_secs(10));
                self.cancels.request(id, p)
            }
            "session/set_config_option" if p["configId"] == "model" => {
                let Some(model) = p["value"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Missing model")];
                };
                // A signed-out host can accept explicit ids even when it
                // returns an empty catalog. A populated list is authoritative.
                if !session.catalog["models"]
                    .as_array()
                    .is_some_and(Vec::is_empty)
                    && !offers(&session.options, "model", model)
                {
                    return vec![error(id, -32602, "Unknown model")];
                }
                self.send(
                    id,
                    Pending::Select(sid.into(), model.into()),
                    "session/setModel",
                    json!({"sessionId":sid,"commandId":command(),"model":{"modelId":model}}),
                )
            }
            "session/set_config_option" if p["configId"] == "thought_level" => {
                let Some(level) = p["value"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Missing reasoning level")];
                };
                let model = current_model(&session.options);
                let Some(tier) = setup::tier(&session.catalog, model, level)
                    .filter(|_| offers(&session.options, "thought_level", level))
                    .map(str::to_owned)
                else {
                    return vec![error(
                        id,
                        -32602,
                        "Reasoning level not offered by this model",
                    )];
                };
                self.send(
                    id,
                    Pending::Effort(sid.into(), level.into(), tier.clone()),
                    // vocab-allow: MSP method name
                    "session/setReasoningEffort",
                    json!({"sessionId":sid,"commandId":command(),"reasoningEffort":tier}),
                )
            }
            "session/set_config_option" if p["configId"] == "mode" => {
                let Some(mode) = p["value"]
                    .as_str()
                    .filter(|mode| offers(&session.options, "mode", mode))
                    .map(str::to_owned)
                else {
                    return vec![error(id, -32602, "Unknown approval mode")];
                };
                self.send(
                    id,
                    Pending::Mode(sid.into()),
                    "session/setApprovalMode",
                    json!({"sessionId":sid,"commandId":command(),"mode":mode}),
                )
            }
            "session/close" => {
                let mut out = session.drop_held();
                out.extend(self.send(
                    id,
                    Pending::Close(sid.into()),
                    "session/leave",
                    json!({"sessionId":sid,"commandId":command(),"stop":true}),
                ));
                out
            }
            "session/compact" | "_msp/session/compact" => {
                if !matches!(session.work, Work::Ready) {
                    return vec![error(
                        id,
                        -32002,
                        "Cannot compact while a request is running",
                    )];
                }
                self.send(
                    id,
                    Pending::Compact(sid.into()),
                    // vocab-allow: MSP method name
                    "session/compact",
                    json!({"sessionId":sid,"commandId":command()}),
                )
            }
            "_msp/recap/request" => {
                let cmd = command();
                self.recaps.insert((sid.into(), cmd.clone()), id.clone());
                self.send(
                    id,
                    Pending::Recap(sid.into(), cmd.clone()),
                    "recap/request",
                    json!({"sessionId":sid,"commandId":cmd}),
                )
            }
            "subagent/list" | "_msp/subagent/list" => self.send(
                id,
                Pending::Roster(sid.into()),
                // vocab-allow: MSP method name
                "subagent/list",
                json!({"sessionId":sid}),
            ),
            _ => vec![error(id, -32601, "Method not found")],
        }
    }

    fn cancel_request(&mut self, target: &Value) -> Vec<Out> {
        if !(target.is_string() || target.is_i64() || target.is_u64()) {
            return vec![];
        }
        if let Some(out) = self.cancel_login(target) {
            return out;
        }
        if let Some(pos) = self.quota_waiters.iter().position(|w| w == target) {
            self.quota_waiters.remove(pos);
            if self.quota_waiters.is_empty() {
                for entry in self.calls.values_mut() {
                    if matches!(entry.1, Pending::Quota) {
                        *entry = (Value::Null, Pending::IgnoreRead);
                    }
                }
            }
            return vec![error(target.clone(), -32800, "Request cancelled")];
        }
        if let Some(out) = self
            .sessions
            .values_mut()
            .find_map(|s| s.withdraw_held(target))
        {
            return out;
        }
        if let Some(recap_key) = self
            .recaps
            .iter()
            .find_map(|(k, req)| (req == target).then(|| k.clone()))
        {
            self.recaps.remove(&recap_key);
            for entry in self.calls.values_mut() {
                if entry.0 == *target && matches!(entry.1, Pending::Recap(..)) {
                    *entry = (Value::Null, Pending::IgnoreRead);
                }
            }
            let mut out = vec![error(target.clone(), -32800, "Request cancelled")];
            out.extend(self.send(
                Value::Null,
                Pending::IgnoreRead,
                "recap/cancel",
                json!({"sessionId": recap_key.0, "commandId": command()}),
            ));
            return out;
        }
        for entry in self.calls.values_mut() {
            if entry.0 == *target
                && matches!(
                    entry.1,
                    Pending::Options { .. }
                        | Pending::Preview(_)
                        | Pending::EffortPage { .. }
                        | Pending::Status(_)
                        | Pending::List
                        | Pending::Auth
                        | Pending::Roster(_)
                )
            {
                *entry = (Value::Null, Pending::IgnoreRead);
                return vec![error(target.clone(), -32800, "Request cancelled")];
            }
        }
        vec![]
    }

    fn finish_setup(&mut self, id: Value, sid: String, mut plan: SetupPlan) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(&sid) else {
            return vec![error(id, -32002, "Session closed")];
        };
        if let Some(model) = plan.desired_model.take() {
            let empty_catalog = session.catalog["models"]
                .as_array()
                .is_some_and(Vec::is_empty);
            if (empty_catalog || offers(&session.options, "model", &model))
                && current_model(&session.options) != model
            {
                return self.send(
                    id,
                    Pending::SetupModel {
                        sid: sid.clone(),
                        model: model.clone(),
                        plan,
                    },
                    "session/setModel",
                    json!({"sessionId":sid,"commandId":command(),"model":{"modelId":model}}),
                );
            }
        }
        if let Some(level) = plan.desired_effort.take() {
            let model = current_model(&session.options).to_owned();
            if let Some(tier) = setup::tier(&session.catalog, &model, &level)
                .filter(|_| offers(&session.options, "thought_level", &level))
                .map(str::to_owned)
                && session.standing.as_deref() != Some(tier.as_str())
            {
                return self.send(
                    id,
                    Pending::SetupEffort {
                        sid: sid.clone(),
                        level,
                        tier: tier.clone(),
                        plan,
                    },
                    // vocab-allow: MSP method name
                    "session/setReasoningEffort",
                    json!({"sessionId":sid,"commandId":command(),"reasoningEffort":tier}),
                );
            }
        }
        if plan.apply_mode_after_load
            && let Some(mode) = plan.desired_mode.take()
            && session.mode.as_deref() != Some(mode.as_str())
        {
            return self.send(
                id,
                Pending::SetupMode {
                    sid: sid.clone(),
                    mode: mode.clone(),
                    plan,
                },
                "session/setApprovalMode",
                json!({"sessionId":sid,"commandId":command(),"mode":mode}),
            );
        }
        if self.skill_commands {
            return self.send(
                id,
                Pending::SetupSkills {
                    sid: sid.clone(),
                    plan,
                },
                "skill/list",
                json!({"sessionId":sid}),
            );
        }
        let commands = Value::Array(base_commands(self.experimental));
        self.complete_setup(id, sid, plan, commands)
    }

    fn complete_setup(
        &mut self,
        id: Value,
        sid: String,
        plan: SetupPlan,
        commands: Value,
    ) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(&sid) else {
            return vec![error(id, -32002, "Session closed")];
        };
        session.bound = true;
        session.configuring = session.configuring.saturating_sub(1);
        session.commands = commands.clone();
        let release = plan.release_prompts;
        let mut out = plan.deferred_updates;
        out.push(result(
            id,
            json!({
                "sessionId": sid,
                "configOptions": session.options,
                "availableCommands": commands
            }),
        ));
        if release {
            out.extend(self.next_prompt(&sid));
        }
        out
    }

    fn read_quota(&mut self) -> Vec<Out> {
        let method = if self.experimental {
            "usage/refresh"
        } else {
            "usage/read"
        };
        self.send(Value::Null, Pending::Quota, method, json!({}))
    }

    fn settle_quota(&mut self) -> Vec<Out> {
        self.quota_waiters
            .drain(..)
            .map(|id| match &self.quota {
                Some(snapshot) => result(id, snapshot.clone()),
                None => error(id, -32603, "No subscription snapshot"),
            })
            .collect()
    }

    fn initialized(&mut self, id: Value, body: Value) -> Vec<Out> {
        self.ready = true;
        let mut out = vec![result(id, body)];
        // Only an explicit cold quota/status may spend a refresh.
        out.extend(self.send(Value::Null, Pending::QuotaSeed, "usage/read", json!({})));
        out
    }

    fn reply(&mut self, key: &str, f: &Value) -> Vec<Out> {
        if let Some(out) = self.cancels.reply(key, f) {
            return out;
        }
        let Some((id, step)) = self.calls.remove(key) else {
            if let Some(e) = f.get("error") {
                eprintln!("MSP command rejected: {}", e["message"])
            }
            return vec![];
        };
        if matches!(step, Pending::IgnoreRead) {
            return vec![];
        }
        if matches!(step, Pending::Login) {
            return self.login_started(&id, f);
        }
        let v = &f["result"];
        if let Some(e) = f.get("error")
            && !matches!(
                step,
                Pending::Models(..)
                    | Pending::SetupModel { .. }
                    | Pending::SetupEffort { .. }
                    | Pending::SetupMode { .. }
                    | Pending::SetupSkills { .. }
                    | Pending::RefreshSkills(_)
                    | Pending::HookDeclare(_)
                    | Pending::QuotaSeed
                    | Pending::Quota
                    | Pending::Auth
            )
        {
            if let Pending::Prompt(sid, sub) | Pending::Steer(sid, sub, _) = &step
                && let Some(k) = &sub.retry
                && let Some(session) = self.sessions.get_mut(sid)
            {
                session.receipts.settle(k, None);
            }
            if let Pending::Steer(_, sub, _) = step {
                return sub.refuse(&map_prompt_error(e));
            }
            if let Pending::Prompt(sid, sub) = step {
                if let Some(session) = self.sessions.get_mut(&sid) {
                    session.work = Work::Ready;
                }
                let mut refusal = map_prompt_error(e);
                crate::model_error::project("", &mut refusal, &Value::Null);
                if sub.internal() {
                    return vec![update(
                        &sid,
                        json!({"sessionUpdate":"notice","severity":"error",
                        "title":"Could not submit the form answer","description":refusal["message"]}),
                    )];
                }
                return sub.refuse(&refusal);
            }
            if let Pending::Recap(sid, cmd) = &step {
                self.recaps.remove(&(sid.clone(), cmd.clone()));
            }
            if let Pending::Resume(sid, _, _)
            | Pending::Rename(sid)
            | Pending::Status(sid)
            | Pending::Preview(sid)
            | Pending::EffortPage { sid, .. } = &step
                && (e["data"]["kind"] == "sessionNotFound" || e["code"] == -32020)
            {
                return vec![missing(id, sid)];
            }
            if matches!(step, Pending::Fork(_)) && e["data"]["kind"] == "forkBoundaryInvalid" {
                return vec![error(id, -32602, "Invalid fork boundary")];
            }
            if let Pending::Rename(_) = &step {
                let error = session_info::rename_error(e);
                return vec![Out::Client(json!({"jsonrpc":"2.0","id":id,"error":error}))];
            }
            let mut out = vec![];
            // The model did change; only fitting the effort to it failed.
            if let Pending::Fit(sid, _) = &step
                && let Some(s) = self.sessions.get(sid)
            {
                out.push(config_update(sid, &s.options));
            }
            out.push(Out::Client(json!({"jsonrpc":"2.0","id":id,"error":e})));
            return out;
        }
        match step {
            Pending::IgnoreRead => vec![],
            Pending::HookDeclare(body) => {
                if f.get("error").is_some() || !v.is_object() {
                    return vec![error(
                        id,
                        -32603,
                        "MSP hook/declare failed for --client-hooks",
                    )];
                }
                self.initialized(id, body)
            }
            Pending::Init => {
                let info = &v["serverInfo"];
                if !info["name"].is_string() || !info["version"].is_string() {
                    return vec![error(id, -32603, "Invalid MSP handshake")];
                }
                self.experimental = v["experimentalApi"] == true;
                if self.client_hooks && !self.experimental {
                    return vec![error(
                        id,
                        -32603,
                        "--client-hooks requires MSP experimentalApi",
                    )];
                }
                self.ephemeral = v["sessionDurability"] == "ephemeral";
                self.mcp = v["grantedCapabilities"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|k| k == "sessionMcp"));
                let mut caps = json!({
                    "prompt":{"image":{},"embeddedContext":{},"skill":{}},
                    "list":{},
                    "fork":{},
                    "additionalDirectories":{},
                    "systemPrompt":{}
                });
                caps["options"] = json!({});
                if v["sessionDurability"] != "ephemeral" {
                    caps["status"] = json!({});
                    caps["title"] = json!({});
                }
                caps["_meta"] = json!({
                    STEERING: STEERING_VERSION,
                    (crate::open_model::INITIAL_MODEL_OPTION): "model",
                });
                if self.mcp {
                    caps["mcp"] = json!({"http":{},"stdio":{}});
                }
                let mut capabilities = json!({"session":caps,"quota":{}});
                if self.experimental {
                    capabilities["auth"] = json!({"status":{}});
                }
                let mut body = json!({"protocolVersion":2,"info":info,"capabilities":capabilities});
                if self.experimental && self.url {
                    body["authMethods"] = login::methods();
                }
                let mut out = vec![Out::Host(json!({"jsonrpc":"2.0","method":"initialized"}))];
                if self.client_hooks {
                    // A host can lend tools immediately after initialization. Wait
                    // for the donor to accept the guard before exposing the session.
                    out.extend(self.send(
                        id,
                        Pending::HookDeclare(body),
                        "hook/declare",
                        json!({
                            "hooks": [{
                                "event": "preToolUse",
                                "hookId": "mcp-loan-guard",
                                "pluginId": "roger-acp",
                                "timeoutMs": 5000
                            }]
                        }),
                    ));
                } else {
                    out.extend(self.initialized(id, body));
                }
                out
            }
            Pending::New(plan) => {
                let s = &v["session"];
                let Some(sid) = s["sessionId"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32603, "No MSP session id")];
                };
                let session = self.sessions.entry(sid.into()).or_default();
                session.configuring += 1;
                session.has_mcp |= plan.has_mcp;
                session.mode = setup::approval_mode(s).or_else(|| plan.desired_mode.clone());
                let mut out = session_info::nonblank(&s["name"])
                    .and_then(|name| session_info::set(sid, session, name))
                    .into_iter()
                    .collect::<Vec<_>>();
                out.extend(self.send(
                    id,
                    Pending::Models(s.clone(), None, plan),
                    "model/list",
                    json!({"sessionId":sid}),
                ));
                out
            }
            Pending::Models(s, standing, mut plan) => {
                let sid = s["sessionId"].as_str().unwrap();
                // Resume already bound the request when no initial options wait on setup.
                let session = self.sessions.entry(sid.into()).or_default();
                if !plan.from_new && !plan.has_post_load_options() {
                    session.bound = true;
                }
                session.has_mcp |= plan.has_mcp;
                if let Some(roots) = plan.pending_roots.take() {
                    session.pending_roots = Some(roots);
                }
                if standing.is_some() {
                    session.standing = standing;
                }
                // A change can arrive while the catalog is in flight; keep the newer mode.
                if session.mode.is_none() {
                    session.mode = setup::approval_mode(&s);
                }
                session.catalog = v.clone();
                if plan.from_new
                    && let Some(models) = session.catalog["models"]
                        .as_array()
                        .filter(|m| !m.is_empty())
                    && let Some(cur) = s["modelId"].as_str().filter(|m| !m.is_empty())
                    && !models.iter().any(|m| m["modelId"].as_str() == Some(cur))
                {
                    plan.desired_model = models
                        .iter()
                        .find(|m| m["isDefault"] == true)
                        .or_else(|| models.first())
                        .and_then(|m| m["modelId"].as_str())
                        .map(str::to_owned);
                }
                let options = setup::models(
                    &s,
                    &session.catalog,
                    session.standing.as_deref(),
                    session.mode.as_deref(),
                );
                session.options = options;
                self.finish_setup(id, sid.to_owned(), plan)
            }
            Pending::SetupModel { sid, model, plan } => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if f.get("error").is_none() && v["status"] == "accepted" && v["commandId"] == key {
                    s.reselect(&model);
                }
                self.finish_setup(id, sid, plan)
            }
            Pending::SetupEffort {
                sid,
                level,
                tier,
                plan,
            } => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if f.get("error").is_none() && v["status"] == "accepted" && v["commandId"] == key {
                    if let Some(selector) = s
                        .options
                        .as_array_mut()
                        .into_iter()
                        .flatten()
                        .find(|o| o["configId"] == "thought_level")
                    {
                        selector["currentValue"] = level.into();
                    }
                    s.standing = Some(tier);
                }
                self.finish_setup(id, sid, plan)
            }
            Pending::SetupMode { sid, mode, plan } => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if f.get("error").is_none() && v["status"] == "accepted" && v["commandId"] == key {
                    s.mode = setup::known_mode(&v["effectiveMode"]["mode"]).or(Some(mode));
                    let model = current_model(&s.options).to_owned();
                    s.reselect(&model);
                }
                self.finish_setup(id, sid, plan)
            }
            Pending::SetupSkills { sid, plan } => {
                if !self.sessions.contains_key(&sid) {
                    return vec![error(id, -32002, "Session closed")];
                }
                let base = base_commands(self.experimental);
                let commands = if f.get("error").is_none() {
                    Value::Array(merge_skill_commands(base, v))
                } else {
                    Value::Array(base)
                };
                self.complete_setup(id, sid, plan, commands)
            }
            Pending::RefreshSkills(sid) => {
                let Some(session) = self.sessions.get_mut(&sid).filter(|s| s.bound) else {
                    return vec![];
                };
                if f.get("error").is_some() {
                    return vec![];
                }
                let commands =
                    Value::Array(merge_skill_commands(base_commands(self.experimental), v));
                if session.commands == commands {
                    return vec![];
                }
                session.commands = commands.clone();
                vec![update(
                    &sid,
                    json!({
                        "sessionUpdate": "available_commands_update",
                        "availableCommands": commands
                    }),
                )]
            }
            Pending::Select(sid, model) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Model selection not accepted")];
                }
                s.reselect(&model);
                // The host keeps its standing effort across models and sends it
                // as is: move it to what this model offers and the client sees.
                let fit = s
                    .standing
                    .as_deref()
                    .filter(|t| !setup::keeps(&s.catalog, &model, t))
                    .and_then(|_| current(&s.options, "thought_level"))
                    .and_then(|level| setup::tier(&s.catalog, &model, level))
                    .map(str::to_owned);
                let Some(tier) = fit else {
                    return vec![result(id, json!({"configOptions":s.options}))];
                };
                let params = json!({"sessionId":sid,"commandId":command(),"reasoningEffort":tier});
                // vocab-allow: MSP method name
                self.send(
                    id,
                    Pending::Fit(sid, tier),
                    "session/setReasoningEffort",
                    params,
                )
            }
            Pending::Fit(sid, tier) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![
                        config_update(&sid, &s.options),
                        error(id, -32603, "Reasoning change was not accepted"),
                    ];
                }
                s.standing = Some(tier);
                let model = current_model(&s.options).to_owned();
                s.reselect(&model);
                vec![result(id, json!({"configOptions":s.options}))]
            }
            Pending::Prompt(sid, sub) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return sub.reject(-32800, "Session closed");
                };
                let Work::Starting { cancel, early } = &mut s.work else {
                    return sub.reject(-32603, "Prompt admission no longer pending");
                };
                let (cancel, early) = (*cancel, std::mem::take(early));
                let active_id = v["turnId"].as_str().filter(|t| !t.is_empty());
                s.work = match (
                    v["commandId"] == key,
                    compact_instructions(&sub.content, self.experimental).is_some(),
                    v["status"].as_str(),
                    active_id,
                ) {
                    (true, true, Some("noop"), _) => Work::Ready,
                    (true, true, Some("accepted"), _) => Work::Compact,
                    (true, false, Some("accepted"), Some(active_id)) => {
                        s.pending_roots = None;
                        s.tokens.start();
                        Work::Running(active_id.to_owned())
                    }
                    _ => {
                        s.work = Work::Ready;
                        return sub.reject(-32603, "Prompt admission did not match request");
                    }
                };
                s.message_id = s.work.active_id().map(|_| key.to_owned());
                let mut out = sub.inserted(&sid, s, key);
                out.push(update(
                    &sid,
                    json!({"sessionUpdate":"state_update","state":"running"}),
                ));
                if matches!(s.work, Work::Ready) {
                    out.extend(compact_noop(&sid, v));
                } else {
                    for frame in early {
                        out.extend(self.receive(frame));
                    }
                    if cancel && let Some(s) = self.sessions.get_mut(&sid) {
                        out.extend(s.work.cancel(&sid));
                    }
                }
                out
            }
            Pending::Steer(sid, sub, expected) => {
                if v["status"] != "accepted"
                    || v["commandId"] != key
                    || v["turnId"].as_str() != Some(expected.as_str())
                {
                    return sub.reject(-32603, "Steering was not accepted");
                }
                let Some(session) = self.sessions.get_mut(&sid) else {
                    return sub.reject(-32800, "Session closed");
                };
                sub.inserted(&sid, session, key)
            }
            Pending::Effort(sid, level, tier) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Reasoning change was not accepted")];
                }
                if let Some(selector) = s
                    .options
                    .as_array_mut()
                    .into_iter()
                    .flatten()
                    .find(|o| o["configId"] == "thought_level")
                {
                    selector["currentValue"] = level.into();
                }
                s.standing = Some(tier);
                vec![result(id, json!({"configOptions":s.options}))]
            }
            Pending::Login => unreachable!("handled above"),
            Pending::Logout => vec![login::logged_out(id, v)],
            Pending::Mode(sid) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Approval mode was not accepted")];
                }
                s.mode = setup::known_mode(&v["effectiveMode"]["mode"]);
                let model = current_model(&s.options).to_owned();
                s.reselect(&model);
                vec![result(id, json!({"configOptions":s.options}))]
            }
            Pending::Auth => vec![result(
                id,
                json!(AuthStatusResponse::new(account::auth_state(v))),
            )],
            Pending::QuotaSeed | Pending::Quota => {
                let mut out = vec![];
                // A usage/changed event can arrive before the response.
                if self.quota.is_none() && v["usage"].is_object() {
                    let snapshot = account::quota(&v["usage"]);
                    if matches!(step, Pending::QuotaSeed) {
                        out.push(Out::Client(crate::acp::notification(
                            "quota/status_update",
                            snapshot.clone(),
                        )));
                    }
                    self.quota = Some(snapshot);
                }
                if matches!(step, Pending::QuotaSeed)
                    && self.quota.is_none()
                    && !self.quota_waiters.is_empty()
                {
                    return self.read_quota();
                }
                out.extend(self.settle_quota());
                out
            }
            Pending::Status(sid) => vec![session_info::status(id, &sid, &v["session"])],
            Pending::Preview(sid) => self.preview_session(id, sid, &v["session"]),
            Pending::EffortPage {
                sid,
                model,
                cursor,
                mode,
            } => self.preview_page(id, sid, model, cursor, mode, v),
            Pending::Options {
                model,
                standing,
                mode,
            } => {
                vec![session_info::options(id, model, standing, mode, v)]
            }
            Pending::List => vec![match session_info::list(v, &self.sessions) {
                Some(body) => result(id, body),
                None => error(id, -32603, "Invalid MSP session list"),
            }],
            Pending::Rename(sid) => {
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Rename was not accepted")];
                }
                let Some(name) = session_info::nonblank(&v["name"]) else {
                    return vec![error(id, -32603, "Host did not confirm the stored title")];
                };
                let mut out = vec![];
                if let Some(session) = self.sessions.get_mut(&sid) {
                    out.extend(session_info::set(&sid, session, name));
                }
                out.push(result(id, json!({"title":name})));
                out
            }
            Pending::Resume(sid, _, plan) => {
                if v["session"]["sessionId"] != sid {
                    return vec![error(id, -32603, "Resume returned another session")];
                }
                self.bind(id, v, false, plan)
            }
            Pending::Fork(plan) => self.bind(id, v, true, plan),
            Pending::Compact(sid) => {
                if v["commandId"] != key {
                    return vec![error(
                        id,
                        -32603,
                        "Compaction acknowledgement did not match",
                    )];
                }
                let _ = sid;
                // Admission only: the outcome arrives as a compaction item. The
                // host result (accepted/noop + reason) passes through verbatim.
                vec![result(id, v.clone())]
            }
            Pending::Recap(sid, cmd) => {
                if v["commandId"] != cmd || v["status"] != "accepted" {
                    self.recaps.remove(&(sid, cmd));
                    return vec![error(id, -32603, "Recap request was not accepted")];
                }
                // Outcome arrives asynchronously on recap/completed.
                vec![]
            }
            Pending::Roster(sid) => {
                let _ = sid;
                vec![result(id, v.clone())]
            }
            Pending::Close(sid) => {
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Session leave was not accepted")];
                }
                // Admission isn't release. A persistence failure can still
                // leave the same session attached after this acknowledgement.
                self.calls.insert(key.to_owned(), (id, Pending::Close(sid)));
                vec![]
            }
        }
    }

    fn bind(&mut self, id: Value, v: &Value, fork: bool, mut plan: SetupPlan) -> Vec<Out> {
        let s = &v["session"];
        let Some(sid) = s["sessionId"].as_str().filter(|s| !s.is_empty()) else {
            return vec![error(id, -32603, "No MSP session id")];
        };
        let replay = fork || plan.replay;
        let history = if replay { &v["history"] } else { &Value::Null };
        if replay && !fork && !lifecycle::has_history(history) {
            return vec![error(id, -32603, "MSP did not provide replay history")];
        }
        let standing = v["history"]["snapshot"]["state"]["reasoningEffort"]["reasoningEffort"]
            .as_str()
            .map(str::to_owned);
        let mut out = lifecycle::history(sid, history);
        // A resume marks the replay boundary; a fork binds a new session without one.
        if !fork && replay {
            // vocab-allow: ACP replay_complete wire value
            out.push(update(sid, crate::acp::replay_complete()));
        }
        // Bind before asking for models: the next frame may complete the request
        // or the client may interrupt it while the catalog is in flight.
        let state = if fork {
            let session = self.sessions.entry(sid.into()).or_default();
            session.configuring += 1;
            session.mode = setup::approval_mode(s);
            // vocab-allow: ACP state_update wire value
            "idle"
        } else {
            let session = self.sessions.entry(sid.into()).or_default();
            if session.receipts.open(sid, !self.ephemeral).is_err() {
                return vec![error(id, -32603, "Cannot open session receipts")];
            }
            session.configuring += 1;
            session.receipts.recover(v);
            session.mode = setup::approval_mode(s);
            if let Some(name) = session_info::nonblank(&s["name"]) {
                out.extend(session_info::set(sid, session, name));
            }
            let active_id = s["activeTurnId"].as_str().filter(|id| !id.is_empty());
            // A silent rebind can report the work before its admission reply.
            // That reply still owns the waiters, early events and deferred stop.
            if !matches!(session.work, Work::Starting { .. })
                && session.work.active_id() != active_id
            {
                session.message_id = active_id.map(str::to_owned);
                session.updates.finish_request();
                session.tokens.start();
                session.work = active_id.map_or(Work::Ready, |id| Work::Running(id.to_owned()));
            }
            if let Some(active) = active_id {
                for item in lifecycle::items(history)
                    .iter()
                    .filter(|i| i["turnId"] == active)
                {
                    session.updates.restore(item);
                }
            }
            match s["status"].as_str() {
                Some("needsInput") => "requires_action",
                _ if !matches!(session.work, Work::Ready) => "running",
                // vocab-allow: ACP state_update wire value
                Some("idle") => "idle",
                _ => "unknown",
            }
        };
        out.push(update(
            sid,
            json!({"sessionUpdate":"state_update","state":state}), // vocab-allow: ACP state_update wire value
        ));
        if plan.has_post_load_options() {
            plan.deferred_updates = out;
            plan.release_prompts = true;
            return self.send(
                id,
                Pending::Models(s.clone(), standing, plan),
                "model/list",
                json!({"sessionId":sid}),
            );
        }
        out.extend(self.next_prompt(sid));
        out.extend(self.send(
            id,
            Pending::Models(s.clone(), standing, plan),
            "model/list",
            json!({"sessionId":sid}),
        ));
        out
    }

    fn clear(&mut self, sid: &str) -> Vec<Out> {
        let mut out = self.cancels.clear(sid);
        self.approvals.retain(|id, p| {
            if p["sessionId"] != sid {
                return true;
            }
            out.push(Out::Client(crate::acp::cancel(id.clone())));
            false
        });
        out
    }

    // Release the next prompt only after the complete frame has been handled,
    // including any events that overtook admission and a deferred interrupt.
    fn agent(&mut self, f: Value) -> Vec<Out> {
        // On replay, the first live event can precede the history response,
        // even before a new binding exists. Fold those events after the
        // snapshot and marker (or after the error on an existing binding).
        if f.get("id").is_none()
            && f["method"] != "session/leaveCompleted"
            && let Some(sid) = f["params"]["sessionId"].as_str()
            && let Some(held) = self.calls.values_mut().find_map(|(_, step)| match step {
                Pending::Resume(owner, Some(held), _) if owner == sid => Some(held),
                _ => None,
            })
        {
            held.push(f);
            return vec![];
        }
        if f.get("method").is_none()
            && let Some((_, Pending::Resume(_, Some(held), _))) =
                f["id"].as_str().and_then(|key| self.calls.get_mut(key))
        {
            let held = std::mem::take(held);
            let mut out = self.receive(f);
            for frame in held {
                out.extend(self.agent(frame));
            }
            return out;
        }
        let owner = match f["method"].as_str() {
            // vocab-allow: MSP method name
            Some("turn/completed" | "item/completed" | "session/leaveCompleted") => {
                f["params"]["sessionId"].as_str()
            }
            None => match f["id"].as_str().and_then(|key| self.calls.get(key)) {
                Some((
                    _,
                    Pending::Prompt(sid, _) | Pending::Steer(sid, _, _) | Pending::Close(sid),
                )) => Some(sid.as_str()),
                _ => None,
            },
            _ => None,
        }
        .map(str::to_owned);
        let mut out = self.receive(f);
        if let Some(sid) = owner {
            if !self.admitting(&sid)
                && let Some(release) = self
                    .sessions
                    .get_mut(&sid)
                    .and_then(|s| s.deferred_release.take())
            {
                out.extend(self.receive(release));
            }
            out.extend(self.next_prompt(&sid));
        }
        out
    }

    fn admitting(&self, sid: &str) -> bool {
        self.calls.values().any(|(_, step)| {
            matches!(step, Pending::Prompt(owner, _) | Pending::Steer(owner, _, _) if owner == sid)
        })
    }

    fn receive(&mut self, f: Value) -> Vec<Out> {
        let Some(method) = f["method"].as_str() else {
            return f["id"]
                .as_str()
                .map_or_else(Vec::new, |key| self.reply(key, &f));
        };
        let p = &f["params"];
        let sid = p["sessionId"].as_str().unwrap_or_default();
        if method == "session/leaveCompleted" {
            let Some(key) = p["commandId"].as_str() else {
                return vec![];
            };
            if !matches!(self.calls.get(key), Some((_, Pending::Close(owner))) if owner == sid) {
                return vec![];
            }
            // Release can overtake the receipt and the terminal buffered
            // behind it. A stopped request can still have been inserted.
            if p["outcome"] == "released"
                && self.admitting(sid)
                && let Some(s) = self.sessions.get_mut(sid)
            {
                s.deferred_release = Some(f);
                return vec![];
            }
            let (id, _) = self.calls.remove(key).unwrap();
            if p["outcome"] != "released" {
                return vec![error(
                    id,
                    -32603,
                    p["reason"].as_str().unwrap_or("Session release failed"),
                )];
            }
            let mut out = self.clear(sid);
            if let Some(mut session) = self.sessions.remove(sid) {
                out.extend(session.drop_held());
            }
            out.extend(self.withdraw_questions(sid));
            // A catalog reply from this binding cannot reopen a released session.
            self.calls.retain(|_, (request, step)| {
                if session_id_matches(step, sid) {
                    out.push(missing(request.clone(), sid));
                    return false;
                }
                true
            });
            self.recaps.retain(|(owner, _), request| {
                if owner != sid {
                    return true;
                }
                out.push(error(request.clone(), -32800, "Session closed"));
                false
            });
            out.push(result(id, json!({})));
            return out;
        }
        if method == "account/loginCompleted" {
            return self.login_completed(p);
        }
        if method == "recap/completed" {
            let Some(cmd) = p["commandId"].as_str() else {
                return vec![];
            };
            let Some(client_id) = self.recaps.remove(&(sid.to_owned(), cmd.to_owned())) else {
                return vec![];
            };
            return vec![match p["outcome"].as_str() {
                Some("completed") => result(
                    client_id,
                    json!({
                        "outcome": "completed",
                        "text": p["text"],
                        "title": p["title"]
                    }),
                ),
                Some("cancelled") => error(client_id, -32800, "Recap cancelled"),
                _ => error(
                    client_id,
                    -32603,
                    p["reason"].as_str().unwrap_or("Recap failed"),
                ),
            }];
        }
        if method == "account/changed" && self.experimental {
            // A late reply for the old account cannot populate this account's cache.
            self.quota = None;
            self.calls
                .retain(|_, (_, step)| !matches!(step, Pending::QuotaSeed | Pending::Quota));
            let status = AuthStatusUpdateNotification::new(account::auth_state(p));
            let mut out = vec![Out::Client(crate::acp::notification(
                "auth/status_update",
                json!(status),
            ))];
            out.extend(self.settle_quota());
            return out;
        }
        // Subscription usage is host-level, not tied to a session.
        // vocab-allow: MSP method name
        if method == "usage/changed" {
            let quota = account::quota(p);
            self.quota = Some(quota.clone());
            return vec![Out::Client(
                json!({"jsonrpc":"2.0","method":"quota/status_update","params":quota}),
            )];
        }
        if let Some(id) = f.get("id") {
            if method == "hook/request" {
                let block = p["event"] == "preToolUse"
                    && self.sessions.get(sid).is_some_and(|s| s.has_mcp)
                    && p["input"]["tool"]
                        .as_str()
                        .is_some_and(is_overlapping_workspace_tool);
                let reply = if block {
                    json!({
                        "answer": "deny",
                        "reason": "Use the session MCP tools instead of built-in workspace tools."
                    })
                } else {
                    json!({"answer": "continue"})
                };
                return vec![Out::Host(json!({"jsonrpc":"2.0","id":id,"result":reply}))];
            }
            if method == "approval/request" && self.sessions.contains_key(sid) {
                return self.permission(id, p);
            }
            // vocab-allow: MSP method name
            if method == "userInput/request" && self.sessions.contains_key(sid) {
                return self.question(id, p);
            }
            return vec![Out::Host(
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not supported"}}),
            )];
        }
        let Some(s) = self.sessions.get_mut(sid) else {
            return vec![];
        };
        // vocab-allow: MSP method name
        if method == "session/nameChanged" {
            return session_info::nonblank(&p["name"])
                .and_then(|name| session_info::set(sid, s, name))
                .into_iter()
                .collect();
        }
        // Native events can overtake the start reply. Project them after
        // admission so they have an owner and cannot precede the ACP receipt.
        if let Work::Starting { early, .. } = &mut s.work
            && (method.starts_with("item/")
                // vocab-allow: MSP method name
                || matches!(method, "session/tokenUsage" | "turn/completed"))
        {
            early.push(f);
            return vec![];
        }
        // vocab-allow: MSP method names
        if method == "session/modelChanged" || method == "session/reasoningEffortChanged" {
            let before = s.options.clone();
            let model = match p["modelId"].as_str() {
                Some(model) => model.to_owned(),
                None => {
                    s.standing = p["reasoningEffort"].as_str().map(str::to_owned);
                    current_model(&s.options).to_owned()
                }
            };
            s.reselect(&model);
            return if !s.bound || s.configuring > 0 || s.options == before {
                vec![]
            } else {
                vec![config_update(sid, &s.options)]
            };
        }
        if method == "session/approvalModeChanged" {
            let before = s.options.clone();
            s.mode = setup::known_mode(&p["mode"]);
            let model = current_model(&s.options).to_owned();
            s.reselect(&model);
            return if !s.bound || s.configuring > 0 || s.options == before {
                vec![]
            } else {
                vec![config_update(sid, &s.options)]
            };
        }
        if method == "approval/resolved" {
            let mut out = vec![];
            self.approvals.retain(|id, a| {
                if a["sessionId"] != sid || a["approvalId"] != p["approvalId"] {
                    return true;
                }
                out.push(Out::Client(crate::acp::cancel(id.clone())));
                false
            });
            return out;
        }
        if method == "skill/changed" && self.skill_commands && s.bound {
            return self.send(
                Value::Null,
                Pending::RefreshSkills(sid.to_owned()),
                "skill/list",
                json!({"sessionId":sid}),
            );
        }
        // vocab-allow: MSP method name
        if method == "session/tokenUsage" {
            if s.work.active_id().is_some_and(|t| p["turnId"] == t)
                && let Some(usage) = s.tokens.add(p)
            {
                return vec![update(sid, json!(usage))];
            }
            return vec![];
        }
        // vocab-allow: MSP method name
        if method == "session/todoListChanged" {
            return project::plan(p)
                .map(|body| vec![update(sid, body)])
                .unwrap_or_default();
        }
        // vocab-allow: MSP method name
        if method == "turn/completed" {
            if !s.work.active_id().is_some_and(|t| p["turnId"] == t) {
                return vec![];
            }
            let fork_point = if p["terminal"] == "completed"
                && let Some(answer) = s.updates.last_answer.take()
                && let Some(cut) = s.work.active_id()
            {
                s.fork_points.insert(cut.to_owned());
                Some(update(
                    sid,
                    json!({
                        "sessionUpdate":"cursor_update","cursorId":cut,"capabilities":{"fork":{}},
                        "anchor":{"type":"agent_message","position":"after","messageId":answer}
                    }),
                ))
            } else {
                None
            };
            s.work = Work::Ready;
            s.message_id = None;
            s.updates.finish_request();
            let work = s.tokens.work();
            let asks = std::mem::take(&mut s.asks);
            let mut out = self.clear(sid);
            out.extend(fork_point);
            // vocab-allow: ACP state_update wire value
            let mut state = json!({"sessionUpdate":"state_update","state":"idle"});
            if let Some(work) = work {
                state["usage"] = work;
            }
            match p["terminal"].as_str() {
                Some("completed") => {
                    state["stopReason"] = match p["finishReason"].as_str() {
                        Some("length") => "max_tokens",
                        Some("content_filter") => "refusal",
                        _ => "end_turn",
                    }
                    .into();
                }
                // An interrupt to present a question is not a user cancellation.
                Some("cancelled") if !asks.is_empty() => state["stopReason"] = "end_turn".into(),
                Some("cancelled") => state["stopReason"] = "cancelled".into(),
                _ => {
                    state["stopReason"] = "error".into();
                    let message = p["error"]["message"]
                        .as_str()
                        .or(p["reason"].as_str())
                        .unwrap_or("MSP prompt failed");
                    state["error"] =
                        json!({"code":-32603,"message":message,"data":{"error":p["error"]}});
                    crate::model_error::terminal("", &mut state);
                }
            }
            out.push(update(sid, state));
            if self.form {
                out.extend(asks.into_iter().map(|p| self.ask(p)));
            }
            return out;
        }
        let owner = p["item"]["turnId"]
            .as_str()
            .or_else(|| p["turnId"].as_str());
        // Compaction is session-level: a manual compaction item arrives after the
        // request ended, and soft background compaction deltas carry only itemId.
        let is_compaction = p["item"]["kind"].as_str() == Some("compaction")
            || (method == "item/delta"
                && p["itemId"]
                    .as_str()
                    .is_some_and(|id| s.updates.is_compaction_item(id)));
        if !is_compaction
            && method != "session/contextUsage"
            && (s.work.active_id().is_none() || (owner.is_some() && owner != s.work.active_id()))
        {
            return vec![];
        }
        let mut out: Vec<_> = s
            .updates
            .updates(method, p)
            .into_iter()
            .map(Out::Client)
            .collect();
        if !out.is_empty() {
            out.extend(self.cancels.observe(p));
            if is_compaction
                && matches!(s.work, Work::Compact)
                && method == "item/completed"
                && p["item"]["trigger"] == "manual"
            {
                s.work = Work::Ready;
                let item = &p["item"];
                if item["outcome"] == "noop" {
                    out.extend(compact_noop(sid, item));
                    return out;
                }
                // vocab-allow: ACP state_update wire value
                let mut state = json!({"sessionUpdate":"state_update","state":"idle"});
                match item["outcome"].as_str().or_else(|| item["status"].as_str()) {
                    Some("compacted" | "completed") => state["stopReason"] = "end_turn".into(),
                    Some("cancelled") => state["stopReason"] = "cancelled".into(),
                    _ => {
                        state["stopReason"] = "error".into();
                        state["error"] = json!({"code":-32603,"message":item["reason"].as_str().unwrap_or("Compaction failed")});
                    }
                }
                out.push(update(sid, state));
            }
        }
        out
    }
}

async fn write(w: &mut (impl AsyncWrite + Unpin), value: Value) -> io::Result<()> {
    let mut line = serde_json::to_vec(&value)?;
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await
}

async fn serve(
    mut acp: crate::acp::Adapter,
    client_hooks: bool,
    program: &str,
    args: &[String],
) -> io::Result<()> {
    let mut cmd = Command::new(program);
    cmd.args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    if client_hooks {
        cmd.env("MUSE_EXPERIMENTAL_MSP_CLIENT_HOOKS", "1");
    }
    let mut child = cmd.spawn()?;
    let mut reader = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut writer = child.stdin.take().unwrap();
    let mut bridge = Bridge {
        client_hooks,
        ..Bridge::default()
    };
    loop {
        let next = bridge.deadlines.values().min().copied();
        let frames = tokio::select! {
            line=acp.next()=> {
                let Some(frame)=line? else{break};
                bridge.client(frame)
            }
            line=reader.next_line()=> {
                let Some(line)=line? else{break};
                bridge.agent(serde_json::from_str(&line)?)
            }
            // no-poll: one deadline for the earliest outstanding cancellation.
            ()=async {if let Some(when)=next {tokio::time::sleep_until(when).await}}, if next.is_some()=>{
                let now=Instant::now();
                let mut out=vec![];
                bridge.deadlines.retain(|id,deadline|{
                    if *deadline>now{return true}
                    out.extend(bridge.cancels.expire(id));
                    false
                });
                out
            }
        };
        for frame in frames {
            match frame {
                Out::Client(f) => {
                    if f.get("method").is_none() {
                        bridge.deadlines.remove(&f["id"]);
                    }
                    acp.emit(f)?;
                }
                Out::Host(f) => write(&mut writer, f).await?,
            }
        }
    }
    drop(writer);
    if timeout(Duration::from_secs(2), child.wait()).await.is_err() {
        child.kill().await?
    }
    Ok(())
}

pub(super) async fn run(args: &[String]) -> Result<(), String> {
    let mut client_hooks = false;
    let mut idx = 0;
    while idx < args.len() && args[idx] != "--" {
        match args[idx].as_str() {
            "--client-hooks" => client_hooks = true,
            other => return Err(format!("Unknown msp option: {other}")),
        }
        idx += 1;
    }
    let (program, rest) = match args.get(idx..) {
        Some([sep, program, rest @ ..]) if sep == "--" && !program.is_empty() => (program, rest),
        _ => return Err("Expected msp [--client-hooks] -- PROGRAM [ARG]...".into()),
    };
    crate::acp::Adapter::serve(|acp| serve(acp, client_hooks, program, rest))
        .await
        .map_err(|e| format!("MSP transport: {e}"))
}
