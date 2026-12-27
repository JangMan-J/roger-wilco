//! ACP v2 face for one app-server stdio donor. The client's tools are declared to each
//! thread as dynamic tools, and a call to one goes back to the client as `mcp/message`.
//! What the donor is told about its own tools is the caller's `--config`.
mod auth;
mod items;
mod lent;
mod options;
mod permissions;
mod quota;
mod stored;
mod terminals;
mod title;
mod workspace;

mod prompt;
mod skills;

use crate::steering::{STEERING, STEERING_VERSION, steering_request};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    io,
    process::Stdio,
    time::Duration,
};
use tokio::{
    io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    process::Command,
    time::timeout,
};

enum Out {
    Client(Value),
    Donor(Value),
}

/// A request to the donor that has not been answered.
enum Asked {
    Init(Value),
    Models(Option<Box<lent::Opening>>),
    Thread(Box<lent::Opening>, Value),
    ThreadReady(Box<lent::Opening>, skills::Skills),
    SetupSettings(Box<lent::Opening>, Value, Value),
    StartConfig(Box<lent::Opening>),
    Settings(Value, String, options::Selected),
    /// `thread/read` to get the starting model and effort of a saved session.
    Source(Box<lent::Opening>),
    /// What a session would start with: from its thread, the settings, then the models.
    PreviewThread(options::Preview),
    PreviewConfig(options::Preview),
    PreviewModels(options::Preview),
    SetupSkills(Box<lent::Opening>, Value, u64),
    PreviewSkills(Value, String, Value),
    RefreshSkills(u64, BTreeSet<String>),
    Auth(Option<Value>),
    Account(auth::Step),
    Quota(Value),
    /// Client request, thread id and cursor.
    Rewind(Value, String, String),
    /// The donor's primary prompt admission.
    Prompt(String, Value, String, Value),
    /// Admission of a prompt explicitly joining the primary.
    Steer(String, Value, String, Value),
    Compact(String, Value, String, Value),
    /// The side thread that will name a session.
    Side(title::Title),
    /// Client request, thread id and normalized title awaiting persistence.
    Rename(Value, String, String),
    Status(Value, String),
    List(stored::Listing),
    /// Client request, thread id, and whether it archives or restores.
    Archive(Value, String, bool),
    /// The donor found nothing to do for an `Archive`: was it done before?
    Already(Value, String, bool),
    Delete(Value, String),
    /// Selective process termination (`terminal/cancel` or `tool_call/cancel`).
    Terminate(Value, String, terminals::CancelKind, String),
    /// Background terminal snapshot issued on `session/resume`.
    Terminals(String),
    /// An interruption requested for a thread.
    Stop(String),
    /// `thread/unsubscribe` for a session the client is closing.
    Unload(String),
    Quiet,
}

/// A request to the client that has not been answered.
enum Lent {
    List(Box<lent::Opening>),
    /// The donor request awaiting a tool result, and the row it belongs to.
    Call {
        donor: Value,
        thread: String,
        tool: String,
    },
}

impl Asked {
    fn holds_settings(&self, sid: &str) -> bool {
        match self {
            Self::Settings(_, thread, _) => thread == sid,
            Self::Thread(opening, _)
            | Self::SetupSettings(opening, _, _)
            | Self::SetupSkills(opening, _, _) => opening
                .resume
                .as_ref()
                .is_some_and(|(thread, _)| thread == sid),
            _ => false,
        }
    }

    fn read_client(&self) -> Option<&Value> {
        match self {
            Self::Status(id, _)
            | Self::Auth(Some(id))
            | Self::Quota(id)
            | Self::PreviewSkills(id, _, _) => Some(id),
            Self::List(listing) => Some(&listing.client),
            Self::PreviewThread(preview)
            | Self::PreviewConfig(preview)
            | Self::PreviewModels(preview) => Some(&preview.client),
            _ => None,
        }
    }
}

struct QueuedPrompt {
    id: Value,
    prompt: Value,
    input: prompt::Input,
}

#[derive(Default)]
struct Session {
    selected: options::Selected,
    cwd: String,
    skills: skills::Skills,
    activity: Option<String>,
    /// Work was asked for and the donor has not named it yet.
    starting: bool,
    primary_receipt: Option<String>,
    compacting: bool,
    held: VecDeque<QueuedPrompt>,
    /// `session/close` requests, answered once the work has ended.
    closing: Vec<Value>,
    /// The client asked to interrupt the active work.
    cancel: bool,
    /// Namespace of the lent tools to the server that holds them.
    servers: HashMap<String, String>,
    usage: Value,
    /// Items whose text has already streamed.
    streamed: std::collections::HashSet<String>,
    /// The working directory of a new session that has no name yet.
    unnamed: Option<String>,
    /// A manual rename supersedes both a pending and a running title thread.
    naming: bool,
    /// Process-backed commands tracked for terminal output and selective cancellation.
    terminals: terminals::Terminals,
}

impl Session {
    fn working(&self) -> bool {
        self.starting || self.activity.is_some() || self.compacting
    }

    fn cancel_held(&mut self) -> Vec<Out> {
        self.held.drain(..).map(|q| cancelled(q.id)).collect()
    }
}

#[derive(Default)]
struct Bridge {
    config: Map<String, Value>,
    workspace_catalog: Option<workspace::Catalogs>,
    next: u64,
    asked: HashMap<u64, Asked>,
    lent: HashMap<String, Lent>,
    models: Vec<Value>,
    sessions: HashMap<String, Session>,
    /// Side threads by their id, each naming a session.
    titles: HashMap<String, title::Title>,
    auth: Option<Value>,
    access: auth::Access,
    permissions: permissions::Permissions,
    quota: quota::Quota,
    /// The cursors announced for each thread, oldest first, by the activity each stands
    /// before. Closing or resuming a session does not invalidate them.
    cursors: HashMap<String, Vec<String>>,
    /// The client can take a rewind.
    rewind: bool,
    skill_commands: bool,
    skills_revision: u64,
    /// `initialize` has been answered.
    ready: bool,
}

fn result(id: Value, body: Value) -> Out {
    Out::Client(crate::acp::result(id, body))
}

fn error(id: Value, code: i64, message: &str) -> Out {
    Out::Client(crate::acp::error(id, code, message))
}

fn cancelled(id: Value) -> Out {
    error(id, -32800, "Request cancelled")
}

/// A session the client cannot use again, in the protocol's words.
fn unknown(client: Value, sid: &str) -> Out {
    Out::Client(crate::acp::missing(client, sid, "Session not found"))
}

fn update(sid: &str, body: Value) -> Out {
    Out::Client(crate::acp::update(sid, body))
}

fn quota_update(body: Value) -> Out {
    Out::Client(crate::acp::notification("quota/status_update", body))
}

fn auth_update(body: Value) -> Out {
    Out::Client(crate::acp::notification("auth/status_update", body))
}

fn donor_reply(id: Value, body: Value) -> Out {
    Out::Donor(json!({"id":id,"result":body}))
}

fn running(sid: &str) -> Out {
    update(
        sid,
        json!({"sessionUpdate":"state_update","state":"running"}),
    )
}

impl Bridge {
    fn ask(&mut self, step: Asked, method: &str, params: Value) -> Out {
        self.next += 1;
        self.asked.insert(self.next, step);
        Out::Donor(json!({"id":self.next,"method":method,"params":params}))
    }

    /// The caller's settings for every thread. Without a delay of its own, a thread stays
    /// loaded for a minute after it is closed, and its background commands with it.
    fn settings(&self) -> Map<String, Value> {
        let mut config = self.config.clone();
        config.insert("thread_unload_delay_secs".into(), json!(0));
        config
    }

    fn selectors(&self, model: &str, effort: Option<&str>, controls: &options::Controls) -> Value {
        let listed: Vec<Value> = self
            .models
            .iter()
            .filter(|m| m["hidden"] != true)
            .map(|m| json!({"value":m["model"],"name":m["displayName"],"description":m["description"]}))
            .collect();
        let efforts: Vec<Value> = self
            .models
            .iter()
            .find(|m| m["model"] == model)
            .and_then(|m| m["supportedReasoningEfforts"].as_array())
            .into_iter()
            .flatten()
            .map(|e| json!({"value":e["reasoningEffort"],"name":e["reasoningEffort"],"description":e["description"]}))
            .collect();
        let mut selectors = vec![
            json!({"type":"select","configId":"model","category":"model",
            "name":"Model","currentValue":model,"options":listed}),
        ];
        if let Some(effort) = effort.filter(|_| !efforts.is_empty()) {
            selectors.push(
                json!({"type":"select","configId":"reasoning_effort","category":"thought_level",
                "name":"Reasoning","currentValue":effort,"options":efforts}),
            );
        }
        selectors.extend(controls.selectors(self.model(model)));
        Value::Array(selectors)
    }

    fn model(&self, id: &str) -> &Value {
        self.models
            .iter()
            .find(|m| m["model"] == id)
            .unwrap_or(&Value::Null)
    }

    fn session_selectors(&self, selected: &options::Selected) -> Value {
        self.selectors(
            &selected.model,
            selected.effort.as_deref(),
            &selected.controls,
        )
    }

    fn client(&mut self, frame: Value) -> Vec<Out> {
        let id = frame["id"].clone();
        let Some(method) = frame["method"].as_str() else {
            return self.answered_by_client(&frame);
        };
        let p = &frame["params"];
        let sid = p["sessionId"].as_str().unwrap_or_default().to_owned();
        match method {
            "initialize" if p["protocolVersion"] == 2 => {
                self.access.url = p["capabilities"]["elicitation"]["url"].is_object();
                self.rewind = p["capabilities"]["session"]["rewind"].is_object();
                self.skill_commands = p["capabilities"]["session"]["commands"]["skill"].is_object();
                vec![self.ask(
                    Asked::Init(id),
                    "initialize",
                    json!({"clientInfo":{"name":"roger","version":env!("CARGO_PKG_VERSION")},
                        "capabilities":{"experimentalApi":true}}),
                )]
            }
            "initialize" => vec![error(id, -32602, "Expected ACP protocol version 2")],
            "session/new" => self.open(id, p, None, None),
            "session/resume" if !sid.is_empty() => {
                let from = &p["replayFrom"];
                if !from.is_null() && from["type"] != "start" {
                    return vec![error(id, -32602, "Unknown replayFrom")];
                }
                if self
                    .sessions
                    .get(&sid)
                    .is_some_and(|s| !s.closing.is_empty())
                {
                    return vec![error(id, -32603, "The session is closing")];
                }
                self.open(id, p, Some((sid, !from.is_null())), None)
            }
            "session/close" => self.close(id, &sid),
            "session/cancel" => self.cancel(&sid),
            "$/cancel_request" if id.is_null() => self.cancel_request(&p["requestId"]),
            "mcp/message" if id.is_null() => self.progress(p).into_iter().collect(),
            _ if id.is_null() => Vec::new(),
            "session/prompt" => self.prompt(id, &sid, p),
            "session/set_config_option" => self.select(id, &sid, p),
            "session/set_title" => {
                let title = p["title"].as_str().unwrap_or_default().trim();
                if sid.is_empty() || title.is_empty() {
                    return vec![error(id, -32602, "Expected a session and a nonempty title")];
                }
                if let Some(session) = self.sessions.get_mut(&sid) {
                    session.unnamed = None;
                    session.naming = false;
                }
                // The donor also accepts a persisted thread that is not loaded here.
                let params = json!({"threadId":sid,"name":title});
                vec![self.ask(
                    Asked::Rename(id, sid, title.into()),
                    "thread/name/set",
                    params,
                )]
            }
            "session/options" => self.preview(id, p),
            "auth/login" | "auth/logout" => self.account_request(id, method, p),
            "auth/status" => vec![self.ask(Asked::Auth(Some(id)), "account/read", json!({}))],
            "quota/status" => {
                let params = json!({"excludeResetCreditDetails":true});
                vec![self.ask(Asked::Quota(id), "account/rateLimits/read", params)]
            }
            "session/fork" if !sid.is_empty() => {
                let before = p["cursorId"].as_str().map(str::to_owned);
                if !p["cursorId"].is_null() && !before.as_ref().is_some_and(|c| self.holds(&sid, c))
                {
                    return vec![error(id, -32602, "Unknown cursorId")];
                }
                self.open(id, p, None, Some((sid, before)))
            }
            "session/rewind" => {
                let open = self.sessions.get(&sid);
                if !open.is_some_and(|s| s.closing.is_empty()) {
                    return vec![unknown(id, &sid)];
                }
                // The donor stops the work before it looks for the cut point.
                let cursor = p["cursorId"].as_str().unwrap_or_default().to_owned();
                if !self.rewind || !self.holds(&sid, &cursor) {
                    return vec![error(id, -32602, "Unknown cursorId")];
                }
                let mut out = self.withdraw(&sid);
                if let Some(session) = self.sessions.get_mut(&sid) {
                    out.extend(session.cancel_held());
                }
                let params = json!({"threadId":sid,"beforeTurnId":cursor});
                out.push(self.ask(Asked::Rewind(id, sid, cursor), "thread/revert", params));
                out
            }
            "session/list" => match stored::Listing::new(id.clone(), p) {
                Ok(listing) => vec![self.list(listing)],
                Err(message) => vec![error(id, -32602, message)],
            },
            "session/status" | "session/archive" | "session/unarchive" | "session/delete"
                if sid.is_empty() =>
            {
                vec![error(id, -32602, "Expected a session")]
            }
            "session/delete" => {
                let mut out = Vec::new();
                if self.sessions.get(&sid).is_some_and(Session::working) {
                    out = self.cancel(&sid);
                    out.extend(self.withdraw(&sid));
                }
                let params = json!({"threadId":sid});
                out.push(self.ask(Asked::Delete(id, sid), "thread/delete", params));
                out
            }
            "session/status" => {
                let params = json!({"threadId":sid});
                vec![self.ask(Asked::Status(id, sid), "thread/read", params)]
            }
            "session/archive" | "session/unarchive" => {
                let archive = method == "session/archive";
                let native = if archive {
                    "thread/archive"
                } else {
                    "thread/unarchive"
                };
                let params = json!({"threadId":sid});
                vec![self.ask(Asked::Archive(id, sid, archive), native, params)]
            }
            "terminal/cancel" | "tool_call/cancel" => {
                let (kind, field) = if method == "terminal/cancel" {
                    (terminals::CancelKind::Terminal, "terminalId")
                } else {
                    (terminals::CancelKind::ToolCall, "toolCallId")
                };
                let Some(target_id) = p[field].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Missing cancellation target ID")];
                };
                let Some(session) = self.sessions.get_mut(&sid).filter(|s| s.closing.is_empty())
                else {
                    return vec![unknown(id, &sid)];
                };
                let Some((item_id, process_id)) = session.terminals.prepare_cancel(kind, target_id)
                else {
                    return vec![error(
                        id,
                        -32602,
                        "Target is not an active cancellable process",
                    )];
                };
                let params = json!({"threadId":sid,"processId":process_id});
                vec![self.ask(
                    Asked::Terminate(id, sid, kind, item_id),
                    "thread/backgroundTerminals/terminate",
                    params,
                )]
            }
            _ => vec![error(id, -32601, "Method not found")],
        }
    }

    fn list(&mut self, listing: stored::Listing) -> Out {
        let params = listing.params();
        self.ask(Asked::List(listing), "thread/list", params)
    }

    /// End the session's work, then leave the thread. The client hears how the work ended
    /// before its close is answered, and nothing after.
    fn close(&mut self, id: Value, sid: &str) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(sid) else {
            let params = json!({"threadId":sid});
            let unsubscribe = self.ask(Asked::Quiet, "thread/unsubscribe", params);
            return vec![unsubscribe, result(id, json!({}))];
        };
        session.closing.push(id);
        if session.closing.len() > 1 {
            return Vec::new();
        }
        // A call the donor makes from here on is refused.
        session.servers.clear();
        if !session.working() {
            return vec![self.unload(sid)];
        }
        let mut out = self.cancel(sid);
        out.extend(self.withdraw(sid));
        out
    }

    fn unload(&mut self, sid: &str) -> Out {
        let params = json!({"threadId":sid});
        self.ask(Asked::Unload(sid.into()), "thread/unsubscribe", params)
    }

    /// Take back the lent tool calls the client still holds for a thread.
    fn withdraw(&mut self, sid: &str) -> Vec<Out> {
        let mut out = self.permissions.withdraw(sid, None);
        out.extend(self.withdraw_lent(sid, None));
        out
    }

    fn withdraw_lent(&mut self, sid: &str, item: Option<&str>) -> Vec<Out> {
        let mut out = Vec::new();
        self.lent.retain(|key, step| {
            let held = matches!(step, Lent::Call { thread, tool, .. }
                if thread == sid && item.is_none_or(|id| id == tool));
            if held {
                out.push(Out::Client(crate::acp::cancel(key.clone())));
            }
            !held
        });
        out
    }

    /// The donor no longer has the thread open: drop the session and answer its closes.
    fn release(&mut self, sid: &str) -> Vec<Out> {
        let mut out = self.withdraw(sid);
        if let Some(mut session) = self.sessions.remove(sid) {
            out.extend(session.cancel_held());
            out.extend(session.closing.into_iter().map(|id| result(id, json!({}))));
        }
        out
    }

    /// The donor stops the work of a thread it archives, and unloads it.
    fn archived(&mut self, id: Value, sid: &str, archive: bool) -> Vec<Out> {
        let mut out = if archive {
            self.release(sid)
        } else {
            Vec::new()
        };
        out.push(result(id, json!({})));
        out
    }

    fn holds(&self, sid: &str, cursor: &str) -> bool {
        let cursors = self.cursors.get(sid);
        cursors.is_some_and(|held| held.iter().any(|c| c == cursor))
    }

    /// Answer `session/options` without starting or loading a thread.
    fn preview(&mut self, id: Value, p: &Value) -> Vec<Out> {
        let preview = match options::Preview::new(id.clone(), p) {
            Ok(preview) => preview,
            Err(message) => return vec![error(id, -32602, message)],
        };
        let Some(sid) = &preview.session else {
            return vec![self.preview_config(preview)];
        };
        if let Some(open) = self.sessions.get(sid).filter(|s| s.closing.is_empty()) {
            let selectors = self.session_selectors(&open.selected);
            return self.preview_skills(id, preview.cwd, selectors);
        }
        let params = json!({"threadId":sid});
        vec![self.ask(Asked::PreviewThread(preview), "thread/read", params)]
    }

    fn preview_config(&mut self, mut preview: options::Preview) -> Out {
        // What is passed to each thread comes before the donor's own files.
        let own = Value::Object(self.config.clone());
        preview.learn(&own, "model", "model_reasoning_effort");
        let params = json!({"cwd":preview.cwd});
        self.ask(Asked::PreviewConfig(preview), "config/read", params)
    }

    fn open(
        &mut self,
        id: Value,
        p: &Value,
        resume: Option<(String, bool)>,
        fork: Option<(String, Option<String>)>,
    ) -> Vec<Out> {
        let Some(cwd) = p["cwd"]
            .as_str()
            .filter(|cwd| std::path::Path::new(cwd).is_absolute())
        else {
            return vec![error(id, -32602, "Expected absolute cwd")];
        };
        let choices = match options::initial(p) {
            Ok(choices) => choices,
            Err(message) => return vec![error(id, -32602, message)],
        };
        let mut opening = match lent::Opening::new(id.clone(), cwd, p) {
            Ok(opening) => opening,
            Err(message) => return vec![error(id, -32602, message)],
        };
        opening.resume = resume;
        opening.fork = fork;
        opening.choices = choices;
        self.list_or_start(opening)
    }

    /// Read every lent server's tools, then the model list, then start the thread.
    fn list_or_start(&mut self, opening: Box<lent::Opening>) -> Vec<Out> {
        if let Some((key, request)) = opening.list(&mut self.next) {
            self.lent.insert(key, Lent::List(opening));
            return vec![Out::Client(request)];
        }
        if self.models.is_empty() {
            return vec![self.ask(Asked::Models(Some(opening)), "model/list", json!({}))];
        }
        let source = opening.fork.as_ref().map(|(sid, _)| sid).or_else(|| {
            opening.resume.as_ref().map(|(sid, _)| sid).filter(|sid| {
                !self.sessions.contains_key(*sid)
                    && opening.choices.iter().any(|(name, _)| {
                        matches!(name.as_str(), "model" | "speed" | "reasoning_effort")
                    })
            })
        });
        if let Some(sid) = source {
            let params = json!({"threadId":sid});
            return vec![self.ask(Asked::Source(opening), "thread/read", params)];
        }
        if opening.resume.is_none() {
            let params = json!({"cwd":opening.cwd});
            return vec![self.ask(Asked::StartConfig(opening), "config/read", params)];
        }
        self.open_thread(opening, &Value::Null)
    }

    fn start(
        &mut self,
        opening: Box<lent::Opening>,
        method: &str,
        mut params: Value,
        mut config: Map<String, Value>,
    ) -> Out {
        if let Some(catalog) = &self.workspace_catalog {
            workspace::apply(&mut config, catalog, opening.has_tools());
        }
        let mut overrides = Map::new();
        for field in ["model", "approvalPolicy", "serviceTier"] {
            if let Some(value) = params.get(field) {
                overrides.insert(field.into(), value.clone());
            }
        }
        if let Some(effort) = config
            .get("model_reasoning_effort")
            .filter(|v| v.is_string())
        {
            overrides.insert("effort".into(), effort.clone());
        }
        params["config"] = Value::Object(config);
        if let Some(instructions) = &opening.instructions {
            params["developerInstructions"] = json!(instructions);
        }
        self.ask(
            Asked::Thread(opening, Value::Object(overrides)),
            method,
            params,
        )
    }

    fn open_thread(&mut self, opening: Box<lent::Opening>, source: &Value) -> Vec<Out> {
        let (method, mut params, inherited) = if let Some((sid, before)) = &opening.fork {
            let path = source["path"].as_str().unwrap_or_default();
            if !std::path::Path::new(path).exists() {
                return vec![error(
                    opening.client,
                    -32603,
                    "The session has no history to fork yet",
                )];
            }
            if !opening.matches_rollout(source) {
                let message =
                    "A fork keeps the lent tools of its source; mcpServers must offer the same";
                return vec![error(opening.client, -32602, message)];
            }
            let mut params = json!({"threadId":sid,"cwd":opening.cwd,"excludeTurns":true});
            if let Some(activity) = before {
                params["beforeTurnId"] = json!(activity);
            }
            ("thread/fork", params, self.sessions.get(sid))
        } else if let Some((sid, _)) = &opening.resume {
            (
                "thread/resume",
                json!({"threadId":sid,"cwd":opening.cwd}),
                self.sessions.get(sid),
            )
        } else {
            (
                "thread/start",
                json!({"cwd":opening.cwd,"dynamicTools":opening.declared()}),
                None,
            )
        };
        let new = method == "thread/start";
        let mut base = options::Selected::default();
        if let Some(session) = inherited {
            base = session.selected.clone();
        } else if new {
            let mut configured = source.as_object().cloned().unwrap_or_default();
            configured.extend(self.config.clone());
            base.model = configured
                .get("model")
                .and_then(Value::as_str)
                .or_else(|| {
                    self.models
                        .iter()
                        .find(|m| m["isDefault"] == true)
                        .and_then(|m| m["model"].as_str())
                })
                .unwrap_or_default()
                .into();
            base.effort = configured
                .get("model_reasoning_effort")
                .and_then(Value::as_str)
                .map(str::to_owned);
            base.controls.policy = configured
                .get("approval_policy")
                .filter(|v| !v.is_null())
                .cloned()
                .unwrap_or_else(|| json!("on-request"));
            base.controls.tier = configured
                .get("service_tier")
                .and_then(Value::as_str)
                .map(str::to_owned);
        } else {
            base.read(source, "reasoningEffort");
        }
        let mut chosen = base.clone();
        let applied: BTreeSet<_> = opening
            .choices
            .iter()
            .filter_map(|(config, value)| {
                self.choose(&mut chosen, config, value)
                    .then_some(config.as_str())
            })
            .collect();
        let mut config = self.settings();
        let fork = method == "thread/fork";
        let pin_model = fork
            || applied.contains("model")
            || applied.contains("reasoning_effort")
            || applied.contains("speed")
            || chosen.controls.tier.is_some();
        if pin_model && !chosen.model.is_empty() {
            params["model"] = json!(chosen.model);
        }
        if pin_model && let Some(effort) = &chosen.effort {
            config.insert("model_reasoning_effort".into(), json!(effort));
        } else if chosen.model != base.model {
            config.remove("model_reasoning_effort");
        }
        if !chosen.controls.policy.is_null() {
            params["approvalPolicy"] = chosen.controls.policy.clone();
        }
        if applied.contains("speed")
            || inherited.is_some()
            || chosen.controls.tier.is_some()
            || base.controls.tier.is_some()
        {
            params["serviceTier"] = json!(chosen.controls.tier);
        }
        vec![self.start(opening, method, params, config)]
    }

    fn prompt(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Out> {
        let open = self.sessions.get_mut(sid);
        let Some(session) = open.filter(|s| s.closing.is_empty()) else {
            return vec![unknown(id, sid)];
        };
        let steering = match steering_request(p) {
            Ok(steering) => steering,
            Err(message) => return vec![error(id, -32602, message)],
        };
        let input = match prompt::lower(&p["prompt"], &session.skills) {
            Ok(input) => input,
            Err(message) => return vec![error(id, -32602, message)],
        };
        let prompt = p["prompt"].clone();
        if let Some(target) = steering {
            if input.compact {
                return vec![error(id, -32602, "Compaction cannot steer active work")];
            }
            let Some(activity) = session.activity.as_deref().filter(|_| {
                !session.cancel
                    && !session.compacting
                    && session.primary_receipt.as_deref() == Some(target)
            }) else {
                return vec![error(id, -32000, "No matching primary prompt for steering")];
            };
            let message = uuid::Uuid::now_v7().to_string();
            let steer = json!({"threadId":sid,"expectedTurnId":activity,"clientUserMessageId":message,"input":input.blocks});
            return vec![self.ask(
                Asked::Steer(sid.into(), id, message, prompt),
                "turn/steer", // vocab-allow: donor method
                steer,
            )];
        }
        session.held.push_back(QueuedPrompt { id, prompt, input });
        self.dispatch(sid)
    }

    fn dispatch(&mut self, sid: &str) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        if session.working()
            || !session.closing.is_empty()
            || self.asked.values().any(|step| {
                step.holds_settings(sid)
                    || matches!(step, Asked::Rewind(_, thread, _) if thread == sid)
            })
        {
            return Vec::new();
        }
        let mut rejected = Vec::new();
        let queued = loop {
            let Some(mut queued) = session.held.pop_front() else {
                return rejected;
            };
            if let Some(skill) = queued
                .input
                .blocks
                .first_mut()
                .filter(|b| b["type"] == "skill")
            {
                let Some(path) = skill["name"]
                    .as_str()
                    .and_then(|name| session.skills.path(name))
                else {
                    rejected.push(error(
                        queued.id,
                        -32602,
                        "Skill not offered in this session",
                    ));
                    continue;
                };
                skill["path"] = json!(path);
            }
            break queued;
        };
        let QueuedPrompt { id, prompt, input } = queued;
        let message = uuid::Uuid::now_v7().to_string();
        session.cancel = false;
        session.starting = true;
        if input.compact {
            let params = json!({"threadId":sid});
            session.compacting = true;
            rejected.extend([
                running(sid),
                self.ask(
                    Asked::Compact(sid.into(), id, message, prompt),
                    "thread/compact/start",
                    params,
                ),
            ]);
            return rejected;
        }
        let input = input.blocks;
        session.primary_receipt = Some(message.clone());
        let mut start = json!({"threadId":sid,"clientUserMessageId":message,"input":input,"model":session.selected.model,"summary":"auto",
            "serviceTier":session.selected.controls.tier});
        if let Some(effort) = &session.selected.effort {
            start["effort"] = json!(effort);
        }
        let words = input.iter().find_map(|block| block["text"].as_str());
        let side = match (words, session.unnamed.take()) {
            (Some(words), Some(cwd)) => {
                Some(title::Title::new(sid, &cwd, words, &session.selected.model))
            }
            _ => None,
        };
        if side.is_some() {
            session.naming = true;
        }
        let mut out = rejected;
        out.push(self.ask(
            Asked::Prompt(sid.into(), id, message, prompt),
            "turn/start", // vocab-allow: donor field or method
            start,
        ));
        if let Some(side) = side {
            let mut settings = self.settings();
            if let Some(catalog) = &self.workspace_catalog {
                workspace::apply(&mut settings, catalog, true);
            }
            let params = side.thread(&settings);
            out.push(self.ask(Asked::Side(side), "thread/start", params));
        }
        out
    }

    /// Set one option. `false` where it is not offered.
    fn choose(&self, selected: &mut options::Selected, config: &str, value: &str) -> bool {
        match config {
            "model"
                if self
                    .models
                    .iter()
                    .any(|m| m["hidden"] != true && m["model"] == value) =>
            {
                selected.model = value.into();
                self.clamp(selected);
                true
            }
            "reasoning_effort"
                if self
                    .models
                    .iter()
                    .any(|m| m["model"] == selected.model && options::offers_effort(m, value)) =>
            {
                selected.effort = Some(value.into());
                true
            }
            "mode"
                if selected.controls.policy.is_null() || selected.controls.policy.is_string() =>
            {
                selected.controls.set_mode(value)
            }
            "speed" => selected
                .controls
                .set_speed(self.model(&selected.model), value),
            _ => false,
        }
    }

    fn clamp(&self, selected: &mut options::Selected) {
        let model = self.model(&selected.model);
        selected.controls.clamp_speed(model);
        if !model.is_null() {
            selected.effort = selected
                .effort
                .take()
                .filter(|e| options::offers_effort(model, e))
                .or_else(|| {
                    model["defaultReasoningEffort"]
                        .as_str()
                        .filter(|e| options::offers_effort(model, e))
                        .map(str::to_owned)
                });
        }
    }

    fn select(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Out> {
        let config = p["configId"].as_str().unwrap_or_default();
        let value = p["value"].as_str().unwrap_or_default();
        let Some(session) = self.sessions.get(sid).filter(|s| s.closing.is_empty()) else {
            return vec![unknown(id, sid)];
        };
        let mut selected = session.selected.clone();
        if p["type"] != "id" || !self.choose(&mut selected, config, value) {
            return vec![error(id, -32602, "Unknown selector value")];
        }
        if self.asked.values().any(|step| step.holds_settings(sid)) {
            return vec![error(id, -32000, "A configuration change is pending")];
        }
        let mut params = selected.delta(&session.selected);
        if selected == session.selected {
            return vec![result(
                id,
                json!({"configOptions":self.session_selectors(&selected)}),
            )];
        }
        params["threadId"] = json!(sid);
        vec![self.ask(
            Asked::Settings(id, sid.into(), selected),
            "thread/settings/update",
            params,
        )]
    }

    fn cancel(&mut self, sid: &str) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        let mut out = session.cancel_held();
        out.extend(self.permissions.withdraw(sid, None));
        if session.working()
            && !std::mem::replace(&mut session.cancel, true)
            && let Some(activity) = session.activity.clone()
        {
            out.push(self.interrupt(sid, &activity));
        }
        out
    }

    fn interrupt(&mut self, sid: &str, activity: &str) -> Out {
        self.ask(
            Asked::Stop(sid.into()),
            "turn/interrupt", // vocab-allow: donor method
            json!({"threadId":sid,"turnId":activity}),
        )
    }

    fn cancel_request(&mut self, target: &Value) -> Vec<Out> {
        if !target.is_string() && !target.is_i64() && !target.is_u64() {
            return Vec::new();
        }
        if let Some(out) = self.cancel_login(target) {
            return out;
        }
        for session in self.sessions.values_mut() {
            if let Some(i) = session.held.iter().position(|q| &q.id == target) {
                session.held.remove(i);
                return vec![cancelled(target.clone())];
            }
        }
        let native = self
            .asked
            .iter()
            .find_map(|(id, step)| (step.read_client() == Some(target)).then_some(*id));
        if let Some(id) = native {
            // No cancellation handshake is needed: a late read result has no pending action.
            self.asked.remove(&id);
            return vec![cancelled(target.clone())];
        }
        Vec::new()
    }

    // The ACP boundary checked the live (serverId, requestId) pair. The
    // adapter is the MCP consumer for a lent tool, not the native MCP client.
    fn progress(&self, note: &Value) -> Option<Out> {
        let key = note["requestId"].as_str()?;
        let Lent::Call { thread, tool, .. } = self.lent.get(key)? else {
            return None;
        };
        let params = &note["params"];
        if note["method"] != "notifications/progress"
            || params["progressToken"] != key
            || !params["progress"].is_number()
        {
            return None;
        }
        let mut output = json!({"progress":params["progress"]});
        if params["total"].is_number() {
            output["progressTotal"] = params["total"].clone();
        }
        if params["message"].is_string() {
            output["progressMessage"] = params["message"].clone();
        }
        Some(update(
            thread,
            json!({"sessionUpdate":"tool_call_update",
            "toolCallId":tool,"rawOutput":output}),
        ))
    }

    fn answered_by_client(&mut self, frame: &Value) -> Vec<Out> {
        if let Some(out) = self.login_reply(frame) {
            return out;
        }
        if let Some(out) = self.permissions.answer(frame) {
            return vec![out];
        }
        let Some(step) = frame["id"].as_str().and_then(|key| self.lent.remove(key)) else {
            return Vec::new();
        };
        match step {
            Lent::List(mut opening) => match opening.listed(&frame["result"]["result"]) {
                Ok(()) => self.list_or_start(opening),
                Err(message) => vec![error(opening.client, -32603, message)],
            },
            Lent::Call { donor, .. } => vec![donor_reply(donor, lent::outcome(frame))],
        }
    }

    fn donor(&mut self, frame: Value) -> Vec<Out> {
        match (frame["method"].as_str(), frame.get("id")) {
            (Some(method), Some(id)) => self.donor_asks(method, id.clone(), &frame["params"]),
            (Some(method), None) => self.notice(method, &frame["params"]),
            _ => match frame["id"].as_u64().and_then(|id| self.asked.remove(&id)) {
                Some(step) => self.answered(step, &frame),
                None => Vec::new(),
            },
        }
    }

    fn answered(&mut self, step: Asked, frame: &Value) -> Vec<Out> {
        if let Some(said) = frame.get("error").filter(|e| !e.is_null()) {
            let failed = |id| {
                error(
                    id,
                    -32603,
                    said["message"].as_str().unwrap_or("The donor failed"),
                )
            };
            let missing = stored::missing(said);
            return match step {
                Asked::Init(id) => vec![failed(id)],
                Asked::SetupSkills(opening, thread, revision) => {
                    self.skills_opened(opening, thread, revision, &Value::Null)
                }
                Asked::PreviewSkills(id, _, selectors) => {
                    Self::preview_result(id, selectors, skills::Skills::default())
                }
                Asked::RefreshSkills(revision, cwds) => {
                    self.skills_refreshed(revision, &cwds, &Value::Null)
                }
                Asked::Steer(_, id, _, _) => vec![failed(id)],
                Asked::Prompt(sid, id, _, _) | Asked::Compact(sid, id, _, _) => {
                    let mut out = vec![failed(id)];
                    if let Some(session) = self.sessions.get_mut(&sid)
                        && session.starting
                    {
                        session.starting = false;
                        session.primary_receipt = None;
                        session.cancel = false;
                        if std::mem::take(&mut session.compacting) {
                            out.push(update(
                                &sid,
                                items::ended(&sid, &json!({"error":said}), Value::Null),
                            ));
                        }
                        out.extend(self.after_work(&sid));
                    }
                    out
                }
                // Nothing was running, so no terminal update will follow.
                Asked::Stop(sid) => {
                    let waiting = |s: &Session| s.activity.is_some() && !s.closing.is_empty();
                    if self.sessions.get(&sid).is_some_and(waiting) {
                        vec![self.unload(&sid)]
                    } else {
                        Vec::new()
                    }
                }
                Asked::Unload(sid) => self.release(&sid),
                Asked::Archive(id, sid, archive) if missing => {
                    let (method, params) = stored::already(&sid, archive);
                    vec![self.ask(Asked::Already(id, sid, archive), method, params)]
                }
                Asked::Rewind(id, sid, _) => {
                    let mut out = vec![if missing {
                        unknown(id, &sid)
                    } else {
                        failed(id)
                    }];
                    out.extend(self.dispatch(&sid));
                    out
                }
                Asked::Rename(id, sid, _)
                | Asked::Status(id, sid)
                | Asked::Already(id, sid, _)
                | Asked::Delete(id, sid)
                    if missing =>
                {
                    vec![unknown(id, &sid)]
                }
                Asked::Rename(id, _, _)
                | Asked::Status(id, _)
                | Asked::Archive(id, _, _)
                | Asked::Delete(id, _)
                | Asked::Already(id, _, _) => vec![failed(id)],
                Asked::List(listing) => {
                    let message = said["message"].as_str().unwrap_or("The donor failed");
                    let bad = message.starts_with("invalid cursor:");
                    vec![error(
                        listing.client,
                        if bad { -32602 } else { -32603 },
                        message,
                    )]
                }
                Asked::Settings(id, sid, _) => {
                    let mut out = vec![failed(id)];
                    out.extend(self.dispatch(&sid));
                    out
                }
                Asked::StartConfig(opening) => vec![failed(opening.client)],
                Asked::Models(Some(opening))
                | Asked::Thread(opening, _)
                | Asked::Source(opening)
                | Asked::SetupSettings(opening, _, _)
                | Asked::ThreadReady(opening, _) => {
                    let resumed = opening.resume.map(|(sid, _)| sid);
                    match resumed.or(opening.fork.map(|(sid, _)| sid)) {
                        Some(sid) if missing => vec![unknown(opening.client, &sid)],
                        _ => vec![failed(opening.client)],
                    }
                }
                Asked::PreviewThread(preview)
                | Asked::PreviewConfig(preview)
                | Asked::PreviewModels(preview) => match preview.session {
                    Some(sid) if missing => vec![unknown(preview.client, &sid)],
                    _ => vec![failed(preview.client)],
                },
                Asked::Account(step) => self.account_answer(step, frame),
                Asked::Auth(client) => self.deliver_auth(client, quota::auth_error(said)),
                Asked::Quota(id) => {
                    let message = said["message"].as_str().unwrap_or_default();
                    if message.ends_with("account authentication required to read rate limits") {
                        vec![error(id, -32000, "Authentication required")]
                    } else if message.starts_with("chatgpt authentication required") {
                        // Signed in with a key: the account has no such limits.
                        vec![result(id, self.quota.read(&Value::Null))]
                    } else {
                        vec![failed(id)]
                    }
                }
                Asked::Models(None) | Asked::Side(_) | Asked::Quiet | Asked::Terminals(_) => {
                    Vec::new()
                }
                Asked::Terminate(id, sid, kind, item_id) => {
                    let raced_done = self
                        .sessions
                        .get_mut(&sid)
                        .is_some_and(|s| s.terminals.cancel_answered(kind, &item_id, false));
                    if raced_done {
                        vec![result(id, json!({}))]
                    } else {
                        vec![error(id, -32602, "Process could not be terminated")]
                    }
                }
            };
        }
        self.answered_ok(step, frame)
    }

    fn answered_ok(&mut self, step: Asked, frame: &Value) -> Vec<Out> {
        let v = &frame["result"];
        match step {
            Asked::Thread(opening, overrides) => {
                self.thread_opened(opening, frame.clone(), overrides)
            }
            Asked::SetupSettings(opening, mut thread, overrides) => {
                for (key, value) in overrides.as_object().into_iter().flatten() {
                    let field = if key == "effort" {
                        "reasoningEffort"
                    } else {
                        key
                    };
                    thread["result"][field] = value.clone();
                }
                self.open_skills(opening, thread)
            }
            Asked::SetupSkills(opening, thread, revision) => {
                self.skills_opened(opening, thread, revision, v)
            }
            Asked::PreviewSkills(id, cwd, selectors) => {
                Self::preview_result(id, selectors, skills::Skills::read(v, &cwd))
            }
            Asked::RefreshSkills(revision, cwds) => self.skills_refreshed(revision, &cwds, v),
            Asked::Init(id) => {
                self.ready = true;
                let mut prompt = json!({"image":{},"embeddedContext":{}});
                if self.skill_commands {
                    prompt["skill"] = json!({});
                }
                vec![
                    Out::Donor(json!({"method":"initialized"})),
                    result(
                        id,
                        // A rewind is offered on each cursor, not here.
                        json!({"protocolVersion":2,
                            "info":{"name":"roger-appserver","version":env!("CARGO_PKG_VERSION")},
                            "authMethods":self.access.methods(),
                            "capabilities":{"auth":{"status":{}},"quota":{},
                                "session":{"prompt":prompt,
                                    "mcp":{"acp":{}},"title":{},"systemPrompt":{},
                                    "list":{},"status":{},"archive":{},"delete":{},
                                    "options":{},"fork":{},"_meta":{(STEERING):STEERING_VERSION}}}}),
                    ),
                ]
            }
            Asked::Models(opening) => {
                self.models = v["data"].as_array().cloned().unwrap_or_default();
                match (opening, self.models.is_empty()) {
                    (Some(opening), false) => self.list_or_start(opening),
                    (Some(opening), true) => {
                        vec![error(opening.client, -32603, "The donor lists no model")]
                    }
                    (None, _) => Vec::new(),
                }
            }
            Asked::ThreadReady(opening, skills) => {
                let Some(sid) = v["thread"]["id"].as_str() else {
                    return vec![error(opening.client, -32603, "The donor started no thread")];
                };
                let thread = &v["thread"];
                let status = &thread["status"];
                let mut selected = options::Selected::default();
                selected.read(v, "reasoningEffort");
                self.clamp(&mut selected);
                let mut session = Session {
                    selected,
                    cwd: Self::opening_cwd(&opening, v).into(),
                    skills,
                    servers: opening.namespaces(),
                    unnamed: (opening.resume.is_none() && opening.fork.is_none())
                        .then(|| opening.cwd.clone()),
                    ..Session::default()
                };
                let already_working = opening.resume.is_some()
                    && self.sessions.get(sid).is_some_and(Session::working);
                if opening.resume.is_some() && status["type"] == "active" && !already_working {
                    // Interruption requires the donor's current activity ID.
                    session.activity = thread["turns"] // vocab-allow: donor field or method
                        .as_array()
                        .and_then(|activities| {
                            activities
                                .iter()
                                .rev()
                                .find(|t| t["status"] == "inProgress")
                        })
                        .and_then(|activity| activity["id"].as_str())
                        .filter(|id| !id.is_empty())
                        .map(str::to_owned);
                    if session.activity.is_none() {
                        return vec![error(
                            opening.client,
                            -32603,
                            "Missing active work ID on resume",
                        )];
                    }
                }
                let selectors = self.session_selectors(&session.selected);
                let commands = session.skills.commands();
                if opening.resume.is_some()
                    && let Some(open) = self.sessions.get_mut(sid)
                {
                    // Resuming an open session changes its setup, not its in-flight work.
                    open.selected = session.selected;
                    open.servers = session.servers;
                    open.cwd = session.cwd;
                    open.skills = session.skills;
                    if !already_working {
                        open.activity = session.activity;
                    }
                } else {
                    self.sessions.insert(sid.into(), session);
                }
                let mut out = Vec::new();
                let mut body = json!({"configOptions":selectors,
                    "availableCommands":commands});
                match &opening.resume {
                    Some((_, true)) => {
                        let history = items::history(thread, self.rewind, self.skill_commands);
                        let announced = history.iter().filter_map(|u| u["cursorId"].as_str());
                        let announced = announced.map(str::to_owned).collect();
                        self.cursors.insert(sid.into(), announced);
                        out.extend(history.into_iter().map(|message| update(sid, message)));
                        out.push(update(sid, crate::acp::replay_complete()));
                    }
                    Some(_) => {}
                    None => body["sessionId"] = json!(sid),
                }
                if opening.resume.is_some() {
                    let state = stored::state(status).unwrap_or("unknown");
                    if let Some(name) = thread["name"].as_str() {
                        out.push(update(
                            sid,
                            json!({"sessionUpdate":"session_info_update","title":name}),
                        ));
                    }
                    out.push(update(
                        sid,
                        json!({"sessionUpdate":"state_update","state":state}),
                    ));
                    out.push(self.ask(
                        Asked::Terminals(sid.into()),
                        "thread/backgroundTerminals/list",
                        json!({"threadId":sid}),
                    ));
                }
                out.push(result(opening.client, body));
                out.extend(self.dispatch(sid));
                out
            }
            Asked::Prompt(sid, id, message, prompt) => {
                let current = self
                    .sessions
                    .get(&sid)
                    .is_some_and(|s| s.primary_receipt.as_ref() == Some(&message));
                let activity = v["turn"]["id"].as_str(); // vocab-allow: donor response field
                let mut out = self.inserted(&sid, id, message, prompt, activity);
                if current && let Some(activity) = activity {
                    out.extend(self.began(&sid, activity));
                }
                out
            }
            Asked::Steer(sid, id, message, prompt) | Asked::Compact(sid, id, message, prompt) => {
                self.inserted(&sid, id, message, prompt, None)
            }
            Asked::Rename(id, _, title) => vec![result(id, json!({"title":title}))],
            Asked::Status(id, sid) => match stored::status(&v["thread"]) {
                Some(body) if v["thread"]["id"] == sid.as_str() => vec![result(id, body)],
                _ => vec![error(id, -32603, "The donor reported no status")],
            },
            Asked::List(mut listing) => match listing.page(v) {
                Some(Ok(body)) => vec![result(listing.client, body)],
                Some(Err(message)) => vec![error(listing.client, -32603, message)],
                None => vec![self.list(listing)],
            },
            Asked::Archive(id, sid, archive) => self.archived(id, &sid, archive),
            Asked::Already(id, sid, archive) if stored::is_already(v, &sid, archive) => {
                self.archived(id, &sid, archive)
            }
            Asked::Already(id, sid, _) => vec![unknown(id, &sid)],
            Asked::Delete(id, sid) => {
                self.cursors.remove(&sid);
                let mut out = self.release(&sid);
                out.push(result(id, json!({})));
                out
            }
            Asked::Terminate(id, sid, kind, item_id) => {
                let terminated = v["terminated"].as_bool() == Some(true);
                let accepted = self
                    .sessions
                    .get_mut(&sid)
                    .is_some_and(|s| s.terminals.cancel_answered(kind, &item_id, terminated));
                if accepted {
                    vec![result(id, json!({}))]
                } else {
                    vec![error(id, -32602, "Process could not be terminated")]
                }
            }
            Asked::Terminals(sid) => self
                .sessions
                .get_mut(&sid)
                .map(|s| {
                    s.terminals
                        .snapshot(v)
                        .into_iter()
                        .map(|body| update(&sid, body))
                        .collect()
                })
                .unwrap_or_default(),
            // Otherwise `thread/closed` follows once the donor has let go of it.
            Asked::Unload(sid) if v["status"] == "notLoaded" => self.release(&sid),
            Asked::Unload(_) => Vec::new(),
            Asked::Source(opening) => self.open_thread(opening, &v["thread"]),
            Asked::StartConfig(opening) => self.open_thread(opening, &v["config"]),
            Asked::Settings(id, sid, selected) => {
                let Some(session) = self.sessions.get_mut(&sid) else {
                    return vec![unknown(id, &sid)];
                };
                session.selected = selected.clone();
                let mut out = vec![result(
                    id,
                    json!({"configOptions":self.session_selectors(&selected)}),
                )];
                out.extend(self.dispatch(&sid));
                out
            }
            Asked::Rewind(id, sid, cursor) => {
                if let Some(held) = self.cursors.get_mut(&sid) {
                    let later = held.iter().position(|c| *c == cursor);
                    held.truncate(later.unwrap_or(0));
                }
                let mut out = vec![
                    update(
                        &sid,
                        json!({"sessionUpdate":"session_rewound","cursorId":cursor}),
                    ),
                    result(id, json!({})),
                ];
                out.extend(self.dispatch(&sid));
                out
            }
            Asked::Account(step) => self.account_answer(step, frame),
            Asked::Auth(client) => self.deliver_auth(client, quota::auth_status(v)),
            Asked::Quota(id) => vec![result(id, self.quota.read(v))],
            Asked::PreviewThread(mut preview) => {
                preview.learn(&v["thread"], "model", "reasoningEffort");
                if preview.model.is_some() {
                    return vec![self.ask(Asked::PreviewModels(preview), "model/list", json!({}))];
                }
                vec![self.preview_config(preview)]
            }
            Asked::PreviewConfig(mut preview) => {
                preview.learn(&v["config"], "model", "model_reasoning_effort");
                vec![self.ask(Asked::PreviewModels(preview), "model/list", json!({}))]
            }
            Asked::PreviewModels(preview) => {
                self.models = v["data"].as_array().cloned().unwrap_or_default();
                let default = self.models.iter().find(|m| m["isDefault"] == true);
                let default = default.and_then(|m| m["model"].as_str());
                let Some(model) = preview.model.as_deref().or(default) else {
                    return vec![error(preview.client, -32603, "The donor lists no model")];
                };
                let controls = options::Controls {
                    policy: preview.policy,
                    tier: preview.tier,
                };
                let selectors = self.selectors(model, preview.effort.as_deref(), &controls);
                self.preview_skills(preview.client, preview.cwd, selectors)
            }
            Asked::Side(side) => {
                let Some(thread) = v["thread"]["id"].as_str() else {
                    return Vec::new();
                };
                if !self.sessions.get(&side.session).is_some_and(|s| s.naming) {
                    return vec![self.ask(
                        Asked::Quiet,
                        "thread/unsubscribe",
                        json!({"threadId":thread}),
                    )];
                }
                let params = side.ask(thread);
                self.titles.insert(thread.into(), side);
                vec![self.ask(Asked::Quiet, "turn/start", params)] // vocab-allow: donor field or method
            }
            Asked::Stop(_) | Asked::Quiet => Vec::new(),
        }
    }

    fn thread_opened(
        &mut self,
        opening: Box<lent::Opening>,
        frame: Value,
        mut overrides: Value,
    ) -> Vec<Out> {
        let reply = &frame["result"];
        let Some(sid) = reply["thread"]["id"].as_str() else {
            return vec![error(opening.client, -32603, "The donor started no thread")];
        };
        if let Some((requested, _)) = &opening.resume
            && (requested != sid || !opening.matches_rollout(&reply["thread"]))
        {
            return vec![unknown(opening.client, requested)];
        }
        // Rejoining a loaded thread can leave the existing native settings intact.
        if opening.resume.is_some() {
            overrides
                .as_object_mut()
                .expect("settings object")
                .retain(|key, value| {
                    let field = if key == "effort" {
                        "reasoningEffort"
                    } else {
                        key
                    };
                    reply.get(field).unwrap_or(&Value::Null) != value
                });
            if overrides
                .as_object()
                .is_some_and(|fields| !fields.is_empty())
            {
                let mut params = overrides.clone();
                params["threadId"] = json!(sid);
                return vec![self.ask(
                    Asked::SetupSettings(opening, frame, overrides),
                    "thread/settings/update",
                    params,
                )];
            }
        }
        self.open_skills(opening, frame)
    }

    fn open_skills(&mut self, opening: Box<lent::Opening>, reply: Value) -> Vec<Out> {
        if self.skill_commands {
            self.setup_skills(opening, reply)
        } else {
            self.answered_ok(
                Asked::ThreadReady(opening, skills::Skills::default()),
                &reply,
            )
        }
    }

    fn opening_cwd<'a>(opening: &'a lent::Opening, reply: &'a Value) -> &'a str {
        reply["cwd"].as_str().unwrap_or(&opening.cwd)
    }

    fn setup_skills(&mut self, opening: Box<lent::Opening>, thread: Value) -> Vec<Out> {
        let params =
            json!({"cwds":[Self::opening_cwd(&opening, &thread["result"])],"forceReload":true});
        vec![self.ask(
            Asked::SetupSkills(opening, thread, self.skills_revision),
            "skills/list",
            params,
        )]
    }

    fn skills_opened(
        &mut self,
        opening: Box<lent::Opening>,
        thread: Value,
        revision: u64,
        reply: &Value,
    ) -> Vec<Out> {
        if revision != self.skills_revision {
            return self.setup_skills(opening, thread);
        }
        let skills = skills::Skills::read(reply, Self::opening_cwd(&opening, &thread["result"]));
        self.answered_ok(Asked::ThreadReady(opening, skills), &thread)
    }

    fn preview_skills(&mut self, id: Value, cwd: String, selectors: Value) -> Vec<Out> {
        if !self.skill_commands {
            return Self::preview_result(id, selectors, skills::Skills::default());
        }
        let params = json!({"cwds":[cwd],"forceReload":true});
        vec![self.ask(
            Asked::PreviewSkills(id, cwd, selectors),
            "skills/list",
            params,
        )]
    }

    fn preview_result(id: Value, selectors: Value, skills: skills::Skills) -> Vec<Out> {
        vec![result(
            id,
            json!({"configOptions":selectors,"availableCommands":skills.commands()}),
        )]
    }

    fn refresh_skills(&mut self) -> Vec<Out> {
        if !self.skill_commands {
            return Vec::new();
        }
        self.skills_revision += 1;
        let mut cwds = BTreeSet::new();
        for session in self.sessions.values_mut().filter(|s| s.closing.is_empty()) {
            session.skills = skills::Skills::default();
            cwds.insert(session.cwd.clone());
        }
        if cwds.is_empty() {
            return Vec::new();
        }
        let params = json!({"cwds":cwds,"forceReload":true});
        vec![self.ask(
            Asked::RefreshSkills(self.skills_revision, cwds),
            "skills/list",
            params,
        )]
    }

    fn skills_refreshed(
        &mut self,
        revision: u64,
        cwds: &BTreeSet<String>,
        reply: &Value,
    ) -> Vec<Out> {
        if revision != self.skills_revision {
            return Vec::new();
        }
        self.sessions.iter_mut().filter(|(_, session)| session.closing.is_empty() && cwds.contains(&session.cwd))
            .map(|(sid, session)| {
                session.skills = skills::Skills::read(reply, &session.cwd);
                update(sid, json!({"sessionUpdate":"available_commands_update","availableCommands":session.skills.commands()}))
            }).collect()
    }

    fn deliver_auth(&mut self, client: Option<Value>, body: Value) -> Vec<Out> {
        match client {
            Some(id) => {
                self.auth = Some(body.clone());
                vec![result(id, body)]
            }
            None if self.auth.as_ref() == Some(&body) => Vec::new(),
            None => {
                self.auth = Some(body.clone());
                vec![auth_update(body)]
            }
        }
    }

    /// The donor accepted a prompt; the optional activity ID anchors its cursor.
    fn inserted(
        &mut self,
        sid: &str,
        id: Value,
        message: String,
        prompt: Value,
        activity: Option<&str>,
    ) -> Vec<Out> {
        let mut out = vec![update(sid, crate::acp::user(&message, prompt))];
        if let Some(activity) = activity {
            let held = self.cursors.entry(sid.into()).or_default();
            held.push(activity.into());
            out.push(update(sid, items::cursor(activity, &message, self.rewind)));
        }
        out.push(result(id, crate::acp::receipt(&message)));
        out
    }

    fn donor_asks(&mut self, method: &str, id: Value, p: &Value) -> Vec<Out> {
        let sid = p["threadId"].as_str().unwrap_or_default();
        match method {
            "item/tool/call" => {
                let namespace = p["namespace"].as_str().unwrap_or_default();
                let Some(server) = self
                    .sessions
                    .get(sid)
                    .and_then(|s| s.servers.get(namespace))
                else {
                    return vec![donor_reply(id, lent::failed("No such lent tool"))];
                };
                let Some(tool) = p["callId"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![donor_reply(id, lent::failed("Missing tool call ID"))];
                };
                self.next += 1;
                let (key, request) = lent::call(self.next, server, sid, p);
                self.lent.insert(
                    key,
                    Lent::Call {
                        donor: id,
                        thread: sid.into(),
                        tool: tool.into(),
                    },
                );
                vec![Out::Client(request)]
            }
            // A donor's question is not held: it goes to the person as it came, the
            // work stops, and the next prompt answers it.
            "item/tool/requestUserInput" => {
                let asked = items::questions(&p["questions"]);
                let message = uuid::Uuid::now_v7().to_string();
                let mut out = vec![
                    update(
                        sid,
                        json!({"sessionUpdate":"agent_message","messageId":message,
                        "content":[{"type":"text","text":asked}]}),
                    ),
                    donor_reply(id, json!({"answers":{}})),
                ];
                out.extend(self.cancel(sid));
                out
            }
            "item/commandExecution/requestApproval"
            | "item/fileChange/requestApproval"
            | "item/permissions/requestApproval" => self.permission(method, id, sid, p),
            _ => vec![Out::Donor(
                json!({"id":id,"error":{"code":-32601,"message":"Method not found"}}),
            )],
        }
    }

    fn began(&mut self, sid: &str, activity: &str) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        if session.activity.as_deref() == Some(activity) {
            return Vec::new();
        }
        session.activity = Some(activity.into());
        session.starting = false;
        let mut out = if session.compacting {
            Vec::new()
        } else {
            vec![running(sid)]
        };
        if session.cancel {
            out.push(self.interrupt(sid, activity));
        }
        out
    }

    fn after_work(&mut self, sid: &str) -> Vec<Out> {
        if self
            .sessions
            .get(sid)
            .is_some_and(|s| !s.closing.is_empty())
        {
            vec![self.unload(sid)]
        } else {
            self.dispatch(sid)
        }
    }

    fn donor_closed(&mut self) -> Vec<Out> {
        let mut out: Vec<Out> = self
            .sessions
            .values_mut()
            .flat_map(Session::cancel_held)
            .collect();
        out.extend(self.asked.drain().filter_map(|(_, step)| match step {
            Asked::Prompt(_, id, _, _)
            | Asked::Steer(_, id, _, _)
            | Asked::Compact(_, id, _, _) => Some(error(id, -32603, "The donor disconnected")),
            _ => None,
        }));
        out
    }

    fn settings_changed(&mut self, sid: &str, v: &Value) -> Vec<Out> {
        if self.asked.values().any(|step| step.holds_settings(sid)) {
            return Vec::new();
        }
        let Some(session) = self.sessions.get(sid).filter(|s| s.closing.is_empty()) else {
            return Vec::new();
        };
        let mut selected = session.selected.clone();
        selected.read(v, "effort");
        self.clamp(&mut selected);
        if selected == session.selected {
            return Vec::new();
        }
        let selectors = self.session_selectors(&selected);
        self.sessions.get_mut(sid).expect("open session").selected = selected;
        vec![update(
            sid,
            json!({"sessionUpdate":"config_option_update","configOptions":selectors}),
        )]
    }

    fn notice(&mut self, method: &str, p: &Value) -> Vec<Out> {
        let sid = p["threadId"].as_str().unwrap_or_default().to_owned();
        if let Some(side) = self.titles.get_mut(&sid) {
            return match method {
                "item/completed" => {
                    side.answered(&p["item"]);
                    Vec::new()
                }
                "turn/completed" => self.name(&sid), // vocab-allow: donor field or method
                _ => Vec::new(),
            };
        }
        match method {
            "serverRequest/resolved" => {
                return self.permissions.withdraw(&sid, Some(&p["requestId"]));
            }
            "account/login/completed" => return self.login_completed(p),
            "account/rateLimits/updated" => {
                let changed = self.quota.merge(&p["rateLimits"]);
                return changed.into_iter().map(quota_update).collect();
            }
            "account/updated" => {
                if p["reason"] != "workspaceRoutingReady" {
                    self.quota.forget();
                }
                return if self.ready {
                    vec![self.ask(Asked::Auth(None), "account/read", json!({}))]
                } else {
                    Vec::new()
                };
            }
            "skills/changed" => return self.refresh_skills(),
            "thread/settings/updated" => return self.settings_changed(&sid, &p["threadSettings"]),
            _ => {}
        }
        let Some(session) = self.sessions.get_mut(&sid) else {
            return Vec::new();
        };
        match method {
            "thread/closed" => self.release(&sid),
            // vocab-allow: donor notification and field
            "turn/started" => p["turn"]["id"]
                .as_str()
                .map_or_else(Vec::new, |activity| self.began(&sid, activity)),
            // vocab-allow: donor notification
            "turn/completed" => {
                session.activity = None;
                session.primary_receipt = None;
                session.starting = false;
                session.compacting = false;
                session.cancel = false;
                session.streamed.clear();
                // vocab-allow: donor field
                let state = items::ended(&sid, &p["turn"], session.usage.take());
                let mut out = self.withdraw(&sid);
                out.push(update(&sid, state));
                out.extend(self.after_work(&sid));
                out
            }
            "item/agentMessage/delta"
            | "item/reasoning/summaryTextDelta"
            | "item/reasoning/textDelta" => {
                let Some(item) = p["itemId"].as_str() else {
                    return Vec::new();
                };
                session.streamed.insert(item.into());
                let kind = if method == "item/agentMessage/delta" {
                    "agent_message_chunk"
                } else {
                    "agent_thought_chunk"
                };
                vec![update(
                    &sid,
                    json!({"sessionUpdate":kind,"messageId":item,
                    "content":{"type":"text","text":p["delta"]}}),
                )]
            }
            "item/commandExecution/outputDelta" => {
                let (Some(item_id), Some(delta)) = (p["itemId"].as_str(), p["delta"].as_str())
                else {
                    return Vec::new();
                };
                session
                    .terminals
                    .output_delta(item_id, delta)
                    .into_iter()
                    .map(|body| update(&sid, body))
                    .collect()
            }
            "item/started" | "item/completed" => {
                let done = method == "item/completed";
                if p["item"]["type"] == "commandExecution" {
                    let tracked = if done {
                        session.terminals.completed(&p["item"])
                    } else {
                        let started = session.terminals.started(&p["item"]);
                        (!started.is_empty()).then_some(started)
                    };
                    if let Some(bodies) = tracked {
                        return bodies.into_iter().map(|body| update(&sid, body)).collect();
                    }
                }
                let items: Vec<_> = items::item(&p["item"], done, &session.streamed)
                    .into_iter()
                    .map(|body| update(&sid, body))
                    .collect();
                // An interrupted item can finish before the prompt does.
                // Retire its loan before publishing the final row.
                if done
                    && p["item"]["type"] == "dynamicToolCall"
                    && let Some(id) = p["item"]["id"].as_str()
                {
                    let mut out = self.withdraw_lent(&sid, Some(id));
                    out.extend(items);
                    return out;
                }
                if p["item"]["type"] != "contextCompaction" {
                    return items;
                }
                let activity = p["turnId"].as_str();
                if session
                    .activity
                    .as_deref()
                    .is_some_and(|id| Some(id) != activity)
                {
                    return Vec::new();
                }
                session.compacting = !done;
                let mut out = Vec::new();
                if !done && let Some(activity) = activity {
                    out.extend(self.began(&sid, activity));
                }
                out.extend(items);
                out
            }
            "thread/tokenUsage/updated" => {
                let usage = &p["tokenUsage"];
                session.usage = items::counts(&usage["last"]);
                let mut body =
                    json!({"sessionUpdate":"usage_update","used":usage["last"]["totalTokens"]});
                if usage["modelContextWindow"].is_u64() {
                    body["size"] = usage["modelContextWindow"].clone();
                }
                vec![update(&sid, body)]
            }
            "thread/name/updated" => vec![update(
                &sid,
                json!({"sessionUpdate":"session_info_update","title":p["threadName"]}),
            )],
            "model/rerouted" => vec![update(
                &sid,
                json!({"sessionUpdate":"notice","severity":"info","title":"Model rerouted",
                    "description":format!("{} to {}: {}", p["fromModel"], p["toModel"], p["reason"])}),
            )],
            "error" if p["willRetry"] == true => vec![update(
                &sid,
                json!({"sessionUpdate":"notice","severity":"warning",
                    "title":items::plain(&p["error"]["message"])}),
            )],
            _ => Vec::new(),
        }
    }
}

impl Bridge {
    /// The side thread is done: give its session the name, and drop the thread.
    fn name(&mut self, thread: &str) -> Vec<Out> {
        let Some(side) = self.titles.remove(thread) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        if let Some(title) = side.named
            && self.sessions.get(&side.session).is_some_and(|s| s.naming)
        {
            let params = json!({"threadId":side.session,"name":title});
            out.push(self.ask(Asked::Quiet, "thread/name/set", params));
        }
        out.push(self.ask(
            Asked::Quiet,
            "thread/unsubscribe",
            json!({"threadId":thread}),
        ));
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
    config: Map<String, Value>,
    program: &str,
    args: &[String],
    strip: bool,
) -> io::Result<()> {
    let workspace_catalog = if strip {
        Some(workspace::catalog(program).await?)
    } else {
        None
    };
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut reader = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
    let mut writer = child.stdin.take().expect("piped stdin");
    let mut bridge = Bridge {
        config,
        workspace_catalog,
        ..Bridge::default()
    };
    loop {
        let frames = tokio::select! {
            line = acp.next() => {
                let Some(frame) = line? else { break };
                bridge.client(frame)
            }
            line = reader.next_line() => {
                let Some(line) = line? else {
                    for frame in bridge.donor_closed() {
                        if let Out::Client(frame) = frame {
                            acp.emit(frame)?;
                        }
                    }
                    break;
                };
                bridge.donor(serde_json::from_str(&line)?)
            }
        };
        for frame in frames {
            match frame {
                Out::Client(f) => acp.emit(f)?,
                Out::Donor(f) => write(&mut writer, f).await?,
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
    const EXPECTED: &str =
        "Expected appserver [--strip-workspace-tools] [--config JSON] -- PROGRAM [ARG]...";
    let (strip, args) = match args {
        [flag, args @ ..] if flag == "--strip-workspace-tools" => (true, args),
        args => (false, args),
    };
    let (config, rest) = match args {
        [flag, config, rest @ ..] if flag == "--config" => (
            serde_json::from_str::<Map<String, Value>>(config)
                .map_err(|e| format!("--config is not a JSON object: {e}"))?,
            rest,
        ),
        rest => (Map::new(), rest),
    };
    let (program, rest) = match rest {
        [sep, program, rest @ ..] if sep == "--" && !program.is_empty() => (program, rest),
        _ => return Err(EXPECTED.into()),
    };
    if strip && config.get("features").is_some_and(|v| !v.is_object()) {
        return Err("expected a features object".into());
    }
    crate::acp::Adapter::serve(|acp| serve(acp, config, program, rest, strip))
        .await
        .map_err(|e| format!("app-server transport: {e}"))
}
