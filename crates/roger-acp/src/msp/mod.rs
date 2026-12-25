//! ACPv2 adapter for a single MSP stdio host. Host commands have their own
//! UUIDs; neither a provider call id nor a client RPC id is a task id.
mod account;
mod cancel;
mod lifecycle;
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

enum Pending {
    Init,
    New,
    Models(Value, Option<String>, bool),
    Select(String, String),
    Prompt(String, queue::Submission),
    Steer(String, queue::Submission, String),
    Effort(String, String, String),
    Fit(String, String),
    Auth,
    QuotaSeed,
    Quota,
    List,
    Status(String),
    Preview(String),
    EffortPage {
        sid: String,
        model: String,
        cursor: Option<String>,
    },
    Options {
        model: Option<String>,
        standing: Option<String>,
    },
    Resume(String, Option<Vec<Value>>),
    Fork,
    Compact(String),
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

fn compact_command(content: &Value) -> bool {
    content.as_array().is_some_and(|blocks| blocks.len() == 1)
        && content[0]["type"] == "text"
        && content[0]["text"]
            .as_str()
            .is_some_and(|t| t.trim() == "/compact")
}

#[derive(Default)]
struct Session {
    bound: bool,
    asks: Vec<Value>,
    deferred_release: Option<Value>,
    options: Value,
    title: Option<String>,
    /// The host's `model/list` for this session, and its standing effort tier.
    catalog: Value,
    standing: Option<String>,
    work: Work,
    held: std::collections::VecDeque<(queue::Submission, Vec<Value>)>,
    message_id: Option<String>,
    tokens: account::Tokens,
    updates: updates::Updates,
    fork_points: std::collections::HashSet<String>,
    receipts: receipts::Receipts,
}

impl Session {
    /// Rebuild both selectors for `model`.
    fn reselect(&mut self, model: &str) {
        self.options = setup::models(
            &json!({"modelId":model}),
            &self.catalog,
            self.standing.as_deref(),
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

#[derive(Default)]
struct Bridge {
    ready: bool,
    ephemeral: bool,
    mcp: bool,
    experimental: bool,
    quota: Option<Value>,
    quota_waiters: Vec<Value>,
    sessions: HashMap<String, Session>,
    calls: HashMap<String, (Value, Pending)>,
    approvals: HashMap<String, Value>,
    form: bool,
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
        if id.is_null() {
            return vec![];
        }
        if method == "initialize" {
            if p["protocolVersion"] != 2 || self.ready || !self.calls.is_empty() {
                return vec![error(id, -32602, "Expected one ACPv2 initialization")];
            }
            self.form = p["capabilities"]["elicitation"]["form"].is_object();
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
                Ok(params) => self.send(id, Pending::New, "session/start", params),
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
                    return self.preview(id, None, None, None);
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
                Ok((params, replay)) => {
                    let overlapping = replay
                        && self.calls.values().any(|(_, step)| match step {
                            Pending::Resume(owner, Some(_)) => owner == sid,
                            Pending::Models(session, _, true) => session["sessionId"] == sid,
                            _ => false,
                        });
                    if overlapping {
                        return vec![error(id, -32600, "Replay already pending")];
                    }
                    self.send(
                        id,
                        Pending::Resume(sid.into(), replay.then(Vec::new)),
                        "session/resume",
                        params,
                    )
                }
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if method == "session/fork" {
            return match lifecycle::fork_params(p, self.sessions.get(sid)) {
                // vocab-allow: MSP method name
                Ok(params) => self.send(id, Pending::Fork, "session/fork", params),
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
        let v = &f["result"];
        if let Some(e) = f.get("error")
            && !matches!(
                step,
                Pending::Models(..) | Pending::QuotaSeed | Pending::Quota | Pending::Auth
            )
        {
            if let Pending::Prompt(sid, sub) | Pending::Steer(sid, sub, _) = &step
                && let Some(k) = &sub.retry
                && let Some(session) = self.sessions.get_mut(sid)
            {
                session.receipts.settle(k, None);
            }
            if let Pending::Steer(_, sub, _) = step {
                return sub.refuse(e);
            }
            if let Pending::Prompt(sid, sub) = step {
                if let Some(session) = self.sessions.get_mut(&sid) {
                    session.work = Work::Ready;
                }
                let mut refusal = e.clone();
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
            if let Pending::Resume(sid, _)
            | Pending::Rename(sid)
            | Pending::Status(sid)
            | Pending::Preview(sid)
            | Pending::EffortPage { sid, .. } = &step
                && (e["data"]["kind"] == "sessionNotFound" || e["code"] == -32020)
            {
                return vec![missing(id, sid)];
            }
            if matches!(step, Pending::Fork) && e["data"]["kind"] == "forkBoundaryInvalid" {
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
            Pending::Init => {
                let info = &v["serverInfo"];
                if !info["name"].is_string() || !info["version"].is_string() {
                    return vec![error(id, -32603, "Invalid MSP handshake")];
                }
                self.ready = true;
                self.experimental = v["experimentalApi"] == true;
                self.ephemeral = v["sessionDurability"] == "ephemeral";
                self.mcp = v["grantedCapabilities"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|k| k == "sessionMcp"));
                let mut caps = json!({"prompt":{"image":{}},"list":{},"fork":{},"additionalDirectories":{},"systemPrompt":{}});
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
                let mut out = vec![
                    Out::Host(json!({"jsonrpc":"2.0","method":"initialized"})),
                    result(
                        id,
                        json!({"protocolVersion":2,"info":info,"capabilities":capabilities}),
                    ),
                ];
                // Only an explicit cold quota/status may spend a refresh.
                out.extend(self.send(Value::Null, Pending::QuotaSeed, "usage/read", json!({})));
                out
            }
            Pending::New => {
                let s = &v["session"];
                let Some(sid) = s["sessionId"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32603, "No MSP session id")];
                };
                let session = self.sessions.entry(sid.into()).or_default();
                let mut out = session_info::nonblank(&s["name"])
                    .and_then(|name| session_info::set(sid, session, name))
                    .into_iter()
                    .collect::<Vec<_>>();
                out.extend(self.send(
                    id,
                    Pending::Models(s.clone(), None, false),
                    "model/list",
                    json!({"sessionId":sid}),
                ));
                out
            }
            Pending::Models(s, standing, _) => {
                let sid = s["sessionId"].as_str().unwrap();
                // Resume already bound the request. It may even have ended during model/list.
                let session = self.sessions.entry(sid.into()).or_default();
                session.bound = true;
                if standing.is_some() {
                    session.standing = standing;
                }
                session.catalog = v.clone();
                let options = setup::models(&s, &session.catalog, session.standing.as_deref());
                session.options = options.clone();
                vec![result(
                    id,
                    json!({"sessionId":sid,"configOptions":options,
                    "availableCommands":[{"type":"command","name":"compact",
                        "description":"Compact the conversation context"}]}),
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
                    compact_command(&sub.content),
                    v["status"].as_str(),
                    active_id,
                ) {
                    (true, true, Some("noop"), _) => Work::Ready,
                    (true, true, Some("accepted"), _) => Work::Compact,
                    (true, false, Some("accepted"), Some(active_id)) => {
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
            Pending::EffortPage { sid, model, cursor } => {
                self.preview_page(id, sid, model, cursor, v)
            }
            Pending::Options { model, standing } => {
                vec![session_info::options(id, model, standing, v)]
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
            Pending::Resume(sid, replay) => {
                if v["session"]["sessionId"] != sid {
                    return vec![error(id, -32603, "Resume returned another session")];
                }
                self.bind(id, v, false, replay.is_some())
            }
            Pending::Fork => self.bind(id, v, true, true),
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

    fn bind(&mut self, id: Value, v: &Value, fork: bool, replay: bool) -> Vec<Out> {
        let s = &v["session"];
        let Some(sid) = s["sessionId"].as_str().filter(|s| !s.is_empty()) else {
            return vec![error(id, -32603, "No MSP session id")];
        };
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
            // vocab-allow: ACP state_update wire value
            "idle"
        } else {
            let session = self.sessions.entry(sid.into()).or_default();
            if session.receipts.open(sid, !self.ephemeral).is_err() {
                return vec![error(id, -32603, "Cannot open session receipts")];
            }
            session.receipts.recover(v);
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
                session.updates = updates::Updates::default();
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
        out.extend(self.next_prompt(sid));
        out.extend(self.send(
            id,
            Pending::Models(s.clone(), standing, replay && !fork),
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
                Pending::Resume(owner, Some(held)) if owner == sid => Some(held),
                _ => None,
            })
        {
            held.push(f);
            return vec![];
        }
        if f.get("method").is_none()
            && let Some((_, Pending::Resume(_, Some(held)))) =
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
                if matches!(step, Pending::Models(s, _, _) if s["sessionId"] == sid) {
                    out.push(missing(request.clone(), sid));
                    return false;
                }
                true
            });
            out.push(result(id, json!({})));
            return out;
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
            return if s.options == before {
                vec![]
            } else {
                vec![config_update(sid, &s.options)]
            };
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
            s.updates = updates::Updates::default();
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
        // request ended, so it is not gated on the active request.
        let is_compaction = p["item"]["kind"].as_str() == Some("compaction");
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

async fn serve(mut acp: crate::acp::Adapter, program: &str, args: &[String]) -> io::Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut reader = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut writer = child.stdin.take().unwrap();
    let mut bridge = Bridge::default();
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
    let (program, rest) = match args {
        [sep, program, rest @ ..] if sep == "--" && !program.is_empty() => (program, rest),
        _ => return Err("Expected msp -- PROGRAM [ARG]...".into()),
    };
    crate::acp::Adapter::serve(|acp| serve(acp, program, rest))
        .await
        .map_err(|e| format!("MSP transport: {e}"))
}
