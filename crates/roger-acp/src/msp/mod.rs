//! ACPv2 adapter for a single MSP stdio host. Host commands have their own
//! UUIDs; neither a provider call id nor a client RPC id is a task id.
mod account;
mod cancel;
mod lifecycle;
mod project;
mod setup;
mod updates;

use crate::steering::{STEERING, STEERING_VERSION};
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
    Out::Client(json!({"jsonrpc":"2.0","id":id,"result":body}))
}

fn error(id: Value, code: i64, msg: &str) -> Out {
    Out::Client(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":msg}}))
}

fn update(sid: &str, body: Value) -> Out {
    Out::Client(
        json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":body}}),
    )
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
    Models(Value, Option<String>),
    Select(String, String),
    Prompt(String, Value, Option<String>),
    Steer(String, String, Value, String),
    Effort(String, String, String),
    Fit(String, String),
    Quota,
    List,
    Resume(bool),
    Fork,
    Compact(String),
    Roster(String),
    Rename(String, String),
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
    options: Value,
    /// The host's `model/list` for this session, and its standing effort tier.
    catalog: Value,
    standing: Option<String>,
    work: Work,
    message_id: Option<String>,
    tokens: account::Tokens,
    updates: updates::Updates,
    receipts: HashMap<String, String>,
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
    mcp: bool,
    quota: Option<Value>,
    sessions: HashMap<String, Session>,
    calls: HashMap<String, (Value, Pending)>,
    approvals: HashMap<String, Value>,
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
            return self.permission_reply(&f);
        };
        if method == "session/cancel" {
            let mut out = vec![];
            if let Some(session) = self.sessions.get_mut(sid) {
                out.extend(session.work.cancel(sid));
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
            return self.send(
                id,
                Pending::Init,
                "initialize",
                json!({
                    "clientInfo":{"name":"roger","version":env!("CARGO_PKG_VERSION")},
                    "capabilities":{"requestedCapabilities":["sessionMcp"]}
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
        if method == "quota/status" {
            return vec![result(
                id,
                self.quota.clone().unwrap_or_else(|| json!({"pools":[]})),
            )];
        }
        if method == "session/list" {
            let cwd = p["cwd"].as_str().unwrap_or_default();
            return self.send(
                id,
                Pending::List,
                // vocab-allow: MSP method name
                "session/list",
                json!({"workspaceRoot":cwd,"commandId":command(),"limit":50}),
            );
        }
        if method == "session/resume" {
            return match lifecycle::resume_params(p, self.mcp) {
                Ok((params, replay)) => {
                    self.send(id, Pending::Resume(replay), "session/resume", params)
                }
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if method == "session/fork" {
            return match lifecycle::fork_params(p) {
                // vocab-allow: MSP method name
                Ok(params) => self.send(id, Pending::Fork, "session/fork", params),
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        let Some(session) = self.sessions.get_mut(sid) else {
            return vec![error(id, -32002, "Session not found")];
        };
        match method {
            "session/prompt" => {
                let Some(input) = setup::input(&p["prompt"]) else {
                    return vec![error(id, -32602, "Expected a nonempty text prompt")];
                };
                // A steering insertion targets the running request, not a new one.
                if let Some(marker) = p["_meta"][STEERING].as_str() {
                    let Some(active) = session.work.active_id().map(str::to_owned) else {
                        return vec![error(id, -32000, "No active request to steer")];
                    };
                    if session.message_id.as_deref() != Some(marker) {
                        return vec![error(
                            id,
                            -32000,
                            "Steering target does not match the running request",
                        )];
                    }
                    let key = command();
                    return self.send(
                        id,
                        Pending::Steer(sid.into(), key.clone(), p["prompt"].clone(), active.clone()),
                        // vocab-allow: MSP method name
                        "turn/steer",
                        json!({"sessionId":sid,"commandId":key,"expectedTurnId":active,"input":input}),
                    );
                }
                let retry = match p.get("idempotencyKey") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(k)) if (1..=255).contains(&k.chars().count()) => {
                        if let Some(receipt) = session.receipts.get(k) {
                            return vec![result(id, json!({"messageId": receipt}))];
                        }
                        Some(k.clone())
                    }
                    _ => return vec![error(id, -32602, "Invalid idempotencyKey")],
                };
                if !matches!(session.work, Work::Ready) {
                    return vec![error(id, -32000, "Session already running")];
                }
                session.work = Work::Starting {
                    cancel: false,
                    early: vec![],
                };
                let mut params = json!({"sessionId":sid,"commandId":command()});
                let method = if compact_command(&p["prompt"]) {
                    "session/compact"
                } else {
                    params["input"] = Value::Array(input);
                    // vocab-allow: MSP method name
                    "turn/start"
                };
                self.send(
                    id,
                    Pending::Prompt(sid.into(), p["prompt"].clone(), retry),
                    method,
                    params,
                )
            }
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
            "session/set_title" => {
                let Some(title) = p["title"].as_str() else {
                    return vec![error(id, -32602, "Missing title")];
                };
                self.send(
                    id,
                    Pending::Rename(sid.into(), title.into()),
                    // vocab-allow: MSP method name
                    "session/rename",
                    json!({"sessionId":sid,"commandId":command(),"name":title}),
                )
            }
            "session/close" => self.send(
                id,
                Pending::Close(sid.into()),
                "session/leave",
                json!({"sessionId":sid,"commandId":command(),"stop":true}),
            ),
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
            && !matches!(step, Pending::Models(..) | Pending::Quota)
        {
            if let Pending::Prompt(sid, ..) = &step
                && let Some(session) = self.sessions.get_mut(sid)
            {
                session.work = Work::Ready;
                let mut refusal = e.clone();
                crate::model_error::project("", &mut refusal, &Value::Null);
                return vec![Out::Client(
                    json!({"jsonrpc":"2.0","id":id,"error":refusal}),
                )];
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
                self.mcp = v["grantedCapabilities"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|k| k == "sessionMcp"));
                let mut caps = json!({"prompt":{"image":{}},"title":{},"list":{},"fork":{},"additionalDirectories":{},"systemPrompt":{}});
                caps["_meta"] = json!({
                    STEERING: STEERING_VERSION,
                    (crate::open_model::INITIAL_MODEL_OPTION): "model",
                });
                if self.mcp {
                    caps["mcp"] = json!({"http":{},"stdio":{}});
                }
                let mut out = vec![
                    Out::Host(json!({"jsonrpc":"2.0","method":"initialized"})),
                    result(
                        id,
                        json!({"protocolVersion":2,"info":info,"capabilities":{"session":caps}}),
                    ),
                ];
                // Seed subscription quota from the host's last observation.
                let quota_id = command();
                self.calls
                    .insert(quota_id.clone(), (Value::Null, Pending::Quota));
                out.push(Out::Host(
                    json!({"jsonrpc":"2.0","id":quota_id,"method":"usage/read","params":{}}),
                ));
                out
            }
            Pending::New => {
                let s = &v["session"];
                let Some(sid) = s["sessionId"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32603, "No MSP session id")];
                };
                self.send(
                    id,
                    Pending::Models(s.clone(), None),
                    "model/list",
                    json!({"sessionId":sid}),
                )
            }
            Pending::Models(s, standing) => {
                let sid = s["sessionId"].as_str().unwrap();
                // Resume already bound the request. It may even have ended during model/list.
                let session = self.sessions.entry(sid.into()).or_default();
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
            Pending::Prompt(sid, content, retry) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                let Work::Starting { cancel, early } = &mut s.work else {
                    return vec![error(id, -32603, "Prompt admission no longer pending")];
                };
                let (cancel, early) = (*cancel, std::mem::take(early));
                let active_id = v["turnId"].as_str().filter(|t| !t.is_empty());
                s.work = match (
                    v["commandId"] == key,
                    compact_command(&content),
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
                        return vec![error(id, -32603, "Prompt admission did not match request")];
                    }
                };
                s.message_id = s.work.active_id().map(|_| key.to_owned());
                if let Some(k) = retry {
                    s.receipts.insert(k, key.to_owned());
                }
                let mut out = vec![
                    result(id, json!({"messageId":key})),
                    update(
                        &sid,
                        json!({"sessionUpdate":"user_message","messageId":key,"content":content}),
                    ),
                    update(
                        &sid,
                        json!({"sessionUpdate":"state_update","state":"running"}),
                    ),
                ];
                if matches!(s.work, Work::Ready) {
                    out.extend(compact_noop(&sid, v));
                } else {
                    for frame in early {
                        out.extend(self.agent(frame));
                    }
                    if cancel && let Some(s) = self.sessions.get_mut(&sid) {
                        out.extend(s.work.cancel(&sid));
                    }
                }
                out
            }
            Pending::Steer(sid, key, content, expected) => {
                if v["status"] != "accepted"
                    || v["commandId"] != key
                    || v["turnId"].as_str() != Some(expected.as_str())
                {
                    return vec![error(id, -32603, "Steering was not accepted")];
                }
                vec![
                    result(id, json!({"messageId":key})),
                    update(
                        &sid,
                        json!({"sessionUpdate":"user_message","messageId":key,"content":content}),
                    ),
                ]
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
            Pending::Quota => {
                let Some(usage) = v.get("usage").filter(|u| u.is_object()) else {
                    return vec![];
                };
                let quota = account::quota(usage);
                self.quota = Some(quota.clone());
                vec![Out::Client(
                    json!({"jsonrpc":"2.0","method":"quota/status_update","params":quota}),
                )]
            }
            Pending::List => {
                let sessions: Vec<_> = v["sessions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|s| {
                        let sid = s["sessionId"].as_str()?;
                        Some(json!({
                            "sessionId": sid,
                            "title": s["title"].as_str().or_else(|| s["name"].as_str()),
                            "cwd": s["workspaceRoot"],
                            "updatedAt": s["updatedAt"],
                        }))
                    })
                    .collect();
                let mut body = json!({"sessions":sessions});
                if let Some(cursor) = v["nextCursor"].as_str() {
                    body["nextCursor"] = json!(cursor);
                }
                vec![result(id, body)]
            }
            Pending::Rename(sid, title) => {
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Rename was not accepted")];
                }
                let name = v["name"].as_str().unwrap_or(&title);
                let _ = sid;
                vec![result(id, json!({"title":name}))]
            }
            Pending::Resume(replay) => self.bind(id, v, false, replay),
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
        let standing = v["history"]["snapshot"]["state"]["reasoningEffort"]["reasoningEffort"]
            .as_str()
            .map(str::to_owned);
        let mut out = lifecycle::history(sid, history);
        // A resume marks the replay boundary; a fork binds a new session without one.
        if !fork && replay && history["mode"].as_str() != Some("none") {
            // vocab-allow: ACP replay_complete wire value
            out.push(update(sid, json!({"sessionUpdate":"replay_complete"})));
        }
        // Bind before asking for models: the next frame may complete the request
        // or the client may interrupt it while the catalog is in flight.
        let state = if fork {
            // vocab-allow: ACP state_update wire value
            "idle"
        } else {
            let session = self.sessions.entry(sid.into()).or_default();
            let active_id = s["activeTurnId"].as_str().filter(|id| !id.is_empty());
            if session.work.active_id() != active_id {
                session.message_id = None;
                session.updates = updates::Updates::default();
                session.tokens.start();
                session.work = active_id.map_or(Work::Ready, |id| Work::Running(id.to_owned()));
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
        out.extend(self.send(
            id,
            Pending::Models(s.clone(), standing),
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
            out.push(Out::Client(
                json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":id}}),
            ));
            false
        });
        out
    }

    fn agent(&mut self, f: Value) -> Vec<Out> {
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
            let (id, _) = self.calls.remove(key).unwrap();
            if p["outcome"] != "released" {
                return vec![error(
                    id,
                    -32603,
                    p["reason"].as_str().unwrap_or("Session release failed"),
                )];
            }
            self.sessions.remove(sid);
            let mut out = self.clear(sid);
            // A catalog reply from this binding cannot reopen a released session.
            self.calls.retain(|_, (request, step)| {
                if matches!(step, Pending::Models(s, _) if s["sessionId"] == sid) {
                    out.push(error(request.clone(), -32002, "Session closed"));
                    return false;
                }
                true
            });
            out.push(result(id, json!({})));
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
            if s.work.active_id().is_some_and(|t| p["turnId"] == t) {
                s.tokens.add(p);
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
            s.work = Work::Ready;
            s.message_id = None;
            s.updates = updates::Updates::default();
            let work = s.tokens.work();
            let mut out = self.clear(sid);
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

async fn serve(program: &str, args: &[String]) -> io::Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut reader = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut writer = child.stdin.take().unwrap();
    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    let mut bridge = Bridge::default();
    loop {
        let next = bridge.deadlines.values().min().copied();
        let frames = tokio::select! {
            line=stdin.next_line()=> {
                let Some(line)=line? else{break};
                bridge.client(serde_json::from_str(&line)?)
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
                    write(&mut stdout, f).await?;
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
    serve(program, rest)
        .await
        .map_err(|e| format!("MSP transport: {e}"))
}
