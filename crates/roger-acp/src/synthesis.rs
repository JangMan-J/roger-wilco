//! Present an ACP1 agent to an ACP2 client.
//!
//! A v1 agent answers `session/prompt` when the foreground work it started ends; a v2 client expects
//! an insertion receipt, a `user_message` echo and `state_update`s. [`Synth`]
//! owns that work state and translates frames in both directions. It is a pure
//! translator: each call takes one JSON-RPC message and returns the messages to
//! send, so the rules can be tested without processes. [`run`] drives it
//! between two channels.
//!
//! Spec: ACP v2 prompt lifecycle and migration guide.
//!
//! Insertion evidence: a v1 agent has no insertion event. A dispatched prompt
//! counts as inserted on the first foreground output for its session (message
//! or thought chunk, tool call, plan), the first reverse request for it, or a
//! successful v1 result. Session snapshots (usage, title, config, commands)
//! are not evidence: they can precede a rejection. A v1 error before any
//! evidence means the prompt was never inserted.
//!
//! Capabilities are per primitive. `session` is always advertised; a v2
//! baseline method the v1 agent lacks is synthesized here and listed in
//! `capabilities._meta["roger.synthesis"].synthesized`.

use agent_client_protocol::{Channel, Error, RawJsonRpcMessage, TransportFrame};
use futures::StreamExt;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet, VecDeque};

/// One frame to send, tagged with its destination.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Out {
    Agent(Value),
    Client(Value),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum State {
    Stopped,
    Running,
    RequiresAction,
}

/// A submission waiting for insertion. Retries with the same key share it.
#[derive(Debug)]
struct Submission {
    client_ids: Vec<Value>,
    key: Option<String>,
    prompt: Value,
}

#[derive(Debug)]
struct Work {
    sub: Submission,
    message_id: Option<String>,
}

#[derive(Debug)]
enum Key {
    Pending,
    Inserted(String),
}

#[derive(Debug, Default)]
struct Session {
    work: Option<Work>,
    held: VecDeque<Submission>,
    keys: HashMap<String, Key>,
    state: Option<State>,
    blocking: HashSet<String>,
    closing: Option<(Value, Value)>,
    chunk: Option<(&'static str, String)>,
    commands: Option<Value>,
    cwd: Option<Value>,
    /// Drop replayed updates of a resume served by v1 `session/load`.
    suppress: bool,
}

#[derive(Debug)]
enum Pending {
    Initialize,
    New {
        cwd: Option<Value>,
    },
    Resume {
        session: String,
        replay: bool,
        cwd: Option<Value>,
    },
    Config,
    Close {
        session: String,
    },
    Other,
}

pub(crate) struct Synth {
    sessions: HashMap<String, Session>,
    /// Client request id (as JSON text) -> what its v1 response means.
    pending: HashMap<String, Pending>,
    /// v1 prompt id -> session.
    prompts: HashMap<String, String>,
    /// Reverse request id (as JSON text) -> session.
    reverse: HashMap<String, String>,
    native: Native,
    nonce: String,
    counter: u64,
}

const RECEIPT_FIELDS: &[&str] = &["sessionId", "prompt", "_meta"];

/// v1 updates that can only come from the foreground work a prompt started.
const EVIDENCE: &[&str] = &[
    "agent_message_chunk",
    "agent_thought_chunk",
    "tool_call",
    "tool_call_update",
    "plan",
];

/// Which v2 baseline methods the v1 agent implements natively.
#[derive(Debug, Clone, Copy)]
struct Native {
    resume: bool,
    load: bool,
    close: bool,
    list: bool,
}

impl Default for Native {
    fn default() -> Self {
        Self {
            resume: true,
            load: true,
            close: true,
            list: true,
        }
    }
}

fn id_key(id: &Value) -> String {
    id.to_string()
}

fn request(id: Value, method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
}

fn notification(method: &str, params: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

fn result(id: Value, result: Value) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

fn error(id: Value, code: i64, message: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
}

fn update(session: &str, update: Value) -> Value {
    notification(
        "session/update",
        json!({"sessionId": session, "update": update}),
    )
}

fn session_of(params: &Value) -> Option<String> {
    params.get("sessionId")?.as_str().map(str::to_owned)
}

/// Rename `from` to `to` in an object, keeping its value.
fn rename(object: &mut Map<String, Value>, from: &str, to: &str) {
    if let Some(value) = object.remove(from) {
        object.insert(to.into(), value);
    }
}

/// v1 boolean marker -> v2 object marker; `false` or absent -> omitted.
fn marker(value: Option<&Value>) -> Option<Value> {
    match value? {
        Value::Bool(true) => Some(json!({})),
        Value::Object(o) => Some(Value::Object(o.clone())),
        _ => None,
    }
}

impl Default for Synth {
    fn default() -> Self {
        let mut bytes = [0u8; 8];
        let _ = getrandom::fill(&mut bytes);
        Self::with_nonce(&bytes.iter().map(|b| format!("{b:02x}")).collect::<String>())
    }
}

impl Synth {
    pub(crate) fn with_nonce(nonce: &str) -> Self {
        Self {
            sessions: HashMap::new(),
            pending: HashMap::new(),
            prompts: HashMap::new(),
            reverse: HashMap::new(),
            native: Native::default(),
            nonce: nonce.to_owned(),
            counter: 0,
        }
    }

    fn next(&mut self, prefix: &str) -> String {
        self.counter += 1;
        format!("{prefix}-{}-{}", self.nonce, self.counter)
    }

    /// One-way from (session, key) when keyed, so a retry maps to one ID.
    fn message_id(&mut self, session: &str, key: Option<&str>) -> String {
        match key {
            Some(key) => {
                let mut hash = Sha256::new();
                hash.update(session.as_bytes());
                hash.update([0]);
                hash.update(key.as_bytes());
                let digest = hash.finalize();
                let hex: String = digest[..16].iter().map(|b| format!("{b:02x}")).collect();
                format!("msg-{hex}")
            }
            None => self.next("msg"),
        }
    }

    // ---- client -> agent -------------------------------------------------

    pub(crate) fn on_client(&mut self, message: Value) -> Vec<Out> {
        let method = message
            .get("method")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let id = message.get("id").cloned();
        let params = message.get("params").cloned().unwrap_or(Value::Null);
        match (method.as_deref(), id) {
            (Some(method), Some(id)) => self.client_request(id, method, params),
            (Some(method), None) => self.client_notification(method, params, message),
            (None, Some(id)) => self.client_response(id, message),
            (None, None) => vec![Out::Agent(message)],
        }
    }

    fn client_request(&mut self, id: Value, method: &str, params: Value) -> Vec<Out> {
        let forward = |synth: &mut Self, pending: Pending, method: &str, params: Value| {
            synth.pending.insert(id_key(&id), pending);
            vec![Out::Agent(request(id.clone(), method, params))]
        };
        match method {
            "initialize" => forward(
                self,
                Pending::Initialize,
                method,
                initialize_params(&params),
            ),
            "session/new" => {
                let cwd = params.get("cwd").cloned();
                forward(self, Pending::New { cwd }, method, environment(&params))
            }
            "session/resume" => {
                let Some(session) = session_of(&params) else {
                    return vec![Out::Client(error(id, -32602, "Invalid params"))];
                };
                let replay = match params.get("replayFrom") {
                    None | Some(Value::Null) => false,
                    Some(cursor) if cursor.get("type") == Some(&json!("start")) => true,
                    Some(_) => {
                        return vec![Out::Client(error(
                            id,
                            -32602,
                            "Unsupported replayFrom cursor",
                        ))];
                    }
                };
                let mut v1 = environment(&params);
                v1["sessionId"] = json!(session);
                let v1_method = match (replay, self.native.resume, self.native.load) {
                    (false, true, _) => "session/resume",
                    (_, _, true) => "session/load",
                    _ => {
                        let mut e = error(id, -32002, "Resource not found");
                        e["error"]["data"] = json!({"sessionId": session});
                        return vec![Out::Client(e)];
                    }
                };
                if !replay && v1_method == "session/load" {
                    self.sessions.entry(session.clone()).or_default().suppress = true;
                }
                let cwd = params.get("cwd").cloned();
                forward(
                    self,
                    Pending::Resume {
                        session,
                        replay,
                        cwd,
                    },
                    v1_method,
                    v1,
                )
            }
            "session/prompt" => self.prompt(id, params),
            "session/set_config_option" => {
                let mut v1 = params;
                if let Some(o) = v1.as_object_mut() {
                    o.remove("type");
                }
                forward(self, Pending::Config, method, v1)
            }
            "session/close" => {
                let Some(session) = session_of(&params) else {
                    return forward(self, Pending::Other, method, params);
                };
                let active = self
                    .sessions
                    .get(&session)
                    .is_some_and(|s| s.work.is_some());
                if !active {
                    if !self.native.close {
                        self.sessions.remove(&session);
                        return vec![Out::Client(result(id, json!({})))];
                    }
                    return forward(self, Pending::Close { session }, method, params);
                }
                // Cancel first; the close goes out after the stop update.
                let mut out = self.drop_held(&session);
                let s = self.sessions.entry(session.clone()).or_default();
                s.closing = Some((id, params));
                out.push(Out::Agent(notification(
                    "session/cancel",
                    json!({"sessionId": session}),
                )));
                out
            }
            "session/list" if !self.native.list => {
                let mut sessions: Vec<Value> = self
                    .sessions
                    .iter()
                    .map(|(id, s)| {
                        let mut info = json!({"sessionId": id});
                        if let Some(cwd) = &s.cwd {
                            info["cwd"] = cwd.clone();
                        }
                        info
                    })
                    .collect();
                sessions.sort_by_key(|s| s["sessionId"].to_string());
                vec![Out::Client(result(id, json!({"sessions": sessions})))]
            }
            "auth/login" => forward(self, Pending::Other, "authenticate", params),
            "auth/logout" => forward(self, Pending::Other, "logout", params),
            "tool_call/cancel" | "terminal/cancel" => {
                vec![Out::Client(error(id, -32601, "Method not found"))]
            }
            _ => forward(self, Pending::Other, method, params),
        }
    }

    fn client_notification(&mut self, method: &str, params: Value, message: Value) -> Vec<Out> {
        match method {
            "session/cancel" => {
                let Some(session) = session_of(&params) else {
                    return vec![Out::Agent(message)];
                };
                let mut out = self.drop_held(&session);
                out.push(Out::Agent(message));
                out
            }
            "$/cancel_request" => {
                let Some(target) = params.get("requestId") else {
                    return vec![Out::Agent(message)];
                };
                // A held prompt is withdrawn here; it never reached the agent.
                for session in self.sessions.values_mut() {
                    if let Some(at) = session
                        .held
                        .iter()
                        .position(|h| h.client_ids.iter().any(|c| c == target))
                    {
                        let sub = session.held.remove(at).expect("position is in range");
                        if let Some(key) = &sub.key {
                            session.keys.remove(key);
                        }
                        return sub
                            .client_ids
                            .into_iter()
                            .map(|c| Out::Client(error(c, -32800, "Request cancelled")))
                            .collect();
                    }
                }
                vec![Out::Agent(message)]
            }
            _ => vec![Out::Agent(message)],
        }
    }

    fn client_response(&mut self, id: Value, message: Value) -> Vec<Out> {
        let mut out = vec![Out::Agent(message)];
        let Some(session) = self.reverse.remove(&id_key(&id)) else {
            return out;
        };
        let s = self.sessions.entry(session.clone()).or_default();
        if s.blocking.remove(&id_key(&id))
            && s.blocking.is_empty()
            && s.work.is_some()
            && s.state == Some(State::RequiresAction)
        {
            out.extend(self.set_state(&session, State::Running, None));
        }
        out
    }

    /// Answer every held prompt of `session` with -32800 (cancel or close).
    fn drop_held(&mut self, session: &str) -> Vec<Out> {
        let Some(s) = self.sessions.get_mut(session) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for sub in s.held.drain(..) {
            if let Some(key) = &sub.key {
                s.keys.remove(key);
            }
            for c in sub.client_ids {
                out.push(Out::Client(error(c, -32800, "Request cancelled")));
            }
        }
        out
    }

    fn prompt(&mut self, id: Value, params: Value) -> Vec<Out> {
        let Some(session) = session_of(&params) else {
            return vec![Out::Client(error(id, -32602, "Invalid params"))];
        };
        let key = match params.get("idempotencyKey") {
            None | Some(Value::Null) => None,
            Some(Value::String(k)) if (1..=255).contains(&k.chars().count()) => Some(k.clone()),
            Some(_) => return vec![Out::Client(error(id, -32602, "Invalid idempotencyKey"))],
        };
        let s = self.sessions.entry(session.clone()).or_default();
        if let Some(key) = &key {
            match s.keys.get(key) {
                Some(Key::Inserted(message_id)) => {
                    return vec![Out::Client(result(id, json!({"messageId": message_id})))];
                }
                Some(Key::Pending) => {
                    let waiting = s
                        .work
                        .as_mut()
                        .map(|t| &mut t.sub)
                        .into_iter()
                        .chain(s.held.iter_mut())
                        .find(|sub| sub.key.as_deref() == Some(key));
                    if let Some(sub) = waiting {
                        sub.client_ids.push(id);
                        return Vec::new();
                    }
                }
                None => {}
            }
            s.keys.insert(key.clone(), Key::Pending);
        }
        let mut v1 = Map::new();
        for field in RECEIPT_FIELDS {
            if let Some(value) = params.get(*field) {
                v1.insert((*field).into(), value.clone());
            }
        }
        let sub = Submission {
            client_ids: vec![id],
            key,
            prompt: Value::Object(v1),
        };
        if s.work.is_some() || s.closing.is_some() {
            s.held.push_back(sub);
            return Vec::new();
        }
        self.dispatch(&session, sub)
    }

    fn dispatch(&mut self, session: &str, sub: Submission) -> Vec<Out> {
        let v1_id = self.next("roger-synth-prompt");
        let params = sub.prompt.clone();
        self.prompts.insert(v1_id.clone(), session.to_owned());
        let s = self.sessions.entry(session.to_owned()).or_default();
        s.work = Some(Work {
            sub,
            message_id: None,
        });
        vec![Out::Agent(request(json!(v1_id), "session/prompt", params))]
    }

    // ---- work state ------------------------------------------------------

    fn set_state(&mut self, session: &str, state: State, stop: Option<Value>) -> Vec<Out> {
        let s = self.sessions.entry(session.to_owned()).or_default();
        if s.state == Some(state) && stop.is_none() {
            return Vec::new();
        }
        s.state = Some(state);
        let mut u = json!({"sessionUpdate": "state_update", "state": match state {
            // vocab-allow: ACP state_update wire value
            State::Stopped => "idle",
            State::Running => "running",
            State::RequiresAction => "requires_action",
        }});
        if let Some(Value::Object(extra)) = stop {
            for (k, v) in extra {
                u[k] = v;
            }
        }
        vec![Out::Client(update(session, u))]
    }

    /// Insert the active work's submission if it is not inserted yet.
    fn insert(&mut self, session: &str) -> Vec<Out> {
        let Some(work) = self.sessions.get(session).and_then(|s| s.work.as_ref()) else {
            return Vec::new();
        };
        if work.message_id.is_some() {
            return Vec::new();
        }
        let key = work.sub.key.clone();
        let message_id = self.message_id(session, key.as_deref());
        let s = self.sessions.get_mut(session).expect("session exists");
        let work = s.work.as_mut().expect("work exists");
        work.message_id = Some(message_id.clone());
        if let Some(key) = &key {
            s.keys
                .insert(key.clone(), Key::Inserted(message_id.clone()));
        }
        let content = work.sub.prompt.get("prompt").cloned().unwrap_or(json!([]));
        let receipts = std::mem::take(&mut work.sub.client_ids);
        let mut out = vec![Out::Client(update(
            session,
            json!({"sessionUpdate": "user_message", "messageId": message_id, "content": content}),
        ))];
        out.extend(self.set_state(session, State::Running, None));
        for c in receipts {
            out.push(Out::Client(result(c, json!({"messageId": message_id}))));
        }
        out
    }

    fn finish_work(&mut self, session: &str, reply: Result<Value, Value>) -> Vec<Out> {
        let mut out = Vec::new();
        let inserted = self
            .sessions
            .get(session)
            .and_then(|s| s.work.as_ref())
            .is_some_and(|t| t.message_id.is_some());
        match reply {
            Ok(result) => {
                out.extend(self.insert(session));
                let stop = result
                    .get("stopReason")
                    .cloned()
                    .unwrap_or(json!("end_turn"));
                out.extend(self.set_state(
                    session,
                    State::Stopped,
                    Some(json!({"stopReason": stop})),
                ));
            }
            Err(err) if inserted => {
                out.extend(self.set_state(
                    session,
                    State::Stopped,
                    Some(json!({"stopReason": "error", "error": err})),
                ));
            }
            Err(err) => {
                let s = self.sessions.get_mut(session).expect("session exists");
                let work = s.work.as_mut().expect("work exists");
                if let Some(key) = &work.sub.key {
                    s.keys.remove(key);
                }
                for c in work.sub.client_ids.drain(..) {
                    out.push(Out::Client(
                        json!({"jsonrpc": "2.0", "id": c, "error": err.clone()}),
                    ));
                }
            }
        }
        let s = self.sessions.get_mut(session).expect("session exists");
        s.work = None;
        s.blocking.clear();
        s.chunk = None;
        if let Some((id, params)) = s.closing.take() {
            if self.native.close {
                self.pending.insert(
                    id_key(&id),
                    Pending::Close {
                        session: session.to_owned(),
                    },
                );
                out.push(Out::Agent(request(id, "session/close", params)));
            } else {
                self.sessions.remove(session);
                out.push(Out::Client(result(id, json!({}))));
            }
        } else if let Some(next) = s.held.pop_front() {
            out.extend(self.dispatch(session, next));
        }
        out
    }

    // ---- agent -> client -------------------------------------------------

    pub(crate) fn on_agent(&mut self, message: Value) -> Vec<Out> {
        let method = message
            .get("method")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let id = message.get("id").cloned();
        let params = message.get("params").cloned().unwrap_or(Value::Null);
        match (method.as_deref(), id) {
            (Some(method), Some(id)) => self.agent_request(id, method, params),
            (Some("session/update"), None) => self.agent_update(params),
            (Some(_), None) => vec![Out::Client(message)],
            (None, Some(id)) => self.agent_response(id, message),
            (None, None) => vec![Out::Client(message)],
        }
    }

    fn agent_request(&mut self, id: Value, method: &str, mut params: Value) -> Vec<Out> {
        if method.starts_with("fs/") || method.starts_with("terminal/") {
            return vec![Out::Agent(error(id, -32601, "Method not found"))];
        }
        let reverse = matches!(method, "session/request_permission" | "elicitation/create");
        let session = session_of(&params);
        let mut out = Vec::new();
        if reverse && let Some(session) = &session {
            out.extend(self.insert(session));
        }
        match method {
            "elicitation/create" => strip_patterns(&mut params),
            "session/request_permission" => permission(&mut params),
            _ => {}
        }
        out.push(Out::Client(request(id.clone(), method, params)));
        if reverse && let Some(session) = session {
            self.reverse.insert(id_key(&id), session.clone());
            let s = self.sessions.entry(session.clone()).or_default();
            if s.work.is_some() && s.blocking.insert(id_key(&id)) && s.blocking.len() == 1 {
                out.extend(self.set_state(&session, State::RequiresAction, None));
            }
        }
        out
    }

    fn agent_update(&mut self, params: Value) -> Vec<Out> {
        let Some(session) = session_of(&params) else {
            return vec![Out::Client(notification("session/update", params))];
        };
        if self.sessions.get(&session).is_some_and(|s| s.suppress) {
            return Vec::new();
        }
        let kind = params
            .pointer("/update/sessionUpdate")
            .and_then(Value::as_str);
        let mut out = if kind.is_some_and(|k| EVIDENCE.contains(&k)) {
            self.insert(&session)
        } else {
            Vec::new()
        };
        let Some(mut u) = params.get("update").cloned() else {
            out.push(Out::Client(notification("session/update", params)));
            return out;
        };
        if self.translate_update(&session, &mut u) {
            let mut p = params;
            p["update"] = u;
            out.push(Out::Client(notification("session/update", p)));
        }
        out
    }

    /// Translate one v1 update in place. Returns false to drop it.
    fn translate_update(&mut self, session: &str, u: &mut Value) -> bool {
        let kind = u
            .get("sessionUpdate")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let chunk: Option<&'static str> = match kind.as_str() {
            "agent_message_chunk" => Some("agent"),
            "agent_thought_chunk" => Some("thought"),
            "user_message_chunk" => Some("user"),
            _ => None,
        };
        if let Some(chunk) = chunk {
            let given = u
                .get("messageId")
                .and_then(Value::as_str)
                .map(str::to_owned);
            let current = self.sessions.get(session).and_then(|s| s.chunk.clone());
            let message_id = match (given, current) {
                (Some(id), _) => id,
                (None, Some((k, id))) if k == chunk => id,
                (None, _) => self.next(chunk),
            };
            self.sessions.entry(session.to_owned()).or_default().chunk =
                Some((chunk, message_id.clone()));
            u["messageId"] = json!(message_id);
            return true;
        }
        let o = u.as_object_mut().expect("update is an object");
        match kind.as_str() {
            "tool_call" | "tool_call_update" => {
                o.insert("sessionUpdate".into(), json!("tool_call_update"));
                self.sessions.entry(session.to_owned()).or_default().chunk = None;
            }
            "plan" => {
                let entries = o.remove("entries").unwrap_or(json!([]));
                o.insert("sessionUpdate".into(), json!("plan_update"));
                o.insert(
                    "plan".into(),
                    json!({"type": "items", "planId": "plan", "entries": entries}),
                );
            }
            "current_mode_update" => return false,
            "config_option_update" => {
                if let Some(options) = o.get_mut("configOptions") {
                    config_options(options);
                }
            }
            "available_commands_update" => {
                if let Some(commands) = o.get_mut("availableCommands") {
                    available_commands(commands);
                    self.sessions
                        .entry(session.to_owned())
                        .or_default()
                        .commands = Some(commands.clone());
                }
            }
            _ => {}
        }
        true
    }

    fn agent_response(&mut self, id: Value, message: Value) -> Vec<Out> {
        if let Some(session) = id.as_str().and_then(|v1| self.prompts.remove(v1)) {
            let reply = match (message.get("result"), message.get("error")) {
                (_, Some(err)) => Err(err.clone()),
                (Some(r), None) => Ok(r.clone()),
                (None, None) => Ok(json!({})),
            };
            return self.finish_work(&session, reply);
        }
        let Some(pending) = self.pending.remove(&id_key(&id)) else {
            return vec![Out::Client(message)];
        };
        let Some(res) = message.get("result").cloned() else {
            return vec![Out::Client(message)];
        };
        match pending {
            Pending::Initialize => {
                let (v2, native) = initialize_result(&res);
                self.native = native;
                vec![Out::Client(result(id, v2))]
            }
            Pending::New { cwd } => {
                let session = res
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                let commands = session
                    .as_deref()
                    .and_then(|s| self.sessions.get(s))
                    .and_then(|s| s.commands.clone());
                if let Some(session) = session {
                    self.sessions.entry(session).or_default().cwd = cwd;
                }
                vec![Out::Client(result(id, session_result(&res, commands)))]
            }
            Pending::Resume {
                session,
                replay,
                cwd,
            } => {
                let s = self.sessions.entry(session.clone()).or_default();
                s.suppress = false;
                s.cwd = cwd;
                let mut out = Vec::new();
                if replay {
                    out.push(Out::Client(update(
                        &session,
                        json!({"sessionUpdate": "replay_complete"}),
                    )));
                }
                let state = self
                    .sessions
                    .get(&session)
                    .and_then(|s| s.state)
                    .unwrap_or(State::Stopped);
                let s = self.sessions.entry(session.clone()).or_default();
                s.state = None;
                out.extend(self.set_state(&session, state, None));
                let commands = self.sessions.get(&session).and_then(|s| s.commands.clone());
                out.push(Out::Client(result(id, session_result(&res, commands))));
                out
            }
            Pending::Config => {
                let mut r = res;
                if let Some(options) = r.get_mut("configOptions") {
                    config_options(options);
                }
                vec![Out::Client(result(id, r))]
            }
            Pending::Close { session } => {
                self.sessions.remove(&session);
                vec![Out::Client(result(id, res))]
            }
            Pending::Other => vec![Out::Client(message)],
        }
    }
}

// ---- shape translations -------------------------------------------------

fn initialize_params(v2: &Value) -> Value {
    let caps = v2.get("capabilities").cloned().unwrap_or(json!({}));
    let mut client = Map::new();
    if let Some(e) = caps.get("elicitation") {
        client.insert("elicitation".into(), e.clone());
    }
    if caps.pointer("/auth/terminal").is_some_and(|t| !t.is_null()) {
        client.insert("auth".into(), json!({"terminal": true}));
    }
    let mut v1 = json!({"protocolVersion": 1, "clientCapabilities": client});
    if let Some(info) = v2.get("info") {
        v1["clientInfo"] = info.clone();
    }
    if let Some(meta) = v2.get("_meta") {
        v1["_meta"] = meta.clone();
    }
    v1
}

fn initialize_result(v1: &Value) -> (Value, Native) {
    let caps = v1.get("agentCapabilities").cloned().unwrap_or(json!({}));
    let sc = caps
        .get("sessionCapabilities")
        .cloned()
        .unwrap_or(json!({}));
    let mut session = Map::new();
    let mut prompt = Map::new();
    for k in ["image", "audio", "embeddedContext"] {
        if let Some(m) = marker(caps.pointer(&format!("/promptCapabilities/{k}"))) {
            prompt.insert(k.into(), m);
        }
    }
    session.insert("prompt".into(), Value::Object(prompt));
    let mut mcp = Map::new();
    mcp.insert("stdio".into(), json!({}));
    for k in ["http", "acp"] {
        if let Some(m) = marker(caps.pointer(&format!("/mcpCapabilities/{k}"))) {
            mcp.insert(k.into(), m);
        }
    }
    session.insert("mcp".into(), Value::Object(mcp));
    for k in [
        "delete",
        "title",
        "options",
        "additionalDirectories",
        "systemPrompt",
        "fork",
        "status",
    ] {
        if let Some(m) = marker(sc.get(k)) {
            session.insert(k.into(), m);
        }
    }
    let native = Native {
        resume: marker(sc.get("resume")).is_some(),
        load: caps.get("loadSession") == Some(&json!(true)),
        close: marker(sc.get("close")).is_some(),
        list: marker(sc.get("list")).is_some(),
    };
    let mut synthesized = Vec::new();
    if !native.resume {
        synthesized.push(if native.load {
            "session/resume via session/load"
        } else {
            "session/resume (-32002)"
        });
    }
    if !native.close {
        synthesized.push("session/close");
    }
    if !native.list {
        synthesized.push("session/list (this connection)");
    }
    let mut v2caps = Map::new();
    v2caps.insert("session".into(), Value::Object(session));
    if let Some(m) = marker(caps.pointer("/auth/status")) {
        v2caps.insert("auth".into(), json!({"status": m}));
    }
    let mut meta = caps
        .get("_meta")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    meta.insert(
        "roger.synthesis".into(),
        json!({"from": 1, "idempotency": "connection", "synthesized": synthesized}),
    );
    v2caps.insert("_meta".into(), Value::Object(meta));
    let methods: Vec<Value> = v1
        .get("authMethods")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|m| {
            let mut m = m.as_object()?.clone();
            rename(&mut m, "id", "methodId");
            m.entry("type").or_insert(json!("agent"));
            Some(Value::Object(m))
        })
        .collect();
    let info = v1
        .get("agentInfo")
        .cloned()
        .unwrap_or(json!({"name": "unknown", "version": "unknown"}));
    let v2 =
        json!({"protocolVersion": 2, "info": info, "capabilities": v2caps, "authMethods": methods});
    (v2, native)
}

/// v2 `session/new|resume` params -> v1: stdio servers lose `type`, required
/// empty arrays come back, `replayFrom` is not a v1 field.
fn environment(v2: &Value) -> Value {
    let mut v1 = v2.as_object().cloned().unwrap_or_default();
    v1.remove("replayFrom");
    let servers: Vec<Value> = v1
        .get("mcpServers")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .map(|s| {
            let mut s = s.as_object().cloned().unwrap_or_default();
            if s.get("type") == Some(&json!("stdio")) {
                s.remove("type");
                s.entry("args").or_insert(json!([]));
                s.entry("env").or_insert(json!([]));
            } else if s.get("type") == Some(&json!("http")) {
                s.entry("headers").or_insert(json!([]));
            }
            Value::Object(s)
        })
        .collect();
    v1.insert("mcpServers".into(), Value::Array(servers));
    Value::Object(v1)
}

fn session_result(v1: &Value, commands: Option<Value>) -> Value {
    let mut r = v1.as_object().cloned().unwrap_or_default();
    r.remove("models");
    r.remove("modes");
    if let Some(options) = r.get_mut("configOptions") {
        config_options(options);
    }
    if let Some(commands) = commands {
        r.insert("availableCommands".into(), commands);
    }
    Value::Object(r)
}

fn config_options(options: &mut Value) {
    for option in options.as_array_mut().into_iter().flatten() {
        let Some(o) = option.as_object_mut() else {
            continue;
        };
        rename(o, "id", "configId");
        for group in o
            .get_mut("options")
            .and_then(Value::as_array_mut)
            .into_iter()
            .flatten()
        {
            if let Some(g) = group.as_object_mut()
                && g.contains_key("options")
            {
                rename(g, "group", "groupId");
            }
        }
    }
}

fn available_commands(commands: &mut Value) {
    for command in commands.as_array_mut().into_iter().flatten() {
        let Some(c) = command.as_object_mut() else {
            continue;
        };
        c.entry("type").or_insert(json!("command"));
        if let Some(Value::Object(input)) = c.get_mut("input") {
            input.entry("type").or_insert(json!("text"));
        }
    }
}

/// v1 permission {toolCall, options} -> v2 {title, subject, options}.
fn permission(params: &mut Value) {
    let Some(p) = params.as_object_mut() else {
        return;
    };
    if p.contains_key("title") {
        return;
    }
    let tool = p.remove("toolCall");
    let title = tool
        .as_ref()
        .and_then(|t| t.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("Permission required")
        .to_owned();
    p.insert("title".into(), json!(title));
    if let Some(tool) = tool {
        p.insert(
            "subject".into(),
            json!({"type": "tool_call", "toolCall": tool}),
        );
    }
}

/// v2 form string properties have no `pattern`.
fn strip_patterns(params: &mut Value) {
    if let Some(props) = params
        .pointer_mut("/requestedSchema/properties")
        .and_then(Value::as_object_mut)
    {
        for prop in props.values_mut() {
            if let Some(p) = prop.as_object_mut() {
                p.remove("pattern");
            }
        }
    }
}

// ---- driver ---------------------------------------------------------------

fn to_value(frame: &TransportFrame) -> Option<Value> {
    match frame {
        TransportFrame::Single(message) => serde_json::to_value(message).ok(),
        _ => None,
    }
}

fn to_frame(value: Value) -> Result<TransportFrame, Error> {
    let message: RawJsonRpcMessage =
        serde_json::from_value(value).map_err(|e| Error::internal_error().data(e.to_string()))?;
    Ok(TransportFrame::Single(message))
}

/// Run the synthesis between a v2 `client` and a v1 `agent` channel.
pub(crate) async fn run(mut client: Channel, mut agent: Channel) -> Result<(), Error> {
    let mut synth = Synth::default();
    let send = |client: &Channel, agent: &Channel, outs: Vec<Out>| -> Result<(), Error> {
        for out in outs {
            let (tx, value) = match out {
                Out::Agent(v) => (&agent.tx, v),
                Out::Client(v) => (&client.tx, v),
            };
            tx.unbounded_send(to_frame(value)?)
                .map_err(|e| Error::internal_error().data(e.to_string()))?;
        }
        Ok(())
    };
    loop {
        tokio::select! {
            frame = client.rx.next() => {
                let Some(frame) = frame else { break };
                match to_value(&frame) {
                    Some(v) => send(&client, &agent, synth.on_client(v))?,
                    None => { let _ = agent.tx.unbounded_send(frame); }
                }
            }
            frame = agent.rx.next() => {
                let Some(frame) = frame else { break };
                match to_value(&frame) {
                    Some(v) => send(&client, &agent, synth.on_agent(v))?,
                    None => { let _ = client.tx.unbounded_send(frame); }
                }
            }
        }
    }
    // Client EOF: let the agent side see it; agent EOF: drain to the client.
    drop(agent.tx);
    while let Some(frame) = agent.rx.next().await {
        if let Some(v) = to_value(&frame) {
            for out in synth.on_agent(v) {
                if let Out::Client(v) = out
                    && let Ok(f) = to_frame(v)
                {
                    let _ = client.tx.unbounded_send(f);
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests;
