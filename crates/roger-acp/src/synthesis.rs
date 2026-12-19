//! Present an ACP1 agent to an ACP2 client.
//!
//! A v1 agent answers `session/prompt` when the foreground work it started ends; a v2 client expects
//! an insertion receipt, a `user_message` echo and `state_update`s. [`Synth`]
//! owns that work state and translates frames in both directions. [`run`]
//! drives it between two channels and enables the local receipt journal.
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
use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};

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

/// Record insertion evidence, not prompt text, credentials, or raw keys.
/// A key tag identifies a retry; the receipt itself is fresh per insertion.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Receipt {
    key: Option<String>,
    id: String,
    content: String,
}

fn digest(value: &Value) -> String {
    format!("{:x}", Sha256::digest(value.to_string()))
}

// v1 can split one text block into several replay chunks. Ignore those
// boundaries and display metadata, but keep non-text blocks in order.
fn content_digest(content: &Value) -> String {
    let mut hash = Sha256::new();
    for block in content.as_array().into_iter().flatten() {
        if block["type"] == "text"
            && let Some(text) = block["text"].as_str()
        {
            hash.update(text);
        } else {
            // 0xff cannot occur in UTF-8 text.
            hash.update([0xff]);
            hash.update(block.to_string());
            hash.update([0xff]);
        }
    }
    format!("{:x}", hash.finalize())
}

// The same local state root and v1 agent name scope a session across
// restarts. Closing releases the writer lock, not the insertion records.
fn state_dir() -> Result<PathBuf, Error> {
    let env = |name| {
        std::env::var_os(name)
            .filter(|p| !p.is_empty())
            .map(PathBuf::from)
    };
    let root = env("XDG_STATE_HOME")
        .or_else(|| env("HOME").map(|p| p.join(".local/state")))
        .ok_or_else(|| Error::internal_error().data("Missing ACP state directory"))?;
    Ok(root.join("roger-acp"))
}

fn session_key(session: &str) -> String {
    if !session.is_empty()
        && !session.contains("..")
        && session
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"._-".contains(&b))
    {
        session.to_owned()
    } else {
        digest(&json!(session))
    }
}

#[derive(Debug)]
struct Journal {
    file: File,
    index: PathBuf,
    agent_name: String,
    session_id: String,
    receipt_file: String,
}

#[derive(Debug, Default)]
struct History {
    journal: Option<Journal>,
    receipts: Vec<Receipt>,
    cwd: Option<Value>,
}

impl History {
    fn open(dir: &Path, agent: &str, session: &str, fresh: bool) -> io::Result<Self> {
        let receipt_file = digest(&json!([agent, session]));
        let path = dir.join("receipts").join(&receipt_file);
        let index = dir
            .join("sessions")
            .join(format!("{}.json", session_key(session)));
        std::fs::create_dir_all(dir.join("receipts"))?;
        std::fs::create_dir_all(dir.join("sessions"))?;
        let mut options = File::options();
        options.read(true).append(true).create(true);
        #[cfg(unix)]
        std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
        let file = options.open(path)?;
        // Don't let two local adapters both miss a retry and dispatch it.
        file.try_lock()?;
        let mut receipts = Vec::new();
        if fresh {
            file.set_len(0)?;
        } else {
            for line in BufReader::new(&file).lines() {
                receipts.push(serde_json::from_str(&line?)?);
            }
        }
        // The journal determines the count. Only the directory is recovered
        // from a previous snapshot, and only for this agent's own journal.
        let cwd = if fresh {
            None
        } else {
            File::open(&index)
                .ok()
                .and_then(|file| serde_json::from_reader::<_, Value>(file).ok())
                .filter(|old| old["receipt_file"] == receipt_file)
                .and_then(|old| old["cwd"].as_str().map(|path| json!(path)))
        };
        Ok(Self {
            journal: Some(Journal {
                file,
                index,
                agent_name: agent.to_owned(),
                session_id: session.to_owned(),
                receipt_file,
            }),
            receipts,
            cwd,
        })
    }

    fn publish(&self) -> io::Result<()> {
        let Some(j) = &self.journal else {
            return Ok(());
        };
        let mut temp =
            tempfile::NamedTempFile::new_in(j.index.parent().expect("sessions directory"))?;
        serde_json::to_writer(
            &mut temp,
            &json!({
                "agent_name": j.agent_name,
                "session_id": j.session_id,
                "cwd": self.cwd,
                "receipt_file": j.receipt_file,
                "receipt_count": self.receipts.len(),
            }),
        )?;
        temp.persist(&j.index)?;
        Ok(())
    }

    fn record(&mut self, receipt: Receipt) -> io::Result<()> {
        if let Some(j) = &mut self.journal {
            writeln!(j.file, "{}", serde_json::to_string(&receipt)?)?;
            j.file.sync_data()?;
        }
        self.receipts.push(receipt);
        self.publish()
    }
}

/// Match in insertion order, not by text alone: submitting the same text
/// twice yields two receipts. A foreign message must not consume either.
#[derive(Debug, Default)]
struct Replay {
    next: usize,
    user: Option<Value>,
}

impl Replay {
    fn push_chunk(&mut self, mut params: Value) {
        let block = params["update"]["content"].take();
        let user = self.user.get_or_insert_with(|| {
            params["update"]["sessionUpdate"] = json!("user_message");
            params["update"]["content"] = json!([]);
            params
        });
        user["update"]["content"]
            .as_array_mut()
            .expect("chunk array")
            .push(block);
    }
}

#[derive(Debug, Default)]
struct Session {
    active: bool,
    replay: Option<Replay>,
    work: Option<Work>,
    held: VecDeque<Submission>,
    history: History,
    state: Option<State>,
    closing: Option<(Value, Value)>,
    chunk: Option<(&'static str, String)>,
    commands: Option<Value>,
    config: Config,
    tool_calls: HashMap<String, Map<String, Value>>,
    /// Drop replayed updates of a resume served by v1 `session/load`.
    suppress: bool,
}

impl Session {
    // Tool details can arrive across several partial notifications.
    fn remember_tool_call(&mut self, update: &Map<String, Value>) {
        let Some(id) = update.get("toolCallId").and_then(Value::as_str) else {
            return;
        };
        let fields = self.tool_calls.entry(id.to_owned()).or_default();
        for key in ["name", "title", "kind", "rawInput"] {
            let Some(value) = update.get(key) else {
                continue;
            };
            let empty = match value {
                Value::Null => true,
                Value::String(s) => s.is_empty(),
                Value::Array(a) => a.is_empty(),
                Value::Object(o) => o.is_empty(),
                _ => false,
            };
            if !empty {
                fields.insert(key.into(), value.clone());
            }
        }
        if let Some(meta) = update.get("_meta").and_then(Value::as_object)
            && !meta.is_empty()
            && let Value::Object(cached) = fields.entry("_meta").or_insert_with(|| json!({}))
        {
            cached.extend(meta.clone());
        }
    }

    // Publish only after the native peer accepts the new session or resume.
    fn activate(&mut self, cwd: Option<Value>) -> io::Result<()> {
        if let Some(path) = cwd.filter(Value::is_string) {
            self.history.cwd = Some(path);
        }
        self.history.publish()?;
        self.active = true;
        Ok(())
    }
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
    Config(Option<String>),
    Legacy {
        session: String,
        key: String,
        value: String,
    },
    Close {
        session: String,
    },
    Other,
}

enum Reverse {
    Action {
        session: String,
        foreground: bool,
        permission: bool,
    },
    Other,
}

pub(crate) struct Synth {
    sessions: HashMap<String, Session>,
    /// Client request id (as JSON text) -> what its v1 response means.
    pending: HashMap<String, Pending>,
    /// v1 prompt id -> session.
    prompts: HashMap<String, String>,
    /// Keep numeric and string request IDs distinct, including on withdrawal.
    reverse: HashMap<Value, Reverse>,
    state_dir: Option<PathBuf>,
    agent_name: String,
    default_commands: Option<Value>,
    unlisted_model: bool,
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

/// Methods and setup features advertised by the v1 agent.
#[derive(Debug)]
struct Native {
    resume: bool,
    load: bool,
    close: bool,
    list: bool,
    system_prompt: bool,
    prompt_append_namespaces: Vec<String>,
}

impl Default for Native {
    fn default() -> Self {
        Self {
            resume: true,
            load: true,
            close: true,
            list: true,
            system_prompt: false,
            prompt_append_namespaces: Vec::new(),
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
            state_dir: None,
            agent_name: String::new(),
            default_commands: None,
            unlisted_model: false,
            native: Native::default(),
            nonce: nonce.to_owned(),
            counter: 0,
        }
    }

    fn next(&mut self, prefix: &str) -> String {
        self.counter += 1;
        format!("{prefix}-{}-{}", self.nonce, self.counter)
    }

    /// The session-scoped tag is not the externally visible receipt.
    fn message_id(&mut self, session: &str, key: Option<&str>) -> String {
        match key {
            Some(key) => digest(&json!([session, key])),
            None => self.next("msg"),
        }
    }

    fn attach(&mut self, session: &str, fresh: bool) -> io::Result<&mut Session> {
        let s = self.sessions.entry(session.to_owned()).or_default();
        if let Some(dir) = &self.state_dir
            && s.history.journal.is_none()
        {
            s.history = History::open(dir, &self.agent_name, session, fresh)?;
        }
        Ok(s)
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
                forward(
                    self,
                    Pending::New { cwd },
                    method,
                    environment(&params, &self.native),
                )
            }
            "session/resume" | "session/load" => {
                let Some(session) = session_of(&params) else {
                    return vec![Out::Client(error(id, -32602, "Invalid params"))];
                };
                let replay = match params.get("replayFrom") {
                    None | Some(Value::Null) => method == "session/load",
                    Some(cursor) if cursor.get("type") == Some(&json!("start")) => true,
                    Some(_) => {
                        return vec![Out::Client(error(
                            id,
                            -32602,
                            "Unsupported replayFrom cursor",
                        ))];
                    }
                };
                let mut v1 = environment(&params, &self.native);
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
                let Ok(s) = self.attach(&session, false) else {
                    return vec![Out::Client(error(
                        id,
                        -32603,
                        "Cannot open session receipts",
                    ))];
                };
                s.suppress = !replay && v1_method == "session/load";
                s.replay = replay.then(Replay::default);
                s.chunk = None;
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
                let session = session_of(&params);
                if let Some(sid) = &session
                    && let Some(s) = self.sessions.get(sid)
                    && let Some(key) = params["configId"].as_str()
                    && let Some(option) = s.config.legacy.iter().find(|o| o["configId"] == key)
                {
                    let Some(value) = params["value"].as_str() else {
                        return vec![Out::Client(error(id, -32602, "Invalid selector value"))];
                    };
                    let listed = option["options"]
                        .as_array()
                        .is_some_and(|choices| choices.iter().any(|c| c["value"] == value));
                    if !(listed || key == "model" && s.config.unlisted_model) {
                        return vec![Out::Client(error(id, -32602, "Unknown selector value"))];
                    }
                    let (setter, field) = if key == "model" {
                        ("session/set_model", "modelId")
                    } else {
                        ("session/set_mode", "modeId")
                    };
                    let pending = Pending::Legacy {
                        session: sid.clone(),
                        key: key.to_owned(),
                        value: value.to_owned(),
                    };
                    return forward(
                        self,
                        pending,
                        setter,
                        json!({"sessionId":sid, (field):value}),
                    );
                }
                let mut v1 = params;
                if let Some(o) = v1.as_object_mut() {
                    o.remove("type");
                }
                forward(self, Pending::Config(session), method, v1)
            }
            "session/close" => {
                let Some(session) = session_of(&params) else {
                    return forward(self, Pending::Other, method, params);
                };
                let active = self
                    .sessions
                    .get(&session)
                    .is_some_and(|s| s.work.is_some());
                let mut out = self.drop_held(&session);
                if active {
                    // Cancel first; the close goes out after the stop update.
                    self.sessions.get_mut(&session).unwrap().closing = Some((id, params));
                    out.push(Out::Agent(notification(
                        "session/cancel",
                        json!({"sessionId": session}),
                    )));
                    out.extend(self.withdraw(&session, true));
                } else {
                    out.extend(self.withdraw(&session, true));
                    if self.native.close {
                        out.extend(forward(self, Pending::Close { session }, method, params));
                    } else {
                        self.sessions.remove(&session);
                        out.push(Out::Client(result(id, json!({}))));
                    }
                }
                out
            }
            "session/list" if !self.native.list => {
                let mut sessions: Vec<Value> = self
                    .sessions
                    .iter()
                    .map(|(id, s)| {
                        let mut info = json!({"sessionId": id});
                        if let Some(cwd) = &s.history.cwd {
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
                out.extend(self.withdraw(&session, false));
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
        let Some(pending) = self.reverse.remove(&id) else {
            // Already settled locally. A late grant must not reach the agent.
            return Vec::new();
        };
        let mut out = vec![Out::Agent(message)];
        if let Reverse::Action {
            session,
            foreground: true,
            ..
        } = pending
            && self
                .sessions
                .get(&session)
                .is_some_and(|s| s.state == Some(State::RequiresAction))
            && !self.reverse.values().any(|r| {
                matches!(r, Reverse::Action {
                session: other, foreground: true, ..
            } if *other == session)
            })
        {
            out.extend(self.set_state(&session, State::Running, None));
        }
        out
    }

    /// A v1 peer may wait for an answer even after receiving session/cancel.
    /// Settle its request once, independently of the client's UI dismissal.
    fn withdraw(&mut self, session: &str, closing: bool) -> Vec<Out> {
        let mut out = Vec::new();
        self.reverse.retain(|id, pending| {
            let Reverse::Action {
                session: target,
                foreground,
                permission,
            } = pending
            else {
                return true;
            };
            if target != session || !(*foreground || closing) {
                return true;
            }
            out.push(Out::Client(notification(
                "$/cancel_request",
                json!({"requestId": id}),
            )));
            let answer = if *permission {
                json!({"outcome":{"outcome":"cancelled"}})
            } else {
                json!({"action":"cancel"})
            };
            out.push(Out::Agent(result(id.clone(), answer)));
            false
        });
        out
    }

    /// Answer every held prompt of `session` with -32800 (cancel or close).
    fn drop_held(&mut self, session: &str) -> Vec<Out> {
        let Some(s) = self.sessions.get_mut(session) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for sub in s.held.drain(..) {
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
            Some(Value::String(k)) if (1..=255).contains(&k.chars().count()) => {
                Some(self.message_id(&session, Some(k)))
            }
            Some(_) => return vec![Out::Client(error(id, -32602, "Invalid idempotencyKey"))],
        };
        let s = self.sessions.entry(session.clone()).or_default();
        if self.state_dir.is_some() && !s.active {
            return vec![Out::Client(error(id, -32002, "Session not active"))];
        }
        if key.is_some() {
            if let Some(receipt) = s.history.receipts.iter().find(|r| r.key == key) {
                return vec![Out::Client(result(id, json!({"messageId": receipt.id})))];
            }
            if let Some(sub) = s
                .work
                .iter_mut()
                .map(|w| &mut w.sub)
                .chain(s.held.iter_mut())
                .find(|sub| sub.key == key)
            {
                sub.client_ids.push(id);
                return Vec::new();
            }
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
    fn insert(&mut self, session: &str) -> io::Result<Vec<Out>> {
        let Some(work) = self.sessions.get(session).and_then(|s| s.work.as_ref()) else {
            return Ok(Vec::new());
        };
        if work.message_id.is_some() {
            return Ok(Vec::new());
        }
        let message_id = self.message_id(session, None);
        let s = self.sessions.get_mut(session).expect("session exists");
        let work = s.work.as_mut().expect("work exists");
        let content = work.sub.prompt.get("prompt").cloned().unwrap_or(json!([]));
        s.history.record(Receipt {
            key: work.sub.key.clone(),
            id: message_id.clone(),
            content: content_digest(&content),
        })?;
        work.message_id = Some(message_id.clone());
        let receipts = std::mem::take(&mut work.sub.client_ids);
        let mut out = vec![Out::Client(update(
            session,
            json!({"sessionUpdate": "user_message", "messageId": message_id, "content": content}),
        ))];
        out.extend(self.set_state(session, State::Running, None));
        for c in receipts {
            out.push(Out::Client(result(c, json!({"messageId": message_id}))));
        }
        Ok(out)
    }

    fn finish_work(&mut self, session: &str, reply: Result<Value, Value>) -> io::Result<Vec<Out>> {
        // Catch requests that crossed a cancellation on the wire.
        let closing = self
            .sessions
            .get(session)
            .is_some_and(|s| s.closing.is_some());
        let mut out = self.withdraw(session, closing);
        let inserted = self
            .sessions
            .get(session)
            .and_then(|s| s.work.as_ref())
            .is_some_and(|t| t.message_id.is_some());
        match reply {
            Ok(result) => {
                out.extend(self.insert(session)?);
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
                for c in work.sub.client_ids.drain(..) {
                    out.push(Out::Client(
                        json!({"jsonrpc": "2.0", "id": c, "error": err.clone()}),
                    ));
                }
            }
        }
        let s = self.sessions.get_mut(session).expect("session exists");
        s.work = None;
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
        Ok(out)
    }

    // ---- agent -> client -------------------------------------------------

    #[cfg(test)]
    fn on_agent(&mut self, message: Value) -> Vec<Out> {
        self.try_on_agent(message).unwrap()
    }

    fn try_on_agent(&mut self, message: Value) -> io::Result<Vec<Out>> {
        let method = message
            .get("method")
            .and_then(Value::as_str)
            .map(str::to_owned);
        let id = message.get("id").cloned();
        let params = message.get("params").cloned().unwrap_or(Value::Null);
        match (method.as_deref(), id) {
            (Some(method), Some(id)) => self.agent_request(id, method, params),
            (Some("session/update"), None) => self.agent_update(params),
            (Some("$/cancel_request"), None) => {
                let Some(pending) = params
                    .get("requestId")
                    .and_then(|id| self.reverse.get_mut(id))
                else {
                    return Ok(Vec::new()); // already withdrawn
                };
                *pending = Reverse::Other;
                Ok(vec![Out::Client(message)])
            }
            (Some(_), None) => Ok(vec![Out::Client(message)]),
            (None, Some(id)) => self.agent_response(id, message),
            (None, None) => Ok(vec![Out::Client(message)]),
        }
    }

    fn agent_request(
        &mut self,
        id: Value,
        method: &str,
        mut params: Value,
    ) -> io::Result<Vec<Out>> {
        if method.starts_with("fs/") || method.starts_with("terminal/") {
            return Ok(vec![Out::Agent(error(id, -32601, "Method not found"))]);
        }
        let reverse = matches!(method, "session/request_permission" | "elicitation/create");
        let session = session_of(&params);
        let mut out = Vec::new();
        if reverse && let Some(session) = &session {
            out.extend(self.insert(session)?);
        }
        match method {
            "elicitation/create" => strip_patterns(&mut params),
            "session/request_permission" => {
                permission(
                    &mut params,
                    session.as_ref().and_then(|id| self.sessions.get(id)),
                );
            }
            _ => {}
        }
        out.push(Out::Client(request(id.clone(), method, params)));
        let pending = if reverse && let Some(session) = session {
            let foreground = self
                .sessions
                .get(&session)
                .is_some_and(|s| s.work.is_some());
            if foreground {
                out.extend(self.set_state(&session, State::RequiresAction, None));
            }
            Reverse::Action {
                session,
                foreground,
                permission: method == "session/request_permission",
            }
        } else {
            Reverse::Other
        };
        self.reverse.insert(id, pending);
        Ok(out)
    }

    fn agent_update(&mut self, params: Value) -> io::Result<Vec<Out>> {
        let Some(session) = session_of(&params) else {
            return Ok(vec![Out::Client(notification("session/update", params))]);
        };
        if self.sessions.get(&session).is_some_and(|s| s.suppress) {
            return Ok(Vec::new());
        }
        let kind = params
            .pointer("/update/sessionUpdate")
            .and_then(Value::as_str);
        let mut out = Vec::new();
        if let Some(replay) = self.sessions.get(&session).and_then(|s| s.replay.as_ref()) {
            let chunk = kind == Some("user_message_chunk");
            if !chunk
                || replay
                    .user
                    .as_ref()
                    .is_some_and(|u| u["update"]["messageId"] != params["update"]["messageId"])
            {
                out.extend(self.flush_user(&session, true));
            }
            if chunk || kind == Some("user_message") {
                let replay = self
                    .sessions
                    .get_mut(&session)
                    .and_then(|s| s.replay.as_mut())
                    .expect("replay in progress");
                if chunk {
                    replay.push_chunk(params);
                } else {
                    replay.user = Some(params);
                }
                out.extend(self.flush_user(&session, !chunk));
                return Ok(out);
            }
        } else if matches!(kind, Some("user_message_chunk" | "user_message"))
            && self
                .sessions
                .get(&session)
                .is_some_and(|s| s.work.is_some())
        {
            // insert() owns the live echo and its receipt ID.
            return Ok(out);
        } else if kind.is_some_and(|k| EVIDENCE.contains(&k)) {
            out.extend(self.insert(&session)?);
        }
        let Some(mut u) = params.get("update").cloned() else {
            out.push(Out::Client(notification("session/update", params)));
            return Ok(out);
        };
        if self.translate_update(&session, &mut u) {
            let mut p = params;
            p["update"] = u;
            out.push(Out::Client(notification("session/update", p)));
        }
        Ok(out)
    }

    /// Replay one whole user message (an upsert, not an append to the
    /// client's previous echo). Wait for more chunks if no receipt matches.
    fn flush_user(&mut self, session: &str, boundary: bool) -> Option<Out> {
        let s = self.sessions.get_mut(session)?;
        let replay = s.replay.as_mut()?;
        let user = replay.user.as_ref()?;
        let digest = content_digest(&user["update"]["content"]);
        let found = s
            .history
            .receipts
            .iter()
            .enumerate()
            .skip(replay.next)
            // Don't mistake a partial chunk for a later, shorter message.
            .take(if boundary { usize::MAX } else { 1 })
            .find(|(_, r)| r.content == digest);
        let id = match found {
            Some((index, receipt)) => {
                replay.next = index + 1;
                Some(receipt.id.clone())
            }
            None if !boundary => return None,
            None => user["update"]["messageId"].as_str().map(str::to_owned),
        };
        let mut params = replay.user.take()?;
        s.chunk = None;
        params["update"]["messageId"] = json!(id.unwrap_or_else(|| self.next("user")));
        Some(Out::Client(notification("session/update", params)))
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
                let s = self.sessions.entry(session.to_owned()).or_default();
                s.chunk = None;
                s.remember_tool_call(o);
            }
            "plan" => {
                let entries = o.remove("entries").unwrap_or(json!([]));
                o.insert("sessionUpdate".into(), json!("plan_update"));
                o.insert(
                    "plan".into(),
                    json!({"type": "items", "planId": "plan", "entries": entries}),
                );
            }
            "current_mode_update" => {
                let Some(s) = self.sessions.get_mut(session) else {
                    return false;
                };
                let Some(mode) = o.get("currentModeId").and_then(Value::as_str) else {
                    return false;
                };
                if !s.config.set("mode", mode) {
                    return false;
                }
                *u = json!({"sessionUpdate":"config_option_update","configOptions":s.config.merged()});
            }
            "config_option_update" => {
                if let Some(options) = o.get_mut("configOptions") {
                    self.sessions
                        .entry(session.to_owned())
                        .or_default()
                        .config
                        .snapshot(options);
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

    fn session_result(&mut self, session: Option<&str>, mut res: Value) -> Value {
        if !res.is_object() {
            res = json!({});
        }
        if let Some(s) = session.and_then(|id| self.sessions.get_mut(id)) {
            s.config.bind(&mut res, self.unlisted_model);
            if let Some(commands) = &s.commands {
                res["availableCommands"] = commands.clone();
            } else if let Some(commands) = res.get_mut("availableCommands") {
                available_commands(commands);
            } else if let Some(commands) = &self.default_commands {
                res["availableCommands"] = commands.clone();
            }
        }
        res
    }

    fn agent_response(&mut self, id: Value, message: Value) -> io::Result<Vec<Out>> {
        if let Some(session) = id.as_str().and_then(|v1| self.prompts.remove(v1)) {
            let reply = match (message.get("result"), message.get("error")) {
                (_, Some(err)) => Err(err.clone()),
                (Some(r), None) => Ok(r.clone()),
                (None, None) => Ok(json!({})),
            };
            return self.finish_work(&session, reply);
        }
        let Some(pending) = self.pending.remove(&id_key(&id)) else {
            return Ok(vec![Out::Client(message)]);
        };
        let Some(res) = message.get("result").cloned() else {
            if let Pending::Resume { session, .. } = pending
                && let Some(s) = self.sessions.get_mut(&session)
            {
                s.suppress = false;
                s.replay = None;
                if !s.active {
                    self.sessions.remove(&session);
                }
            }
            return Ok(vec![Out::Client(message)]);
        };
        Ok(match pending {
            Pending::Initialize => {
                let (mut v2, native) = initialize_result(&res);
                self.agent_name = v2["info"]["name"].as_str().unwrap_or_default().to_owned();
                if self.state_dir.is_some() {
                    v2["capabilities"]["_meta"]["roger.synthesis"]["idempotency"] =
                        json!("session");
                }
                self.default_commands = res
                    .pointer("/_meta/availableCommands")
                    .filter(|v| v.is_array())
                    .cloned();
                if let Some(commands) = &mut self.default_commands {
                    available_commands(commands);
                }
                self.unlisted_model = res
                    .pointer("/_meta/modelState/_meta/acceptsUnlistedModelIds")
                    == Some(&Value::Bool(true));
                self.native = native;
                vec![Out::Client(result(id, v2))]
            }
            Pending::New { cwd } => {
                let session = res
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if let Some(session) = &session {
                    let Ok(s) = self.attach(session, true) else {
                        return Ok(vec![Out::Client(error(
                            id,
                            -32603,
                            "Cannot create session receipts",
                        ))]);
                    };
                    s.activate(cwd)?;
                }
                vec![Out::Client(result(
                    id,
                    self.session_result(session.as_deref(), res),
                ))]
            }
            Pending::Resume {
                session,
                replay,
                cwd,
            } => {
                let mut out = Vec::new();
                out.extend(self.flush_user(&session, true));
                let s = self.sessions.entry(session.clone()).or_default();
                s.activate(cwd)?;
                s.replay = None;
                s.suppress = false;
                if replay {
                    out.push(Out::Client(update(
                        &session,
                        json!({"sessionUpdate": "replay_complete"}),
                    )));
                }
                let state = s.state.take().unwrap_or(State::Stopped);
                out.extend(self.set_state(&session, state, None));
                out.push(Out::Client(result(
                    id,
                    self.session_result(Some(&session), res),
                )));
                out
            }
            Pending::Config(session) => {
                let mut r = res;
                if let Some(options) = r.get_mut("configOptions") {
                    if let Some(s) = session.and_then(|sid| self.sessions.get_mut(&sid)) {
                        s.config.snapshot(options);
                    } else {
                        config_options(options);
                    }
                }
                vec![Out::Client(result(id, r))]
            }
            Pending::Legacy {
                session,
                key,
                value,
            } => {
                let Some(s) = self.sessions.get_mut(&session) else {
                    return Ok(vec![Out::Client(error(id, -32002, "Resource not found"))]);
                };
                s.config.set(&key, &value);
                vec![Out::Client(result(
                    id,
                    json!({"configOptions": s.config.merged()}),
                ))]
            }
            Pending::Close { session } => {
                let mut out = self.withdraw(&session, true);
                self.sessions.remove(&session);
                out.push(Out::Client(result(id, res)));
                out
            }
            Pending::Other => vec![Out::Client(message)],
        })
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
        // Reuse the systemPrompt marker check above.
        system_prompt: session.contains_key("systemPrompt"),
        prompt_append_namespaces: caps
            .get("_meta")
            .and_then(Value::as_object)
            .into_iter()
            .flatten()
            .filter(|(_, v)| v.pointer("/systemPrompt/append") == Some(&Value::Bool(true)))
            .map(|(ns, _)| ns.clone())
            .collect(),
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
        .filter(|v| v.is_object())
        .cloned()
        .unwrap_or_else(|| {
            let meta = &v1["_meta"];
            let field = |key: &str| meta[key].as_str().filter(|s| !s.is_empty());
            let name = field("agentName")
                .or_else(|| field("agentId"))
                .unwrap_or("unknown");
            let version = field("agentVersion").unwrap_or("unknown");
            json!({"name":name,"version":version})
        });
    let mut v2 =
        json!({"protocolVersion": 2, "info": info, "capabilities": v2caps, "authMethods": methods});
    if let Some(meta) = v1.get("_meta") {
        v2["_meta"] = meta.clone();
    }
    (v2, native)
}

/// v2 `session/new|resume` params -> v1: stdio servers lose `type`, required
/// empty arrays come back, `replayFrom` is not a v1 field.
fn environment(v2: &Value, native: &Native) -> Value {
    let mut v1 = v2.as_object().cloned().unwrap_or_default();
    v1.remove("replayFrom");
    let prompt = &v2["systemPrompt"];
    if !native.system_prompt
        && prompt["mode"] == "append"
        && let Some(blocks) = prompt["content"].as_array()
    {
        let text = blocks
            .iter()
            .filter(|b| b["type"] == "text")
            .filter_map(|b| b["text"].as_str())
            .collect::<Vec<_>>()
            .join("\n\n");
        if !text.is_empty() {
            v1.remove("systemPrompt");
            let meta = v1.entry("_meta").or_insert_with(|| json!({}));
            append_prompt(meta, &text);
            if let Some(meta) = meta.as_object_mut() {
                for ns in &native.prompt_append_namespaces {
                    append_prompt(meta.entry(ns).or_insert_with(|| json!({})), &text);
                }
            }
        }
    }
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

fn append_prompt(meta: &mut Value, text: &str) {
    if let Some(meta) = meta.as_object_mut()
        && let Some(prompt) = meta
            .entry("systemPrompt")
            .or_insert_with(|| json!({}))
            .as_object_mut()
    {
        prompt.entry("append").or_insert_with(|| json!(text));
    }
}

/// Native snapshots replace one another. Selectors backed by separate v1
/// setters survive those snapshots unless the peer starts providing them.
#[derive(Debug, Default)]
struct Config {
    native: Vec<Value>,
    legacy: Vec<Value>,
    unlisted_model: bool,
}

impl Config {
    fn merged(&self) -> Value {
        Value::Array(self.native.iter().chain(&self.legacy).cloned().collect())
    }

    fn snapshot(&mut self, options: &mut Value) {
        config_options(options);
        let Some(items) = options.as_array_mut() else {
            return;
        };
        self.native.clone_from(items);
        self.legacy
            .retain(|option| !has_select(&self.native, &option["configId"]));
        items.extend_from_slice(&self.legacy);
    }

    fn bind(&mut self, res: &mut Value, unlisted_model: bool) {
        self.legacy.clear();
        if let Some(options) = res.get_mut("configOptions") {
            self.snapshot(options);
        }
        self.unlisted_model = unlisted_model
            || res.pointer("/models/_meta/acceptsUnlistedModelIds") == Some(&Value::Bool(true));
        let Some(r) = res.as_object_mut() else { return };
        for (key, name, field, list, id, current) in [
            (
                "model",
                "Model",
                "models",
                "availableModels",
                "modelId",
                "currentModelId",
            ),
            (
                "mode",
                "Mode",
                "modes",
                "availableModes",
                "id",
                "currentModeId",
            ),
        ] {
            let Some(state) = r.remove(field) else {
                continue;
            };
            if has_select(&self.native, &json!(key)) {
                continue;
            }
            let choices: Vec<_> = state[list]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|item| {
                    let value = item[id].as_str()?;
                    let mut choice =
                        json!({"value":value, "name":item["name"].as_str().unwrap_or(value)});
                    if let Some(description) = item["description"].as_str() {
                        choice["description"] = json!(description);
                    }
                    Some(choice)
                })
                .collect();
            let Some(first) = choices.first() else {
                continue;
            };
            let selected = state
                .get(current)
                .filter(|v| v.is_string())
                .unwrap_or(&first["value"]);
            self.legacy.push(json!({
                "configId":key, "category":key, "name":name, "type":"select",
                "currentValue":selected, "options":choices
            }));
        }
        if !self.legacy.is_empty() {
            r.insert("configOptions".into(), self.merged());
        }
    }

    fn set(&mut self, key: &str, value: &str) -> bool {
        let Some(option) = self.legacy.iter_mut().find(|o| o["configId"] == key) else {
            return false;
        };
        option["currentValue"] = json!(value);
        true
    }
}

fn has_select(options: &[Value], key: &Value) -> bool {
    options
        .iter()
        .any(|o| o["type"] == "select" && (o["configId"] == *key || o["category"] == *key))
}

fn config_options(options: &mut Value) {
    for option in options.as_array_mut().into_iter().flatten() {
        let Some(o) = option.as_object_mut() else {
            continue;
        };
        rename(o, "id", "configId");
        if matches!(
            o.get("configId").and_then(Value::as_str),
            Some("fast" | "fast-mode")
        ) && o.get("category").is_none_or(Value::is_null)
        {
            o.insert("category".into(), json!("speed"));
        }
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
fn permission(params: &mut Value, session: Option<&Session>) {
    let Some(p) = params.as_object_mut() else {
        return;
    };
    if let Some(tool) = p.remove("toolCall") {
        p.entry("subject")
            .or_insert_with(|| json!({"type":"tool_call", "toolCall":tool}));
    }
    let mut tool = p
        .get_mut("subject")
        .and_then(|s| s.get_mut("toolCall"))
        .and_then(Value::as_object_mut);
    if let Some(call) = &mut tool
        && let Some(id) = call.get("toolCallId").and_then(Value::as_str)
        && let Some(fields) = session.and_then(|s| s.tool_calls.get(id))
    {
        for (key, value) in fields {
            call.entry(key).or_insert_with(|| value.clone());
        }
    }
    let title = tool
        .and_then(|t| t.get("title"))
        .and_then(Value::as_str)
        .unwrap_or("Permission required")
        .to_owned();
    p.entry("title").or_insert(Value::String(title));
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
    let mut synth = Synth {
        state_dir: Some(state_dir()?),
        ..Synth::default()
    };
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
                    Some(v) => send(&client, &agent, synth.try_on_agent(v).map_err(crate::acp_error)?)?,
                    None => { let _ = client.tx.unbounded_send(frame); }
                }
            }
        }
    }
    // Client EOF: let the agent side see it; agent EOF: drain to the client.
    drop(agent.tx);
    while let Some(frame) = agent.rx.next().await {
        if let Some(v) = to_value(&frame) {
            for out in synth.try_on_agent(v).map_err(crate::acp_error)? {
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
