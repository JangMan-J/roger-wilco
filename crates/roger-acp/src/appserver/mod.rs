//! ACP v2 face for one app-server stdio donor. The client's tools are declared to each
//! thread as dynamic tools, and a call to one goes back to the client as `mcp/message`.
//! What the donor is told about its own tools is the caller's `--config`.
mod items;
mod lent;
mod options;
mod quota;
mod stored;
mod title;

use crate::steering::{STEERING, STEERING_VERSION, steering_request};
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, VecDeque},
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
    Thread(Box<lent::Opening>),
    /// `thread/read` of the thread a client wants to fork.
    Source(Box<lent::Opening>),
    /// What a session would start with: from its thread, the settings, then the models.
    PreviewThread(options::Preview),
    PreviewConfig(options::Preview),
    PreviewModels(options::Preview),
    Auth(Option<Value>),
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
    /// An interruption requested for a thread.
    Stop(String),
    /// `thread/unsubscribe` for a session the client is closing.
    Unload(String),
    Quiet,
}

/// A request to the client that has not been answered.
enum Lent {
    List(Box<lent::Opening>),
    /// The donor's request id, to be answered with the tool's result, and its thread.
    Call(Value, String),
}

impl Asked {
    fn read_client(&self) -> Option<&Value> {
        match self {
            Self::Status(id, _) | Self::Auth(Some(id)) | Self::Quota(id) => Some(id),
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
    input: Vec<Value>,
}

#[derive(Default)]
struct Session {
    model: String,
    effort: Option<String>,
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
    next: u64,
    asked: HashMap<u64, Asked>,
    lent: HashMap<String, Lent>,
    models: Vec<Value>,
    sessions: HashMap<String, Session>,
    /// Side threads by their id, each naming a session.
    titles: HashMap<String, title::Title>,
    auth: Option<Value>,
    quota: quota::Quota,
    /// The cursors announced for each thread, oldest first, by the activity each stands
    /// before. Closing or resuming a session does not invalidate them.
    cursors: HashMap<String, Vec<String>>,
    /// The client can take a rewind.
    rewind: bool,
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

/// The prompt's blocks as the donor takes them. `None` when there is nothing to say.
fn input(prompt: &Value) -> Option<Vec<Value>> {
    let input: Vec<Value> = prompt
        .as_array()?
        .iter()
        .filter_map(|block| match block["type"].as_str()? {
            "text" => Some(json!({"type":"text","text":block["text"]})),
            "image" => Some(json!({"type":"image","url":format!(
                "data:{};base64,{}",
                block["mimeType"].as_str()?,
                block["data"].as_str()?
            )})),
            "resource_link" => Some(json!({"type":"text","text":block["uri"]})),
            "resource" => Some(json!({"type":"text","text":block["resource"]["text"].as_str()?})),
            _ => None,
        })
        .collect();
    (!input.is_empty()).then_some(input)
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

    fn selectors(&self, model: &str, effort: Option<&str>) -> Value {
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
        Value::Array(selectors)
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
                self.rewind = p["capabilities"]["session"]["rewind"].is_object();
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
        let mut out = Vec::new();
        self.lent.retain(|key, step| {
            let held = matches!(step, Lent::Call(_, thread) if thread == sid);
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
            let selectors = self.selectors(&open.model, open.effort.as_deref());
            let body = json!({"configOptions":selectors,"availableCommands":options::commands()});
            return vec![result(id, body)];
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
        let Some(cwd) = p["cwd"].as_str() else {
            return vec![error(id, -32602, "Expected cwd")];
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
        if let Some((sid, _)) = &opening.fork {
            let params = json!({"threadId":sid});
            return vec![self.ask(Asked::Source(opening), "thread/read", params)];
        }
        let (method, params) = match &opening.resume {
            Some((sid, _)) => ("thread/resume", json!({"threadId":sid,"cwd":opening.cwd})),
            None => (
                "thread/start",
                json!({"cwd":opening.cwd,"dynamicTools":opening.declared()}),
            ),
        };
        vec![self.start(opening, method, params, self.settings())]
    }

    fn start(
        &mut self,
        opening: Box<lent::Opening>,
        method: &str,
        mut params: Value,
        config: Map<String, Value>,
    ) -> Out {
        params["config"] = Value::Object(config);
        if let Some(instructions) = &opening.instructions {
            params["developerInstructions"] = json!(instructions);
        }
        self.ask(Asked::Thread(opening), method, params)
    }

    /// The thread to fork exists. The fork keeps its lent tools, so they must be the same.
    fn fork(&mut self, opening: Box<lent::Opening>, source: &Value) -> Vec<Out> {
        let Some((sid, before)) = &opening.fork else {
            return Vec::new();
        };
        let path = source["path"].as_str().unwrap_or_default();
        if !std::path::Path::new(path).exists() {
            // The donor saves a thread with its first prompt.
            let message = "The session has no history to fork yet";
            return vec![error(opening.client, -32603, message)];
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
        // Left out, the fork would go back to the configured model.
        let (model, effort) = match self.sessions.get(sid) {
            Some(open) => (json!(open.model), json!(open.effort)),
            None => (source["model"].clone(), source["reasoningEffort"].clone()),
        };
        let mut config = self.settings();
        if model.is_string() {
            params["model"] = model;
        }
        if effort.is_string() {
            config.insert("model_reasoning_effort".into(), effort);
        }
        vec![self.start(opening, "thread/fork", params, config)]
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
        let Some(input) = input(&p["prompt"]) else {
            return vec![error(id, -32602, "Expected a prompt")];
        };
        let prompt = p["prompt"].clone();
        if let Some(target) = steering {
            let Some(activity) = session.activity.as_deref().filter(|_| {
                !session.cancel
                    && !session.compacting
                    && session.primary_receipt.as_deref() == Some(target)
            }) else {
                return vec![error(id, -32000, "No matching primary prompt for steering")];
            };
            let message = uuid::Uuid::now_v7().to_string();
            let steer = json!({"threadId":sid,"expectedTurnId":activity,"clientUserMessageId":message,"input":input});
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
            || self
                .asked
                .values()
                .any(|step| matches!(step, Asked::Rewind(_, thread, _) if thread == sid))
        {
            return Vec::new();
        }
        let Some(QueuedPrompt { id, prompt, input }) = session.held.pop_front() else {
            return Vec::new();
        };
        let message = uuid::Uuid::now_v7().to_string();
        session.cancel = false;
        session.starting = true;
        // The donor's own command for it; as text the model would only read the word.
        if input.len() == 1
            && input[0]["text"]
                .as_str()
                .is_some_and(|t| t.trim() == "/compact")
        {
            let params = json!({"threadId":sid});
            session.compacting = true;
            return vec![
                running(sid),
                self.ask(
                    Asked::Compact(sid.into(), id, message, prompt),
                    "thread/compact/start",
                    params,
                ),
            ];
        }
        session.primary_receipt = Some(message.clone());
        let mut start = json!({"threadId":sid,"clientUserMessageId":message,"input":input,"model":session.model,"summary":"auto"});
        if let Some(effort) = &session.effort {
            start["effort"] = json!(effort);
        }
        let words = input.iter().find_map(|block| block["text"].as_str());
        let side = match (words, session.unnamed.take()) {
            (Some(words), Some(cwd)) => Some(title::Title::new(sid, &cwd, words, &session.model)),
            _ => None,
        };
        if side.is_some() {
            session.naming = true;
        }
        let mut out = vec![self.ask(
            Asked::Prompt(sid.into(), id, message, prompt),
            "turn/start", // vocab-allow: donor field or method
            start,
        )];
        if let Some(side) = side {
            let params = side.thread(&self.settings());
            out.push(self.ask(Asked::Side(side), "thread/start", params));
        }
        out
    }

    /// Set one option. `false` where it is not offered.
    fn choose(&self, session: &mut Session, config: &str, value: &str) -> bool {
        match config {
            "model"
                if self
                    .models
                    .iter()
                    .any(|m| m["hidden"] != true && m["model"] == value) =>
            {
                session.model = value.into();
                self.clamp_effort(session);
                true
            }
            "reasoning_effort"
                if self
                    .models
                    .iter()
                    .any(|m| m["model"] == session.model && options::offers_effort(m, value)) =>
            {
                session.effort = Some(value.into());
                true
            }
            _ => false,
        }
    }

    fn clamp_effort(&self, session: &mut Session) {
        if let Some(model) = self.models.iter().find(|m| m["model"] == session.model) {
            session.effort = session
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
        let Some(mut session) = self.sessions.remove(sid) else {
            return vec![unknown(id, sid)];
        };
        let chosen = p["type"] == "id" && self.choose(&mut session, config, value);
        let selectors = self.selectors(&session.model, session.effort.as_deref());
        self.sessions.insert(sid.into(), session);
        if !chosen {
            return vec![error(id, -32602, "Unknown selector value")];
        }
        vec![result(id, json!({"configOptions":selectors}))]
    }

    fn cancel(&mut self, sid: &str) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        let mut out = session.cancel_held();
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

    fn answered_by_client(&mut self, frame: &Value) -> Vec<Out> {
        let Some(step) = frame["id"].as_str().and_then(|key| self.lent.remove(key)) else {
            return Vec::new();
        };
        match step {
            Lent::List(mut opening) => match opening.listed(&frame["result"]["result"]) {
                Ok(()) => self.list_or_start(opening),
                Err(message) => vec![error(opening.client, -32603, message)],
            },
            Lent::Call(donor, _) => vec![donor_reply(donor, lent::outcome(frame))],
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
        let v = &frame["result"];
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
                Asked::Models(Some(opening)) | Asked::Thread(opening) | Asked::Source(opening) => {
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
                Asked::Models(None) | Asked::Side(_) | Asked::Quiet => Vec::new(),
            };
        }
        match step {
            Asked::Init(id) => {
                self.ready = true;
                vec![
                    Out::Donor(json!({"method":"initialized"})),
                    result(
                        id,
                        // A rewind is offered on each cursor, not here.
                        json!({"protocolVersion":2,
                            "info":{"name":"roger-appserver","version":env!("CARGO_PKG_VERSION")},
                            "capabilities":{"auth":{"status":{}},"quota":{},
                                "session":{"prompt":{"image":{},"embeddedContext":{}},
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
            Asked::Thread(opening) => {
                let Some(sid) = v["thread"]["id"].as_str() else {
                    return vec![error(opening.client, -32603, "The donor started no thread")];
                };
                if let Some((requested, _)) = &opening.resume
                    && (requested != sid || !opening.matches_rollout(&v["thread"]))
                {
                    return vec![unknown(opening.client, requested)];
                }
                let thread = &v["thread"];
                let status = &thread["status"];
                let mut session = Session {
                    model: v["model"].as_str().unwrap_or_default().into(),
                    effort: v["reasoningEffort"].as_str().map(str::to_owned),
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
                for (config, value) in &opening.choices {
                    self.choose(&mut session, config, value);
                }
                self.clamp_effort(&mut session);
                let selectors = self.selectors(&session.model, session.effort.as_deref());
                if opening.resume.is_some()
                    && let Some(open) = self.sessions.get_mut(sid)
                {
                    // Resuming an open session changes its setup, not its in-flight work.
                    open.model = session.model;
                    open.effort = session.effort;
                    open.servers = session.servers;
                    if !already_working {
                        open.activity = session.activity;
                    }
                } else {
                    self.sessions.insert(sid.into(), session);
                }
                let mut out = Vec::new();
                let mut body = json!({"configOptions":selectors,
                    "availableCommands":options::commands()});
                match opening.resume {
                    Some((_, true)) => {
                        let history = items::history(thread, self.rewind);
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
                }
                out.push(result(opening.client, body));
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
            // Otherwise `thread/closed` follows once the donor has let go of it.
            Asked::Unload(sid) if v["status"] == "notLoaded" => self.release(&sid),
            Asked::Unload(_) => Vec::new(),
            Asked::Source(opening) => self.fork(opening, &v["thread"]),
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
                let selectors = self.selectors(model, preview.effort.as_deref());
                let body =
                    json!({"configOptions":selectors,"availableCommands":options::commands()});
                vec![result(preview.client, body)]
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
                self.next += 1;
                let (key, request) = lent::call(self.next, server, sid, p);
                self.lent.insert(key, Lent::Call(id, sid.into()));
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
            "item/commandExecution/requestApproval" | "item/fileChange/requestApproval" => {
                vec![donor_reply(id, json!({"decision":"decline"}))]
            }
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
            "item/started" | "item/completed" => {
                let done = method == "item/completed";
                let items: Vec<_> = items::item(&p["item"], done, &session.streamed)
                    .into_iter()
                    .map(|body| update(&sid, body))
                    .collect();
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
) -> io::Result<()> {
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
    const EXPECTED: &str = "Expected appserver [--config JSON] -- PROGRAM [ARG]...";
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
    crate::acp::Adapter::serve(|acp| serve(acp, config, program, rest))
        .await
        .map_err(|e| format!("app-server transport: {e}"))
}
