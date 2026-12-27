//! ACP v2 face for a donor that speaks line-delimited JSON on stdio, one process for each
//! open session. Stored sessions are read and changed on disk, without starting one. The
//! client's tools reach the donor over its control channel; no port is opened.
mod catalog;
mod control;
mod events;
mod mcp_bridge;
#[allow(dead_code)] // its slug rule is used by its own tests only
mod store;

use crate::steering::{STEERING, STEERING_VERSION, steering_request};
use catalog::{Catalog, Quota, Selection};
use control::{Event, Line, Open, Setup};
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    io,
    path::{Path, PathBuf},
    time::Duration,
};
use store::{RewindCut, StoreError};
use tokio::{sync::mpsc::UnboundedSender, task::JoinSet, time::timeout};

const LIST_PAGE: usize = 50;
/// How long interrupted work may take to end before its donor is killed.
const STOP: Duration = Duration::from_secs(5);
/// How long the client may take to list its tools before prompts go ahead without them.
const LISTING: Duration = Duration::from_secs(15);

/// A control request to a donor that has not been answered.
enum Asked {
    Hello,
    Usage(Value),
    Rename(Value, String),
    Stop(Value),
    Settings(Plan),
    Quiet,
}

/// Settings to apply one after another, then to read back.
struct Plan {
    steps: VecDeque<(&'static str, Value)>,
    /// The client's `session/set_config_option`; without one, a refused step is skipped.
    client: Option<Value>,
}

struct Donor {
    line: Line,
    /// `None` for the one that answers account and catalog questions.
    session: Option<String>,
    asked: HashMap<String, Asked>,
    /// It answered `initialize`.
    ready: bool,
    /// What it last said was wrong.
    error: Option<String>,
}

/// A request to the client that has not been answered.
struct Lent {
    donor: u64,
    /// The donor's own request, to be answered with the outcome.
    request: String,
    session: String,
    kind: LentKind,
}

enum LentKind {
    /// An MCP message, and the server whose tools it lists.
    Mcp(Value, Option<String>),
    Permission(Value),
    Question(Value),
    /// The id under which a page's completion will be announced.
    Elicitation,
}

/// A question that waits for the account donor.
enum Waiting {
    Auth(Value),
    Quota(Value),
    Options(Value),
}

impl Waiting {
    fn client(&self) -> &Value {
        match self {
            Self::Auth(id) | Self::Quota(id) | Self::Options(id) => id,
        }
    }
}

/// A prompt the donor has not inserted.
struct Submission {
    id: Value,
    message: String,
    prompt: Value,
    content: Vec<Value>,
    compact: bool,
}

/// The request that is opening a session.
struct Opening {
    client: Value,
    /// History to replay before the answer. `None` for a new or forked session.
    resume: Option<Vec<Value>>,
    choices: Vec<(String, String)>,
    /// The conversation was copied for this request, and goes if the request fails.
    copied: bool,
}

/// What to do once a session's donor has left.
enum After {
    Close(Value),
    Archive(Value),
    Delete(Value),
    Rewind(Value, String),
    /// Nothing but take another donor.
    Restart,
}

impl After {
    /// The session ends with it, so nothing more is taken.
    fn ends(&self) -> bool {
        !matches!(self, Self::Rewind(..) | Self::Restart)
    }
}

#[derive(Default)]
struct Session {
    donor: Option<u64>,
    setup: Setup,
    /// Lent server names to the client's ids for them.
    servers: HashMap<String, String>,
    /// Lent servers whose tools the donor has not received.
    unlisted: HashSet<String>,
    selection: Selection,
    opening: Option<Opening>,
    /// The setup changed while work was running; the next prompt needs another donor.
    stale: bool,
    /// The conversation has an entry to go back to.
    begun: bool,
    held: VecDeque<Submission>,
    /// Written to the donor, not inserted yet. All but the first join running work.
    sent: VecDeque<Submission>,
    working: bool,
    /// The receipt that steering has to name.
    primary: Option<String>,
    compact: bool,
    cancel: bool,
    /// Questions the person has to answer before work goes on.
    blocked: usize,
    leaving: Vec<After>,
    /// A rewind, its cursor and the cut before it, until a donor accepts the new one.
    rewinding: Option<(Value, String, Option<RewindCut>)>,
    live: events::Live,
}

impl Session {
    fn ending(&self) -> bool {
        self.leaving.iter().any(After::ends)
    }

    fn drop_held(&mut self) -> Vec<Value> {
        self.held.drain(..).map(|q| cancelled(q.id)).collect()
    }

    fn state(&self) -> Value {
        let state = if self.blocked > 0 {
            "requires_action"
        } else if self.working {
            "running"
        } else {
            "idle" // vocab-allow: ACP state
        };
        json!({"sessionUpdate":"state_update","state":state,"background":self.live.background()})
    }
}

struct Bridge {
    program: String,
    args: Vec<String>,
    /// Where the donor keeps its sessions, and whether the caller chose it.
    store: PathBuf,
    chosen: bool,
    events: UnboundedSender<Event>,
    running: JoinSet<()>,
    next: u64,
    donors: HashMap<u64, Donor>,
    sessions: HashMap<String, Session>,
    lent: HashMap<String, Lent>,
    waiting: Vec<Waiting>,
    catalog: Catalog,
    /// What a new session starts with, once a donor has told.
    defaults: Option<Selection>,
    quota: Quota,
    /// The client can take a rewind, fill in a form, open a page.
    rewind: bool,
    forms: bool,
    pages: bool,
    /// Pages the client was asked to open, by the donor's id.
    opened: HashSet<String>,
}

fn result(id: Value, body: Value) -> Value {
    crate::acp::result(id, body)
}

fn error(id: Value, code: i64, message: &str) -> Value {
    crate::acp::error(id, code, message)
}

fn cancelled(id: Value) -> Value {
    error(id, -32800, "Request cancelled")
}

fn unknown(id: Value, sid: &str) -> Value {
    crate::acp::missing(id, sid, "Session not found")
}

fn update(sid: &str, body: Value) -> Value {
    crate::acp::update(sid, body)
}

fn refused(id: Value, sid: &str, why: StoreError) -> Value {
    match why {
        StoreError::NotFound(_) => unknown(id, sid),
        StoreError::InvalidParams(why) => error(id, -32602, &why),
        StoreError::Io(why) => error(id, -32603, &why),
    }
}

/// The client's setup as the donor takes it, with its ids for the servers it lends.
fn setup(p: &Value) -> Result<(Setup, HashMap<String, String>), &'static str> {
    let cwd = p["cwd"].as_str().filter(|c| Path::new(c).is_absolute());
    let cwd = cwd.ok_or("Expected an absolute cwd")?;
    if !Path::new(cwd).is_dir() {
        return Err("The working directory does not exist");
    }
    let mut setup = Setup {
        cwd: cwd.into(),
        ..Setup::default()
    };
    for dir in p["additionalDirectories"].as_array().into_iter().flatten() {
        setup
            .dirs
            .push(dir.as_str().ok_or("Invalid additional directory")?.into());
    }
    let mut servers = HashMap::new();
    for server in p["mcpServers"].as_array().into_iter().flatten() {
        let name = server["name"].as_str().filter(|n| !n.is_empty());
        let name = name.ok_or("Expected a name for each MCP server")?;
        if servers.contains_key(name) || setup.external.contains_key(name) {
            return Err("Expected unique MCP server names");
        }
        let pairs = |key: &str| -> Map<String, Value> {
            let list = server[key].as_array().into_iter().flatten();
            list.filter_map(|e| Some((e["name"].as_str()?.to_owned(), e["value"].clone())))
                .collect()
        };
        let entry = match server["type"].as_str() {
            Some("acp") => {
                let id = server["serverId"].as_str().ok_or("Expected a serverId")?;
                servers.insert(name.to_owned(), id.to_owned());
                setup.lent.push(name.into());
                continue;
            }
            Some("http") => {
                json!({"type":"http","url":server["url"],"headers":pairs("headers")})
            }
            Some("stdio") | None => json!({"type":"stdio","command":server["command"],
                "args":server["args"].as_array().cloned().unwrap_or_default(),"env":pairs("env")}),
            Some(_) => return Err("Unsupported MCP server type"),
        };
        setup.external.insert(name.into(), entry);
    }
    let prompt = &p["systemPrompt"];
    if !prompt.is_null() {
        let replace = match prompt["mode"].as_str() {
            Some("append") => false,
            Some("override") => true,
            _ => return Err("Unsupported system prompt mode"),
        };
        let blocks = prompt["content"].as_array().into_iter().flatten();
        let words: Option<Vec<&str>> = blocks.map(|b| b["text"].as_str()).collect();
        let words = words.ok_or("Expected text in the system prompt")?;
        setup.prompt = (!words.is_empty()).then(|| (replace, words.join("\n\n")));
    }
    Ok((setup, servers))
}

impl Bridge {
    fn key(&mut self, what: &str) -> String {
        self.next += 1;
        format!("roger:{what}:{}", self.next)
    }

    fn ask(&mut self, donor: u64, step: Asked, subtype: &str, body: Value) {
        let key = self.key(subtype);
        if let Some(donor) = self.donors.get_mut(&donor) {
            donor.line.send(control::request(&key, subtype, body));
            donor.asked.insert(key, step);
        }
    }

    fn tell(&self, donor: u64, frame: Value) {
        if let Some(donor) = self.donors.get(&donor) {
            donor.line.send(frame);
        }
    }

    fn spawn(&mut self, session: Option<&str>, setup: &Setup, open: &Open) -> io::Result<u64> {
        self.next += 1;
        let number = self.next;
        let mut args = self.args.clone();
        args.extend(control::args(setup, open));
        let dir = self.chosen.then_some(self.store.as_path());
        let line = control::spawn(
            number,
            &self.program,
            args,
            &setup.cwd,
            dir,
            self.events.clone(),
            &mut self.running,
        )?;
        self.donors.insert(
            number,
            Donor {
                line,
                session: session.map(str::to_owned),
                asked: HashMap::new(),
                ready: false,
                error: None,
            },
        );
        let hello = json!({"hooks":{},"sdkMcpServers":setup.lent});
        self.ask(number, Asked::Hello, "initialize", hello);
        Ok(number)
    }

    /// Give a session its donor, continuing the stored conversation if there is one.
    fn start(&mut self, sid: &str) -> io::Result<()> {
        let Some(session) = self.sessions.get(sid) else {
            return Ok(());
        };
        let setup = session.setup.clone();
        let saved = store::find_transcript(&self.store, sid).is_ok();
        let cut = store::read_rewind_cut(&self.store, sid).and_then(|c| c.resume_session_at);
        let open = if saved {
            Open::Saved(sid, cut.as_deref())
        } else {
            Open::New(sid)
        };
        let number = self.spawn(Some(sid), &setup, &open)?;
        let session = self.sessions.get_mut(sid).expect("checked above");
        session.donor = Some(number);
        session.stale = false;
        session.unlisted = setup.lent.iter().cloned().collect();
        if !session.unlisted.is_empty() {
            control::later(LISTING, Event::Listed(number), &self.events);
        }
        Ok(())
    }

    /// A donor that can answer for the account: any that is ready, or one started for it.
    fn account(&mut self, waiting: Waiting) -> Vec<Value> {
        // Only a donor without a session of its own knows what a new one starts with.
        let preview = matches!(waiting, Waiting::Options(_)) && self.defaults.is_none();
        let ready = self.donors.iter().find(|(_, d)| d.ready && !preview);
        let ready = ready.map(|(number, _)| *number);
        self.waiting.push(waiting);
        if let Some(number) = ready {
            return self.serve_waiting(number);
        }
        if self.donors.values().any(|d| d.session.is_none()) {
            return Vec::new();
        }
        let setup = Setup {
            cwd: std::env::temp_dir().to_string_lossy().into_owned(),
            ..Setup::default()
        };
        match self.spawn(None, &setup, &Open::Detached) {
            Ok(_) => Vec::new(),
            Err(why) => self.fail_waiting(&why.to_string()),
        }
    }

    fn serve_waiting(&mut self, donor: u64) -> Vec<Value> {
        let mut out = Vec::new();
        for waiting in std::mem::take(&mut self.waiting) {
            match waiting {
                Waiting::Auth(id) => out.push(result(id, self.catalog.auth())),
                Waiting::Quota(id) => {
                    let body = json!({"skip_behaviors":true});
                    self.ask(donor, Asked::Usage(id), "get_usage", body);
                }
                Waiting::Options(id) => {
                    let defaults = self.defaults.clone().unwrap_or_default();
                    let selectors = self.catalog.selectors(&defaults);
                    let commands = self.catalog.commands();
                    out.push(result(
                        id,
                        json!({"configOptions":selectors,"availableCommands":commands}),
                    ));
                }
            }
        }
        out
    }

    fn fail_waiting(&mut self, why: &str) -> Vec<Value> {
        let waiting = std::mem::take(&mut self.waiting).into_iter();
        waiting
            .map(|w| error(w.client().clone(), -32603, why))
            .collect()
    }

    fn client(&mut self, frame: Value) -> Vec<Value> {
        let id = frame["id"].clone();
        let Some(method) = frame["method"].as_str() else {
            return self.answered_by_client(&frame);
        };
        let p = &frame["params"];
        let sid = p["sessionId"].as_str().unwrap_or_default().to_owned();
        match method {
            "initialize" if p["protocolVersion"] == 2 => self.initialize(id, p),
            "initialize" => vec![error(id, -32602, "Expected ACP protocol version 2")],
            "$/cancel_request" => self.cancel_request(&p["requestId"]),
            "session/cancel" => {
                let mut out = self.cancel(&sid);
                if !id.is_null() {
                    out.push(result(id, json!({})));
                }
                out
            }
            "mcp/message" if id.is_null() => {
                self.progress(p);
                Vec::new()
            }
            _ if id.is_null() => Vec::new(),
            "session/new" => self.new_session(id, p),
            "session/resume" => self.resume(id, &sid, p),
            "session/fork" => self.fork(id, &sid, p),
            "session/prompt" => self.prompt(id, &sid, p),
            "session/close" if !self.sessions.contains_key(&sid) => vec![result(id, json!({}))],
            "session/close" => self.leave(&sid, After::Close(id)),
            "session/archive" | "session/delete" | "session/unarchive" | "session/status"
                if sid.is_empty() =>
            {
                vec![error(id, -32602, "Expected a session")]
            }
            "session/archive" | "session/delete" => {
                let archive = method == "session/archive";
                if self.sessions.contains_key(&sid) {
                    let after = if archive {
                        After::Archive
                    } else {
                        After::Delete
                    };
                    return self.leave(&sid, after(id));
                }
                vec![self.put_away(id, &sid, archive)]
            }
            "session/unarchive" => match store::set_archived(&self.store, &sid, false) {
                Ok(()) => vec![result(id, json!({}))],
                Err(why) => vec![refused(id, &sid, why)],
            },
            "session/rewind" => {
                let Some(cursor) = p["cursorId"].as_str().filter(|_| self.rewind) else {
                    return vec![error(id, -32602, "Unknown cursorId")];
                };
                if !self
                    .sessions
                    .get(&sid)
                    .is_some_and(|s| s.leaving.is_empty() && s.rewinding.is_none())
                {
                    return vec![unknown(id, &sid)];
                }
                self.leave(&sid, After::Rewind(id, cursor.into()))
            }
            "session/list" => vec![self.list(id, p)],
            "session/status" => {
                if let Some(session) = self.sessions.get(&sid) {
                    return vec![result(id, json!({"status":"open","state":session.state()}))];
                }
                match store::session_status(&self.store, &sid, None, &[]) {
                    Ok(body) => vec![result(id, body)],
                    Err(why) => vec![refused(id, &sid, why)],
                }
            }
            "session/set_title" => self.rename(id, &sid, p),
            "session/set_config_option" => self.select(id, &sid, p),
            "session/options" => match self.sessions.get(&sid) {
                Some(session) => {
                    let selectors = self.catalog.selectors(&session.selection);
                    let commands = self.catalog.commands();
                    vec![result(
                        id,
                        json!({"configOptions":selectors,"availableCommands":commands}),
                    )]
                }
                None if !sid.is_empty() && store::find_transcript(&self.store, &sid).is_err() => {
                    vec![unknown(id, &sid)]
                }
                None => self.account(Waiting::Options(id)),
            },
            "auth/status" => self.account(Waiting::Auth(id)),
            "quota/status" => self.account(Waiting::Quota(id)),
            "tool_call/cancel" => {
                let call = p["toolCallId"].as_str().unwrap_or_default();
                let found = self.sessions.get(&sid).and_then(|s| {
                    let task = s.live.task(call)?.to_owned();
                    Some((s.donor?, task))
                });
                let Some((donor, task)) = found else {
                    return vec![error(id, -32602, "Nothing to stop for this tool call")];
                };
                self.ask(donor, Asked::Stop(id), "stop_task", json!({"task_id":task}));
                Vec::new()
            }
            _ => vec![error(id, -32601, "Method not found")],
        }
    }

    fn initialize(&mut self, id: Value, p: &Value) -> Vec<Value> {
        let caps = &p["capabilities"];
        self.rewind = caps["session"]["rewind"].is_object();
        self.forms = caps["elicitation"]["form"].is_object();
        self.pages = caps["elicitation"]["url"].is_object();
        // A rewind is offered on each cursor, not here.
        let body = json!({"protocolVersion":2,
            "info":{"name":"roger-streamjson","version":env!("CARGO_PKG_VERSION")},
            "capabilities":{"auth":{"status":{}},"quota":{},
                "session":{"prompt":{"image":{},"embeddedContext":{}},
                    "mcp":{"acp":{},"http":{},"stdio":{}},"title":{},"systemPrompt":{},
                    "additionalDirectories":{},"list":{},"status":{},"archive":{},"delete":{},
                    "options":{},"fork":{},"_meta":{(STEERING):STEERING_VERSION}}}});
        vec![result(id, body)]
    }

    fn list(&self, id: Value, p: &Value) -> Value {
        let filter = match store::ArchiveFilter::from_param(p["archived"].as_str()) {
            Ok(filter) => filter,
            Err(why) => return error(id, -32602, why),
        };
        let from = match &p["cursor"] {
            Value::Null => 0,
            cursor => match cursor
                .as_str()
                .and_then(|c| c.strip_prefix("offset:")?.parse::<usize>().ok())
            {
                Some(from) => from,
                None => return error(id, -32602, "Invalid cursor"),
            },
        };
        let mut rows = match store::list_sessions(&self.store, p["cwd"].as_str(), filter) {
            Ok(rows) => rows,
            Err(why) => return refused(id, "", why),
        };
        // A row needs a directory to be resumed in.
        rows.retain(|row| {
            row["cwd"]
                .as_str()
                .is_some_and(|c| Path::new(c).is_absolute())
        });
        let total = rows.len();
        let page: Vec<Value> = rows.into_iter().skip(from).take(LIST_PAGE).collect();
        let mut body = json!({"sessions":page});
        if from + LIST_PAGE < total {
            body["nextCursor"] = json!(format!("offset:{}", from + LIST_PAGE));
        }
        result(id, body)
    }

    fn put_away(&self, id: Value, sid: &str, archive: bool) -> Value {
        let done = if archive {
            store::set_archived(&self.store, sid, true)
        } else {
            store::delete_session(&self.store, sid)
        };
        match done {
            Ok(()) => result(id, json!({})),
            // Deleting what is not there leaves nothing to do.
            Err(StoreError::NotFound(_)) if !archive => result(id, json!({})),
            Err(why) => refused(id, sid, why),
        }
    }

    fn rename(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Value> {
        let title = p["title"].as_str().unwrap_or_default().trim().to_owned();
        if sid.is_empty() || title.is_empty() || title.contains(['\n', '\r']) {
            return vec![error(id, -32602, "Expected a session and a one-line title")];
        }
        let ready = |n: &u64| self.donors.get(n).is_some_and(|d| d.ready);
        let donor = self.sessions.get(sid).and_then(|s| s.donor).filter(ready);
        if let Some(donor) = donor {
            let body = json!({"title":title});
            self.ask(donor, Asked::Rename(id, title), "rename_session", body);
            return Vec::new();
        }
        match store::set_title(&self.store, sid, &title) {
            Ok(()) => vec![result(id, json!({"title":title}))],
            Err(why) => vec![refused(id, sid, why)],
        }
    }

    fn new_session(&mut self, id: Value, p: &Value) -> Vec<Value> {
        let sid = uuid::Uuid::now_v7().to_string();
        self.open(id, &sid, p, None, false, Session::default())
    }

    fn fork(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Value> {
        // Checked before anything is written.
        if let Err(why) = catalog::initial(p).and(setup(p).map(drop)) {
            return vec![error(id, -32602, why)];
        }
        let (child, _) = match store::fork_session(&self.store, sid, p["cursorId"].as_str(), None) {
            Ok(child) => child,
            Err(why) => return vec![refused(id, sid, why)],
        };
        let source = self.sessions.get(sid);
        let session = Session {
            selection: source.map(|s| s.selection.clone()).unwrap_or_default(),
            begun: true,
            ..Session::default()
        };
        self.open(id, &child, p, None, true, session)
    }

    fn resume(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Value> {
        let from = &p["replayFrom"];
        if !from.is_null() && from["type"] != "start" {
            return vec![error(id, -32602, "Unknown replayFrom")];
        }
        let open = self.sessions.get(sid);
        let unsettled =
            |s: &Session| !s.leaving.is_empty() || s.opening.is_some() || s.rewinding.is_some();
        if open.is_some_and(unsettled) {
            return vec![error(id, -32603, "The session is opening or closing")];
        }
        let saved = store::find_transcript(&self.store, sid);
        if open.is_none()
            && let Err(why) = &saved
        {
            return vec![refused(id, sid, why.clone())];
        }
        let mut history = Vec::new();
        if !from.is_null() {
            let rows = if saved.is_ok() {
                store::replay_updates(&self.store, sid, "")
            } else {
                Ok(vec![json!({"update":crate::acp::replay_complete()})])
            };
            match rows {
                Ok(rows) => history = events::history(rows, self.rewind),
                Err(why) => return vec![refused(id, sid, why)],
            }
        }
        let session = Session {
            begun: true,
            ..Session::default()
        };
        self.open(id, sid, p, Some(history), false, session)
    }

    /// Set a session up as asked. An open one keeps its donor and work where it can.
    fn open(
        &mut self,
        client: Value,
        sid: &str,
        p: &Value,
        resume: Option<Vec<Value>>,
        copied: bool,
        fresh: Session,
    ) -> Vec<Value> {
        let choices = match catalog::initial(p) {
            Ok(choices) => choices,
            Err(why) => return vec![error(client, -32602, why)],
        };
        let (mut setup, servers) = match setup(p) {
            Ok(setup) => setup,
            Err(why) => return vec![error(client, -32602, why)],
        };
        let known = self.sessions.contains_key(sid);
        let session = self.sessions.entry(sid.to_owned()).or_insert(fresh);
        if known && p["systemPrompt"].is_null() {
            setup.prompt = session.setup.prompt.clone();
        }
        let same = known && session.setup == setup;
        session.setup = setup;
        session.servers = servers;
        session.opening = Some(Opening {
            client,
            resume,
            choices,
            copied,
        });
        match session.donor {
            Some(donor) if same || session.working => {
                session.stale |= !same;
                let choices = std::mem::take(&mut session.opening.as_mut().expect("set").choices);
                self.configure(donor, sid, &choices);
                Vec::new()
            }
            Some(_) => self.leave(sid, After::Restart),
            None => self.begin(sid),
        }
    }

    /// Start the session's donor; a failure to start answers the request that needed it.
    fn begin(&mut self, sid: &str) -> Vec<Value> {
        match self.start(sid) {
            Ok(()) => Vec::new(),
            Err(why) => self.failed(sid, &format!("The agent did not start: {why}")),
        }
    }

    /// Put a session's cut back to where it was.
    fn uncut(&self, sid: &str, before: Option<RewindCut>) {
        let _ = store::clear_rewind_cut(&self.store, sid);
        if let Some(at) = before.and_then(|c| c.dropped_prompt_uuid.or(c.resume_session_at)) {
            let _ = store::apply_rewind(&self.store, sid, &at);
        }
    }

    /// The session has no donor and gets none: answer whoever waits for it.
    fn failed(&mut self, sid: &str, why: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        session.donor = None;
        let waiting = session.held.drain(..).chain(session.sent.drain(..));
        let mut out: Vec<Value> = waiting.map(|q| error(q.id, -32603, why)).collect();
        let rewinding = session.rewinding.take();
        if let Some((id, _, before)) = rewinding {
            out.push(error(id, -32603, why));
            self.uncut(sid, before);
        }
        let Some(session) = self.sessions.get_mut(sid) else {
            return out;
        };
        if let Some(opening) = session.opening.take() {
            out.push(error(opening.client, -32603, why));
            self.sessions.remove(sid);
            if opening.copied {
                let _ = store::delete_session(&self.store, sid);
            }
        }
        out
    }

    /// Apply the choices that are offered, one at a time, and read back what is in effect.
    fn configure(&mut self, donor: u64, sid: &str, choices: &[(String, String)]) {
        let Some(session) = self.sessions.get_mut(sid) else {
            return;
        };
        let steps = choices
            .iter()
            .filter_map(|(config, value)| {
                self.catalog.choose(&mut session.selection, config, value)
            })
            .collect();
        let plan = Plan {
            steps,
            client: None,
        };
        self.step(donor, plan);
    }

    fn step(&mut self, donor: u64, mut plan: Plan) {
        let (subtype, body) = plan
            .steps
            .pop_front()
            .unwrap_or(("get_settings", json!({})));
        self.ask(donor, Asked::Settings(plan), subtype, body);
    }

    fn select(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Value> {
        let Some(session) = self.sessions.get(sid) else {
            return vec![unknown(id, sid)];
        };
        let mut selection = session.selection.clone();
        let (config, value) = (p["configId"].as_str(), p["value"].as_str());
        let step = config
            .zip(value)
            .and_then(|(config, value)| self.catalog.choose(&mut selection, config, value));
        let Some(step) = step else {
            return vec![error(id, -32602, "Unknown selector value")];
        };
        let ready = |n: &u64| self.donors.get(n).is_some_and(|d| d.ready);
        let Some(donor) = session.donor.filter(ready) else {
            // The next donor starts with it.
            let selectors = self.catalog.selectors(&selection);
            self.sessions.get_mut(sid).expect("checked").selection = selection;
            return vec![result(id, json!({"configOptions":selectors}))];
        };
        let plan = Plan {
            steps: VecDeque::from([step]),
            client: Some(id),
        };
        self.step(donor, plan);
        Vec::new()
    }

    fn prompt(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Value> {
        let open = self.sessions.get_mut(sid);
        let Some(session) = open.filter(|s| !s.ending()) else {
            return vec![unknown(id, sid)];
        };
        let target = match steering_request(p) {
            Ok(target) => target,
            Err(why) => return vec![error(id, -32602, why)],
        };
        let content = match events::content(&p["prompt"]) {
            Ok(content) => content,
            Err(why) => return vec![error(id, -32602, why)],
        };
        let command = events::command(&content);
        if command.is_some_and(|c| catalog::RESETS.contains(&c)) {
            return vec![error(id, -32602, "Open another session with session/new")];
        }
        let submission = Submission {
            id,
            message: uuid::Uuid::now_v7().to_string(),
            prompt: p["prompt"].clone(),
            compact: command == Some("compact"),
            content,
        };
        let Some(target) = target else {
            session.held.push_back(submission);
            return self.dispatch(sid);
        };
        let joins = session.working
            && !session.cancel
            && !session.compact
            && session.primary.as_deref() == Some(target);
        let Some(donor) = session.donor.filter(|_| joins) else {
            let why = "No matching primary prompt for steering";
            return vec![error(submission.id, -32000, why)];
        };
        let frame = control::user(&submission.message, &submission.content);
        session.sent.push_back(submission);
        self.tell(donor, frame);
        Vec::new()
    }

    /// Hand over the next held prompt once the session can take it.
    fn dispatch(&mut self, sid: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        if session.held.is_empty()
            || session.working
            || session.opening.is_some()
            || session.rewinding.is_some()
            || !session.leaving.is_empty()
        {
            return Vec::new();
        }
        if let (true, Some(donor)) = (session.stale, session.donor) {
            session.stale = false;
            session.leaving.push(After::Restart);
            self.hang_up(donor);
            return Vec::new();
        }
        let Some(donor) = session.donor else {
            return self.begin(sid);
        };
        let ready = self.donors.get(&donor).is_some_and(|d| d.ready);
        if !ready || !session.unlisted.is_empty() {
            return Vec::new();
        }
        let submission = session.held.pop_front().expect("checked above");
        session.working = true;
        session.cancel = false;
        session.compact = submission.compact;
        let frame = control::user(&submission.message, &submission.content);
        session.sent.push_back(submission);
        self.tell(donor, frame);
        Vec::new()
    }

    /// Stop the work and drop the prompts that wait behind it.
    fn cancel(&mut self, sid: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        let out = session.drop_held();
        if session.working
            && !std::mem::replace(&mut session.cancel, true)
            && let Some(donor) = session.donor
        {
            let body = json!({"cancel_queued":true});
            self.ask(donor, Asked::Quiet, "interrupt", body);
        }
        out
    }

    fn cancel_request(&mut self, target: &Value) -> Vec<Value> {
        if target.is_null() {
            return Vec::new();
        }
        for session in self.sessions.values_mut() {
            if let Some(at) = session.held.iter().position(|q| q.id == *target) {
                session.held.remove(at);
                return vec![cancelled(target.clone())];
            }
            let sent = session.sent.iter().find(|q| q.id == *target);
            if let (Some(sent), Some(donor)) = (sent, session.donor) {
                // The donor says whether it was in time.
                let body = json!({"message_uuid":sent.message});
                self.ask(donor, Asked::Quiet, "cancel_async_message", body);
                return Vec::new();
            }
        }
        if let Some(at) = self.waiting.iter().position(|w| w.client() == target) {
            self.waiting.remove(at);
            return vec![cancelled(target.clone())];
        }
        for donor in self.donors.values_mut() {
            let read = |step: &Asked| matches!(step, Asked::Usage(id) if id == target);
            let found = donor.asked.iter().find(|(_, step)| read(step));
            if let Some(key) = found.map(|(key, _)| key.clone()) {
                donor.asked.remove(&key);
                return vec![cancelled(target.clone())];
            }
        }
        Vec::new()
    }

    /// End the session's work, then its donor, then do what was asked.
    fn leave(&mut self, sid: &str, after: After) -> Vec<Value> {
        let mut out = if matches!(after, After::Restart) {
            Vec::new()
        } else {
            self.cancel(sid)
        };
        let Some(session) = self.sessions.get_mut(sid) else {
            return out;
        };
        session.leaving.push(after);
        if session.leaving.len() > 1 {
            return out;
        }
        match session.donor {
            Some(donor) if session.working => {
                control::later(STOP, Event::Overdue(donor), &self.events);
            }
            Some(donor) => self.hang_up(donor),
            None => out.extend(self.left(sid)),
        }
        out
    }

    /// Close a donor's input; its end is reported by `Event::Closed`. Its commands run in
    /// sessions of their own and outlive it unless it is told to stop them.
    fn hang_up(&mut self, donor: u64) {
        let session = self.donors.get(&donor).and_then(|d| d.session.as_ref());
        if let Some(session) = session.and_then(|sid| self.sessions.get(sid)) {
            let tasks: Vec<String> = session.live.tasks().map(str::to_owned).collect();
            if session.working {
                let body = json!({"cancel_queued":true});
                self.ask(donor, Asked::Quiet, "interrupt", body);
            }
            for task in tasks {
                self.ask(donor, Asked::Quiet, "stop_task", json!({"task_id":task}));
            }
        }
        if let Some(donor) = self.donors.get_mut(&donor) {
            donor.line = Line::closed();
        }
    }

    /// The donor is gone, so its files are at rest.
    fn left(&mut self, sid: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        session.donor = None;
        let mut out = Vec::new();
        let mut ends = false;
        for after in std::mem::take(&mut session.leaving) {
            match after {
                After::Close(id) => {
                    ends = true;
                    out.push(result(id, json!({})));
                }
                After::Archive(id) => {
                    ends = true;
                    out.push(self.put_away(id, sid, true));
                }
                After::Delete(id) => {
                    ends = true;
                    out.push(self.put_away(id, sid, false));
                }
                After::Rewind(id, cursor) => {
                    let before = store::read_rewind_cut(&self.store, sid);
                    match store::apply_rewind(&self.store, sid, &cursor) {
                        Ok(cut) if cut.before_first_prompt => {
                            self.uncut(sid, before);
                            out.push(error(id, -32602, "Nothing precedes this position"));
                        }
                        Ok(_) => {
                            if let Some(session) = self.sessions.get_mut(sid) {
                                session.rewinding = Some((id, cursor, before));
                            }
                        }
                        Err(why) => out.push(refused(id, sid, why)),
                    }
                }
                After::Restart => {}
            }
        }
        if ends {
            self.sessions.remove(sid);
        } else if self
            .sessions
            .get(sid)
            .is_some_and(|s| s.opening.is_some() || s.rewinding.is_some())
        {
            out.extend(self.begin(sid));
        } else {
            out.extend(self.dispatch(sid));
        }
        out
    }

    fn event(&mut self, event: Event) -> Vec<Value> {
        match event {
            Event::Frame(number, frame) => self.frame(number, &frame),
            Event::Closed(number) => self.closed(number),
            Event::Overdue(number) => {
                if let Some(donor) = self.donors.get(&number) {
                    donor.line.kill();
                }
                Vec::new()
            }
            Event::Listed(number) => {
                let sid = self.donors.get(&number).and_then(|d| d.session.clone());
                let Some(sid) = sid else { return Vec::new() };
                if let Some(session) = self.sessions.get_mut(&sid) {
                    session.unlisted.clear();
                }
                self.dispatch(&sid)
            }
        }
    }

    fn frame(&mut self, number: u64, v: &Value) -> Vec<Value> {
        let Some(donor) = self.donors.get_mut(&number) else {
            return Vec::new();
        };
        match v["type"].as_str() {
            Some("control_response") => {
                // The donor also repeats the answers it was given; those are not ours to match.
                let reply = &v["response"];
                let step = reply["request_id"]
                    .as_str()
                    .and_then(|id| donor.asked.remove(id));
                return match step {
                    Some(step) => self.answered(number, step, reply),
                    None => Vec::new(),
                };
            }
            Some("result") => {
                if let Some(why) = v["errors"][0].as_str() {
                    donor.error = Some(why.into());
                }
            }
            _ => {}
        }
        let Some(sid) = donor.session.clone() else {
            return Vec::new();
        };
        match v["type"].as_str() {
            Some("control_request") => self.donor_asks(number, &sid, v),
            Some("control_cancel_request") => {
                self.withdraw(|l| l.donor == number && v["request_id"] == l.request.as_str())
            }
            Some("command_lifecycle") => {
                let message = v["command_uuid"].as_str().unwrap_or_default();
                match v["state"].as_str() {
                    Some("started") => self.inserted(&sid, message),
                    Some("cancelled" | "discarded") => self.never_inserted(&sid, message),
                    _ => Vec::new(),
                }
            }
            Some("rate_limit_event") => {
                let changed = self.quota.merge(&v["rate_limit_info"]);
                changed
                    .map(|body| crate::acp::notification("quota/status_update", body))
                    .into_iter()
                    .collect()
            }
            Some("result") => self.ended(&sid, v),
            _ => self.message(&sid, v),
        }
    }

    fn message(&mut self, sid: &str, v: &Value) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        // The echo of a prompt that joins running work comes before anything else about it.
        if v["type"] == "user" && v["isReplay"] == true {
            return self.inserted(sid, v["uuid"].as_str().unwrap_or_default());
        }
        // The donor works on its own too, for instance when a background command ends.
        if !session.working && v["event"]["type"] == "message_start" {
            session.working = true;
            out.push(update(sid, session.state()));
        }
        let before = session.live.background();
        let updates = session.live.frame(v, &session.setup.lent);
        out.extend(updates.into_iter().map(|body| update(sid, body)));
        if session.live.background() != before && !session.working {
            out.push(update(sid, session.state()));
        }
        if v["type"] != "system" {
            return out;
        }
        match v["subtype"].as_str() {
            Some("commands_changed") => {
                self.catalog.list(&v["commands"]);
                let body = json!({"sessionUpdate":"available_commands_update",
                    "availableCommands":self.catalog.commands()});
                out.push(update(sid, body));
            }
            Some("elicitation_complete") => {
                let id = v["elicitation_id"].as_str().unwrap_or_default();
                if self.opened.remove(id) {
                    out.push(crate::acp::notification(
                        "elicitation/complete",
                        json!({"elicitationId":id}),
                    ));
                }
            }
            // The donor changes its own mode, for instance when a plan is accepted.
            Some("status") => {
                if let Some(mode) = v["permissionMode"].as_str()
                    && session.opening.is_none()
                    && session.selection.mode.as_deref().unwrap_or("default") != mode
                {
                    session.selection.mode = Some(mode.into());
                    let body = json!({"sessionUpdate":"config_option_update",
                        "configOptions":self.catalog.selectors(&session.selection)});
                    out.push(update(sid, body));
                }
            }
            _ => {}
        }
        out
    }

    /// The donor put a prompt into the conversation.
    fn inserted(&mut self, sid: &str, message: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        let Some(at) = session.sent.iter().position(|q| q.message == message) else {
            return Vec::new();
        };
        let submission = session.sent.remove(at).expect("found above");
        let mut out = vec![
            result(submission.id, crate::acp::receipt(message)),
            update(sid, crate::acp::user(message, submission.prompt)),
        ];
        if session.primary.is_none() {
            session.primary = Some(message.into());
            session.working = true;
            out.push(update(sid, session.state()));
            if self.rewind && session.begun {
                out.push(update(sid, events::cursor_before(message)));
            }
        }
        session.begun = true;
        out
    }

    fn never_inserted(&mut self, sid: &str, message: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        let Some(at) = session.sent.iter().position(|q| q.message == message) else {
            return Vec::new();
        };
        let submission = session.sent.remove(at).expect("found above");
        let mut out = vec![cancelled(submission.id)];
        if session.primary.is_none() && session.sent.is_empty() {
            // It was the work itself, and nothing was announced for it.
            session.working = false;
            session.cancel = false;
            out.extend(self.after_work(sid));
        }
        out
    }

    fn ended(&mut self, sid: &str, v: &Value) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid).filter(|s| s.working) else {
            return Vec::new();
        };
        let mut state = events::stop(v, session.cancel);
        let totals = session.live.totals(v);
        if let Some(usage) = events::counts(&v["usage"]) {
            state["usage"] = usage;
        }
        let mut out = vec![update(sid, totals)];
        out.extend(self.settle(sid, state, false));
        out.extend(self.after_work(sid));
        out
    }

    /// Announce that the foreground work is over.
    fn settle(&mut self, sid: &str, mut state: Value, died: bool) -> Vec<Value> {
        // The donor no longer waits for what it asked the client.
        let mut out = self.withdraw(|l| l.session == sid);
        let rewind = self.rewind;
        let Some(session) = self.sessions.get_mut(sid) else {
            return out;
        };
        let reason = state["stopReason"].as_str().unwrap_or_default().to_owned();
        let updates = session.live.settle(&reason, rewind, died);
        out.extend(updates.into_iter().map(|body| update(sid, body)));
        session.primary = None;
        session.cancel = false;
        session.compact = false;
        session.blocked = 0;
        // A prompt that came too late to join is the donor's next work already.
        session.working = !died && !session.sent.is_empty();
        state["sessionUpdate"] = json!("state_update");
        state["state"] = json!("idle"); // vocab-allow: ACP state
        state["background"] = session.live.background();
        out.push(update(sid, state));
        out
    }

    fn after_work(&mut self, sid: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get(sid).filter(|s| !s.working) else {
            return Vec::new();
        };
        if session.leaving.is_empty() {
            return self.dispatch(sid);
        }
        match session.donor {
            Some(donor) => {
                self.hang_up(donor);
                Vec::new()
            }
            None => self.left(sid),
        }
    }

    /// Take back what the client still holds for the donor.
    fn withdraw(&mut self, gone: impl Fn(&Lent) -> bool) -> Vec<Value> {
        let mut out = Vec::new();
        let mut unblocked = Vec::new();
        self.lent.retain(|key, lent| {
            let gone = gone(lent);
            if gone {
                out.push(crate::acp::cancel(key.clone()));
                if !matches!(lent.kind, LentKind::Mcp(..)) {
                    unblocked.push(lent.session.clone());
                }
            }
            !gone
        });
        for sid in unblocked {
            out.extend(self.unblock(&sid));
        }
        out
    }

    fn block(&mut self, sid: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        session.blocked += 1;
        if session.blocked > 1 {
            return Vec::new();
        }
        vec![update(sid, session.state())]
    }

    fn unblock(&mut self, sid: &str) -> Vec<Value> {
        let Some(session) = self.sessions.get_mut(sid).filter(|s| s.blocked > 0) else {
            return Vec::new();
        };
        session.blocked -= 1;
        // Work that is being stopped does not go on.
        if session.blocked > 0 || !session.working || session.cancel {
            return Vec::new();
        }
        vec![update(sid, session.state())]
    }

    fn closed(&mut self, number: u64) -> Vec<Value> {
        let Some(donor) = self.donors.remove(&number) else {
            return Vec::new();
        };
        let why = donor
            .error
            .unwrap_or_else(|| "The agent process ended".into());
        let mut out: Vec<Value> = Vec::new();
        for step in donor.asked.into_values() {
            match step {
                Asked::Usage(id) | Asked::Rename(id, _) | Asked::Stop(id) => {
                    out.push(error(id, -32603, &why));
                }
                Asked::Settings(Plan {
                    client: Some(id), ..
                }) => out.push(error(id, -32603, &why)),
                _ => {}
            }
        }
        let Some(sid) = donor.session else {
            out.extend(self.fail_waiting(&why));
            return out;
        };
        let Some(session) = self
            .sessions
            .get_mut(&sid)
            .filter(|s| s.donor == Some(number))
        else {
            return out;
        };
        session.donor = None;
        let starting = session.opening.is_some() || session.rewinding.is_some();
        if starting && session.leaving.is_empty() {
            out.extend(self.failed(&sid, &why));
            return out;
        }
        let leaving = !session.leaving.is_empty();
        let ended = |q: Submission| {
            if leaving {
                cancelled(q.id)
            } else {
                error(q.id, -32603, &why)
            }
        };
        out.extend(session.sent.drain(..).map(ended));
        if !session.working && session.live.background() != json!([]) {
            // Its background work went with it, but no prompt ends here.
            let rows = session.live.settle("cancelled", false, true);
            out.extend(rows.into_iter().map(|body| update(&sid, body)));
            out.push(update(&sid, session.state()));
        }
        if session.working {
            let state = if session.cancel || leaving {
                json!({"stopReason":"cancelled"})
            } else {
                json!({"stopReason":"error","error":{"code":-32603,"message":why}})
            };
            out.extend(self.settle(&sid, state, true));
        } else if !donor.ready {
            // It never came up, so another attempt for the same prompts would end the same way.
            out.extend(self.failed(&sid, &why));
        }
        if leaving {
            out.extend(self.left(&sid));
        } else {
            out.extend(self.dispatch(&sid));
        }
        out
    }

    fn answered(&mut self, number: u64, step: Asked, reply: &Value) -> Vec<Value> {
        let body = &reply["response"];
        let failure = (reply["subtype"] == "error")
            .then(|| reply["error"].as_str().unwrap_or("The agent refused"));
        let sid = self.donors.get(&number).and_then(|d| d.session.clone());
        match step {
            Asked::Hello => {
                if let Some(why) = failure {
                    let why = why.to_owned();
                    if let Some(donor) = self.donors.get_mut(&number) {
                        donor.error = Some(why);
                    }
                    self.hang_up(number);
                    return Vec::new();
                }
                self.catalog.learn(body);
                let Some(sid) = sid else {
                    let plan = Plan {
                        steps: VecDeque::new(),
                        client: None,
                    };
                    self.step(number, plan);
                    return Vec::new();
                };
                let Some(session) = self.sessions.get_mut(&sid) else {
                    return Vec::new();
                };
                let mut steps: VecDeque<_> = self.catalog.restore(&session.selection).into();
                let choices = session
                    .opening
                    .as_mut()
                    .map(|o| std::mem::take(&mut o.choices));
                for (config, value) in choices.unwrap_or_default() {
                    steps.extend(self.catalog.choose(&mut session.selection, &config, &value));
                }
                let plan = Plan {
                    steps,
                    client: None,
                };
                self.step(number, plan);
                Vec::new()
            }
            Asked::Settings(plan) => {
                if let (Some(why), Some(client)) = (failure, &plan.client) {
                    return vec![error(client.clone(), -32602, why)];
                }
                if body.get("applied").is_none() {
                    self.step(number, plan);
                    return Vec::new();
                }
                self.configured(number, sid.as_deref().unwrap_or_default(), body, plan)
            }
            Asked::Usage(id) => match failure {
                Some(why) => vec![error(id, -32603, why)],
                None => vec![result(id, self.quota.read(body))],
            },
            Asked::Rename(id, title) => match failure {
                Some(why) => vec![error(id, -32603, why)],
                None => vec![result(id, json!({"title":title}))],
            },
            Asked::Stop(id) => match failure {
                Some(why) => vec![error(id, -32603, why)],
                None => vec![result(id, json!({}))],
            },
            Asked::Quiet => Vec::new(),
        }
    }

    fn ready(&mut self, number: u64) {
        if let Some(donor) = self.donors.get_mut(&number) {
            donor.ready = true;
        }
    }

    /// The donor runs with the settings it reported: answer the request that waited.
    fn configured(&mut self, number: u64, sid: &str, body: &Value, plan: Plan) -> Vec<Value> {
        self.ready(number);
        let Some(session) = self.sessions.get_mut(sid) else {
            let mut defaults = Selection::default();
            self.catalog.applied(&mut defaults, body);
            self.defaults = Some(defaults);
            return self.serve_waiting(number);
        };
        self.catalog.applied(&mut session.selection, body);
        let selectors = self.catalog.selectors(&session.selection);
        if let Some(client) = plan.client {
            return vec![result(client, json!({"configOptions":selectors}))];
        }
        let mut out = Vec::new();
        if let Some((id, cursor, _)) = session.rewinding.take() {
            let rewound = json!({"sessionUpdate":"session_rewound","cursorId":cursor});
            out.extend([update(sid, rewound), result(id, json!({}))]);
        }
        if let Some(opening) = session.opening.take() {
            let mut body = json!({"configOptions":selectors,
                "availableCommands":self.catalog.commands()});
            match opening.resume {
                Some(history) => {
                    out.extend(history.into_iter().map(|row| update(sid, row)));
                    let kept = session.live.listed();
                    out.extend(kept.into_iter().map(|row| update(sid, row)));
                    out.push(update(sid, session.state()));
                }
                None => body["sessionId"] = json!(sid),
            }
            out.push(result(opening.client, body));
        }
        // Another donor can answer for the account now.
        let spare: Vec<u64> = self
            .donors
            .iter()
            .filter(|(_, d)| d.session.is_none() && d.ready && d.asked.is_empty())
            .map(|(n, _)| *n)
            .collect();
        for donor in spare {
            self.donors.remove(&donor);
        }
        out.extend(self.serve_waiting(number));
        out.extend(self.dispatch(sid));
        out
    }

    fn donor_asks(&mut self, number: u64, sid: &str, v: &Value) -> Vec<Value> {
        let Some(request) = v["request_id"].as_str().map(str::to_owned) else {
            return Vec::new();
        };
        let ask = &v["request"];
        match ask["subtype"].as_str() {
            Some("mcp_message") => self.lend(number, sid, request, ask),
            Some("can_use_tool") => self.permission(number, sid, request, ask),
            Some("elicitation") => self.elicit(number, sid, request, ask),
            // An answer to a dialog that was never offered would count as the person's.
            Some("request_user_dialog") => Vec::new(),
            _ => {
                self.tell(number, control::refuse(&request, "Not supported"));
                Vec::new()
            }
        }
    }

    fn lend(&mut self, number: u64, sid: &str, request: String, ask: &Value) -> Vec<Value> {
        let name = ask["server_name"].as_str().unwrap_or_default();
        let message = &ask["message"];
        let server = self.sessions.get(sid).and_then(|s| s.servers.get(name));
        let Some(server) = server.cloned() else {
            let why = mcp_bridge::failed(message, "No such lent server");
            self.tell(number, control::answer(&request, why));
            return Vec::new();
        };
        match mcp_bridge::route(name, message) {
            mcp_bridge::Route::Reply(body) => {
                self.tell(number, control::answer(&request, body));
                Vec::new()
            }
            mcp_bridge::Route::Withdraw(inner) => {
                self.tell(
                    number,
                    control::answer(&request, mcp_bridge::reply(message, Ok(json!({})))),
                );
                let server = name.to_owned();
                let same = |l: &Lent| {
                    matches!(&l.kind, LentKind::Mcp(m, _)
                        if m["server_name"] == server.as_str() && m["message"]["id"] == inner)
                };
                let left = self.lent.values().find(|l| l.donor == number && same(l));
                if let Some(lent) = left {
                    let why = mcp_bridge::failed(&json!({"id":inner}), "Cancelled");
                    self.tell(number, control::answer(&lent.request, why));
                }
                self.withdraw(|l| l.donor == number && same(l))
            }
            mcp_bridge::Route::Forward {
                method,
                params,
                call,
            } => {
                let key = self.key("mcp");
                let frame =
                    mcp_bridge::request(&key, &server, method, params, sid, call.as_deref());
                let listed = (method == "tools/list").then(|| name.to_owned());
                self.lent.insert(
                    key,
                    Lent {
                        donor: number,
                        request,
                        session: sid.into(),
                        kind: LentKind::Mcp(ask.clone(), listed),
                    },
                );
                vec![frame]
            }
        }
    }

    fn permission(&mut self, number: u64, sid: &str, request: String, ask: &Value) -> Vec<Value> {
        let input = &ask["input"];
        let allow = json!({"behavior":"allow","updatedInput":input});
        let Some(session) = self.sessions.get(sid) else {
            return Vec::new();
        };
        let tool = ask["tool_name"].as_str().unwrap_or("tool");
        let lent = mcp_bridge::lent(tool, &session.setup.lent);
        // The client runs its own tools under its own rules. While planning, it is asked.
        if lent.is_some() && session.selection.mode.as_deref() != Some("plan") {
            self.tell(number, control::answer(&request, allow));
            return Vec::new();
        }
        if tool == "AskUserQuestion" {
            return self.question(number, sid, request, ask);
        }
        let name = lent.unwrap_or(tool);
        let said = [&ask["title"], &ask["display_name"]];
        let title = said.iter().find_map(|t| t.as_str()).unwrap_or(name);
        let mut body = json!({"sessionId":sid,"title":title,
            "subject":{"type":"tool_call","toolCall":{"toolCallId":ask["tool_use_id"],
                "name":name,"title":title,"rawInput":input}},
            "options":[{"optionId":"allow","name":"Allow","kind":"allow_once"},
                {"optionId":"reject","name":"Reject","kind":"reject_once"}]});
        let more = [&ask["decision_reason"], &ask["description"], &input["plan"]];
        if let Some(more) = more.iter().find_map(|d| d.as_str()) {
            body["description"] = json!(more);
        }
        let kind = LentKind::Permission(allow);
        self.put(
            number,
            sid,
            request,
            "session/request_permission",
            body,
            kind,
        )
    }

    /// Ask the person something. The work waits for the answer.
    fn put(
        &mut self,
        donor: u64,
        sid: &str,
        request: String,
        method: &str,
        body: Value,
        kind: LentKind,
    ) -> Vec<Value> {
        let key = self.key("ask");
        let frame = crate::acp::request(json!(key), method, body);
        self.lent.insert(
            key,
            Lent {
                donor,
                request,
                session: sid.into(),
                kind,
            },
        );
        let mut out = vec![frame];
        out.extend(self.block(sid));
        out
    }

    fn question(&mut self, number: u64, sid: &str, request: String, ask: &Value) -> Vec<Value> {
        let input = &ask["input"];
        if self.forms {
            let (message, schema) = events::form(input);
            let body = json!({"sessionId":sid,"mode":"form","message":message,
                "requestedSchema":schema});
            let kind = LentKind::Question(input.clone());
            return self.put(number, sid, request, "elicitation/create", body, kind);
        }
        // Without forms the question goes to the person as it is, the work stops, and the
        // next prompt answers it.
        let deny = json!({"behavior":"deny","message":"The user will answer in the next message.",
            "interrupt":true});
        self.tell(number, control::answer(&request, deny));
        let asked = json!({"sessionUpdate":"agent_message",
            "messageId":uuid::Uuid::now_v7().to_string(),
            "content":[{"type":"text","text":events::question_text(input)}]});
        vec![update(sid, asked)]
    }

    fn elicit(&mut self, number: u64, sid: &str, request: String, ask: &Value) -> Vec<Value> {
        let page = ask["mode"] == "url";
        let mut body = json!({"sessionId":sid,"message":ask["message"]});
        if page && self.pages {
            let id = ask["elicitation_id"]
                .as_str()
                .unwrap_or(&request)
                .to_owned();
            body["mode"] = json!("url");
            body["url"] = ask["url"].clone();
            body["elicitationId"] = json!(id);
            self.opened.insert(id);
        } else if !page && self.forms {
            body["mode"] = json!("form");
            body["requestedSchema"] = match &ask["requested_schema"] {
                Value::Null => json!({"type":"object","properties":{}}),
                schema => schema.clone(),
            };
        } else {
            self.tell(
                number,
                control::answer(&request, json!({"action":"cancel"})),
            );
            return Vec::new();
        }
        let kind = LentKind::Elicitation;
        self.put(number, sid, request, "elicitation/create", body, kind)
    }

    /// Pass on the client's progress while the donor still waits for that call. The shared
    /// layer has matched the request to its server. An answered or withdrawn call is no
    /// longer held, so late progress ends here.
    fn progress(&mut self, note: &Value) {
        let held = note["requestId"]
            .as_str()
            .and_then(|key| self.lent.get(key));
        let Some(lent) = held else { return };
        let LentKind::Mcp(ask, _) = &lent.kind else {
            return;
        };
        if let Some(body) = mcp_bridge::progress(ask, note) {
            self.ask(lent.donor, Asked::Quiet, "mcp_message", body);
        }
    }

    fn answered_by_client(&mut self, frame: &Value) -> Vec<Value> {
        let Some(lent) = frame["id"].as_str().and_then(|key| self.lent.remove(key)) else {
            return Vec::new();
        };
        let said = &frame["result"];
        let accepted = said["action"] == "accept";
        let body = match lent.kind {
            LentKind::Mcp(ask, listed) => {
                let body = mcp_bridge::answered(&ask["message"], frame);
                self.tell(lent.donor, control::answer(&lent.request, body));
                let more = said["result"]["nextCursor"].is_string();
                let Some(name) = listed.filter(|_| !more) else {
                    return Vec::new();
                };
                if let Some(session) = self.sessions.get_mut(&lent.session) {
                    session.unlisted.remove(&name);
                }
                return self.dispatch(&lent.session);
            }
            LentKind::Permission(allow) => {
                if said["outcome"]["optionId"] == "allow" {
                    allow
                } else {
                    json!({"behavior":"deny","message":"The user rejected this tool call."})
                }
            }
            LentKind::Question(input) if accepted => {
                let updated = events::form_answers(&input, &said["content"]);
                json!({"behavior":"allow","updatedInput":updated})
            }
            LentKind::Question(_) => {
                json!({"behavior":"deny","message":"The user did not answer."})
            }
            LentKind::Elicitation => {
                let action = said["action"].as_str().unwrap_or("cancel");
                let mut body = json!({"action":action});
                if accepted && said["content"].is_object() {
                    body["content"] = said["content"].clone();
                }
                body
            }
        };
        self.tell(lent.donor, control::answer(&lent.request, body));
        self.unblock(&lent.session)
    }
}

async fn serve(
    mut acp: crate::acp::Adapter,
    config_dir: Option<PathBuf>,
    program: &str,
    args: &[String],
) -> io::Result<()> {
    let (events, mut heard) = tokio::sync::mpsc::unbounded_channel();
    let mut bridge = Bridge {
        program: program.into(),
        args: args.into(),
        chosen: config_dir.is_some(),
        store: config_dir.unwrap_or_else(store::default_config_dir),
        events,
        running: JoinSet::new(),
        next: 0,
        donors: HashMap::new(),
        sessions: HashMap::new(),
        lent: HashMap::new(),
        waiting: Vec::new(),
        catalog: Catalog::default(),
        defaults: None,
        quota: Quota::default(),
        rewind: false,
        forms: false,
        pages: false,
        opened: HashSet::new(),
    };
    loop {
        let frames = tokio::select! {
            line = acp.next() => {
                let Some(frame) = line? else { break };
                bridge.client(frame)
            }
            Some(event) = heard.recv() => bridge.event(event),
        };
        for frame in frames {
            acp.emit(frame)?;
        }
    }
    // Every donor sees the end of its input and has a moment to save its session.
    let donors: Vec<u64> = bridge.donors.keys().copied().collect();
    for donor in donors {
        bridge.hang_up(donor);
    }
    let all = async { while bridge.running.join_next().await.is_some() {} };
    let _ = timeout(STOP + STOP, all).await;
    Ok(())
}

pub(super) async fn run(args: &[String]) -> Result<(), String> {
    const EXPECTED: &str = "Expected streamjson [--config-dir DIR] -- PROGRAM [ARG]...";
    let (dir, rest) = match args {
        [flag, dir, rest @ ..] if flag == "--config-dir" && !dir.is_empty() => {
            let dir = std::path::absolute(dir).map_err(|e| format!("--config-dir: {e}"))?;
            (Some(dir), rest)
        }
        rest => (None, rest),
    };
    let (program, rest) = match rest {
        [sep, program, rest @ ..] if sep == "--" && !program.is_empty() => (program, rest),
        _ => return Err(EXPECTED.into()),
    };
    crate::acp::Adapter::serve(|acp| serve(acp, dir, program, rest))
        .await
        .map_err(|e| format!("stream-json transport: {e}"))
}
