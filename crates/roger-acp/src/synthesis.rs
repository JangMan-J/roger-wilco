//! Present a wire v1 agent to an ACPx client speaking v2.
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

use agent_client_protocol::{
    Channel, Error, RawJsonRpcMessage, TransportFrame,
    v2::schema::{IdempotencyKey, RequestId},
};
use futures::StreamExt;
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fs::File;
use std::io::{self, BufRead, BufReader, Write};
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::time::Instant;

const STEERING_REPLY_GRACE: Duration = Duration::from_secs(10);
const STEERING_READY_FRAMES: usize = 32;

use crate::steering;
mod cancellation;
mod setup;
use cancellation::{CANCEL_REQUEST, NativePrompt};
pub(crate) use setup::{lower_setup, restrict_subagents};

use crate::hooks::{HookEvent as HookSignal, HookOutcome, HookRequest, SessionStager};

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

impl State {
    fn snapshot(self) -> Value {
        use agent_client_protocol::v2::schema::{
            IdleStateUpdate, RequiresActionStateUpdate, RunningStateUpdate, SessionUpdate,
            StateUpdate,
        };
        json!(SessionUpdate::StateUpdate(match self {
            State::Stopped => StateUpdate::Idle(IdleStateUpdate::new()),
            State::Running => StateUpdate::Running(RunningStateUpdate::new()),
            State::RequiresAction => StateUpdate::RequiresAction(RequiresActionStateUpdate::new()),
        }))
    }
}

pub(super) fn initial_state() -> Value {
    State::Stopped.snapshot()
}

/// A submission waiting for insertion. Retries with the same key share it.
#[derive(Debug)]
struct Submission {
    steering_for: Option<String>,
    client_ids: Vec<RequestId>,
    key: Option<String>,
    prompt: Value,
}

#[derive(Debug)]
struct Work {
    sub: Submission,
    native: Option<NativePrompt>,
    message_id: Option<String>,
    quota_warning: Option<String>,
    stopping: bool,
    /// The work is a compaction asked of the donor's server, not a prompt to the donor.
    compacting: bool,
    steering: Option<Steering>,
}

/// One overlapping text insertion. P1 owns the turn; neither reply alone
/// can settle it while the other request is still outstanding.
#[derive(Debug)]
struct Steering {
    native: NativePrompt,
    pending: Option<Submission>,
    primary_reply: Option<(Result<Value, Value>, Instant)>,
    usage: Option<Value>,
}

/// Record insertion evidence, not prompt text, credentials, or raw keys.
/// A key tag identifies a retry; the receipt itself is fresh per insertion.
#[derive(Debug, serde::Serialize, serde::Deserialize)]
struct Receipt {
    key: Option<String>,
    id: String,
    content: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    steering_for: Option<String>,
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

impl Drop for Journal {
    fn drop(&mut self) {
        // A concurrent spawn can inherit the descriptor until exec. Release the
        // lock here so an immediate resume need not wait for that copy to close.
        let _ = self.file.unlock();
    }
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
    pending_system_append: Option<String>,
    compaction_id: Option<String>,
    config: Config,
    /// A silent v1 load suppresses history but can supply the new session's
    /// inventories via notifications. Commit them only if the load succeeds.
    silent_load: Option<Map<String, Value>>,
    /// A stopped-state update held back until a vendor usage read supplies its counts.
    pending_idle: Option<Value>,
    /// Cumulative vendor usage before the active request. Absent until the first
    /// read of a restored or forked session: its totals can include earlier work.
    vendor_baseline: Option<Value>,
    /// Context window by model id, from the target's setup reply.
    windows: HashMap<String, u64>,
    /// Roger can ask the donor's server to compact this session.
    compactable: bool,
}

impl Session {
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
    List {
        filter_cwd: Option<String>,
    },
    New {
        append: Option<String>,
        cwd: Option<Value>,
    },
    Resume {
        session: String,
        replay: bool,
        cwd: Option<Value>,
    },
    Options,
    Config(Option<String>),
    Legacy {
        session: String,
        key: String,
        value: String,
    },
    Close {
        session: String,
    },
    Delete {
        session: String,
    },
    /// In-flight donor calls started by a configured vendor RPC rule. They share
    /// this group because they bypass v1 method synthesis and are answered by the
    /// reply arm named after the variant, never by a forwarded response.
    Vendor(crate::vendor::Mapper),
    /// Donor delete acknowledgement; confirmed deletion drops held work,
    /// withdraws reverse requests, removes saved state, and forgets the session.
    VendorDelete {
        session: String,
    },
    /// The donor acknowledges the write but does not echo the stored title.
    VendorTitle {
        session: String,
        title: String,
    },
    /// Donor quota read; the reply becomes a full `quota/status_update` snapshot.
    VendorQuota,
    /// Donor usage read for one session, folded into the pending idle completion.
    VendorUsage {
        session: String,
    },
    /// Donor fork; the reply supplies the child session id and `load_after`
    /// decides whether the child must be loaded before the client is answered.
    VendorFork {
        cwd: Option<Value>,
        session_pointer: String,
        load_after: bool,
    },
    /// Donor load of a forked child; it answers the original client fork id.
    VendorForkLoad {
        client_id: Value,
        session: String,
    },
    /// Donor rewind at a cursor; the reply decides between `session_rewound`
    /// and a refusal.
    VendorRewind {
        session: String,
        cursor_id: Value,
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
    /// Where a target with a compaction server is asked about its sessions.
    compaction: Option<tokio::sync::mpsc::UnboundedSender<crate::compaction::Command>>,
    compaction_events: Option<tokio::sync::mpsc::UnboundedReceiver<crate::compaction::Event>>,
    steering: bool,
    subagents: crate::Subagents,
    session_stager: Option<SessionStager>,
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
    terminal_auth: bool,
    native: Native,
    negotiated: Value,
    nonce: String,
    counter: u64,
    vendor_rpc: Option<crate::vendor::VendorRpcSpec>,
    wire_events: Option<crate::vendor::WireEventsSpec>,
    context_usage: Option<crate::vendor::ContextUsageSpec>,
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

/// Session methods advertised by the v1 agent.
#[derive(Debug)]
struct Native {
    resume: bool,
    load: bool,
    close: bool,
    list: bool,
    options: bool,
    status: bool,
}

impl Default for Native {
    fn default() -> Self {
        Self {
            resume: true,
            load: true,
            close: true,
            list: true,
            options: true,
            status: true,
        }
    }
}

fn id_key(id: &Value) -> String {
    id.to_string()
}

use crate::acp::{error, notification, request, result, update};

fn usage_update(used: Option<u64>, size: Option<u64>, counts: Option<Value>) -> Option<Value> {
    let size = size.filter(|n| *n > 0);
    if used.is_none() && size.is_none() && counts.is_none() {
        return None;
    }
    let mut body = json!({"sessionUpdate":"usage_update"});
    if let Some(used) = used {
        body["used"] = json!(used);
    }
    if let Some(size) = size {
        body["size"] = json!(size);
    }
    if let Some(counts) = counts {
        body["_meta"] = json!({"usage":counts});
    }
    Some(body)
}

pub(crate) fn missing(id: Value, sid: &str) -> Value {
    crate::acp::missing(id, sid, "Resource not found")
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
            subagents: crate::Subagents::Allowed,
            compaction: None,
            compaction_events: None,
            session_stager: None,
            sessions: HashMap::new(),
            pending: HashMap::new(),
            prompts: HashMap::new(),
            reverse: HashMap::new(),
            steering: false,
            state_dir: None,
            agent_name: String::new(),
            default_commands: None,
            unlisted_model: false,
            terminal_auth: false,
            native: Native::default(),
            negotiated: Value::Null,
            nonce: nonce.to_owned(),
            counter: 0,
            vendor_rpc: None,
            wire_events: None,
            context_usage: None,
        }
    }

    // A peer can synchronously request its start context while session/new
    // is still outstanding. Do not guess between concurrent setup requests.
    fn start_context(&mut self, sid: Option<&str>) -> Option<String> {
        if let Some(sid) = sid
            && let Some(s) = self.sessions.get_mut(sid)
        {
            return s.pending_system_append.take();
        }
        let mut pending = self.pending.values_mut().filter_map(|p| match p {
            Pending::New { append, .. } => Some(append),
            _ => None,
        });
        if let Some(append) = pending.next() {
            if pending.next().is_some() || (sid.is_none() && !self.sessions.is_empty()) {
                return None;
            }
            return append.take();
        }
        if sid.is_none() && self.sessions.len() == 1 {
            return self
                .sessions
                .values_mut()
                .next()?
                .pending_system_append
                .take();
        }
        None
    }

    pub(crate) fn hook(&mut self, event: HookSignal) -> (HookOutcome, Vec<Out>) {
        use HookSignal::*;
        match &event {
            SessionStart { session_id } => {
                let outcome = self
                    .start_context(session_id.as_deref())
                    .map_or(HookOutcome::None, HookOutcome::InjectContext);
                return (outcome, vec![]);
            }
            ToolBefore { .. } | ToolAfter { .. } => return (HookOutcome::None, vec![]),
            _ => {}
        }
        let mut active = self.sessions.iter().filter(|(_, s)| s.active);
        let sid = match event.session() {
            Some(id) if self.sessions.get(id).is_some_and(|s| s.active) => id.to_owned(),
            // A child can start synchronously before its parent's setup reply.
            Some(id)
                if matches!(event, Subagent { .. })
                    && self
                        .pending
                        .values()
                        .any(|p| matches!(p, Pending::New { .. })) =>
            {
                id.to_owned()
            }
            None if let Some((id, _)) = active.next()
                && active.next().is_none() =>
            {
                id.clone()
            }
            _ => return (HookOutcome::None, vec![]),
        };
        let mut current = self
            .sessions
            .get_mut(&sid)
            .and_then(|s| s.compaction_id.take());
        let mut updates = hook_updates(event, &sid, &mut current, || self.next("compact"));
        updates.retain_mut(|msg| self.subagents.retain_params(&mut msg["params"]));
        if let Some(s) = self.sessions.get_mut(&sid) {
            s.compaction_id = current;
        }
        (
            HookOutcome::None,
            updates.into_iter().map(Out::Client).collect(),
        )
    }
}

pub(super) fn hook_updates(
    event: HookSignal,
    sid: &str,
    compaction: &mut Option<String>,
    next: impl FnOnce() -> String,
) -> Vec<Value> {
    use HookSignal::*;
    let mut out = Vec::new();
    let mut emit = |body: Value| out.push(update(sid, body));
    match event {
        SessionStart { .. } | ToolBefore { .. } | ToolAfter { .. } => {}
        Subagent {
            child_session_id: Some(child),
            title,
            description,
            active,
            stop_reason,
            ..
        } if child != sid => {
            let mut state = if active {
                State::Running
            } else {
                State::Stopped
            }
            .snapshot();
            state.as_object_mut().unwrap().remove("sessionUpdate");
            if !active && let Some(reason) = stop_reason {
                state["stopReason"] = json!(reason);
            }
            let mut body =
                json!({"sessionUpdate":"subagent_update","sessionId":child,"state":state});
            if let Some(title) = title {
                body["title"] = json!(title);
            }
            if let Some(description) = description {
                body["description"] = json!(description);
            }
            emit(body);
        }
        Subagent { .. } => {}
        Compaction {
            active,
            summary,
            error,
            used,
            size,
            ..
        } => {
            let id = compaction.take().unwrap_or_else(next);
            let status = if active {
                *compaction = Some(id.clone());
                "in_progress"
            } else if error.is_some() {
                "failed"
            } else {
                "completed"
            };
            let mut body =
                json!({"sessionUpdate":"compaction_update","compactionId":id,"status":status});
            if let Some(text) = summary {
                body["summary"] = json!([{"type":"text","text":text}]);
            }
            if let Some(error) = error {
                body["error"] = json!(error);
            }
            emit(body);
            if let Some(body) = usage_update(used, size, None) {
                emit(body);
            }
        }
        Notice {
            severity,
            title,
            description,
            ..
        } => {
            let mut body = json!({"sessionUpdate":"notice","severity":severity,"title":title});
            if let Some(description) = description {
                body["description"] = json!(description);
            }
            emit(body);
        }
        Usage {
            input_tokens,
            output_tokens,
            total_tokens,
            cached_read_tokens,
            cached_write_tokens,
            thought_tokens,
            used,
            size,
            ..
        } => {
            let counts = crate::observation::token_counts(
                input_tokens,
                output_tokens,
                total_tokens,
                cached_read_tokens,
                cached_write_tokens,
                thought_tokens,
            );
            if let Some(body) = usage_update(used, size, counts) {
                emit(body);
            }
        }
    }
    out
}

impl Synth {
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

    fn saved(&self, path: &Path) -> Option<Value> {
        if path.extension()? != "json" || !path.symlink_metadata().ok()?.is_file() {
            return None;
        }
        let info: Value = serde_json::from_reader(File::open(path).ok()?).ok()?;
        if info["agent_name"] != self.agent_name {
            return None;
        }
        let sid = info["session_id"].as_str()?;
        Some(json!({"sessionId":sid,"cwd":info["cwd"].as_str().unwrap_or_default()}))
    }

    fn status(&self, id: Value, sid: &str) -> Value {
        if let Some(s) = self.sessions.get(sid).filter(|s| s.active) {
            return result(
                id,
                json!({"status":"open","state":s.state.unwrap_or(State::Stopped).snapshot()}),
            );
        }
        if let Some(dir) = &self.state_dir
            && let Some(saved) = self.saved(
                &dir.join("sessions")
                    .join(format!("{}.json", session_key(sid))),
            )
            && saved["sessionId"] == sid
        {
            return result(id, json!({"status":"saved"}));
        }
        missing(id, sid)
    }

    fn list(&self, mut reply: Value, filter: Option<&str>) -> Value {
        let mut local = BTreeMap::new();
        if let Some(dir) = &self.state_dir
            && let Ok(files) = std::fs::read_dir(dir.join("sessions"))
        {
            for info in files.flatten().filter_map(|f| self.saved(&f.path())) {
                local.insert(session_of(&info).unwrap(), info);
            }
        }
        for (sid, s) in self.sessions.iter().filter(|(_, s)| s.active) {
            let cwd = s
                .history
                .cwd
                .as_ref()
                .and_then(Value::as_str)
                .unwrap_or_default();
            local.insert(sid.clone(), json!({"sessionId":sid,"cwd":cwd}));
        }
        // Keep the peer's order and pagination fields. Fill missing paths before filtering.
        let mut sessions = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for mut info in reply
            .get_mut("sessions")
            .and_then(Value::as_array_mut)
            .map(std::mem::take)
            .unwrap_or_default()
        {
            let Some(sid) = session_of(&info) else {
                continue;
            };
            let known = local.remove(&sid);
            if !seen.insert(sid) {
                continue;
            }
            if !info["cwd"].is_string() {
                info["cwd"] = known.map(|mut row| row["cwd"].take()).unwrap_or(json!(""));
            }
            sessions.push(info);
        }
        sessions.extend(local.into_values());
        if let Some(cwd) = filter {
            sessions.retain(|s| s["cwd"] == cwd);
        }
        reply["sessions"] = Value::Array(sessions);
        reply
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
        // A configured vendor rule claims the request before any v1 synthesis: it
        // supplies the donor method and params, and the pending variant records how
        // to answer the client once the donor replies.
        if let Some(vendor) = &self.vendor_rpc
            && let Some(rule) = vendor.lookup(method)
            && !(method == "session/options" && !params["sessionId"].is_null())
        {
            let mut donor_params = rule.donor_params(&params);
            let donor_method = rule.donor_method.clone();
            let pending = if rule.mapper == crate::vendor::Mapper::Delete {
                let Some(session) = session_of(&params) else {
                    return vec![Out::Client(error(id, -32602, "Missing sessionId"))];
                };
                Pending::VendorDelete { session }
            } else if rule.mapper == crate::vendor::Mapper::Title {
                let Some(session) = session_of(&params) else {
                    return vec![Out::Client(error(id, -32602, "Missing sessionId"))];
                };
                let title = params["title"].as_str().unwrap_or_default().trim();
                if title.is_empty() || title.contains(char::is_control) {
                    return vec![Out::Client(error(
                        id,
                        -32602,
                        "Expected a nonblank, single-line title",
                    ))];
                }
                donor_params["title"] = json!(title);
                Pending::VendorTitle {
                    session,
                    title: title.to_owned(),
                }
            } else if rule.mapper == crate::vendor::Mapper::Fork {
                Pending::VendorFork {
                    cwd: params.get("cwd").cloned(),
                    session_pointer: rule
                        .session_pointer
                        .clone()
                        .unwrap_or_else(|| "/newSessionId".into()),
                    load_after: rule.load_after,
                }
            } else if rule.mapper == crate::vendor::Mapper::Rewind {
                Pending::VendorRewind {
                    session: params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_owned(),
                    cursor_id: params.get("cursorId").cloned().unwrap_or(Value::Null),
                }
            } else {
                Pending::Vendor(rule.mapper)
            };
            self.pending.insert(id_key(&id), pending);
            return vec![Out::Agent(request(id, &donor_method, donor_params))];
        }
        let forward = |synth: &mut Self, pending: Pending, method: &str, params: Value| {
            synth.pending.insert(id_key(&id), pending);
            vec![Out::Agent(request(id.clone(), method, params))]
        };
        match method {
            "initialize" => {
                self.terminal_auth = params
                    .pointer("/capabilities/auth/terminal")
                    .is_some_and(Value::is_object);
                forward(
                    self,
                    Pending::Initialize,
                    method,
                    initialize_params(&params),
                )
            }
            "session/new" => {
                let cwd = params.get("cwd").cloned();
                let (v1, append) = environment(params, &self.negotiated, self.subagents.allowed());
                forward(self, Pending::New { cwd, append }, method, v1)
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
                let cwd = params.get("cwd").cloned();
                let (mut v1, append) =
                    environment(params, &self.negotiated, self.subagents.allowed());
                v1["sessionId"] = json!(session);
                let v1_method = match (replay, self.native.resume, self.native.load) {
                    (false, true, _) => "session/resume",
                    (_, _, true) => "session/load",
                    _ => {
                        return vec![Out::Client(missing(id, &session))];
                    }
                };
                let Ok(s) = self.attach(&session, false) else {
                    return vec![Out::Client(error(
                        id,
                        -32603,
                        "Cannot open session receipts",
                    ))];
                };
                s.pending_system_append = append;
                s.silent_load = (!replay && v1_method == "session/load").then(Map::new);
                s.replay = replay.then(Replay::default);
                s.chunk = None;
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
                if let Some(s) = session.as_ref().and_then(|sid| self.sessions.get(sid))
                    && !s.config.accepts(&params)
                {
                    return vec![Out::Client(error(id, -32602, "Invalid selector or value"))];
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
                let mut out = self.drop_held(&session);
                if let Some(s) = self.sessions.get_mut(&session)
                    && let Some(work) = s.work.as_mut()
                {
                    // Cancel first; the close goes out after the stop update.
                    work.stopping = true;
                    if work.compacting
                        && let Some(commands) = &self.compaction
                    {
                        let cancel = crate::compaction::Command::Cancel(session.clone());
                        let _ = commands.send(cancel);
                    }
                    s.closing = Some((id, params));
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
                        self.forget(&session);
                        out.push(Out::Client(result(id, json!({}))));
                    }
                }
                out
            }
            "session/delete" => {
                let Some(session) = session_of(&params) else {
                    return vec![Out::Client(error(id, -32602, "Invalid params"))];
                };
                forward(self, Pending::Delete { session }, method, params)
            }
            "session/list" => {
                let filter_cwd = params["cwd"].as_str().map(str::to_owned);
                if self.native.list {
                    forward(self, Pending::List { filter_cwd }, method, params)
                } else if params.get("cursor").is_some_and(|c| !c.is_null()) {
                    vec![Out::Client(error(id, -32602, "Invalid cursor"))]
                } else {
                    match params.get("archived") {
                        None | Some(Value::Null) => vec![Out::Client(result(
                            id,
                            self.list(json!({}), filter_cwd.as_deref()),
                        ))],
                        Some(v) if v == "exclude" || v == "include" => vec![Out::Client(result(
                            id,
                            self.list(json!({}), filter_cwd.as_deref()),
                        ))],
                        Some(v) if v == "only" => {
                            vec![Out::Client(result(id, json!({"sessions": []})))]
                        }
                        Some(_) => vec![Out::Client(error(id, -32602, "Invalid params"))],
                    }
                }
            }
            "session/options" if self.native.options => {
                forward(self, Pending::Options, method, params)
            }
            "session/options" => {
                if params["sessionId"].is_null() {
                    return vec![Out::Client(error(id, -32601, "Method not found"))];
                }
                let Some(sid) = params["sessionId"].as_str() else {
                    return vec![Out::Client(error(id, -32602, "Invalid params"))];
                };
                let Some(s) = self.sessions.get(sid) else {
                    return vec![Out::Client(missing(id, sid))];
                };
                let mut options = json!({"configOptions":s.config.merged()});
                if let Some(commands) = s
                    .commands
                    .as_ref()
                    .and_then(Value::as_array)
                    .filter(|c| !c.is_empty())
                {
                    options["availableCommands"] = json!(commands);
                }
                vec![Out::Client(result(id, options))]
            }
            "session/status" if !self.native.status => {
                let Some(sid) = params["sessionId"].as_str() else {
                    return vec![Out::Client(error(id, -32602, "Invalid params"))];
                };
                vec![Out::Client(self.status(id, sid))]
            }
            "session/cancel" => {
                let Some(session) = session_of(&params) else {
                    return vec![Out::Client(error(id, -32602, "Invalid params"))];
                };
                let p = json!({"sessionId":session});
                let mut out = self.client_notification(method, p.clone(), notification(method, p));
                out.push(Out::Client(result(id, json!({}))));
                out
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
                let mut compacting = false;
                if let Some(work) = self
                    .sessions
                    .get_mut(&session)
                    .and_then(|s| s.work.as_mut())
                {
                    work.stopping = true;
                    compacting = work.compacting;
                }
                if compacting {
                    // Its server holds the only work; the donor has no prompt to cancel.
                    self.compact(crate::compaction::Command::Cancel(session.clone()));
                } else {
                    out.push(Out::Agent(message));
                }
                out.extend(self.withdraw(&session, false));
                out
            }
            CANCEL_REQUEST => self.cancel_request(params, message),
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
            if let Ok(request) = serde_json::from_value::<RequestId>(id.clone()) {
                out.push(Out::Client(crate::acp::cancel(request)));
            }
            let answer = if *permission {
                crate::acp::permission(None)
            } else {
                crate::acp::cancelled()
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
                out.push(Out::Client(error(json!(c), -32800, "Request cancelled")));
            }
        }
        out
    }

    fn prompt(&mut self, id: Value, mut params: Value) -> Vec<Out> {
        let Ok(request_id) = serde_json::from_value::<RequestId>(id.clone()) else {
            return vec![Out::Client(error(
                Value::Null,
                -32600,
                "Invalid request ID",
            ))];
        };
        let steering_for = match steering::steering_request(&params) {
            Ok(primary) => primary.map(str::to_owned),
            Err(why) => return vec![Out::Client(error(id, -32602, why))],
        };
        let marked = steering_for.is_some();
        if marked && !self.steering {
            return vec![Out::Client(error(
                id,
                -32000,
                "Same-turn steering unavailable",
            ))];
        }
        steering::strip_steering_marker(&mut params);
        let Some(session) = session_of(&params) else {
            return vec![Out::Client(error(id, -32602, "Invalid params"))];
        };
        let key = match serde_json::from_value::<Option<IdempotencyKey>>(
            params["idempotencyKey"].clone(),
        ) {
            Ok(key) if !marked || key.as_ref().is_none_or(|k| !k.as_str().trim().is_empty()) => {
                key.map(|k| self.message_id(&session, Some(k.as_str())))
            }
            _ => return vec![Out::Client(error(id, -32602, "Invalid idempotencyKey"))],
        };
        let s = self.sessions.entry(session.clone()).or_default();
        if self.state_dir.is_some() && !s.active {
            return vec![Out::Client(error(id, -32002, "Session not active"))];
        }
        if marked
            && (key.is_none()
                || !matches!(params["prompt"].as_array().map(Vec::as_slice),
            Some([block]) if block["type"] == "text" && block["text"].as_str().is_some_and(|t| !t.trim().is_empty())))
        {
            return vec![Out::Client(error(
                id,
                -32602,
                "Steering requires an idempotency key and one nonempty text block",
            ))];
        }
        if key.is_some() {
            if let Some(receipt) = s.history.receipts.iter().find(|r| r.key == key) {
                if receipt.steering_for != steering_for
                    || (marked && receipt.content != content_digest(&params["prompt"]))
                {
                    return vec![Out::Client(error(
                        id,
                        -32602,
                        "Submission retry changed steering or prompt",
                    ))];
                }
                return vec![Out::Client(result(id, crate::acp::receipt(&receipt.id)))];
            }
            if let Some(sub) = s
                .work
                .as_mut()
                .and_then(|w| w.steering.as_mut())
                .and_then(|steer| steer.pending.as_mut())
                .filter(|p| p.key == key)
            {
                if sub.steering_for != steering_for || sub.prompt["prompt"] != params["prompt"] {
                    return vec![Out::Client(error(
                        id,
                        -32602,
                        "Steering retry changed prompt",
                    ))];
                }
                sub.client_ids.push(request_id);
                return Vec::new();
            }
            if let Some(sub) = s
                .work
                .iter_mut()
                .map(|w| &mut w.sub)
                .chain(s.held.iter_mut())
                .find(|sub| sub.key == key)
            {
                if marked {
                    return vec![Out::Client(error(
                        id,
                        -32602,
                        "Steering reused an ordinary submission key",
                    ))];
                }
                sub.client_ids.push(request_id);
                return Vec::new();
            }
        }
        let mut v1 = Map::new();
        for field in RECEIPT_FIELDS {
            if let Some(value) = params.get(*field) {
                v1.insert((*field).into(), value.clone());
            }
        }
        if marked
            && (s.state != Some(State::Running)
                || s.closing.is_some()
                || !s.held.is_empty()
                || !s.work.as_ref().is_some_and(|w| {
                    w.message_id == steering_for
                        && !w.stopping
                        && !w.compacting
                        && w.steering.is_none()
                }))
        {
            return vec![Out::Client(error(
                id,
                -32000,
                "No eligible primary turn for steering",
            ))];
        }
        let sub = Submission {
            steering_for,
            client_ids: vec![request_id],
            key,
            prompt: Value::Object(v1),
        };
        if marked {
            return self.steer(&session, sub);
        }
        if s.work.is_some() || s.closing.is_some() {
            s.held.push_back(sub);
            return Vec::new();
        }
        self.dispatch(&session, sub)
    }

    fn steer(&mut self, session: &str, sub: Submission) -> Vec<Out> {
        let native_id = self.next("roger-synth-steer");
        self.prompts.insert(native_id.clone(), session.into());
        let frame = request(json!(native_id), "session/prompt", sub.prompt.clone());
        let work = self
            .sessions
            .get_mut(session)
            .and_then(|s| s.work.as_mut())
            .expect("steering requires an active primary");
        work.steering = Some(Steering {
            native: NativePrompt::new(native_id),
            pending: Some(sub),
            primary_reply: None,
            usage: None,
        });
        vec![Out::Agent(frame)]
    }

    fn compact(&self, command: crate::compaction::Command) {
        if let Some(commands) = &self.compaction {
            let _ = commands.send(command);
        }
    }

    fn forget(&mut self, session: &str) {
        self.sessions.remove(session);
        self.compact(crate::compaction::Command::Unwatch(session.to_owned()));
    }

    fn delete_saved(&self, session: &str) {
        if let Some(dir) = &self.state_dir {
            let _ = std::fs::remove_file(
                dir.join("sessions")
                    .join(format!("{}.json", session_key(session))),
            );
            let receipt_file = digest(&json!([&self.agent_name, session]));
            let _ = std::fs::remove_file(dir.join("receipts").join(receipt_file));
        }
    }

    /// `/compact` alone, for a target whose server compacts: asked there, not of the donor.
    fn dispatch_compaction(&mut self, session: &str, sub: Submission) -> Vec<Out> {
        let s = self.sessions.entry(session.to_owned()).or_default();
        s.work = Some(Work {
            sub,
            native: None,
            message_id: None,
            quota_warning: None,
            stopping: false,
            compacting: true,
            steering: None,
        });
        match self.insert(session) {
            Ok(out) => {
                self.compact(crate::compaction::Command::Compact(session.to_owned()));
                out
            }
            Err(failed) => {
                let work = self.sessions.get_mut(session).and_then(|s| s.work.take());
                work.into_iter()
                    .flat_map(|w| w.sub.client_ids)
                    .map(|id| Out::Client(error(json!(id), -32603, &failed.to_string())))
                    .collect()
            }
        }
    }

    /// What the donor's server showed of a compaction.
    fn on_compaction(&mut self, event: crate::compaction::Event) -> io::Result<Vec<Out>> {
        use crate::compaction::Event;
        Ok(match event {
            Event::Update(session, body) if self.sessions.contains_key(&session) => {
                vec![Out::Client(update(&session, body))]
            }
            Event::Done(session, stop) => {
                let asked = self
                    .sessions
                    .get(&session)
                    .and_then(|s| s.work.as_ref())
                    .is_some_and(|w| w.compacting);
                if asked {
                    self.finish_work(&session, Ok(json!({"stopReason": stop})))?
                } else {
                    Vec::new()
                }
            }
            Event::Ready(session) => {
                let default = self.default_commands.clone();
                let Some(s) = self.sessions.get_mut(&session) else {
                    return Ok(Vec::new());
                };
                s.compactable = true;
                let mut commands = s.commands.clone().or(default).unwrap_or_else(|| json!([]));
                if !offer_compaction(&mut commands) {
                    return Ok(Vec::new());
                }
                s.commands = Some(commands.clone());
                vec![Out::Client(update(
                    &session,
                    json!({"sessionUpdate":"available_commands_update","availableCommands":commands}),
                ))]
            }
            Event::Update(..) => Vec::new(),
        })
    }

    fn dispatch(&mut self, session: &str, sub: Submission) -> Vec<Out> {
        if self.compaction.is_some() {
            if matches!(sub.prompt["prompt"].as_array().map(Vec::as_slice),
                Some([block]) if block["type"] == "text"
                    && block["text"].as_str().is_some_and(|t| t.trim() == "/compact"))
            {
                return self.dispatch_compaction(session, sub);
            }
            // A session this connection did not set up, such as a fork.
            self.compact(crate::compaction::Command::Watch(session.to_owned()));
        }
        let v1_id = self.next("roger-synth-prompt");
        let params = sub.prompt.clone();
        self.prompts.insert(v1_id.clone(), session.to_owned());
        let s = self.sessions.entry(session.to_owned()).or_default();
        s.work = Some(Work {
            sub,
            native: Some(NativePrompt::new(v1_id.clone())),
            message_id: None,
            quota_warning: None,
            stopping: false,
            compacting: false,
            steering: None,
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
        let mut u = state.snapshot();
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
            steering_for: None,
        })?;
        work.message_id = Some(message_id.clone());
        let receipts = std::mem::take(&mut work.sub.client_ids);
        let mut out = vec![Out::Client(update(
            session,
            crate::acp::user(&message_id, content),
        ))];
        out.extend(self.set_state(session, State::Running, None));
        for c in receipts {
            out.push(Out::Client(result(
                json!(c),
                crate::acp::receipt(&message_id),
            )));
        }
        Ok(out)
    }

    fn prompt_reply(
        &mut self,
        session: &str,
        id: &Value,
        reply: Result<Value, Value>,
    ) -> io::Result<Vec<Out>> {
        let Some(Work {
            steering: Some(steering),
            stopping,
            ..
        }) = self.sessions.get_mut(session).and_then(|s| s.work.as_mut())
        else {
            return self.finish_work(session, reply);
        };
        if id != &steering.native.id {
            if steering.pending.is_none() {
                return self.finish_work(session, reply);
            }
            steering.primary_reply = Some((reply, Instant::now() + STEERING_REPLY_GRACE));
            return Ok(Vec::new());
        }
        let sub = steering.pending.take().expect("first steering reply");
        let mut primary = steering.primary_reply.take();
        let cancelled = match &reply {
            Ok(result) => {
                steering.usage = crate::observation::completed_usage(result);
                result["stopReason"] == "cancelled"
            }
            Err(error) => error["code"] == -32800,
        };
        // A rejected insertion alone does not cancel P1. A session-wide stop
        // confirmed by the only request still running does end the turn.
        if *stopping
            && cancelled
            && let Some((Ok(result), _)) = &mut primary
            && result["stopReason"] == "end_turn"
        {
            result["stopReason"] = json!("cancelled");
        }
        let mut out = self.finish_steering(session, sub, reply)?;
        if let Some((primary, _)) = primary {
            out.extend(self.finish_work(session, primary)?);
        }
        Ok(out)
    }

    fn steering_deadline(&self) -> Option<Instant> {
        if !self.steering {
            return None;
        }
        self.sessions
            .values()
            .filter_map(|s| {
                s.work
                    .as_ref()?
                    .steering
                    .as_ref()?
                    .primary_reply
                    .as_ref()
                    .map(|(_, deadline)| *deadline)
            })
            .min()
    }

    fn finish_steering(
        &mut self,
        session: &str,
        sub: Submission,
        reply: Result<Value, Value>,
    ) -> io::Result<Vec<Out>> {
        let failure = match reply {
            Err(error) => Some(error),
            Ok(r) => match r["stopReason"].as_str() {
                Some("end_turn" | "max_tokens" | "max_turn_requests" | "refusal") => None,
                Some("cancelled") => Some(json!({"code":-32800,"message":"Steering cancelled"})),
                // A malformed success might follow insertion. Fail the endpoint
                // instead of inviting a retry as if nothing had been inserted.
                _ => {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidData,
                        "Invalid native steering result",
                    ));
                }
            },
        };
        if let Some(error) = failure {
            return Ok(sub
                .client_ids
                .into_iter()
                .map(|id| {
                    Out::Client(json!({
                        "jsonrpc":"2.0", "id":id, "error":error
                    }))
                })
                .collect());
        }
        // Uncorrelated v1 stream chunks are not evidence that P2 was inserted.
        // Publish this input only on its own success, without changing P1's state.
        let message_id = self.message_id(session, None);
        let content = sub.prompt["prompt"].clone();
        self.sessions
            .get_mut(session)
            .unwrap()
            .history
            .record(Receipt {
                key: sub.key,
                id: message_id.clone(),
                content: content_digest(&content),
                steering_for: sub.steering_for,
            })?;
        let mut out = vec![Out::Client(update(
            session,
            crate::acp::user(&message_id, content),
        ))];
        out.extend(
            sub.client_ids
                .into_iter()
                .map(|id| Out::Client(result(json!(id), crate::acp::receipt(&message_id)))),
        );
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
                if let Some(used) = self.context_usage.as_ref().and_then(|c| c.used(&result)) {
                    let size = self
                        .sessions
                        .get(session)
                        .and_then(|s| s.windows.get(s.config.selected("model")?).copied());
                    out.extend(
                        usage_update(Some(used), size, None)
                            .map(|body| Out::Client(update(session, body))),
                    );
                }
                let stop = result
                    .get("stopReason")
                    .cloned()
                    .unwrap_or(json!("end_turn"));
                let mut completion = json!({"stopReason": stop});
                // Preserve the raw v1 result data separately from normalized counts.
                let mut meta = result
                    .get("_meta")
                    .and_then(Value::as_object)
                    .cloned()
                    .unwrap_or_default();
                if let Some(usage) = result.get("usage").filter(|v| v.is_object()) {
                    meta.insert("roger/v1Usage".into(), usage.clone());
                }
                if !meta.is_empty() {
                    completion["_meta"] = Value::Object(meta);
                    crate::model_error::air_completion(&mut completion);
                }
                if completion["stopReason"] == "end_turn"
                    && let Some(message) = self
                        .sessions
                        .get_mut(session)
                        .and_then(|s| s.work.as_mut())
                        .and_then(|w| w.quota_warning.take())
                {
                    completion["stopReason"] = "error".into();
                    completion["error"] = json!({"code":-32003,"message":message});
                }
                // One work receipt, one charge. Some donors report counts only
                // on the steering result; the two reports may overlap.
                let usage = crate::observation::completed_usage(&result).or_else(|| {
                    self.sessions
                        .get_mut(session)?
                        .work
                        .as_mut()?
                        .steering
                        .as_mut()?
                        .usage
                        .take()
                });
                let vendor_usage = usage.is_none()
                    && self
                        .vendor_rpc
                        .as_ref()
                        .and_then(|v| v.usage_read_method())
                        .is_some();
                if vendor_usage {
                    let method = self
                        .vendor_rpc
                        .as_ref()
                        .and_then(|v| v.usage_read_method())
                        .expect("usage method")
                        .to_owned();
                    let uid = json!(self.next("vendor-usage"));
                    self.pending.insert(
                        id_key(&uid),
                        Pending::VendorUsage {
                            session: session.to_owned(),
                        },
                    );
                    self.sessions
                        .get_mut(session)
                        .expect("session exists")
                        .pending_idle = Some(completion);
                    out.push(Out::Agent(request(
                        uid,
                        &method,
                        json!({"sessionId": session}),
                    )));
                    self.quota_refresh(&mut out);
                    return Ok(out);
                }
                if let Some(usage) = usage {
                    // The session totals include these counts; do not charge them again.
                    if let Some(s) = self.sessions.get_mut(session)
                        && let Some(baseline) = &mut s.vendor_baseline
                    {
                        *baseline = crate::vendor::usage_sum(baseline, &usage);
                    }
                    completion["usage"] = usage;
                }
                out.extend(self.set_state(session, State::Stopped, Some(completion)));
                self.quota_refresh(&mut out);
            }
            Err(err) if inserted => {
                let stop = if err["code"] == -32800 {
                    json!({"stopReason":"cancelled"})
                } else {
                    json!({"stopReason":"error","error":err})
                };
                out.extend(self.set_state(session, State::Stopped, Some(stop)));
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
        Ok(self.close_work(session, out))
    }

    /// Release completed work and advance any close or held submission.
    fn close_work(&mut self, session: &str, mut out: Vec<Out>) -> Vec<Out> {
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
                self.forget(session);
                out.push(Out::Client(result(id, json!({}))));
            }
        } else if let Some(next) = s.held.pop_front() {
            out.extend(self.dispatch(session, next));
        }
        out
    }

    /// Refresh subscription quota after completed work, when configured.
    fn quota_refresh(&mut self, out: &mut Vec<Out>) {
        if self
            .vendor_rpc
            .as_ref()
            .is_some_and(|v| v.quota_status_method.is_some())
        {
            let qid = json!(self.next("vendor-quota"));
            if let Some(vendor) = &self.vendor_rpc
                && let Some(req) = vendor.quota_refresh(qid)
            {
                self.pending
                    .insert(id_key(&req["id"]), Pending::VendorQuota);
                out.push(Out::Agent(req));
            }
        }
    }

    // ---- agent -> client -------------------------------------------------

    #[cfg(test)]
    pub(crate) fn on_agent(&mut self, message: Value) -> Vec<Out> {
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
            (Some(m), None) => {
                if self
                    .wire_events
                    .as_ref()
                    .and_then(|w| w.rule(m))
                    .is_some_and(|r| r.action == crate::vendor::WireAction::Drop)
                {
                    return Ok(Vec::new());
                }
                let unwrapped = self.wire_events.as_ref().and_then(|w| {
                    w.unwrap(m, &params)
                        .map(|p| (p, w.rule(m).is_some_and(|r| r.compaction)))
                });
                if let Some((mut update_params, compaction)) = unwrapped {
                    if compaction {
                        let sid = update_params["sessionId"]
                            .as_str()
                            .unwrap_or_default()
                            .to_owned();
                        let id = self
                            .sessions
                            .get(&sid)
                            .and_then(|s| s.compaction_id.clone())
                            .unwrap_or_else(|| self.next("compaction"));
                        if let Some(mapped) =
                            crate::vendor::compaction(&update_params["update"], &id)
                        {
                            let done = mapped["status"] == "completed";
                            if let Some(s) = self.sessions.get_mut(&sid) {
                                s.compaction_id = if done { None } else { Some(id) };
                            }
                            update_params["update"] = mapped;
                        }
                    }
                    return self.agent_update(update_params);
                }
                Ok(vec![Out::Client(message)])
            }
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
            "session/request_permission" => permission(&mut params),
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

    fn agent_update(&mut self, mut params: Value) -> io::Result<Vec<Out>> {
        let Some(session) = session_of(&params) else {
            return Ok(vec![Out::Client(notification("session/update", params))]);
        };
        if !self.subagents.retain_params(&mut params) {
            return Ok(Vec::new());
        }
        let kind = params
            .pointer("/update/sessionUpdate")
            .and_then(Value::as_str);
        if let Some(inventory) = self
            .sessions
            .get_mut(&session)
            .and_then(|s| s.silent_load.as_mut())
        {
            let field = match kind {
                Some("config_option_update") => "configOptions",
                Some("available_commands_update") => "availableCommands",
                _ => return Ok(Vec::new()),
            };
            if params["update"][field].is_array() {
                inventory.insert(field.into(), params["update"][field].take());
            }
            return Ok(Vec::new());
        }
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
            // Antigravity can retire the primary request as soon as it receives
            // steering, then stream the answer on the outstanding request. Bound
            // silence, not answer length. Progress is not an insertion receipt.
            let progress = match kind {
                Some("agent_message_chunk" | "agent_thought_chunk") => params["update"]["content"]
                    ["text"]
                    .as_str()
                    .is_some_and(|text| !text.is_empty()),
                _ => true,
            };
            // A v1 warning can precede a recovery. Only a warning still
            // outstanding at completion explains a failed end_turn.
            if progress
                && let Some(work) = self
                    .sessions
                    .get_mut(&session)
                    .and_then(|s| s.work.as_mut())
            {
                work.quota_warning =
                    crate::model_error::quota_warning(&self.agent_name, &params["update"]);
                if work.quota_warning.is_some() {
                    return Ok(out);
                }
                if !work.stopping
                    && let Some(steer) = &mut work.steering
                    && !steer.native.cancel_sent
                    && let Some((Ok(reply), deadline)) = &mut steer.primary_reply
                    && reply["stopReason"] == "end_turn"
                {
                    *deadline = Instant::now() + STEERING_REPLY_GRACE;
                }
            }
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
                tool_diffs(u);
                let s = self.sessions.entry(session.to_owned()).or_default();
                s.chunk = None;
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
                    if self.sessions.get(session).is_some_and(|s| s.compactable) {
                        offer_compaction(commands);
                    }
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
            // Binding drops the models object.
            if let Some(spec) = &self.context_usage {
                s.windows = spec.sizes(&res);
            }
            s.config.bind(&mut res, self.unlisted_model);
            if let Some(commands) = res.get_mut("availableCommands").filter(|v| v.is_array()) {
                available_commands(commands);
            } else if let Some(commands) = s.commands.as_ref().or(self.default_commands.as_ref()) {
                res["availableCommands"] = commands.clone();
            }
            s.commands = res
                .get("availableCommands")
                .filter(|v| v.is_array())
                .cloned();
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
            return self.prompt_reply(&session, &id, reply);
        }
        // A duplicate native steering completion is not a client response.
        if self.steering
            && id
                .as_str()
                .is_some_and(|id| id.starts_with("roger-synth-steer-"))
        {
            return Ok(Vec::new());
        }
        let Some(pending) = self.pending.remove(&id_key(&id)) else {
            return Ok(vec![Out::Client(message)]);
        };
        let Some(res) = message.get("result").cloned() else {
            if let Pending::VendorDelete { session } = &pending
                && message["error"]["code"] == -32600
                && let Some(reason) = message["error"]["data"].as_str()
                && reason.strip_prefix("session not found: ") == Some(session.as_str())
            {
                return Ok(vec![Out::Client(missing(id, session))]);
            }
            if let Pending::VendorTitle { session, .. } = &pending
                && message["error"]["code"] == -32600
                && let Some(reason) = message["error"]["data"].as_str()
            {
                if reason.strip_prefix("session not found: ") == Some(session.as_str()) {
                    return Ok(vec![Out::Client(missing(id, session))]);
                }
                if reason.starts_with("title too long") {
                    return Ok(vec![Out::Client(error(id, -32602, reason))]);
                }
            }
            if let Pending::VendorForkLoad { client_id, session } = pending {
                self.forget(&session);
                let mut message = message;
                message["id"] = client_id;
                return Ok(vec![Out::Client(message)]);
            }
            if let Pending::VendorUsage { session } = pending {
                let completion = self
                    .sessions
                    .get_mut(&session)
                    .and_then(|s| s.pending_idle.take())
                    .unwrap_or_else(|| json!({"stopReason":"end_turn"}));
                let out = self.set_state(&session, State::Stopped, Some(completion));
                return Ok(self.close_work(&session, out));
            }
            if let Pending::Resume { session, .. } = pending
                && let Some(s) = self.sessions.get_mut(&session)
            {
                s.silent_load = None;
                s.replay = None;
                s.pending_system_append = None;
                if !s.active {
                    self.forget(&session);
                }
                // Muse can lose an empty session after an immediate first-turn
                // cancellation. Only a definitive miss for this exact restore
                // permits the editor to start a replacement. Do not retry work.
                let failure = &message["error"];
                let data = &failure["data"];
                if failure["code"] == -32020
                    && data["kind"] == "sessionNotFound"
                    && data["retryable"] == false
                    && data["sessionId"] == session
                {
                    return Ok(vec![Out::Client(missing(id, &session))]);
                }
            }
            return Ok(vec![Out::Client(message)]);
        };
        Ok(match pending {
            Pending::Initialize => {
                let (mut v2, native) = initialize_result(&res);
                if !self.terminal_auth
                    && let Some(methods) = v2["authMethods"].as_array_mut()
                {
                    methods.retain(|m| m["type"] != "terminal");
                }
                if self.steering {
                    v2["capabilities"]["session"]["_meta"][steering::STEERING] =
                        json!(steering::STEERING_VERSION);
                }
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
                self.unlisted_model = crate::open_model::accepts_unlisted(&res);
                self.native = native;
                self.negotiated = res;
                if self.vendor_rpc.as_ref().is_some_and(|v| {
                    v.quota_status_method.is_some()
                        || v.rules
                            .iter()
                            .any(|r| r.mapper == crate::vendor::Mapper::Quota)
                }) {
                    v2["capabilities"]["quota"] = json!({"status":{}});
                }
                if self.vendor_rpc.as_ref().is_some_and(|v| {
                    v.rules
                        .iter()
                        .any(|r| r.mapper == crate::vendor::Mapper::Fork)
                }) {
                    v2["capabilities"]["session"]["fork"] = json!({});
                }
                if self
                    .vendor_rpc
                    .as_ref()
                    .and_then(|v| v.lookup("session/delete"))
                    .is_some_and(|r| r.mapper == crate::vendor::Mapper::Delete)
                {
                    v2["capabilities"]["session"]["delete"] = json!({});
                }
                if self
                    .vendor_rpc
                    .as_ref()
                    .is_some_and(|v| v.lookup("session/options").is_some())
                {
                    v2["capabilities"]["session"]["options"] = json!({});
                }
                if self
                    .vendor_rpc
                    .as_ref()
                    .and_then(|v| v.lookup("session/set_title"))
                    .is_some_and(|r| r.mapper == crate::vendor::Mapper::Title)
                {
                    v2["capabilities"]["session"]["title"] = json!({});
                }
                vec![Out::Client(result(id, v2))]
            }
            Pending::List { filter_cwd } => vec![Out::Client(result(
                id,
                self.list(res, filter_cwd.as_deref()),
            ))],
            Pending::New { cwd, append } => {
                let session = res
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .map(str::to_owned);
                if let Some(session) = &session {
                    if let Some(stager) = &self.session_stager
                        && let Err(err) = stager.stage_session(session)
                    {
                        return Ok(vec![Out::Client(error(id, -32603, &err.to_string()))]);
                    }
                    let Ok(s) = self.attach(session, true) else {
                        return Ok(vec![Out::Client(error(
                            id,
                            -32603,
                            "Cannot create session receipts",
                        ))]);
                    };
                    s.pending_system_append = append;
                    s.vendor_baseline = Some(json!({}));
                    s.activate(cwd)?;
                    self.compact(crate::compaction::Command::Watch(session.clone()));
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
                if let Some(commands) = &self.compaction {
                    let _ = commands.send(crate::compaction::Command::Watch(session.clone()));
                }
                let mut res = res;
                if let Some(inventory) = s.silent_load.take()
                    && (res.is_object() || res.is_null())
                {
                    for (key, values) in inventory {
                        if res[key.as_str()].is_null() {
                            res[key] = values;
                        }
                    }
                }
                if replay {
                    out.push(Out::Client(update(&session, crate::acp::replay_complete())));
                }
                let state = s.state.take().unwrap_or(State::Stopped);
                out.extend(self.set_state(&session, state, None));
                out.push(Out::Client(result(
                    id,
                    self.session_result(Some(&session), res),
                )));
                out
            }
            Pending::Options => {
                // A preview describes a potential setup, not the live session.
                let mut preview = res;
                Config::default().bind(&mut preview, self.unlisted_model);
                if let Some(commands) = preview.get_mut("availableCommands") {
                    available_commands(commands);
                }
                vec![Out::Client(result(id, preview))]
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
                self.forget(&session);
                out.push(Out::Client(result(id, res)));
                out
            }
            Pending::Delete { session } => {
                let mut out = self.drop_held(&session);
                out.extend(self.withdraw(&session, true));
                self.delete_saved(&session);
                self.forget(&session);
                out.push(Out::Client(result(id, res)));
                out
            }
            // Vendor rule without session bookkeeping: map the donor reply as-is.
            Pending::Vendor(mapper) => vec![Out::Client(result(id, mapper.map(&res)))],
            // Delete: require positive acknowledgement before removing local state.
            Pending::VendorDelete { session } => {
                if res["success"] == true {
                    let mut out = self.drop_held(&session);
                    out.extend(self.withdraw(&session, true));
                    self.delete_saved(&session);
                    self.forget(&session);
                    out.push(Out::Client(result(id, json!({}))));
                    out
                } else {
                    vec![Out::Client(error(
                        id,
                        -32603,
                        "Session delete was not confirmed",
                    ))]
                }
            }
            Pending::VendorTitle { title, .. } => vec![Out::Client(if res["success"] == true {
                result(id, json!({"title":title}))
            } else {
                error(id, -32603, "Title write was not confirmed")
            })],
            // Quota read: publish a full pool snapshot to the client, with no reply.
            Pending::VendorQuota => vec![Out::Client(json!({
                "jsonrpc":"2.0","method":"quota/status_update",
                "params":crate::vendor::Mapper::Quota.map(&res),
            }))],
            // Usage read: turn the donor totals into a per-turn delta and settle the
            // idle state the turn was holding.
            Pending::VendorUsage { session } => {
                let current = res["usage"].clone();
                let (mut completion, delta) = {
                    let s = self.sessions.get_mut(&session).expect("session exists");
                    let completion = s
                        .pending_idle
                        .take()
                        .unwrap_or_else(|| json!({"stopReason":"end_turn"}));
                    let delta = s
                        .vendor_baseline
                        .as_ref()
                        .map(|baseline| crate::vendor::usage_delta(baseline, &current));
                    s.vendor_baseline = Some(current);
                    (completion, delta)
                };
                if let Some(delta) = delta {
                    completion["usage"] = delta;
                }
                let out = self.set_state(&session, State::Stopped, Some(completion));
                self.close_work(&session, out)
            }
            // Fork: attach the child session, then answer the client now or after
            // loading the child.
            Pending::VendorFork {
                cwd,
                session_pointer,
                load_after,
            } => {
                let Some(new_sid) = res
                    .pointer(&session_pointer)
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                else {
                    return Ok(vec![Out::Client(error(
                        id,
                        -32603,
                        "Fork returned no session id",
                    ))]);
                };
                {
                    let Ok(s) = self.attach(&new_sid, true) else {
                        return Ok(vec![Out::Client(error(
                            id,
                            -32603,
                            "Cannot create session receipts",
                        ))]);
                    };
                    s.activate(cwd.clone())?;
                }
                if !load_after {
                    return Ok(vec![Out::Client(result(
                        id,
                        self.session_result(Some(&new_sid), json!({"sessionId": new_sid})),
                    ))]);
                }
                // The donor forks a stored child that must be loaded before it can
                // be prompted; load it now and answer the fork once it is live.
                let load_id = json!(self.next("vendor-fork-load"));
                self.pending.insert(
                    id_key(&load_id),
                    Pending::VendorForkLoad {
                        client_id: id,
                        session: new_sid.clone(),
                    },
                );
                let mut load_params = json!({"sessionId": new_sid, "mcpServers": []});
                if let Some(cwd) = cwd {
                    load_params["cwd"] = cwd;
                }
                vec![Out::Agent(request(load_id, "session/load", load_params))]
            }
            // Fork load: the child is live now, so answer the original fork request.
            Pending::VendorForkLoad { client_id, session } => {
                vec![Out::Client(result(
                    client_id,
                    self.session_result(Some(&session), json!({"sessionId": session})),
                ))]
            }
            // Rewind: refuse when the donor reports failure, otherwise announce the
            // rewind and answer the client with an empty result.
            Pending::VendorRewind { session, cursor_id } => {
                if res.get("success").and_then(Value::as_bool) == Some(false) {
                    return Ok(vec![Out::Client(error(id, -32603, "Rewind was refused"))]);
                }
                // vocab-allow: ACP session_rewound wire value
                let mut out = vec![Out::Client(update(
                    &session,
                    json!({"sessionUpdate":"session_rewound","cursorId":cursor_id}),
                ))];
                out.push(Out::Client(result(id, json!({}))));
                out
            }
            Pending::Other => vec![Out::Client(message)],
        })
    }
}

// ---- shape translations -------------------------------------------------

/// A v1 peer can accept the first offer and reply 1, with no second
/// initialize. Include its capability spelling in that same v2 offer.
pub(super) fn offer_compatibility(params: &mut Map<String, Value>) {
    if let Some(info) = params.get("info").cloned() {
        params.entry("clientInfo").or_insert(info);
    }
    let mut client = params
        .get("capabilities")
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    if let Some(legacy) = params.get("clientCapabilities").and_then(Value::as_object) {
        // Explicit legacy fields take precedence over derived fields.
        client.extend(legacy.clone());
    }
    if let Some(terminal) = client.get_mut("auth").and_then(|a| a.get_mut("terminal"))
        && terminal.is_object()
    {
        *terminal = Value::Bool(true);
    }
    // Before the v1 peer publishes capabilities, offer the structured notices
    // synthesis can relay. Preserve values explicitly supplied by the client.
    if let Some(session) = client
        .entry("session")
        .or_insert_with(|| json!({}))
        .as_object_mut()
    {
        session.entry("notices").or_insert_with(|| json!({}));
    }
    params.insert("clientCapabilities".into(), Value::Object(client));
}

pub(super) fn initialize_params(v2: &Value) -> Value {
    let mut params = v2.as_object().cloned().unwrap_or_default();
    offer_compatibility(&mut params);
    params.insert("protocolVersion".into(), json!(2));
    Value::Object(params)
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
        options: marker(sc.get("options")).is_some(),
        status: marker(sc.get("status")).is_some(),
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
    session.insert("list".into(), json!({}));
    if !native.list {
        synthesized.push("session/list");
    }
    if !native.status {
        session.insert("status".into(), json!({}));
        synthesized.push("session/status");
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
    let methods = auth_methods(v1);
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

/// The sign-in methods of either protocol's initialize result, in v2 form.
pub(crate) fn auth_methods(init: &Value) -> Value {
    init["authMethods"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|m| {
            let mut m = m.as_object()?.clone();
            rename(&mut m, "id", "methodId");
            m.entry("type").or_insert(json!("agent"));
            if let Some(Value::Object(env)) = m.get("env").cloned() {
                let pairs: Vec<Value> = env
                    .into_iter()
                    .filter_map(|(name, value)| {
                        Some(json!({"name": name, "value": value.as_str()?}))
                    })
                    .collect();
                m.insert("env".into(), Value::Array(pairs));
            }
            Some(Value::Object(m))
        })
        .collect()
}

/// v2 `session/new|resume` params -> v1: stdio servers lose `type`, required
/// empty arrays come back, `replayFrom` is not a v1 field.
fn environment(
    mut params: Value,
    negotiated: &Value,
    allow_subagents: bool,
) -> (Value, Option<String>) {
    let append = lower_setup(negotiated, &mut params, allow_subagents);
    let mut v1 = match params {
        Value::Object(params) => params,
        _ => Map::new(),
    };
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
    (Value::Object(v1), append)
}

/// Native snapshots replace one another. Selectors backed by separate v1
/// setters survive those snapshots unless the peer starts providing them.
#[derive(Debug, Default)]
struct Config {
    native: Vec<Value>,
    has_snapshot: bool,
    legacy: Vec<Value>,
    unlisted_model: bool,
}

impl Config {
    fn merged(&self) -> Value {
        Value::Array(self.native.iter().chain(&self.legacy).cloned().collect())
    }

    /// Only a complete, live configOptions snapshot can withdraw a selector.
    /// Do not guess about unknown extension types or a peer with no inventory.
    fn accepts(&self, params: &Value) -> bool {
        let Some(option) = self
            .native
            .iter()
            .find(|o| o["configId"] == params["configId"])
        else {
            return !self.has_snapshot;
        };
        let value = &params["value"];
        match option["type"].as_str() {
            Some("select") => {
                let Some(id) = value.as_str() else {
                    return false;
                };
                let model = option["configId"] == "model" || option["category"] == "model";
                !option["options"].is_array()
                    || model && (self.unlisted_model || crate::open_model::accepts_unlisted(option))
                    || crate::probe::flatten_values(option)
                        .iter()
                        .any(|choice| choice == id)
            }
            Some("boolean") => value.is_boolean(),
            _ => true,
        }
    }

    fn snapshot(&mut self, options: &mut Value) {
        config_options(options);
        let Some(items) = options.as_array_mut() else {
            return;
        };
        self.has_snapshot = true;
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
            || crate::open_model::accepts_unlisted(res)
            || crate::open_model::accepts_unlisted(&res["models"]);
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
            let mut selector = json!({
                "configId":key, "category":key, "name":name, "type":"select",
                "currentValue":selected, "options":choices
            });
            // Keep the opt-in when projecting away the legacy models object.
            if key == "model" && self.unlisted_model {
                selector["_meta"] = json!({"acceptsUnlistedModelIds":true});
            }
            self.legacy.push(selector);
        }
        if !self.legacy.is_empty() {
            r.insert("configOptions".into(), self.merged());
        }
    }

    fn selected(&self, key: &str) -> Option<&str> {
        self.native
            .iter()
            .chain(&self.legacy)
            .find(|o| o["type"] == "select" && (o["configId"] == key || o["category"] == key))?
            ["currentValue"]
            .as_str()
    }

    fn set(&mut self, key: &str, value: &str) -> bool {
        // A peer can expose a config selector and still send v1 mode updates.
        let Some(option) = self
            .legacy
            .iter_mut()
            .chain(&mut self.native)
            .find(|o| o["type"] == "select" && (o["configId"] == key || o["category"] == key))
        else {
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

/// Add `/compact` unless the donor lists its own. No `input`: the donor would take text
/// after it as the next task.
fn offer_compaction(commands: &mut Value) -> bool {
    let Some(commands) = commands.as_array_mut() else {
        return false;
    };
    if commands.iter().any(|c| c["name"] == "compact") {
        return false;
    }
    commands.push(json!({"type":"command","name":"compact",
        "description":"Summarize the conversation to free up context"}));
    true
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

/// ACP uses unprefixed absolute paths in Git headers. Quote controls so
/// a filename cannot inject a new hunk or patch header.
fn patch_path(path: &str) -> String {
    if !path.contains(|c: char| c.is_ascii_control() || matches!(c, '"' | '\\')) {
        return path.to_owned();
    }
    let mut quoted = String::from("\"");
    for c in path.chars() {
        match c {
            '"' => quoted.push_str("\\\""),
            '\\' => quoted.push_str("\\\\"),
            '\n' => quoted.push_str("\\n"),
            '\t' => quoted.push_str("\\t"),
            '\r' => quoted.push_str("\\r"),
            c if c.is_ascii_control() => quoted.push_str(&format!("\\{:03o}", c as u8)),
            _ => quoted.push(c),
        }
    }
    quoted.push('"');
    quoted
}

/// Only the supplied snapshots describe the edit. A local file may already
/// have changed, and the agent's absolute path need not exist on this host.
fn tool_diffs(tool: &mut Value) {
    let Some(content) = tool.get_mut("content").and_then(Value::as_array_mut) else {
        return;
    };
    for item in content {
        if item["type"] != "diff" || item.get("changes").is_some() {
            continue;
        }
        let (Some(path), Some(new)) = (item["path"].as_str(), item["newText"].as_str()) else {
            continue;
        };
        let (operation, old) = match &item["oldText"] {
            Value::Null => ("add", ""),
            Value::String(text) => ("modify", text.as_str()),
            _ => continue,
        };
        let changes = json!([{"operation": operation, "path": path, "fileType": "text"}]);
        let name = patch_path(path);
        let diff = similar::TextDiff::configure()
            .timeout(Duration::from_millis(50))
            .diff_lines(old, new);
        let before = if operation == "add" {
            "/dev/null"
        } else {
            &name
        };
        let body = diff.unified_diff().header(before, &name).to_string();
        let fields = item.as_object_mut().expect("diff object");
        for key in ["path", "oldText", "newText"] {
            fields.remove(key);
        }
        fields.insert("changes".into(), changes);
        if !body.is_empty() {
            fields.insert(
                "patch".into(),
                json!({"format":"git_patch",
                "text":format!("diff --git {name} {name}\n{body}")}),
            );
        }
    }
}

/// v1 permission {toolCall, options} -> v2 {title, subject, options}.
fn permission(params: &mut Value) {
    let Some(p) = params.as_object_mut() else {
        return;
    };
    if let Some(mut tool) = p.remove("toolCall") {
        tool_diffs(&mut tool);
        p.entry("subject")
            .or_insert_with(|| json!({"type":"tool_call", "toolCall":tool}));
    }
    let title = p
        .get("subject")
        .and_then(|s| s.pointer("/toolCall/title"))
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

pub(super) fn to_frame(value: Value) -> Result<TransportFrame, Error> {
    let message: RawJsonRpcMessage =
        serde_json::from_value(value).map_err(|e| Error::internal_error().data(e.to_string()))?;
    Ok(TransportFrame::Single(message))
}

/// Run the synthesis between a v2 `client` and a v1 `agent` channel.
#[allow(clippy::too_many_arguments)] // mirrors the ingress spec set passed into synthesis
pub(crate) async fn run(
    client: Channel,
    agent: Channel,
    hooks: Option<tokio::sync::mpsc::UnboundedReceiver<HookRequest>>,
    session_stager: Option<SessionStager>,
    subagents: crate::Subagents,
    steering: bool,
    vendor_rpc: Option<crate::vendor::VendorRpcSpec>,
    wire_events: Option<crate::vendor::WireEventsSpec>,
    context_usage: Option<crate::vendor::ContextUsageSpec>,
    compaction: Option<crate::compaction::Compaction>,
) -> Result<(), Error> {
    let (commands, events) = compaction.map(|c| (c.commands, c.events)).unzip();
    let synth = Synth {
        compaction: commands,
        compaction_events: events,
        steering,
        subagents,
        session_stager,
        state_dir: Some(crate::state::state_dir().map_err(crate::acp_error)?),
        vendor_rpc,
        wire_events,
        context_usage,
        ..Synth::default()
    };
    pump(synth, client, agent, hooks).await
}

async fn pump(
    mut synth: Synth,
    mut client: Channel,
    mut agent: Channel,
    mut hooks: Option<tokio::sync::mpsc::UnboundedReceiver<HookRequest>>,
) -> Result<(), Error> {
    let mut compactions = synth.compaction_events.take();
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
    let from_agent = |synth: &mut Synth,
                      client: &Channel,
                      agent: &Channel,
                      frame: TransportFrame|
     -> Result<(), Error> {
        match to_value(&frame) {
            Some(v) => send(
                client,
                agent,
                synth.try_on_agent(v).map_err(crate::acp_error)?,
            ),
            None => {
                let _ = client.tx.unbounded_send(frame);
                Ok(())
            }
        }
    };
    let timeout_error =
        || crate::acp_error("same-turn steering native reply timed out after primary completion");
    loop {
        let deadline = synth.steering_deadline();
        let check_deadline = || {
            if deadline.is_some_and(|at| Instant::now() >= at) {
                Err(timeout_error())
            } else {
                Ok(())
            }
        };
        check_deadline()?;
        tokio::select! {
            _ = async {
                match deadline {
                    // no-poll: one-shot steering deadline; I/O events still wake this select immediately.
                    Some(at) => tokio::time::sleep_until(at).await,
                    None => std::future::pending::<()>().await,
                }
            } => return Err(timeout_error()),
            request=async {hooks.as_mut()?.recv().await}, if hooks.is_some()=>{
                let Some(request)=request else {hooks=None;continue};
                let (outcome,frames)=synth.hook(request.event);
                if let Some(reply)=request.reply {let _=reply.send(outcome);}
                send(&client,&agent,frames)?;
            }
            event = async { compactions.as_mut()?.recv().await }, if compactions.is_some() => {
                let Some(event) = event else { compactions = None; continue };
                send(&client, &agent, synth.on_compaction(event).map_err(crate::acp_error)?)?;
            }
            frame = client.rx.next() => {
                check_deadline()?;
                let Some(frame) = frame else {
                    break;
                };
                match to_value(&frame) {
                    Some(v) => {
                        if v["method"] == "session/prompt"
                            && let Some(id) = v.get("id")
                            && matches!(steering::steering_request(&v["params"]), Ok(Some(_)))
                            && synth.steering
                        {
                            // Do not overtake a native completion already queued on the stable
                            // channel. Bound this preferential drain so output cannot starve cancel.
                            use futures::channel::mpsc::TryRecvError;
                            let mut caught_up = false;
                            for _ in 0..STEERING_READY_FRAMES {
                                match agent.rx.try_recv() {
                                    Ok(frame) => from_agent(&mut synth, &client, &agent, frame)?,
                                    Err(TryRecvError::Empty) => { caught_up = true; break; }
                                    Err(TryRecvError::Closed) => break,
                                }
                            }
                            if !caught_up {
                                send(&client, &agent, vec![Out::Client(error(id.clone(), -32000, "Native progress unavailable for steering"))])?;
                                continue;
                            }
                        }
                        send(&client, &agent, synth.on_client(v))?;
                    }
                    None => { let _ = agent.tx.unbounded_send(frame); }
                }
            }
            frame = agent.rx.next() => {
                check_deadline()?;
                let Some(frame) = frame else { break };
                from_agent(&mut synth, &client, &agent, frame)?;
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

#[test]
fn vendor_title_requires_a_positive_acknowledgement() {
    let mut s = Synth::with_nonce("test");
    let init = |s: &mut Synth| {
        s.on_client(request(
            json!(1),
            "initialize",
            json!({"protocolVersion":2}),
        ));
        let out = s.on_agent(result(json!(1), json!({"protocolVersion":1})));
        let Out::Client(reply) = &out[0] else {
            panic!()
        };
        reply["result"]["capabilities"]["session"]["title"].clone()
    };
    assert_eq!(init(&mut s), Value::Null);
    s.vendor_rpc = Some(
        serde_json::from_value(json!({"rules":[{
            "method":"session/set_title","donor_method":"_v/rename","mapper":"title",
            "params":{"sessionId":"/sessionId","title":"/title"}
        }]}))
        .unwrap(),
    );
    assert_eq!(init(&mut s), json!({}));
    s.vendor_rpc.as_ref().unwrap().validate().unwrap();
    let rename = |s: &mut Synth, id: i64, title: &str| {
        let params = json!({"sessionId":"s","title":title});
        let out = s.on_client(request(json!(id), "session/set_title", params));
        let sent = json!({"sessionId":"s","title":title.trim()});
        assert!(matches!(&out[..], [Out::Agent(v)] if v == &request(json!(id), "_v/rename", sent)));
    };
    rename(&mut s, 2, "First");
    rename(&mut s, 3, "  Second  ");
    let out = s.on_agent(result(json!(3), json!({"success":true})));
    assert!(
        matches!(&out[..], [Out::Client(v)] if v == &result(json!(3), json!({"title":"Second"})))
    );
    let out = s.on_agent(result(json!(2), json!({"success":false})));
    assert!(matches!(&out[..], [Out::Client(v)] if v["error"]["code"] == -32603));
    rename(&mut s, 4, "Third");
    let out = s.on_agent(result(json!(4), json!({})));
    assert!(matches!(&out[..], [Out::Client(v)] if v["error"]["code"] == -32603));
    rename(&mut s, 5, "Fourth");
    let mut err = error(json!(5), -32600, "Invalid request");
    err["error"]["data"] = json!("session not found: s");
    let out = s.on_agent(err);
    assert!(matches!(&out[..], [Out::Client(v)] if v == &missing(json!(5), "s")));
    let out = s.on_client(request(
        json!(6),
        "session/set_title",
        json!({"sessionId":"s","title":"  "}),
    ));
    assert!(matches!(&out[..], [Out::Client(v)] if v["error"]["code"] == -32602));
}

#[test]
fn vendor_delete_and_options_contract() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = Synth::with_nonce("test");
    s.state_dir = Some(dir.path().to_path_buf());
    s.agent_name = "Vendor".into();
    let init = |s: &mut Synth| {
        s.on_client(request(
            json!(1),
            "initialize",
            json!({"protocolVersion":2}),
        ));
        let out = s.on_agent(result(
            json!(1),
            json!({"protocolVersion":1,"agentInfo":{"name":"Vendor","version":"2.0.25"}}),
        ));
        let Out::Client(reply) = &out[0] else {
            panic!()
        };
        reply["result"]["capabilities"]["session"].clone()
    };
    let before = init(&mut s);
    assert!(before.get("delete").is_none());

    s.vendor_rpc = Some(
        serde_json::from_value(json!({"rules":[
            {"method":"session/delete","donor_method":"_v/delete","mapper":"delete","params":{"sessionId":"/sessionId"}},
            {"method":"session/options","donor_method":"_v/models","mapper":"options"}
        ]}))
        .unwrap(),
    );
    s.vendor_rpc.as_ref().unwrap().validate().unwrap();
    let caps = init(&mut s);
    assert_eq!(caps["delete"], json!({}));
    assert_eq!(caps["options"], json!({}));

    s.on_client(request(json!(2), "session/new", json!({"cwd":"/w"})));
    let _ = s.on_agent(result(json!(2), json!({"sessionId":"s1"})));
    let saved_index = dir
        .path()
        .join("sessions")
        .join(format!("{}.json", session_key("s1")));
    let receipt = dir
        .path()
        .join("receipts")
        .join(digest(&json!(["Vendor", "s1"])));
    assert!(saved_index.exists());
    assert!(receipt.exists());

    let out = s.on_client(request(json!(3), "session/delete", json!({})));
    assert!(matches!(&out[..], [Out::Client(v)] if v["error"]["code"] == -32602));

    let out = s.on_client(request(
        json!(4),
        "session/delete",
        json!({"sessionId":"s1"}),
    ));
    assert!(
        matches!(&out[..], [Out::Agent(v)] if v == &request(json!(4), "_v/delete", json!({"sessionId":"s1"})))
    );
    let out = s.on_agent(result(json!(4), json!({"success":false})));
    assert!(matches!(&out[..], [Out::Client(v)] if v["error"]["code"] == -32603));
    assert!(s.sessions.contains_key("s1"));
    assert!(saved_index.exists());

    let out = s.on_client(request(
        json!(5),
        "session/delete",
        json!({"sessionId":"s1"}),
    ));
    assert!(
        matches!(&out[..], [Out::Agent(v)] if v == &request(json!(5), "_v/delete", json!({"sessionId":"s1"})))
    );
    let out = s.on_agent(result(json!(5), json!({"success":true})));
    assert!(matches!(&out[..], [Out::Client(v)] if v == &result(json!(5), json!({}))));
    assert!(!s.sessions.contains_key("s1"));
    assert!(!saved_index.exists());
    assert!(!receipt.exists());

    let _ = s.on_client(request(
        json!(6),
        "session/delete",
        json!({"sessionId":"missing"}),
    ));
    let mut err = error(json!(6), -32600, "Invalid request");
    err["error"]["data"] = json!("session not found: missing");
    let out = s.on_agent(err);
    assert!(matches!(&out[..], [Out::Client(v)] if v == &missing(json!(6), "missing")));

    let out = s.on_client(request(json!(7), "session/options", json!({})));
    assert!(matches!(&out[..], [Out::Agent(v)] if v == &request(json!(7), "_v/models", json!({}))));
    let out = s.on_agent(result(
        json!(7),
        json!({"result":{"currentModelId":"m1","availableModels":[{"modelId":"m1","name":"M1"}]}}),
    ));
    assert!(
        matches!(&out[..], [Out::Client(v)] if v["result"]["configOptions"][0]["currentValue"] == "m1")
    );
    assert!(s.sessions.is_empty());
}

#[cfg(test)]
mod tests;
