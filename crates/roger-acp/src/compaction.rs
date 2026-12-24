//! A donor's own compaction, seen and asked for on its loopback server.
//!
//! One server stream per session, pushed by the donor; nothing is polled. A compaction the
//! donor starts by itself shows as its hook staying active, and either kind ends with a
//! checkpoint step. The donor's names and paths are the target's `sidecar_rpc.compaction`.
use crate::sidecar::SidecarClient;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
    time::Duration,
};
use tokio::{
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    time::Instant,
};

/// How long a requested compaction may take to show as running.
const START: Duration = Duration::from_secs(15);
/// How long a cancelled one may take to show as stopped.
const STOP: Duration = Duration::from_secs(5);

fn default_hook_ms() -> u64 {
    500
}

/// Field names and JSON pointers of the donor's server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CompactionSpec {
    pub stream_path: String,
    pub send_path: String,
    pub cancel_path: String,
    pub metadata_path: String,
    /// The session id in send and cancel requests.
    pub session_field: String,
    /// The session id in stream and metadata requests.
    pub stream_session_field: String,
    pub subscriber_field: String,
    /// A file only the session's own server holds open, to tell several apart.
    pub session_file: String,
    /// The request that asks for a compaction, without the session id.
    pub send_body: Map<String, Value>,
    pub steps_count_pointer: String,
    /// The donor's hook that compacts, and how long it takes when it has nothing to do at most.
    pub hook: String,
    #[serde(default = "default_hook_ms")]
    pub hook_ms: u64,
    pub checkpoint: String,
    pub done: String,
    pub running: String,
    pub canceling: String,
    pub idle: String,
    pub frame: FramePointers,
    pub step: StepPointers,
}

/// Where a stream message holds what is read from it, from `update` on.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct FramePointers {
    pub update: String,
    pub hook: String,
    pub status: String,
    pub error: String,
    pub steps: String,
    pub indices: String,
    pub after: String,
    pub after_estimated: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepPointers {
    #[serde(rename = "type")]
    pub kind: String,
    pub status: String,
    pub summary: String,
    pub first: String,
    pub last: String,
    pub input: String,
    pub cached: String,
    pub output: String,
}

impl CompactionSpec {
    pub fn validate(&self) -> Result<(), String> {
        let paths = [
            &self.stream_path,
            &self.send_path,
            &self.cancel_path,
            &self.metadata_path,
        ];
        if paths.iter().any(|p| !p.starts_with('/')) {
            return Err("sidecar_rpc.compaction paths must start with '/'".into());
        }
        let names = [
            &self.session_field,
            &self.stream_session_field,
            &self.subscriber_field,
            &self.hook,
            &self.checkpoint,
        ];
        if names.iter().any(|n| n.trim().is_empty()) {
            return Err("sidecar_rpc.compaction names cannot be empty".into());
        }
        Ok(())
    }
}

pub(crate) enum Command {
    Watch(String),
    Unwatch(String),
    Compact(String),
    Cancel(String),
}

pub(crate) enum Event {
    /// The session's stream is open: `/compact` can be offered.
    Ready(String),
    /// A `session/update` body.
    Update(String, Value),
    /// A requested compaction is over, with the prompt's stop reason.
    Done(String, &'static str),
}

pub(crate) struct Compaction {
    pub commands: UnboundedSender<Command>,
    pub events: UnboundedReceiver<Event>,
}

/// `None` for a target that declares no compaction.
pub(crate) fn start(client: Arc<SidecarClient>) -> Option<Compaction> {
    let spec = Arc::new(client.compaction()?.clone());
    let (commands, mut wanted) = unbounded_channel();
    let (report, events) = unbounded_channel();
    tokio::spawn(async move {
        let mut sessions: HashMap<String, UnboundedSender<Command>> = HashMap::new();
        while let Some(command) = wanted.recv().await {
            let sid = match &command {
                Command::Unwatch(sid) => {
                    // Its task ends when the last sender is gone.
                    sessions.remove(sid);
                    continue;
                }
                Command::Watch(sid) | Command::Compact(sid) | Command::Cancel(sid) => sid.clone(),
            };
            let session = sessions.entry(sid.clone()).or_insert_with(|| {
                let (tx, rx) = unbounded_channel();
                let watch = Watch::new(client.clone(), spec.clone(), report.clone(), sid);
                tokio::spawn(watch.run(rx));
                tx
            });
            let _ = session.send(command);
        }
    });
    Some(Compaction { commands, events })
}

struct Open {
    id: String,
    /// The host asked for it with `/compact`, so its prompt ends with it.
    requested: bool,
    running: bool,
    cancelled: bool,
    error: Option<String>,
    began: Instant,
    deadline: Option<Instant>,
}

struct Watch {
    client: Arc<SidecarClient>,
    spec: Arc<CompactionSpec>,
    report: UnboundedSender<Event>,
    sid: String,
    port: Option<u16>,
    stream: Option<UnboundedReceiver<Value>>,
    /// Checkpoint step indices already reported or older than this watch.
    seen: HashSet<u64>,
    snapshot_read: bool,
    /// The hook is active: when it started, and when that means it is compacting.
    hook: Option<(Instant, Instant)>,
    after: Option<u64>,
    open: Option<Open>,
    /// Given up on after an unconfirmed cancel; a late checkpoint still belongs to it.
    given_up: Option<String>,
}

fn number(v: Option<&Value>) -> Option<u64> {
    v.and_then(|v| v.as_u64().or_else(|| v.as_str()?.parse().ok()))
}

fn tokens(n: u64) -> String {
    if n < 1000 {
        n.to_string()
    } else {
        let tenths = (n + 50) / 100;
        format!("{}.{}k", tenths / 10, tenths % 10)
    }
}

impl Watch {
    fn new(
        client: Arc<SidecarClient>,
        spec: Arc<CompactionSpec>,
        report: UnboundedSender<Event>,
        sid: String,
    ) -> Self {
        Self {
            client,
            spec,
            report,
            sid,
            port: None,
            stream: None,
            seen: HashSet::new(),
            snapshot_read: false,
            hook: None,
            after: None,
            open: None,
            given_up: None,
        }
    }

    async fn run(mut self, mut commands: UnboundedReceiver<Command>) {
        loop {
            let deadline = match &self.open {
                Some(open) => open.deadline,
                None => self.hook.map(|(_, at)| at),
            };
            tokio::select! {
                biased;
                frame = async { self.stream.as_mut()?.recv().await }, if self.stream.is_some() => {
                    match frame {
                        Some(frame) => self.frame(&frame),
                        None => self.lost(),
                    }
                }
                command = commands.recv() => match command {
                    Some(Command::Watch(_)) => {
                        let _ = self.connect().await;
                    }
                    Some(Command::Compact(_)) => self.request().await,
                    Some(Command::Cancel(_)) => self.cancel().await,
                    Some(Command::Unwatch(_)) | None => return,
                },
                _ = async {
                    match deadline {
                        // no-poll: one-shot deadline; stream and command events wake this select.
                        Some(at) => tokio::time::sleep_until(at).await,
                        None => std::future::pending().await,
                    }
                } => self.expired(),
            }
        }
    }

    async fn connect(&mut self) -> Result<u16, String> {
        if let (Some(port), Some(_)) = (self.port, &self.stream) {
            return Ok(port);
        }
        let file = self.spec.session_file.replace("{session_id}", &self.sid);
        let payload = json!({
            &self.spec.stream_session_field: self.sid,
            &self.spec.subscriber_field: uuid::Uuid::now_v7().to_string(),
        });
        let mut failed = "the donor has no server listening".to_owned();
        for port in self.client.owner_ports(&file) {
            match self
                .client
                .stream_port(port, &self.spec.stream_path, &payload)
                .await
            {
                Ok(stream) => {
                    self.port = Some(port);
                    self.stream = Some(stream);
                    self.snapshot_read = false;
                    let _ = self.report.send(Event::Ready(self.sid.clone()));
                    return Ok(port);
                }
                Err(error) => failed = error,
            }
        }
        Err(failed)
    }

    async fn call(&self, port: u16, path: &str, payload: &Value) -> Result<Value, String> {
        let (status, reply) = self.client.post_to_port(port, path, payload).await?;
        if (200..300).contains(&status) {
            return Ok(reply);
        }
        Err(reply["message"]
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| format!("the donor's server answered HTTP {status}")))
    }

    fn update(&self, body: Value) {
        let _ = self.report.send(Event::Update(self.sid.clone(), body));
    }

    fn notice(&self, title: String) {
        self.update(json!({"sessionUpdate":"notice","severity":"info","title":title}));
    }

    fn begin(&mut self, requested: bool, began: Instant) {
        let id = match self.given_up.take() {
            Some(id) => id,
            None => format!("compact-{}", uuid::Uuid::now_v7()),
        };
        self.update(
            json!({"sessionUpdate":"compaction_update","compactionId":id,"status":"in_progress"}),
        );
        self.open = Some(Open {
            id,
            requested,
            // One the donor started is known by its hook, seen while it ran.
            running: !requested,
            cancelled: false,
            error: None,
            began,
            deadline: requested.then(|| Instant::now() + START),
        });
    }

    /// Report a compaction's last status, and finish the prompt that asked for it.
    fn end(&mut self, status: &str, extra: Value) {
        self.hook = None;
        let Some(open) = self.open.take() else {
            return;
        };
        let mut body =
            json!({"sessionUpdate":"compaction_update","compactionId":open.id,"status":status});
        if let Value::Object(extra) = extra {
            for (key, value) in extra {
                body[key] = value;
            }
        }
        self.update(body);
        if open.requested {
            let stop = if status == "cancelled" {
                "cancelled"
            } else {
                "end_turn"
            };
            let _ = self.report.send(Event::Done(self.sid.clone(), stop));
        }
    }

    fn fail(&mut self, why: &str) {
        let error = self.open.as_ref().and_then(|open| open.error.clone());
        self.end(
            "failed",
            json!({"error": error.unwrap_or_else(|| why.to_owned())}),
        );
    }

    async fn request(&mut self) {
        // One the donor started by itself now answers this prompt.
        if let Some(open) = &mut self.open {
            open.requested = true;
            return;
        }
        let asked = async {
            let port = self.connect().await?;
            let about = json!({ &self.spec.stream_session_field: self.sid });
            let metadata = self.call(port, &self.spec.metadata_path, &about).await?;
            let steps = number(metadata.pointer(&self.spec.steps_count_pointer));
            Ok::<_, String>((port, steps.unwrap_or(0)))
        }
        .await;
        let port = match asked {
            Ok((port, 1..)) => port,
            Ok((_, 0)) => {
                self.notice("Nothing to compact yet.".into());
                let _ = self.report.send(Event::Done(self.sid.clone(), "end_turn"));
                return;
            }
            Err(error) => {
                self.begin(true, Instant::now());
                return self.end("failed", json!({ "error": error }));
            }
        };
        self.begin(true, Instant::now());
        let mut body = self.spec.send_body.clone();
        body.insert(self.spec.session_field.clone(), json!(self.sid));
        if let Err(error) = self
            .call(port, &self.spec.send_path, &Value::Object(body))
            .await
        {
            self.end("failed", json!({ "error": error }));
        }
    }

    async fn cancel(&mut self) {
        let (Some(_), Some(port)) = (&self.open, self.port) else {
            return;
        };
        let body = json!({ &self.spec.session_field: self.sid });
        match self.call(port, &self.spec.cancel_path, &body).await {
            Ok(_) => {
                if let Some(open) = &mut self.open {
                    open.cancelled = true;
                    open.deadline = Some(Instant::now() + STOP);
                }
            }
            // Refused: it goes on, and the stream ends it.
            Err(error) => self.update(json!({"sessionUpdate":"notice","severity":"warning",
                "title":format!("The donor did not cancel the compaction: {error}")})),
        }
    }

    fn frame(&mut self, message: &Value) {
        let spec = self.spec.clone();
        let Some(update) = message.pointer(&spec.frame.update) else {
            return;
        };
        let at = |pointer: &str| update.pointer(pointer);
        let status = at(&spec.frame.status).and_then(Value::as_str);
        let hook = at(&spec.frame.hook).and_then(Value::as_str);
        let empty = Vec::new();
        let steps = at(&spec.frame.steps)
            .and_then(Value::as_array)
            .unwrap_or(&empty);
        let indices = at(&spec.frame.indices)
            .and_then(Value::as_array)
            .unwrap_or(&empty);
        let checkpoint = |step: &Value| {
            step.pointer(&spec.step.kind).and_then(Value::as_str) == Some(&spec.checkpoint)
        };
        let done = |step: &Value| {
            checkpoint(step)
                && step.pointer(&spec.step.status).and_then(Value::as_str) == Some(&spec.done)
        };
        // The first message is the session as it stands: what it holds is old news.
        if !std::mem::replace(&mut self.snapshot_read, true) {
            for (index, step) in indices.iter().zip(steps) {
                if done(step)
                    && let Some(index) = index.as_u64()
                {
                    self.seen.insert(index);
                }
            }
            return;
        }
        if at(&spec.frame.after_estimated).and_then(Value::as_bool) == Some(true) {
            self.after = number(at(&spec.frame.after));
        }
        for (index, step) in indices.iter().zip(steps) {
            if done(step)
                && let Some(index) = index.as_u64()
                && self.seen.insert(index)
            {
                self.completed(step);
            }
        }
        if hook == Some(spec.hook.as_str()) {
            let now = Instant::now();
            self.hook
                .get_or_insert((now, now + Duration::from_millis(spec.hook_ms)));
        } else if self.open.is_none() {
            self.hook = None;
        }
        let Some(open) = &mut self.open else {
            return;
        };
        if let Some(error) = at(&spec.frame.error).and_then(Value::as_str) {
            open.error = Some(error.to_owned());
        }
        if status == Some(&spec.running) {
            open.running = true;
            if !open.cancelled {
                open.deadline = None;
            }
        }
        open.cancelled |= status == Some(&spec.canceling);
        let idle = status == Some(&spec.idle);
        // Asked for, the request's own step and hooks come first; only going idle
        // ends it. Started by the donor, anything after its hook means it is over.
        let moved_on = idle
            || (!open.requested
                && (hook.is_some_and(|h| h != spec.hook)
                    || steps.iter().any(|step| !checkpoint(step))));
        if open.cancelled {
            if idle {
                self.end("cancelled", Value::Null);
            }
        } else if open.running && moved_on {
            self.fail("the donor ended without a checkpoint");
        }
    }

    fn completed(&mut self, step: &Value) {
        let spec = self.spec.clone();
        let read = |pointer: &str| number(step.pointer(pointer));
        if self.open.is_none() {
            // Quicker than the hook's deadline.
            let began = self.hook.map_or_else(Instant::now, |(began, _)| began);
            self.begin(false, began);
        }
        let Some(began) = self.open.as_ref().map(|open| open.began) else {
            return;
        };
        let mut parts = Vec::new();
        let steps = read(&spec.step.last)
            .unwrap_or(0)
            .saturating_sub(read(&spec.step.first).unwrap_or(0));
        if steps > 0 {
            let s = if steps == 1 { "" } else { "s" };
            parts.push(format!("{steps} step{s} summarized"));
        }
        let before = read(&spec.step.input).unwrap_or(0) + read(&spec.step.cached).unwrap_or(0);
        let summary = read(&spec.step.output);
        match (before, self.after.take(), summary) {
            (1.., Some(after), Some(summary)) => parts.push(format!(
                "context {} → ~{} ({} summary)",
                tokens(before),
                tokens(after),
                tokens(summary)
            )),
            (1.., Some(after), None) => {
                parts.push(format!("context {} → ~{}", tokens(before), tokens(after)))
            }
            (_, _, Some(summary)) => parts.push(format!("{}-token summary", tokens(summary))),
            _ => {}
        }
        parts.push(format!("took {}s", began.elapsed().as_secs()));
        let extra = match step.pointer(&spec.step.summary).and_then(Value::as_str) {
            Some(text) => json!({"summary":[{"type":"text","text":text}]}),
            None => Value::Null,
        };
        let requested = self.open.as_ref().is_some_and(|open| open.requested);
        // The line goes out before a requested prompt is finished.
        if let Some(open) = &mut self.open {
            open.requested = false;
        }
        self.end("completed", extra);
        self.notice(parts.join(" · "));
        if requested {
            let _ = self.report.send(Event::Done(self.sid.clone(), "end_turn"));
        }
    }

    fn expired(&mut self) {
        match &self.open {
            Some(open) if open.cancelled => {
                self.given_up = Some(open.id.clone());
                self.fail("the donor did not confirm the cancel");
            }
            Some(_) => self.fail("the donor did not start compacting"),
            None => {
                if let Some((began, _)) = self.hook {
                    self.begin(false, began);
                }
            }
        }
    }

    fn lost(&mut self) {
        self.stream = None;
        self.port = None;
        self.hook = None;
        self.fail("the donor's server closed the stream");
    }
}
