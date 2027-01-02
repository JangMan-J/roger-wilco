//! Keep local `open` stdio bound across process loss. Relaunch through the normal
//! endpoint so authentication, policy, hooks and protocol negotiation run again.
use crate::{
    Channel, Error, MaybeUndefined, RawJsonRpcError as RpcError, RawJsonRpcId as Id,
    RawJsonRpcMessage as Message,
    RawJsonRpcParams::Object,
    RawJsonRpcRequest as Request, RawJsonRpcResponse as Reply,
    TransportFrame::{self, Single},
    acp_error,
    catalog::TargetSpec,
    drive_endpoint, model_error, observation,
    records::Records,
};
use futures::StreamExt;
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};

type Params = Map<String, Value>;

#[derive(Default)]
struct Binding {
    setup: Params,
    needs_resume: bool,
    // Last successful setter per option, in application order.
    settings: Vec<(String, Request)>,
    active: Option<(String, Value)>,
    settled: HashMap<String, Value>,
    failed: HashSet<String>,
}

// Keep only setup and correlation data after dispatch, not prompt bodies.
enum Pending {
    Initialize(Request),
    Setup(Params),
    Close(String),
    Rewind(String),
    Prompt {
        sid: String,
        key: String,
        completed: bool,
    },
    Setting(String, String, Request),
    // The held request has not reached the agent. Each private setup step
    // borrows its ID until the last setter succeeds.
    Resume(String, Request, usize),
    Other,
}

#[derive(Default)]
struct State {
    initialize: Option<Request>,
    sessions: HashMap<String, Binding>,
    pending: HashMap<Id, Pending>,
    closing: bool,
    warned_mismatch: bool,
}

fn send(channel: &Channel, frame: impl Into<Message>) -> Result<(), Error> {
    channel
        .tx
        .unbounded_send(Single(frame.into()))
        .map_err(acp_error)
}

fn lost() -> RpcError {
    RpcError::new(
        -32099,
        "Agent disconnected; the previous request was not retried",
    )
}

fn reject(host: &Channel, id: Id, error: RpcError) -> Result<(), Error> {
    send(
        host,
        Reply::Error {
            id,
            error: Box::new(error),
        },
    )
}

impl State {
    fn resuming(&self, sid: &str) -> bool {
        self.pending
            .values()
            .any(|v| matches!(v, Pending::Resume(s, ..) if s == sid))
    }

    fn request(&mut self, host: &Channel, peer: &Channel, request: Request) -> Result<(), Error> {
        let id = request.id.clone();
        let method = request.method.as_ref();
        let empty = Params::new();
        let p = match &request.params {
            Some(Object(p)) => p,
            _ => &empty,
        };
        let sid = p
            .get("sessionId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        let key = p
            .get("idempotencyKey")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if let Some(binding) = self.sessions.get(sid) {
            if method == "session/prompt" && binding.failed.contains(key) {
                return reject(host, id, lost());
            }
            if method == "session/prompt"
                && !key.is_empty()
                && let Some(receipt) = binding.settled.get(key)
            {
                return send(host, Message::response(id, Ok(receipt.clone())));
            }
            if binding.needs_resume
                && !matches!(
                    method,
                    "session/resume"
                        | "session/load"
                        | "session/close"
                        | "session/delete"
                        | "session/status"
                        | "session/options"
                        | "session/set_title"
                        | "session/archive"
                        | "session/unarchive"
                        | "session/fork"
                )
            {
                if self.resuming(sid) {
                    return reject(host, id, RpcError::new(-32099, "Session is resuming"));
                }
                let resume = Request {
                    id: id.clone(),
                    method: "session/resume".into(),
                    params: Some(Object(binding.setup.clone())),
                };
                self.pending
                    .insert(id, Pending::Resume(sid.to_owned(), request, 0));
                return send(peer, resume);
            }
        }
        let pending = match method {
            "initialize" => Pending::Initialize(request.clone()),
            "session/new" | "session/resume" | "session/load" => Pending::Setup(p.clone()),
            "session/fork" => {
                // A fork binds the returned identity, not the source or its cut.
                let mut setup = p.clone();
                setup.remove("sessionId");
                setup.remove("cursorId");
                Pending::Setup(setup)
            }
            "session/close" | "session/delete" | "session/archive" => Pending::Close(sid.into()),
            "session/rewind" => Pending::Rewind(sid.into()),
            "session/set_config_option" | "session/set_mode" | "session/set_model" => {
                let option = match method {
                    "session/set_mode" => "mode",
                    "session/set_model" => "model",
                    _ => p
                        .get("configId")
                        .and_then(Value::as_str)
                        .unwrap_or_default(),
                };
                Pending::Setting(sid.into(), option.into(), request.clone())
            }
            "session/prompt" => Pending::Prompt {
                sid: sid.into(),
                key: key.into(),
                completed: false,
            },
            _ => Pending::Other,
        };
        self.pending.insert(id, pending);
        send(peer, request)
    }

    fn reply(
        &mut self,
        host: &Channel,
        peer: &Channel,
        target: &TargetSpec,
        mut reply: Reply,
    ) -> Result<(), Error> {
        if let Some(pending) = self.pending.remove(reply.id()) {
            if matches!(
                pending,
                Pending::Prompt { .. } | Pending::Setup(_) | Pending::Resume(..)
            ) && let Reply::Error { error, .. } = &mut reply
                && !target
                    .worker_stopped
                    .as_ref()
                    .is_some_and(|rule| rule.code == error.code && rule.message == error.message)
            {
                model_error::rejection(&target.harness_label, error);
            }
            match (pending, &reply) {
                (Pending::Initialize(request), Reply::Result { result, .. })
                    if result["protocolVersion"] == 2 =>
                {
                    self.initialize = Some(request);
                }
                (Pending::Setup(mut setup), Reply::Result { result, .. }) => {
                    if let Some(sid) = result
                        .get("sessionId")
                        .or_else(|| setup.get("sessionId"))
                        .and_then(Value::as_str)
                        .map(str::to_owned)
                    {
                        setup.remove("replayFrom");
                        setup.insert("sessionId".into(), json!(sid));
                        let binding = self.sessions.entry(sid).or_default();
                        binding.setup = setup;
                        binding.settings.clear();
                        binding.needs_resume = false;
                    }
                }
                (Pending::Close(sid), Reply::Result { .. }) => {
                    self.sessions.remove(&sid);
                }
                (Pending::Rewind(sid), Reply::Result { .. }) => {
                    if let Some(binding) = self.sessions.get_mut(&sid) {
                        binding.settled.clear();
                    }
                }
                (Pending::Setting(sid, option, request), Reply::Result { .. }) => {
                    if let Some(binding) = self.sessions.get_mut(&sid) {
                        binding.settings.retain(|(key, _)| key != &option);
                        binding.settings.push((option, request));
                    }
                }
                (Pending::Resume(sid, request, next), reply) => {
                    // Refusal ends this binding. Deliver the error before EOF so
                    // the client can decide how to restore its own history.
                    let Reply::Result { result, .. } = reply else {
                        self.closing = true;
                        return send(host, reply.clone());
                    };
                    let Some(binding) = self.sessions.get_mut(&sid).filter(|_| {
                        result.is_object() && result.get("sessionId").is_none_or(|id| id == &sid)
                    }) else {
                        self.closing = true;
                        return reject(
                            host,
                            request.id,
                            RpcError::new(-32099, "Session not restored"),
                        );
                    };
                    if let Some((_, setter)) = binding.settings.get(next) {
                        let mut setter = setter.clone();
                        setter.id = request.id.clone();
                        self.pending
                            .insert(request.id.clone(), Pending::Resume(sid, request, next + 1));
                        return send(peer, setter);
                    }
                    binding.needs_resume = false;
                    return self.request(host, peer, request);
                }
                (
                    Pending::Prompt {
                        sid,
                        key,
                        completed,
                    },
                    reply,
                ) => {
                    if let Some(binding) = self.sessions.get_mut(&sid) {
                        match reply {
                            Reply::Result { result, .. } => {
                                if completed {
                                    if !key.is_empty() {
                                        binding.settled.insert(key, result.clone());
                                    }
                                } else {
                                    binding.active = Some((key, result.clone()));
                                }
                            }
                            Reply::Error { error, .. }
                                if let Some(rule) = target.worker_stopped.as_ref()
                                    && rule.code == error.code
                                    && matches!(&error.data, MaybeUndefined::Value(data) if data["sessionId"] == sid) =>
                            {
                                if rule.message == error.message {
                                    binding.needs_resume = true;
                                    if !key.is_empty() {
                                        binding.failed.insert(key);
                                    }
                                } else if !self.warned_mismatch {
                                    self.warned_mismatch = true;
                                    eprintln!(
                                        "warning: target {:?}: worker_stopped message mismatch for code {}; not resuming",
                                        target.id, error.code
                                    );
                                }
                            }
                            _ => {}
                        }
                    }
                }
                _ => {}
            }
        }
        send(host, reply)
    }

    fn forward_event(
        &mut self,
        host: &Channel,
        label: &str,
        mut frame: TransportFrame,
    ) -> Result<(), Error> {
        if let Single(Message::Notification(note)) = &mut frame
            && let Some(Object(p)) = &mut note.params
            && let Some(sid) = p.get("sessionId").and_then(Value::as_str)
        {
            match note.method.as_ref() {
                "session/close" | "session/delete" => {
                    self.sessions.remove(sid);
                }
                "session/update"
                    if p.get("update")
                        .is_some_and(|u| u["sessionUpdate"] == "session_rewound") =>
                {
                    if let Some(binding) = self.sessions.get_mut(sid) {
                        binding.settled.clear();
                    }
                }
                "session/update"
                    if let Some(update) = p.get("update")
                        && update["sessionUpdate"] == "state_update"
                        // vocab-allow: ACP state_update wire value
                        && update["state"] == "idle" =>
                {
                    // The snapshot from a private resume is not a completion of the held prompt.
                    if self.resuming(sid) {
                        return Ok(());
                    }
                    if let Some(binding) = self.sessions.get_mut(sid)
                        && let Some((key, receipt)) = binding.active.take()
                        && !key.is_empty()
                    {
                        binding.settled.insert(key, receipt);
                    }
                    // The last update may precede the insertion receipt on the wire.
                    for pending in self.pending.values_mut() {
                        if let Pending::Prompt {
                            sid: other,
                            completed,
                            ..
                        } = pending
                            && other == sid
                        {
                            *completed = true;
                        }
                    }
                    if update["stopReason"] == "error" {
                        model_error::terminal(label, p.get_mut("update").expect("matched state"));
                    }
                }
                _ => {}
            }
        }
        host.tx.unbounded_send(frame).map_err(acp_error)
    }

    fn disconnected(&mut self, host: &Channel) -> Result<(), Error> {
        for (id, pending) in self.pending.drain() {
            if let Pending::Prompt { sid, key, .. } = pending
                && !key.is_empty()
                && let Some(binding) = self.sessions.get_mut(&sid)
            {
                binding.failed.insert(key);
            }
            reject(host, id, lost())?;
        }
        for (sid, binding) in &mut self.sessions {
            binding.needs_resume = true;
            if let Some((key, _)) = binding.active.take() {
                if !key.is_empty() {
                    binding.failed.insert(key);
                }
                // vocab-allow: ACP state_update wire value
                let state = json!({"sessionUpdate": "state_update", "state": "idle", "stopReason": "error", "error": lost()});
                host.tx
                    .unbounded_send(observation::update(sid, state))
                    .map_err(acp_error)?;
            }
        }
        Ok(())
    }
}

fn session_update(frame: &TransportFrame) -> Option<(&str, &Value)> {
    let Single(Message::Notification(note)) = frame else {
        return None;
    };
    let Some(Object(p)) = &note.params else {
        return None;
    };
    if note.method.as_ref() != "session/update" {
        return None;
    }
    Some((p.get("sessionId")?.as_str()?, p.get("update")?))
}

fn repeats_error(held: &TransportFrame, next: Option<&TransportFrame>) -> bool {
    let Some((sid, chunk)) = session_update(held) else {
        return false;
    };
    let Some((other, state)) = next.and_then(session_update) else {
        return false;
    };
    sid == other && state["sessionUpdate"] == "state_update"
        // vocab-allow: ACP state_update wire value
        && state["state"] == "idle" && state["stopReason"] == "error"
        && chunk["content"]["text"].as_str().and_then(|s| s.strip_suffix("\n\n"))
            == state["error"]["message"].as_str()
}

pub(super) async fn open<F: Future<Output = Result<(), Error>>>(
    target: &TargetSpec,
    records: &Records,
    start: impl Fn(Channel) -> F,
) -> Result<(), Error> {
    let (host, driver) = records.stdio();
    drive_endpoint(driver, crate::acp::run(host, |mut host| async move {
        let mut state = State::default();
        let mut first = None;
        loop {
            let (peer, endpoint) = Channel::duplex();
            // Keep the full launch and protocol future off the reconnect
            // loop's stack; it includes both adaptive and pinned transports.
            let run = Box::pin(start(endpoint));
            let pump = async {
                let mut peer = peer;
                // A replacement starts only on new input. No client request has
                // reached it yet, so the original initialize ID is private here.
                if let Some(init) = &state.initialize {
                    send(&peer, init.clone())?;
                    loop {
                        let Some(frame) = peer.rx.next().await else { return Err(acp_error("Agent closed during reinitialization")) };
                        match frame {
                            Single(Message::Response(Reply::Result { id, result })) if id == init.id && result["protocolVersion"] == 2 => break,
                            Single(Message::Response(_)) => return Err(acp_error("Agent rejected reinitialization")),
                            other => host.tx.unbounded_send(other).map_err(acp_error)?,
                        }
                    }
                }
                let mut reading = true;
                let mut paragraph = None;
                loop {
                    tokio::select! {
                        biased;
                        frame = peer.rx.next() => {
                            if let Some(held) = paragraph.take()
                                && !repeats_error(&held, frame.as_ref())
                            {
                                host.tx.unbounded_send(held).map_err(acp_error)?;
                            }
                            match frame {
                                None => return Ok::<_, Error>(reading),
                                Some(Single(Message::Response(reply))) => {
                                    state.reply(&host, &peer, target, reply)?;
                                    if state.closing { return Ok(false); }
                                }
                                Some(frame) if session_update(&frame).is_some_and(|(_, u)| model_error::echo_candidate(u)) => {
                                    paragraph = Some(frame);
                                }
                                Some(frame) => state.forward_event(&host, &target.harness_label, frame)?,
                            }
                        },
                        frame = async { if first.is_some() { first.take() } else { host.rx.next().await } }, if reading => match frame {
                            None => { reading = false; peer.tx.close_channel(); }
                            Some(Single(Message::Request(request))) => state.request(&host, &peer, request)?,
                            Some(frame) => peer.tx.unbounded_send(frame).map_err(acp_error)?,
                        }
                    }
                }
            };
            let (result, reading) = tokio::join!(run, pump);
            if !reading? || state.initialize.is_none() || state.sessions.is_empty() { return result; }
            state.disconnected(&host)?;
            // Notifications and replies belong to the dead process. A late
            // cancellation must not start another process or cancel new work.
            loop {
                match host.rx.next().await {
                    Some(frame @ Single(Message::Request(_))) => { first = Some(frame); break; }
                    Some(_) => continue,
                    None => return Ok(()),
                }
            }
        }
    })).await
}
