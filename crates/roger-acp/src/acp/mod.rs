//! One ACP connection. Ingestion owns native exchanges (including old ACP);
//! the host sees SDK v2 requests, notifications and method-correlated results.
//! Both sides may concurrently own the same JSON-RPC ID.
mod account;
mod adapter;
mod reverse;
mod work;

pub(super) use adapter::{
    Adapter, cancel, error, missing, notification, receipt, replay_complete, request, result,
    update, user,
};
use agent_client_protocol::v2::schema::Error as Failure;
use agent_client_protocol::{
    Channel, Error, RawJsonRpcId as Id, RawJsonRpcMessage as Message, RawJsonRpcParams as Params,
    RawJsonRpcRequest as Request, RawJsonRpcResponse as Reply,
    TransportFrame::{self, Malformed, Single},
    schema::ProtocolVersion,
    v2::schema::*,
};
use futures::StreamExt;
pub(super) use reverse::{cancelled, permission};
use serde_json::{Value, json};
use std::collections::{HashMap, HashSet, VecDeque};

#[derive(Default)]
struct Connection {
    v2: bool,
    initialized: bool,
    used: bool,
    host_closed: bool,
    direct_adapter: bool,
    account: account::Account,
    work: work::Work,
    // Retain even extension requests: an elicitation may refer to one.
    calls: HashMap<Id, Call>,
    pipelined: VecDeque<TransportFrame>,
    early_updates: Vec<(SessionId, TransportFrame)>,
    reverse: reverse::Reverse,
    receipts: HashMap<(SessionId, IdempotencyKey), PromptResponse>,
}

#[derive(Default)]
struct Call {
    initializing: bool,
    init_rewind: bool,
    request: Option<ClientRequest>,
    retries: Vec<Id>,
    after_cancel: Vec<Request>,
    sealed: bool,
    cancelled: HashSet<Id>,
}

impl Call {
    fn opens_session(&self) -> bool {
        matches!(
            self.request,
            Some(ClientRequest::NewSessionRequest(_) | ClientRequest::ForkSessionRequest(_))
        )
    }
}

fn params(input: &Option<Params>) -> Value {
    input
        .clone()
        .map(Params::into_value)
        .unwrap_or_else(|| json!({}))
}

fn is_response_only(raw: &str) -> bool {
    serde_json::from_str::<Value>(raw).is_ok_and(|value| {
        value.as_object().is_some_and(|object| {
            !object.contains_key("method")
                && (object.contains_key("result") || object.contains_key("error"))
        })
    })
}

// SDK readers intentionally tolerate and skip unknown fields, explicit nulls
// and some malformed nested entries. Retain the wire spelling when the typed
// representation alone would have lost information (including vendor fields).
fn encode(typed: &impl serde::Serialize, original: Value) -> Value {
    fn retain(output: &mut Value, input: Value) {
        match (output, input) {
            (Value::Object(fields), Value::Object(raw)) => {
                // Omission matters for capabilities and patches. Don't emit
                // deserializer defaults for fields that were not on the wire.
                fields.retain(|k, _| raw.contains_key(k));
                for (name, value) in raw {
                    if let Some(field) = fields.get_mut(&name) {
                        if *field != value {
                            retain(field, value);
                        }
                    } else {
                        fields.insert(name, value);
                    }
                }
            }
            (Value::Array(items), Value::Array(raw)) if items.len() == raw.len() => {
                for (item, value) in items.iter_mut().zip(raw) {
                    if *item != value {
                        retain(item, value);
                    }
                }
            }
            // SDK VecSkipError can remove compatibility entries. Indices then no
            // longer identify the same items. Keep the entire original sequence.
            (out, raw @ Value::Array(_)) => *out = raw,
            (out, Value::Null) => *out = Value::Null,
            _ => {}
        }
    }
    let mut output = json!(typed);
    if output != original {
        retain(&mut output, original);
    }
    output
}

fn send(to: &Channel, frame: impl Into<Message>) -> Result<(), Error> {
    to.tx
        .unbounded_send(Single(frame.into()))
        .map_err(crate::acp_error)
}

fn reject(to: &Channel, id: Id, reason: Failure) -> Result<(), Error> {
    send(to, failure(id, reason))
}

fn failure(id: Id, reason: Failure) -> Reply {
    Reply::Error {
        id,
        error: Box::new(Error::from(reason).into()),
    }
}

fn proxy(method: &str) -> bool {
    matches!(method, "proxy/initialize" | "proxy/successor")
}

fn valid(id: &Id) -> bool {
    match id {
        Id::Null => false,
        Id::Number(n) => n.unsigned_abs() < (1 << 53),
        Id::Str(_) => true,
    }
}

fn key(request: &ClientRequest) -> Option<(SessionId, IdempotencyKey)> {
    let ClientRequest::PromptRequest(prompt) = request else {
        return None;
    };
    Some((prompt.session_id.clone(), prompt.idempotency_key.clone()?))
}

fn decode_compat_request(method: &str, input: &Value) -> Option<ClientRequest> {
    let obj = input.as_object()?;
    match method {
        "session/new" => {
            if obj.get("cwd").is_some_and(|v| !v.is_string())
                || obj.get("mcpServers").is_some_and(|v| !v.is_array())
            {
                return None;
            }
            let cwd = obj.get("cwd").and_then(Value::as_str).unwrap_or("/");
            ClientRequest::from_method_and_params(method, &json!({"cwd": cwd, "mcpServers": []}))
                .ok()
        }
        "session/resume" => {
            let sid = obj
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())?;
            if obj.get("cwd").is_some_and(|v| !v.is_string())
                || obj.get("mcpServers").is_some_and(|v| !v.is_array())
            {
                return None;
            }
            let cwd = obj.get("cwd").and_then(Value::as_str).unwrap_or("/");
            let mut minimal = json!({"sessionId": sid, "cwd": cwd, "mcpServers": []});
            if let Some(replay) = obj.get("replayFrom") {
                minimal["replayFrom"] = replay.clone();
            }
            ClientRequest::from_method_and_params(method, &minimal).ok()
        }
        "session/set_config_option" => {
            let sid = obj
                .get("sessionId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())?;
            let cid = obj
                .get("configId")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())?;
            let mut minimal = json!({"sessionId": sid, "configId": cid});
            match obj.get("value") {
                Some(Value::String(v)) => {
                    minimal["type"] = json!("select");
                    minimal["value"] = json!(v);
                }
                Some(Value::Bool(v)) => {
                    minimal["type"] = json!("boolean");
                    minimal["value"] = json!(v);
                }
                _ => return None,
            }
            ClientRequest::from_method_and_params(method, &minimal).ok()
        }
        _ => None,
    }
}

fn synthesize_v2_init_request(rewind: bool) -> ClientRequest {
    let caps = if rewind {
        json!({"session": {"rewind": {}}})
    } else {
        json!({})
    };
    let req: InitializeRequest = serde_json::from_value(json!({
        "protocolVersion": ProtocolVersion::V2,
        "info": crate::client_info(),
        "capabilities": caps,
    }))
    .expect("valid v2 initialize request");
    ClientRequest::InitializeRequest(Box::new(req))
}

impl Connection {
    fn initializing(&self) -> bool {
        self.calls.values().any(|c| c.initializing)
    }

    fn has_deferred(&self) -> bool {
        !self.pipelined.is_empty() || self.calls.values().any(|c| !c.after_cancel.is_empty())
    }

    fn queued_id(&self, id: &Id) -> bool {
        self.pipelined
            .iter()
            .any(|frame| matches!(frame, Single(Message::Request(req)) if &req.id == id))
            || self
                .calls
                .values()
                .any(|c| c.after_cancel.iter().any(|req| &req.id == id))
    }

    fn request(&mut self, host: &Channel, peer: &Channel, mut raw: Request) -> Result<(), Error> {
        let method = raw.method.as_ref();
        if proxy(method) {
            return reject(host, raw.id, Failure::invalid_request());
        }
        let init = method == AGENT_METHOD_NAMES.initialize;
        if init {
            if self.used || self.initializing() || (self.initialized && !self.v2) {
                return reject(host, raw.id, Failure::invalid_request());
            }
        } else if self.initialized && !self.v2 {
            self.used = true;
            return send(peer, raw);
        } else if !self.initialized {
            if !self.initializing() {
                return reject(host, raw.id, Failure::invalid_request());
            }
            if !valid(&raw.id) || self.owner(&raw.id).is_some() || self.queued_id(&raw.id) {
                return reject(host, raw.id, Failure::invalid_request());
            }
            self.pipelined.push_back(Single(Message::Request(raw)));
            return Ok(());
        }
        if !valid(&raw.id) || self.owner(&raw.id).is_some() || self.queued_id(&raw.id) {
            return reject(host, raw.id, Failure::invalid_request());
        }
        if !init {
            self.used = true;
        }
        let mut input = params(&raw.params);
        let init_rewind = init
            && (input["capabilities"]["session"]["rewind"].is_object()
                || input["clientCapabilities"]["session"]["rewind"].is_object());
        if init && input["protocolVersion"] == 2 && input.get("info").is_none() {
            input["info"] = crate::client_info();
        }
        let decoded = ClientRequest::from_method_and_params(method, &input)
            .or_else(|e| decode_compat_request(method, &input).ok_or(e));
        let preserve_raw =
            decoded.is_ok() && ClientRequest::from_method_and_params(method, &input).is_err();
        let request = match decoded {
            Ok(request) => {
                if let Err(reason) = self
                    .account
                    .request(&request)
                    .and_then(|_| self.work.request(&request))
                {
                    return reject(host, raw.id, reason);
                }
                if let Some(key) = key(&request) {
                    if let Some(receipt) = self.receipts.get(&key) {
                        return send(host, Message::response(raw.id, Ok(json!(receipt))));
                    }
                    if let Some(pending) = self
                        .calls
                        .values_mut()
                        .find(|c| c.request.as_ref().and_then(self::key).as_ref() == Some(&key))
                    {
                        if pending.sealed {
                            pending.after_cancel.push(raw);
                        } else {
                            pending.retries.push(raw.id);
                        }
                        return Ok(());
                    }
                }
                raw.method = request.method().into();
                if raw.params.is_some() && !init && !preserve_raw {
                    raw.params = Params::from_value(encode(&request, input))?;
                }
                Some(request)
            }
            // Mixed/legacy v1 or future-version initialization offers are negotiated downstream.
            Err(_)
                if init
                    && input
                        .get("protocolVersion")
                        .and_then(Value::as_u64)
                        .is_some_and(|v| v != 2) =>
            {
                None
            }
            // Request-form session cancellation is a validated Roger compatibility extension.
            Err(_) if method == AGENT_METHOD_NAMES.session_cancel => {
                let Ok(cancel) = serde_json::from_value::<CancelSessionNotification>(input) else {
                    return reject(host, raw.id, Failure::invalid_params());
                };
                if self.work.is_unauthorized_child(&cancel.session_id) {
                    return reject(host, raw.id, Failure::invalid_params());
                }
                self.seal_prompts(&cancel.session_id);
                None
            }
            Err(_) if init || ClientRequest::supports_method(method) => {
                return reject(host, raw.id, Failure::invalid_params());
            }
            Err(_)
                if AgentRequest::supports_method(method)
                    || AgentNotification::supports_method(method)
                    || ClientNotification::supports_method(method)
                    || method == PROTOCOL_LEVEL_METHOD_NAMES.cancel_request =>
            {
                return reject(host, raw.id, Failure::invalid_request());
            }
            Err(_) => None,
        };
        self.calls.insert(
            raw.id.clone(),
            Call {
                initializing: init,
                init_rewind,
                request,
                ..Call::default()
            },
        );
        send(peer, raw)
    }

    fn seal_prompts(&mut self, sid: &SessionId) {
        for call in self.calls.values_mut() {
            if matches!(
                &call.request,
                Some(ClientRequest::PromptRequest(p)) if &p.session_id == sid
            ) {
                call.sealed = true;
            }
        }
    }

    fn owner(&self, id: &Id) -> Option<Id> {
        if self.calls.contains_key(id) {
            return Some(id.clone());
        }
        self.calls
            .iter()
            .find(|(_, c)| c.retries.contains(id))
            .map(|(id, _)| id.clone())
    }

    fn on_host(
        &mut self,
        host: &Channel,
        peer: &Channel,
        frame: TransportFrame,
    ) -> Result<(), Error> {
        match frame {
            Malformed { raw, error } if self.direct_adapter => peer
                .tx
                .unbounded_send(Malformed { raw, error })
                .map_err(crate::acp_error),
            Malformed { raw, error } => {
                if !is_response_only(&raw) {
                    send(host, Message::response(Id::Null, Err(error)))?;
                }
                Ok(())
            }
            Single(Message::Request(raw)) => self.request(host, peer, raw),
            Single(Message::Response(reply)) if self.v2 => self.reverse.answer(peer, reply),
            Single(Message::Response(_)) if !self.initialized => Ok(()),
            Single(Message::Notification(mut note))
                if !self.initialized && !self.initializing() =>
            {
                let _ = &mut note;
                Ok(())
            }
            Single(Message::Notification(note))
                if self.initializing()
                    && note.method.as_ref() != PROTOCOL_LEVEL_METHOD_NAMES.cancel_request =>
            {
                self.pipelined
                    .push_back(Single(Message::Notification(note)));
                Ok(())
            }
            Single(Message::Notification(mut note)) if self.v2 || self.initializing() => {
                let method = note.method.as_ref();
                let input = params(&note.params);
                if method == PROTOCOL_LEVEL_METHOD_NAMES.cancel_request {
                    let Ok(mut cancel) = serde_json::from_value::<CancelRequestNotification>(input)
                    else {
                        return Ok(());
                    };
                    let target = Id::from(cancel.request_id);
                    let Some(owner) = self.owner(&target) else {
                        return Ok(());
                    };
                    let call = self.calls.get_mut(&owner).expect("pending owner");
                    // Each retry owns a request, not a second insertion. A single
                    // abandoned waiter cannot cancel another waiter's submission.
                    if !call.cancelled.insert(target) || call.cancelled.len() <= call.retries.len()
                    {
                        return Ok(());
                    }
                    call.sealed = true;
                    cancel.request_id = owner.try_into()?;
                    note.params = Params::from_value(json!(cancel))?;
                } else if let Ok(typed) = ClientNotification::from_method_and_params(method, &input)
                {
                    if let ClientNotification::CancelSessionNotification(cancel) = &typed {
                        if !self.work.can_cancel(&cancel.session_id) {
                            return Ok(());
                        }
                        self.seal_prompts(&cancel.session_id);
                    }
                    if let ClientNotification::MessageMcpNotification(mcp) = &typed
                        && !self.reverse.accepts(mcp)
                    {
                        return Ok(());
                    }
                    note.method = typed.method().into();
                    if note.params.is_some() {
                        note.params = Params::from_value(encode(&typed, input))?;
                    }
                } else if proxy(method)
                    || AgentNotification::supports_method(method)
                    || ClientRequest::supports_method(method)
                    || AgentRequest::supports_method(method)
                    || ClientNotification::supports_method(method)
                {
                    return Ok(());
                }
                send(peer, note)
            }
            other => peer.tx.unbounded_send(other).map_err(crate::acp_error),
        }
    }

    fn success(
        &mut self,
        request: &ClientRequest,
        response: &AgentResponse,
    ) -> Result<(), Failure> {
        self.account.success(request, response)?;
        self.work.success(request, response)?;
        match (request, response) {
            (ClientRequest::InitializeRequest(_), AgentResponse::InitializeResponse(_)) => {
                self.reverse = reverse::Reverse::default();
                self.receipts.clear();
            }
            (_, AgentResponse::PromptResponse(receipt)) => {
                if let Some(key) = key(request) {
                    self.receipts.insert(key, *receipt.clone());
                }
            }
            // Only operations that destroy or cut history invalidate committed prompt receipts.
            (ClientRequest::DeleteSessionRequest(p), _) => self.forget(&p.session_id),
            (ClientRequest::RewindSessionRequest(p), _) => self.forget(&p.session_id),
            _ => {}
        }
        Ok(())
    }

    fn forget(&mut self, sid: &SessionId) {
        self.receipts.retain(|(session, _), _| session != sid);
    }

    fn decode_compat_result(
        &mut self,
        request: &ClientRequest,
        result: &Value,
    ) -> Result<(), Failure> {
        match request {
            ClientRequest::InitializeRequest(_) => {
                let mut patched = result.clone();
                if patched.is_object() && patched.get("info").is_none() {
                    patched["info"] = crate::client_info();
                }
                let typed = AgentResponse::from_method_and_result(request.method(), patched)
                    .map_err(|_| Failure::new(-32603, "Invalid ACP result"))?;
                self.success(request, &typed)
            }
            ClientRequest::NewSessionRequest(_) if result.is_object() => {
                let Some(sid) = result
                    .get("sessionId")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                else {
                    return Err(Failure::new(-32603, "Invalid ACP result"));
                };
                self.work.open(&SessionId::new(sid.to_owned()));
                Ok(())
            }
            ClientRequest::ResumeSessionRequest(p) if result.is_object() => {
                if result
                    .get("sessionId")
                    .is_some_and(|v| v.as_str() != Some(p.session_id.0.as_ref()))
                {
                    return Err(Failure::new(-32603, "Invalid ACP result"));
                }
                self.work.finish_resume(&p.session_id);
                Ok(())
            }
            ClientRequest::ListSessionsRequest(_)
                if result.is_object() && result.get("sessions") == Some(&Value::Null) =>
            {
                Ok(())
            }
            ClientRequest::SetSessionConfigOptionRequest(_)
                if result.as_object().is_some_and(|o| o.is_empty()) =>
            {
                Ok(())
            }
            ClientRequest::PromptRequest(p)
                if p.idempotency_key.is_none() && result["stopReason"].is_string() =>
            {
                Ok(())
            }
            ClientRequest::ExtMethodRequest(_) => Ok(()),
            _ => Err(Failure::new(-32603, "Invalid ACP result")),
        }
    }

    fn reply(&mut self, host: &Channel, peer: &Channel, mut reply: Reply) -> Result<(), Error> {
        let Some(mut call) = self.calls.remove(reply.id()) else {
            if self.v2 {
                return Ok(());
            }
            return send(host, reply);
        };
        if call.initializing
            && let Reply::Result { result, .. } = &reply
        {
            self.initialized = true;
            self.v2 = result["protocolVersion"] == 2;
            if self.v2 && call.request.is_none() {
                call.request = Some(synthesize_v2_init_request(call.init_rewind));
            }
        }
        if self.v2 {
            match &mut reply {
                Reply::Result { id, result } => {
                    if let Some(request) = &call.request {
                        match AgentResponse::from_method_and_result(
                            request.method(),
                            result.clone(),
                        ) {
                            Ok(typed) => match self.success(request, &typed) {
                                Ok(()) => *result = encode(&typed, result.take()),
                                Err(reason) => {
                                    self.work.fail(request);
                                    reply = failure(id.clone(), reason);
                                }
                            },
                            Err(_) => {
                                if let Err(reason) = self.decode_compat_result(request, result) {
                                    self.work.fail(request);
                                    reply = failure(id.clone(), reason);
                                }
                            }
                        }
                    }
                }
                Reply::Error { .. } => {
                    if let Some(request) = &call.request {
                        self.work.fail(request);
                    }
                }
            }
        }
        let opening = call.opens_session();
        send(host, reply.clone())?;
        for id in call.retries {
            match &mut reply {
                Reply::Result { id: next, .. } | Reply::Error { id: next, .. } => *next = id,
            }
            send(host, reply.clone())?;
        }
        if opening && !self.early_updates.is_empty() {
            // Success has registered the new root. Replay in wire order so a
            // subagent update can register its child before that child's output.
            let pending = self.calls.values().any(Call::opens_session);
            for (sid, frame) in std::mem::take(&mut self.early_updates) {
                if self.work.known(&sid) {
                    self.on_ingestion(host, peer, frame)?;
                } else if pending {
                    self.early_updates.push((sid, frame));
                }
            }
        }
        for queued in call.after_cancel {
            self.request(host, peer, queued)?;
        }
        if call.initializing && !self.initializing() {
            while let Some(frame) = self.pipelined.pop_front() {
                self.on_host(host, peer, frame)?;
            }
        }
        if self.host_closed && !self.has_deferred() {
            peer.tx.close_channel();
        }
        Ok(())
    }

    fn on_ingestion(
        &mut self,
        host: &Channel,
        peer: &Channel,
        frame: TransportFrame,
    ) -> Result<(), Error> {
        match frame {
            Malformed { .. } if self.v2 => Ok(()),
            Single(Message::Response(reply)) => self.reply(host, peer, reply),
            Single(Message::Request(raw)) if self.v2 => {
                self.reverse
                    .request(host, peer, raw, &self.calls, &mut self.work)
            }
            Single(Message::Notification(mut note)) if self.v2 => {
                let method = note.method.as_ref();
                let input = params(&note.params);
                if method == PROTOCOL_LEVEL_METHOD_NAMES.cancel_request {
                    if !self.reverse.cancel(input) {
                        return Ok(());
                    }
                } else if matches!(method, "session/close" | "session/delete") {
                    if let Some(sid) = input.get("sessionId").and_then(Value::as_str) {
                        let sid = SessionId::new(sid.to_owned());
                        if method == "session/delete" {
                            self.forget(&sid);
                        }
                        self.work.close(&sid);
                    }
                } else if let Ok(typed) = AgentNotification::from_method_and_params(method, &input)
                {
                    if let AgentNotification::UpdateSessionNotification(event) = &typed {
                        // Resume registers its root on request: replay belongs
                        // before its reply. Prompt echoes may also precede receipts.
                        // The direct adapter is also a donor-facing protocol
                        // endpoint: keep its native pre-reply fork replay intact.
                        if !self.direct_adapter
                            && !self.work.known(&event.session_id)
                            && self.calls.values().any(Call::opens_session)
                        {
                            self.early_updates.push((
                                event.session_id.clone(),
                                Single(Message::Notification(note)),
                            ));
                            return Ok(());
                        }
                        if input["update"]["error"]["code"] == -32099 {
                            self.forget(&event.session_id);
                            self.work.disconnect(&event.session_id);
                        }
                        if matches!(event.update, SessionUpdate::SessionRewound(_)) {
                            self.forget(&event.session_id);
                        }
                    }
                    if !self.account.event(&typed) || !self.reverse.event(&typed) {
                        return Ok(());
                    }
                    self.work.event(&typed);
                    note.method = typed.method().into();
                    if note.params.is_some() {
                        note.params = Params::from_value(encode(&typed, input))?;
                    }
                } else if matches!(
                    method,
                    "auth/status_update" | "quota/status_update" | "elicitation/complete"
                ) || method != CLIENT_METHOD_NAMES.mcp_message
                    && (proxy(method)
                        || ClientRequest::supports_method(method)
                        || ClientNotification::supports_method(method)
                        || AgentRequest::supports_method(method))
                {
                    return Ok(());
                }
                send(host, note)
            }
            other => host.tx.unbounded_send(other).map_err(crate::acp_error),
        }
    }
}

// Keep the protocol lifetime outside private donor reconnects. Preserve
// half-close: the last request may still have a response in flight.
pub(super) async fn run<F: Future<Output = Result<(), Error>>>(
    host: Channel,
    start: impl FnOnce(Channel) -> F,
) -> Result<(), Error> {
    run_inner(host, false, start).await
}

pub(super) async fn run_adapter<F: Future<Output = Result<(), Error>>>(
    host: Channel,
    start: impl FnOnce(Channel) -> F,
) -> Result<(), Error> {
    run_inner(host, true, start).await
}

async fn run_inner<F: Future<Output = Result<(), Error>>>(
    mut host: Channel,
    direct_adapter: bool,
    start: impl FnOnce(Channel) -> F,
) -> Result<(), Error> {
    let (mut peer, endpoint) = Channel::duplex();
    let pump = async move {
        let mut state = Connection {
            direct_adapter,
            ..Connection::default()
        };
        let mut reading = true;
        loop {
            tokio::select! {
                frame = host.rx.next(), if reading => match frame {
                    Some(frame) => {
                        state.on_host(&host, &peer, frame)?;
                    }
                    None => {
                        reading = false;
                        state.host_closed = true;
                        if !state.has_deferred() {
                            peer.tx.close_channel();
                        }
                    }
                },
                frame = peer.rx.next() => match frame {
                    Some(frame) => {
                        state.on_ingestion(&host, &peer, frame)?;
                    }
                    None => break,
                }
            }
        }
        Ok::<_, Error>(())
    };
    tokio::try_join!(Box::pin(start(endpoint)), Box::pin(pump))?;
    Ok(())
}
