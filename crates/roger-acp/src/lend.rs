//! A donor-spawned MCP stdio child, connected to the ACP host over a private Unix socket.
use crate::{AcpAgentConfig, Error, acp_error, synthesis};
use agent_client_protocol::{
    Channel, RawJsonRpcId as RequestId, RawJsonRpcMessage as Message, RawJsonRpcParams,
    RawJsonRpcResponse, TransportFrame,
};
use serde_json::{Value, json};
use std::{collections::HashMap, fs::Permissions, io, os::unix::fs::PermissionsExt, path::Path};
use tempfile::TempDir;
use tokio::{
    io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader},
    net::UnixListener,
    sync::mpsc,
    task::JoinHandle,
    time::Instant,
};

const VERSION: &str = "2026-07-28";
const PROTOCOL: &str = "io.modelcontextprotocol/protocolVersion";
const CAPS: &str = "io.modelcontextprotocol/clientCapabilities";
const BACKGROUND_JOB: &str = "roger/backgroundJob";
const MAX_FRAME: u64 = 2 << 20;
pub(super) const PROFILE: &str = "ROGER_ACP_LEND_STDIO";
const LIMIT_MS: u64 = 240_000;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Profile {
    Standard,
    Agy,
    Grok,
    Kimi,
}

impl Profile {
    pub(super) fn from_config(config: &AcpAgentConfig) -> Option<Self> {
        match config.environment().get(PROFILE)?.as_str() {
            "agy" => Some(Self::Agy),
            "grok" => Some(Self::Grok),
            "kimi" => Some(Self::Kimi),
            "1" => Some(Self::Standard),
            _ => None,
        }
    }

    fn timeout_ms(self) -> u64 {
        // agy 1.6.3 ignores timeoutSeconds in an ACP stdio declaration.
        // End the loan before agy's documented 180 s tool deadline.
        if self == Self::Agy { 170_000 } else { LIMIT_MS }
    }

    pub(super) fn launch(self, command: &mut tokio::process::Command) {
        command.env_remove(PROFILE);
        if self == Self::Kimi {
            command.env("KIMI_MCP_TOOL_TIMEOUT_MS", LIMIT_MS.to_string());
        }
    }

    fn configure(self, params: &mut Value, name: &str) {
        if self == Self::Grok {
            params["_meta"]["mcpConfig"][name]["toolTimeoutMs"] = json!(LIMIT_MS);
        }
    }
}

type Sender = mpsc::UnboundedSender<Value>;
struct Loan {
    _dir: TempDir,
    task: JoinHandle<()>,
    server: String,
    session: Option<String>,
    setup: Option<RequestId>,
}
impl Drop for Loan {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(super) enum Event {
    Frame(u64, u64, Value, Sender),
    Reset(u64, u64),
}
struct Call {
    loan: u64,
    connection: u64,
    id: Value,
    output: Sender,
    initialize: Option<String>,
    is_tool_call: bool,
    deadline: Instant,
}

pub(super) struct Relay {
    profile: Profile,
    pending_hooks: Option<crate::PendingHookCalls>,
    prefix: String,
    next: u64,
    loans: HashMap<u64, Loan>,
    calls: HashMap<String, Call>,
    tx: mpsc::UnboundedSender<Event>,
    pub(super) events: mpsc::UnboundedReceiver<Event>,
}

impl Relay {
    pub(super) fn new(
        profile: Profile,
        pending_hooks: Option<crate::PendingHookCalls>,
    ) -> Result<Self, Error> {
        let mut bytes = [0; 16];
        roger::fill_os_random(&mut bytes).map_err(acp_error)?;
        let (tx, events) = mpsc::unbounded_channel();
        Ok(Self {
            profile,
            pending_hooks,
            prefix: format!("roger-lend:{}:", roger::hex_encode(&bytes)),
            next: 0,
            loans: HashMap::new(),
            calls: HashMap::new(),
            tx,
            events,
        })
    }

    pub(super) fn setup(
        &mut self,
        frame: &mut TransportFrame,
        host: &Channel,
    ) -> Result<(), Error> {
        let TransportFrame::Single(message) = frame else {
            return Ok(());
        };
        if let Message::Notification(note) = message
            && note.method.as_ref() == "session/cancel"
            && let Some(RawJsonRpcParams::Object(params)) = &note.params
            && let Some(sid) = params.get("sessionId").and_then(Value::as_str)
        {
            self.cancel_session(host, sid)?;
        }
        let Message::Request(req) = message else {
            return Ok(());
        };
        let Some(RawJsonRpcParams::Object(params)) = &mut req.params else {
            return Ok(());
        };
        let session = params
            .get("sessionId")
            .and_then(Value::as_str)
            .map(str::to_owned);
        if matches!(
            req.method.as_ref(),
            "session/cancel" | "session/close" | "session/delete"
        ) {
            if let Some(sid) = &session {
                self.cancel_session(host, sid)?;
                if req.method.as_ref() != "session/cancel" {
                    self.close(sid);
                }
            }
            return Ok(());
        }
        if !matches!(
            req.method.as_ref(),
            "session/new" | "session/load" | "session/resume" | "session/fork"
        ) {
            return Ok(());
        }
        let Some(servers) = params.get_mut("mcpServers").and_then(Value::as_array_mut) else {
            return Ok(());
        };
        let mut names = Vec::new();
        for decl in servers {
            if decl["type"] != "acp" {
                continue;
            }
            let name = decl["name"]
                .as_str()
                .ok_or_else(Error::invalid_params)?
                .to_owned();
            let server = decl["serverId"]
                .as_str()
                .ok_or_else(Error::invalid_params)?
                .to_owned();
            // tempdir is created mode 0700, including when /tmp is shared.
            let dir = tempfile::Builder::new()
                .prefix("roger-lend-")
                .permissions(Permissions::from_mode(0o700))
                .tempdir_in("/tmp")
                .map_err(acp_error)?;
            let sock = dir.path().join("mcp");
            let listener = UnixListener::bind(&sock).map_err(acp_error)?;
            let exe = std::env::current_exe().map_err(acp_error)?;
            *decl = json!({"type":"stdio", "name":name, "command":exe,
                "args":["acp","lend","--socket",sock], "env":[]});
            let key = self.serial();
            let tx = self.tx.clone();
            let task = tokio::spawn(socket(listener, key, tx));
            self.loans.insert(
                key,
                Loan {
                    _dir: dir,
                    task,
                    server,
                    session: session.clone(),
                    setup: Some(req.id.clone()),
                },
            );
            names.push(name);
        }
        if !names.is_empty() && self.profile == Profile::Grok {
            let mut value = Value::Object(std::mem::take(params));
            if !value["_meta"].is_object() {
                value["_meta"] = json!({});
            }
            if !value["_meta"]["mcpConfig"].is_object() {
                value["_meta"]["mcpConfig"] = json!({});
            }
            for name in names {
                if !value["_meta"]["mcpConfig"][&name].is_object() {
                    value["_meta"]["mcpConfig"][&name] = json!({});
                }
                self.profile.configure(&mut value, &name);
            }
            *params = std::mem::take(value.as_object_mut().expect("object"));
        }
        Ok(())
    }

    fn serial(&mut self) -> u64 {
        self.next += 1;
        self.next
    }

    pub(super) fn downstream(&mut self, frame: &TransportFrame) {
        match frame {
            TransportFrame::Single(Message::Response(response)) => {
                match response {
                    RawJsonRpcResponse::Result { id, result } => {
                        if let Some(sid) = result["sessionId"].as_str() {
                            // Replace declarations on a successful reattach; a failed one leaves the previous loans intact.
                            if self
                                .loans
                                .values()
                                .any(|loan| loan.setup.as_ref() == Some(id))
                            {
                                self.retain(|loan| {
                                    loan.setup.as_ref() == Some(id)
                                        || loan.session.as_deref() != Some(sid)
                                });
                                for loan in self
                                    .loans
                                    .values_mut()
                                    .filter(|loan| loan.setup.as_ref() == Some(id))
                                {
                                    loan.session = Some(sid.into());
                                    loan.setup = None;
                                }
                            }
                        } else {
                            // ACP load can acknowledge an existing session with an empty result.
                            for loan in self
                                .loans
                                .values_mut()
                                .filter(|loan| loan.setup.as_ref() == Some(id))
                            {
                                loan.setup = None;
                            }
                            self.retain(|loan| loan.session.is_some() || loan.setup.is_some());
                        }
                    }
                    RawJsonRpcResponse::Error { id, .. } => {
                        self.retain(|loan| loan.setup.as_ref() != Some(id))
                    }
                }
            }
            TransportFrame::Single(Message::Notification(n))
                if matches!(n.method.as_ref(), "session/close" | "session/delete") =>
            {
                if let Some(RawJsonRpcParams::Object(p)) = &n.params
                    && let Some(sid) = p.get("sessionId").and_then(Value::as_str)
                {
                    self.close(sid);
                }
            }
            _ => {}
        }
    }

    fn close(&mut self, sid: &str) {
        self.retain(|loan| loan.session.as_deref() != Some(sid));
    }
    fn retain(&mut self, keep: impl FnMut(&Loan) -> bool) {
        let mut keep = keep;
        self.loans.retain(|_, loan| keep(loan));
        self.calls
            .retain(|_, call| self.loans.contains_key(&call.loan));
    }

    pub(super) fn deadline(&self) -> Instant {
        self.calls
            .values()
            .map(|call| call.deadline)
            .min()
            .unwrap_or_else(|| Instant::now() + std::time::Duration::from_secs(86400))
    }

    pub(super) fn expire(&mut self, host: &Channel) -> Result<(), Error> {
        let now = Instant::now();
        self.cancel(
            host,
            |_, call| call.deadline <= now,
            Some((-32001, "Host MCP request timed out")),
        )
    }

    pub(super) fn cancel_session(&mut self, host: &Channel, sid: &str) -> Result<(), Error> {
        self.cancel(
            host,
            |loans, call| loans.get(&call.loan).and_then(|l| l.session.as_deref()) == Some(sid),
            Some((-32800, "Session work cancelled")),
        )
    }

    fn cancel(
        &mut self,
        host: &Channel,
        select: impl Fn(&HashMap<u64, Loan>, &Call) -> bool,
        error: Option<(i32, &str)>,
    ) -> Result<(), Error> {
        let ids: Vec<_> = self
            .calls
            .iter()
            .filter(|(_, c)| select(&self.loans, c))
            .map(|(id, _)| id.clone())
            .collect();
        for id in ids {
            let Some(call) = self.calls.remove(&id) else {
                continue;
            };
            let frame = synthesis::to_frame(crate::acp::cancel(id))?;
            host.tx.unbounded_send(frame).map_err(acp_error)?;
            if let Some((code, message)) = error {
                let _ = call.output.send(failure(&call.id, code, message));
            }
        }
        Ok(())
    }

    pub(super) fn event(
        &mut self,
        event: Event,
        host: &Channel,
    ) -> Result<Option<TransportFrame>, Error> {
        let (key, connection, rpc, output) = match event {
            Event::Frame(key, connection, rpc, output) => (key, connection, rpc, output),
            Event::Reset(key, connection) => {
                self.cancel(
                    host,
                    |_, c| c.loan == key && c.connection == connection,
                    None,
                )?;
                return Ok(None);
            }
        };
        let Some(loan) = self.loans.get(&key) else {
            return Ok(None);
        };
        if rpc["method"] == "notifications/cancelled"
            && let Some(id) = rpc["params"].get("requestId")
        {
            self.cancel(
                host,
                |_, c| c.loan == key && c.connection == connection && &c.id == id,
                None,
            )?;
            return Ok(None);
        }
        let Some(id) = rpc
            .get("id")
            .filter(|v| v.is_string() || v.is_number())
            .cloned()
        else {
            return Ok(None);
        };
        let method = rpc["method"].as_str().unwrap_or_default();
        let mut params = rpc.get("params").cloned().unwrap_or_else(|| json!({}));
        let initialize = if method == "initialize" {
            Some(
                match params["protocolVersion"].as_str() {
                    Some("2024-11-05") => "2024-11-05",
                    Some("2025-03-26") => "2025-03-26",
                    Some("2025-06-18") => "2025-06-18",
                    _ => "2025-11-25",
                }
                .to_owned(),
            )
        } else {
            None
        };
        let method = match method {
            "initialize" => {
                params = json!({});
                "server/discover"
            }
            "server/discover" | "tools/list" | "tools/call" => method,
            "ping" => {
                let _ = output.send(json!({"jsonrpc":"2.0","id":id,"result":{}}));
                return Ok(None);
            }
            _ => {
                let _ = output.send(failure(&id, -32601, "Method not found"));
                return Ok(None);
            }
        };
        if method == "tools/call" && (loan.session.is_none() || loan.setup.is_some()) {
            let _ = output.send(failure(&id, -32000, "No active session for this tool call"));
            return Ok(None);
        }
        if !params.is_object() || (method == "tools/call" && !params["name"].is_string()) {
            let _ = output.send(failure(&id, -32602, "Invalid params"));
            return Ok(None);
        }
        if !params["_meta"].is_object() {
            params["_meta"] = json!({});
        }
        if method == "tools/call"
            && let Some(hooks) = &self.pending_hooks
            && !params["_meta"].as_object().is_some_and(|m| {
                m.keys().any(|k| {
                    matches!(
                        k.rsplit('/').next(),
                        Some("callId" | "toolCallId" | "toolUseId")
                    )
                })
            })
            && let Some(name) = params["name"].as_str()
            && let Some(call_id) = hooks.take_unambiguous(name, &params["arguments"])
        {
            params["_meta"]["roger/toolCallId"] = json!(call_id);
        }
        params["_meta"][PROTOCOL] = json!(VERSION);
        // The host does not ask the donor or its tool client to answer MCP forms.
        params["_meta"][CAPS] = json!({});
        params
            .as_object_mut()
            .expect("object")
            .remove("requestState");
        params
            .as_object_mut()
            .expect("object")
            .remove("inputResponses");
        use agent_client_protocol::v2::schema::{MessageMcpRequest, SessionId};
        let server = loan.server.clone();
        let session = loan.session.clone().map(SessionId::from);
        let serial = self.serial();
        let rid = format!("{}{serial}", self.prefix);
        let p = MessageMcpRequest::new(server, rid.clone(), method)
            .params(params.as_object().cloned())
            .session_id(session);
        self.calls.insert(
            rid.clone(),
            Call {
                loan: key,
                connection,
                id,
                output,
                initialize,
                is_tool_call: method == "tools/call",
                deadline: Instant::now()
                    + std::time::Duration::from_millis(self.profile.timeout_ms()),
            },
        );
        Ok(Some(TransportFrame::Single(Message::request(
            agent_client_protocol::v2::schema::CLIENT_METHOD_NAMES
                .mcp_message
                .into(),
            json!(p),
            rid,
        )?)))
    }

    pub(super) fn intercept(&mut self, frame: &TransportFrame) -> bool {
        let TransportFrame::Single(message) = frame else {
            return false;
        };
        match message {
            Message::Response(response) => {
                let RequestId::Str(id) = response.id() else {
                    return false;
                };
                if !id.starts_with(&self.prefix) {
                    return false;
                }
                if let Some(call) = self.calls.remove(id) {
                    let reply = match response {
                        RawJsonRpcResponse::Error { error, .. } => {
                            json!({"jsonrpc":"2.0","id":call.id,"error":error})
                        }
                        RawJsonRpcResponse::Result { result, .. } => response_body(&call, result),
                    };
                    let _ = call.output.send(reply);
                }
                true
            }
            Message::Notification(n) if n.method.as_ref() == "mcp/message" => {
                let Some(RawJsonRpcParams::Object(p)) = &n.params else {
                    return false;
                };
                let Some(id) = p.get("requestId").and_then(Value::as_str) else {
                    return false;
                };
                if !id.starts_with(&self.prefix) {
                    return false;
                }
                if p.get("method").and_then(Value::as_str) == Some("notifications/progress")
                    && let Some(call) = self.calls.get(id)
                    && let Some(loan) = self.loans.get(&call.loan)
                    && p.get("serverId").and_then(Value::as_str) == Some(loan.server.as_str())
                {
                    let _ = call.output.send(json!({"jsonrpc":"2.0","method":"notifications/progress","params":p.get("params")}));
                }
                true
            }
            _ => false,
        }
    }
}

pub(super) fn advertise(result: &mut Value) {
    match result["protocolVersion"].as_u64() {
        Some(1) => result["agentCapabilities"]["mcpCapabilities"]["acp"] = json!(true),
        Some(2) => result["capabilities"]["session"]["mcp"]["acp"] = json!({}),
        _ => {}
    }
}

fn response_body(call: &Call, wrapped: &Value) -> Value {
    if let Some(error) = wrapped.get("error") {
        return json!({"jsonrpc":"2.0","id":call.id,"error":error});
    }
    let Some(result) = wrapped.get("result") else {
        return failure(&call.id, -32603, "Invalid host MCP reply");
    };
    let result = if result["resultType"] == "input_required" {
        json!({"content":[{"type":"text","text":"The host MCP tool asked for input; cancelled."}],"isError":true})
    } else if let Some(version) = &call.initialize {
        if !result["capabilities"]["tools"].is_object() {
            return failure(&call.id, -32603, "Host exposes no tools");
        }
        json!({"protocolVersion":version,"capabilities":{"tools":{}},"serverInfo":{"name":"roger-acp","version":env!("CARGO_PKG_VERSION")}})
    } else {
        let mut result = result.clone();
        // Only the host's typed handoff can replace the donor-facing notice.
        // Command output and other text are opaque, even if they look like a notice.
        if call.is_tool_call
            && result["resultType"] == "complete"
            && result["isError"] != true
            && let Some(id) = background_job(&result)
        {
            result["content"] = json!([{"type":"text","text":format!(
                "Host job {id} is running in the background. This tool call is complete, but the command has not finished. Acknowledge the job ID and finish this turn now. Do not use any tool to wait or poll. The host will send the completed command output in a new message; report the output then."
            )}]);
        }
        result
    };
    json!({"jsonrpc":"2.0","id":call.id,"result":result})
}

fn background_job(result: &Value) -> Option<&str> {
    let job = &result["_meta"][BACKGROUND_JOB];
    if job["delivery"] != "follow_up" {
        return None;
    }
    job["id"].as_str().filter(|id| {
        (1..=96).contains(&id.len())
            && id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_:".contains(&b))
    })
}

fn failure(id: &Value, code: i32, msg: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":msg}})
}

async fn socket(listener: UnixListener, key: u64, tx: mpsc::UnboundedSender<Event>) {
    let mut connection = 0;
    while let Ok((socket, _)) = listener.accept().await {
        connection += 1;
        let (r, mut w) = socket.into_split();
        let mut r = BufReader::new(r);
        let (output, mut replies) = mpsc::unbounded_channel();
        let read = async {
            loop {
                let mut line = Vec::new();
                if (&mut r)
                    .take(MAX_FRAME + 1)
                    .read_until(b'\n', &mut line)
                    .await?
                    == 0
                {
                    return Ok::<_, io::Error>(());
                }
                if line.len() as u64 > MAX_FRAME || line.last() != Some(&b'\n') {
                    return Ok(());
                }
                if let Ok(rpc) = serde_json::from_slice::<Value>(&line)
                    && tx
                        .send(Event::Frame(key, connection, rpc, output.clone()))
                        .is_err()
                {
                    return Ok(());
                }
            }
        };
        let write = async {
            while let Some(reply) = replies.recv().await {
                let mut line = serde_json::to_vec(&reply)?;
                line.push(b'\n');
                w.write_all(&line).await?;
            }
            Ok::<_, io::Error>(())
        };
        tokio::select! { _ = read => {}, _ = write => {} }
        if tx.send(Event::Reset(key, connection)).is_err() {
            break;
        }
    }
}

pub(super) async fn run(args: &[String]) -> Result<(), String> {
    let [flag, path] = args else {
        return Err("usage: roger acp lend --socket PATH".into());
    };
    if flag != "--socket" || !Path::new(path).is_absolute() {
        return Err("usage: roger acp lend --socket PATH".into());
    }
    let (mut read, mut write) = tokio::net::UnixStream::connect(path)
        .await
        .map_err(|e| format!("lend: {e}"))?
        .into_split();
    let mut stdout = tokio::io::stdout();
    let mut stdin = tokio::io::stdin();
    tokio::select! {
        sent = tokio::io::copy(&mut stdin, &mut write) => sent,
        sent = tokio::io::copy(&mut read, &mut stdout) => sent,
    }
    .map_err(|e| format!("lend: {e}"))?;
    Ok(())
}
