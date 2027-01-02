//! `roger mcp`: an MCP `2026-07-28` adapter over the native `roger` client
//! library (`protocol.md` §6, `implementation.md` §4.2). It adds no storage or
//! protocol semantics of its own: tools map onto `roger::Client` /
//! `roger::OwnerAuthority` calls and `events/*` maps onto native `follow`.

mod events;
mod http;
mod protocol;
mod resources;
mod skills;
mod stdio;
mod subscriptions;
mod tasks;
mod tools;

/// Serve MCP over local Streamable HTTP, admitting loopback clients only (the sandbox + loopback
/// bind is the boundary). Remote access is a Roger peer (`pass`/`join` over QUIC), not this endpoint.
pub async fn serve_http(
    engine: std::sync::Arc<McpEngine>,
    bind: &str,
    endpoint: String,
    allow_origins: Vec<String>,
) -> std::io::Result<()> {
    http::serve(engine, bind, endpoint, allow_origins).await
}

use roger::{Client, Value as RValue};
use serde_json::{Map, Value, json};
use std::collections::HashMap;
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use tokio::sync::mpsc::UnboundedSender;

pub const PROTOCOL_VERSION: &str = "2026-07-28";
const LEGACY_PROTOCOL_VERSION: &str = "2025-11-25";
pub const EVENTS_EXTENSION: &str = "io.modelcontextprotocol/events";
pub const META_SUBSCRIPTION_ID: &str = "io.modelcontextprotocol/subscriptionId";

/// JSON-RPC error codes used by this adapter.
pub(crate) const METHOD_NOT_FOUND: i64 = -32601;
pub(crate) const INVALID_PARAMS: i64 = -32602;
pub(crate) const INTERNAL_ERROR: i64 = -32603;
pub(crate) const WEBHOOKS_UNSUPPORTED: i64 = -32026;

/// Where outbound JSON-RPC messages (notifications, late responses) go.
pub(crate) type Sink = UnboundedSender<Value>;

/// The answer to one inbound message.
pub(crate) enum Reply {
    /// A response ready now.
    Now(Value),
    /// A long-lived request whose notifications and final response arrive on the sink.
    Stream(tokio::task::JoinHandle<()>),
    /// A notification: nothing to answer.
    None,
}

/// A JSON-RPC success. Every result carries the SEP-2322 `resultType`
/// discriminator; plain results are `"complete"`.
pub(crate) fn rpc_result(id: &Value, mut result: Value) -> Value {
    if let Value::Object(map) = &mut result {
        map.entry("resultType").or_insert_with(|| json!("complete"));
        result["_meta"]["io.modelcontextprotocol/serverInfo"] = server_info();
    }
    json!({"jsonrpc": "2.0", "id": id, "result": result})
}

pub const TASKS_EXTENSION: &str = "io.modelcontextprotocol/tasks";
const META_CLIENT_CAPABILITIES: &str = "io.modelcontextprotocol/clientCapabilities";

/// What the caller declared on this request (`params._meta` clientCapabilities):
/// whether it handles an `input_required` elicitation and a `task` result. A
/// result of either kind goes only to a caller that declared it.
#[derive(Clone, Copy, Default)]
pub(crate) struct Caps {
    pub elicitation: bool,
    pub tasks: bool,
}

pub(crate) fn request_caps(params: &Value) -> Caps {
    let caps = params
        .get("_meta")
        .and_then(|m| m.get(META_CLIENT_CAPABILITIES))
        .unwrap_or(&Value::Null);
    let tasks = caps
        .get("extensions")
        .and_then(|e| e.get(TASKS_EXTENSION))
        .is_some_and(|s| {
            s.is_object()
                && s.get("revision")
                    .is_none_or(|r| r.as_str() == Some(PROTOCOL_VERSION))
        });
    Caps {
        elicitation: caps.get("elicitation").is_some_and(Value::is_object),
        tasks,
    }
}

pub(crate) fn rpc_error(id: &Value, code: i64, message: impl Into<String>) -> Value {
    let mut error = json!({"code": code, "message": message.into()});
    if code == -32022 {
        error["data"] = json!({"supported":[PROTOCOL_VERSION, LEGACY_PROTOCOL_VERSION]});
    }
    if code == -32021 {
        error["data"] = json!({"requiredCapabilities":{"extensions":{TASKS_EXTENSION:{}}}});
    }
    json!({"jsonrpc":"2.0","id":id,"error":error})
}

/// Convert a roger canonical value into serde JSON.
pub(crate) fn to_json(v: &RValue) -> Value {
    match v {
        RValue::Null => Value::Null,
        RValue::Bool(b) => Value::Bool(*b),
        RValue::Int(n) => json!(n),
        RValue::Str(s) => Value::String(s.clone()),
        RValue::Arr(items) => Value::Array(items.iter().map(to_json).collect()),
        RValue::Obj(pairs) => {
            let mut map = Map::new();
            for (k, v) in pairs {
                map.insert(k.clone(), to_json(v));
            }
            Value::Object(map)
        }
    }
}

/// Convert serde JSON into a roger canonical value (nonnegative integers only).
pub(crate) fn from_json(v: &Value) -> Result<RValue, String> {
    Ok(match v {
        Value::Null => RValue::Null,
        Value::Bool(b) => RValue::Bool(*b),
        Value::Number(n) => RValue::Int(
            n.as_i64()
                .filter(|n| *n >= 0)
                .ok_or_else(|| format!("{n} is not a nonnegative integer"))?,
        ),
        Value::String(s) => RValue::Str(s.clone()),
        Value::Array(items) => RValue::Arr(items.iter().map(from_json).collect::<Result<_, _>>()?),
        Value::Object(map) => RValue::Obj(
            map.iter()
                .map(|(k, v)| Ok((k.clone(), from_json(v)?)))
                .collect::<Result<_, String>>()?,
        ),
    })
}

/// Format Unix milliseconds as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SS.sssZ`).
pub(crate) fn rfc3339(ms: i64) -> String {
    let ms = ms.max(0);
    let secs = ms.div_euclid(1000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Civil date from days since 1970-01-01 (proleptic Gregorian).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{:03}Z",
        rem / 3600,
        (rem % 3600) / 60,
        rem % 60,
        ms % 1000
    )
}

/// Shared adapter state: one client pool over the local home peer.
pub struct McpEngine {
    pub(crate) data_dir: PathBuf,
    pub(crate) socket: PathBuf,
    clients: tokio::sync::Mutex<HashMap<String, Arc<Client>>>,
    pub(crate) tasks: tasks::TaskTable,
    changes: tokio::sync::broadcast::Sender<subscriptions::Change>,
    joins: protocol::Joins,
    event_id: Option<String>,
}

impl McpEngine {
    pub fn new(data_dir: PathBuf, socket: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            data_dir,
            socket,
            clients: tokio::sync::Mutex::new(HashMap::new()),
            tasks: tasks::TaskTable::default(),
            changes: tokio::sync::broadcast::channel(256).0,
            joins: protocol::Joins::default(),
            event_id: None,
        })
    }

    /// The pooled client for `id`, opening `clients/<id>.key` on first use.
    pub(crate) async fn client(&self, id: &str) -> Result<Arc<Client>, roger::Error> {
        let resolved =
            roger::resolve_address(&self.data_dir, &self.socket, roger::AddressKind::Local, id)
                .await?;
        let id = resolved.as_str();
        let mut pool = self.clients.lock().await;
        if let Some(c) = pool.get(id) {
            if !c.is_closed() {
                return Ok(c.clone());
            }
            // Only a new call reconnects; in-flight submissions are not retried.
            pool.remove(id);
        }
        let client = Arc::new(Client::open(&self.data_dir, &self.socket, id).await?);
        pool.insert(id.to_string(), client.clone());
        Ok(client)
    }

    pub(crate) async fn use_nick(&self, nick: &str) -> Result<Arc<Client>, roger::Error> {
        match roger::resolve_address(
            &self.data_dir,
            &self.socket,
            roger::AddressKind::Local,
            nick,
        )
        .await
        {
            Ok(id) => {
                if let Some(client) = self.clients.lock().await.get(&id)
                    && !client.is_closed()
                {
                    return Ok(client.clone());
                }
            }
            Err(e) if e.code() == Some("not_found") => {}
            Err(e) => return Err(e),
        }
        let client = Client::use_nick(&self.data_dir, &self.socket, nick).await?;
        Ok(self.adopt(client).await)
    }

    pub(crate) async fn adopt(&self, client: Client) -> Arc<Client> {
        let client = Arc::new(client);
        self.clients
            .lock()
            .await
            .insert(client.id().to_string(), client.clone());
        client
    }

    /// Take exclusive ownership of a pooled client (for key rotation).
    pub(crate) async fn take(&self, id: &str) -> Result<Client, roger::Error> {
        let mut pool = self.clients.lock().await;
        let arc = match pool.remove(id) {
            Some(c) => c,
            None => Arc::new(Client::open(&self.data_dir, &self.socket, id).await?),
        };
        match Arc::try_unwrap(arc) {
            Ok(client) => Ok(client),
            Err(arc) => {
                pool.insert(id.to_string(), arc);
                Err(roger::Error::local(
                    "conflict",
                    "identity has open streams or transfers; close them first",
                ))
            }
        }
    }

    pub(crate) fn owner_key_present(&self) -> bool {
        roger::has_owner_key(&self.data_dir)
    }

    /// Handle one inbound JSON-RPC message.
    pub(crate) async fn handle(self: &Arc<Self>, msg: Value, sink: Sink, legacy: bool) -> Reply {
        let method = msg["method"].as_str().unwrap();
        let params = msg.get("params").cloned().unwrap_or_else(|| json!({}));
        let Some(id) = msg.get("id").cloned() else {
            return Reply::None;
        };
        if let Err((code, message)) = protocol::validate(method, &params, legacy) {
            return Reply::Now(rpc_error(&id, code, message));
        }
        let answer = match method {
            "server/discover" => Ok(discover(PROTOCOL_VERSION)),
            "initialize" => {
                let asked = params
                    .get("protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or(PROTOCOL_VERSION);
                let version = if asked == LEGACY_PROTOCOL_VERSION {
                    LEGACY_PROTOCOL_VERSION
                } else {
                    PROTOCOL_VERSION
                };
                Ok(discover(version))
            }
            "ping" => Ok(json!({})),
            "tools/list" => protocol::page(&params, "tools", tools::list()),
            "tools/call" => tools::call(self, &params).await,
            "events/list" => events::list(&params, self.event_id.is_some()),
            "subscriptions/listen" => return subscriptions::listen(self, id, params, sink).await,
            "skills/list" => skills::list(&params),
            "skills/get" => skills::get(&params),
            "resources/list" => resources::list(self, &params).await,
            "resources/templates/list" => resources::templates(&params),
            "resources/directory/read" => skills::directory(&params),
            "resources/read" => resources::read(self, &params).await,
            "prompts/list" => resources::prompts(&params),
            "prompts/get" => resources::prompt(&params),
            "completion/complete" => resources::complete(self, &params).await,
            "events/subscribe" | "events/unsubscribe" => Err((
                WEBHOOKS_UNSUPPORTED,
                "webhooks unsupported: use events/stream or events/poll".to_string(),
            )),
            "events/poll" => events::poll(self, &params).await,
            "events/stream" => return events::stream(self, id, params, sink).await,
            "tasks/get" | "tasks/update" | "tasks/cancel" => self.task(method, &params).await,
            "tasks/list" => self.tasks.list(&params),
            other => Err((METHOD_NOT_FOUND, format!("unknown method {other}"))),
        };
        Reply::Now(match answer {
            Ok(result) => rpc_result(&id, result),
            Err((code, message)) => rpc_error(&id, code, message),
        })
    }
}

fn server_info() -> Value {
    json!({"name": "roger", "version": env!("CARGO_PKG_VERSION")})
}

fn discover(version: &str) -> Value {
    let server_info = server_info();
    protocol::cache(json!({
        "resultType": "complete",
        "protocolVersion": version,
        "supportedVersions": [PROTOCOL_VERSION, LEGACY_PROTOCOL_VERSION],
        // rpc_result also supplies _meta serverInfo for modern clients.
        "serverInfo": server_info,
        "capabilities": {
            "tools": {"listChanged": false},
            "resources":{"subscribe":true,"listChanged":true},
            "prompts":{"listChanged":false},
            "completions":{},
            "extensions": {
                EVENTS_EXTENSION: {"revision":PROTOCOL_VERSION,"listChanged":false},
                (skills::EXTENSION): {"revision":"2026-10-30","directoryRead":true},
                TASKS_EXTENSION: {},
            },
        },
        "instructions": "Roger Mail, groups, offers and blobs for local identities. \
            Client-scoped tools accept a nickname, unique prefix or full local `id` \
            (list them with the `who` tool). Omit id for the session mailbox. Subscribe to roger.mail with events/stream.",
    }))
}

struct Args {
    data_dir: Option<PathBuf>,
    socket: Option<PathBuf>,
    event_id: Option<String>,
    ephemeral: bool,
    nick: Option<String>,
    http: Option<String>,
    endpoint: String,
    allow_origins: Vec<String>,
}

fn usage() -> &'static str {
    "usage: roger mcp [--data-dir <dir>] [--socket <peer.sock>] [--http <127.0.0.1:port>] \
     [--id <identity> | --ephemeral [--nick <pattern>]] [--endpoint </mcp>] [--allow-origin <origin>]..."
}

fn parse_args(args: Vec<String>) -> Result<Args, String> {
    let mut out = Args {
        data_dir: None,
        socket: None,
        event_id: None,
        ephemeral: false,
        nick: None,
        http: None,
        endpoint: "/mcp".to_string(),
        allow_origins: Vec::new(),
    };
    let mut it = args.into_iter();
    while let Some(flag) = it.next() {
        let mut value = || it.next().ok_or_else(|| format!("{flag} needs a value"));
        match flag.as_str() {
            "mcp" => {}
            "--data-dir" => out.data_dir = Some(PathBuf::from(value()?)),
            "--id" | "--as" => out.event_id = Some(value()?),
            "--ephemeral" => out.ephemeral = true,
            "--nick" => out.nick = Some(value()?),
            "--socket" => out.socket = Some(PathBuf::from(value()?)),
            "--http" => out.http = Some(value()?),
            "--endpoint" => out.endpoint = value()?,
            "--allow-origin" => out.allow_origins.push(value()?),
            "-h" | "--help" => return Err(usage().to_string()),
            other => return Err(format!("unknown argument {other}\n{}", usage())),
        }
    }
    if out.ephemeral {
        if out.event_id.is_some() || out.http.is_some() {
            return Err("--ephemeral requires stdio and cannot be combined with --id/--as".into());
        }
    } else {
        if out.nick.is_some() {
            return Err("--nick requires --ephemeral".into());
        }
        out.event_id = out
            .event_id
            .or_else(|| std::env::var("ROGER_ID").ok().filter(|id| !id.is_empty()));
    }
    Ok(out)
}

fn session_nick(pattern: Option<&str>) -> io::Result<String> {
    let harness = std::env::var("ROGER_HARNESS")
        .ok()
        .filter(|s| !s.is_empty())
        .or_else(|| {
            std::env::vars_os().find_map(|(key, value)| {
                if value != "true" {
                    return None;
                }
                key.to_str()?
                    .strip_suffix("_CODING_AGENT")
                    .map(str::to_ascii_lowercase)
            })
        })
        .unwrap_or_else(|| "agent".to_owned());
    let cwd = std::env::current_dir()?;
    let cwd = cwd.file_name().and_then(|n| n.to_str()).unwrap_or("root");
    Ok(pattern
        .unwrap_or("{harness}-{cwd}")
        .replace("{harness}", &harness)
        .replace("{cwd}", cwd)
        .replace(|c: char| c.is_whitespace() || c == '@', "-"))
}

/// Entry point for `roger mcp ...` (argv after the program name).
pub fn run(args: Vec<String>) -> i32 {
    let args = match parse_args(args) {
        Ok(a) => a,
        Err(e) => {
            eprintln!("{e}");
            return 2;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("roger mcp: {e}");
            return 1;
        }
    };
    match runtime.block_on(serve(args)) {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("roger mcp: {e}");
            1
        }
    }
}

async fn serve(args: Args) -> io::Result<()> {
    let data_dir = roger::resolve_data_dir(args.data_dir)?;
    let socket = roger::resolve_socket_path(args.socket, &data_dir);
    let mut engine = McpEngine::new(data_dir, socket);
    if args.ephemeral {
        let base = session_nick(args.nick.as_deref())?;
        let client = Client::available_nick(&engine.data_dir, &engine.socket, &base, true)
            .await
            .map_err(io::Error::other)?;
        let id = client.id().to_owned();
        Arc::get_mut(&mut engine).unwrap().event_id = Some(id.clone());
        engine.adopt(client).await;
        stdio::serve(engine.clone()).await?;
        // EOF drains requests and joins stream tasks. Do not reopen a retired
        // session or tear down a store still held by a background transfer.
        if let Some(client) = engine.clients.lock().await.remove(&id) {
            match Arc::try_unwrap(client) {
                Ok(client) => {
                    if let Err(e) = client.unenroll(false).await {
                        eprintln!("roger mcp: retained {id}: {e}");
                        if e.code() != Some("conflict") {
                            return Err(io::Error::other(e));
                        }
                    }
                }
                Err(_) => eprintln!("roger mcp: retained {id}: active transfer"),
            }
        }
        return Ok(());
    }
    Arc::get_mut(&mut engine).unwrap().event_id = args.event_id;
    match args.http {
        None => stdio::serve(engine).await,
        Some(bind) => http::serve(engine, &bind, args.endpoint, args.allow_origins).await,
    }
}

/// Serve MCP over stdin/stdout on an engine the caller already built, in the caller's runtime.
/// Lets a host (e.g. cellar-sentinel) run the Wilco node and the MCP endpoint on one runtime so
/// the node's accept-loop task stays alive for the life of the endpoint.
pub async fn serve_stdio(engine: Arc<McpEngine>) -> io::Result<()> {
    stdio::serve(engine).await
}
