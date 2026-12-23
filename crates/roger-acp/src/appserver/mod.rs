//! ACP v2 face for one app-server stdio donor. The client's tools are declared to each
//! thread as dynamic tools, and a call to one goes back to the client as `mcp/message`.
//! What the donor is told about its own tools is the caller's `--config`.
mod items;
mod lent;

use serde_json::{Map, Value, json};
use std::{collections::HashMap, io, process::Stdio, time::Duration};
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
    /// `turn/start` or `turn/steer` for one client prompt.
    Prompt(String, Value, Value),
    Compact(String, Value, Value),
    Quiet,
}

/// A request to the client that has not been answered.
enum Lent {
    List(Box<lent::Opening>),
    /// The donor's request id, to be answered with the tool's result.
    Call(Value),
}

#[derive(Default)]
struct Session {
    model: String,
    effort: Option<String>,
    turn: Option<String>,
    /// The client cancelled before the donor named the turn.
    cancel: bool,
    /// Namespace of the lent tools to the server that holds them.
    servers: HashMap<String, String>,
    usage: Value,
    /// Items whose text has already streamed.
    streamed: std::collections::HashSet<String>,
}

#[derive(Default)]
struct Bridge {
    config: Map<String, Value>,
    next: u64,
    asked: HashMap<u64, Asked>,
    lent: HashMap<String, Lent>,
    models: Vec<Value>,
    sessions: HashMap<String, Session>,
}

fn result(id: Value, body: Value) -> Out {
    Out::Client(json!({"jsonrpc":"2.0","id":id,"result":body}))
}

fn error(id: Value, code: i64, message: &str) -> Out {
    Out::Client(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":message}}))
}

fn update(sid: &str, body: Value) -> Out {
    Out::Client(
        json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":body}}),
    )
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

    fn selectors(&self, session: &Session) -> Value {
        let listed: Vec<Value> = self
            .models
            .iter()
            .filter(|m| m["hidden"] != true)
            .map(|m| json!({"value":m["model"],"name":m["displayName"],"description":m["description"]}))
            .collect();
        let efforts: Vec<Value> = self
            .models
            .iter()
            .find(|m| m["model"] == session.model.as_str())
            .and_then(|m| m["supportedReasoningEfforts"].as_array())
            .into_iter()
            .flatten()
            .map(|e| json!({"value":e["reasoningEffort"],"name":e["reasoningEffort"],"description":e["description"]}))
            .collect();
        let mut selectors = vec![
            json!({"type":"select","configId":"model","category":"model",
            "name":"Model","currentValue":session.model,"options":listed}),
        ];
        if let Some(effort) = &session.effort {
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
            "initialize" if p["protocolVersion"] == 2 => vec![self.ask(
                Asked::Init(id),
                "initialize",
                json!({"clientInfo":{"name":"roger","version":env!("CARGO_PKG_VERSION")},
                    "capabilities":{"experimentalApi":true}}),
            )],
            "initialize" => vec![error(id, -32602, "Expected ACP protocol version 2")],
            "session/new" => self.open(id, p),
            "session/close" => {
                self.sessions.remove(&sid);
                let unsubscribe =
                    self.ask(Asked::Quiet, "thread/unsubscribe", json!({"threadId":sid}));
                vec![unsubscribe, result(id, json!({}))]
            }
            "session/cancel" => self.cancel(&sid),
            _ if id.is_null() => Vec::new(),
            "session/prompt" => self.prompt(id, &sid, p),
            "session/set_config_option" => self.select(id, &sid, p),
            "session/set_title" => match (self.sessions.contains_key(&sid), p["title"].as_str()) {
                (true, Some(title)) => {
                    let name = self.ask(
                        Asked::Quiet,
                        "thread/name/set",
                        json!({"threadId":sid,"name":title}),
                    );
                    vec![name, result(id, json!({}))]
                }
                _ => vec![error(id, -32602, "Expected a session and a title")],
            },
            _ => vec![error(id, -32601, "Method not found")],
        }
    }

    fn open(&mut self, id: Value, p: &Value) -> Vec<Out> {
        let Some(cwd) = p["cwd"].as_str() else {
            return vec![error(id, -32602, "Expected cwd")];
        };
        let opening = lent::Opening::new(id, cwd, &p["mcpServers"]);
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
        let mut params = json!({"cwd":opening.cwd,"dynamicTools":opening.declared()});
        if !self.config.is_empty() {
            params["config"] = Value::Object(self.config.clone());
        }
        vec![self.ask(Asked::Thread(opening), "thread/start", params)]
    }

    fn prompt(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return vec![error(id, -32002, "Session not found")];
        };
        let Some(input) = input(&p["prompt"]) else {
            return vec![error(id, -32602, "Expected a prompt")];
        };
        let prompt = p["prompt"].clone();
        if let Some(turn) = session.turn.clone() {
            let steer = json!({"threadId":sid,"expectedTurnId":turn,"input":input});
            return vec![self.ask(Asked::Prompt(sid.into(), id, prompt), "turn/steer", steer)];
        }
        session.cancel = false;
        // The donor's own command for it; as text the model would only read the word.
        if input.len() == 1
            && input[0]["text"]
                .as_str()
                .is_some_and(|t| t.trim() == "/compact")
        {
            let params = json!({"threadId":sid});
            return vec![self.ask(
                Asked::Compact(sid.into(), id, prompt),
                "thread/compact/start",
                params,
            )];
        }
        let mut start = json!({"threadId":sid,"input":input,"model":session.model});
        if let Some(effort) = &session.effort {
            start["effort"] = json!(effort);
        }
        vec![self.ask(Asked::Prompt(sid.into(), id, prompt), "turn/start", start)]
    }

    fn select(&mut self, id: Value, sid: &str, p: &Value) -> Vec<Out> {
        let value = p["value"].as_str().unwrap_or_default();
        let offered = |list: &Value, config: &str| {
            list.as_array()
                .into_iter()
                .flatten()
                .filter(|s| s["configId"] == config)
                .flat_map(|s| s["options"].as_array().into_iter().flatten())
                .any(|o| o["value"] == value)
        };
        let config = p["configId"].as_str().unwrap_or_default();
        let Some(session) = self.sessions.get(sid) else {
            return vec![error(id, -32002, "Session not found")];
        };
        if !offered(&self.selectors(session), config) {
            return vec![error(id, -32602, "Unknown selector value")];
        }
        let fallback = self
            .models
            .iter()
            .find(|m| m["model"] == value)
            .and_then(|m| m["defaultReasoningEffort"].as_str())
            .map(str::to_owned);
        let session = self.sessions.get_mut(sid).expect("checked above");
        match config {
            "model" => {
                session.model = value.into();
                session.effort = session.effort.take().or(fallback);
            }
            _ => session.effort = Some(value.into()),
        }
        let selectors = self.selectors(&self.sessions[sid]);
        vec![result(id, json!({"configOptions":selectors}))]
    }

    fn cancel(&mut self, sid: &str) -> Vec<Out> {
        let Some(session) = self.sessions.get_mut(sid) else {
            return Vec::new();
        };
        session.cancel = true;
        match session.turn.clone() {
            Some(turn) => vec![self.ask(
                Asked::Quiet,
                "turn/interrupt",
                json!({"threadId":sid,"turnId":turn}),
            )],
            None => Vec::new(),
        }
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
            Lent::Call(donor) => vec![donor_reply(donor, lent::outcome(frame))],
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
            return match step {
                Asked::Init(id) | Asked::Prompt(_, id, _) | Asked::Compact(_, id, _) => {
                    vec![failed(id)]
                }
                Asked::Models(Some(opening)) | Asked::Thread(opening) => {
                    vec![failed(opening.client)]
                }
                Asked::Models(None) | Asked::Quiet => Vec::new(),
            };
        }
        match step {
            Asked::Init(id) => vec![
                Out::Donor(json!({"method":"initialized"})),
                result(
                    id,
                    json!({"protocolVersion":2,
                        "info":{"name":"roger-appserver","version":env!("CARGO_PKG_VERSION")},
                        "capabilities":{"session":{"prompt":{"image":{},"embeddedContext":{}},
                            "mcp":{"acp":{}},"title":{}}}}),
                ),
            ],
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
                let session = Session {
                    model: v["model"].as_str().unwrap_or_default().into(),
                    effort: v["reasoningEffort"].as_str().map(str::to_owned),
                    servers: opening.namespaces(),
                    ..Session::default()
                };
                let selectors = self.selectors(&session);
                self.sessions.insert(sid.into(), session);
                vec![result(
                    opening.client,
                    json!({"sessionId":sid,"configOptions":selectors}),
                )]
            }
            Asked::Prompt(sid, id, prompt) => self.inserted(&sid, id, prompt),
            Asked::Compact(sid, id, prompt) => {
                let mut out = self.inserted(&sid, id, prompt);
                out.push(running(&sid));
                out
            }
            Asked::Quiet => Vec::new(),
        }
    }

    fn inserted(&mut self, sid: &str, id: Value, prompt: Value) -> Vec<Out> {
        let message = uuid::Uuid::now_v7().to_string();
        vec![
            update(
                sid,
                json!({"sessionUpdate":"user_message","messageId":message,"content":prompt}),
            ),
            result(id, json!({"messageId":message})),
        ]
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
                self.lent.insert(key, Lent::Call(id));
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

    fn notice(&mut self, method: &str, p: &Value) -> Vec<Out> {
        let sid = p["threadId"].as_str().unwrap_or_default().to_owned();
        let Some(session) = self.sessions.get_mut(&sid) else {
            return Vec::new();
        };
        match method {
            "turn/started" => {
                session.turn = p["turn"]["id"].as_str().map(str::to_owned);
                let mut out = vec![running(&sid)];
                if session.cancel {
                    out.extend(self.cancel(&sid));
                }
                out
            }
            "turn/completed" => {
                session.turn = None;
                session.cancel = false;
                session.streamed.clear();
                let state = items::ended(&sid, &p["turn"], session.usage.take());
                vec![update(&sid, state)]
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
                items::item(&p["item"], done, &session.streamed)
                    .into_iter()
                    .map(|body| update(&sid, body))
                    .collect()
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

async fn write(w: &mut (impl AsyncWrite + Unpin), value: Value) -> io::Result<()> {
    let mut line = serde_json::to_vec(&value)?;
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await
}

async fn serve(config: Map<String, Value>, program: &str, args: &[String]) -> io::Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut reader = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
    let mut writer = child.stdin.take().expect("piped stdin");
    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    let mut bridge = Bridge {
        config,
        ..Bridge::default()
    };
    loop {
        let frames = tokio::select! {
            line = stdin.next_line() => {
                let Some(line) = line? else { break };
                bridge.client(serde_json::from_str(&line)?)
            }
            line = reader.next_line() => {
                let Some(line) = line? else { break };
                bridge.donor(serde_json::from_str(&line)?)
            }
        };
        for frame in frames {
            match frame {
                Out::Client(f) => write(&mut stdout, f).await?,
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
    serve(config, program, rest)
        .await
        .map_err(|e| format!("app-server transport: {e}"))
}
