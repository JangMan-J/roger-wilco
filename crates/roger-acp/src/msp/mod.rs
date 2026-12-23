//! ACPv2 adapter for a single MSP stdio host. Host commands have their own
//! UUIDs; neither a provider call id nor a client RPC id is a task id.
mod account;
mod cancel;
mod lifecycle;
mod project;
mod setup;
mod updates;

use crate::steering::{STEERING, STEERING_VERSION};
use serde_json::{Value, json};
use std::{collections::HashMap, io, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    process::Command,
    time::{Instant, timeout},
};

enum Out {
    Client(Value),
    Host(Value),
}

fn command() -> String {
    uuid::Uuid::now_v7().to_string()
}

fn result(id: Value, body: Value) -> Out {
    Out::Client(json!({"jsonrpc":"2.0","id":id,"result":body}))
}

fn error(id: Value, code: i64, msg: &str) -> Out {
    Out::Client(json!({"jsonrpc":"2.0","id":id,"error":{"code":code,"message":msg}}))
}

fn update(sid: &str, body: Value) -> Out {
    Out::Client(
        json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":sid,"update":body}}),
    )
}

fn host(method: &str, params: Value) -> Out {
    let id = params["commandId"]
        .as_str()
        .map(str::to_owned)
        .unwrap_or_else(command);
    Out::Host(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
}

enum Pending {
    Init,
    New,
    Models(Value),
    Select(String, String),
    Prompt(String, Value, Option<String>),
    Steer(String, String, Value, String),
    Effort(String, String),
    Quota,
    List,
    Resume,
    Fork,
    Compact(String),
    Roster(String),
    Rename(String, String),
    Close(String),
}

#[derive(Default)]
struct Session {
    options: Value,
    active: Option<String>,
    message_id: Option<String>,
    tokens: account::Tokens,
    updates: updates::Updates,
    receipts: HashMap<String, String>,
}

#[derive(Default)]
struct Bridge {
    ready: bool,
    mcp: bool,
    quota: Option<Value>,
    sessions: HashMap<String, Session>,
    calls: HashMap<String, (Value, Pending)>,
    approvals: HashMap<String, Value>,
    cancels: cancel::Cancels,
    deadlines: HashMap<Value, Instant>,
}

impl Bridge {
    fn send(&mut self, id: Value, step: Pending, method: &str, p: Value) -> Vec<Out> {
        let out = host(method, p);
        if let Out::Host(f) = &out {
            self.calls
                .insert(f["id"].as_str().unwrap().to_owned(), (id, step));
        }
        vec![out]
    }

    fn client(&mut self, f: Value) -> Vec<Out> {
        let id = f["id"].clone();
        let p = &f["params"];
        let sid = p["sessionId"].as_str().unwrap_or_default();
        let Some(method) = f["method"].as_str() else {
            return self.permission_reply(&f);
        };
        if method == "session/cancel" {
            let mut out = vec![];
            if let Some(active) = self.sessions.get(sid).and_then(|s| s.active.as_ref()) {
                out.push(host(
                    // vocab-allow: MSP method name
                    "turn/interrupt",
                    json!({"commandId":command(),"sessionId":sid,"turnId":active}),
                ));
            }
            if !id.is_null() {
                out.push(result(id, json!({})))
            }
            return out;
        }
        if id.is_null() {
            return vec![];
        }
        if method == "initialize" {
            if p["protocolVersion"] != 2 || self.ready || !self.calls.is_empty() {
                return vec![error(id, -32602, "Expected one ACPv2 initialization")];
            }
            return self.send(
                id,
                Pending::Init,
                "initialize",
                json!({
                    "clientInfo":{"name":"roger","version":env!("CARGO_PKG_VERSION")},
                    "capabilities":{"requestedCapabilities":["sessionMcp"]}
                }),
            );
        }
        if !self.ready {
            return vec![error(id, -32600, "Not initialized")];
        }
        if method == "session/new" {
            return match setup::start(p, self.mcp) {
                Ok(params) => self.send(id, Pending::New, "session/start", params),
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if method == "quota/status" {
            return vec![result(
                id,
                self.quota.clone().unwrap_or_else(|| json!({"pools":[]})),
            )];
        }
        if method == "session/list" {
            let cwd = p["cwd"].as_str().unwrap_or_default();
            return self.send(
                id,
                Pending::List,
                // vocab-allow: MSP method name
                "session/list",
                json!({"workspaceRoot":cwd,"commandId":command(),"limit":50}),
            );
        }
        if method == "session/resume" {
            return match lifecycle::resume_params(p) {
                // vocab-allow: MSP method name
                Ok(params) => self.send(id, Pending::Resume, "session/resume", params),
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        if method == "session/fork" {
            return match lifecycle::fork_params(p) {
                // vocab-allow: MSP method name
                Ok(params) => self.send(id, Pending::Fork, "session/fork", params),
                Err(msg) => vec![error(id, -32602, msg)],
            };
        }
        let Some(session) = self.sessions.get_mut(sid) else {
            return vec![error(id, -32002, "Session not found")];
        };
        match method {
            "session/prompt" => {
                let Some(input) = setup::input(&p["prompt"]) else {
                    return vec![error(id, -32602, "Expected a nonempty text prompt")];
                };
                // A steering insertion targets the running request, not a new one.
                if let Some(marker) = p["_meta"][STEERING].as_str() {
                    let Some(active) = session.active.clone() else {
                        return vec![error(id, -32000, "No active request to steer")];
                    };
                    if session.message_id.as_deref() != Some(marker) {
                        return vec![error(
                            id,
                            -32000,
                            "Steering target does not match the running request",
                        )];
                    }
                    let key = command();
                    return self.send(
                        id,
                        Pending::Steer(sid.into(), key.clone(), p["prompt"].clone(), active.clone()),
                        // vocab-allow: MSP method name
                        "turn/steer",
                        json!({"sessionId":sid,"commandId":key,"expectedTurnId":active,"input":input}),
                    );
                }
                let retry = match p.get("idempotencyKey") {
                    None | Some(Value::Null) => None,
                    Some(Value::String(k)) if (1..=255).contains(&k.chars().count()) => {
                        if let Some(receipt) = session.receipts.get(k) {
                            return vec![result(id, json!({"messageId": receipt}))];
                        }
                        Some(k.clone())
                    }
                    _ => return vec![error(id, -32602, "Invalid idempotencyKey")],
                };
                if session.active.is_some() {
                    return vec![error(id, -32000, "Session already running")];
                }
                let active = command();
                session.active = Some(active.clone());
                self.send(
                    id,
                    Pending::Prompt(sid.into(), p["prompt"].clone(), retry),
                    // vocab-allow: MSP method name
                    "turn/start",
                    json!({"sessionId":sid,"commandId":active,"input":input}),
                )
            }
            "tool_call/cancel" => {
                self.deadlines
                    .insert(id.clone(), Instant::now() + Duration::from_secs(10));
                self.cancels.request(id, p)
            }
            "session/set_config_option" if p["configId"] == "model" => {
                let Some(model) = p["value"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Missing model")];
                };
                self.send(
                    id,
                    Pending::Select(sid.into(), model.into()),
                    "session/setModel",
                    json!({"sessionId":sid,"commandId":command(),"model":{"modelId":model}}),
                )
            }
            "session/set_config_option" if p["configId"] == "thought_level" => {
                let Some(level) = p["value"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32602, "Missing reasoning level")];
                };
                let Some(tier) = account::level_to_tier(level) else {
                    return vec![error(id, -32602, "Unknown reasoning level")];
                };
                self.send(
                    id,
                    Pending::Effort(sid.into(), level.into()),
                    // vocab-allow: MSP method name
                    "session/setReasoningEffort",
                    json!({"sessionId":sid,"commandId":command(),"reasoningEffort":tier}),
                )
            }
            "session/set_title" => {
                let Some(title) = p["title"].as_str() else {
                    return vec![error(id, -32602, "Missing title")];
                };
                self.send(
                    id,
                    Pending::Rename(sid.into(), title.into()),
                    // vocab-allow: MSP method name
                    "session/rename",
                    json!({"sessionId":sid,"commandId":command(),"name":title}),
                )
            }
            "session/close" => self.send(
                id,
                Pending::Close(sid.into()),
                "session/leave",
                json!({"sessionId":sid,"commandId":command(),"stop":true}),
            ),
            "session/compact" | "_msp/session/compact" => {
                if session.active.is_some() {
                    return vec![error(
                        id,
                        -32002,
                        "Cannot compact while a request is running",
                    )];
                }
                self.send(
                    id,
                    Pending::Compact(sid.into()),
                    // vocab-allow: MSP method name
                    "session/compact",
                    json!({"sessionId":sid,"commandId":command()}),
                )
            }
            "subagent/list" | "_msp/subagent/list" => self.send(
                id,
                Pending::Roster(sid.into()),
                // vocab-allow: MSP method name
                "subagent/list",
                json!({"sessionId":sid}),
            ),
            _ => vec![error(id, -32601, "Method not found")],
        }
    }

    fn reply(&mut self, key: &str, f: &Value) -> Vec<Out> {
        if let Some(out) = self.cancels.reply(key, f) {
            return out;
        }
        let Some((id, step)) = self.calls.remove(key) else {
            if let Some(e) = f.get("error") {
                eprintln!("MSP command rejected: {}", e["message"])
            }
            return vec![];
        };
        let v = &f["result"];
        if let Some(e) = f.get("error")
            && !matches!(step, Pending::Models(_) | Pending::Quota)
        {
            if let Pending::Prompt(sid, ..) = &step
                && let Some(session) = self.sessions.get_mut(sid)
            {
                session.active = None;
                let mut refusal = e.clone();
                crate::model_error::project("", &mut refusal, &Value::Null);
                return vec![Out::Client(
                    json!({"jsonrpc":"2.0","id":id,"error":refusal}),
                )];
            }
            return vec![Out::Client(json!({"jsonrpc":"2.0","id":id,"error":e}))];
        }
        match step {
            Pending::Init => {
                let info = &v["serverInfo"];
                if !info["name"].is_string() || !info["version"].is_string() {
                    return vec![error(id, -32603, "Invalid MSP handshake")];
                }
                self.ready = true;
                self.mcp = v["grantedCapabilities"]
                    .as_array()
                    .is_some_and(|a| a.iter().any(|k| k == "sessionMcp"));
                let mut caps = json!({"prompt":{"image":{}},"title":{},"list":{},"fork":{},"additionalDirectories":{},"systemPrompt":{}});
                caps["_meta"] = json!({STEERING: STEERING_VERSION});
                if self.mcp {
                    caps["mcp"] = json!({"http":{},"stdio":{}});
                }
                let mut out = vec![
                    Out::Host(json!({"jsonrpc":"2.0","method":"initialized"})),
                    result(
                        id,
                        json!({"protocolVersion":2,"info":info,"capabilities":{"session":caps}}),
                    ),
                ];
                // Seed subscription quota from the host's last observation.
                let quota_id = command();
                self.calls
                    .insert(quota_id.clone(), (Value::Null, Pending::Quota));
                out.push(Out::Host(
                    json!({"jsonrpc":"2.0","id":quota_id,"method":"usage/read","params":{}}),
                ));
                out
            }
            Pending::New => {
                let s = &v["session"];
                let Some(sid) = s["sessionId"].as_str().filter(|s| !s.is_empty()) else {
                    return vec![error(id, -32603, "No MSP session id")];
                };
                self.send(
                    id,
                    Pending::Models(s.clone()),
                    "model/list",
                    json!({"sessionId":sid}),
                )
            }
            Pending::Models(s) => {
                let sid = s["sessionId"].as_str().unwrap();
                let options = setup::models(&s, v);
                self.sessions.insert(
                    sid.into(),
                    Session {
                        options: options.clone(),
                        ..Default::default()
                    },
                );
                vec![result(id, json!({"sessionId":sid,"configOptions":options}))]
            }
            Pending::Select(sid, model) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Model selection not accepted")];
                }
                if let Some(selector) = s.options.get_mut(0) {
                    selector["currentValue"] = model.into();
                }
                vec![result(id, json!({"configOptions":s.options}))]
            }
            Pending::Prompt(sid, content, retry) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if v["status"] != "accepted"
                    || v["commandId"] != key
                    || v["turnId"].as_str().is_none_or(str::is_empty)
                {
                    s.active = None;
                    return vec![error(id, -32603, "Prompt admission did not match request")];
                }
                // The admission reply, not the command id, identifies the work.
                s.active = v["turnId"].as_str().map(str::to_owned);
                s.message_id = Some(key.to_owned());
                s.tokens.start();
                if let Some(k) = retry {
                    s.receipts.insert(k, key.to_owned());
                }
                vec![
                    result(id, json!({"messageId":key})),
                    update(
                        &sid,
                        json!({"sessionUpdate":"user_message","messageId":key,"content":content}),
                    ),
                    update(
                        &sid,
                        json!({"sessionUpdate":"state_update","state":"running"}),
                    ),
                ]
            }
            Pending::Steer(sid, key, content, expected) => {
                if v["status"] != "accepted"
                    || v["commandId"] != key
                    || v["turnId"].as_str() != Some(expected.as_str())
                {
                    return vec![error(id, -32603, "Steering was not accepted")];
                }
                vec![
                    result(id, json!({"messageId":key})),
                    update(
                        &sid,
                        json!({"sessionUpdate":"user_message","messageId":key,"content":content}),
                    ),
                ]
            }
            Pending::Effort(sid, level) => {
                let Some(s) = self.sessions.get_mut(&sid) else {
                    return vec![error(id, -32002, "Session closed")];
                };
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Reasoning change was not accepted")];
                }
                if let Some(selector) = s
                    .options
                    .as_array_mut()
                    .into_iter()
                    .flatten()
                    .find(|o| o["configId"] == "thought_level")
                {
                    selector["currentValue"] = level.into();
                }
                vec![result(id, json!({"configOptions":s.options}))]
            }
            Pending::Quota => {
                let Some(usage) = v.get("usage").filter(|u| u.is_object()) else {
                    return vec![];
                };
                let quota = account::quota(usage);
                self.quota = Some(quota.clone());
                vec![Out::Client(
                    json!({"jsonrpc":"2.0","method":"quota/status_update","params":quota}),
                )]
            }
            Pending::List => {
                let sessions: Vec<_> = v["sessions"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|s| {
                        let sid = s["sessionId"].as_str()?;
                        Some(json!({
                            "sessionId": sid,
                            "title": s["title"].as_str().or_else(|| s["name"].as_str()),
                            "cwd": s["workspaceRoot"],
                            "updatedAt": s["updatedAt"],
                        }))
                    })
                    .collect();
                let mut body = json!({"sessions":sessions});
                if let Some(cursor) = v["nextCursor"].as_str() {
                    body["nextCursor"] = json!(cursor);
                }
                vec![result(id, body)]
            }
            Pending::Rename(sid, title) => {
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Rename was not accepted")];
                }
                let name = v["name"].as_str().unwrap_or(&title);
                let _ = sid;
                vec![result(id, json!({"title":name}))]
            }
            Pending::Resume => self.bind(id, v, false),
            Pending::Fork => self.bind(id, v, true),
            Pending::Compact(sid) => {
                if v["commandId"] != key {
                    return vec![error(
                        id,
                        -32603,
                        "Compaction acknowledgement did not match",
                    )];
                }
                let _ = sid;
                // Admission only: the outcome arrives as a compaction item. The
                // host result (accepted/noop + reason) passes through verbatim.
                vec![result(id, v.clone())]
            }
            Pending::Roster(sid) => {
                let _ = sid;
                vec![result(id, v.clone())]
            }
            Pending::Close(sid) => {
                if v["status"] != "accepted" || v["commandId"] != key {
                    return vec![error(id, -32603, "Session leave was not accepted")];
                }
                self.sessions.remove(&sid);
                let mut out = self.clear(&sid);
                out.push(result(id, json!({})));
                out
            }
        }
    }

    fn bind(&mut self, id: Value, v: &Value, fork: bool) -> Vec<Out> {
        let s = &v["session"];
        let Some(sid) = s["sessionId"].as_str().filter(|s| !s.is_empty()) else {
            return vec![error(id, -32603, "No MSP session id")];
        };
        let history = &v["history"];
        let mut out = lifecycle::history(sid, history);
        // A resume marks the replay boundary; a fork binds a new session without one.
        if !fork && history["mode"].as_str() != Some("none") {
            // vocab-allow: ACP replay_complete wire value
            out.push(update(sid, json!({"sessionUpdate":"replay_complete"})));
        }
        // A bound session reports its foreground state before the reply.
        out.push(update(
            sid,
            json!({"sessionUpdate":"state_update","state":"idle"}), // vocab-allow: ACP state_update wire value
        ));
        out.extend(self.send(
            id,
            Pending::Models(s.clone()),
            "model/list",
            json!({"sessionId":sid}),
        ));
        out
    }

    fn clear(&mut self, sid: &str) -> Vec<Out> {
        self.approvals.retain(|_, p| p["sessionId"] != sid);
        self.cancels.clear(sid)
    }

    fn agent(&mut self, f: Value) -> Vec<Out> {
        let Some(method) = f["method"].as_str() else {
            return f["id"]
                .as_str()
                .map_or_else(Vec::new, |key| self.reply(key, &f));
        };
        let p = &f["params"];
        let sid = p["sessionId"].as_str().unwrap_or_default();
        // Subscription usage is host-level, not tied to a session.
        // vocab-allow: MSP method name
        if method == "usage/changed" {
            let quota = account::quota(p);
            self.quota = Some(quota.clone());
            return vec![Out::Client(
                json!({"jsonrpc":"2.0","method":"quota/status_update","params":quota}),
            )];
        }
        if let Some(id) = f.get("id") {
            if method == "approval/request" && self.sessions.contains_key(sid) {
                return self.permission(id, p);
            }
            // vocab-allow: MSP method name
            if method == "userInput/request" && self.sessions.contains_key(sid) {
                return self.question(id, p);
            }
            return vec![Out::Host(
                json!({"jsonrpc":"2.0","id":id,"error":{"code":-32601,"message":"Method not supported"}}),
            )];
        }
        let Some(s) = self.sessions.get_mut(sid) else {
            return vec![];
        };
        // vocab-allow: MSP method name
        if method == "session/tokenUsage" {
            if s.active.is_some() && p["turnId"].as_str() == s.active.as_deref() {
                s.tokens.add(p);
            }
            return vec![];
        }
        // vocab-allow: MSP method name
        if method == "session/todoListChanged" {
            return project::plan(p)
                .map(|body| vec![update(sid, body)])
                .unwrap_or_default();
        }
        // vocab-allow: MSP method name
        if method == "turn/completed" {
            if s.active.is_none() || p["turnId"].as_str() != s.active.as_deref() {
                return vec![];
            }
            s.active = None;
            s.message_id = None;
            s.updates = updates::Updates::default();
            let work = s.tokens.work();
            let mut out = self.clear(sid);
            // vocab-allow: ACP state_update wire value
            let mut state = json!({"sessionUpdate":"state_update","state":"idle"});
            if let Some(work) = work {
                state["usage"] = work;
            }
            match p["terminal"].as_str() {
                Some("completed") => state["stopReason"] = "end_turn".into(),
                Some("cancelled") => state["stopReason"] = "cancelled".into(),
                _ => {
                    state["stopReason"] = "error".into();
                    let message = p["error"]["message"]
                        .as_str()
                        .or(p["reason"].as_str())
                        .unwrap_or("MSP prompt failed");
                    state["error"] =
                        json!({"code":-32603,"message":message,"data":{"error":p["error"]}});
                    crate::model_error::terminal("", &mut state);
                }
            }
            out.push(update(sid, state));
            return out;
        }
        let owner = p["item"]["turnId"]
            .as_str()
            .or_else(|| p["turnId"].as_str());
        // Compaction is session-level: a manual compaction item arrives after the
        // request ended, so it is not gated on the active request.
        let is_compaction = p["item"]["kind"].as_str() == Some("compaction");
        if !is_compaction
            && (s.active.is_none() || (owner.is_some() && owner != s.active.as_deref()))
        {
            return vec![];
        }
        let mut out: Vec<_> = s
            .updates
            .updates(method, p)
            .into_iter()
            .map(Out::Client)
            .collect();
        if !out.is_empty() {
            out.extend(self.cancels.observe(p));
        }
        out
    }
}

async fn write(w: &mut (impl AsyncWrite + Unpin), value: Value) -> io::Result<()> {
    let mut line = serde_json::to_vec(&value)?;
    line.push(b'\n');
    w.write_all(&line).await?;
    w.flush().await
}

async fn serve(program: &str, args: &[String]) -> io::Result<()> {
    let mut child = Command::new(program)
        .args(args)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut reader = BufReader::new(child.stdout.take().unwrap()).lines();
    let mut writer = child.stdin.take().unwrap();
    let mut stdin = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    let mut bridge = Bridge::default();
    loop {
        let next = bridge.deadlines.values().min().copied();
        let frames = tokio::select! {
            line=stdin.next_line()=> {
                let Some(line)=line? else{break};
                bridge.client(serde_json::from_str(&line)?)
            }
            line=reader.next_line()=> {
                let Some(line)=line? else{break};
                bridge.agent(serde_json::from_str(&line)?)
            }
            // no-poll: one deadline for the earliest outstanding cancellation.
            ()=async {if let Some(when)=next {tokio::time::sleep_until(when).await}}, if next.is_some()=>{
                let now=Instant::now();
                let mut out=vec![];
                bridge.deadlines.retain(|id,deadline|{
                    if *deadline>now{return true}
                    out.extend(bridge.cancels.expire(id));
                    false
                });
                out
            }
        };
        for frame in frames {
            match frame {
                Out::Client(f) => {
                    if f.get("method").is_none() {
                        bridge.deadlines.remove(&f["id"]);
                    }
                    write(&mut stdout, f).await?;
                }
                Out::Host(f) => write(&mut writer, f).await?,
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
    let (program, rest) = match args {
        [sep, program, rest @ ..] if sep == "--" && !program.is_empty() => (program, rest),
        _ => return Err("Expected msp -- PROGRAM [ARG]...".into()),
    };
    serve(program, rest)
        .await
        .map_err(|e| format!("MSP transport: {e}"))
}
