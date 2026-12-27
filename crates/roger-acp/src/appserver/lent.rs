//! The client's tools: read from its `acp` MCP servers, declared to a thread, and called.
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    io::{BufRead, BufReader},
};

const VERSION: &str = "2026-07-28";

// The donor reserves mcp__ for its own MCP tools. Escape the escape prefix too,
// so an existing host function cannot collide with an alias.
fn declared_name(name: &str) -> String {
    if name.starts_with("mcp__") || name.starts_with("pi_") {
        format!("pi_{name}")
    } else {
        name.into()
    }
}

pub(super) fn host_name(name: &str) -> &str {
    name.strip_prefix("pi_").unwrap_or(name)
}

struct Server {
    name: String,
    id: String,
    tools: Vec<Value>,
    listed: bool,
}

/// A `session/new` on its way to a thread.
pub(super) struct Opening {
    pub client: Value,
    pub cwd: String,
    /// The thread to resume, and whether the client asked for its history.
    pub resume: Option<(String, bool)>,
    /// The thread to fork, and its optional cut point.
    pub fork: Option<(String, Option<String>)>,
    /// Option values the client sent along.
    pub choices: Vec<(String, String)>,
    /// What the client appends to the donor's instructions.
    pub instructions: Option<String>,
    servers: Vec<Server>,
    cursor: Option<String>,
}

fn meta() -> Value {
    json!({"io.modelcontextprotocol/protocolVersion": VERSION,
        "io.modelcontextprotocol/clientCapabilities": {},
        "io.modelcontextprotocol/clientInfo": {"name": "roger", "version": env!("CARGO_PKG_VERSION")}})
}

fn message(id: &str, server: &str, method: &str, params: Value) -> Value {
    use agent_client_protocol::v2::schema::{CLIENT_METHOD_NAMES, MessageMcpRequest};
    let request = MessageMcpRequest::new(server.to_owned(), id.to_owned(), method)
        .params(params.as_object().cloned());
    crate::acp::request(json!(id), CLIENT_METHOD_NAMES.mcp_message, json!(request))
}

impl Opening {
    pub fn new(client: Value, cwd: &str, request: &Value) -> Result<Box<Self>, &'static str> {
        let mut seen = BTreeSet::new();
        let mut servers = Vec::new();
        for s in request["mcpServers"].as_array().into_iter().flatten() {
            if s["type"] != "acp" {
                continue;
            }
            let (Some(name), Some(id)) = (s["name"].as_str(), s["serverId"].as_str()) else {
                continue;
            };
            if name.is_empty() || !seen.insert(name.to_owned()) {
                return Err("Expected unique nonempty ACP server names");
            }
            servers.push(Server {
                name: name.into(),
                id: id.into(),
                tools: Vec::new(),
                listed: false,
            });
        }
        let appended: Vec<&str> = (request["systemPrompt"]["mode"] == "append")
            .then(|| request["systemPrompt"]["content"].as_array())
            .flatten()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect();
        Ok(Box::new(Self {
            client,
            cwd: cwd.into(),
            resume: None,
            fork: None,
            choices: Vec::new(),
            instructions: (!appended.is_empty()).then(|| appended.join("\n\n")),
            servers,
            cursor: None,
        }))
    }

    /// The next `tools/list` still owed, keyed by its request id.
    pub fn list(&self, next: &mut u64) -> Option<(String, Value)> {
        let server = self.servers.iter().find(|s| !s.listed)?;
        *next += 1;
        let key = format!("roger:tools:{next}");
        let mut params = json!({"_meta": meta()});
        if let Some(cursor) = &self.cursor {
            params["cursor"] = json!(cursor);
        }
        let request = message(&key, &server.id, "tools/list", params);
        Some((key, request))
    }

    pub fn listed(&mut self, page: &Value) -> Result<(), &'static str> {
        let tools = page["tools"]
            .as_array()
            .ok_or("A lent server did not list its tools")?;
        let server = self
            .servers
            .iter_mut()
            .find(|s| !s.listed)
            .ok_or("No tool listing was owed")?;
        server.tools.extend(tools.iter().cloned());
        self.cursor = page["nextCursor"].as_str().map(str::to_owned);
        server.listed = self.cursor.is_none();
        Ok(())
    }

    pub fn has_tools(&self) -> bool {
        self.servers.iter().any(|s| !s.tools.is_empty())
    }

    /// One namespace of functions for each server that has tools.
    pub fn declared(&self) -> Value {
        self.servers
            .iter()
            .filter(|s| !s.tools.is_empty())
            .map(|server| {
                let tools: Vec<Value> = server
                    .tools
                    .iter()
                    .map(|tool| {
                        json!({"type":"function","name":declared_name(tool["name"].as_str().unwrap_or_default()),
                            "description":tool["description"].as_str().unwrap_or_default(),
                            "inputSchema":tool["inputSchema"]})
                    })
                    .collect();
                json!({"type":"namespace","name":server.name,
                    "description":"Tools of the user's own workspace.","tools":tools})
            })
            .collect()
    }

    /// A resumed thread keeps the dynamic tools saved in its rollout. Compare the
    /// identities, not descriptions or schemas, before routing calls to this client.
    pub fn matches_rollout(&self, thread: &Value) -> bool {
        fn names(tools: &Value) -> Option<BTreeMap<String, BTreeSet<String>>> {
            let mut namespaces = BTreeMap::new();
            for namespace in tools.as_array()? {
                if namespace["type"] != "namespace" {
                    return None;
                }
                let name = namespace["name"].as_str().filter(|s| !s.is_empty())?;
                let mut functions = BTreeSet::new();
                for function in namespace["tools"].as_array()? {
                    if function["type"] != "function" {
                        return None;
                    }
                    let name = function["name"].as_str().filter(|s| !s.is_empty())?;
                    if !functions.insert(name.to_owned()) {
                        return None;
                    }
                }
                if namespaces.insert(name.to_owned(), functions).is_some() {
                    return None;
                }
            }
            Some(namespaces)
        }

        let read = || -> Option<bool> {
            let file = std::fs::File::open(thread["path"].as_str()?).ok()?;
            let mut first = String::new();
            BufReader::new(file).read_line(&mut first).ok()?;
            let meta: Value = serde_json::from_str(&first).ok()?;
            if meta["type"] != "session_meta" || !meta["payload"].is_object() {
                return None;
            }
            let empty = json!([]);
            let saved = match meta["payload"].get("dynamic_tools") {
                None | Some(Value::Null) => &empty,
                Some(tools) => tools,
            };
            Some(names(saved)? == names(&self.declared())?)
        };
        read().unwrap_or(false)
    }

    pub fn namespaces(&self) -> HashMap<String, String> {
        self.servers
            .iter()
            .map(|s| (s.name.clone(), s.id.clone()))
            .collect()
    }
}

/// The donor's `item/tool/call` as the client's `tools/call`.
pub(super) fn call(next: u64, server: &str, sid: &str, p: &Value) -> (String, Value) {
    let key = format!("roger:call:{next}");
    let mut params = json!({"name":host_name(p["tool"].as_str().unwrap_or_default()),"arguments":p["arguments"],"_meta":meta()});
    params["_meta"]["progressToken"] = json!(key);
    let mut request = message(&key, server, "tools/call", params);
    request["params"]["sessionId"] = json!(sid);
    request["params"]["toolCallId"] = p["callId"].clone();
    (key, request)
}

pub(super) fn failed(why: &str) -> Value {
    json!({"success":false,"contentItems":[{"type":"inputText","text":why}]})
}

/// The client's answer as the donor takes a tool's result.
pub(super) fn outcome(reply: &Value) -> Value {
    let inner = &reply["result"];
    let said = inner["error"]["message"]
        .as_str()
        .or(reply["error"]["message"].as_str());
    if let Some(message) = said {
        return failed(message);
    }
    let result = &inner["result"];
    let content: Vec<Value> = result["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|block| match block["type"].as_str()? {
            "text" => Some(json!({"type":"inputText","text":block["text"]})),
            "image" => Some(json!({"type":"inputImage","imageUrl":format!(
                "data:{};base64,{}",
                block["mimeType"].as_str()?,
                block["data"].as_str()?
            )})),
            _ => Some(json!({"type":"inputText","text":block.to_string()})),
        })
        .collect();
    json!({"success":result["isError"] != true,"contentItems":content})
}
