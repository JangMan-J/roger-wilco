//! The client's tools: read from its `acp` MCP servers, declared to a thread, and called.
use serde_json::{Value, json};
use std::collections::HashMap;

const VERSION: &str = "2026-07-28";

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
    json!({"jsonrpc":"2.0","id":id,"method":"mcp/message","params":{
        "serverId":server,"requestId":id,"method":method,"params":params}})
}

impl Opening {
    pub fn new(client: Value, cwd: &str, request: &Value) -> Box<Self> {
        let servers = request["mcpServers"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|s| s["type"] == "acp")
            .filter_map(|s| {
                Some(Server {
                    name: s["name"].as_str()?.into(),
                    id: s["serverId"].as_str()?.into(),
                    tools: Vec::new(),
                    listed: false,
                })
            })
            .collect();
        let appended: Vec<&str> = (request["systemPrompt"]["mode"] == "append")
            .then(|| request["systemPrompt"]["content"].as_array())
            .flatten()
            .into_iter()
            .flatten()
            .filter_map(|block| block["text"].as_str())
            .collect();
        Box::new(Self {
            client,
            cwd: cwd.into(),
            resume: None,
            instructions: (!appended.is_empty()).then(|| appended.join("\n\n")),
            servers,
            cursor: None,
        })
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
                        json!({"type":"function","name":tool["name"],
                            "description":tool["description"].as_str().unwrap_or_default(),
                            "inputSchema":tool["inputSchema"]})
                    })
                    .collect();
                json!({"type":"namespace","name":server.name,
                    "description":"Tools of the user's own workspace.","tools":tools})
            })
            .collect()
    }

    pub fn lends(&self) -> bool {
        !self.servers.is_empty()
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
    let params = json!({"name":p["tool"],"arguments":p["arguments"],"_meta":meta()});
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
