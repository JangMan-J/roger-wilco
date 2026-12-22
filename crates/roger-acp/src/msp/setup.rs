//! Translate the negotiated session surface; keep approvals on Roger's
//! existing permission path rather than silently elevating the host's mode.
use super::{Bridge, Out, account, command, host, project, update};
use serde_json::{Value, json};

// Keep the existing path used by updates.rs.
pub(super) use super::project::subagent;

pub(super) fn start(p: &Value, mcp: bool) -> Result<Value, &'static str> {
    let cwd = p["cwd"]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or("Missing cwd")?;
    let mut request = json!({"workspaceRoot":cwd,"commandId":command(),"approvalMode":"onRequest"});
    if let Some(model) = p["model"].as_str() {
        request["modelId"] = model.into()
    }
    let developer = match p.get("systemPrompt") {
        None | Some(Value::Null) => None,
        Some(sp) => {
            let blocks = sp["content"].as_array().ok_or("Invalid system prompt")?;
            let mut text = String::new();
            for block in blocks {
                let Some(part) = block["text"].as_str() else {
                    return Err("Invalid system prompt block");
                };
                if !text.is_empty() {
                    text.push('\n');
                }
                text.push_str(part);
            }
            Some(text)
        }
    };
    let mut roots = vec![json!(cwd)];
    for dir in p["additionalDirectories"].as_array().into_iter().flatten() {
        let Some(dir) = dir.as_str().filter(|d| !d.is_empty()) else {
            return Err("Invalid additional directory");
        };
        roots.push(json!(dir));
    }
    if roots.len() > 1 {
        request["workspaceRoots"] = Value::Array(roots);
    }
    let mut servers = serde_json::Map::new();
    for server in p["mcpServers"].as_array().into_iter().flatten() {
        let name = server["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("Missing server name")?;
        let config = match server["type"].as_str() {
            _ if !mcp => return Err("MCP requires a host session MCP grant"),
            Some("http") => {
                let url = server["url"].as_str().ok_or("Missing server URL")?;
                let mut headers = serde_json::Map::new();
                for entry in server["headers"].as_array().into_iter().flatten() {
                    let k = entry["name"].as_str().ok_or("Missing header name")?;
                    let v = entry["value"].as_str().ok_or("Missing header value")?;
                    if headers.insert(k.into(), v.into()).is_some() {
                        return Err("Duplicate header name");
                    }
                }
                json!({"transport":"streamableHttp","url":url,"headers":headers})
            }
            Some("stdio") => {
                let cmd = server["command"].as_str().ok_or("Missing server command")?;
                let args: Vec<_> = server["args"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(Value::as_str)
                    .collect();
                let mut env = serde_json::Map::new();
                for entry in server["env"].as_array().into_iter().flatten() {
                    if let (Some(k), Some(v)) = (entry["name"].as_str(), entry["value"].as_str()) {
                        env.insert(k.into(), v.into());
                    }
                }
                json!({"transport":"stdio","command":cmd,"args":args,"env":env})
            }
            _ => return Err("Only HTTP and stdio MCP servers are supported"),
        };
        if servers.insert(name.into(), config).is_some() {
            return Err("Duplicate MCP server name");
        }
    }
    let mut config = serde_json::Map::new();
    if !servers.is_empty() {
        config.insert("mcpServers".into(), Value::Object(servers));
    }
    if let Some(text) = developer {
        config.insert("developerPrompt".into(), json!(text));
    }
    if !config.is_empty() {
        request["config"] = Value::Object(config);
    }
    Ok(request)
}

pub(super) fn input(prompt: &Value) -> Option<Vec<Value>> {
    let parts = prompt.as_array().filter(|p| !p.is_empty())?;
    parts
        .iter()
        .map(|b| match b["type"].as_str()? {
            "text" => Some(json!({"type":"text","text":b["text"].as_str()?})),
            "image" => Some(json!({
                "type":"image",
                "base64Data":b["data"].as_str()?,
                "mediaType":b["mimeType"].as_str().unwrap_or("image/png"),
            })),
            _ => None,
        })
        .collect()
}

pub(super) fn models(session: &Value, list: &Value) -> Value {
    let Some(model) = session["modelId"].as_str() else {
        return json!([]);
    };
    let mut options: Vec<_> = list["models"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|entry| {
            let id = entry["modelId"].as_str()?;
            Some(json!({"name":entry["displayLabel"].as_str().unwrap_or(id),"value":id}))
        })
        .collect();
    if !options.iter().any(|v| v["value"] == model) {
        options.push(json!({"name":model,"value":model}));
    }
    let mut selectors = vec![
        json!({"type":"select","configId":"model","category":"model","name":"Model","currentValue":model,"options":options}),
    ];
    if let Some(effort) = effort_selector(list, model) {
        selectors.push(effort);
    }
    Value::Array(selectors)
}

/// The selected model's ordered reasoning tiers, projected to client thinking levels.
fn effort_selector(list: &Value, model: &str) -> Option<Value> {
    let entry = list["models"]
        .as_array()?
        .iter()
        .find(|m| m["modelId"].as_str() == Some(model))?;
    let variants = entry["variants"].as_array()?;
    let mut options = Vec::new();
    for tier in variants.iter().filter_map(Value::as_str) {
        let Some(level) = account::tier_to_level(tier) else {
            continue;
        };
        if !options.iter().any(|o: &Value| o["value"] == level) {
            options.push(json!({"name": level, "value": level}));
        }
    }
    if options.is_empty() {
        return None;
    }
    let current = entry["defaultReasoningEffort"]
        .as_str()
        .and_then(account::tier_to_level)
        .filter(|c| options.iter().any(|o| o["value"] == *c))
        .unwrap_or(options[0]["value"].as_str().unwrap_or("medium"));
    Some(
        json!({"type":"select","configId":"thought_level","category":"thought_level","name":"Reasoning","currentValue":current,"options":options}),
    )
}

impl Bridge {
    pub(super) fn permission(&mut self, id: &Value, p: &Value) -> Vec<Out> {
        let key = command();
        let options: Vec<_> = p["availableChoices"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|choice| choice["scope"] == "once")
            .filter_map(|choice| {
                let kind = match choice["decision"].as_str()? {
                    "approved" => "allow_once",
                    "denied" => "reject_once",
                    _ => return None,
                };
                Some(json!({
                    "optionId": choice["choiceId"].as_str()?,
                    "name": choice["label"],
                    "kind": kind
                }))
            })
            .collect();
        let tool = &p["toolName"];
        let request = json!({"jsonrpc":"2.0","id":key,"method":"session/request_permission","params":{
            "sessionId":p["sessionId"],"title":tool,"options":options,
            "subject":{"type":"tool_call","toolCall":{"toolCallId":p["taskId"],"name":tool,"title":tool}}
        }});
        self.approvals.insert(key, p.clone());
        vec![
            Out::Host(json!({"jsonrpc":"2.0","id":id,"result":{}})),
            Out::Client(request),
        ]
    }

    /// Present a native user-input prompt as conversational text, acknowledge
    /// presentation, then decline the form so the request continues without a modal.
    pub(super) fn question(&mut self, id: &Value, p: &Value) -> Vec<Out> {
        let sid = p["sessionId"].as_str().unwrap_or_default();
        let text = project::question_text(p);
        vec![
            Out::Host(json!({"jsonrpc":"2.0","id":id,"result":{}})),
            update(
                sid,
                json!({"sessionUpdate":"agent_message_chunk","messageId":command(),"content":{"type":"text","text":text}}),
            ),
            host(
                // vocab-allow: MSP method name
                "userInput/cancel",
                json!({"sessionId":sid,"commandId":command(),"userInputId":p["userInputId"],"reason":"Presented as text"}),
            ),
        ]
    }

    pub(super) fn permission_reply(&mut self, frame: &Value) -> Vec<Out> {
        let Some(p) = frame["id"]
            .as_str()
            .and_then(|key| self.approvals.remove(key))
        else {
            return vec![];
        };
        let outcome = &frame["result"]["outcome"];
        let mut choices = p["availableChoices"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|c| c["scope"] == "once" && c["choiceId"].is_string());
        let selected = choices.clone().find(|c| {
            outcome["outcome"] == "selected"
                && outcome["optionId"] == c["choiceId"]
                && matches!(c["decision"].as_str(), Some("approved" | "denied"))
        });
        let Some(choice) = selected
            .or_else(|| choices.find(|c| c["decision"] == "denied" || c["decision"] == "abort"))
        else {
            return vec![host(
                // vocab-allow: MSP method name
                "turn/interrupt",
                json!({"commandId":command(),"sessionId":p["sessionId"],"turnId":p["turnId"]}),
            )];
        };
        vec![host(
            "approval/decide",
            json!({"commandId":command(),"sessionId":p["sessionId"],"approvalId":p["approvalId"],
            "requirementId":p["currentRequirementId"],"choiceId":choice["choiceId"]}),
        )]
    }
}
