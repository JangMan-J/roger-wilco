//! Translate the negotiated session surface; keep approvals on Roger's
//! existing permission path rather than silently elevating the host's mode.
use super::{Bridge, Out, command, host};
use serde_json::{Value, json};

pub(super) fn start(p: &Value, mcp: bool) -> Result<Value, &'static str> {
    let cwd = p["cwd"]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or("Missing cwd")?;
    let mut request = json!({"workspaceRoot":cwd,"commandId":command(),"approvalMode":"onRequest"});
    if let Some(model) = p["model"].as_str() {
        request["modelId"] = model.into()
    }
    if p.get("systemPrompt").is_some_and(|v| !v.is_null())
        || p["additionalDirectories"]
            .as_array()
            .is_some_and(|v| !v.is_empty())
    {
        return Err("Unsupported session overrides");
    }
    let mut servers = serde_json::Map::new();
    for server in p["mcpServers"].as_array().into_iter().flatten() {
        if !mcp || server["type"] != "http" {
            return Err("Only negotiated HTTP MCP servers are supported");
        }
        let name = server["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .ok_or("Missing server name")?;
        let url = server["url"].as_str().ok_or("Missing server URL")?;
        let mut headers = serde_json::Map::new();
        for entry in server["headers"].as_array().into_iter().flatten() {
            let k = entry["name"].as_str().ok_or("Missing header name")?;
            let v = entry["value"].as_str().ok_or("Missing header value")?;
            if headers.insert(k.into(), v.into()).is_some() {
                return Err("Duplicate header name");
            }
        }
        let config = json!({"transport":"streamableHttp","url":url,"headers":headers});
        if servers.insert(name.into(), config).is_some() {
            return Err("Duplicate MCP server name");
        }
    }
    if !servers.is_empty() {
        request["config"] = json!({"mcpServers":servers})
    }
    Ok(request)
}

pub(super) fn input(prompt: &Value) -> Option<Vec<Value>> {
    let parts = prompt.as_array().filter(|p| !p.is_empty())?;
    parts
        .iter()
        .map(|b| match b["type"].as_str()? {
            "text" => Some(json!({"type":"text","text":b["text"].as_str()?})),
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
    json!([{"type":"select","configId":"model","category":"model","name":"Model","currentValue":model,"options":options}])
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
