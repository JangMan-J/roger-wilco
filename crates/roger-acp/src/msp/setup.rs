//! Translate the negotiated session surface; keep approvals on Roger's
//! existing permission path rather than silently elevating the host's mode.
use super::{Bridge, Out, Work, account, command, host, project, update};
use serde_json::{Value, json};

// Keep the existing path used by updates.rs.
pub(super) use super::project::subagent;

pub(super) const DEFAULT_MODE: &str = "onRequest";

/// MSP's closed approval modes, in order of how much runs without asking.
const MODES: [(&str, &str, &str); 4] = [
    (
        "onRequest",
        "Ask when needed",
        "Work in the sandbox; review protected writes and network access",
    ),
    (
        "promptUnmatched",
        "Ask for unlisted actions",
        "Review every action no rule allows",
    ),
    (
        "denyUnmatched",
        "Deny unlisted actions",
        "Refuse every action no rule allows, without asking",
    ),
    ("allowAll", "Allow everything", "Never ask before an action"),
];

pub(super) fn known_mode(mode: &Value) -> Option<String> {
    let mode = mode.as_str()?;
    MODES.iter().any(|m| m.0 == mode).then(|| mode.into())
}

pub(super) fn approval_mode(session: &Value) -> Option<String> {
    known_mode(&session["approvalMode"]["mode"])
}

fn mode_selector(mode: &str) -> Value {
    let options: Vec<_> = MODES
        .iter()
        .map(|(value, name, description)| {
            json!({"value":value,"name":name,"description":description})
        })
        .collect();
    json!({
        "type": "select",
        "configId": "mode",
        "category": "mode",
        "name": "Approval mode",
        "currentValue": mode,
        "options": options
    })
}

pub(super) struct SetupExtras {
    pub model: Option<String>,
    pub thought_level: Option<String>,
    pub mode: Option<String>,
    pub developer_prompt: Option<String>,
    pub workspace_roots: Vec<Value>,
    pub mcp_servers: serde_json::Map<String, Value>,
}

fn validate_initial_options(p: &Value) -> Result<(), &'static str> {
    let Some(raw) = p.get("configOptions").filter(|v| !v.is_null()) else {
        return Ok(());
    };
    let entries = raw.as_array().ok_or("Invalid configOptions")?;
    let mut seen = std::collections::HashSet::new();
    for entry in entries {
        let Some(id) = entry["configId"].as_str().filter(|s| !s.is_empty()) else {
            return Err("Missing configId in configOptions");
        };
        if !seen.insert(id) {
            return Err("Duplicate configId in configOptions");
        }
        match entry["type"].as_str() {
            Some("id") if entry["value"].is_string() => {}
            Some("boolean") if entry["value"].is_boolean() => {}
            Some("id" | "boolean") => return Err("Invalid config option value"),
            _ => return Err("Unsupported config option type"),
        }
    }
    Ok(())
}

fn chosen<'a>(p: &'a Value, config: &str) -> Option<&'a Value> {
    p["configOptions"]
        .as_array()?
        .iter()
        .find(|entry| entry["configId"] == config && entry["type"] == "id")
        .map(|entry| &entry["value"])
}

fn developer_prompt(p: &Value) -> Result<Option<String>, &'static str> {
    match p.get("systemPrompt") {
        None | Some(Value::Null) => Ok(None),
        Some(sp) => {
            if sp["mode"].as_str() == Some("override") {
                return Err("System prompt override mode is not supported");
            }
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
            Ok(Some(text))
        }
    }
}

pub(super) fn extract_extras(
    p: &Value,
    mcp: bool,
    require_cwd: bool,
) -> Result<SetupExtras, &'static str> {
    validate_initial_options(p)?;
    let mut workspace_roots = Vec::new();
    if let Some(cwd) = p["cwd"].as_str().filter(|v| !v.is_empty()) {
        workspace_roots.push(json!(cwd));
    } else if require_cwd {
        return Err("Missing cwd");
    }
    for dir in p["additionalDirectories"].as_array().into_iter().flatten() {
        let Some(dir) = dir.as_str().filter(|d| !d.is_empty()) else {
            return Err("Invalid additional directory");
        };
        if workspace_roots.is_empty() {
            return Err("Additional directories require cwd");
        }
        workspace_roots.push(json!(dir));
    }
    // ACPv2 requires unknown or unoffered initial config values to be ignored.
    let mode = chosen(p, "mode").and_then(known_mode);
    let thought_level = chosen(p, "thought_level")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    let model = p["model"]
        .as_str()
        .or_else(|| chosen(p, "model")?.as_str())
        .filter(|s| !s.is_empty())
        .map(str::to_owned);
    Ok(SetupExtras {
        model,
        thought_level,
        mode,
        developer_prompt: developer_prompt(p)?,
        workspace_roots,
        mcp_servers: mcp_servers(p, mcp)?,
    })
}

pub(super) fn apply_config(request: &mut Value, extras: &SetupExtras) {
    let mut config = serde_json::Map::new();
    if !extras.mcp_servers.is_empty() {
        config.insert(
            "mcpServers".into(),
            Value::Object(extras.mcp_servers.clone()),
        );
    }
    if let Some(text) = &extras.developer_prompt {
        config.insert("developerPrompt".into(), json!(text));
    }
    if !config.is_empty() {
        request["config"] = Value::Object(config);
    }
}

pub(super) fn start(p: &Value, mcp: bool) -> Result<(Value, SetupExtras), &'static str> {
    let extras = extract_extras(p, mcp, true)?;
    let mode = extras.mode.as_deref().unwrap_or(DEFAULT_MODE);
    let mut request = json!({
        "workspaceRoot": extras.workspace_roots[0],
        "commandId": command(),
        "approvalMode": mode
    });
    if let Some(model) = &extras.model {
        request["modelId"] = model.clone().into();
    }
    if extras.workspace_roots.len() > 1 {
        request["workspaceRoots"] = Value::Array(extras.workspace_roots.clone());
    }
    apply_config(&mut request, &extras);
    Ok((request, extras))
}

pub(super) fn mcp_servers(
    p: &Value,
    mcp: bool,
) -> Result<serde_json::Map<String, Value>, &'static str> {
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
    Ok(servers)
}

pub(super) fn input(prompt: &Value) -> Result<Vec<Value>, &'static str> {
    let parts = prompt
        .as_array()
        .filter(|p| !p.is_empty())
        .ok_or("Expected supported, nonempty prompt blocks")?;
    let mut skill_selector: Option<&str> = None;
    let mut skill_args = Vec::new();
    let mut items = Vec::with_capacity(parts.len());
    for (idx, b) in parts.iter().enumerate() {
        match b["type"].as_str() {
            Some("skill") => {
                if idx != 0 || skill_selector.is_some() {
                    return Err("At most one position-0 skill block is supported");
                }
                let name = b["name"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or("Missing skill name")?;
                skill_selector = Some(name);
            }
            Some("text") => {
                let text = b["text"]
                    .as_str()
                    .ok_or("Expected supported, nonempty prompt blocks")?;
                if skill_selector.is_some() {
                    if !text.is_empty() {
                        skill_args.push(text.to_owned());
                    }
                } else {
                    items.push(json!({"type":"text","text":text}));
                }
            }
            Some("resource_link") => {
                b["uri"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or("Invalid resource_link")?;
                b["name"].as_str().ok_or("Invalid resource_link")?;
                // MSP has no link block. Keep client metadata out of model
                // input and escape @ so names cannot become file mentions.
                let mut link = b.as_object().ok_or("Invalid resource_link")?.clone();
                link.remove("_meta");
                let reference = serde_json::to_string(&link)
                    .map_err(|_| "Invalid resource_link")?
                    .replace('@', "\\u0040");
                let text = format!("Resource link: {reference}");
                if skill_selector.is_some() {
                    skill_args.push(text);
                } else {
                    items.push(json!({"type":"text","text":text}));
                }
            }
            Some("resource") => {
                let r = b["resource"].as_object().ok_or("Invalid resource block")?;
                let uri = r
                    .get("uri")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or("Missing resource uri")?;
                if let Some(text) = r.get("text").and_then(Value::as_str) {
                    let safe_uri = uri.replace('@', "\\u0040");
                    let formatted = format!("Resource ({safe_uri}):\n{text}");
                    if skill_selector.is_some() {
                        skill_args.push(formatted);
                    } else {
                        items.push(json!({"type":"text","text":formatted}));
                    }
                } else if let Some(blob) = r.get("blob").and_then(Value::as_str) {
                    if r.get("mimeType").and_then(Value::as_str) != Some("application/pdf") {
                        return Err(
                            "Only text resources and application/pdf blob resources are supported",
                        );
                    }
                    if skill_selector.is_some() {
                        return Err("Skill submissions accept only text arguments and image media");
                    }
                    let name = uri
                        .rsplit('/')
                        .next()
                        .filter(|s| !s.is_empty())
                        .unwrap_or("document.pdf");
                    items.push(json!({
                        "type": "document",
                        "name": name,
                        "mediaType": "application/pdf",
                        "base64Data": blob,
                    }));
                } else {
                    return Err("Invalid resource contents");
                }
            }
            Some("image") => {
                let data = b["data"].as_str().ok_or("Missing image data")?;
                items.push(json!({
                    "type":"image",
                    "base64Data":data,
                    "mediaType":b["mimeType"].as_str().unwrap_or("image/png"),
                }));
            }
            _ => return Err("Expected supported, nonempty prompt blocks"),
        }
    }
    if let Some(selector) = skill_selector {
        let mut part = json!({"type":"skill","selector":selector});
        let joined = skill_args.join("\n").trim().to_owned();
        if !joined.is_empty() {
            part["arguments"] = json!(joined);
        }
        items.insert(0, part);
    }
    Ok(items)
}

/// The model, reasoning and approval-mode selectors. `standing` is the host's
/// session-default tier where Roger knows it.
pub(super) fn models(
    session: &Value,
    list: &Value,
    standing: Option<&str>,
    mode: Option<&str>,
) -> Value {
    let mode = mode.map(mode_selector);
    let Some(model) = session["modelId"].as_str().filter(|m| !m.is_empty()) else {
        return Value::Array(mode.into_iter().collect());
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
    if let Some(effort) = effort_selector(list, model, standing) {
        selectors.push(effort);
    }
    selectors.extend(mode);
    Value::Array(selectors)
}

/// The native tiers a model offers; none when it has no effort or does not say.
fn variants<'a>(list: &'a Value, model: &str) -> impl Iterator<Item = &'a str> {
    list["models"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(move |m| m["modelId"].as_str() == Some(model))
        .flat_map(|m| m["variants"].as_array().into_iter().flatten())
        .filter_map(Value::as_str)
}

/// The tier this model offers for a client level: `max` may only be `ultra`.
pub(super) fn tier<'a>(list: &'a Value, model: &str, level: &str) -> Option<&'a str> {
    let mut offered = variants(list, model).filter(|t| account::tier_to_level(t) == Some(level));
    let first = offered.next()?;
    let exact = account::level_to_tier(level);
    Some(if Some(first) == exact {
        first
    } else {
        offered.find(|t| Some(*t) == exact).unwrap_or(first)
    })
}

/// Whether the host may keep `standing` for this model: the model offers it,
/// or has no effort to choose.
pub(super) fn keeps(list: &Value, model: &str, standing: &str) -> bool {
    let mut offered = variants(list, model).peekable();
    offered.peek().is_none() || offered.any(|t| t == standing)
}

/// The selected model's ordered reasoning tiers, projected to client thinking
/// levels. Current is the standing tier if offered, else the model's default.
fn effort_selector(list: &Value, model: &str, standing: Option<&str>) -> Option<Value> {
    let mut options = Vec::new();
    for tier in variants(list, model) {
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
    let default = list["models"]
        .as_array()?
        .iter()
        .find(|m| m["modelId"].as_str() == Some(model))?["defaultReasoningEffort"]
        .as_str();
    let current = [standing, default]
        .into_iter()
        .flatten()
        .filter_map(account::tier_to_level)
        .find(|c| options.iter().any(|o| o["value"] == *c))
        .unwrap_or(options[0]["value"].as_str().unwrap_or("medium"));
    Some(
        json!({"type":"select","configId":"thought_level","category":"thought_level","name":"Reasoning","currentValue":current,"options":options}),
    )
}

fn as_text(p: &Value) -> Out {
    update(
        p["sessionId"].as_str().unwrap_or_default(),
        json!({"sessionUpdate":"agent_message_chunk","messageId":command(),"content":{"type":"text","text":project::question_text(p)}}),
    )
}

impl Bridge {
    pub(super) fn permission(&mut self, id: &Value, p: &Value) -> Vec<Out> {
        let key = command();
        let once = || {
            p["availableChoices"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|choice| choice["scope"] == "once")
        };
        // Real hosts can label their single-action refusal as `abort`.
        let refusal = if once().any(|c| c["decision"] == "denied") {
            "denied"
        } else {
            "abort"
        };
        let options: Vec<_> = once()
            .filter_map(|choice| {
                let kind = match choice["decision"].as_str()? {
                    "approved" => "allow_once",
                    said if said == refusal => "reject_once",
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
        let call_id = p["itemId"]
            .as_str()
            .filter(|s| !s.is_empty())
            .map(Value::from)
            .unwrap_or_else(|| p["taskId"].clone());
        let request = json!({"jsonrpc":"2.0","id":key,"method":"session/request_permission","params":{
            "sessionId":p["sessionId"],"title":tool,"options":options,
            "subject":{"type":"tool_call","toolCall":{"toolCallId":call_id,"name":tool,"title":tool}}
        }});
        self.approvals.insert(key, p.clone());
        vec![
            Out::Host(json!({"jsonrpc":"2.0","id":id,"result":{}})),
            Out::Client(request),
        ]
    }

    /// End the native work waiting on a user-input prompt and put the question
    /// to the person. A client without forms reads it as text and replies with
    /// its next prompt.
    pub(super) fn question(&mut self, id: &Value, p: &Value) -> Vec<Out> {
        let sid = p["sessionId"].as_str().unwrap_or_default();
        let mut out = vec![Out::Host(json!({"jsonrpc":"2.0","id":id,"result":{}}))];
        let same = |q: &Value| q["sessionId"] == sid && q["userInputId"] == p["userInputId"];
        let Some(session) = self.sessions.get_mut(sid) else {
            return out;
        };
        // The host re-issues pending prompts on subscribe; ask each one once.
        if self.questions.values().any(same) || session.asks.iter().any(same) {
            return out;
        }
        let working = !matches!(session.work, Work::Ready);
        if !self.form {
            out.push(as_text(p));
        }
        out.push(host(
            // vocab-allow: MSP method name
            "userInput/interrupt",
            json!({"sessionId":sid,"commandId":command(),"userInputId":p["userInputId"]}),
        ));
        if working {
            session.asks.push(p.clone());
        } else if self.form {
            out.push(self.ask(p.clone()));
        }
        out
    }

    pub(super) fn ask(&mut self, p: Value) -> Out {
        let key = command();
        let request = json!({"jsonrpc":"2.0","id":key,"method":"elicitation/create","params":project::question_form(&p)});
        self.questions.insert(key, p);
        Out::Client(request)
    }

    /// Declined and dismissed forms send nothing: the next prompt is theirs.
    pub(super) fn question_reply(&mut self, p: &Value, frame: &Value) -> Vec<Out> {
        // A client that cannot render the form answers with an error.
        if frame.get("error").is_some() {
            return vec![as_text(p)];
        }
        let result = &frame["result"];
        let sid = p["sessionId"].as_str().unwrap_or_default();
        match project::answer_text(p, &result["content"]) {
            Some(text) if result["action"] == "accept" && self.sessions.contains_key(sid) => {
                // Join the ordinary FIFO. There is no client prompt RPC to acknowledge.
                self.prompt(
                    sid,
                    Value::Null,
                    &json!({"prompt":[{"type":"text","text":text}]}),
                )
            }
            _ => vec![],
        }
    }

    /// Cancel the forms of a session that is closing.
    pub(super) fn withdraw_questions(&mut self, sid: &str) -> Vec<Out> {
        let mut out = vec![];
        self.questions.retain(|id, p| {
            if p["sessionId"] != sid {
                return true;
            }
            out.push(Out::Client(crate::acp::cancel(id.clone())));
            false
        });
        out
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
                && matches!(
                    c["decision"].as_str(),
                    Some("approved" | "denied" | "abort")
                )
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
