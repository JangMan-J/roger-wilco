//! ACP lifecycle requests -> native cascade language-server calls.
use serde_json::{Value, json};

pub(super) const SERVICE: &str = "exa.language_server_pb.LanguageServerService";

pub(super) fn rpc(name: &str) -> String {
    format!("/{SERVICE}/{name}")
}

/// `session/new` -> StartCascade.
pub(super) fn start(p: &Value) -> Result<Value, &'static str> {
    let cwd = p["cwd"]
        .as_str()
        .filter(|v| !v.is_empty())
        .ok_or("Missing cwd")?;
    let uri = if cwd.starts_with("file://") {
        cwd.to_owned()
    } else {
        format!("file://{cwd}")
    };
    let mut request = json!({
        "source": "CORTEX_TRAJECTORY_SOURCE_CLI",
        "trajectoryType": "CORTEX_TRAJECTORY_TYPE_CASCADE",
        "interactionMode": "INTERACTION_MODE_INTERACTIVE",
        "workspaceUris": [uri],
    });
    if let Some(model) = p["model"].as_str() {
        request["requestedModel"] = json!(model);
    }
    let mut roots = vec![json!(uri)];
    for dir in p["additionalDirectories"].as_array().into_iter().flatten() {
        if let Some(dir) = dir.as_str().filter(|d| !d.is_empty()) {
            roots.push(json!(if dir.starts_with("file://") {
                dir.to_owned()
            } else {
                format!("file://{dir}")
            }));
        }
    }
    if roots.len() > 1 {
        request["overrideWorkspaceUris"] = Value::Array(roots);
    }
    Ok(request)
}

/// `session/prompt` -> SendUserCascadeMessage.
pub(super) fn prompt(sid: &str, p: &Value) -> Result<Value, &'static str> {
    let mut items = Vec::new();
    for block in p["prompt"].as_array().into_iter().flatten() {
        match block["type"].as_str() {
            Some("text") => items.push(json!({"text": block["text"].as_str().unwrap_or("")})),
            Some("image") => {
                // Images travel as media, not text.
                continue;
            }
            _ => return Err("Unsupported prompt block"),
        }
    }
    if items.is_empty() {
        return Err("Expected a nonempty text prompt");
    }
    let mut request = json!({"cascadeId": sid, "items": items});
    let mut media = Vec::new();
    for block in p["prompt"].as_array().into_iter().flatten() {
        if block["type"].as_str() == Some("image") {
            media.push(json!({
                "imageData": {
                    "base64": block["data"].as_str().unwrap_or(""),
                    "mimeType": block["mimeType"].as_str().unwrap_or("image/png"),
                }
            }));
        }
    }
    if !media.is_empty() {
        request["media"] = Value::Array(media);
    }
    if let Some(key) = p["idempotencyKey"].as_str() {
        request["clientMessageId"] = json!(key);
    }
    if let Some(model) = p["model"].as_str() {
        request["cascadeConfig"] = json!({"plannerConfig": {"planModel": model}});
    }
    // Admission only. The prompt receipt returns before the reply; the open
    // agent-state stream carries the text and the later completion.
    request["blocking"] = json!(false);
    request["propagateError"] = json!(true);
    Ok(request)
}

/// `session/fork` -> ForkConversation.
pub(super) fn fork(p: &Value) -> Result<Value, &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let mut request = json!({"sourceCascadeId": sid});
    if let Some(index) = p["cursorId"].as_str().and_then(|c| c.parse::<i64>().ok()) {
        request["forkAtStepIndex"] = json!(index);
    }
    Ok(request)
}

/// `session/resume` -> LoadTrajectory.
pub(super) fn resume(p: &Value) -> Result<Value, &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    Ok(json!({"cascadeId": sid}))
}

/// `session/list` -> GetAllCascadeTrajectories.
pub(super) fn list() -> Value {
    json!({"excludeSubtrajectories": true})
}

/// `session/rewind` -> RevertToCascadeStep.
pub(super) fn rewind(p: &Value) -> Result<Value, &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let index = p["cursorId"]
        .as_str()
        .and_then(|c| c.parse::<i64>().ok())
        .ok_or("Expected a numeric step cursor")?;
    Ok(json!({"cascadeId": sid, "stepIndex": index, "conversationOnly": true}))
}

/// `session/close` stops the invocation and its background work.
/// The cascade itself stays in place so a later resume can load it.
pub(super) fn close(sid: &str) -> Value {
    json!({"cascadeId": sid, "killBackgroundTasks": true})
}

/// `tool_call/cancel` -> CancelCascadeSteps for the selected step indices.
pub(super) fn cancel_steps(sid: &str, indices: &[i64]) -> Value {
    json!({"cascadeId": sid, "stepIndices": indices})
}

/// `session/cancel` -> CancelCascadeInvocation for the whole invocation.
pub(super) fn cancel_turn(sid: &str) -> Value {
    json!({"cascadeId": sid})
}

/// `quota/status` -> RetrieveUserQuotaSummary (empty body).
pub(super) fn quota() -> Value {
    json!({})
}

/// Reactive updates stream subscription (working on this build).
pub(super) fn stream(sid: &str) -> Value {
    json!({"conversationId": sid, "subscriberId": uuid::Uuid::now_v7().to_string()})
}

/// Permit-by-default: answer a parked permission step allow-once, no prompts.
pub(super) fn answer(parked: &super::project::PendingInteraction) -> Value {
    let mut interaction =
        json!({"trajectoryId": parked.trajectory_id, "stepIndex": parked.step_index});
    match parked.kind.as_str() {
        "mcp" | "runCommand" => {
            interaction[parked.kind.as_str()] = json!({"confirm": true});
        }
        "filePermission" => {
            interaction["filePermission"] = json!({
                "allow": true,
                "scope": "PERMISSION_SCOPE_ONCE",
                "absolutePathUri": parked.path.clone().unwrap_or_default(),
            });
        }
        // Questions are cancelled outright; the caller also stops the prompt,
        // because the donor tends to start a fresh one after a cancel.
        "askQuestion" => {
            interaction["askQuestion"] = json!({"cancelled": true});
        }
        "elicitation" => {
            interaction["elicitation"] = json!({"action": "cancel"});
        }
        _ => {
            interaction["permission"] = json!({"allow": true, "scope": "PERMISSION_SCOPE_ONCE"});
        }
    }
    json!({"cascadeId": parked.cascade_id, "interaction": interaction})
}

/// Return the client's elicitation answer to the donor so its work continues
/// with the requested information.
pub(super) fn elicitation_answer(
    parked: &super::project::PendingInteraction,
    action: &str,
    content: Option<&Value>,
) -> Value {
    let mut alternative = json!({"action": action});
    if let Some(content) = content {
        alternative["contentJson"] = json!(content.to_string());
    }
    json!({
        "cascadeId": parked.cascade_id,
        "interaction": {
            "trajectoryId": parked.trajectory_id,
            "stepIndex": parked.step_index,
            "elicitation": alternative,
        },
    })
}
