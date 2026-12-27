//! ACP lifecycle requests -> native cascade language-server calls.
use serde_json::{Value, json};

pub(super) const SERVICE: &str = "exa.language_server_pb.LanguageServerService";

pub(super) fn rpc(name: &str) -> String {
    format!("/{SERVICE}/{name}")
}

/// `session/new` -> StartCascade.
pub(super) fn start(p: &Value, agent_script: Option<&Value>) -> Result<Value, &'static str> {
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
    if let Some(script) = agent_script {
        request["agentScriptItem"] = script.clone();
    }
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

/// Extract an optional `systemPrompt` (`mode == "append"`) string from setup params.
pub(super) fn extract_system_prompt_append(p: &Value) -> Option<String> {
    let prompt = p.get("systemPrompt")?;
    if prompt.get("mode").and_then(Value::as_str) != Some("append") {
        return None;
    }
    let text = prompt
        .get("content")?
        .as_array()?
        .iter()
        .filter(|block| block.get("type").and_then(Value::as_str) == Some("text"))
        .filter_map(|block| block.get("text").and_then(Value::as_str))
        .collect::<Vec<_>>()
        .join("\n\n");
    (!text.trim().is_empty()).then_some(text)
}

/// Prompt sections the donor can populate between prompts (`featured_plugins`
/// fills in when its marketplace warmup lands), which moves every later byte of
/// the system instruction and busts the provider prefix cache. Titles are
/// matched verbatim against the donor's section registry.
const REMOVED_PROMPT_SECTIONS: [&str; 1] = ["featured_plugins"];

/// The `cascadeConfig` sent with every `SendUserCascadeMessage`. The donor
/// resolves the planner config per request (it clones the supplied override for
/// that execution and merges it over the cascade's base config); it is not a
/// sticky session setting, so a message without it would build the prompt with
/// the section again. `planModel` rides as a sibling when a model is set.
/// Key order is insertion order (`preserve_order` is on workspace-wide) and is
/// part of the wire bytes; keep the removal slot ahead of `planModel`.
pub(super) fn planner_config(model: Option<&str>) -> Value {
    planner_config_with_prompt(model, None, None)
}

pub(super) fn prompt_section_anchor(agent_script: Option<&Value>) -> &str {
    agent_script
        .and_then(|script| {
            script["config"]["agentConfig"]["mixinConfig"]["promptSections"].as_array()
        })
        .and_then(|sections| {
            sections.iter().rev().find_map(|entry| {
                entry["custom"]["title"]
                    .as_str()
                    .or_else(|| entry["builtin"]["name"].as_str())
                    .or_else(|| entry["title"].as_str())
                    .or_else(|| entry["name"].as_str())
                    .filter(|name| !name.is_empty())
            })
        })
        .unwrap_or("conversation_transcript")
}

pub(super) fn planner_config_with_prompt(
    model: Option<&str>,
    append_prompt: Option<&str>,
    agent_script: Option<&Value>,
) -> Value {
    let mut sections = json!({
        "removePromptSections": REMOVED_PROMPT_SECTIONS,
    });
    if let Some(text) = append_prompt.filter(|t| !t.trim().is_empty()) {
        sections["addPromptSections"] = json!([{
            "promptSection": {
                "title": "client_instructions",
                "content": text,
            },
            "insertAfterSection": prompt_section_anchor(agent_script),
        }]);
    }
    let mut planner = json!({
        "promptSectionCustomizationConfig": sections,
    });
    if let Some(model) = model {
        planner["planModel"] = json!(model);
    }
    json!({"plannerConfig": planner})
}

/// `session/prompt` -> SendUserCascadeMessage (including `/compact` slash-command lowering).
pub(super) fn prompt(sid: &str, p: &Value) -> Result<Value, &'static str> {
    let mut text_parts = Vec::new();
    let mut items = Vec::new();
    let mut media = Vec::new();
    for block in p["prompt"].as_array().into_iter().flatten() {
        match block["type"].as_str() {
            Some("text") => {
                let text = block["text"].as_str().unwrap_or("");
                text_parts.push(text);
                items.push(json!({"text": text}));
            }
            Some("image") => {
                // Media.inlineData is a bytes field in the donor's JSON encoding.
                // The deprecated ImageData shape is silently read as an empty file.
                let data = block["data"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or("Missing image data")?;
                let mime = block["mimeType"]
                    .as_str()
                    .filter(|s| s.starts_with("image/"))
                    .ok_or("Missing image MIME type")?;
                media.push(json!({"inlineData": data, "mimeType": mime}));
            }
            _ => return Err("Unsupported prompt block"),
        }
    }
    if items.is_empty() {
        return Err("Expected a nonempty text prompt");
    }
    let joined = text_parts.join("\n");
    if joined.trim() == "/compact" {
        items = vec![json!({
            "item": {
                "slashCommand": {
                    "info": {
                        "name": "compact"
                    }
                }
            }
        })];
    }
    let mut request = json!({"cascadeId": sid, "items": items});
    if !media.is_empty() {
        request["media"] = Value::Array(media);
    }
    if let Some(key) = p["idempotencyKey"].as_str() {
        request["clientMessageId"] = json!(key);
    }
    request["cascadeConfig"] = planner_config(p["model"].as_str());
    // Admission only. The prompt receipt returns before the reply; the open
    // agent-state stream carries the text and the later completion.
    request["blocking"] = json!(false);
    request["propagateError"] = json!(true);
    Ok(request)
}

/// `session/fork` -> ForkConversation.
pub(super) fn fork(p: &Value, agent_script: Option<&Value>) -> Result<Value, &'static str> {
    let sid = p["sessionId"]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or("Missing sessionId")?;
    let mut request = json!({"sourceCascadeId": sid});
    if let Some(index) = p["cursorId"].as_str().and_then(|c| c.parse::<i64>().ok()) {
        request["forkAtStepIndex"] = json!(index);
    }
    if let Some(cwd) = p["cwd"].as_str().filter(|c| !c.is_empty()) {
        let uri = if cwd.starts_with("file://") {
            cwd.to_owned()
        } else {
            format!("file://{cwd}")
        };
        request["sourceWorkspaceUris"] = json!([uri]);
    }
    if let Some(script) = agent_script {
        request["agentScriptOverride"] = script.clone();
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

/// `auth/status` -> GetAuthStatus (empty body).
pub(super) fn auth_status() -> Value {
    json!({})
}

/// `session/delete` -> DeleteCascadeTrajectory.
pub(super) fn delete(sid: &str) -> Value {
    json!({"cascadeId": sid})
}

/// `session/status` / existence probe -> GetConversationMetadata.
pub(super) fn metadata(sid: &str) -> Value {
    json!({"conversationId": sid})
}

/// `session/set_title` -> UpdateConversationAnnotations with merge enabled.
pub(super) fn set_title(sid: &str, title: &str) -> Value {
    json!({
        "cascadeId": sid,
        "annotations": {"title": title},
        "mergeAnnotations": true,
    })
}

/// `session/archive` / `session/unarchive` -> UpdateConversationAnnotations.
pub(super) fn set_archived(sid: &str, archived: bool) -> Value {
    json!({
        "cascadeId": sid,
        "annotations": {"archived": archived},
        "mergeAnnotations": true,
    })
}

/// `GetCascadeTrajectorySteps` request body.
pub(super) fn trajectory_steps(sid: &str) -> Value {
    json!({"cascadeId": sid})
}

/// `terminal/cancel` -> CloseTerminal with force enabled.
pub(super) fn close_terminal(terminal_id: &str) -> Value {
    json!({"terminalId": terminal_id, "force": true})
}

/// Validate and normalize a client-supplied single-line session title.
pub(super) fn validate_title(raw: &str) -> Result<String, &'static str> {
    if raw.contains(['\n', '\r']) {
        return Err("Title must be a single line");
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Title must not be empty");
    }
    Ok(trimmed.to_owned())
}

/// Reactive updates stream subscription (working on this build).
pub(super) fn stream(sid: &str) -> Value {
    json!({"conversationId": sid, "subscriberId": uuid::Uuid::now_v7().to_string()})
}

/// Only an explicit allow-once grants a parked operation.
pub(super) fn answer(parked: &super::project::PendingInteraction, result: &Value) -> Value {
    let choice = &result["outcome"];
    let allow = choice["outcome"] == "selected" && choice["optionId"] == "allow";
    let mut interaction =
        json!({"trajectoryId": parked.trajectory_id, "stepIndex": parked.step_index});
    let kind = parked.kind.as_str();
    interaction[kind] = match kind {
        "mcp" | "runCommand" => json!({"confirm": allow}),
        "filePermission" => json!({
            "allow": allow, "scope": "PERMISSION_SCOPE_ONCE",
            "absolutePathUri": parked.spec["absolutePathUri"],
        }),
        "askQuestion" => json!({"cancelled":true}),
        "elicitation" => {
            let action = result["action"]
                .as_str()
                .filter(|action| matches!(*action, "accept" | "decline"))
                .unwrap_or("cancel");
            let mut response = json!({"action":action});
            if action == "accept"
                && let Some(content) = result.get("content")
            {
                response["contentJson"] = json!(content.to_string());
            }
            response
        }
        _ => json!({"allow": allow, "scope":"PERMISSION_SCOPE_ONCE"}),
    };
    json!({"cascadeId": parked.cascade_id, "interaction": interaction})
}

/// The question was released before presentation. An accepted answer is new
/// conversational input, not a second native interaction on the old step.
pub(super) fn answer_text(questions: &Value, result: &Value) -> Option<String> {
    if result["action"] != "accept" {
        return None;
    }
    let mut text = String::from("You asked:\n");
    for (i, q) in questions.as_array()?.iter().enumerate() {
        let answer = &result["content"][format!("q{i}")];
        let selected =
            if let Some(options) = q["options"].as_array().filter(|opts| !opts.is_empty()) {
                let ids = if q["isMultiSelect"] == true {
                    answer.as_array()?.as_slice()
                } else {
                    std::slice::from_ref(answer)
                };
                if ids.is_empty() || ids.len() > options.len() {
                    return None;
                }
                let mut labels = Vec::new();
                for (index, id) in ids.iter().enumerate() {
                    if !id.is_string() || ids[..index].contains(id) {
                        return None;
                    }
                    let option = options.iter().find(|o| o["id"] == *id)?;
                    labels.push(option["text"].as_str()?);
                }
                labels.join(", ")
            } else {
                answer.as_str()?.to_owned()
            };
        text.push_str(&format!(
            "{}\nMy answer: {selected}\n",
            q["question"].as_str()?
        ));
    }
    Some(text)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn prompt(model: Option<&str>) -> Value {
        let mut p = json!({"prompt": [{"type": "text", "text": "hello"}]});
        if let Some(model) = model {
            p["model"] = json!(model);
        }
        super::prompt("cas-1", &p).unwrap()["cascadeConfig"].clone()
    }

    #[test]
    fn every_prompt_removes_featured_plugins() {
        let config = prompt(None);
        assert_eq!(
            config,
            json!({"plannerConfig": {"promptSectionCustomizationConfig": {
                "removePromptSections": ["featured_plugins"],
            }}})
        );
    }

    #[test]
    fn model_rides_as_a_planner_sibling() {
        let config = prompt(Some(" MODEL "));
        assert_eq!(config["plannerConfig"]["planModel"], " MODEL ");
        assert_eq!(
            config["plannerConfig"]["promptSectionCustomizationConfig"]["removePromptSections"],
            json!(["featured_plugins"])
        );
        let session_override = planner_config(Some("other"));
        assert_eq!(session_override["plannerConfig"]["planModel"], "other");
    }

    #[test]
    fn cascade_config_is_byte_stable_across_prompts() {
        let first = serde_json::to_string(&prompt(None)).unwrap();
        let second = serde_json::to_string(
            &super::prompt(
                "cas-1",
                &json!({"prompt": [{"type": "text", "text": "hello"}], "idempotencyKey": "k2"}),
            )
            .unwrap()["cascadeConfig"],
        )
        .unwrap();
        assert_eq!(first, second);
        assert!(first.contains("featured_plugins"));
    }

    #[test]
    fn cascade_config_serializes_to_pinned_bytes() {
        // `Value` equality ignores key order; the provider prefix cache does not.
        assert_eq!(
            serde_json::to_string(&planner_config(None)).unwrap(),
            r#"{"plannerConfig":{"promptSectionCustomizationConfig":{"removePromptSections":["featured_plugins"]}}}"#
        );
        assert_eq!(
            serde_json::to_string(&planner_config(Some("m"))).unwrap(),
            r#"{"plannerConfig":{"promptSectionCustomizationConfig":{"removePromptSections":["featured_plugins"]},"planModel":"m"}}"#
        );
        assert_eq!(
            serde_json::to_string(&prompt(Some("m"))).unwrap(),
            serde_json::to_string(&planner_config(Some("m"))).unwrap()
        );
    }

    #[test]
    fn validate_title_trims_and_rejects_blank_or_multiline() {
        assert_eq!(validate_title("  My Title  ").unwrap(), "My Title");
        assert!(validate_title("").is_err());
        assert!(validate_title("   \t ").is_err());
        assert!(validate_title("line1\nline2").is_err());
        assert!(validate_title("line1\rline2").is_err());
    }

    #[test]
    fn lifecycle_builders_match_connect_shapes() {
        assert_eq!(delete("s1"), json!({"cascadeId": "s1"}));
        assert_eq!(metadata("s1"), json!({"conversationId": "s1"}));
        assert_eq!(
            set_title("s1", "Renamed"),
            json!({"cascadeId": "s1", "annotations": {"title": "Renamed"}, "mergeAnnotations": true})
        );
        assert_eq!(auth_status(), json!({}));
    }

    #[test]
    fn appended_prompt_anchors_after_custom_agent_or_default_section() {
        let default_cfg = planner_config_with_prompt(Some("m"), Some("extra rules"), None);
        assert_eq!(
            default_cfg["plannerConfig"]["promptSectionCustomizationConfig"]["addPromptSections"],
            json!([{
                "promptSection": {
                    "title": "client_instructions",
                    "content": "extra rules",
                },
                "insertAfterSection": "conversation_transcript",
            }])
        );

        let bridge = json!({
            "name": "bridge",
            "config": {
                "agentConfig": {
                    "mixinConfig": {
                        "promptSections": [
                            {"custom": {"title": "System Prompt", "content": "base"}}
                        ]
                    }
                }
            }
        });
        let custom_cfg = planner_config_with_prompt(Some("m"), Some("extra rules"), Some(&bridge));
        assert_eq!(
            custom_cfg["plannerConfig"]["promptSectionCustomizationConfig"]["addPromptSections"][0]
                ["insertAfterSection"],
            "System Prompt"
        );
    }
}
