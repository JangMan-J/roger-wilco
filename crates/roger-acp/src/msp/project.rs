//! Project native MSP plans, subagents, and questions into ACP client updates.
use serde_json::{Value, json};

/// `session/todoListChanged` -> ACP `plan_update` (a whole-plan items object).
pub(super) fn plan(p: &Value) -> Option<Value> {
    let items = p["items"].as_array()?;
    let plan_id = p["sessionId"].as_str()?;
    let entries: Vec<_> = items
        .iter()
        .filter_map(|t| {
            let text = t["text"].as_str()?;
            let status = match t["status"].as_str()? {
                "pending" => "pending",
                "inProgress" => "in_progress",
                "completed" => "completed",
                "cancelled" => "cancelled",
                _ => return None,
            };
            Some(json!({"content":text,"status":status,"priority":"medium"}))
        })
        .collect();
    Some(json!({
        "sessionUpdate":"plan_update",
        "plan":{"type":"items","planId":plan_id,"entries":entries},
    }))
}

/// A native `subagent` item -> ACP `subagent_update` on its child session.
pub(super) fn subagent(item: &Value) -> Option<Value> {
    let child = item["childSessionId"].as_str()?;
    let state = match item["status"].as_str() {
        Some("completed") => json!({"state":"idle","stopReason":"end_turn"}), // vocab-allow: ACP state_update wire value
        Some("cancelled") | Some("failed") => json!({"state":"idle","stopReason":"cancelled"}), // vocab-allow: ACP state_update wire value
        _ => json!({"state":"running"}),
    };
    let mut body = json!({"sessionUpdate":"subagent_update","sessionId":child,"state":state});
    if let Some(name) = item["name"]
        .as_str()
        .or_else(|| item["displayLabel"].as_str())
    {
        body["title"] = json!(name);
    }
    if let Some(objective) = item["objective"].as_str() {
        body["description"] = json!(objective);
    }
    Some(body)
}

/// The form for a native user-input prompt. One property per question, keyed
/// by its id; every question is required, as the host requires every answer.
pub(super) fn question_form(p: &Value) -> Value {
    let mut properties = serde_json::Map::new();
    let mut required = vec![];
    let mut message = vec![];
    for q in p["questions"].as_array().into_iter().flatten() {
        let Some(id) = q["id"].as_str() else {
            continue;
        };
        let choices: Vec<_> = q["options"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|o| {
                let mut choice = json!({"const":o["label"],"title":o["label"]});
                if o["description"].is_string() {
                    choice["description"] = o["description"].clone();
                }
                choice
            })
            .collect();
        let selection = &q["selection"];
        let mut field = if selection["mode"] == "multiple" {
            let mut field = json!({"type":"array","items":{"anyOf":choices},
                "minItems":selection["minSelections"].as_u64().unwrap_or(1)});
            if let Some(max) = selection["maxSelections"].as_u64() {
                field["maxItems"] = json!(max);
            }
            field
        } else {
            json!({"type":"string","oneOf":choices})
        };
        field["title"] = q["header"].clone();
        field["description"] = q["question"].clone();
        properties.insert(id.to_owned(), field);
        required.push(id);
        message.extend(q["question"].as_str());
    }
    let mut params = json!({"sessionId":p["sessionId"],"mode":"form","message":message.join("\n"),
        "requestedSchema":{"type":"object","properties":properties,"required":required}});
    if p["itemId"].is_string() {
        params["toolCallId"] = p["itemId"].clone();
    }
    params
}

/// The prompt for accepted form content, or `None` if it does not fit.
pub(super) fn answer_text(p: &Value, content: &Value) -> Option<String> {
    let mut text = String::from("You asked:\n");
    for q in p["questions"].as_array()? {
        let options = q["options"].as_array()?;
        let offered = |v: &Value| options.iter().any(|o| o["label"] == *v);
        let value = content.get(q["id"].as_str()?)?;
        let selection = &q["selection"];
        let picked = if selection["mode"] != "multiple" {
            std::slice::from_ref(value)
        } else {
            let picked = value.as_array()?;
            let min = selection["minSelections"].as_u64().unwrap_or(1);
            let max = selection["maxSelections"]
                .as_u64()
                .unwrap_or(options.len() as u64);
            let distinct = picked
                .iter()
                .enumerate()
                .all(|(i, v)| !picked[..i].contains(v));
            if !distinct || !(min..=max).contains(&(picked.len() as u64)) {
                return None;
            }
            picked
        };
        if !picked.iter().all(offered) {
            return None;
        }
        let labels: Vec<_> = picked.iter().filter_map(Value::as_str).collect();
        text.push_str(&format!(
            "{}\nMy answer: {}\n",
            q["question"].as_str()?,
            labels.join(", ")
        ));
    }
    Some(text)
}

/// Render a native user-input prompt as ordinary conversational text, for a
/// client that cannot answer a form.
pub(super) fn question_text(p: &Value) -> String {
    let mut text = String::from("The agent asks:\n");
    for q in p["questions"].as_array().into_iter().flatten() {
        if let Some(question) = q["question"].as_str() {
            text.push_str(question);
            text.push('\n');
        }
        for opt in q["options"].as_array().into_iter().flatten() {
            if let Some(label) = opt["label"].as_str() {
                text.push_str("  - ");
                text.push_str(label);
                text.push('\n');
            }
        }
    }
    text
}
