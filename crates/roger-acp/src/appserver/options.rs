//! What a session would start with, and the choices a client sends along with its setup.
use serde_json::{Value, json};
use std::{collections::HashSet, path::Path};

/// A `session/options` request on its way through the donor's read-only calls.
pub(super) struct Preview {
    pub client: Value,
    pub cwd: String,
    /// The saved session asked about; `None` for a new one.
    pub session: Option<String>,
    pub model: Option<String>,
    pub effort: Option<String>,
}

impl Preview {
    pub fn new(client: Value, p: &Value) -> Result<Self, &'static str> {
        let cwd = p["cwd"].as_str().filter(|c| Path::new(c).is_absolute());
        Ok(Self {
            client,
            cwd: cwd.ok_or("cwd must be an absolute path")?.into(),
            session: p["sessionId"].as_str().map(str::to_owned),
            model: None,
            effort: None,
        })
    }

    /// Keep what is already known; `model` and `effort` name the donor's fields.
    pub fn learn(&mut self, from: &Value, model: &str, effort: &str) {
        let read = |field: &str| from[field].as_str().map(str::to_owned);
        self.model = self.model.take().or_else(|| read(model));
        self.effort = self.effort.take().or_else(|| read(effort));
    }
}

/// The ID choices of a setup request, in order. Only the form is checked here:
/// a choice the session does not offer is ignored later.
pub(super) fn initial(p: &Value) -> Result<Vec<(String, String)>, &'static str> {
    const MALFORMED: &str = "Malformed configOptions";
    if p["configOptions"].is_null() {
        return Ok(Vec::new());
    }
    let mut seen = HashSet::new();
    let mut choices = Vec::new();
    for entry in p["configOptions"].as_array().ok_or(MALFORMED)? {
        let id = entry["configId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .ok_or(MALFORMED)?;
        if !seen.insert(id) {
            return Err("Duplicate configId");
        }
        // This adapter offers only ID selectors. Still validate unsupported boolean choices.
        match (entry["type"].as_str(), &entry["value"]) {
            (Some("id"), Value::String(value)) => choices.push((id.into(), value.clone())),
            (Some("boolean"), Value::Bool(_)) => {}
            _ => return Err(MALFORMED),
        }
    }
    Ok(choices)
}

pub(super) fn offers_effort(model: &Value, effort: &str) -> bool {
    model["supportedReasoningEfforts"]
        .as_array()
        .is_some_and(|list| list.iter().any(|entry| entry["reasoningEffort"] == effort))
}

/// The donor's own commands that work as a prompt.
pub(super) fn commands() -> Value {
    json!([{"type":"command","name":"compact",
        "description":"Summarize the conversation to free up context"}])
}
