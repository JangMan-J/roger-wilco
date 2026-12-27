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
    pub policy: Value,
    pub tier: Option<String>,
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
            policy: Value::Null,
            tier: None,
        })
    }

    /// Keep what is already known; `model` and `effort` name the donor's fields.
    pub fn learn(&mut self, from: &Value, model: &str, effort: &str) {
        let read = |field: &str| from[field].as_str().map(str::to_owned);
        self.model = self.model.take().or_else(|| read(model));
        self.effort = self.effort.take().or_else(|| read(effort));
        if self.policy.is_null() {
            self.policy = from
                .get("approvalPolicy")
                .or_else(|| from.get("approval_policy"))
                .cloned()
                .unwrap_or_default();
        }
        self.tier = self
            .tier
            .take()
            .or_else(|| read("serviceTier"))
            .or_else(|| read("service_tier"));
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

#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Selected {
    pub model: String,
    pub effort: Option<String>,
    pub controls: Controls,
}

impl Selected {
    pub fn read(&mut self, reply: &Value, effort: &str) {
        if let Some(model) = reply["model"].as_str() {
            self.model = model.into();
        }
        if let Some(effort) = reply.get(effort) {
            self.effort = effort.as_str().map(str::to_owned);
        }
        self.controls.read(reply);
    }

    pub fn delta(&self, before: &Self) -> Value {
        let mut fields = json!({});
        if self.model != before.model {
            fields["model"] = json!(self.model);
        }
        if self.effort != before.effort && self.effort.is_some() {
            fields["effort"] = json!(self.effort);
        }
        if self.controls.policy != before.controls.policy {
            fields["approvalPolicy"] = self.controls.policy.clone();
        }
        if self.controls.tier != before.controls.tier {
            fields["serviceTier"] = json!(self.controls.tier);
        }
        fields
    }
}

const POLICIES: [(&str, &str); 3] = [
    ("on-request", "On request"),
    ("untrusted", "Untrusted"),
    ("never", "Never ask"),
];

#[derive(Clone, Default, PartialEq, Eq)]
pub(super) struct Controls {
    pub policy: Value,
    pub tier: Option<String>,
}

impl Controls {
    pub fn set_mode(&mut self, value: &str) -> bool {
        if !POLICIES.iter().any(|(id, _)| *id == value) {
            return false;
        }
        self.policy = json!(value);
        true
    }

    pub fn set_speed(&mut self, model: &Value, value: &str) -> bool {
        if tiers(model).next().is_none() || (value != "default" && !offers_tier(model, value)) {
            return false;
        }
        self.tier = (value != "default").then(|| value.into());
        true
    }

    pub fn clamp_speed(&mut self, model: &Value) {
        if self
            .tier
            .as_deref()
            .is_some_and(|tier| !offers_tier(model, tier))
        {
            self.tier = None;
        }
    }

    pub fn read(&mut self, reply: &Value) {
        if let Some(policy) = reply.get("approvalPolicy").filter(|value| !value.is_null()) {
            self.policy = policy.clone();
        }
        if let Some(tier) = reply.get("serviceTier") {
            self.tier = tier.as_str().map(str::to_owned);
        }
    }

    pub fn selectors(&self, model: &Value) -> Vec<Value> {
        let mut selectors = Vec::new();
        let policy = if self.policy.is_null() {
            Some("on-request")
        } else {
            self.policy.as_str()
        };
        if let Some(policy) = policy.filter(|value| POLICIES.iter().any(|(id, _)| id == value)) {
            let options: Vec<_> = POLICIES
                .iter()
                .map(|(id, name)| json!({"value":id,"name":name}))
                .collect();
            selectors.push(json!({"type":"select","configId":"mode","category":"mode","name":"Approval policy","currentValue":policy,"options":options}));
        }
        let mut speeds = vec![json!({"value":"default","name":"Default"})];
        speeds.extend(tiers(model).map(|(id, name)| json!({"value":id,"name":name})));
        if speeds.len() > 1 {
            let selected = self
                .tier
                .as_deref()
                .filter(|tier| offers_tier(model, tier))
                .unwrap_or("default");
            selectors.push(json!({"type":"select","configId":"speed","category":"speed","name":"Speed","currentValue":selected,"options":speeds}));
        }
        selectors
    }
}

fn offers_tier(model: &Value, value: &str) -> bool {
    tiers(model).any(|(id, _)| id == value)
}

fn tiers(model: &Value) -> impl Iterator<Item = (&str, &str)> {
    model["serviceTiers"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|tier| {
            let id = tier["id"]
                .as_str()
                .filter(|id| !id.is_empty() && *id != "default")?;
            Some((id, tier["name"].as_str().unwrap_or(id)))
        })
}
