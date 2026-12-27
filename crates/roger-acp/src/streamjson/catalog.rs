//! What the donor offers and who it is signed in as: selectors, commands, account, quota.
use serde_json::{Value, json};
use std::collections::BTreeMap;

const MODES: [(&str, &str, &str); 4] = [
    (
        "default",
        "Ask",
        "Ask before tools that change files or run commands",
    ),
    (
        "acceptEdits",
        "Accept edits",
        "Edit files in the workspace without asking",
    ),
    ("plan", "Plan", "Read and plan without changing anything"),
    ("auto", "Auto", "Let a classifier decide what needs asking"),
];
/// Commands that would replace the session the client holds with another one.
pub(super) const RESETS: [&str; 3] = ["clear", "reset", "new"];

/// A session's choices. `None` leaves one to the donor.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Selection {
    pub model: Option<String>,
    pub effort: Option<String>,
    pub mode: Option<String>,
}

/// From the donor's `initialize` answer.
#[derive(Default)]
pub(super) struct Catalog {
    models: Vec<Value>,
    commands: Vec<Value>,
    account: Value,
}

impl Catalog {
    pub fn learn(&mut self, hello: &Value) {
        self.models = hello["models"].as_array().cloned().unwrap_or_default();
        self.account = hello["account"].clone();
        self.list(&hello["commands"]);
    }

    pub fn list(&mut self, commands: &Value) {
        self.commands = commands
            .as_array()
            .into_iter()
            .flatten()
            .filter_map(|c| {
                let name = c["name"].as_str().filter(|n| !RESETS.contains(n))?;
                let mut command = json!({"type":"command","name":name,
                    "description":c["description"].as_str().unwrap_or(name)});
                if let Some(hint) = c["argumentHint"].as_str().filter(|h| !h.is_empty()) {
                    command["input"] = json!({"type":"text","hint":hint});
                }
                Some(command)
            })
            .collect();
    }

    pub fn commands(&self) -> Value {
        json!(self.commands)
    }

    fn model(&self, value: Option<&str>) -> Option<&Value> {
        self.models
            .iter()
            .find(|m| m["value"] == value.unwrap_or("default"))
    }

    fn efforts(&self, model: Option<&str>) -> Vec<&str> {
        self.model(model)
            .and_then(|m| m["supportedEffortLevels"].as_array())
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect()
    }

    fn modes(&self, model: Option<&str>) -> impl Iterator<Item = &(&str, &str, &str)> {
        let auto = self
            .model(model)
            .is_some_and(|m| m["supportsAutoMode"] == true);
        MODES
            .iter()
            .filter(move |(value, ..)| auto || *value != "auto")
    }

    /// The donor's setting for one choice, or `None` where it is not offered.
    pub fn choose(
        &self,
        selection: &mut Selection,
        config: &str,
        value: &str,
    ) -> Option<(&'static str, Value)> {
        let model = selection.model.clone();
        match config {
            "model" => {
                self.model(Some(value))?;
                selection.model = Some(value.into());
                let body = if value == "default" {
                    json!({})
                } else {
                    json!({"model":value})
                };
                Some(("set_model", body))
            }
            "thought_level" => {
                self.efforts(model.as_deref())
                    .contains(&value)
                    .then_some(())?;
                selection.effort = Some(value.into());
                Some((
                    "apply_flag_settings",
                    json!({"settings":{"effortLevel":value}}),
                ))
            }
            "mode" => {
                self.modes(model.as_deref()).find(|(v, ..)| *v == value)?;
                selection.mode = Some(value.into());
                Some(("set_permission_mode", json!({"mode":value})))
            }
            _ => None,
        }
    }

    /// The settings a restarted donor needs to stand where the session stood.
    pub fn restore(&self, selection: &Selection) -> Vec<(&'static str, Value)> {
        let mut scratch = selection.clone();
        [
            ("model", selection.model.as_deref()),
            ("thought_level", selection.effort.as_deref()),
            ("mode", selection.mode.as_deref()),
        ]
        .into_iter()
        .filter_map(|(config, value)| self.choose(&mut scratch, config, value?))
        .collect()
    }

    /// Read back what is in effect from `get_settings`. Several rows can stand for one
    /// model; the one chosen before is kept.
    pub fn applied(&self, selection: &mut Selection, settings: &Value) {
        let applied = &settings["applied"];
        let resolves = |m: &&Value| m["resolvedModel"] == applied["model"];
        let held = self.model(selection.model.as_deref()).filter(resolves);
        if let Some(row) = held.or_else(|| self.models.iter().find(resolves)) {
            selection.model = row["value"].as_str().map(str::to_owned);
        }
        if let Some(effort) = applied["effort"].as_str() {
            selection.effort = Some(effort.into());
        }
    }

    pub fn selectors(&self, selection: &Selection) -> Value {
        let model = selection.model.as_deref();
        let models: Vec<Value> = self
            .models
            .iter()
            .map(|m| json!({"value":m["value"],"name":m["displayName"],"description":m["description"]}))
            .collect();
        if models.is_empty() {
            return json!([]);
        }
        let mut selectors = vec![
            json!({"type":"select","configId":"model","category":"model","name":"Model",
            "currentValue":model.unwrap_or("default"),"options":models}),
        ];
        let efforts = self.efforts(model);
        if let Some(effort) = selection.effort.as_deref().filter(|e| efforts.contains(e)) {
            let options: Vec<Value> = efforts
                .iter()
                .map(|e| json!({"value":e,"name":e}))
                .collect();
            selectors.push(
                json!({"type":"select","configId":"thought_level","category":"thought_level",
                "name":"Thinking level","currentValue":effort,"options":options}),
            );
        }
        let modes: Vec<Value> = self
            .modes(model)
            .map(|(value, name, description)| json!({"value":value,"name":name,"description":description}))
            .collect();
        selectors.push(json!({"type":"select","configId":"mode","category":"mode",
            "name":"Permission mode","currentValue":selection.mode.as_deref().unwrap_or("default"),
            "options":modes}));
        json!(selectors)
    }

    /// `auth/status` without a model call.
    pub fn auth(&self) -> Value {
        let text = |key: &str| {
            self.account[key]
                .as_str()
                .filter(|s| !s.is_empty() && *s != "none")
        };
        if self.account.is_null() {
            return json!({"state":"unknown"});
        }
        let plan = text("subscriptionType");
        let label = match (plan, text("apiProvider")) {
            (Some(plan), _) => plan,
            (None, Some(provider)) if provider != "firstParty" => provider,
            _ if text("apiKeySource").is_some() => "API key",
            _ if text("email").is_some() || text("tokenSource").is_some() => "Account",
            _ => return json!({"state":"unauthenticated"}),
        };
        let mut account = json!({"label":label,"active":true});
        for key in ["email", "organization"] {
            if let Some(value) = text(key) {
                account[key] = json!(value);
            }
        }
        json!({"state":"authenticated","accounts":[account]})
    }
}

/// Check the client's initial values before anything starts. What is not offered is
/// ignored later; what is malformed fails the request.
pub(super) fn initial(p: &Value) -> Result<Vec<(String, String)>, &'static str> {
    let Some(raw) = p.get("configOptions").filter(|v| !v.is_null()) else {
        return Ok(Vec::new());
    };
    let mut seen = std::collections::HashSet::new();
    let mut choices = Vec::new();
    for entry in raw.as_array().ok_or("Invalid configOptions")? {
        let Some(id) = entry["configId"].as_str().filter(|s| !s.is_empty()) else {
            return Err("Missing configId in configOptions");
        };
        if !seen.insert(id) {
            return Err("Duplicate configId in configOptions");
        }
        match (entry["type"].as_str(), &entry["value"]) {
            (Some("id"), Value::String(value)) => choices.push((id.to_owned(), value.clone())),
            (Some("boolean"), Value::Bool(_)) => {}
            (Some("id" | "boolean"), _) => return Err("Invalid config option value"),
            _ => return Err("Unsupported config option type"),
        }
    }
    Ok(choices)
}

/// Subscription windows from a full read in percent, kept current by events that carry
/// fractions of one.
#[derive(Default)]
pub(super) struct Quota {
    meters: BTreeMap<String, Value>,
    exhausted: bool,
    sent: Value,
}

fn percent(value: f64) -> Value {
    json!((value.clamp(0.0, 100.0) * 100.0).round() / 100.0)
}

fn window(id: &str) -> (&str, Option<&'static str>) {
    match id {
        "five_hour" => ("5 hours", Some("PT5H")),
        "seven_day" => ("7 days", Some("P7D")),
        _ => (id, id.starts_with("seven_day").then_some("P7D")),
    }
}

impl Quota {
    /// The answer to `get_usage`.
    pub fn read(&mut self, usage: &Value) -> Value {
        self.meters.clear();
        for (id, limit) in usage["rate_limits"].as_object().into_iter().flatten() {
            let used = limit["utilization_precise"]
                .as_f64()
                .or_else(|| limit["utilization"].as_f64());
            // Only the subscription's windows end; credits and spend are reported apart.
            if let (Some(used), Some(resets)) = (used, limit["resets_at"].as_str()) {
                self.set(id, used, resets.replace("+00:00", "Z"));
            }
        }
        self.exhausted = false;
        self.sent = self.body();
        self.sent.clone()
    }

    /// A `rate_limit_event`. `None` when the client would learn nothing new.
    pub fn merge(&mut self, info: &Value) -> Option<Value> {
        for (id, limit) in info["unifiedWindows"].as_object().into_iter().flatten() {
            let resets = limit["resetsAt"]
                .as_i64()
                .and_then(|at| crate::vendor::rfc3339(at.checked_mul(1000)?));
            if let (Some(used), Some(resets)) = (limit["utilization"].as_f64(), resets) {
                // Events count in whole percents, a full read more finely.
                let held = self
                    .meters
                    .get(id)
                    .filter(|m| m["resetsAt"] == resets.as_str());
                let held = held.and_then(|m| m["usedPercent"].as_f64());
                if held.is_none_or(|held| (held - used * 100.0).abs() >= 1.0) {
                    self.set(id, used * 100.0, resets);
                }
            }
        }
        self.exhausted = info["status"] == "rejected";
        let body = self.body();
        if self.meters.is_empty() || body == self.sent {
            return None;
        }
        self.sent = body.clone();
        Some(body)
    }

    fn set(&mut self, id: &str, used: f64, resets: String) {
        let (label, length) = window(id);
        let mut meter = json!({"meterId":id,"label":label,"unit":"percent",
            "usedPercent":percent(used),"resetsAt":resets});
        if let Some(length) = length {
            meter["window"] = json!(length);
        }
        self.meters.insert(id.into(), meter);
    }

    fn body(&self) -> Value {
        if self.meters.is_empty() {
            return json!({"pools":[]});
        }
        let meters: Vec<&Value> = self.meters.values().collect();
        let mut pool = json!({"poolId":"subscription","label":"Subscription","meters":meters});
        if self.exhausted {
            pool["state"] = json!("exhausted");
        }
        json!({"pools":[pool]})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn full_reads_and_events_share_one_scale() {
        let mut quota = Quota::default();
        let read = quota.read(&json!({"rate_limits":{
            "five_hour":{"utilization":17,"utilization_precise":16.3,"resets_at":"2026-12-27T03:00:00+00:00"},
            "seven_day_x":null,"extra_usage":{"utilization":null,"is_enabled":false}}}));
        assert_eq!(read["pools"][0]["meters"][0]["usedPercent"], 16.3);
        let event = json!({"status":"allowed","unifiedWindows":{
            "five_hour":{"utilization":0.16,"resetsAt":1798340400}}});
        assert!(quota.merge(&event).is_none());
        let event = json!({"status":"allowed","unifiedWindows":{
            "five_hour":{"utilization":0.18,"resetsAt":1798340400}}});
        let merged = quota.merge(&event).unwrap();
        assert_eq!(merged["pools"][0]["meters"][0]["usedPercent"], 18.0);
        assert!(quota.merge(&event).is_none());
        assert_eq!(
            quota.read(&json!({"rate_limits":null})),
            json!({"pools":[]})
        );
    }
}
