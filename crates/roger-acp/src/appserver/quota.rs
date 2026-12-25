//! Account status and rate limits as ACP auth and quota views. Full reads replace
//! what is held; the donor's own rate-limit updates are sparse and merge into it.
use serde_json::{Value, json};
use std::collections::BTreeMap;

const WINDOWS: [&str; 2] = ["primary", "secondary"];
const REACHED: &str = "rateLimitReachedType";

/// `account/read` result as ACP `AuthStatusResponse`.
pub(super) fn auth_status(v: &Value) -> Value {
    let Some(account) = v.get("account").filter(|a| a.is_object()) else {
        let state = match v["requiresOpenaiAuth"].as_bool() {
            Some(true) => "unauthenticated",
            Some(false) => "not_required",
            None => "unknown",
        };
        return json!({"state": state});
    };
    let label = match account["type"].as_str() {
        Some("chatgpt") => match account["planType"].as_str().and_then(plan_label) {
            Some(plan) => format!("ChatGPT {plan}"),
            None => "ChatGPT".into(),
        },
        Some("apiKey") => "API key".into(),
        Some("amazonBedrock") => "AWS Bedrock".into(),
        Some("gcp") => "Google Cloud".into(),
        _ => "Configured account".into(),
    };
    let mut entry = json!({"label": label, "active": true});
    if let Some(email) = account["email"].as_str().filter(|s| !s.is_empty()) {
        entry["email"] = json!(email);
    }
    if let Some(org) = account["workspaceName"].as_str().filter(|s| !s.is_empty()) {
        entry["organization"] = json!(org);
    }
    json!({"state": "authenticated", "accounts": [entry]})
}

/// `account/read` error: routing failures do not mean the user signed out.
pub(super) fn auth_error(said: &Value) -> Value {
    let message = said["message"].as_str().unwrap_or_default();
    let unauth = said["code"].as_i64() == Some(-32000)
        || message
            .to_ascii_lowercase()
            .contains("authentication required");
    json!({"state": if unauth { "unauthenticated" } else { "unknown" }})
}

fn plan_label(plan: &str) -> Option<String> {
    if plan.is_empty() || plan == "unknown" {
        return None;
    }
    let mut chars = plan.chars();
    let first = chars.next()?;
    Some(format!("{}{}", first.to_ascii_uppercase(), chars.as_str()))
}

#[derive(Default)]
pub(super) struct Quota {
    /// Native snapshots by limit id.
    limits: BTreeMap<String, Value>,
    /// Limit id of the primary `rateLimits` entry.
    root: Option<String>,
    /// Account-wide `ordinaryUsageAllowed`, when reported.
    ordinary: Option<bool>,
    /// Account-wide credit balance snapshot.
    credits: Value,
    /// Account-wide monthly spend cap snapshot.
    cap: Value,
    /// Account-wide spend control flag.
    cap_reached: Option<bool>,
    /// What the client was last told.
    sent: Value,
}

impl Quota {
    /// `account/rateLimits/read`, whole.
    pub fn read(&mut self, v: &Value) -> Value {
        self.ordinary = v["ordinaryUsageAllowed"].as_bool();
        self.credits = Value::Null;
        self.cap = Value::Null;
        self.cap_reached = None;
        self.root = v["rateLimits"].is_object().then(|| id(&v["rateLimits"]));
        self.limits = match v["rateLimitsByLimitId"].as_object() {
            Some(limits) if !limits.is_empty() => limits
                .iter()
                .map(|(key, limit)| {
                    let chosen = limit["limitId"].as_str().unwrap_or(key).to_owned();
                    (chosen, limit.clone())
                })
                .collect(),
            _ => std::iter::once(&v["rateLimits"])
                .filter(|limit| limit.is_object())
                .map(|limit| (id(limit), (*limit).clone()))
                .collect(),
        };
        let snapshots: Vec<Value> = self.limits.values().cloned().collect();
        for snapshot in &snapshots {
            self.merge_account(snapshot);
        }
        self.merge_account(&v["rateLimits"]);
        self.sent = self.body();
        self.sent.clone()
    }

    /// `account/rateLimits/updated`. `None` when the client would learn nothing.
    pub fn merge(&mut self, update: &Value) -> Option<Value> {
        if [
            WINDOWS[0],
            WINDOWS[1],
            REACHED,
            "credits",
            "individualLimit",
            "spendControlReached",
        ]
        .iter()
        .all(|field| update[field].is_null())
        {
            return None;
        }
        self.merge_account(update);
        let key = id(update);
        if self.root.is_none() {
            self.root = Some(key.clone());
        }
        let held = self.limits.entry(key).or_insert_with(|| json!({}));
        // An earlier refusal says nothing about the windows reported now.
        held[REACHED] = Value::Null;
        fill(held, update);
        let body = self.body();
        let measured = body["pools"]
            .as_array()
            .is_some_and(|pools| !pools.is_empty());
        if !measured || body == self.sent {
            return None;
        }
        self.sent = body.clone();
        Some(body)
    }

    /// Another account has other limits.
    pub fn forget(&mut self) {
        *self = Self::default();
    }

    fn merge_account(&mut self, src: &Value) {
        if src["credits"].is_object() {
            self.credits = src["credits"].clone();
        }
        if src["individualLimit"].is_object() {
            self.cap = src["individualLimit"].clone();
        }
        if let Some(reached) = src["spendControlReached"].as_bool() {
            self.cap_reached = Some(reached);
        }
    }

    fn body(&self) -> Value {
        let mut pools = Vec::new();
        let mut credits_depleted = false;
        let mut workspace_reached = false;
        let cap_reached = self.cap_reached == Some(true);
        for (limit_id, limit) in &self.limits {
            let reason = limit[REACHED].as_str();
            credits_depleted |= matches!(
                reason,
                Some("workspace_owner_credits_depleted" | "workspace_member_credits_depleted")
            );
            workspace_reached |= matches!(
                reason,
                Some(
                    "workspace_owner_usage_limit_reached" | "workspace_member_usage_limit_reached"
                )
            );
            let is_root = self.root.as_deref().is_none_or(|r| r == limit_id);
            let ordinary = is_root.then_some(self.ordinary).flatten();
            let state = if reason == Some("rate_limit_reached") || ordinary == Some(false) {
                Some("exhausted")
            } else if ordinary == Some(true) {
                Some("available")
            } else if reason.is_some() && !credits_depleted && !workspace_reached {
                Some("exhausted")
            } else {
                None
            };
            let meters: Vec<Value> = WINDOWS
                .iter()
                .filter(|name| limit[**name].is_object())
                .map(|name| meter(name, &limit[*name]))
                .collect();
            if meters.is_empty() && state.is_none() {
                continue;
            }
            let pool_id = if limit_id == "credits" || limit_id.starts_with("limit:") {
                format!("limit:{limit_id}")
            } else {
                limit_id.clone()
            };
            let mut entry = json!({"poolId": pool_id, "meters": meters});
            if let Some(name) = limit["limitName"].as_str() {
                entry["label"] = json!(name);
            }
            if let Some(state) = state {
                entry["state"] = json!(state);
            }
            pools.push(entry);
        }
        if self.credits.is_object()
            || self.cap.is_object()
            || cap_reached
            || credits_depleted
            || workspace_reached
        {
            let mut meters = Vec::new();
            if self.credits.is_object()
                && self.credits["unlimited"] != true
                && let Some(remaining) = decimal(&self.credits["balance"])
            {
                let mut m = json!({
                    "meterId": "balance",
                    "unit": "credits",
                    "remaining": remaining,
                });
                if self.credits["hasCredits"] == false || credits_depleted {
                    m["status"] = json!("exceeded");
                }
                meters.push(m);
            }
            if self.cap.is_object() {
                let unit = if self.cap["unit"] == "usd" {
                    "USD"
                } else {
                    "credits"
                };
                let mut m = json!({
                    "meterId": "spend_cap",
                    "label": "Monthly spend limit",
                    "window": "P1M",
                    "unit": unit,
                });
                if let Some(used) = decimal(&self.cap["used"]) {
                    m["used"] = json!(used);
                }
                if let Some(limit) = decimal(&self.cap["limit"]) {
                    m["limit"] = json!(limit);
                }
                if let Some(at) = reset_at(&self.cap["resetsAt"]) {
                    m["resetsAt"] = json!(at);
                }
                if cap_reached {
                    m["status"] = json!("exceeded");
                }
                meters.push(m);
            }
            let state = if cap_reached || credits_depleted || workspace_reached {
                Some("exhausted")
            } else if self.credits.is_object() {
                if self.credits["unlimited"] == true || self.credits["hasCredits"] == true {
                    Some("available")
                } else {
                    Some("exhausted")
                }
            } else {
                None
            };
            let mut entry = json!({"poolId": "credits", "label": "Credits", "meters": meters});
            if let Some(state) = state {
                entry["state"] = json!(state);
            }
            pools.push(entry);
        }
        json!({"pools": pools})
    }
}

fn id(limit: &Value) -> String {
    limit["limitId"].as_str().unwrap_or("default").into()
}

fn decimal(v: &Value) -> Option<f64> {
    v.as_str()?
        .trim()
        .parse::<f64>()
        .ok()
        .filter(|n| n.is_finite())
}

fn reset_at(v: &Value) -> Option<String> {
    v.as_i64()
        .and_then(|s| s.checked_mul(1000))
        .and_then(crate::vendor::rfc3339)
}

/// Lay the values that were sent over the ones held. A null is not a value.
fn fill(held: &mut Value, sent: &Value) {
    match (held, sent) {
        (_, Value::Null) => {}
        (Value::Object(held), Value::Object(sent)) => {
            for (key, value) in sent {
                fill(held.entry(key).or_insert(Value::Null), value);
            }
        }
        (held, sent) => *held = sent.clone(),
    }
}

fn meter(name: &str, window: &Value) -> Value {
    let mut meter = json!({"meterId": name});
    if window["usedPercent"].is_number() {
        meter["usedPercent"] = window["usedPercent"].clone();
        if window["usedPercent"].as_f64().is_some_and(|p| p >= 100.0) {
            meter["status"] = json!("exceeded");
        }
    }
    if let Some(length) = window["windowDurationMins"].as_u64().and_then(duration) {
        meter["window"] = json!(length);
    }
    if let Some(at) = reset_at(&window["resetsAt"]) {
        meter["resetsAt"] = json!(at);
    }
    meter
}

/// Minutes as an ISO 8601 duration, in the largest unit that fits exactly.
fn duration(minutes: u64) -> Option<String> {
    match minutes {
        0 => None,
        m if m % 1440 == 0 => Some(format!("P{}D", m / 1440)),
        m if m % 60 == 0 => Some(format!("PT{}H", m / 60)),
        m => Some(format!("PT{m}M")),
    }
}
