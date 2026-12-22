//! Declarative translation of vendor extension methods and notifications.
//!
//! Some ACP v1 donors expose extra capability through namespaced methods and
//! notifications rather than standard ACP requests. A target declares how to
//! map an ACPv2 request onto a donor method (and its reply back), and how to
//! unwrap a vendor notification that carries an ordinary session update. No
//! donor or model names live here; they are values in the user's catalog.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// How a donor reply is projected back into an ACPv2 result.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Mapper {
    /// Pass the donor result through unchanged.
    #[default]
    Raw,
    /// A subscription usage block -> ACP `QuotaStatusResponse` pools.
    Quota,
    /// A command list -> ACP `availableCommands`.
    Commands,
    /// A per-session usage block -> ACP work token counts.
    Usage,
    /// A fork result -> a new ACP session id (the session is bound separately).
    Fork,
    /// A rewind acknowledgement.
    Rewind,
}

impl Mapper {
    pub fn map(self, result: &Value) -> Value {
        match self {
            Mapper::Raw => result.clone(),
            Mapper::Quota => quota(result),
            Mapper::Commands => commands(result),
            Mapper::Usage => usage(result),
            Mapper::Fork => json!({"sessionId": result["newSessionId"]}),
            Mapper::Rewind => json!({}),
        }
    }
}

/// One ACPv2 request -> donor method translation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VendorRule {
    /// The ACPv2 client request method, e.g. `quota/status`.
    pub method: String,
    /// The donor method to call instead.
    pub donor_method: String,
    #[serde(default)]
    pub mapper: Mapper,
    /// Forward the client's `sessionId` to the donor when present.
    #[serde(default)]
    pub inject_session: bool,
    /// Declarative donor params: donor field name -> client params JSON pointer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub params: Option<std::collections::BTreeMap<String, String>>,
    /// For a fork rule, the result JSON pointer naming the new session id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_pointer: Option<String>,
    /// For a fork rule, load the new session in the donor before acknowledging,
    /// when the donor forks a stored child that is not yet live.
    #[serde(default)]
    pub load_after: bool,
}

impl VendorRule {
    /// Build the donor request params from the template, the session injection,
    /// or the client params verbatim.
    pub fn donor_params(&self, client: &Value) -> Value {
        if let Some(template) = &self.params {
            let mut out = serde_json::Map::new();
            for (key, pointer) in template {
                if let Some(value) = client.pointer(pointer) {
                    out.insert(key.clone(), value.clone());
                }
            }
            return Value::Object(out);
        }
        if self.inject_session {
            let mut out = serde_json::Map::new();
            if let Some(sid) = client.get("sessionId") {
                out.insert("sessionId".into(), sid.clone());
            }
            return Value::Object(out);
        }
        client.clone()
    }
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VendorRpcSpec {
    pub rules: Vec<VendorRule>,
    /// Donor method called after each completed request to refresh subscription
    /// quota; its reply is emitted as a `quota/status_update` notification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota_status_method: Option<String>,
    /// Donor method read after each completed request for per-session token
    /// totals; the per-request delta is attached to the stopped-state update.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub usage_method: Option<String>,
}

impl VendorRpcSpec {
    pub fn validate(&self) -> Result<(), String> {
        let mut seen = std::collections::BTreeSet::new();
        for rule in &self.rules {
            if rule.method.is_empty() || rule.donor_method.is_empty() {
                return Err("vendor_rpc rule needs method and donor_method".into());
            }
            if !seen.insert(rule.method.clone()) {
                return Err(format!("duplicate vendor_rpc method {:?}", rule.method));
            }
        }
        Ok(())
    }

    pub fn lookup(&self, method: &str) -> Option<&VendorRule> {
        self.rules.iter().find(|r| r.method == method)
    }

    /// A donor request that refreshes quota after completed work, if configured.
    pub fn quota_refresh(&self, id: Value) -> Option<Value> {
        let method = self.quota_status_method.as_deref()?;
        Some(json!({"jsonrpc":"2.0","id":id,"method":method,"params":{}}))
    }

    /// The donor method read for per-request usage: an explicit field, or the
    /// first rule carrying the usage mapper.
    pub fn usage_read_method(&self) -> Option<&str> {
        self.usage_method.as_deref().or_else(|| {
            self.rules
                .iter()
                .find(|r| r.mapper == Mapper::Usage)
                .map(|r| r.donor_method.as_str())
        })
    }
}

/// What to do with a matched vendor notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireAction {
    /// Unwrap a session update at the configured pointers and feed it on.
    SessionUpdate,
    /// Absorb the notification without client output.
    Drop,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireRule {
    pub method: String,
    pub action: WireAction,
    /// JSON pointer to the owning session id within the notification params.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_pointer: Option<String>,
    /// JSON pointer to the v2 update object within the notification params.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub update_pointer: Option<String>,
    /// Normalize donor auto-compaction phase updates into ACP `compaction_update`.
    #[serde(default)]
    pub compaction: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireEventsSpec {
    pub rules: Vec<WireRule>,
}

impl WireEventsSpec {
    pub fn rule(&self, method: &str) -> Option<&WireRule> {
        self.rules.iter().find(|r| r.method == method)
    }

    pub fn validate(&self) -> Result<(), String> {
        let mut seen = std::collections::BTreeSet::new();
        for rule in &self.rules {
            if rule.method.is_empty() {
                return Err("wire_events rule needs a method".into());
            }
            if !seen.insert(rule.method.clone()) {
                return Err(format!("duplicate wire_events method {:?}", rule.method));
            }
            if rule.action == WireAction::SessionUpdate
                && (rule.session_pointer.is_none() || rule.update_pointer.is_none())
            {
                return Err(format!(
                    "wire_events session_update rule {:?} needs session_pointer and update_pointer",
                    rule.method
                ));
            }
        }
        Ok(())
    }

    /// Resolve a vendor notification into a `session/update` params object, or
    /// `None` when it is dropped or carries no usable update.
    pub fn unwrap(&self, method: &str, params: &Value) -> Option<Value> {
        let rule = self.rules.iter().find(|r| r.method == method)?;
        if rule.action != WireAction::SessionUpdate {
            return None;
        }
        let session = params.pointer(rule.session_pointer.as_deref()?)?.as_str()?;
        let update = params.pointer(rule.update_pointer.as_deref()?)?;
        if !update.is_object() {
            return None;
        }
        Some(json!({"sessionId": session, "update": update}))
    }
}

/// A subscription usage block -> ACP quota pools. Absent or non-plan data
/// yields no pools rather than invented figures.
fn quota(result: &Value) -> Value {
    let Some(used) = result["usedPercent"].as_f64() else {
        return json!({"pools": []});
    };
    let label = result["plan"].as_str().unwrap_or("Subscription");
    let mut meter =
        json!({"meterId": "usage", "label": label, "usedPercent": used, "unit": "percent"});
    if let Some(period) = result["period"].as_str().and_then(iso_duration) {
        meter["window"] = json!(period);
    }
    if let Some(ms) = result["resetsAtMs"].as_i64()
        && let Some(reset) = rfc3339(ms)
    {
        meter["resetsAt"] = json!(reset);
    }
    json!({"pools": [{"poolId": "plan", "label": label, "meters": [meter]}]})
}

/// A named billing period -> an ISO 8601 duration.
fn iso_duration(period: &str) -> Option<&'static str> {
    Some(match period {
        "hourly" => "PT1H",
        "daily" => "P1D",
        "weekly" => "P7D",
        "monthly" => "P30D",
        "yearly" | "annual" => "P365D",
        _ => return None,
    })
}

/// Epoch milliseconds -> RFC 3339 UTC, without a calendar dependency.
fn rfc3339(ms: i64) -> Option<String> {
    let secs = ms.div_euclid(1000);
    let days = secs.div_euclid(86400);
    let rem = secs.rem_euclid(86400);
    let (h, mi, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Civil-from-days (Howard Hinnant's algorithm), valid for the proleptic Gregorian calendar.
    let z = days + 719468;
    let era = z.div_euclid(146097);
    let doe = z.rem_euclid(146097);
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    Some(format!("{y:04}-{m:02}-{d:02}T{h:02}:{mi:02}:{s:02}Z"))
}

/// A donor command list -> ACP available commands.
fn commands(result: &Value) -> Value {
    let list: Vec<_> = result["commands"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(|c| {
            let name = c["name"].as_str()?;
            let mut entry = json!({"name": name, "type": "command"});
            if let Some(desc) = c["description"].as_str() {
                entry["description"] = json!(desc);
            }
            if let Value::Object(input) = &c["input"] {
                let mut scope = input.clone();
                scope.entry("type".to_string()).or_insert(json!("text"));
                entry["input"] = Value::Object(scope);
            }
            Some(entry)
        })
        .collect();
    json!({"availableCommands": list})
}

/// A per-session usage block -> ACP work token counts.
fn usage(result: &Value) -> Value {
    let u = &result["usage"];
    let n = |k: &str| u[k].as_u64().unwrap_or(0);
    json!({
        "inputTokens": n("inputTokens"),
        "outputTokens": n("outputTokens"),
        "totalTokens": n("totalTokens"),
        "cachedReadTokens": n("cachedReadTokens"),
        "cachedWriteTokens": n("cacheCreationTokens"),
        "thoughtTokens": n("reasoningTokens"),
    })
}

/// The per-request charge is the delta of cumulative session totals. `baseline`
/// is the previous completion's usage object (absent on the first request).
pub fn usage_delta(baseline: Option<&Value>, usage: &Value) -> Value {
    let n = |v: Option<&Value>, k: &str| v.and_then(|x| x[k].as_u64()).unwrap_or(0);
    let d = |k: &str| n(Some(usage), k).saturating_sub(n(baseline, k));
    json!({
        "inputTokens": d("inputTokens"),
        "outputTokens": d("outputTokens"),
        "totalTokens": d("totalTokens"),
        "cachedReadTokens": d("cachedReadTokens"),
        "cachedWriteTokens": d("cacheCreationTokens"),
        "thoughtTokens": d("reasoningTokens"),
    })
}

/// Normalize a donor auto-compaction phase update into an ACP `compaction_update`.
/// Returns `None` for updates that are not compaction phases.
pub fn compaction(update: &Value, compaction_id: &str) -> Option<Value> {
    let status = match update["sessionUpdate"].as_str()? {
        "auto_compact_started" => "in_progress",
        "auto_compact_completed" => "completed",
        _ => return None,
    };
    Some(json!({
        "sessionUpdate": "compaction_update",
        "status": status,
        "compactionId": compaction_id,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_maps_plan_usage() {
        let r = quota(
            &json!({"kind":"planUsage","plan":"Premium","period":"weekly","usedPercent":42.5,"resetsAtMs":1894060800000_i64}),
        );
        assert_eq!(r["pools"][0]["label"], json!("Premium"));
        assert_eq!(r["pools"][0]["meters"][0]["usedPercent"], json!(42.5));
        assert_eq!(r["pools"][0]["meters"][0]["window"], json!("P7D"));
        assert_eq!(
            r["pools"][0]["meters"][0]["resetsAt"],
            json!("2030-01-08T00:00:00Z")
        );
    }

    #[test]
    fn quota_absent_yields_no_pools() {
        assert_eq!(quota(&json!({})), json!({"pools":[]}));
        assert_eq!(quota(&json!({"kind":"other"})), json!({"pools":[]}));
    }

    #[test]
    fn commands_map_names_and_descriptions() {
        let r = commands(
            &json!({"commands":[{"name":"compact","description":"Compress","input":null},{"name":"memory"}]}),
        );
        let list = r["availableCommands"].as_array().unwrap();
        assert_eq!(list.len(), 2);
        assert_eq!(list[0]["name"], json!("compact"));
        assert_eq!(list[0]["description"], json!("Compress"));
        assert!(list[0].get("input").is_none());
        assert_eq!(list[1]["name"], json!("memory"));
    }

    #[test]
    fn usage_maps_token_counts() {
        let r = usage(
            &json!({"usage":{"inputTokens":10,"outputTokens":3,"totalTokens":13,"cachedReadTokens":2,"cacheCreationTokens":1,"reasoningTokens":4}}),
        );
        assert_eq!(r["inputTokens"], json!(10));
        assert_eq!(r["cachedWriteTokens"], json!(1));
        assert_eq!(r["thoughtTokens"], json!(4));
    }

    #[test]
    fn wire_unwrap_requires_pointers_and_object() {
        let spec = WireEventsSpec {
            rules: vec![WireRule {
                method: "_v/session_notification".into(),
                action: WireAction::SessionUpdate,
                session_pointer: Some("/sessionId".into()),
                update_pointer: Some("/update".into()),
                compaction: false,
            }],
        };
        let ok = spec.unwrap(
            "_v/session_notification",
            &json!({"sessionId":"s","update":{"sessionUpdate":"notice"}}),
        );
        assert_eq!(ok.unwrap()["sessionId"], json!("s"));
        assert!(
            spec.unwrap("_v/session_notification", &json!({"sessionId":"s"}))
                .is_none()
        );
        assert!(
            spec.unwrap(
                "_v/session_notification",
                &json!({"sessionId":"s","update":5})
            )
            .is_none()
        );
        assert!(spec.unwrap("other", &json!({})).is_none());
    }

    #[test]
    fn wire_drop_absorbs() {
        let spec = WireEventsSpec {
            rules: vec![WireRule {
                method: "_v/models/update".into(),
                action: WireAction::Drop,
                session_pointer: None,
                update_pointer: None,
                compaction: false,
            }],
        };
        assert!(spec.unwrap("_v/models/update", &json!({})).is_none());
    }

    #[test]
    fn validate_rejects_bad_rules() {
        let dup = VendorRpcSpec {
            quota_status_method: None,
            usage_method: None,
            rules: vec![
                VendorRule {
                    method: "quota/status".into(),
                    donor_method: "_v/a".into(),
                    mapper: Mapper::Quota,
                    inject_session: false,
                    params: None,
                    session_pointer: None,
                    load_after: false,
                },
                VendorRule {
                    method: "quota/status".into(),
                    donor_method: "_v/b".into(),
                    mapper: Mapper::Raw,
                    inject_session: false,
                    params: None,
                    session_pointer: None,
                    load_after: false,
                },
            ],
        };
        assert!(dup.validate().is_err());
        let bad = WireEventsSpec {
            rules: vec![WireRule {
                method: "_v/x".into(),
                action: WireAction::SessionUpdate,
                session_pointer: None,
                update_pointer: None,
                compaction: false,
            }],
        };
        assert!(bad.validate().is_err());
    }
}
