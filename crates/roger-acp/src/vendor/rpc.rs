//! Declarative ACPv2 request -> donor method translation.
//!
//! A rule names the client method to claim, the donor method to call, how to
//! build the donor params, and how to project the reply back into ACPv2.

use super::project::{commands, quota, usage};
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

/// The vendor request rules declared by a target, plus post-work refresh hooks.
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::vendor::{WireAction, WireEventsSpec, WireRule};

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
