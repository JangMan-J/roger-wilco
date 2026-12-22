//! Declarative unwrapping of vendor notifications into ACP session updates.
//!
//! A rule matches a donor notification method and either feeds an embedded
//! session update onward (optionally normalizing compaction phases) or absorbs
//! the notification without client output.

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// What to do with a matched vendor notification.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WireAction {
    /// Unwrap a session update at the configured pointers and feed it on.
    SessionUpdate,
    /// Absorb the notification without client output.
    Drop,
}

/// One vendor notification handling rule.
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

/// The vendor notification rules declared by a target.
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

#[cfg(test)]
mod tests {
    use super::*;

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
}
