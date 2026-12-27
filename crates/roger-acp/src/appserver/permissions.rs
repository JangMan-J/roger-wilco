//! Route each native callback independently, including retries on one item.
use super::{Bridge, Out, donor_reply};
use serde_json::{Value, json};
use std::collections::HashMap;

#[derive(Default)]
pub(super) struct Permissions(HashMap<String, Pending>);

struct Pending {
    sid: String,
    native: Value,
    options: Vec<Value>,
    profile: Option<Value>,
}

impl Pending {
    fn reply(self, choice: &str) -> Out {
        let choice = if self.options.iter().any(|o| o["optionId"] == choice) {
            choice
        } else {
            "cancel"
        };
        let body = if let Some(profile) = self.profile {
            let grant = match choice {
                "accept" | "acceptForSession" => profile,
                _ => json!({}),
            };
            let scope = if choice == "acceptForSession" {
                "session"
            } else {
                "turn" // vocab-allow: native PermissionGrantScope
            };
            json!({"permissions":grant,"scope":scope})
        } else {
            json!({"decision":choice})
        };
        donor_reply(self.native, body)
    }
}

impl Bridge {
    pub(super) fn permission(&mut self, method: &str, id: Value, sid: &str, p: &Value) -> Vec<Out> {
        let profile = (method == "item/permissions/requestApproval").then(|| {
            let mut grant = json!({});
            for key in ["network", "fileSystem"] {
                if p["permissions"][key].is_object() {
                    grant[key] = p["permissions"][key].clone();
                }
            }
            grant
        });
        let mut pending = Pending {
            sid: sid.into(),
            native: id,
            options: Vec::new(),
            profile,
        };
        let current = self.sessions.get(sid).is_some_and(|s| {
            !s.cancel
                && s.closing.is_empty()
                && s.activity.as_ref().is_some_and(|a| p["turnId"] == *a)
        });
        let Some(item) = p["itemId"].as_str().filter(|i| current && !i.is_empty()) else {
            return vec![pending.reply("cancel")];
        };
        let (name, title) = match method {
            "item/fileChange/requestApproval" => (
                "fileChange",
                p["grantRoot"].as_str().map_or_else(
                    || "Apply file changes".into(),
                    |path| format!("Allow writes under {path}"),
                ),
            ),
            "item/permissions/requestApproval" => (
                "permissions",
                format!("Grant permissions: {}", p["permissions"]),
            ),
            _ => (
                "commandExecution",
                p["command"].as_str().unwrap_or("Run command").into(),
            ),
        };
        let offered = |decision: &str| {
            p["availableDecisions"].is_null()
                || p["availableDecisions"]
                    .as_array()
                    .is_some_and(|list| list.iter().any(|v| v == decision))
        };
        let once = if pending.profile.is_some() {
            "Grant for this turn" // vocab-allow: native permission scope
        } else {
            "Allow once"
        };
        for (decision, kind, label) in [
            ("accept", "allow_once", once),
            ("acceptForSession", "allow_always", "Allow for this session"),
            ("decline", "reject_once", "Reject once"),
        ] {
            if offered(decision) {
                pending
                    .options
                    .push(json!({"optionId":decision,"kind":kind,"name":label}));
            }
        }
        if !offered("decline") && offered("cancel") {
            pending
                .options
                .push(json!({"optionId":"cancel","kind":"reject_once","name":"Cancel"}));
        }
        if !offered("accept") && !offered("acceptForSession") {
            return vec![pending.reply("cancel")];
        }
        let key = uuid::Uuid::now_v7().to_string();
        let params = json!({"sessionId":sid,"title":title,"description":p["reason"],"options":pending.options,
            "subject":{"type":"tool_call","toolCall":{"toolCallId":item,"name":name,
                "title":title,"rawInput":p}}});
        self.permissions.0.insert(key.clone(), pending);
        vec![Out::Client(crate::acp::request(
            json!(key),
            "session/request_permission",
            params,
        ))]
    }
}

impl Permissions {
    pub fn answer(&mut self, frame: &Value) -> Option<Out> {
        let pending = self.0.remove(frame["id"].as_str()?)?;
        let outcome = &frame["result"]["outcome"];
        let decision = if outcome["outcome"] == "selected" {
            outcome["optionId"].as_str().unwrap_or("cancel")
        } else {
            "cancel"
        };
        Some(pending.reply(decision))
    }

    /// A resolved callback needs no second donor answer.
    pub fn withdraw(&mut self, sid: &str, resolved: Option<&Value>) -> Vec<Out> {
        let mut out = Vec::new();
        for (key, pending) in self
            .0
            .extract_if(|_, p| p.sid == sid && resolved.is_none_or(|id| *id == p.native))
        {
            out.push(Out::Client(crate::acp::cancel(key)));
            if resolved.is_none() {
                out.push(pending.reply("cancel"));
            }
        }
        out
    }
}
