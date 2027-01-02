//! Local catalog opens settle tool permissions before synthesis can park a prompt.
//! A form is a question, not an authorization, even if it names a tool call.
use crate::{
    Channel, Error, Ingress, RawJsonRpcMessage as Message, RawJsonRpcParams::Object,
    RawJsonRpcRequest, RawJsonRpcResponse, TransportFrame, observation,
};
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{Map, Value, json};
use std::collections::BTreeSet;

const KEY: &str = "roger.toolPolicy";

#[derive(Clone, Debug, Default, Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Policy {
    pub deny: BTreeSet<String>,
}

impl Policy {
    /// Consume private metadata before creating either version's donor offer.
    fn take(
        params: &mut Map<String, Value>,
        detached_forms: bool,
    ) -> Result<Option<Self>, &'static str> {
        let mut policy = None;
        for key in ["capabilities", "clientCapabilities"] {
            let Some(caps) = params.get_mut(key).and_then(Value::as_object_mut) else {
                continue;
            };
            if !detached_forms
                && let Some(form) = caps.get_mut("elicitation").and_then(Value::as_object_mut)
            {
                form.remove("form");
                if form.is_empty() {
                    caps.remove("elicitation");
                }
            }
            if let Some(meta) = caps.get_mut("_meta").and_then(Value::as_object_mut)
                && let Some(value) = meta.remove(KEY)
            {
                let parsed: Self =
                    serde_json::from_value(value).map_err(|_| "Invalid tool policy")?;
                if parsed.deny.iter().any(|s| s.trim().is_empty())
                    || policy.as_ref().is_some_and(|p| p != &parsed)
                {
                    return Err("Invalid or conflicting tool policy");
                }
                policy = Some(parsed);
                if meta.is_empty() {
                    caps.remove("_meta");
                }
            }
        }
        Ok(policy)
    }

    /// Read the policy before launching a donor without changing its saved initialize frame.
    pub(crate) fn from_offer(request: &RawJsonRpcRequest) -> Result<Option<Self>, Error> {
        match request.params.clone() {
            Some(Object(mut params)) => {
                Self::take(&mut params, false).map_err(|why| Error::invalid_params().data(why))
            }
            _ => Ok(None),
        }
    }

    pub(crate) fn denied(&self) -> &BTreeSet<String> {
        &self.deny
    }

    fn option<'a>(&self, params: &'a Map<String, Value>, ingress: &Ingress) -> Option<&'a str> {
        let session = params
            .get("sessionId")?
            .as_str()
            .filter(|s| !s.trim().is_empty())?;
        // A command may refer to an observed call by ID, but neither the ID
        // itself nor command text is a tool name.
        let call = match (params.get("subject"), params.get("toolCall")) {
            (None, Some(call)) => Some(call),
            (Some(subject), None) if subject["type"] == "tool_call" => Some(&subject["toolCall"]),
            (Some(subject), None)
                if subject["type"] == "command"
                    && subject["command"].is_string()
                    && subject["cwd"].is_string() =>
            {
                None
            }
            (None, None) if ingress.version == Some(2) && params.get("title")?.is_string() => None,
            _ => return None,
        };
        let id = call
            .or_else(|| params.get("subject"))
            .and_then(|c| c["toolCallId"].as_str())
            .filter(|id| !id.trim().is_empty());
        if call.is_some() && id.is_none() {
            return None;
        }
        let name = call
            .and_then(|c| c["name"].as_str())
            .or_else(|| id.and_then(|id| ingress.tools.observed_name(session, id)));
        let denied = ingress.permission_policy == crate::catalog::PermissionPolicy::Deny
            || name.is_some_and(|name| self.deny.contains(name));
        // Persistent choices would outlive this connection's policy.
        let kind = if denied { "reject_once" } else { "allow_once" };
        let options = params.get("options")?.as_array()?;
        let id = options.iter().find(|o| o["kind"] == kind)?["optionId"].as_str()?;
        (!id.trim().is_empty() && options.iter().filter(|o| o["optionId"] == id).count() == 1)
            .then_some(id)
    }
}

impl Ingress {
    pub(super) fn prepare_offer(&mut self, request: &mut RawJsonRpcRequest) -> Result<(), Error> {
        if self.policy.is_none() {
            // This is not a local policy boundary (e.g. a relay).
            return Ok(());
        }
        let Some(Object(params)) = &mut request.params else {
            return Ok(());
        };
        const MODE: &str = "roger.elicitation";
        const PERMISSION_MODE: &str = "roger.permissions";
        self.forward_permissions = false;
        if let Some(caps) = params
            .get_mut("capabilities")
            .and_then(Value::as_object_mut)
            && let Some(meta) = caps.get_mut("_meta").and_then(Value::as_object_mut)
        {
            self.forward_permissions = meta.remove(PERMISSION_MODE).is_some_and(|v| v == "forward");
            if meta.is_empty() {
                caps.remove("_meta");
            }
        }
        // A local adapter can be invoked through an alias or wrapper. Its
        // approval request still belongs to this connection in that case.
        let request_permissions = self.own_adapter
            || self.permission_policy == crate::catalog::PermissionPolicy::Deny
            || self.forward_permissions;
        if self.elicitation.is_some() || request_permissions {
            let caps = params
                .entry("capabilities")
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .ok_or_else(Error::invalid_params)?;
            let meta = caps
                .entry("_meta")
                .or_insert_with(|| json!({}))
                .as_object_mut()
                .ok_or_else(Error::invalid_params)?;
            if let Some(mode) = self.elicitation {
                meta.entry(MODE).or_insert_with(|| json!(mode));
            }
            // The outer Roger owns the decision. Ask our adapter to send the
            // request here; do not pass the policy or a client override down.
            if request_permissions {
                meta.insert("roger.requestPermissions".into(), json!(true));
            }
        }
        self.forward_forms = self.msp_adapter
            || params
                .get("capabilities")
                .is_some_and(|caps| caps["_meta"][MODE] == "forward");
        if let Some(next) = Policy::take(params, self.forward_forms)
            .map_err(|why| Error::invalid_params().data(why))?
            && self.policy.as_ref() != Some(&next)
        {
            return Err(Error::invalid_params().data(if self.version.is_none() {
                "Roger cannot enforce requested tool bans on this target"
            } else {
                "Tool policy changed on a live connection"
            }));
        }
        Ok(())
    }

    /// Read at the native boundary, including during negotiation and headless login.
    /// Detached forms and explicit forwarding stay on the reverse RPC path.
    pub(super) async fn next_agent(&mut self, agent: &mut Channel) -> Option<TransportFrame> {
        let Some(policy) = &self.policy else {
            return agent.rx.next().await;
        };
        loop {
            let frame = agent.rx.next().await?;
            let TransportFrame::Single(Message::Request(request)) = &frame else {
                return Some(frame);
            };
            let empty = Map::new();
            let params = match &request.params {
                Some(Object(p)) => p,
                _ => &empty,
            };
            let mut replacement = None;
            let result = match request.method.as_ref() {
                "session/request_permission" if !self.forward_permissions => {
                    crate::acp::permission(policy.option(params, self))
                }
                "elicitation/create"
                    if !self.forward_forms && !params.get("mode").is_some_and(|v| v == "url") =>
                {
                    let text = question(params);
                    if let Some(sid) = params.get("sessionId").and_then(Value::as_str) {
                        self.question_serial += 1;
                        replacement = Some(observation::update(
                            sid,
                            json!({
                                "sessionUpdate":"agent_message_chunk", "messageId":format!("roger-question-{}", self.question_serial),
                                "content":{"type":"text","text":text}
                            }),
                        ));
                    } else {
                        // Request-scoped setup questions have no conversation to write to.
                        eprintln!("{text}");
                    }
                    crate::acp::cancelled()
                }
                _ => return Some(frame),
            };
            let reply = RawJsonRpcResponse::Result {
                id: request.id.clone(),
                result,
            };
            agent
                .tx
                .unbounded_send(TransportFrame::Single(reply.into()))
                .ok()?;
            if replacement.is_some() {
                return replacement;
            }
        }
    }
}

fn question(params: &Map<String, Value>) -> String {
    let mut lines = Vec::new();
    if let Some(message) = params.get("message").and_then(Value::as_str) {
        lines.push(message);
    }
    if let Some(fields) = params
        .get("requestedSchema")
        .and_then(|s| s["properties"].as_object())
    {
        for (key, field) in fields {
            lines.push(field["title"].as_str().unwrap_or(key));
            if let Some(detail) = field["description"].as_str() {
                lines.push(detail);
            }
            let choices = field.get("items").unwrap_or(field);
            for k in ["oneOf", "anyOf", "enum"] {
                if let Some(options) = choices[k].as_array() {
                    for option in options {
                        if let Some(label) = option["title"]
                            .as_str()
                            .or_else(|| option["const"].as_str())
                            .or_else(|| option.as_str())
                        {
                            lines.push(label);
                        }
                    }
                }
            }
        }
    }
    if lines.is_empty() {
        lines.push("The agent requested input.");
    }
    let mut text = lines.join("\n");
    text.retain(|c| !c.is_control() || c == '\n');
    text.push('\n');
    text
}
