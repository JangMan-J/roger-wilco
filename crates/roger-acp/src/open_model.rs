//! Apply a picker default on the normalized v2 side. A synthesized peer then
//! sees the same selector validation and lowering as a client-issued setter.

use agent_client_protocol::{
    RawJsonRpcError, RawJsonRpcId as Id, RawJsonRpcMessage as Message, RawJsonRpcParams as Params,
    RawJsonRpcRequest as Request, RawJsonRpcResponse as Reply,
};
use serde_json::{Value, json};
use std::collections::HashMap;

enum Pending {
    Initialize,
    New(Value),
    Selecting { setup: Value, key: String },
}

#[derive(Default)]
pub(super) struct OpenModel {
    default_model: Option<String>,
    unlisted: bool,
    pending: HashMap<Id, Pending>,
}

impl OpenModel {
    pub fn new(default_model: Option<String>) -> Self {
        Self {
            default_model,
            ..Self::default()
        }
    }

    pub fn enabled(&self) -> bool {
        self.default_model.is_some()
    }

    pub fn awaiting_setup(&self) -> bool {
        self.pending
            .values()
            .any(|p| !matches!(p, Pending::Initialize))
    }

    pub fn request(&mut self, request: &Request) {
        if self.default_model.is_none() {
            return;
        }
        let pending = match request.method.as_ref() {
            "initialize" => Pending::Initialize,
            "session/new" => {
                // A custom model configId may not be known until the reply.
                let mut options = Value::Null;
                if let Some(Params::Object(params)) = &request.params {
                    if params.get("model").is_some_and(|v| !v.is_null()) {
                        return;
                    }
                    options = params.get("configOptions").cloned().unwrap_or_default();
                }
                Pending::New(options)
            }
            _ => return,
        };
        self.pending.insert(request.id.clone(), pending);
    }

    /// None relays the original frame (including errors). Keep the client's
    /// outstanding ID reserved across two sequential upstream requests: the
    /// first has finished before its setter is sent. Reverse RPCs are separate.
    pub fn response(&mut self, reply: &Reply) -> Option<Message> {
        let pending = self.pending.remove(reply.id())?;
        let Reply::Result { id, result } = reply else {
            return None;
        };
        let model = self.default_model.as_deref()?;
        match pending {
            Pending::Initialize => {
                self.unlisted = accepts_unlisted(result);
                None
            }
            Pending::New(options) => {
                let sid = result["sessionId"].as_str()?;
                let selector = result["configOptions"].as_array()?.iter().find(|s| {
                    s["type"] == "select" && (s["category"] == "model" || s["configId"] == "model")
                })?;
                let key = selector["configId"].as_str()?;
                if selector["currentValue"] == model || explicit(&options, key) {
                    return None;
                }
                if !(self.unlisted
                    || accepts_unlisted(result)
                    || accepts_unlisted(selector)
                    || crate::probe::flatten_values(selector)
                        .iter()
                        .any(|v| v == model))
                {
                    return None;
                }
                let params = json!({"sessionId":sid,"configId":key,"type":"id","value":model});
                self.pending.insert(
                    id.clone(),
                    Pending::Selecting {
                        setup: result.clone(),
                        key: key.to_owned(),
                    },
                );
                Some(Message::Request(Request {
                    id: id.clone(),
                    method: "session/set_config_option".into(),
                    params: Params::from_value(params).expect("setter params are an object"),
                }))
            }
            Pending::Selecting { mut setup, key } => {
                // A setter can change other options too. Prefer its snapshot;
                // a bare success only acknowledges the requested change.
                if let Some(options) = result["configOptions"].as_array()
                    && let Some(selected) = options.iter().find(|s| s["configId"] == key)
                {
                    if selected["currentValue"] != model {
                        return Some(Message::Response(Reply::Error {
                            id: id.clone(),
                            error: Box::new(RawJsonRpcError::new(
                                -32603,
                                "Model selection was not confirmed",
                            )),
                        }));
                    }
                    setup["configOptions"] = result["configOptions"].clone();
                } else if let Some(option) = setup["configOptions"]
                    .as_array_mut()?
                    .iter_mut()
                    .find(|s| s["configId"] == key)
                {
                    option["currentValue"] = json!(model);
                }
                Some(Message::Response(Reply::Result {
                    id: id.clone(),
                    result: setup,
                }))
            }
        }
    }
}

fn explicit(options: &Value, key: &str) -> bool {
    match options {
        Value::Object(map) => map.contains_key("model") || map.contains_key(key),
        Value::Array(list) => list.iter().any(|o| {
            let id = o
                .get("configId")
                .or_else(|| o.get("id"))
                .and_then(Value::as_str);
            o["category"] == "model" || id == Some("model") || id == Some(key)
        }),
        _ => false,
    }
}

pub(super) fn accepts_unlisted(value: &Value) -> bool {
    value["acceptsUnlistedModelIds"] == true
        || value["_meta"]["acceptsUnlistedModelIds"] == true
        || value["_meta"]["modelState"]["_meta"]["acceptsUnlistedModelIds"] == true
}
