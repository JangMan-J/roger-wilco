//! Apply picker defaults, canonical-to-donor model translation, and live cache
//! enrichment on the normalized v2 host boundary.

use agent_client_protocol::{
    RawJsonRpcError, RawJsonRpcId as Id, RawJsonRpcMessage as Message,
    RawJsonRpcNotification as Notification, RawJsonRpcParams as Params,
    RawJsonRpcRequest as Request, RawJsonRpcResponse as Reply,
};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

/// Adapter opt-in: this model option is applied during session/new, before bind.
pub(super) const INITIAL_MODEL_OPTION: &str = "roger/initialModelOption";

#[derive(Clone, Debug, Default)]
pub(crate) struct OpenPolicy {
    pub records: Option<crate::records::Records>,
    pub v1_steering: bool,
    pub local_interactions: bool,
    pub tool_policy: Option<crate::interaction::Policy>,
    pub permission_policy: crate::catalog::PermissionPolicy,
    pub elicitation: Option<crate::catalog::ElicitationPolicy>,
    pub setup: SetupDefaults,
    pub msp_adapter: bool,
    pub own_adapter: bool,
    pub default_model: Option<String>,
    pub model_prefix: Option<String>,
    pub model_aliases: BTreeMap<String, String>,
    pub unlisted_models: bool,
    pub live_cache: Option<(crate::catalog::TargetSpec, PathBuf)>,
    pub outcome_check: Option<crate::outcome::OutcomeSpec>,
    pub diagnostic_rules: Vec<crate::outcome::DiagnosticRule>,
    pub setup_meta: Option<crate::sidecar::SetupMetaSpec>,
    pub sidecar_rpc: Option<crate::sidecar::SidecarRpcSpec>,
    pub vendor_rpc: Option<crate::vendor::VendorRpcSpec>,
    pub wire_events: Option<crate::vendor::WireEventsSpec>,
    pub context_usage: Option<crate::vendor::ContextUsageSpec>,
    pub sidecar_client: Option<Arc<crate::sidecar::SidecarClient>>,
}

impl From<Option<String>> for OpenPolicy {
    fn from(default_model: Option<String>) -> Self {
        Self {
            default_model,
            ..Self::default()
        }
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct SetupDefaults {
    pub system_prompt_append: Option<String>,
    pub additional_directories: Vec<String>,
    pub default_config: BTreeMap<String, Value>,
}

impl SetupDefaults {
    fn enabled(&self) -> bool {
        self.system_prompt_append.is_some()
            || !self.additional_directories.is_empty()
            || !self.default_config.is_empty()
    }

    fn apply(&self, session: &Value, params: &mut serde_json::Map<String, Value>) {
        if session["systemPrompt"].is_object()
            && let Some(text) = &self.system_prompt_append
        {
            params.entry("systemPrompt").or_insert_with(|| {
                json!({
                    "mode":"append", "content":[{"type":"text", "text":text}]
                })
            });
        }
        if session["additionalDirectories"].is_object()
            && !self.additional_directories.is_empty()
            && let Some(dirs) = params
                .entry("additionalDirectories")
                .or_insert_with(|| json!([]))
                .as_array_mut()
        {
            for path in &self.additional_directories {
                if !dirs.iter().any(|d| d == path) {
                    dirs.push(json!(path));
                }
            }
        }
        if !self.default_config.is_empty()
            && let Some(options) = params
                .entry("configOptions")
                .or_insert_with(|| json!([]))
                .as_array_mut()
        {
            for (id, value) in &self.default_config {
                if !options.iter().any(|o| o["configId"] == *id) {
                    let kind = if value.is_boolean() { "boolean" } else { "id" };
                    options.push(json!({"configId":id, "type":kind, "value":value}));
                }
            }
        }
    }
}

enum Pending {
    Initialize,
    New {
        options: Value,
        skip_select: bool,
    },
    Selecting {
        setup: Value,
        key: String,
        expected_wire: String,
    },
}

struct Choice {
    value: String,
    name: String,
}

#[derive(Default)]
pub(super) struct OpenModel {
    setup: SetupDefaults,
    default_model: Option<String>,
    model_prefix: Option<String>,
    model_aliases: BTreeMap<String, String>,
    dynamic_aliases: BTreeMap<String, String>,
    policy_unlisted: bool,
    unlisted: bool,
    live_cache: Option<(crate::catalog::TargetSpec, PathBuf)>,
    cache_recorded: bool,
    detected_version: Option<Arc<AtomicU8>>,
    init_result: Value,
    model_config_id: Option<String>,
    last_raw_selector: Option<Value>,
    pending: HashMap<Id, Pending>,
}

impl OpenModel {
    pub fn new(policy: OpenPolicy, detected_version: Option<Arc<AtomicU8>>) -> Self {
        Self {
            setup: policy.setup,
            default_model: policy.default_model,
            model_prefix: policy.model_prefix,
            model_aliases: policy.model_aliases,
            policy_unlisted: policy.unlisted_models,
            live_cache: policy.live_cache,
            detected_version,
            ..Self::default()
        }
    }

    pub fn enabled(&self) -> bool {
        self.setup.enabled()
            || self.default_model.is_some()
            || self.model_prefix.is_some()
            || !self.model_aliases.is_empty()
            || self.live_cache.is_some()
    }

    fn has_translation(&self) -> bool {
        self.model_prefix.is_some()
            || !self.model_aliases.is_empty()
            || !self.dynamic_aliases.is_empty()
    }

    pub fn awaiting_setup(&self) -> bool {
        self.pending
            .values()
            .any(|p| !matches!(p, Pending::Initialize))
    }

    pub fn request(&mut self, request: &mut Request) {
        if !self.enabled() {
            return;
        }
        if matches!(
            request.method.as_ref(),
            "session/new" | "session/resume" | "session/fork"
        ) && let Some(Params::Object(params)) = &mut request.params
        {
            self.setup
                .apply(&self.init_result["capabilities"]["session"], params);
        }
        match request.method.as_ref() {
            "initialize" => {
                self.pending.insert(request.id.clone(), Pending::Initialize);
            }
            "session/new" => {
                let mut options = Value::Null;
                let mut skip_select = false;
                if let Some(Params::Object(params)) = &mut request.params {
                    if let Some(val) = params.get("model").and_then(Value::as_str) {
                        skip_select = true;
                        let wire = self.configured_to_wire(val);
                        if wire != val {
                            params.insert("model".into(), json!(wire));
                        }
                    } else if params.get("model").is_some_and(|v| !v.is_null()) {
                        skip_select = true;
                    }
                    options = params.get("configOptions").cloned().unwrap_or_default();
                    if !skip_select
                        && let Some(key) = self.init_result["capabilities"]["session"]["_meta"]
                            [INITIAL_MODEL_OPTION]
                            .as_str()
                        && !explicit(&options, key)
                        && let Some(model) = &self.default_model
                        && let Some(entries) = params
                            .entry("configOptions")
                            .or_insert_with(|| json!([]))
                            .as_array_mut()
                    {
                        entries.insert(0, json!({
                            "configId": key, "type": "id", "value": self.configured_to_wire(model),
                        }));
                        skip_select = true;
                    }
                }
                self.pending.insert(
                    request.id.clone(),
                    Pending::New {
                        options,
                        skip_select,
                    },
                );
            }
            "session/set_config_option" => {
                let Some(Params::Object(params)) = &mut request.params else {
                    return;
                };
                let Some(config_id) = params.get("configId").and_then(Value::as_str) else {
                    return;
                };
                let is_model = match &self.model_config_id {
                    Some(known) => config_id == known,
                    None => config_id == "model",
                };
                if !is_model {
                    return;
                }
                let Some(requested) = params
                    .get("value")
                    .and_then(Value::as_str)
                    .map(str::to_owned)
                else {
                    return;
                };
                let resolved = if let Some(selector) = &self.last_raw_selector {
                    let snapshot = self.init_result.clone();
                    self.resolve_wire_model(selector, &snapshot, &requested)
                } else {
                    let wire = self.configured_to_wire(&requested);
                    (wire != requested).then(|| (wire, Some(requested.clone())))
                };
                if let Some((wire, bind)) = resolved {
                    if let Some(canon) = bind
                        && canon != wire
                    {
                        self.dynamic_aliases.insert(canon, wire.clone());
                    }
                    if wire != requested {
                        params.insert("value".into(), json!(wire));
                    }
                }
            }
            _ => {}
        }
    }

    pub fn notification(&mut self, note: &mut Notification) {
        if note.method.as_ref() != "session/update" {
            return;
        }
        let Some(Params::Object(params)) = &mut note.params else {
            return;
        };
        if let Some(update) = params.get_mut("update") {
            self.capture_and_project(update);
        }
    }

    /// None relays the original frame (including errors). Keep the client's
    /// outstanding ID reserved across two sequential upstream requests: the
    /// first has finished before its setter is sent. Reverse RPCs are separate.
    pub async fn response(&mut self, reply: &Reply) -> Option<Message> {
        let Some(pending) = self.pending.remove(reply.id()) else {
            if let Reply::Result { id, result } = reply
                && result.get("configOptions").is_some()
            {
                let mut rewritten = result.clone();
                if self.capture_and_project(&mut rewritten) {
                    return Some(Message::Response(Reply::Result {
                        id: id.clone(),
                        result: rewritten,
                    }));
                }
            }
            return None;
        };
        let Reply::Result { id, result } = reply else {
            return None;
        };
        match pending {
            Pending::Initialize => {
                self.unlisted = accepts_unlisted(result);
                self.init_result = result.clone();
                None
            }
            Pending::New {
                options,
                skip_select,
            } => {
                self.capture_raw_selector(result);
                if !skip_select
                    && let Some(requested) = self.default_model.clone()
                    && let Some(sid) = result["sessionId"].as_str()
                    && let Some(selector) = find_model_selector(result)
                    && let Some(key) = selector["configId"].as_str().map(str::to_owned)
                    && !explicit(&options, &key)
                    && let Some((wire, bind)) =
                        self.resolve_wire_model(selector, result, &requested)
                {
                    if let Some(canon) = bind
                        && canon != wire
                    {
                        self.dynamic_aliases.insert(canon, wire.clone());
                    }
                    if selector["currentValue"].as_str() != Some(wire.as_str()) {
                        let params = json!({
                            "sessionId": sid,
                            "configId": key,
                            "type": "id",
                            "value": wire,
                        });
                        self.pending.insert(
                            id.clone(),
                            Pending::Selecting {
                                setup: result.clone(),
                                key,
                                expected_wire: wire,
                            },
                        );
                        return Some(Message::Request(Request {
                            id: id.clone(),
                            method: "session/set_config_option".into(),
                            params: Params::from_value(params)
                                .expect("setter params are an object"),
                        }));
                    }
                }
                let mut setup = result.clone();
                let changed = self.project_only(&mut setup);
                self.maybe_record_cache(&setup).await;
                changed.then(|| {
                    Message::Response(Reply::Result {
                        id: id.clone(),
                        result: setup,
                    })
                })
            }
            Pending::Selecting {
                mut setup,
                key,
                expected_wire,
            } => {
                // A setter can change other options too. Prefer its snapshot;
                // a bare success only acknowledges the requested change.
                if let Some(options) = result["configOptions"].as_array()
                    && let Some(selected) = options.iter().find(|s| s["configId"] == key)
                {
                    if selected["currentValue"].as_str() != Some(expected_wire.as_str()) {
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
                    option["currentValue"] = json!(expected_wire);
                }
                self.capture_raw_selector(&setup);
                self.project_only(&mut setup);
                self.maybe_record_cache(&setup).await;
                Some(Message::Response(Reply::Result {
                    id: id.clone(),
                    result: setup,
                }))
            }
        }
    }

    async fn maybe_record_cache(&mut self, session: &Value) {
        if self.cache_recorded {
            return;
        }
        let Some((target, cache_path)) = self.live_cache.clone() else {
            return;
        };
        self.cache_recorded = true;
        let version = self
            .detected_version
            .as_ref()
            .map_or(target.acp_version, |v| v.load(Ordering::Relaxed));
        crate::catalog::record_live_session(
            &target,
            &cache_path,
            version,
            &self.init_result,
            session,
        )
        .await;
    }

    fn configured_to_wire(&self, requested: &str) -> String {
        if let Some(wire) = self.model_aliases.get(requested) {
            return wire.clone();
        }
        if let Some(wire) = self.dynamic_aliases.get(requested) {
            return wire.clone();
        }
        if let Some(prefix) = &self.model_prefix
            && !requested.starts_with(prefix.as_str())
        {
            return format!("{prefix}{requested}");
        }
        requested.to_owned()
    }

    fn wire_to_canonical(&self, wire: &str) -> String {
        if let Some((canon, _)) = self.model_aliases.iter().find(|(_, w)| w.as_str() == wire) {
            return canon.clone();
        }
        if let Some((canon, _)) = self
            .dynamic_aliases
            .iter()
            .find(|(_, w)| w.as_str() == wire)
        {
            return canon.clone();
        }
        if let Some(prefix) = &self.model_prefix
            && let Some(stripped) = wire.strip_prefix(prefix.as_str())
            && !stripped.is_empty()
        {
            return stripped.to_owned();
        }
        wire.to_owned()
    }

    fn resolve_wire_model(
        &self,
        selector: &Value,
        result: &Value,
        requested: &str,
    ) -> Option<(String, Option<String>)> {
        let choices = flatten_choices(selector);
        let allow_unlisted = self.unlisted
            || self.policy_unlisted
            || accepts_unlisted(&self.init_result)
            || accepts_unlisted(result)
            || accepts_unlisted(selector);

        if let Some(wire) = self.model_aliases.get(requested)
            && (choices.iter().any(|c| c.value == *wire) || allow_unlisted)
        {
            return Some((wire.clone(), Some(requested.to_owned())));
        }
        if let Some((canon, wire)) = self
            .model_aliases
            .iter()
            .find(|(_, w)| w.as_str() == requested)
            && (choices.iter().any(|c| c.value == *wire) || allow_unlisted)
        {
            return Some((wire.clone(), Some(canon.clone())));
        }
        if let Some(wire) = self.dynamic_aliases.get(requested)
            && choices.iter().any(|c| c.value == *wire)
        {
            return Some((wire.clone(), Some(requested.to_owned())));
        }
        if choices.iter().any(|c| c.value == requested) {
            return Some((requested.to_owned(), None));
        }
        if let Some(prefix) = &self.model_prefix {
            let prefixed = if requested.starts_with(prefix.as_str()) {
                requested.to_owned()
            } else {
                format!("{prefix}{requested}")
            };
            let canon = prefixed
                .strip_prefix(prefix.as_str())
                .filter(|s| !s.is_empty())
                .unwrap_or(requested)
                .to_owned();
            if choices.iter().any(|c| c.value == prefixed) || allow_unlisted {
                return Some((prefixed, Some(canon)));
            }
        }
        if !requested.contains('/') {
            let mut suffix_matches = choices.iter().filter(|c| {
                c.value
                    .rsplit_once('/')
                    .is_some_and(|(ns, tail)| !ns.is_empty() && tail == requested)
            });
            if let Some(first) = suffix_matches.next()
                && suffix_matches.next().is_none()
            {
                return Some((first.value.clone(), Some(requested.to_owned())));
            }
        }
        let req_tokens = alnum_tokens(requested);
        if req_tokens.len() >= 3 {
            let mut alias_matches = choices.iter().filter(|c| {
                if c.value == "default" {
                    return false;
                }
                let val_tokens = alnum_tokens(&c.value);
                let name_tokens = alnum_tokens(&c.name);
                !val_tokens.is_empty()
                    && name_tokens.len() >= 2
                    && req_tokens.len() > name_tokens.len()
                    && name_tokens
                        .iter()
                        .any(|t| t.bytes().all(|b| b.is_ascii_digit()))
                    && val_tokens.iter().all(|vt| req_tokens.contains(vt))
                    && req_tokens.ends_with(&name_tokens)
            });
            if let Some(first) = alias_matches.next()
                && alias_matches.next().is_none()
            {
                return Some((first.value.clone(), Some(requested.to_owned())));
            }
        }
        if allow_unlisted {
            return Some((requested.to_owned(), None));
        }
        None
    }

    fn capture_raw_selector(&mut self, container: &Value) {
        if let Some(selector) = find_model_selector(container) {
            if let Some(key) = selector["configId"].as_str() {
                self.model_config_id = Some(key.to_owned());
            }
            self.last_raw_selector = Some(selector.clone());
        }
    }

    fn capture_and_project(&mut self, container: &mut Value) -> bool {
        self.capture_raw_selector(container);
        self.project_only(container)
    }

    fn project_only(&self, container: &mut Value) -> bool {
        if !self.has_translation() {
            return false;
        }
        let Some(options) = container
            .get_mut("configOptions")
            .and_then(Value::as_array_mut)
        else {
            return false;
        };
        let mut changed = false;
        for option in options.iter_mut() {
            if option["type"] != "select"
                || !(option["category"] == "model" || option["configId"] == "model")
            {
                continue;
            }
            if let Some(cur) = option.get("currentValue").and_then(Value::as_str) {
                let canon = self.wire_to_canonical(cur);
                if canon != cur {
                    option["currentValue"] = json!(canon);
                    changed = true;
                }
            }
            if let Some(list) = option.get_mut("options").and_then(Value::as_array_mut) {
                for entry in list.iter_mut() {
                    if let Some(group) = entry.get_mut("options").and_then(Value::as_array_mut) {
                        for member in group.iter_mut() {
                            if let Some(val) = member.get("value").and_then(Value::as_str) {
                                let canon = self.wire_to_canonical(val);
                                if canon != val {
                                    member["value"] = json!(canon);
                                    changed = true;
                                }
                            }
                        }
                    } else if let Some(val) = entry.get("value").and_then(Value::as_str) {
                        let canon = self.wire_to_canonical(val);
                        if canon != val {
                            entry["value"] = json!(canon);
                            changed = true;
                        }
                    }
                }
            }
        }
        changed
    }
}

fn find_model_selector(container: &Value) -> Option<&Value> {
    container["configOptions"]
        .as_array()?
        .iter()
        .find(|s| s["type"] == "select" && (s["category"] == "model" || s["configId"] == "model"))
}

fn flatten_choices(selector: &Value) -> Vec<Choice> {
    let mut out = Vec::new();
    let Some(options) = selector["options"].as_array() else {
        return out;
    };
    let mut push = |entry: &Value| {
        if let Some(value) = entry["value"].as_str().filter(|v| !v.is_empty()) {
            let name = entry["name"]
                .as_str()
                .filter(|n| !n.is_empty())
                .unwrap_or(value)
                .to_owned();
            out.push(Choice {
                value: value.to_owned(),
                name,
            });
        }
    };
    for entry in options {
        if let Some(group) = entry["options"].as_array() {
            for member in group {
                push(member);
            }
        } else {
            push(entry);
        }
    }
    out
}

fn alnum_tokens(text: &str) -> Vec<String> {
    text.split(|c: char| !c.is_ascii_alphanumeric())
        .filter(|part| !part.is_empty())
        .map(str::to_ascii_lowercase)
        .collect()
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
