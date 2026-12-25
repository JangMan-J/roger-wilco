//! Declarative setup metadata lowering and loopback sidecar RPC bridging.
//!
//! All field names, headers, endpoint paths, and JSON pointers come from
//! `TargetSpec` configuration; nothing here names any specific vendor or CLI.

use crate::AcpAgentConfig;
use agent_client_protocol::{
    RawJsonRpcError, RawJsonRpcId as Id, RawJsonRpcMessage as Message,
    RawJsonRpcNotification as Notification, RawJsonRpcParams as Params,
    RawJsonRpcResponse as Reply,
};
use axum::{
    body::{Body, to_bytes},
    http::{Method, header},
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, HashSet, VecDeque};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicU32, Ordering},
};
use std::time::Duration;
use tokio::{net::TcpStream, time::timeout};

const SIDECAR_BODY_LIMIT: usize = 2 * 1024 * 1024;
const SIDECAR_RPC_TIMEOUT: Duration = Duration::from_secs(3);

/// Declarative `_meta.<namespace>` lowering applied to session setup and fork requests.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SetupMetaSpec {
    pub namespace: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disable_builtin_tools_on_mcp_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub force_eager_mcp_tools_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub eager_mcp_servers_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub additional_roots_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt_append_key: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fork_point_key: Option<String>,
    /// Values for the namespace when the host lends its tools (an `acp` MCP server is declared), such
    /// as the list of its own tools the donor keeps. What the host sent itself is left as it is.
    #[serde(default, skip_serializing_if = "Map::is_empty")]
    pub when_lent: Map<String, Value>,
}

impl SetupMetaSpec {
    pub fn validate(&self) -> Result<(), String> {
        if self.namespace.trim().is_empty() {
            return Err("setup_meta.namespace cannot be empty".into());
        }
        for (label, value) in [
            (
                "disable_builtin_tools_on_mcp_key",
                &self.disable_builtin_tools_on_mcp_key,
            ),
            ("force_eager_mcp_tools_key", &self.force_eager_mcp_tools_key),
            ("eager_mcp_servers_key", &self.eager_mcp_servers_key),
            ("additional_roots_key", &self.additional_roots_key),
            ("system_prompt_append_key", &self.system_prompt_append_key),
            ("fork_point_key", &self.fork_point_key),
        ] {
            if value.as_ref().is_some_and(|s| s.trim().is_empty()) {
                return Err(format!("setup_meta.{label} cannot be empty"));
            }
        }
        Ok(())
    }

    pub fn apply_request(&self, method: &str, params: &mut Map<String, Value>) {
        if !matches!(
            method,
            "session/new" | "session/resume" | "session/load" | "session/fork"
        ) {
            return;
        }
        if params.get("_meta").is_some_and(|v| !v.is_object()) {
            return;
        }

        let mut seen = HashSet::new();
        let mcp_names: Vec<String> = params
            .get("mcpServers")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(|s| s.get("name").and_then(Value::as_str))
            .filter(|name| !name.is_empty() && seen.insert(*name))
            .map(str::to_owned)
            .collect();
        let has_mcp = params
            .get("mcpServers")
            .and_then(Value::as_array)
            .is_some_and(|servers| !servers.is_empty());

        let additional_dirs = params
            .get("additionalDirectories")
            .and_then(Value::as_array)
            .filter(|dirs| !dirs.is_empty())
            .cloned();

        let append_prompt = self.system_prompt_append_key.as_ref().and_then(|_| {
            let prompt = params.get("systemPrompt")?;
            if prompt.get("mode").and_then(Value::as_str) != Some("append") {
                return None;
            }
            let text = prompt
                .get("content")?
                .as_array()?
                .iter()
                .filter(|block| block.get("type").and_then(Value::as_str) == Some("text"))
                .filter_map(|block| block.get("text").and_then(Value::as_str))
                .collect::<Vec<_>>()
                .join("\n\n");
            (!text.is_empty()).then_some(text)
        });

        let fork_cursor = (method == "session/fork")
            .then(|| {
                params
                    .get("cursorId")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_owned)
            })
            .flatten();

        let want_mcp_keys = has_mcp
            && (self.disable_builtin_tools_on_mcp_key.is_some()
                || self.force_eager_mcp_tools_key.is_some()
                || (self.eager_mcp_servers_key.is_some() && !mcp_names.is_empty()));
        let want_roots = self.additional_roots_key.is_some() && additional_dirs.is_some();
        let want_prompt = self.system_prompt_append_key.is_some() && append_prompt.is_some();
        let want_fork = self.fork_point_key.is_some() && fork_cursor.is_some();

        let lent = !self.when_lent.is_empty()
            && params
                .get("mcpServers")
                .and_then(Value::as_array)
                .is_some_and(|servers| servers.iter().any(|s| s["type"] == "acp"));

        if !want_mcp_keys && !want_roots && !want_prompt && !want_fork && !lent {
            return;
        }

        let Some(meta) = params
            .entry("_meta")
            .or_insert_with(|| json!({}))
            .as_object_mut()
        else {
            return;
        };
        if meta.get(&self.namespace).is_some_and(|v| !v.is_object()) {
            return;
        }
        let Some(ns) = meta
            .entry(self.namespace.clone())
            .or_insert_with(|| json!({}))
            .as_object_mut()
        else {
            return;
        };

        if lent {
            fill(ns, &self.when_lent);
        }
        if has_mcp {
            if let Some(key) = &self.disable_builtin_tools_on_mcp_key {
                ns.entry(key.clone()).or_insert_with(|| json!(true));
            }
            if let Some(key) = &self.force_eager_mcp_tools_key {
                ns.entry(key.clone()).or_insert_with(|| json!(true));
            }
            if let Some(key) = &self.eager_mcp_servers_key
                && !mcp_names.is_empty()
            {
                ns.entry(key.clone()).or_insert_with(|| json!(mcp_names));
            }
        }
        if let (Some(key), Some(dirs)) = (&self.additional_roots_key, additional_dirs) {
            ns.entry(key.clone()).or_insert_with(|| Value::Array(dirs));
        }
        if let (Some(key), Some(cursor)) = (&self.fork_point_key, fork_cursor) {
            ns.entry(key.clone())
                .or_insert_with(|| json!({ "messageId": cursor }));
        }
        let lowered_prompt =
            if let (Some(key), Some(text)) = (&self.system_prompt_append_key, append_prompt) {
                let slot = ns.entry(key.clone()).or_insert_with(|| json!({}));
                slot.as_object_mut().is_some_and(|prompt| {
                    prompt.entry("append").or_insert_with(|| json!(text));
                    true
                })
            } else {
                false
            };
        if lowered_prompt {
            params.remove("systemPrompt");
        }
    }
}

/// Add what is missing, at every depth, and change nothing that is there.
fn fill(into: &mut Map<String, Value>, add: &Map<String, Value>) {
    for (key, value) in add {
        match (into.get_mut(key), value) {
            (Some(Value::Object(into)), Value::Object(add)) => fill(into, add),
            (Some(_), _) => {}
            (None, _) => {
                into.insert(key.clone(), value.clone());
            }
        }
    }
}

/// Declarative loopback HTTP JSON RPC configuration for donor control endpoints.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarRpcSpec {
    pub token_env: String,
    pub token_header: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step_cancel: Option<StepCancelSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<SidecarQuotaSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<SidecarTitleSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delete: Option<SidecarDeleteSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_status: Option<SidecarAuthStatusSpec>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub compaction: Option<crate::compaction::CompactionSpec>,
}

/// Merge only the title into the sidecar's conversation annotations.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarTitleSpec {
    pub path: String,
    pub session_field: String,
    pub annotations_field: String,
    pub title_field: String,
    pub merge_field: String,
}

/// Delete a donor conversation by id (plus optional summary index row) through the loopback server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarDeleteSpec {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary_path: Option<String>,
    pub session_field: String,
}

/// Read donor authentication state through the loopback server.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarAuthStatusSpec {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub state_pointer: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct StepCancelSpec {
    /// Named reports that are not independently cancellable operations.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_tools: Vec<String>,
    pub steps_path: String,
    pub cancel_path: String,
    pub session_field: String,
    pub steps_pointer: String,
    pub tool_id_pointer: String,
    pub indices_field: String,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SidecarQuotaSpec {
    pub path: String,
    pub groups_pointer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_label_pointer: Option<String>,
    pub buckets_pointer: String,
    pub id_pointer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub label_pointer: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_pointer: Option<String>,
    pub remaining_fraction_pointer: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reset_time_pointer: Option<String>,
}

impl SidecarRpcSpec {
    pub fn validate(&self) -> Result<(), String> {
        if self.token_env.trim().is_empty() || self.token_env.contains('=') {
            return Err("sidecar_rpc.token_env must be a valid variable name".into());
        }
        if self.token_header.trim().is_empty() {
            return Err("sidecar_rpc.token_header cannot be empty".into());
        }
        if self.step_cancel.is_none()
            && self.quota.is_none()
            && self.title.is_none()
            && self.delete.is_none()
            && self.auth_status.is_none()
            && self.compaction.is_none()
        {
            return Err(
                "sidecar_rpc requires step_cancel, quota, title, delete, auth_status, or compaction"
                    .into(),
            );
        }
        if let Some(compaction) = &self.compaction {
            compaction.validate()?;
        }
        if let Some(delete) = &self.delete {
            if !delete.path.starts_with('/') {
                return Err("sidecar_rpc.delete.path must start with '/'".into());
            }
            if delete
                .summary_path
                .as_deref()
                .is_some_and(|p| !p.starts_with('/'))
            {
                return Err("sidecar_rpc.delete.summary_path must start with '/'".into());
            }
            if delete.session_field.trim().is_empty() {
                return Err("sidecar_rpc.delete.session_field cannot be empty".into());
            }
        }
        if let Some(auth_status) = &self.auth_status {
            if !auth_status.path.starts_with('/') {
                return Err("sidecar_rpc.auth_status.path must start with '/'".into());
            }
            if auth_status
                .state_pointer
                .as_deref()
                .is_some_and(|p| !p.starts_with('/'))
            {
                return Err("sidecar_rpc.auth_status.state_pointer must start with '/'".into());
            }
        }
        if let Some(title) = &self.title {
            if !title.path.starts_with('/') {
                return Err("sidecar_rpc.title.path must start with '/'".into());
            }
            if [
                &title.session_field,
                &title.annotations_field,
                &title.merge_field,
                &title.title_field,
            ]
            .iter()
            .any(|name| name.trim().is_empty())
                || title.session_field == title.annotations_field
                || title.session_field == title.merge_field
                || title.annotations_field == title.merge_field
            {
                return Err(
                    "sidecar_rpc.title requires nonempty fields and distinct top-level field names"
                        .into(),
                );
            }
        }
        if let Some(step) = &self.step_cancel {
            if !step.steps_path.starts_with('/') || !step.cancel_path.starts_with('/') {
                return Err("sidecar_rpc.step_cancel paths must start with '/'".into());
            }
            if step.session_field.trim().is_empty() || step.indices_field.trim().is_empty() {
                return Err("sidecar_rpc.step_cancel field names cannot be empty".into());
            }
            if !step.steps_pointer.starts_with('/') || !step.tool_id_pointer.starts_with('/') {
                return Err("sidecar_rpc.step_cancel JSON pointers must start with '/'".into());
            }
        }
        if let Some(quota) = &self.quota {
            if !quota.path.starts_with('/') {
                return Err("sidecar_rpc.quota.path must start with '/'".into());
            }
            for ptr in [
                Some(&quota.groups_pointer),
                quota.group_label_pointer.as_ref(),
                Some(&quota.buckets_pointer),
                Some(&quota.id_pointer),
                quota.label_pointer.as_ref(),
                quota.window_pointer.as_ref(),
                Some(&quota.remaining_fraction_pointer),
                quota.reset_time_pointer.as_ref(),
            ]
            .into_iter()
            .flatten()
            {
                if !ptr.starts_with('/') {
                    return Err("sidecar_rpc.quota JSON pointers must start with '/'".into());
                }
            }
        }
        Ok(())
    }
}

enum RpcFail {
    InvalidParams(String),
    Internal(String),
}

impl RpcFail {
    fn into_jsonrpc(self) -> Box<RawJsonRpcError> {
        let (code, message) = match self {
            Self::InvalidParams(msg) => (-32602, msg),
            Self::Internal(msg) => (-32603, msg),
        };
        Box::new(RawJsonRpcError::new(code, message))
    }
}

#[derive(Debug)]
pub(crate) struct SidecarClient {
    spec: SidecarRpcSpec,
    token: Mutex<String>,
    pid: Arc<AtomicU32>,
    pinned_port: Mutex<Option<u16>>,
    cached_port: Mutex<Option<u16>>,
}

impl SidecarClient {
    pub fn prepare(config: &mut AcpAgentConfig, spec: SidecarRpcSpec) -> Arc<Self> {
        let token = mint_token();
        *config = config.clone().env(&spec.token_env, &token);
        Arc::new(Self {
            spec,
            token: Mutex::new(token),
            pid: Arc::new(AtomicU32::new(0)),
            pinned_port: Mutex::new(None),
            cached_port: Mutex::new(None),
        })
    }

    pub fn pid_slot(&self) -> Arc<AtomicU32> {
        self.pid.clone()
    }

    pub fn has_step_cancel(&self) -> bool {
        self.spec.step_cancel.is_some()
    }

    pub fn has_quota(&self) -> bool {
        self.spec.quota.is_some()
    }

    pub(crate) fn compaction(&self) -> Option<&crate::compaction::CompactionSpec> {
        self.spec.compaction.as_ref()
    }

    /// Ports of the one server that serves a session. Every server answers for every
    /// session, so with several the owner is the process holding the session's file.
    pub(crate) fn owner_ports(&self, session_file: &str) -> Vec<u16> {
        if let Some(port) = self.pinned_port.lock().ok().and_then(|g| *g) {
            return vec![port];
        }
        owner_ports(self.pid.load(Ordering::Acquire), session_file)
    }

    pub fn has_title(&self) -> bool {
        self.spec.title.is_some()
    }

    pub fn has_delete(&self) -> bool {
        self.spec.delete.is_some()
    }

    pub fn has_auth_status(&self) -> bool {
        self.spec.auth_status.is_some()
    }

    /// Pin an explicitly discovered server endpoint (`daemon/cli-server.json`),
    /// bypassing `/proc` socket table discovery and replacing the minted token.
    pub(crate) fn set_endpoint(&self, port: u16, token: String) {
        if let Ok(mut g) = self.token.lock() {
            *g = token;
        }
        if let Ok(mut g) = self.pinned_port.lock() {
            *g = Some(port);
        }
        if let Ok(mut g) = self.cached_port.lock() {
            *g = Some(port);
        }
    }

    fn current_token(&self) -> String {
        self.token.lock().map(|g| g.clone()).unwrap_or_default()
    }

    pub fn annotate_initialize(&self, init_result: &mut Value) {
        if self.has_title()
            && let Some(session) = init_result
                .pointer_mut("/capabilities/session")
                .and_then(Value::as_object_mut)
        {
            session.entry("title").or_insert_with(|| json!({}));
        }
        if self.has_delete()
            && let Some(session) = init_result
                .pointer_mut("/capabilities/session")
                .and_then(Value::as_object_mut)
        {
            session.entry("delete").or_insert_with(|| json!({}));
        }
        if self.has_quota()
            && let Some(caps) = init_result
                .get_mut("capabilities")
                .and_then(Value::as_object_mut)
        {
            caps.entry("quota").or_insert_with(|| json!({}));
        }
        if self.has_auth_status()
            && let Some(caps) = init_result
                .get_mut("capabilities")
                .and_then(Value::as_object_mut)
        {
            let auth = caps.entry("auth").or_insert_with(|| json!({}));
            if let Some(auth_obj) = auth.as_object_mut() {
                auth_obj.entry("status").or_insert_with(|| json!({}));
            }
        }
        let Some(synth) = init_result
            .pointer_mut("/capabilities/_meta/roger.synthesis/synthesized")
            .and_then(Value::as_array_mut)
        else {
            return;
        };
        if self.has_step_cancel() && !synth.iter().any(|v| v.as_str() == Some("tool_call/cancel")) {
            synth.push(json!("tool_call/cancel"));
        }
        if self.has_quota() && !synth.iter().any(|v| v.as_str() == Some("quota/status")) {
            synth.push(json!("quota/status"));
        }
        if self.has_title()
            && !synth
                .iter()
                .any(|v| v.as_str() == Some("session/set_title"))
        {
            synth.push(json!("session/set_title"));
        }
        if self.has_delete() && !synth.iter().any(|v| v.as_str() == Some("session/delete")) {
            synth.push(json!("session/delete"));
        }
        if self.has_auth_status() && !synth.iter().any(|v| v.as_str() == Some("auth/status")) {
            synth.push(json!("auth/status"));
        }
    }

    pub fn annotate_tool_update(&self, update: &mut Value) {
        let Some(spec) = &self.spec.step_cancel else {
            return;
        };
        if update
            .get("name")
            .and_then(Value::as_str)
            .is_some_and(|name| spec.exclude_tools.iter().any(|t| t == name))
        {
            return;
        }
        let Some(obj) = update.as_object_mut() else {
            return;
        };
        if obj.get("sessionUpdate").and_then(Value::as_str) != Some("tool_call_update") {
            return;
        }
        let status = obj.get("status").and_then(Value::as_str).unwrap_or("");
        if matches!(status, "completed" | "failed" | "cancelled") {
            return;
        }
        obj.entry("capabilities")
            .or_insert_with(|| json!({ "cancel": {} }));
    }

    pub async fn handle_cancel_request(
        self: Arc<Self>,
        id: Id,
        params: Option<Map<String, Value>>,
    ) -> Message {
        let outcome = async {
            let step_spec = self
                .spec
                .step_cancel
                .as_ref()
                .ok_or_else(|| RpcFail::Internal("step_cancel not configured".into()))?;
            let params = params.ok_or_else(|| RpcFail::InvalidParams("Invalid params".into()))?;
            let sid = params
                .get("sessionId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| RpcFail::InvalidParams("Missing sessionId".into()))?;
            let tool_id = params
                .get("toolCallId")
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| RpcFail::InvalidParams("Missing toolCallId".into()))?;

            let steps_body = self
                .post_json(
                    &step_spec.steps_path,
                    &json!({ &step_spec.session_field: sid }),
                )
                .await
                .map_err(RpcFail::Internal)?;
            let indices: Vec<usize> = steps_body
                .pointer(&step_spec.steps_pointer)
                .and_then(Value::as_array)
                .map(|steps| {
                    steps
                        .iter()
                        .enumerate()
                        .filter_map(|(idx, st)| {
                            (st.pointer(&step_spec.tool_id_pointer)
                                .and_then(Value::as_str)
                                == Some(tool_id))
                            .then_some(idx)
                        })
                        .collect()
                })
                .unwrap_or_default();
            if indices.is_empty() {
                return Err(RpcFail::InvalidParams(format!(
                    "Unknown toolCallId: {tool_id}"
                )));
            }
            self.post_json(
                &step_spec.cancel_path,
                &json!({
                    &step_spec.session_field: sid,
                    &step_spec.indices_field: indices,
                }),
            )
            .await
            .map_err(RpcFail::Internal)?;
            Ok(json!({}))
        }
        .await;

        match outcome {
            Ok(result) => Message::Response(Reply::Result { id, result }),
            Err(fail) => Message::Response(Reply::Error {
                id,
                error: fail.into_jsonrpc(),
            }),
        }
    }

    pub async fn handle_title_request(
        self: Arc<Self>,
        id: Id,
        session: String,
        title: String,
        is_open: bool,
    ) -> Vec<Message> {
        if title.contains(['\n', '\r']) || title.trim().is_empty() {
            return vec![Message::Response(Reply::Error {
                id,
                error: RpcFail::InvalidParams("Title must be a nonempty single line".into())
                    .into_jsonrpc(),
            })];
        }
        let trimmed = title.trim().to_owned();
        let spec = self.spec.title.as_ref().expect("configured title sidecar");
        let body = json!({
            &spec.session_field: session,
            &spec.annotations_field: { &spec.title_field: trimmed },
            &spec.merge_field: true,
        });
        match self.call_status(&spec.path, &body).await {
            Ok((200..300, _)) => {
                let mut out = Vec::new();
                if is_open
                    && let Some(obj) = json!({
                        "sessionId": session,
                        "update": {
                            "sessionUpdate": "session_info_update",
                            "title": trimmed,
                        },
                    })
                    .as_object()
                    .cloned()
                {
                    out.push(Message::Notification(Notification {
                        method: "session/update".into(),
                        params: Some(Params::Object(obj)),
                    }));
                }
                out.push(Message::Response(Reply::Result {
                    id,
                    result: json!({"title": trimmed}),
                }));
                out
            }
            Ok((404, v)) if v.get("code").and_then(Value::as_str) == Some("not_found") => {
                let err = RawJsonRpcError::new(-32002, "Resource not found")
                    .data(json!({"sessionId": session}));
                vec![Message::Response(Reply::Error {
                    id,
                    error: Box::new(err),
                })]
            }
            Ok((code, _)) => vec![Message::Response(Reply::Error {
                id,
                error: RpcFail::Internal(format!("sidecar HTTP {code}")).into_jsonrpc(),
            })],
            Err(message) => vec![Message::Response(Reply::Error {
                id,
                error: RpcFail::Internal(message).into_jsonrpc(),
            })],
        }
    }

    /// Delete a donor conversation (and its summary index row when configured).
    /// A missing id is treated as already deleted so `session/delete` stays idempotent.
    pub async fn handle_delete_request(self: Arc<Self>, id: Id, session: String) -> Vec<Message> {
        let spec = self
            .spec
            .delete
            .as_ref()
            .expect("configured delete sidecar");
        let body = json!({ &spec.session_field: session });
        let primary = self.call_status(&spec.path, &body).await;
        if let Some(summary_path) = &spec.summary_path {
            let _ = self.call_status(summary_path, &body).await;
        }
        match primary {
            Ok((200..300, _)) => vec![Message::Response(Reply::Result {
                id,
                result: json!({}),
            })],
            Ok((404, v)) if v.get("code").and_then(Value::as_str) == Some("not_found") => {
                vec![Message::Response(Reply::Result {
                    id,
                    result: json!({}),
                })]
            }
            Ok((code, _)) => vec![Message::Response(Reply::Error {
                id,
                error: RpcFail::Internal(format!("sidecar HTTP {code}")).into_jsonrpc(),
            })],
            Err(message) => vec![Message::Response(Reply::Error {
                id,
                error: RpcFail::Internal(message).into_jsonrpc(),
            })],
        }
    }

    async fn fetch_auth_state(&self) -> Result<&'static str, String> {
        let spec = self
            .spec
            .auth_status
            .as_ref()
            .ok_or_else(|| "auth_status sidecar not configured".to_owned())?;
        match self.call_status(&spec.path, &json!({})).await {
            Ok((200..300, v)) => {
                let pointer = spec
                    .state_pointer
                    .as_deref()
                    .unwrap_or("/authResult/hasValidAuth");
                Ok(match v.pointer(pointer).and_then(Value::as_bool) {
                    Some(true) => "authenticated",
                    Some(false) => "unauthenticated",
                    None => "unknown",
                })
            }
            Ok((401, _)) => Ok("unauthenticated"),
            Ok((code, _)) => Err(format!("sidecar HTTP {code}")),
            Err(message) => Err(message),
        }
    }

    /// Read donor authentication state and lower it to the ACP `auth/status` shape.
    pub async fn handle_auth_status_request(self: Arc<Self>, id: Id) -> Vec<Message> {
        match self.fetch_auth_state().await {
            Ok(state) => {
                let payload = json!({ "state": state });
                let mut out = Vec::with_capacity(2);
                if let Some(obj) = payload.as_object().cloned() {
                    out.push(Message::Notification(Notification {
                        method: "auth/status_update".into(),
                        params: Some(Params::Object(obj)),
                    }));
                }
                out.push(Message::Response(Reply::Result {
                    id,
                    result: payload,
                }));
                out
            }
            Err(message) => vec![Message::Response(Reply::Error {
                id,
                error: RpcFail::Internal(message).into_jsonrpc(),
            })],
        }
    }

    pub async fn background_auth_notification(self: Arc<Self>) -> Option<Message> {
        let state = self.fetch_auth_state().await.ok()?;
        let obj = json!({ "state": state }).as_object().cloned()?;
        Some(Message::Notification(Notification {
            method: "auth/status_update".into(),
            params: Some(Params::Object(obj)),
        }))
    }

    pub async fn handle_quota_request(self: Arc<Self>, id: Id) -> Vec<Message> {
        match self.fetch_quota_pools().await {
            Ok(pools) => {
                let payload = json!({ "pools": pools });
                let mut out = Vec::with_capacity(2);
                if let Some(obj) = payload.as_object().cloned() {
                    out.push(Message::Notification(Notification {
                        method: "quota/status_update".into(),
                        params: Some(Params::Object(obj)),
                    }));
                }
                out.push(Message::Response(Reply::Result {
                    id,
                    result: payload,
                }));
                out
            }
            Err(message) => vec![Message::Response(Reply::Error {
                id,
                error: RpcFail::Internal(message).into_jsonrpc(),
            })],
        }
    }

    pub async fn background_quota_notification(self: Arc<Self>) -> Option<Message> {
        let pools = self.fetch_quota_pools().await.ok()?;
        if pools.is_empty() {
            return None;
        }
        let obj = json!({ "pools": pools }).as_object().cloned()?;
        Some(Message::Notification(Notification {
            method: "quota/status_update".into(),
            params: Some(Params::Object(obj)),
        }))
    }

    /// Issue one unary Connect call to the donor's loopback language server.
    pub(crate) async fn call(&self, path: &str, payload: &Value) -> Result<Value, String> {
        self.post_json(path, payload).await
    }

    /// Unary POST preserving the HTTP status and decoded JSON body. A Connect
    /// `404` carrying `{"code":"not_found"}` is a resource miss on the active
    /// listener, so it does not evict `cached_port`.
    pub(crate) async fn call_status(
        &self,
        path: &str,
        payload: &Value,
    ) -> Result<(u16, Value), String> {
        let is_resource_miss = |status: u16, value: &Value| {
            status == 404 && value.get("code").and_then(Value::as_str) == Some("not_found")
        };
        if let Some(port) = self.pinned_port.lock().ok().and_then(|g| *g) {
            return self.post_to_port(port, path, payload).await;
        }
        let cached = self.cached_port.lock().ok().and_then(|g| *g);
        if let Some(port) = cached {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value))
                    if (200..300).contains(&status) || is_resource_miss(status, &value) =>
                {
                    return Ok((status, value));
                }
                Ok((404, _)) | Err(_) => {
                    if let Ok(mut g) = self.cached_port.lock()
                        && *g == Some(port)
                    {
                        *g = None;
                    }
                }
                Ok((status, value)) => return Ok((status, value)),
            }
        }

        let root_pid = self.pid.load(Ordering::Acquire);
        if root_pid == 0 {
            return Err("sidecar donor process is not running".into());
        }
        let candidates = discover_loopback_ports(root_pid);
        if candidates.is_empty() {
            return Err(format!(
                "no loopback sidecar listener found for donor pid {root_pid}"
            ));
        }

        let mut last_err = String::from("no sidecar candidate accepted request");
        for port in candidates {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value))
                    if (200..300).contains(&status) || is_resource_miss(status, &value) =>
                {
                    if let Ok(mut g) = self.cached_port.lock() {
                        *g = Some(port);
                    }
                    return Ok((status, value));
                }
                Ok((404, _)) => {
                    last_err = format!("sidecar port {port} returned HTTP 404");
                }
                Ok((status, value)) => {
                    return Ok((status, value));
                }
                Err(err) => {
                    last_err = err;
                }
            }
        }
        Err(last_err)
    }

    /// Open a server-streaming Connect call and yield each frame's JSON message.
    /// Frames are the Connect envelope: 1 flag byte, 4-byte big-endian length,
    /// then a JSON message body.
    pub(crate) async fn stream(
        self: Arc<Self>,
        path: &str,
        payload: &Value,
    ) -> Result<tokio::sync::mpsc::UnboundedReceiver<Value>, String> {
        if let Some(port) = self.pinned_port.lock().ok().and_then(|g| *g) {
            return self.stream_port(port, path, payload).await;
        }
        let root_pid = self.pid.load(Ordering::Acquire);
        if root_pid == 0 {
            return Err("sidecar donor process is not running".into());
        }
        // Prefer the port a unary call already proved; the process-tree scan
        // can come up empty while the donor churns descriptors.
        let cached = self.cached_port.lock().ok().and_then(|g| *g);
        let candidates = match cached {
            Some(port) => vec![port],
            None => discover_loopback_ports(root_pid),
        };
        if candidates.is_empty() {
            return Err(format!(
                "no loopback sidecar listener found for donor pid {root_pid}"
            ));
        }
        self.stream_port(candidates[0], path, payload).await
    }

    pub(crate) async fn stream_port(
        &self,
        port: u16,
        path: &str,
        payload: &Value,
    ) -> Result<tokio::sync::mpsc::UnboundedReceiver<Value>, String> {
        let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
        let stream = match timeout(SIDECAR_RPC_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => {
                if let Ok(mut g) = self.cached_port.lock()
                    && *g == Some(port)
                {
                    *g = None;
                }
                return Err(format!("sidecar connect {addr}: {err}"));
            }
            Err(_) => return Err(format!("sidecar connect {addr} timed out")),
        };
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|err| format!("sidecar handshake {addr}: {err}"))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let token = self.current_token();
        let mut builder = hyper::Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/connect+json")
            .header(header::HOST, format!("127.0.0.1:{port}"))
            .header(self.spec.token_header.as_str(), token.as_str());
        for (name, value) in &self.spec.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        // Connect server-streaming carries exactly one request message,
        // wrapped in a 5-byte envelope. A bare JSON body is rejected.
        let message = payload.to_string().into_bytes();
        let mut framed = Vec::with_capacity(5 + message.len());
        framed.push(0);
        framed.extend_from_slice(&(message.len() as u32).to_be_bytes());
        framed.extend_from_slice(&message);
        let request = builder
            .body(Body::from(framed))
            .map_err(|err| err.to_string())?;
        let response = match timeout(SIDECAR_RPC_TIMEOUT, sender.send_request(request)).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(err)) => return Err(format!("sidecar stream {addr}: {err}")),
            Err(_) => return Err(format!("sidecar stream {addr} timed out")),
        };
        if !(200..300).contains(&response.status().as_u16()) {
            return Err(format!("sidecar stream HTTP {}", response.status()));
        }
        tokio::spawn(async move {
            use http_body_util::BodyExt as _;
            let mut body = response.into_body();
            let mut buf: Vec<u8> = Vec::new();
            loop {
                // A quiet stream must not outlive the one who reads it.
                let frame = tokio::select! {
                    frame = body.frame() => frame,
                    _ = tx.closed() => break,
                };
                let Some(frame) = frame else { break };
                let Ok(frame) = frame else { break };
                let Some(chunk) = frame.data_ref() else {
                    continue;
                };
                buf.extend_from_slice(chunk);
                loop {
                    if buf.len() < 5 {
                        break;
                    }
                    let flags = buf[0];
                    let len = u32::from_be_bytes([buf[1], buf[2], buf[3], buf[4]]) as usize;
                    if buf.len() < 5 + len {
                        break;
                    }
                    let message = &buf[5..5 + len];
                    // 0x02 closes the stream. Its payload is an end envelope,
                    // not a state update, so it is not forwarded.
                    if flags & 0x02 == 0
                        && let Ok(value) = serde_json::from_slice::<Value>(message)
                    {
                        let _ = tx.send(value);
                    }
                    let end = flags & 0x02 != 0;
                    buf.drain(..5 + len);
                    if end {
                        return;
                    }
                }
            }
        });
        Ok(rx)
    }

    async fn fetch_quota_pools(&self) -> Result<Vec<Value>, String> {
        let quota = self
            .spec
            .quota
            .as_ref()
            .ok_or_else(|| "quota sidecar not configured".to_owned())?;
        let body = self.post_json(&quota.path, &json!({})).await?;
        Ok(project_quota_pools(quota, &body))
    }

    async fn post_json(&self, path: &str, payload: &Value) -> Result<Value, String> {
        if let Some(port) = self.pinned_port.lock().ok().and_then(|g| *g) {
            return match self.post_to_port(port, path, payload).await {
                Ok((status, value)) if (200..300).contains(&status) => Ok(value),
                Ok((status, _)) => Err(format!("sidecar HTTP {status}")),
                Err(err) => Err(err),
            };
        }
        let cached = self.cached_port.lock().ok().and_then(|g| *g);
        if let Some(port) = cached {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value)) if (200..300).contains(&status) => return Ok(value),
                Ok((404, _)) | Err(_) => {
                    if let Ok(mut g) = self.cached_port.lock()
                        && *g == Some(port)
                    {
                        *g = None;
                    }
                }
                Ok((status, _)) => return Err(format!("sidecar HTTP {status}")),
            }
        }

        let root_pid = self.pid.load(Ordering::Acquire);
        if root_pid == 0 {
            return Err("sidecar donor process is not running".into());
        }
        let candidates = discover_loopback_ports(root_pid);
        if candidates.is_empty() {
            return Err(format!(
                "no loopback sidecar listener found for donor pid {root_pid}"
            ));
        }

        let mut last_err = String::from("no sidecar candidate accepted request");
        for port in candidates {
            match self.post_to_port(port, path, payload).await {
                Ok((status, value)) if (200..300).contains(&status) => {
                    if let Ok(mut g) = self.cached_port.lock() {
                        *g = Some(port);
                    }
                    return Ok(value);
                }
                Ok((404, _)) => {
                    last_err = format!("sidecar port {port} returned HTTP 404");
                }
                Ok((status, _)) => {
                    last_err = format!("sidecar port {port} returned HTTP {status}");
                }
                Err(err) => {
                    last_err = err;
                }
            }
        }
        Err(last_err)
    }

    pub(crate) async fn post_to_port(
        &self,
        port: u16,
        path: &str,
        payload: &Value,
    ) -> Result<(u16, Value), String> {
        let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
        let stream = match timeout(SIDECAR_RPC_TIMEOUT, TcpStream::connect(addr)).await {
            Ok(Ok(stream)) => stream,
            Ok(Err(err)) => return Err(format!("sidecar connect {addr}: {err}")),
            Err(_) => return Err(format!("sidecar connect {addr} timed out")),
        };
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|err| format!("sidecar handshake {addr}: {err}"))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let token = self.current_token();
        let mut builder = hyper::Request::builder()
            .method(Method::POST)
            .uri(path)
            .header(header::CONTENT_TYPE, "application/json")
            .header(header::HOST, format!("127.0.0.1:{port}"))
            .header(self.spec.token_header.as_str(), token.as_str());
        for (name, value) in &self.spec.headers {
            builder = builder.header(name.as_str(), value.as_str());
        }
        let request = builder
            .body(Body::from(payload.to_string()))
            .map_err(|err| err.to_string())?;
        let response = match timeout(SIDECAR_RPC_TIMEOUT, sender.send_request(request)).await {
            Ok(Ok(resp)) => resp,
            Ok(Err(err)) => return Err(format!("sidecar request {addr}: {err}")),
            Err(_) => return Err(format!("sidecar request {addr} timed out")),
        };
        let status = response.status().as_u16();
        let bytes = match timeout(
            SIDECAR_RPC_TIMEOUT,
            to_bytes(Body::new(response.into_body()), SIDECAR_BODY_LIMIT),
        )
        .await
        {
            Ok(Ok(bytes)) => bytes,
            Ok(Err(err)) => return Err(format!("sidecar body {addr}: {err}")),
            Err(_) => return Err(format!("sidecar body {addr} timed out")),
        };
        if !(200..300).contains(&status) {
            return Ok((
                status,
                serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            ));
        }
        if bytes.iter().all(|b| b.is_ascii_whitespace()) {
            return Ok((status, json!({})));
        }
        let parsed = serde_json::from_slice(&bytes)
            .map_err(|err| format!("sidecar invalid JSON from {addr}: {err}"))?;
        Ok((status, parsed))
    }
}

fn mint_token() -> String {
    let mut bytes = [0u8; 16];
    let _ = getrandom::fill(&mut bytes);
    let mut out = String::with_capacity(32);
    for byte in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

fn project_quota_pools(spec: &SidecarQuotaSpec, body: &Value) -> Vec<Value> {
    let Some(groups) = body.pointer(&spec.groups_pointer).and_then(Value::as_array) else {
        return Vec::new();
    };
    let mut pools = Vec::new();
    for group in groups {
        let group_label = spec
            .group_label_pointer
            .as_deref()
            .and_then(|ptr| group.pointer(ptr))
            .and_then(Value::as_str)
            .map(str::trim)
            .unwrap_or("");
        let Some(buckets) = group
            .pointer(&spec.buckets_pointer)
            .and_then(Value::as_array)
        else {
            continue;
        };
        for bucket in buckets {
            let Some(id) = bucket
                .pointer(&spec.id_pointer)
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                continue;
            };
            let raw_label = spec
                .label_pointer
                .as_deref()
                .and_then(|ptr| bucket.pointer(ptr))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let window = spec
                .window_pointer
                .as_deref()
                .and_then(|ptr| bucket.pointer(ptr))
                .and_then(Value::as_str)
                .map(str::trim)
                .unwrap_or("");
            let reset_time = spec
                .reset_time_pointer
                .as_deref()
                .and_then(|ptr| bucket.pointer(ptr))
                .and_then(Value::as_str)
                .map(str::trim)
                .filter(|s| !s.is_empty());
            let Some(remaining) = bucket
                .pointer(&spec.remaining_fraction_pointer)
                .and_then(Value::as_f64)
                .or_else(|| reset_time.map(|_| 0.0))
            else {
                continue;
            };
            let clamped = remaining.clamp(0.0, 1.0);
            let used_percent = (((1.0 - clamped) * 10_000.0).round()) / 100.0;
            let state = if remaining <= 0.0 {
                "exhausted"
            } else {
                "available"
            };
            let label = if !group_label.is_empty() && !window.is_empty() {
                format!("{group_label} ({window})")
            } else if !raw_label.is_empty() {
                raw_label.to_owned()
            } else if !group_label.is_empty() {
                group_label.to_owned()
            } else {
                id.to_owned()
            };
            let meter_id = if !window.is_empty() { window } else { id };
            let mut meter = Map::new();
            meter.insert("meterId".into(), json!(meter_id));
            meter.insert("usedPercent".into(), json!(used_percent));
            if let Some(resets_at) = reset_time {
                meter.insert("resetsAt".into(), json!(resets_at));
            }
            pools.push(json!({
                "poolId": id,
                "label": label,
                "state": state,
                "meters": [Value::Object(meter)],
            }));
        }
    }
    pools
}

#[cfg(target_os = "linux")]
fn process_tree(root_pid: u32) -> Vec<u32> {
    const MAX_TREE_PIDS: usize = 64;
    let mut pids = Vec::new();
    let mut visited = HashSet::new();
    let mut queue = VecDeque::from([root_pid]);
    while let Some(pid) = queue.pop_front() {
        if pids.len() >= MAX_TREE_PIDS || !visited.insert(pid) {
            continue;
        }
        pids.push(pid);
        let task_dir = format!("/proc/{pid}/task");
        let Ok(tasks) = std::fs::read_dir(task_dir) else {
            continue;
        };
        for task in tasks.flatten() {
            let children_path = task.path().join("children");
            let Ok(contents) = std::fs::read_to_string(children_path) else {
                continue;
            };
            for token in contents.split_whitespace() {
                if let Ok(child_pid) = token.parse::<u32>()
                    && !visited.contains(&child_pid)
                {
                    queue.push_back(child_pid);
                }
            }
        }
    }
    pids
}

/// Loopback ports the named processes listen on.
#[cfg(target_os = "linux")]
fn listening(root_pid: u32, pids: &[u32]) -> Vec<u16> {
    let mut inodes = HashSet::new();
    for pid in pids {
        let Ok(fds) = std::fs::read_dir(format!("/proc/{pid}/fd")) else {
            continue;
        };
        for entry in fds.flatten() {
            let Ok(target) = std::fs::read_link(entry.path()) else {
                continue;
            };
            let text = target.to_string_lossy();
            if let Some(inode) = text
                .strip_prefix("socket:[")
                .and_then(|s| s.strip_suffix(']'))
            {
                inodes.insert(inode.to_owned());
            }
        }
    }
    if inodes.is_empty() {
        return Vec::new();
    }

    let mut ports = Vec::new();
    let mut seen_ports = HashSet::new();
    for (table, loopback_ips) in [
        (
            format!("/proc/{root_pid}/net/tcp"),
            &["0100007F", "00000000"][..],
        ),
        (
            format!("/proc/{root_pid}/net/tcp6"),
            &[
                "00000000000000000000000001000000",
                "0000000000000000FFFF00000100007F",
                "00000000000000000000000000000000",
            ][..],
        ),
    ] {
        let Ok(raw) = std::fs::read_to_string(table) else {
            continue;
        };
        for line in raw.lines().skip(1) {
            let cols: Vec<&str> = line.split_whitespace().collect();
            if cols.len() < 10 || cols[3] != "0A" || !inodes.contains(cols[9]) {
                continue;
            }
            let Some((ip_hex, port_hex)) = cols[1].split_once(':') else {
                continue;
            };
            if !loopback_ips
                .iter()
                .any(|ip| ip.eq_ignore_ascii_case(ip_hex))
            {
                continue;
            }
            if let Ok(port) = u16::from_str_radix(port_hex, 16)
                && port > 0
                && seen_ports.insert(port)
            {
                ports.push(port);
            }
        }
    }
    ports
}

#[cfg(target_os = "linux")]
fn discover_loopback_ports(root_pid: u32) -> Vec<u16> {
    listening(root_pid, &process_tree(root_pid))
}

#[cfg(target_os = "linux")]
fn owner_ports(root_pid: u32, session_file: &str) -> Vec<u16> {
    if root_pid == 0 {
        return Vec::new();
    }
    let mut servers: Vec<(u32, Vec<u16>)> = process_tree(root_pid)
        .into_iter()
        .map(|pid| (pid, listening(root_pid, &[pid])))
        .filter(|(_, ports)| !ports.is_empty())
        .collect();
    if servers.len() > 1 {
        servers.retain(|(pid, _)| {
            std::fs::read_dir(format!("/proc/{pid}/fd")).is_ok_and(|fds| {
                fds.flatten().any(|fd| {
                    std::fs::read_link(fd.path())
                        .is_ok_and(|held| held.file_name().is_some_and(|name| name == session_file))
                })
            })
        });
    }
    servers.into_iter().flat_map(|(_, ports)| ports).collect()
}

#[cfg(not(target_os = "linux"))]
fn discover_loopback_ports(_root_pid: u32) -> Vec<u16> {
    Vec::new()
}

#[cfg(not(target_os = "linux"))]
fn owner_ports(_root_pid: u32, _session_file: &str) -> Vec<u16> {
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn setup_meta_injects_mcp_roots_and_fork_cursor_without_clobbering_caller_values() {
        let spec = SetupMetaSpec {
            namespace: "vendor_ns".into(),
            disable_builtin_tools_on_mcp_key: Some("disableBuiltInTools".into()),
            force_eager_mcp_tools_key: Some("forceAllToolsEager".into()),
            eager_mcp_servers_key: Some("eagerMcpServers".into()),
            additional_roots_key: Some("additionalRoots".into()),
            system_prompt_append_key: Some("systemPrompt".into()),
            fork_point_key: Some("forkPoint".into()),
            when_lent: Map::new(),
        };
        spec.validate().unwrap();

        let mut no_mcp = json!({ "cwd": "/w", "mcpServers": [] })
            .as_object()
            .cloned()
            .unwrap();
        spec.apply_request("session/new", &mut no_mcp);
        assert!(no_mcp.get("_meta").is_none());

        let mut with_mcp = json!({
            "cwd": "/w",
            "mcpServers": [{"name": "host"}, {"name": "host"}, {"name": "aux"}],
            "additionalDirectories": ["/extra"],
            "systemPrompt": {"mode":"append","content":[
                {"type":"text","text":"one"},
                {"type":"text","text":"two"}
            ]}
        })
        .as_object()
        .cloned()
        .unwrap();
        spec.apply_request("session/new", &mut with_mcp);
        assert_eq!(
            with_mcp["_meta"]["vendor_ns"],
            json!({
                "disableBuiltInTools": true,
                "forceAllToolsEager": true,
                "eagerMcpServers": ["host", "aux"],
                "additionalRoots": ["/extra"],
                "systemPrompt": {"append":"one\n\ntwo"}
            })
        );
        assert!(with_mcp.get("systemPrompt").is_none());

        let mut fork = json!({
            "sessionId": "s1",
            "cwd": "/w",
            "cursorId": "step-4"
        })
        .as_object()
        .cloned()
        .unwrap();
        spec.apply_request("session/fork", &mut fork);
        assert_eq!(
            fork["_meta"]["vendor_ns"]["forkPoint"],
            json!({ "messageId": "step-4" })
        );
    }

    #[test]
    fn a_donor_keeps_only_the_named_tools_when_the_host_lends_its_own() {
        let spec: SetupMetaSpec = serde_json::from_value(json!({
            "namespace": "claudeCode",
            "when_lent": {"options": {"tools": ["Agent", "Skill"]}}
        }))
        .unwrap();
        spec.validate().unwrap();
        let setup = |method: &str, params: Value| {
            let mut params = params.as_object().cloned().unwrap();
            spec.apply_request(method, &mut params);
            params.remove("_meta")
        };
        let lent = json!([{"type": "acp", "name": "host", "serverId": "host:1"}]);
        let kept = Some(json!({"claudeCode": {"options": {"tools": ["Agent", "Skill"]}}}));
        for method in ["session/new", "session/resume", "session/fork"] {
            assert_eq!(setup(method, json!({"mcpServers": lent})), kept, "{method}");
        }
        // Nothing lent, nothing taken away: a donor without any tools could do no work.
        for servers in [
            json!([]),
            json!([{"type": "http", "name": "docs", "url": "http://x"}]),
        ] {
            assert_eq!(setup("session/new", json!({"mcpServers": servers})), None);
        }
        // The host's own values stand; the rest is filled in beside them.
        assert_eq!(
            setup(
                "session/new",
                json!({"mcpServers": lent, "_meta": {"claudeCode": {"options": {"maxTurns": 3}}, "x": 1}})
            ),
            Some(
                json!({"claudeCode": {"options": {"maxTurns": 3, "tools": ["Agent", "Skill"]}}, "x": 1})
            )
        );
        assert_eq!(
            setup(
                "session/new",
                json!({"mcpServers": lent, "_meta": {"claudeCode": {"options": {"tools": []}}}})
            ),
            Some(json!({"claudeCode": {"options": {"tools": []}}}))
        );
    }

    #[test]
    fn quota_projection_converts_remaining_fractions_and_exhaustion() {
        let spec = SidecarQuotaSpec {
            path: "/rpc/Quota".into(),
            groups_pointer: "/response/groups".into(),
            group_label_pointer: Some("/displayName".into()),
            buckets_pointer: "/buckets".into(),
            id_pointer: "/bucketId".into(),
            label_pointer: Some("/displayName".into()),
            window_pointer: Some("/window".into()),
            remaining_fraction_pointer: "/remainingFraction".into(),
            reset_time_pointer: Some("/resetTime".into()),
        };
        let body = json!({
            "response": {
                "groups": [
                    {
                        "displayName": "Primary Group",
                        "buckets": [
                            {
                                "bucketId": "b-weekly",
                                "displayName": "Weekly",
                                "window": "weekly",
                                "remainingFraction": 0.2704,
                                "resetTime": "2026-12-25T23:36:50Z"
                            },
                            {
                                "bucketId": "b-5h",
                                "window": "5h",
                                "remainingFraction": 1.0
                            },
                            {
                                "bucketId": "b-empty",
                                "window": "daily",
                                "remainingFraction": 0.0
                            }
                        ]
                    }
                ]
            }
        });
        let pools = project_quota_pools(&spec, &body);
        assert_eq!(pools.len(), 3);
        assert_eq!(pools[0]["poolId"], "b-weekly");
        assert_eq!(pools[0]["label"], "Primary Group (weekly)");
        assert_eq!(pools[0]["state"], "available");
        assert_eq!(pools[0]["meters"][0]["meterId"], "weekly");
        assert_eq!(pools[0]["meters"][0]["usedPercent"], 72.96);
        assert_eq!(pools[0]["meters"][0]["resetsAt"], "2026-12-25T23:36:50Z");
        assert_eq!(pools[1]["meters"][0]["usedPercent"], 0.0);
        assert_eq!(pools[2]["state"], "exhausted");
        assert_eq!(pools[2]["meters"][0]["usedPercent"], 100.0);
    }

    #[tokio::test]
    async fn delete_prunes_both_stores_and_auth_status_projects_over_pinned_endpoint() {
        use axum::{
            Json, Router, extract::State, http::HeaderMap, http::StatusCode, routing::post,
        };
        type CallLog = Arc<Mutex<Vec<(String, Value)>>>;
        let calls: CallLog = Arc::new(Mutex::new(Vec::new()));
        let handler = |path: &'static str| {
            move |State(log): State<CallLog>, headers: HeaderMap, Json(body): Json<Value>| async move {
                if headers
                    .get("x-antigravity-csrf-token")
                    .and_then(|h| h.to_str().ok())
                    != Some("daemon-csrf-99")
                {
                    return (
                        StatusCode::UNAUTHORIZED,
                        Json(json!({"code": "unauthenticated"})),
                    );
                }
                log.lock().unwrap().push((path.to_owned(), body));
                if path == "/rpc/GetAuthStatus" {
                    (
                        StatusCode::OK,
                        Json(json!({"authResult": {"hasValidAuth": true}})),
                    )
                } else {
                    (StatusCode::OK, Json(json!({})))
                }
            }
        };
        let app = Router::new()
            .route(
                "/rpc/DeleteTrajectory",
                post(handler("/rpc/DeleteTrajectory")),
            )
            .route("/rpc/DeleteSummary", post(handler("/rpc/DeleteSummary")))
            .route("/rpc/GetAuthStatus", post(handler("/rpc/GetAuthStatus")))
            .with_state(calls.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let spec: SidecarRpcSpec = serde_json::from_value(json!({
            "token_env": "ANTIGRAVITY_SERVER_CSRF_TOKEN",
            "token_header": "x-antigravity-csrf-token",
            "delete": {
                "path": "/rpc/DeleteTrajectory",
                "summary_path": "/rpc/DeleteSummary",
                "session_field": "cascadeId"
            },
            "auth_status": {
                "path": "/rpc/GetAuthStatus",
                "state_pointer": "/authResult/hasValidAuth"
            }
        }))
        .unwrap();
        spec.validate().unwrap();
        let mut cfg = AcpAgentConfig::new("agy");
        let client = SidecarClient::prepare(&mut cfg, spec);
        client.set_endpoint(port, "daemon-csrf-99".into());

        assert!(client.has_delete());
        assert!(client.has_auth_status());
        let mut init = json!({
            "capabilities": {
                "session": {},
                "_meta": {"roger.synthesis": {"synthesized": []}}
            }
        });
        client.annotate_initialize(&mut init);
        assert_eq!(init["capabilities"]["session"]["delete"], json!({}));
        assert_eq!(init["capabilities"]["auth"]["status"], json!({}));

        let auth_msgs = client
            .clone()
            .handle_auth_status_request(Id::from(1_i64))
            .await;
        assert_eq!(
            serde_json::to_value(auth_msgs.last().unwrap()).unwrap()["result"],
            json!({"state": "authenticated"})
        );
        let bg = client.clone().background_auth_notification().await.unwrap();
        assert_eq!(
            serde_json::to_value(&bg).unwrap()["params"],
            json!({"state": "authenticated"})
        );

        let del_msgs = client
            .clone()
            .handle_delete_request(Id::from(2_i64), "cas-77".into())
            .await;
        assert_eq!(
            serde_json::to_value(&del_msgs[0]).unwrap()["result"],
            json!({})
        );
        assert_eq!(
            *calls.lock().unwrap(),
            vec![
                ("/rpc/GetAuthStatus".to_owned(), json!({})),
                ("/rpc/GetAuthStatus".to_owned(), json!({})),
                (
                    "/rpc/DeleteTrajectory".to_owned(),
                    json!({"cascadeId": "cas-77"})
                ),
                (
                    "/rpc/DeleteSummary".to_owned(),
                    json!({"cascadeId": "cas-77"})
                ),
            ]
        );
        server.abort();
    }
}
