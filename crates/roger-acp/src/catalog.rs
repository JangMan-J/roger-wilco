//! Explicit target catalog, on-demand bounded probing, and direct `list`/`open` resolution.
//!
//! Local targets work with `wilco` stopped: no peer socket or offers.
//! Remote targets remain explicitly configured `peer`/`target` routes.

use futures::StreamExt;
use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, HashSet};
use std::io::Seek;
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use crate::{
    AcpAgentConfig,
    hooks::{HookSpec, OverlaySpec},
    outcome::{DiagnosticRule, OutcomeSpec},
    probe,
    sidecar::{SetupMetaSpec, SidecarRpcSpec},
    vendor::{ContextUsageSpec, VendorRpcSpec, WireEventsSpec},
};

const PROBE_TIMEOUT: Duration = Duration::from_secs(8);
const CACHE_LOCK_TIMEOUT: Duration = Duration::from_millis(250);
/// Outlast another process's probe of the same target.
const PROBE_LOCK_TIMEOUT: Duration = Duration::from_secs(PROBE_TIMEOUT.as_secs() + 2);

/// One selectable model advertised by a target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogModel {
    pub id: String,
    pub name: String,
}

/// Optional per-model capability payload, shared identically by catalog rows
/// and discovery offer models. Unknown evidence is absent, never `false`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModelCapabilities {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supports_images: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_modalities: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub thinking_levels: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub speed: Option<SpeedSelector>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modes: Option<Vec<ModeChoice>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_window: Option<u64>,
}

/// A speed selector preserved for negotiated setters: ids and values, not labels.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SpeedSelector {
    pub config_id: String,
    #[serde(rename = "type")]
    pub kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub current: Option<SpeedValue>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum SpeedValue {
    Boolean(bool),
    Select(String),
}

/// One selectable execution mode.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ModeChoice {
    pub id: String,
    pub name: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
}

impl ModelCapabilities {
    /// Session-scoped evidence applies only to the model the session selected;
    /// agent-wide evidence (image/modalities) applies to every sibling.
    pub fn for_model(
        agent: &ModelCapabilities,
        session: &ModelCapabilities,
        current: Option<&str>,
        model_id: &str,
    ) -> ModelCapabilities {
        let mut caps = agent.clone();
        if current == Some(model_id) {
            if session.thinking_levels.is_some() {
                caps.thinking_levels = session.thinking_levels.clone();
            }
            if session.speed.is_some() {
                caps.speed = session.speed.clone();
            }
            if session.modes.is_some() {
                caps.modes = session.modes.clone();
            }
            if session.context_window.is_some() {
                caps.context_window = session.context_window;
            }
        }
        caps
    }
}

/// Wire adapter used when launching a local target.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LocalAdapter {
    #[default]
    Acp,
}

/// Explicit launch route for a catalog target.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "transport", rename_all = "snake_case")]
pub enum TargetRoute {
    Local {
        #[serde(default)]
        adapter: LocalAdapter,
        #[serde(deserialize_with = "read_command")]
        command: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
        #[serde(flatten, skip_serializing)]
        unknown: BTreeMap<String, Json>,
    },
    Remote {
        peer: String,
        #[serde(default)]
        target: Option<String>,
        #[serde(default)]
        data_dir: Option<PathBuf>,
        #[serde(default)]
        socket: Option<PathBuf>,
        #[serde(flatten, skip_serializing)]
        unknown: BTreeMap<String, Json>,
    },
}

fn read_command<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<String>, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Command {
        Program(String),
        Argv(Vec<String>),
    }
    Ok(match Command::deserialize(de)? {
        Command::Program(program) => vec![program],
        Command::Argv(argv) => argv,
    })
}

/// Exact rejection of a prompt whose session worker is no longer running.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WorkerStopped {
    pub code: i32,
    pub message: String,
}

pub use crate::interaction::Policy as TargetToolPolicy;

/// How a local open answers a donor approval request. This does not gate
/// operations that the donor executes without asking.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PermissionPolicy {
    #[default]
    Allow,
    Deny,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ElicitationPolicy {
    Text,
    Forward,
}

/// One explicit target entry in the catalog configuration.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetSpec {
    pub id: String,
    #[serde(default)]
    pub harness: Option<String>,
    pub harness_label: String,
    /// Minimum protocol. Local discovery offers v2 first; only a v2 pin forbids v1.
    #[serde(default = "minimum_version")]
    pub acp_version: u8,
    #[serde(flatten)]
    pub route: TargetRoute,
    #[serde(default)]
    pub models: Option<Vec<CatalogModel>>,
    /// Only these model ids are listed. Omitted lists every advertised model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_models: Option<Vec<String>>,
    /// Model ids to hide. An entry ending in `*` matches a prefix.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_models: Vec<String>,
    /// Optional headless auth step (`authenticate`/`auth/login` methodId) run
    /// after initialize and before session/new. Vendor-neutral id only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_method: Option<String>,
    /// Also require the error's data.sessionId to match the rejected prompt.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker_stopped: Option<WorkerStopped>,
    /// Optional metadata sent only with the configured auth request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_meta: Option<serde_json::Map<String, Json>>,
    /// Allow child sessions. Defaults off for `open`, on for `agent` and `serve`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subagents: Option<bool>,
    /// Local permission decisions and, when declared, the startup deny hook.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool_policy: Option<TargetToolPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permission_policy: Option<PermissionPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elicitation: Option<ElicitationPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_prompt_append: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub additional_directories: Vec<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub default_config: BTreeMap<String, Json>,
    /// Optional declarative target hooks served over a private loopback sideband.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hooks: Option<HookSpec>,
    /// Allow overlapping prompts when the local donor selects v1 and the host opts in.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub v1_steering: bool,
    /// Optional donor wire prefix stripped in catalog keys and restored on the wire.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_prefix: Option<String>,
    /// Optional canonical -> donor wire model ID map.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub model_aliases: BTreeMap<String, String>,
    /// Permit model selection to pass unlisted canonical IDs to the donor setter.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub unlisted_models: Option<bool>,
    /// Declarative session-log check for post-completion failure outcomes.
    // vocab-allow: declarative TargetSpec schema field name
    #[serde(
        rename = "turn_outcome",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub outcome_check: Option<OutcomeSpec>,
    /// Declarative error-to-class and quota rules evaluated on failed outcomes.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub diagnostic_rules: Vec<DiagnosticRule>,
    /// Declarative `_meta.<namespace>` lowering for setup and fork requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub setup_meta: Option<SetupMetaSpec>,
    /// Declarative loopback HTTP JSON RPC control endpoints owned by the donor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sidecar_rpc: Option<SidecarRpcSpec>,
    /// Declarative ACPv2 request -> donor vendor method translation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub vendor_rpc: Option<VendorRpcSpec>,
    /// Declarative vendor notification unwrapping into session updates.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wire_events: Option<WireEventsSpec>,
    /// Declarative context occupancy read from the donor's prompt and setup replies.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub context_usage: Option<ContextUsageSpec>,
}

fn minimum_version() -> u8 {
    1
}

// Reserve retired prefixes too: an old picker key must not select an unrelated target.
fn reserved_target(id: &str) -> bool {
    ["acp1", "acp2", "acpx"]
        .iter()
        .any(|name| id.eq_ignore_ascii_case(name))
}

impl TargetSpec {
    /// Parameters shared by catalog inspection and the live connection.
    pub fn auth_request(&self) -> Option<Json> {
        let id = self.auth_method.as_ref()?;
        let mut params = json!({"methodId": id});
        if let Some(meta) = &self.auth_meta {
            params["_meta"] = Json::Object(meta.clone());
        }
        Some(params)
    }

    pub fn harness_name(&self) -> &str {
        self.harness.as_deref().unwrap_or(&self.id)
    }

    /// Canonicalize a donor wire model ID using configured target aliases or prefix.
    pub fn canonical_model_id<'a>(&'a self, wire_id: &'a str) -> &'a str {
        if let Some((canon, _)) = self
            .model_aliases
            .iter()
            .find(|(_, wire)| wire.as_str() == wire_id)
        {
            return canon.as_str();
        }
        if let Some(prefix) = &self.model_prefix
            && let Some(stripped) = wire_id.strip_prefix(prefix.as_str())
            && !stripped.is_empty()
        {
            return stripped;
        }
        wire_id
    }

    /// Whether the user's model filters for this target keep `id`.
    pub fn lists_model(&self, id: &str) -> bool {
        let canonical = self.canonical_model_id(id);
        let matches_rule = |candidate: &str, rule: &str| match rule.strip_suffix('*') {
            Some(prefix) => candidate.starts_with(prefix),
            None => candidate == rule,
        };
        let excluded = self
            .exclude_models
            .iter()
            .any(|rule| matches_rule(canonical, rule) || matches_rule(id, rule));
        !excluded
            && self
                .allow_models
                .as_ref()
                .is_none_or(|allowed| allowed.iter().any(|m| m == canonical || m == id))
    }

    pub fn transport_name(&self) -> &'static str {
        match &self.route {
            TargetRoute::Local { .. } => "local",
            TargetRoute::Remote { .. } => "remote",
        }
    }

    pub fn validate(&self) -> Result<(), String> {
        if self.permission_policy.is_some() && !matches!(self.route, TargetRoute::Local { .. }) {
            return Err(format!(
                "target {:?}: permission_policy requires a local target",
                self.id
            ));
        }
        if self
            .tool_policy
            .as_ref()
            .is_some_and(|p| p.denied().iter().any(|s| s.trim().is_empty()))
        {
            return Err(format!(
                "target {:?}: empty tool name in tool_policy",
                self.id
            ));
        }
        for (id, value) in &self.default_config {
            if id.trim().is_empty() || !(value.is_string() || value.is_boolean()) {
                return Err(format!(
                    "target {:?}: default_config requires nonempty IDs and string or boolean values ({id:?})",
                    self.id
                ));
            }
        }
        if self.v1_steering
            && (self.acp_version != 1
                || !matches!(
                    self.route,
                    TargetRoute::Local {
                        adapter: LocalAdapter::Acp,
                        ..
                    }
                ))
        {
            return Err("v1_steering requires a local adaptive ACP target".into());
        }
        if reserved_target(&self.id) {
            return Err(format!(
                "target id {:?} is a reserved route prefix",
                self.id
            ));
        }
        if self.id.is_empty()
            || !self
                .id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(format!("invalid target id {:?}", self.id));
        }
        if !matches!(self.acp_version, 1 | 2) {
            return Err(format!(
                "target {:?}: acp_version must be 1 or 2, got {}",
                self.id, self.acp_version
            ));
        }
        if let Some(hooks) = &self.hooks {
            hooks
                .validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        if let Some(rule) = &self.worker_stopped
            && rule.message.trim().is_empty()
        {
            return Err("worker_stopped requires a nonempty message".into());
        }
        if let Some(outcome) = &self.outcome_check {
            outcome
                .validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        for rule in &self.diagnostic_rules {
            rule.validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        if let Some(setup_meta) = &self.setup_meta {
            setup_meta
                .validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        if let Some(sidecar) = &self.sidecar_rpc {
            sidecar
                .validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        if let Some(vendor) = &self.vendor_rpc {
            vendor
                .validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        if let Some(wire) = &self.wire_events {
            wire.validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        if let Some(context) = &self.context_usage {
            context
                .validate()
                .map_err(|message| format!("target {:?}: {message}", self.id))?;
        }
        if self.harness_label.trim().is_empty() {
            return Err(format!(
                "target {:?}: harness_label cannot be empty",
                self.id
            ));
        }
        if let Some(prefix) = &self.model_prefix
            && (prefix.trim().is_empty() || prefix.trim() != prefix)
        {
            return Err(format!(
                "target {:?}: model_prefix must be a nonempty trimmed string",
                self.id
            ));
        }
        let mut seen_wires = HashSet::new();
        for (canon, wire) in &self.model_aliases {
            if canon.trim().is_empty()
                || canon.trim() != canon
                || wire.trim().is_empty()
                || wire.trim() != wire
            {
                return Err(format!(
                    "target {:?}: model_aliases entries must be nonempty trimmed strings",
                    self.id
                ));
            }
            if !seen_wires.insert(wire.as_str()) {
                return Err(format!(
                    "target {:?}: duplicate wire target {:?} in model_aliases",
                    self.id, wire
                ));
            }
        }
        match &self.route {
            TargetRoute::Local { command, .. } => {
                if command.is_empty() || command[0].trim().is_empty() {
                    return Err(format!(
                        "target {:?}: local command cannot be empty",
                        self.id
                    ));
                }
            }
            TargetRoute::Remote { peer, target, .. } => {
                if peer != "local" && !roger::is_id32(peer) {
                    return Err(format!(
                        "target {:?}: remote peer must be 'local' or an ID32",
                        self.id
                    ));
                }
                if let Some(t) = target
                    && !roger::is_id32(t)
                {
                    return Err(format!(
                        "target {:?}: remote target must be an ID32",
                        self.id
                    ));
                }
            }
        }
        Ok(())
    }

    pub fn local_config(&self) -> Option<(LocalAdapter, AcpAgentConfig)> {
        match &self.route {
            TargetRoute::Local {
                adapter,
                command,
                env,
                ..
            } => {
                let program = command.first()?;
                let args: Vec<String> = command.iter().skip(1).cloned().collect();
                let envs = env.iter().map(|(k, v)| (k.clone(), v.clone()));
                #[cfg(unix)]
                let envs = envs.chain(
                    match self.id.as_str() {
                        "agy" | "grok" | "kimi" => Some(self.id.as_str()),
                        "muse" if self.acp_version == 2 => Some("1"),
                        _ => None,
                    }
                    .map(|profile| (crate::lend::PROFILE.to_owned(), profile.to_owned()))
                    .filter(|(key, _)| !env.contains_key(key)),
                );
                Some((*adapter, AcpAgentConfig::new(program).args(args).envs(envs)))
            }
            TargetRoute::Remote { .. } => None,
        }
    }

    pub(crate) fn fingerprint(&self) -> String {
        let resolved = match &self.route {
            TargetRoute::Local { command, .. } => command.first().and_then(|p| find_executable(p)),
            TargetRoute::Remote { .. } => None,
        };
        // An in-place rebuild or a swapped symlink keeps the path but changes the
        // file it resolves to; either invalidates the cached models.
        let meta = resolved.as_ref().and_then(|p| std::fs::metadata(p).ok());
        let mtime_ns = meta
            .as_ref()
            .and_then(|m| m.modified().ok())
            .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
            .map(|d| d.as_nanos().to_string());
        let mut payload = json!({
            "id": self.id,
            "acp_version": self.acp_version,
            "route": self.route,
            "auth_method": self.auth_method,
            "auth_meta": self.auth_meta,
            "resolved_bin": resolved.map(|p| p.to_string_lossy().to_string()),
            "bin_len": meta.as_ref().map(std::fs::Metadata::len),
            "bin_mtime_ns": mtime_ns,
        });
        if let Some(obj) = payload.as_object_mut() {
            if let Some(overlay) = self.discovery_overlay() {
                obj.insert("discovery_overlay".into(), json!(overlay));
            }
            if let Some(prefix) = &self.model_prefix {
                obj.insert("model_prefix".into(), json!(prefix));
            }
            if !self.model_aliases.is_empty() {
                obj.insert("model_aliases".into(), json!(self.model_aliases));
            }
            if let Some(unlisted) = self.unlisted_models {
                obj.insert("unlisted_models".into(), json!(unlisted));
            }
        }
        roger::sha256_hex(payload.to_string().as_bytes())
    }

    pub(crate) fn open_policy(
        &self,
        default_model: Option<String>,
        config_path: Option<&Path>,
    ) -> crate::open_model::OpenPolicy {
        let live_cache = matches!(self.route, TargetRoute::Local { .. })
            .then(|| live_cache_path(config_path))
            .flatten()
            .map(|path| (self.clone(), path));
        crate::open_model::OpenPolicy {
            records: None,
            v1_steering: self.v1_steering,
            local_interactions: matches!(self.route, TargetRoute::Local { .. }),
            tool_policy: self.tool_policy.clone(),
            permission_policy: self.permission_policy.unwrap_or_default(),
            elicitation: self.elicitation,
            setup: crate::open_model::SetupDefaults {
                system_prompt_append: self.system_prompt_append.clone(),
                additional_directories: self.additional_directories.clone(),
                default_config: self.default_config.clone(),
            },
            // MSP detaches forms; Roger's own v2 adapters own steering receipts.
            msp_adapter: self.is_roger_v2_adapter(&["msp"]),
            own_adapter: self.is_roger_v2_adapter(&["msp", "cascade", "appserver", "streamjson"]),
            default_model,
            model_prefix: self.model_prefix.clone(),
            model_aliases: self.model_aliases.clone(),
            unlisted_models: self.unlisted_models == Some(true),
            live_cache,
            outcome_check: self.outcome_check.clone(),
            diagnostic_rules: self.diagnostic_rules.clone(),
            setup_meta: self.setup_meta.clone(),
            sidecar_rpc: self.sidecar_rpc.clone(),
            vendor_rpc: self.vendor_rpc.clone(),
            wire_events: self.wire_events.clone(),
            context_usage: self.context_usage.clone(),
            sidecar_client: None,
        }
    }

    /// Native Cascade resolves an explicitly selected agent before replying to
    /// session/new. Discovery needs the same staged files, not the hook broker.
    fn discovery_overlay(&self) -> Option<&OverlaySpec> {
        let TargetRoute::Local { command, .. } = &self.route else {
            return None;
        };
        if !self.is_roger_v2_adapter(&["cascade"]) {
            return None;
        }
        let mut options = command
            .iter()
            .skip(3)
            .take_while(|arg| arg.as_str() != "--");
        if !options.clone().any(|arg| arg == "--home-overlay")
            || !options.any(|arg| arg == "--agent-name")
        {
            return None;
        }
        self.hooks
            .as_ref()
            .map(|hooks| &hooks.overlay)
            .filter(|overlay| !overlay.staged_files.is_empty())
    }

    fn is_roger_v2_adapter(&self, adapters: &[&str]) -> bool {
        self.acp_version == 2
            && matches!(
                &self.route,
                TargetRoute::Local { command, .. }
                    if matches!(command.as_slice(), [program, cli, adapter, rest @ ..]
                        if matches!(cli.as_str(), "acp" | "acpx")
                            && adapters.contains(&adapter.as_str())
                            && rest.iter().any(|arg| arg == "--")
                            && (program == "roger"
                                || std::env::current_exe()
                                    .is_ok_and(|exe| exe == Path::new(program))))
            )
    }
}

fn live_cache_path(config_path: Option<&Path>) -> Option<PathBuf> {
    if config_path.is_some() && std::env::var_os("ROGER_ACP_CACHE").is_none_or(|v| v.is_empty()) {
        return None;
    }
    default_cache_path()
}

/// User-owned catalog file (`~/.config/roger-acp/targets.json` or `$ROGER_ACP_CONFIG`).
/// It is the only source of targets: Roger ships no built-in agent list.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TargetsConfig {
    #[serde(default, deserialize_with = "read_targets")]
    pub targets: Vec<TargetSpec>,
}

// Normalize at the file boundary so probes, cache keys and live sessions all
// see the same launch plan as the equivalent legacy command array.
fn read_targets<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Vec<TargetSpec>, D::Error> {
    use serde::de::Error;

    #[derive(Deserialize)]
    struct Entry {
        #[serde(default)]
        args: Vec<String>,
        #[serde(default)]
        hook_args: Vec<String>,
        #[serde(flatten)]
        target: TargetSpec,
    }

    let mut targets = Vec::new();
    for Entry {
        args,
        hook_args,
        mut target,
    } in Vec::<Entry>::deserialize(de)?
    {
        let id = &target.id;
        // The flattened route is the last decoder of the target's keys.
        // Discard unrecognized values without logging or caching them.
        let (TargetRoute::Local { unknown, .. } | TargetRoute::Remote { unknown, .. }) =
            &mut target.route;
        for name in std::mem::take(unknown).into_keys() {
            eprintln!("warning: target {id:?}: ignoring unknown field {name:?}");
        }
        if !args.is_empty() || !hook_args.is_empty() {
            let TargetRoute::Local { command, .. } = &mut target.route else {
                return Err(D::Error::custom(format!(
                    "target {id:?}: args and hook_args require a local command"
                )));
            };
            if !args.is_empty() && command.len() != 1 {
                return Err(D::Error::custom(format!(
                    "target {id:?}: use only the executable in command when setting args"
                )));
            }
            command.extend(args);
        }
        if !hook_args.is_empty() {
            let hooks = target.hooks.as_mut().ok_or_else(|| {
                D::Error::custom(format!("target {id:?}: hook_args requires hooks"))
            })?;
            if !hooks.extra_args.is_empty() {
                return Err(D::Error::custom(format!(
                    "target {id:?}: use hook_args or hooks.extra_args, not both"
                )));
            }
            hooks.extra_args = hook_args;
        }
        targets.push(target);
    }
    Ok(targets)
}

/// One picker row returned by `roger acpx list --json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRow {
    pub key: String,
    pub target: String,
    pub harness: String,
    pub harness_label: String,
    /// Upstream protocol evidence, not the requested host face.
    pub acp_version: u8,
    pub model_id: String,
    /// A route to the agent's own choice, distinct from a model named `default`.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub agent_default: bool,
    pub display_name: String,
    pub transport: String,
    #[serde(flatten)]
    pub capabilities: ModelCapabilities,
}

/// One local unpinned target without a cached model inventory under `--no-probe`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogTarget {
    pub target: String,
    pub harness: String,
    pub harness_label: String,
    pub acp_version: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub allow_models: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub exclude_models: Vec<String>,
}

impl CatalogTarget {
    fn of(target: &TargetSpec) -> Self {
        Self {
            target: target.id.clone(),
            harness: target.harness_name().to_owned(),
            harness_label: target.harness_label.clone(),
            acp_version: target.acp_version,
            allow_models: target.allow_models.clone(),
            exclude_models: target.exclude_models.clone(),
        }
    }
}

/// A local target that refused setup until the user signs in.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct SignedOutTarget {
    pub target: String,
    pub harness: String,
    pub harness_label: String,
    /// The target's own ACPv2 `authMethods`, for the client to offer.
    pub auth_methods: Json,
}

/// Top-level JSON output of `roger acpx list --json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogListing {
    pub version: u32,
    pub models: Vec<CatalogRow>,
    /// A client-supplied ID eligible for live confirmation, not an advertised model.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub candidate: Option<CatalogRow>,
    ///Previously listed unpinned choices, for restoring a saved route only.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restore_agent_defaults: Vec<String>,
    /// Local unpinned targets skipped under `--no-probe`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub unprobed_targets: Vec<CatalogTarget>,
    /// Targets probed by this listing that need a sign-in first.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub auth_required: Vec<SignedOutTarget>,
}

/// One JSON line of `roger acpx list --stream`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum CatalogEvent {
    /// First: the `--no-probe` listing. A `target` event follows for each unprobed target.
    Listing(Box<CatalogListing>),
    Target(TargetReport),
}

/// How one target answered its probe. Its rows replace earlier ones unless it failed.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TargetReport {
    pub target: String,
    pub status: TargetStatus,
    pub models: Vec<CatalogRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub restore_agent_defaults: Vec<String>,
    /// With `auth_required`: the target's own ACPv2 `authMethods`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_methods: Option<Json>,
    /// With `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TargetStatus {
    Ready,
    AuthRequired,
    Failed,
}

/// Options controlling catalog listing.
#[derive(Clone, Debug, Default)]
pub struct ListOptions {
    pub config_path: Option<PathBuf>,
    pub cache_path: Option<PathBuf>,
    /// Restrict discovery and output to one exact target, including its protocol twins.
    pub target: Option<String>,
    /// An exact ID from the client's catalog, for one cold local target only.
    pub candidate: Option<String>,
    pub refresh: bool,
    pub no_probe: bool,
}

/// Resolved target plan for `roger acpx open <key>`.
#[derive(Clone, Debug)]
pub struct OpenPlan {
    pub target: TargetSpec,
    pub model_id: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CatalogCache {
    version: u32,
    entries: BTreeMap<String, CachedTarget>,
}

impl Default for CatalogCache {
    fn default() -> Self {
        Self {
            version: CACHE_VERSION,
            entries: BTreeMap::new(),
        }
    }
}

/// Bumped when cached keys or evidence change; old readers miss cleanly and
/// old caches are re-probed instead of being misread.
const CACHE_VERSION: u32 = 4;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CachedTarget {
    detected_acp_version: Option<u8>,
    fingerprint: String,
    probed_at_ms: u64,
    /// A fallback is usable at startup but is not a cached list of real models.
    #[serde(default)]
    agent_default: bool,
    #[serde(default)]
    restore_agent_default: bool,
    models: Vec<CatalogModel>,
    #[serde(default)]
    agent_caps: ModelCapabilities,
    #[serde(default)]
    model_caps: ModelCapabilities,
    #[serde(default)]
    current_model: Option<String>,
}

/// One target's resolved listing evidence.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct ResolvedTarget {
    version: u8,
    agent_default: bool,
    restore_agent_default: bool,
    models: Vec<CatalogModel>,
    agent_caps: ModelCapabilities,
    model_caps: ModelCapabilities,
    current_model: Option<String>,
}

impl ResolvedTarget {
    fn unknown(version: u8) -> Self {
        Self {
            version,
            agent_default: false,
            restore_agent_default: false,
            models: Vec::new(),
            agent_caps: ModelCapabilities::default(),
            model_caps: ModelCapabilities::default(),
            current_model: None,
        }
    }
}

impl CachedTarget {
    fn resolve(&self, minimum_version: u8) -> ResolvedTarget {
        ResolvedTarget {
            version: self.detected_acp_version.unwrap_or(minimum_version),
            agent_default: self.agent_default,
            restore_agent_default: self.restore_agent_default,
            models: self.models.clone(),
            agent_caps: self.agent_caps.clone(),
            model_caps: self.model_caps.clone(),
            current_model: self.current_model.clone(),
        }
    }
}

/// What a probe learned, with the sign-in methods if the target refused a session without one.
#[derive(Clone, Debug, Serialize, Deserialize)]
struct Probed {
    resolved: ResolvedTarget,
    sign_in: Option<Json>,
}

fn cache_key(target: &TargetSpec) -> String {
    format!("target/{}", target.id)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

fn find_executable(program: &str) -> Option<PathBuf> {
    let path = Path::new(program);
    if path.components().count() > 1 {
        return path.is_file().then(|| path.to_path_buf());
    }
    let paths = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&paths) {
        let candidate = dir.join(program);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn home_dir() -> Option<PathBuf> {
    std::env::var_os("HOME").map(PathBuf::from)
}

pub fn default_config_path() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("ROGER_ACP_CONFIG").filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(p));
    }
    if let Some(xdg) = std::env::var_os("XDG_CONFIG_HOME").filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(xdg).join("roger-acp/targets.json"));
    }
    home_dir().map(|h| h.join(".config/roger-acp/targets.json"))
}

pub fn default_cache_path() -> Option<PathBuf> {
    if let Some(p) = std::env::var_os("ROGER_ACP_CACHE").filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(p));
    }
    if let Some(xdg) = std::env::var_os("XDG_CACHE_HOME").filter(|s| !s.is_empty()) {
        return Some(PathBuf::from(xdg).join("roger-acp/catalog.json"));
    }
    home_dir().map(|h| h.join(".cache/roger-acp/catalog.json"))
}

/// Load the user's target definitions. A later entry replaces an earlier one with the same key.
pub fn load_targets(config_path: Option<&Path>) -> Result<Vec<TargetSpec>, String> {
    let path = config_path
        .map(Path::to_path_buf)
        .or_else(default_config_path);
    let user_cfg = match path {
        Some(ref p) if p.is_file() => {
            let text =
                std::fs::read_to_string(p).map_err(|e| format!("read {}: {e}", p.display()))?;
            serde_json::from_str::<TargetsConfig>(&text)
                .map_err(|e| format!("parse {}: {e}", p.display()))?
        }
        Some(ref p) if config_path.is_some() => {
            return Err(format!("config file not found: {}", p.display()));
        }
        _ => TargetsConfig::default(),
    };

    for target in &user_cfg.targets {
        target.validate()?;
    }

    let mut merged: Vec<TargetSpec> = Vec::new();

    for custom in user_cfg.targets {
        if let Some(existing) = merged
            .iter_mut()
            .find(|t| t.acp_version == custom.acp_version && t.id == custom.id)
        {
            *existing = custom;
        } else {
            merged.push(custom);
        }
    }

    Ok(merged)
}

/// The optional ACPx prefix does not select a wire version. Model IDs may contain slashes.
pub fn parse_key(key: &str) -> Result<(&str, &str), String> {
    key.strip_prefix("acpx/")
        .unwrap_or(key)
        .split_once('/')
        .filter(|(target, model)| {
            !target.is_empty() && !reserved_target(target) && !model.is_empty()
        })
        .ok_or_else(|| {
            format!("invalid key {key:?}: expected <target>/<model> or acpx/<target>/<model>")
        })
}

/// Prefer a native v2 entry when both upstream versions are configured.
pub fn resolve_open(key: &str, config_path: Option<&Path>) -> Result<OpenPlan, String> {
    let (target_id, model_id) = parse_key(key)?;
    let target = load_targets(config_path)?
        .into_iter()
        .filter(|t| t.id == target_id)
        .max_by_key(|t| t.acp_version)
        .ok_or_else(|| format!("no ACPx target named {target_id:?} in catalog (key {key:?})"))?;
    Ok(OpenPlan {
        target,
        model_id: model_id.to_owned(),
    })
}

fn read_cache(path: &Path) -> CatalogCache {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<CatalogCache>(&s).ok())
        .filter(|c| c.version == CACHE_VERSION)
        .unwrap_or_default()
}

// Lock a stable sibling, not the file replaced by the atomic rename.
async fn lock_cache(path: &Path) -> std::io::Result<std::fs::File> {
    let mut name = path.as_os_str().to_owned();
    name.push(".lock");
    lock_file(Path::new(&name), CACHE_LOCK_TIMEOUT).await
}

async fn lock_file(path: &Path, patience: Duration) -> std::io::Result<std::fs::File> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = std::fs::File::options()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(path)?;
    // A stopped writer should not make a successful probe unusable. Yield
    // between attempts so other connections can progress on the same runtime.
    let deadline = tokio::time::Instant::now() + patience;
    loop {
        match file.try_lock() {
            Ok(()) => return Ok(file),
            Err(std::fs::TryLockError::WouldBlock) if tokio::time::Instant::now() < deadline => {
                // no-poll: bounded lock-contention backoff for advisory file lock
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            Err(err) => return Err(err.into()),
        }
    }
}

/// Opportunistically enrich the shared catalog cache from a real live session's
/// initial setup reply, without blocking or failing the session if contended.
pub(crate) async fn record_live_session(
    target: &TargetSpec,
    cache_path: &Path,
    detected_version: u8,
    init: &Json,
    session: &Json,
) {
    if session["sessionId"].as_str().is_none_or(str::is_empty) {
        return;
    }
    let probed_models = extract_catalog_models(init, session, 2);
    let (agent_caps, model_caps, current_model) = capabilities_from_inspection(init, session, 2);
    let agent_default = target.models.is_none()
        && probed_models.is_empty()
        && model_selector(session, 2).is_none()
        && session["models"]["availableModels"].is_null()
        && init["_meta"]["modelState"]["availableModels"].is_null();
    let models = match &target.models {
        Some(pinned) => pinned.clone(),
        None => probed_models,
    };
    if !agent_default && models.is_empty() {
        return;
    }
    let Ok(_lock) = lock_cache(cache_path).await else {
        return;
    };
    let mut cache = read_cache(cache_path);
    let cache_key = format!("target/{}", target.id);
    let fp = target.fingerprint();
    let now_ms = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let restore_agent_default = target.models.is_none()
        && !agent_default
        && cache.entries.get(&cache_key).is_some_and(|old| {
            old.fingerprint == fp && (old.agent_default || old.restore_agent_default)
        });
    cache.entries.insert(
        cache_key,
        CachedTarget {
            detected_acp_version: Some(detected_version),
            fingerprint: fp,
            probed_at_ms: now_ms,
            agent_default,
            restore_agent_default,
            models,
            agent_caps,
            model_caps,
            current_model,
        },
    );
    let _ = write_cache(cache_path, &cache);
}

fn write_cache(path: &Path, cache: &CatalogCache) -> Result<(), String> {
    let tmp = path.with_extension(format!("json.tmp-{}", std::process::id()));
    let body = serde_json::to_string_pretty(cache).map_err(|e| e.to_string())?;
    std::fs::write(&tmp, body).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("rename cache {}: {e}", path.display()))?;
    Ok(())
}

fn model_selector(session: &Json, version: u8) -> Option<&Json> {
    let key = if version == 1 { "id" } else { "configId" };
    session["configOptions"].as_array()?.iter().find(|option| {
        option["type"] == "select"
            && option["category"].as_str().or_else(|| option[key].as_str()) == Some("model")
    })
}

/// Extract base model choices from an ACP `session/new` response, unfiltered.
/// When a `category: model` select exists, that list is the catalog. Legacy
/// `models.availableModels` (which can list model and effort pairs) is not consulted.
pub fn extract_session_models(session: &Json, version: u8) -> Vec<CatalogModel> {
    let selector = model_selector(session, version);
    let mut models = Vec::new();
    let mut seen = HashSet::new();
    let mut add = |choice: &Json, field: &str| {
        let Some(id) = choice[field].as_str().filter(|id| !id.is_empty()) else {
            return;
        };
        if !seen.insert(id.to_owned()) {
            return;
        }
        let name = choice["name"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(id)
            .to_owned();
        models.push(CatalogModel {
            id: id.to_owned(),
            name,
        });
    };
    if let Some(options) = selector.and_then(|s| s["options"].as_array()) {
        for option in options {
            if let Some(group) = option["options"].as_array() {
                for member in group {
                    add(member, "value");
                }
            } else {
                add(option, "value");
            }
        }
    } else if version == 1
        && let Some(legacy) = session["models"]["availableModels"].as_array()
    {
        for model in legacy {
            add(model, "modelId");
        }
    }
    models
}

/// Catalog models for one probe: the `session/new` choices, or for wire v1 the
/// `initialize` metadata list (`_meta.modelState.availableModels`) when the
/// session offers none.
pub fn extract_catalog_models(init: &Json, session: &Json, version: u8) -> Vec<CatalogModel> {
    let models = extract_session_models(session, version);
    if !models.is_empty() || version != 1 {
        return models;
    }
    let fallback =
        json!({"models": {"availableModels": init["_meta"]["modelState"]["availableModels"]}});
    extract_session_models(&fallback, version)
}

async fn probe_target(target: &TargetSpec, refresh: bool) -> Result<Probed, String> {
    let Some((LocalAdapter::Acp, config)) = target.local_config() else {
        return Err("catalog probe requires a local target".into());
    };
    let overlay = target
        .discovery_overlay()
        .map(|spec| {
            let dir = tempfile::tempdir().map_err(|e| format!("catalog overlay: {e}"))?;
            spec.stage_files(dir.path())
                .map_err(|e| format!("catalog overlay: {e}"))?;
            Ok::<_, String>((dir, &spec.env_key))
        })
        .transpose()?;
    let config = match &overlay {
        Some((dir, key)) => config.env(*key, dir.path().to_string_lossy().into_owned()),
        None => config,
    };
    let auth = target.auth_request();
    let result = probe::catalog(&config, target.acp_version, &target.id, refresh, auth).await?;
    let models = extract_catalog_models(&result.init, &result.session, result.version);
    let (agent_caps, model_caps, current_model) =
        capabilities_from_inspection(&result.init, &result.session, result.version);
    // A session can have modes and commands but no model selector. Only the
    // picker needs a route key: do not invent a selector on the wire or treat
    // a failed setup or a deliberately empty model list as a usable default.
    let agent_default = target.models.is_none()
        && models.is_empty()
        && result.session["sessionId"]
            .as_str()
            .is_some_and(|id| !id.is_empty())
        && model_selector(&result.session, result.version).is_none()
        && result.session["models"]["availableModels"].is_null()
        && result.init["_meta"]["modelState"]["availableModels"].is_null();
    let sign_in = result
        .auth_required
        .then(|| crate::synthesis::auth_methods(&result.init))
        // The code alone can be a generic server error; ACP requires the methods to go with it.
        .filter(|methods| methods.as_array().is_some_and(|m| !m.is_empty()));
    let resolved = ResolvedTarget {
        version: result.version,
        agent_default,
        restore_agent_default: false,
        models,
        agent_caps,
        model_caps,
        current_model,
    };
    Ok(Probed { resolved, sign_in })
}

/// Split agent-wide from session-scoped capability evidence for one probe.
pub fn capabilities_from_inspection(
    init: &Json,
    session: &Json,
    version: u8,
) -> (ModelCapabilities, ModelCapabilities, Option<String>) {
    let (agent, sess) = probe::extract_capabilities(init, session, version);
    let current = probe::current_model_id(session, version);
    (agent, sess, current)
}

/// Both listing entry points expose one normalized row per target and model.
pub use list_catalog as list_with_synthesis;

/// Probe uncached local targets on demand, or all local targets on refresh.
pub async fn list_catalog(options: &ListOptions) -> Result<CatalogListing, String> {
    let mut plan = Plan::new(options)?;
    let probes = std::mem::take(&mut plan.probes);
    for probe in &probes {
        // Pinned rows only gain evidence. A cached agent default needs a fresh answer.
        if probe.target.models.is_none() {
            plan.resolved[probe.index] = None;
        }
    }
    let mut auth_required = Vec::new();
    let mut probes = std::pin::pin!(run_probes(
        probes,
        options.refresh,
        plan.cache_path.clone(),
        plan.read_at_ms,
    ));
    while let Some((probe, result)) = probes.next().await {
        let target = &probe.target;
        match result {
            Ok(probed) => {
                if let Some(auth_methods) = probed.sign_in {
                    eprintln!("roger acpx: {} needs a sign-in", target.id);
                    auth_required.push(SignedOutTarget {
                        target: target.id.clone(),
                        harness: target.harness_name().to_owned(),
                        harness_label: target.harness_label.clone(),
                        auth_methods,
                    });
                }
                plan.resolved[probe.index] = Some(probed.resolved);
            }
            Err(err) => eprintln!(
                "roger acpx: probe {} (minimum wire v{}) failed: {err}",
                target.id, target.acp_version
            ),
        }
    }
    Ok(CatalogListing {
        auth_required,
        ..plan.listing()
    })
}

/// Report what is known without starting an agent, then each unprobed target as
/// its own probe finishes. `emit` is called in that order, never concurrently.
pub async fn stream_catalog(
    options: &ListOptions,
    mut emit: impl FnMut(CatalogEvent),
) -> Result<(), String> {
    let mut plan = Plan::new(options)?;
    let probes = std::mem::take(&mut plan.probes);
    // A cached agent default is an answer here, as under `--no-probe`.
    let probes: Vec<_> = probes
        .into_iter()
        .filter(|probe| plan.resolved[probe.index].is_none())
        .collect();
    let mut known = plan.listing();
    known.unprobed_targets = probes
        .iter()
        .map(|p| CatalogTarget::of(&p.target))
        .collect();
    emit(CatalogEvent::Listing(Box::new(known)));
    let mut probes = std::pin::pin!(run_probes(
        probes,
        false,
        plan.cache_path.clone(),
        plan.read_at_ms,
    ));
    while let Some((probe, result)) = probes.next().await {
        let target = &probe.target;
        let mut report = TargetReport {
            target: target.id.clone(),
            status: TargetStatus::Failed,
            models: Vec::new(),
            restore_agent_defaults: Vec::new(),
            auth_methods: None,
            reason: None,
        };
        match result {
            Ok(probed) => {
                let (models, restore) = rows(target, &probed.resolved);
                report.models = models;
                report
                    .restore_agent_defaults
                    .extend(restore.then(|| target.id.clone()));
                report.status = match probed.sign_in {
                    Some(_) => TargetStatus::AuthRequired,
                    None => TargetStatus::Ready,
                };
                report.auth_methods = probed.sign_in;
            }
            Err(err) => report.reason = Some(err),
        }
        emit(CatalogEvent::Target(report));
    }
    Ok(())
}

/// A target to ask, and its place in the configuration.
struct TargetProbe {
    index: usize,
    fingerprint: String,
    target: TargetSpec,
}

/// Evidence already on hand, and the probes that would complete it.
struct Plan {
    targets: Vec<TargetSpec>,
    resolved: Vec<Option<ResolvedTarget>>,
    probes: Vec<TargetProbe>,
    unprobed: Vec<CatalogTarget>,
    candidate: Option<CatalogRow>,
    cache_path: Option<PathBuf>,
    read_at_ms: u64,
}

impl Plan {
    fn new(options: &ListOptions) -> Result<Self, String> {
        if let Some(id) = &options.candidate
            && (id.is_empty() || options.target.is_none() || options.refresh)
        {
            return Err("--candidate needs a model ID and --target, without --refresh".into());
        }
        let mut targets = load_targets(options.config_path.as_deref())?;
        if let Some(id) = &options.target {
            targets.retain(|target| target.id == *id);
        }
        // Select ownership before probing: twins share a cache key, and a filtered
        // or unreachable v2 target must not fall back to its v1 sibling.
        let native_v2: HashSet<_> = targets
            .iter()
            .filter(|t| t.acp_version == 2)
            .map(|t| t.id.as_str())
            .collect();
        let cache_path = options.cache_path.clone().or_else(default_cache_path);
        let read_at_ms = now_ms();
        let cache = cache_path.as_deref().map(read_cache).unwrap_or_default();

        let mut candidate = None;
        let mut probes = Vec::new();
        let mut resolved: Vec<Option<ResolvedTarget>> = vec![None; targets.len()];
        let mut unprobed = Vec::new();
        for (index, target) in targets.iter().enumerate() {
            if target.acp_version == 1 && native_v2.contains(target.id.as_str()) {
                continue;
            }
            let fingerprint = target.fingerprint();
            let cached = cache
                .entries
                .get(&cache_key(target))
                .filter(|entry| !options.refresh && entry.fingerprint == fingerprint);
            let local = matches!(target.route, TargetRoute::Local { .. });
            let probe = || TargetProbe {
                index,
                fingerprint: fingerprint.clone(),
                target: target.clone(),
            };
            if let Some(pinned) = &target.models {
                // Pinned identities stay authoritative; an explicit refresh may
                // still enrich them with capability evidence.
                resolved[index] = Some(ResolvedTarget {
                    agent_default: false,
                    restore_agent_default: false,
                    models: pinned.clone(),
                    ..cached.map_or_else(
                        || ResolvedTarget::unknown(target.acp_version),
                        |entry| entry.resolve(target.acp_version),
                    )
                });
                if options.refresh && !options.no_probe && local {
                    probes.push(probe());
                }
                continue;
            }
            if let Some(entry) = cached {
                resolved[index] = Some(entry.resolve(target.acp_version));
                if options.no_probe
                    || options.candidate.is_some()
                    || (entry.detected_acp_version.is_some() && !entry.agent_default)
                {
                    continue;
                }
            }
            if !local {
                continue;
            }
            // Skip the throwaway discovery session. The real session must still select
            // and confirm this ID. Never publish it in the picker or the shared cache.
            if let Some(id) = &options.candidate {
                if target.lists_model(id) {
                    let canonical = target.canonical_model_id(id).to_owned();
                    candidate = Some(CatalogRow {
                        key: format!("{}/{}", target.id, canonical),
                        target: target.id.clone(),
                        harness: target.harness_name().to_owned(),
                        harness_label: target.harness_label.clone(),
                        acp_version: target.acp_version,
                        model_id: canonical.clone(),
                        agent_default: false,
                        display_name: canonical,
                        transport: target.transport_name().to_owned(),
                        capabilities: ModelCapabilities::default(),
                    });
                }
            } else if !options.no_probe {
                probes.push(probe());
            } else {
                unprobed.push(CatalogTarget::of(target));
            }
        }
        Ok(Self {
            targets,
            resolved,
            probes,
            unprobed,
            candidate,
            cache_path,
            read_at_ms,
        })
    }

    fn listing(&self) -> CatalogListing {
        let mut models = Vec::new();
        let mut restore_agent_defaults = Vec::new();
        for (target, resolved) in self.targets.iter().zip(&self.resolved) {
            let Some(resolved) = resolved else { continue };
            let (listed, restore) = rows(target, resolved);
            models.extend(listed);
            restore_agent_defaults.extend(restore.then(|| target.id.clone()));
        }
        CatalogListing {
            version: 1,
            models,
            candidate: self.candidate.clone(),
            restore_agent_defaults,
            unprobed_targets: self.unprobed.clone(),
            auth_required: Vec::new(),
        }
    }
}

/// One target's picker rows, and whether a saved agent default can be restored beside them.
fn rows(target: &TargetSpec, resolved: &ResolvedTarget) -> (Vec<CatalogRow>, bool) {
    let agent_default = CatalogModel {
        id: "default".into(),
        name: "Agent default".into(),
    };
    let canonical = |id: &str| match resolved.agent_default {
        true => "default".to_owned(),
        false => target.canonical_model_id(id).to_owned(),
    };
    let current = if resolved.agent_default {
        Some("default".to_owned())
    } else {
        resolved.current_model.as_deref().map(canonical)
    };
    let mut seen = HashSet::new();
    let mut rows = Vec::new();
    for model in resolved
        .models
        .iter()
        .chain(resolved.agent_default.then_some(&agent_default))
    {
        let model_id = canonical(&model.id);
        if model_id.is_empty() || !target.lists_model(&model.id) || !seen.insert(model_id.clone()) {
            continue;
        }
        let capabilities = ModelCapabilities::for_model(
            &resolved.agent_caps,
            &resolved.model_caps,
            current.as_deref(),
            &model_id,
        );
        rows.push(CatalogRow {
            key: format!("{}/{}", target.id, model_id),
            target: target.id.clone(),
            harness: target.harness_name().to_owned(),
            harness_label: target.harness_label.clone(),
            acp_version: resolved.version,
            model_id,
            agent_default: resolved.agent_default,
            display_name: model.name.clone(),
            transport: target.transport_name().to_owned(),
            capabilities,
        });
    }
    let restore = !rows.is_empty()
        && target.models.is_none()
        && target.lists_model("default")
        && resolved.restore_agent_default;
    (rows, restore)
}

/// Probe every target at once, yielding each result as it arrives.
fn run_probes(
    probes: Vec<TargetProbe>,
    refresh: bool,
    cache_path: Option<PathBuf>,
    read_at_ms: u64,
) -> impl futures::Stream<Item = (TargetProbe, Result<Probed, String>)> {
    probes
        .into_iter()
        .map(move |probe| {
            let cache_path = cache_path.clone();
            async move {
                let result = probe_once(&probe, refresh, cache_path.as_deref(), read_at_ms).await;
                (probe, result)
            }
        })
        .collect::<futures::stream::FuturesUnordered<_>>()
}

/// The last probe of a target, left in its lock file for a process that waited for it.
#[derive(Serialize, Deserialize)]
struct SharedProbe {
    fingerprint: String,
    refresh: bool,
    finished_at_ms: u64,
    result: Result<Probed, String>,
}

/// Ask one target, unless another process did so after this one read the cache.
async fn probe_once(
    probe: &TargetProbe,
    refresh: bool,
    cache_path: Option<&Path>,
    read_at_ms: u64,
) -> Result<Probed, String> {
    // Without the lock (an unwritable cache), probing twice is better than not at all.
    let mut lock = match cache_path {
        Some(path) => {
            let mut name = path.as_os_str().to_owned();
            name.push(format!(".probe-{}", probe.target.id));
            lock_file(Path::new(&name), PROBE_LOCK_TIMEOUT).await.ok()
        }
        None => None,
    };
    if let Some(file) = &mut lock
        && let Ok(last) = serde_json::from_reader::<_, SharedProbe>(&mut *file)
        && last.fingerprint == probe.fingerprint
        && last.finished_at_ms > read_at_ms
        && (last.refresh || !refresh)
    {
        return last.result;
    }
    let mut result = tokio::time::timeout(PROBE_TIMEOUT, probe_target(&probe.target, refresh))
        .await
        .unwrap_or_else(|_| {
            Err(format!(
                "probe timed out after {}s",
                PROBE_TIMEOUT.as_secs()
            ))
        });
    if let Ok(probed) = &mut result {
        if let Some(pinned) = &probe.target.models {
            probed.resolved.models.clone_from(pinned);
        }
        if let Some(path) = cache_path
            && let Err(err) = record_probe(path, probe, &mut probed.resolved).await
        {
            eprintln!("roger acpx: catalog not cached: {err}");
        }
    }
    if let Some(file) = &mut lock {
        let shared = SharedProbe {
            fingerprint: probe.fingerprint.clone(),
            refresh,
            finished_at_ms: now_ms(),
            result,
        };
        let _ = file
            .rewind()
            .and_then(|()| file.set_len(0))
            .and_then(|()| serde_json::to_writer(&mut *file, &shared).map_err(Into::into));
        return shared.result;
    }
    result
}

/// Merge one probe into the latest cache under a short lock, so that
/// simultaneous lookups cannot erase sibling targets.
async fn record_probe(
    path: &Path,
    probe: &TargetProbe,
    probed: &mut ResolvedTarget,
) -> std::io::Result<()> {
    let _lock = lock_cache(path).await?;
    let mut cache = read_cache(path);
    let key = cache_key(&probe.target);
    let old = cache.entries.get(&key);
    if probed.agent_default || !probed.models.is_empty() {
        // Keep saved agent choices off the model list during picker refresh.
        probed.restore_agent_default = probe.target.models.is_none()
            && !probed.agent_default
            && old.is_some_and(|old| {
                old.fingerprint == probe.fingerprint
                    && (old.agent_default || old.restore_agent_default)
            });
        let entry = CachedTarget {
            detected_acp_version: Some(probed.version),
            fingerprint: probe.fingerprint.clone(),
            probed_at_ms: now_ms(),
            agent_default: probed.agent_default,
            restore_agent_default: probed.restore_agent_default,
            models: probed.models.clone(),
            agent_caps: probed.agent_caps.clone(),
            model_caps: probed.model_caps.clone(),
            current_model: probed.current_model.clone(),
        };
        cache.entries.insert(key, entry);
    } else if old.is_some_and(|old| old.agent_default || old.restore_agent_default) {
        // Do not resurrect a withdrawn fallback on a later --no-probe startup.
        cache.entries.remove(&key);
    } else {
        return Ok(());
    }
    let _ = write_cache(path, &cache);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn own_adapter_recognizes_roger_v2_adapters_only() {
        for (adapter, expect_own, expect_msp) in [
            ("msp", true, true),
            ("cascade", true, false),
            ("appserver", true, false),
            ("streamjson", true, false),
        ] {
            let cfg: TargetsConfig = serde_json::from_value(serde_json::json!({
                "targets": [{
                    "id": "t",
                    "harness_label": "Test",
                    "acp_version": 2,
                    "transport": "local",
                    "command": "roger",
                    "args": ["acp", adapter, "--", "donor"],
                }]
            }))
            .unwrap();
            let policy = cfg.targets[0].open_policy(None, None);
            assert_eq!(policy.own_adapter, expect_own, "adapter={adapter}");
            assert_eq!(policy.msp_adapter, expect_msp, "adapter={adapter}");
        }

        let ext_cfg: TargetsConfig = serde_json::from_value(serde_json::json!({
            "targets": [{
                "id": "ext",
                "harness_label": "External",
                "acp_version": 2,
                "transport": "local",
                "command": "third-party-acp",
                "args": ["acp", "cascade", "--", "donor"],
            }]
        }))
        .unwrap();
        let ext_policy = ext_cfg.targets[0].open_policy(None, None);
        assert!(!ext_policy.own_adapter);
        assert!(!ext_policy.msp_adapter);
    }
}
