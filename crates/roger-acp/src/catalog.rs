//! Explicit target catalog, on-demand bounded probing, and direct `list`/`open` resolution.
//!
//! Local targets work with `wilco` stopped: no peer socket or offers.
//! Remote targets remain explicitly configured `peer`/`target` routes.

use serde::{Deserialize, Serialize};
use serde_json::{Value as Json, json};
use std::collections::{BTreeMap, HashSet};
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::{AcpAgentConfig, probe};

const PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(8);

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
        command: Vec<String>,
        #[serde(default)]
        env: BTreeMap<String, String>,
    },
    Remote {
        peer: String,
        #[serde(default)]
        target: Option<String>,
        #[serde(default)]
        data_dir: Option<PathBuf>,
        #[serde(default)]
        socket: Option<PathBuf>,
    },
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
    /// Optional metadata sent only with the configured probe auth request.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub auth_meta: Option<serde_json::Map<String, Json>>,
}

fn minimum_version() -> u8 {
    1
}

impl TargetSpec {
    pub fn harness_name(&self) -> &str {
        self.harness.as_deref().unwrap_or(&self.id)
    }

    /// Whether the user's model filters for this target keep `id`.
    pub fn lists_model(&self, id: &str) -> bool {
        let excluded = self
            .exclude_models
            .iter()
            .any(|rule| match rule.strip_suffix('*') {
                Some(prefix) => id.starts_with(prefix),
                None => id == rule,
            });
        !excluded
            && self
                .allow_models
                .as_ref()
                .is_none_or(|allowed| allowed.iter().any(|m| m == id))
    }

    pub fn transport_name(&self) -> &'static str {
        match &self.route {
            TargetRoute::Local { .. } => "local",
            TargetRoute::Remote { .. } => "remote",
        }
    }

    pub fn validate(&self) -> Result<(), String> {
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
        if self.harness_label.trim().is_empty() {
            return Err(format!(
                "target {:?}: harness_label cannot be empty",
                self.id
            ));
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
            } => {
                let program = command.first()?;
                let args: Vec<String> = command.iter().skip(1).cloned().collect();
                let envs: Vec<(String, String)> =
                    env.iter().map(|(k, v)| (k.clone(), v.clone())).collect();
                Some((*adapter, AcpAgentConfig::new(program).args(args).envs(envs)))
            }
            TargetRoute::Remote { .. } => None,
        }
    }

    fn fingerprint(&self) -> String {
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
        let payload = json!({
            "id": self.id,
            "acp_version": self.acp_version,
            "route": self.route,
            "auth_method": self.auth_method,
            "auth_meta": self.auth_meta,
            "resolved_bin": resolved.map(|p| p.to_string_lossy().to_string()),
            "bin_len": meta.as_ref().map(std::fs::Metadata::len),
            "bin_mtime_ns": mtime_ns,
        });
        roger::sha256_hex(payload.to_string().as_bytes())
    }
}

/// User-owned catalog file (`~/.config/roger-acp/targets.json` or `$ROGER_ACP_CONFIG`).
/// It is the only source of targets: Roger ships no built-in agent list.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct TargetsConfig {
    #[serde(default)]
    pub targets: Vec<TargetSpec>,
}

/// One picker row returned by `roger acp list --json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogRow {
    pub key: String,
    pub target: String,
    pub harness: String,
    pub harness_label: String,
    pub acp_version: u8,
    pub model_id: String,
    pub display_name: String,
    pub transport: String,
    #[serde(flatten)]
    pub capabilities: ModelCapabilities,
}

/// Top-level JSON output of `roger acp list --json`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct CatalogListing {
    pub version: u32,
    pub models: Vec<CatalogRow>,
}

/// Options controlling catalog listing.
#[derive(Clone, Debug, Default)]
pub struct ListOptions {
    pub config_path: Option<PathBuf>,
    pub cache_path: Option<PathBuf>,
    pub refresh: bool,
    pub no_probe: bool,
}

/// Resolved target plan for `roger acp open <key>`.
#[derive(Clone, Debug)]
pub struct OpenPlan {
    pub target: TargetSpec,
    pub model_id: String,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
struct CatalogCache {
    version: u32,
    entries: BTreeMap<String, CachedTarget>,
}

/// Bumped when cached evidence gains fields; old readers miss cleanly and
/// old caches are re-probed instead of being misread.
const CACHE_VERSION: u32 = 3;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct CachedTarget {
    detected_acp_version: Option<u8>,
    fingerprint: String,
    probed_at_ms: u64,
    models: Vec<CatalogModel>,
    #[serde(default)]
    agent_caps: ModelCapabilities,
    #[serde(default)]
    model_caps: ModelCapabilities,
    #[serde(default)]
    current_model: Option<String>,
}

/// One target's resolved listing evidence.
#[derive(Clone, Debug)]
struct ResolvedTarget {
    version: u8,
    models: Vec<CatalogModel>,
    agent_caps: ModelCapabilities,
    model_caps: ModelCapabilities,
    current_model: Option<String>,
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

/// Parse a picker key of the form `acp<1|2>/<target_id>/<model_id>`.
pub fn parse_key(key: &str) -> Result<(u8, String, String), String> {
    let mut parts = key.splitn(3, '/');
    let proto = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let model = parts.next().unwrap_or("");
    let acp_version = match proto {
        "acp1" => 1,
        "acp2" => 2,
        _ => {
            return Err(format!(
                "invalid key {key:?}: expected acp1/<target>/<model> or acp2/<target>/<model>"
            ));
        }
    };
    if target.is_empty() || model.is_empty() {
        return Err(format!(
            "invalid key {key:?}: expected acp{acp_version}/<target>/<model>"
        ));
    }
    Ok((acp_version, target.to_owned(), model.to_owned()))
}

/// Resolve an exact `open <key>` route without probing or silently substituting protocols.
pub fn resolve_open(key: &str, config_path: Option<&Path>) -> Result<OpenPlan, String> {
    let (acp_version, target_id, model_id) = parse_key(key)?;
    let targets = load_targets(config_path)?;
    let target = targets
        .into_iter()
        .find(|t| t.acp_version == acp_version && t.id == target_id)
        .ok_or_else(|| {
            format!("no ACP{acp_version} target named {target_id:?} in catalog (key {key:?})")
        })?;
    Ok(OpenPlan { target, model_id })
}

fn read_cache(path: &Path) -> CatalogCache {
    std::fs::read_to_string(path)
        .ok()
        .and_then(|s| serde_json::from_str::<CatalogCache>(&s).ok())
        .filter(|c| c.version == CACHE_VERSION)
        .unwrap_or_else(|| CatalogCache {
            version: CACHE_VERSION,
            entries: BTreeMap::new(),
        })
}

fn write_cache(path: &Path, cache: &CatalogCache) -> Result<(), String> {
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)
            .map_err(|e| format!("create cache dir {}: {e}", parent.display()))?;
    }
    let tmp = path.with_extension(format!("json.tmp-{}", std::process::id()));
    let body = serde_json::to_string_pretty(cache).map_err(|e| e.to_string())?;
    std::fs::write(&tmp, body).map_err(|e| format!("write {}: {e}", tmp.display()))?;
    std::fs::rename(&tmp, path).map_err(|e| format!("rename cache {}: {e}", path.display()))?;
    Ok(())
}

/// Extract base model choices from an ACP `session/new` response, unfiltered.
/// When a `category: model` select exists, that list is the catalog. Legacy
/// `models.availableModels` (which can list model and effort pairs) is not consulted.
pub fn extract_session_models(session: &Json, version: u8) -> Vec<CatalogModel> {
    let key = if version == 1 { "id" } else { "configId" };
    let selector = session["configOptions"].as_array().and_then(|options| {
        options.iter().find(|option| {
            option["type"] == "select"
                && option["category"].as_str().or_else(|| option[key].as_str()) == Some("model")
        })
    });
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

/// Catalog models for one probe: the `session/new` choices, or for ACP1 the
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

async fn probe_target(target: &TargetSpec, refresh: bool) -> Result<ResolvedTarget, String> {
    let Some((LocalAdapter::Acp, config)) = target.local_config() else {
        return Err("catalog probe requires a local target".into());
    };
    let auth = target.auth_method.as_ref().map(|id| {
        let mut params = json!({"methodId": id});
        if let Some(meta) = &target.auth_meta {
            params["_meta"] = Json::Object(meta.clone());
        }
        params
    });
    let result = probe::catalog(&config, target.acp_version, &target.id, refresh, auth).await?;
    let models = extract_catalog_models(&result.init, &result.session, result.version);
    let (agent_caps, model_caps, current_model) =
        capabilities_from_inspection(&result.init, &result.session, result.version);
    Ok(ResolvedTarget {
        version: result.version,
        models,
        agent_caps,
        model_caps,
        current_model,
    })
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

/// List all catalog models across configured/default targets, probing uncached local targets
/// once on demand (or all local targets when `refresh` is set).
pub async fn list_catalog(options: &ListOptions) -> Result<CatalogListing, String> {
    list(options, false).await
}

/// Include ACP2 faces for local targets when the caller provides v1 synthesis.
pub async fn list_with_synthesis(options: &ListOptions) -> Result<CatalogListing, String> {
    list(options, true).await
}

async fn list(options: &ListOptions, synthesize: bool) -> Result<CatalogListing, String> {
    let targets = load_targets(options.config_path.as_deref())?;
    let cache_path = options.cache_path.clone().or_else(default_cache_path);
    let mut cache = cache_path
        .as_deref()
        .map(read_cache)
        .unwrap_or_else(|| CatalogCache {
            version: CACHE_VERSION,
            entries: BTreeMap::new(),
        });

    let mut to_probe: Vec<(usize, String, TargetSpec, bool)> = Vec::new();
    let mut resolved: Vec<Option<ResolvedTarget>> = vec![None; targets.len()];

    for (idx, target) in targets.iter().enumerate() {
        let cache_key = format!("acp{}/{}", target.acp_version, target.id);
        let fp = target.fingerprint();
        if let Some(pinned) = &target.models {
            // Pinned identities stay authoritative; an explicit refresh may
            // still enrich them with capability evidence.
            let mut entry = ResolvedTarget {
                version: target.acp_version,
                models: pinned.clone(),
                agent_caps: ModelCapabilities::default(),
                model_caps: ModelCapabilities::default(),
                current_model: None,
            };
            if !options.refresh
                && let Some(cached) = cache.entries.get(&cache_key)
                && cached.fingerprint == fp
            {
                entry.agent_caps = cached.agent_caps.clone();
                entry.model_caps = cached.model_caps.clone();
                entry.current_model = cached.current_model.clone();
            }
            resolved[idx] = Some(entry);
            if options.refresh
                && !options.no_probe
                && matches!(target.route, TargetRoute::Local { .. })
            {
                to_probe.push((idx, fp, target.clone(), true));
            }
            continue;
        }
        if !options.refresh
            && let Some(entry) = cache.entries.get(&cache_key)
            && entry.fingerprint == fp
            && (entry.detected_acp_version.is_some() || options.no_probe)
        {
            let version = entry.detected_acp_version.unwrap_or(target.acp_version);
            resolved[idx] = Some(ResolvedTarget {
                version,
                models: entry.models.clone(),
                agent_caps: entry.agent_caps.clone(),
                model_caps: entry.model_caps.clone(),
                current_model: entry.current_model.clone(),
            });
            continue;
        }
        if !options.no_probe && matches!(target.route, TargetRoute::Local { .. }) {
            to_probe.push((idx, fp, target.clone(), false));
        }
    }

    if !to_probe.is_empty() {
        let mut handles = Vec::with_capacity(to_probe.len());
        let refresh = options.refresh;
        for (idx, fp, target, pinned_only) in to_probe {
            handles.push(tokio::spawn(async move {
                let res = tokio::time::timeout(PROBE_TIMEOUT, probe_target(&target, refresh))
                    .await
                    .unwrap_or_else(|_| {
                        Err(format!(
                            "probe timed out after {}s",
                            PROBE_TIMEOUT.as_secs()
                        ))
                    });
                (idx, fp, target, pinned_only, res)
            }));
        }
        let now_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as u64;
        let mut cache_dirty = false;
        for handle in handles {
            let Ok((idx, fp, target, pinned_only, res)) = handle.await else {
                continue;
            };
            match res {
                Ok(probed) => {
                    let cache_key = format!("acp{}/{}", target.acp_version, target.id);
                    let models = if pinned_only {
                        resolved[idx]
                            .as_ref()
                            .map(|r| r.models.clone())
                            .unwrap_or_default()
                    } else {
                        probed.models.clone()
                    };
                    if !models.is_empty() {
                        cache.entries.insert(
                            cache_key,
                            CachedTarget {
                                detected_acp_version: Some(probed.version),
                                fingerprint: fp,
                                probed_at_ms: now_ms,
                                models: models.clone(),
                                agent_caps: probed.agent_caps.clone(),
                                model_caps: probed.model_caps.clone(),
                                current_model: probed.current_model.clone(),
                            },
                        );
                        cache_dirty = true;
                    }
                    resolved[idx] = Some(ResolvedTarget {
                        version: if pinned_only {
                            target.acp_version
                        } else {
                            probed.version
                        },
                        models,
                        agent_caps: probed.agent_caps,
                        model_caps: probed.model_caps,
                        current_model: probed.current_model,
                    });
                }
                Err(err) => {
                    eprintln!(
                        "roger acp: probe acp{}/{} failed: {err}",
                        target.acp_version, target.id
                    );
                }
            }
        }
        if cache_dirty && let Some(path) = cache_path.as_deref() {
            let _ = write_cache(path, &cache);
        }
    }

    // A configured native route owns the entire target, even when its
    // model list is empty, filtered or the probe failed.
    let native_v2: HashSet<_> = targets
        .iter()
        .filter(|t| t.acp_version == 2)
        .map(|t| t.id.as_str())
        .collect();
    let mut rows = Vec::new();
    for (target, resolved_target) in targets.iter().zip(resolved) {
        let Some(res) = resolved_target else {
            continue;
        };
        if res.version == 2 && target.acp_version == 1 && native_v2.contains(target.id.as_str()) {
            continue;
        }
        let extra = synthesize
            && res.version == 1
            && matches!(target.route, TargetRoute::Local { .. })
            && !native_v2.contains(target.id.as_str());
        let transport = target.transport_name().to_owned();
        let harness = target.harness_name().to_owned();
        for model in res.models.into_iter().filter(|m| target.lists_model(&m.id)) {
            let capabilities = ModelCapabilities::for_model(
                &res.agent_caps,
                &res.model_caps,
                res.current_model.as_deref(),
                &model.id,
            );
            for acp_version in std::iter::once(res.version).chain(extra.then_some(2)) {
                rows.push(CatalogRow {
                    key: format!("acp{acp_version}/{}/{}", target.id, model.id),
                    target: target.id.clone(),
                    harness: harness.clone(),
                    harness_label: target.harness_label.clone(),
                    acp_version,
                    model_id: model.id.clone(),
                    display_name: model.name.clone(),
                    transport: transport.clone(),
                    capabilities: capabilities.clone(),
                });
            }
        }
    }

    Ok(CatalogListing {
        version: 1,
        models: rows,
    })
}
