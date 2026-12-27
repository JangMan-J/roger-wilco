//! Declarative target hooks over a private loopback sideband, plus the
//! pending-call ledger that links a hook-observed tool call to a bridged
//! HTTP `tools/call` that carries no call id of its own.
//!
//! Names describe structure only: a target declares which wire events it
//! emits and how its configuration file spells handlers; nothing here
//! knows which program produced an event.

use crate::acp_error;
use agent_client_protocol::Error;
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{Method, StatusCode, header},
    response::{IntoResponse, Response},
    routing::post,
};
use hyper::client::conn::http1;
use hyper_util::rt::TokioIo;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::sync::Arc;
use std::{
    collections::VecDeque,
    fs,
    io::Write,
    path::{Component, Path, PathBuf},
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{mpsc, oneshot},
    time::timeout,
};

mod deny;
pub use deny::DenyPolicy;
use deny::DenyStage;

/// How a target reaches the sideband when an event fires.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookTransport {
    /// The target runs a local command per event.
    Command,
    /// The target posts to the loopback server directly.
    Http,
}

/// How the target's configuration file spells its hook handlers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookConfigFormat {
    /// Top-level groups keyed by event name: `{"<group>": {"<event>": [..]}}`.
    NamedEventGroups,
    /// A single `hooks` object keyed by event name.
    NestedHooksMap,
    /// TOML `[[hooks]]` array tables.
    TomlRulesArray,
    /// A managed hooks document whose path is referenced from the settings file.
    SettingsManagedFile,
}

/// The wire event families a hook can be bound to.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookEventKind {
    SessionStart,
    ToolBefore,
    ToolAfter,
    SubagentBegin,
    SubagentFinish,
    CompactionBegin,
    CompactionFinish,
    Notice,
    WorkComplete,
}

/// How the target accepts injected text in reply to an event.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HookReplyStyle {
    /// No reply content is accepted.
    Empty,
    /// `{"injectSteps":[{"systemMessage":{"systemMessage": text}}]}`
    InjectSystemSteps,
    /// `{"additional_context": text}`
    AdditionalContext,
    /// `{"hookSpecificOutput":{"hookEventName": event, "additionalContext": text}}`
    NestedAdditionalContext,
}

/// A write-through view of the target's home built for one connection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct OverlaySpec {
    /// Environment variable the target reads its home from.
    pub env_key: String,
    /// Directory whose entries the overlay mirrors.
    pub base_dir: String,
    /// Subdirectories that stay writable in place; their children are linked.
    pub preserve_subdirs: Vec<String>,
    /// Configuration file, relative to the base directory.
    pub config_rel_path: String,
    /// Managed hooks document, relative to the base directory.
    pub managed_rel_path: Option<String>,
    /// Files written into the overlay before the target starts.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub staged_files: Vec<StagedFile>,
    /// Files keyed by `{session_id}`, written when a session opens.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub session_files: Vec<StagedFile>,
}

/// A declarative file that exists only inside one connection's overlay.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StagedFile {
    /// Destination, relative to the base directory.
    pub rel_path: String,
    pub content: String,
    /// Permission bits; `0o600` when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<u32>,
}

/// One wire event bound to a normalized event kind.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookBinding {
    pub wire_event: String,
    pub kind: HookEventKind,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matcher: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_secs: Option<u32>,
}

/// A target's hook declaration.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HookSpec {
    pub transport: HookTransport,
    pub format: HookConfigFormat,
    pub overlay: OverlaySpec,
    #[serde(default)]
    pub extra_args: Vec<String>,
    pub events: Vec<HookBinding>,
    pub reply_style: HookReplyStyle,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deny_policy: Option<DenyPolicy>,
}

fn relative(label: &str, value: &str) -> Result<(), String> {
    let path = Path::new(value);
    if value.trim().is_empty() {
        Err(format!("hooks: {label} cannot be empty"))
    } else if path.is_absolute() {
        Err(format!("hooks: {label} {value:?} must be relative"))
    } else if path.components().any(|c| matches!(c, Component::ParentDir)) {
        Err(format!(
            "hooks: {label} {value:?} must not contain parent segments"
        ))
    } else {
        Ok(())
    }
}

/// Drop a leading `.` for both collision checks and staging.
fn overlay_rel(path: &str) -> &Path {
    let path = Path::new(path);
    path.strip_prefix(".").unwrap_or(path)
}

/// Validate a static or `{session_id}`-expanded staged file entry against taken overlay paths.
fn validate_overlay_file(
    label: &str,
    declared_path: &str,
    check_path: &str,
    mode: Option<u32>,
    taken: &mut Vec<PathBuf>,
) -> Result<(), String> {
    relative(label, declared_path)?;
    relative(label, check_path)?;
    let rel = overlay_rel(check_path);
    if rel.file_name().is_none() || rel.components().any(|c| !matches!(c, Component::Normal(_))) {
        return Err(format!(
            "hooks: {label} {declared_path:?} must name a relative file"
        ));
    }
    if taken
        .iter()
        .any(|other| rel.starts_with(other) || other.starts_with(rel))
    {
        return Err(format!(
            "hooks: {label} {declared_path:?} collides with another overlay path"
        ));
    }
    taken.push(rel.to_path_buf());
    if mode.is_some_and(|mode| mode == 0 || mode > 0o777) {
        return Err(format!(
            "hooks: {label} {declared_path:?} mode must be within 0o001..=0o777"
        ));
    }
    Ok(())
}

impl HookSpec {
    pub fn validate(&self) -> Result<(), String> {
        if self.overlay.env_key.trim().is_empty() || self.overlay.base_dir.trim().is_empty() {
            return Err("hooks: overlay.env_key and overlay.base_dir cannot be empty".into());
        }
        for path in &self.overlay.preserve_subdirs {
            relative("overlay.preserve_subdirs", path)?;
        }
        relative("overlay.config_rel_path", &self.overlay.config_rel_path)?;
        let mut taken = vec![overlay_rel(&self.overlay.config_rel_path).to_path_buf()];
        if let Some(managed) = &self.overlay.managed_rel_path {
            relative("overlay.managed_rel_path", managed)?;
            taken.push(overlay_rel(managed).to_path_buf());
        }
        for file in &self.overlay.staged_files {
            validate_overlay_file(
                "overlay.staged_files",
                &file.rel_path,
                &file.rel_path,
                file.mode,
                &mut taken,
            )?;
        }
        for file in &self.overlay.session_files {
            if !file.rel_path.contains("{session_id}") {
                return Err(format!(
                    "hooks: overlay.session_files {:?} must contain {{session_id}}",
                    file.rel_path
                ));
            }
            let expanded = file.rel_path.replace("{session_id}", "session");
            validate_overlay_file(
                "overlay.session_files",
                &file.rel_path,
                &expanded,
                file.mode,
                &mut taken,
            )?;
        }
        if self.events.is_empty() {
            return Err("hooks: at least one event binding is required".into());
        }
        if self.events.iter().any(|b| b.wire_event.trim().is_empty()) {
            return Err("hooks: every event binding needs a wire_event".into());
        }
        if self.format == HookConfigFormat::SettingsManagedFile
            && self.overlay.managed_rel_path.is_none()
        {
            return Err("hooks: settings_managed_file requires overlay.managed_rel_path".into());
        }
        if self.transport == HookTransport::Http && self.format != HookConfigFormat::NestedHooksMap
        {
            return Err("hooks: http transport requires nested_hooks_map".into());
        }
        Ok(())
    }

    fn binding(&self, event: &str) -> Option<&HookBinding> {
        self.events.iter().find(|b| b.wire_event == event)
    }
}

/// Where the sideband listens and what bearer it requires.
#[derive(Debug, Clone)]
pub struct HookEndpoint {
    pub url: String,
    pub token: String,
}

/// Cloneable handle that stages declared `session_files` inside an active overlay.
#[derive(Debug, Clone)]
pub struct SessionStager {
    base_dir: PathBuf,
    overlay: PathBuf,
    session_files: Arc<[StagedFile]>,
    gate: Arc<std::sync::Mutex<()>>,
}

impl SessionStager {
    /// Stage all declared `session_files` for `session_id` without clobbering existing files.
    pub fn stage_session(&self, session_id: &str) -> Result<(), Error> {
        validate_session_id(session_id)?;
        if self.session_files.is_empty() {
            return Ok(());
        }
        let _guard = self.gate.lock().unwrap_or_else(|error| error.into_inner());
        for template in self.session_files.iter() {
            let rel_path = template.rel_path.replace("{session_id}", session_id);
            let rel = overlay_rel(&rel_path);
            if rel.file_name().is_none()
                || rel.components().any(|c| !matches!(c, Component::Normal(_)))
            {
                return Err(Error::invalid_params());
            }
            let parent = rel.parent().ok_or_else(Error::invalid_params)?;
            ensure_real_dirs(&self.base_dir, &self.overlay, parent)?;
            let path = self.overlay.join(rel);
            // Leave existing files (including mirrored resumed sessions) intact.
            if fs::symlink_metadata(&path).is_ok() {
                continue;
            }
            let content = template.content.replace("{session_id}", session_id);
            write_staged_file(&self.overlay, parent, &path, &content, template.mode, false)?;
        }
        Ok(())
    }
}

/// A private `0700` directory holding the endpoint file and the overlay. It is
/// removed when the mount is dropped.
pub struct HookMount {
    dir: tempfile::TempDir,
    env_key: String,
    extra_args: Vec<String>,
    stager: SessionStager,
}

impl HookMount {
    /// Stage the endpoint file and a zero-mutation overlay of the base directory.
    pub fn stage(spec: &HookSpec, endpoint: &HookEndpoint, hook_exe: &Path) -> Result<Self, Error> {
        Self::stage_with_policy(spec, endpoint, hook_exe, &std::collections::BTreeSet::new())
    }

    pub(crate) fn stage_with_policy(
        spec: &HookSpec,
        endpoint: &HookEndpoint,
        hook_exe: &Path,
        names: &std::collections::BTreeSet<String>,
    ) -> Result<Self, Error> {
        spec.validate()
            .map_err(|why| Error::invalid_params().data(why))?;
        let deny = DenyStage::prepare(spec, names, hook_exe)?;
        let root = std::env::var_os("XDG_RUNTIME_DIR")
            .filter(|value| !value.is_empty())
            .map(|value| PathBuf::from(value).join("roger-acp"))
            .unwrap_or_else(std::env::temp_dir);
        fs::create_dir_all(&root).map_err(acp_error)?;
        let dir = tempfile::Builder::new()
            .prefix("hooks-")
            .tempdir_in(root)
            .map_err(acp_error)?;
        let dir_path = dir.path().to_path_buf();
        let endpoint_path = dir_path.join("endpoint.json");
        fs::write(
            &endpoint_path,
            serde_json::to_vec(&json!({"url": endpoint.url, "token": endpoint.token}))
                .map_err(acp_error)?,
        )
        .map_err(acp_error)?;
        chmod(&endpoint_path, 0o600).map_err(acp_error)?;
        chmod(&dir_path, 0o700).map_err(acp_error)?;
        let overlay = dir_path.join("overlay");
        fs::create_dir(&overlay).map_err(acp_error)?;
        let base_dir = spec.overlay.stage_files(&overlay)?;
        if let Some(deny) = &deny {
            deny.stage_native(&base_dir, &overlay)?;
        }
        let config = overlay.join(&spec.overlay.config_rel_path);
        let nested = |existing| {
            let mut view =
                merged_nested_hooks_map(existing, spec, endpoint, hook_exe, &endpoint_path);
            if let Some(deny) = &deny {
                deny.append(view["hooks"].as_object_mut().expect("nested hooks"));
            }
            view
        };
        match spec.format {
            HookConfigFormat::NamedEventGroups => write_merged(
                &base_dir,
                &spec.overlay.config_rel_path,
                &config,
                |existing| {
                    let mut view =
                        named_event_groups(existing, spec, endpoint, hook_exe, &endpoint_path);
                    if let Some(deny) = &deny {
                        let mut group = Map::new();
                        deny.append(&mut group);
                        view["roger-acpx-tool-policy"] = Value::Object(group);
                    }
                    view
                },
            ),
            HookConfigFormat::NestedHooksMap => {
                write_merged(&base_dir, &spec.overlay.config_rel_path, &config, nested)
            }
            HookConfigFormat::SettingsManagedFile => {
                let managed = overlay.join(
                    spec.overlay
                        .managed_rel_path
                        .as_deref()
                        .unwrap_or(&spec.overlay.config_rel_path),
                );
                write_file(&managed, &nested(None))?;
                let managed = managed.canonicalize().map_err(acp_error)?;
                write_merged(
                    &base_dir,
                    &spec.overlay.config_rel_path,
                    &config,
                    |existing| settings_with_managed_path(existing, &managed.to_string_lossy()),
                )
            }
            HookConfigFormat::TomlRulesArray => {
                let existing = fs::read_to_string(base_dir.join(&spec.overlay.config_rel_path))
                    .unwrap_or_default();
                write_text(
                    &config,
                    &toml_rules_array(&existing, spec, endpoint, hook_exe, &endpoint_path),
                )
            }
        }?;
        let extra_args = expand_overlay_args(&spec.extra_args, &overlay);
        let stager = SessionStager {
            base_dir,
            overlay,
            session_files: Arc::from(spec.overlay.session_files.clone()),
            gate: Arc::new(std::sync::Mutex::new(())),
        };
        Ok(Self {
            dir,
            env_key: spec.overlay.env_key.clone(),
            extra_args,
            stager,
        })
    }

    /// Stage declared `session_files` inside the private overlay for `session_id`.
    pub fn stage_session(&self, session_id: &str) -> Result<(), Error> {
        self.stager.stage_session(session_id)
    }

    /// Return a cloneable stager handle when `session_files` are declared.
    pub fn session_stager(&self) -> Option<SessionStager> {
        (!self.stager.session_files.is_empty()).then(|| self.stager.clone())
    }

    /// The environment assignment for the target process.
    pub fn env(&self) -> (String, String) {
        (
            self.env_key.clone(),
            self.dir
                .path()
                .join("overlay")
                .to_string_lossy()
                .into_owned(),
        )
    }

    /// Extra arguments appended to the target's command line.
    pub fn extra_args(&self) -> &[String] {
        &self.extra_args
    }
}

impl OverlaySpec {
    /// Populate an empty private directory from a validated spec, without
    /// installing hooks or per-session files.
    pub(crate) fn stage_files(&self, overlay: &Path) -> Result<PathBuf, Error> {
        chmod(overlay, 0o700).map_err(acp_error)?;
        let base_dir = expand_home(&self.base_dir);
        link_entries(&base_dir, overlay)?;
        for path in &self.preserve_subdirs {
            ensure_real_dirs(&base_dir, overlay, Path::new(path))?;
        }
        for file in std::iter::once(&self.config_rel_path).chain(self.managed_rel_path.iter()) {
            if let Some(parent) = Path::new(file).parent() {
                ensure_real_dirs(&base_dir, overlay, parent)?;
            }
        }
        for file in &self.staged_files {
            stage_file(&base_dir, overlay, file)?;
        }
        Ok(base_dir)
    }
}

/// Replace `{overlay}` in each argument with the overlay's absolute path, so a
/// target can be pointed at files staged for this connection.
fn expand_overlay_args(args: &[String], overlay: &Path) -> Vec<String> {
    let overlay = overlay.to_string_lossy();
    args.iter()
        .map(|arg| arg.replace("{overlay}", overlay.as_ref()))
        .collect()
}

fn validate_session_id(session_id: &str) -> Result<(), Error> {
    if session_id.is_empty()
        || session_id == "."
        || session_id == ".."
        || session_id.contains(['/', '\\', '\0'])
    {
        return Err(Error::invalid_params());
    }
    let mut components = Path::new(session_id).components();
    if !matches!(components.next(), Some(Component::Normal(_))) || components.next().is_some() {
        return Err(Error::invalid_params());
    }
    Ok(())
}

/// Write into a real overlay directory, then persist cleanly (atomically
/// replacing symlinks when `overwrite` is true, or skipping when false).
fn write_staged_file(
    overlay: &Path,
    parent: &Path,
    path: &Path,
    content: &str,
    mode: Option<u32>,
    overwrite: bool,
) -> Result<(), Error> {
    let mut staged = tempfile::NamedTempFile::new_in(overlay.join(parent)).map_err(acp_error)?;
    staged.write_all(content.as_bytes()).map_err(acp_error)?;
    chmod(staged.path(), mode.unwrap_or(0o600)).map_err(acp_error)?;
    if overwrite {
        staged
            .persist(path)
            .map_err(|error| acp_error(error.error))?;
    } else {
        match staged.persist_noclobber(path) {
            Ok(_) => {}
            Err(error) if error.error.kind() == std::io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(acp_error(error.error)),
        }
    }
    Ok(())
}

/// Write into a real overlay directory, then replace any linked destination
/// by renaming over the link itself.
fn stage_file(base_dir: &Path, overlay: &Path, file: &StagedFile) -> Result<(), Error> {
    let rel = overlay_rel(&file.rel_path);
    let parent = rel.parent().ok_or_else(Error::invalid_params)?;
    ensure_real_dirs(base_dir, overlay, parent)?;
    let path = overlay.join(rel);
    write_staged_file(overlay, parent, &path, &file.content, file.mode, true)
}

/// Materialize each ancestor before creating a child. Otherwise a missing
/// nested directory could be created through a link into the base tree.
fn ensure_real_dirs(base_dir: &Path, overlay: &Path, rel: &Path) -> Result<(), Error> {
    let mut current = overlay.to_path_buf();
    let mut original = base_dir.to_path_buf();
    for component in rel.components() {
        let Component::Normal(name) = component else {
            return Err(Error::invalid_params());
        };
        current.push(name);
        original.push(name);
        if current.is_symlink() {
            fs::remove_file(&current).map_err(acp_error)?;
        }
        if !current.is_dir() {
            fs::create_dir(&current).map_err(acp_error)?;
            link_entries(&original, &current)?;
        }
    }
    Ok(())
}

fn expand_home(dir: &str) -> PathBuf {
    match Path::new(dir).strip_prefix("~") {
        Ok(rest) => PathBuf::from(std::env::var_os("HOME").unwrap_or_default()).join(rest),
        Err(_) => PathBuf::from(dir),
    }
}

#[cfg(unix)]
fn chmod(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn chmod(_path: &Path, _mode: u32) -> std::io::Result<()> {
    Ok(())
}

#[cfg(unix)]
fn symlink(original: &Path, link: &Path) -> std::io::Result<()> {
    std::os::unix::fs::symlink(original, link)
}

#[cfg(not(unix))]
fn symlink(_original: &Path, _link: &Path) -> std::io::Result<()> {
    Err(std::io::Error::new(
        std::io::ErrorKind::Unsupported,
        "symlinks are unavailable",
    ))
}

/// Populate a newly created directory with links to its existing siblings.
fn link_entries(from: &Path, to: &Path) -> Result<(), Error> {
    let Ok(entries) = fs::read_dir(from) else {
        return Ok(());
    };
    for entry in entries.flatten() {
        symlink(&entry.path(), &to.join(entry.file_name())).map_err(acp_error)?;
    }
    Ok(())
}

fn shell_quote(text: &str) -> String {
    format!("'{}'", text.replace('\'', "'\\''"))
}

fn write_file(path: &Path, value: &Value) -> Result<(), Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(acp_error)?;
    }
    if fs::symlink_metadata(path).is_ok() {
        fs::remove_file(path).map_err(acp_error)?;
    }
    fs::write(path, serde_json::to_vec_pretty(value).map_err(acp_error)?).map_err(acp_error)?;
    chmod(path, 0o600).map_err(acp_error)
}

/// Merge the base configuration (read only) and write the result into the overlay.
fn write_merged(
    base_dir: &Path,
    rel: &str,
    target: &Path,
    merge: impl FnOnce(Option<Value>) -> Value,
) -> Result<(), Error> {
    let existing = fs::read(base_dir.join(rel))
        .ok()
        .and_then(|bytes| serde_json::from_slice(&bytes).ok());
    write_file(target, &merge(existing))
}

/// One handler as the target's configuration spells it.
fn handler(
    spec: &HookSpec,
    endpoint: &HookEndpoint,
    hook_exe: &Path,
    endpoint_path: &Path,
    secs: u32,
) -> Value {
    match spec.transport {
        HookTransport::Command => json!({
            "type": "command",
            // The endpoint travels on argv, never the bearer: a cleared environment
            // still finds it, and process listings show no secret.
            "command": format!(
                "{} acpx hook --endpoint {}",
                shell_quote(&hook_exe.to_string_lossy()),
                shell_quote(&endpoint_path.to_string_lossy())
            ),
            "timeout": secs,
        }),
        HookTransport::Http => json!({
            "type": "http",
            "url": endpoint.url,
            "headers": {"Authorization": format!("Bearer {}", endpoint.token)},
            "timeout": secs,
        }),
    }
}

/// A handler with this binding's timeout.
fn bound_handler(
    spec: &HookSpec,
    endpoint: &HookEndpoint,
    hook_exe: &Path,
    endpoint_path: &Path,
    binding: &HookBinding,
) -> Value {
    handler(
        spec,
        endpoint,
        hook_exe,
        endpoint_path,
        binding.timeout_secs.unwrap_or(60),
    )
}

/// Only named groups allow direct handlers outside tool events.
fn binding_entry(
    spec: &HookSpec,
    endpoint: &HookEndpoint,
    hook_exe: &Path,
    endpoint_path: &Path,
    binding: &HookBinding,
) -> Value {
    let handler = bound_handler(spec, endpoint, hook_exe, endpoint_path, binding);
    if spec.format == HookConfigFormat::NamedEventGroups
        && !matches!(
            binding.kind,
            HookEventKind::ToolBefore | HookEventKind::ToolAfter
        )
    {
        return json!([handler]);
    }
    let mut rule = json!({"hooks":[handler]});
    if let Some(matcher) = &binding.matcher {
        rule["matcher"] = json!(matcher);
    }
    json!([rule])
}

/// Append to an event's existing list, keeping every earlier entry.
fn append(events: &mut Map<String, Value>, event: &str, additions: Value) {
    match events.get_mut(event) {
        Some(Value::Array(items)) => {
            if let Value::Array(additions) = additions {
                items.extend(additions);
            } else {
                items.push(additions);
            }
        }
        _ => {
            events.insert(event.to_string(), additions);
        }
    }
}

/// `{"roger-acpx": {"<event>": [handler | {"matcher", "hooks": [handler]}]}}`, merged over an existing object.
fn named_event_groups(
    existing: Option<Value>,
    spec: &HookSpec,
    endpoint: &HookEndpoint,
    hook_exe: &Path,
    endpoint_path: &Path,
) -> Value {
    let mut root = existing
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let groups = root.as_object_mut().expect("object");
    let group = groups
        .entry("roger-acpx".to_string())
        .or_insert_with(|| json!({}));
    if !group.is_object() {
        *group = json!({});
    }
    let events = group.as_object_mut().expect("object");
    for binding in &spec.events {
        append(
            events,
            &binding.wire_event,
            binding_entry(spec, endpoint, hook_exe, endpoint_path, binding),
        );
    }
    root
}

/// `{"hooks": {"<event>": [..]}}` merged into an existing settings object.
fn merged_nested_hooks_map(
    existing: Option<Value>,
    spec: &HookSpec,
    endpoint: &HookEndpoint,
    hook_exe: &Path,
    endpoint_path: &Path,
) -> Value {
    let mut root = existing
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let object = root.as_object_mut().expect("object");
    let mut events = object
        .remove("hooks")
        .filter(Value::is_object)
        .map(|hooks| hooks.as_object().expect("object").clone())
        .unwrap_or_default();
    for binding in &spec.events {
        append(
            &mut events,
            &binding.wire_event,
            binding_entry(spec, endpoint, hook_exe, endpoint_path, binding),
        );
    }
    object.insert("hooks".into(), Value::Object(events));
    root
}

/// Settings file with the managed hooks document referenced by absolute path.
fn settings_with_managed_path(existing: Option<Value>, managed_path: &str) -> Value {
    let mut settings = existing
        .filter(Value::is_object)
        .unwrap_or_else(|| json!({}));
    let object = settings.as_object_mut().expect("object");
    object.insert("managed_hooks_path".into(), json!(managed_path));
    object
        .entry("schema_version".to_string())
        .or_insert(json!(1));
    settings
}

/// `[[hooks]]` array tables appended to the existing text, each with only the four keys.
fn toml_rules_array(
    existing: &str,
    spec: &HookSpec,
    endpoint: &HookEndpoint,
    hook_exe: &Path,
    endpoint_path: &Path,
) -> String {
    let mut out = existing.trim_end().to_string();
    for binding in &spec.events {
        let handler = bound_handler(spec, endpoint, hook_exe, endpoint_path, binding);
        out.push_str(if out.is_empty() { "" } else { "\n\n" });
        out.push_str("[[hooks]]\n");
        out.push_str(&format!("event = {}\n", toml_string(&binding.wire_event)));
        if let Some(matcher) = &binding.matcher {
            out.push_str(&format!("matcher = {}\n", toml_string(matcher)));
        }
        out.push_str(&format!(
            "command = {}\n",
            toml_string(handler["command"].as_str().unwrap_or_default())
        ));
        out.push_str(&format!(
            "timeout = {}\n",
            handler["timeout"].as_u64().unwrap_or(60)
        ));
    }
    out
}

fn toml_string(text: &str) -> String {
    serde_json::to_string(text).expect("string")
}

fn write_text(path: &Path, text: &str) -> Result<(), Error> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).map_err(acp_error)?;
    }
    if fs::symlink_metadata(path).is_ok() {
        fs::remove_file(path).map_err(acp_error)?;
    }
    fs::write(path, text).map_err(acp_error)?;
    chmod(path, 0o600).map_err(acp_error)
}

/// A tool call first seen by a hook, awaiting a bridge request to link to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PendingHookCall {
    pub tool_call_id: String,
    pub tool_name: String,
    pub tool_input: Option<Value>,
    pub recorded: std::time::Instant,
}

/// Last-seen tool calls with a bounded lifetime; shared with the HTTP-MCP bridge.
#[derive(Debug, Clone, Default)]
pub struct PendingHookCalls {
    calls: std::sync::Arc<std::sync::Mutex<VecDeque<HookLink>>>,
}

#[derive(Debug)]
struct HookLink {
    call: PendingHookCall,
    session: Option<String>,
    stamped: bool,
}

impl PendingHookCalls {
    const TTL: std::time::Duration = std::time::Duration::from_secs(30);

    fn lock(&self) -> std::sync::MutexGuard<'_, VecDeque<HookLink>> {
        let mut calls = self.calls.lock().unwrap_or_else(|error| error.into_inner());
        let now = std::time::Instant::now();
        calls.retain(|entry| now.duration_since(entry.call.recorded) < Self::TTL);
        calls
    }

    pub fn record(&self, call: PendingHookCall) {
        self.record_for(None, call);
    }

    fn record_for(&self, session: Option<String>, call: PendingHookCall) {
        self.lock().push_back(HookLink {
            call,
            session,
            stamped: false,
        });
    }

    fn finished(&self, sid: Option<&str>, id: &str) {
        self.lock()
            .retain(|entry| entry.call.tool_call_id != id || entry.session.as_deref() != sid);
    }

    fn unique(calls: &VecDeque<HookLink>, matches: impl Fn(&HookLink) -> bool) -> Option<usize> {
        let mut hits = calls.iter().enumerate().filter(|(_, entry)| matches(entry));
        let (index, _) = hits.next()?;
        hits.next().is_none().then_some(index)
    }

    fn unstamped(
        calls: &VecDeque<HookLink>,
        ids: Option<&[&str]>,
        tool: &str,
        args: &Value,
    ) -> Option<usize> {
        let wanted = name_keys(tool);
        Self::unique(calls, |entry| {
            !entry.stamped
                && ids.is_none_or(|ids| ids.contains(&entry.call.tool_call_id.as_str()))
                && !call_keys(&entry.call).is_disjoint(&wanted)
                && arguments_match(entry.call.tool_input.as_ref(), args)
        })
    }

    /// Consume at most one pending call; keep its binding until the SDK relays it.
    pub fn take_unambiguous(&self, tool_name: &str, args: &Value) -> Option<String> {
        let mut calls = self.lock();
        let index = Self::unstamped(&calls, None, tool_name, args)?;
        let mut entry = calls.remove(index)?;
        let id = entry.call.tool_call_id.clone();
        if entry.session.is_some() {
            entry.stamped = true;
            entry.call.tool_name = tool_name.to_owned();
            entry.call.tool_input = Some(args.clone());
            calls.push_back(entry);
        }
        Some(id)
    }

    // The SDK's reverse request has a server id but no session id. Recover it
    // once from the same authenticated call, not from caller-supplied metadata.
    pub(super) fn take_session(&self, id: &str, tool: &str, args: &Value) -> Option<String> {
        let mut calls = self.lock();
        let index = Self::unique(&calls, |entry| {
            entry.stamped
                && entry.call.tool_call_id == id
                && entry.call.tool_name == tool
                && entry.call.tool_input.as_ref() == Some(args)
        })?;
        calls.remove(index)?.session
    }

    // Requests carrying their own call ID bypass bridge stamping.
    pub(super) fn take_unstamped_session(
        &self,
        id: &str,
        tool: &str,
        args: &Value,
    ) -> Option<String> {
        let mut calls = self.lock();
        let index = Self::unstamped(&calls, Some(&[id]), tool, args)?;
        calls.remove(index)?.session
    }

    // The hook may have used the report ID rather than the request's alias.
    // Keep conflicting records for their actual owners.
    pub(super) fn retire_matching(
        &self,
        sid: &str,
        ids: &[&str],
        tool: &str,
        args: &Value,
    ) -> bool {
        let mut calls = self.lock();
        let Some(index) = Self::unstamped(&calls, Some(ids), tool, args) else {
            return true;
        };
        if calls[index]
            .session
            .as_deref()
            .is_some_and(|owner| owner != sid)
        {
            return false;
        }
        calls.remove(index);
        true
    }

    pub fn len(&self) -> usize {
        self.lock().iter().filter(|entry| !entry.stamped).count()
    }
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

/// Every spelling a recorded call may be addressed by: its tool name and the
/// inner tool name of a wrapper input.
fn call_keys(call: &PendingHookCall) -> std::collections::BTreeSet<String> {
    let mut keys = name_keys(&call.tool_name);
    if let Some(input) = call.tool_input.as_ref().and_then(inner_arguments_raw) {
        for key in ["ToolName", "toolName", "tool_name", "name"] {
            if let Some(name) = input.get(key).and_then(Value::as_str) {
                keys.extend(name_keys(name));
            }
        }
    }
    keys
}

const ARGUMENT_KEYS: [&str; 5] = ["Arguments", "arguments", "tool_input", "input", "args"];

/// The wrapper object itself, when the input is one.
fn inner_arguments_raw(value: &Value) -> Option<&Map<String, Value>> {
    value
        .as_object()
        .filter(|object| ARGUMENT_KEYS.iter().any(|key| object.contains_key(*key)))
}

/// Every spelling a tool name may be addressed by: the bare name and the suffix
/// after the last `__`, `/`, `:` or `_` of a qualified name.
fn name_keys(name: &str) -> std::collections::BTreeSet<String> {
    let mut keys = std::collections::BTreeSet::from([name.to_string()]);
    for separator in ["__", "/", ":", "_"] {
        if let Some((_, suffix)) = name.rsplit_once(separator) {
            keys.insert(suffix.to_string());
        }
    }
    keys
}

/// The inner arguments of a wrapper call, when the value is one.
fn inner_arguments(value: &Value) -> Option<&Value> {
    value.as_object().and_then(|object| {
        ARGUMENT_KEYS
            .iter()
            .find_map(|key| object.get(*key))
            .filter(|inner| inner.is_object() || inner.is_array())
    })
}

/// Structural argument equality: a call recorded without input matches any
/// request; otherwise the two compare directly or through their wrapper arguments.
fn arguments_match(pending: Option<&Value>, args: &Value) -> bool {
    let Some(pending) = pending else { return true };
    if pending == args {
        return true;
    }
    match (inner_arguments(pending), inner_arguments(args)) {
        (Some(p), Some(a)) => p == a,
        (Some(p), None) => p == args,
        (None, Some(a)) => pending == a,
        (None, None) => false,
    }
}

/// Maximum accepted event body.
pub const HOOK_BODY_LIMIT: usize = 2 << 20;
/// Maximum wait for a synchronous hook outcome.
pub const HOOK_REPLY_WAIT: std::time::Duration = std::time::Duration::from_millis(50);

/// A normalized event, independent of the target's field spelling.
#[derive(Debug, Clone, PartialEq)]
pub enum HookEvent {
    SessionStart {
        session_id: Option<String>,
    },
    ToolBefore {
        session_id: Option<String>,
        tool_call_id: Option<String>,
        tool_name: Option<String>,
        tool_input: Option<Value>,
    },
    ToolAfter {
        session_id: Option<String>,
        tool_call_id: Option<String>,
        tool_name: Option<String>,
        error: Option<String>,
    },
    Subagent {
        parent_session_id: Option<String>,
        child_session_id: Option<String>,
        title: Option<String>,
        description: Option<String>,
        active: bool,
        stop_reason: Option<String>,
    },
    Compaction {
        session_id: Option<String>,
        active: bool,
        summary: Option<String>,
        error: Option<String>,
        used: Option<u64>,
        size: Option<u64>,
    },
    Notice {
        session_id: Option<String>,
        severity: String,
        title: String,
        description: Option<String>,
    },
    Usage {
        session_id: Option<String>,
        input_tokens: Option<u64>,
        output_tokens: Option<u64>,
        total_tokens: Option<u64>,
        cached_read_tokens: Option<u64>,
        cached_write_tokens: Option<u64>,
        thought_tokens: Option<u64>,
        used: Option<u64>,
        size: Option<u64>,
    },
}

impl HookEvent {
    pub(super) fn session(&self) -> Option<&str> {
        match self {
            Self::Subagent {
                parent_session_id, ..
            } => parent_session_id.as_deref(),
            Self::SessionStart { session_id }
            | Self::ToolBefore { session_id, .. }
            | Self::ToolAfter { session_id, .. }
            | Self::Compaction { session_id, .. }
            | Self::Notice { session_id, .. }
            | Self::Usage { session_id, .. } => session_id.as_deref(),
        }
    }

    /// The event kind a binding declared for this payload.
    pub fn kind(&self) -> HookEventKind {
        match self {
            Self::SessionStart { .. } => HookEventKind::SessionStart,
            Self::ToolBefore { .. } => HookEventKind::ToolBefore,
            Self::ToolAfter { .. } => HookEventKind::ToolAfter,
            Self::Subagent { active: true, .. } => HookEventKind::SubagentBegin,
            Self::Subagent { active: false, .. } => HookEventKind::SubagentFinish,
            Self::Compaction { active: true, .. } => HookEventKind::CompactionBegin,
            Self::Compaction { active: false, .. } => HookEventKind::CompactionFinish,
            Self::Notice { .. } => HookEventKind::Notice,
            Self::Usage { .. } => HookEventKind::WorkComplete,
        }
    }
}

/// Context uses the configured reply style; decisions are complete JSON objects.
#[derive(Debug, Clone, PartialEq)]
pub enum HookOutcome {
    None,
    InjectContext(String),
    Decision(Value),
}

/// Only start and tool events wait for a response.
pub struct HookRequest {
    pub event: HookEvent,
    pub reply: Option<oneshot::Sender<HookOutcome>>,
}

/// First present string among the aliases, with dotted paths reaching into objects.
fn text(payload: &Value, aliases: &[&str]) -> Option<String> {
    aliases.iter().find_map(|alias| {
        let mut current = payload;
        for key in alias.split('.') {
            current = current.get(key)?;
        }
        current
            .as_str()
            .map(str::to_owned)
            .or_else(|| current.as_u64().map(|n| n.to_string()))
    })
}

fn value<'a>(payload: &'a Value, aliases: &[&str]) -> Option<&'a Value> {
    aliases.iter().find_map(|alias| {
        let mut current = payload;
        for key in alias.split('.') {
            current = current.get(key)?;
        }
        (!current.is_null()).then_some(current)
    })
}

/// Token accounting from any of the common spellings.
#[derive(Default)]
struct Usage {
    input: Option<u64>,
    output: Option<u64>,
    total: Option<u64>,
    cached_read: Option<u64>,
    cached_write: Option<u64>,
    thought: Option<u64>,
    used: Option<u64>,
    size: Option<u64>,
}

fn usage_of(payload: &Value) -> Option<Usage> {
    let source = value(payload, &["usage", "token_usage", "tokenUsage"]).unwrap_or(payload);
    let count = |keys: &[&str]| {
        keys.iter()
            .find_map(|key| source.get(*key).and_then(Value::as_u64))
    };
    let usage = Usage {
        input: count(&[
            "input_tokens",
            "inputTokens",
            "prompt_tokens",
            "promptTokens",
        ]),
        output: count(&[
            "output_tokens",
            "outputTokens",
            "completion_tokens",
            "completionTokens",
        ]),
        total: count(&["total_tokens", "totalTokens"]),
        cached_read: count(&[
            "cached_read_tokens",
            "cachedReadTokens",
            "cache_read_input_tokens",
        ]),
        cached_write: count(&[
            "cached_write_tokens",
            "cachedWriteTokens",
            "cache_creation_input_tokens",
        ]),
        thought: count(&["thought_tokens", "reasoning_tokens", "reasoningTokens"]),
        used: count(&["used"]),
        size: count(&["size"]),
    };
    let used = usage.used.or_else(|| {
        text(
            payload,
            &[
                "context_tokens",
                "contextTokens",
                "tokenCount",
                "estimatedTokenCount",
            ],
        )
        .and_then(|t| t.parse().ok())
    });
    let size = usage.size.or_else(|| {
        text(payload, &["context_window_size", "contextWindowSize"]).and_then(|t| t.parse().ok())
    });
    let present = usage.input.is_some()
        || usage.output.is_some()
        || usage.total.is_some()
        || used.is_some()
        || size.is_some();
    present.then_some(Usage {
        used,
        size,
        ..usage
    })
}

/// Normalize a payload against the spec; `None` when its event is not bound.
fn bound_event<'a>(spec: &'a HookSpec, payload: &Value) -> Option<(&'a HookBinding, HookEvent)> {
    let binding = ["hookEventName", "hook_event_name", "event"]
        .into_iter()
        .filter_map(|key| payload.get(key)?.as_str())
        .find_map(|name| spec.binding(name))?;
    Some((binding, normalize_event(binding, payload)))
}

fn normalize_event(binding: &HookBinding, payload: &Value) -> HookEvent {
    let session_id = text(
        payload,
        &[
            "sessionId",
            "session_id",
            "conversationId",
            "conversation_id",
        ],
    );
    let parent_session_id = [
        "parentConversationId",
        "parent_conversation_id",
        "rootConversationId",
        "root_conversation_id",
    ]
    .into_iter()
    .filter_map(|key| text(payload, &[key]))
    .find(|parent| !parent.is_empty() && Some(parent) != session_id.as_ref());
    let stop_reason = || {
        text(
            payload,
            &[
                "stopReason",
                "stop_reason",
                "terminationReason",
                "termination_reason",
            ],
        )
    };
    if parent_session_id.is_some()
        && matches!(
            binding.kind,
            HookEventKind::SessionStart | HookEventKind::WorkComplete
        )
    {
        let active = binding.kind == HookEventKind::SessionStart;
        return HookEvent::Subagent {
            parent_session_id,
            child_session_id: session_id,
            title: text(
                payload,
                &[
                    "title",
                    "name",
                    "agent_name",
                    "agentName",
                    "subagent_type",
                    "agent_type",
                ],
            ),
            description: text(
                payload,
                &["description", "task", "lastUserInput", "last_user_input"],
            ),
            active,
            stop_reason: if active { None } else { stop_reason() },
        };
    }
    let error = text(payload, &["error"]);
    let call = value(payload, &["toolCall", "tool_call"]);
    let tool_call_id = text(
        payload,
        &[
            "toolCallId",
            "tool_use_id",
            "toolUseId",
            "toolCall.toolCallId",
            "toolCall.toolUseId",
            "toolCall.id",
            "tool_call.id",
        ],
    )
    .filter(|_| {
        call.is_some()
            || payload.get("toolCallId").is_some()
            || payload.get("tool_use_id").is_some()
            || payload.get("toolUseId").is_some()
    });
    let tool_name = text(
        payload,
        &[
            "toolCall.name",
            "toolCall.toolName",
            "tool_call.name",
            "tool_name",
            "toolName",
        ],
    );
    let tool_input = value(
        payload,
        &[
            "toolCall.args",
            "toolCall.arguments",
            "toolCall.input",
            "tool_input",
            "toolInput",
        ],
    )
    .cloned();
    match binding.kind {
        HookEventKind::SessionStart => HookEvent::SessionStart { session_id },
        HookEventKind::ToolBefore => HookEvent::ToolBefore {
            session_id,
            tool_call_id,
            tool_name,
            tool_input,
        },
        HookEventKind::ToolAfter => HookEvent::ToolAfter {
            session_id,
            tool_call_id,
            tool_name,
            error,
        },
        HookEventKind::SubagentBegin | HookEventKind::SubagentFinish => HookEvent::Subagent {
            parent_session_id: parent_session_id.or_else(|| session_id.clone()),
            child_session_id: text(
                payload,
                &[
                    "child_session_id",
                    "childSessionId",
                    "subagent_id",
                    "subagentId",
                    "agent_id",
                    "agentId",
                ],
            ),
            title: text(payload, &["title", "name"]),
            description: text(payload, &["description"]),
            active: binding.kind == HookEventKind::SubagentBegin,
            stop_reason: stop_reason(),
        },
        HookEventKind::CompactionBegin | HookEventKind::CompactionFinish => {
            let usage = usage_of(payload);
            HookEvent::Compaction {
                session_id,
                active: binding.kind == HookEventKind::CompactionBegin,
                summary: text(payload, &["summary"]),
                error,
                used: usage.as_ref().and_then(|u| u.used),
                size: usage.as_ref().and_then(|u| u.size),
            }
        }
        HookEventKind::Notice => HookEvent::Notice {
            session_id,
            severity: text(payload, &["severity", "level"]).unwrap_or_else(|| "info".into()),
            title: text(payload, &["title", "message"]).unwrap_or_default(),
            description: text(payload, &["description"]),
        },
        HookEventKind::WorkComplete => {
            let usage = usage_of(payload).unwrap_or_default();
            HookEvent::Usage {
                session_id,
                input_tokens: usage.input,
                output_tokens: usage.output,
                total_tokens: usage.total,
                cached_read_tokens: usage.cached_read,
                cached_write_tokens: usage.cached_write,
                thought_tokens: usage.thought,
                used: usage.used,
                size: usage.size,
            }
        }
    }
}

/// The reply body for an optional injected text, in the target's accepted shape.
/// No text always answers `{}`: closed schemas reject unknown keys.
fn format_reply(style: HookReplyStyle, wire_event: &str, text: Option<&str>) -> Value {
    let Some(text) = text else { return json!({}) };
    match style {
        HookReplyStyle::Empty => json!({}),
        HookReplyStyle::InjectSystemSteps => {
            json!({"injectSteps": [{"systemMessage": {"systemMessage": text}}]})
        }
        HookReplyStyle::AdditionalContext => json!({"additional_context": text}),
        HookReplyStyle::NestedAdditionalContext => {
            json!({"hookSpecificOutput": {"hookEventName":wire_event, "additionalContext": text}})
        }
    }
}

/// The loopback address of an `http://` URL, when it is one.
pub fn loopback_address(url: &str) -> Option<std::net::SocketAddr> {
    let uri: hyper::http::Uri = url.parse().ok()?;
    if uri.scheme_str() != Some("http") {
        return None;
    }
    let authority = uri.authority()?.as_str();
    let addr: std::net::SocketAddr = authority
        .rsplit_once(':')
        .and_then(|(host, port)| {
            Some((
                host.trim_start_matches('[').trim_end_matches(']'),
                port.parse().ok()?,
            ))
        })
        .and_then(|(host, port)| {
            host.parse::<std::net::IpAddr>()
                .ok()
                .map(|ip| std::net::SocketAddr::new(ip, port))
        })?;
    addr.ip().is_loopback().then_some(addr)
}

/// A running sideband listener; the task stops when the server is dropped.
pub struct HookServer {
    pub url: String,
    task: tokio::task::JoinHandle<()>,
}

#[derive(Clone)]
struct HookState {
    spec: Arc<HookSpec>,
    token: String,
    pending: PendingHookCalls,
    sender: mpsc::UnboundedSender<HookRequest>,
}

impl HookServer {
    /// Bind a private listener on an ephemeral loopback port.
    pub async fn bind(
        spec: &HookSpec,
    ) -> Result<
        (
            Self,
            HookEndpoint,
            PendingHookCalls,
            mpsc::UnboundedReceiver<HookRequest>,
        ),
        Error,
    > {
        spec.validate().map_err(|_| Error::invalid_params())?;
        let mut secret = [0u8; 32];
        roger::fill_os_random(&mut secret).map_err(acp_error)?;
        let token = roger::hex_encode(&secret);
        let listener = TcpListener::bind("127.0.0.1:0").await.map_err(acp_error)?;
        let url = format!(
            "http://127.0.0.1:{}/hook",
            listener.local_addr().map_err(acp_error)?.port()
        );
        let (sender, receiver) = mpsc::unbounded_channel();
        let pending = PendingHookCalls::default();
        let state = HookState {
            spec: Arc::new(spec.clone()),
            token: token.clone(),
            pending: pending.clone(),
            sender,
        };
        let app = Router::new()
            .route("/hook", post(handle_hook))
            .with_state(state);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok((
            Self {
                url: url.clone(),
                task,
            },
            HookEndpoint { url, token },
            pending,
            receiver,
        ))
    }
}

impl Drop for HookServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// C-31: loopback only, no browser origin, bearer required, bounded body.
async fn handle_hook(State(state): State<HookState>, request: Request) -> Response {
    let headers = request.headers();
    if headers.contains_key(axum::http::header::ORIGIN) {
        return StatusCode::FORBIDDEN.into_response();
    }
    // An absent Host is not a foreign host; a present one must name the loopback interface.
    let foreign_host = headers
        .get(axum::http::header::HOST)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|host| {
            let name = host
                .rsplit_once(':')
                .map(|(name, _)| name)
                .unwrap_or(host)
                .trim_start_matches('[')
                .trim_end_matches(']');
            name != "127.0.0.1" && name != "::1"
        });
    if foreign_host {
        return StatusCode::FORBIDDEN.into_response();
    }
    let bearer = format!("Bearer {}", state.token);
    let authorized = headers
        .get(axum::http::header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| {
            value.len() == bearer.len()
                && value
                    .bytes()
                    .zip(bearer.bytes())
                    .fold(0u8, |diff, (a, b)| diff | (a ^ b))
                    == 0
        });
    if !authorized {
        return StatusCode::UNAUTHORIZED.into_response();
    }
    let (_, body) = request.into_parts();
    let bytes = match to_bytes(body, HOOK_BODY_LIMIT).await {
        Ok(bytes) => bytes,
        Err(_) => return StatusCode::PAYLOAD_TOO_LARGE.into_response(),
    };
    let Ok(payload) = serde_json::from_slice::<Value>(&bytes) else {
        return Json(json!({})).into_response();
    };
    let Some((binding, event)) = bound_event(&state.spec, &payload) else {
        return Json(json!({})).into_response();
    };
    match &event {
        HookEvent::ToolBefore {
            tool_call_id: Some(id),
            tool_name: Some(name),
            tool_input,
            ..
        } => state.pending.record_for(
            event.session().map(str::to_owned),
            PendingHookCall {
                tool_call_id: id.clone(),
                tool_name: name.clone(),
                tool_input: tool_input.clone(),
                recorded: std::time::Instant::now(),
            },
        ),
        HookEvent::ToolAfter {
            tool_call_id: Some(id),
            ..
        } => state.pending.finished(event.session(), id),
        _ => {}
    }
    if !matches!(
        event,
        HookEvent::SessionStart { .. } | HookEvent::ToolBefore { .. } | HookEvent::ToolAfter { .. }
    ) {
        let _ = state.sender.send(HookRequest { event, reply: None });
        return Json(json!({})).into_response();
    }

    let (reply, inbox) = oneshot::channel();
    let _ = state.sender.send(HookRequest {
        event,
        reply: Some(reply),
    });
    let body = match timeout(HOOK_REPLY_WAIT, inbox).await {
        Ok(Ok(HookOutcome::InjectContext(text))) => {
            format_reply(state.spec.reply_style, &binding.wire_event, Some(&text))
        }
        Ok(Ok(HookOutcome::Decision(value))) if value.is_object() => value,
        _ => json!({}),
    };
    Json(body).into_response()
}

/// Post one event to the sideband and return the JSON reply body.
pub async fn post_hook(
    endpoint: &HookEndpoint,
    payload: &Value,
    limit: std::time::Duration,
) -> Result<Value, String> {
    let addr = loopback_address(&endpoint.url).ok_or("hook endpoint is not a loopback http URL")?;
    let stream = match timeout(limit, TcpStream::connect(addr)).await {
        Ok(Ok(stream)) => stream,
        Ok(Err(e)) => return Err(e.to_string()),
        Err(_) => return Err("hook connect timed out".into()),
    };
    let (mut sender, connection) = http1::handshake(TokioIo::new(stream))
        .await
        .map_err(|e| e.to_string())?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    let request = hyper::Request::builder()
        .method(Method::POST)
        .uri("/hook")
        .header(header::AUTHORIZATION, format!("Bearer {}", endpoint.token))
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::HOST, format!("127.0.0.1:{}", addr.port()))
        .body(Body::from(payload.to_string()))
        .map_err(|e| e.to_string())?;
    let response = match timeout(limit, sender.send_request(request)).await {
        Ok(Ok(response)) => response,
        Ok(Err(e)) => return Err(e.to_string()),
        Err(_) => return Err("hook request timed out".into()),
    };
    let status = response.status();
    let body = to_bytes(Body::new(response.into_body()), HOOK_BODY_LIMIT)
        .await
        .map_err(|e| e.to_string())?;
    if !status.is_success() {
        return Err(format!("hook endpoint answered {status}"));
    }
    serde_json::from_slice(&body).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract_event(spec: &HookSpec, payload: &Value) -> Option<HookEvent> {
        bound_event(spec, payload).map(|(_, event)| event)
    }

    fn spec(format: HookConfigFormat, transport: HookTransport) -> HookSpec {
        HookSpec {
            transport,
            format,
            overlay: OverlaySpec {
                env_key: "APP_HOME".into(),
                base_dir: "/opt/app".into(),
                preserve_subdirs: vec![".state".into()],
                config_rel_path: "cfg/settings.json".into(),
                managed_rel_path: Some("cfg/managed-hooks.json".into()),
                staged_files: vec![],
                session_files: vec![],
            },
            extra_args: vec!["--extra".into()],
            events: vec![
                HookBinding {
                    wire_event: "Start".into(),
                    kind: HookEventKind::SessionStart,
                    matcher: None,
                    timeout_secs: Some(5),
                },
                HookBinding {
                    wire_event: "PreToolUse".into(),
                    kind: HookEventKind::ToolBefore,
                    matcher: Some("Read".into()),
                    timeout_secs: None,
                },
                HookBinding {
                    wire_event: "PostToolUse".into(),
                    kind: HookEventKind::ToolAfter,
                    matcher: None,
                    timeout_secs: None,
                },
            ],
            reply_style: HookReplyStyle::NestedAdditionalContext,
            deny_policy: None,
        }
    }

    fn endpoint() -> HookEndpoint {
        HookEndpoint {
            url: "http://127.0.0.1:9/hook".into(),
            token: "a".repeat(64),
        }
    }

    #[test]
    fn home_overlay_and_nested_preserved_dirs_stay_local() {
        let base = tempfile::tempdir().unwrap();
        let root = base.path();
        std::fs::create_dir(root.join("settings")).unwrap();
        let mut spec = spec(HookConfigFormat::NamedEventGroups, HookTransport::Command);
        spec.overlay.base_dir = root.to_string_lossy().into_owned();
        spec.overlay.preserve_subdirs = vec!["settings/nested".into()];
        let mount = HookMount::stage(&spec, &endpoint(), Path::new("/bin/tool")).unwrap();
        assert!(Path::new(&mount.env().1).join("settings/nested").is_dir());
        assert!(!root.join("settings/nested").exists());
        assert_eq!(
            expand_home("~"),
            PathBuf::from(std::env::var_os("HOME").unwrap())
        );
        spec.overlay.preserve_subdirs = vec!["../outside".into()];
        assert!(spec.validate().is_err());
    }

    fn staged(rel_path: &str, content: &str) -> StagedFile {
        StagedFile {
            rel_path: rel_path.into(),
            content: content.into(),
            mode: None,
        }
    }

    #[cfg(unix)]
    fn mode_of(path: &Path) -> u32 {
        use std::os::unix::fs::PermissionsExt;
        fs::metadata(path).unwrap().permissions().mode() & 0o777
    }

    #[cfg(unix)]
    #[test]
    fn staged_files_never_write_through_links_into_the_base_tree() {
        let temp = tempfile::tempdir().unwrap();
        let base = base(temp.path());
        // A linked destination: one regular file and one link leaving the base tree.
        fs::write(base.join("cfg/notes.txt"), "old notes").unwrap();
        let outside = temp.path().join("outside.txt");
        fs::write(&outside, "untouched").unwrap();
        symlink(&outside, &base.join("cfg/escape.txt")).unwrap();
        let mut spec = spec(HookConfigFormat::NestedHooksMap, HookTransport::Command);
        spec.overlay.base_dir = base.to_string_lossy().into_owned();
        spec.overlay.staged_files = vec![
            staged("cfg/agents/one.md", "# one"),
            staged("cfg/agents/nested/two.md", "# two"),
            staged("cfg/notes.txt", "new notes"),
            staged("cfg/escape.txt", "replaced"),
            StagedFile {
                mode: Some(0o640),
                ..staged("cfg/shared/rules.toml", "[shared]\n")
            },
            staged("top-level.txt", "flat"),
        ];
        spec.extra_args = vec!["--home={overlay}/.work".into(), "{overlay}".into()];
        let mount = HookMount::stage(&spec, &endpoint(), Path::new("/bin/tool")).unwrap();
        let overlay = PathBuf::from(mount.env().1);
        for (rel, text) in [
            ("cfg/agents/one.md", "# one"),
            ("cfg/agents/nested/two.md", "# two"),
            ("cfg/notes.txt", "new notes"),
            ("cfg/escape.txt", "replaced"),
            ("cfg/shared/rules.toml", "[shared]\n"),
            ("top-level.txt", "flat"),
        ] {
            assert_eq!(
                fs::read_to_string(overlay.join(rel)).unwrap(),
                text,
                "{rel}"
            );
            assert!(
                !fs::symlink_metadata(overlay.join(rel))
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
        }
        // Every ancestor of a staged file is a real overlay directory.
        for dir in ["cfg", "cfg/agents", "cfg/agents/nested", "cfg/shared"] {
            assert!(
                fs::symlink_metadata(overlay.join(dir))
                    .unwrap()
                    .file_type()
                    .is_dir(),
                "{dir}"
            );
        }
        // Untouched siblings of a replaced link stay links to the live entries.
        assert!(
            fs::symlink_metadata(overlay.join("cfg/rules.toml"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        // The base tree and the link target are unchanged.
        assert_eq!(
            fs::read_to_string(base.join("cfg/notes.txt")).unwrap(),
            "old notes"
        );
        assert_eq!(fs::read_to_string(&outside).unwrap(), "untouched");
        assert!(
            fs::symlink_metadata(base.join("cfg/escape.txt"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        for absent in [
            "cfg/agents",
            "cfg/agents/one.md",
            "cfg/agents/nested/two.md",
            "cfg/shared",
            "top-level.txt",
        ] {
            assert!(!base.join(absent).exists(), "base grew {absent}");
        }
        assert_eq!(
            fs::read_to_string(base.join("cfg/settings.json")).unwrap(),
            "{\"hooks\":{\"Start\":[\"keep\"]},\"untouched\":1}"
        );
        // The hooks document still lands beside the staged files.
        let config: Value =
            serde_json::from_slice(&fs::read(overlay.join("cfg/settings.json")).unwrap()).unwrap();
        assert!(config["hooks"]["Start"].is_array());
        #[cfg(unix)]
        {
            assert_eq!(mode_of(&overlay.join("cfg/agents/one.md")), 0o600);
            assert_eq!(mode_of(&overlay.join("cfg/escape.txt")), 0o600);
            assert_eq!(mode_of(&overlay.join("cfg/shared/rules.toml")), 0o640);
        }
        // `{overlay}` in an argument becomes the overlay's absolute path.
        let overlay_text = overlay.to_string_lossy().into_owned();
        assert_eq!(
            mount.extra_args(),
            [format!("--home={overlay_text}/.work"), overlay_text]
        );
        let dir = mount.dir.path().to_path_buf();
        drop(mount);
        assert!(!dir.exists(), "the staged directory is removed on drop");
        assert_eq!(fs::read_to_string(&outside).unwrap(), "untouched");
    }

    #[test]
    fn staged_file_validation_rejects_unsafe_and_colliding_paths() {
        let mut spec = spec(
            HookConfigFormat::SettingsManagedFile,
            HookTransport::Command,
        );
        spec.overlay.staged_files = vec![staged("cfg/agents/one.md", "")];
        assert!(spec.validate().is_ok());
        spec.overlay.staged_files[0].mode = Some(0o777);
        assert!(spec.validate().is_ok());
        let mut check = |files: &[StagedFile], needle: &str| {
            spec.overlay.staged_files = files.to_vec();
            let error = spec.validate().expect_err(&format!("accepted {files:?}"));
            assert!(error.contains(needle), "{error}");
        };
        check(&[staged("../escape.md", "")], "parent");
        check(&[staged("/etc/escape.md", "")], "relative");
        check(&[staged("", "")], "empty");
        check(&[staged("cfg/settings.json", "")], "collides");
        check(&[staged("cfg/managed-hooks.json", "")], "collides");
        check(
            &[
                staged("cfg/agents/one.md", ""),
                staged("cfg/agents/one.md", ""),
            ],
            "collides",
        );
        // Component-wise comparison catches differently spelled duplicates.
        check(
            &[
                staged("cfg/agents/one.md", ""),
                staged("./cfg//agents/one.md", ""),
            ],
            "collides",
        );
        let bad_mode = |mode| StagedFile {
            mode: Some(mode),
            ..staged("cfg/agents/one.md", "")
        };
        check(&[bad_mode(0)], "0o001");
        check(&[bad_mode(0o1000)], "0o001");
        check(&[bad_mode(0o7777)], "0o001");
        // The hooks declaration still deserializes without the new field.
        let json = serde_json::to_value(&spec).unwrap();
        assert!(json["overlay"]["staged_files"].is_array());
        let without: HookSpec = serde_json::from_value(json!({
            "transport": "command",
            "format": "nested_hooks_map",
            "overlay": {
                "env_key": "APP_HOME",
                "base_dir": "/opt/app",
                "preserve_subdirs": [],
                "config_rel_path": "settings.json"
            },
            "extra_args": [],
            "events": [{"wire_event": "Start", "kind": "session_start"}],
            "reply_style": "empty"
        }))
        .unwrap();
        assert!(without.overlay.staged_files.is_empty());
        assert_eq!(
            serde_json::to_value(&without).unwrap()["overlay"],
            json!({
                "env_key": "APP_HOME",
                "base_dir": "/opt/app",
                "preserve_subdirs": [],
                "config_rel_path": "settings.json",
                "managed_rel_path": null
            })
        );
    }

    #[test]
    fn overlay_placeholder_expands_every_occurrence() {
        let overlay = Path::new("/run/private/hooks-1/overlay");
        assert_eq!(
            expand_overlay_args(
                &[
                    "--home={overlay}/.work",
                    "{overlay}:{overlay}/.state",
                    "--name=overlay",
                    "",
                ]
                .map(String::from),
                overlay
            ),
            [
                "--home=/run/private/hooks-1/overlay/.work",
                "/run/private/hooks-1/overlay:/run/private/hooks-1/overlay/.state",
                "--name=overlay",
                "",
            ]
        );
        assert!(expand_overlay_args(&[], Path::new("unused")).is_empty());
    }

    #[test]
    fn validation_rejects_missing_or_unsafe_fields() {
        assert!(
            spec(HookConfigFormat::NestedHooksMap, HookTransport::Command)
                .validate()
                .is_ok()
        );
        assert!(
            spec(
                HookConfigFormat::SettingsManagedFile,
                HookTransport::Command
            )
            .validate()
            .is_ok()
        );
        let mut bad = spec(HookConfigFormat::NamedEventGroups, HookTransport::Command);
        bad.overlay.env_key = " ".into();
        assert!(bad.validate().unwrap_err().contains("env_key"));
        bad = spec(HookConfigFormat::NamedEventGroups, HookTransport::Command);
        bad.overlay.config_rel_path = "/etc/app.json".into();
        assert!(bad.validate().unwrap_err().contains("relative"));
        bad.overlay.config_rel_path = "cfg/../secret.json".into();
        assert!(bad.validate().unwrap_err().contains("parent"));
        bad = spec(HookConfigFormat::NamedEventGroups, HookTransport::Command);
        bad.overlay.managed_rel_path = None;
        assert!(bad.validate().is_ok());
        bad = spec(HookConfigFormat::NamedEventGroups, HookTransport::Command);
        bad.events.clear();
        assert!(bad.validate().unwrap_err().contains("event binding"));
        bad = spec(HookConfigFormat::NamedEventGroups, HookTransport::Command);
        bad.events[0].wire_event = String::new();
        assert!(bad.validate().unwrap_err().contains("wire_event"));
        bad = spec(
            HookConfigFormat::SettingsManagedFile,
            HookTransport::Command,
        );
        bad.overlay.managed_rel_path = None;
        assert!(bad.validate().unwrap_err().contains("managed_rel_path"));
        bad = spec(HookConfigFormat::NamedEventGroups, HookTransport::Http);
        assert!(bad.validate().unwrap_err().contains("nested_hooks_map"));
    }

    /// A base directory with a sibling credential directory, a preserved
    /// subdirectory holding a rotating credential folder, and an existing config.
    fn base(temp: &Path) -> PathBuf {
        let base = temp.join("home");
        fs::create_dir_all(base.join("creds")).unwrap();
        fs::write(base.join("creds/token.json"), "{\"old\":true}").unwrap();
        fs::create_dir_all(base.join(".state/id")).unwrap();
        fs::write(base.join(".state/id/session.json"), "{}").unwrap();
        fs::create_dir_all(base.join("cfg")).unwrap();
        fs::write(
            base.join("cfg/settings.json"),
            "{\"hooks\":{\"Start\":[\"keep\"]},\"untouched\":1}",
        )
        .unwrap();
        fs::write(base.join("cfg/rules.toml"), "[existing]\nvalue = 1\n").unwrap();
        base
    }

    fn stage(temp: &Path, format: HookConfigFormat) -> (HookMount, PathBuf) {
        let mut spec = spec(format, HookTransport::Command);
        spec.overlay.base_dir = base(temp).to_string_lossy().into_owned();
        spec.overlay.config_rel_path = if format == HookConfigFormat::TomlRulesArray {
            "cfg/rules.toml".into()
        } else {
            "cfg/settings.json".into()
        };
        let exe = temp.join("runner-bin");
        fs::write(&exe, "#!/bin/sh\n").unwrap();
        let mount = HookMount::stage(&spec, &endpoint(), &exe).unwrap();
        let overlay = PathBuf::from(mount.env().1);
        assert_eq!(mount.env().0, "APP_HOME");
        assert_eq!(mount.extra_args(), ["--extra"]);
        (mount, overlay)
    }

    #[test]
    fn nested_map_merges_and_siblings_stay_linked_in_place() {
        let temp = tempfile::tempdir().unwrap();
        let (mount, overlay) = stage(temp.path(), HookConfigFormat::NestedHooksMap);
        let config: Value =
            serde_json::from_slice(&fs::read(overlay.join("cfg/settings.json")).unwrap()).unwrap();
        let hooks = &config["hooks"];
        assert_eq!(config["untouched"], 1);
        assert_eq!(hooks["Start"].as_array().unwrap().len(), 2);
        assert_eq!(hooks["Start"][0], "keep");
        assert!(hooks["Start"][1].get("matcher").is_none());
        let start = &hooks["Start"][1]["hooks"][0];
        assert_eq!(start["type"], "command");
        assert_eq!(start["timeout"], 5);
        assert_eq!(hooks["PreToolUse"][0]["matcher"], "Read");
        assert_eq!(hooks["PreToolUse"][0]["hooks"][0]["timeout"], 60);
        assert_eq!(hooks["PostToolUse"][0]["hooks"][0]["timeout"], 60);
        let command = start["command"].as_str().unwrap();
        assert!(command.contains(" acpx hook --endpoint '") && command.contains("endpoint.json'"));
        assert!(
            !command.contains(&endpoint().token),
            "the bearer never reaches argv"
        );
        // The endpoint file holds the bearer and is readable only by its owner.
        let endpoint_path = overlay.parent().unwrap().join("endpoint.json");
        let stored: Value = serde_json::from_slice(&fs::read(&endpoint_path).unwrap()).unwrap();
        assert_eq!(stored["token"], endpoint().token);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&endpoint_path).unwrap().permissions().mode() & 0o777,
                0o600
            );
            assert_eq!(
                fs::metadata(overlay.parent().unwrap())
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o700
            );
        }
        // A preserved directory is real in the overlay; its children are links to the live ones.
        assert!(
            fs::symlink_metadata(overlay.join(".state"))
                .unwrap()
                .file_type()
                .is_dir()
        );
        assert!(
            fs::symlink_metadata(overlay.join(".state/id"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert!(
            fs::symlink_metadata(overlay.join("creds"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        // A rename inside a linked credential folder lands in the real folder.
        let rotated = overlay.join(".state/id/session.json");
        fs::write(overlay.join(".state/id/.new"), "{\"new\":true}").unwrap();
        fs::rename(overlay.join(".state/id/.new"), &rotated).unwrap();
        assert_eq!(
            fs::read_to_string(temp.path().join("home/.state/id/session.json")).unwrap(),
            "{\"new\":true}"
        );
        // An in-place write through a linked file reaches the real file.
        fs::write(overlay.join("creds/token.json"), "{\"rotated\":true}").unwrap();
        assert_eq!(
            fs::read_to_string(temp.path().join("home/creds/token.json")).unwrap(),
            "{\"rotated\":true}"
        );
        // The base configuration is never modified.
        assert_eq!(
            fs::read_to_string(temp.path().join("home/cfg/settings.json")).unwrap(),
            "{\"hooks\":{\"Start\":[\"keep\"]},\"untouched\":1}"
        );
        let dir = mount.dir.path().to_path_buf();
        drop(mount);
        assert!(!dir.exists(), "the staged directory is removed on drop");
    }

    #[test]
    fn json_groups_follow_the_format_for_all_event_kinds() {
        use HookConfigFormat::*;
        use HookEventKind::*;
        for format in [NamedEventGroups, NestedHooksMap, SettingsManagedFile] {
            let spec = spec(format, HookTransport::Command);
            for kind in [
                SessionStart,
                ToolBefore,
                ToolAfter,
                SubagentBegin,
                SubagentFinish,
                CompactionBegin,
                CompactionFinish,
                Notice,
                WorkComplete,
            ] {
                let binding = HookBinding {
                    kind,
                    ..spec.events[0].clone()
                };
                let entries = binding_entry(
                    &spec,
                    &endpoint(),
                    Path::new("tool"),
                    Path::new("endpoint"),
                    &binding,
                );
                let entry = &entries[0];
                assert!(entry.get("matcher").is_none());
                if format == NamedEventGroups && !matches!(kind, ToolBefore | ToolAfter) {
                    assert_eq!(entry["type"], "command");
                } else {
                    assert_eq!(entry["hooks"][0]["type"], "command");
                    assert!(entry.get("type").is_none());
                }
            }
        }
    }

    #[test]
    fn named_groups_merge_into_the_existing_object() {
        let temp = tempfile::tempdir().unwrap();
        let (_mount, overlay) = stage(temp.path(), HookConfigFormat::NamedEventGroups);
        let config: Value =
            serde_json::from_slice(&fs::read(overlay.join("cfg/settings.json")).unwrap()).unwrap();
        assert_eq!(
            config["hooks"]["Start"][0], "keep",
            "foreign top-level keys survive"
        );
        let group = &config["roger-acpx"];
        assert_eq!(group["Start"][0]["type"], "command");
        assert!(group["PreToolUse"][0]["hooks"].is_array());
        assert_eq!(group["PreToolUse"][0]["matcher"], "Read");
        assert_eq!(group["PostToolUse"][0]["hooks"][0]["type"], "command");
    }

    #[test]
    fn toml_rules_append_four_key_tables_and_settings_reference_the_managed_file() {
        let temp = tempfile::tempdir().unwrap();
        let (_mount, overlay) = stage(temp.path(), HookConfigFormat::TomlRulesArray);
        let text = fs::read_to_string(overlay.join("cfg/rules.toml")).unwrap();
        assert!(text.starts_with("[existing]\nvalue = 1"));
        assert_eq!(text.matches("[[hooks]]").count(), 3);
        for table in text.split("[[hooks]]").skip(1) {
            let keys: Vec<&str> = table
                .lines()
                .filter(|line| !line.trim().is_empty())
                .filter_map(|line| line.split('=').next())
                .map(|k| k.trim())
                .collect();
            assert!(
                keys.iter()
                    .all(|k| ["event", "matcher", "command", "timeout"].contains(k)),
                "{keys:?}"
            );
            assert!(
                keys.contains(&"event") && keys.contains(&"command") && keys.contains(&"timeout")
            );
        }
        let (_mount, overlay) = stage(temp.path(), HookConfigFormat::SettingsManagedFile);
        let settings: Value =
            serde_json::from_slice(&fs::read(overlay.join("cfg/settings.json")).unwrap()).unwrap();
        let managed = settings["managed_hooks_path"].as_str().unwrap();
        assert!(
            Path::new(managed).is_absolute()
                && Path::new(managed).ends_with("cfg/managed-hooks.json")
        );
        assert_eq!(Path::new(managed), overlay.join("cfg/managed-hooks.json"));
        assert_eq!(settings["schema_version"], 1);
        assert_eq!(settings["hooks"]["Start"][0], "keep");
        let document: Value = serde_json::from_slice(&fs::read(managed).unwrap()).unwrap();
        for event in ["Start", "PreToolUse", "PostToolUse"] {
            let group = &document["hooks"][event][0];
            assert_eq!(group["hooks"][0]["type"], "command");
            assert_eq!(group.get("matcher").is_some(), event == "PreToolUse");
        }
    }

    async fn send(url: &str, headers: &[(&str, &str)], body: Vec<u8>) -> (StatusCode, Value) {
        let addr = loopback_address(url).unwrap();
        let stream = TcpStream::connect(addr).await.unwrap();
        let (mut sender, connection) = http1::handshake(TokioIo::new(stream)).await.unwrap();
        tokio::spawn(async move {
            let _ = connection.await;
        });
        let mut request = hyper::Request::builder().method(Method::POST).uri("/hook");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let response = sender
            .send_request(request.body(Body::from(body)).unwrap())
            .await
            .unwrap();
        let status = response.status();
        let bytes = to_bytes(Body::new(response.into_body()), HOOK_BODY_LIMIT)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    #[tokio::test]
    async fn server_admits_only_loopback_bearer_requests_and_replies_in_style() {
        let spec = spec(HookConfigFormat::NestedHooksMap, HookTransport::Command);
        let (server, endpoint, pending, mut events) = HookServer::bind(&spec).await.unwrap();
        let bearer = format!("Bearer {}", endpoint.token);
        let event = json!({"hook_event_name": "PreToolUse", "toolCallId": "c1", "toolName": "srv__read", "toolInput": {"path": "a.txt"}});
        assert_eq!(
            send(
                &server.url,
                &[
                    ("authorization", bearer.as_str()),
                    ("origin", "http:// elsewhere")
                ],
                b"{}".to_vec()
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(
                &server.url,
                &[
                    ("authorization", bearer.as_str()),
                    ("host", "example.invalid")
                ],
                b"{}".to_vec()
            )
            .await
            .0,
            StatusCode::FORBIDDEN
        );
        assert_eq!(
            send(
                &server.url,
                &[("authorization", "Bearer wrong")],
                b"{}".to_vec()
            )
            .await
            .0,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            send(&server.url, &[], b"{}".to_vec()).await.0,
            StatusCode::UNAUTHORIZED
        );
        let oversized = vec![b' '; HOOK_BODY_LIMIT + 1];
        assert_eq!(
            send(
                &server.url,
                &[("authorization", bearer.as_str())],
                oversized
            )
            .await
            .0,
            StatusCode::PAYLOAD_TOO_LARGE
        );
        assert_eq!(
            send(
                &server.url,
                &[("authorization", bearer.as_str())],
                b"not json".to_vec()
            )
            .await
            .0,
            StatusCode::OK
        );
        let (status, reply) = send(
            &server.url,
            &[("authorization", bearer.as_str())],
            serde_json::to_vec(&json!({"event": "Unbound"})).unwrap(),
        )
        .await;
        assert_eq!((status, reply), (StatusCode::OK, json!({})));
        // A tool call before execution is recorded for later linking.
        let (status, _) = send(
            &server.url,
            &[("authorization", bearer.as_str())],
            serde_json::to_vec(&event).unwrap(),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(pending.len(), 1);
        let got = events.try_recv().unwrap().event;
        assert!(
            matches!(got, HookEvent::ToolBefore { tool_call_id: Some(id), tool_name: Some(name), .. } if id == "c1" && name == "srv__read")
        );
        // A session start may inject text; the reply shape follows the declared style.
        for (style, expected) in [
            (HookReplyStyle::Empty, json!({})),
            (
                HookReplyStyle::InjectSystemSteps,
                json!({"injectSteps":[{"systemMessage":{"systemMessage":"hello"}}]}),
            ),
            (
                HookReplyStyle::AdditionalContext,
                json!({"additional_context": "hello"}),
            ),
            (
                HookReplyStyle::NestedAdditionalContext,
                json!({"hookSpecificOutput":{"hookEventName":"Start","additionalContext":"hello"}}),
            ),
        ] {
            let mut styled = spec.clone();
            styled.reply_style = style;
            let (styled_server, styled_endpoint, _, mut styled_events) =
                HookServer::bind(&styled).await.unwrap();
            let styled_bearer = format!("Bearer {}", styled_endpoint.token);
            tokio::spawn(async move {
                if let Some(request) = styled_events.recv().await
                    && let Some(reply) = request.reply
                {
                    let _ = reply.send(HookOutcome::InjectContext("hello".into()));
                }
            });
            let (status, reply) = send(
                &styled_server.url,
                &[("authorization", styled_bearer.as_str())],
                br#"{"hookEventName":"unknown","hook_event_name":"Start","sessionId":"s-1"}"#
                    .to_vec(),
            )
            .await;
            assert_eq!((status, reply), (StatusCode::OK, expected));
        }
        // No reply text within the wait answers `{}`, which closed schemas accept.
        let start = json!({"hookEventName": "Start", "sessionId": "s-1"});
        let (status, reply) = send(
            &server.url,
            &[("authorization", bearer.as_str())],
            serde_json::to_vec(&start).unwrap(),
        )
        .await;
        assert_eq!((status, reply), (StatusCode::OK, json!({})));
        assert!(
            matches!(events.recv().await.unwrap().event, HookEvent::SessionStart { session_id: Some(id) } if id == "s-1")
        );
        // An unanswered tool event also defaults to an empty object.
        let notice = json!({"hook_event_name": "PostToolUse", "sessionId": "s-1", "toolCallId": "c1", "toolName": "read", "error": "boom"});
        let (status, reply) = send(
            &server.url,
            &[("authorization", bearer.as_str())],
            serde_json::to_vec(&notice).unwrap(),
        )
        .await;
        assert_eq!((status, reply), (StatusCode::OK, json!({})));
        assert!(
            matches!(events.recv().await.unwrap().event, HookEvent::ToolAfter { error: Some(e), .. } if e == "boom")
        );
    }

    #[test]
    fn child_lifecycle_is_not_parent_start_or_usage() {
        let mut spec = spec(HookConfigFormat::NamedEventGroups, HookTransport::Command);
        for (name, kind) in [
            ("Stop", HookEventKind::WorkComplete),
            ("Finish", HookEventKind::SubagentFinish),
        ] {
            spec.events.push(HookBinding {
                wire_event: name.into(),
                kind,
                matcher: None,
                timeout_secs: None,
            });
        }
        for active in [true, false] {
            let payload = json!({"event":if active {"Start"}else{"Stop"},"conversation_id":"c","parent_conversation_id":"c","root_conversation_id":"p","agent_name":"worker","last_user_input":"task","terminationReason":"cancelled"});
            assert_eq!(
                extract_event(&spec, &payload),
                Some(HookEvent::Subagent {
                    parent_session_id: Some("p".into()),
                    child_session_id: Some("c".into()),
                    title: Some("worker".into()),
                    description: Some("task".into()),
                    active,
                    stop_reason: (!active).then(|| "cancelled".into())
                })
            );
        }
        assert!(
            matches!(extract_event(&spec,&json!({"event":"Finish","terminationReason":"done"})),Some(HookEvent::Subagent{stop_reason:Some(reason),..}) if reason=="done")
        );
    }

    #[test]
    fn count_aliases_report_context_not_generated_work() {
        for key in ["tokenCount", "estimatedTokenCount"] {
            let u = usage_of(&json!({(key):42})).unwrap();
            assert_eq!((u.used, u.total), (Some(42), None));
        }
        let u=usage_of(&json!({"token_usage":{"input_tokens":4,"output_tokens":5},"context_tokens":11,"context_window_size":20,"tokenCount":9})).unwrap();
        assert_eq!(
            (u.input, u.output, u.used, u.size),
            (Some(4), Some(5), Some(11), Some(20))
        );
    }

    #[test]
    fn event_selection_uses_the_first_bound_string() {
        let spec = spec(HookConfigFormat::NestedHooksMap, HookTransport::Command);
        assert_eq!(
            format_reply(HookReplyStyle::NestedAdditionalContext, "Start", None),
            json!({})
        );
        let mut p = json!({"hookEventName":"pre_tool_use","hook_event_name":"PreToolUse","event":"Start","toolUseId":"part1"});
        assert!(
            matches!(extract_event(&spec,&p), Some(HookEvent::ToolBefore{tool_call_id:Some(id),..}) if id=="part1")
        );
        p["hookEventName"] = json!("PostToolUse");
        assert!(matches!(
            extract_event(&spec, &p),
            Some(HookEvent::ToolAfter { .. })
        ));
        p["hookEventName"] = Value::Null;
        p["hook_event_name"] = json!("unknown");
        assert!(matches!(
            extract_event(&spec, &p),
            Some(HookEvent::SessionStart { .. })
        ));
    }

    #[test]
    fn wrapper_input_and_args_match_inner_tool() {
        let pending = PendingHookCalls::default();
        for key in ["input", "args"] {
            pending.record(PendingHookCall {
                tool_call_id: "c".into(),
                tool_name: "wrapper".into(),
                tool_input: Some(json!({"name":"lab__read",key:{"n":1}})),
                recorded: std::time::Instant::now(),
            });
            assert!(pending.take_unambiguous("read", &json!({"n":2})).is_none());
            assert_eq!(
                pending.take_unambiguous("read", &json!({"n":1})).as_deref(),
                Some("c")
            );
        }
    }

    #[test]
    fn extraction_normalizes_field_aliases() {
        let mut spec = spec(HookConfigFormat::NestedHooksMap, HookTransport::Command);
        spec.events.push(HookBinding {
            wire_event: "SubagentStart".into(),
            kind: HookEventKind::SubagentBegin,
            matcher: None,
            timeout_secs: None,
        });
        spec.events.push(HookBinding {
            wire_event: "Compact".into(),
            kind: HookEventKind::CompactionFinish,
            matcher: None,
            timeout_secs: None,
        });
        spec.events.push(HookBinding {
            wire_event: "Notify".into(),
            kind: HookEventKind::Notice,
            matcher: None,
            timeout_secs: None,
        });
        spec.events.push(HookBinding {
            wire_event: "Stop".into(),
            kind: HookEventKind::WorkComplete,
            matcher: None,
            timeout_secs: None,
        });
        assert!(extract_event(&spec, &json!({"event": "Nope"})).is_none());
        let event = extract_event(&spec, &json!({"hook_event_name": "SubagentStart", "conversationId": "root", "parentConversationId": "root", "child_session_id": "kid", "title": "t", "stop_reason": "done"})).unwrap();
        assert_eq!(
            event,
            HookEvent::Subagent {
                parent_session_id: Some("root".into()),
                child_session_id: Some("kid".into()),
                title: Some("t".into()),
                description: None,
                active: true,
                stop_reason: Some("done".into())
            }
        );
        let event = extract_event(&spec, &json!({"event": "Compact", "sessionId": "s", "summary": "short", "context_tokens": "12", "context_window_size": "100"})).unwrap();
        assert_eq!(
            event,
            HookEvent::Compaction {
                session_id: Some("s".into()),
                active: false,
                summary: Some("short".into()),
                error: None,
                used: Some(12),
                size: Some(100)
            }
        );
        let event = extract_event(
            &spec,
            &json!({"event": "Notify", "sessionId": "s", "severity": "warn", "message": "m"}),
        )
        .unwrap();
        assert_eq!(
            event,
            HookEvent::Notice {
                session_id: Some("s".into()),
                severity: "warn".into(),
                title: "m".into(),
                description: None
            }
        );
        let event = extract_event(&spec, &json!({"event": "Stop", "sessionId": "s", "usage": {"input_tokens": 1, "output_tokens": 2, "total_tokens": 3, "cached_read_tokens": 4, "thought_tokens": 5}})).unwrap();
        assert!(matches!(
            event,
            HookEvent::Usage {
                input_tokens: Some(1),
                output_tokens: Some(2),
                total_tokens: Some(3),
                cached_read_tokens: Some(4),
                thought_tokens: Some(5),
                ..
            }
        ));
        assert_eq!(event.kind(), HookEventKind::WorkComplete);
    }

    #[test]
    fn native_ids_consume_only_unique_matching_hook_records() {
        let p = PendingHookCalls::default();
        let args = json!({"n":7});
        let record = |sid: &str, id: &str| {
            p.record_for(
                Some(sid.into()),
                PendingHookCall {
                    tool_call_id: id.into(),
                    tool_name: "wrapper".into(),
                    tool_input: Some(json!({"name":"lab__check","input":args})),
                    recorded: std::time::Instant::now(),
                },
            )
        };
        record("s", "part1");
        assert_eq!(p.take_unstamped_session("other", "check", &args), None);
        assert_eq!(p.take_unstamped_session("part1", "other", &args), None);
        assert_eq!(p.take_unstamped_session("part1", "check", &json!({})), None);
        assert_eq!(
            p.take_unstamped_session("part1", "check", &args).as_deref(),
            Some("s")
        );
        assert!(p.is_empty());

        let ids = ["item", "part1"];
        record("s", "item");
        assert!(!p.retire_matching("other", &ids, "check", &args));
        assert!(p.retire_matching("s", &ids, "check", &json!({})));
        assert_eq!(p.len(), 1);
        assert!(p.retire_matching("s", &ids, "check", &args));
        assert!(p.is_empty());
        assert!(p.retire_matching("s", &ids, "check", &args));

        record("s", "part1");
        assert_eq!(p.take_unambiguous("check", &args).as_deref(), Some("part1"));
        assert_eq!(p.take_unstamped_session("part1", "check", &args), None);
        assert!(p.retire_matching("other", &ids, "check", &args));
        assert_eq!(
            p.take_session("part1", "check", &args).as_deref(),
            Some("s")
        );

        record("s", "part1");
        record("other", "part1");
        assert_eq!(p.take_unstamped_session("part1", "check", &args), None);
        assert!(p.retire_matching("s", &ids, "check", &args));
        assert_eq!(p.len(), 2);
    }

    #[test]
    fn session_recovery_requires_one_matching_bridge_stamp() {
        let p = PendingHookCalls::default();
        let args = json!({"n":1});
        let record = |sid: &str| {
            p.record_for(
                Some(sid.into()),
                PendingHookCall {
                    tool_call_id: "c".into(),
                    tool_name: "read".into(),
                    tool_input: Some(args.clone()),
                    recorded: std::time::Instant::now(),
                },
            )
        };
        record("a");
        assert_eq!(p.take_session("c", "read", &args), None);
        assert_eq!(p.take_unambiguous("read", &args).as_deref(), Some("c"));
        assert_eq!(p.take_session("c", "read", &json!({})), None);
        assert_eq!(p.take_session("c", "other", &args), None);
        assert_eq!(p.take_session("c", "read", &args).as_deref(), Some("a"));
        assert_eq!(p.take_session("c", "read", &args), None);
        record("b");
        p.finished(Some("b"), "c");
        assert!(p.is_empty());
    }

    #[test]
    fn pending_calls_link_only_one_unexpired_match() {
        let pending = PendingHookCalls::default();
        pending.record(PendingHookCall {
            tool_call_id: "c1".into(),
            tool_name: "client__read".into(),
            tool_input: Some(json!({"path": "a.txt"})),
            recorded: std::time::Instant::now(),
        });
        assert_eq!(
            pending.take_unambiguous("read", &json!({"path": "b.txt"})),
            None,
            "arguments differ"
        );
        assert_eq!(
            pending.take_unambiguous("write", &json!({"path": "a.txt"})),
            None,
            "name differs"
        );
        assert_eq!(
            pending.take_unambiguous("read", &json!({"path": "a.txt"})),
            Some("c1".into())
        );
        assert!(pending.is_empty());
        pending.record(PendingHookCall {
            tool_call_id: "c2".into(),
            tool_name: "read".into(),
            tool_input: None,
            recorded: std::time::Instant::now(),
        });
        assert_eq!(
            pending.take_unambiguous("Read", &json!({})),
            None,
            "names compare exactly"
        );
        assert_eq!(
            pending.take_unambiguous("read", &json!({})),
            Some("c2".into())
        );
        pending.record(PendingHookCall {
            tool_call_id: "c3".into(),
            tool_name: "run".into(),
            tool_input: Some(json!({"ToolName": "search", "Arguments": {"q": "x"}})),
            recorded: std::time::Instant::now(),
        });
        assert_eq!(
            pending.take_unambiguous("search", &json!({"q": "x"})),
            Some("c3".into()),
            "wrapper arguments are compared inward"
        );
        pending.record(PendingHookCall {
            tool_call_id: "c4".into(),
            tool_name: "read".into(),
            tool_input: None,
            recorded: std::time::Instant::now(),
        });
        pending.record(PendingHookCall {
            tool_call_id: "c5".into(),
            tool_name: "read".into(),
            tool_input: None,
            recorded: std::time::Instant::now(),
        });
        assert_eq!(
            pending.take_unambiguous("read", &json!({})),
            None,
            "two identical calls are ambiguous and never mis-linked"
        );
        assert_eq!(pending.len(), 2);
        pending.record(PendingHookCall {
            tool_call_id: "old".into(),
            tool_name: "unique".into(),
            tool_input: None,
            recorded: std::time::Instant::now() - PendingHookCalls::TTL,
        });
        assert_eq!(
            pending.take_unambiguous("unique", &json!({})),
            None,
            "expired calls are pruned first"
        );
        assert_eq!(pending.len(), 2);
    }

    #[tokio::test]
    async fn tool_decisions_roundtrip_and_default_to_empty_objects() {
        let spec = spec(HookConfigFormat::NestedHooksMap, HookTransport::Command);
        let (_server, endpoint, pending, mut events) = HookServer::bind(&spec).await.unwrap();
        let limit = std::time::Duration::from_secs(2);
        for mode in ["decision", "none", "invalid", "closed", "timeout"] {
            for (event, count, decision) in [
                (
                    "PreToolUse",
                    1,
                    json!({"decision":"deny","reason":"policy"}),
                ),
                ("PostToolUse", 0, json!({"overwriteResult":"redacted"})),
            ] {
                let payload =
                    json!({"event":event,"sessionId":"s","toolName":"read","toolCallId":"c"});
                let post = post_hook(&endpoint, &payload, limit);
                let decide = async {
                    let request = events.recv().await.unwrap();
                    assert_eq!(pending.len(), count);
                    let mut reply = request.reply.expect("missing tool reply channel");
                    match mode {
                        "decision" => reply.send(HookOutcome::Decision(decision.clone())).unwrap(),
                        "none" => reply.send(HookOutcome::None).unwrap(),
                        "invalid" => reply.send(HookOutcome::Decision(json!([1]))).unwrap(),
                        "closed" => drop(reply),
                        _ => timeout(limit, reply.closed()).await.unwrap(),
                    }
                };
                let (body, ()) = tokio::join!(post, decide);
                assert_eq!(
                    body.unwrap(),
                    if mode == "decision" {
                        decision
                    } else {
                        json!({})
                    }
                );
            }
        }
    }

    #[tokio::test]
    async fn client_posts_to_the_server_and_rejects_non_loopback_endpoints() {
        let spec = spec(HookConfigFormat::NestedHooksMap, HookTransport::Command);
        let (_server, endpoint, _pending, mut events) = HookServer::bind(&spec).await.unwrap();
        let reply = post_hook(
            &endpoint,
            &json!({"event": "Start", "sessionId": "s"}),
            std::time::Duration::from_secs(5),
        )
        .await
        .unwrap();
        assert_eq!(reply, json!({}));
        assert!(matches!(
            events.recv().await.unwrap().event,
            HookEvent::SessionStart { .. }
        ));
        assert!(loopback_address("http://example.com/hook").is_none());
        assert!(loopback_address("https://127.0.0.1:9/hook").is_none());
        assert!(loopback_address("http://[::1]:9/hook").is_some());
        let wrong = HookEndpoint {
            url: endpoint.url.clone(),
            token: "0".repeat(64),
        };
        assert!(
            post_hook(&wrong, &json!({}), std::time::Duration::from_secs(5))
                .await
                .is_err()
        );
    }
}
