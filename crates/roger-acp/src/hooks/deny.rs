//! Deny-only command hooks: a matched call never needs to consult the broker.
use super::{
    HookBinding, HookConfigFormat, HookEventKind, HookSpec, HookTransport, StagedFile, acp_error,
    shell_quote, stage_file,
};
use agent_client_protocol::Error;
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    io::ErrorKind,
    path::Path,
};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DenyPolicy {
    /// The donor's explicit PreToolUse refusal, emitted by the local command.
    reply: Map<String, Value>,
    /// Exact public tool name -> exact name on the donor's hook input.
    #[serde(default)]
    aliases: BTreeMap<String, String>,
    /// Fields expressing the donor's command hook failure behavior.
    #[serde(default)]
    on_failure: Map<String, Value>,
    /// Some donors ignore hook execution failures. Their native deny list is
    /// required as an independent guard and only covers explicitly mapped tools.
    #[serde(default)]
    native_settings: Option<NativeSettings>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct NativeSettings {
    rel_path: String,
    list_path: Vec<String>,
    rules: BTreeMap<String, Vec<String>>,
}

pub(super) struct DenyStage<'a> {
    binding: &'a HookBinding,
    policy: &'a DenyPolicy,
    rule: Value,
    native_rules: BTreeSet<&'a str>,
}

fn unsupported(why: &str) -> Error {
    Error::invalid_params().data(format!("Roger cannot enforce requested tool bans: {why}"))
}

impl DenyPolicy {
    /// Render one exact-match rule without requiring a hook document or broker.
    pub(crate) fn command_rule(
        &self,
        names: &BTreeSet<String>,
        hook_exe: &Path,
        timeout: u32,
    ) -> Result<Option<Value>, Error> {
        if names.is_empty() {
            return Ok(None);
        }
        let failure_closes = self.on_failure.len() == 1
            && (self.on_failure.get("failClosed") == Some(&json!(true))
                || self.on_failure.get("onFailure") == Some(&json!("block")));
        if self.reply.is_empty()
            || (!failure_closes && (self.native_settings.is_none() || !self.on_failure.is_empty()))
        {
            return Err(unsupported("no fail-closed command hook"));
        }
        let mut exact = BTreeSet::new();
        for name in names {
            let mapped = self.aliases.get(name).map_or(name.as_str(), String::as_str);
            if mapped.is_empty() || mapped.chars().any(char::is_control) {
                return Err(unsupported("invalid hook tool name"));
            }
            exact.insert(literal_pattern(mapped));
        }
        let literal = exact.into_iter().collect::<Vec<_>>().join("|");
        let mut handler = self.on_failure.clone();
        handler.insert("type".into(), json!("command"));
        handler.insert("timeout".into(), json!(timeout));
        handler.insert(
            "command".into(),
            json!(format!(
                "{} acpx hook --deny-reply {}",
                shell_quote(&hook_exe.to_string_lossy()),
                shell_quote(&Value::Object(self.reply.clone()).to_string())
            )),
        );
        Ok(Some(
            json!({"matcher":format!("^(?:{literal})$"), "hooks":[handler]}),
        ))
    }
}

impl<'a> DenyStage<'a> {
    pub(super) fn prepare(
        spec: &'a HookSpec,
        names: &'a BTreeSet<String>,
        hook_exe: &Path,
    ) -> Result<Option<Self>, Error> {
        if names.is_empty() {
            return Ok(None);
        }
        let policy = spec
            .deny_policy
            .as_ref()
            .ok_or_else(|| unsupported("no deny hook declared"))?;
        let mut before = spec
            .events
            .iter()
            .filter(|b| b.kind == HookEventKind::ToolBefore);
        let binding = before
            .next()
            .ok_or_else(|| unsupported("no pre-tool binding"))?;
        if before.next().is_some()
            || spec.transport != HookTransport::Command
            || spec.format == HookConfigFormat::TomlRulesArray
        {
            return Err(unsupported("no unambiguous fail-closed command hook"));
        }
        let rule = policy
            .command_rule(names, hook_exe, binding.timeout_secs.unwrap_or(5))?
            .expect("nonempty policy");
        if let Some(native) = &policy.native_settings {
            let path = super::overlay_rel(&native.rel_path);
            if [
                Some(&spec.overlay.config_rel_path),
                spec.overlay.managed_rel_path.as_ref(),
            ]
            .into_iter()
            .flatten()
            .map(|p| super::overlay_rel(p))
            .any(|p| p.starts_with(path) || path.starts_with(p))
            {
                return Err(unsupported(
                    "native deny settings collide with the hook document",
                ));
            }
        }
        let mut native_rules = BTreeSet::new();
        for name in names {
            if let Some(settings) = &policy.native_settings {
                let rules = settings
                    .rules
                    .get(name)
                    .filter(|rs| !rs.is_empty() && rs.iter().all(|r| !r.trim().is_empty()));
                let Some(rules) = rules else {
                    return Err(unsupported(&format!("no native deny rule for {name}")));
                };
                native_rules.extend(rules.iter().map(String::as_str));
            }
        }
        Ok(Some(Self {
            binding,
            policy,
            rule,
            native_rules,
        }))
    }

    pub(super) fn append(&self, events: &mut Map<String, Value>) {
        super::append(events, &self.binding.wire_event, json!([self.rule]));
    }

    pub(super) fn stage_native(&self, base: &Path, overlay: &Path) -> Result<(), Error> {
        let Some(settings) = &self.policy.native_settings else {
            return Ok(());
        };
        super::relative("native deny settings", &settings.rel_path)
            .map_err(|why| unsupported(&why))?;
        if settings.list_path.is_empty() || settings.list_path.iter().any(String::is_empty) {
            return Err(unsupported("empty native deny list path"));
        }
        let path = super::overlay_rel(&settings.rel_path);
        let source = overlay.join(path);
        let mut doc = match fs::read(&source) {
            Ok(bytes) => serde_json::from_slice::<Value>(&bytes).map_err(acp_error)?,
            Err(e) if e.kind() == ErrorKind::NotFound => json!({}),
            Err(e) => return Err(acp_error(e)),
        };
        let mut target = &mut doc;
        for (index, key) in settings.list_path.iter().enumerate() {
            let last = index + 1 == settings.list_path.len();
            target = target
                .as_object_mut()
                .ok_or_else(|| unsupported("native settings path is not an object"))?
                .entry(key.clone())
                .or_insert_with(|| if last { json!([]) } else { json!({}) });
        }
        let list = target
            .as_array_mut()
            .ok_or_else(|| unsupported("native deny setting is not a list"))?;
        for rule in &self.native_rules {
            let rule = json!(rule);
            if !list.contains(&rule) {
                list.push(rule);
            }
        }
        stage_file(
            base,
            overlay,
            &StagedFile {
                rel_path: settings.rel_path.clone(),
                content: doc.to_string(),
                mode: None,
            },
        )
    }
}

fn literal_pattern(name: &str) -> String {
    let mut out = String::new();
    for ch in name.chars() {
        if r"\.^$|?*+()[]{}".contains(ch) {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}
