//! Inspect optional ACP methods on disposable agents, separately from client sessions.
//! A positive observation is not permission to change an initialize response.

mod mcp;

use crate::{AcpAgentConfig, target::Target};
use agent_client_protocol::schema::ProtocolVersion;
use serde_json::{Value as Json, json};
use std::collections::HashSet;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines, Take};
use tokio::process::{ChildStdin, ChildStdout};
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Capability {
    Status,
    Options,
    Acp,
    Http,
}

impl Capability {
    fn path(self) -> &'static str {
        match self {
            Self::Status => "/capabilities/session/status",
            Self::Options => "/capabilities/session/options",
            Self::Acp => "/capabilities/session/mcp/acp",
            Self::Http => "/capabilities/session/mcp/http",
        }
    }

    fn missing(self, init: &Json) -> bool {
        let path = self.path();
        let (parent, _) = path.rsplit_once('/').unwrap();
        let Some(siblings) = init.pointer(parent).and_then(Json::as_object) else {
            return false;
        };
        let related = match self {
            Self::Status | Self::Options => true, // session/new succeeded on this route
            Self::Acp | Self::Http => ["stdio", "http", "acp"]
                .iter()
                .any(|key| siblings.get(*key).is_some_and(Json::is_object)),
        };
        related && init.pointer(path).is_none_or(Json::is_null)
    }
}

// Only reviewed, version-specific client results belong here. Neither a target
// config, the catalog cache nor a field supplied by the agent can add a record.
struct Validation {
    name: &'static str,
    version: &'static str,
    feature: Capability,
    pi_evidence: &'static str,
    cellar_evidence: &'static str,
}

const VALIDATED: &[Validation] = &[];

pub(super) fn negotiated(init: &Json) -> Option<ProtocolVersion> {
    serde_json::from_value(init.get("protocolVersion")?.clone()).ok()
}

fn info(init: &Json) -> &Json {
    &init["info"]
}

impl Validation {
    fn applies(&self, init: &Json) -> bool {
        let agent = info(init);
        !self.name.is_empty()
            && !self.version.is_empty()
            && !self.pi_evidence.trim().is_empty()
            && !self.cellar_evidence.trim().is_empty()
            && agent["name"] == self.name
            && agent["version"] == self.version
            && self.feature.missing(init)
    }
}

/// Expand only on a matching, independently validated release and a fresh
/// positive on the same launch configuration. Failure leaves native data intact.
pub(super) async fn expand_advertisement(config: &AcpAgentConfig, init: &mut Json) {
    if init["protocolVersion"].as_u64() != Some(2) {
        return;
    }
    if !VALIDATED.iter().any(|v| v.applies(init)) {
        return;
    }
    let Ok(Ok(probe)) = timeout(
        Duration::from_secs(5),
        inspect(config, Scope::Recheck, None),
    )
    .await
    else {
        return;
    };
    for validation in VALIDATED {
        validation.expand(init, &probe);
    }
}

impl Validation {
    fn expand(&self, init: &mut Json, probe: &Inspection) {
        if !self.applies(init)
            || !self.applies(&probe.init)
            || !probe.observed.contains(&self.feature)
        {
            return;
        }
        let (parent, key) = self.feature.path().rsplit_once('/').unwrap();
        let Some(caps) = init.pointer_mut(parent).and_then(Json::as_object_mut) else {
            return;
        };
        caps.insert(key.into(), json!({}));
    }
}

pub(super) struct Inspection {
    pub init: Json,
    pub session: Json,
    /// The peer refused setup until the user signs in.
    pub auth_required: bool,
    observed: Vec<Capability>,
}

enum Scope<'a> {
    Models,
    Discover(&'a str),
    Recheck,
}

pub(super) async fn catalog(
    config: &AcpAgentConfig,
    configured_version: u8,
    target: &str,
    refresh: bool,
    auth: Option<Json>,
) -> Result<Inspection, String> {
    if configured_version != 2 {
        return Err(format!(
            "only ACP protocol version 2 is supported (got v{configured_version})"
        ));
    }
    let scope = if refresh {
        Scope::Discover(target)
    } else {
        Scope::Models
    };
    inspect(config, scope, auth).await
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Outcome {
    Observed,
    Accepted,
    Rejected(i64),
    Inconclusive,
}

impl Outcome {
    fn check(reply: Result<Json, Self>, confirmed: impl FnOnce(&Json) -> bool) -> Self {
        match reply {
            Ok(value) if confirmed(&value) => Self::Observed,
            Ok(_) => Self::Accepted,
            Err(outcome) => outcome,
        }
    }
}

impl std::fmt::Display for Outcome {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Observed => f.write_str("observed"),
            Self::Accepted => f.write_str("accepted without functional evidence; inconclusive"),
            Self::Rejected(code) => write!(f, "rejected ({code})"),
            Self::Inconclusive => f.write_str("inconclusive"),
        }
    }
}

/// ACP's authentication-required error.
const AUTH_REQUIRED: i64 = -32000;

struct Probe {
    stdin: ChildStdin,
    lines: Lines<BufReader<Take<ChildStdout>>>,
    sequence: u64,
    setup: Vec<Json>,
}

fn launch(config: &AcpAgentConfig) -> Result<(Target, Probe), String> {
    let mut target = Target::spawn(config, Stdio::null())
        .map_err(|e| format!("spawn {}: {e}", config.command().display()))?;
    let child = &mut target.child;
    let probe = Probe {
        stdin: child.stdin.take().expect("piped stdin"),
        lines: BufReader::new(
            child
                .stdout
                .take()
                .expect("piped stdout")
                .take(8 * 1024 * 1024),
        )
        .lines(),
        sequence: 0,
        setup: Vec::new(),
    };
    Ok((target, probe))
}

async fn inspect(
    config: &AcpAgentConfig,
    scope: Scope<'_>,
    auth: Option<Json>,
) -> Result<Inspection, String> {
    let cwd = tempfile::tempdir().map_err(|err| err.to_string())?;
    let (mut target, mut probe) = launch(config)?;
    let result = match probe.initialize().await {
        Err(why) => Err(format!("wire v2 initialize: {why}")),
        Ok(init) => probe.inspect(init, cwd.path(), scope, auth).await,
    };
    drop(probe);
    let _ = timeout(Duration::from_secs(2), target.child.wait()).await;
    result
}

impl Probe {
    async fn initialize(&mut self) -> Result<Json, Outcome> {
        self.request("initialize", crate::local_offer()).await
    }

    async fn inspect(
        &mut self,
        init: Json,
        cwd: &Path,
        scope: Scope<'_>,
        auth: Option<Json>,
    ) -> Result<Inspection, String> {
        let negotiated = negotiated(&init).ok_or("missing or invalid ACP protocolVersion")?;
        if negotiated != ProtocolVersion::V2 {
            return Err(format!(
                "unexpected protocolVersion {negotiated} reply to wire v2 initialize"
            ));
        }
        let mut result = Inspection {
            init,
            session: Json::Null,
            auth_required: false,
            observed: Vec::new(),
        };
        if let Some(params) = auth {
            let method = crate::headless_method(&result.init, &params)?;
            self.request(method, params)
                .await
                .map_err(|why| format!("{method}: {why}"))?;
        }
        // Try the actual operation even when the peer omits its session marker.
        self.setup.clear();
        match self
            .request("session/new", json!({"cwd":cwd,"mcpServers":[]}))
            .await
        {
            Ok(session) => result.session = session,
            Err(why) => result.auth_required = why == Outcome::Rejected(AUTH_REQUIRED),
        }
        let Some(id) = result.session["sessionId"]
            .as_str()
            .filter(|id| !id.is_empty())
        else {
            return Ok(result);
        };
        let id = id.to_owned();
        // An optional operation stalling must not discard the already resolved catalog.
        let _ = timeout(
            Duration::from_millis(3500),
            self.discover(cwd, scope, &mut result, &id),
        )
        .await;
        apply_setup(&mut result.session, &id, &self.setup);
        Ok(result)
    }

    async fn discover(&mut self, cwd: &Path, scope: Scope<'_>, result: &mut Inspection, id: &str) {
        let check = |feature: Capability| match scope {
            Scope::Models => false,
            Scope::Discover(_) => feature.missing(&result.init),
            Scope::Recheck => VALIDATED
                .iter()
                .any(|v| v.feature == feature && v.applies(&result.init)),
        };
        let mut report = |feature: Capability, outcome| {
            if outcome == Outcome::Observed {
                result.observed.push(feature);
            }
            if let Scope::Discover(target) = scope {
                let kind = if feature.missing(&result.init) {
                    "unadvertised"
                } else {
                    "control"
                };
                eprintln!(
                    "roger acpx: {target} (wire v2) {kind} {}: {outcome}",
                    feature.path()
                );
            }
        };
        if check(Capability::Status) {
            let reply = self
                .request("session/status", json!({"sessionId":id}))
                .await;
            report(
                Capability::Status,
                Outcome::check(reply, |r| r["status"] == "open"),
            );
        }
        if check(Capability::Options)
            && let Some(options) = result.session["configOptions"]
                .as_array()
                .filter(|opts| !opts.is_empty())
        {
            let reply = self
                .request("session/options", json!({"cwd":cwd,"sessionId":id}))
                .await;
            report(
                Capability::Options,
                Outcome::check(reply, |r| r["configOptions"].as_array() == Some(options)),
            );
        }
        self.close(id).await;
        // When the ACP marker is missing, exercise declared alternatives on
        // their own transports. An HTTP inventory is not evidence for ACP.
        let controls = matches!(scope, Scope::Discover(_)) && check(Capability::Acp);
        for feature in [Capability::Acp, Capability::Http] {
            let advertised = result
                .init
                .pointer(feature.path())
                .is_some_and(Json::is_object);
            if check(feature) || (controls && advertised) {
                report(feature, self.probe_mcp(feature, cwd, true).await);
            }
        }
    }

    async fn close(&mut self, id: &str) {
        let _ = self.request("session/close", json!({"sessionId":id})).await;
    }

    async fn send(&mut self, message: Json) -> Option<()> {
        self.stdin
            .write_all(format!("{message}\n").as_bytes())
            .await
            .ok()
    }

    /// The next JSON-RPC message. Other stdout output, such as a vendor status
    /// line before the handshake, is skipped; only end of output stops the read.
    async fn next(&mut self) -> Option<Json> {
        loop {
            let line = self.lines.next_line().await.ok()??;
            if let Ok(message) = serde_json::from_str::<Json>(&line)
                && message["jsonrpc"] == "2.0"
            {
                return Some(message);
            }
        }
    }

    async fn request(&mut self, method: &str, params: Json) -> Result<Json, Outcome> {
        timeout(Duration::from_secs(15), self.exchange(method, params, None))
            .await
            .map_err(|_| Outcome::Inconclusive)?
    }

    async fn exchange(
        &mut self,
        method: &str,
        params: Json,
        mut server: Option<&mut mcp::Registration>,
    ) -> Result<Json, Outcome> {
        self.sequence += 1;
        let id = self.sequence;
        self.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await
            .ok_or(Outcome::Inconclusive)?;
        loop {
            let mut frame = self.next().await.ok_or(Outcome::Inconclusive)?;
            if frame.get("id").is_none() {
                // Retain only capability evidence, not other session output.
                if frame["method"] == "session/update"
                    && matches!(
                        frame["params"]["update"]["sessionUpdate"].as_str(),
                        Some("config_option_update" | "current_mode_update" | "usage_update")
                    )
                    && self.setup.len() < 64
                {
                    self.setup.push(frame["params"].take());
                }
                continue;
            }
            if frame.get("method").is_some() {
                let reply = server
                    .as_deref_mut()
                    .and_then(|s| s.reply(&frame))
                    .ok_or(Outcome::Inconclusive)?;
                self.send(reply).await.ok_or(Outcome::Inconclusive)?;
                continue;
            }
            if frame["id"] != id {
                return Err(Outcome::Inconclusive);
            }
            if let Some(error) = frame.get("error") {
                return Err(error["code"]
                    .as_i64()
                    .map_or(Outcome::Inconclusive, Outcome::Rejected));
            }
            return frame
                .get_mut("result")
                .map(Json::take)
                .ok_or(Outcome::Inconclusive);
        }
    }
}

/// The model the disposable session selected, when the peer reports one.
pub(super) fn current_model_id(session: &Json) -> Option<String> {
    selected_value(session, "model")
        .or_else(|| session["models"]["currentModelId"].as_str())
        .or_else(|| session["currentModelId"].as_str())
        .or_else(|| session["modelId"].as_str())
        .map(str::to_owned)
}

fn selector_id(option: &Json) -> Option<&str> {
    option["category"]
        .as_str()
        .or_else(|| option["configId"].as_str())
}

fn selected_value<'a>(session: &'a Json, category: &str) -> Option<&'a str> {
    let option = session["configOptions"]
        .as_array()?
        .iter()
        .find(|o| o["type"] == "select" && selector_id(o) == Some(category))?;
    option["currentValue"].as_str().filter(|s| !s.is_empty())
}

fn selected_mode(session: &Json) -> Option<&str> {
    selected_value(session, "mode").or_else(|| session["modes"]["currentModeId"].as_str())
}

/// Apply setup snapshots for the disposable session only. Whole selector
/// snapshots replace, and a model/mode change invalidates the previous window.
fn apply_setup(session: &mut Json, id: &str, setup: &[Json]) {
    let mut mode = selected_mode(session).map(str::to_owned);
    for note in setup.iter().filter(|p| p["sessionId"] == id) {
        let update = &note["update"];
        match update["sessionUpdate"].as_str() {
            Some("config_option_update") if update["configOptions"].is_array() => {
                let model = current_model_id(session);
                session["configOptions"] = update["configOptions"].clone();
                let new_mode = selected_value(session, "mode").map(str::to_owned);
                if model != current_model_id(session) || new_mode != mode {
                    session["contextWindow"] = Json::Null;
                }
                mode = new_mode;
            }
            Some("current_mode_update")
                if let Some(new_mode) = update["currentModeId"].as_str() =>
            {
                if mode.as_deref() != Some(new_mode) {
                    session["contextWindow"] = Json::Null;
                    mode = Some(new_mode.to_owned());
                }
            }
            Some("usage_update") if let Some(size) = update.get("size") => {
                session["contextWindow"] = size.clone();
            }
            _ => {}
        }
    }
}

pub(super) fn flatten_values(selector: &Json) -> Vec<String> {
    let mut values = Vec::new();
    let mut seen = HashSet::new();
    let Some(options) = selector["options"].as_array() else {
        return values;
    };
    for option in options {
        if let Some(group) = option["options"].as_array() {
            for member in group {
                if let Some(v) = member["value"].as_str()
                    && seen.insert(v.to_owned())
                {
                    values.push(v.to_owned());
                }
            }
        } else if let Some(v) = option["value"].as_str()
            && seen.insert(v.to_owned())
        {
            values.push(v.to_owned());
        }
    }
    values
}

/// Zero-prompt capability evidence: agent-wide image/modalities from
/// initialize, session-scoped selectors and window from session/new plus
/// retained setup snapshots. Unknown stays absent.
pub(super) fn extract_capabilities(
    init: &Json,
    session: &Json,
) -> (
    crate::catalog::ModelCapabilities,
    crate::catalog::ModelCapabilities,
) {
    use crate::catalog::{ModeChoice, ModelCapabilities, SpeedSelector, SpeedValue};
    let mut agent = ModelCapabilities::default();
    let prompt = &init["capabilities"]["session"]["prompt"];
    if prompt.is_object() {
        let image = prompt["image"].is_object();
        agent.supports_images = Some(image);
        let mut modalities = vec!["text".to_owned()];
        if image {
            modalities.push("image".to_owned());
        }
        if prompt["audio"].is_object() {
            modalities.push("audio".to_owned());
        }
        agent.input_modalities = Some(modalities);
    }
    let mut sess = ModelCapabilities::default();
    let find = |ids: &[&str]| {
        session["configOptions"]
            .as_array()?
            .iter()
            .find(|o| selector_id(o).is_some_and(|id| ids.contains(&id)))
    };
    if let Some(thought) = find(&[
        "thought_level",
        "thinking_level",
        "effort",
        "reasoning_effort",
    ]) {
        let levels = flatten_values(thought);
        if !levels.is_empty() {
            sess.thinking_levels = Some(levels);
        }
    }
    if let Some(speed) = find(&["speed", "fast"])
        && let Some(id) = speed["configId"].as_str().filter(|id| !id.is_empty())
        && let Some(kind @ ("boolean" | "select")) = speed["type"].as_str()
    {
        let boolean = kind == "boolean";
        let current = if boolean {
            speed["currentValue"].as_bool().map(SpeedValue::Boolean)
        } else {
            speed["currentValue"]
                .as_str()
                .map(|s| SpeedValue::Select(s.to_owned()))
        };
        sess.speed = Some(SpeedSelector {
            config_id: id.to_owned(),
            kind: kind.to_owned(),
            values: if boolean {
                None
            } else {
                let values = flatten_values(speed);
                if values.is_empty() {
                    None
                } else {
                    Some(values)
                }
            },
            current,
        });
    }
    if let Some(available) = session["modes"]["availableModes"].as_array() {
        let modes: Vec<ModeChoice> = available
            .iter()
            .filter_map(|m| {
                m["id"].as_str().map(|id| ModeChoice {
                    id: id.to_owned(),
                    name: m["name"].as_str().unwrap_or(id).to_owned(),
                    description: m["description"].as_str().map(str::to_owned),
                })
            })
            .collect();
        if !modes.is_empty() {
            sess.modes = Some(modes);
        }
    } else if let Some(mode) = find(&["mode"]) {
        let modes: Vec<ModeChoice> = mode["options"]
            .as_array()
            .map(|options| {
                options
                    .iter()
                    .flat_map(|o| {
                        if let Some(group) = o["options"].as_array() {
                            group.iter().collect::<Vec<_>>()
                        } else {
                            vec![o]
                        }
                    })
                    .filter_map(|o| {
                        o["value"].as_str().map(|id| ModeChoice {
                            id: id.to_owned(),
                            name: o["name"].as_str().unwrap_or(id).to_owned(),
                            description: o["description"].as_str().map(str::to_owned),
                        })
                    })
                    .collect()
            })
            .unwrap_or_default();
        if !modes.is_empty() {
            sess.modes = Some(modes);
        }
    }
    // Discovery's canonical JSON uses signed 64-bit integers.
    sess.context_window = session["contextWindow"]
        .as_i64()
        .filter(|n| *n > 0)
        .map(|n| n as u64);
    (agent, sess)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn receipt() -> Validation {
        Validation {
            name: "test-agent",
            version: "1.0",
            feature: Capability::Acp,
            pi_evidence: "client-test-reference",
            cellar_evidence: "cellar-test-reference",
        }
    }

    #[test]
    fn expansion_needs_both_clients_and_the_same_live_feature_and_version() {
        let native = json!({
            "protocolVersion":2,
            "info":{"name":"test-agent","version":"1.0"},
            "capabilities":{"session":{"mcp":{"http":{},"_meta":{"vendor/field":7}}}}
        });
        let mut result = native.clone();
        let mut probe = Inspection {
            init: native.clone(),
            session: Json::Null,
            auth_required: false,
            observed: vec![Capability::Http],
        };
        let valid = receipt();
        valid.expand(&mut result, &probe);
        assert_eq!(result, native);
        probe.observed.push(Capability::Acp);
        for mismatch in [
            Validation {
                pi_evidence: "",
                ..receipt()
            },
            Validation {
                cellar_evidence: "",
                ..receipt()
            },
            Validation {
                version: "1.1",
                ..receipt()
            },
        ] {
            mismatch.expand(&mut result, &probe);
            assert_eq!(result, native);
        }
        probe.init["info"]["version"] = json!("2.0");
        valid.expand(&mut result, &probe);
        assert_eq!(result, native);
        probe.init = native.clone();
        valid.expand(&mut result, &probe);
        let mut expected = native;
        expected["capabilities"]["session"]["mcp"]["acp"] = json!({});
        assert_eq!(result, expected);
        result["capabilities"]["session"]["mcp"]["acp"] = json!(false);
        valid.expand(&mut result, &probe);
        assert_eq!(result["capabilities"]["session"]["mcp"]["acp"], false);
    }

    #[test]
    fn expansion_uses_object_markers_only_inside_existing_v2_sessions() {
        let mut native = json!({"protocolVersion":2,"info":{"name":"test-agent","version":"1.0"},"capabilities":{}});
        let valid = receipt();
        assert!(!valid.applies(&native));
        native["capabilities"]["session"] = json!({"mcp":{"stdio":{},"acp":null}});
        let probe = Inspection {
            init: native.clone(),
            session: Json::Null,
            auth_required: false,
            observed: vec![Capability::Acp],
        };
        let mut result = native.clone();
        valid.expand(&mut result, &probe);
        native["capabilities"]["session"]["mcp"]["acp"] = json!({});
        assert_eq!(result, native);
        assert!(!valid.applies(&native));
    }

    /// A process may print a vendor status line and a JSON-RPC notification
    /// before it answers `initialize`; neither is a reply to the probe.
    #[tokio::test]
    async fn probe_skips_output_before_the_initialize_reply() {
        let peer = r#"
import json, sys
print(json.dumps({"type": "settings", "theme": "dark"}), flush=True)
print("starting", flush=True)
print(json.dumps({"jsonrpc": "2.0", "method": "vendor/settings", "params": {"ready": True}}), flush=True)
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "initialize":
        assert msg["params"]["protocolVersion"] == 2
        result = {"protocolVersion": 2, "capabilities": {}}
    elif msg.get("method") == "session/new":
        result = {"sessionId": "s", "configOptions": [{"configId": "model", "type": "select",
                  "currentValue": "m", "options": [{"value": "m", "name": "M"}]}]}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;
        let config = AcpAgentConfig::new("python3").args(["-c", peer]);
        let result = inspect(&config, Scope::Models, None).await.unwrap();
        assert_eq!(result.init["protocolVersion"], 2);
        assert_eq!(result.session["sessionId"], "s");
    }
}
