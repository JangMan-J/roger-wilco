//! Inspect optional ACP methods on disposable agents, separately from client sessions.
//! A positive observation is not permission to change an initialize response.

mod mcp;

use crate::AcpAgentConfig;
use agent_client_protocol::schema::ProtocolVersion;
use serde_json::{Value as Json, json};
use std::collections::HashSet;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader, Lines, Take};
use tokio::process::{Child, ChildStdin, ChildStdout};
use tokio::time::timeout;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Capability {
    Status,
    Options,
    Acp,
    Http,
    Sse,
}

impl Capability {
    fn path(self, version: u8) -> &'static str {
        match (version, self) {
            (1, Self::Status) => "/agentCapabilities/sessionCapabilities/status",
            (1, Self::Options) => "/agentCapabilities/sessionCapabilities/options",
            (1, Self::Acp) => "/agentCapabilities/mcpCapabilities/acp",
            (1, Self::Http) => "/agentCapabilities/mcpCapabilities/http",
            (1, Self::Sse) => "/agentCapabilities/mcpCapabilities/sse",
            (2, Self::Status) => "/capabilities/session/status",
            (2, Self::Options) => "/capabilities/session/options",
            (2, Self::Acp) => "/capabilities/session/mcp/acp",
            (2, Self::Http) => "/capabilities/session/mcp/http",
            _ => unreachable!("not an ACP transport for this version"),
        }
    }

    fn missing(self, init: &Json, version: u8) -> bool {
        if self == Self::Sse && version != 1 {
            return false;
        }
        let path = self.path(version);
        let (parent, _) = path.rsplit_once('/').unwrap();
        let Some(siblings) = init.pointer(parent).and_then(Json::as_object) else {
            return false;
        };
        let related = match self {
            Self::Status | Self::Options => true, // session/new succeeded on this route
            _ if version == 1 => ["http", "sse", "acp"]
                .iter()
                .any(|key| siblings.get(*key) == Some(&Json::Bool(true))),
            _ => ["stdio", "http", "acp"]
                .iter()
                .any(|key| siblings.get(*key).is_some_and(Json::is_object)),
        };
        related && init.pointer(path).is_none_or(Json::is_null)
    }
}

// Only reviewed, version-specific client results belong here. Neither a target
// config, the catalog cache nor a field supplied by the agent can add a record.
struct Validation {
    protocol: u8,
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

fn info(init: &Json, version: u8) -> &Json {
    &init[if version == 1 { "agentInfo" } else { "info" }]
}

impl Validation {
    fn applies(&self, init: &Json, version: u8) -> bool {
        let agent = info(init, version);
        self.protocol == version
            && !self.name.is_empty()
            && !self.version.is_empty()
            && !self.pi_evidence.trim().is_empty()
            && !self.cellar_evidence.trim().is_empty()
            && agent["name"] == self.name
            && agent["version"] == self.version
            && self.feature.missing(init, version)
    }
}

/// Expand only on a matching, independently validated release and a fresh
/// positive on the same launch configuration. Failure leaves native data intact.
pub(super) async fn expand_advertisement(config: &AcpAgentConfig, init: &mut Json) {
    let Some(version @ (1 | 2)) = init["protocolVersion"].as_u64() else {
        return;
    };
    let version = version as u8;
    if !VALIDATED.iter().any(|v| v.applies(init, version)) {
        return;
    }
    let Ok(Ok(probe)) = timeout(
        Duration::from_secs(5),
        inspect(config, &[version], Scope::Recheck, None),
    )
    .await
    else {
        return;
    };
    for validation in VALIDATED {
        validation.expand(init, version, &probe);
    }
}

impl Validation {
    fn expand(&self, init: &mut Json, version: u8, probe: &Inspection) {
        if !self.applies(init, version)
            || !self.applies(&probe.init, version)
            || !probe.observed.contains(&self.feature)
        {
            return;
        }
        let (parent, key) = self.feature.path(version).rsplit_once('/').unwrap();
        let Some(caps) = init.pointer_mut(parent).and_then(Json::as_object_mut) else {
            return;
        };
        let marker = match (version, self.feature) {
            (1, Capability::Acp | Capability::Http | Capability::Sse) => Json::Bool(true),
            _ => json!({}),
        };
        caps.insert(key.into(), marker);
    }
}

pub(super) struct Inspection {
    pub version: u8,
    pub init: Json,
    pub session: Json,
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
    let scope = if refresh {
        Scope::Discover(target)
    } else {
        Scope::Models
    };
    let offers: &[u8] = if configured_version == 2 {
        &[2]
    } else {
        &[2, 1]
    };
    inspect(config, offers, scope, auth).await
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

struct Probe {
    stdin: ChildStdin,
    lines: Lines<BufReader<Take<ChildStdout>>>,
    sequence: u64,
    setup: Vec<Json>,
}

fn launch(config: &AcpAgentConfig) -> Result<(Child, Probe), String> {
    let mut child = tokio::process::Command::new(config.command())
        .args(config.arguments())
        .envs(config.environment())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()
        .map_err(|e| format!("spawn {}: {e}", config.command().display()))?;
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
    Ok((child, probe))
}

async fn inspect(
    config: &AcpAgentConfig,
    mut offers: &[u8],
    scope: Scope<'_>,
    auth: Option<Json>,
) -> Result<Inspection, String> {
    let cwd = tempfile::tempdir().map_err(|err| err.to_string())?;
    loop {
        let (mut child, mut probe) = launch(config)?;
        let result = match probe.initialize(offers[0]).await {
            // A rejecting peer may exit. Retry in a fresh process only for
            // negotiation errors, not an accepted downgrade or an unrelated error.
            Err(Outcome::Rejected(-32022 | -32602)) if offers.len() > 1 => {
                offers = &offers[1..];
                drop(probe);
                let _ = child.kill().await;
                continue;
            }
            Err(why) => Err(format!("ACP{} initialize: {why}", offers[0])),
            Ok(init) => probe.inspect(init, offers, cwd.path(), scope, auth).await,
        };
        drop(probe);
        if timeout(Duration::from_secs(2), child.wait()).await.is_err() {
            let _ = child.kill().await;
        }
        return result;
    }
}

impl Probe {
    async fn initialize(&mut self, version: u8) -> Result<Json, Outcome> {
        let info = json!({"name":"roger-acp","version":env!("CARGO_PKG_VERSION")});
        let params = if version == 1 {
            json!({"protocolVersion":1,"clientInfo":info,"clientCapabilities":{}})
        } else {
            json!({"protocolVersion":2,"info":info,"capabilities":{}})
        };
        self.request("initialize", params).await
    }

    async fn inspect(
        &mut self,
        init: Json,
        offers: &[u8],
        cwd: &Path,
        scope: Scope<'_>,
        auth: Option<Json>,
    ) -> Result<Inspection, String> {
        let negotiated = negotiated(&init).ok_or("missing or invalid ACP protocolVersion")?;
        let version = offers
            .iter()
            .copied()
            .find(|&v| u16::from(v) == negotiated.as_u16())
            .ok_or_else(|| {
                format!(
                    "unexpected ACP{negotiated} reply to ACP{} initialize",
                    offers[0]
                )
            })?;
        let mut result = Inspection {
            version,
            init,
            session: Json::Null,
            observed: Vec::new(),
        };
        if let Some(params) = auth {
            let (method, key) = if version == 1 {
                ("authenticate", "id")
            } else {
                ("auth/login", "methodId")
            };
            let advertised = result.init["authMethods"]
                .as_array()
                .is_some_and(|methods| {
                    methods.iter().any(|m| {
                        m[key] == params["methodId"]
                            && (m["type"] == "agent" || (version == 1 && m.get("type").is_none()))
                    })
                });
            if !advertised {
                return Err(format!(
                    "{method}: configured method not advertised for agent auth"
                ));
            }
            self.request(method, params)
                .await
                .map_err(|why| format!("{method}: {why}"))?;
        }
        if version == 2 && !result.init["capabilities"]["session"].is_object() {
            return Ok(result);
        }
        self.setup.clear();
        result.session = self
            .request("session/new", json!({"cwd":cwd,"mcpServers":[]}))
            .await
            .unwrap_or_default();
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
            self.discover(version, cwd, scope, &mut result, &id),
        )
        .await;
        apply_setup(&mut result.session, &id, &self.setup, version);
        Ok(result)
    }

    async fn discover(
        &mut self,
        version: u8,
        cwd: &Path,
        scope: Scope<'_>,
        result: &mut Inspection,
        id: &str,
    ) {
        let close = version == 2
            || result.init["agentCapabilities"]["sessionCapabilities"]["close"].is_object();
        let check = |feature: Capability| match scope {
            Scope::Models => false,
            Scope::Discover(_) => feature.missing(&result.init, version),
            Scope::Recheck => VALIDATED
                .iter()
                .any(|v| v.feature == feature && v.applies(&result.init, version)),
        };
        let mut report = |feature: Capability, outcome| {
            if outcome == Outcome::Observed {
                result.observed.push(feature);
            }
            if let Scope::Discover(target) = scope {
                let kind = if feature.missing(&result.init, version) {
                    "unadvertised"
                } else {
                    "control"
                };
                eprintln!(
                    "roger acp: acp{version}/{target} {kind} {}: {outcome}",
                    feature.path(version)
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
        if close {
            self.close(id).await;
        }
        // When the ACP marker is missing, exercise declared alternatives on
        // their own transports. An HTTP inventory is not evidence for ACP.
        let controls = matches!(scope, Scope::Discover(_)) && check(Capability::Acp);
        for feature in [Capability::Acp, Capability::Http, Capability::Sse] {
            if feature == Capability::Sse && version == 2 {
                continue;
            }
            let advertised = result.init.pointer(feature.path(version)).is_some_and(|v| {
                if version == 1 {
                    v == true
                } else {
                    v.is_object()
                }
            });
            if check(feature) || (controls && advertised) {
                report(feature, self.probe_mcp(feature, cwd, close).await);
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
pub(super) fn current_model_id(session: &Json, version: u8) -> Option<String> {
    selected_value(session, "model", version)
        .or_else(|| session["models"]["currentModelId"].as_str())
        .or_else(|| session["currentModelId"].as_str())
        .or_else(|| session["modelId"].as_str())
        .map(str::to_owned)
}

fn selector_key(version: u8) -> &'static str {
    if version == 1 { "id" } else { "configId" }
}

fn selector_id(option: &Json, version: u8) -> Option<&str> {
    option["category"]
        .as_str()
        .or_else(|| option[selector_key(version)].as_str())
}

fn selected_value<'a>(session: &'a Json, category: &str, version: u8) -> Option<&'a str> {
    let option = session["configOptions"]
        .as_array()?
        .iter()
        .find(|o| o["type"] == "select" && selector_id(o, version) == Some(category))?;
    option["currentValue"].as_str().filter(|s| !s.is_empty())
}

fn selected_mode(session: &Json, version: u8) -> Option<&str> {
    selected_value(session, "mode", version).or_else(|| session["modes"]["currentModeId"].as_str())
}

/// Apply setup snapshots for the disposable session only. Whole selector
/// snapshots replace, and a model/mode change invalidates the previous window.
fn apply_setup(session: &mut Json, id: &str, setup: &[Json], version: u8) {
    let mut mode = selected_mode(session, version).map(str::to_owned);
    for note in setup.iter().filter(|p| p["sessionId"] == id) {
        let update = &note["update"];
        match update["sessionUpdate"].as_str() {
            Some("config_option_update") if update["configOptions"].is_array() => {
                let model = current_model_id(session, version);
                session["configOptions"] = update["configOptions"].clone();
                let new_mode = selected_value(session, "mode", version).map(str::to_owned);
                if model != current_model_id(session, version) || new_mode != mode {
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

fn flatten_values(selector: &Json) -> Vec<String> {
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
    version: u8,
) -> (
    crate::catalog::ModelCapabilities,
    crate::catalog::ModelCapabilities,
) {
    use crate::catalog::{ModeChoice, ModelCapabilities, SpeedSelector, SpeedValue};
    let mut agent = ModelCapabilities::default();
    let (prompt, present) = if version == 1 {
        (
            &init["agentCapabilities"]["promptCapabilities"],
            init["agentCapabilities"]["promptCapabilities"].is_object(),
        )
    } else {
        (
            &init["capabilities"]["session"]["prompt"],
            init["capabilities"]["session"]["prompt"].is_object(),
        )
    };
    if present {
        let image = if version == 1 {
            prompt["image"] == json!(true)
        } else {
            prompt["image"].is_object()
        };
        agent.supports_images = Some(image);
        let mut modalities = vec!["text".to_owned()];
        if image {
            modalities.push("image".to_owned());
        }
        let audio = if version == 1 {
            prompt["audio"] == json!(true)
        } else {
            prompt["audio"].is_object()
        };
        if audio {
            modalities.push("audio".to_owned());
        }
        agent.input_modalities = Some(modalities);
    }
    let mut sess = ModelCapabilities::default();
    let find = |ids: &[&str]| {
        session["configOptions"]
            .as_array()?
            .iter()
            .find(|o| selector_id(o, version).is_some_and(|id| ids.contains(&id)))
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
        && let Some(id) = speed[selector_key(version)]
            .as_str()
            .filter(|id| !id.is_empty())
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

    fn receipt(protocol: u8) -> Validation {
        Validation {
            protocol,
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
            "protocolVersion":1,
            "agentInfo":{"name":"test-agent","version":"1.0"},
            "agentCapabilities":{"mcpCapabilities":{"http":true, "_meta":{"vendor/field":7}}}
        });
        let mut result = native.clone();
        let mut probe = Inspection {
            version: 1,
            init: native.clone(),
            session: Json::Null,
            observed: vec![Capability::Http],
        };
        let valid = receipt(1);
        valid.expand(&mut result, 1, &probe);
        assert_eq!(result, native);
        probe.observed.push(Capability::Acp);
        for mismatch in [
            Validation {
                pi_evidence: "",
                ..receipt(1)
            },
            Validation {
                cellar_evidence: "",
                ..receipt(1)
            },
            Validation {
                version: "1.1",
                ..receipt(1)
            },
            receipt(2),
        ] {
            mismatch.expand(&mut result, 1, &probe);
            assert_eq!(result, native);
        }
        probe.init["agentInfo"]["version"] = json!("2.0");
        valid.expand(&mut result, 1, &probe);
        assert_eq!(result, native);
        probe.init = native.clone();
        valid.expand(&mut result, 1, &probe);
        let mut expected = native;
        expected["agentCapabilities"]["mcpCapabilities"]["acp"] = json!(true);
        assert_eq!(result, expected);
        result["agentCapabilities"]["mcpCapabilities"]["acp"] = json!(false);
        valid.expand(&mut result, 1, &probe);
        assert_eq!(result["agentCapabilities"]["mcpCapabilities"]["acp"], false);
    }

    #[test]
    fn expansion_uses_object_markers_only_inside_existing_v2_sessions() {
        let mut native = json!({"protocolVersion":2,"info":{"name":"test-agent","version":"1.0"},"capabilities":{}});
        let valid = receipt(2);
        assert!(!valid.applies(&native, 2));
        native["capabilities"]["session"] = json!({"mcp":{"stdio":{},"acp":null}});
        let probe = Inspection {
            version: 2,
            init: native.clone(),
            session: Json::Null,
            observed: vec![Capability::Acp],
        };
        let mut result = native.clone();
        valid.expand(&mut result, 2, &probe);
        native["capabilities"]["session"]["mcp"]["acp"] = json!({});
        assert_eq!(result, native);
        assert!(!Capability::Sse.missing(&native, 2));
        assert!(!valid.applies(&native, 2));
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
        result = {"protocolVersion": 1, "agentCapabilities": {}}
    elif msg.get("method") == "session/new":
        result = {"sessionId": "s", "configOptions": [{"id": "model", "type": "select",
                  "currentValue": "m", "options": [{"value": "m", "name": "M"}]}]}
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;
        let config = AcpAgentConfig::new("python3").args(["-c", peer]);
        let result = inspect(&config, &[1], Scope::Models, None).await.unwrap();
        assert_eq!(result.init["protocolVersion"], 1);
        assert_eq!(result.session["sessionId"], "s");
    }
}
