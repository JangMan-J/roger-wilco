//! `roger acp`: local ACP agent/client face over the home Roger peer.

use crate::{
    AcpAgentConfig, ProcessLauncher, ServeMode,
    catalog::{self, ListOptions, LocalAdapter, TargetRoute},
    connect_peer_stdio, serve_adaptive_v2_stdio, serve_agent_stdio, serve_catalog_stdio,
    serve_local_agent_with_mode, serve_synthesized_stdio,
};
use roger::{Client, OfferOptions, Payload, Value, canon_string, now_unix_ms, parse_json_value};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt};

const USAGE: &str = "\
usage:
  roger acp list [--json] [--refresh] [--no-probe] [--config PATH] [--cache PATH]
  roger acp open [--config PATH] [--data-dir DIR] [--socket PATH] [--id CLIENT_ID] <KEY>
  roger acp agent [--env KEY=VALUE]... [--program PROGRAM] [--arg ARG]...
                  [--synthesize] [-- PROGRAM [ARG]...]
  roger acp serve [--data-dir DIR] [--socket PATH] [--id CLIENT_ID]
                  [--env KEY=VALUE]... [--discoverable[=1|2]] [--discover-group GROUP]
                  [--synthesize] [-- PROGRAM [ARG]...]
  roger acp connect [--data-dir DIR] [--socket PATH] [--id CLIENT_ID] (--local | --peer ID32)

list/open work directly against local harnesses without wilco; remote entries
in targets.json use peer/target routes on demand.
--local routes to roger acp serve on this peer.sock without pairing.
agent and serve default to the local peer and `ROGER_ACP_AGENT` (or `agy acp --process-per-session`).
--discoverable advertises ACP1/ACP2 in lfg.acp1/lfg.acp2 with a 5m TTL, negotiating the
version with the agent unless 1 or 2 is given.";

struct HomeOptions {
    data_dir: Option<PathBuf>,
    socket: Option<PathBuf>,
    id: Option<String>,
}

impl HomeOptions {
    fn new() -> Self {
        Self {
            data_dir: None,
            socket: None,
            id: None,
        }
    }
}

fn next_value(it: &mut std::slice::Iter<'_, String>, flag: &str) -> Result<String, String> {
    it.next()
        .cloned()
        .ok_or_else(|| format!("missing value for {flag}"))
}

fn parse_env_kv(text: &str) -> Result<(String, String), String> {
    let (name, value) = text
        .split_once('=')
        .ok_or_else(|| format!("--env expects KEY=VALUE, got {text:?}"))?;
    if name.is_empty() {
        return Err(format!("--env key is empty in {text:?}"));
    }
    Ok((name.to_string(), value.to_string()))
}

fn default_agent() -> (String, Vec<String>) {
    if let Ok(spec) = std::env::var("ROGER_ACP_AGENT") {
        let mut parts = spec.split_whitespace();
        if let Some(program) = parts.next() {
            return (
                program.to_string(),
                parts.map(str::to_string).collect::<Vec<_>>(),
            );
        }
    }
    (
        "agy".to_string(),
        vec!["acp".to_string(), "--process-per-session".to_string()],
    )
}

#[test]
fn default_agent_isolates_sessions() {
    if std::env::var_os("ROGER_ACP_AGENT").is_some() {
        // Isolate the override without mutating the other tests' environment.
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env_remove("ROGER_ACP_AGENT")
            .arg("default_agent_isolates_sessions")
            .status()
            .unwrap();
        assert!(status.success());
    } else {
        let (program, args) = default_agent();
        assert_eq!(program, "agy");
        assert_eq!(args, ["acp", "--process-per-session"]);
    }
}

fn parse_agent(args: &[String]) -> Result<(AcpAgentConfig, bool), String> {
    let mut program = None;
    let mut cmd_args = Vec::new();
    let mut env = Vec::new();
    let mut synthesize = false;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--env" => {
                let value = next_value(&mut it, "--env")?;
                env.push(parse_env_kv(&value)?);
            }
            "--program" => program = Some(next_value(&mut it, "--program")?),
            "--arg" => cmd_args.push(next_value(&mut it, "--arg")?),
            "--synthesize" => synthesize = true,
            "--" => {
                let rest: Vec<String> = it.cloned().collect();
                if rest.is_empty() {
                    return Err("missing program after --".into());
                }
                if program.is_some() {
                    return Err("use either --program or -- PROGRAM".into());
                }
                program = Some(rest[0].clone());
                cmd_args.extend(rest[1..].iter().cloned());
                break;
            }
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    let (program, default_args) = match program {
        Some(program) => (program, Vec::new()),
        None => default_agent(),
    };
    if cmd_args.is_empty() {
        cmd_args = default_args;
    }
    Ok((
        AcpAgentConfig::new(program).args(cmd_args).envs(env),
        synthesize,
    ))
}

const DISCOVERY_TTL_MS: i64 = 300_000;

struct ServeArgs {
    home: HomeOptions,
    config: AcpAgentConfig,
    discover: Option<DiscoveryArg>,
    synthesize: bool,
    acp_version: Option<i64>,
}

struct DiscoveryArg {
    acp_version: Option<i64>,
    group: Option<String>,
}

struct Discovery {
    acp_version: i64,
    group: String,
    models: Vec<(String, String, catalog::ModelCapabilities)>,
}

fn parse_acp_version(raw: &str) -> Option<i64> {
    match raw
        .trim()
        .trim_start_matches('=')
        .to_ascii_lowercase()
        .as_str()
    {
        "1" | "v1" | "acp1" => Some(1),
        "2" | "v2" | "acp2" => Some(2),
        _ => None,
    }
}

fn parse_serve(args: &[String]) -> Result<ServeArgs, String> {
    let mut home = HomeOptions::new();
    let mut agent_args = Vec::new();
    let mut discover = false;
    let mut synthesize = false;
    let mut acp_version: Option<i64> = None;
    let mut explicit_group: Option<String> = None;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--data-dir" => {
                home.data_dir = Some(PathBuf::from(next_value(&mut it, "--data-dir")?));
            }
            "--socket" => home.socket = Some(PathBuf::from(next_value(&mut it, "--socket")?)),
            "--id" => home.id = Some(next_value(&mut it, "--id")?),
            "--discoverable" => {
                discover = true;
                if let Some(next) = it.clone().next()
                    && let Some(v) = parse_acp_version(next)
                {
                    acp_version = Some(v);
                    it.next();
                }
            }
            arg if arg.starts_with("--discoverable=") => {
                discover = true;
                let raw = arg.split_once('=').map(|(_, v)| v).unwrap_or("");
                acp_version = Some(
                    parse_acp_version(raw)
                        .ok_or_else(|| format!("--discoverable expects 1 or 2, got {raw:?}"))?,
                );
            }
            "--acp-version" => {
                let raw = next_value(&mut it, "--acp-version")?;
                acp_version = Some(
                    parse_acp_version(&raw)
                        .ok_or_else(|| format!("--acp-version expects 1 or 2, got {raw:?}"))?,
                );
            }
            "--discover-group" => {
                explicit_group = Some(next_value(&mut it, "--discover-group")?);
                discover = true;
            }
            "--synthesize" => synthesize = true,
            "--env" | "--program" | "--arg" => {
                agent_args.push(arg.clone());
                agent_args.push(next_value(&mut it, arg)?);
            }
            "--" => {
                agent_args.push("--".to_string());
                agent_args.extend(it.cloned());
                break;
            }
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    let (config, agent_synthesize) = parse_agent(&agent_args)?;
    Ok(ServeArgs {
        home,
        config,
        discover: discover.then_some(DiscoveryArg {
            acp_version,
            group: explicit_group,
        }),
        synthesize: synthesize || agent_synthesize,
        acp_version,
    })
}

fn parse_connect(args: &[String]) -> Result<(HomeOptions, String), String> {
    let mut home = HomeOptions::new();
    let mut peer = None;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--data-dir" => {
                home.data_dir = Some(PathBuf::from(next_value(&mut it, "--data-dir")?));
            }
            "--socket" => home.socket = Some(PathBuf::from(next_value(&mut it, "--socket")?)),
            "--id" => home.id = Some(next_value(&mut it, "--id")?),
            "--local" | "--peer" if peer.is_some() => {
                return Err("choose exactly one of --local or --peer ID32".into());
            }
            "--local" => peer = Some("local".to_owned()),
            "--peer" => peer = Some(next_value(&mut it, "--peer")?),
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    let peer = peer.ok_or_else(|| format!("missing --local or --peer\n{USAGE}"))?;
    Ok((home, peer))
}

async fn open_home_client(home: HomeOptions) -> Result<Client, String> {
    let data_dir = roger::resolve_data_dir(home.data_dir).map_err(|e| e.to_string())?;
    let socket = roger::resolve_socket_path(home.socket, &data_dir);
    if let Some(id) = home.id {
        return Client::open(&data_dir, &socket, &id)
            .await
            .map_err(|e| e.to_string());
    }
    let identities = roger::list_identities(&data_dir, None)
        .await
        .map_err(|e| e.to_string())?;
    // Each client holds its mailbox lock. A local server and its callers
    // share the home directory, but need independent identities.
    for identity in identities {
        match Client::open(&data_dir, &socket, &identity.id).await {
            Ok(client) => return Ok(client),
            Err(roger::Error::Io(e)) if e.kind() == std::io::ErrorKind::WouldBlock => continue,
            Err(e) => return Err(e.to_string()),
        }
    }
    Client::create(&data_dir, &socket)
        .await
        .map_err(|e| e.to_string())
}

async fn run_agent(args: &[String]) -> Result<(), String> {
    let (config, synthesize) = parse_agent(args)?;
    let served = if synthesize {
        serve_synthesized_stdio(config).await
    } else {
        serve_agent_stdio(config).await
    };
    served.map_err(|e| format!("stdio ACP agent: {e}"))
}

async fn negotiate_acp_version(config: &AcpAgentConfig) -> Option<i64> {
    for probe_version in [2i64, 1] {
        let params = if probe_version == 1 {
            r#"{"protocolVersion":1,"clientInfo":{"name":"roger-acp","version":"0"},"clientCapabilities":{}}"#
        } else {
            r#"{"protocolVersion":2,"info":{"name":"roger-acp","version":"0"},"capabilities":{}}"#
        };
        let message = format!(
            "{{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{params}}}\n"
        );
        let mut command = tokio::process::Command::new(config.command());
        command
            .args(config.arguments())
            .envs(config.environment())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .kill_on_drop(true);
        let Ok(mut child) = command.spawn() else {
            continue;
        };
        let (Some(mut stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
            let _ = child.start_kill();
            continue;
        };
        let reply = tokio::time::timeout(Duration::from_secs(5), async {
            stdin.write_all(message.as_bytes()).await.ok()?;
            stdin.flush().await.ok()?;
            let mut reader = tokio::io::BufReader::new(stdout);
            // Notifications may precede the reply; skip them within the deadline.
            for _ in 0..64 {
                let mut line = String::new();
                if reader.read_line(&mut line).await.ok()? == 0 {
                    return None;
                }
                let Ok(value) = parse_json_value(line.trim()) else {
                    continue;
                };
                if value.get("id").and_then(Value::as_i64) == Some(1)
                    && (value.get("result").is_some() || value.get("error").is_some())
                {
                    return Some(line);
                }
            }
            None
        })
        .await
        .ok()
        .flatten();
        let _ = child.start_kill();
        let _ = child.wait().await;
        let Some(line) = reply else {
            continue;
        };
        let Some(version) = parse_json_value(line.trim())
            .ok()
            .and_then(|v| {
                v.get("result")
                    .and_then(|r| r.get("protocolVersion"))
                    .and_then(Value::as_i64)
            })
            .filter(|v| *v == 1 || *v == 2)
        else {
            continue;
        };
        return Some(version);
    }
    None
}

async fn local_nick(client: &Client) -> Option<String> {
    let status = client.status().await.ok()?;
    let clients = status.get("clients").and_then(Value::as_arr)?;
    clients.iter().find_map(|c| {
        (c.get("id").and_then(Value::as_str) == Some(client.id()))
            .then(|| c.get("nick").and_then(Value::as_str).map(str::to_string))
            .flatten()
    })
}

fn qualify_group(group: &str, home: &str) -> String {
    let first = group.split('.').next().unwrap_or("");
    if roger::is_id32(first) {
        group.to_string()
    } else {
        format!("{home}.{}", group.trim_start_matches('.'))
    }
}

/// One disposable probe of the local agent's model choices and capabilities;
/// empty on failure. The same payload feeds catalog rows and offer models.
async fn probe_offer_models(
    config: &AcpAgentConfig,
) -> Vec<(String, String, catalog::ModelCapabilities)> {
    match crate::probe::catalog(config, 1, "local", false, None).await {
        Ok(inspection) => {
            let models = catalog::extract_catalog_models(
                &inspection.init,
                &inspection.session,
                inspection.version,
            );
            let (agent, sess, current) = catalog::capabilities_from_inspection(
                &inspection.init,
                &inspection.session,
                &inspection.setup,
                inspection.version,
            );
            models
                .into_iter()
                .map(|model| {
                    let caps = catalog::ModelCapabilities::for_model(
                        &agent,
                        &sess,
                        current.as_deref(),
                        &model.id,
                    );
                    (model.id, model.name, caps)
                })
                .collect()
        }
        Err(_) => Vec::new(),
    }
}

fn json_to_value(json: &serde_json::Value) -> Value {
    match json {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Bool(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Value::Int(i)
            } else {
                Value::str(n.to_string().as_str())
            }
        }
        serde_json::Value::String(s) => Value::str(s.as_str()),
        serde_json::Value::Array(arr) => Value::Arr(arr.iter().map(json_to_value).collect()),
        serde_json::Value::Object(obj) => Value::Obj(
            obj.iter()
                .map(|(k, v)| (k.clone(), json_to_value(v)))
                .collect(),
        ),
    }
}

fn discovery_body(
    discovery: &Discovery,
    host: &str,
    id: &str,
    nick: Option<&str>,
    expires_ms: i64,
) -> Result<String, String> {
    let mut pairs = vec![
        ("acp".to_string(), Value::Int(discovery.acp_version)),
        ("peer".to_string(), Value::str(host)),
        ("id".to_string(), Value::str(id)),
        ("nick".to_string(), nick.map_or(Value::Null, Value::str)),
        ("expires_ms".to_string(), Value::Int(expires_ms)),
    ];
    if !discovery.models.is_empty() {
        pairs.push((
            "models".to_string(),
            Value::Arr(
                discovery
                    .models
                    .iter()
                    .map(|(model_id, name, caps)| {
                        let mut fields = vec![
                            ("id".to_string(), Value::str(model_id.as_str())),
                            ("name".to_string(), Value::str(name.as_str())),
                        ];
                        if let serde_json::Value::Object(extra) =
                            serde_json::to_value(caps).unwrap_or_default()
                        {
                            for (k, v) in extra {
                                fields.push((k, json_to_value(&v)));
                            }
                        }
                        Value::Obj(fields)
                    })
                    .collect(),
            ),
        ));
    }
    canon_string(&Value::Obj(pairs)).map_err(|e| e.to_string())
}

async fn open_discovery_offer(client: &Client, discovery: &Discovery) -> Result<String, String> {
    let host = client.home_peer().to_string();
    let expires_ms = now_unix_ms().map_err(|e| e.to_string())? + DISCOVERY_TTL_MS;
    let nick = local_nick(client).await;
    let body = discovery_body(discovery, &host, client.id(), nick.as_deref(), expires_ms)?;
    let group = qualify_group(&discovery.group, &host);
    let outcome = client
        .open_offer(
            &host,
            OfferOptions {
                ttl_ms: Some(DISCOVERY_TTL_MS),
                payload: Some(Payload::Body(&body)),
                group: Some(&group),
                publish: Some(true),
                ..OfferOptions::default()
            },
        )
        .await
        .map_err(|e| format!("open discovery offer: {e}"))?;
    if let Some(pub_res) = &outcome.publication
        && let Err((code, reason)) = &pub_res.result
    {
        eprintln!("roger acp: discovery publication failed: {code}: {reason}");
    }
    outcome
        .opening
        .get("proof")
        .and_then(|p| p.get("body"))
        .and_then(|b| b.get("id"))
        .or_else(|| outcome.opening.get("id"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .ok_or_else(|| "discovery offer returned no id".to_string())
}

async fn run_serve(args: &[String]) -> Result<(), String> {
    let ServeArgs {
        home,
        config,
        discover,
        synthesize,
        acp_version,
    } = parse_serve(args)?;
    let client = open_home_client(home).await?;
    let Some(discovery_arg) = discover else {
        let mode = if synthesize {
            ServeMode::SynthesizeV2
        } else if acp_version == Some(2) {
            ServeMode::AdaptiveV2
        } else {
            ServeMode::Auto
        };
        return serve_local_agent_with_mode(&client, ProcessLauncher::new(config), mode)
            .await
            .map_err(|e| format!("ACP serve through home peer: {e}"));
    };
    let detected = negotiate_acp_version(&config).await;
    let mut acp_version = match discovery_arg.acp_version {
        Some(version) => version,
        None => {
            if detected.is_none() {
                eprintln!("roger acp: could not negotiate ACP version; assuming ACP1");
            }
            detected.unwrap_or(1)
        }
    };
    // A v2 advertisement probes v2 first and adapts in-band: native v2 when
    // the target speaks it, synthesis over a v1 target on the same connection.
    let mode = if synthesize {
        acp_version = 2;
        ServeMode::SynthesizeV2
    } else if acp_version == 2 {
        ServeMode::AdaptiveV2
    } else {
        ServeMode::Auto
    };
    let models = probe_offer_models(&config).await;
    let group = discovery_arg
        .group
        .or_else(|| {
            std::env::var("ROGER_ACP_DISCOVERY_GROUP")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or_else(|| format!("lfg.acp{acp_version}"));
    let discovery = Discovery {
        acp_version,
        group,
        models,
    };
    let host = client.home_peer().to_string();
    let qualified = qualify_group(&discovery.group, &host);
    let local = qualified
        .strip_prefix(&format!("{host}."))
        .unwrap_or(&qualified);
    if let Err(e) = client.create_group(local, None).await
        && e.code() != Some("conflict")
    {
        eprintln!("roger acp: discovery group: {e}");
    }
    let serve = serve_local_agent_with_mode(&client, ProcessLauncher::new(config), mode);
    tokio::pin!(serve);
    // no-poll: renew the expiring discovery offer, not a check for peer activity.
    let mut refresh = tokio::time::interval(Duration::from_millis((DISCOVERY_TTL_MS / 2) as u64));
    let mut offer: Option<String> = None;
    let result = loop {
        tokio::select! {
            res = &mut serve => break res.map_err(|e| format!("ACP serve through home peer: {e}")),
            _ = tokio::signal::ctrl_c() => break Ok(()),
            _ = refresh.tick() => {
                match open_discovery_offer(&client, &discovery).await {
                    Ok(id) => {
                        if let Some(old) = offer.replace(id) {
                            let _ = client.close(&host, &old, None).await;
                        }
                    }
                    Err(e) => eprintln!("roger acp: discovery: {e}"),
                }
            }
        }
    };
    if let Some(old) = offer {
        let _ = client.close(&host, &old, None).await;
    }
    result
}

async fn run_connect(args: &[String]) -> Result<(), String> {
    let (home, peer) = parse_connect(args)?;
    let client = open_home_client(home).await?;
    connect_peer_stdio(&client, &peer).await
}

async fn run_list(args: &[String]) -> Result<(), String> {
    let mut json_out = false;
    let mut opts = ListOptions::default();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--json" => json_out = true,
            "--refresh" => opts.refresh = true,
            "--no-probe" => opts.no_probe = true,
            "--config" => opts.config_path = Some(PathBuf::from(next_value(&mut it, "--config")?)),
            "--cache" => opts.cache_path = Some(PathBuf::from(next_value(&mut it, "--cache")?)),
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    let listing = catalog::list_with_synthesis(&opts).await?;
    if json_out {
        println!(
            "{}",
            serde_json::to_string(&listing).map_err(|e| e.to_string())?
        );
    } else {
        for row in &listing.models {
            println!(
                "{}\tACP{}\t{}\t{}\t{}",
                row.key, row.acp_version, row.harness_label, row.display_name, row.transport
            );
        }
    }
    Ok(())
}

async fn run_open(args: &[String]) -> Result<(), String> {
    let mut config_path = None;
    let mut home = HomeOptions::new();
    let mut key: Option<String> = None;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--config" => config_path = Some(PathBuf::from(next_value(&mut it, "--config")?)),
            "--data-dir" => {
                home.data_dir = Some(PathBuf::from(next_value(&mut it, "--data-dir")?));
            }
            "--socket" => home.socket = Some(PathBuf::from(next_value(&mut it, "--socket")?)),
            "--id" => home.id = Some(next_value(&mut it, "--id")?),
            other if other.starts_with('-') => {
                return Err(format!("unknown argument {other:?}\n{USAGE}"));
            }
            other => {
                if key.is_some() {
                    return Err(format!("unexpected extra argument {other:?}\n{USAGE}"));
                }
                key = Some(other.to_owned());
            }
        }
    }
    let key = key.ok_or_else(|| format!("missing <KEY> for open\n{USAGE}"))?;
    // `acp2/<t>/<m>` for a target with only an ACP1 entry opens that target
    // behind the v1->v2 synthesis. A native ACP2 entry always wins.
    let (plan, synthesize) = match catalog::resolve_open(&key, config_path.as_deref()) {
        Ok(plan) => (plan, false),
        // Synthesis runs where the v1 process runs: local targets only. A
        // remote ACP2 route belongs to the serving host.
        Err(native) => match key.strip_prefix("acp2/").and_then(|rest| {
            catalog::resolve_open(&format!("acp1/{rest}"), config_path.as_deref())
                .ok()
                .filter(|v1| matches!(v1.target.route, TargetRoute::Local { .. }))
        }) {
            Some(v1) => (v1, true),
            None => return Err(native),
        },
    };
    match &plan.target.route {
        TargetRoute::Local { .. } => {
            let (adapter, config) = plan
                .target
                .local_config()
                .ok_or_else(|| format!("target {:?} has no local command", plan.target.id))?;
            match adapter {
                LocalAdapter::Acp if synthesize => serve_adaptive_v2_stdio(config)
                    .await
                    .map_err(|e| format!("open {key}: {e}")),
                LocalAdapter::Acp => serve_catalog_stdio(config, plan.target.acp_version)
                    .await
                    .map_err(|e| format!("open {key}: {e}")),
            }
        }
        TargetRoute::Remote {
            peer,
            target,
            data_dir,
            socket,
        } => {
            if home.data_dir.is_none() {
                home.data_dir = data_dir.clone();
            }
            if home.socket.is_none() {
                home.socket = socket.clone();
            }
            let route = target
                .as_ref()
                .map_or_else(|| peer.clone(), |t| format!("{peer}/{t}"));
            let client = open_home_client(home).await?;
            connect_peer_stdio(&client, &route).await
        }
    }
}

async fn dispatch(args: &[String]) -> Result<(), String> {
    let Some((command, rest)) = args.split_first() else {
        return Err(format!("missing command\n{USAGE}"));
    };
    match command.as_str() {
        "-h" | "--help" => {
            println!("{USAGE}");
            Ok(())
        }
        "list" => run_list(rest).await,
        "open" => run_open(rest).await,
        "agent" => run_agent(rest).await,
        "serve" => run_serve(rest).await,
        "connect" => run_connect(rest).await,
        other => Err(format!("unknown command {other:?}\n{USAGE}")),
    }
}

/// Run `roger acp` with the arguments after the subcommand and return its exit status.
pub fn run(args: &[String]) -> i32 {
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("roger acp: runtime: {e}");
            return 1;
        }
    };
    let connecting = args
        .first()
        .is_some_and(|arg| matches!(arg.as_str(), "connect" | "open"));
    let result = rt.block_on(dispatch(args));
    // A server disconnect ends the bridge even if the caller still holds stdin
    // open. Tokio's blocking stdin read cannot be cancelled by dropping it.
    if connecting || result.is_err() {
        rt.shutdown_background();
    }
    match result {
        Ok(()) => 0,
        Err(e) => {
            eprintln!("{e}");
            2
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOTIFY_FIRST: &str = r#"
import json, sys
print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
    "sessionId": "s1", "update": {"sessionUpdate": "config_option_update", "configOptions": []}}}), flush=True)
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {
            "protocolVersion": 1, "agentInfo": {"name": "notify-first", "version": "1"},
            "agentCapabilities": {}}}), flush=True)
"#;

    #[tokio::test]
    async fn negotiate_skips_notifications_before_the_initialize_reply() {
        let config = AcpAgentConfig::new("python3").args(vec![
            "-u".to_string(),
            "-c".to_string(),
            NOTIFY_FIRST.to_string(),
        ]);
        assert_eq!(negotiate_acp_version(&config).await, Some(1));
    }

    #[test]
    fn discovery_body_renders_models_only_when_probed() {
        let mut discovery = Discovery {
            acp_version: 2,
            group: "lfg.acp2".to_string(),
            models: Vec::new(),
        };
        let empty =
            parse_json_value(&discovery_body(&discovery, "host", "id", None, 1).unwrap()).unwrap();
        assert!(empty.get("models").is_none());
        discovery.models = vec![(
            "family/one".to_string(),
            "One".to_string(),
            catalog::ModelCapabilities::default(),
        )];
        let full =
            parse_json_value(&discovery_body(&discovery, "host", "id", None, 1).unwrap()).unwrap();
        let models = full.get("models").and_then(Value::as_arr).unwrap();
        assert_eq!(
            models[0].get("id").and_then(Value::as_str),
            Some("family/one")
        );
        assert_eq!(models[0].get("name").and_then(Value::as_str), Some("One"));
    }
}
