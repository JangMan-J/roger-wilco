//! `roger acpx`: local ACP agent/client face over the home Roger peer.

use crate::{
    AcpAgentConfig, HookSpec, ProcessLauncher, ServeMode,
    catalog::{self, ListOptions, LocalAdapter, TargetRoute},
    connect_peer_stdio,
    hooks::{self, HOOK_BODY_LIMIT, HookEndpoint},
    serve_connection, serve_local, stdio,
};
use roger::{Client, OfferOptions, Payload, Value, canon_string, now_unix_ms};
use std::time::Duration;
use std::{
    io::{Read, Write},
    path::PathBuf,
};

const USAGE: &str = "\
usage:
  roger acpx list [--json] [--target ID [--candidate MODEL]] [--refresh] [--no-probe] [--config PATH] [--cache PATH]
  roger acpx list --stream [--target ID] [--config PATH] [--cache PATH]
  roger acpx open [--config PATH] [--data-dir DIR] [--socket PATH] [--id CLIENT_ID] [--agent-default | --managed [--binding NAME]] <KEY>
  roger acpx owner --key KEY [--config PATH] [--state DIR] [--binding NAME] [--terminate]
  roger acpx msp -- PROGRAM [ARG]...    Translate an MSP stdio host to ACPv2
  roger acpx cascade -- PROGRAM [ARG]... Translate a cascade loopback host to ACPv2
  roger acpx agent [--env KEY=VALUE]... [--program PROGRAM] [--arg ARG]...
                  [--synthesize] [-- PROGRAM [ARG]...]
  roger acpx serve [--data-dir DIR] [--socket PATH] [--id CLIENT_ID]
                  [--env KEY=VALUE]... [--discoverable[=acpx|x|2]] [--discover-group GROUP]
                  [--synthesize] [-- PROGRAM [ARG]...]
  roger acpx connect [--data-dir DIR] [--socket PATH] [--id CLIENT_ID] (--local | --peer ID32)
  roger acpx hook --endpoint PATH

roger acp remains accepted as an alias for roger acpx.
list/open work directly against local agents without wilco; remote entries
in targets.json use peer/target routes on demand.
Use <target>/<model> or acpx/<target>/<model> for open.
For a local row with agent_default:true, open --agent-default <target>/default leaves model selection to the agent.
The subagents setting defaults to false for open and true for agent and serve.
--local routes to roger acpx serve on this peer.sock without pairing.
agent and serve default to the local peer and `ROGER_ACP_AGENT`.
Use --target ID [--config PATH] instead of a program to launch a configured local target.
--discoverable advertises ACPx in lfg.acpx for 5m, using native v2 or adapting a v1 agent.
--discover-group or ROGER_ACP_DISCOVERY_GROUP overrides the group.";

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

struct Launch {
    config: AcpAgentConfig,
    auth: Option<serde_json::Value>,
    hooks: Option<HookSpec>,
    allow_subagents: bool,
}

fn parse_agent(args: &[String]) -> Result<(Launch, bool), String> {
    let mut target = None;
    let mut config_path = None;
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
            "--target" => target = Some(next_value(&mut it, arg)?),
            "--config" => config_path = Some(PathBuf::from(next_value(&mut it, arg)?)),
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
    if let Some(id) = target {
        if program.is_some() || !cmd_args.is_empty() {
            return Err("--target cannot be combined with a program or --arg".into());
        }
        let target = catalog::load_targets(config_path.as_deref())?
            .into_iter()
            .filter(|t| t.id == id)
            .max_by_key(|t| t.acp_version)
            .ok_or_else(|| format!("no target named {id:?}"))?;
        let (_, config) = target
            .local_config()
            .ok_or_else(|| format!("target {id:?} is not local"))?;
        return Ok((
            Launch {
                config: config.envs(env),
                auth: target.auth_request(),
                hooks: target.hooks,
                allow_subagents: target.subagents.unwrap_or(true),
            },
            synthesize,
        ));
    }
    if config_path.is_some() {
        return Err("--config requires --target".into());
    }
    let (program, default_args) = match program {
        Some(program) => (program, Vec::new()),
        None => default_agent(),
    };
    if cmd_args.is_empty() {
        cmd_args = default_args;
    }
    Ok((
        Launch {
            config: AcpAgentConfig::new(program).args(cmd_args).envs(env),
            auth: None,
            hooks: None,
            allow_subagents: true,
        },
        synthesize,
    ))
}

const DISCOVERY_TTL_MS: i64 = 300_000;

struct ServeArgs {
    home: HomeOptions,
    launch: Launch,
    discover_group: Option<String>,
    mode: ServeMode,
}

fn is_acpx(raw: &str) -> bool {
    matches!(raw.trim().to_ascii_lowercase().as_str(), "acpx" | "x" | "2")
}

fn parse_serve(args: &[String]) -> Result<ServeArgs, String> {
    let mut home = HomeOptions::new();
    let mut agent_args = Vec::new();
    let mut discover = false;
    let mut synthesize = false;
    let mut wire_version = None;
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
                if it.as_slice().first().is_some_and(|v| is_acpx(v)) {
                    it.next();
                }
            }
            arg if arg.starts_with("--discoverable=") => {
                let raw = &arg["--discoverable=".len()..];
                if !is_acpx(raw) {
                    return Err(format!("--discoverable expects acpx, x or 2, got {raw:?}"));
                }
                discover = true;
            }
            "--acp-version" => {
                let raw = next_value(&mut it, arg)?;
                wire_version = Some(match raw.as_str() {
                    "1" | "v1" => 1,
                    "v2" => 2,
                    _ if is_acpx(&raw) => 2,
                    _ => return Err(format!("--acp-version expects 1 or 2, got {raw:?}")),
                });
            }
            "--discover-group" => {
                explicit_group = Some(next_value(&mut it, "--discover-group")?);
                discover = true;
            }
            "--synthesize" => synthesize = true,
            "--env" | "--program" | "--arg" | "--target" | "--config" => {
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
    let (launch, agent_synthesize) = parse_agent(&agent_args)?;
    if discover && wire_version == Some(1) {
        return Err("ACPx discovery requires a v2 client connection".into());
    }
    let mode = if synthesize || agent_synthesize {
        ServeMode::SynthesizeV2
    } else if discover || wire_version == Some(2) {
        ServeMode::AdaptiveV2
    } else {
        ServeMode::Auto
    };
    let discover_group = discover.then(|| {
        explicit_group
            .or_else(|| {
                std::env::var("ROGER_ACP_DISCOVERY_GROUP")
                    .ok()
                    .filter(|s| !s.trim().is_empty())
            })
            .unwrap_or_else(|| "lfg.acpx".into())
    });
    Ok(ServeArgs {
        home,
        launch,
        discover_group,
        mode,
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
    let (
        Launch {
            config,
            hooks,
            auth,
            allow_subagents,
        },
        synthesize,
    ) = parse_agent(args)?;
    let mode = if synthesize {
        ServeMode::SynthesizeV2
    } else {
        ServeMode::Auto
    };
    let served = serve_connection(
        stdio(),
        config,
        mode,
        auth,
        hooks.as_ref(),
        allow_subagents,
        None,
        None,
    )
    .await;
    served.map_err(|e| format!("stdio ACP agent: {e}"))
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
    models: &[(String, String, catalog::ModelCapabilities)],
    host: &str,
    id: &str,
    nick: Option<&str>,
    expires_ms: i64,
) -> Result<String, String> {
    let mut pairs = vec![
        // The advertised version describes the client connection, not the upstream probe.
        ("acp".to_string(), Value::Int(2)),
        ("peer".to_string(), Value::str(host)),
        ("id".to_string(), Value::str(id)),
        ("nick".to_string(), nick.map_or(Value::Null, Value::str)),
        ("expires_ms".to_string(), Value::Int(expires_ms)),
    ];
    if !models.is_empty() {
        pairs.push((
            "models".to_string(),
            Value::Arr(
                models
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

async fn open_discovery_offer(client: &Client, group: &str, body: &str) -> Result<String, String> {
    let host = client.home_peer().to_string();
    let outcome = client
        .open_offer(
            &host,
            OfferOptions {
                ttl_ms: Some(DISCOVERY_TTL_MS),
                payload: Some(Payload::Body(body)),
                group: Some(group),
                publish: Some(true),
                ..OfferOptions::default()
            },
        )
        .await
        .map_err(|e| format!("open discovery offer: {e}"))?;
    if let Some(pub_res) = &outcome.publication
        && let Err((code, reason)) = &pub_res.result
    {
        eprintln!("roger acpx: discovery publication failed: {code}: {reason}");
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
        launch:
            Launch {
                config,
                hooks,
                auth,
                allow_subagents,
            },
        discover_group,
        mode,
    } = parse_serve(args)?;
    let client = open_home_client(home).await?;
    let Some(group) = discover_group else {
        return until_shutdown(async {
            serve_local(
                &client,
                ProcessLauncher::new(config),
                mode,
                auth,
                hooks,
                allow_subagents,
            )
            .await
            .map_err(|e| format!("ACP serve through home peer: {e}"))
        })
        .await;
    };
    let stop = shutdown_signal();
    tokio::pin!(stop);
    let models = tokio::select! {
        biased;
        result = &mut stop => return result,
        models = probe_offer_models(&config) => models,
    };
    let host = client.home_peer().to_string();
    let group = qualify_group(&group, &host);
    let local = group.strip_prefix(&format!("{host}.")).unwrap_or(&group);
    if let Err(e) = client.create_group(local, None).await
        && e.code() != Some("conflict")
    {
        eprintln!("roger acpx: discovery group: {e}");
    }
    let mut offer = None;
    let mut serve = Box::pin(serve_local(
        &client,
        ProcessLauncher::new(config),
        mode,
        auth,
        hooks,
        allow_subagents,
    ));
    // no-poll: renew the expiring discovery offer, not a check for peer activity.
    let mut refresh = tokio::time::interval(Duration::from_millis((DISCOVERY_TTL_MS / 2) as u64));
    let result = loop {
        tokio::select! {
            res = &mut serve => break res.map_err(|e| format!("ACP serve through home peer: {e}")),
            result = &mut stop => break result,
            _ = refresh.tick() => {
                let expires = match now_unix_ms() {
                    Ok(now) => now + DISCOVERY_TTL_MS,
                    Err(e) => break Err(e.to_string()),
                };
                let nick = local_nick(&client).await;
                let body = match discovery_body(&models, &host, client.id(), nick.as_deref(), expires) {
                    Ok(body) => body,
                    Err(e) => break Err(e),
                };
                match open_discovery_offer(&client, &group, &body).await {
                    Ok(id) => {
                        if let Some(old) = offer.replace(id) {
                            let _ = client.close(&host, &old, None).await;
                        }
                    }
                    Err(e) => eprintln!("roger acpx: discovery {group}: {e}"),
                }
            }
        }
    };
    // Stop the targets before awaiting any network cleanup.
    drop(serve);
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

async fn run_owner_cli(args: &[String]) -> Result<(), String> {
    let mut key = None;
    let mut config_path = None;
    let mut binding = None;
    let mut terminate = false;
    let mut state = None;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--terminate" => terminate = true,
            "--binding" => binding = Some(next_value(&mut it, "--binding")?),
            "--key" => key = Some(next_value(&mut it, "--key")?),
            "--config" => config_path = Some(PathBuf::from(next_value(&mut it, "--config")?)),
            "--state" => state = Some(PathBuf::from(next_value(&mut it, "--state")?)),
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    let key = key.ok_or_else(|| format!("missing --key for owner\n{USAGE}"))?;
    let state = match state {
        Some(s) => s,
        None => crate::owner::state_dir()?,
    };
    if terminate {
        return crate::owner::connect_owner(
            &key,
            config_path.as_deref(),
            &state,
            binding.as_deref(),
            true,
        )
        .await;
    }
    crate::owner::run_owner(&key, config_path.as_deref(), &state, binding.as_deref()).await
}

async fn run_list(args: &[String]) -> Result<(), String> {
    let mut json_out = false;
    let mut stream = false;
    let mut opts = ListOptions::default();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--json" => json_out = true,
            "--stream" => stream = true,
            "--refresh" => opts.refresh = true,
            "--no-probe" => opts.no_probe = true,
            "--candidate" => {
                if opts
                    .candidate
                    .replace(next_value(&mut it, "--candidate")?)
                    .is_some()
                {
                    return Err("list expects one --candidate MODEL".into());
                }
            }
            "--target" => {
                let id = next_value(&mut it, "--target")?;
                if id.is_empty() || opts.target.is_some() {
                    return Err("list expects one nonempty --target ID".into());
                }
                opts.target = Some(id);
            }
            "--config" => opts.config_path = Some(PathBuf::from(next_value(&mut it, "--config")?)),
            "--cache" => opts.cache_path = Some(PathBuf::from(next_value(&mut it, "--cache")?)),
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    if opts.candidate.is_some() && !json_out {
        return Err("--candidate requires --json".into());
    }
    if stream {
        if opts.refresh || opts.no_probe || opts.candidate.is_some() {
            return Err("--stream excludes --refresh, --no-probe and --candidate".into());
        }
        // A reader that leaves early does not stop the probes: they still fill the cache.
        return catalog::stream_catalog(&opts, |event| {
            if let Ok(line) = serde_json::to_string(&event) {
                let mut out = std::io::stdout().lock();
                let _ = writeln!(out, "{line}").and_then(|()| out.flush());
            }
        })
        .await;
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
                "{}\tACPx\t{}\t{}\t{}",
                row.key, row.harness_label, row.display_name, row.transport
            );
        }
    }
    Ok(())
}

async fn run_open(args: &[String]) -> Result<(), String> {
    let mut config_path = None;
    let mut home = HomeOptions::new();
    let mut key: Option<String> = None;
    let mut managed = false;
    let mut agent_default = false;
    let mut binding = None;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--managed" => managed = true,
            "--agent-default" => agent_default = true,
            "--binding" => binding = Some(next_value(&mut it, "--binding")?),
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
    if managed {
        if agent_default {
            return Err("--agent-default cannot be combined with --managed".into());
        }
        let state = crate::owner::state_dir()?;
        return crate::owner::connect_owner(
            &key,
            config_path.as_deref(),
            &state,
            binding.as_deref(),
            false,
        )
        .await;
    }
    if binding.is_some() {
        return Err("--binding requires --managed".into());
    }
    let plan = catalog::resolve_open(&key, config_path.as_deref())?;
    if agent_default
        && (plan.model_id != "default" || !matches!(plan.target.route, TargetRoute::Local { .. }))
    {
        return Err("--agent-default requires a local <target>/default route".into());
    }
    let allow_subagents = plan.target.subagents.unwrap_or(false);
    match &plan.target.route {
        TargetRoute::Local { .. } => {
            let (adapter, config) = plan
                .target
                .local_config()
                .ok_or_else(|| format!("target {:?} has no local command", plan.target.id))?;
            let mode = match adapter {
                LocalAdapter::Acp if plan.target.acp_version == 1 => ServeMode::AdaptiveV2,
                LocalAdapter::Acp => ServeMode::Pinned(plan.target.acp_version),
            };
            let records = crate::records::Records::open(&plan.target.id, &plan.model_id)
                .map_err(|e| format!("open {key}: records: {e}"))?;
            let mut open_policy = plan.target.open_policy(
                (!agent_default).then_some(plan.model_id),
                config_path.as_deref(),
            );
            open_policy.records = Some(records.clone());
            crate::recovery::open(&plan.target, &records, |channel| {
                serve_connection(
                    channel,
                    config.clone(),
                    mode,
                    plan.target.auth_request(),
                    plan.target.hooks.as_ref(),
                    allow_subagents,
                    open_policy.clone(),
                    None,
                )
            })
            .await
            .map_err(|e| format!("open {key}: {e}"))
        }
        TargetRoute::Remote {
            peer,
            target,
            data_dir,
            socket,
            ..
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
            crate::connect_with_policy(&client, &route, allow_subagents, Some(plan.model_id)).await
        }
    }
}

/// Forward one hook event from stdin to the sideband named by the endpoint file.
/// Fail-open: any problem prints `{}` and still exits successfully, so the target
/// never sees a hook failure. The bearer stays in the `0600` file, never in argv.
async fn run_hook(args: &[String]) -> Result<(), String> {
    if let [flag, reply] = args
        && flag == "--deny-reply"
    {
        // The donor only runs this command for the exact deny matcher. Do not
        // turn a missing endpoint or an unresponsive broker into permission.
        let reply = serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(reply)
            .map_err(|err| format!("invalid deny reply: {err}"))?;
        if reply.is_empty() {
            return Err("missing deny reply".into());
        }
        println!("{}", serde_json::Value::Object(reply));
        return Ok(());
    }
    let Some(endpoint) = args
        .iter()
        .position(|arg| arg == "--endpoint")
        .and_then(|i| args.get(i + 1))
    else {
        return Err(format!("missing --endpoint\n{USAGE}"));
    };
    let (endpoint, payload) = match read_hook_input(std::path::Path::new(endpoint)) {
        Ok(input) => input,
        Err(_) => return print_empty(),
    };
    let reply = hooks::post_hook(&endpoint, &payload, Duration::from_secs(5))
        .await
        .unwrap_or_else(|_| json_empty());
    println!(
        "{}",
        serde_json::to_string(&reply).unwrap_or_else(|_| "{}".into())
    );
    Ok(())
}

fn json_empty() -> serde_json::Value {
    serde_json::from_str("{}").expect("empty object")
}

fn print_empty() -> Result<(), String> {
    println!("{{}}");
    Ok(())
}

/// Read the endpoint file and stdin (bounded), both of which must parse.
fn read_hook_input(path: &std::path::Path) -> Result<(HookEndpoint, serde_json::Value), String> {
    let endpoint: serde_json::Value =
        serde_json::from_slice(&std::fs::read(path).map_err(|e| e.to_string())?)
            .map_err(|e| e.to_string())?;
    let endpoint = HookEndpoint {
        url: endpoint["url"]
            .as_str()
            .ok_or("endpoint url missing")?
            .to_string(),
        token: endpoint["token"]
            .as_str()
            .ok_or("endpoint token missing")?
            .to_string(),
    };
    if hooks::loopback_address(&endpoint.url).is_none() {
        return Err("endpoint is not a loopback http URL".into());
    }
    let mut input = Vec::new();
    std::io::stdin()
        .take(HOOK_BODY_LIMIT as u64 + 1)
        .read_to_end(&mut input)
        .map_err(|e| e.to_string())?;
    if input.len() > HOOK_BODY_LIMIT {
        return Err("hook input too large".into());
    }
    let payload = serde_json::from_slice(&input).map_err(|e| e.to_string())?;
    Ok((endpoint, payload))
}

/// SIGTERM or SIGINT. The owner listens for it itself so its teardown record
/// covers a signalled exit; other commands end their work on it.
pub(crate) async fn shutdown_signal() -> Result<(), String> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut term = signal(SignalKind::terminate()).map_err(|e| e.to_string())?;
        let mut interrupt = signal(SignalKind::interrupt()).map_err(|e| e.to_string())?;
        tokio::select! {
            _ = term.recv() => {}
            _ = interrupt.recv() => {}
        }
        Ok(())
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await.map_err(|e| e.to_string())
}

async fn until_shutdown(work: impl Future<Output = Result<(), String>>) -> Result<(), String> {
    tokio::select! {
        biased;
        result = shutdown_signal() => result,
        result = work => result,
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
        "list" => until_shutdown(run_list(rest)).await,
        "open" => until_shutdown(run_open(rest)).await,
        "agent" => until_shutdown(run_agent(rest)).await,
        "msp" => until_shutdown(crate::msp::run(rest)).await,
        "cascade" => until_shutdown(crate::cascade::run(rest)).await,
        "serve" => run_serve(rest).await,
        "connect" => run_connect(rest).await,
        "owner" => run_owner_cli(rest).await,
        "hook" => run_hook(rest).await,
        other => Err(format!("unknown command {other:?}\n{USAGE}")),
    }
}

/// Run `roger acpx` with the arguments after the subcommand and return its exit status.
pub fn run(args: &[String]) -> i32 {
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if args.first().is_some_and(|command| {
        matches!(command.as_str(), "owner" | "msp" | "cascade")
            || (command == "open" && args.iter().any(|arg| arg == "--managed"))
    }) {
        // One process per connection: do not multiply host CPU count by N.
        runtime.worker_threads(2);
    }
    let rt = match runtime.enable_all().build() {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("roger acpx: runtime: {e}");
            return 1;
        }
    };
    let connecting = args.first().is_some_and(|arg| {
        matches!(
            arg.as_str(),
            "connect" | "open" | "agent" | "msp" | "cascade"
        )
    });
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

    use roger::parse_json_value;

    #[test]
    fn discovery_rejects_retired_faces() {
        for value in ["acp1", "acp2", "1", "v1", "v2"] {
            assert!(
                parse_serve(&[format!("--discoverable={value}")]).is_err(),
                "{value}"
            );
            assert!(
                parse_serve(&["--discoverable".into(), value.into()]).is_err(),
                "{value}"
            );
        }
        for value in ["acp1", "acp2", "1"] {
            assert!(
                parse_serve(&[
                    "--discoverable".into(),
                    "--acp-version".into(),
                    value.into()
                ])
                .is_err(),
                "{value}"
            );
        }
    }

    #[test]
    fn discovery_defaults_do_not_override_explicit_modes() {
        for (args, mode, advertised) in [
            (vec![], ServeMode::Auto, false),
            (vec!["--acp-version", "1"], ServeMode::Auto, false),
            (vec!["--acp-version", "2"], ServeMode::AdaptiveV2, false),
            (vec!["--discoverable"], ServeMode::AdaptiveV2, true),
            (vec!["--discoverable=x"], ServeMode::AdaptiveV2, true),
            (vec!["--discoverable", "acpx"], ServeMode::AdaptiveV2, true),
            (vec!["--discoverable=2"], ServeMode::AdaptiveV2, true),
            (
                vec!["--discoverable", "--synthesize"],
                ServeMode::SynthesizeV2,
                true,
            ),
        ] {
            let args: Vec<_> = args.into_iter().map(String::from).collect();
            let serve = parse_serve(&args).unwrap();
            assert_eq!(serve.mode, mode, "{args:?}");
            assert!(serve.launch.allow_subagents);
            assert_eq!(serve.discover_group.is_some(), advertised, "{args:?}");
        }
        let custom = parse_serve(&["--discover-group".into(), "custom".into()]).unwrap();
        assert_eq!(custom.discover_group.as_deref(), Some("custom"));
        assert_eq!(custom.mode, ServeMode::AdaptiveV2);
    }

    #[test]
    fn named_launch_respects_explicit_subagent_policy() {
        let tmp = tempfile::tempdir().unwrap();
        let config = tmp.path().join("targets.json");
        let args = [
            "--target".into(),
            "local".into(),
            "--config".into(),
            config.display().to_string(),
        ];
        for allowed in [true, false] {
            let target = serde_json::json!({"id":"local","harness_label":"Local","transport":"local",
                "command":["worker"],"subagents":allowed});
            std::fs::write(&config, serde_json::json!({"targets":[target]}).to_string()).unwrap();
            assert_eq!(parse_agent(&args).unwrap().0.allow_subagents, allowed);
            assert_eq!(parse_serve(&args).unwrap().launch.allow_subagents, allowed);
        }
    }

    #[test]
    fn discovery_body_renders_models_only_when_probed() {
        let empty = parse_json_value(&discovery_body(&[], "host", "id", None, 1).unwrap()).unwrap();
        assert!(empty.get("models").is_none());
        let advertised = [(
            "family/one".to_string(),
            "One".to_string(),
            catalog::ModelCapabilities::default(),
        )];
        let full =
            parse_json_value(&discovery_body(&advertised, "host", "id", None, 1).unwrap()).unwrap();
        let models = full.get("models").and_then(Value::as_arr).unwrap();
        assert_eq!(
            models[0].get("id").and_then(Value::as_str),
            Some("family/one")
        );
        assert_eq!(models[0].get("name").and_then(Value::as_str), Some("One"));
    }

    #[test]
    fn hook_input_fails_closed_into_an_empty_reply() {
        assert!(read_hook_input(std::path::Path::new("/nonexistent/endpoint.json")).is_err());
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("endpoint.json");
        std::fs::write(
            &path,
            r#"{"url":"http://example.invalid/hook","token":"t"}"#,
        )
        .unwrap();
        assert!(
            read_hook_input(&path).is_err(),
            "a non-loopback endpoint is refused"
        );
        std::fs::write(&path, r#"{"url":"http://127.0.0.1:9/hook"}"#).unwrap();
        assert!(
            read_hook_input(&path).is_err(),
            "a missing token is refused"
        );
        assert_eq!(json_empty(), serde_json::json!({}));
        assert!(print_empty().is_ok());
    }
}
