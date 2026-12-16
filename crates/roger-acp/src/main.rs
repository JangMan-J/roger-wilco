//! `roger-acp`: local ACP agent/client face over the home Roger peer.

use roger::{Client, OfferOptions, Payload, Value, canon_string, now_unix_ms};
use roger_acp::{
    AcpAgentConfig, ProcessLauncher, connect_peer_stdio, serve_agent_stdio, serve_local_agent,
};
use std::path::PathBuf;
use std::time::Duration;

const USAGE: &str = "\
usage:
  roger-acp agent [--env KEY=VALUE]... [--program PROGRAM] [--arg ARG]...
                  [-- PROGRAM [ARG]...]
  roger-acp serve [--data-dir DIR] [--socket PATH] [--id CLIENT_ID]
                  [--env KEY=VALUE]... [--discoverable[=1|2]] [--discover-group GROUP]
                  [-- PROGRAM [ARG]...]
  roger-acp connect [--data-dir DIR] [--socket PATH] [--id CLIENT_ID] --peer ID32

agent and serve default to the local peer and `ROGER_ACP_AGENT` (or `agy acp`).
--discoverable advertises ACP1 or ACP2 in lfg.acp1 or lfg.acp2 with a 5m TTL.";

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
    ("agy".to_string(), vec!["acp".to_string()])
}

fn parse_agent(args: &[String]) -> Result<AcpAgentConfig, String> {
    let mut program = None;
    let mut cmd_args = Vec::new();
    let mut env = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--env" => {
                let value = next_value(&mut it, "--env")?;
                env.push(parse_env_kv(&value)?);
            }
            "--program" => program = Some(next_value(&mut it, "--program")?),
            "--arg" => cmd_args.push(next_value(&mut it, "--arg")?),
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
    Ok(AcpAgentConfig::new(program).args(cmd_args).envs(env))
}

const DISCOVERY_TTL_MS: i64 = 300_000;

struct ServeArgs {
    home: HomeOptions,
    config: AcpAgentConfig,
    discover: Option<Discovery>,
}

struct Discovery {
    acp_version: i64,
    group: String,
}

fn parse_acp_version(raw: &str) -> Option<i64> {
    match raw.trim().trim_start_matches('=').to_ascii_lowercase().as_str() {
        "1" | "v1" | "acp1" => Some(1),
        "2" | "v2" | "acp2" => Some(2),
        _ => None,
    }
}

fn parse_serve(args: &[String]) -> Result<ServeArgs, String> {
    let mut home = HomeOptions::new();
    let mut agent_args = Vec::new();
    let mut discover = false;
    let mut acp_version = 1i64;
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
                    acp_version = v;
                    it.next();
                }
            }
            arg if arg.starts_with("--discoverable=") => {
                discover = true;
                let raw = arg.split_once('=').map(|(_, v)| v).unwrap_or("");
                acp_version = parse_acp_version(raw)
                    .ok_or_else(|| format!("--discoverable expects 1 or 2, got {raw:?}"))?;
            }
            "--acp-version" => {
                let raw = next_value(&mut it, "--acp-version")?;
                acp_version = parse_acp_version(&raw)
                    .ok_or_else(|| format!("--acp-version expects 1 or 2, got {raw:?}"))?;
            }
            "--discover-group" => {
                explicit_group = Some(next_value(&mut it, "--discover-group")?);
                discover = true;
            }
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
    let config = parse_agent(&agent_args)?;
    let group = explicit_group
        .or_else(|| {
            std::env::var("ROGER_ACP_DISCOVERY_GROUP")
                .ok()
                .filter(|s| !s.trim().is_empty())
        })
        .unwrap_or_else(|| format!("lfg.acp{acp_version}"));
    Ok(ServeArgs {
        home,
        config,
        discover: discover.then_some(Discovery { acp_version, group }),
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
            "--peer" => peer = Some(next_value(&mut it, "--peer")?),
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    let peer = peer.ok_or_else(|| format!("missing --peer\n{USAGE}"))?;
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
    if let Some(first) = identities.first() {
        Client::open(&data_dir, &socket, &first.id)
            .await
            .map_err(|e| e.to_string())
    } else {
        Client::create(&data_dir, &socket)
            .await
            .map_err(|e| e.to_string())
    }
}

async fn run_agent(args: &[String]) -> Result<(), String> {
    let config = parse_agent(args)?;
    serve_agent_stdio(config)
        .await
        .map_err(|e| format!("stdio ACP agent: {e}"))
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

async fn open_discovery_offer(
    client: &Client,
    discovery: &Discovery,
) -> Result<String, String> {
    let host = client.home_peer().to_string();
    let expires_ms = now_unix_ms().map_err(|e| e.to_string())? + DISCOVERY_TTL_MS;
    let nick = local_nick(client).await;
    let body = canon_string(&Value::Obj(vec![
        ("acp".to_string(), Value::Int(discovery.acp_version)),
        ("peer".to_string(), Value::str(host.as_str())),
        ("id".to_string(), Value::str(client.id())),
        ("nick".to_string(), nick.map_or(Value::Null, Value::str)),
        ("expires_ms".to_string(), Value::Int(expires_ms)),
    ]))
    .map_err(|e| e.to_string())?;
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
        eprintln!("roger-acp: discovery publication failed: {code}: {reason}");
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
    } = parse_serve(args)?;
    let client = open_home_client(home).await?;
    let Some(discovery) = discover else {
        return serve_local_agent(&client, ProcessLauncher::new(config))
            .await
            .map_err(|e| format!("ACP serve through home peer: {e}"));
    };
    let host = client.home_peer().to_string();
    let qualified = qualify_group(&discovery.group, &host);
    let local = qualified
        .strip_prefix(&format!("{host}."))
        .unwrap_or(&qualified);
    if let Err(e) = client.create_group(local, None).await
        && e.code() != Some("conflict")
    {
        eprintln!("roger-acp: discovery group: {e}");
    }
    let serve = serve_local_agent(&client, ProcessLauncher::new(config));
    tokio::pin!(serve);
    let mut refresh = tokio::time::interval(Duration::from_millis(
        (DISCOVERY_TTL_MS / 2) as u64,
    ));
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
                    Err(e) => eprintln!("roger-acp: discovery: {e}"),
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

async fn run(args: Vec<String>) -> Result<(), String> {
    let Some((command, rest)) = args.split_first() else {
        return Err(format!("missing command\n{USAGE}"));
    };
    match command.as_str() {
        "-h" | "--help" => {
            println!("{USAGE}");
            Ok(())
        }
        "agent" => run_agent(rest).await,
        "serve" => run_serve(rest).await,
        "connect" => run_connect(rest).await,
        other => Err(format!("unknown command {other:?}\n{USAGE}")),
    }
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let rt = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("roger-acp: runtime: {e}");
            std::process::exit(1);
        }
    };
    if let Err(e) = rt.block_on(run(args)) {
        eprintln!("{e}");
        std::process::exit(2);
    }
}
