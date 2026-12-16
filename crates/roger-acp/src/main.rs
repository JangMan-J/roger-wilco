//! `roger-acp`: local ACP agent/client face over the home Roger peer.

use roger::Client;
use roger_acp::{
    AcpAgentConfig, ProcessLauncher, connect_peer_stdio, serve_agent_stdio, serve_local_agent,
};
use std::path::PathBuf;

const USAGE: &str = "\
usage:
  roger-acp agent [--env KEY=VALUE]... [--program PROGRAM] [--arg ARG]...
                  [-- PROGRAM [ARG]...]
  roger-acp serve [--data-dir DIR] [--socket PATH] [--id CLIENT_ID]
                  [--env KEY=VALUE]... [-- PROGRAM [ARG]...]
  roger-acp connect [--data-dir DIR] [--socket PATH] [--id CLIENT_ID] --peer ID32

agent and serve default to the local peer and `ROGER_ACP_AGENT` (or `agy acp`).";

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

fn parse_serve(args: &[String]) -> Result<(HomeOptions, AcpAgentConfig), String> {
    let mut home = HomeOptions::new();
    let mut agent_args = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--data-dir" => {
                home.data_dir = Some(PathBuf::from(next_value(&mut it, "--data-dir")?));
            }
            "--socket" => home.socket = Some(PathBuf::from(next_value(&mut it, "--socket")?)),
            "--id" => home.id = Some(next_value(&mut it, "--id")?),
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
    Ok((home, config))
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

async fn run_serve(args: &[String]) -> Result<(), String> {
    let (home, config) = parse_serve(args)?;
    let client = open_home_client(home).await?;
    serve_local_agent(client, ProcessLauncher::new(config))
        .await
        .map_err(|e| format!("ACP serve through home peer: {e}"))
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
