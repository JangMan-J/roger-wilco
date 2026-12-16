//! `wilco-acp`: serve a local ACP agent process over stdio or Wilco peer QUIC.

use roger_wire::wire::{DEFAULT_OFFER_TTL_MS, DEFAULT_QUIC_PORT};
use std::io::Write as _;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use wilco::link::Code;
use wilco::peer::{Config, Node};
use wilco_acp::{AcpAgentConfig, AcpFace, ProcessLauncher, WilcoAcpTransport, serve_agent_stdio};

const USAGE: &str = "\
usage:
  wilco-acp agent [--env KEY=VALUE]... [--program PROGRAM] [--arg ARG]...
                  [-- PROGRAM [ARG]...]
  wilco-acp serve [--data-dir DIR] [--socket PATH] [--bind IP:PORT]
                  [--no-discovery] [--default-offer-ttl-ms MS]
                  [--env KEY=VALUE]... -- PROGRAM [ARG]...
  wilco-acp connect [--data-dir DIR] [--socket PATH] [--bind IP:PORT]
                    [--no-discovery] [--default-offer-ttl-ms MS] --peer ID32";

struct NodeOptions {
    data_dir: Option<PathBuf>,
    socket: Option<PathBuf>,
    bind: SocketAddr,
    discovery: bool,
    default_offer_ttl_ms: i64,
}

impl NodeOptions {
    fn new() -> Self {
        Self {
            data_dir: None,
            socket: None,
            bind: SocketAddr::from(([0, 0, 0, 0], DEFAULT_QUIC_PORT)),
            discovery: true,
            default_offer_ttl_ms: DEFAULT_OFFER_TTL_MS,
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
    let program = program.ok_or_else(|| format!("missing agent program\n{USAGE}"))?;
    Ok(AcpAgentConfig::new(program).args(cmd_args).envs(env))
}

fn parse_serve(args: &[String]) -> Result<(NodeOptions, AcpAgentConfig), String> {
    let mut opts = NodeOptions::new();
    let mut agent_args = Vec::new();
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--data-dir" => {
                opts.data_dir = Some(PathBuf::from(next_value(&mut it, "--data-dir")?));
            }
            "--socket" => opts.socket = Some(PathBuf::from(next_value(&mut it, "--socket")?)),
            "--bind" => {
                let value = next_value(&mut it, "--bind")?;
                opts.bind = value
                    .parse()
                    .map_err(|e| format!("invalid --bind {value:?}: {e}"))?;
            }
            "--no-discovery" => opts.discovery = false,
            "--default-offer-ttl-ms" => {
                let value = next_value(&mut it, "--default-offer-ttl-ms")?;
                opts.default_offer_ttl_ms = value
                    .parse()
                    .map_err(|e| format!("invalid --default-offer-ttl-ms {value:?}: {e}"))?;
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
    Ok((opts, config))
}

fn parse_connect(args: &[String]) -> Result<(NodeOptions, String), String> {
    let mut opts = NodeOptions::new();
    let mut peer = None;
    let mut it = args.iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--data-dir" => {
                opts.data_dir = Some(PathBuf::from(next_value(&mut it, "--data-dir")?));
            }
            "--socket" => opts.socket = Some(PathBuf::from(next_value(&mut it, "--socket")?)),
            "--bind" => {
                let value = next_value(&mut it, "--bind")?;
                opts.bind = value
                    .parse()
                    .map_err(|e| format!("invalid --bind {value:?}: {e}"))?;
            }
            "--no-discovery" => opts.discovery = false,
            "--default-offer-ttl-ms" => {
                let value = next_value(&mut it, "--default-offer-ttl-ms")?;
                opts.default_offer_ttl_ms = value
                    .parse()
                    .map_err(|e| format!("invalid --default-offer-ttl-ms {value:?}: {e}"))?;
            }
            "--peer" => peer = Some(next_value(&mut it, "--peer")?),
            other => return Err(format!("unknown argument {other:?}\n{USAGE}")),
        }
    }
    let peer = peer.ok_or_else(|| format!("missing --peer\n{USAGE}"))?;
    Ok((opts, peer))
}

async fn start_node(opts: NodeOptions) -> Result<(Arc<Node>, PathBuf), String> {
    let data_dir = wilco::sys::resolve_data_dir(opts.data_dir).map_err(|e| e.to_string())?;
    let socket = wilco::sys::resolve_socket_path(opts.socket, &data_dir);
    let node = Node::start(Config {
        data_dir,
        bind: opts.bind,
        discovery: opts.discovery,
        default_offer_ttl_ms: opts.default_offer_ttl_ms,
    })
    .await
    .map_err(|e| e.to_string())?;
    let listener = wilco::ipc_server::bind(&socket).map_err(|e| e.to_string())?;
    tokio::spawn(wilco::ipc_server::accept_loop(node.clone(), listener));
    Ok((node, socket))
}

async fn wait_signal() {
    #[cfg(unix)]
    {
        let mut term =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()).ok();
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = async {
                if let Some(term) = term.as_mut() {
                    term.recv().await;
                } else {
                    std::future::pending::<()>().await;
                }
            } => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

fn cleanup_socket(socket: &std::path::Path) {
    #[cfg(unix)]
    let _ = std::fs::remove_file(socket);
    #[cfg(not(unix))]
    let _ = socket;
}

async fn run_serve(args: &[String]) -> Result<(), String> {
    let (opts, config) = parse_serve(args)?;
    let (node, socket) = start_node(opts).await?;
    let mut face = tokio::spawn(AcpFace::new(node.clone(), ProcessLauncher::new(config)).serve());
    let mut stdout = std::io::stdout().lock();
    writeln!(stdout, "{} {}", node.local_addr(), node.id32()).map_err(|e| e.to_string())?;
    stdout.flush().map_err(|e| e.to_string())?;
    drop(stdout);
    tokio::select! {
        _ = wait_signal() => {}
        result = &mut face => {
            cleanup_socket(&socket);
            return match result {
                Ok(Ok(())) => Err("ACP face stopped".into()),
                Ok(Err(e)) => Err(format!("ACP face: {e}")),
                Err(e) => Err(format!("ACP face task: {e}")),
            };
        }
    }
    cleanup_socket(&socket);
    Ok(())
}

async fn open_peer(node: &Arc<Node>, peer: &str) -> Result<WilcoAcpTransport, String> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        match WilcoAcpTransport::open(node, peer).await {
            Ok(transport) => return Ok(transport),
            Err(rej)
                if matches!(rej.code, Code::Unavailable | Code::Unauthorized)
                    && tokio::time::Instant::now() < deadline =>
            {
                // no-poll: transport retry while a newly started node establishes an admitted link
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(rej) => return Err(format!("open ACP stream to {peer}: {}", rej.reason)),
        }
    }
}

async fn run_connect(args: &[String]) -> Result<(), String> {
    let (opts, peer) = parse_connect(args)?;
    let (node, socket) = start_node(opts).await?;
    let transport = match open_peer(&node, &peer).await {
        Ok(transport) => transport,
        Err(e) => {
            cleanup_socket(&socket);
            return Err(e);
        }
    };
    let result = transport.bridge_stdio().await;
    cleanup_socket(&socket);
    result.map_err(|e| format!("stdio bridge: {e}"))
}

async fn run_agent(args: &[String]) -> Result<(), String> {
    let config = parse_agent(args)?;
    serve_agent_stdio(config)
        .await
        .map_err(|e| format!("stdio ACP agent: {e}"))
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
            eprintln!("wilco-acp: runtime: {e}");
            std::process::exit(1);
        }
    };
    if let Err(e) = rt.block_on(run(args)) {
        eprintln!("{e}");
        std::process::exit(2);
    }
}
