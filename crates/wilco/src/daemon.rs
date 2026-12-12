//! `wilco [--data-dir <dir>] [--socket <peer.sock>] [--bind <ip:port>]`
//!
//! Runs the peer daemon. Prints `<udp-addr> <peer-id32>` on stdout once the QUIC
//! socket and `peer.sock` are bound.

use crate::peer::{Config, Node};
use std::io::{self, Write as _};
use std::net::SocketAddr;
use std::path::PathBuf;

struct Args {
    data_dir: Option<PathBuf>,
    socket: Option<PathBuf>,
    bind: SocketAddr,
    no_discovery: bool,
    default_offer_ttl_ms: i64,
}

const USAGE: &str = "usage: wilco [--data-dir <dir>] [--socket <peer.sock>] [--bind <ip:port>] [--no-discovery] [--default-offer-ttl-ms <ms>]";

fn usage() -> ! {
    eprintln!("{USAGE}");
    std::process::exit(2)
}

fn parse_args() -> Args {
    let mut args = Args {
        data_dir: None,
        socket: None,
        no_discovery: false,
        default_offer_ttl_ms: roger_wire::wire::DEFAULT_OFFER_TTL_MS,
        bind: SocketAddr::from(([0, 0, 0, 0], roger_wire::wire::DEFAULT_QUIC_PORT)),
    };
    let mut it = std::env::args().skip(1);
    while let Some(flag) = it.next() {
        let mut value = || it.next().unwrap_or_else(|| usage());
        match flag.as_str() {
            "--data-dir" => args.data_dir = Some(PathBuf::from(value())),
            "--socket" => args.socket = Some(PathBuf::from(value())),
            "--bind" => args.bind = value().parse().unwrap_or_else(|_| usage()),
            "--no-discovery" => args.no_discovery = true,
            "--default-offer-ttl-ms" => {
                args.default_offer_ttl_ms = value()
                    .parse()
                    .ok()
                    .filter(|t| *t > 0)
                    .unwrap_or_else(|| usage())
            }
            "-h" | "--help" => {
                println!("{USAGE}");
                std::process::exit(0)
            }
            _ => usage(),
        }
    }
    args
}

async fn run(args: Args) -> io::Result<()> {
    let data_dir = crate::sys::resolve_data_dir(args.data_dir)?;
    let socket = crate::sys::resolve_socket_path(args.socket, &data_dir);
    let node = Node::start(Config {
        data_dir,
        bind: args.bind,
        discovery: !args.no_discovery,
        default_offer_ttl_ms: args.default_offer_ttl_ms,
    })
    .await?;
    let listener = crate::ipc_server::bind(&socket)?;
    tokio::spawn(crate::ipc_server::accept_loop(node.clone(), listener));

    let mut stdout = io::stdout().lock();
    writeln!(stdout, "{} {}", node.local_addr(), node.id32())?;
    stdout.flush()?;
    drop(stdout);

    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = term.recv() => {}
        }
        let _ = std::fs::remove_file(&socket);
    }
    #[cfg(windows)]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[tokio::main]
pub async fn main() {
    if let Err(e) = run(parse_args()).await {
        eprintln!("wilco: {e}");
        std::process::exit(1);
    }
}
