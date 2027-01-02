//! Operator & participant CLI (`design/implementation.md` §§4.1, 5).
//! Depends strictly on `crates/roger` with zero direct `peer.sock` or crypto wire code.

mod handles;
mod nearby;

use roger::{
    AddressKind, Client, Destination, Error, FollowEvent, FollowFilter, FollowOptions,
    MAX_BLOB_SLICE_BYTES, MailClaimRef, OfferOptions, OwnerAuthority, Payload, Value, b64_encode,
    canon_string, compact_mail_record, daemon_peers, daemon_status, has_owner_key, is_id32,
    list_identities, parse_offer_listing, resolve_address, resolve_data_dir, resolve_socket_path,
    verify_offer_listing,
};
use std::collections::{BTreeSet, HashMap, HashSet};
use std::io::{self, BufRead as _, IsTerminal as _, Write as _};
use std::path::{Path, PathBuf};

const USAGE: &str = "\
roger — operate your local Wilco peer

Usage: roger [options] <command>

Peers
  status              Show your local peer and owner
  peers               List peers; --reconnect or alias <peer> <name>
  pass                Create a one-time pairing invitation
  join [URI | --ssh HOST | --nearby] [--alias NAME]  Pair via pass or trusted SSH
  who [--reconnect] [--nearby]  List local and remote handles and presence
  leave <peer>        Remove a peer from your local admissions

Identity and mail
  identity create     Create a client identity with its own mailbox
  identity list       List local client identities and nicknames
  identity use NICK [--auto-suffix]  Reuse or create a mailbox
  identity remove <id|nick> [--force]  Retire a disconnected mailbox
  identity prune [--nick NAME | --unused-for 7d]  Remove disconnected mailboxes without custody
  identity rotate     Rotate a client, owner, or peer signing key
  send [--force]      Send mail; --force allows an ACP listener as recipient
  inbox [--listen [--once | --count N]]  Read or wait for incoming mail
  ack                 Acknowledge mailbox deliveries
  receipt             Check whether another peer accepted a message
  blob                Read or export an attachment

Groups
  group create        Reserve a group on your peer
  group list          Browse groups across connected peers
  group articles      Read or follow a group's history
  group subscribe     Deliver matching group posts to your mailbox
  group unsubscribe   Stop a group subscription
  group subscriptions List your group subscriptions
  group ack-gap       Acknowledge a recorded gap in group history

Offers
  offers              Browse open offers published to groups
  offer               Open a work offer and optionally post it to a group
  claim               Claim an open offer
  close               Withdraw an unclaimed offer
  op-status           Look up the result of an operation

Other
  acpx (alias: acp)   Run, serve or connect ACP agents (roger acpx --help)
  mcp [--ephemeral [--nick NAME]]  Run the Roger MCP server
  --id, --as NAME     Local nickname, id or prefix (default: $ROGER_ID)
  --json              Print machine-readable output
  --data-dir DIR      Use a different directory for Roger state
  --socket PATH       Connect to a different Wilco socket

Examples:
  roger join 'rpp://HOST:9420/SLOT-PHRASE'
  roger group list --peer PEER_ID
  roger group create --name lfg.acpx
  roger offer --group lfg.acpx --body 'Ready to help'";

struct Global {
    data_dir: PathBuf,
    socket: PathBuf,
    json: bool,
    id: Option<String>,
    as_nick: bool,
}

enum CliError {
    Help,
    Usage(String),
    Runtime(Error),
}

impl From<Error> for CliError {
    fn from(e: Error) -> Self {
        Self::Runtime(e)
    }
}

impl From<io::Error> for CliError {
    fn from(e: io::Error) -> Self {
        Self::Runtime(Error::Io(e))
    }
}

pub fn run(args: Vec<String>) -> i32 {
    let rt = match tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
    {
        Ok(rt) => rt,
        Err(e) => {
            eprintln!("roger: runtime init: {e}");
            return 1;
        }
    };
    match rt.block_on(dispatch(args)) {
        Ok(()) => 0,
        Err(CliError::Help) => {
            println!("{USAGE}");
            0
        }
        Err(CliError::Usage(msg)) => {
            eprintln!("roger: {msg}\n{USAGE}");
            2
        }
        Err(CliError::Runtime(err)) => {
            eprintln!("roger: {err}");
            1
        }
    }
}

fn obj(pairs: Vec<(&str, Value)>) -> Value {
    Value::Obj(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

fn emit(
    global: &Global,
    val: &Value,
    human: impl FnOnce() -> String,
) -> std::result::Result<(), CliError> {
    let mut out = io::stdout().lock();
    if global.json {
        let s = canon_string(val)?;
        writeln!(out, "{s}")?;
    } else {
        writeln!(out, "{}", human())?;
    }
    out.flush()?;
    Ok(())
}

fn take_val(
    it: &mut std::vec::IntoIter<String>,
    flag: &str,
) -> std::result::Result<String, CliError> {
    it.next()
        .ok_or_else(|| CliError::Usage(format!("missing value for {flag}")))
}

fn parse_u64(s: &str, flag: &str) -> std::result::Result<u64, CliError> {
    s.parse::<u64>()
        .map_err(|_| CliError::Usage(format!("invalid integer for {flag}: {s:?}")))
}

fn parse_i64(s: &str, flag: &str) -> std::result::Result<i64, CliError> {
    s.parse::<i64>()
        .map_err(|_| CliError::Usage(format!("invalid integer for {flag}: {s:?}")))
}

fn req_opt<T>(opt: Option<T>, flag: &str) -> std::result::Result<T, CliError> {
    opt.ok_or_else(|| CliError::Usage(format!("missing required flag {flag}")))
}

async fn resolve_client_id(g: &Global) -> Result<String, CliError> {
    if let Some(name) = &g.id {
        return Ok(resolve_address(&g.data_dir, &g.socket, AddressKind::Local, name).await?);
    }
    Ok(roger::default_identity(&g.data_dir, &g.socket).await?)
}

async fn open_client(g: &Global) -> Result<(Client, String), CliError> {
    let client = match g.id.as_deref() {
        Some(nick) if g.as_nick && !roger::id_prefix(nick) && !nick.contains('@') => {
            Client::use_nick(&g.data_dir, &g.socket, nick).await?
        }
        _ => {
            let id = resolve_client_id(g).await?;
            Client::open(&g.data_dir, &g.socket, &id).await?
        }
    };
    let id = client.id().to_owned();
    Ok((client, id))
}

fn qualify_group(group: &str, home_peer: &str) -> String {
    let first = group.split('.').next().unwrap_or("");
    if is_id32(first) {
        group.to_string()
    } else {
        format!("{home_peer}.{}", group.trim_start_matches('.'))
    }
}

fn add_opt_field(value: &Value, field: &str, extra: Option<Value>) -> Value {
    let Value::Obj(pairs) = value else {
        return value.clone();
    };
    let Some(extra) = extra else {
        return value.clone();
    };
    let mut out = pairs.clone();
    if let Some((_, existing)) = out.iter_mut().find(|(k, _)| k == field) {
        *existing = extra;
    } else {
        out.push((field.to_string(), extra));
    }
    Value::Obj(out)
}

async fn client_nicks(client: &Client) -> HashMap<String, String> {
    let mut nicks = HashMap::new();
    if let Ok(status) = client.status().await
        && let Some(clients) = status.get("clients").and_then(Value::as_arr)
    {
        for c in clients {
            if let (Some(id), Some(nick)) = (
                c.get("id").and_then(Value::as_str),
                c.get("nick").and_then(Value::as_str),
            ) {
                nicks.insert(id.to_string(), nick.to_string());
            }
        }
    }
    if let Ok(peers) = client.peers().await
        && let Some(boards) = peers.get("boards").and_then(Value::as_arr)
    {
        for board in boards {
            let Some(addrs) = board
                .get("board")
                .and_then(|b| b.get("addresses"))
                .and_then(Value::as_arr)
            else {
                continue;
            };
            for addr in addrs {
                if let (Some(id), Some(nick)) = (
                    addr.get("address").and_then(Value::as_str),
                    addr.get("nick").and_then(Value::as_str),
                ) {
                    nicks
                        .entry(id.to_string())
                        .or_insert_with(|| nick.to_string());
                }
            }
        }
    }
    nicks
}

async fn dispatch(raw_args: Vec<String>) -> std::result::Result<(), CliError> {
    let mut explicit_dir: Option<PathBuf> = None;
    let mut explicit_sock: Option<PathBuf> = None;
    let mut json = false;
    let mut id = None;
    let mut as_nick = false;
    let mut rest = Vec::with_capacity(raw_args.len());

    let mut it = raw_args.into_iter();
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--data-dir" => explicit_dir = Some(PathBuf::from(take_val(&mut it, "--data-dir")?)),
            "--socket" => explicit_sock = Some(PathBuf::from(take_val(&mut it, "--socket")?)),
            "--json" => json = true,
            "--id" | "--as" => {
                if id.is_some() {
                    return Err(CliError::Usage("choose one of --id and --as".into()));
                }
                as_nick = arg == "--as";
                id = Some(take_val(&mut it, &arg)?);
            }
            "--body" | "--nick" | "--header" | "--to" | "--alias" | "--file" => {
                let val = take_val(&mut it, &arg)?;
                rest.extend([arg, val]);
            }
            "-h" | "--help" => return Err(CliError::Help),
            _ => rest.push(arg),
        }
    }

    if rest.is_empty() {
        return Err(CliError::Usage("missing command".into()));
    }
    let data_dir = resolve_data_dir(explicit_dir)?;
    let socket = resolve_socket_path(explicit_sock, &data_dir);
    let g = Global {
        data_dir,
        socket,
        json,
        id: id.or_else(|| std::env::var("ROGER_ID").ok().filter(|s| !s.is_empty())),
        as_nick,
    };

    let mut it = rest.into_iter();
    let cmd = it.next().unwrap();
    match cmd.as_str() {
        "status" => {
            if it.next().is_some() {
                return Err(CliError::Usage("status takes no arguments".into()));
            }
            let st = daemon_status(&g.data_dir, &g.socket).await?;
            emit(&g, &st, || {
                let id = st.get("id").and_then(Value::as_str).unwrap_or("?");
                let state = st.get("state").and_then(Value::as_str).unwrap_or("?");
                let owner = st.get("owner").and_then(Value::as_str).unwrap_or("?");
                let admitted = st
                    .get("admitted")
                    .and_then(Value::as_arr)
                    .map_or(0, <[_]>::len);
                let mut out = format!(
                    "self={} peer={id} state={state} owner={owner} admitted={admitted}",
                    roger::hostname()
                );
                for a in roger::local_addresses(&st, &roger::hostname())
                    .iter()
                    .filter(|a| a.acp_serving)
                {
                    out.push_str(&format!("\n{} ACP-serving {}", a.handle(), &a.id[..12]));
                }
                out
            })
        }
        "peers" => handles::peers(&g, it.collect()).await,
        "who" => handles::who(&g, it.collect()).await,

        "pass" => cmd_pass(&g, it).await,
        "join" => cmd_join(&g, it).await,
        "leave" => cmd_leave(&g, it).await,
        "identity" => cmd_identity(&g, it).await,
        "send" => cmd_send(&g, it).await,
        "inbox" => cmd_inbox(&g, it).await,
        "ack" => cmd_ack(&g, it).await,
        "receipt" => cmd_receipt(&g, it).await,
        "blob" => cmd_blob(&g, it).await,
        "group" => cmd_group(&g, it).await,
        "offers" => cmd_offers(&g, it).await,
        "offer" => cmd_offer(&g, it).await,
        "claim" => cmd_claim(&g, it).await,
        "close" => cmd_close(&g, it).await,
        "op-status" => cmd_op_status(&g, it).await,
        other => Err(CliError::Usage(format!("unknown command {other:?}"))),
    }
}

async fn cmd_pass(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut ttl_ms: Option<i64> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--ttl-ms" => ttl_ms = Some(parse_i64(&take_val(&mut it, "--ttl-ms")?, "--ttl-ms")?),
            other => return Err(CliError::Usage(format!("unexpected pass flag {other:?}"))),
        }
    }
    let owner = OwnerAuthority::open(&g.data_dir, &g.socket).await?;
    let opened = owner.open_pass(ttl_ms).await?;
    let uri = opened
        .get("uri")
        .and_then(Value::as_str)
        .unwrap_or("")
        .to_string();
    let val = obj(vec![
        (
            "expires_ms",
            opened.get("expires_ms").cloned().unwrap_or(Value::Null),
        ),
        ("uri", Value::str(&uri)),
    ]);
    emit(g, &val, || uri)
}

async fn cmd_join(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut pass: Option<String> = None;
    let (mut alias, mut ssh, mut nearby) = (None, None, false);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--alias" => alias = Some(take_val(&mut it, "--alias")?),
            "--ssh" => ssh = Some(take_val(&mut it, "--ssh")?),
            "--nearby" => nearby = true,
            s if s.starts_with('-') => {
                return Err(CliError::Usage(format!("unexpected join flag {s:?}")));
            }
            pos => {
                if pass.is_some() {
                    return Err(CliError::Usage("join takes at most one pass or URI".into()));
                }
                pass = Some(pos.to_string());
            }
        }
    }
    if usize::from(pass.is_some()) + usize::from(ssh.is_some()) + usize::from(nearby) > 1
        || (nearby && alias.is_some())
    {
        return Err(CliError::Usage(
            "join accepts a pass, --ssh HOST or --nearby".into(),
        ));
    }
    if alias.is_some() && !has_owner_key(&g.data_dir) {
        return Err(CliError::Usage("--alias requires owner.key".into()));
    }
    if nearby {
        return nearby::join_all(g).await;
    }
    if let Some(host) = ssh.as_ref() {
        pass = Some(nearby::pass(host).await?);
        if alias.is_none()
            && has_owner_key(&g.data_dir)
            && host.parse::<std::net::IpAddr>().is_err()
        {
            alias = Some(host.rsplit('@').next().unwrap().to_owned());
        }
    }
    let pass = match pass {
        Some(p) => p,
        None => prompt_pass_tty()?,
    };
    let joined = join_one(g, &pass, alias.as_deref()).await?;
    emit(g, &joined, || {
        let peer = joined.get("peer").and_then(Value::as_str).unwrap_or("?");
        let endpoint = joined
            .get("endpoint")
            .and_then(Value::as_str)
            .unwrap_or("?");
        let state = joined.get("state").and_then(Value::as_str).unwrap_or("?");
        format!("joined peer={peer} endpoint={endpoint} state={state}")
    })
}
async fn join_one(g: &Global, pass: &str, alias: Option<&str>) -> Result<Value, CliError> {
    let joined = if g.id.is_none() && has_owner_key(&g.data_dir) {
        OwnerAuthority::open(&g.data_dir, &g.socket)
            .await?
            .join(pass)
            .await?
    } else {
        open_client(g).await?.0.join(pass).await?
    };
    if let Some(alias) = alias {
        let peer = joined
            .get("peer")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::local("invalid_frame", "missing joined peer"))?;
        roger::alias_peer(&g.data_dir, &g.socket, peer, alias).await?;
    }
    Ok(joined)
}
fn prompt_pass_tty() -> std::result::Result<String, CliError> {
    let stdin = io::stdin();
    if !stdin.is_terminal() {
        return Err(CliError::Usage(
            "pass omitted and stdin is not an interactive TTY".into(),
        ));
    }
    eprint!("pass (<slot>-<phrase> or rpp:// URI): ");
    io::stderr().flush()?;
    let mut line = String::new();
    stdin.lock().read_line(&mut line)?;
    let trimmed = line.trim().to_string();
    if trimmed.is_empty() {
        return Err(CliError::Usage("empty pass input".into()));
    }
    Ok(trimmed)
}

async fn cmd_leave(
    g: &Global,
    it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut target: Option<String> = None;
    let mut all = false;
    for arg in it {
        match arg.as_str() {
            "--all" => all = true,
            s if s.starts_with('-') => {
                return Err(CliError::Usage(format!("unexpected leave flag {s:?}")));
            }
            pos => {
                if target.is_some() {
                    return Err(CliError::Usage("leave takes at most one peer-id32".into()));
                }
                target = Some(pos.to_string());
            }
        }
    }
    if all && target.is_some() {
        return Err(CliError::Usage(
            "cannot combine <peer-id32> with --all".into(),
        ));
    }
    let owner = OwnerAuthority::open(&g.data_dir, &g.socket).await?;
    if let Some(name) = target {
        target = Some(resolve_address(&g.data_dir, &g.socket, AddressKind::Peer, &name).await?);
    }
    let left = owner.leave(target.as_deref()).await?;
    emit(g, &left, || {
        let state = left.get("state").and_then(Value::as_str).unwrap_or("?");
        let removed = left
            .get("removed")
            .and_then(Value::as_arr)
            .map_or(0, <[_]>::len);
        format!("removed={removed} state={state}")
    })
}

async fn cmd_identity(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let sub = it.next().ok_or_else(|| {
        CliError::Usage("expected identity create|use|list|rotate|remove|prune".into())
    })?;
    match sub.as_str() {
        "use" => handles::use_identity(g, it).await,
        "remove" | "prune" => handles::retire(g, &sub, it).await,
        "create" => {
            let mut nick: Option<String> = None;
            while let Some(arg) = it.next() {
                match arg.as_str() {
                    "--nick" => nick = Some(take_val(&mut it, "--nick")?),
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected identity create flag {other:?}"
                        )));
                    }
                }
            }
            let client = Client::create_with_nick(&g.data_dir, &g.socket, nick.as_deref()).await?;
            let id = client.id().to_string();
            let val = obj(vec![
                ("home_peer", Value::str(client.home_peer())),
                ("id", Value::str(&id)),
                ("key_seq", Value::Int(client.key_seq() as i64)),
                ("nick", nick.as_deref().map_or(Value::Null, Value::str)),
            ]);
            emit(g, &val, || id)
        }
        "list" => {
            if it.next().is_some() {
                return Err(CliError::Usage("identity list takes no arguments".into()));
            }
            let list = list_identities(&g.data_dir, Some(&g.socket)).await?;
            let owner_mounted = has_owner_key(&g.data_dir);
            let items: Vec<Value> = list
                .iter()
                .map(|i| {
                    obj(vec![
                        (
                            "home_peer",
                            i.home_peer.as_deref().map_or(Value::Null, Value::str),
                        ),
                        ("id", Value::str(&i.id)),
                        ("key_seq", Value::Int(i.key_seq as i64)),
                        ("nick", i.nick.as_deref().map_or(Value::Null, Value::str)),
                    ])
                })
                .collect();
            let val = obj(vec![
                ("identities", Value::Arr(items)),
                ("owner_key", Value::Bool(owner_mounted)),
            ]);
            emit(g, &val, || {
                let mut lines = Vec::new();
                for i in &list {
                    match &i.nick {
                        Some(n) => lines.push(format!("{} key_seq={} nick={n}", i.id, i.key_seq)),
                        None => lines.push(format!("{} key_seq={}", i.id, i.key_seq)),
                    }
                }
                if lines.is_empty() {
                    format!("(0 client identities, owner_key={owner_mounted})")
                } else {
                    lines.join("\n")
                }
            })
        }
        "rotate" => {
            let mut owner_mode = false;
            let mut peer_mode = false;
            for arg in it {
                match arg.as_str() {
                    "--owner" => owner_mode = true,
                    "--peer" => peer_mode = true,
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected identity rotate flag {other:?}"
                        )));
                    }
                }
            }
            if owner_mode && peer_mode {
                return Err(CliError::Usage("specify at most one rotation mode".into()));
            }
            if g.id.is_some() && (owner_mode || peer_mode) {
                return Err(CliError::Usage("specify at most one rotation mode".into()));
            }
            if owner_mode {
                let mut owner = OwnerAuthority::open(&g.data_dir, &g.socket).await?;
                let seq = owner.rotate_owner().await?;
                let id = owner.id().to_string();
                let out = obj(vec![
                    ("id", Value::str(&id)),
                    ("key_seq", Value::Int(seq as i64)),
                    ("kind", Value::str("owner")),
                ]);
                emit(g, &out, || format!("rotated owner {id} key_seq={seq}"))
            } else if peer_mode {
                let owner = OwnerAuthority::open(&g.data_dir, &g.socket).await?;
                let rotated = owner.rotate_peer().await?;
                let id = rotated
                    .get("id")
                    .and_then(Value::as_str)
                    .unwrap_or("?")
                    .to_string();
                let seq = rotated.get("key_seq").and_then(Value::as_u64).unwrap_or(0);
                let out = obj(vec![
                    ("id", Value::str(&id)),
                    ("key_seq", Value::Int(seq as i64)),
                    ("kind", Value::str("peer")),
                ]);
                emit(g, &out, || format!("rotated peer {id} key_seq={seq}"))
            } else {
                let id = resolve_client_id(g).await?;
                let mut client = Client::open(&g.data_dir, &g.socket, &id).await?;
                let seq = client.rotate().await?;
                let out = obj(vec![
                    ("id", Value::str(client.id())),
                    ("key_seq", Value::Int(seq as i64)),
                    ("kind", Value::str("client")),
                ]);
                emit(g, &out, || {
                    format!("rotated client {} key_seq={seq}", client.id())
                })
            }
        }
        other => Err(CliError::Usage(format!(
            "unknown identity subcommand {other:?}"
        ))),
    }
}

async fn cmd_send(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut force = false;
    let mut to: Option<String> = None;
    let mut group: Option<String> = None;
    let mut body: Option<String> = None;
    let mut file: Option<PathBuf> = None;
    let mut blob: Option<String> = None;
    let mut mail: Option<String> = None;
    let mut headers: Vec<(String, String)> = Vec::new();
    let mut claim: Option<MailClaimRef> = None;

    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--force" => force = true,
            "--to" => to = Some(take_val(&mut it, "--to")?),
            "--group" => group = Some(take_val(&mut it, "--group")?),
            "--body" => body = Some(take_val(&mut it, "--body")?),
            "--file" => file = Some(PathBuf::from(take_val(&mut it, "--file")?)),
            "--blob" => blob = Some(take_val(&mut it, "--blob")?),
            "--mail" => mail = Some(take_val(&mut it, "--mail")?),
            "--header" => {
                let raw = take_val(&mut it, "--header")?;
                let Some((k, v)) = raw.split_once('=') else {
                    return Err(CliError::Usage(format!(
                        "expected --header <key=value>, got {raw:?}"
                    )));
                };
                headers.push((k.to_string(), v.to_string()));
            }
            "--claim" => {
                let raw = take_val(&mut it, "--claim")?;
                let parts: Vec<&str> = raw.split('/').collect();
                if parts.len() != 3 {
                    return Err(CliError::Usage(format!(
                        "expected --claim <host>/<issuer>/<offer>, got {raw:?}"
                    )));
                }
                let c = MailClaimRef {
                    host: parts[0].to_string(),
                    issuer: parts[1].to_string(),
                    offer: parts[2].to_string(),
                };
                c.validate().map_err(Error::Io)?;
                claim = Some(c);
            }
            other => return Err(CliError::Usage(format!("unexpected send flag {other:?}"))),
        }
    }

    let payload_count =
        usize::from(body.is_some()) + usize::from(file.is_some()) + usize::from(blob.is_some());
    if payload_count != 1 {
        return Err(CliError::Usage(
            "specify exactly one of --body, --file, or --blob".into(),
        ));
    }
    let payload = if let Some(b) = body.as_deref() {
        Payload::Body(b)
    } else if let Some(p) = file.as_deref() {
        Payload::File(p)
    } else {
        Payload::Blob(blob.as_deref().unwrap())
    };

    if to.is_some() == group.is_some() {
        return Err(CliError::Usage(
            "specify exactly one of --to or --group".into(),
        ));
    }
    if let Some(name) = to {
        to = Some(roger::mail_recipient(&g.data_dir, &g.socket, &name, force).await?);
    }
    let (client, _) = open_client(g).await?;
    let qualified_group = group
        .as_deref()
        .map(|gr| qualify_group(gr, client.home_peer()));
    let dest = match (to.as_deref(), qualified_group.as_deref()) {
        (Some(t), None) => Destination::Direct(t),
        (None, Some(gr)) => Destination::Group(gr),
        _ => {
            return Err(CliError::Usage(
                "specify exactly one of --to or --group".into(),
            ));
        }
    };
    let proof = client
        .send(dest, payload, mail.as_deref(), &headers, claim.as_ref())
        .await?;
    emit(g, &proof, || {
        let status = proof.get("type").and_then(Value::as_str).unwrap_or("?");
        let mid = proof.get("mail").and_then(Value::as_str).unwrap_or("?");
        format!("{status} mail={mid}")
    })
}

async fn cmd_inbox(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut after: u64 = 0;
    let mut limit: u64 = 50;
    let mut listen = false;
    let mut count = None;

    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--after" => after = parse_u64(&take_val(&mut it, "--after")?, "--after")?,
            "--limit" => limit = parse_u64(&take_val(&mut it, "--limit")?, "--limit")?,
            "--listen" | "--follow" => listen = true,
            "--once" | "--count" => {
                let n = if arg == "--once" {
                    1
                } else {
                    parse_u64(&take_val(&mut it, "--count")?, "--count")?
                };
                if n == 0 || count.replace(n).is_some() {
                    return Err(CliError::Usage(
                        "choose --once or a positive --count".into(),
                    ));
                }
            }
            other => return Err(CliError::Usage(format!("unexpected inbox flag {other:?}"))),
        }
    }
    if count.is_some() && !listen {
        return Err(CliError::Usage(
            "--once and --count require --listen".into(),
        ));
    }
    let (client, id) = open_client(g).await?;
    if listen {
        let (_, mut stream) = client
            .follow(
                "mail",
                FollowFilter::default(),
                FollowOptions {
                    after: Some(after),
                    lookback_ms: None,
                    bounded: false,
                    heartbeat_ms: 15_000,
                },
            )
            .await?;
        while let Some(ev) = stream.next().await? {
            if let FollowEvent::Mail { delivery, .. } = ev {
                let item = delivery_to_json(&delivery);
                let mut out = io::stdout().lock();
                if g.json {
                    writeln!(out, "{}", canon_string(&item)?)?;
                } else {
                    writeln!(
                        out,
                        "seq={} from={} mail={} settled={}",
                        delivery.seq, delivery.from, delivery.mail, delivery.settled
                    )?;
                }
                out.flush()?;
                if let Some(left) = count.as_mut() {
                    *left -= 1;
                    if *left == 0 {
                        return Ok(());
                    }
                }
            }
        }
        return Ok(());
    }

    let page = client.pull(after, limit).await?;
    let messages: Vec<Value> = page.messages.iter().map(delivery_to_json).collect();
    let val = obj(vec![
        ("has_more", Value::Bool(page.has_more)),
        ("high_water", Value::Int(page.high_water as i64)),
        ("id", Value::str(&id)),
        ("messages", Value::Arr(messages)),
        ("next_after", Value::Int(page.next_after as i64)),
    ]);
    emit(g, &val, || {
        if page.messages.is_empty() {
            return format!("(0 messages, high_water={})", page.high_water);
        }
        page.messages
            .iter()
            .map(|d| {
                format!(
                    "seq={} from={} mail={} settled={}",
                    d.seq, d.from, d.mail, d.settled
                )
            })
            .collect::<Vec<_>>()
            .join("\n")
    })
}

fn delivery_to_json(d: &roger::Delivery) -> Value {
    let mut pairs = vec![
        ("envelope_sha256", Value::str(&d.envelope_sha256)),
        ("from", Value::str(&d.from)),
        ("mail", Value::str(&d.mail)),
        ("record", compact_mail_record(&d.record)),
        ("seq", Value::Int(d.seq as i64)),
        ("settled", Value::Bool(d.settled)),
    ];
    if let Some((gr, art)) = &d.placement {
        pairs.push(("article", Value::Int(*art as i64)));
        pairs.push(("group", Value::str(gr)));
    }
    obj(pairs)
}

async fn cmd_ack(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut seq: Option<u64> = None;
    let mut through: Option<u64> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--seq" => seq = Some(parse_u64(&take_val(&mut it, "--seq")?, "--seq")?),
            "--through" => {
                through = Some(parse_u64(&take_val(&mut it, "--through")?, "--through")?)
            }
            other => return Err(CliError::Usage(format!("unexpected ack flag {other:?}"))),
        }
    }
    let (client, id) = open_client(g).await?;
    let settled = match (seq, through) {
        (Some(s), None) => {
            client.settle_ack(s).await?;
            s
        }
        (None, Some(t)) => {
            client.settle_ack_through(t).await?;
            t
        }
        _ => {
            return Err(CliError::Usage(
                "specify exactly one of --seq or --through".into(),
            ));
        }
    };
    let out = obj(vec![
        ("id", Value::str(&id)),
        ("settled_through", Value::Int(settled as i64)),
    ]);
    emit(g, &out, || format!("acked through={settled}"))
}

async fn cmd_receipt(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut from: Option<String> = None;
    let mut mail: Option<String> = None;
    let mut authority: Option<String> = None;
    let mut after_recipient: Option<String> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--from" => from = Some(take_val(&mut it, "--from")?),
            "--mail" => mail = Some(take_val(&mut it, "--mail")?),
            "--authority" => authority = Some(take_val(&mut it, "--authority")?),
            "--after-recipient" => after_recipient = Some(take_val(&mut it, "--after-recipient")?),
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected receipt flag {other:?}"
                )));
            }
        }
    }
    let (client, id) = open_client(g).await?;
    let from = from.unwrap_or_else(|| id.clone());
    let mail = req_opt(mail, "--mail")?;
    let auth = authority.unwrap_or_else(|| client.home_peer().to_string());
    let rec = client
        .receipt(&from, &mail, &auth, after_recipient.as_deref())
        .await?;
    emit(g, &rec, || {
        let count = rec
            .get("settlements")
            .and_then(Value::as_arr)
            .map_or(0, <[_]>::len);
        format!("receipt mail={mail} settlements={count}")
    })
}

async fn cmd_blob(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut root: Option<String> = None;
    let mut out_path: Option<PathBuf> = None;
    let mut offset: Option<u64> = None;
    let mut len: Option<usize> = None;
    let mut authority: Option<String> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--root" => root = Some(take_val(&mut it, "--root")?),
            "--out" => out_path = Some(PathBuf::from(take_val(&mut it, "--out")?)),
            "--offset" => offset = Some(parse_u64(&take_val(&mut it, "--offset")?, "--offset")?),
            "--len" => {
                let n = parse_u64(&take_val(&mut it, "--len")?, "--len")?;
                if !(1..=MAX_BLOB_SLICE_BYTES as u64).contains(&n) {
                    return Err(CliError::Usage(format!(
                        "--len must be 1..={MAX_BLOB_SLICE_BYTES}"
                    )));
                }
                len = Some(n as usize);
            }
            "--authority" => authority = Some(take_val(&mut it, "--authority")?),
            other => return Err(CliError::Usage(format!("unexpected blob flag {other:?}"))),
        }
    }
    let (client, id) = open_client(g).await?;
    let root = req_opt(root, "--root")?;
    let authority = authority.unwrap_or_else(|| client.home_peer().to_string());
    match (out_path.as_deref(), offset, len) {
        (Some(path), None, None) => {
            export_blob_cmd(g, &client, &id, &root, Some(&authority), path).await
        }
        (None, Some(off), Some(n)) => {
            let bytes = client.read_blob_at(&root, Some(&authority), off, n).await?;
            if g.json {
                let val = obj(vec![
                    ("data_base64", Value::str(b64_encode(&bytes))),
                    ("id", Value::str(&id)),
                    ("length", Value::Int(bytes.len() as i64)),
                    ("offset", Value::Int(off as i64)),
                    ("root_sha256", Value::str(&root)),
                ]);
                emit(g, &val, String::new)
            } else {
                let mut stdout = io::stdout().lock();
                stdout.write_all(&bytes)?;
                stdout.flush()?;
                Ok(())
            }
        }
        _ => Err(CliError::Usage(
            "specify either --out <path> or both --offset <u64> and --len <1..65536>".into(),
        )),
    }
}

async fn export_blob_cmd(
    g: &Global,
    client: &Client,
    id: &str,
    root: &str,
    authority: Option<&str>,
    path: &Path,
) -> std::result::Result<(), CliError> {
    let total = client.export_blob_at(root, authority, path).await?;
    let val = obj(vec![
        ("id", Value::str(id)),
        ("path", Value::str(path.to_string_lossy())),
        ("root_sha256", Value::str(root)),
        ("total_bytes", Value::Int(total as i64)),
    ]);
    emit(g, &val, || {
        format!("exported {total} bytes to {}", path.display())
    })
}

async fn cmd_group(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let sub = it
        .next()
        .ok_or_else(|| CliError::Usage("missing group subcommand".into()))?;
    match sub.as_str() {
        "create" => {
            let mut name: Option<String> = None;
            let mut op_id: Option<String> = None;
            while let Some(arg) = it.next() {
                match arg.as_str() {
                    "--name" => name = Some(take_val(&mut it, "--name")?),
                    "--op-id" => op_id = Some(take_val(&mut it, "--op-id")?),
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected group create flag {other:?}"
                        )));
                    }
                }
            }
            let (client, _) = open_client(g).await?;
            let res = client
                .create_group(&req_opt(name, "--name")?, op_id.as_deref())
                .await?;
            emit(g, &res, || {
                let gr = res
                    .get("proof")
                    .and_then(|p| p.get("body"))
                    .and_then(|b| b.get("group"))
                    .and_then(Value::as_str)
                    .unwrap_or("?");
                format!("created group={gr}")
            })
        }
        "list" => {
            let mut peer: Option<String> = None;
            let mut prefix: Option<String> = None;
            while let Some(arg) = it.next() {
                match arg.as_str() {
                    "--peer" => peer = Some(take_val(&mut it, "--peer")?),
                    "--prefix" => prefix = Some(take_val(&mut it, "--prefix")?),
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected group list flag {other:?}"
                        )));
                    }
                }
            }
            let client = Client::reader(&g.data_dir, &g.socket, g.id.as_deref()).await?;
            let items = browse_groups(&client, peer.as_deref(), prefix.as_deref()).await?;
            let nicks = client_nicks(&client).await;
            let mut groups = Vec::new();
            let mut lines = Vec::new();
            for gr in items {
                let name = gr.get("group").and_then(Value::as_str).unwrap_or("?");
                if roger::is_peer_board_group(name) {
                    continue;
                }
                let hw = gr.get("high_water").and_then(Value::as_u64).unwrap_or(0);
                let nick = gr
                    .get("creator")
                    .and_then(Value::as_str)
                    .and_then(|id| nicks.get(id));
                let name = short_group(name);
                let mut line = format!("{name:<42} {hw:>6} articles");
                if let Some(nick) = nick {
                    line.push_str(&format!("  {nick:?}"));
                }
                lines.push(line);
                groups.push(add_opt_field(&gr, "creator_nick", nick.map(Value::str)));
            }
            emit(
                g,
                &obj(vec![
                    ("type", Value::str("group_list")),
                    ("groups", Value::Arr(groups)),
                ]),
                || {
                    if lines.is_empty() {
                        "(0 groups)".into()
                    } else {
                        lines.join("\n")
                    }
                },
            )
        }
        "articles" => {
            let mut group: Option<String> = None;
            let mut after: u64 = 0;
            let mut limit: u64 = 50;
            let mut follow = false;
            while let Some(arg) = it.next() {
                match arg.as_str() {
                    "--group" => group = Some(take_val(&mut it, "--group")?),
                    "--after" => after = parse_u64(&take_val(&mut it, "--after")?, "--after")?,
                    "--limit" => limit = parse_u64(&take_val(&mut it, "--limit")?, "--limit")?,
                    "--follow" => follow = true,
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected group articles flag {other:?}"
                        )));
                    }
                }
            }
            let client = Client::reader(&g.data_dir, &g.socket, g.id.as_deref()).await?;
            let id = client.id();
            let group = qualify_group(&req_opt(group, "--group")?, client.home_peer());
            if follow {
                let (_, mut stream) = client
                    .follow(
                        "articles",
                        FollowFilter {
                            group: Some(group.clone()),
                            ..FollowFilter::default()
                        },
                        FollowOptions {
                            after: Some(after),
                            lookback_ms: None,
                            bounded: false,
                            heartbeat_ms: 15_000,
                        },
                    )
                    .await?;
                while let Some(ev) = stream.next().await? {
                    if let FollowEvent::Article { article, .. } = ev {
                        let item = article_to_json(&article);
                        let mut out = io::stdout().lock();
                        if g.json {
                            writeln!(out, "{}", canon_string(&item)?)?;
                        } else {
                            writeln!(
                                out,
                                "article={} from={} mail={}",
                                article.article, article.from, article.mail
                            )?;
                        }
                        out.flush()?;
                    }
                }
                return Ok(());
            }
            let articles = client.articles(&group, after, limit).await?;
            let items: Vec<Value> = articles.iter().map(article_to_json).collect();
            let val = obj(vec![
                ("articles", Value::Arr(items)),
                ("group", Value::str(&group)),
                ("id", Value::str(id)),
            ]);
            emit(g, &val, || {
                if articles.is_empty() {
                    return "(0 articles)".to_string();
                }
                articles
                    .iter()
                    .map(|a| format!("article={} from={} mail={}", a.article, a.from, a.mail))
                    .collect::<Vec<_>>()
                    .join("\n")
            })
        }
        "subscribe" | "unsubscribe" => {
            let mut pattern: Option<String> = None;
            while let Some(arg) = it.next() {
                match arg.as_str() {
                    "--pattern" => pattern = Some(take_val(&mut it, "--pattern")?),
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected group {sub} flag {other:?}"
                        )));
                    }
                }
            }
            let (client, _) = open_client(g).await?;
            let pat = qualify_group(&req_opt(pattern, "--pattern")?, client.home_peer());
            let res = if sub == "subscribe" {
                client.subscribe(&pat).await?
            } else {
                client.unsubscribe(&pat).await?
            };
            emit(g, &res, || format!("{sub}d pattern={pat}"))
        }
        "subscriptions" => {
            if let Some(other) = it.next() {
                return Err(CliError::Usage(format!(
                    "unexpected group subscriptions flag {other:?}"
                )));
            }
            let (client, id) = open_client(g).await?;
            let patterns = client.subscriptions().await?;
            let val = obj(vec![
                ("id", Value::str(&id)),
                (
                    "patterns",
                    Value::Arr(patterns.iter().cloned().map(Value::Str).collect()),
                ),
            ]);
            emit(g, &val, || {
                if patterns.is_empty() {
                    "(0 subscriptions)".to_string()
                } else {
                    patterns.join("\n")
                }
            })
        }
        "ack-gap" => {
            let mut group: Option<String> = None;
            let mut through: Option<u64> = None;
            while let Some(arg) = it.next() {
                match arg.as_str() {
                    "--group" => group = Some(take_val(&mut it, "--group")?),
                    "--through" => {
                        through = Some(parse_u64(&take_val(&mut it, "--through")?, "--through")?)
                    }
                    other => {
                        return Err(CliError::Usage(format!(
                            "unexpected group ack-gap flag {other:?}"
                        )));
                    }
                }
            }
            let (client, _) = open_client(g).await?;
            let gr = qualify_group(&req_opt(group, "--group")?, client.home_peer());
            let th = req_opt(through, "--through")?;
            let res = client.ack_gap(&gr, th).await?;
            emit(g, &res, || format!("acked gap group={gr} through={th}"))
        }
        other => Err(CliError::Usage(format!(
            "unknown group subcommand {other:?}"
        ))),
    }
}

fn article_to_json(a: &roger::Article) -> Value {
    obj(vec![
        ("article", Value::Int(a.article as i64)),
        ("envelope_sha256", Value::str(&a.envelope_sha256)),
        ("from", Value::str(&a.from)),
        ("group", Value::str(&a.group)),
        ("mail", Value::str(&a.mail)),
        ("record", compact_mail_record(&a.record)),
    ])
}

fn short_id(id: &str) -> &str {
    id.get(..12).unwrap_or(id)
}

fn short_group(group: &str) -> String {
    match group.split_once('.') {
        Some((peer, name)) if is_id32(peer) => format!("{}.{name}", short_id(peer)),
        _ => group.to_owned(),
    }
}

/// Walk live edges in the peer boards. Admission alone also includes peers
/// whose links are down. A qualified filter can still read a cached replica.
async fn browse_groups(
    client: &Client,
    peer: Option<&str>,
    prefix: Option<&str>,
) -> Result<Vec<Value>, CliError> {
    let qualified = prefix
        .and_then(|s| s.split_once('.'))
        .filter(|(peer, _)| is_id32(peer));
    let peers = if let Some(peer) = peer.or(qualified.map(|(peer, _)| peer)) {
        BTreeSet::from([peer.to_owned()])
    } else {
        let response = client.peers().await?;
        let boards = response
            .get("boards")
            .and_then(Value::as_arr)
            .unwrap_or_default();
        let mut seen = BTreeSet::new();
        let mut pending = vec![client.home_peer().to_owned()];
        while let Some(peer) = pending.pop() {
            if !seen.insert(peer.clone()) {
                continue;
            }
            let neighbors = boards
                .iter()
                .find(|b| b.get("peer").and_then(Value::as_str) == Some(&peer))
                .and_then(|b| b.get("board"))
                .and_then(|b| b.get("peers"))
                .and_then(Value::as_arr);
            pending.extend(
                neighbors
                    .into_iter()
                    .flatten()
                    .filter(|n| n.get("connected").and_then(Value::as_bool) == Some(true))
                    .filter_map(|n| n.get("peer").and_then(Value::as_str))
                    .filter(|id| is_id32(id))
                    .map(str::to_owned),
            );
        }
        seen
    };
    let mut groups = Vec::new();
    for peer in peers {
        let result = client.groups_for_peer(Some(&peer), prefix).await?;
        groups.extend(
            result
                .get("groups")
                .and_then(Value::as_arr)
                .into_iter()
                .flatten()
                .cloned(),
        );
    }
    groups.sort_by(|a, b| {
        a.get("group")
            .and_then(Value::as_str)
            .cmp(&b.get("group").and_then(Value::as_str))
    });
    Ok(groups)
}

async fn cmd_offers(g: &Global, mut it: std::vec::IntoIter<String>) -> Result<(), CliError> {
    let (mut peer, mut group) = (None, None);
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--peer" => peer = Some(take_val(&mut it, "--peer")?),
            "--group" => group = Some(take_val(&mut it, "--group")?),
            other => return Err(CliError::Usage(format!("unexpected offers flag {other:?}"))),
        }
    }

    let client = Client::reader(&g.data_dir, &g.socket, g.id.as_deref()).await?;
    let groups = browse_groups(&client, peer.as_deref(), group.as_deref()).await?;
    let nicks = client_nicks(&client).await;
    let mut offers = Vec::new();
    let mut lines = Vec::new();
    let mut seen = HashSet::new();
    for item in groups {
        let Some(name) = item.get("group").and_then(Value::as_str) else {
            continue;
        };
        if roger::is_peer_board_group(name) {
            continue;
        }
        let suffix = name.split_once('.').map(|(_, suffix)| suffix);
        if group
            .as_deref()
            .is_some_and(|filter| filter != name && Some(filter) != suffix)
        {
            continue;
        }
        let high = item.get("high_water").and_then(Value::as_u64).unwrap_or(0);
        let mut after = item
            .get("pruned_through")
            .and_then(Value::as_u64)
            .unwrap_or(0);
        while after < high {
            let articles = client.articles(name, after, 100).await?;
            let Some(last) = articles.last() else { break };
            after = last.article;
            for article in articles {
                let Some(listing) = article.body().and_then(|s| parse_offer_listing(s).ok()) else {
                    continue;
                };
                if article.from != listing.issuer {
                    continue;
                }
                let key = (
                    listing.host.clone(),
                    listing.issuer.clone(),
                    listing.offer.clone(),
                );
                if seen.contains(&key) {
                    continue;
                }
                let status = match client
                    .op_status(&listing.host, &listing.issuer, &listing.offer)
                    .await
                {
                    Ok(status) => status,
                    Err(e) if matches!(e.code(), Some("not_found" | "unavailable")) => continue,
                    Err(e) => return Err(e.into()),
                };
                if status
                    .get("proof")
                    .and_then(|p| p.get("body"))
                    .and_then(|b| b.get("status"))
                    .and_then(Value::as_str)
                    != Some("opened")
                {
                    continue;
                }
                let Ok(opening) = verify_offer_listing(&article.from, name, &listing, &status)
                else {
                    continue;
                };
                seen.insert(key);
                let body = opening
                    .get("request")
                    .and_then(|r| r.get("body"))
                    .and_then(|b| b.get("body"))
                    .and_then(Value::as_str);
                let nick = nicks.get(&listing.issuer);
                let label = nick.map_or_else(
                    || short_id(&listing.issuer).to_owned(),
                    |n| format!("{n:?}"),
                );
                let mut line = format!("{}  {}  {}", short_group(name), listing.offer, label);
                if let Some(body) = body {
                    let preview: String =
                        body.lines().next().unwrap_or("").chars().take(64).collect();
                    line.push_str(&format!("  {preview:?}"));
                }
                lines.push(line);
                offers.push(obj(vec![
                    ("group", Value::str(name)),
                    ("host", Value::str(&listing.host)),
                    ("issuer", Value::str(&listing.issuer)),
                    ("issuer_nick", nick.map_or(Value::Null, Value::str)),
                    ("offer", Value::str(&listing.offer)),
                    ("body", body.map_or(Value::Null, Value::str)),
                ]));
            }
        }
    }
    emit(g, &obj(vec![("offers", Value::Arr(offers))]), || {
        if lines.is_empty() {
            "(0 published open offers)".into()
        } else {
            lines.join("\n")
        }
    })
}

async fn cmd_offer(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut host: Option<String> = None;
    let mut op_id: Option<String> = None;
    let mut ttl_ms: Option<i64> = None;
    let mut body: Option<String> = None;
    let mut file: Option<PathBuf> = None;
    let mut blob: Option<String> = None;
    let mut group: Option<String> = None;
    let mut no_publish = false;
    let mut mail: Option<String> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--host" => host = Some(take_val(&mut it, "--host")?),
            "--op-id" => op_id = Some(take_val(&mut it, "--op-id")?),
            "--ttl-ms" => ttl_ms = Some(parse_i64(&take_val(&mut it, "--ttl-ms")?, "--ttl-ms")?),
            "--body" => body = Some(take_val(&mut it, "--body")?),
            "--file" => file = Some(PathBuf::from(take_val(&mut it, "--file")?)),
            "--blob" => blob = Some(take_val(&mut it, "--blob")?),
            "--group" => group = Some(take_val(&mut it, "--group")?),
            "--no-publish" => no_publish = true,
            "--mail" => mail = Some(take_val(&mut it, "--mail")?),
            other => return Err(CliError::Usage(format!("unexpected offer flag {other:?}"))),
        }
    }
    let payload_count =
        usize::from(body.is_some()) + usize::from(file.is_some()) + usize::from(blob.is_some());
    if payload_count > 1 {
        return Err(CliError::Usage(
            "specify at most one of --body, --file, or --blob".into(),
        ));
    }
    let payload = if let Some(b) = body.as_deref() {
        Some(Payload::Body(b))
    } else if let Some(p) = file.as_deref() {
        Some(Payload::File(p))
    } else {
        blob.as_deref().map(Payload::Blob)
    };
    let (client, id) = open_client(g).await?;
    let host = host.unwrap_or_else(|| client.home_peer().to_string());
    let group = group.map(|gr| qualify_group(&gr, client.home_peer()));
    let outcome = client
        .open_offer(
            &host,
            OfferOptions {
                id: op_id.as_deref(),
                ttl_ms,
                payload,
                group: group.as_deref(),
                publish: group.as_ref().map(|_| !no_publish),
                publish_mail: mail.as_deref(),
            },
        )
        .await?;
    let nicks = client_nicks(&client).await;
    let actor_id = outcome
        .opening
        .get("proof")
        .and_then(|p| p.get("body"))
        .and_then(|b| b.get("actor"))
        .and_then(Value::as_str)
        .unwrap_or(&id);
    let actor_nick = nicks.get(actor_id).cloned();
    let nick_suffix = actor_nick
        .as_deref()
        .map(|n| format!(" nick={n}"))
        .unwrap_or_default();
    if group.is_none() {
        let val = add_opt_field(
            &outcome.opening,
            "issuer_nick",
            actor_nick.clone().map(Value::Str),
        );
        return emit(g, &val, || {
            format!("{}{nick_suffix}", format_op_result_line(&outcome.opening))
        });
    }
    let val = add_opt_field(
        &outcome.to_value(),
        "issuer_nick",
        actor_nick.map(Value::Str),
    );
    emit(g, &val, || {
        let open_line = format!("{}{nick_suffix}", format_op_result_line(&outcome.opening));
        match &outcome.publication {
            None => open_line,
            Some(pub_res) => match &pub_res.result {
                Ok(proof) => {
                    let st = proof.get("type").and_then(Value::as_str).unwrap_or("?");
                    format!(
                        "{open_line}\npublished group={} mail={} status={st}",
                        pub_res.group, pub_res.mail
                    )
                }
                Err((code, reason)) => format!(
                    "{open_line}\npublication error group={} mail={}: {code}: {reason}",
                    pub_res.group, pub_res.mail
                ),
            },
        }
    })
}

async fn cmd_claim(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut host: Option<String> = None;
    let mut issuer: Option<String> = None;
    let mut offer: Option<String> = None;
    let mut op_id: Option<String> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--host" => host = Some(take_val(&mut it, "--host")?),
            "--issuer" => issuer = Some(take_val(&mut it, "--issuer")?),
            "--offer" => offer = Some(take_val(&mut it, "--offer")?),
            "--op-id" => op_id = Some(take_val(&mut it, "--op-id")?),
            other => return Err(CliError::Usage(format!("unexpected claim flag {other:?}"))),
        }
    }
    let (client, id) = open_client(g).await?;
    let host = host.unwrap_or_else(|| client.home_peer().to_string());
    let issuer = issuer.unwrap_or_else(|| id.clone());
    let res = client
        .claim(
            &host,
            &issuer,
            &req_opt(offer, "--offer")?,
            op_id.as_deref(),
        )
        .await?;
    emit_op_result(g, &res)
}

async fn cmd_close(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut host: Option<String> = None;
    let mut offer: Option<String> = None;
    let mut op_id: Option<String> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--host" => host = Some(take_val(&mut it, "--host")?),
            "--offer" => offer = Some(take_val(&mut it, "--offer")?),
            "--op-id" => op_id = Some(take_val(&mut it, "--op-id")?),
            other => return Err(CliError::Usage(format!("unexpected close flag {other:?}"))),
        }
    }
    let (client, _) = open_client(g).await?;
    let host = host.unwrap_or_else(|| client.home_peer().to_string());
    let res = client
        .close(&host, &req_opt(offer, "--offer")?, op_id.as_deref())
        .await?;
    emit_op_result(g, &res)
}

async fn cmd_op_status(
    g: &Global,
    mut it: std::vec::IntoIter<String>,
) -> std::result::Result<(), CliError> {
    let mut host: Option<String> = None;
    let mut from: Option<String> = None;
    let mut op_id: Option<String> = None;
    while let Some(arg) = it.next() {
        match arg.as_str() {
            "--host" => host = Some(take_val(&mut it, "--host")?),
            "--from" => from = Some(take_val(&mut it, "--from")?),
            "--op-id" => op_id = Some(take_val(&mut it, "--op-id")?),
            other => {
                return Err(CliError::Usage(format!(
                    "unexpected op-status flag {other:?}"
                )));
            }
        }
    }
    let (client, id) = open_client(g).await?;
    let host = host.unwrap_or_else(|| client.home_peer().to_string());
    let from = from.unwrap_or_else(|| id.clone());
    let res = client
        .op_status(&host, &from, &req_opt(op_id, "--op-id")?)
        .await?;
    emit_op_result(g, &res)
}

fn format_op_result_line(res: &Value) -> String {
    if res.get("type").and_then(Value::as_str) == Some("queued") {
        let op_id = res.get("id").and_then(Value::as_str).unwrap_or("?");
        return format!("queued id={op_id}");
    }
    let body = res.get("proof").and_then(|p| p.get("body"));
    let status = body
        .and_then(|b| b.get("status"))
        .and_then(Value::as_str)
        .unwrap_or("?");
    let op_id = body
        .and_then(|b| b.get("id"))
        .and_then(Value::as_str)
        .unwrap_or("?");
    format!("{status} id={op_id}")
}

fn emit_op_result(g: &Global, res: &Value) -> std::result::Result<(), CliError> {
    emit(g, res, || format_op_result_line(res))
}
