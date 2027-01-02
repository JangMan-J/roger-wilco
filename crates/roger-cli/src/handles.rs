use super::*;

pub(super) async fn peers(g: &Global, args: Vec<String>) -> Result<(), CliError> {
    let peers = match args.as_slice() {
        [cmd, id, name] if cmd == "alias" => {
            let result = roger::alias_peer(&g.data_dir, &g.socket, id, name).await?;
            return emit(g, &result, || format!("{name}={id}"));
        }
        [] => daemon_peers(&g.data_dir, &g.socket).await?,
        [flag] if flag == "--reconnect" => {
            roger::reconnect(&g.data_dir, &g.socket, None, None).await?
        }
        _ => {
            return Err(CliError::Usage(
                "peers [--reconnect] | peers alias PEER NAME".into(),
            ));
        }
    };
    emit(g, &peers, || {
        let home = peers.get("self").and_then(Value::as_str).unwrap_or("?");
        let mut lines = vec![format!("self={home} ({})", roger::hostname())];
        for peer in peers
            .get("admissions")
            .and_then(Value::as_arr)
            .unwrap_or_default()
        {
            let field = |key| peer.get(key).and_then(Value::as_str).unwrap_or("-");
            lines.push(format!(
                "{} {} {} connected={}",
                field("alias"),
                field("peer"),
                field("endpoint"),
                peer.get("connected")
                    .and_then(Value::as_bool)
                    .unwrap_or(false)
            ));
        }
        lines.join("\n")
    })
}

pub(super) async fn who(g: &Global, args: Vec<String>) -> Result<(), CliError> {
    if args
        .iter()
        .any(|s| !matches!(s.as_str(), "--reconnect" | "--nearby"))
    {
        return Err(CliError::Usage("who [--reconnect] [--nearby]".into()));
    }
    let mut entries = roger::directory(
        &g.data_dir,
        &g.socket,
        args.iter().any(|s| s == "--reconnect"),
    )
    .await?;
    let mut unpaired = vec![];
    if args.iter().any(|s| s == "--nearby") {
        for (host, status) in nearby::scan(g).await? {
            entries.extend(roger::local_addresses(&status, &host));
            unpaired.push(obj(vec![
                ("host", Value::str(host)),
                ("peer", status.get("id").cloned().unwrap_or(Value::Null)),
            ]));
        }
    }
    let mut lines = vec![
        format!("self={}", roger::hostname()),
        format!("{:<38} {:<20} {:<12} ID", "HANDLE", "PEER", "STATE"),
    ];
    let clients = entries
        .into_iter()
        .map(|a| {
            let state = if a.acp_serving {
                "acp-serving"
            } else if a.connected {
                "connected"
            } else {
                "offline"
            };
            lines.push(format!(
                "{:<38} {:<20} {:<12} {}",
                a.handle().escape_debug(),
                a.alias.escape_debug(),
                state,
                &a.id[..12]
            ));
            obj(vec![
                ("handle", Value::str(a.handle())),
                ("nick", a.nick.map_or(Value::Null, Value::str)),
                ("peer", Value::str(a.peer)),
                ("alias", Value::str(a.alias)),
                ("id", Value::str(a.id)),
                ("connected", Value::Bool(a.connected)),
                ("acp_serving", Value::Bool(a.acp_serving)),
            ])
        })
        .collect();
    for item in &unpaired {
        lines.push(format!(
            "unpaired: {}",
            item.get("host").and_then(Value::as_str).unwrap_or_default()
        ));
    }
    emit(
        g,
        &obj(vec![
            ("clients", Value::Arr(clients)),
            ("nearby", Value::Arr(unpaired)),
        ]),
        || lines.join("\n"),
    )
}

pub(super) async fn use_identity(
    g: &Global,
    it: std::vec::IntoIter<String>,
) -> Result<(), CliError> {
    let (mut name, mut suffix) = (None, false);
    for arg in it {
        match arg.as_str() {
            "--auto-suffix" => suffix = true,
            n if !n.starts_with('-') && name.is_none() => name = Some(arg),
            _ => return Err(CliError::Usage("identity use NICK [--auto-suffix]".into())),
        }
    }
    let base = name
        .as_deref()
        .or(g.id.as_deref())
        .ok_or_else(|| CliError::Usage("identity use needs a nickname".into()))?;
    let client = if suffix {
        Client::available_nick(&g.data_dir, &g.socket, base, false).await?
    } else {
        Client::use_nick(&g.data_dir, &g.socket, base).await?
    };
    let id = client.id();
    let status = client.status().await?;
    let nick = roger::local_addresses(&status, "self")
        .into_iter()
        .find(|a| a.id == id)
        .and_then(|a| a.nick)
        .unwrap_or_default();
    emit(
        g,
        &obj(vec![
            ("id", Value::str(id)),
            ("nick", Value::str(&nick)),
            ("home_peer", Value::str(client.home_peer())),
            ("key_seq", Value::Int(client.key_seq() as i64)),
        ]),
        || format!("{nick} {id}"),
    )
}

fn cutoff(s: &str) -> Result<i64, CliError> {
    let invalid = || CliError::Usage("--unused-for expects 7d, 24h or 30m".into());
    let (n, unit) = s
        .split_at_checked(s.len().saturating_sub(1))
        .ok_or_else(invalid)?;
    let scale = match unit {
        "d" => 86400000,
        "h" => 3600000,
        "m" => 60000,
        _ => return Err(invalid()),
    };
    let ms = n
        .parse::<i64>()
        .ok()
        .filter(|n| *n > 0)
        .and_then(|n| n.checked_mul(scale))
        .ok_or_else(invalid)?;
    Ok(roger::now_unix_ms()? - ms)
}

pub(super) async fn retire(
    g: &Global,
    action: &str,
    mut it: std::vec::IntoIter<String>,
) -> Result<(), CliError> {
    let (mut name, mut before, mut force) = (None, None, false);
    while let Some(arg) = it.next() {
        match (action, arg.as_str()) {
            ("remove", "--force") => force = true,
            ("remove", s) if !s.starts_with('-') && name.is_none() => name = Some(arg),
            ("prune", "--nick") => name = Some(take_val(&mut it, "--nick")?),
            ("prune", "--unused-for") => {
                before = Some(cutoff(&take_val(&mut it, "--unused-for")?)?)
            }
            _ => {
                return Err(CliError::Usage(format!(
                    "unexpected identity {action} argument {arg}"
                )));
            }
        }
    }
    if action == "remove" {
        let name = name
            .as_deref()
            .or(g.id.as_deref())
            .ok_or_else(|| CliError::Usage("identity remove needs a name or ID".into()))?;
        let id = resolve_address(&g.data_dir, &g.socket, AddressKind::Local, name).await?;
        let out = roger::remove_identity(&g.data_dir, &g.socket, &id, force, None).await?;
        return emit(g, &out, || format!("removed {id}"));
    }
    if g.id.is_some() {
        return Err(CliError::Usage(
            "prune takes --nick, not --as, --id or ROGER_ID".into(),
        ));
    }
    let result = roger::prune_identities(&g.data_dir, &g.socket, name.as_deref(), before).await?;
    emit(g, &result, || {
        format!(
            "removed={} skipped={}",
            result
                .get("removed")
                .and_then(Value::as_arr)
                .unwrap_or_default()
                .len(),
            result
                .get("skipped")
                .and_then(Value::as_arr)
                .unwrap_or_default()
                .len()
        )
    })
}
