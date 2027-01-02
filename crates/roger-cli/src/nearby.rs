//! Opt-in bootstrap through noninteractive, host-key-checked SSH. Network
//! discovery yields hints; admission still goes through an ordinary pass.
use super::*;
use std::net::SocketAddr;
use std::process::Stdio;
use std::time::Duration;
use tokio::{process::Command, time::timeout};

fn host_ok(host: &str) -> bool {
    !host.is_empty()
        && !host.starts_with('-')
        && host
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.:@".contains(&b))
}
async fn output(cmd: &mut Command) -> io::Result<String> {
    let out = timeout(
        Duration::from_secs(6),
        cmd.stdin(Stdio::null()).kill_on_drop(true).output(),
    )
    .await??;
    if !out.status.success() {
        return Err(io::Error::other(
            String::from_utf8_lossy(&out.stderr).trim().to_owned(),
        ));
    }
    String::from_utf8(out.stdout).map_err(io::Error::other)
}
async fn ssh(host: &str, action: &str) -> io::Result<Value> {
    if !host_ok(host) {
        return Err(io::Error::other("invalid SSH host"));
    }
    let s = output(Command::new("ssh").args([
        "-T",
        "-oBatchMode=yes",
        "-oConnectTimeout=2",
        "-oStrictHostKeyChecking=yes",
        "-oClearAllForwardings=yes",
        "-oForwardAgent=no",
        "--",
        host,
        "roger",
        "--json",
        action,
    ]))
    .await?;
    roger::parse_json_value(s.trim())
}

pub(super) async fn pass(host: &str) -> Result<String, CliError> {
    let remote = ssh(host, "pass").await?;
    let uri = remote
        .get("uri")
        .and_then(Value::as_str)
        .ok_or_else(|| io::Error::other("remote pass returned no URI"))?;
    let parsed = roger::parse_pass_target(uri)?;
    if let Some(addr) = parsed
        .endpoint
        .as_deref()
        .and_then(|s| s.parse::<SocketAddr>().ok())
        && (addr.ip().is_unspecified() || addr.ip().is_loopback())
    {
        let config = output(Command::new("ssh").args(["-G", "--", host])).await?;
        let name = config
            .lines()
            .find_map(|s| s.strip_prefix("hostname "))
            .ok_or_else(|| io::Error::other("SSH hostname missing"))?;
        let endpoint = tokio::net::lookup_host((name, addr.port()))
            .await?
            .find(|a| a.is_ipv4() == addr.is_ipv4())
            .ok_or_else(|| io::Error::other("no matching SSH address"))?;
        return Ok(roger::format_pass_uri(
            &endpoint.to_string(),
            parsed.slot,
            &parsed.phrase,
        ));
    }
    Ok(uri.to_owned())
}

pub(super) async fn scan(g: &Global) -> Result<Vec<(String, Value)>, CliError> {
    let status = daemon_status(&g.data_dir, &g.socket).await?;
    let mut seen = HashSet::new();
    seen.extend(status.get("id").and_then(Value::as_str).map(str::to_owned));
    seen.extend(
        status
            .get("admitted")
            .and_then(Value::as_arr)
            .unwrap_or_default()
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned),
    );
    let mut hosts = BTreeSet::new();
    if let Some(home) = std::env::var_os("HOME")
        && let Ok(config) = std::fs::read_to_string(PathBuf::from(home).join(".ssh/config"))
    {
        for line in config.lines() {
            let mut words = line
                .split('#')
                .next()
                .unwrap_or_default()
                .split_whitespace();
            if words.next().is_some_and(|s| s.eq_ignore_ascii_case("Host")) {
                hosts.extend(words.filter(|s| host_ok(s)).map(str::to_owned));
            }
        }
    }
    if let Ok(s) = output(Command::new("tailscale").args(["status", "--json"])).await
        && let Ok(ts) = serde_json::from_str::<serde_json::Value>(&s)
        && let Some(me) = ts["Self"]["UserID"].as_u64()
        && let Some(peers) = ts["Peer"].as_object()
    {
        for p in peers
            .values()
            .filter(|p| p["UserID"] == me && p["Online"] == true && p["Expired"] != true)
        {
            if let Some(ip) = p["TailscaleIPs"][0].as_str().filter(|s| host_ok(s)) {
                hosts.insert(ip.to_owned());
            }
        }
    }
    let mut tasks = tokio::task::JoinSet::new();
    let mut found = vec![];
    let mut hosts = hosts.into_iter();
    loop {
        while tasks.len() < 12
            && let Some(host) = hosts.next()
        {
            tasks.spawn(async move {
                let status = ssh(&host, "status").await;
                (host, status)
            });
        }
        let Some(result) = tasks.join_next().await else {
            break;
        };
        if let Ok((host, Ok(st))) = result
            && let Some(id) = st
                .get("id")
                .and_then(Value::as_str)
                .filter(|id| is_id32(id))
            && seen.insert(id.to_owned())
        {
            found.push((host, st));
        }
    }
    found.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(found)
}

pub(super) async fn join_all(g: &Global) -> Result<(), CliError> {
    let mut joined = Vec::new();
    for (host, _) in scan(g).await? {
        let uri = pass(&host).await?;
        let alias = (has_owner_key(&g.data_dir) && host.parse::<std::net::IpAddr>().is_err())
            .then_some(host.as_str());
        joined.push(join_one(g, &uri, alias).await?);
    }
    let count = joined.len();
    emit(g, &obj(vec![("joined", Value::Arr(joined))]), || {
        format!("joined {count} peers")
    })
}
