//! Local directory. Only resolved identities leave this boundary.
use super::*;
use std::collections::BTreeMap;

fn rows<'a>(v: &'a Value, key: &str) -> &'a [Value] {
    v.get(key).and_then(Value::as_arr).unwrap_or_default()
}
fn field<'a>(v: &'a Value, key: &str) -> Option<&'a str> {
    v.get(key)?.as_str()
}
fn flag(v: &Value, key: &str) -> bool {
    v.get(key).and_then(Value::as_bool) == Some(true)
}
pub(super) fn status_nick<'a>(status: &'a Value, id: &str) -> Option<&'a str> {
    field(
        rows(status, "clients")
            .iter()
            .find(|v| field(v, "id") == Some(id))?,
        "nick",
    )
}

pub(super) fn query_key(dir: &Path) -> io::Result<Option<SecretIdentity>> {
    if has_owner_key(dir)
        && let Ok(owner) = SecretIdentity::load(&dir.join("owner.key"))
    {
        return Ok(Some(owner));
    }
    for id in client_ids(dir)? {
        if let Ok(identity) = SecretIdentity::load(&client_paths(dir, &id).0) {
            return Ok(Some(identity));
        }
    }
    Ok(None)
}

async fn transient(socket: &Path, key: &SecretIdentity) -> Result<Ipc> {
    let greeting = Greeted::connect(socket).await?;
    if key.chain().home_peer() != Some(greeting.home.id32())
        && greeting.home.owner_id32() != Some(key.id32())
    {
        return Err(Error::local(
            "unauthorized",
            "key does not belong to this daemon",
        ));
    }
    greeting.authenticate_mode(key, None, true).await
}

pub(super) async fn query(socket: &Path, key: &SecretIdentity, frame: Value) -> Result<Value> {
    let ipc = transient(socket, key).await?;
    Ok(ipc.request(frame).await?.without_keys(&["req"])?)
}

pub(super) async fn daemon_request(dir: &Path, socket: &Path, frame: Value) -> Result<Value> {
    let key = query_key(dir)?.ok_or_else(|| {
        Error::local(
            "unauthorized",
            "create a client identity or mount owner.key",
        )
    })?;
    query(socket, &key, frame).await
}

pub fn hostname() -> String {
    std::fs::read_to_string("/proc/sys/kernel/hostname")
        .or_else(|_| std::fs::read_to_string("/etc/hostname"))
        .ok()
        .map(|s| s.trim().to_owned())
        .or_else(|| std::env::var("COMPUTERNAME").ok())
        .unwrap_or_else(|| "self".into())
}

pub async fn reconnect(
    dir: &Path,
    socket: &Path,
    peer: Option<&str>,
    nick: Option<&str>,
) -> Result<Value> {
    let mut fields = vec![
        ("type", Value::str("peers")),
        ("reconnect", Value::Bool(true)),
    ];
    if let Some(p) = peer {
        fields.push(("peer", Value::str(p)));
    }
    if let Some(n) = nick {
        fields.push(("nick", Value::str(n)));
    }
    daemon_request(dir, socket, obj(fields)).await
}

pub async fn alias_peer(dir: &Path, socket: &Path, peer: &str, alias: &str) -> Result<Value> {
    let peer = resolve_address(dir, socket, AddressKind::Peer, peer).await?;
    daemon_request(
        dir,
        socket,
        obj(vec![
            ("type", Value::str("alias")),
            ("peer", Value::str(peer)),
            ("alias", Value::str(alias)),
        ]),
    )
    .await
}

#[derive(Debug, Clone)]
pub struct Address {
    pub id: String,
    pub nick: Option<String>,
    pub peer: String,
    pub alias: String,
    pub connected: bool,
    pub acp_serving: bool,
}
impl Address {
    pub fn handle(&self) -> String {
        format!(
            "{}@{}",
            self.nick.as_deref().unwrap_or(&self.id[..12]),
            self.alias
        )
    }
    fn from_row(v: &Value, key: &str, peer: &str, alias: &str) -> Option<Self> {
        let id = field(v, key).filter(|id| is_id32(id))?;
        if key == "address"
            && !roger_crypto::keychain::verify_client_home_one_hash(
                id,
                peer,
                field(v, "pk_0")?,
                field(v, "next_pk_hash_0")?,
            )
        {
            return None;
        }
        Some(Self {
            id: id.to_owned(),
            nick: field(v, "nick").map(str::to_owned),
            peer: peer.to_owned(),
            alias: alias.to_owned(),
            connected: flag(v, "connected"),
            acp_serving: key == "id" && flag(v, "acp_serving"),
        })
    }
}

fn peer_names(peers: &Value) -> BTreeMap<String, String> {
    let mut names = BTreeMap::new();
    for row in rows(peers, "boards")
        .iter()
        .chain(rows(peers, "admissions"))
    {
        if let Some(id) = field(row, "peer").filter(|id| is_id32(id)) {
            names.insert(
                id.to_owned(),
                field(row, "alias").unwrap_or(&id[..12]).to_owned(),
            );
        }
    }
    if let Some(id) = field(peers, "self") {
        names.insert(id.to_owned(), hostname());
    }
    names
}

pub fn local_addresses(status: &Value, alias: &str) -> Vec<Address> {
    let home = field(status, "id").unwrap_or_default();
    rows(status, "clients")
        .iter()
        .filter_map(|v| Address::from_row(v, "id", home, alias))
        .collect()
}

fn addresses(status: &Value, peers: &Value) -> Vec<Address> {
    let mut entries = local_addresses(status, &hostname());
    let names = peer_names(peers);
    for row in rows(peers, "boards") {
        let Some(peer) = field(row, "peer") else {
            continue;
        };
        if Some(peer) == field(status, "id") {
            continue;
        }
        if let (Some(alias), Some(board)) = (names.get(peer), row.get("board")) {
            entries.extend(
                rows(board, "addresses")
                    .iter()
                    .filter_map(|v| Address::from_row(v, "address", peer, alias)),
            );
        }
    }
    entries
}

pub async fn directory(dir: &Path, socket: &Path, redial: bool) -> Result<Vec<Address>> {
    let peers = if redial {
        reconnect(dir, socket, None, None).await?
    } else {
        daemon_peers(dir, socket).await?
    };
    Ok(addresses(&daemon_status(dir, socket).await?, &peers))
}

#[derive(PartialEq, Eq, Clone, Copy)]
pub enum AddressKind {
    Local,
    Peer,
    Recipient,
}

pub fn id_prefix(name: &str) -> bool {
    (8..=64).contains(&name.len()) && name.bytes().all(|b| b.is_ascii_hexdigit())
}
fn matches(name: &str, id: &str, nick: Option<&str>) -> bool {
    nick == Some(name) || (id_prefix(name) && id.starts_with(&name.to_ascii_lowercase()))
}
fn unique(name: &str, candidates: Vec<(String, String)>) -> Result<String> {
    match candidates.as_slice() {
        [(id, _)] => Ok(id.clone()),
        [] => Err(Error::local(
            "not_found",
            format!("unknown address {name:?}"),
        )),
        _ => Err(Error::local(
            "conflict",
            format!(
                "ambiguous {name:?}: {}",
                candidates
                    .into_iter()
                    .map(|(_, s)| s)
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        )),
    }
}
fn peer_id(peers: &Value, name: &str) -> Result<String> {
    if is_id32(name) {
        return Ok(name.into());
    }
    if name == "self" {
        return Ok(reply_str(peers, "self")?.into());
    }
    unique(
        name,
        peer_names(peers)
            .into_iter()
            .filter(|(id, n)| matches(name, id, Some(n)))
            .map(|(id, n)| {
                let label = format!("{n} ({})", &id[..12]);
                (id, label)
            })
            .collect(),
    )
}

pub async fn resolve_address(
    dir: &Path,
    socket: &Path,
    kind: AddressKind,
    input: &str,
) -> Result<String> {
    if is_id32(input) {
        return Ok(input.into());
    }
    if kind == AddressKind::Peer {
        return peer_id(&daemon_peers(dir, socket).await?, input);
    }
    let status = daemon_status(dir, socket).await?;
    let mut peers = if kind == AddressKind::Local && !input.contains('@') {
        Value::Null
    } else {
        daemon_peers(dir, socket).await?
    };
    let (name, peer) = match input.rsplit_once('@') {
        Some((n, p)) => (n, Some(peer_id(&peers, p)?)),
        _ => (input, None),
    };
    let candidates = |peers: &Value| {
        addresses(&status, peers)
            .into_iter()
            .filter(|a| {
                (kind != AddressKind::Local || field(&status, "id") == Some(a.peer.as_str()))
                    && peer.as_ref().is_none_or(|p| p == &a.peer)
                    && matches(name, &a.id, a.nick.as_deref())
            })
            .filter(|a| kind != AddressKind::Local || client_paths(dir, &a.id).0.is_file())
            .map(|a| {
                let label = format!(
                    "{} ({}, connected={})",
                    a.handle(),
                    &a.id[..12],
                    a.connected
                );
                (a.id, label)
            })
            .collect::<Vec<_>>()
    };
    let mut found = candidates(&peers);
    if kind == AddressKind::Recipient
        && found.is_empty()
        && let Some(peer) = &peer
        && rows(&peers, "admissions")
            .iter()
            .any(|r| field(r, "peer") == Some(peer))
    {
        peers = reconnect(dir, socket, Some(peer), Some(name)).await?;
        found = candidates(&peers);
    }
    unique(input, found)
}

pub async fn mail_recipient(dir: &Path, socket: &Path, name: &str, force: bool) -> Result<String> {
    let id = resolve_address(dir, socket, AddressKind::Recipient, name).await?;
    if !force
        && rows(&daemon_status(dir, socket).await?, "clients")
            .iter()
            .any(|a| field(a, "id") == Some(&id) && flag(a, "acp_serving"))
    {
        return Err(Error::local(
            "conflict",
            format!("{name:?} serves ACP and may not read mail; use --force to send anyway"),
        ));
    }
    Ok(id)
}

pub async fn default_identity(dir: &Path, socket: &Path) -> Result<String> {
    let status = daemon_status(dir, socket).await?;
    let mut choices = Vec::new();
    let mut free = Vec::new();
    for a in local_addresses(&status, &hostname()) {
        let (key, lock, _) = client_paths(dir, &a.id);
        if !key.is_file() {
            continue;
        }
        let reason = if a.acp_serving {
            " ACP-serving"
        } else if lock_file(&lock).is_err() {
            " locked"
        } else {
            free.push(a.id.clone());
            ""
        };
        choices.push(format!(
            "{} ({}{reason})",
            a.nick.as_deref().unwrap_or("-"),
            &a.id[..12]
        ));
    }
    if free.len() == 1 {
        return Ok(free.remove(0));
    }
    Err(Error::local(
        "conflict",
        format!(
            "choose a mailbox with --id or --as (or run identity use): {}",
            choices.join(", ")
        ),
    ))
}

impl Client {
    /// Close the calling session and retire the mailbox if no other session or
    /// pending custody remains. A failed retirement still closes this session.
    pub async fn unenroll(self, force: bool) -> Result<Value> {
        self.path()?;
        retire_at(&self.data_dir, &self.ipc, self.id(), force, None).await
    }

    pub async fn reader(dir: &Path, socket: &Path, id: Option<&str>) -> Result<Self> {
        let key = if let Some(name) = id {
            let id = resolve_address(dir, socket, AddressKind::Local, name).await?;
            SecretIdentity::load(&client_paths(dir, &id).0)?
        } else {
            query_key(dir)?.ok_or_else(|| Error::local("unauthorized", "no local identity"))?
        };
        let greeting = Greeted::connect(socket).await?;
        Self::finish(dir, socket, key, greeting, None, None).await
    }

    /// Reserve a fresh nickname for an ephemeral session, or reuse an unlocked
    /// identity for explicit CLI use. Never delete an existing durable key on EOF.
    pub async fn available_nick(
        dir: &Path,
        socket: &Path,
        base: &str,
        fresh: bool,
    ) -> Result<Self> {
        let status = daemon_status(dir, socket).await?;
        let clients = rows(&status, "clients");
        for n in 1..=u32::MAX {
            let name = if n == 1 {
                base.to_owned()
            } else {
                format!("{base}-{n}")
            };
            let mut matching = clients.iter().filter(|a| field(a, "nick") == Some(&name));
            let result = if let Some(entry) = matching.next() {
                if fresh || flag(entry, "connected") || matching.next().is_some() {
                    continue;
                }
                Self::use_nick(dir, socket, &name).await
            } else {
                Self::create_with_nick(dir, socket, Some(&name)).await
            };
            // Uniqueness is decided by Wilco's enrollment transaction, not
            // this snapshot: a racing startup may have taken the same name.
            match result {
                Err(e) if e.code() == Some("conflict") => continue,
                other => return other,
            }
        }
        Err(Error::local("conflict", "no free nickname"))
    }

    pub async fn use_nick(dir: &Path, socket: &Path, nick: &str) -> Result<Self> {
        let status = daemon_status(dir, socket).await?;
        let enrolled = local_addresses(&status, &hostname());
        let found: Vec<_> = enrolled
            .iter()
            .filter(|a| a.nick.as_deref() == Some(nick))
            .collect();
        if found.is_empty() {
            return Self::create_with_nick(dir, socket, Some(nick)).await;
        }
        let id = unique(
            nick,
            found
                .iter()
                .map(|a| (a.id.clone(), format!("{} ({})", a.handle(), &a.id[..12])))
                .collect(),
        )?;
        let (key, lock, _) = client_paths(dir, &id);
        if !key.is_file() || found[0].acp_serving || lock_file(&lock).is_err() {
            return Err(Error::local(
                "conflict",
                format!(
                    "identity {nick:?} ({id}) is in use or inaccessible; choose another handle or --auto-suffix"
                ),
            ));
        }
        Self::open(dir, socket, &id).await
    }
}

/// Attempt each enrollment once; Wilco gates removal under its presence and custody locks.
pub async fn prune_identities(
    dir: &Path,
    socket: &Path,
    nick: Option<&str>,
    before: Option<i64>,
) -> Result<Value> {
    let status = daemon_status(dir, socket).await?;
    let clients = rows(&status, "clients");
    let owner = has_owner_key(dir);
    let (mut removed, mut skipped) = (vec![], vec![]);
    for c in clients {
        let id = reply_str(c, "id")?;
        let name = field(c, "nick");
        if nick.is_some() && name != nick {
            continue;
        }
        if !owner && !client_paths(dir, id).0.is_file() {
            continue;
        }
        let result = remove_identity(dir, socket, id, false, before).await;
        match result {
            Ok(_) => removed.push(Value::str(id)),
            Err(e) if matches!(e.code(), Some("conflict" | "not_found")) => {
                skipped.push(obj(vec![
                    ("id", Value::str(id)),
                    ("reason", Value::str(e.to_string())),
                ]))
            }
            Err(e) => return Err(e),
        }
    }
    Ok(obj(vec![
        ("removed", Value::Arr(removed)),
        ("skipped", Value::Arr(skipped)),
    ]))
}

pub async fn remove_identity(
    dir: &Path,
    socket: &Path,
    id: &str,
    force: bool,
    before: Option<i64>,
) -> Result<Value> {
    check_id32(id, "client")?;
    let key = if has_owner_key(dir) {
        dir.join("owner.key")
    } else {
        client_paths(dir, id).0
    };
    let key = SecretIdentity::load(&key)?;
    let ipc = transient(socket, &key).await?;
    retire_at(dir, &ipc, id, force, before).await
}

// The daemon checks its own clients/ directory. An application may keep its
// client store elsewhere; lock and check that copy here, never pass paths to Wilco.
async fn retire_at(
    dir: &Path,
    ipc: &Ipc,
    id: &str,
    force: bool,
    before: Option<i64>,
) -> Result<Value> {
    let status = ipc
        .request(obj(vec![("type", Value::str("status"))]))
        .await?;
    let (key, lock, db) = client_paths(dir, id);
    let separate = dir.canonicalize()?.join("blobs") != Path::new(reply_str(&status, "blob_dir")?);
    let guard = if separate && (key.try_exists()? || db.try_exists()?) {
        let guard =
            lock_file(&lock).map_err(|_| Error::local("conflict", "client store in use"))?;
        if db.try_exists()? {
            let store = ClientDb::existing(&db)?;
            if !store.pending_sends()?.is_empty() || !store.pending_ops()?.is_empty() {
                return Err(Error::local("conflict", "pending local outbound custody"));
            }
            if !force && store.inbox()?.iter().any(|(_, confirmed, _)| !*confirmed) {
                return Err(Error::local("conflict", "unacknowledged local mail"));
            }
        }
        Some(guard)
    } else {
        None
    };
    let mut fields = vec![
        ("type", Value::str("unenroll")),
        ("client", Value::str(id)),
        ("force", Value::Bool(force)),
    ];
    if let Some(ms) = before {
        fields.push(("before_ms", Value::Int(ms)));
    }
    let reply = ipc.request(obj(fields)).await?;
    if reply_str(&reply, "type")? != "unenrolled" || reply_str(&reply, "client")? != id {
        return Err(Error::local(
            "invalid_frame",
            "unexpected retirement response",
        ));
    }
    if guard.is_some() {
        for path in [key, db] {
            if path.try_exists()? {
                std::fs::remove_file(path)?;
            }
        }
        drop(guard);
        std::fs::remove_file(lock)?;
    }
    Ok(reply.without_keys(&["req"])?)
}
