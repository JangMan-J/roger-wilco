//! Signed `.peer` boards, latest-wins propagation, the reachable peer graph and
//! one-hash home verification (`protocol.md` §4, `implementation.md` §3.2).
//!
//! Boards are owner-signed group snapshots pushed over admitted links on every
//! membership or presence change. Ingestion verifies both the author and the
//! placement signature, applies latest-wins by article, forwards across other
//! links (deduplicated by `(group, article)` so cycles terminate), and signals
//! the event-driven dispatcher. Routing is a breadth-first search over
//! `connected:true` edges rooted at local admissions.
use super::Node;
use super::bulk::Link;
use crate::link::{
    Reject, frame_type, invalid_frame, obj, req_field, req_str, req_u64, unauthorized,
};
use roger_crypto::ed25519_strict::{b64_decode_fixed, b64_encode};
use roger_crypto::keychain::{KeyChain, verify_client_home_one_hash};
use roger_crypto::sig::{article_signing_input, mail_signing_input, sign_mail, verify_mail};
use roger_wire::canon::{Value, canon_bytes, headers_to_value, parse_json_value};
use roger_wire::wire::{is_peer_board_group, peer_board_group, validate_group_name};
use std::collections::{HashMap, HashSet, VecDeque};
use std::io;
use std::sync::Arc;
use std::time::Duration;

// Keep the roster wait inside the peer request deadline.
const ROSTER_DEADLINE: Duration = Duration::from_secs(5);

/// The connected `peers[]` neighbors reported by a stored board record.
fn board_peers_connected(record: &Value) -> Vec<String> {
    let mut out = Vec::new();
    if let Some(peers) = record
        .get("board")
        .and_then(|b| b.get("peers"))
        .and_then(Value::as_arr)
    {
        for p in peers {
            if p.get("connected").and_then(Value::as_bool) == Some(true)
                && let Some(id) = p.get("peer").and_then(Value::as_str)
            {
                out.push(id.to_string());
            }
        }
    }
    out
}

/// One-hash home proof: the board's roster lists `address` with inception key
/// material deriving exactly that address under home `owner`.
fn board_roster_has(record: &Value, address: &str, owner: &str) -> bool {
    let Some(addresses) = record
        .get("board")
        .and_then(|b| b.get("addresses"))
        .and_then(Value::as_arr)
    else {
        return false;
    };
    addresses.iter().any(|a| {
        a.get("address").and_then(Value::as_str) == Some(address)
            && verify_client_home_one_hash(
                address,
                owner,
                a.get("pk_0").and_then(Value::as_str).unwrap_or(""),
                a.get("next_pk_hash_0")
                    .and_then(Value::as_str)
                    .unwrap_or(""),
            )
    })
}

impl Node {
    /// Build this peer's current `<P>.peer` snapshot from enrollment, presence,
    /// admissions and live link state.
    fn build_board_snapshot(&self) -> io::Result<Value> {
        let presence = self
            .presence
            .lock()
            .map_err(|_| io::Error::other("presence"))?;
        let mut addresses = Vec::new();
        for (id, rec) in self.db().enrolled_clients()? {
            let mut entry = vec![
                ("address".to_string(), Value::str(id.clone())),
                (
                    "connected".to_string(),
                    Value::Bool(presence.contains_key(&id)),
                ),
                (
                    "next_pk_hash_0".to_string(),
                    rec.get("next_pk_hash_0").cloned().unwrap_or(Value::Null),
                ),
                (
                    "pk_0".to_string(),
                    rec.get("pk_0").cloned().unwrap_or(Value::Null),
                ),
            ];
            if let Some(nick) = rec.get("nick").and_then(Value::as_str) {
                entry.push(("nick".to_string(), Value::str(nick)));
            }
            addresses.push(Value::Obj(entry));
        }
        let live = self.live_peer_ids();
        let mut peers = Vec::new();
        for (id, rec) in self.db().admitted_records()? {
            peers.push(obj(vec![
                ("peer", Value::str(id.clone())),
                ("connected", Value::Bool(live.contains(&id))),
                (
                    "endpoint",
                    rec.get("endpoint").cloned().unwrap_or(Value::Null),
                ),
            ]));
        }
        Ok(obj(vec![
            ("addresses", Value::Arr(addresses)),
            (
                "endpoints",
                Value::Arr(vec![Value::str(self.advertised_addr().to_string())]),
            ),
            ("peers", Value::Arr(peers)),
        ]))
    }

    /// Sign and publish a new local board article, then push it to every live
    /// admitted link. Called on membership and presence changes.
    pub(crate) async fn publish_board(&self) -> io::Result<()> {
        let guard = self.board_lock.lock().await;
        let snapshot = self.build_board_snapshot()?;
        let body = String::from_utf8(canon_bytes(&snapshot)?)
            .map_err(|_| io::Error::other("board snapshot is not UTF-8"))?;
        let (payload, lease) = if body.len() > roger_wire::wire::MAX_INLINE_BODY_BYTES {
            let staging = self.blobs.local(self.id32());
            let blob = tokio::task::spawn_blocking(move || staging.ingest(body.as_bytes()))
                .await
                .map_err(io::Error::other)??;
            let lease = self
                .blobs
                .import(self.id32(), roger_wire::blob::Descriptor::parse(&blob)?)?;
            (("blob", blob), Some(lease))
        } else {
            (("body", Value::str(body)), None)
        };
        let group = peer_board_group(self.id32());
        let hlc = self.tick_hlc()?;
        let unsigned = obj(vec![
            payload,
            ("from", Value::str(self.id32())),
            ("headers", headers_to_value(&[])),
            ("hlc", Value::Int(hlc)),
            ("kind", Value::str("group")),
            ("mail", Value::str(format!("board-{hlc}"))),
            ("group", Value::str(group.clone())),
        ]);
        let ident = self.identity();
        let envelope = sign_mail(&ident, &unsigned)?;
        let (_, envelope_sha256) = mail_signing_input(&envelope)?;
        let article = self.db().next_article(&group)?;
        let art_input = article_signing_input(&group, article, &envelope_sha256)?;
        let owner_sig = b64_encode(&ident.sign(&art_input));
        let owner_key_seq = ident.active_key_seq() as i64;
        let chain_val = ident.chain().to_value();
        let record = obj(vec![
            ("article", Value::Int(article as i64)),
            ("board", snapshot),
            ("envelope", envelope.clone()),
            ("owner_sig", Value::str(owner_sig.clone())),
            ("owner_signer_key_seq", Value::Int(owner_key_seq)),
            ("group_owner_chain", chain_val.clone()),
        ]);
        self.db().put_board(self.id32(), &record, lease.as_ref())?;
        self.commit_notify.notify_waiters();
        drop(guard);
        let deliver = obj(vec![
            ("type", Value::str("deliver")),
            ("mail", envelope),
            ("chain", chain_val.clone()),
            ("article", Value::Int(article as i64)),
            ("owner_sig", Value::str(owner_sig)),
            ("owner_signer_key_seq", Value::Int(owner_key_seq)),
            ("group_owner_chain", chain_val),
        ]);
        for link in self.live_links() {
            let _ = link.push(&deliver).await;
        }
        Ok(())
    }

    /// Ingest an unsolicited board delivery: verify author and placement, apply
    /// latest-wins, forward across other links, and signal the dispatcher.
    pub(crate) async fn handle_push(
        self: &Arc<Self>,
        link: &Arc<Link>,
        frame: &Value,
    ) -> Result<(), Reject> {
        if frame_type(frame) != "deliver" {
            return Ok(());
        }
        let envelope = req_field(frame, "mail")?;
        let group = req_str(envelope, "group")?;
        if !is_peer_board_group(group) {
            return Ok(());
        }
        let owner = validate_group_name(group)
            .map_err(|e| invalid_frame(e.to_string()))?
            .to_string();
        let author = KeyChain::from_value(req_field(frame, "chain")?)
            .map_err(|e| unauthorized(format!("board chain: {e}")))?;
        if author.id32() != owner || envelope.get("from").and_then(Value::as_str) != Some(&owner) {
            return Err(unauthorized("board author is not its owner"));
        }
        let (envelope_sha256, _) =
            verify_mail(envelope, &author).map_err(|e| unauthorized(format!("board mail: {e}")))?;
        let article = req_u64(frame, "article")?;
        let owner_chain = KeyChain::from_value(req_field(frame, "group_owner_chain")?)
            .map_err(|e| unauthorized(format!("board owner chain: {e}")))?;
        if owner_chain.id32() != owner {
            return Err(unauthorized("board owner chain mismatch"));
        }
        let key_seq = req_u64(frame, "owner_signer_key_seq")?;
        let sig = b64_decode_fixed::<64>(req_str(frame, "owner_sig")?)
            .map_err(|e| invalid_frame(format!("owner_sig: {e}")))?;
        let art_input = article_signing_input(group, article, &envelope_sha256)
            .map_err(|e| invalid_frame(e.to_string()))?;
        owner_chain
            .verify_sig_at(key_seq, &art_input, &sig)
            .map_err(|e| unauthorized(format!("board placement: {e}")))?;

        let previous = self.db().board(&owner)?;
        let prev_article = previous
            .as_ref()
            .and_then(|r| r.get("article").and_then(Value::as_u64))
            .unwrap_or(0);
        if article <= prev_article {
            return Ok(());
        }
        self.db().update_pin(&author)?;
        self.db().update_pin(&owner_chain)?;
        let (board, lease) = if let Some(blob) = envelope.get("blob") {
            let d = roger_wire::blob::Descriptor::parse(blob)?;
            let lease = link.receive(self, None, d).await?;
            let mut bytes = Vec::new();
            for &e in &lease.entries {
                bytes.extend_from_slice(&self.blobs.files.read(e)?);
            }
            let board = parse_json_value(
                std::str::from_utf8(&bytes).map_err(|_| invalid_frame("board UTF-8"))?,
            )?;
            (board, Some(lease))
        } else {
            (parse_json_value(req_str(envelope, "body")?)?, None)
        };
        let record = obj(vec![
            ("article", Value::Int(article as i64)),
            ("board", board),
            ("envelope", envelope.clone()),
            ("owner_sig", Value::str(req_str(frame, "owner_sig")?)),
            ("owner_signer_key_seq", Value::Int(key_seq as i64)),
            ("group_owner_chain", owner_chain.to_value()),
        ]);
        if !self.db().put_board(&owner, &record, lease.as_ref())? {
            return Ok(());
        }
        self.commit_notify.notify_waiters();
        for other in self.live_links() {
            if other.peer != link.peer {
                let _ = other.push(frame).await;
            }
        }
        // Roster-only changes do not open forwarding paths.
        if previous
            .as_ref()
            .is_none_or(|old| board_peers_connected(old) != board_peers_connected(&record))
        {
            self.dispatch_notify.notify_waiters();
        }
        Ok(())
    }

    /// Verify a Mail author's home (`implementation.md` §3.2): locally enrolled,
    /// homed at the authenticated submitting peer, or proven by its home's board
    /// roster (the relayed case, where the submitter is a transit peer).
    pub(crate) async fn verify_author_home(
        &self,
        author: &KeyChain,
        submitter: &str,
    ) -> Result<(), Reject> {
        let home = author
            .home_peer()
            .ok_or_else(|| unauthorized("author has no home peer"))?;
        if home == self.id32() {
            return if self.db().is_enrolled(author.id32())? {
                Ok(())
            } else {
                Err(unauthorized("author is not enrolled at its home"))
            };
        }
        if home == submitter {
            return Ok(());
        }
        // On reconnect a relayed send can outrun the board proving its author's
        // home. Subscribe before reading so a concurrent roster commit is seen.
        let verified =
            async {
                loop {
                    let changed = self.commit_notify.notified();
                    if self.reachable_boards()?.iter().any(|(id, board)| {
                        id == home && board_roster_has(board, author.id32(), home)
                    }) {
                        return Ok(());
                    }
                    changed.await;
                }
            };
        tokio::time::timeout(ROSTER_DEADLINE, verified)
            .await
            .map_err(|_| unauthorized("author home is not verified by a roster"))?
    }

    pub(crate) async fn wait_roster(&self, peer: &str, nick: Option<&str>) -> io::Result<()> {
        let wait = async {
            while self.link_to(peer).is_some() {
                let changed = self.commit_notify.notified();
                if let Some(row) = self.db().board(peer)?
                    && nick.is_none_or(|name| {
                        row.get("board")
                            .and_then(|b| b.get("addresses"))
                            .and_then(Value::as_arr)
                            .is_some_and(|rows| {
                                rows.iter()
                                    .any(|a| a.get("nick").and_then(Value::as_str) == Some(name))
                            })
                    })
                {
                    break;
                }
                changed.await;
            }
            Ok(())
        };
        tokio::time::timeout(ROSTER_DEADLINE, wait)
            .await
            .unwrap_or(Ok(()))
    }

    /// Disconnected but admitted peers can still be spool destinations. Walk
    /// membership edges, not live edges, and start from the admission table
    /// rather than a possibly older snapshot of this daemon's neighbors.
    pub(crate) fn reachable_boards(&self) -> io::Result<Vec<(String, Value)>> {
        let boards = self.db().boards()?;
        let index: HashMap<_, _> = boards
            .iter()
            .map(|(id, record)| (id.as_str(), record))
            .collect();
        let mut seen = HashSet::from([self.id32().to_owned()]);
        let mut pending = self.db().admitted_peers()?;
        while let Some(id) = pending.pop() {
            if !seen.insert(id.clone()) {
                continue;
            }
            if let Some(neighbors) = index
                .get(id.as_str())
                .and_then(|r| r.get("board"))
                .and_then(|b| b.get("peers"))
                .and_then(Value::as_arr)
            {
                pending.extend(
                    neighbors
                        .iter()
                        .filter_map(|p| p.get("peer")?.as_str().map(str::to_owned)),
                );
            }
        }
        Ok(boards
            .into_iter()
            .filter(|(owner, _)| seen.contains(owner))
            .collect())
    }

    /// The accepting authority (home peer) for a direct-Mail address: self when
    /// enrolled locally, else the owner of a board whose roster proves the home.
    pub(crate) fn resolve_home(&self, address: &str) -> io::Result<Option<String>> {
        if self.db().is_enrolled(address)? {
            return Ok(Some(self.id32().to_string()));
        }
        for (owner, record) in self.reachable_boards()? {
            if board_roster_has(&record, address, &owner) {
                return Ok(Some(owner));
            }
        }
        Ok(None)
    }

    /// Shortest usable next hop toward `target` over `connected:true` edges rooted
    /// at local admissions (`None` when target is self or unreachable).
    pub(crate) fn route_next_hop(&self, target: &str) -> io::Result<Option<String>> {
        self.next_hop(target, true)
    }

    pub(crate) fn next_hop(&self, target: &str, live_only: bool) -> io::Result<Option<String>> {
        if target == self.id32() {
            return Ok(None);
        }
        let live = self.live_peer_ids();
        let admitted: HashSet<String> = self.db().admitted_peers()?.into_iter().collect();
        let mut prev: HashMap<String, String> = HashMap::new();
        let mut visited: HashSet<String> = HashSet::from([self.id32().to_string()]);
        let mut queue: VecDeque<String> = VecDeque::from([self.id32().to_string()]);
        while let Some(x) = queue.pop_front() {
            let neighbors: Vec<String> = if x == self.id32() {
                admitted
                    .iter()
                    .filter(|p| !live_only || live.contains(*p))
                    .cloned()
                    .collect()
            } else {
                match self.db().board(&x)? {
                    Some(record) if live_only => board_peers_connected(&record),
                    Some(record) => record
                        .get("board")
                        .and_then(|b| b.get("peers"))
                        .and_then(Value::as_arr)
                        .unwrap_or_default()
                        .iter()
                        .filter_map(|p| Some(p.get("peer")?.as_str()?.to_owned()))
                        .collect(),
                    None => Vec::new(),
                }
            };
            for y in neighbors {
                if !visited.insert(y.clone()) {
                    continue;
                }
                prev.insert(y.clone(), x.clone());
                if y == target {
                    let mut cur = y;
                    loop {
                        let parent = prev.get(&cur).cloned().ok_or_else(|| {
                            io::Error::other("route reconstruction lost its parent")
                        })?;
                        if parent == self.id32() {
                            return Ok(Some(cur));
                        }
                        cur = parent;
                    }
                }
                queue.push_back(y);
            }
        }
        Ok(None)
    }
}
