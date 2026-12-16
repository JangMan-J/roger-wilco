//! `<P>.*` groups: owner-side posts, exact-pattern subscriptions, interest-driven
//! replication with `peer_ack`, retained-article reads, owner retention with
//! signed `rpp-gap/1` notices, and signed `rpp-head/1` heads (`protocol.md` §4).

use super::Node;
use super::bulk::Link;
use crate::link::{
    Code, Reject, frame_type, invalid_frame, obj, req_field, req_str, req_u64, unauthorized,
    unavailable,
};
use crate::peer_db::{Committed, Replica};
use roger_crypto::ed25519_strict::{b64_decode_fixed, b64_encode};
use roger_crypto::keychain::KeyChain;
use roger_crypto::sig::{
    article_signing_input, attach_authority_sig, gap_signing_input, head_signing_input, verify_mail,
};
use roger_wire::blob::Descriptor;
use roger_wire::canon::Value;
use roger_wire::wire::{is_peer_board_group, validate_group_name, validate_group_pattern};
use std::sync::Arc;

const ARTICLES_MAX_LIMIT: u64 = 500;

fn with_req(frame: Value, req: i64) -> Value {
    match frame {
        Value::Obj(mut pairs) => {
            pairs.retain(|(k, _)| k != "req");
            pairs.push(("req".into(), Value::Int(req)));
            Value::Obj(pairs)
        }
        other => other,
    }
}

fn conflict(reason: &str) -> Reject {
    Reject::new(Code::Conflict, reason)
}

fn not_found(reason: &str) -> Reject {
    Reject::new(Code::NotFound, reason)
}

/// The owner named by a concrete group.
pub(crate) fn group_owner(group: &str) -> Result<&str, Reject> {
    validate_group_name(group).map_err(|e| invalid_frame(e.to_string()))
}

/// Verify an article placement `"rpp-art/1\n" || C({group,article,envelope_sha256})`
/// under the owner named by `group`.
fn verify_placement(
    group: &str,
    article: u64,
    envelope_sha256: &str,
    owner_sig: &str,
    key_seq: u64,
    owner_chain: &KeyChain,
) -> Result<(), Reject> {
    if owner_chain.id32() != group_owner(group)? {
        return Err(unauthorized("placement signer is not the group owner"));
    }
    let input = article_signing_input(group, article, envelope_sha256)
        .map_err(|e| invalid_frame(e.to_string()))?;
    let sig = b64_decode_fixed::<64>(owner_sig).map_err(|e| invalid_frame(e.to_string()))?;
    owner_chain
        .verify_sig_at(key_seq, &input, &sig)
        .map_err(|e| unauthorized(format!("placement signature: {e}")))
}

impl Node {
    /// Owner-side custody of a verified group post: check `max_bytes`, assign and
    /// sign the next article with the accepted reply, atomically prune any
    /// over-budget prefix (recording an owner-signed `rpp-gap/1` and releasing
    /// pruned history references), then replicate and push any gap downstream.
    pub(crate) async fn accept_group_post(
        self: &Arc<Self>,
        record: &Value,
        envelope_sha256: &str,
        author: &KeyChain,
        remote_hlc: i64,
        lease: Option<&crate::blob_store::TransferLease>,
        include_chain: bool,
    ) -> Result<Value, Reject> {
        let group = req_str(record, "group")?.to_string();
        let from = req_str(record, "from")?;
        let mail = req_str(record, "mail")?;
        let (outcome, article, gap) = self.db().accept_group(
            record,
            envelope_sha256,
            author,
            lease,
            |article| {
                let ident = self.identity();
                let hlc = self.tick_hlc_with(Some(remote_hlc))?;
                let art = article_signing_input(&group, article, envelope_sha256)?;
                let owner_sig = b64_encode(&ident.sign(&art));
                let key_seq = ident.active_key_seq();
                let accepted = obj(vec![
                    ("article", Value::Int(article as i64)),
                    ("envelope_sha256", Value::str(envelope_sha256)),
                    ("from", Value::str(from)),
                    ("group", Value::str(group.clone())),
                    ("hlc", Value::Int(hlc)),
                    ("mail", Value::str(mail)),
                    ("type", Value::str("accepted")),
                ]);
                let accepted = attach_authority_sig(&ident, &accepted, include_chain)?;
                Ok((hlc, accepted, owner_sig, key_seq))
            },
            |from_article, through, hlc| {
                let ident = self.identity();
                let input = gap_signing_input(&group, from_article, through, hlc)?;
                Ok(obj(vec![
                    ("from_article", Value::Int(from_article as i64)),
                    ("hlc", Value::Int(hlc)),
                    ("owner_sig", Value::str(b64_encode(&ident.sign(&input)))),
                    (
                        "owner_signer_key_seq",
                        Value::Int(ident.active_key_seq() as i64),
                    ),
                ]))
            },
        )?;
        match outcome {
            Committed::Same(accepted) => {
                if let Some(article) = article {
                    let notice = gap.map(|g| self.gap_push_frame(g));
                    if notice.is_some() {
                        self.blobs.collect(self.db())?;
                    }
                    self.commit_notify.notify_waiters();
                    let node = self.clone();
                    tokio::spawn(async move {
                        node.replicate(&group, article, None).await;
                        if let Some(notice) = notice {
                            node.push_gap(&group, &notice, None).await;
                        }
                    });
                }
                Ok(accepted)
            }
            Committed::Different => Err(conflict(
                "different signed content already holds this (from, mail)",
            )),
            Committed::Unseen => Err(unavailable("custody was not committed")),
        }
    }

    fn gap_push_frame(&self, full_gap: Value) -> Value {
        let mut pairs = match full_gap {
            Value::Obj(p) => p,
            _ => Vec::new(),
        };
        pairs.retain(|(k, _)| k != "type" && k != "group_owner_chain");
        pairs.push(("group_owner_chain".into(), self.chain().to_value()));
        pairs.push(("type".into(), Value::str("gap")));
        Value::Obj(pairs)
    }

    /// The `replicate` frame for a retained placement.
    fn replica_frame(&self, group: &str, article: u64) -> Result<Value, Reject> {
        let placement = self
            .db()
            .articles_page(group, article - 1, 1)?
            .into_iter()
            .find(|p| p.article == article)
            .ok_or_else(|| not_found("article is not retained here"))?;
        let from = req_str(&placement.envelope, "from")?;
        let author = self
            .db()
            .pin(from)?
            .ok_or_else(|| unavailable("author chain missing"))?;
        let owner = self
            .db()
            .pin(group_owner(group)?)?
            .ok_or_else(|| unavailable("group owner chain missing"))?;
        Ok(obj(vec![
            ("article", Value::Int(article as i64)),
            ("chain", author.to_value()),
            ("group", Value::str(group)),
            ("group_owner_chain", owner.to_value()),
            ("mail", placement.envelope),
            ("owner_sig", Value::str(placement.owner_sig)),
            (
                "owner_signer_key_seq",
                Value::Int(placement.owner_signer_key_seq as i64),
            ),
            ("type", Value::str("replicate")),
        ]))
    }

    /// Push a committed placement to every live downstream peer whose exact
    /// pattern matches, except the peer it came from.
    pub(crate) async fn replicate(
        self: &Arc<Self>,
        group: &str,
        article: u64,
        except: Option<&str>,
    ) {
        let peers = self.db().downstream_for(group).unwrap_or_default();
        for peer in peers {
            if Some(peer.as_str()) == except {
                continue;
            }
            let Some(link) = self.link_to(&peer) else {
                continue;
            };
            let node = self.clone();
            let group = group.to_string();
            tokio::spawn(async move {
                if let Err(e) = node.push_replica(&link, &group, article).await {
                    eprintln!("wilco: replicate {group}/{article} to {}: {e:?}", link.peer);
                }
            });
        }
    }

    async fn push_replica(
        self: &Arc<Self>,
        link: &Arc<Link>,
        group: &str,
        article: u64,
    ) -> Result<(), Reject> {
        let frame = self.replica_frame(group, article)?;
        let lease = match frame.get("mail").and_then(|m| m.get("blob")) {
            Some(blob) => {
                let root = Descriptor::parse(blob)?.root;
                let node = self.clone();
                Some(
                    tokio::task::spawn_blocking(move || node.blobs.open(node.db(), root))
                        .await
                        .map_err(|e| unavailable(e.to_string()))??,
                )
            }
            None => None,
        };
        let mut rx = link.open_request(&frame).await?;
        loop {
            let reply = link.reply(&mut rx).await?;
            match frame_type(&reply) {
                "blob_need" => {
                    let lease = lease
                        .as_ref()
                        .ok_or_else(|| invalid_frame("blob_need for a body article"))?;
                    crate::spool::fulfill_blob_need(self, link, &reply, lease).await?;
                }
                "peer_ack" => return Ok(()),
                other => {
                    return Err(invalid_frame(format!(
                        "unexpected replicate reply {other:?}"
                    )));
                }
            }
        }
    }

    /// Commit a verified replica from an upstream link, fetching required blob
    /// bytes first, then forward it downstream and reply `peer_ack`.
    pub(crate) async fn handle_replicate(
        self: &Arc<Self>,
        link: &Link,
        frame: &Value,
        req: Option<i64>,
    ) -> Result<Value, Reject> {
        let group = req_str(frame, "group")?.to_string();
        let article = req_u64(frame, "article")?;
        let envelope = req_field(frame, "mail")?;
        if envelope.get("group").and_then(Value::as_str) != Some(group.as_str())
            || envelope.get("kind").and_then(Value::as_str) != Some("group")
        {
            return Err(invalid_frame("replica Mail does not target its group"));
        }
        let author = KeyChain::from_value(req_field(frame, "chain")?)
            .map_err(|e| unauthorized(format!("author chain: {e}")))?;
        let (envelope_sha256, _) =
            verify_mail(envelope, &author).map_err(|e| unauthorized(format!("author: {e}")))?;
        let owner_chain = KeyChain::from_value(req_field(frame, "group_owner_chain")?)
            .map_err(|e| unauthorized(format!("owner chain: {e}")))?;
        let owner_sig = req_str(frame, "owner_sig")?;
        let key_seq = req_u64(frame, "owner_signer_key_seq")?;
        verify_placement(
            &group,
            article,
            &envelope_sha256,
            owner_sig,
            key_seq,
            &owner_chain,
        )?;

        let lease = match envelope.get("blob") {
            Some(blob) => Some(link.receive(self, req, Descriptor::parse(blob)?).await?),
            None => None,
        };
        match self.db().commit_replica(
            envelope,
            &envelope_sha256,
            article,
            owner_sig,
            key_seq,
            &author,
            &owner_chain,
            lease.as_ref(),
        )? {
            Replica::New => {
                self.commit_notify.notify_waiters();
                let node = self.clone();
                let from = link.peer.clone();
                tokio::spawn(async move { node.replicate(&group, article, Some(&from)).await });
            }
            Replica::Duplicate => {}
            Replica::Conflict => {
                return Err(conflict("a different placement holds this position"));
            }
        }
        Ok(obj(vec![
            ("article", Value::Int(article as i64)),
            ("group", Value::str(req_str(frame, "group")?)),
            ("req", Value::Int(req.unwrap_or_default())),
            ("type", Value::str("peer_ack")),
        ]))
    }

    // Live interest is already attached. Pull each concrete history to its
    // captured high-water mark and reuse the verified placement commit path.
    async fn catch_up(
        self: &Arc<Self>,
        link: &Link,
        pattern: &str,
        owner: &str,
    ) -> Result<(), Reject> {
        let listing = link
            .request(&obj(vec![
                ("type", Value::str("groups")),
                ("prefix", Value::str(format!("{owner}."))),
                ("include_retired", Value::Bool(true)),
            ]))
            .await?;
        for item in req_field(&listing, "groups")?
            .as_arr()
            .ok_or_else(|| invalid_frame("groups"))?
        {
            let group = req_str(item, "group")?;
            if is_peer_board_group(group)
                || !roger_wire::wire::group_matches_pattern(group, pattern)
            {
                continue;
            }
            let high = req_u64(item, "high_water")?;
            let mut after = self.db().replica_after(group)?;
            while after < high {
                let page = link
                    .request(&obj(vec![
                        ("type", Value::str("articles")),
                        ("group", Value::str(group)),
                        ("after", Value::Int(after as i64)),
                        ("limit", Value::Int(100)),
                    ]))
                    .await?;
                let chain = req_field(&page, "group_owner_chain")?;
                for gap in page.get("gaps").and_then(Value::as_arr).unwrap_or_default() {
                    let mut gap = gap.clone();
                    if let Value::Obj(fields) = &mut gap {
                        fields.push(("group_owner_chain".into(), chain.clone()))
                    }
                    self.ingest_gap(Some(&link.peer), &gap, 0).await?;
                }
                for article in req_field(&page, "articles")?
                    .as_arr()
                    .ok_or_else(|| invalid_frame("articles"))?
                {
                    let mut fields = article
                        .as_obj()
                        .ok_or_else(|| invalid_frame("article"))?
                        .to_vec();
                    fields.extend([
                        ("group".into(), Value::str(group)),
                        ("group_owner_chain".into(), chain.clone()),
                    ]);
                    self.handle_replicate(link, &Value::Obj(fields), None)
                        .await?;
                }
                let next = self.db().replica_after(group)?;
                if next <= after {
                    break;
                }
                after = next;
            }
        }
        Ok(())
    }

    /// Ensure the upstream binding for `pattern` points at the current next hop
    /// toward its owner, withdrawing from a former hop. Awaits the upstream
    /// `subscribed` so a caller's reply implies the chain is bound.
    async fn bind_upstream(self: &Arc<Self>, pattern: &str) -> Result<(), Reject> {
        let (owner, _) =
            validate_group_pattern(pattern).map_err(|e| invalid_frame(e.to_string()))?;
        if owner == self.id32() {
            return Ok(());
        }
        let next = self.route_next_hop(owner)?;
        let previous = self
            .upstream
            .lock()
            .map_err(|_| unavailable("upstream table"))?
            .get(pattern)
            .cloned();
        if previous.is_some() && previous == next {
            return Ok(());
        }
        if let Some(old) = previous.filter(|old| Some(old) != next.as_ref())
            && let Some(link) = self.link_to(&old)
        {
            let _ = link
                .request(&obj(vec![
                    ("pattern", Value::str(pattern)),
                    ("type", Value::str("peer_unsubscribe")),
                ]))
                .await;
        }
        let Some(next) = next else {
            self.upstream
                .lock()
                .map_err(|_| unavailable("upstream table"))?
                .remove(pattern);
            return Ok(());
        };
        let link = self
            .link_to(&next)
            .ok_or_else(|| unavailable("no live link to the next hop"))?;
        link.request(&obj(vec![
            ("pattern", Value::str(pattern)),
            ("type", Value::str("peer_subscribe")),
        ]))
        .await?;
        self.catch_up(&link, pattern, owner).await?;
        self.upstream
            .lock()
            .map_err(|_| unavailable("upstream table"))?
            .insert(pattern.to_string(), next);
        Ok(())
    }

    /// Withdraw upstream interest in `pattern` once nothing here holds it.
    async fn release_upstream(self: &Arc<Self>, pattern: &str) -> Result<(), Reject> {
        if self.db().active_patterns()?.iter().any(|p| p == pattern) {
            return Ok(());
        }
        let old = self
            .upstream
            .lock()
            .map_err(|_| unavailable("upstream table"))?
            .remove(pattern);
        if let Some(old) = old
            && let Some(link) = self.link_to(&old)
        {
            let _ = link
                .request(&obj(vec![
                    ("pattern", Value::str(pattern)),
                    ("type", Value::str("peer_unsubscribe")),
                ]))
                .await;
        }
        Ok(())
    }

    /// Re-bind every active pattern after a route or link change. Bindings to
    /// peers no longer live are dropped first so a reconnect re-sends them.
    pub(crate) async fn rebind_all(self: &Arc<Self>) {
        let live = self.live_peer_ids();
        if let Ok(mut up) = self.upstream.lock() {
            up.retain(|_, peer| live.contains(peer));
        }
        for pattern in self.db().active_patterns().unwrap_or_default() {
            let node = self.clone();
            tokio::spawn(async move {
                let _ = node.bind_upstream(&pattern).await;
            });
        }
    }

    /// Local `subscribe(address, pattern)`.
    pub(crate) async fn subscribe_local(
        self: &Arc<Self>,
        client: &str,
        frame: &Value,
        req: i64,
    ) -> Result<Value, Reject> {
        let pattern = req_str(frame, "pattern")?;
        validate_group_pattern(pattern).map_err(|e| invalid_frame(e.to_string()))?;
        let hlc = self.tick_hlc()?;
        self.db().subscribe_local(client, pattern, hlc)?;
        // An unreachable owner leaves the durable subscription to bind later.
        let _ = self.bind_upstream(pattern).await;
        Ok(obj(vec![
            ("high_water", Value::Int(0)),
            ("pattern", Value::str(pattern)),
            ("position", Value::Int(0)),
            ("req", Value::Int(req)),
            ("type", Value::str("subscribed")),
        ]))
    }

    pub(crate) async fn unsubscribe_local(
        self: &Arc<Self>,
        client: &str,
        frame: &Value,
        req: i64,
    ) -> Result<Value, Reject> {
        let pattern = req_str(frame, "pattern")?;
        self.db().unsubscribe_local(client, pattern)?;
        self.release_upstream(pattern).await?;
        Ok(obj(vec![
            ("pattern", Value::str(pattern)),
            ("req", Value::Int(req)),
            ("type", Value::str("unsubscribed")),
        ]))
    }

    /// `peer_subscribe` / `peer_unsubscribe` from an admitted neighbor.
    pub(crate) async fn peer_subscription(
        self: &Arc<Self>,
        link: &Link,
        frame: &Value,
        req: i64,
        subscribe: bool,
    ) -> Result<Value, Reject> {
        let pattern = req_str(frame, "pattern")?;
        validate_group_pattern(pattern).map_err(|e| invalid_frame(e.to_string()))?;
        if subscribe {
            let hlc = self.tick_hlc()?;
            self.db().subscribe_downstream(&link.peer, pattern, hlc)?;
            self.bind_upstream(pattern).await?;
        } else {
            self.db().unsubscribe_downstream(&link.peer, pattern)?;
            self.release_upstream(pattern).await?;
        }
        Ok(obj(vec![
            ("pattern", Value::str(pattern)),
            ("req", Value::Int(req)),
            (
                "type",
                Value::str(if subscribe {
                    "subscribed"
                } else {
                    "unsubscribed"
                }),
            ),
        ]))
    }

    /// `articles(group, after, limit)` from a local or neighbor reader. Served
    /// from any held reservation or replica; otherwise forwarded to the owner.
    pub(crate) async fn articles(
        self: &Arc<Self>,
        frame: &Value,
        req: i64,
    ) -> Result<Value, Reject> {
        let group = req_str(frame, "group")?;
        let owner = group_owner(group)?;
        let after = req_u64(frame, "after")?;
        let limit = req_u64(frame, "limit")?;
        if !(1..=ARTICLES_MAX_LIMIT).contains(&limit) {
            return Err(invalid_frame("limit must be 1..=500"));
        }
        let Some(record) = self.db().group(group)? else {
            if owner == self.id32() {
                return Err(not_found("group is not reserved"));
            }
            return self.forward(owner, frame, req).await;
        };
        let placements = self.db().articles_page(group, after, limit as usize)?;
        let mut items = Vec::new();
        let mut next_after = after;
        let gaps = self.db().gaps(group, after)?;
        let mut bytes = roger_wire::canon::canon_bytes(&Value::Arr(gaps.clone()))?.len();
        for p in placements {
            let from = req_str(&p.envelope, "from")?;
            let chain = self
                .db()
                .pin(from)?
                .ok_or_else(|| unavailable("author chain missing"))?;
            let item = obj(vec![
                ("article", Value::Int(p.article as i64)),
                ("chain", chain.to_value()),
                ("mail", p.envelope),
                ("owner_sig", Value::str(p.owner_sig)),
                (
                    "owner_signer_key_seq",
                    Value::Int(p.owner_signer_key_seq as i64),
                ),
            ]);
            bytes += roger_wire::canon::canon_bytes(&item)?.len() + 1;
            if !items.is_empty() && bytes > 384 * 1024 {
                break;
            }
            next_after = p.article;
            items.push(item);
        }
        let owner_chain = self
            .db()
            .pin(owner)?
            .ok_or_else(|| unavailable("group owner chain missing"))?;
        let high_water = record
            .get("high_water")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        Ok(obj(vec![
            ("articles", Value::Arr(items)),
            ("gaps", Value::Arr(gaps)),
            ("group", Value::str(group)),
            ("group_owner_chain", owner_chain.to_value()),
            ("has_more", Value::Bool((next_after as i64) < high_water)),
            ("high_water", Value::Int(high_water)),
            ("next_after", Value::Int(next_after as i64)),
            (
                "pruned_through",
                record
                    .get("pruned_through")
                    .cloned()
                    .unwrap_or(Value::Int(0)),
            ),
            ("req", Value::Int(req)),
            ("type", Value::str("article_page")),
        ]))
    }

    async fn forward(
        self: &Arc<Self>,
        target: &str,
        frame: &Value,
        req: i64,
    ) -> Result<Value, Reject> {
        let next = self
            .route_next_hop(target)?
            .ok_or_else(|| unavailable("no route to the group owner"))?;
        let link = self
            .link_to(&next)
            .ok_or_else(|| unavailable("no live link to the next hop"))?;
        let forwarded = super::relay::append_via(self, frame)?;
        let reply = link.request(&forwarded).await?;
        Ok(with_req(reply.without_keys(&["via"])?, req))
    }

    /// `groups([prefix], [include_retired])`: reservations and replicas held
    /// here (or routed to a reachable remote peer when `prefix` names `<remote>.`);
    /// owned groups carry a signed `rpp-head/1`.
    pub(crate) async fn groups_list(
        self: &Arc<Self>,
        frame: &Value,
        req: i64,
    ) -> Result<Value, Reject> {
        let prefix = match frame.get("prefix") {
            Some(v) => Some(v.as_str().ok_or_else(|| invalid_frame("prefix"))?),
            None => None,
        };
        if let Some(p) = prefix
            && let Some((owner, _)) = p.split_once('.')
            && roger_wire::wire::is_id32(owner)
            && owner != self.id32()
            && self.route_next_hop(owner)?.is_some()
            && let Ok(remote) = self.forward(owner, frame, req).await
        {
            return Ok(remote);
        }
        let include_retired = frame.get("include_retired").and_then(Value::as_bool) == Some(true);
        let mut out = Vec::new();
        for (group, rec) in self.db().groups(prefix, include_retired)? {
            let int = |k: &str| rec.get(k).and_then(Value::as_i64).unwrap_or(0);
            let retired = rec.get("retired").and_then(Value::as_bool) == Some(true);
            let mut pairs = vec![
                (
                    "create_id",
                    rec.get("create_id").cloned().unwrap_or(Value::Null),
                ),
                (
                    "creator",
                    rec.get("creator").cloned().unwrap_or(Value::Null),
                ),
                ("group", Value::str(group.clone())),
                ("high_water", Value::Int(int("high_water"))),
                (
                    "keep_last",
                    rec.get("keep_last").cloned().unwrap_or(Value::Null),
                ),
                (
                    "max_bytes",
                    rec.get("max_bytes").cloned().unwrap_or(Value::Null),
                ),
                ("pruned_through", Value::Int(int("pruned_through"))),
                ("retired", Value::Bool(retired)),
                (
                    "ttl_ms",
                    rec.get("ttl_ms").cloned().unwrap_or(Value::Null),
                ),
            ];
            if group_owner(&group)? == self.id32() && int("head_seq") > 0 {
                let input = head_signing_input(
                    &group,
                    int("head_seq") as u64,
                    int("high_water") as u64,
                    int("pruned_through") as u64,
                    retired,
                    int("head_hlc"),
                )?;
                pairs.push((
                    "head",
                    obj(vec![
                        ("head_hlc", Value::Int(int("head_hlc"))),
                        ("head_seq", Value::Int(int("head_seq"))),
                        ("sig", Value::str(b64_encode(&self.identity().sign(&input)))),
                        (
                            "signer_key_seq",
                            Value::Int(self.identity().active_key_seq() as i64),
                        ),
                    ]),
                ));
            }
            out.push(obj(pairs));
        }
        Ok(obj(vec![
            ("groups", Value::Arr(out)),
            ("req", Value::Int(req)),
            ("type", Value::str("group_list")),
        ]))
    }

    /// Record an owner-signed `rpp-gap/1` notice; anything not signed by the
    /// owner named by `group` is refused.
    pub(crate) async fn ingest_gap(
        self: &Arc<Self>,
        from_peer: Option<&str>,
        frame: &Value,
        req: i64,
    ) -> Result<Value, Reject> {
        let group = req_str(frame, "group")?;
        let owner = group_owner(group)?;
        let from_article = req_u64(frame, "from_article")?;
        let through = req_u64(frame, "through_article")?;
        let hlc = frame
            .get("hlc")
            .and_then(Value::as_i64)
            .ok_or_else(|| invalid_frame("gap.hlc"))?;
        let key_seq = req_u64(frame, "owner_signer_key_seq")?;
        let owner_chain = match frame.get("group_owner_chain") {
            Some(c) => {
                KeyChain::from_value(c).map_err(|e| unauthorized(format!("owner chain: {e}")))?
            }
            None => self
                .db()
                .pin(owner)?
                .ok_or_else(|| unauthorized("group owner chain unknown"))?,
        };
        if owner_chain.id32() != owner {
            return Err(unauthorized("gap signer is not the group owner"));
        }
        let input = gap_signing_input(group, from_article, through, hlc)
            .map_err(|e| invalid_frame(e.to_string()))?;
        let sig = b64_decode_fixed::<64>(req_str(frame, "owner_sig")?)
            .map_err(|e| invalid_frame(e.to_string()))?;
        owner_chain
            .verify_sig_at(key_seq, &input, &sig)
            .map_err(|e| unauthorized(format!("gap signature: {e}")))?;
        let gap = obj(vec![
            ("from_article", Value::Int(from_article as i64)),
            ("hlc", Value::Int(hlc)),
            ("owner_sig", Value::str(req_str(frame, "owner_sig")?)),
            ("owner_signer_key_seq", Value::Int(key_seq as i64)),
        ]);
        self.db().update_pin(&owner_chain)?;
        self.db().put_gap(group, through, &gap)?;
        self.commit_notify.notify_waiters();
        if frame_type(frame) == "gap" {
            let node = self.clone();
            let frame = frame.without_keys(&["req", "via"])?;
            let group = group.to_string();
            let except = from_peer.map(str::to_string);
            tokio::spawn(async move { node.push_gap(&group, &frame, except.as_deref()).await });
        }
        Ok(obj(vec![
            ("group", Value::str(group)),
            ("req", Value::Int(req)),
            ("through_article", Value::Int(through as i64)),
            ("type", Value::str("acked_gap")),
        ]))
    }

    pub(crate) fn ack_gap(&self, frame: &Value, req: i64) -> Result<Value, Reject> {
        let group = req_str(frame, "group")?;
        let owner = group_owner(group)?;
        let through = req_u64(frame, "through_article")?;
        let gap = self
            .db()
            .gaps(group, through.saturating_sub(1))?
            .into_iter()
            .find(|g| g.get("through_article").and_then(Value::as_u64) == Some(through))
            .ok_or_else(|| not_found("no verified gap at that position"))?;
        let chain = self
            .db()
            .pin(owner)?
            .ok_or_else(|| unavailable("missing gap owner"))?;
        Ok(obj(vec![
            ("type", Value::str("acked")),
            ("req", Value::Int(req)),
            ("gap", gap),
            ("group_owner_chain", chain.to_value()),
        ]))
    }

    async fn push_gap(self: &Arc<Self>, group: &str, frame: &Value, except: Option<&str>) {
        for peer in self.db().downstream_for(group).unwrap_or_default() {
            if Some(peer.as_str()) == except {
                continue;
            }
            if let Some(link) = self.link_to(&peer) {
                let _ = link.request(frame).await;
            }
        }
    }

    /// Owner session `retain(group, keep_last, ttl_ms, max_bytes)` or `retire(group)`.
    /// Updates retention settings and atomically prunes any over-budget prefix in
    /// one transaction, releasing pruned history references and pushing the signed gap.
    pub(crate) async fn owner_retention(
        self: &Arc<Self>,
        frame: &Value,
        req: i64,
        retire: bool,
    ) -> Result<Value, Reject> {
        let group = req_str(frame, "group")?;
        if group_owner(group)? != self.id32() {
            return Err(unauthorized("only the owning peer changes retention"));
        }
        let positive = |k: &str| -> Result<Value, Reject> {
            match frame.get(k) {
                None | Some(Value::Null) => Ok(Value::Null),
                Some(v) => match v.as_i64() {
                    Some(n) if n > 0 => Ok(Value::Int(n)),
                    _ => Err(invalid_frame(format!("{k} must be positive or null"))),
                },
            }
        };
        let board = is_peer_board_group(group);
        let (keep_last, ttl_ms, max_bytes) = if retire {
            (None, None, None)
        } else {
            let keep = positive("keep_last")?;
            let max_b = positive("max_bytes")?;
            if board && keep.is_null() {
                return Err(invalid_frame(
                    "the .peer board keeps at least its latest snapshot",
                ));
            }
            if board && !max_b.is_null() {
                return Err(invalid_frame("the .peer board does not support max_bytes"));
            }
            (
                Some(keep),
                Some(if board {
                    Value::Null
                } else {
                    positive("ttl_ms")?
                }),
                Some(max_b),
            )
        };
        if retire && board {
            return Err(unauthorized("the .peer board cannot be retired"));
        }
        let put_field = |pairs: &mut Vec<(String, Value)>, key: &str, val: Value| match pairs
            .iter_mut()
            .find(|(k, _)| k == key)
        {
            Some((_, slot)) => *slot = val,
            None => pairs.push((key.to_string(), val)),
        };
        let hlc = self.tick_hlc()?;
        let (record, gap) = self.db().update_retention(
            group,
            hlc,
            !retire && !board,
            |current| {
                let Value::Obj(mut pairs) = current.clone() else {
                    return Err(std::io::Error::other("group record is not an object"));
                };
                put_field(&mut pairs, "retired", Value::Bool(retire));
                if let Some(keep) = &keep_last {
                    put_field(&mut pairs, "keep_last", keep.clone());
                }
                if let Some(ttl) = &ttl_ms {
                    put_field(&mut pairs, "ttl_ms", ttl.clone());
                }
                if let Some(max_b) = &max_bytes {
                    put_field(&mut pairs, "max_bytes", max_b.clone());
                }
                Ok(Value::Obj(pairs))
            },
            |from_article, through| {
                let ident = self.identity();
                let input = gap_signing_input(group, from_article, through, hlc)?;
                Ok(obj(vec![
                    ("from_article", Value::Int(from_article as i64)),
                    ("hlc", Value::Int(hlc)),
                    ("owner_sig", Value::str(b64_encode(&ident.sign(&input)))),
                    (
                        "owner_signer_key_seq",
                        Value::Int(ident.active_key_seq() as i64),
                    ),
                ]))
            },
        )?;
        if let Some(full_gap) = gap {
            self.blobs.collect(self.db())?;
            self.commit_notify.notify_waiters();
            let notice = self.gap_push_frame(full_gap);
            self.push_gap(group, &notice, None).await;
        }
        Ok(obj(vec![
            ("group", Value::str(group)),
            (
                "keep_last",
                record.get("keep_last").cloned().unwrap_or(Value::Null),
            ),
            (
                "max_bytes",
                record.get("max_bytes").cloned().unwrap_or(Value::Null),
            ),
            (
                "pruned_through",
                record
                    .get("pruned_through")
                    .cloned()
                    .unwrap_or(Value::Int(0)),
            ),
            ("req", Value::Int(req)),
            (
                "retired",
                record.get("retired").cloned().unwrap_or(Value::Bool(false)),
            ),
            (
                "ttl_ms",
                record.get("ttl_ms").cloned().unwrap_or(Value::Null),
            ),
            (
                "type",
                Value::str(if retire { "retired" } else { "retained" }),
            ),
        ]))
    }
}
