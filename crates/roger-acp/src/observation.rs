//! Observe tool patches before v1 permission shaping can lose explicit clears.
//! Observe usage after synthesis, where receipts and completed states exist.
//! Evidence about a tool is not permission to execute it.
use crate::acp_error;
use agent_client_protocol::{
    Channel, Error, RawJsonRpcError, RawJsonRpcId as Id, RawJsonRpcMessage as Message,
    RawJsonRpcNotification as Notification,
    RawJsonRpcParams::Object,
    RawJsonRpcResponse as Reply,
    TransportFrame::{self, Single},
};
use futures::{StreamExt, stream::FuturesUnordered};
use serde_json::{Map, Value, json};
use std::collections::{HashMap, HashSet};
use std::pin::Pin;
use std::sync::{
    Arc,
    atomic::{AtomicU8, Ordering},
};

type Fields = Map<String, Value>;
const MCP: &str = "roger/mcp";
const WORK: &str = "roger/workUsage";

/// Receipts and completed states exist only on the host side of synthesis.
/// At client EOF, half-close the request stream and reduce the final replies too.
pub(super) async fn run(
    mut host: Channel,
    mut peer: Channel,
    open_policy: crate::open_model::OpenPolicy,
    detected_version: Option<Arc<AtomicU8>>,
    serve: impl Future<Output = Result<(), Error>>,
) -> Result<(), Error> {
    let pump = Box::pin(async move {
        let mut state = Accounting::default();
        let mut outcomes = crate::outcome::OutcomeTracker::new(
            open_policy.outcome_check.clone(),
            open_policy.diagnostic_rules.clone(),
        );
        // A configured failure log is an event-only quota source. Serve
        // only its last observed snapshot, and only in the absence of a
        // native read. Do not infer remaining capacity from session tokens.
        let quota_log = outcomes.enabled()
            && open_policy
                .diagnostic_rules
                .iter()
                .any(|rule| rule.class == "usage_limit");
        let mut local_quota = false;
        let mut last_quota = None;
        let setup_meta = open_policy.setup_meta.clone();
        let sidecar = open_policy.sidecar_client.clone();
        let detected_for_sidecar = detected_version.clone();
        let is_v1 = move || {
            detected_for_sidecar
                .as_ref()
                .is_some_and(|v| v.load(Ordering::Relaxed) == 1)
        };
        let mut account_changes = HashSet::new();
        let mut init_ids: HashSet<Id> = HashSet::new();
        let mut setup_ids: HashSet<Id> = HashSet::new();
        let mut sidecar_tasks: FuturesUnordered<
            Pin<Box<dyn Future<Output = Vec<Message>> + Send>>,
        > = FuturesUnordered::new();
        let mut model = crate::open_model::OpenModel::new(open_policy, detected_version);
        let mut reading = true;
        // A piped client can half-close before setup responds. Keep the
        // request side alive for any setter still owed by session/new.
        while reading || model.awaiting_setup() || !sidecar_tasks.is_empty() {
            tokio::select! {
                Some(messages) = sidecar_tasks.next(), if !sidecar_tasks.is_empty() => {
                    for msg in messages {
                        if host.tx.unbounded_send(Single(msg)).is_err() {
                            break;
                        }
                    }
                }
                frame = host.rx.next(), if reading => {
                    let Some(mut frame) = frame else { reading = false; continue };
                    if let Single(Message::Request(request)) = &mut frame {
                        if request.method.as_ref() == "initialize" {
                            init_ids.insert(request.id.clone());
                        } else if local_quota && matches!(request.method.as_ref(),"auth/login"|"auth/logout") {
                            account_changes.insert(request.id.clone());
                        } else if matches!(
                            request.method.as_ref(),
                            "session/new" | "session/resume" | "session/load"
                        ) {
                            setup_ids.insert(request.id.clone());
                        }
                        if local_quota && request.method.as_ref() == "quota/status" {
                            let snapshot = last_quota.clone().ok_or_else(||
                                Error::internal_error().data("No quota snapshot observed"));
                            host.tx.unbounded_send(Single(Message::response(request.id.clone(),snapshot))).map_err(acp_error)?;
                            continue;
                        }
                        if let Some(meta_spec) = &setup_meta
                            && let Some(Object(params)) = &mut request.params
                        {
                            meta_spec.apply_request(request.method.as_ref(), params);
                        }
                        if is_v1() && let Some(sc) = &sidecar {
                            if request.method.as_ref() == "session/set_title" && sc.has_title() {
                                let id = request.id.clone();
                                let fields = if let Some(Object(p)) = &request.params {
                                    p.get("sessionId").and_then(text)
                                        .zip(p.get("title").and_then(Value::as_str))
                                } else {
                                    None
                                };
                                match fields {
                                    Some((sid, title)) => {
                                        let is_open = state.sessions.contains_key(sid);
                                        let (sid, title, sc) =
                                            (sid.to_owned(), title.to_owned(), sc.clone());
                                        sidecar_tasks.push(Box::pin(async move {
                                            sc.handle_title_request(id, sid, title, is_open).await
                                        }));
                                    }
                                    None => {
                                        let reply = Reply::Error {
                                            id,
                                            error: Box::new(RawJsonRpcError::new(
                                                -32602,
                                                "Expected sessionId and title",
                                            )),
                                        };
                                        host.tx
                                            .unbounded_send(Single(Message::Response(reply)))
                                            .map_err(acp_error)?;
                                    }
                                }
                                continue;
                            }
                            if request.method.as_ref() == "session/delete" && sc.has_delete() {
                                let id = request.id.clone();
                                let sid = if let Some(Object(p)) = &request.params {
                                    p.get("sessionId").and_then(text).map(str::to_owned)
                                } else {
                                    None
                                };
                                match sid {
                                    Some(sid) => {
                                        state.sessions.remove(sid.as_str());
                                        let sc = sc.clone();
                                        sidecar_tasks.push(Box::pin(async move {
                                            sc.handle_delete_request(id, sid).await
                                        }));
                                    }
                                    None => {
                                        let reply = Reply::Error {
                                            id,
                                            error: Box::new(RawJsonRpcError::new(
                                                -32602,
                                                "Expected sessionId",
                                            )),
                                        };
                                        host.tx
                                            .unbounded_send(Single(Message::Response(reply)))
                                            .map_err(acp_error)?;
                                    }
                                }
                                continue;
                            }
                            if request.method.as_ref() == "auth/status" && sc.has_auth_status() {
                                let id = request.id.clone();
                                let sc = sc.clone();
                                sidecar_tasks.push(Box::pin(async move {
                                    sc.handle_auth_status_request(id).await
                                }));
                                continue;
                            }
                            if request.method.as_ref() == "tool_call/cancel"
                                && sc.has_step_cancel()
                            {
                                let id = request.id.clone();
                                let params = match request.params.take() {
                                    Some(Object(map)) => Some(map),
                                    None => Some(Map::new()),
                                    _ => None,
                                };
                                let sc = sc.clone();
                                sidecar_tasks.push(Box::pin(async move {
                                    vec![sc.handle_cancel_request(id, params).await]
                                }));
                                continue;
                            }
                            if request.method.as_ref() == "quota/status" && sc.has_quota() {
                                let id = request.id.clone();
                                let sc = sc.clone();
                                sidecar_tasks.push(Box::pin(async move {
                                    sc.handle_quota_request(id).await
                                }));
                                continue;
                            }
                        }
                        if request.method.as_ref() == "session/prompt"
                            && let Some(Object(params)) = &request.params
                            && let Some(sid) = params.get("sessionId").and_then(Value::as_str)
                        {
                            outcomes.begin_prompt(sid);
                        }
                        model.request(request);
                    }
                    state.client(&frame);
                    if peer.tx.unbounded_send(frame).is_err() { break; }
                }
                frame = peer.rx.next() => {
                    let Some(mut frame) = frame else { break };
                    if let Single(Message::Response(reply)) = &frame
                        && let Some(next) = model.response(reply).await
                    {
                        if matches!(next, Message::Request(_)) {
                            peer.tx.unbounded_send(Single(next)).map_err(acp_error)?;
                            continue;
                        }
                        frame = Single(next);
                    }
                    if let Single(Message::Response(Reply::Result { id, result })) = &mut frame {
                        let was_init = init_ids.remove(id);
                        let was_setup = setup_ids.remove(id);
                        if is_v1() && let Some(sc) = &sidecar {
                            if was_init {
                                sc.annotate_initialize(result);
                            }
                            if was_setup && sc.has_quota() {
                                let sc = sc.clone();
                                sidecar_tasks.push(Box::pin(async move {
                                    sc.background_quota_notification().await.into_iter().collect()
                                }));
                            }
                            if was_setup && sc.has_auth_status() {
                                let sc = sc.clone();
                                sidecar_tasks.push(Box::pin(async move {
                                    sc.background_auth_notification().await.into_iter().collect()
                                }));
                            }
                        }
                        if was_init && quota_log && result["protocolVersion"] == 2 {
                            local_quota = !result["capabilities"]["quota"].is_object();
                            if local_quota {
                                result["capabilities"]["quota"] = json!({});
                            }
                            last_quota = None;
                        }
                        if account_changes.remove(id) {
                            last_quota = None;
                        }
                    } else if let Single(Message::Response(Reply::Error { id, .. })) = &frame {
                        account_changes.remove(id);
                        init_ids.remove(id);
                        setup_ids.remove(id);
                    } else if let Single(Message::Notification(note)) = &mut frame {
                        model.notification(note);
                        if note.method.as_ref() == "auth/status_update" {last_quota = None;}
                        if note.method.as_ref() == "session/update"
                            && let Some(Object(params)) = &mut note.params
                        {
                            let sid = params
                                .get("sessionId")
                                .and_then(Value::as_str)
                                .map(str::to_owned);
                            if let Some(update) = params.get_mut("update") {
                                if is_v1() && let Some(sc) = &sidecar {
                                    sc.annotate_tool_update(update);
                                    if sc.has_quota()
                                        && update.get("sessionUpdate").and_then(Value::as_str)
                                            == Some("state_update")
                                        && update.get("stopReason").is_some_and(|v| !v.is_null())
                                    {
                                        let sc = sc.clone();
                                        sidecar_tasks.push(Box::pin(async move {
                                            sc.background_quota_notification()
                                                .await
                                                .into_iter()
                                                .collect()
                                        }));
                                    }
                                }
                                if outcomes.enabled()
                                    && let Some(sid) = &sid
                                    && let Some(quota_note) = outcomes.inspect_completion(sid, update).await
                                {
                                    if local_quota {
                                        last_quota = quota_note.params.clone().map(|p|p.into_value());
                                    }
                                    let _ = host.tx.unbounded_send(Single(Message::Notification(quota_note)));
                                }
                            }
                        }
                    }
                    state.deliver(&host, frame)?;
                }
            }
        }
        drop(peer.tx);
        while let Some(mut frame) = peer.rx.next().await {
            if let Single(Message::Notification(note)) = &mut frame {
                model.notification(note);
                if note.method.as_ref() == "session/update"
                    && let Some(Object(params)) = &mut note.params
                {
                    let sid = params
                        .get("sessionId")
                        .and_then(Value::as_str)
                        .map(str::to_owned);
                    if let Some(update) = params.get_mut("update") {
                        if is_v1()
                            && let Some(sc) = &sidecar
                        {
                            sc.annotate_tool_update(update);
                        }
                        if outcomes.enabled()
                            && let Some(sid) = &sid
                            && let Some(quota_note) = outcomes.inspect_completion(sid, update).await
                        {
                            let _ = host
                                .tx
                                .unbounded_send(Single(Message::Notification(quota_note)));
                        }
                    }
                }
            }
            state.deliver(&host, frame)?;
        }
        while let Some(messages) = sidecar_tasks.next().await {
            for msg in messages {
                let _ = host.tx.unbounded_send(Single(msg));
            }
        }
        Ok::<_, Error>(())
    });
    tokio::try_join!(Box::pin(serve), pump)?;
    Ok(())
}

#[derive(Default)]
pub(super) struct Tools {
    sessions: HashMap<String, Session>,
    setup: HashMap<Id, Setup>,
    prompts: HashMap<Id, String>,
    compactions: u64,
    pub(super) pending_hooks: Option<crate::PendingHookCalls>,
}

struct Setup {
    requested: Option<String>,
    servers: Vec<Server>,
}

#[derive(Default)]
struct Session {
    servers: Vec<Server>,
    calls: HashMap<String, Fields>,
    attributed: HashSet<String>,
    compaction_id: Option<String>,
}

// The pending page travels with its registration when setup completes. No
// global server-name index: different sessions can use the same declaration.
#[derive(Default)]
struct Server {
    id: String,
    name: String,
    tools: HashMap<String, Value>,
    page: Option<(Id, String)>,
    eager_session: Option<String>,
    next: Option<String>,
    links: HashMap<String, Link>,
}

struct Link {
    tool: String,
    request: String,
    original_id: String,
}

fn text(v: &Value) -> Option<&str> {
    v.as_str().filter(|s| !s.is_empty())
}

impl Server {
    fn declaration(value: &Value) -> Option<Self> {
        if value["type"] != "acp" {
            return None;
        }
        Some(Self {
            id: text(&value["serverId"])?.into(),
            name: text(&value["name"])?.into(),
            ..Self::default()
        })
    }

    fn listed(&self, tool: &str) -> bool {
        self.page.is_none() && self.next.is_none() && self.tools.contains_key(tool)
    }

    fn reset(&mut self) {
        self.tools.clear();
        self.page = None;
        self.next = None;
        self.eager_session = None;
        self.links.clear();
    }

    fn list(&mut self, id: &Id, request: &str, params: &Value) {
        if params["cursor"].is_null() {
            self.reset();
        } else if self.page.is_some()
            || self.next.as_deref() != text(&params["cursor"])
            || self.next.is_none()
        {
            return;
        }
        self.page = Some((id.clone(), request.into()));
    }

    fn receive(&mut self, reply: &Reply) {
        let Some((id, inner)) = &self.page else {
            return;
        };
        if id != reply.id() {
            return;
        }
        let Reply::Result { result, .. } = reply else {
            return self.reset();
        };
        let page = &result["result"];
        if page
            .get("resultType")
            .is_some_and(|kind| kind != "complete")
            || result.get("error").is_some()
        {
            return self.reset();
        }
        for data in [result, page] {
            if data.get("serverId").is_some_and(|s| s != &self.id)
                || data.get("requestId").is_some_and(|r| r != inner)
            {
                return self.reset();
            }
        }
        let Some(tools) = page["tools"].as_array() else {
            return self.reset();
        };
        for tool in tools {
            let Some(name) = text(&tool["name"]) else {
                return self.reset();
            };
            if !tool["inputSchema"].is_object()
                || self
                    .tools
                    .insert(name.into(), tool["inputSchema"].clone())
                    .is_some()
            {
                return self.reset();
            }
        }
        if !page["nextCursor"].is_null() && text(&page["nextCursor"]).is_none() {
            return self.reset();
        }
        self.next = text(&page["nextCursor"]).map(str::to_owned);
        self.page = None;
    }
}

pub(super) fn update(session: &str, body: Value) -> TransportFrame {
    Single(
        Notification {
            method: "session/update".into(),
            params: Some(Object(Map::from_iter([
                ("sessionId".into(), session.into()),
                ("update".into(), body),
            ]))),
        }
        .into(),
    )
}

impl Tools {
    fn servers(&mut self) -> impl Iterator<Item = &mut Server> {
        self.setup
            .values_mut()
            .flat_map(|s| &mut s.servers)
            .chain(self.sessions.values_mut().flat_map(|s| &mut s.servers))
    }

    pub(super) fn client(&mut self, frame: &TransportFrame, version: Option<u64>) {
        match frame {
            Single(Message::Response(reply)) => {
                for server in self.servers() {
                    server.receive(reply);
                }
            }
            Single(Message::Request(r)) => {
                if self.setup.remove(&r.id).is_some() || self.prompts.remove(&r.id).is_some() {
                    return;
                }
                let Some(Object(p)) = &r.params else { return };
                let sid = p.get("sessionId").and_then(text);
                match r.method.as_ref() {
                    "session/new" | "session/resume" | "session/load" => {
                        let servers = p
                            .get("mcpServers")
                            .and_then(Value::as_array)
                            .into_iter()
                            .flatten()
                            .filter_map(Server::declaration)
                            .collect();
                        self.setup.insert(
                            r.id.clone(),
                            Setup {
                                requested: sid.map(str::to_owned),
                                servers,
                            },
                        );
                    }
                    // A v2 reply is a receipt, not the end of foreground work.
                    "session/prompt" if version == Some(1) => {
                        if let Some(sid) = sid {
                            self.prompts.insert(r.id.clone(), sid.into());
                        }
                    }
                    "session/close" => self.close(sid),
                    _ => {}
                }
            }
            Single(Message::Notification(n)) => {
                if let Some(Object(p)) = &n.params
                    && n.method.as_ref() == "mcp/message"
                    && p.get("method").and_then(text) == Some("notifications/tools/list_changed")
                {
                    for server in self
                        .servers()
                        .filter(|s| Some(s.id.as_str()) == p.get("serverId").and_then(text))
                    {
                        server.reset();
                    }
                }
            }
            _ => {}
        }
    }

    pub(super) fn hook(&mut self, event: crate::HookEvent) -> Vec<Value> {
        use crate::HookEvent::*;
        if matches!(
            event,
            SessionStart { .. } | ToolBefore { .. } | ToolAfter { .. }
        ) {
            return Vec::new();
        }
        let id = match event.session() {
            Some(id) => id.to_owned(),
            None if self.sessions.len() == 1 => self.sessions.keys().next().unwrap().clone(),
            _ => return Vec::new(),
        };
        let current = match self.sessions.get_mut(&id) {
            Some(s) => &mut s.compaction_id,
            None if matches!(event, Subagent { .. }) && !self.setup.is_empty() => &mut None,
            None => return Vec::new(),
        };
        crate::synthesis::hook_updates(event, &id, current, || {
            self.compactions += 1;
            format!("compact-{}", self.compactions)
        })
    }

    fn close(&mut self, sid: Option<&str>) {
        if let Some(sid) = sid {
            self.sessions.remove(sid);
            self.prompts.retain(|_, pending| pending != sid);
            self.setup
                .retain(|_, s| s.requested.as_deref() != Some(sid));
        }
    }

    fn response(&mut self, reply: &Reply) {
        if let Some(sid) = self.prompts.remove(reply.id()) {
            if let Some(session) = self.sessions.get_mut(&sid) {
                session.finish_work();
            }
            return;
        }
        let Some(setup) = self.setup.remove(reply.id()) else {
            return;
        };
        let Reply::Result { result, .. } = reply else {
            return;
        };
        let Some(sid) = text(&result["sessionId"]).or(setup.requested.as_deref()) else {
            return;
        };
        if setup.requested.as_deref().is_some_and(|s| s != sid) {
            return;
        }
        self.prompts.retain(|_, pending| pending != sid);
        self.sessions.insert(
            sid.into(),
            Session {
                servers: setup
                    .servers
                    .into_iter()
                    .filter(|s| s.eager_session.as_deref().is_none_or(|id| id == sid))
                    .collect(),
                ..Session::default()
            },
        );
    }

    fn reverse(&mut self, id: &Id, p: &mut Fields) -> Option<TransportFrame> {
        let server = p.get("serverId").and_then(text)?;
        let request = p.get("requestId").and_then(text)?;
        let sid = p.get("sessionId").and_then(text);
        let method = p.get("method").and_then(text)?;
        let params = p.get("params").unwrap_or(&Value::Null);
        if method == "tools/list" {
            let mut matches = self
                .setup
                .values_mut()
                .filter(|s| sid.is_none() || s.requested.is_none() || sid == s.requested.as_deref())
                .flat_map(|s| &mut s.servers)
                .filter(|s| s.id == server);
            if let Some(staged) = matches.next() {
                if matches.next().is_none() {
                    if sid.is_some()
                        && staged.eager_session.is_some()
                        && staged.eager_session.as_deref() != sid
                    {
                        staged.reset();
                    } else {
                        staged.list(id, request, params);
                        if sid.is_some() {
                            staged.eager_session = sid.map(str::to_owned);
                        }
                    }
                }
                return None;
            }
            let mut matches = self
                .sessions
                .iter_mut()
                .filter(|(s, _)| sid.is_none_or(|x| x == *s))
                .flat_map(|(_, s)| &mut s.servers)
                .filter(|s| s.id == server);
            let active = matches.next()?;
            if matches.next().is_none() {
                active.list(id, request, params);
            }
            return None;
        }
        if method != "tools/call" {
            return None;
        }
        let tool = text(&params["name"])?;
        let call = linked_id(p, &params["_meta"])?;
        let was_stamped = params["_meta"]["roger/toolCallId"] == call;
        let args = &params["arguments"];
        let bound = self.pending_hooks.as_ref().and_then(|hooks| {
            if was_stamped {
                hooks.take_session(call, tool, args)
            } else {
                hooks.take_unstamped_session(call, tool, args)
            }
        });
        if let (Some(sid), Some(bound)) = (sid, bound.as_deref())
            && sid != bound
        {
            return None;
        }
        // Like tools/list, a sessionless request needs a unique server owner
        // when neither the envelope nor a matching hook identifies a session.
        let sid = sid.map(str::to_owned).or(bound).or_else(|| {
            let mut owners = self
                .sessions
                .iter()
                .filter(|(_, session)| session.servers.iter().any(|s| s.id == server));
            let (owner, _) = owners.next()?;
            owners.next().is_none().then(|| owner.clone())
        })?;
        if self.restoring(&sid) {
            return None;
        }
        let session = self.sessions.get_mut(&sid)?;
        let mut matches = session
            .servers
            .iter()
            .enumerate()
            .filter(|(_, s)| s.id == server);
        let (index, active) = matches.next()?;
        if matches.next().is_some() || !active.listed(tool) {
            return None;
        }
        let original_id = call;
        let canonical = session.resolve_call(original_id)?;
        if !was_stamped
            && canonical != original_id
            && let Some(hooks) = &self.pending_hooks
            && !hooks.retire_matching(&sid, &[&canonical, original_id], tool, args)
        {
            return None;
        }
        let call = canonical.as_str();
        // A first link can arrive after the last patch. Only a different
        // request for an already linked terminal call proves reuse here.
        if session.calls.get(call).is_some_and(terminal)
            && session.servers.iter().any(|s| {
                s.links
                    .get(call)
                    .is_some_and(|link| link.request != request)
            })
        {
            session.calls.remove(call);
            session.attributed.remove(call);
            for server in &mut session.servers {
                server.links.remove(call);
            }
        }
        session.servers[index].links.insert(
            call.into(),
            Link {
                tool: tool.into(),
                request: request.into(),
                original_id: original_id.into(),
            },
        );
        // The provider reads the envelope, not the bridge's private metadata.
        // Publish the verified pair even when the report has not arrived yet.
        let replace_id = call != original_id || p.get("toolCallId").is_none_or(Value::is_null);
        if p.get("sessionId").is_none_or(Value::is_null) {
            p.insert("sessionId".into(), Value::String(sid.clone()));
        }
        if replace_id {
            p.insert("toolCallId".into(), Value::String(canonical.clone()));
        }
        if let Some(meta) = p
            .get_mut("params")
            .and_then(|params| params.get_mut("_meta"))
            .and_then(Value::as_object_mut)
        {
            meta.remove("roger/toolCallId");
        }
        let fields = session.calls.get(call)?;
        let claim = attribution(&session.servers, fields, false)?;
        claim.get("requestId")?;
        session.attributed.insert(canonical);
        let mut snapshot = fields.clone();
        snapshot.insert("sessionUpdate".into(), "tool_call_update".into());
        stamp(&mut snapshot, claim);
        Some(update(&sid, Value::Object(snapshot)))
    }

    fn restoring(&self, sid: &str) -> bool {
        self.setup
            .values()
            .any(|s| s.requested.as_deref() == Some(sid))
    }

    pub(super) fn observed_name(&self, session: &str, id: &str) -> Option<&str> {
        if self.restoring(session) {
            return None;
        }
        self.sessions
            .get(session)?
            .calls
            .get(id)?
            .get("name")
            .and_then(text)
    }

    fn permission(&self, p: &mut Fields) {
        let approval = p
            .get("_meta")
            .is_some_and(|m| m["is_mcp_tool_approval"] == true);
        let session = p
            .get("sessionId")
            .and_then(text)
            .filter(|id| !self.restoring(id))
            .and_then(|id| self.sessions.get(id));
        let call = if let Some(subject) = p.get_mut("subject") {
            subject.get_mut("toolCall")
        } else {
            p.get_mut("toolCall")
        };
        if let Some(call) = call.and_then(Value::as_object_mut) {
            strip(call);
            if let Some(s) = session {
                s.permission(call, approval);
            }
        }
    }

    fn notification(&mut self, n: &mut Notification) {
        let Some(Object(p)) = &mut n.params else {
            return;
        };
        let sid = p.get("sessionId").and_then(text).map(str::to_owned);
        if n.method.as_ref() == "session/close" {
            self.close(sid.as_deref());
        }
        if n.method.as_ref() != "session/update" {
            return;
        }
        let Some(body) = p.get_mut("update") else {
            return;
        };
        if let Some(sid) = sid
            && !self.restoring(&sid)
        {
            self.sessions.entry(sid).or_default().report(body);
        } else if let Some(fields) = body.as_object_mut() {
            strip(fields);
        }
    }

    pub(super) fn deliver(
        &mut self,
        host: &Channel,
        mut frame: TransportFrame,
    ) -> Result<(), Error> {
        let mut late = None;
        match &mut frame {
            Single(Message::Response(reply)) => self.response(reply),
            Single(Message::Request(r)) => {
                // A reverse ID reused while discovery is pending cannot
                // identify either response safely.
                let mut reused = false;
                for server in self.servers() {
                    if server.page.as_ref().is_some_and(|(id, _)| id == &r.id) {
                        server.reset();
                        reused = true;
                    }
                }
                if let Some(Object(p)) = &mut r.params {
                    match r.method.as_ref() {
                        "mcp/message" if !reused => late = self.reverse(&r.id, p),
                        "session/request_permission" => self.permission(p),
                        _ => {}
                    }
                }
            }
            Single(Message::Notification(n)) => self.notification(n),
            _ => {}
        }
        host.tx.unbounded_send(frame).map_err(acp_error)?;
        if let Some(extra) = late {
            host.tx.unbounded_send(extra).map_err(acp_error)?;
        }
        Ok(())
    }
}

// A scoped MCP request and a report can arrive in either order. A name or
// identical arguments alone do not connect two executions.
fn linked_id<'a>(p: &'a Fields, meta: &'a Value) -> Option<&'a str> {
    let mut ids = p.get("toolCallId").and_then(text).into_iter().chain(
        meta.as_object()
            .into_iter()
            .flatten()
            .filter(|(key, _)| {
                matches!(
                    key.rsplit('/').next(),
                    Some("callId" | "toolCallId" | "toolUseId")
                )
            })
            .filter_map(|(_, v)| text(v)),
    );
    let first = ids.next()?;
    ids.all(|id| id == first).then_some(first)
}

fn strip(fields: &mut Fields) {
    if let Some(meta) = fields.get_mut("_meta").and_then(Value::as_object_mut) {
        meta.remove(MCP);
    }
}

fn stamp(call: &mut Fields, claim: Value) {
    let meta = call.entry("_meta").or_insert_with(|| json!({}));
    if meta.is_null() {
        *meta = json!({});
    }
    if let Some(meta) = meta.as_object_mut() {
        meta.insert(MCP.into(), claim);
    }
}

// Match prefixes generated from complete registered names. A delimiter
// inside either name is data, not a split point.
fn prefixes(name: &str) -> [String; 6] {
    [
        format!("mcp_{name}_"),
        format!("mcp__{name}__"),
        format!("{name}__"),
        format!("{name}/"),
        format!("{name}:"),
        format!("{name}: "),
    ]
}

fn scoped(candidate: &Value, server: &str, tool: &str) -> bool {
    text(candidate).is_some_and(|name| {
        prefixes(server)
            .iter()
            .any(|prefix| name.strip_prefix(prefix) == Some(tool))
    })
}

fn attribution(servers: &[Server], call: &Fields, approval: bool) -> Option<Value> {
    let meta = call.get("_meta").unwrap_or(&Value::Null);
    let mut found = None;
    let mut select = |server: &Server, tool: Option<&str>| {
        let mut claim = json!({"serverId":server.id,"serverName":server.name,"scope":"server"});
        if let Some(tool) = tool {
            if !server.listed(tool) {
                return None;
            }
            claim["scope"] = json!("tool");
            claim["toolName"] = json!(tool);
        }
        if found.as_ref().is_some_and(|old| old != &claim) {
            return None;
        }
        found = Some(claim);
        Some(())
    };
    let id = call.get("toolCallId").and_then(text)?;
    let mut linked = None;
    let approval = approval || meta["is_mcp_tool_approval"] == true;
    let input = call.get("rawInput").unwrap_or(&Value::Null);
    let tool = input.get("toolName").or_else(|| input.get("ToolName"));
    let outer = call.get("name");
    let wrapper = match outer {
        Some(name) => name == "call_mcp_tool",
        None => tool.and_then(text).is_some_and(|name| {
            call.get("title")
                .and_then(text)
                .and_then(|s| s.strip_prefix("MCP Tool "))
                == Some(name)
        }),
    };
    // Only wrappers and marked approvals give routing meaning to arguments.
    // Check both spellings against the resulting claim below.
    if approval || wrapper {
        let name = text(
            input
                .get("serverName")
                .or_else(|| input.get("ServerName"))?,
        )?;
        let mut matches = servers.iter().filter(|s| s.name == name);
        let server = matches.next()?;
        if matches.next().is_some() {
            return None;
        }
        let tool = match tool {
            Some(value) => Some(text(value)?),
            None if approval => None,
            None => return None,
        };
        if let Some(name) = outer
            && !wrapper
            && !scoped(name, &server.name, tool?)
        {
            return None;
        }
        select(server, tool)?;
    }
    let wrapper_tool_name = if outer.or_else(|| call.get("title")).and_then(text)
        == Some("use_tool")
        || input.get("variant").and_then(text) == Some("MCPTool")
    {
        input.get("tool_name")
    } else {
        None
    };
    let candidates = [outer, call.get("title"), wrapper_tool_name]
        .into_iter()
        .flatten()
        .chain(
            meta.as_object()
                .into_iter()
                .flat_map(|m| m.values())
                .filter_map(|v| v.get("toolName")),
        );
    for candidate in candidates.filter_map(text) {
        let mut matched = false;
        for server in servers {
            for prefix in prefixes(&server.name) {
                if let Some(tool) = candidate.strip_prefix(&prefix)
                    && server.listed(tool)
                {
                    if matched {
                        return None;
                    }
                    matched = true;
                    select(server, Some(tool))?;
                }
            }
        }
        if !matched
            && (candidate.starts_with("mcp_")
                || servers.iter().any(|s| {
                    candidate.strip_prefix(&s.name).is_some_and(|suffix| {
                        suffix.starts_with(['/', ':']) || suffix.starts_with("__")
                    })
                }))
        {
            return None;
        }
    }
    for server in servers {
        if let Some(link) = server.links.get(id) {
            select(server, Some(&link.tool))?;
            linked = Some(link);
        }
    }
    let mut claim = found?;
    let expected = &claim["serverId"];
    if servers.iter().filter(|s| s.id == *expected).count() != 1 {
        return None;
    }
    if call.get("serverId").is_some_and(|v| v != expected)
        || input.get("toolCallId").is_some_and(|v| v != id)
    {
        return None;
    }
    for (obj, namespace) in [(input, false), (meta, false)].into_iter().chain(
        meta.as_object()
            .into_iter()
            .flat_map(|m| m.values())
            .map(|v| (v, true)),
    ) {
        if obj.get("serverId").is_some_and(|v| v != expected)
            || obj
                .get("toolCallId")
                .is_some_and(|v| v != id && linked.is_none_or(|link| v != &link.original_id))
            || ["serverName", "ServerName"]
                .iter()
                .any(|key| obj.get(key).is_some_and(|v| v != &claim["serverName"]))
        {
            return None;
        }
        if let Some(tool) = text(&claim["toolName"]) {
            if obj.get("ToolName").is_some_and(|v| v != tool) {
                return None;
            }
            if let Some(value) = obj.get("tool_name")
                && text(value).is_some()
                && value != tool
                && !scoped(value, text(&claim["serverName"])?, tool)
            {
                return None;
            }
            // Namespaced toolName hints can themselves be scoped candidates.
            if let Some(value) = obj.get("toolName")
                && value != tool
                && !(namespace && scoped(value, text(&claim["serverName"])?, tool))
            {
                return None;
            }
        }
    }
    if let Some(link) = linked {
        claim["requestId"] = json!(link.request);
    }
    Some(claim)
}

fn terminal(call: &Fields) -> bool {
    matches!(
        call.get("status").and_then(text),
        Some("completed" | "failed" | "cancelled")
    )
}

// Look only in metadata and its immediate namespaces, not tool arguments.
fn secondary_call_ids<'a>(id: &'a str, fields: &'a Fields) -> impl Iterator<Item = &'a str> {
    let meta = fields.get("_meta").unwrap_or(&Value::Null);
    let names = std::iter::once(meta)
        .chain(meta.as_object().into_iter().flat_map(|m| m.values()))
        .flat_map(|obj| {
            ["providerToolCallId", "toolCallId", "toolUseId", "callId"]
                .into_iter()
                .filter_map(move |key| obj.get(key).and_then(text))
        });
    names
        .chain(id.lines().filter(|part| !part.is_empty()))
        .filter(move |alias| *alias != id)
}

impl Session {
    // Exact IDs win. A unique unfinished report takes precedence over a late
    // terminal snapshot. No report yet is normal for an HTTP-first request.
    fn resolve_call(&self, alias: &str) -> Option<String> {
        if !self.calls.contains_key(alias) {
            for done in [false, true] {
                let mut matches = self.calls.iter().filter(|(id, fields)| {
                    terminal(fields) == done
                        && secondary_call_ids(id, fields).any(|candidate| candidate == alias)
                });
                if let Some((id, _)) = matches.next() {
                    return matches.next().is_none().then(|| id.clone());
                }
            }
        }
        Some(alias.to_owned())
    }

    // HTTP-first: move a single outstanding link, without sharing it across
    // reports or guessing between multiple matching aliases.
    fn promote_link(&mut self, id: &str) {
        if self.servers.iter().any(|s| s.links.contains_key(id)) {
            return;
        }
        let aliases: HashSet<_> = secondary_call_ids(id, &self.calls[id]).collect();
        if aliases.is_empty() {
            return;
        }
        let mut hit = None;
        for (index, server) in self.servers.iter().enumerate() {
            for &alias in &aliases {
                if server.links.contains_key(alias) && hit.replace((index, alias)).is_some() {
                    return;
                }
            }
        }
        let Some((index, alias)) = hit else {
            return;
        };
        if self.calls.iter().any(|(other, fields)| {
            other != id
                && (other == alias
                    || secondary_call_ids(other, fields).any(|candidate| candidate == alias))
        }) {
            return;
        }
        let links = &mut self.servers[index].links;
        if let Some(link) = links.remove(alias) {
            links.insert(id.to_owned(), link);
        }
    }

    fn finish_work(&mut self) {
        self.calls.retain(|id, call| {
            if !terminal(call) {
                return true;
            }
            self.attributed.remove(id);
            for server in &mut self.servers {
                server.links.remove(id);
            }
            false
        });
    }

    fn permission(&self, call: &mut Fields, approval: bool) {
        if let Some(previous) = call
            .get("toolCallId")
            .and_then(text)
            .and_then(|id| self.calls.get(id))
        {
            for (k, v) in previous {
                if !call.contains_key(k) {
                    call.insert(k.clone(), v.clone());
                }
            }
        }
        if let Some(claim) = attribution(&self.servers, call, approval) {
            stamp(call, claim);
        }
    }

    fn report(&mut self, body: &mut Value) {
        let Some(fields) = body.as_object_mut() else {
            return;
        };
        let kind = fields.get("sessionUpdate").and_then(text);
        let chunk = match kind {
            // vocab-allow: ACP state_update wire value
            Some("state_update") if fields.get("state").is_some_and(|s| s == "idle") => {
                self.finish_work();
                return;
            }
            Some("tool_call" | "tool_call_update") => false,
            Some("tool_call_content_chunk") => true,
            _ => return,
        };
        let fresh = kind == Some("tool_call");
        strip(fields);
        let Some(id) = fields.get("toolCallId").and_then(text) else {
            return;
        };
        let id = id.to_owned();
        if fresh && self.calls.get(&id).is_some_and(terminal) {
            // A reverse request for this new call may already be registered.
            self.calls.remove(&id);
            self.attributed.remove(&id);
        }
        let previous = self.calls.entry(id.clone()).or_default();
        if chunk {
            if let Some(item) = fields.get("content") {
                let content = previous.entry("content").or_insert_with(|| json!([]));
                if !content.is_array() {
                    *content = json!([]);
                }
                if let Some(items) = content.as_array_mut() {
                    items.push(item.clone());
                }
            }
            return;
        }
        for (key, value) in fields.iter() {
            if key == "sessionUpdate" {
                continue;
            }
            if key == "_meta"
                && let Some(patch) = value.as_object()
            {
                let meta = previous.entry("_meta").or_insert_with(|| json!({}));
                if !meta.is_object() {
                    *meta = json!({});
                }
                if let Some(meta) = meta.as_object_mut() {
                    for (k, v) in patch {
                        if v.is_null() {
                            meta.remove(k);
                        } else {
                            meta.insert(k.clone(), v.clone());
                        }
                    }
                }
            } else {
                previous.insert(key.clone(), value.clone());
            }
        }
        // Preserve deletion markers on this patch, not on future snapshots.
        let patch = fields.remove("_meta");
        fields.extend(previous.clone());
        if let Some(Value::Object(patch)) = patch
            && let Some(meta) = fields.get_mut("_meta").and_then(Value::as_object_mut)
        {
            meta.extend(patch);
        }
        self.promote_link(&id);
        let previous = self.calls.get_mut(&id).expect("retained report");
        if let Some(claim) = attribution(&self.servers, previous, false) {
            stamp(fields, claim);
            self.attributed.insert(id);
        } else if self.attributed.remove(&id) && !fields.get("_meta").is_some_and(Value::is_null) {
            stamp(fields, Value::Null);
            // Keep a cleared metadata snapshot for subsequent permissions.
            previous.entry("_meta").or_insert_with(|| json!({}));
        }
    }
}

// Usage records are snapshots, not additive deltas. Inspect only usage-shaped
// members directly under metadata or one advertised namespace, not tool data.
fn records(value: &Value) -> impl Iterator<Item = &Value> {
    let meta = &value["_meta"];
    std::iter::once(meta)
        .chain(
            meta.as_object()
                .into_iter()
                .flatten()
                .filter_map(|(key, ns)| (key != WORK).then_some(ns)),
        )
        .flat_map(|ns| ["turnUsage", "usage"].into_iter().filter_map(|k| ns.get(k)))
        .chain(value.get("usage"))
}

fn counts(value: &Value, prior: Option<&Value>) -> Option<Value> {
    let mut result = Fields::new();
    for source in prior.into_iter().chain(records(value)) {
        // The standard name follows its alias, so it wins within one record.
        for (name, key) in [
            ("inputTokens", "inputTokens"),
            ("outputTokens", "outputTokens"),
            ("totalTokens", "totalTokens"),
            ("cachedReadTokens", "cachedReadTokens"),
            ("cacheCreationTokens", "cachedWriteTokens"),
            ("cachedWriteTokens", "cachedWriteTokens"),
            ("reasoningTokens", "thoughtTokens"),
            ("thoughtTokens", "thoughtTokens"),
        ] {
            if let Some(n) = source.get(name) {
                n.as_u64()?;
                result.insert(key.into(), n.clone());
            }
        }
    }
    ["inputTokens", "outputTokens", "totalTokens"]
        .iter()
        .all(|k| result.contains_key(*k))
        .then_some(Value::Object(result))
}

/// Give clients one meaning: `inputTokens` excludes cached tokens and the total is
/// the sum of the parts. ACP does not say whether input includes them, so the
/// agent's own total decides: only when it leaves no room for the cached tokens
/// are they part of the input. Thoughts may be inside the output or beside it.
fn separate_cached(usage: &mut Value) {
    let n = |key: &str| usage[key].as_u64();
    let (Some(input), Some(output), Some(total)) =
        (n("inputTokens"), n("outputTokens"), n("totalTokens"))
    else {
        return;
    };
    let count = |key| n(key).unwrap_or(0);
    let cached = count("cachedReadTokens").saturating_add(count("cachedWriteTokens"));
    let Some(rest) = total.checked_sub(input.saturating_add(output)) else {
        return;
    };
    if rest != cached && (rest == 0 || rest == count("thoughtTokens")) && input >= cached {
        usage["inputTokens"] = json!(input - cached);
    }
}

pub(super) fn token_counts(
    input: Option<u64>,
    output: Option<u64>,
    total: Option<u64>,
    read: Option<u64>,
    write: Option<u64>,
    thought: Option<u64>,
) -> Option<Value> {
    let (input, output) = (input?, output?);
    // Without a total nothing shows whether input includes cached tokens: keep it as sent.
    let total = match total {
        Some(total) => total,
        None => [output, read.unwrap_or(0), write.unwrap_or(0)]
            .into_iter()
            .try_fold(input, u64::checked_add)?,
    };
    let mut counts = json!({"inputTokens":input,"outputTokens":output,"totalTokens":total});
    for (name, value) in [
        ("cachedReadTokens", read),
        ("cachedWriteTokens", write),
        ("thoughtTokens", thought),
    ] {
        if let Some(n) = value {
            counts[name] = json!(n);
        }
    }
    Some(counts)
}

fn extension_counts(p: &Fields) -> Option<Value> {
    let nested = ["update", "notification"]
        .into_iter()
        .filter_map(|key| p.get(key)?.as_object());
    std::iter::once(p)
        .chain(nested)
        .flat_map(|obj| {
            ["usage", "token_usage", "tokenUsage"]
                .into_iter()
                .filter_map(move |key| obj.get(key)?.as_object())
        })
        .chain(std::iter::once(p))
        .find_map(|fields| {
            let count = |keys: &[&str]| {
                keys.iter()
                    .find_map(|key| fields.get(*key))
                    .and_then(Value::as_u64)
            };
            let input = count(&[
                "inputTokens",
                "input_tokens",
                "promptTokens",
                "prompt_tokens",
            ])?;
            let output = count(&[
                "outputTokens",
                "output_tokens",
                "completionTokens",
                "completion_tokens",
            ])?;
            let total = count(&["totalTokens", "total_tokens"]);
            if input == 0 && output == 0 && total.unwrap_or_default() == 0 {
                return None;
            }
            token_counts(
                Some(input),
                Some(output),
                total,
                count(&[
                    "cachedReadTokens",
                    "cached_read_tokens",
                    "cache_read_input_tokens",
                ]),
                count(&[
                    "cachedWriteTokens",
                    "cached_write_tokens",
                    "cacheCreationTokens",
                    "cache_creation_input_tokens",
                ]),
                count(&[
                    "thoughtTokens",
                    "thought_tokens",
                    "reasoningTokens",
                    "reasoning_tokens",
                ]),
            )
        })
}

pub(crate) fn completed_usage(result: &Value) -> Option<Value> {
    counts(result, None)
}

// A prompt result and a reverse request can share an ID. Only client requests
// enter this table. Do not book historical completions during a restore.
#[derive(Default)]
pub(crate) struct Accounting {
    pending: HashMap<Id, Pending>,
    sessions: HashMap<String, Usage>,
}

enum Pending {
    New,
    Restore(String),
    Prompt(String, Option<Value>),
}

impl Accounting {
    pub(crate) fn client(&mut self, frame: &TransportFrame) {
        let Single(Message::Request(r)) = frame else {
            return;
        };
        if self.pending.remove(&r.id).is_some() {
            return;
        }
        let Some(Object(p)) = &r.params else { return };
        let sid = p.get("sessionId").and_then(text);
        let request = match (r.method.as_ref(), sid) {
            ("session/new" | "session/fork", _) => Pending::New,
            ("session/load" | "session/resume", Some(id)) => Pending::Restore(id.into()),
            ("session/prompt", Some(id)) => Pending::Prompt(id.into(), None),
            ("session/close", Some(id)) => {
                self.close(id);
                return;
            }
            _ => return,
        };
        self.pending.insert(r.id.clone(), request);
    }

    fn close(&mut self, sid: &str) {
        self.sessions.remove(sid);
        self.pending
            .retain(|_, p| !matches!(p, Pending::Restore(id)|Pending::Prompt(id,_) if id==sid));
    }

    fn reply(&mut self, reply: &Reply) -> Option<TransportFrame> {
        let pending = self.pending.remove(reply.id())?;
        let Reply::Result { result, .. } = reply else {
            return None;
        };
        let sid = match &pending {
            Pending::New => text(&result["sessionId"])?,
            Pending::Restore(id) | Pending::Prompt(id, _) => id,
        };
        let usage = self.sessions.entry(sid.to_owned()).or_default();
        match pending {
            Pending::New => *usage = Usage::default(),
            Pending::Restore(_) => {
                usage.receipt = None;
                usage.work = None;
                usage.extension = None;
                usage.counts_only = false;
            }
            Pending::Prompt(_, ref extension) => {
                usage.receipt(text(&result["messageId"]));
                if extension.is_some() {
                    usage.extension.clone_from(extension);
                }
            }
        }
        let event = usage.observe(result);
        // A setup snapshot describes existing state, not the next prompt.
        if !matches!(pending, Pending::Prompt(..)) {
            usage.work = None;
        }
        event.map(|event| update(sid, event))
    }

    pub(crate) fn deliver(
        &mut self,
        host: &Channel,
        mut frame: TransportFrame,
    ) -> Result<(), Error> {
        let send = |frame| host.tx.unbounded_send(frame).map_err(acp_error);
        match &mut frame {
            Single(Message::Response(r)) => {
                let prompt = matches!(self.pending.get(r.id()), Some(Pending::Prompt(..)));
                if let Some(extra) = self.reply(r) {
                    send(extra)?;
                }
                // A v1 client reads its counts here; a v2 client gets them on the stopped state.
                if prompt
                    && let Reply::Result { result, .. } = r
                    && let Some(usage) = result.get_mut("usage")
                {
                    separate_cached(usage);
                }
            }
            Single(Message::Notification(n)) => {
                if n.method.starts_with('_')
                    && let Some(Object(p)) = &n.params
                    && let Some(sid) = p
                        .get("sessionId")
                        .or_else(|| p.get("session_id"))
                        .and_then(text)
                    && let Some(counts) = extension_counts(p)
                    && !self
                        .pending
                        .values()
                        .any(|p| matches!(p,Pending::Restore(id) if id==sid))
                {
                    if let Some(usage) = self.sessions.get_mut(sid)
                        && usage
                            .receipt
                            .as_ref()
                            .is_some_and(|id| !usage.completed.contains(id))
                    {
                        usage.extension = Some(counts);
                    } else {
                        // A pre-insertion snapshot belongs to one pending request.
                        // A rejected submission must not charge its successor.
                        let mut slots = self.pending.values_mut().filter_map(|p| match p {
                            Pending::Prompt(id, slot) if id == sid => Some(slot),
                            _ => None,
                        });
                        if let Some(slot) = slots.next()
                            && slots.next().is_none()
                        {
                            *slot = Some(counts);
                        }
                    }
                }
                if let Some(Object(p)) = &mut n.params
                    && let Some(sid) = p.get("sessionId").and_then(text).map(str::to_owned)
                {
                    if n.method.as_ref() == "session/close" {
                        self.close(&sid);
                    }
                    if n.method.as_ref() == "session/update"
                        && let Some(body) = p.get_mut("update")
                    {
                        if self
                            .pending
                            .values()
                            .any(|p| matches!(p,Pending::Restore(id) if id==&sid))
                        {
                            if body["sessionUpdate"] == "state_update"
                                && let Some(fields) = body.as_object_mut()
                            {
                                fields.remove("usage");
                            }
                        } else {
                            let usage = self.sessions.entry(sid.clone()).or_default();
                            if !usage.apply(&sid, body, send)? {
                                return Ok(());
                            }
                        }
                    }
                }
            }
            _ => {}
        }
        send(frame)
    }
}

#[derive(Default)]
struct Usage {
    last_meta: Option<Value>,
    context: Fields,
    receipt: Option<String>,
    completed: HashSet<String>,
    work: Option<Value>,
    // Only a fallback: a standard snapshot or native completion supersedes it.
    extension: Option<Value>,
    counts_only: bool,
}

impl Usage {
    fn receipt(&mut self, id: Option<&str>) {
        if let Some(id) = id
            && self.receipt.as_deref() != Some(id)
        {
            if self.receipt.is_some() {
                self.work = None;
                self.counts_only = false;
            }
            self.receipt = Some(id.into());
        }
    }

    fn observe(&mut self, value: &Value) -> Option<Value> {
        let native = value["sessionUpdate"] == "usage_update";
        let mut event = Fields::new();
        for source in records(value).chain(native.then_some(value)) {
            for key in ["used", "size", "cost"] {
                let Some(v) = source.get(key) else { continue };
                if v.is_null()
                    || match key {
                        "used" => v.is_u64(),
                        "size" => v.as_u64().is_some_and(|n| n > 0),
                        _ => {
                            v["amount"]
                                .as_f64()
                                .is_some_and(|n| n.is_finite() && n >= 0.0)
                                && text(&v["currency"]).is_some()
                        }
                    }
                {
                    event.insert(key.into(), v.clone());
                }
            }
        }
        let counts_only = event.is_empty();
        if event.iter().all(|(k, v)| self.context.get(k) == Some(v)) {
            event.clear();
        } else {
            self.context.extend(event.clone());
        }
        if native
            && let Some(meta) = value.get("_meta")
            && self.last_meta.as_ref() != Some(meta)
        {
            self.last_meta = Some(meta.clone());
            event.insert("_meta".into(), meta.clone());
        }
        if let Some(usage) = completed_usage(value)
            && (value["sessionUpdate"] != "state_update" || value.get("usage").is_none())
            && self
                .receipt
                .as_ref()
                .is_none_or(|id| !self.completed.contains(id))
        {
            // Wait for the terminal state before publishing fallback counts.
            // A native completion may supersede the last metadata snapshot.
            self.counts_only = counts_only;
            self.work = Some(usage);
        }
        if event.is_empty() {
            return None;
        }
        event.insert("sessionUpdate".into(), "usage_update".into());
        Some(Value::Object(event))
    }

    fn apply(
        &mut self,
        sid: &str,
        body: &mut Value,
        send: impl Fn(TransportFrame) -> Result<(), Error>,
    ) -> Result<bool, Error> {
        if let Some(meta) = body.get_mut("_meta").and_then(Value::as_object_mut) {
            meta.remove(WORK);
        }
        let Some(kind) = body["sessionUpdate"].as_str() else {
            return Ok(true);
        };
        if matches!(kind, "user_message" | "user_message_chunk" | "state_update") {
            self.receipt(text(&body["messageId"]));
        }
        if kind == "usage_update" {
            let Some(event) = self.observe(body) else {
                return Ok(false);
            };
            *body = event;
            return Ok(true);
        }
        if let Some(extra) = self.observe(body) {
            send(update(sid, extra))?;
        }
        // vocab-allow: ACP state_update wire value
        if kind == "state_update" && body["state"] == "idle" {
            let fallback = self.extension.take();
            if self.work.is_none()
                && body.get("usage").is_none()
                && self.receipt.is_some()
                && fallback.is_some()
            {
                self.work = fallback;
                self.counts_only = true;
            }
            let duplicate = self
                .receipt
                .as_ref()
                .is_some_and(|id| !self.completed.insert(id.clone()));
            if duplicate {
                body.as_object_mut().expect("state").remove("usage");
            } else if let Some(mut usage) = counts(body, self.work.as_ref()) {
                separate_cached(&mut usage);
                if self.counts_only
                    && body.get("usage").is_none()
                    && let Some(id) = &self.receipt
                {
                    send(update(
                        sid,
                        json!({"sessionUpdate":"usage_update","_meta":{WORK:{"messageId":id,"usage":usage}}}),
                    ))?;
                } else {
                    body["usage"] = usage;
                }
            }
            self.work = None;
            self.counts_only = false;
        }
        Ok(true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn registered() -> Tools {
        let mut tools = Tools::default();
        tools
            .sessions
            .entry("s".into())
            .or_default()
            .servers
            .push(Server {
                id: "one".into(),
                name: "lab".into(),
                tools: HashMap::from([("check".into(), json!({}))]),
                ..Server::default()
            });
        tools
    }

    fn link(tools: &mut Tools, call: &str, request: &str) -> Option<TransportFrame> {
        let mut params = json!({"sessionId":"s","serverId":"one","method":"tools/call",
            "toolCallId":call,"requestId":request,"params":{"name":"check"}});
        tools.reverse(&Id::from(9), params.as_object_mut().unwrap())
    }

    #[test]
    fn only_verified_calls_promote_metadata_before_the_report() {
        let mut tools = registered();
        let mut params = json!({"sessionId":"s","serverId":"one","method":"tools/call",
            "toolCallId":null,"requestId":"r","params":{"name":"unlisted",
            "_meta":{"roger/toolCallId":"c","progressToken":7}}});
        let mut reverse = |params: &mut Value| {
            assert!(
                tools
                    .reverse(&Id::from(9), params.as_object_mut().unwrap())
                    .is_none()
            );
        };
        reverse(&mut params);
        assert!(params["toolCallId"].is_null());
        params["params"]["name"] = json!("check");
        params["toolCallId"] = json!("other");
        reverse(&mut params);
        assert_eq!(params["toolCallId"], "other");
        params["toolCallId"] = Value::Null;
        reverse(&mut params);
        assert_eq!(params["sessionId"], "s");
        assert_eq!(params["toolCallId"], "c");
        assert_eq!(params["params"]["_meta"], json!({"progressToken":7}));
    }

    #[test]
    fn secondary_ids_link_in_both_orders() {
        for (id, meta) in [
            ("item", json!({"ns":{"providerToolCallId":"part1"}})),
            ("part1\npart2", json!({})),
            ("item", json!({"toolCallId":"part1"})),
            ("item", json!({"ns":{"toolUseId":"part1"},"callId":"part1"})),
        ] {
            for first in [true, false] {
                let mut tools = registered();
                let mut call = json!({"sessionUpdate":"tool_call_update","toolCallId":id,"status":"completed","_meta":meta});
                let mut params = json!({"sessionId":"s","serverId":"one","method":"tools/call","requestId":"r",
                    "params":{"name":"check","_meta":{"roger/toolCallId":"part1"}}});
                if first {
                    tools.sessions.get_mut("s").unwrap().report(&mut call);
                }
                let late = tools.reverse(&Id::from(9), params.as_object_mut().unwrap());
                if first {
                    assert_eq!(params["toolCallId"], id);
                    let Single(message) = late.unwrap() else {
                        panic!("expected one update")
                    };
                    call = serde_json::to_value(message).unwrap()["params"]["update"].clone();
                } else {
                    assert!(late.is_none());
                    tools.sessions.get_mut("s").unwrap().report(&mut call);
                }
                assert_eq!(call["toolCallId"], id);
                assert_eq!(call["_meta"][MCP]["requestId"], "r");
                assert!(!tools.sessions["s"].servers[0].links.contains_key("part1"));
            }
        }
    }

    fn native_call(server: &str) -> Value {
        json!({"serverId":server,"method":"tools/call","requestId":"r",
            "params":{"name":"check","arguments":{"n":7},"_meta":{"callId":"part1","taskId":"item"}}})
    }

    #[test]
    fn native_call_uses_the_unique_server_owner_in_both_orders() {
        for first in [true, false] {
            let mut tools = registered();
            let mut params = native_call("one");
            let mut report = json!({"sessionUpdate":"tool_call","toolCallId":"item",
                "_meta":{"ns":{"providerToolCallId":"part1"}}});
            if first {
                tools.sessions.get_mut("s").unwrap().report(&mut report);
            }
            let late = tools.reverse(&Id::from(9), params.as_object_mut().unwrap());
            assert_eq!(params["sessionId"], "s");
            assert_eq!(
                params["params"]["_meta"],
                json!({"callId":"part1","taskId":"item"})
            );
            if first {
                assert_eq!(params["toolCallId"], "item");
                let Some(Single(message)) = late else {
                    panic!("expected linked snapshot")
                };
                report = serde_json::to_value(message).unwrap()["params"]["update"].clone();
                assert_eq!(report["sessionUpdate"], "tool_call_update");
            } else {
                assert_eq!(params["toolCallId"], "part1");
                assert!(late.is_none());
                tools.sessions.get_mut("s").unwrap().report(&mut report);
            }
            assert_eq!(report["toolCallId"], "item");
            assert_eq!(report["_meta"][MCP]["requestId"], "r");
            let links = &tools.sessions["s"].servers[0].links;
            assert_eq!(links["item"].request, "r");
            assert!(!links.contains_key("part1"));
        }
    }

    #[test]
    fn native_call_does_not_guess_between_server_owners() {
        let mut tools = Tools::default();
        for id in ["s1", "s2"] {
            let mut session = registered().sessions.remove("s").unwrap();
            session.servers[0].id = "shared".into();
            tools.sessions.insert(id.into(), session);
        }
        for server in ["shared", "absent"] {
            let mut params = native_call(server);
            assert!(
                tools
                    .reverse(&Id::from(9), params.as_object_mut().unwrap())
                    .is_none()
            );
            assert_eq!(params, native_call(server));
        }
        assert!(
            tools
                .sessions
                .values()
                .all(|s| s.servers[0].links.is_empty())
        );
    }

    #[test]
    fn ambiguous_secondary_ids_are_not_links() {
        let mut tools = registered();
        for id in ["one", "two"] {
            let mut call =
                json!({"sessionUpdate":"tool_call","toolCallId":id,"_meta":{"callId":"alias"}});
            tools.sessions.get_mut("s").unwrap().report(&mut call);
        }
        assert!(link(&mut tools, "alias", "r").is_none());
        assert!(tools.sessions["s"].servers[0].links.is_empty());
        let mut done =
            json!({"sessionUpdate":"tool_call_update","toolCallId":"one","status":"completed"});
        tools.sessions.get_mut("s").unwrap().report(&mut done);
        let Some(Single(snapshot)) = link(&mut tools, "alias", "active") else {
            panic!("unique active call")
        };
        assert_eq!(
            serde_json::to_value(snapshot).unwrap()["params"]["update"]["toolCallId"],
            "two"
        );
        let mut tools = registered();
        for part in ["p", "q"] {
            assert!(link(&mut tools, part, part).is_none());
        }
        let mut call = json!({"sessionUpdate":"tool_call","toolCallId":"p\nq"});
        tools.sessions.get_mut("s").unwrap().report(&mut call);
        assert!(call["_meta"][MCP]["requestId"].is_null());
    }

    #[test]
    fn secondary_ids_cannot_take_another_reports_link() {
        let mut tools = registered();
        assert!(link(&mut tools, "p", "r").is_none());
        let mut direct = json!({"sessionUpdate":"tool_call","toolCallId":"p"});
        let mut other = json!({"sessionUpdate":"tool_call","toolCallId":"q","_meta":{"ns":{"providerToolCallId":"p"}}});
        let session = tools.sessions.get_mut("s").unwrap();
        session.report(&mut direct);
        session.report(&mut other);
        assert_eq!(direct["_meta"][MCP]["requestId"], "r");
        assert!(other["_meta"][MCP]["requestId"].is_null());
        assert!(session.servers[0].links.contains_key("p"));
    }

    #[test]
    fn nested_extension_usage_ignores_placeholders_around_a_positive_snapshot() {
        let mut accounting = Accounting::default();
        let (host, mut reader) = Channel::duplex();
        let frame = |v| crate::synthesis::to_frame(v).unwrap();
        let zero = json!({"inputTokens":0,"outputTokens":0,"totalTokens":0});
        let usage = json!({"inputTokens":7,"outputTokens":2,"totalTokens":9,"cachedReadTokens":3,"cacheCreationTokens":1,"reasoningTokens":2});
        for (id, positive) in [(1, false), (2, true)] {
            accounting.client(&frame(json!({"jsonrpc":"2.0","id":id,"method":"session/prompt","params":{"sessionId":"s"}})));
            let mut deliver = |v| accounting.deliver(&host, frame(v)).unwrap();
            for counts in [&zero, if positive { &usage } else { &zero }, &zero] {
                deliver(
                    json!({"jsonrpc":"2.0","method":"_event","params":{"sessionId":"s","update":{"usage":counts}}}),
                );
            }
            deliver(json!({"jsonrpc":"2.0","id":id,"result":{"messageId":id.to_string()}}));
            deliver(
                // vocab-allow: ACP state_update wire value
                json!({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s","update":{"sessionUpdate":"state_update","state":"idle"}}}),
            );
        }
        let mut charges = vec![];
        while let Ok(Single(message)) = reader.rx.try_recv() {
            let v = serde_json::to_value(message).unwrap();
            if let Some(charge) = v["params"]["update"]["_meta"].get(WORK) {
                charges.push(charge.clone());
            }
        }
        assert_eq!(
            charges,
            [
                json!({"messageId":"2","usage":{"inputTokens":3,"outputTokens":2,"totalTokens":9,"cachedReadTokens":3,"cachedWriteTokens":1,"thoughtTokens":2}})
            ]
        );
    }

    #[test]
    fn extension_count_spellings_and_nested_notification() {
        for usage in [
            json!({"promptTokens":3,"completionTokens":4}),
            json!({"prompt_tokens":3,"completion_tokens":4}),
        ] {
            let mut u = usage;
            u["cache_read_input_tokens"] = json!(2);
            u["cache_creation_input_tokens"] = json!(1);
            u["reasoning_tokens"] = json!(4);
            let p = json!({"notification":{"token_usage":u}});
            assert_eq!(
                extension_counts(p.as_object().unwrap()),
                Some(
                    json!({"inputTokens":3,"outputTokens":4,"totalTokens":10,"cachedReadTokens":2,"cachedWriteTokens":1,"thoughtTokens":4})
                )
            );
        }
        let p = json!({"usage":{"inputTokens":0,"outputTokens":0}});
        assert!(extension_counts(p.as_object().unwrap()).is_none());
    }

    #[test]
    fn completed_work_releases_only_terminal_records() {
        for version in [1, 2] {
            let mut tools = registered();
            let (host, _reader) = Channel::duplex();
            let other = json!({"sessionUpdate":"tool_call_update","toolCallId":"done","status":"completed"});
            tools.deliver(&host, update("other", other)).unwrap();
            for step in 0..12 {
                let prompt = json!({"jsonrpc":"2.0","method":"session/prompt","id":step,
                    "params":{"sessionId":"s","prompt":[]}});
                tools.client(
                    &Single(serde_json::from_value(prompt).unwrap()),
                    Some(version),
                );
                assert_eq!(tools.prompts.len(), usize::from(version == 1));
                for (id, status) in [
                    ("active", "in_progress"),
                    ("done", "completed"),
                    ("bad", "failed"),
                    ("stopped", "cancelled"),
                ] {
                    link(&mut tools, id, id);
                    let patch = json!({"sessionUpdate":"tool_call_update",
                        "toolCallId":id,"status":status});
                    tools.deliver(&host, update("s", patch)).unwrap();
                }
                let s = &tools.sessions["s"];
                assert_eq!(
                    (s.calls.len(), s.attributed.len(), s.servers[0].links.len()),
                    (4, 4, 4)
                );
                let result = if version == 2 {
                    Ok(json!({"messageId":"receipt"}))
                } else if step % 2 == 0 {
                    Err(Box::new(acp_error("denied").into()))
                } else {
                    Ok(json!({"stopReason":"end_turn"}))
                };
                tools.response(&Reply::new(step, result));
                if version == 2 {
                    assert_eq!(tools.sessions["s"].calls.len(), 4);
                    // vocab-allow: ACP state_update wire value
                    let stopped = json!({"sessionUpdate":"state_update","state":"idle"});
                    tools.deliver(&host, update("s", stopped)).unwrap();
                }
                assert!(tools.prompts.is_empty());
                assert!(tools.sessions["other"].calls.contains_key("done"));
                let s = &tools.sessions["s"];
                assert_eq!(s.calls.keys().collect::<Vec<_>>(), ["active"]);
                assert_eq!(s.attributed.iter().collect::<Vec<_>>(), ["active"]);
                assert_eq!(s.servers[0].links.keys().collect::<Vec<_>>(), ["active"]);
            }
        }
    }

    #[test]
    fn fresh_start_keeps_a_new_link_but_not_a_terminal_snapshot() {
        let mut tools = registered();
        let start = json!({"sessionUpdate":"tool_call","toolCallId":"k","title":"New"});
        let mut old = json!({"sessionUpdate":"tool_call_update","toolCallId":"k",
            "status":"completed","name":"lab:check","rawOutput":"prior"});
        tools.sessions.get_mut("s").unwrap().report(&mut old);
        let mut fresh = start.clone();
        tools.sessions.get_mut("s").unwrap().report(&mut fresh);
        assert_eq!(fresh, start);
        let mut done = json!({"sessionUpdate":"tool_call_update","toolCallId":"k",
            "status":"failed","rawOutput":"old"});
        tools.sessions.get_mut("s").unwrap().report(&mut done);
        // A first link may legitimately follow a terminal patch.
        assert!(link(&mut tools, "k", "first").is_some());
        assert!(link(&mut tools, "k", "next").is_none());
        tools.sessions.get_mut("s").unwrap().report(&mut fresh);
        assert_eq!(fresh["_meta"][MCP]["requestId"], "next");
        assert!(fresh.get("rawOutput").is_none());
    }

    #[tokio::test]
    async fn double_prefix_attributes_updates_and_permissions() {
        let mut tools = registered();
        let (host, mut reader) = Channel::duplex();
        let expected =
            json!({"serverId":"one","serverName":"lab","scope":"tool","toolName":"check"});
        let body =
            json!({"sessionUpdate":"tool_call_update","toolCallId":"a","title":"lab__check"});
        tools.deliver(&host, update("s", body)).unwrap();
        let request = json!({"jsonrpc":"2.0","method":"session/request_permission","id":1,
            "params":{"sessionId":"s","subject":{"type":"tool_call",
                "toolCall":{"toolCallId":"b","name":"lab__check"}}}});
        tools
            .deliver(&host, Single(serde_json::from_value(request).unwrap()))
            .unwrap();
        for path in ["/params/update", "/params/subject/toolCall"] {
            let Single(message) = reader.rx.next().await.unwrap() else {
                panic!("invalid frame")
            };
            let frame = serde_json::to_value(message).unwrap();
            assert_eq!(
                frame.pointer(path).unwrap()["_meta"][MCP],
                expected,
                "{frame}"
            );
        }
    }

    #[test]
    fn double_prefix_requires_a_recognized_wrapper_for_argument_hints() {
        let mut call = json!({"toolCallId":"k","rawInput":{"tool_name":"lab__codemode"}});
        assert_eq!(wrapper_claim(&call, false), None);
        call["title"] = json!("use_tool");
        let expected =
            json!({"serverId":"one","serverName":"lab","scope":"tool","toolName":"codemode"});
        assert_eq!(wrapper_claim(&call, false), Some(expected.clone()));
        call["name"] = json!("other");
        assert_eq!(wrapper_claim(&call, false), None);
        call["rawInput"]["variant"] = json!("MCPTool");
        assert_eq!(wrapper_claim(&call, false), Some(expected.clone()));
        let mut named =
            json!({"toolCallId":"k","name":"use_tool","rawInput":{"tool_name":"lab__codemode"}});
        assert_eq!(wrapper_claim(&named, false), Some(expected.clone()));
        named["rawInput"]["tool_name"] = json!("mcp__lab__codemode");
        assert_eq!(wrapper_claim(&named, false), Some(expected));
    }

    #[test]
    fn double_prefix_rejects_unlisted_names_despite_a_valid_hint() {
        let call = json!({"toolCallId":"k","name":"lab__missing","title":"lab:codemode"});
        assert_eq!(wrapper_claim(&call, false), None);
    }

    #[test]
    fn double_prefix_rejects_conflicting_arguments_even_outside_wrappers() {
        let mut tools = registered();
        let servers = &mut tools.sessions.get_mut("s").unwrap().servers;
        servers[0].tools.insert("other".into(), json!({}));
        for title in ["mcp__lab__check", "lab__check"] {
            let call =
                json!({"toolCallId":"k","title":title,"rawInput":{"tool_name":"lab__other"}});
            assert_eq!(
                attribution(servers, call.as_object().unwrap(), false),
                None,
                "{call}"
            );
        }
    }

    #[test]
    fn aliases_must_resolve_uniquely_and_only_after_the_last_page() {
        let server = |name: &str, tool: &str| Server {
            name: name.into(),
            id: name.into(),
            tools: HashMap::from([(tool.into(), json!({"type":"object"}))]),
            ..Server::default()
        };
        let mut servers = [server("a_b", "c_d"), server("a", "b_c_d")];
        let mut report = json!({"toolCallId":"k","name":"mcp_a_b_c_d"});
        assert!(attribution(&servers, report.as_object().unwrap(), false).is_none());
        report["name"] = json!("a_b/c_d");
        assert_eq!(
            attribution(&servers, report.as_object().unwrap(), false).unwrap()["toolName"],
            "c_d"
        );
        servers[0].next = Some("cursor".into());
        assert!(attribution(&servers, report.as_object().unwrap(), false).is_none());
    }

    fn wrapper_claim(call: &Value, approval: bool) -> Option<Value> {
        let servers = [Server {
            name: "lab".into(),
            id: "one".into(),
            tools: HashMap::from([("codemode".into(), json!({}))]),
            ..Server::default()
        }];
        attribution(&servers, call.as_object().unwrap(), approval)
    }

    #[test]
    fn wrapper_and_approval_require_consistent_registered_names() {
        let args = json!({"ServerName":"lab","ToolName":"codemode"});
        let expected =
            json!({"serverId":"one","serverName":"lab","scope":"tool","toolName":"codemode"});
        let mut call = json!({"toolCallId":"k","title":"MCP Tool codemode","rawInput":args});
        assert_eq!(wrapper_claim(&call, false), Some(expected.clone()));
        call["title"] = json!("MCP Tool other");
        assert_eq!(wrapper_claim(&call, false), None);
        call["name"] = json!("call_mcp_tool");
        call["title"] = json!("MCP Tool codemode");
        assert_eq!(wrapper_claim(&call, false), Some(expected.clone()));
        call["rawInput"] = json!({"serverName":"lab","toolName":"codemode"});
        assert_eq!(wrapper_claim(&call, false), Some(expected.clone()));
        call["name"] = json!("lab/codemode");
        assert_eq!(wrapper_claim(&call, true), Some(expected));
    }

    #[test]
    fn scoped_name_cannot_override_conflicting_arguments() {
        let mut call = json!({"toolCallId":"k","name":"lab/codemode"});
        for bad in [
            json!({"ServerName":"other"}),
            json!({"ToolName":"other"}),
            json!({"toolName":"other"}),
            json!({"serverName":"lab","ServerName":"other","toolName":"codemode"}),
            json!({"toolName":"codemode","ToolName":"other","serverName":"lab"}),
        ] {
            call["rawInput"] = bad;
            assert_eq!(wrapper_claim(&call, false), None, "{call}");
        }
    }

    #[test]
    fn approval_does_not_override_a_conflicting_outer_name() {
        let call = json!({"toolCallId":"k","name":"write_file",
                          "rawInput":{"serverName":"lab","toolName":"codemode"}});
        assert_eq!(wrapper_claim(&call, true), None);
    }

    #[test]
    fn wrong_inner_or_outer_ids_cannot_register_a_tool() {
        let mut server = Server {
            id: "one".into(),
            ..Server::default()
        };
        let id: Id = serde_json::from_value(json!(7)).unwrap();
        let mut page =
            json!({"requestId":"wrong","result":{"tools":[{"name":"read","inputSchema":{}}]}});
        server.list(&id, "a", &Value::Null);
        server.receive(&Reply::Result {
            id: id.clone(),
            result: page.clone(),
        });
        assert!(!server.listed("read"));
        page["requestId"] = json!("a");
        server.list(&id, "a", &Value::Null);
        server.receive(&Reply::Result {
            id: serde_json::from_value(json!("7")).unwrap(),
            result: page.clone(),
        });
        assert!(!server.listed("read"));
        server.receive(&Reply::Result { id, result: page });
        assert!(server.listed("read"));
    }

    #[test]
    fn completed_counts_require_nonnegative_integers_and_prefer_native_fields() {
        let meta = json!({"detail":{"turnUsage":{"inputTokens":7,"outputTokens":3,"totalTokens":15,
                                              "cachedReadTokens":5,"used":80}}});
        assert_eq!(
            completed_usage(&json!({"_meta":meta,"usage":{"inputTokens":8,"thoughtTokens":1}})),
            Some(
                json!({"inputTokens":8,"outputTokens":3,"totalTokens":15,"cachedReadTokens":5,"thoughtTokens":1})
            )
        );
        for bad in [json!(-1), json!(1.5), json!("5"), Value::Null] {
            assert_eq!(
                completed_usage(&json!({"_meta":meta,"usage":{"outputTokens":bad}})),
                None
            );
        }
        assert!(completed_usage(&json!({"usage":{"used":5,"size":100}})).is_none());
        assert!(completed_usage(&json!({"_meta":{"other":{"rawInput":meta}}})).is_none());
    }
}
