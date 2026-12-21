//! Attachment-local authority for one native MCP-over-ACP slot. This module
//! decides where a frame can go. Only the owner loop performs I/O.
use crate::catalog::ManagedRead;
use crate::synthesis::managed::{ManagedLink, cancelled};
use serde_json::{Value, json};
use std::collections::HashMap;
use tokio::time::{Duration, Instant};

#[cfg(test)]
mod tests;

const VERSION: &str = "2026-07-28";
const MCP: &str = "mcp/message";
const REVIEW: &str = "session/request_permission";
const LIMIT: Duration = Duration::from_secs(15);

pub(super) enum Action {
    Host(Value),
    Callback(Value, Value),
    Endpoint(Value),
    /// Validated registration. The owner either forwards the sole native
    /// setup or associates the registration with its existing session.
    Ready(Value),
}

pub(super) fn error(id: &Value, reason: &str) -> Value {
    json!({"jsonrpc":"2.0","id":id,"error":{"code":-32602,"message":reason}})
}

fn result(id: &Value, body: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"result":body})
}

fn denied(alias: &Value) -> Action {
    Action::Endpoint(result(
        alias,
        json!({"error":{"code":-32602,"message":"Outside managed read registration"}}),
    ))
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct Lease {
    generation: u64,
    serial: u64,
}

struct Registration {
    lease: Lease,
    server: String,
    sid: Option<String>,
    discovery: Value,
    inventory: Value,
}

struct Discovery {
    request: Value,
    ticket: String,
    inner: String,
    deadline: Instant,
}

struct Submission {
    id: Value,
    lease: Lease,
    retry: Option<Value>,
    awaiting: bool,
    cancelled: bool,
}

struct Callback {
    alias: Value,
    origin: Value,
    lease: Lease,
    method: String,
    params: Value,
    deadline: Instant,
}

/// One instance per binding and epoch. An old registration cannot be
/// imported/exported; even reusing the same provider ID gets a new lease.
#[derive(Default)]
pub(super) struct Firewall {
    pub link: ManagedLink,
    pub ceiling: Option<ManagedRead>,
    epoch: String,
    stable: String,
    writer: Option<u64>,
    serial: u64,
    next: u64,
    registration: Option<Registration>,
    discovery: Option<Discovery>,
    work: Option<Submission>,
    calls: HashMap<String, Callback>,
}

impl Firewall {
    pub fn new(ceiling: Option<ManagedRead>, epoch: &str) -> Self {
        Self {
            link: ManagedLink::new(ceiling.is_some()),
            ceiling,
            epoch: epoch.into(),
            stable: format!("managed-{epoch}"),
            ..Default::default()
        }
    }

    pub fn resume_serial(&mut self, serial: u64) {
        self.serial = serial;
    }

    pub fn stamp(&self) -> Option<super::store::Registration> {
        self.registration
            .as_ref()
            .map(|r| super::store::Registration {
                serial: r.lease.serial,
                provider: r.server.clone(),
                sid: r.sid.clone(),
            })
    }

    pub fn attach(&mut self, generation: u64) {
        debug_assert!(self.registration.is_none() && self.calls.is_empty());
        self.writer = Some(generation);
    }

    fn ticket(&mut self) -> String {
        self.next += 1;
        format!("callback-{}-{}", self.epoch, self.next)
    }

    pub fn registering(&self) -> bool {
        self.discovery.is_some()
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.calls
            .values()
            .map(|c| c.deadline)
            .chain(self.discovery.iter().map(|d| d.deadline))
            .min()
    }

    pub fn begin_registration(&mut self, request: Value) -> Action {
        let refuse = || Action::Host(error(&request["id"], "Invalid managed registration"));
        let p = &request["params"];
        let Some(cwd) = text(&p["cwd"]) else {
            return refuse();
        };
        let servers = match p.get("mcpServers") {
            None => &[][..],
            Some(Value::Array(v)) => v.as_slice(),
            _ => return refuse(),
        };
        let Some(ceiling) = &self.ceiling else {
            return if servers.is_empty() && p.get("mcp_servers").is_none() {
                Action::Ready(request)
            } else {
                refuse()
            };
        };
        let [server] = servers else { return refuse() };
        let Some(host) = text(&server["serverId"]) else {
            return refuse();
        };
        if self.registration.is_some()
            || self.discovery.is_some()
            || cwd != ceiling.workspace
            || server != &json!({"type":"acp","name":ceiling.server,"serverId":host})
            || !only(p, &["cwd", "mcpServers"])
        {
            return refuse();
        }
        let Some(serial) = self.serial.checked_add(1) else {
            return refuse();
        };
        self.serial = serial;
        self.registration = Some(Registration {
            lease: Lease {
                generation: self.writer.expect("attached"),
                serial: self.serial,
            },
            server: host.to_owned(),
            sid: None,
            discovery: Value::Null,
            inventory: Value::Null,
        });
        self.query(request, "server/discover")
    }

    fn query(&mut self, request: Value, method: &str) -> Action {
        let ticket = self.ticket();
        let inner = format!("inventory-{}", self.next);
        let frame = json!({"jsonrpc":"2.0","id":ticket,"method":MCP,"params":{
            "serverId":self.registration.as_ref().unwrap().server,"requestId":inner,"method":method,
            "params":{"_meta":{"io.modelcontextprotocol/protocolVersion":VERSION,
            "io.modelcontextprotocol/clientCapabilities":{}}}}});
        self.discovery = Some(Discovery {
            request,
            ticket,
            inner,
            deadline: Instant::now() + LIMIT,
        });
        Action::Host(frame)
    }

    fn discovered(&mut self, reply: &Value) -> Action {
        let d = self.discovery.take().unwrap();
        let r = self.registration.as_mut().unwrap();
        let carrier = &reply["result"];
        let body = &carrier["result"];
        let first = r.discovery.is_null();
        let valid = reply.get("error").is_none()
            && only(carrier, &["result", "requestId", "serverId"])
            && body.get("error").is_none()
            && body.get("isError").is_none()
            && body
                .pointer("/_meta/io.modelcontextprotocol~1serverInfo/name")
                .is_none_or(|name| name == &self.ceiling.as_ref().unwrap().server)
            && [carrier, body]
                .iter()
                .all(|v| matches_echo(v, &r.server, &d.inner))
            && body["resultType"] == "complete"
            && body["cacheScope"] == "private"
            && body["ttlMs"] == 0
            && body.get("nextCursor").is_none()
            && !continued(body)
            && if first {
                body["supportedVersions"] == json!([VERSION])
                    && body.get("tools").is_none()
                    && body["capabilities"] == json!({"tools":{}})
            } else {
                read_inventory(body)
            };
        if !valid {
            self.registration = None;
            return Action::Host(error(&d.request["id"], "Invalid managed read inventory"));
        }
        if first {
            r.discovery = body.clone();
            self.query(d.request, "tools/list")
        } else {
            r.inventory = body.clone();
            let mut request = d.request;
            request["params"]["mcpServers"][0]["serverId"] = json!(self.stable);
            Action::Ready(request)
        }
    }

    pub fn bind(&mut self, sid: &str) {
        if let Some(r) = self.registration.as_mut() {
            r.sid = Some(sid.into());
        }
    }

    pub fn submit(&mut self, id: Value, params: &Value) -> bool {
        if self.ceiling.is_none() {
            return true;
        }
        let Some(r) = &self.registration else {
            return false;
        };
        if r.sid.is_none() {
            return false;
        }
        if self.link.active().is_some() || self.work.as_ref().is_some_and(|w| w.awaiting) {
            // A retry can wait on the original receipt; it cannot take the lease.
            return self.work.as_ref().and_then(|w| w.retry.as_ref()) == Some(params);
        }
        self.work = Some(Submission {
            id,
            retry: params["idempotencyKey"].as_str().map(|_| params.clone()),
            lease: r.lease,
            awaiting: true,
            cancelled: false,
        });
        true
    }

    pub fn receipt(&mut self, id: &Value) {
        if let Some(work) = &mut self.work
            && &work.id == id
        {
            work.awaiting = false;
        }
    }

    fn live(&self, lease: Lease, origin: &Value) -> bool {
        self.writer == Some(lease.generation)
            && self
                .registration
                .as_ref()
                .is_some_and(|r| r.lease == lease && r.sid.is_some())
            && self
                .work
                .as_ref()
                .is_some_and(|w| w.id == *origin && w.lease == lease && !w.cancelled)
            && self.link.active().as_ref() == Some(origin)
    }

    fn operation(&self, method: &str, p: &Value) -> bool {
        let Some(r) = &self.registration else {
            return false;
        };
        let Some(read) = &self.ceiling else {
            return false;
        };
        if r.sid.as_deref() != text(&p["sessionId"]) || r.sid.is_none() {
            return false;
        }
        match method {
            REVIEW => {
                let subject = &p["subject"];
                subject["type"] == "tool_call" && text(&subject["toolCall"]["toolCallId"]).is_some()
                    && p["options"].as_array().is_some_and(|options| matches!(options.as_slice(),
                        [option] if option["kind"]=="reject_once" && text(&option["optionId"]).is_some()))
            }
            MCP => {
                let args = &p["params"];
                p["serverId"] == self.stable
                    && text(&p["requestId"]).is_some()
                    && text(&p["toolCallId"]).is_some()
                    && p["method"] == "tools/call"
                    && only(
                        p,
                        &[
                            "serverId",
                            "sessionId",
                            "toolCallId",
                            "requestId",
                            "method",
                            "params",
                        ],
                    )
                    && only(args, &["name", "arguments", "_meta"])
                    && args["name"] == "read"
                    && args["arguments"] == json!({"path":read.path})
                    && args["_meta"]
                        == json!({"io.modelcontextprotocol/protocolVersion":VERSION,
                            "io.modelcontextprotocol/clientCapabilities":{}})
            }
            _ => false,
        }
    }

    pub fn endpoint_request(&mut self, mut request: Value) -> Action {
        let alias = request["id"].clone();
        let method = request["method"].as_str().unwrap_or_default().to_owned();
        let p = &request["params"];
        let cancel = || Action::Endpoint(cancelled(alias.clone(), &method));
        let Some(call) = self.link.lookup(&alias) else {
            return cancel();
        };
        let Some(r) = &self.registration else {
            return cancel();
        };
        if call.method != method {
            return cancel();
        }
        if method == MCP {
            if p["serverId"] != self.stable
                || text(&p["requestId"]).is_none()
                || !call.unique_inner
                || continued(&p["params"])
            {
                return denied(&alias);
            }
            if matches!(p["method"].as_str(), Some("server/discover" | "tools/list")) {
                if r.inventory.is_null()
                    || p.get("sessionId")
                        .is_some_and(|s| text(s) != r.sid.as_deref())
                    || r.sid.is_some()
                        && !call
                            .origin
                            .as_ref()
                            .is_some_and(|id| self.live(r.lease, id))
                    || !only(&p["params"], &["_meta"])
                    || p["params"]["_meta"]["io.modelcontextprotocol/protocolVersion"] != VERSION
                {
                    return denied(&alias);
                }
                let body = if p["method"] == "server/discover" {
                    &r.discovery
                } else {
                    &r.inventory
                };
                return Action::Endpoint(result(&alias, json!({"result":body})));
            }
        }
        let Some(origin) = call.origin else {
            return cancel();
        };
        let lease = r.lease;
        if !self.live(lease, &origin) {
            return cancel();
        }
        if !self.operation(&method, p) {
            return if method == MCP {
                denied(&alias)
            } else {
                cancel()
            };
        }
        let params = p.clone();
        if method == MCP {
            request["params"]["serverId"] = json!(r.server);
        }
        let ticket = self.ticket();
        request["id"] = json!(ticket);
        self.calls.insert(
            ticket,
            Callback {
                alias: alias.clone(),
                origin,
                lease,
                method,
                params,
                deadline: Instant::now() + LIMIT,
            },
        );
        Action::Callback(alias, request)
    }

    pub fn host_reply(&mut self, reply: Value) -> Option<Action> {
        let ticket = reply["id"].as_str()?.to_owned();
        if self.discovery.as_ref().is_some_and(|d| d.ticket == ticket) {
            return Some(self.discovered(&reply));
        }
        let c = self.calls.get(&ticket)?;
        let live = self.link.lookup(&c.alias)?;
        if live.origin.as_ref() != Some(&c.origin)
            || live.method != c.method
            || !self.live(c.lease, &c.origin)
            || !self.operation(&c.method, &c.params)
        {
            return None;
        }
        let mut valid = reply.get("error").is_none();
        let body = &reply["result"];
        if c.method == REVIEW {
            valid &= body
                == &json!({"outcome":{"outcome":"selected","optionId":c.params["options"][0]["optionId"]}})
                || body == &json!({"outcome":{"outcome":"cancelled"}});
        } else {
            let server = &self.registration.as_ref()?.server;
            let inner = c.params["requestId"].as_str()?;
            if ![&reply, body, &body["result"], &body["error"]]
                .iter()
                .all(|v| {
                    matches_echo(v, server, inner)
                        && ["sessionId", "toolCallId"]
                            .iter()
                            .all(|key| v.get(key).is_none_or(|s| s == &c.params[key]))
                })
            {
                return None;
            }
            valid &= only(
                body,
                &[
                    "result",
                    "error",
                    "sessionId",
                    "toolCallId",
                    "requestId",
                    "serverId",
                ],
            ) && match (body.get("result"), body.get("error")) {
                (Some(v), None) => {
                    v["resultType"] == "complete"
                        && !continued(v)
                        && v["content"].as_array().is_some_and(|content| {
                            content
                                .iter()
                                .all(|item| item["type"] == "text" && item["text"].is_string())
                        })
                        && v.get("isError").is_none_or(Value::is_boolean)
                }
                (None, Some(e)) => e["code"].is_i64() && e["message"].is_string(),
                _ => false,
            };
        }
        let c = self.calls.remove(&ticket)?;
        if !valid {
            return Some(Action::Endpoint(cancelled(c.alias, &c.method)));
        }
        let mut payload = body.clone();
        if c.method == MCP {
            // Match optional host echoes but do not leak host slot identifiers.
            for v in ["result", "error"] {
                if let Some(inner) = payload.get_mut(v)
                    && let Some(obj) = inner.as_object_mut()
                {
                    obj.remove("serverId");
                }
            }
            payload
                .as_object_mut()?
                .retain(|k, _| matches!(k.as_str(), "result" | "error"));
        }
        Some(Action::Endpoint(result(&c.alias, payload)))
    }

    pub fn withdraw(&mut self, alias: &Value) -> Option<Action> {
        let ticket = self
            .calls
            .iter()
            .find(|(_, c)| &c.alias == alias)?
            .0
            .clone();
        self.calls.remove(&ticket);
        Some(dismiss(&ticket))
    }

    /// Explicit cancel/close is already on its way to Synth. That same FIFO
    /// settles the aliases there; do not race it with separate owner replies.
    pub fn cancel(&mut self) -> Vec<Action> {
        if let Some(w) = &mut self.work {
            w.cancelled = true
        }
        self.calls.drain().map(|(id, _)| dismiss(&id)).collect()
    }

    pub fn revoke(&mut self) -> Vec<Action> {
        let mut actions = Vec::new();
        self.writer = None;
        self.discovery = None;
        let sid = self.registration.take().and_then(|r| r.sid);
        let mut dependent = false;
        for (_, c) in self.calls.drain() {
            dependent |= c.method == MCP && self.link.lookup(&c.alias).is_some();
            actions.push(Action::Endpoint(cancelled(c.alias, &c.method)));
        }
        if let Some(sid) = sid
            && dependent
            && let Some(w) = &mut self.work
            && !w.cancelled
            && self.link.active().as_ref() == Some(&w.id)
        {
            w.cancelled = true;
            actions.push(Action::Endpoint(
                json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":sid}}),
            ));
        }
        actions
    }
}

fn text(v: &Value) -> Option<&str> {
    v.as_str().filter(|s| !s.trim().is_empty())
}

fn continued(v: &Value) -> bool {
    v["resultType"] == "input_required"
        || ["requestState", "inputResponses", "task"]
            .iter()
            .any(|k| v.get(*k).is_some())
}

fn only(v: &Value, names: &[&str]) -> bool {
    v.as_object()
        .is_some_and(|m| m.keys().all(|k| names.contains(&k.as_str())))
}

fn matches_echo(v: &Value, server: &str, inner: &str) -> bool {
    v.get("serverId").is_none_or(|s| s == server) && v.get("requestId").is_none_or(|i| i == inner)
}

fn read_inventory(body: &Value) -> bool {
    let Some([tool]) = body["tools"].as_array().map(Vec::as_slice) else {
        return false;
    };
    tool["name"] == "read"
        && only(tool, &["name", "description", "inputSchema"])
        && tool["inputSchema"]
            == json!({"type":"object","properties":{"path":{"type":"string"}},
            "required":["path"],"additionalProperties":false})
}

fn dismiss(ticket: &str) -> Action {
    Action::Host(json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":ticket}}))
}
