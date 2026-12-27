//! Coalesce retries before looking up committed receipts. Only one ordinary
//! admission is in flight per session; steering targets the running request.
use super::{
    Bridge, Out, Pending, STEERING, Session, Work, command, compact_instructions, error, result,
    setup, update,
};
use serde_json::{Value, json};

pub(super) struct Submission {
    ids: Vec<Value>,
    cancelled: Vec<Value>,
    pub content: Value,
    pub retry: Option<String>,
}

impl Submission {
    pub(super) fn internal(&self) -> bool {
        self.ids.is_empty()
    }

    pub(super) fn mark_cancelled(&mut self, target: &Value) -> Option<bool> {
        if !self.ids.contains(target) {
            return None;
        }
        if !self.cancelled.contains(target) {
            self.cancelled.push(target.clone());
        }
        Some(self.cancelled.len() >= self.ids.len())
    }

    pub(super) fn reject(self, code: i64, message: &str) -> Vec<Out> {
        self.ids
            .into_iter()
            .map(|id| error(id, code, message))
            .collect()
    }

    pub(super) fn refuse(self, e: &Value) -> Vec<Out> {
        self.ids
            .into_iter()
            .map(|id| Out::Client(json!({"jsonrpc":"2.0","id":id,"error":e})))
            .collect()
    }

    pub(super) fn inserted(self, sid: &str, s: &mut Session, key: &str) -> Vec<Out> {
        if let Some(k) = self.retry {
            s.receipts.settle(&k, Some(key));
        }
        let mut out: Vec<_> = self
            .ids
            .into_iter()
            .map(|id| result(id, crate::acp::receipt(key)))
            .collect();
        out.push(update(sid, crate::acp::user(key, self.content)));
        out
    }
}

impl Session {
    pub(super) fn drop_held(&mut self) -> Vec<Out> {
        self.held
            .drain(..)
            .flat_map(|(p, _)| p.reject(-32800, "Request cancelled"))
            .collect()
    }

    pub(super) fn withdraw_held(&mut self, target: &Value) -> Option<Vec<Out>> {
        if target.is_null() {
            return None;
        }
        for idx in 0..self.held.len() {
            if self.held[idx].0.internal() {
                continue;
            }
            if let Some(all_cancelled) = self.held[idx].0.mark_cancelled(target) {
                if all_cancelled {
                    let (sub, _) = self.held.remove(idx).expect("checked index");
                    return Some(sub.reject(-32800, "Request cancelled"));
                }
                return Some(vec![]);
            }
        }
        None
    }
}

impl Bridge {
    pub(super) fn prompt(&mut self, sid: &str, id: Value, p: &Value) -> Vec<Out> {
        let input = match setup::input(&p["prompt"]) {
            Ok(input) => input,
            Err(why) => return vec![error(id, -32602, why)],
        };
        let s = self.sessions.get_mut(sid).expect("checked session");
        let retry = match p.get("idempotencyKey") {
            None | Some(Value::Null) => None,
            Some(Value::String(k))
                if agent_client_protocol::v2::schema::IdempotencyKey::new(k.as_str()).is_ok() =>
            {
                let admitting = self.calls.values_mut().filter_map(|(_, step)| match step {
                    Pending::Prompt(owner, sub) | Pending::Steer(owner, sub, _) if owner == sid => {
                        Some(sub)
                    }
                    _ => None,
                });
                if let Some(sub) = admitting
                    .chain(s.held.iter_mut().map(|(sub, _)| sub))
                    .find(|sub| sub.retry.as_ref() == Some(k))
                {
                    sub.ids.push(id);
                    return vec![];
                }
                if s.receipts.open(sid, !self.ephemeral).is_err() {
                    return vec![error(id, -32603, "Cannot open session receipts")];
                }
                match s.receipts.lookup(k) {
                    Ok(Some(prior)) => return vec![result(id, crate::acp::receipt(prior))],
                    Err(msg) => return vec![error(id, -32603, msg)],
                    Ok(None) => Some(k.clone()),
                }
            }
            _ => return vec![error(id, -32602, "Invalid idempotencyKey")],
        };
        let sub = Submission {
            ids: if id.is_null() { vec![] } else { vec![id] },
            cancelled: vec![],
            content: p["prompt"].clone(),
            retry,
        };
        if let Some(marker) = p["_meta"][STEERING].as_str() {
            let Some(active) = s.work.active_id().map(str::to_owned) else {
                return sub.reject(-32000, "No active request to steer");
            };
            if s.message_id.as_deref() != Some(marker) {
                return sub.reject(-32000, "Steering target does not match the running request");
            }
            let key = command();
            if let Some(k) = &sub.retry
                && s.receipts.reserve(k, &key).is_err()
            {
                return sub.reject(-32603, "Cannot reserve session receipt");
            }
            return self.send(
                Value::Null,
                Pending::Steer(sid.into(), sub, active.clone()),
                // vocab-allow: MSP method name
                "turn/steer",
                json!({"sessionId":sid,"commandId":key,"expectedTurnId":active,"input":input}),
            );
        }
        s.held.push_back((sub, input));
        self.next_prompt(sid)
    }

    pub(super) fn next_prompt(&mut self, sid: &str) -> Vec<Out> {
        let Some(s) = self.sessions.get_mut(sid) else {
            return vec![];
        };
        if !matches!(s.work, Work::Ready)
            || s.updates.has_active_compaction()
            || s.held.is_empty()
            || self
                .calls
                .values()
                .any(|(_, step)| matches!(step, Pending::Close(owner) if owner == sid))
        {
            return vec![];
        }
        let mut out = vec![];
        while let Some((sub, input)) = s.held.pop_front() {
            let key = command();
            if let Some(k) = &sub.retry
                && s.receipts.reserve(k, &key).is_err()
            {
                out.extend(sub.reject(-32603, "Cannot reserve session receipt"));
                continue;
            }
            s.work = Work::Starting {
                cancel: false,
                early: vec![],
            };
            let mut params = json!({"sessionId":sid,"commandId":key});
            let method =
                if let Some(instructions) = compact_instructions(&sub.content, self.experimental) {
                    if let Some(instructions) = instructions {
                        params["instructions"] = json!(instructions);
                    }
                    "session/compact"
                } else {
                    params["input"] = Value::Array(input);
                    if let Some(roots) = s.pending_roots.clone() {
                        params["workspaceRoots"] = Value::Array(roots);
                    }
                    // vocab-allow: MSP method name
                    "turn/start"
                };
            out.extend(self.send(
                Value::Null,
                Pending::Prompt(sid.into(), sub),
                method,
                params,
            ));
            break;
        }
        out
    }
}
