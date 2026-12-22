//! Cancellation of running tool calls.
//!
//! A host task command acknowledgement proves admission, not that the item
//! stopped. A cancellation succeeds for the client only when a later item
//! revision reports the selected item as `cancelled` after the stop command
//! was acknowledged; every other path answers `-32800`.
use super::{Out, command, error, host, result, updates::eligible};
use serde_json::{Value, json};
use std::collections::HashMap;

#[cfg(test)]
mod tests;

/// A task's identity: the session id and the exact item id sent to ACP.
type Task = (String, String);

/// Cancel book for one bridge.
#[derive(Default)]
pub(super) struct Cancels {
    // Keys are the session and the exact item id sent to ACP. The provider's
    // call id is a separate namespace, not an alternate lookup key.
    /// Live cancellable items, by whether they are already backgrounded.
    live: HashMap<Task, bool>,
    /// Cancellations awaiting a host acknowledgement or a settled item.
    pending: HashMap<Task, Pending>,
}

/// One cancellation in flight.
struct Pending {
    /// The client request id to answer.
    client: Value,
    /// Command id of the host command in flight.
    rpc: String,
    stage: Stage,
    /// Whether a settled item reported `cancelled`.
    cancelled: bool,
}

/// How far a cancellation has progressed.
#[derive(PartialEq)]
enum Stage {
    /// The item is in the foreground; `task/background` is in flight.
    Background,
    /// `task/stop` is in flight.
    Stop,
    /// `task/stop` was acknowledged; waiting for the item to settle.
    Admitted,
}

impl Pending {
    /// The host command for the current stage. Rewrites `rpc` on each send.
    fn send(&mut self, task: &Task) -> Out {
        self.rpc = command();
        let method = if self.stage == Stage::Background {
            "task/background"
        } else {
            "task/stop"
        };
        host(
            method,
            json!({"sessionId":task.0,"taskId":task.1,"commandId":self.rpc}),
        )
    }
}

impl Cancels {
    /// Client `tool_call/cancel`: start cancelling a live item. A foreground
    /// item is backgrounded first; a backgrounded one is stopped directly.
    pub(super) fn request(&mut self, id: Value, p: &Value) -> Vec<Out> {
        let (Some(sid), Some(item)) = (p["sessionId"].as_str(), p["toolCallId"].as_str()) else {
            return vec![error(id, -32602, "Missing session or tool call id")];
        };
        let task = (sid.to_owned(), item.to_owned());
        let Some(&background) = self.live.get(&task) else {
            return vec![error(id, -32602, "No live cancellable tool call")];
        };
        if self.pending.contains_key(&task) {
            return vec![error(id, -32602, "Cancellation already pending")];
        }
        let stage = if background {
            Stage::Stop
        } else {
            Stage::Background
        };
        let mut pending = Pending {
            client: id,
            rpc: String::new(),
            stage,
            cancelled: false,
        };
        let out = pending.send(&task);
        self.pending.insert(task, pending);
        vec![out]
    }

    /// Track one accepted item revision. An eligible revision marks the item
    /// live; a settled one either settles a pending cancellation or drops the
    /// item from the live set.
    // Called only for fresh item revisions accepted by the update translator.
    pub(super) fn observe(&mut self, p: &Value) -> Vec<Out> {
        let item = &p["item"];
        if item["kind"] != "toolCall" {
            return vec![];
        }
        let (Some(sid), Some(id)) = (p["sessionId"].as_str(), item["itemId"].as_str()) else {
            return vec![];
        };
        let task = (sid.to_owned(), id.to_owned());
        if eligible(item) {
            self.live.insert(task, item["background"] == true);
            return vec![];
        }
        self.live.remove(&task);
        // A revision that is no longer eligible but still in progress has
        // not settled, so a pending cancellation keeps waiting.
        if item["status"] == "inProgress" {
            return vec![];
        }
        let Some(pending) = self.pending.get_mut(&task) else {
            return vec![];
        };
        if item["status"] != "cancelled" || pending.stage == Stage::Background {
            return self.fail(&task, "Tool settled before stop confirmation");
        }
        pending.cancelled = true;
        self.finish(&task)
    }

    /// A host reply to the command in flight. `None` when the frame answers
    /// no pending cancellation at the stop or background stage.
    pub(super) fn reply(&mut self, id: &str, frame: &Value) -> Option<Vec<Out>> {
        let (task, pending) = self
            .pending
            .iter_mut()
            .find(|(_, p)| p.rpc == id && p.stage != Stage::Admitted)?;
        let task = task.clone();
        let ack = &frame["result"];
        // The acknowledgement must echo our command id, name the task and be
        // accepted; anything else fails the cancellation.
        if frame.get("error").is_some()
            || ack["commandId"] != id
            || ack["taskId"] != task.1
            || ack["status"] != "accepted"
        {
            return Some(self.fail(
                &task,
                "Task command not confirmed; tool may still be running",
            ));
        }
        // A backgrounded item now needs the stop; a stopped one waits for
        // the item to settle as cancelled.
        if pending.stage == Stage::Background {
            pending.stage = Stage::Stop;
            self.live.insert(task.clone(), true);
            return Some(vec![pending.send(&task)]);
        }
        pending.stage = Stage::Admitted;
        Some(self.finish(&task))
    }

    /// Answer the client once the item has settled cancelled after the stop
    /// was acknowledged; until then the cancellation stays pending.
    fn finish(&mut self, key: &Task) -> Vec<Out> {
        let settled = self
            .pending
            .get(key)
            .is_some_and(|p| p.cancelled && p.stage == Stage::Admitted);
        if !settled {
            return vec![];
        }
        let pending = self.pending.remove(key).expect("checked above");
        vec![result(pending.client, json!({}))]
    }

    /// Drop a pending cancellation and answer the client with `-32800`.
    fn fail(&mut self, key: &Task, message: &str) -> Vec<Out> {
        self.pending
            .remove(key)
            .map(|p| vec![error(p.client, -32800, message)])
            .unwrap_or_default()
    }

    /// A client request timed out: fail the cancellation it belongs to.
    pub(super) fn expire(&mut self, id: &Value) -> Vec<Out> {
        let key = self
            .pending
            .iter()
            .find(|(_, p)| p.client == *id)
            .map(|(k, _)| k.clone());
        key.map(|k| self.fail(&k, "Timed out; tool may still be running"))
            .unwrap_or_default()
    }

    /// A session stopped: drop its live items and fail its pending
    /// cancellations.
    pub(super) fn clear(&mut self, sid: &str) -> Vec<Out> {
        self.live.retain(|(s, _), _| s != sid);
        let mut out = vec![];
        self.pending.retain(|(s, _), p| {
            if s != sid {
                return true;
            }
            out.push(error(
                p.client.clone(),
                -32800,
                "Session stopped before cancellation was confirmed",
            ));
            false
        });
        out
    }
}
