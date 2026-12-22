//! A task command ack proves admission, not that the item stopped.
use super::{Out, command, error, host, result, updates::eligible};
use serde_json::{Value, json};
use std::collections::HashMap;

#[cfg(test)]
mod tests;

type Task = (String, String);

#[derive(Default)]
pub(super) struct Cancels {
    // Keys are the session and the exact item id sent to ACP. The provider's
    // call id is a separate namespace, not an alternate lookup key.
    live: HashMap<Task, bool>,
    pending: HashMap<Task, Pending>,
}

struct Pending {
    client: Value,
    rpc: String,
    stage: Stage,
    cancelled: bool,
}
#[derive(PartialEq)]
enum Stage {
    Background,
    Stop,
    Admitted,
}

impl Pending {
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

    pub(super) fn reply(&mut self, id: &str, frame: &Value) -> Option<Vec<Out>> {
        let (task, pending) = self
            .pending
            .iter_mut()
            .find(|(_, p)| p.rpc == id && p.stage != Stage::Admitted)?;
        let task = task.clone();
        let ack = &frame["result"];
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
        if pending.stage == Stage::Background {
            pending.stage = Stage::Stop;
            self.live.insert(task.clone(), true);
            return Some(vec![pending.send(&task)]);
        }
        pending.stage = Stage::Admitted;
        Some(self.finish(&task))
    }

    fn finish(&mut self, key: &Task) -> Vec<Out> {
        if self
            .pending
            .get(key)
            .is_some_and(|p| p.cancelled && p.stage == Stage::Admitted)
        {
            let pending = self.pending.remove(key).unwrap();
            return vec![result(pending.client, json!({}))];
        }
        vec![]
    }

    fn fail(&mut self, key: &Task, message: &str) -> Vec<Out> {
        self.pending
            .remove(key)
            .map(|p| vec![error(p.client, -32800, message)])
            .unwrap_or_default()
    }

    pub(super) fn expire(&mut self, id: &Value) -> Vec<Out> {
        let key = self
            .pending
            .iter()
            .find(|(_, p)| p.client == *id)
            .map(|(k, _)| k.clone());
        key.map(|k| self.fail(&k, "Timed out; tool may still be running"))
            .unwrap_or_default()
    }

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
