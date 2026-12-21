//! Private wire selection and reverse correlation for one managed binding.
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::{Arc, Mutex};

#[derive(Clone, Debug)]
pub(crate) struct Occurrence {
    pub native: Value,
    pub method: String,
    pub origin: Option<Value>,
    inner_id: Option<String>,
    pub unique_inner: bool,
}

#[derive(Default)]
struct State {
    native_v2: bool,
    active: Option<Value>,
    pending: HashMap<Value, Occurrence>,
}

#[derive(Clone, Default)]
pub(crate) struct ManagedLink {
    pub read: bool,
    pub history_root: Option<std::path::PathBuf>,
    inner: Arc<Mutex<State>>,
}

impl ManagedLink {
    pub fn new(read: bool) -> Self {
        Self {
            read,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(crate) fn test_synth(&self) -> super::Synth {
        super::Synth {
            managed: Some(self.clone()),
            ..super::Synth::default()
        }
    }

    pub fn set_native_v2(&self, native: bool) {
        self.inner.lock().unwrap().native_v2 = native;
    }

    pub fn native_v2(&self) -> bool {
        self.inner.lock().unwrap().native_v2
    }

    pub fn active(&self) -> Option<Value> {
        self.inner.lock().unwrap().active.clone()
    }

    pub(super) fn activate(&self, origin: Option<Value>) {
        self.inner.lock().unwrap().active = origin;
    }

    pub(super) fn issue(
        &self,
        alias: Value,
        native: Value,
        method: &str,
        origin: Option<Value>,
        params: &Value,
    ) -> std::io::Result<()> {
        let mut s = self.inner.lock().unwrap();
        if s.pending.len() >= 128 || s.pending.values().any(|p| p.native == native) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "ambiguous or excessive managed reverse requests",
            ));
        }
        let inner_id = if method == "mcp/message" {
            params["requestId"].as_str().map(String::from)
        } else {
            None
        };
        let unique_inner =
            inner_id.is_none() || !s.pending.values().any(|p| p.inner_id == inner_id);
        s.pending.insert(
            alias,
            Occurrence {
                native,
                method: method.into(),
                inner_id,
                unique_inner,
                origin,
            },
        );
        Ok(())
    }

    pub fn lookup(&self, alias: &Value) -> Option<Occurrence> {
        self.inner.lock().unwrap().pending.get(alias).cloned()
    }

    pub(super) fn find(&self, native: &Value) -> Option<Value> {
        self.inner
            .lock()
            .unwrap()
            .pending
            .iter()
            .find(|(_, p)| &p.native == native)
            .map(|(id, _)| id.clone())
    }

    pub(super) fn take(&self, alias: &Value) -> Option<Occurrence> {
        self.inner.lock().unwrap().pending.remove(alias)
    }

    /// Only for the owner's nonblocking socket write. Withdrawal consumes
    /// the same entry, so no queued ask can be sent after local settlement.
    pub fn send_if_pending(&self, alias: &Value, send: impl FnOnce() -> bool) -> bool {
        let s = self.inner.lock().unwrap();
        !s.pending.contains_key(alias) || send()
    }

    pub fn outstanding(&self) -> usize {
        self.inner.lock().unwrap().pending.len()
    }
}

pub(crate) fn cancelled(id: Value, method: &str) -> Value {
    match method {
        "session/request_permission" => {
            super::result(id, json!({"outcome":{"outcome":"cancelled"}}))
        }
        "elicitation/create" => super::result(id, json!({"action":"cancel"})),
        _ => super::error(id, -32800, "Managed callback cancelled"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::synthesis::{Out, request, result};

    #[test]
    fn queued_alias_cannot_answer_recycled_native_id() {
        let link = ManagedLink::new(true);
        let mut synth = link.test_synth();
        let ask = request(
            json!(41),
            "session/request_permission",
            json!({"sessionId":"s","options":[]}),
        );
        synth.on_agent(ask.clone());
        let a = link.find(&json!(41)).unwrap();
        let first = synth.withdraw("s", true);
        assert!(first.contains(&Out::Agent(cancelled(
            json!(41),
            "session/request_permission"
        ))));
        synth.on_agent(ask);
        let b = link.find(&json!(41)).unwrap();
        assert_ne!(a, b);
        assert!(link.send_if_pending(&a, || panic!("retired ask sent")));
        let payload = json!({"outcome":{"outcome":"selected","optionId":"reject-only"}});
        assert!(synth.on_client(result(a, payload.clone())).is_empty());
        assert_eq!(link.find(&json!(41)), Some(b.clone()));
        assert_eq!(
            synth.on_client(result(b, payload.clone())),
            vec![Out::Agent(result(json!(41), payload))]
        );
        assert_eq!(link.outstanding(), 0);
    }
}
