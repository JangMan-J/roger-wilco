//! ACP request cancellation crosses the synthesis boundary only for a pending host request.
use super::{Out, Pending, Synth, error, id_key, notification};
use agent_client_protocol::{
    v1,
    v2::schema::{self, CancelRequestNotification, RequestId},
};
use serde_json::{Value, json};

pub(super) const CANCEL_REQUEST: &str = schema::PROTOCOL_LEVEL_METHOD_NAMES.cancel_request;

#[derive(Debug)]
pub(super) struct NativePrompt {
    pub(super) id: String,
    pub(super) cancel_sent: bool,
}

impl NativePrompt {
    pub(super) fn new(id: String) -> Self {
        Self {
            id,
            cancel_sent: false,
        }
    }

    fn cancel(&mut self, cancel: CancelRequestNotification) -> Vec<Out> {
        if std::mem::replace(&mut self.cancel_sent, true) {
            return Vec::new();
        }
        let native = v1::schema::CancelRequestNotification::new(self.id.clone()).meta(cancel.meta);
        vec![Out::Agent(notification(CANCEL_REQUEST, json!(native)))]
    }
}

impl Synth {
    pub(super) fn cancel_request(&mut self, params: Value, message: Value) -> Vec<Out> {
        let Ok(cancel) = serde_json::from_value::<CancelRequestNotification>(params) else {
            return Vec::new();
        };
        let target = &cancel.request_id;
        for session in self.sessions.values_mut() {
            if let Some(work) = session.work.as_mut() {
                if let Some(steer) = &mut work.steering
                    && steer
                        .pending
                        .as_ref()
                        .is_some_and(|p| p.client_ids.contains(target))
                    && self.prompts.contains_key(&steer.native.id)
                {
                    return steer.native.cancel(cancel);
                }
                // Insertion empties client_ids. A late RPC cancel must not stop that work.
                if work.sub.client_ids.contains(target)
                    && let Some(native) = &mut work.native
                    && self.prompts.contains_key(&native.id)
                {
                    return native.cancel(cancel);
                }
            }
            if let Some(at) = session
                .held
                .iter()
                .position(|p| p.client_ids.contains(target))
            {
                // No native work exists yet; retries of this submission share its outcome.
                return session
                    .held
                    .remove(at)
                    .expect("position is in range")
                    .client_ids
                    .into_iter()
                    .map(|id| Out::Client(error(json!(id), -32800, "Request cancelled")))
                    .collect();
            }
        }
        let pending = self.pending.get(&id_key(&json!(target)));
        if let Some(pending) = pending
            && !matches!(
                pending,
                Pending::VendorQuota | Pending::VendorUsage { .. } | Pending::VendorForkLoad { .. }
            )
            && !matches!(target, RequestId::Str(id) if self.prompts.contains_key(id))
        {
            // This pending non-prompt request crossed the boundary with its original ID.
            vec![Out::Agent(message)]
        } else {
            Vec::new()
        }
    }
}
