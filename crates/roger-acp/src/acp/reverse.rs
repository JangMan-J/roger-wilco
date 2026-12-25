//! Agent-initiated calls, separate from host request IDs. An inner MCP
//! operation and a URL interaction also have their own, longer-lived IDs.
use super::*;

enum PendingCall {
    Typed(AgentRequest),
    LegacyPermission,
    Extension,
}

#[derive(Default)]
pub(super) struct Reverse {
    pending: HashMap<Id, PendingCall>,
    cancelled: HashSet<Id>,
    urls: HashSet<ElicitationId>,
}

impl Reverse {
    pub(super) fn accepts(&self, note: &MessageMcpNotification) -> bool {
        self.pending.iter().any(|(id, request)| {
            !self.cancelled.contains(id)
                && matches!(
                    request,
                    PendingCall::Typed(AgentRequest::MessageMcpRequest(m))
                        if note.server_id == m.server_id && note.request_id == m.request_id
                )
        })
    }

    pub(super) fn request(
        &mut self,
        host: &Channel,
        peer: &Channel,
        mut raw: Request,
        calls: &HashMap<Id, Call>,
        work: &mut work::Work,
    ) -> Result<(), Error> {
        let method = raw.method.as_ref();
        if !valid(&raw.id) || self.pending.contains_key(&raw.id) || proxy(method) {
            return reject(peer, raw.id, Failure::invalid_request());
        }
        let input = params(&raw.params);
        let typed = match AgentRequest::from_method_and_params(method, &input) {
            Ok(typed) => {
                match &typed {
                    AgentRequest::CreateElicitationRequest(ask) => {
                        if let ElicitationScope::Request(scope) = ask.scope()
                            && !calls.contains_key(&Id::from(scope.request_id.clone()))
                        {
                            return reject(peer, raw.id, Failure::invalid_params());
                        }
                        if let ElicitationMode::Url(url) = &ask.mode
                            && !self.urls.insert(url.elicitation_id.clone())
                        {
                            return reject(peer, raw.id, Failure::invalid_params());
                        }
                    }
                    AgentRequest::MessageMcpRequest(call)
                        if self.pending.values().any(|other| {
                            matches!(
                                other,
                                PendingCall::Typed(AgentRequest::MessageMcpRequest(m))
                                    if call.server_id == m.server_id
                                        && call.request_id == m.request_id
                            )
                        }) =>
                    {
                        return reject(peer, raw.id, Failure::invalid_request());
                    }
                    _ => {}
                }
                work.agent_request(&typed);
                raw.method = typed.method().into();
                if raw.params.is_some() {
                    raw.params = Params::from_value(encode(&typed, input))?;
                }
                PendingCall::Typed(typed)
            }
            Err(_)
                if ClientRequest::supports_method(method)
                    || AgentNotification::supports_method(method)
                    || ClientNotification::supports_method(method) =>
            {
                return reject(peer, raw.id, Failure::invalid_request());
            }
            Err(_)
                if method == CLIENT_METHOD_NAMES.session_request_permission
                    && input.get("options").is_some_and(Value::is_array) =>
            {
                PendingCall::LegacyPermission
            }
            Err(_) if AgentRequest::supports_method(method) => {
                return reject(peer, raw.id, Failure::invalid_params());
            }
            // Private RPC extension methods.
            Err(_) => PendingCall::Extension,
        };
        self.pending.insert(raw.id.clone(), typed);
        send(host, raw)
    }

    pub(super) fn cancel(&mut self, input: Value) -> bool {
        let Ok(cancel) = serde_json::from_value::<CancelRequestNotification>(input) else {
            return false;
        };
        let id = Id::from(cancel.request_id);
        self.pending.contains_key(&id) && self.cancelled.insert(id)
    }

    pub(super) fn event(&mut self, note: &AgentNotification) -> bool {
        match note {
            AgentNotification::CompleteElicitationNotification(done) => {
                self.urls.remove(&done.elicitation_id)
            }
            _ => true,
        }
    }

    pub(super) fn answer(&mut self, peer: &Channel, mut reply: Reply) -> Result<(), Error> {
        let Some(call) = self.pending.remove(reply.id()) else {
            return Ok(());
        };
        let withdrawn = self.cancelled.remove(reply.id());
        let call = match call {
            PendingCall::Extension => return send(peer, reply),
            PendingCall::LegacyPermission => {
                if withdrawn && let Reply::Result { result, .. } = &mut reply {
                    *result = permission(None);
                }
                return send(peer, reply);
            }
            PendingCall::Typed(call) => call,
        };
        let answer = match &reply {
            Reply::Result { result, .. } => {
                ClientResponse::from_method_and_result(call.method(), result.clone()).ok()
            }
            Reply::Error { .. } => None,
        };
        if let AgentRequest::CreateElicitationRequest(ask) = &call
            && let ElicitationMode::Url(url) = &ask.mode
            && (withdrawn
                || !matches!(
                    &answer,
                    Some(ClientResponse::CreateElicitationResponse(a))
                        if matches!(a.action, ElicitationAction::Accept(_))
                ))
        {
            self.urls.remove(&url.elicitation_id);
        }
        if let Reply::Result { id, result } = &mut reply {
            *result = match (&call, answer) {
                (
                    AgentRequest::RequestPermissionRequest(offer),
                    Some(ClientResponse::RequestPermissionResponse(a)),
                ) if !withdrawn
                    && matches!(
                        &a.outcome,
                        RequestPermissionOutcome::Selected(selected)
                            if offer
                                .options
                                .iter()
                                .filter(|o| o.option_id == selected.option_id)
                                .count()
                                == 1
                    ) =>
                {
                    encode(&a, result.take())
                }
                (AgentRequest::RequestPermissionRequest(_), _) => permission(None),
                (AgentRequest::CreateElicitationRequest(_), _) if withdrawn => cancelled(),
                (_, Some(answer)) => encode(&answer, result.take()),
                (AgentRequest::ExtMethodRequest(_), None) => result.take(),
                _ => return reject(peer, id.clone(), Failure::invalid_params()),
            };
        }
        send(peer, reply)
    }
}

pub(crate) fn permission(option: Option<&str>) -> Value {
    let outcome = match option {
        Some(id) => {
            RequestPermissionOutcome::Selected(SelectedPermissionOutcome::new(id.to_owned()))
        }
        None => RequestPermissionOutcome::Cancelled(CancelledPermissionOutcome::new()),
    };
    json!(RequestPermissionResponse::new(outcome))
}

pub(crate) fn cancelled() -> Value {
    json!(CreateElicitationResponse::new(ElicitationAction::Cancel))
}
