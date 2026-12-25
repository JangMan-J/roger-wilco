//! `roger acpx proxy`: a standalone ACPv2 proxy on stdio, for a conductor's
//! chain. It has no donor. The successor is reached through `proxy/successor`.
use agent_client_protocol::{
    Agent, ByteStreams, Conductor, ConnectTo, ConnectionTo, Dispatch, Error, HandleDispatchFrom,
    Handled, Proxy, v2::schema::PROXY_METHOD_NAMES,
};

#[derive(Default)]
struct Handshake {
    initializing: bool,
    initialized: bool,
    locked: bool,
}

#[derive(Clone, Default)]
struct Lifecycle(std::sync::Arc<std::sync::Mutex<Handshake>>);

impl HandleDispatchFrom<Conductor> for Lifecycle {
    async fn handle_dispatch_from(
        &mut self,
        message: Dispatch,
        cx: ConnectionTo<Conductor>,
    ) -> Result<Handled<Dispatch>, Error> {
        match message {
            Dispatch::Request(mut request, responder)
                if request.method() == PROXY_METHOD_NAMES.proxy_initialize =>
            {
                {
                    let mut state = self.0.lock().expect("proxy lifecycle mutex");
                    if state.initializing || state.locked {
                        responder.respond_with_error(Error::invalid_request())?;
                        return Ok(Handled::Yes);
                    }
                    state.initializing = true;
                }
                request.method = "initialize".into();
                let shared = self.0.clone();
                cx.prepare_request_to(Agent, request)
                    .forwarded_from(&responder)
                    .on_receiving_result(async move |result| {
                        {
                            let mut state = shared.lock().expect("proxy lifecycle mutex");
                            state.initializing = false;
                            if result.is_ok() {
                                state.initialized = true;
                            }
                        }
                        responder.respond_with_result(result)
                    })?;
                Ok(Handled::Yes)
            }
            Dispatch::Request(request, responder) => {
                let predecessor = request.method() != PROXY_METHOD_NAMES.proxy_successor;
                {
                    let mut state = self.0.lock().expect("proxy lifecycle mutex");
                    if !state.initialized || state.initializing {
                        responder.respond_with_error(Error::invalid_request())?;
                        return Ok(Handled::Yes);
                    }
                    if predecessor {
                        state.locked = true;
                    }
                }
                Ok(Handled::No {
                    message: Dispatch::Request(request, responder),
                    retry: false,
                })
            }
            Dispatch::Notification(note) => {
                let allowed = {
                    let state = self.0.lock().expect("proxy lifecycle mutex");
                    state.initialized || (state.initializing && note.method() == "$/cancel_request")
                };
                if !allowed {
                    return Ok(Handled::Yes);
                }
                Ok(Handled::No {
                    message: Dispatch::Notification(note),
                    retry: false,
                })
            }
            other => Ok(Handled::No {
                message: other,
                retry: false,
            }),
        }
    }

    fn describe_chain(&self) -> impl std::fmt::Debug {
        "ProxyLifecycle"
    }
}

pub(crate) async fn run(args: &[String]) -> Result<(), String> {
    if !args.is_empty() {
        return Err("Expected proxy without arguments".into());
    }
    // The SDK's default forwarding carries `proxy/initialize` and both forms of
    // `proxy/successor`, keeping request IDs and `$/cancel_request` per hop.
    Proxy
        .protocol_router()
        .with_v2(Proxy.v2().name("roger").with_handler(Lifecycle::default()))
        .connect_to(ByteStreams::new(
            blocking::Unblock::new(std::io::stdout()),
            blocking::Unblock::new(std::io::stdin()),
        ))
        .await
        .map_err(|e| e.to_string())
}
