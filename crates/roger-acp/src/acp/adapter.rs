//! SDK transport for adapters whose other end speaks a native protocol.
//! The native stream keeps its own framing, error semantics and lifetime.
use super::*;
use agent_client_protocol::ConnectTo;
use std::io;

pub(crate) struct Adapter(Channel);

impl Adapter {
    pub(crate) async fn serve<F: Future<Output = io::Result<()>>>(
        start: impl FnOnce(Self) -> F,
    ) -> io::Result<()> {
        let (host, driver) = crate::stdio().into_channel_and_future();
        crate::drive_endpoint(
            driver,
            run_adapter(host, |peer| async move {
                start(Self(peer)).await.map_err(crate::acp_error)
            }),
        )
        .await
        .map_err(io::Error::other)
    }

    pub(crate) async fn next(&mut self) -> io::Result<Option<Value>> {
        match self.0.rx.next().await {
            Some(Single(message)) => Ok(Some(json!(message))),
            Some(_) => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Invalid ACP frame",
            )),
            None => Ok(None),
        }
    }

    pub(crate) fn emit(&self, value: Value) -> io::Result<()> {
        send(&self.0, serde_json::from_value::<Message>(value)?).map_err(io::Error::other)
    }
}

pub(crate) fn result(id: Value, body: Value) -> Value {
    json!(Message::response(raw_id(id), Ok(body)))
}

fn raw_id(id: Value) -> Id {
    serde_json::from_value(id).unwrap_or(Id::Null)
}

pub(crate) fn error(id: Value, code: i64, message: &str) -> Value {
    json!(Message::Response(failure(
        raw_id(id),
        Failure::new(code as i32, message)
    )))
}

pub(crate) fn missing(id: Value, sid: &str, message: &str) -> Value {
    let mut err = Failure::session_not_found(sid.to_owned());
    message.clone_into(&mut err.message);
    json!(Message::Response(failure(raw_id(id), err)))
}

pub(crate) fn request(id: Value, method: &str, params: Value) -> Value {
    json!(
        Message::request(method.to_owned(), params, raw_id(id))
            .expect("structured request parameters")
    )
}

pub(crate) fn notification(method: &str, params: Value) -> Value {
    json!(
        Message::notification(method.to_owned(), params)
            .expect("structured notification parameters")
    )
}

pub(crate) fn update(session: &str, update: Value) -> Value {
    let params = match serde_json::from_value::<SessionUpdate>(update.clone()) {
        Ok(body) => {
            let mut typed = json!(UpdateSessionNotification::new(session.to_owned(), body));
            typed["update"] = super::encode(&typed["update"], update);
            typed
        }
        // Old dialects may use names that now have a different typed payload.
        Err(_) => json!({"sessionId":session,"update":update}),
    };
    notification(CLIENT_METHOD_NAMES.session_update, params)
}

pub(crate) fn cancel(id: impl Into<RequestId>) -> Value {
    notification(
        PROTOCOL_LEVEL_METHOD_NAMES.cancel_request,
        json!(CancelRequestNotification::new(id)),
    )
}

pub(crate) fn replay_complete() -> Value {
    json!(SessionUpdate::ReplayComplete(ReplayComplete::new()))
}

pub(crate) fn user(message: &str, content: Value) -> Value {
    // Retain the host's original blocks, including unrecognized extensions.
    let mut echo = json!(SessionUpdate::UserMessage(UserMessage::new(
        message.to_owned()
    )));
    echo["content"] = content;
    echo
}

pub(crate) fn receipt(message: &str) -> Value {
    json!(PromptResponse::new(message.to_owned()))
}
