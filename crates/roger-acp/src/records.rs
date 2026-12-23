//! Ordinary local open: commit session events at the host and donor boundaries.
//! A delivery is intent, not confirmation that the other side acted.
use crate::{
    Channel, ConnectTo, Error, RawJsonRpcMessage as Message, RawJsonRpcParams::Object,
    RawJsonRpcResponse as Reply, TransportFrame, acp_error, drive_endpoint, state, stdio,
};
use agent_client_protocol::ConnectionDriver;
use futures::StreamExt;
use redb::{ReadableTable, TableDefinition};
use roger::local::LocalClient;
use serde::Serialize;
use std::{io, sync::Arc};

const EVENTS: TableDefinition<u64, &[u8]> = TableDefinition::new("ACP_RECORDS_V1");

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
pub(super) enum Direction {
    FromHost,
    ToDonor,
    FromDonor,
    ToHost,
}

// Look at the ACP envelope only. Keep the whole selected message, including
// tool output and donor fields. Session setup *requests* can carry credentials.
fn session_event(frame: &TransportFrame) -> bool {
    let TransportFrame::Single(message) = frame else {
        return false;
    };
    match message {
        Message::Request(req) => matches!(
            req.method.as_ref(),
            "session/prompt"
                | "session/cancel"
                | "session/set_title"
                | "session/set_model"
                | "session/set_config_option"
        ),
        Message::Notification(note) => match note.method.as_ref() {
            "session/cancel" => true,
            "session/update" => {
                let Some(Object(params)) = &note.params else {
                    return false;
                };
                let Some(update) = params.get("update") else {
                    return false;
                };
                match update["sessionUpdate"].as_str() {
                    Some(
                        "tool_call"
                        | "tool_call_update"
                        | "tool_call_content_chunk"
                        | "terminal_update"
                        | "agent_message"
                        | "agent_message_chunk"
                        | "agent_thought"
                        | "agent_thought_chunk"
                        | "user_message"
                        | "user_message_chunk"
                        | "config_option_update"
                        | "compaction_update"
                        | "compaction_summary_chunk",
                    ) => true,
                    Some("state_update") => {
                        matches!(update["stopReason"].as_str(), Some("cancelled" | "error"))
                    }
                    Some("session_info_update") => update.get("title").is_some(),
                    _ => false,
                }
            }
            _ => false,
        },
        Message::Response(Reply::Error { .. }) => true,
        Message::Response(Reply::Result { result, .. }) => [
            "messageId",
            "sessionId",
            "configOptions",
            "title",
            "stopReason",
        ]
        .iter()
        .any(|key| result.get(*key).is_some()),
    }
}

#[derive(Clone)]
pub(super) struct Records {
    client: Arc<LocalClient>,
    donor: Arc<str>,
    model: Arc<str>,
}

impl std::fmt::Debug for Records {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Records")
            .field("donor", &self.donor)
            .finish_non_exhaustive()
    }
}

impl Records {
    pub fn open(donor: &str, model: &str) -> io::Result<Self> {
        let root = state::state_dir()
            .map_err(io::Error::other)?
            .join("records");
        let _root = state::private_directory(&root)?;
        let dir = root.join(uuid::Uuid::now_v7().to_string());
        let _dir = state::private_directory(&dir)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(dir.join("client.redb"))?;
        }
        Ok(Self {
            client: Arc::new(LocalClient::register(&dir)?),
            donor: donor.into(),
            model: model.into(),
        })
    }

    fn append(&self, direction: Direction, frames: &[TransportFrame]) -> Result<(), Error> {
        let mut events = frames
            .iter()
            .filter(|frame| session_event(frame))
            .peekable();
        if events.peek().is_none() {
            return Ok(());
        }
        let txn = self.client.database().begin_write().map_err(acp_error)?;
        {
            let mut rows = txn.open_table(EVENTS).map_err(acp_error)?;
            let mut position = rows
                .last()
                .map_err(acp_error)?
                .map_or(0, |(k, _)| k.value());
            let donor = self.donor.as_ref();
            let model = self.model.as_ref();
            for frame in events {
                position = position
                    .checked_add(1)
                    .ok_or_else(|| acp_error("ACP record position exhausted"))?;
                let line = frame.to_json()?;
                let body = serde_json::to_vec(&(position, donor, model, direction, &line))
                    .map_err(acp_error)?;
                let signature = self.client.sign_record(&body);
                let record = serde_json::json!({
                    "position": position, "donor": donor, "model": model,
                    "direction": direction, "line": line, "signature": signature
                });
                let bytes = serde_json::to_vec(&record).map_err(acp_error)?;
                rows.insert(position, bytes.as_slice()).map_err(acp_error)?;
            }
        }
        txn.commit().map_err(acp_error)
    }

    pub fn stdio(&self) -> (Channel, Option<ConnectionDriver>) {
        let (wire, driver) = stdio().into_channel_and_future();
        let (host, peer) = Channel::duplex();
        let finish = host.tx.clone();
        let records = self.clone();
        let pump = async move {
            let receive = forward(
                Channel::new(wire.rx, peer.tx),
                Some(&records),
                Direction::FromHost,
            );
            let send = forward(
                Channel::new(peer.rx, wire.tx),
                Some(&records),
                Direction::ToHost,
            );
            tokio::pin!(send);
            tokio::select! {
                result = &mut send => result,
                result = receive => { result?; send.await }
            }
        };
        let driver = ConnectionDriver::with_finish(drive_endpoint(driver, pump), move || {
            finish.close_channel()
        });
        (host, Some(driver))
    }
}

pub(super) async fn forward(
    pipe: Channel,
    records: Option<&Records>,
    direction: Direction,
) -> Result<(), Error> {
    let Some(records) = records else {
        crate::forward(pipe).await;
        return Ok(());
    };
    // Share a commit only among frames already waiting. Do not wait for a full batch.
    let mut batches = pipe.rx.ready_chunks(32);
    while let Some(batch) = batches.next().await {
        records.append(direction, &batch)?;
        for frame in batch {
            if pipe.tx.unbounded_send(frame).is_err() {
                return Ok(());
            }
        }
    }
    Ok(())
}
