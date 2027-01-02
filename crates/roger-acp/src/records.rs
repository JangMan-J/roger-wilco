//! Ordinary local open: commit every frame that passes the host and donor boundaries,
//! before passing it on. Nothing is picked out: a frame nobody expected is the one that
//! is wanted later. Setup requests can carry credentials, so the files are the owner's only.
//! A delivery is intent, not confirmation that the other side acted.
use crate::{Channel, ConnectTo, Error, TransportFrame, acp_error, drive_endpoint, state, stdio};
use agent_client_protocol::ConnectionDriver;
use futures::StreamExt;
use redb::{ReadableTable, TableDefinition};
#[cfg(feature = "peer")]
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

#[cfg(feature = "peer")]
#[derive(Clone)]
struct RecordDb(Arc<LocalClient>);

#[cfg(not(feature = "peer"))]
#[derive(Clone)]
struct RecordDb(Arc<redb::Database>);

impl RecordDb {
    #[cfg(feature = "peer")]
    fn database(&self) -> &redb::Database {
        self.0.database()
    }

    #[cfg(not(feature = "peer"))]
    fn database(&self) -> &redb::Database {
        &self.0
    }

    #[cfg(feature = "peer")]
    fn sign(&self, body: &[u8]) -> String {
        self.0.sign_record(body)
    }

    #[cfg(not(feature = "peer"))]
    fn sign(&self, body: &[u8]) -> String {
        crate::sha256_hex(body)
    }
}

#[derive(Clone)]
pub(super) struct Records {
    client: RecordDb,
    donor: Arc<str>,
    model: Arc<str>,
    #[cfg(test)]
    fail_append: Arc<std::sync::atomic::AtomicBool>,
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
        let db_path = dir.join("client.redb");
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            std::fs::File::options()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(&db_path)?;
        }
        #[cfg(feature = "peer")]
        let client = RecordDb(Arc::new(LocalClient::register(&dir)?));
        #[cfg(not(feature = "peer"))]
        let client = RecordDb(Arc::new(
            redb::Database::create(&db_path).map_err(io::Error::other)?,
        ));
        Ok(Self {
            client,
            donor: donor.into(),
            model: model.into(),
            #[cfg(test)]
            fail_append: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        })
    }

    fn append(&self, direction: Direction, frames: &[TransportFrame]) -> Result<(), Error> {
        if frames.is_empty() {
            return Ok(());
        }
        #[cfg(test)]
        if self.fail_append.load(std::sync::atomic::Ordering::Relaxed) {
            return Err(acp_error("injected record write failure"));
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
            for frame in frames {
                position = position
                    .checked_add(1)
                    .ok_or_else(|| acp_error("ACP record position exhausted"))?;
                let line = frame.to_json()?;
                let body = serde_json::to_vec(&(position, donor, model, direction, &line))
                    .map_err(acp_error)?;
                let signature = self.client.sign(&body);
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

#[cfg(test)]
mod tests {
    use super::*;
    use agent_client_protocol::{RawJsonRpcId, RawJsonRpcMessage};
    use redb::ReadableDatabase;

    fn test_records(dir: &std::path::Path, fail: bool) -> Records {
        std::fs::create_dir_all(dir).unwrap();
        #[cfg(feature = "peer")]
        let client = RecordDb(Arc::new(LocalClient::register(dir).unwrap()));
        #[cfg(not(feature = "peer"))]
        let client = RecordDb(Arc::new(
            redb::Database::create(dir.join("client.redb")).unwrap(),
        ));
        Records {
            client,
            donor: "fixture".into(),
            model: "m".into(),
            #[cfg(test)]
            fail_append: std::sync::Arc::new(std::sync::atomic::AtomicBool::new(fail)),
        }
    }

    #[tokio::test]
    async fn failed_record_commit_blocks_delivery() {
        let tmp = tempfile::tempdir().unwrap();
        let records = test_records(tmp.path(), true);
        let (sender_end, pipe_in) = Channel::duplex();
        let (pipe_out, mut receiver_end) = Channel::duplex();
        let msg = RawJsonRpcMessage::request(
            "session/list".into(),
            serde_json::json!({}),
            RawJsonRpcId::Number(1),
        )
        .unwrap();
        pipe_in
            .tx
            .unbounded_send(TransportFrame::Single(msg))
            .unwrap();
        drop(pipe_in.tx);
        let err = forward(
            Channel::new(sender_end.rx, pipe_out.tx),
            Some(&records),
            Direction::ToDonor,
        )
        .await;
        assert!(err.is_err(), "failed record commit must fail forward");
        assert!(
            receiver_end.rx.next().await.is_none(),
            "unrecorded frame must never reach downstream receiver"
        );
        let txn = records.client.database().begin_read().unwrap();
        assert!(
            txn.open_table(EVENTS).is_err(),
            "no record table row should commit on failure"
        );
        sender_end.tx.close_channel();
    }
}
