//! One registered Roger client per binding. redb excludes a second owner;
//! the lease row (not the presence of a socket) arbitrates attachments.
mod orphan;
#[cfg(test)]
mod tests;
use super::{JOURNAL_BYTES, JOURNAL_LIMIT, start_ticks};
use redb::{ReadableDatabase, ReadableTable, TableDefinition, WriteTransaction};
use roger::local::LocalClient;
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{path::Path, sync::Arc};

// redb serializes write transactions. One controller is owner policy, not
// a redb client limit. A cursor row is not a grant or a writer lease.
const CLIENTS: TableDefinition<&str, &[u8]> = TableDefinition::new("ACP_CLIENTS_V1");
const CURSORS: TableDefinition<(&str, &str, u64), u64> = TableDefinition::new("ACP_CURSORS_V1");

#[derive(Serialize, Deserialize, PartialEq, Debug)]
enum Role {
    Reader,
    Controller,
    Terminate,
    Retired,
}

#[derive(Serialize, Deserialize)]
struct Participant {
    chain: Value,
    role: Role,
    generation: u64,
}

impl Participant {
    fn enroll(
        txn: &WriteTransaction,
        client: &KeyChain,
        generation: u64,
        role: Role,
    ) -> Result<(), String> {
        let mut clients = txn.open_table(CLIENTS).map_err(err)?;
        if clients.get(client.id32()).map_err(err)?.is_some() {
            return Err("attachment ID already used".into());
        }
        let chain = serde_json::from_slice(&client.to_canon_bytes().map_err(err)?).map_err(err)?;
        let entry = Self {
            chain,
            role,
            generation,
        };
        clients
            .insert(
                client.id32(),
                serde_json::to_vec(&entry).map_err(err)?.as_slice(),
            )
            .map_err(err)?;
        Ok(())
    }
}

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("ACP_BINDING_V1");
const JOURNAL: TableDefinition<u64, &[u8]> = TableDefinition::new("ACP_UPDATES_V1");
const PREVIOUS: TableDefinition<u64, &[u8]> = TableDefinition::new("ACP_PREVIOUS_UPDATES_V1");

#[derive(Serialize, Deserialize)]
struct Binding {
    profile: String,
    epoch: String,
    owner: String,
    #[serde(alias = "controller")]
    enroller: String,
    session: Option<String>,
    generation: u64,
    writer: Option<Writer>,
    serial: u64,
    head: u64,
    floor: u64,
    bytes: usize,
    child: Option<Child>,
    finished: bool,
}

#[derive(Serialize, Deserialize)]
struct Writer {
    generation: u64,
    #[serde(alias = "controller")]
    client: String,
    cursor: u64,
    registration: Option<Registration>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Registration {
    pub serial: u64,
    pub provider: String,
    pub sid: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct Child {
    pid: u32,
    start_ticks: Option<u64>,
    pgid: Option<i32>,
    namespace: Option<String>,
}

impl Binding {
    fn cursor(&self, cursor: Option<u64>) -> Result<u64, String> {
        let start = cursor.unwrap_or(0);
        if start < self.floor {
            Err(format!(
                "cursor {start} predates retained journal from {}; gap",
                self.floor
            ))
        } else if start > self.head {
            Err("future cursor".into())
        } else {
            Ok(start)
        }
    }
}

fn err(e: impl std::fmt::Display) -> String {
    format!("owner store: {e}")
}

pub(super) struct Store {
    pub client: LocalClient,
    pub enroller: KeyChain,
    pub epoch: String,
    pub profile: String,
    pub initial_serial: u64,
    pub recovery: Option<Value>,
}

impl Store {
    pub fn open(dir: &Path, profile: &str, epoch: &str) -> Result<Arc<Self>, String> {
        let client = LocalClient::register(dir).map_err(err)?;
        let txn = client.database().begin_write().map_err(err)?;
        let mut meta = txn.open_table(META).map_err(err)?;
        let prior: Option<Binding> = meta
            .get("run")
            .map_err(err)?
            .map(|v| serde_json::from_slice(v.value()))
            .transpose()
            .map_err(err)?;
        let mut serial = 0;
        let mut recovery = None;
        let mut survivor = None;
        if let Some(old) = prior {
            if old.profile != profile || old.owner != client.id() || old.epoch == epoch {
                return Err("owner: conflicting binding identity or epoch".into());
            }
            serial = old.serial;
            // Stdio is not reconnectable. Preserve evidence, not authority.
            // A PID observed after a crash is not a safe signal handle.
            let live = old
                .child
                .as_ref()
                .and_then(|child| Some(start_ticks(child.pid)? == child.start_ticks?));
            let summary = json!({"epoch":old.epoch,"finished":old.finished,"child":old.child,
                "leader_identity_matches":live,"generation":old.generation,
                "orphan":if old.finished {"not-applicable"} else {"unconfirmed"},
                "session":old.session,"revoked":old.writer,"head":old.head,"floor":old.floor,
                "outcome": if old.finished {"recorded"} else {"interrupted-uncertain"}});
            meta.insert("previous", summary.to_string().as_bytes())
                .map_err(err)?;
            if !old.finished && live == Some(true) {
                survivor = old.child;
            }
            recovery = Some(summary);
        }
        let enroller = SecretIdentity::create_client(client.home_peer()).map_err(err)?;
        enroller.save_0600(&dir.join("enroller.key")).map_err(err)?;
        // Old clients and cursors cannot move into a fresh epoch.
        txn.delete_table(CLIENTS).map_err(err)?;
        txn.delete_table(CURSORS).map_err(err)?;
        let run = Binding {
            session: None,
            profile: profile.into(),
            epoch: epoch.into(),
            owner: client.id().into(),
            enroller: enroller.id32().into(),
            generation: 0,
            writer: None,
            serial,
            head: 0,
            floor: 0,
            bytes: 0,
            child: None,
            finished: false,
        };
        meta.insert("run", serde_json::to_vec(&run).map_err(err)?.as_slice())
            .map_err(err)?;
        drop(meta);
        if recovery.is_some() {
            // Keep exactly the prior window for diagnosis, never as input to
            // the new donor. Rotate rows and the cursor in one transaction.
            txn.delete_table(PREVIOUS).map_err(err)?;
            txn.rename_table(JOURNAL, PREVIOUS).map_err(err)?;
        }
        txn.open_table(JOURNAL).map_err(err)?;
        txn.commit().map_err(err)?;
        // Commit revocation before acting on the ledger. Only the old
        // leader can be confirmed, not its descendants or prior work.
        if let (Some(child), Some(summary)) = (survivor, recovery.as_mut())
            && orphan::stop(&child)
        {
            summary["orphan"] = json!("leader-exited");
            let txn = client.database().begin_write().map_err(err)?;
            txn.open_table(META)
                .map_err(err)?
                .insert("previous", summary.to_string().as_bytes())
                .map_err(err)?;
            txn.commit().map_err(err)?;
        }
        Ok(Arc::new(Self {
            client,
            enroller: enroller.chain().clone(),
            epoch: epoch.into(),
            profile: profile.into(),
            initial_serial: serial,
            recovery,
        }))
    }

    fn update<T>(
        &self,
        change: impl FnOnce(&mut Binding, &WriteTransaction) -> Result<T, String>,
    ) -> Result<T, String> {
        let txn = self.client.database().begin_write().map_err(err)?;
        let mut run: Binding = {
            let meta = txn.open_table(META).map_err(err)?;
            let bytes = meta.get("run").map_err(err)?.ok_or("missing run")?;
            serde_json::from_slice(bytes.value()).map_err(err)?
        };
        if run.finished
            || run.owner != self.client.id()
            || run.epoch != self.epoch
            || run.profile != self.profile
            || run.enroller != self.enroller.id32()
        {
            return Err("inactive owner epoch".into());
        }
        let result = change(&mut run, &txn)?;
        txn.open_table(META)
            .map_err(err)?
            .insert("run", serde_json::to_vec(&run).map_err(err)?.as_slice())
            .map_err(err)?;
        txn.commit().map_err(err)?;
        Ok(result)
    }

    pub fn launched(
        &self,
        pid: u32,
        start_ticks: Option<u64>,
        pgid: Option<i32>,
    ) -> Result<(), String> {
        self.update(|run, _| {
            run.child = Some(Child {
                pid,
                start_ticks,
                pgid,
                namespace: orphan::namespace(),
            });
            Ok(())
        })
    }

    pub fn acquire(&self, client: &KeyChain, cursor: Option<u64>) -> Result<(u64, u64), String> {
        self.update(|run, txn| {
            if run.writer.is_some() {
                return Err("writer held".into());
            }
            let cursor = run.cursor(cursor)?;
            run.generation = run
                .generation
                .checked_add(1)
                .ok_or("generation exhausted")?;
            Participant::enroll(txn, client, run.generation, Role::Controller)?;
            run.writer = Some(Writer {
                generation: run.generation,
                client: client.id32().into(),
                cursor,
                registration: None,
            });
            Ok((run.generation, run.head))
        })
    }

    pub(super) fn registration(
        &self,
        generation: u64,
        registration: Option<Registration>,
    ) -> Result<(), String> {
        self.update(|run, _| {
            let writer = run
                .writer
                .as_mut()
                .filter(|w| w.generation == generation)
                .ok_or("stale writer")?;
            if let Some(reg) = &registration {
                if writer.registration.is_some()
                    || reg.sid.is_some()
                    || Some(reg.serial) != run.serial.checked_add(1)
                {
                    return Err("stale registration".into());
                }
                run.serial = reg.serial;
            }
            writer.registration = registration;
            Ok(())
        })
    }

    /// Atomically associate the proven ID, generation, proposed replay cut
    /// and validated registration with the donor's actual session. A client
    /// cursor is its requested position, not an acknowledgement of delivery.
    pub(super) fn bind(
        &self,
        generation: u64,
        sid: &str,
        registration: Option<Registration>,
    ) -> Result<(), String> {
        self.update(|run, txn| {
            let writer = run
                .writer
                .as_mut()
                .filter(|w| w.generation == generation)
                .ok_or("stale writer")?;
            if run.session.as_deref().is_some_and(|old| old != sid) {
                return Err("session mismatch".into());
            }
            match (&writer.registration, &registration) {
                (None, None) => {}
                (Some(old), Some(new))
                    if old.serial == new.serial
                        && old.provider == new.provider
                        && old.sid.is_none()
                        && new.sid.as_deref() == Some(sid) => {}
                _ => return Err("stale registration".into()),
            }
            writer.registration = registration;
            run.session = Some(sid.into());
            txn.open_table(CURSORS)
                .map_err(err)?
                .insert((sid, writer.client.as_str(), generation), writer.cursor)
                .map_err(err)?;
            Ok(())
        })
    }

    fn retire(run: &mut Binding, txn: &WriteTransaction) -> Result<(), String> {
        let Some(lease) = run.writer.take() else {
            return Ok(());
        };
        let mut clients = txn.open_table(CLIENTS).map_err(err)?;
        let mut client: Participant = serde_json::from_slice(
            clients
                .get(lease.client.as_str())
                .map_err(err)?
                .ok_or("unknown writer")?
                .value(),
        )
        .map_err(err)?;
        if client.generation != lease.generation || client.role != Role::Controller {
            return Err("stale client role".into());
        }
        client.role = Role::Retired;
        clients
            .insert(
                lease.client.as_str(),
                serde_json::to_vec(&client).map_err(err)?.as_slice(),
            )
            .map_err(err)?;
        Ok(())
    }

    pub fn revoke(&self, generation: u64) -> Result<(), String> {
        self.update(|run, txn| {
            if run
                .writer
                .as_ref()
                .is_some_and(|w| w.generation == generation)
            {
                Self::retire(run, txn)?;
            }
            Ok(())
        })
    }

    pub fn terminate(&self, client: &KeyChain) -> Result<(), String> {
        self.update(|run, txn| {
            Participant::enroll(txn, client, run.generation, Role::Terminate)?;
            Self::retire(run, txn)
        })
    }

    pub fn append(&self, value: &Value) -> Result<(), String> {
        let bytes = serde_json::to_vec(value).map_err(err)?;
        self.update(|run, txn| {
            let mut journal = txn.open_table(JOURNAL).map_err(err)?;
            run.head = run.head.checked_add(1).ok_or("cursor exhausted")?;
            journal.insert(run.head, bytes.as_slice()).map_err(err)?;
            run.bytes += bytes.len() + 1;
            while run.head - run.floor > JOURNAL_LIMIT as u64 || run.bytes > JOURNAL_BYTES {
                run.floor += 1;
                run.bytes -= journal
                    .remove(run.floor)
                    .map_err(err)?
                    .ok_or("missing update")?
                    .value()
                    .len()
                    + 1;
            }
            Ok(())
        })
    }

    pub fn snapshot(&self, cursor: Option<u64>) -> Result<Vec<Value>, String> {
        let txn = self.client.database().begin_read().map_err(err)?;
        let meta = txn.open_table(META).map_err(err)?;
        let run: Binding =
            serde_json::from_slice(meta.get("run").map_err(err)?.ok_or("missing run")?.value())
                .map_err(err)?;
        if run.epoch != self.epoch || run.finished {
            return Err("inactive owner epoch".into());
        }
        let start = run.cursor(cursor)?;
        let journal = txn.open_table(JOURNAL).map_err(err)?;
        (start..run.head)
            .map(|i| {
                let row = journal.get(i + 1).map_err(err)?.ok_or("missing update")?;
                serde_json::from_slice(row.value()).map_err(err)
            })
            .collect()
    }

    pub fn finish(&self, record: &Value) -> Result<(), String> {
        self.update(|run, txn| {
            Self::retire(run, txn)?;
            run.finished = true;
            txn.open_table(META)
                .map_err(err)?
                .insert("teardown", record.to_string().as_bytes())
                .map_err(err)?;
            Ok(())
        })
    }
}
