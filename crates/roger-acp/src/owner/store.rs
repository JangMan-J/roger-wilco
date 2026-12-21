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

const META: TableDefinition<&str, &[u8]> = TableDefinition::new("ACP_BINDING_V1");
const JOURNAL: TableDefinition<u64, &[u8]> = TableDefinition::new("ACP_UPDATES_V1");
const PREVIOUS: TableDefinition<u64, &[u8]> = TableDefinition::new("ACP_PREVIOUS_UPDATES_V1");

#[derive(Serialize, Deserialize)]
struct Binding {
    profile: String,
    epoch: String,
    owner: String,
    controller: String,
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
    controller: String,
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
    pub controller: KeyChain,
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
                "revoked":old.writer,"head":old.head,"floor":old.floor,
                "outcome": if old.finished {"recorded"} else {"interrupted-uncertain"}});
            meta.insert("previous", summary.to_string().as_bytes())
                .map_err(err)?;
            if !old.finished && live == Some(true) {
                survivor = old.child;
            }
            recovery = Some(summary);
        }
        let controller = SecretIdentity::create_client(client.home_peer()).map_err(err)?;
        controller
            .save_0600(&dir.join("controller.key"))
            .map_err(err)?;
        let run = Binding {
            profile: profile.into(),
            epoch: epoch.into(),
            owner: client.id().into(),
            controller: controller.id32().into(),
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
            controller: controller.chain().clone(),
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
            || run.controller != self.controller.id32()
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

    pub fn acquire(&self, cursor: Option<u64>) -> Result<(u64, u64), String> {
        self.update(|run, _| {
            if run.writer.is_some() {
                return Err("writer held".into());
            }
            let cursor = run.cursor(cursor)?;
            run.generation = run
                .generation
                .checked_add(1)
                .ok_or("generation exhausted")?;
            run.writer = Some(Writer {
                generation: run.generation,
                controller: run.controller.clone(),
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
                match &writer.registration {
                    None if reg.sid.is_none() && Some(reg.serial) == run.serial.checked_add(1) => {
                        run.serial = reg.serial
                    }
                    Some(old)
                        if old.serial == reg.serial
                            && old.provider == reg.provider
                            && old.sid.is_none()
                            && reg.sid.is_some() => {}
                    _ => return Err("stale registration".into()),
                }
            }
            writer.registration = registration;
            Ok(())
        })
    }

    pub fn revoke(&self, generation: u64) -> Result<(), String> {
        self.update(|run, _| {
            if run
                .writer
                .as_ref()
                .is_some_and(|w| w.generation == generation)
            {
                run.writer = None;
            }
            Ok(())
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
            run.writer = None;
            run.finished = true;
            txn.open_table(META)
                .map_err(err)?
                .insert("teardown", record.to_string().as_bytes())
                .map_err(err)?;
            Ok(())
        })
    }
}
