//! `SEP-2663` Tasks for file-path `send` and `blob` export. Each task runs over
//! the native client and records its state transitions in the client's
//! `TRANSFERS`, so the `tasks` event channel (native `follow("transfers")`)
//! reports them. Shapes follow SEP-2663 as a reference: a `CreateTaskResult`
//! (`resultType:"task"`) only for callers that declared the tasks extension, and
//! `tasks/get` answering `resultType:"complete"` with the task state and, once
//! finished, the tool's `CallToolResult` or a JSON-RPC error object.

use crate::tools::{offer_open_summary, send_summary};
use crate::{
    INTERNAL_ERROR, McpEngine,
    protocol::{self, invalid},
    subscriptions::Change,
    to_json,
};
use roger::{Client, Destination, MailClaimRef, OfferOptions, Payload};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct TaskState {
    client: String,
    kind: String,
    status: &'static str,
    created_ms: i64,
    updated_ms: i64,
    result: Option<Value>,
    error: Option<Value>,
}

struct Entry {
    state: TaskState,
    running: Option<(tokio::task::AbortHandle, Arc<Client>)>,
}

#[derive(Default)]
pub(crate) struct TaskTable {
    tasks: Mutex<HashMap<String, Entry>>,
}

// Scope the opaque handle to the native transfer store. Resuming a handle
// after process exit should not open (and lock) unrelated identities.
fn new_task_id(client: &Client) -> String {
    let mut raw = [0u8; 16];
    roger::fill_os_random(&mut raw).expect("OS randomness");
    format!("{}:{}", client.id(), roger::hex_encode(&raw))
}

pub(crate) fn new_mail_id() -> String {
    let mut raw = [0u8; 12];
    let _ = roger::fill_os_random(&mut raw);
    format!("m-{}", roger::hex_encode(&raw))
}

pub(crate) fn new_op_id() -> String {
    let mut raw = [0u8; 12];
    let _ = roger::fill_os_random(&mut raw);
    format!("o-{}", roger::hex_encode(&raw))
}

fn internal(e: impl std::fmt::Display) -> protocol::RpcError {
    (INTERNAL_ERROR, e.to_string())
}

impl TaskState {
    fn record(&mut self, client: &Client, key: &str) -> protocol::Result<()> {
        self.updated_ms = roger::now_unix_ms().map_err(internal)?;
        let mut record = json!({
            "kind":self.kind,"state":self.status,"created_ms":self.created_ms,"updated_ms":self.updated_ms,
        });
        if let Some(v) = &self.result {
            record["result"] = v.clone();
        }
        if let Some(v) = &self.error {
            record["error"] = v["message"].clone();
            if let Some(data) = v.get("data") {
                record["error_data"] = data.clone();
            }
        }
        client
            .record_transfer(key, &crate::from_json(&record).map_err(internal)?)
            .map_err(internal)?;
        Ok(())
    }
}

impl McpEngine {
    pub(crate) async fn restore_task(&self, key: &str) -> protocol::Result<()> {
        if self.tasks.get(key).is_ok() {
            return Ok(());
        }
        let unknown = || invalid("unknown task");
        let (id, _) = key
            .split_once(':')
            .filter(|(id, n)| {
                roger::is_id32(id) && n.len() == 32 && n.bytes().all(|b| b.is_ascii_hexdigit())
            })
            .ok_or_else(unknown)?;
        let client = self.client(id).await.map_err(internal)?;
        let record = client
            .get_transfer(key)
            .map_err(internal)?
            .ok_or_else(unknown)?;
        self.tasks.restore(&client, key, &to_json(&record))
    }

    pub(crate) async fn task(&self, method: &str, params: &Value) -> protocol::Result {
        let key = protocol::required(params, "taskId")?;
        self.restore_task(key).await?;
        match method {
            "tasks/cancel" => self.tasks.cancel(key, self),
            "tasks/update" => Err(invalid("transfer tasks do not await input")),
            _ => self.tasks.get(key),
        }
    }
}

impl TaskTable {
    fn restore(&self, client: &Client, key: &str, record: &Value) -> protocol::Result<()> {
        let mut table = self.tasks.lock().map_err(|_| internal("task table"))?;
        if table.contains_key(key) {
            return Ok(());
        }
        let updated = record["updated_ms"]
            .as_i64()
            .ok_or_else(|| invalid("invalid transfer"))?;
        let mut state = TaskState {
            client: client.id().to_owned(),
            kind: protocol::required(record, "kind")?.to_owned(),
            status: match record["state"].as_str() {
                Some("completed") => "completed",
                Some("failed") => "failed",
                Some("cancelled") => "cancelled",
                Some("working") => "working",
                _ => return Err(invalid("unknown transfer status")),
            },
            created_ms: record["created_ms"].as_i64().unwrap_or(updated),
            updated_ms: updated,
            result: record.get("result").cloned(),
            error: record.get("error").map(|message| {
                let mut error = json!({"code":INTERNAL_ERROR,"message":message});
                if let Some(data) = record.get("error_data") {
                    error["data"] = data.clone();
                }
                error
            }),
        };
        // The exclusive client lock is ours and no worker owns this transfer.
        // An interrupted send may already have committed. Do not execute it again.
        if state.status == "working" {
            state.status = "failed";
            state.error = Some(
                json!({"code":INTERNAL_ERROR,"message":"transfer interrupted; check the operation outcome before retrying"}),
            );
            state.record(client, key)?;
        }
        table.insert(
            key.to_owned(),
            Entry {
                state,
                running: None,
            },
        );
        Ok(())
    }

    fn start(
        &self,
        client: &Arc<Client>,
        kind: &'static str,
        task_id: &str,
        fut: impl std::future::Future<Output = Result<Value, roger::Error>> + Send + 'static,
        engine: &Arc<McpEngine>,
    ) -> protocol::Result<()> {
        let now = roger::now_unix_ms().map_err(internal)?;
        let mut state = TaskState {
            client: client.id().to_string(),
            kind: kind.into(),
            status: "working",
            created_ms: now,
            updated_ms: now,
            result: None,
            error: None,
        };
        let mut table = self.tasks.lock().map_err(|_| internal("task table"))?;
        state.record(client, task_id)?;
        let owner = engine.clone();
        let id = task_id.to_owned();
        let handle = tokio::spawn(async move {
            let outcome = fut.await;
            let mut tasks = owner.tasks.tasks.lock().unwrap();
            let entry = tasks.get_mut(&id).unwrap();
            let Some((_, client)) = entry.running.take() else {
                return;
            }; // cancellation won
            let done = &mut entry.state;
            match outcome {
                Ok(v) => {
                    done.status = "completed";
                    done.result = Some(v);
                }
                Err(e) => {
                    done.status = "failed";
                    done.error = Some(json!({"code":INTERNAL_ERROR,"message":e.to_string(),
                        "data":{"code":e.code().unwrap_or("unavailable")}}));
                }
            }
            if let Err((code, message)) = done.record(&client, &id) {
                done.status = "failed";
                done.result = None;
                done.error = Some(
                    json!({"code":code,"message":format!("cannot persist transfer outcome: {message}")}),
                );
            }
            let _ = owner.changes.send(Change::Task(id));
        });
        table.insert(
            task_id.to_owned(),
            Entry {
                state,
                running: Some((handle.abort_handle(), client.clone())),
            },
        );
        Ok(())
    }

    pub(crate) fn get(&self, key: &str) -> protocol::Result {
        let tasks = self.tasks.lock().map_err(|_| internal("task table"))?;
        let entry = tasks.get(key).ok_or_else(|| invalid("unknown task"))?;
        Ok(task_json(key, &entry.state))
    }

    pub(crate) fn list(&self, params: &Value) -> protocol::Result {
        let tasks = self.tasks.lock().map_err(|_| internal("task table"))?;
        let mut values: Vec<_> = tasks.iter().map(|(k, e)| task_json(k, &e.state)).collect();
        values.sort_by(|a, b| a["taskId"].as_str().cmp(&b["taskId"].as_str()));
        protocol::page(params, "tasks", values)
    }

    fn cancel(&self, key: &str, engine: &McpEngine) -> protocol::Result {
        let mut tasks = self.tasks.lock().map_err(|_| internal("task table"))?;
        let entry = tasks.get_mut(key).ok_or_else(|| invalid("unknown task"))?;
        if let Some((handle, client)) = &entry.running {
            let mut cancelled = entry.state.clone();
            cancelled.status = "cancelled";
            cancelled.record(client, key)?;
            handle.abort();
            entry.running = None;
            entry.state = cancelled;
            let _ = engine.changes.send(Change::Task(key.to_owned()));
        }
        Ok(task_json(key, &entry.state))
    }

    pub(crate) fn create_result(&self, task_id: &str, mut structured: Value) -> Value {
        let mut v = self.get(task_id).expect("task registered");
        structured["status"] = v["status"].clone();
        v["resultType"] = json!("task");
        v["structuredContent"] = structured;
        v
    }
}

fn task_json(id: &str, state: &TaskState) -> Value {
    let mut v = json!({
        "taskId": id,
        "status": state.status,
        "createdAt": crate::rfc3339(state.created_ms),
        "lastUpdatedAt": crate::rfc3339(state.updated_ms),
        "ttlMs": null,
        "statusMessage": format!("{} for {}", state.kind, state.client),
    });
    if let Some(r) = &state.result {
        v["result"] = crate::tools::text_result(r.clone());
    }
    if let Some(e) = &state.error {
        v["error"] = e.clone();
    }
    v
}

/// Start a background file `send`; returns the task ID.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_send(
    engine: &Arc<McpEngine>,
    client: Arc<Client>,
    to: Option<String>,
    group: Option<String>,
    path: PathBuf,
    mail: String,
    headers: Vec<(String, String)>,
    claim: Option<MailClaimRef>,
) -> Result<String, roger::Error> {
    let task_id = new_task_id(&client);
    let c = client.clone();
    let fut = async move {
        let dest = match (&to, &group) {
            (Some(t), _) => Destination::Direct(t),
            (_, Some(g)) => Destination::Group(g),
            _ => return Err(roger::Error::local("invalid_frame", "no destination")),
        };
        let proof = c
            .send(
                dest,
                Payload::File(&path),
                Some(&mail),
                &headers,
                claim.as_ref(),
            )
            .await?;
        Ok(send_summary(c.id(), &proof))
    };
    engine
        .tasks
        .start(&client, "send", &task_id, fut, engine)
        .map_err(|(_, message)| roger::Error::local("unavailable", message))?;
    Ok(task_id)
}

/// Start a background file-bearing `offer` opening; returns the task ID.
#[allow(clippy::too_many_arguments)]
pub(crate) fn spawn_offer(
    engine: &Arc<McpEngine>,
    client: Arc<Client>,
    host: String,
    op_id: String,
    ttl_ms: Option<i64>,
    path: PathBuf,
    group: Option<String>,
    publish: Option<bool>,
    publish_mail: Option<String>,
) -> Result<String, roger::Error> {
    let task_id = new_task_id(&client);
    let c = client.clone();
    let fut = async move {
        let outcome = c
            .open_offer(
                &host,
                OfferOptions {
                    id: Some(&op_id),
                    ttl_ms,
                    payload: Some(Payload::File(&path)),
                    group: group.as_deref(),
                    publish,
                    publish_mail: publish_mail.as_deref(),
                },
            )
            .await?;
        Ok(offer_open_summary(c.id(), &outcome, group.is_some()))
    };
    engine
        .tasks
        .start(&client, "offer", &task_id, fut, engine)
        .map_err(|(_, message)| roger::Error::local("unavailable", message))?;
    Ok(task_id)
}

/// Start a background blob export to `path`; returns the task ID.
pub(crate) fn spawn_export(
    engine: &Arc<McpEngine>,
    client: Arc<Client>,
    root: String,
    authority: Option<String>,
    path: PathBuf,
) -> Result<String, roger::Error> {
    let task_id = new_task_id(&client);
    let c = client.clone();
    let fut = async move {
        let d = c.blob_at(&root, authority.as_deref()).await?;
        c.export_blob_at(&root, authority.as_deref(), &path).await?;
        Ok(json!({
            "id": c.id(),
            "root_sha256": root,
            "path": path.to_string_lossy(),
            "total_bytes": d.total,
            "descriptor": to_json(&d.value),
        }))
    };
    engine
        .tasks
        .start(&client, "blob", &task_id, fut, engine)
        .map_err(|(_, message)| roger::Error::local("unavailable", message))?;
    Ok(task_id)
}

/// Synchronous blob export for a caller that did not declare tasks.
pub(crate) async fn export_now(
    client: &Client,
    root: &str,
    authority: Option<&str>,
    path: &std::path::Path,
) -> Result<Value, roger::Error> {
    let d = client.blob_at(root, authority).await?;
    client.export_blob_at(root, authority, path).await?;
    Ok(json!({
        "id": client.id(),
        "root_sha256": root,
        "path": path.to_string_lossy(),
        "total_bytes": d.total,
    }))
}
