//! `SEP-2663` Tasks for file-path `send` and `blob` export. Each task runs over
//! the native client and records its state transitions in the client's
//! `TRANSFERS`, so the `tasks` event channel (native `follow("transfers")`)
//! reports them. The `tasks/get` envelope is an assumption: the design set names
//! SEP-2663 without defining its JSON-RPC shapes.

use crate::tools::send_summary;
use crate::{INVALID_PARAMS, McpEngine, to_json};
use roger::{Client, Destination, MailClaimRef, Payload, Value as RValue};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct TaskState {
    client: String,
    kind: &'static str,
    status: &'static str,
    result: Option<Value>,
    error: Option<Value>,
}

#[derive(Default)]
pub(crate) struct TaskTable {
    tasks: Mutex<HashMap<String, (TaskState, Option<tokio::task::AbortHandle>)>>,
}

fn new_task_id() -> String {
    let mut raw = [0u8; 16];
    let _ = roger::fill_os_random(&mut raw);
    roger::hex_encode(&raw)
}

pub(crate) fn new_mail_id() -> String {
    let mut raw = [0u8; 12];
    let _ = roger::fill_os_random(&mut raw);
    format!("m-{}", roger::hex_encode(&raw))
}

fn transfer_record(state: &TaskState, extra: Option<&Value>) -> RValue {
    let mut pairs = vec![
        ("kind".to_string(), RValue::str(state.kind)),
        ("state".to_string(), RValue::str(state.status)),
        (
            "updated_ms".to_string(),
            RValue::Int(roger::now_unix_ms().unwrap_or(0)),
        ),
    ];
    if let Some(Ok(v)) = extra.map(crate::from_json) {
        pairs.push(("result".to_string(), v));
    }
    if let Some(err) = &state.error
        && let Some(reason) = err.get("reason").and_then(Value::as_str)
    {
        pairs.push(("error".to_string(), RValue::str(reason)));
    }
    RValue::Obj(pairs)
}

impl TaskTable {
    fn start(
        &self,
        client: &Arc<Client>,
        kind: &'static str,
        task_id: &str,
        fut: impl std::future::Future<Output = Result<Value, roger::Error>> + Send + 'static,
        engine: &Arc<McpEngine>,
    ) {
        let state = TaskState {
            client: client.id().to_string(),
            kind,
            status: "working",
            result: None,
            error: None,
        };
        let _ = client.record_transfer(task_id, &transfer_record(&state, None));
        let engine2 = engine.clone();
        let client2 = client.clone();
        let id = task_id.to_string();
        let started = state.clone();
        let handle = tokio::spawn(async move {
            let outcome = fut.await;
            let mut done = started;
            match outcome {
                Ok(v) => {
                    done.status = "completed";
                    done.result = Some(v);
                }
                Err(e) => {
                    done.status = "failed";
                    done.error = Some(
                        json!({"code": e.code().unwrap_or("unavailable"), "reason": e.to_string()}),
                    );
                }
            }
            let _ = client2.record_transfer(&id, &transfer_record(&done, done.result.as_ref()));
            if let Ok(mut t) = engine2.tasks.tasks.lock() {
                t.insert(id, (done, None));
            }
        });
        if let Ok(mut t) = self.tasks.lock() {
            t.entry(task_id.to_string())
                .or_insert((state, Some(handle.abort_handle())));
        }
    }

    pub(crate) fn get(&self, params: &Value) -> Result<Value, (i64, String)> {
        let id = params
            .get("taskId")
            .and_then(Value::as_str)
            .ok_or((INVALID_PARAMS, "taskId is required".to_string()))?;
        let tasks = self
            .tasks
            .lock()
            .map_err(|_| (crate::INTERNAL_ERROR, "task table".to_string()))?;
        let (state, _) = tasks
            .get(id)
            .ok_or((INVALID_PARAMS, format!("unknown task {id}")))?;
        Ok(task_json(id, state))
    }

    pub(crate) fn list(&self) -> Value {
        let tasks = self.tasks.lock().map(|t| {
            t.iter()
                .map(|(id, (state, _))| task_json(id, state))
                .collect::<Vec<_>>()
        });
        json!({"tasks": tasks.unwrap_or_default()})
    }

    pub(crate) fn cancel(&self, params: &Value) -> Result<Value, (i64, String)> {
        let id = params
            .get("taskId")
            .and_then(Value::as_str)
            .ok_or((INVALID_PARAMS, "taskId is required".to_string()))?;
        let mut tasks = self
            .tasks
            .lock()
            .map_err(|_| (crate::INTERNAL_ERROR, "task table".to_string()))?;
        let (state, handle) = tasks
            .get_mut(id)
            .ok_or((INVALID_PARAMS, format!("unknown task {id}")))?;
        if state.status == "working" {
            if let Some(h) = handle.take() {
                h.abort();
            }
            // A send already committed locally stays pending and retries later;
            // cancelling stops only this attempt.
            state.status = "cancelled";
        }
        Ok(task_json(id, state))
    }
}

fn task_json(id: &str, state: &TaskState) -> Value {
    let mut v =
        json!({"taskId": id, "status": state.status, "kind": state.kind, "id": state.client});
    if let Some(r) = &state.result {
        v["result"] = r.clone();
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
) -> String {
    let task_id = new_task_id();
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
    engine.tasks.start(&client, "send", &task_id, fut, engine);
    task_id
}

/// Start a background blob export to `path`; returns the task ID.
pub(crate) fn spawn_export(
    engine: &Arc<McpEngine>,
    client: Arc<Client>,
    root: String,
    authority: Option<String>,
    path: PathBuf,
) -> String {
    let task_id = new_task_id();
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
    engine.tasks.start(&client, "blob", &task_id, fut, engine);
    task_id
}
