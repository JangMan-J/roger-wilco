//! `SEP-2663` Tasks for file-path `send` and `blob` export. Each task runs over
//! the native client and records its state transitions in the client's
//! `TRANSFERS`, so the `tasks` event channel (native `follow("transfers")`)
//! reports them. Shapes follow SEP-2663 as a reference: a `CreateTaskResult`
//! (`resultType:"task"`) only for callers that declared the tasks extension, and
//! `tasks/get` answering `resultType:"complete"` with the task state and, once
//! finished, the tool's `CallToolResult` or a JSON-RPC error object.

use crate::tools::{offer_open_summary, send_summary};
use crate::{INVALID_PARAMS, McpEngine, to_json};
use roger::{Client, Destination, MailClaimRef, OfferOptions, Payload, Value as RValue};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

#[derive(Clone)]
struct TaskState {
    client: String,
    kind: &'static str,
    status: &'static str,
    created_ms: i64,
    updated_ms: i64,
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

pub(crate) fn new_op_id() -> String {
    let mut raw = [0u8; 12];
    let _ = roger::fill_os_random(&mut raw);
    format!("o-{}", roger::hex_encode(&raw))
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
        && let Some(reason) = err.get("message").and_then(Value::as_str)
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
        let now = roger::now_unix_ms().unwrap_or(0);
        let state = TaskState {
            client: client.id().to_string(),
            kind,
            status: "working",
            created_ms: now,
            updated_ms: now,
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
            done.updated_ms = roger::now_unix_ms().unwrap_or(done.created_ms);
            match outcome {
                Ok(v) => {
                    done.status = "completed";
                    done.result = Some(v);
                }
                Err(e) => {
                    done.status = "failed";
                    done.error = Some(json!({
                        "code": crate::INTERNAL_ERROR,
                        "message": e.to_string(),
                        "data": {"code": e.code().unwrap_or("unavailable")},
                    }));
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

    fn with_task<T>(
        &self,
        params: &Value,
        f: impl FnOnce(&str, &mut TaskState, &mut Option<tokio::task::AbortHandle>) -> T,
    ) -> Result<T, (i64, String)> {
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
        Ok(f(id, state, handle))
    }

    /// `tasks/get`: the current task state and, when finished, its outcome.
    pub(crate) fn get(&self, params: &Value) -> Result<Value, (i64, String)> {
        self.with_task(params, |id, state, _| task_json(id, state))
    }

    pub(crate) fn list(&self) -> Value {
        let tasks = self.tasks.lock().map(|t| {
            t.iter()
                .map(|(id, (state, _))| task_json(id, state))
                .collect::<Vec<_>>()
        });
        json!({"tasks": tasks.unwrap_or_default()})
    }

    /// `tasks/cancel`: stop the attempt in flight. A send already committed to
    /// the client store stays pending and is retried by the client later.
    pub(crate) fn cancel(&self, params: &Value) -> Result<Value, (i64, String)> {
        self.with_task(params, |_, state, handle| {
            if state.status == "working" {
                if let Some(h) = handle.take() {
                    h.abort();
                }
                state.status = "cancelled";
                state.updated_ms = roger::now_unix_ms().unwrap_or(state.updated_ms);
            }
            json!({})
        })
    }

    /// `tasks/update`: these tasks never ask for input, so there is nothing to
    /// apply; acknowledge a known task.
    pub(crate) fn update(&self, params: &Value) -> Result<Value, (i64, String)> {
        self.with_task(params, |_, _, _| json!({}))
    }

    /// The `CreateTaskResult` for a started task, carrying the design's tool
    /// payload (`implementation.md` §4.2) as `structuredContent`.
    pub(crate) fn create_result(&self, task_id: &str, structured: Value) -> Value {
        let mut v = self
            .tasks
            .lock()
            .ok()
            .and_then(|t| t.get(task_id).map(|(s, _)| task_json(task_id, s)))
            .unwrap_or_else(|| json!({"taskId": task_id, "status": "working", "ttlMs": null}));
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
) -> String {
    let task_id = new_task_id();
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
    engine.tasks.start(&client, "offer", &task_id, fut, engine);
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
