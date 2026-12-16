//! Standard MCP listens are scoped to their request. Native follows report
//! resource invalidations; named events carry the resumable records themselves.
use crate::{
    McpEngine, Reply, Sink,
    events::notification,
    protocol::{Result, invalid},
    request_caps, rpc_error,
};
use roger::{FollowEvent, FollowFilter, FollowOptions};
use serde_json::{Value, json};
use std::{collections::BTreeSet, sync::Arc};
use tokio::{sync::broadcast, task::JoinSet};

#[derive(Clone)]
pub(crate) enum Change {
    ResourceList,
    Updated(String),
    Task(String),
}

fn strings<'a>(filter: &'a Value, field: &str) -> Result<BTreeSet<&'a str>> {
    let Some(raw) = filter.get(field) else {
        return Ok(BTreeSet::new());
    };
    let bad = || {
        invalid(format!(
            "expected {field} to contain up to 64 nonempty strings"
        ))
    };
    raw.as_array()
        .filter(|a| a.len() <= 64)
        .ok_or_else(bad)?
        .iter()
        .map(|s| s.as_str().filter(|v| !v.is_empty()).ok_or_else(bad))
        .collect()
}

pub(crate) async fn listen(engine: &Arc<McpEngine>, id: Value, params: Value, sink: Sink) -> Reply {
    let mut changes = engine.changes.subscribe();
    let mut follows = Vec::new();
    let mut uris = BTreeSet::new();
    let mut tasks = BTreeSet::new();
    let mut granted = json!({});
    let setup: Result<()> = async {
        let wanted = &params["notifications"];
        if !wanted.is_object() {
            return Err(invalid("expected notifications object"));
        }
        for key in [
            "resourcesListChanged",
            "eventsListChanged",
            "toolsListChanged",
            "promptsListChanged",
        ] {
            if wanted.get(key).is_some_and(|v| !v.is_boolean()) {
                return Err(invalid(format!("expected boolean {key}")));
            }
        }
        if wanted["resourcesListChanged"] == true {
            granted["resourcesListChanged"] = json!(true);
        }
        if wanted.get("taskIds").is_some() && !request_caps(&params).tasks {
            return Err((
                -32021,
                "declare the tasks extension to listen for taskIds".into(),
            ));
        }
        for key in strings(wanted, "taskIds")? {
            engine.restore_task(key).await?;
            tasks.insert(key.to_owned());
        }
        if !tasks.is_empty() {
            granted["taskIds"] = json!(tasks);
        }
        for uri in strings(wanted, "resourceSubscriptions")? {
            let Ok(parts) = crate::resources::parts(uri) else {
                continue;
            };
            let mut filter = FollowFilter::default();
            let channel = match parts[1..] {
                ["inbox"] => "mail",
                ["boards"] => "board",
                ["groups", group, "articles"] => {
                    filter.group = Some(group.to_owned());
                    "articles"
                }
                _ => continue,
            };
            let client = engine
                .client(parts[0])
                .await
                .map_err(|e| invalid(e.to_string()))?;
            // Subscribe before the ack. Only changes past attachment invalidate
            // a resource; older records remain available through events/stream.
            let (active, follow) = client
                .follow(channel, filter, FollowOptions::default())
                .await
                .map_err(|e| invalid(e.to_string()))?;
            uris.insert(uri.to_owned());
            follows.push((uri.to_owned(), client, active.watermark, follow));
        }
        if !uris.is_empty() {
            granted["resourceSubscriptions"] = json!(uris);
        }
        Ok(())
    }
    .await;
    if let Err((code, msg)) = setup {
        return Reply::Now(rpc_error(&id, code, msg));
    }
    let engine2 = engine.clone();
    let handle = tokio::spawn(async move {
        let send = |method: &str, p| sink.send(notification(method, &id, p)).is_ok();
        if !send(
            "notifications/subscriptions/acknowledged",
            json!({"notifications":granted}),
        ) {
            return;
        }
        let mut watchers = JoinSet::new();
        for (uri, client, watermark, mut follow) in follows {
            let sink = sink.clone();
            let id = id.clone();
            watchers.spawn(async move {
                let _client = client;
                while let Ok(Some(ev)) = follow.next().await {
                    let position = match ev {
                        FollowEvent::Mail { position, .. }
                        | FollowEvent::Article { position, .. }
                        | FollowEvent::Board { position, .. } => position,
                        _ => continue,
                    };
                    if position > watermark
                        && sink
                            .send(notification(
                                "notifications/resources/updated",
                                &id,
                                json!({"uri":uri}),
                            ))
                            .is_err()
                    {
                        break;
                    }
                }
            });
        }
        let task = |key: &str| {
            let state = engine2.tasks.get(key).expect("registered task");
            let working = state["status"] == "working";
            send("notifications/tasks", state) && working
        };
        // Send a snapshot after acknowledgement so quick transfers cannot
        // finish in the window between tools/call and subscriptions/listen.
        tasks.retain(|key| task(key));
        loop {
            let ok = tokio::select! {
                _ = sink.closed() => return,
                change = changes.recv() => match change {
                    Ok(Change::ResourceList) if granted["resourcesListChanged"] == true =>
                        send("notifications/resources/list_changed",json!({})),
                    Ok(Change::Updated(uri)) if uris.contains(&uri) =>
                        send("notifications/resources/updated",json!({"uri":uri})),
                    Ok(Change::Task(key)) if tasks.contains(&key) => {
                        if !task(&key) {tasks.remove(&key);}
                        continue;
                    }
                    Ok(_) => continue,
                    Err(broadcast::error::RecvError::Lagged(_)) => break,
                    Err(broadcast::error::RecvError::Closed) => return,
                },
                _ = watchers.join_next(), if !watchers.is_empty() => break,
            };
            if !ok {
                return;
            }
        }
        let _ = sink.send(rpc_error(
            &id,
            crate::INTERNAL_ERROR,
            "subscription interrupted; resubscribe",
        ));
    });
    Reply::Stream(handle)
}
