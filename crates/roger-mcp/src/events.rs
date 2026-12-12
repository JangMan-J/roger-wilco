//! `SEP-3415` push events over native `follow` (`protocol.md` §6,
//! `implementation.md` §4.2): `events/list`, the long-lived `events/stream`
//! (`cursor` ↔ `after`, `replayOnly` ↔ `bounded`, `maxAgeMs` only without a
//! cursor), and the bounded `events/poll`. Every notification names its stream by
//! `_meta["io.modelcontextprotocol/subscriptionId"]` = the request id.

use crate::tools::delivery_json;
use crate::{
    INVALID_PARAMS, META_SUBSCRIPTION_ID, McpEngine, Reply, Sink, rfc3339, rpc_error, rpc_result,
    to_json,
};
use roger::{FollowEvent, FollowFilter, FollowOptions};
use serde_json::{Value, json};
use std::sync::Arc;

const DEFAULT_HEARTBEAT_MS: u64 = 15_000;
const POLL_MAX_EVENTS: usize = 500;

const CHANNELS: [(&str, &str, &str); 4] = [
    (
        "roger.mail",
        "mail",
        "Committed direct and subscribed group deliveries in a client's mailbox, by mailbox sequence. Notification is not settlement.",
    ),
    (
        "roger.gap",
        "gap",
        "Owner-signed pruned ranges reaching a client's groups.",
    ),
    (
        "roger.board",
        "board",
        "Verified peer boards: connectivity and client presence across the cell.",
    ),
    (
        "tasks",
        "transfers",
        "Local file-transfer task state for a client.",
    ),
];

pub(crate) fn list() -> Value {
    let events: Vec<Value> = CHANNELS
        .iter()
        .map(|(name, _, description)| {
            json!({
                "name": name,
                "description": description,
                "inputSchema": {
                    "type": "object",
                    "properties": {
                        "id": {"type": "string", "pattern": "^[0-9a-f]{64}$"},
                        "kind": {"type": "string", "enum": ["direct", "group"]},
                        "from": {"type": "string"},
                        "pattern": {"type": "string"},
                        "group": {"type": "string"},
                        "peer": {"type": "string"},
                    },
                    "required": ["id"],
                },
            })
        })
        .collect();
    json!({"events": events})
}

struct Request {
    name: String,
    channel: &'static str,
    id: String,
    filter: FollowFilter,
    opts: FollowOptions,
}

fn parse(params: &Value, bounded: bool) -> Result<Request, (i64, String)> {
    let bad = |m: &str| (INVALID_PARAMS, m.to_string());
    let name = params
        .get("name")
        .and_then(Value::as_str)
        .ok_or_else(|| bad("name is required"))?;
    let channel = CHANNELS
        .iter()
        .find(|(n, _, _)| *n == name)
        .map(|(_, c, _)| *c)
        .ok_or_else(|| bad("unknown event name"))?;
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let id = args
        .get("id")
        .and_then(Value::as_str)
        .ok_or_else(|| bad("arguments.id is required"))?
        .to_string();
    let text = |k: &str| args.get(k).and_then(Value::as_str).map(str::to_string);
    let after = match params.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(
            s.parse::<u64>()
                .map_err(|_| bad("cursor must be a decimal position"))?,
        ),
        Some(_) => return Err(bad("cursor must be a string")),
    };
    // A saved cursor wins; maxAgeMs only bounds the initial lookback.
    let lookback_ms = match after {
        Some(_) => None,
        None => params.get("maxAgeMs").and_then(Value::as_i64),
    };
    let heartbeat_ms = params
        .get("heartbeatMs")
        .and_then(Value::as_u64)
        .filter(|n| *n > 0)
        .unwrap_or(DEFAULT_HEARTBEAT_MS);
    let replay_only = params.get("replayOnly").and_then(Value::as_bool) == Some(true);
    Ok(Request {
        name: name.to_string(),
        channel,
        id,
        filter: FollowFilter {
            kind: text("kind"),
            from: text("from"),
            pattern: text("pattern"),
            group: text("group"),
            peer: text("peer"),
        },
        opts: FollowOptions {
            after,
            lookback_ms,
            bounded: bounded || replay_only,
            heartbeat_ms,
        },
    })
}

/// `(eventId, timestamp, data, cursor)` for one followed item.
fn event_body(client: &str, ev: &FollowEvent) -> Option<(String, String, Value, u64)> {
    let now = rfc3339(roger::now_unix_ms().unwrap_or(0));
    let wall = |hlc: i64| rfc3339(hlc >> 16);
    Some(match ev {
        FollowEvent::Mail {
            position, delivery, ..
        } => {
            let ts = delivery
                .record
                .get("hlc")
                .and_then(roger::Value::as_i64)
                .map_or(now, wall);
            (
                format!("mail:{client}:{}", delivery.seq),
                ts,
                delivery_json(delivery),
                *position,
            )
        }
        FollowEvent::Gap {
            position,
            group,
            from_article,
            through_article,
            hlc,
            gap,
            ..
        } => (
            format!("gap:{group}:{from_article}-{through_article}"),
            wall(*hlc),
            json!({
                "group": group,
                "from_article": from_article,
                "through_article": through_article,
                "hlc": hlc,
                "proof": to_json(gap),
            }),
            *position,
        ),
        FollowEvent::Board {
            position,
            peer,
            article,
            board,
            ..
        } => (
            format!("board:{peer}:{article}"),
            now,
            json!({"peer": peer, "article": article, "board": to_json(board)}),
            *position,
        ),
        FollowEvent::Transfer {
            item_id,
            position,
            transfer,
        } => {
            let task = item_id
                .strip_prefix("transfer:")
                .and_then(|rest| rest.rsplit_once(':'))
                .map_or(item_id.as_str(), |(key, _)| key);
            let ts = transfer
                .get("updated_ms")
                .and_then(roger::Value::as_i64)
                .map_or(now, rfc3339);
            (
                format!("task:{task}:{position}"),
                ts,
                json!({"taskId": task, "transfer": to_json(transfer)}),
                *position,
            )
        }
        FollowEvent::Article {
            position, article, ..
        } => (
            format!("article:{}:{}", article.group, article.article),
            now,
            json!({"group": article.group, "article": article.article, "from": article.from, "mail": article.mail}),
            *position,
        ),
        FollowEvent::Scanned { .. } | FollowEvent::Done { .. } => return None,
    })
}

fn notification(method: &str, id: &Value, mut params: Value) -> Value {
    params["_meta"] = json!({META_SUBSCRIPTION_ID: id});
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

/// `events/stream`: attach a native follow and stream notifications on `sink`
/// until the client leaves (sink closed), a bounded replay completes, or an error.
pub(crate) async fn stream(engine: &Arc<McpEngine>, id: Value, params: Value, sink: Sink) -> Reply {
    let req = match parse(&params, false) {
        Ok(r) => r,
        Err((code, msg)) => return Reply::Now(rpc_error(&id, code, msg)),
    };
    let engine2 = engine.clone();
    let id2 = id.clone();
    let handle = tokio::spawn(async move {
        let id = id2;
        let fail = |code: &str, reason: String| {
            let _ = sink.send(notification(
                "notifications/events/terminated",
                &id,
                json!({"reason": "error", "message": format!("{code}: {reason}")}),
            ));
            let _ = sink.send(rpc_error(
                &id,
                crate::INTERNAL_ERROR,
                format!("{code}: {reason}"),
            ));
        };
        let client = match engine2.client(&req.id).await {
            Ok(c) => c,
            Err(e) => return fail(e.code().unwrap_or("unavailable"), e.to_string()),
        };
        let (active, mut follow) = match client.follow(req.channel, req.filter, req.opts).await {
            Ok(v) => v,
            Err(e) => return fail(e.code().unwrap_or("unavailable"), e.to_string()),
        };
        let watermark = active.watermark.to_string();
        if sink
            .send(notification(
                "notifications/events/active",
                &id,
                json!({
                    "name": req.name,
                    "cursor": active.after.to_string(),
                    "watermarkCursor": watermark,
                    "truncated": active.truncated,
                }),
            ))
            .is_err()
        {
            return;
        }
        loop {
            let ev = match follow.next().await {
                Ok(Some(ev)) => ev,
                Ok(None) => return,
                Err(e) => return fail(e.code().unwrap_or("unavailable"), e.to_string()),
            };
            let sent = match &ev {
                FollowEvent::Scanned { position } => sink.send(notification(
                    "notifications/events/heartbeat",
                    &id,
                    json!({"name": req.name, "cursor": position.to_string()}),
                )),
                FollowEvent::Done { position } => {
                    let _ = sink.send(notification(
                        "notifications/events/terminated",
                        &id,
                        json!({"reason": "complete", "cursor": position.to_string()}),
                    ));
                    let _ = sink.send(rpc_result(
                        &id,
                        json!({"cursor": position.to_string(), "watermarkCursor": watermark}),
                    ));
                    return;
                }
                other => {
                    let Some((event_id, timestamp, data, cursor)) = event_body(client.id(), other)
                    else {
                        continue;
                    };
                    sink.send(notification(
                        "notifications/events/event",
                        &id,
                        json!({
                            "eventId": event_id,
                            "name": req.name,
                            "timestamp": timestamp,
                            "data": data,
                            "cursor": cursor.to_string(),
                        }),
                    ))
                }
            };
            if sent.is_err() {
                // The caller left; dropping the follow detaches it.
                return;
            }
        }
    });
    engine.register_stream(&id, &handle);
    Reply::Stream
}

/// `events/poll`: a bounded replay returned as one result.
pub(crate) async fn poll(engine: &Arc<McpEngine>, params: &Value) -> Result<Value, (i64, String)> {
    let req = parse(params, true)?;
    let internal = |e: roger::Error| (crate::INTERNAL_ERROR, e.to_string());
    let client = engine.client(&req.id).await.map_err(internal)?;
    let (active, mut follow) = client
        .follow(req.channel, req.filter, req.opts)
        .await
        .map_err(internal)?;
    let mut events = Vec::new();
    let mut cursor = active.after;
    while let Some(ev) = follow.next().await.map_err(internal)? {
        match &ev {
            FollowEvent::Done { position } => {
                cursor = *position;
                break;
            }
            FollowEvent::Scanned { position } => cursor = *position,
            other => {
                if let Some((event_id, timestamp, data, pos)) = event_body(client.id(), other) {
                    cursor = pos;
                    events.push(json!({
                        "eventId": event_id,
                        "name": req.name,
                        "timestamp": timestamp,
                        "data": data,
                        "cursor": pos.to_string(),
                    }));
                    if events.len() >= POLL_MAX_EVENTS {
                        break;
                    }
                }
            }
        }
    }
    Ok(json!({
        "events": events,
        "cursor": cursor.to_string(),
        "watermarkCursor": active.watermark.to_string(),
        "hasMore": cursor < active.watermark,
    }))
}
