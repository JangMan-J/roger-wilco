//! `SEP-3415` push events over native `follow` (`protocol.md` §6,
//! `implementation.md` §4.2): `events/list`, the long-lived `events/stream`
//! (`cursor` ↔ `after`, `replayOnly` ↔ `bounded`, `maxAgeMs` only without a
//! cursor), and the bounded `events/poll`. Every notification names its stream by
//! `_meta["io.modelcontextprotocol/subscriptionId"]` = the request id.

use crate::protocol::{invalid, page};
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

const CHANNELS: [(&str, &str, &str); 5] = [
    (
        "roger.article",
        "articles",
        "Verified articles of a locally held group. Supply group; cursor is the article number.",
    ),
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

fn schema(channel: &str, default_id: bool) -> Value {
    let mut fields = json!({"id":{"type":"string","minLength":1}});
    let mut required = Vec::new();
    if !default_id {
        required.push("id");
    }
    match channel {
        "mail" => {
            fields["kind"] = json!({"type":"string","enum":["direct","group"]});
            fields["from"] = json!({"type":"string","pattern":"^[0-9a-f]{64}$"});
            fields["pattern"] = json!({"type":"string","minLength":1});
        }
        "gap" => {
            fields["group"] = json!({"type":"string","minLength":1});
            fields["pattern"] = json!({"type":"string","minLength":1});
        }
        "board" => fields["peer"] = fields["id"].clone(),
        "articles" => {
            fields["group"] = json!({"type":"string","minLength":1});
            required.push("group");
        }
        _ => {}
    }
    json!({"type":"object","properties":fields,"required":required,"additionalProperties":false})
}

pub(crate) fn list(params: &Value, default_id: bool) -> crate::protocol::Result {
    page(
        params,
        "events",
        CHANNELS
            .iter()
            .map(|(name, channel, description)| {
                json!({
                    "name": name, "description": description, "delivery": ["push", "poll"],
                    "inputSchema": schema(channel, default_id),
                })
            })
            .collect(),
    )
}

struct Request {
    name: String,
    channel: &'static str,
    id: String,
    filter: FollowFilter,
    opts: FollowOptions,
}

fn parse(
    params: &Value,
    bounded: bool,
    default_id: Option<&str>,
) -> Result<Request, (i64, String)> {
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
    let mut args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    if !args.is_object() {
        return Err(invalid("arguments must be an object"));
    }
    if args.get("id").is_none() {
        args["id"] = json!(default_id.ok_or_else(|| invalid("arguments.id is required"))?);
    }
    if !jsonschema::is_valid(&schema(channel, false), &args) {
        return Err(invalid("invalid event arguments"));
    }
    let id = args["id"].as_str().unwrap().to_string();
    let text = |k: &str| args.get(k).and_then(Value::as_str).map(str::to_string);
    let after = match params.get("cursor") {
        None | Some(Value::Null) => None,
        Some(Value::String(s)) => Some(
            s.parse::<i64>()
                .ok()
                .filter(|n| *n >= 0 && s.bytes().all(|b| b.is_ascii_digit()))
                .ok_or_else(|| bad("cursor must be a decimal position"))? as u64,
        ),
        Some(_) => return Err(bad("cursor must be a string")),
    };
    // A saved cursor wins; maxAgeMs only bounds the initial lookback.
    let lookback_ms = match (after, params.get("maxAgeMs")) {
        (None, Some(n)) => Some(
            n.as_i64()
                .filter(|n| *n >= 0)
                .ok_or_else(|| invalid("maxAgeMs must be nonnegative"))?,
        ),
        _ => None,
    };
    let heartbeat_ms = match params.get("heartbeatMs") {
        None => DEFAULT_HEARTBEAT_MS,
        Some(n) => n
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("heartbeatMs must be positive"))?
            .clamp(100, 60_000),
    };
    let replay_only = match params.get("replayOnly") {
        None => false,
        Some(v) => v
            .as_bool()
            .ok_or_else(|| invalid("replayOnly must be boolean"))?,
    };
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
            crate::tools::article_json(article),
            *position,
        ),
        FollowEvent::Scanned { .. } | FollowEvent::Done { .. } => return None,
    })
}

pub(crate) fn notification(method: &str, id: &Value, mut params: Value) -> Value {
    params["_meta"] = json!({META_SUBSCRIPTION_ID: id});
    json!({"jsonrpc": "2.0", "method": method, "params": params})
}

/// `events/stream`: attach a native follow and stream notifications on `sink`
/// until the client leaves (sink closed), a bounded replay completes, or an error.
pub(crate) async fn stream(engine: &Arc<McpEngine>, id: Value, params: Value, sink: Sink) -> Reply {
    let mut req = match parse(&params, false, engine.event_id.as_deref()) {
        Ok(r) => r,
        Err((code, msg)) => return Reply::Now(rpc_error(&id, code, msg)),
    };
    let engine2 = engine.clone();
    let handle = tokio::spawn(async move {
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
        if let Some(peer) = &req.filter.peer {
            match roger::resolve_address(
                &engine2.data_dir,
                &engine2.socket,
                roger::AddressKind::Peer,
                peer,
            )
            .await
            {
                Ok(id) => req.filter.peer = Some(id),
                Err(e) => return fail("invalid_frame", e.to_string()),
            }
        }
        let heartbeat_ms = req.opts.heartbeat_ms;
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
                    "heartbeatMs": heartbeat_ms,
                    "watermarkCursor": watermark,
                    "truncated": active.truncated,
                }),
            ))
            .is_err()
        {
            return;
        }
        loop {
            let ev = match tokio::select! {
                _ = sink.closed() => return,
                item = follow.next() => item,
            } {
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
    Reply::Stream(handle)
}

/// `events/poll`: a bounded replay returned as one result.
pub(crate) async fn poll(engine: &Arc<McpEngine>, params: &Value) -> Result<Value, (i64, String)> {
    let mut req = parse(params, true, engine.event_id.as_deref())?;
    if let Some(peer) = &req.filter.peer {
        req.filter.peer = Some(
            roger::resolve_address(
                &engine.data_dir,
                &engine.socket,
                roger::AddressKind::Peer,
                peer,
            )
            .await
            .map_err(|e| invalid(e.to_string()))?,
        );
    }
    let max = match params.get("maxEvents") {
        None => POLL_MAX_EVENTS,
        Some(n) => n
            .as_u64()
            .filter(|n| *n > 0)
            .ok_or_else(|| invalid("maxEvents must be positive"))?
            .min(POLL_MAX_EVENTS as u64) as usize,
    };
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
                    if events.len() >= max {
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
        "truncated": active.truncated,
        "nextPollMs": if cursor < active.watermark { 0 } else { 1000 },
    }))
}
