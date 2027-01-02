//! Static `tools/list` (identical whether or not `owner.key` is mounted) and
//! `tools/call` dispatch onto `roger` primitives (`implementation.md` §4.2).

use crate::{
    McpEngine, from_json,
    protocol::{self, invalid},
    subscriptions::Change,
    to_json,
};
use roger::{
    Client, Destination, MailClaimRef, OfferOptions, OfferOutcome, OwnerAuthority, Payload,
    Value as RValue, compact_mail_record,
};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::LazyLock;

fn id_prop() -> Value {
    json!({"type":"string","minLength":1,"description":"Local nickname, unique hex prefix (8+ digits), or id32."})
}

// Stable, action-independent result fields. Additional fields carry the
// original signed records and proofs; those are deliberately not rewritten.
fn output_schema(name: &str) -> Value {
    let (fields, required): (&[(&str, &str)], &[&str]) = match name {
        "identity" => (
            &[
                ("identities", "array"),
                ("owner_key", "boolean"),
                ("home_peer", "string"),
                ("key_seq", "integer"),
            ],
            &[],
        ),
        "who" => (&[("clients", "array")], &["clients"]),
        "status" => (
            &[
                ("state", "string"),
                ("admitted", "array"),
                ("clients", "array"),
            ],
            &["state"],
        ),
        "pass" => (
            &[
                ("uri", "string"),
                ("code", "string"),
                ("expires_ms", "integer"),
            ],
            &["uri", "expires_ms"],
        ),
        "join" => (
            &[("peer", "string"), ("state", "string")],
            &["peer", "state"],
        ),
        "leave" => (
            &[("removed", "array"), ("state", "string")],
            &["removed", "state"],
        ),
        "peers" => (
            &[
                ("self", "string"),
                ("admitted", "array"),
                ("boards", "array"),
            ],
            &["boards", "admitted"],
        ),
        "send" => (
            &[
                ("mail", "string"),
                ("status", "string"),
                ("proof", "object"),
                ("envelope_sha256", "string"),
            ],
            &["id", "mail", "status", "proof"],
        ),
        "inbox" => (
            &[
                ("messages", "array"),
                ("next_after", "integer"),
                ("high_water", "integer"),
                ("has_more", "boolean"),
            ],
            &["id", "messages", "high_water", "has_more"],
        ),
        "ack" => (
            &[("settled_through", "integer")],
            &["id", "settled_through"],
        ),
        "receipt" => (
            &[
                ("from", "string"),
                ("mail", "string"),
                ("settlements", "array"),
                ("has_more", "boolean"),
            ],
            &["id", "from", "mail"],
        ),
        "blob" => (
            &[
                ("root_sha256", "string"),
                ("path", "string"),
                ("total_bytes", "integer"),
                ("offset", "integer"),
                ("length", "integer"),
                ("data_base64", "string"),
            ],
            &["id"],
        ),
        "group" => (
            &[
                ("articles", "array"),
                ("groups", "array"),
                ("patterns", "array"),
                ("proof", "object"),
            ],
            &["id"],
        ),
        "offer" => (&[("opening", "object"), ("publication", "object")], &["id"]),
        _ => unreachable!(),
    };
    let mut properties = json!({"id":id_prop(),"error":{"type":"object","required":["code","reason"],
        "properties":{"code":{"type":"string"},"reason":{"type":"string"}}}});
    for &(key, kind) in fields {
        properties[key] = json!({"type":kind});
    }
    let success = match name {
        "identity" => {
            json!({"anyOf":[{"required":["identities","owner_key"]},{"required":["id","key_seq"]},{"required":["removed"]},{"required":["client"]}]})
        }
        "blob" => {
            json!({"required":["id"],"anyOf":[{"required":["path","total_bytes"]},{"required":["offset","length","data_base64"]}]})
        }
        _ => json!({"required":required}),
    };
    json!({"type":"object","properties":properties,"anyOf":[success,{"required":["error"]}]})
}

struct Definition {
    descriptor: Value,
    input: jsonschema::Validator,
    output: jsonschema::Validator,
}

static CATALOG: LazyLock<Vec<Definition>> = LazyLock::new(|| {
    definitions()
        .into_iter()
        .map(|descriptor| Definition {
            input: jsonschema::validator_for(&descriptor["inputSchema"])
                .expect("static tool input schema"),
            output: jsonschema::validator_for(&descriptor["outputSchema"])
                .expect("static tool output schema"),
            descriptor,
        })
        .collect()
});

pub(crate) fn list() -> Vec<Value> {
    CATALOG.iter().map(|t| t.descriptor.clone()).collect()
}

fn tool(name: &str, description: &str, properties: Value, required: &[&str]) -> Value {
    let mut input = json!({"type": "object", "properties": properties, "required": required, "additionalProperties":false});
    match name {
        "send" => {
            input["allOf"] = json!([
                {"oneOf":[{"required":["to"]},{"required":["group"]}]},
                {"oneOf":[{"required":["body"]},{"required":["file"]},{"required":["root_sha256"]}]}
            ])
        }
        "ack" => input["oneOf"] = json!([{"required":["seq"]},{"required":["through_seq"]}]),
        "blob" => {
            input["oneOf"] = json!([
                {"required":["path"],"not":{"anyOf":[{"required":["offset"]},{"required":["length"]}]}},
                {"required":["offset","length"],"not":{"required":["path"]}}
            ])
        }
        _ => {}
    }
    json!({
        "name": name,
        "description": description,
        "inputSchema": input,
        "outputSchema": output_schema(name),
    })
}

/// The static tool catalog.
fn definitions() -> Vec<Value> {
    let s = |d: &str| json!({"type": "string", "description": d});
    let n = |d: &str| json!({"type": "integer", "minimum": 0, "maximum": 9007199254740991_i64, "description": d});
    vec![
        tool(
            "status",
            "Inspect the local peer status without changing admission.",
            json!({"id":id_prop()}),
            &[],
        ),
        tool(
            "identity",
            "List, create, reuse by nick, rotate or remove a mailbox. Unfiltered prune deletes all eligible disconnected mailboxes, including persistent keys and local history.",
            json!({
                "action": {"type": "string", "enum": ["list","create","use","rotate","remove","prune"]},
                "id": id_prop(),
                "nick": s("Nickname for create, use or prune."),
                "force":{"type":"boolean"}, "unused_for_ms":n("Minimum time since last authentication for pruning."),
            }),
            &["action"],
        ),
        tool(
            "pass",
            "Open a one-shot pass on the home peer (requires the mounted owner key).",
            json!({"ttl_ms": n("Pass lifetime in milliseconds.")}),
            &[],
        ),
        tool(
            "join",
            "Redeem a pass to pair the home peer with another peer. Asks for the pass when omitted.",
            json!({"id": id_prop(), "pass": s("<slot>-<phrase> or rpp://host[:port]/<slot>-<phrase>.")}),
            &[],
        ),
        tool(
            "leave",
            "Remove one or all peer admissions (requires the mounted owner key).",
            json!({"peer": s("Peer id32; omit to remove all.")}),
            &[],
        ),
        tool(
            "peers",
            "Show peers, reconnect, or set a local alias.",
            json!({"id": id_prop(),"peer":s("Peer id, prefix or alias."),"alias":s("New local alias."),"reconnect":{"type":"boolean"}}),
            &[],
        ),
        tool(
            "who",
            "List client handles, presence and local ACP listeners.",
            json!({"reconnect":{"type":"boolean"}}),
            &[],
        ),
        tool(
            "send",
            "Sign, store and send direct Mail (`to`) or a group post (`group`). Text up to 16,384 bytes goes inline; larger files run as a task.",
            json!({
                "id": id_prop(),
                "as":id_prop(),
                "force": {"type":"boolean","description":"Allow sending to a local ACP listener."},
                "to": s("Recipient id, prefix, nick or nick@peer."),
                "group": s("Concrete group <peer>.<name>."),
                "body": s("Text body."),
                "file": s("Local file path."),
                "root_sha256": s("Existing blob root."),
                "mail": s("Mail ID (1-128 ASCII, no '/')."),
                "headers": {"type": "array", "items": {"type": "array", "items": {"type": "string"}, "minItems": 2, "maxItems": 2}},
                "claim": {"type": "object", "properties": {"host": {"type": "string"}, "issuer": {"type": "string"}, "offer": {"type": "string"}}},
            }),
            &[],
        ),
        tool(
            "inbox",
            "Read a non-settling mailbox page; verified items are stored locally so they can be acknowledged.",
            json!({"id": id_prop(), "after": n("Read after this sequence."), "limit": n("1-200 items.")}),
            &[],
        ),
        tool(
            "ack",
            "Settle stored deliveries at the home peer (`seq`, or the contiguous prefix through `through_seq`).",
            json!({"id": id_prop(), "seq": n("One sequence."), "through_seq": n("Contiguous prefix end.")}),
            &[],
        ),
        tool(
            "receipt",
            "Read the signed receipt for a Mail identity at its accepting authority.",
            json!({
                "id": id_prop(),
                "from": s("Author id32."),
                "mail": s("Mail ID."),
                "authority": s("Accepting peer id32 (default: home peer)."),
                "after_recipient": s("Settlement page cursor."),
            }),
            &["from", "mail"],
        ),
        tool(
            "blob",
            "Export a verified blob to `path` (runs as a task) or read a bounded slice.",
            json!({
                "id": id_prop(),
                "root_sha256": s("Blob root."),
                "path": s("Destination file path."),
                "offset": n("Slice offset."),
                "length": {"type": "integer", "minimum": 1, "maximum": 65536},
                "authority": s("Peer holding the blob."),
            }),
            &["root_sha256"],
        ),
        tool(
            "group",
            "Create, list, read, subscribe to, or acknowledge gaps in groups.",
            json!({
                "id": id_prop(),
                "action": {"type": "string", "enum": ["create", "list", "articles", "subscribe", "unsubscribe", "subscriptions", "ack_gap"]},
                "group": s("Concrete group."),
                "name": s("Local name for create."),
                "pattern": s("Subscription pattern <peer>.<seg|*>..."),
                "op_id": s("Operation ID for create."),
                "peer": s("List groups at this peer."),
                "prefix": s("List filter."),
                "after": n("Articles after."),
                "limit": n("1-500 articles."),
                "through_article": n("Gap acknowledged through."),
            }),
            &["action"],
        ),
        tool(
            "offer",
            "Open, claim or close an offer at a decision host, or read its status. Opening can attach one body or blob and optionally publish a listing to a destination group.",
            json!({
                "id": id_prop(),
                "action": {"type": "string", "enum": ["open", "claim", "close", "status"]},
                "host": s("Decision host peer id32."),
                "op_id": s("Operation ID."),
                "issuer": s("Offer issuer id32."),
                "offer": s("Offer ID."),
                "from": s("Status: operation author (default: issuer or id)."),
                "ttl_ms": n("Claim validity duration."),
                "body": s("Open: optional text body (<= 16,384 bytes inline, else blob)."),
                "file": s("Open: optional local file path (large files run as a task when declared)."),
                "root_sha256": s("Open: optional existing blob root."),
                "group": s("Open: optional destination group <peer>.<name>; naming a group publishes a listing there by default."),
                "publish": {"type": "boolean", "description": "Open: publish listing article to group (default: true when group is named)."},
                "mail": s("Open: optional Mail ID for the listing article (reused on retry)."),
            }),
            &["action", "host"],
        ),
    ]
}

/// A tool failure reported in-band (`isError: true`).
pub(crate) struct ToolError {
    code: String,
    reason: String,
}

impl From<roger::Error> for ToolError {
    fn from(e: roger::Error) -> Self {
        Self {
            code: e.code().unwrap_or("unavailable").to_string(),
            reason: e.to_string(),
        }
    }
}

impl From<std::io::Error> for ToolError {
    fn from(e: std::io::Error) -> Self {
        roger::Error::from(e).into()
    }
}

fn bad(reason: impl Into<String>) -> ToolError {
    ToolError {
        code: "invalid_frame".into(),
        reason: reason.into(),
    }
}

type ToolResult = Result<Value, ToolError>;

pub(crate) fn text_result(mut structured: Value) -> Value {
    // The native store sorts object keys. Keep the JSON text identical before
    // and after restoring a task, even with serde_json's preserve_order feature.
    structured.sort_all_objects();
    json!({
        "content": [{"type": "text", "text": structured.to_string()}],
        "structuredContent": structured,
        "isError": false,
    })
}

fn error_result(id: Option<&str>, e: ToolError) -> Value {
    let mut structured = json!({"error": {"code": e.code, "reason": e.reason}});
    if let Some(id) = id {
        structured["id"] = json!(id);
    }
    json!({
        "content": [{"type": "text", "text": format!("{}: {}", e.code, e.reason)}],
        "structuredContent": structured,
        "isError": true,
    })
}

pub(crate) fn arg_str<'a>(args: &'a Value, key: &str) -> Option<&'a str> {
    args.get(key)
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

pub(crate) fn arg_u64(args: &Value, key: &str) -> Result<Option<u64>, ToolError> {
    match args.get(key) {
        None | Some(Value::Null) => Ok(None),
        Some(v) => v
            .as_u64()
            .map(Some)
            .ok_or_else(|| bad(format!("{key} must be a nonnegative integer"))),
    }
}

fn need<'a>(args: &'a Value, key: &str) -> Result<&'a str, ToolError> {
    arg_str(args, key).ok_or_else(|| bad(format!("{key} is required")))
}

fn with_id(id: &str, mut v: Value) -> Value {
    if let Value::Object(map) = &mut v {
        map.insert("id".into(), json!(id));
        v
    } else {
        json!({"id": id, "result": v})
    }
}

/// `tools/call`: run the named tool and return an MCP tool result.
pub(crate) async fn call(engine: &Arc<McpEngine>, params: &Value) -> protocol::Result {
    let name = protocol::required(params, "name")?;
    let tool = CATALOG
        .iter()
        .find(|d| d.descriptor["name"] == name)
        .ok_or_else(|| invalid("unknown tool"))?;
    let empty = json!({});
    let args = params.get("arguments").unwrap_or(&empty);
    if let Err(e) = tool.input.validate(args) {
        return Err(invalid(format!(
            "invalid {name} arguments at {}",
            e.instance_path()
        )));
    }
    if params.get("requestState").is_some() || params.get("inputResponses").is_some() {
        if name != "join" {
            return Err(invalid("unexpected elicitation response"));
        }
        engine.joins.consume(params, args)?;
    }
    let result = execute(engine, params).await;
    if result.get("resultType").is_none() && result["isError"] != true {
        let output = &result["structuredContent"];
        if !tool.output.is_valid(output) {
            return Err((crate::INTERNAL_ERROR, format!("invalid {name} result")));
        }
        match name {
            "identity"
                if matches!(
                    args["action"].as_str(),
                    Some("create" | "use" | "remove" | "prune")
                ) =>
            {
                let _ = engine.changes.send(Change::ResourceList);
            }
            "ack" => {
                let _ = engine.changes.send(Change::Updated(format!(
                    "roger://{}/inbox",
                    output["id"].as_str().unwrap()
                )));
            }
            _ => {}
        }
    }
    Ok(result)
}

async fn execute(engine: &Arc<McpEngine>, params: &Value) -> Value {
    let name = params.get("name").and_then(Value::as_str).unwrap_or("");
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| json!({}));
    let id = arg_str(&args, "id").map(str::to_string);
    let caps = crate::request_caps(params);
    let outcome = match name {
        "identity" => identity(engine, &args).await,
        "status" => status(engine, &args).await,
        "pass" => pass(engine, &args).await,
        "join" => return join(engine, params, &args, caps).await,
        "leave" => leave(engine, &args).await,
        "peers" => peers(engine, &args).await,
        "who" => who(engine, &args).await,
        "send" => send(engine, &args, caps).await,
        "inbox" => inbox(engine, &args).await,
        "ack" => ack(engine, &args).await,
        "receipt" => receipt(engine, &args).await,
        "blob" => blob(engine, &args, caps).await,
        "group" => group(engine, &args).await,
        "offer" => offer(engine, &args, caps).await,
        other => Err(bad(format!("unknown tool {other}"))),
    };
    match outcome {
        // A `CreateTaskResult` is the whole result, not tool content.
        Ok(v) if v.get("resultType").and_then(Value::as_str) == Some("task") => v,
        Ok(structured) => text_result(structured),
        Err(e) => error_result(id.as_deref(), e),
    }
}

async fn client_for(
    engine: &Arc<McpEngine>,
    args: &Value,
) -> Result<(String, Arc<Client>), ToolError> {
    let client = match arg_str(args, "id").or(engine.event_id.as_deref()) {
        Some(id) => engine.client(id).await?,
        None => {
            let id = roger::default_identity(&engine.data_dir, &engine.socket).await?;
            engine.client(&id).await?
        }
    };
    Ok((client.id().to_owned(), client))
}

async fn owner(engine: &Arc<McpEngine>) -> Result<OwnerAuthority, ToolError> {
    if !engine.owner_key_present() {
        return Err(ToolError {
            code: "unauthorized".into(),
            reason: "this action requires the mounted owner key".into(),
        });
    }
    Ok(OwnerAuthority::open(&engine.data_dir, &engine.socket).await?)
}

async fn identity(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    match need(args, "action")? {
        "list" => {
            let ids = roger::list_identities(&engine.data_dir, Some(&engine.socket)).await?;
            let ids: Vec<Value> = ids
                .into_iter()
                .map(|i| {
                    json!({"id": i.id, "key_seq": i.key_seq, "home_peer": i.home_peer, "nick": i.nick})
                })
                .collect();
            Ok(json!({"identities": ids, "owner_key": engine.owner_key_present()}))
        }
        "prune" => {
            if args.get("id").is_some() || args["force"] == true || args["nick"] == "" {
                return Err(bad(
                    "prune accepts a non-empty nick or unused_for_ms, not id or force",
                ));
            }
            let before = arg_u64(args, "unused_for_ms")?
                .map(|age| roger::now_unix_ms().map(|now| now - age as i64))
                .transpose()?;
            Ok(to_json(
                &roger::prune_identities(
                    &engine.data_dir,
                    &engine.socket,
                    arg_str(args, "nick"),
                    before,
                )
                .await?,
            ))
        }
        "remove" => {
            let id = roger::resolve_address(
                &engine.data_dir,
                &engine.socket,
                roger::AddressKind::Local,
                need(args, "id")?,
            )
            .await?;
            let force = args["force"] == true;
            let mut pool = engine.clients.lock().await;
            if let Some(client) = pool.remove(&id) {
                match Arc::try_unwrap(client) {
                    Ok(client) => {
                        drop(pool);
                        return Ok(to_json(&client.unenroll(force).await?));
                    }
                    Err(client) => {
                        pool.insert(id, client);
                        return Err(
                            roger::Error::local("conflict", "active streams or transfers").into(),
                        );
                    }
                }
            }
            drop(pool);
            Ok(to_json(
                &roger::remove_identity(&engine.data_dir, &engine.socket, &id, force, None).await?,
            ))
        }
        "use" | "create" => {
            let client = if args["action"] == "use" {
                engine.use_nick(need(args, "nick")?).await?
            } else {
                engine
                    .adopt(
                        Client::create_with_nick(
                            &engine.data_dir,
                            &engine.socket,
                            arg_str(args, "nick"),
                        )
                        .await?,
                    )
                    .await
            };
            Ok(
                json!({"id": client.id(), "home_peer": client.home_peer(), "key_seq": client.key_seq()}),
            )
        }
        "rotate" => {
            let id = roger::resolve_address(
                &engine.data_dir,
                &engine.socket,
                roger::AddressKind::Local,
                need(args, "id")?,
            )
            .await?;
            let mut client = engine.take(&id).await?;
            let key_seq = client.rotate().await?;
            engine.adopt(client).await;
            Ok(json!({"id": id, "key_seq": key_seq}))
        }
        other => Err(bad(format!("unknown identity action {other}"))),
    }
}

async fn pass(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    let owner = owner(engine).await?;
    let ttl = arg_u64(args, "ttl_ms")?.map(|n| n as i64);
    Ok(to_json(&owner.open_pass(ttl).await?))
}

/// `join`: when `pass` is omitted, return an MRTR input request (`SEP-2322`)
/// asking for it; the retry carries `inputResponses.pass` and the echoed
/// `requestState`. Signs with the owner key when mounted, else the client `id`.
async fn join(engine: &Arc<McpEngine>, params: &Value, args: &Value, caps: crate::Caps) -> Value {
    let id = arg_str(args, "id").map(str::to_string);
    let supplied = arg_str(args, "pass").map(str::to_string).or_else(|| {
        let response = params.get("inputResponses")?.get("pass")?;
        if response
            .get("action")
            .and_then(Value::as_str)
            .unwrap_or("accept")
            != "accept"
        {
            return None;
        }
        response
            .get("content")
            .and_then(|c| c.get("pass"))
            .and_then(Value::as_str)
            .map(str::to_string)
    });
    let declined = params
        .get("inputResponses")
        .and_then(|r| r.get("pass"))
        .and_then(|r| r.get("action"))
        .and_then(Value::as_str)
        .is_some_and(|a| a != "accept");
    let Some(pass) = supplied else {
        if declined {
            return error_result(
                id.as_deref(),
                bad("join needs a pass; the request was declined"),
            );
        }
        // Only a caller that declared elicitation gets an input request.
        if !caps.elicitation {
            return error_result(
                id.as_deref(),
                bad("join needs a pass: give `pass`, or declare elicitation to be asked for it"),
            );
        }
        let state = match engine.joins.issue(args) {
            Ok(state) => state,
            Err(e) => return error_result(id.as_deref(), bad(e)),
        };
        return json!({
            "resultType": "input_required",
            "inputRequests": {
                "pass": {
                    "method": "elicitation/create",
                    "params": {
                        "mode": "form",
                        "message": "Enter the pass (<slot>-<phrase> or rpp://host[:port]/<slot>-<phrase>) opened by the other peer's owner.",
                        "requestedSchema": {
                            "type": "object",
                            "properties": {"pass": {"type": "string", "title": "Pass"}},
                            "required": ["pass"],
                        },
                    },
                },
            },
            "requestState": state,
        });
    };
    let outcome: ToolResult = async {
        let joined = if engine.owner_key_present() {
            owner(engine).await?.join(&pass).await?
        } else {
            let (_, client) = client_for(engine, args).await?;
            client.join(&pass).await?
        };
        Ok(to_json(&joined))
    }
    .await;
    match outcome {
        Ok(v) => text_result(match &id {
            Some(id) => with_id(id, v),
            None => v,
        }),
        Err(e) => error_result(id.as_deref(), e),
    }
}

async fn leave(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    let owner = owner(engine).await?;
    let peer = match arg_str(args, "peer") {
        Some(name) => Some(
            roger::resolve_address(
                &engine.data_dir,
                &engine.socket,
                roger::AddressKind::Peer,
                name,
            )
            .await?,
        ),
        None => None,
    };
    Ok(to_json(&owner.leave(peer.as_deref()).await?))
}

async fn status(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    if arg_str(args, "id").is_some() {
        let client = Client::reader(&engine.data_dir, &engine.socket, arg_str(args, "id")).await?;
        return Ok(to_json(&client.status().await?));
    }
    Ok(to_json(
        &roger::daemon_status(&engine.data_dir, &engine.socket).await?,
    ))
}

async fn who(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    let clients = roger::directory(&engine.data_dir, &engine.socket, args["reconnect"] == true)
        .await?
        .into_iter()
        .map(|a| {
            json!({
                "id": a.id, "nick": a.nick, "handle": a.handle(),
                "alias": a.alias, "peer": a.peer, "connected": a.connected,
                "acp_serving": a.acp_serving,
            })
        })
        .collect::<Vec<_>>();
    Ok(json!({"clients": clients, "self": roger::hostname(), "default_id": engine.event_id}))
}

async fn peers(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    if let Some(alias) = arg_str(args, "alias") {
        roger::alias_peer(&engine.data_dir, &engine.socket, need(args, "peer")?, alias).await?;
    }
    if args["reconnect"] == true {
        return Ok(to_json(
            &roger::reconnect(&engine.data_dir, &engine.socket, None, None).await?,
        ));
    }
    let client = Client::reader(&engine.data_dir, &engine.socket, arg_str(args, "id")).await?;
    let peers = to_json(&client.peers().await?);
    Ok(if arg_str(args, "id").is_some() {
        with_id(client.id(), peers)
    } else {
        peers
    })
}

fn parse_headers(args: &Value) -> Result<Vec<(String, String)>, ToolError> {
    match args.get("headers") {
        None | Some(Value::Null) => Ok(Vec::new()),
        Some(v) => {
            let rv = from_json(v).map_err(bad)?;
            roger::parse_headers_value(Some(&rv)).map_err(|e| bad(e.to_string()))
        }
    }
}

fn parse_claim(args: &Value) -> Result<Option<MailClaimRef>, ToolError> {
    match args.get("claim") {
        None | Some(Value::Null) => Ok(None),
        Some(v) => {
            let rv = from_json(v).map_err(bad)?;
            MailClaimRef::from_value(&rv)
                .map(Some)
                .map_err(|e| bad(e.to_string()))
        }
    }
}

async fn send(engine: &Arc<McpEngine>, args: &Value, caps: crate::Caps) -> ToolResult {
    let (id, client) = if let Some(name) = arg_str(args, "as") {
        if arg_str(args, "id").is_some() {
            return Err(bad("choose id or as"));
        }
        let c = if roger::id_prefix(name) || name.contains('@') {
            engine.client(name).await?
        } else {
            engine.use_nick(name).await?
        };
        (c.id().to_owned(), c)
    } else {
        client_for(engine, args).await?
    };
    let headers = parse_headers(args)?;
    let claim = parse_claim(args)?;
    let mail = arg_str(args, "mail").map(str::to_string);
    let to = match arg_str(args, "to") {
        Some(name) => Some(
            roger::mail_recipient(
                &engine.data_dir,
                &engine.socket,
                name,
                args["force"] == true,
            )
            .await?,
        ),
        None => None,
    };
    let group = arg_str(args, "group").map(str::to_string);
    if let Some(file) = arg_str(args, "file") {
        let path = PathBuf::from(file);
        let size = std::fs::metadata(&path)?.len();
        // A large file runs as a task only for a caller that declared tasks;
        // anyone else waits for the synchronous result below.
        if size > roger::MAX_INLINE_BODY_BYTES as u64 && caps.tasks {
            let mail = mail.unwrap_or_else(crate::tasks::new_mail_id);
            let task = crate::tasks::spawn_send(
                engine,
                client,
                to,
                group,
                path,
                mail.clone(),
                headers,
                claim,
            )?;
            return Ok(engine.tasks.create_result(
                &task,
                json!({"id": id, "mail": mail, "taskId": task, "status": "working"}),
            ));
        }
    }
    let dest = match (&to, &group) {
        (Some(t), None) => Destination::Direct(t),
        (None, Some(g)) => Destination::Group(g),
        _ => unreachable!(),
    };
    let file_path = arg_str(args, "file").map(PathBuf::from);
    let payload = match (
        arg_str(args, "body"),
        &file_path,
        arg_str(args, "root_sha256"),
    ) {
        (Some(b), None, None) => Payload::Body(b),
        (None, Some(p), None) => Payload::File(p),
        (None, None, Some(r)) => Payload::Blob(r),
        _ => return Err(bad("give exactly one of body, file or root_sha256")),
    };
    let proof = client
        .send(dest, payload, mail.as_deref(), &headers, claim.as_ref())
        .await?;
    Ok(send_summary(&id, &proof))
}

pub(crate) fn send_summary(id: &str, proof: &RValue) -> Value {
    let field = |k: &str| proof.get(k).map(to_json).unwrap_or(Value::Null);
    json!({
        "id": id,
        "mail": field("mail"),
        "envelope_sha256": field("envelope_sha256"),
        "status": field("type"),
        "proof": to_json(proof),
    })
}

/// A delivery as MCP data: compact blob descriptor, placement and settlement.
pub(crate) fn delivery_json(d: &roger::Delivery) -> Value {
    let mut v = json!({
        "seq": d.seq,
        "from": d.from,
        "mail": d.mail,
        "envelope_sha256": d.envelope_sha256,
        "settled": d.settled,
        "record": to_json(&compact_mail_record(&d.record)),
    });
    if let Some((group, article)) = &d.placement {
        v["group"] = json!(group);
        v["article"] = json!(article);
    }
    v
}

async fn inbox(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    let (id, client) = client_for(engine, args).await?;
    let after = arg_u64(args, "after")?.unwrap_or(0);
    let limit = arg_u64(args, "limit")?.unwrap_or(50).clamp(1, 200);
    let page = client.pull(after, limit).await?;
    let mut messages = Vec::new();
    for d in &page.messages {
        client.store(d)?;
        messages.push(delivery_json(d));
    }
    Ok(json!({
        "id": id,
        "messages": messages,
        "next_after": page.next_after,
        "high_water": page.high_water,
        "has_more": page.has_more,
    }))
}

async fn ack(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    let (id, client) = client_for(engine, args).await?;
    let settled_through = match (arg_u64(args, "seq")?, arg_u64(args, "through_seq")?) {
        (Some(seq), None) => {
            client.settle_ack(seq).await?;
            seq
        }
        (None, Some(through)) => {
            client.settle_ack_through(through).await?;
            through
        }
        _ => return Err(bad("give exactly one of seq or through_seq")),
    };
    Ok(json!({"id": id, "settled_through": settled_through}))
}

async fn receipt(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    let (id, client) = client_for(engine, args).await?;
    let authority = arg_str(args, "authority")
        .map(str::to_string)
        .unwrap_or_else(|| client.home_peer().to_string());
    let r = client
        .receipt(
            need(args, "from")?,
            need(args, "mail")?,
            &authority,
            arg_str(args, "after_recipient"),
        )
        .await?;
    Ok(with_id(&id, to_json(&r)))
}

async fn blob(engine: &Arc<McpEngine>, args: &Value, caps: crate::Caps) -> ToolResult {
    let (id, client) = client_for(engine, args).await?;
    let root = need(args, "root_sha256")?.to_string();
    let authority = arg_str(args, "authority").map(str::to_string);
    if let Some(path) = arg_str(args, "path") {
        let path = PathBuf::from(path);
        if !caps.tasks {
            return Ok(
                crate::tasks::export_now(&client, &root, authority.as_deref(), &path).await?,
            );
        }
        let task = crate::tasks::spawn_export(engine, client, root.clone(), authority, path)?;
        return Ok(engine.tasks.create_result(
            &task,
            json!({"id": id, "root_sha256": root, "taskId": task, "status": "working"}),
        ));
    }
    let offset = arg_u64(args, "offset")?.ok_or_else(|| bad("give path, or offset and length"))?;
    let length = arg_u64(args, "length")?.ok_or_else(|| bad("give path, or offset and length"))?;
    if !(1..=roger::MAX_BLOB_SLICE_BYTES as u64).contains(&length) {
        return Err(bad("length must be 1..=65536"));
    }
    let bytes = client
        .read_blob_at(&root, authority.as_deref(), offset, length as usize)
        .await?;
    Ok(json!({
        "id": id,
        "offset": offset,
        "length": bytes.len(),
        "data_base64": roger::b64_encode(&bytes),
    }))
}

pub(crate) fn article_json(a: &roger::Article) -> Value {
    json!({
        "group":a.group, "article":a.article, "from":a.from, "mail":a.mail,
        "envelope_sha256":a.envelope_sha256,"record":to_json(&compact_mail_record(&a.record)),
    })
}

async fn group(engine: &Arc<McpEngine>, args: &Value) -> ToolResult {
    let action = need(args, "action")?;
    let (id, client) = if matches!(action, "list" | "articles") {
        let c = Client::reader(
            &engine.data_dir,
            &engine.socket,
            arg_str(args, "id").or(engine.event_id.as_deref()),
        )
        .await?;
        (c.id().to_owned(), Arc::new(c))
    } else {
        client_for(engine, args).await?
    };
    let v = match action {
        "create" => to_json(
            &client
                .create_group(need(args, "name")?, arg_str(args, "op_id"))
                .await?,
        ),
        "list" => {
            let listed = client
                .groups_for_peer(arg_str(args, "peer"), arg_str(args, "prefix"))
                .await?;
            to_json(&listed)
        }
        "articles" => {
            let group = need(args, "group")?;
            let after = arg_u64(args, "after")?.unwrap_or(0);
            let limit = arg_u64(args, "limit")?.unwrap_or(100).clamp(1, 500);
            let arts: Vec<Value> = client
                .articles(group, after, limit)
                .await?
                .iter()
                .map(article_json)
                .collect();
            json!({"articles": arts})
        }
        "subscribe" => to_json(&client.subscribe(need(args, "pattern")?).await?),
        "unsubscribe" => to_json(&client.unsubscribe(need(args, "pattern")?).await?),
        "subscriptions" => json!({"patterns": client.subscriptions().await?}),
        "ack_gap" => {
            let through = arg_u64(args, "through_article")?
                .ok_or_else(|| bad("through_article is required"))?;
            to_json(&client.ack_gap(need(args, "group")?, through).await?)
        }
        other => return Err(bad(format!("unknown group action {other}"))),
    };
    Ok(with_id(&id, v))
}

pub(crate) fn offer_open_summary(id: &str, outcome: &OfferOutcome, has_group: bool) -> Value {
    if has_group {
        with_id(id, to_json(&outcome.to_value()))
    } else {
        with_id(id, to_json(&outcome.opening))
    }
}

async fn offer(engine: &Arc<McpEngine>, args: &Value, caps: crate::Caps) -> ToolResult {
    let (id, client) = client_for(engine, args).await?;
    let host = need(args, "host")?;
    let op_id = arg_str(args, "op_id");
    match need(args, "action")? {
        "open" => {
            let body = args.get("body").and_then(Value::as_str);
            if args
                .get("body")
                .is_some_and(|v| !v.is_null() && !v.is_string())
            {
                return Err(bad("body must be a string"));
            }
            let file = arg_str(args, "file");
            let root = arg_str(args, "root_sha256");
            let count = usize::from(body.is_some())
                + usize::from(file.is_some())
                + usize::from(root.is_some());
            if count > 1 {
                return Err(bad("give at most one of body, file or root_sha256"));
            }
            let ttl_ms = arg_u64(args, "ttl_ms")?.map(|n| n as i64);
            let group = arg_str(args, "group").map(str::to_string);
            let publish = match args.get("publish") {
                None | Some(Value::Null) => None,
                Some(Value::Bool(b)) => Some(*b),
                Some(_) => return Err(bad("publish must be a boolean")),
            };
            let publish_mail = arg_str(args, "mail").map(str::to_string);
            if let Some(file_str) = file {
                let path = PathBuf::from(file_str);
                let size = std::fs::metadata(&path)?.len();
                if size > roger::MAX_INLINE_BODY_BYTES as u64 && caps.tasks {
                    let op_id = op_id
                        .map(str::to_string)
                        .unwrap_or_else(crate::tasks::new_op_id);
                    let task = crate::tasks::spawn_offer(
                        engine,
                        client,
                        host.to_string(),
                        op_id.clone(),
                        ttl_ms,
                        path,
                        group,
                        publish,
                        publish_mail,
                    )?;
                    return Ok(engine.tasks.create_result(
                        &task,
                        json!({"id": id, "op_id": op_id, "taskId": task, "status": "working"}),
                    ));
                }
            }
            let file_path = file.map(PathBuf::from);
            let payload = match (body, &file_path, root) {
                (Some(b), None, None) => Some(Payload::Body(b)),
                (None, Some(p), None) => Some(Payload::File(p)),
                (None, None, Some(r)) => Some(Payload::Blob(r)),
                (None, None, None) => None,
                _ => unreachable!(),
            };
            let outcome = client
                .open_offer(
                    host,
                    OfferOptions {
                        id: op_id,
                        ttl_ms,
                        payload,
                        group: group.as_deref(),
                        publish,
                        publish_mail: publish_mail.as_deref(),
                    },
                )
                .await?;
            Ok(offer_open_summary(&id, &outcome, group.is_some()))
        }
        "claim" => {
            let v = client
                .claim(host, need(args, "issuer")?, need(args, "offer")?, op_id)
                .await?;
            Ok(with_id(&id, to_json(&v)))
        }
        "close" => {
            let v = client.close(host, need(args, "offer")?, op_id).await?;
            Ok(with_id(&id, to_json(&v)))
        }
        "status" => {
            let from = arg_str(args, "from")
                .or_else(|| arg_str(args, "issuer"))
                .unwrap_or(&id);
            let op = op_id
                .or_else(|| arg_str(args, "offer"))
                .ok_or_else(|| bad("status needs op_id or offer"))?;
            let v = client.op_status(host, from, op).await?;
            Ok(with_id(&id, to_json(&v)))
        }
        other => Err(bad(format!("unknown offer action {other}"))),
    }
}
