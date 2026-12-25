//! ACP session history metadata backed by the MSP index and live name fold.
use super::{Out, Session, update};
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path};

pub(super) fn list_params(p: &Value) -> Result<Value, &'static str> {
    let mut params = json!({"limit":50});
    match &p["cwd"] {
        Value::Null => {}
        Value::String(cwd) if Path::new(cwd).is_absolute() => {
            params["workspaceRoot"] = json!(cwd);
        }
        _ => return Err("cwd must be an absolute path"),
    }
    match &p["cursor"] {
        Value::Null => {}
        Value::String(cursor) => params["cursor"] = json!(cursor),
        _ => return Err("cursor must be a string"),
    }
    Ok(params)
}

/// The allocated name is authoritative; MSP's derived display title can differ.
pub(super) fn title(s: &Value) -> Option<&str> {
    nonblank(&s["name"]).or_else(|| nonblank(&s["title"]))
}

pub(super) fn nonblank(value: &Value) -> Option<&str> {
    value.as_str().filter(|s| !s.trim().is_empty())
}

pub(super) fn list(v: &Value, active: &HashMap<String, Session>) -> Option<Value> {
    let sessions: Vec<_> = v["sessions"]
        .as_array()?
        .iter()
        .filter_map(|row| {
            if row["kind"] == "subagent" {
                return None;
            }
            let sid = nonblank(&row["sessionId"])?;
            let cwd = row["workspaceRoot"].as_str()?;
            if !Path::new(cwd).is_absolute() {
                return None;
            }
            let mut info = json!({"sessionId":sid,"cwd":cwd});
            if let Some(t) = active
                .get(sid)
                .and_then(|s| s.title.as_deref())
                .or_else(|| title(row))
            {
                info["title"] = json!(t);
            }
            if let Some(t) = row["updatedAt"].as_str() {
                info["updatedAt"] = json!(t);
            }
            Some(info)
        })
        .collect();
    let mut body = json!({"sessions":sessions});
    if let Some(cursor) = v["nextCursor"].as_str() {
        body["nextCursor"] = json!(cursor);
    }
    Some(body)
}

pub(super) fn set(sid: &str, session: &mut Session, name: &str) -> Option<Out> {
    if session.title.as_deref() == Some(name) {
        return None;
    }
    session.title = Some(name.into());
    Some(update(
        sid,
        json!({"sessionUpdate":"session_info_update","title":name}),
    ))
}

pub(super) fn rename_error(native: &Value) -> Value {
    if native["data"]["kind"] == "commandRejected" && native["data"]["reason"] == "name_invalid" {
        return json!({"code":-32602,"message":"Title violates Muse's session name rules"});
    }
    // A saved but unloaded session can exist. Do not acquire a lease, start
    // workspace tools, or append a resume record just to service a rename.
    native.clone()
}
