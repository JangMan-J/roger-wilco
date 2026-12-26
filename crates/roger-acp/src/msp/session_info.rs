//! ACP session history metadata backed by the MSP index and live name fold.
use super::{Bridge, Out, Pending, Session, error, result, setup, update};
use serde_json::{Value, json};
use std::{collections::HashMap, path::Path};

pub(super) fn status(id: Value, sid: &str, session: &Value) -> Out {
    if session["sessionId"] != sid {
        return error(id, -32603, "Session read returned another session");
    }
    let state = match session["status"].as_str() {
        Some("notLoaded") => return result(id, json!({"status":"saved"})),
        Some("needsInput") => "requires_action",
        Some("running") => "running",
        // vocab-allow: MSP session status and ACP foreground state
        Some("idle") => "idle",
        _ => return error(id, -32603, "Unknown MSP session status"),
    };
    result(id, json!({"status":"open","state":{"state":state}}))
}

impl Bridge {
    // Preview is deliberately separate from Pending::Models, which binds a session.
    pub(super) fn preview(
        &mut self,
        id: Value,
        sid: Option<&str>,
        model: Option<String>,
        standing: Option<String>,
        mode: Option<String>,
    ) -> Vec<Out> {
        let params = sid.map_or_else(|| json!({}), |s| json!({"sessionId":s}));
        self.send(
            id,
            Pending::Options {
                model,
                standing,
                mode,
            },
            "model/list",
            params,
        )
    }

    pub(super) fn preview_session(&mut self, id: Value, sid: String, session: &Value) -> Vec<Out> {
        if session["sessionId"] != sid {
            return vec![error(id, -32603, "Session read returned another session")];
        }
        let model = nonblank(&session["modelId"]).map(str::to_owned);
        let mode = setup::approval_mode(session);
        if let Some(bound) = self.sessions.get(&sid).filter(|s| s.bound) {
            return self.preview(
                id,
                Some(&sid),
                model,
                bound.standing.clone(),
                bound.mode.clone().or(mode),
            );
        }
        let Some(model) = model else {
            return self.preview(id, Some(&sid), None, None, mode);
        };
        // A stored session has no active catalog row. session/read gives the model
        // but omits the standing tier, including when item history is requested.
        self.effort_page(id, sid, model, None, mode)
    }

    fn effort_page(
        &mut self,
        id: Value,
        sid: String,
        model: String,
        cursor: Option<String>,
        mode: Option<String>,
    ) -> Vec<Out> {
        let mut params = json!({"sessionId":sid,"direction":"backward","limit":100});
        if let Some(c) = &cursor {
            params["cursor"] = json!(c);
        }
        self.send(
            id,
            Pending::EffortPage {
                sid,
                model,
                cursor,
                mode,
            },
            "view/page",
            params,
        )
    }

    pub(super) fn preview_page(
        &mut self,
        id: Value,
        sid: String,
        model: String,
        cursor: Option<String>,
        mode: Option<String>,
        page: &Value,
    ) -> Vec<Out> {
        let Some(events) = page["events"].as_array() else {
            return vec![error(id, -32603, "Invalid MSP view page")];
        };
        // Even backward pages contain events in ascending order. An explicit
        // reset also ends the search: the older tier no longer applies.
        let latest = events.iter().rev().find(|e| {
            e["method"] == "session/reasoningEffortChanged" && e["params"]["sessionId"] == sid
        });
        if latest.is_none()
            && let Some(next) = page["nextCursor"].as_str()
        {
            if cursor.as_deref() == Some(next) {
                return vec![error(id, -32603, "MSP view cursor did not advance")];
            }
            return self.effort_page(id, sid, model, Some(next.into()), mode);
        }
        let standing = latest
            .and_then(|e| e["params"]["reasoningEffort"].as_str())
            .map(str::to_owned);
        self.preview(id, None, Some(model), standing, mode)
    }
}

pub(super) fn options(
    id: Value,
    model: Option<String>,
    standing: Option<String>,
    mode: Option<String>,
    list: &Value,
) -> Out {
    let Some(rows) = list["models"].as_array() else {
        return error(id, -32603, "Missing MSP model catalog");
    };
    let selected = match model {
        Some(model) => json!({"modelId":model}),
        None => rows
            .iter()
            .find(|m| m["isDefault"] == true)
            .cloned()
            .unwrap_or_default(),
    };
    let options = setup::models(&selected, list, standing.as_deref(), mode.as_deref());
    result(id, json!({"configOptions":options}))
}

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
