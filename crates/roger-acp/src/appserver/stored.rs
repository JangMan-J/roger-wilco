//! The donor's saved threads, read without resuming one: listing, status and archive.
use serde_json::{Value, json};
use std::path::Path;

/// `include` reads two native lists. Its cursor names the one it belongs to.
const ACTIVE: &str = "active:";
const ARCHIVED: &str = "archived:";
/// Without this the donor leaves out threads started by other subcommands.
const SOURCES: [&str; 10] = [
    "cli",
    "vscode",
    "exec",
    "appServer",
    "subAgent",
    "subAgentReview",
    "subAgentCompact",
    "subAgentThreadSpawn",
    "subAgentOther",
    "unknown",
];

/// A `session/list` on its way through the donor's `thread/list`.
pub(super) struct Listing {
    pub client: Value,
    cwd: Value,
    cursor: Value,
    /// The client asked for both lists.
    both: bool,
    /// Which native list is being read.
    archived: bool,
    rows: Vec<Value>,
}

impl Listing {
    pub fn new(client: Value, p: &Value) -> Result<Self, &'static str> {
        // The donor would resolve a relative path against its own directory.
        if !p["cwd"].is_null()
            && !p["cwd"]
                .as_str()
                .is_some_and(|c| Path::new(c).is_absolute())
        {
            return Err("cwd must be an absolute path");
        }
        let (both, mut archived) = match &p["archived"] {
            Value::Null => (false, false),
            filter => match filter.as_str() {
                Some("exclude") => (false, false),
                Some("only") => (false, true),
                Some("include") => (true, false),
                _ => return Err("Unknown archived filter"),
            },
        };
        let mut cursor = p["cursor"].clone();
        if both && let Some(ours) = cursor.as_str() {
            let native = if let Some(rest) = ours.strip_prefix(ARCHIVED) {
                archived = true;
                rest
            } else {
                ours.strip_prefix(ACTIVE).ok_or("Invalid cursor")?
            };
            cursor = json!(native);
        }
        Ok(Self {
            client,
            cwd: p["cwd"].clone(),
            cursor,
            both,
            archived,
            rows: Vec::new(),
        })
    }

    pub fn params(&self) -> Value {
        // An omitted provider list means the configured provider only; empty means all.
        json!({"archived":self.archived,"cwd":self.cwd,"cursor":self.cursor,
            "sortKey":"recency_at","modelProviders":[]})
    }

    /// Take one native page. `None` when the archived list has still to be read.
    pub fn page(&mut self, v: &Value) -> Option<Result<Value, &'static str>> {
        let Some(threads) = v["data"].as_array() else {
            return Some(Err("The donor listed no threads"));
        };
        self.rows.extend(threads.iter().filter_map(|t| {
            let mut row = json!({"sessionId":t["id"].as_str()?,"cwd":t["cwd"].as_str()?,
                "archived":self.archived});
            if let Some(name) = t["name"].as_str() {
                row["title"] = json!(name);
            }
            // `updatedAt` also moves when a thread is unarchived.
            let at = t["recencyAt"].as_i64().or_else(|| t["updatedAt"].as_i64());
            if let Some(at) = at
                .and_then(|s| s.checked_mul(1000))
                .and_then(crate::vendor::rfc3339)
            {
                row["updatedAt"] = json!(at);
            }
            Some(row)
        }));
        let next = v["nextCursor"].as_str();
        if self.both && !self.archived && next.is_none() {
            self.archived = true;
            self.cursor = Value::Null;
            return None;
        }
        let mut rows = std::mem::take(&mut self.rows);
        if self.both {
            rows.sort_by(|a, b| b["updatedAt"].as_str().cmp(&a["updatedAt"].as_str()));
        }
        let mut body = json!({"sessions":rows});
        if let Some(next) = next {
            let list = match (self.both, self.archived) {
                (false, _) => "",
                (true, false) => ACTIVE,
                (true, true) => ARCHIVED,
            };
            body["nextCursor"] = json!(format!("{list}{next}"));
        }
        Some(Ok(body))
    }
}

/// The foreground state of a loaded thread, where the donor reports one.
pub(super) fn state(status: &Value) -> Option<&'static str> {
    match status["type"].as_str()? {
        "idle" => Some("idle"), // vocab-allow: donor and ACP state
        "active"
            if status["activeFlags"]
                .as_array()
                .is_some_and(|f| !f.is_empty()) =>
        {
            Some("requires_action")
        }
        "active" => Some("running"),
        _ => None,
    }
}

/// `session/status` from the donor's `thread/read`.
pub(super) fn status(thread: &Value) -> Option<Value> {
    let status = &thread["status"];
    match status["type"].as_str()? {
        "notLoaded" => Some(json!({"status":"saved"})),
        // vocab-allow: donor state
        "idle" | "active" | "systemError" => {
            let mut body = json!({"status":"open"});
            if let Some(state) = state(status) {
                body["state"] = json!({"state":state});
            }
            Some(body)
        }
        _ => None,
    }
}

/// The donor refuses to repeat an archive or unarchive in the words it has for an unknown
/// thread. This asks which it was: in the archived list, or readable at all.
pub(super) fn already(sid: &str, archive: bool) -> (&'static str, Value) {
    if archive {
        (
            "thread/list",
            json!({"archived":true,"includedThreadIds":[sid],
            "modelProviders":[],"sourceKinds":SOURCES}),
        )
    } else {
        ("thread/read", json!({"threadId":sid}))
    }
}

pub(super) fn is_already(v: &Value, sid: &str, archive: bool) -> bool {
    if archive {
        v["data"]
            .as_array()
            .is_some_and(|rows| rows.iter().any(|t| t["id"] == sid))
    } else {
        v["thread"]["id"] == sid
    }
}

/// The donor has no such thread, or none where the request looked for it.
pub(super) fn missing(said: &Value) -> bool {
    let said = said["message"].as_str().unwrap_or_default();
    [
        "no rollout found",
        "no archived rollout found",
        "thread not loaded:",
        "thread not found:",
        "invalid thread id:",
        "invalid session id:",
        "invalid included thread id:",
    ]
    .iter()
    .any(|words| said.starts_with(words))
}
