//! Event-driven tracking and selective cancellation for process-backed commands.
//!
//! Only `commandExecution` items carrying a confirmed non-empty `processId` are
//! tracked as terminals. Handles stay alive across request completion and are
//! invalidated only by `item/completed`, session close/delete, or `thread/closed`.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};

/// Which ACP cancellation method targeted a tracked process-backed command.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum CancelKind {
    Terminal,
    ToolCall,
}

#[derive(Debug)]
struct Entry {
    item_id: String,
    terminal_id: String,
    process_id: String,
    active: bool,
    delta_streamed: bool,
    tool_cancel_accepted: bool,
}

/// Per-session registry of process-backed commands and their opaque terminal handles.
#[derive(Default)]
pub(super) struct Terminals {
    next_handle: u64,
    by_item: HashMap<String, Entry>,
    by_terminal: HashMap<String, String>,
    by_process: HashMap<String, String>,
    completed_items: HashSet<String>,
    completed_processes: HashSet<String>,
}

impl Terminals {
    /// Register a started `commandExecution` item when it owns a confirmed non-empty `processId`.
    /// Returns ACPv2 `terminal_update` + `tool_call_update` payloads, or empty when untracked.
    pub(super) fn started(&mut self, item: &Value) -> Vec<Value> {
        if item["type"].as_str() != Some("commandExecution") {
            return Vec::new();
        }
        let Some(item_id) = nonblank(item["id"].as_str()) else {
            return Vec::new();
        };
        let Some(process_id) = nonblank(item["processId"].as_str()) else {
            return Vec::new();
        };
        if item["source"].as_str() == Some("writeStdin") {
            return Vec::new();
        }
        if self.by_item.contains_key(item_id) || self.by_process.contains_key(process_id) {
            return Vec::new();
        }
        if self.completed_items.contains(item_id) || self.completed_processes.contains(process_id) {
            return Vec::new();
        }
        let command = item["command"].as_str().unwrap_or_default().to_owned();
        let cwd = absolute_path(item["cwd"].as_str());
        let raw_input = item.get("arguments").unwrap_or(item).clone();
        self.register(item_id, process_id, command, cwd, Some(raw_input))
    }

    /// Reconcile a `thread/backgroundTerminals/list` snapshot without resurrecting completed items.
    pub(super) fn snapshot(&mut self, response: &Value) -> Vec<Value> {
        let Some(rows) = response["data"].as_array() else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for row in rows {
            let Some(item_id) = nonblank(row["itemId"].as_str()) else {
                continue;
            };
            let Some(process_id) = nonblank(row["processId"].as_str()) else {
                continue;
            };
            if self.completed_items.contains(item_id)
                || self.completed_processes.contains(process_id)
                || self.by_item.contains_key(item_id)
                || self.by_process.contains_key(process_id)
            {
                continue;
            }
            let command = row["command"].as_str().unwrap_or_default().to_owned();
            let cwd = absolute_path(row["cwd"].as_str());
            let raw_input = json!({"command": command, "cwd": row["cwd"]});
            out.extend(self.register(item_id, process_id, command, cwd, Some(raw_input)));
        }
        out
    }

    fn register(
        &mut self,
        item_id: &str,
        process_id: &str,
        command: String,
        cwd: Option<String>,
        raw_input: Option<Value>,
    ) -> Vec<Value> {
        self.next_handle += 1;
        let terminal_id = format!("term-{}", self.next_handle);
        let mut terminal = json!({
            "sessionUpdate": "terminal_update",
            "terminalId": terminal_id,
            "command": command,
            "capabilities": {"cancel": {}},
        });
        if let Some(dir) = &cwd {
            terminal["cwd"] = json!(dir);
        }
        let mut tool = json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": item_id,
            "title": if command.is_empty() { "commandExecution" } else { &command },
            "name": "commandExecution",
            "kind": "execute",
            "status": "in_progress",
            "content": [{"type": "terminal", "terminalId": terminal_id}],
            "capabilities": {"cancel": {}},
        });
        if let Some(input) = raw_input {
            tool["rawInput"] = input;
        }
        let entry = Entry {
            item_id: item_id.to_owned(),
            terminal_id: terminal_id.clone(),
            process_id: process_id.to_owned(),
            active: true,
            delta_streamed: false,
            tool_cancel_accepted: false,
        };
        self.by_terminal.insert(terminal_id, item_id.to_owned());
        self.by_process
            .insert(process_id.to_owned(), item_id.to_owned());
        self.by_item.insert(item_id.to_owned(), entry);
        vec![terminal, tool]
    }

    /// Emit a base64-encoded `terminal_output_chunk` when `item_id` is tracked.
    pub(super) fn output_delta(&mut self, item_id: &str, delta: &str) -> Vec<Value> {
        if delta.is_empty() {
            return Vec::new();
        }
        let Some(entry) = self.by_item.get_mut(item_id) else {
            return Vec::new();
        };
        if !entry.active {
            return Vec::new();
        }
        entry.delta_streamed = true;
        vec![json!({
            "sessionUpdate": "terminal_output_chunk",
            "terminalId": entry.terminal_id,
            "data": STANDARD.encode(delta.as_bytes()),
        })]
    }

    /// Finalize a completed `commandExecution` item. Records completion guards so a
    /// late snapshot cannot resurrect it. Returns `Some(updates)` only if tracked as a terminal.
    pub(super) fn completed(&mut self, item: &Value) -> Option<Vec<Value>> {
        if item["type"].as_str() != Some("commandExecution") {
            return None;
        }
        if let Some(id) = nonblank(item["id"].as_str()) {
            self.completed_items.insert(id.to_owned());
        }
        if let Some(pid) = nonblank(item["processId"].as_str()) {
            self.completed_processes.insert(pid.to_owned());
        }
        let item_id = nonblank(item["id"].as_str())?;
        let entry = self.by_item.get_mut(item_id)?;
        if !entry.active {
            return Some(Vec::new());
        }
        entry.active = false;
        let mut out = Vec::new();
        if !entry.delta_streamed
            && let Some(agg) = item["aggregatedOutput"].as_str()
            && !agg.is_empty()
        {
            out.push(json!({
                "sessionUpdate": "terminal_output_chunk",
                "terminalId": entry.terminal_id,
                "data": STANDARD.encode(agg.as_bytes()),
            }));
        }
        let exit_code = item["exitCode"].as_i64().filter(|&c| c >= 0);
        let exit_status = match exit_code {
            Some(code) => json!({"exitCode": code}),
            None => json!({}),
        };
        out.push(json!({
            "sessionUpdate": "terminal_update",
            "terminalId": entry.terminal_id,
            "exitStatus": exit_status,
            "capabilities": Value::Null,
        }));
        let status = if entry.tool_cancel_accepted {
            "cancelled"
        } else {
            match item["status"].as_str() {
                Some("failed" | "declined") => "failed",
                Some("completed") if exit_code.is_none_or(|c| c == 0) => "completed",
                Some("completed") => "failed",
                _ => "completed",
            }
        };

        out.push(json!({
            "sessionUpdate": "tool_call_update",
            "toolCallId": entry.item_id,
            "status": status,
            "rawOutput": item.clone(),
            "content": [{"type": "terminal", "terminalId": entry.terminal_id}],
            "capabilities": Value::Null,
        }));
        Some(out)
    }

    /// Validate a selective cancellation request and return `(item_id, process_id)` to terminate.
    pub(super) fn prepare_cancel(
        &self,
        kind: CancelKind,
        target_id: &str,
    ) -> Option<(String, String)> {
        let item_id = match kind {
            CancelKind::Terminal => self.by_terminal.get(target_id)?.clone(),
            CancelKind::ToolCall => target_id.to_owned(),
        };
        let entry = self.by_item.get(&item_id)?;
        entry.active.then(|| (item_id, entry.process_id.clone()))
    }

    /// Apply the donor's `thread/backgroundTerminals/terminate` outcome.
    /// Returns `true` when the cancel request should succeed (`{}`), or `false` for `-32602`.
    pub(super) fn cancel_answered(
        &mut self,
        kind: CancelKind,
        item_id: &str,
        terminated: bool,
    ) -> bool {
        let Some(entry) = self.by_item.get_mut(item_id) else {
            return false;
        };
        if terminated && kind == CancelKind::ToolCall {
            entry.tool_cancel_accepted = true;
        }
        // Completion may race ahead of the terminate response.
        terminated || !entry.active
    }
}

fn nonblank(raw: Option<&str>) -> Option<&str> {
    raw.map(str::trim).filter(|s| !s.is_empty())
}

fn absolute_path(raw: Option<&str>) -> Option<String> {
    let s = nonblank(raw)?;
    Path::new(s).is_absolute().then(|| s.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cmd_started(id: &str, pid: Option<&str>, source: &str, cmd: &str, cwd: &str) -> Value {
        json!({
            "type": "commandExecution",
            "id": id,
            "processId": pid,
            "source": source,
            "command": cmd,
            "cwd": cwd,
            "status": "inProgress",
        })
    }

    fn cmd_completed(
        id: &str,
        pid: Option<&str>,
        status: &str,
        exit_code: i64,
        agg: &str,
    ) -> Value {
        json!({
            "type": "commandExecution",
            "id": id,
            "processId": pid,
            "source": "unifiedExecStartup",
            "status": status,
            "exitCode": exit_code,
            "aggregatedOutput": agg,
        })
    }

    #[test]
    fn tracks_only_confirmed_process_launches_with_opaque_ids() {
        let mut t = Terminals::default();
        assert!(
            t.started(&cmd_started("c0", None, "unifiedExecStartup", "ls", "/tmp"))
                .is_empty()
        );
        assert!(
            t.started(&cmd_started("c1", Some("123"), "writeStdin", "x", "/tmp"))
                .is_empty()
        );

        let ev = t.started(&cmd_started(
            "call_1",
            Some("94604"),
            "unifiedExecStartup",
            "sleep 16",
            "/tmp/work",
        ));
        assert_eq!(ev.len(), 2);
        assert_eq!(ev[0]["sessionUpdate"], "terminal_update");
        assert_eq!(ev[0]["terminalId"], "term-1");
        assert_ne!(ev[0]["terminalId"], "94604");
        assert_eq!(ev[0]["cwd"], "/tmp/work");
        assert_eq!(ev[0]["capabilities"], json!({"cancel": {}}));
        assert_eq!(ev[1]["sessionUpdate"], "tool_call_update");
        assert_eq!(
            ev[1]["content"],
            json!([{"type": "terminal", "terminalId": "term-1"}])
        );
        assert_eq!(ev[1]["capabilities"], json!({"cancel": {}}));
        // Duplicate start is ignored.
        assert!(
            t.started(&cmd_started(
                "call_1",
                Some("94604"),
                "unifiedExecStartup",
                "sleep 16",
                "/tmp/work"
            ))
            .is_empty()
        );
    }

    #[test]
    fn late_snapshot_does_not_resurrect_completed_and_race_is_accepted() {
        let mut t = Terminals::default();
        t.started(&cmd_started(
            "call_1",
            Some("100"),
            "unifiedExecStartup",
            "sleep 20",
            "/tmp",
        ));
        t.prepare_cancel(CancelKind::ToolCall, "call_1").unwrap();
        // Completion races before terminate RPC response.
        let done = t
            .completed(&cmd_completed("call_1", Some("100"), "completed", 0, ""))
            .unwrap();
        assert_eq!(done[1]["status"], "completed");
        assert!(t.cancel_answered(CancelKind::ToolCall, "call_1", false));

        // Late snapshot listing both completed call_1 and live call_2 adds only call_2.
        let snap = t.snapshot(&json!({
            "data": [
                {"itemId": "call_1", "processId": "100", "command": "sleep 20", "cwd": "/tmp"},
                {"itemId": "call_2", "processId": "200", "command": "sleep 30", "cwd": "/tmp"},
            ]
        }));
        assert_eq!(snap.len(), 2);
        assert_eq!(snap[1]["toolCallId"], "call_2");
        assert!(t.prepare_cancel(CancelKind::ToolCall, "call_2").is_some());
    }
}
