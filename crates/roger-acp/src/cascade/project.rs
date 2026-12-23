//! Native cascade agent-state projection into ACPv2 session updates.
//! Step patches carry the full planner text each time, so already-emitted text
//! is remembered per step and only the new suffix is forwarded.
use serde_json::{Value, json};
use std::collections::{HashMap, VecDeque};

fn text_block(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

#[derive(Default)]
pub(super) struct Seen {
    text: HashMap<i64, String>,
    planner_ids: HashMap<i64, String>,
    pending_user: VecDeque<(String, String)>,
    active: bool,
    saw_turn: bool,
    settled: bool,
    cancel_requested: bool,
    terminal_error: Option<String>,
}

impl Seen {
    /// One admitted prompt. The id is the receipt and the later `user_message`.
    pub(super) fn admit(&mut self, id: String, text: String) {
        self.text.clear();
        self.planner_ids.clear();
        self.pending_user.clear();
        self.pending_user.push_back((id, text));
        self.active = true;
        self.saw_turn = false;
        self.settled = false;
        self.cancel_requested = false;
        self.terminal_error = None;
    }

    /// Arm a cancel. A prompt that already finished emits nothing.
    pub(super) fn request_cancel(&mut self) -> bool {
        if !self.active || self.settled {
            return false;
        }
        self.cancel_requested = true;
        true
    }
}

fn collect_strings(prefix: &str, value: &Value, out: &mut Vec<String>) {
    if out.len() >= 6 {
        return;
    }
    if let Some(text) = value.as_str() {
        if !prefix.is_empty() && !text.is_empty() && text.len() < 200 {
            out.push(format!("{prefix}={text}"));
        }
        return;
    }
    let Some(object) = value.as_object() else {
        return;
    };
    for (key, child) in object {
        if key == "plannerResponse" || key == "metadata" {
            continue;
        }
        let next = if prefix.is_empty() { key.clone() } else { format!("{prefix}.{key}") };
        if next.matches('.').count() > 2 {
            continue;
        }
        collect_strings(&next, child, out);
    }
}

/// A `StreamAgentStateUpdates` frame -> zero or more ACP session updates.
/// Each frame carries `{update:{conversationId,status,fullyIdle,mainTrajectoryUpdate}}`.
/// Planner text lives at `mainTrajectoryUpdate.stepsUpdate.steps[i].plannerResponse.response`.
pub(super) fn reactive(sid: &str, frame: &Value, seen: &mut Seen) -> Vec<Value> {
    let mut out = Vec::new();
    let frame_update = &frame["update"];
    let main = &frame_update["mainTrajectoryUpdate"];
    if std::env::var_os("CASCADE_TRACE").is_some() {
        let steps: Vec<String> = main["stepsUpdate"]["steps"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|step| {
                let kind = step["type"].as_str().unwrap_or("-");
                let status = step["status"].as_str().unwrap_or("-");
                let text = step["plannerResponse"]["response"].as_str().map(str::len);
                let mut bits = Vec::new();
                collect_strings("", step, &mut bits);
                format!("{kind}/{status}/text={text:?} {bits:?}")
            })
            .collect();
        eprintln!(
            "cascade-trace status={} full={} steps={steps:?}",
            frame_update["status"].as_str().unwrap_or("-"),
            frame_update["fullyIdle"],
        );
    }
    let indices = main["stepsUpdate"]["indices"].as_array();
    for (position, step) in main["stepsUpdate"]["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let index = indices
            .and_then(|rows| rows.get(position))
            .and_then(Value::as_i64)
            .unwrap_or(position as i64);
        if step["type"].as_str() == Some("CORTEX_STEP_TYPE_USER_INPUT") {
            if let Some(message) = take_user(seen, step) {
                seen.saw_turn = true;
                out.push(update(sid, message));
            }
        }
        if let Some(message) = terminal_error(step) {
            seen.saw_turn = true;
            seen.terminal_error = Some(message);
        }
        let Some(text) = step["plannerResponse"]["response"].as_str().filter(|t| !t.is_empty()) else {
            continue;
        };
        let prior = seen.text.get(&index).map(String::as_str).unwrap_or("");
        let delta = text.strip_prefix(prior).unwrap_or(text);
        if delta.is_empty() {
            continue;
        }
        seen.text.insert(index, text.to_owned());
        let message_id = step["plannerResponse"]["messageId"]
            .as_str()
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .unwrap_or_else(|| {
                seen.planner_ids.entry(index).or_insert_with(|| format!("a{index}")).clone()
            });
        out.push(update(
            sid,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "messageId": message_id,
                "content": text_block(delta),
            }),
        ));
    }
    let running = frame_update["status"].as_str() == Some("CASCADE_RUN_STATUS_RUNNING");
    if running {
        seen.saw_turn = true;
    }
    let quiet = !running
        && (frame_update["fullyIdle"].as_bool() == Some(true)
            || frame_update["status"].as_str() == Some("CASCADE_RUN_STATUS_IDLE"));
    if quiet && seen.active && !seen.settled && (seen.saw_turn || seen.cancel_requested) {
        seen.settled = true;
        seen.active = false;
        let reason = if seen.cancel_requested {
            "cancelled"
        } else if seen.terminal_error.is_some() {
            "error"
        } else {
            "end_turn"
        };
        seen.cancel_requested = false;
        let mut body = json!({
            "sessionUpdate": "state_update",
            // vocab-allow: ACP state
            "state": "idle",
            "stopReason": reason,
        });
        if reason == "error" {
            body["error"] = json!({"code": -32603, "message": seen.terminal_error.clone().unwrap_or_default()});
        }
        // vocab-allow: ACP state and stop reason
        out.push(update(sid, body));
    }
    out
}

fn take_user(seen: &mut Seen, step: &Value) -> Option<Value> {
    let echoed = step.pointer("/userInput/clientMessageId").and_then(Value::as_str);
    let pos = echoed.and_then(|id| seen.pending_user.iter().position(|(have, _)| have == id));
    let (id, fallback) = if let Some(pos) = pos {
        seen.pending_user.remove(pos)?
    } else if echoed.is_none() {
        seen.pending_user.pop_front()?
    } else {
        return None;
    };
    let mut blocks = Vec::new();
    for item in step.pointer("/userInput/items").and_then(Value::as_array).into_iter().flatten() {
        if let Some(text) = item["text"].as_str().filter(|t| !t.is_empty()) {
            blocks.push(text_block(text));
        }
    }
    if blocks.is_empty() && !fallback.is_empty() {
        blocks.push(text_block(&fallback));
    }
    Some(json!({"sessionUpdate": "user_message", "messageId": id, "content": blocks}))
}

fn terminal_error(step: &Value) -> Option<String> {
    if step["type"].as_str() != Some("CORTEX_STEP_TYPE_ERROR_MESSAGE") {
        return None;
    }
    let effect = step.pointer("/errorMessage/effect");
    let retry = effect.and_then(Value::as_str).is_some_and(|name| name.contains("RETRY"))
        || matches!(effect.and_then(Value::as_i64), Some(2 | 3 | 4));
    if retry {
        return None;
    }
    let details = &step["errorMessage"]["error"];
    Some(
        details["userErrorMessage"]
            .as_str()
            .filter(|s| !s.is_empty())
            .or_else(|| details["shortError"].as_str().filter(|s| !s.is_empty()))
            .or_else(|| details["modelErrorMessage"].as_str().filter(|s| !s.is_empty()))
            .unwrap_or("Agent execution failed")
            .to_owned(),
    )
}

/// `quota/status` groups/buckets -> ACP quota pools.
pub(super) fn quota(result: &Value) -> Value {
    let mut pools = Vec::new();
    for group in result
        .pointer("/response/groups")
        .and_then(|g| g.as_array())
        .into_iter()
        .flatten()
    {
        let label = group["displayName"].as_str().unwrap_or("Plan");
        let mut meters = Vec::new();
        for bucket in group["buckets"].as_array().into_iter().flatten() {
            let id = bucket["bucketId"].as_str().unwrap_or("usage");
            let mut meter = json!({"meterId": id, "label": bucket["displayName"].as_str().unwrap_or(id)});
            if let Some(frac) = bucket["remainingFraction"].as_f64() {
                meter["usedPercent"] = json!((1.0 - frac) * 100.0);
            }
            meters.push(meter);
        }
        pools.push(json!({"poolId": label, "label": label, "meters": meters}));
    }
    json!({"pools": pools})
}

fn update(sid: &str, body: Value) -> Value {
    json!({"jsonrpc": "2.0", "method": "session/update", "params": {"sessionId": sid, "update": body}})
}

#[cfg(test)]
mod tests {
    use super::*;

    fn frame(status: &str, fully_idle: bool, steps: Value) -> Value {
        json!({
            "update": {
                "status": status,
                "fullyIdle": fully_idle,
                "mainTrajectoryUpdate": {"stepsUpdate": {"steps": steps}},
            }
        })
    }

    #[test]
    fn planner_text_is_forwarded_once_and_completion_closes_the_prompt() {
        let mut seen = Seen::default();
        seen.admit("user-1".into(), "hi".into());
        let first = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([{"plannerResponse": {"response": "A1_"}}])),
            &mut seen,
        );
        assert_eq!(first.len(), 1);
        assert_eq!(first[0]["params"]["update"]["content"]["text"], "A1_");
        assert_eq!(first[0]["params"]["update"]["messageId"], "a0");

        let grown = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([{"plannerResponse": {"response": "A1_NATIVE_OK"}}])),
            &mut seen,
        );
        assert_eq!(grown.len(), 1);
        assert_eq!(grown[0]["params"]["update"]["content"]["text"], "NATIVE_OK");

        let repeated = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([{"plannerResponse": {"response": "A1_NATIVE_OK"}}])),
            &mut seen,
        );
        assert!(repeated.is_empty());

        let done = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])),
            &mut seen,
        );
        assert_eq!(done.len(), 1);
        assert_eq!(done[0]["params"]["update"]["stopReason"], "end_turn");

        let again = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])),
            &mut seen,
        );
        assert!(again.is_empty());
    }

    #[test]
    fn a_quiet_frame_before_any_text_does_not_close_the_prompt() {
        let mut seen = Seen::default();
        let quiet = reactive("s", &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])), &mut seen);
        assert!(quiet.is_empty());
    }

    #[test]
    fn user_step_echoes_the_admitted_id_and_an_error_ends_idle() {
        let mut seen = Seen::default();
        seen.admit("mid".into(), "prompt".into());
        let frame = json!({
            "update": {
                "status": "CASCADE_RUN_STATUS_IDLE",
                "fullyIdle": true,
                "mainTrajectoryUpdate": {"stepsUpdate": {"indices": [0, 1], "steps": [
                    {"type": "CORTEX_STEP_TYPE_USER_INPUT", "userInput": {"clientMessageId": "mid", "items": [{"text": "prompt"}]}},
                    {"type": "CORTEX_STEP_TYPE_ERROR_MESSAGE", "errorMessage": {"effect": "ERROR_EFFECT_TERMINAL", "error": {"userErrorMessage": "plan model not specified"}}},
                ]}},
            }
        });
        let out = reactive("s", &frame, &mut seen);
        assert_eq!(out[0]["params"]["update"]["sessionUpdate"], "user_message");
        assert_eq!(out[0]["params"]["update"]["messageId"], "mid");
        assert_eq!(out[1]["params"]["update"]["stopReason"], "error");
        assert_eq!(out[1]["params"]["update"]["error"]["message"], "plan model not specified");
    }

    #[test]
    fn cancel_flag_closes_idle_as_cancelled() {
        let mut seen = Seen::default();
        seen.admit("mid".into(), "count".into());
        assert!(seen.request_cancel());
        let out = reactive("s", &frame("CASCADE_RUN_STATUS_IDLE", true, json!([])), &mut seen);
        assert_eq!(out.len(), 1);
        assert_eq!(out[0]["params"]["update"]["stopReason"], "cancelled");
        assert!(!seen.request_cancel());
    }
}
