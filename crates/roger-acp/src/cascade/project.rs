//! Native cascade agent-state projection into ACPv2 session updates.
//! Step patches carry the full planner text each time, so already-emitted text
//! is remembered per step and only the new suffix is forwarded.
use serde_json::{Value, json};
use std::collections::HashMap;

fn text_block(text: &str) -> Value {
    json!({"type": "text", "text": text})
}

#[derive(Default)]
pub(super) struct Seen {
    text: HashMap<i64, String>,
    settled: bool,
}

impl Seen {
    /// A new prompt starts a fresh accounting of what has been forwarded.
    pub(super) fn reset(&mut self) {
        self.text.clear();
        self.settled = false;
    }
}

fn step_index(step: &Value, fallback: i64) -> i64 {
    step["index"]
        .as_i64()
        .or_else(|| step["stepIndex"].as_i64())
        .unwrap_or(fallback)
}

/// A `StreamAgentStateUpdates` frame -> zero or more ACP session updates.
/// Each frame carries `{update:{conversationId,status,fullyIdle,mainTrajectoryUpdate}}`.
/// Planner text lives at `mainTrajectoryUpdate.stepsUpdate.steps[i].plannerResponse.response`.
pub(super) fn reactive(sid: &str, frame: &Value, seen: &mut Seen) -> Vec<Value> {
    let mut out = Vec::new();
    let frame_update = &frame["update"];
    let main = &frame_update["mainTrajectoryUpdate"];
    for (position, step) in main["stepsUpdate"]["steps"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        let Some(text) = step["plannerResponse"]["response"].as_str() else {
            continue;
        };
        if text.is_empty() {
            continue;
        }
        let index = step_index(step, position as i64);
        let prior = seen.text.get(&index).map(String::as_str).unwrap_or("");
        let delta = text.strip_prefix(prior).unwrap_or(text);
        if delta.is_empty() {
            continue;
        }
        seen.text.insert(index, text.to_owned());
        out.push(update(
            sid,
            json!({
                "sessionUpdate": "agent_message_chunk",
                "content": text_block(delta),
            }),
        ));
    }
    // A frame can report the prior completion and the new run together. Only a
    // run that has actually started, and then gone quiet, closes the prompt.
    let running = frame_update["status"].as_str() == Some("CASCADE_RUN_STATUS_RUNNING");
    let quiet = frame_update["fullyIdle"].as_bool() == Some(true)
        || frame_update["status"].as_str() == Some("CASCADE_RUN_STATUS_IDLE");
    if running {
        seen.settled = false;
    } else if quiet && !seen.settled && !seen.text.is_empty() {
        seen.settled = true;
        out.push(update(
            sid,
            // vocab-allow: ACP state and stop reason
            json!({"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}),
        ));
    }
    out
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
        let first = reactive(
            "s",
            &frame("CASCADE_RUN_STATUS_RUNNING", false, json!([{"plannerResponse": {"response": "A1_"}}])),
            &mut seen,
        );
        assert_eq!(first.len(), 1);
        assert_eq!(first[0]["params"]["update"]["content"]["text"], "A1_");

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
}
