//! First-send gate on donor MCP server readiness.
//!
//! A slow MCP server is connected by the donor in the background; a planner
//! request sent before it is ready omits both the `<mcp_servers>` listing and
//! the MCP tool declarations, and the next turn re-adds them, which changes
//! the system instruction and the tool list after the provider cache was
//! written. The gate holds the first `SendUserCascadeMessage` until every
//! server declared by the managed registry reports READY, for a bounded time.
//! On timeout, a failed server, or an unreachable state stream it proceeds.
use serde_json::Value;
use std::time::Duration;
use tokio::sync::mpsc::UnboundedReceiver;
use tokio::time::{Instant, timeout_at};

pub(super) const SUBSCRIBE: &str = "SubscribeToMcpServerStates";
/// Status suffixes that end the wait early: waiting longer cannot help.
const FAILED_SUFFIXES: [&str; 2] = ["ERROR", "DISABLED_BY_ADMIN"];

pub(super) fn is_enabled(budget: Duration) -> bool {
    !budget.is_zero()
}

/// Server names the managed registry declares, as the donor reports them:
/// `spec.serverName` is the registry key, not the server's self-reported name.
pub(super) fn expected_names(registry: &Value) -> Vec<String> {
    registry["mcpServers"]
        .as_object()
        .map(|servers| {
            let mut names: Vec<String> = servers.keys().cloned().collect();
            names.sort();
            names
        })
        .unwrap_or_default()
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Verdict {
    Ready,
    Pending(Vec<String>),
    Failed(Vec<String>),
}

/// Classify one state snapshot against the expected names. A name that is
/// absent from the snapshot counts as pending; an unknown status does too.
pub(super) fn assess(snapshot: &Value, expected: &[String]) -> Verdict {
    let status_of = |name: &str| {
        snapshot["states"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|state| state["spec"]["serverName"].as_str() == Some(name))
            .and_then(|state| state["status"].as_str())
    };
    let mut pending = Vec::new();
    let mut failed = Vec::new();
    for name in expected {
        let suffix = status_of(name).and_then(|s| s.strip_prefix("MCP_SERVER_STATUS_"));
        match suffix {
            Some("READY") => {}
            Some(other) if FAILED_SUFFIXES.contains(&other) => failed.push(name.clone()),
            _ => pending.push(name.clone()),
        }
    }
    match (pending.is_empty(), failed.is_empty()) {
        (true, true) => Verdict::Ready,
        (_, false) => Verdict::Failed(failed),
        (false, true) => Verdict::Pending(pending),
    }
}

/// How the gate ended, for the log line that accompanies a fall-through.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Satisfied,
    TimedOut {
        pending: Vec<String>,
        failed: Vec<String>,
    },
    Failed(Vec<String>),
    Unreachable(String),
}

impl Outcome {
    pub(super) fn log(&self, expected: &[String]) {
        let names = |v: &[String]| {
            if v.is_empty() {
                "none".to_owned()
            } else {
                v.join(", ")
            }
        };
        match self {
            Self::Satisfied => eprintln!(
                "cascade: MCP servers ready before first send ({})",
                expected.join(", ")
            ),
            Self::TimedOut { pending, failed } => eprintln!(
                "cascade: first send proceeding with MCP servers not ready: pending [{}], failed [{}]",
                names(pending),
                names(failed)
            ),
            Self::Failed(failed) => eprintln!(
                "cascade: first send proceeding, MCP servers failed [{}]",
                failed.join(", ")
            ),
            Self::Unreachable(why) => {
                eprintln!("cascade: first send proceeding, MCP readiness unavailable: {why}")
            }
        }
    }
}

/// Follow the readiness stream until every expected server is READY, a server
/// fails, the budget runs out, or the stream ends. Dropping the receiver closes
/// the subscription.
pub(super) async fn wait(
    mut frames: UnboundedReceiver<Value>,
    expected: &[String],
    budget: Duration,
) -> Outcome {
    let deadline = Instant::now() + budget;
    let mut last = Verdict::Pending(expected.to_vec());
    loop {
        let frame = match timeout_at(deadline, frames.recv()).await {
            Ok(Some(frame)) => frame,
            // Ready and failed snapshots return below, so the stream can
            // only end or time out while a name is still pending.
            Ok(None) => {
                return Outcome::Unreachable(format!("readiness stream ended with {last:?}"));
            }
            Err(_) => {
                let Verdict::Pending(pending) = last else {
                    unreachable!("a ready or failed snapshot ends the wait");
                };
                return Outcome::TimedOut {
                    pending,
                    failed: Vec::new(),
                };
            }
        };
        last = assess(&frame, expected);
        if let Verdict::Failed(failed) = &last {
            return Outcome::Failed(failed.clone());
        }
        if last == Verdict::Ready {
            return Outcome::Satisfied;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use tokio::sync::mpsc::unbounded_channel;

    fn frame(statuses: &[(&str, &str)]) -> Value {
        json!({"states": statuses.iter().map(|(name, status)| json!({
            "spec": {"serverName": name}, "status": status,
            "tools": [{"name": "t"}], "isLoading": true,
        })).collect::<Vec<_>>()})
    }

    fn expected() -> Vec<String> {
        vec!["late_marker".into()]
    }

    fn begun() -> Instant {
        Instant::now()
    }

    #[test]
    fn names_come_from_the_registry_keys_sorted() {
        let registry = json!({"mcpServers": {"zeta": {}, "alpha": {"name": "other"}}});
        assert_eq!(expected_names(&registry), ["alpha", "zeta"]);
        assert!(expected_names(&json!({"mcpServers": {}})).is_empty());
        assert!(expected_names(&json!({})).is_empty());
    }

    #[test]
    fn verdict_keys_on_status_suffix_not_is_loading_or_tools() {
        let ready = json!({"states": [{"spec": {"serverName": "late_marker"},
            "status": "MCP_SERVER_STATUS_READY", "tools": []}]});
        assert_eq!(assess(&ready, &expected()), Verdict::Ready);
        // READY omits isLoading; the verdict must not require its absence.
        let ready_loading = json!({"states": [{"spec": {"serverName": "late_marker"},
            "status": "MCP_SERVER_STATUS_READY"}], "isLoading": true});
        assert_eq!(assess(&ready_loading, &expected()), Verdict::Ready);
        let pending = frame(&[("late_marker", "MCP_SERVER_STATUS_PENDING")]);
        assert_eq!(assess(&pending, &expected()), Verdict::Pending(expected()));
        // Another server's READY does not count; an absent name is pending.
        let other = frame(&[("serverInfo_name", "MCP_SERVER_STATUS_READY")]);
        assert_eq!(assess(&other, &expected()), Verdict::Pending(expected()));
        for failed in [
            "MCP_SERVER_STATUS_ERROR",
            "MCP_SERVER_STATUS_DISABLED_BY_ADMIN",
        ] {
            let broken = frame(&[("late_marker", failed)]);
            assert_eq!(assess(&broken, &expected()), Verdict::Failed(expected()));
        }
        // Partial readiness reports the remainder.
        let two = frame(&[
            ("alpha", "MCP_SERVER_STATUS_READY"),
            ("beta", "MCP_SERVER_STATUS_PENDING"),
        ]);
        assert_eq!(
            assess(&two, &["alpha".into(), "beta".into()]),
            Verdict::Pending(vec!["beta".into()])
        );
        assert_eq!(assess(&json!({}), &[]), Verdict::Ready);
    }

    #[tokio::test(start_paused = true)]
    async fn all_ready_first_frame_is_immediate() {
        let begun = begun();
        let (tx, rx) = unbounded_channel();
        tx.send(frame(&[("late_marker", "MCP_SERVER_STATUS_READY")]))
            .unwrap();
        // Virtual time only advances through the budget if the verdict waits;
        // the first frame settles it.
        let outcome = wait(rx, &expected(), Duration::from_secs(30)).await;
        assert_eq!(outcome, Outcome::Satisfied);
        assert_eq!(Instant::now(), begun);
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_ready_waits_for_the_transition_frame() {
        let (tx, rx) = unbounded_channel();
        tx.send(frame(&[("late_marker", "MCP_SERVER_STATUS_PENDING")]))
            .unwrap();
        let sender = tx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(30)).await;
            sender
                .send(frame(&[("late_marker", "MCP_SERVER_STATUS_READY")]))
                .unwrap();
        });
        let outcome = wait(rx, &expected(), Duration::from_secs(30)).await;
        assert_eq!(outcome, Outcome::Satisfied);
    }

    #[tokio::test(start_paused = true)]
    async fn never_ready_times_out_and_reports_the_pending_name() {
        let begun = begun();
        let (tx, rx) = unbounded_channel();
        tx.send(frame(&[("late_marker", "MCP_SERVER_STATUS_PENDING")]))
            .unwrap();
        // `tx` stays alive: the stream is open and silent, so the budget, not
        // a close, ends the wait.
        let outcome = wait(rx, &expected(), Duration::from_millis(50)).await;
        assert!(
            matches!(&outcome, Outcome::TimedOut { pending, failed } if pending == &expected() && failed.is_empty()),
            "{outcome:?}"
        );
        assert_eq!(Instant::now() - begun, Duration::from_millis(50));
    }

    #[tokio::test(start_paused = true)]
    async fn a_closed_stream_before_ready_is_unreachable_not_a_timeout() {
        let (tx, rx) = unbounded_channel();
        tx.send(frame(&[("late_marker", "MCP_SERVER_STATUS_PENDING")]))
            .unwrap();
        drop(tx);
        let outcome = wait(rx, &expected(), Duration::from_secs(30)).await;
        assert!(matches!(outcome, Outcome::Unreachable(_)), "{outcome:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn failed_status_ends_the_wait_without_waiting_for_the_budget() {
        let begun = begun();
        let (tx, rx) = unbounded_channel();
        tx.send(frame(&[(
            "late_marker",
            "MCP_SERVER_STATUS_DISABLED_BY_ADMIN",
        )]))
        .unwrap();
        let outcome = wait(rx, &expected(), Duration::from_secs(30)).await;
        assert_eq!(outcome, Outcome::Failed(expected()));
        assert_eq!(Instant::now(), begun);
    }
}
