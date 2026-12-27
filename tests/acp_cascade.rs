//! Local protocol peer; no external accounts or model calls.
use std::process::Command;

#[test]
fn native_cascade_session() {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_cascade.py", env!("CARGO_BIN_EXE_roger")])
        // vocab-allow: ACP state_update wire value
        .env("ACP_STOP_STATE", "idle")
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "tests/acp_cascade.py exited {status}");
}

#[test]
fn native_cascade_elicitation_forward_opt_in_and_question_cancel() {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_cascade.py", env!("CARGO_BIN_EXE_roger")])
        .env("ACP_SCENARIO", "interactions")
        .env("ACP_ELICIT_MODE", "forward")
        // vocab-allow: ACP state_update wire value
        .env("ACP_STOP_STATE", "idle")
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "tests/acp_cascade.py exited {status}");
}

#[test]
fn native_cascade_elicitation_cancels_by_default() {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_cascade.py", env!("CARGO_BIN_EXE_roger")])
        .env("ACP_SCENARIO", "interactions")
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "tests/acp_cascade.py exited {status}");
}

fn readiness_scenario(scenario: &str) {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_cascade.py", env!("CARGO_BIN_EXE_roger")])
        .env("ACP_STOP_STATE", "idle")
        .env("ACP_SCENARIO", scenario)
        .status()
        .expect("Python required for stdio integration tests");
    assert!(
        status.success(),
        "tests/acp_cascade.py {scenario} exited {status}"
    );
}

#[test]
fn native_cascade_first_send_waits_for_mcp_readiness() {
    readiness_scenario("readiness");
}

#[test]
fn native_cascade_first_send_falls_through_after_the_readiness_bound() {
    readiness_scenario("readiness-timeout");
}

#[test]
fn native_cascade_empty_registry_skips_the_readiness_gate() {
    readiness_scenario("readiness-empty");
}

fn donor_tree_scenario(mode: &str) {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args([
            "-I",
            "tests/acp_cascade_group.py",
            env!("CARGO_BIN_EXE_roger"),
        ])
        .env("ACP_STOP_STATE", "idle")
        .env("ACP_TREE_MODE", mode)
        .status()
        .expect("Python required for stdio integration tests");
    assert!(
        status.success(),
        "tests/acp_cascade_group.py {mode} exited {status}"
    );
}

#[cfg(unix)]
#[test]
fn native_cascade_clean_exit_terminates_leftover_donor_children() {
    donor_tree_scenario("clean");
}

#[cfg(unix)]
#[test]
fn native_cascade_error_exit_terminates_leftover_donor_children() {
    donor_tree_scenario("error");
}

fn declared_scenario(scenario: &str) {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_cascade.py", env!("CARGO_BIN_EXE_roger")])
        .env("ACP_STOP_STATE", "idle")
        .env("ACP_SCENARIO", scenario)
        .status()
        .expect("Python required for stdio integration tests");
    assert!(
        status.success(),
        "tests/acp_cascade.py {scenario} exited {status}"
    );
}

#[test]
fn native_cascade_merges_client_servers_before_the_donor_reads_the_registry() {
    declared_scenario("declared");
}

#[test]
fn native_cascade_retries_the_first_donor_call_until_the_listener_binds() {
    declared_scenario("listener-delay");
}

#[test]
fn native_cascade_bootstrap_reply_has_a_deadline() {
    declared_scenario("silent");
}

#[test]
fn native_cascade_server_mode_full_surface() {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_cascade.py", env!("CARGO_BIN_EXE_roger")])
        // vocab-allow: ACP state_update wire value
        .env("ACP_STOP_STATE", "idle")
        .env("ACP_SCENARIO", "server-mode")
        .status()
        .expect("Python required for stdio integration tests");
    assert!(
        status.success(),
        "tests/acp_cascade.py server-mode exited {status}"
    );
}
