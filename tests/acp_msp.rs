//! Local protocol peers; no external accounts or model calls.
use std::process::Command;

fn run(script: &str) {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", script, env!("CARGO_BIN_EXE_roger")])
        // vocab-allow: upstream MSP method namespace
        .env("MSP_WORK", "turn")
        // vocab-allow: ACP state_update wire value
        .env("ACP_STOP_STATE", "idle")
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "{script} exited {status}");
}

#[test]
fn selective_native_cancellation() {
    run("tests/acp_msp.py");
}

#[test]
fn interrupt_and_reuse() {
    run("tests/acp_msp_session.py");
}

#[test]
fn catalog_permissions() {
    run("tests/acp_msp_permission.py");
}

#[test]
fn native_features() {
    run("tests/acp_msp_features.py");
}

#[test]
fn native_lifecycle() {
    run("tests/acp_msp_lifecycle.py");
}

fn run_cases(script: &str, cases: &[&str]) {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", script, env!("CARGO_BIN_EXE_roger")])
        .args(cases)
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "{script} exited {status}");
}

#[test]
fn native_controls() {
    // Compaction projection and the subagent roster query. Child control and
    // rewind have no ACPv2 client consumer, so they are not asserted here.
    run_cases(
        "tests/acp_msp_controls.py",
        &[
            "auto",
            "compact",
            "noop",
            "unavailable",
            "list",
            "slash",
            "slash-early",
            "slash-cancel",
            "slash-late-noop",
            "slash-noop",
            "slash-failed",
            "slash-rejected",
            "session-list",
            "titles",
        ],
    );
}
