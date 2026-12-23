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
