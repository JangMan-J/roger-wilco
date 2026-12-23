//! A local app-server peer; no external accounts or model calls.
use std::process::Command;

#[test]
fn one_session() {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_appserver.py", env!("CARGO_BIN_EXE_roger")])
        // vocab-allow: ACP state_update wire value
        .env("ACP_STOP_STATE", "idle")
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "tests/acp_appserver.py exited {status}");
}
