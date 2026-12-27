//! A local stream-json peer; no external accounts or model calls.
use std::process::Command;

#[test]
fn one_client_through_the_whole_surface() {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", "tests/acp_streamjson.py", env!("CARGO_BIN_EXE_roger")])
        // vocab-allow: ACP state_update wire value
        .env("ACP_STOP_STATE", "idle")
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "tests/acp_streamjson.py exited {status}");
}
