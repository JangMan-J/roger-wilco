//! Drive the public catalog/stdio boundary using a local peer, without model credentials.
use std::process::Command;

#[cfg(unix)]
#[test]
fn target_group_teardown() {
    let status = Command::new("python3")
        .args(["-I", "tests/acp_process.py", env!("CARGO_BIN_EXE_roger")])
        .status()
        .unwrap();
    assert!(status.success());
}

#[cfg(unix)]
#[test]
fn donor_stdio_lends_host_tools() {
    let status = Command::new("python3")
        .args(["-I", "tests/acp_lend.py", env!("CARGO_BIN_EXE_roger")])
        .status()
        .unwrap();
    assert!(status.success());
}

#[test]
fn forward_and_bridge() {
    let state = tempfile::tempdir().unwrap();
    let status = Command::new("python3")
        .env("XDG_STATE_HOME", state.path())
        .env("TMPDIR", state.path())
        .args(["-I", "tests/acp_forward.py", env!("CARGO_BIN_EXE_roger")])
        // vocab-allow: ACP state_update wire value
        .env("ACP_STOP_STATE", "idle")
        .status()
        .unwrap();
    assert!(status.success());
}
