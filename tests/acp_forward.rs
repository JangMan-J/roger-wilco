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
    for script in ["acp_account", "acp_work", "acp_effects", "acp_forward"] {
        let status = Command::new("python3")
            .env("XDG_STATE_HOME", state.path())
            .env("TMPDIR", state.path())
            // vocab-allow: ACP state_update wire value
            .env("ACP_STOP_STATE", "idle")
            .args([
                "-I",
                &format!("tests/{script}.py"),
                env!("CARGO_BIN_EXE_roger"),
            ])
            .status()
            .unwrap();
        assert!(status.success(), "{script}: {status}");
    }
}
