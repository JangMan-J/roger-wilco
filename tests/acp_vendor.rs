//! Local protocol peers; no external accounts or model calls.
use std::process::Command;

fn run(script: &str) {
    let status = Command::new(if cfg!(windows) { "python" } else { "python3" })
        .args(["-I", script, env!("CARGO_BIN_EXE_roger")])
        .status()
        .expect("Python required for stdio integration tests");
    assert!(status.success(), "{script} exited {status}");
}

#[test]
fn vendor_extensions() {
    run("tests/acp_vendor.py");
}

#[test]
fn vendor_lifecycle() {
    run("tests/acp_vendor_lifecycle.py");
}
