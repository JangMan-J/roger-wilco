//! Managed donor ownership, exercised through the shipped `roger acpx owner`
//! and `open --managed` paths with a real synthetic v1 donor process.
//!
//! Asserts the decided boundary: an attachment EOF mid-prompt detaches only the
//! client; the donor keeps its PID/start identity; a second adapter rebinds to
//! the same running donor and session without a second native initialize or
//! session/new; an explicit close reaps the donor and ends the owner. The
//! teardown controls check that every owner exit path is recorded as what it
//! was. These are process-level tests of product code, not fixture replays. No
//! model inference.

use std::process::Command;

const DONOR: &str = include_str!("managed-owner/donor.py");
const DRIVE: &str = include_str!("managed-owner/drive.py");
const TEARDOWN: &str = include_str!("managed-owner/teardown.py");

fn run(script: &str, name: &str) {
    let root =
        std::env::temp_dir().join(format!("roger-managed-owner-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("donor.py"), DONOR).unwrap();
    let source = match script {
        "drive.py" => DRIVE,
        "teardown.py" => TEARDOWN,
        other => panic!("unknown managed-owner script {other}"),
    };
    std::fs::write(root.join(script), source).unwrap();

    let output = Command::new("python3")
        .arg(root.join(script))
        .env("ROGER_BIN", env!("CARGO_BIN_EXE_roger"))
        .output()
        .expect("python3 required for the managed-owner process test");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let _ = std::fs::remove_dir_all(&root);
    assert!(
        output.status.success() && stdout.contains("VERDICT: PASS"),
        "managed-owner process test failed\nstatus: {}\nstdout:\n{stdout}\nstderr:\n{stderr}",
        output.status
    );
}

#[test]
fn managed_owner_survives_detach_and_reattach() {
    run("drive.py", "continuity");
}

/// A forced reap, a close timeout, a signalled owner, a stale binding, a
/// descendant outside the group and a terminate during work are each recorded
/// as what they were, never as a clean drain.
#[test]
fn managed_owner_teardown_is_recorded() {
    run("teardown.py", "teardown");
}
