//! Managed donor ownership, exercised through the shipped `roger acpx owner`
//! and `open --managed` paths with synthetic v1 and v2 donor processes.
//!
//! Asserts the decided boundary: an attachment EOF mid-prompt detaches only the
//! client; the donor keeps its PID/start identity; a second adapter rebinds to
//! the same running donor and session without a second native initialize or
//! session/new; an explicit close reaps the donor and ends the owner. The
//! teardown controls check that every owner exit path is recorded as what it
//! was. These are process-level tests of product code, not fixture replays. No
//! model inference.

use std::process::Command;

const IDENTITY: &str = include_str!("managed-owner/identity.py");
const DONOR: &str = include_str!("managed-owner/donor.py");
const DRIVE: &str = include_str!("managed-owner/drive.py");
const TEARDOWN: &str = include_str!("managed-owner/teardown.py");

fn run(script: &str, name: &str) {
    // Darwin's default TMPDIR alone can take up most of sockaddr_un.sun_path.
    #[cfg(target_os = "macos")]
    let fixture = tempfile::tempdir_in("/tmp").unwrap();
    #[cfg(not(target_os = "macos"))]
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().join(name);
    std::fs::create_dir(&root).unwrap();
    std::fs::write(root.join("identity.py"), IDENTITY).unwrap();
    std::fs::write(root.join("donor.py"), DONOR).unwrap();
    let source = match script {
        "drive.py" => DRIVE,
        "teardown.py" => TEARDOWN,
        other => panic!("unknown managed-owner script {other}"),
    };
    std::fs::write(root.join(script), source).unwrap();

    let python = if cfg!(windows) { "python" } else { "python3" };
    let output = Command::new(python)
        .arg(root.join(script))
        .env("ROGER_BIN", env!("CARGO_BIN_EXE_roger"))
        .env("DONOR_MODE", name)
        .output()
        .expect("python3 required for the managed-owner process test");

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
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

#[test]
fn managed_owner_preserves_native_v2_across_reattach() {
    run("drive.py", "native-v2");
}

#[test]
fn managed_pinned_v2_tries_sparse_setup_without_inventing_support() {
    run("drive.py", "sparse-v2");
}

/// A forced reap, a close timeout, a signalled owner, a stale binding, a
/// descendant outside the group and a terminate during work are each recorded
/// as what they were, never as a clean drain.
#[test]
fn managed_owner_teardown_is_recorded() {
    run("teardown.py", "teardown");
}
