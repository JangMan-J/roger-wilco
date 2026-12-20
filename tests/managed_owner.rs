//! Managed donor ownership, exercised through the shipped `roger acpx owner`
//! and `open --managed` paths with a real synthetic v1 donor process.
//!
//! Asserts the decided boundary: an attachment EOF mid-turn detaches only the
//! client; the donor keeps its PID/start identity; a second adapter rebinds to
//! the same running donor and session without a second native initialize or
//! session/new; an explicit close reaps the donor and ends the owner. This is a
//! process-level test of product code, not a fixture replay. No model inference.

use std::process::Command;

const DONOR: &str = include_str!("managed-owner/donor.py");
const DRIVE: &str = include_str!("managed-owner/drive.py");

#[test]
fn managed_owner_survives_detach_and_reattach() {
    let root = std::env::temp_dir().join(format!("roger-managed-owner-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    std::fs::create_dir_all(&root).unwrap();
    std::fs::write(root.join("donor.py"), DONOR).unwrap();
    std::fs::write(root.join("drive.py"), DRIVE).unwrap();

    let output = Command::new("python3")
        .arg(root.join("drive.py"))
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