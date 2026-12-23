#[test]
fn local_tool_bans_at_the_command_hook_without_a_broker() {
    let status = std::process::Command::new("python3")
        .args(["tests/acp_tool_bans.py", env!("CARGO_BIN_EXE_roger")])
        .status()
        .expect("run ACP command-hook trace");
    assert!(status.success(), "ACP command-hook trace failed: {status}");
}
