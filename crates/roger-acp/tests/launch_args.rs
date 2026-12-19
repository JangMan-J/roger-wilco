use roger_acp::catalog::resolve_open;
use serde_json::json;
use std::path::Path;

#[test]
fn catalog_keeps_hook_arguments_out_of_discovery() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("targets.json");
    let target = json!({
        "id": "worker", "harness_label": "Worker", "transport": "local",
        "command": "worker bin", "args": ["acp", "--label", "two words"],
        "hook_args": ["--agent=bridge", "--home={overlay}/data"],
        "hooks": {
            "transport": "command", "format": "nested_hooks_map",
            "overlay": {"env_key":"HOME", "base_dir":dir.path(),
                        "preserve_subdirs":[], "config_rel_path":"settings.json"},
            "events": [{"wire_event":"Start", "kind":"session_start"}],
            "reply_style": "additional_context"
        }
    });
    std::fs::write(&path, json!({"targets":[target]}).to_string()).unwrap();
    let plan = resolve_open("worker/model", Some(&path));
    assert!(plan.is_ok(), "{plan:?}");
    let target = plan.unwrap().target;
    let (_, config) = target.local_config().unwrap();
    assert_eq!(config.command(), Path::new("worker bin"));
    assert_eq!(config.arguments(), ["acp", "--label", "two words"]);
    assert_eq!(
        target.hooks.unwrap().extra_args,
        ["--agent=bridge", "--home={overlay}/data"]
    );
}

#[test]
fn catalog_rejects_arguments_that_would_be_lost_or_duplicated() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("targets.json");
    for (mut target, field) in [
        (json!({"command":["worker", "acp"], "args":["acp"]}), "args"),
        (
            json!({"command":["worker"], "hook_args":["--home={overlay}"]}),
            "hook_args",
        ),
    ] {
        target["id"] = json!("worker");
        target["harness_label"] = json!("Worker");
        target["transport"] = json!("local");
        std::fs::write(&path, json!({"targets":[target]}).to_string()).unwrap();
        let result = resolve_open("worker/model", Some(&path));
        assert!(matches!(&result, Err(e) if e.contains(field)), "{result:?}");
    }
}
