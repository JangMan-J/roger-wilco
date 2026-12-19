//! End to end overlay staging from a target's JSON declaration: staged files
//! exist only inside the private mount, nothing in the base tree changes, and
//! `{overlay}` in extra arguments resolves to the mount before the target runs.

#![cfg(unix)]

use roger_acp::{HookEndpoint, HookMount, HookSpec};
use serde_json::json;
use std::path::{Path, PathBuf};

fn declaration(base_dir: &Path, staged: serde_json::Value) -> HookSpec {
    serde_json::from_value(json!({
        "transport": "command",
        "format": "nested_hooks_map",
        "overlay": {
            "env_key": "APP_HOME",
            "base_dir": base_dir.to_string_lossy(),
            "preserve_subdirs": ["state"],
            "config_rel_path": "cfg/settings.json",
            "staged_files": staged
        },
        "extra_args": [
            "--flag={overlay}/cfg/agents/lead.md",
            "--data",
            "{overlay}/state",
            "--literal={not-expanded}"
        ],
        "events": [
            {"wire_event": "Start", "kind": "session_start", "timeout_secs": 5},
            {"wire_event": "Stop", "kind": "work_complete"}
        ],
        "reply_style": "additional_context"
    }))
    .unwrap()
}

fn base_tree(root: &Path) -> PathBuf {
    let base = root.join("home");
    std::fs::create_dir_all(base.join("cfg/agents")).unwrap();
    std::fs::create_dir_all(base.join("state")).unwrap();
    std::fs::write(base.join("cfg/settings.json"), "{\"hooks\":{}}").unwrap();
    std::fs::write(base.join("cfg/agents/lead.md"), "user file").unwrap();
    let outside = root.join("outside.md");
    std::fs::write(&outside, "outside").unwrap();
    std::os::unix::fs::symlink(&outside, base.join("cfg/agents/link.md")).unwrap();
    base
}

fn snapshot(dir: &Path) -> Vec<(PathBuf, String)> {
    fn walk(dir: &Path, prefix: &Path, out: &mut Vec<(PathBuf, String)>) {
        let mut entries: Vec<_> = std::fs::read_dir(dir)
            .unwrap()
            .flatten()
            .map(|entry| entry.path())
            .collect();
        entries.sort();
        for path in entries {
            let rel = path.strip_prefix(prefix).unwrap().to_path_buf();
            let meta = std::fs::symlink_metadata(&path).unwrap();
            if meta.file_type().is_symlink() {
                out.push((
                    rel,
                    format!("link -> {:?}", std::fs::read_link(&path).unwrap()),
                ));
            } else if meta.is_dir() {
                out.push((rel, "dir".into()));
                walk(&path, prefix, out);
            } else {
                out.push((
                    rel,
                    format!("file {:?} {:o}", std::fs::read_to_string(&path).unwrap(), {
                        use std::os::unix::fs::PermissionsExt;
                        meta.permissions().mode() & 0o777
                    }),
                ));
            }
        }
    }
    let mut out = Vec::new();
    walk(dir, dir, &mut out);
    out
}

#[test]
fn staged_files_and_overlay_args_live_only_for_the_mount_lifetime() {
    let temp = tempfile::tempdir().unwrap();
    let base = base_tree(temp.path());
    let outside = temp.path().join("outside.md");
    let before = snapshot(&base);
    let spec = declaration(
        &base,
        json!([
            {
                "rel_path": "cfg/agents/lead.md",
                "content": "---\nname: lead\nmain: true\n---\n# Lead\nMinimal.\n"
            },
            {
                "rel_path": "cfg/agents/link.md",
                "content": "replaces the link itself\n",
                "mode": 420
            },
            {
                "rel_path": "./cfg/agents/nested/helper.md",
                "content": "helper\n",
                "mode": 292
            }
        ]),
    );
    let endpoint = HookEndpoint {
        url: "http://127.0.0.1:9/hook".into(),
        token: "b".repeat(64),
    };
    let exe = temp.path().join("runner-bin");
    std::fs::write(&exe, "#!/bin/sh\n").unwrap();
    let mount = HookMount::stage(&spec, &endpoint, &exe).unwrap();
    let (env_key, overlay) = mount.env();
    assert_eq!(env_key, "APP_HOME");
    let overlay = PathBuf::from(overlay);
    assert!(overlay.is_dir());
    assert!(!overlay.starts_with(&base));

    // Staged content replaces linked names and creates missing directories.
    assert_eq!(
        std::fs::read_to_string(overlay.join("cfg/agents/lead.md")).unwrap(),
        "---\nname: lead\nmain: true\n---\n# Lead\nMinimal.\n"
    );
    assert_eq!(
        std::fs::read_to_string(overlay.join("cfg/agents/link.md")).unwrap(),
        "replaces the link itself\n"
    );
    assert_eq!(
        std::fs::read_to_string(overlay.join("cfg/agents/nested/helper.md")).unwrap(),
        "helper\n"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mode = |rel: &str| {
            std::fs::symlink_metadata(overlay.join(rel))
                .unwrap()
                .permissions()
                .mode()
                & 0o777
        };
        assert_eq!(mode("cfg/agents/lead.md"), 0o600);
        assert_eq!(mode("cfg/agents/link.md"), 0o644);
        assert_eq!(mode("cfg/agents/nested/helper.md"), 0o444);
        for rel in [
            "cfg/agents/lead.md",
            "cfg/agents/link.md",
            "cfg/agents/nested/helper.md",
        ] {
            assert!(
                !std::fs::symlink_metadata(overlay.join(rel))
                    .unwrap()
                    .file_type()
                    .is_symlink()
            );
        }
    }

    // Arguments that name the overlay resolve to this mount; others are kept.
    let text = overlay.to_string_lossy().into_owned();
    assert_eq!(
        mount.extra_args(),
        [
            format!("--flag={text}/cfg/agents/lead.md"),
            "--data".to_string(),
            format!("{text}/state"),
            "--literal={not-expanded}".to_string(),
        ]
    );

    // The base tree and the link target are byte-for-byte unchanged.
    assert_eq!(snapshot(&base), before);
    assert_eq!(std::fs::read_to_string(&outside).unwrap(), "outside");

    let dir = overlay.parent().unwrap().to_path_buf();
    drop(mount);
    assert!(!dir.exists());
    assert_eq!(snapshot(&base), before);
}

#[test]
fn unsafe_or_colliding_staged_paths_fail_validation_and_staging() {
    let temp = tempfile::tempdir().unwrap();
    let base = base_tree(temp.path());
    let before = snapshot(&base);
    let exe = temp.path().join("runner-bin");
    std::fs::write(&exe, "#!/bin/sh\n").unwrap();
    let endpoint = HookEndpoint {
        url: "http://127.0.0.1:9/hook".into(),
        token: "c".repeat(64),
    };
    for staged in [
        json!([{"rel_path": "../outside.md", "content": "x"}]),
        json!([{"rel_path": "/tmp/outside.md", "content": "x"}]),
        json!([{"rel_path": "", "content": "x"}]),
        json!([{"rel_path": ".", "content": "x"}]),
        json!([{"rel_path": "cfg/settings.json", "content": "x"}]),
        json!([{"rel_path": "cfg/settings.json/child", "content": "x"}]),
        json!([{"rel_path": "cfg", "content": "x"}]),
        json!([
            {"rel_path": "cfg/agents/a.md", "content": "x"},
            {"rel_path": "cfg/agents/a.md", "content": "y"}
        ]),
        json!([
            {"rel_path": "cfg/agents/a.md", "content": "x"},
            {"rel_path": "./cfg/agents/a.md", "content": "y"}
        ]),
        json!([{"rel_path": "cfg/agents/a.md", "content": "x", "mode": 0}]),
        json!([{"rel_path": "cfg/agents/a.md", "content": "x", "mode": 0o1000}]),
    ] {
        let spec = declaration(&base, staged.clone());
        let error = spec
            .validate()
            .err()
            .unwrap_or_else(|| panic!("accepted {staged}"));
        assert!(error.contains("overlay.staged_files"), "{error}");
        assert!(
            HookMount::stage(&spec, &endpoint, &exe).is_err(),
            "{staged}"
        );
        assert_eq!(snapshot(&base), before);
    }

    // The upper bound and a missing list are both accepted.
    let spec = declaration(
        &base,
        json!([{"rel_path": "cfg/agents/a.md", "content": "x", "mode": 0o777}]),
    );
    let mount = HookMount::stage(&spec, &endpoint, &exe).unwrap();
    let staged = PathBuf::from(mount.env().1).join("cfg/agents/a.md");
    assert_eq!(std::fs::read_to_string(&staged).unwrap(), "x");
    #[cfg(unix)]
    assert_eq!(
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::metadata(&staged).unwrap().permissions().mode() & 0o777
        },
        0o777
    );
    drop(mount);

    let mut plain = serde_json::to_value(&spec).unwrap();
    plain["overlay"]
        .as_object_mut()
        .unwrap()
        .remove("staged_files");
    let plain: HookSpec = serde_json::from_value(plain).unwrap();
    let mount = HookMount::stage(&plain, &endpoint, &exe).unwrap();
    let overlay = PathBuf::from(mount.env().1);
    assert!(overlay.join("cfg/settings.json").is_file());
    assert!(
        overlay.join("cfg/agents").is_symlink(),
        "no staged path, nothing materialized"
    );
    assert_eq!(mount.extra_args().len(), 4);
    drop(mount);
    assert_eq!(snapshot(&base), before);
}
