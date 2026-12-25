//! End to end overlay staging from a target's JSON declaration: staged files
//! exist only inside the private mount, nothing in the base tree changes, and
//! `{overlay}` in extra arguments resolves to the mount before the target runs.

#![cfg(unix)]

use agent_client_protocol::ByteStreams;
use roger_acp::{AcpAgentConfig, HookEndpoint, HookMount, HookSpec, ServeMode, serve_with_hooks};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio_util::compat::{TokioAsyncReadCompatExt, TokioAsyncWriteCompatExt};

fn declaration_with(base_dir: &Path, staged: Value, session_files: Value) -> HookSpec {
    serde_json::from_value(json!({
        "transport": "command",
        "format": "nested_hooks_map",
        "overlay": {
            "env_key": "APP_HOME",
            "base_dir": base_dir.to_string_lossy(),
            "preserve_subdirs": ["state"],
            "config_rel_path": "cfg/settings.json",
            "staged_files": staged,
            "session_files": session_files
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

fn declaration(base_dir: &Path, staged: Value) -> HookSpec {
    declaration_with(base_dir, staged, json!([]))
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

#[test]
fn session_files_validation_and_serialization() {
    let temp = tempfile::tempdir().unwrap();
    let base = base_tree(temp.path());
    let valid = declaration_with(
        &base,
        json!([{"rel_path": "cfg/agents/lead.md", "content": "lead"}]),
        json!([
            {"rel_path": "notes/{session_id}.dat", "content": "id={session_id}\n"},
            {"rel_path": "cfg/notes/{session_id}/meta.txt", "content": "ok", "mode": 0o644},
        ]),
    );
    valid.validate().unwrap();
    let encoded = serde_json::to_value(&valid).unwrap();
    assert!(encoded["overlay"]["session_files"].is_array());

    // Omitting `session_files` keeps serialization compact and deserializes cleanly.
    let mut compact = encoded.clone();
    compact["overlay"]
        .as_object_mut()
        .unwrap()
        .remove("session_files");
    let decoded: HookSpec = serde_json::from_value(compact).unwrap();
    assert!(decoded.overlay.session_files.is_empty());
    assert!(
        serde_json::to_value(&decoded).unwrap()["overlay"]
            .get("session_files")
            .is_none()
    );

    for (staged, session_files, needle) in [
        (
            json!([]),
            json!([{"rel_path": "notes/fixed.dat", "content": "x"}]),
            "overlay.session_files",
        ),
        (
            json!([]),
            json!([{"rel_path": "../{session_id}.dat", "content": "x"}]),
            "overlay.session_files",
        ),
        (
            json!([]),
            json!([{"rel_path": "/{session_id}.dat", "content": "x"}]),
            "overlay.session_files",
        ),
        (
            json!([]),
            json!([{"rel_path": "", "content": "x"}]),
            "overlay.session_files",
        ),
        (
            json!([]),
            json!([{"rel_path": "cfg/settings.json/{session_id}.dat", "content": "x"}]),
            "collides",
        ),
        (
            json!([{"rel_path": "notes/session.dat", "content": "a"}]),
            json!([{"rel_path": "notes/{session_id}.dat", "content": "b"}]),
            "collides",
        ),
        (
            json!([]),
            json!([
                {"rel_path": "notes/{session_id}.dat", "content": "a"},
                {"rel_path": "./notes/{session_id}.dat", "content": "b"},
            ]),
            "collides",
        ),
        (
            json!([]),
            json!([{"rel_path": "notes/{session_id}.dat", "content": "x", "mode": 0}]),
            "0o001",
        ),
        (
            json!([]),
            json!([{"rel_path": "notes/{session_id}.dat", "content": "x", "mode": 0o1000}]),
            "0o001",
        ),
    ] {
        let spec = declaration_with(&base, staged, session_files);
        let error = spec.validate().unwrap_err();
        assert!(error.contains(needle), "{error}");
    }
}

#[test]
fn session_files_stage_without_clobbering_and_drop_cleanly() {
    let temp = tempfile::tempdir().unwrap();
    let base = base_tree(temp.path());
    std::fs::create_dir_all(base.join("notes")).unwrap();
    std::fs::write(base.join("notes/resumed.dat"), "existing resumed content\n").unwrap();
    let outside = temp.path().join("outside.md");
    std::os::unix::fs::symlink(&outside, base.join("notes/linked.dat")).unwrap();
    let before = snapshot(&base);

    let spec = declaration_with(
        &base,
        json!([]),
        json!([
            {"rel_path": "notes/{session_id}.dat", "content": "session={session_id}\n"},
            {"rel_path": "nested/{session_id}/info.txt", "content": "nested:{session_id}\n", "mode": 0o640},
        ]),
    );
    let endpoint = HookEndpoint {
        url: "http://127.0.0.1:9/hook".into(),
        token: "d".repeat(64),
    };
    let exe = temp.path().join("runner-bin");
    std::fs::write(&exe, "#!/bin/sh\n").unwrap();
    let mount = HookMount::stage(&spec, &endpoint, &exe).unwrap();
    let stager = mount.session_stager().expect("non-empty session_files");
    let overlay = PathBuf::from(mount.env().1);
    assert!(
        overlay.join("notes").is_symlink(),
        "parent stays linked until session opens"
    );

    // Unsafe session identifiers must fail without touching base_dir or overlay.
    for bad in [
        "", ".", "..", "../evil", "..\\evil", "a/b", "a\\b", "bad\0id",
    ] {
        assert!(mount.stage_session(bad).is_err(), "accepted {bad:?}");
        assert!(stager.stage_session(bad).is_err(), "accepted {bad:?}");
    }
    assert_eq!(snapshot(&base), before);

    // Stage a fresh session id cleanly inside real overlay dirs at 0o600 / declared mode.
    mount.stage_session("abc-123").unwrap();
    assert!(!overlay.join("notes").is_symlink());
    let first = overlay.join("notes/abc-123.dat");
    let second = overlay.join("nested/abc-123/info.txt");
    assert_eq!(
        std::fs::read_to_string(&first).unwrap(),
        "session=abc-123\n"
    );
    assert_eq!(
        std::fs::read_to_string(&second).unwrap(),
        "nested:abc-123\n"
    );
    assert!(!base.join("notes/abc-123.dat").exists());
    assert!(!base.join("nested").exists());
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::symlink_metadata(&first)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::symlink_metadata(&second)
                .unwrap()
                .permissions()
                .mode()
                & 0o777,
            0o640
        );
    }

    // Never clobber an existing file in the overlay or a mirrored file from base_dir.
    std::fs::write(&first, "custom existing\n").unwrap();
    stager.stage_session("abc-123").unwrap();
    assert_eq!(
        std::fs::read_to_string(&first).unwrap(),
        "custom existing\n"
    );

    mount.stage_session("resumed").unwrap();
    assert!(
        std::fs::symlink_metadata(overlay.join("notes/resumed.dat"))
            .unwrap()
            .file_type()
            .is_symlink()
    );
    assert_eq!(
        std::fs::read_to_string(base.join("notes/resumed.dat")).unwrap(),
        "existing resumed content\n"
    );

    mount.stage_session("linked").unwrap();
    assert_eq!(std::fs::read_to_string(&outside).unwrap(), "outside");

    let dir = overlay.parent().unwrap().to_path_buf();
    drop(mount);
    assert!(!dir.exists());
    assert_eq!(snapshot(&base), before);
}

#[tokio::test]
async fn session_files_staged_before_prompt_in_live_session() {
    const PEER: &str = r#"
import json, os, pathlib, stat, sys

proto = sys.argv[1]
override_sid = sys.argv[2]
home = pathlib.Path(os.environ["APP_HOME"])

def send(**msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)

for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    mid = msg.get("id")
    if method is None:
        continue
    if method == "initialize":
        if proto == "2":
            send(id=mid, result=dict(protocolVersion=2, info=dict(name="peer", version="1"), capabilities=dict(session={})))
        else:
            send(id=mid, result=dict(protocolVersion=1, agentInfo=dict(name="peer", version="1"), agentCapabilities={}))
    elif method == "session/new":
        # The session file must not exist yet while the peer handles session/new.
        target_path = home / f"notes/{override_sid}.dat"
        assert not os.path.lexists(target_path), f"unexpected pre-existing path {target_path}"
        send(id=mid, result=dict(sessionId=override_sid))
    elif method == "session/prompt":
        sid = msg["params"]["sessionId"]
        target_path = home / f"notes/{sid}.dat"
        assert target_path.is_file() and not target_path.is_symlink(), f"missing staged file {target_path}"
        mode = stat.S_IMODE(os.lstat(target_path).st_mode)
        assert mode == 0o600, f"unexpected mode {oct(mode)}"
        content = target_path.read_text()
        send(
            method="session/update",
            params=dict(
                sessionId=sid,
                update=dict(
                    sessionUpdate="agent_message_chunk",
                    content=dict(type="text", text=content),
                ),
            ),
        )
        send(id=mid, result=dict(stopReason="end_turn"))
    else:
        send(id=mid, result={})
"#;

    for (mode, proto, sid, init_req) in [
        (
            ServeMode::AdaptiveV2,
            "1",
            "sess-v1-42",
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 2, "capabilities": {}}}),
        ),
        (
            ServeMode::AdaptiveV2,
            "2",
            "sess-v2-42",
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 2, "capabilities": {}}}),
        ),
        (
            ServeMode::Pinned(1),
            "1",
            "sess-p1-42",
            json!({"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": 1, "clientCapabilities": {}}}),
        ),
    ] {
        let temp = tempfile::tempdir().unwrap();
        let base = base_tree(temp.path());
        let before = snapshot(&base);
        let mut spec = declaration_with(
            &base,
            json!([]),
            json!([{"rel_path": "notes/{session_id}.dat", "content": "session={session_id}\n"}]),
        );
        spec.extra_args.clear();
        // Concurrent test processes may share XDG_STATE_HOME. Their synthesized
        // sessions need distinct receipt locks even though their cwd differs.
        let sid = format!("{sid}-{}", std::process::id());
        let config = AcpAgentConfig::new("python3").args(["-u", "-c", PEER, proto, sid.as_str()]);

        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (srv_read, srv_write) = tokio::io::split(server_io);
        let transport = ByteStreams::new(srv_write.compat_write(), srv_read.compat());
        let server = tokio::spawn(async move {
            serve_with_hooks(transport, config, mode, Some(&spec), false).await
        });

        let (cli_read, mut cli_write) = tokio::io::split(client_io);
        let mut lines = BufReader::new(cli_read).lines();
        async fn send_line(writer: &mut tokio::io::WriteHalf<tokio::io::DuplexStream>, msg: Value) {
            let mut raw = msg.to_string();
            raw.push('\n');
            writer.write_all(raw.as_bytes()).await.unwrap();
        }
        async fn recv_id(
            lines: &mut tokio::io::Lines<BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
            want_id: i64,
        ) -> (Value, Vec<Value>) {
            let mut notifications = Vec::new();
            while let Some(line) = lines.next_line().await.unwrap() {
                let frame: Value = serde_json::from_str(&line).unwrap();
                if frame.get("id").and_then(Value::as_i64) == Some(want_id) {
                    return (frame, notifications);
                }
                notifications.push(frame);
            }
            panic!("stream closed before reply id={want_id}");
        }

        send_line(&mut cli_write, init_req).await;
        let (init_reply, _) = recv_id(&mut lines, 1).await;
        assert!(init_reply.get("result").is_some(), "{init_reply}");

        send_line(
            &mut cli_write,
            json!({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": temp.path(), "mcpServers": []}}),
        )
        .await;
        let (new_reply, _) = recv_id(&mut lines, 2).await;
        assert_eq!(new_reply["result"]["sessionId"], sid, "{new_reply}");
        assert!(!base.join(format!("notes/{sid}.dat")).exists());

        send_line(
            &mut cli_write,
            json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "session/prompt",
                "params": {
                    "sessionId": sid,
                    "prompt": [{"type": "text", "text": "check"}],
                }
            }),
        )
        .await;
        let (prompt_reply, notes) = recv_id(&mut lines, 3).await;
        assert!(prompt_reply.get("result").is_some(), "{prompt_reply}");
        let expected_content = format!("session={sid}\n");
        let mut saw_chunk = notes.iter().any(|n| {
            n["method"] == "session/update"
                && n["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
                && n["params"]["update"]["content"]["text"] == expected_content
        });
        while !saw_chunk {
            let line = lines.next_line().await.unwrap().expect("agent chunk");
            let frame: Value = serde_json::from_str(&line).unwrap();
            if frame["method"] == "session/update"
                && frame["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
                && frame["params"]["update"]["content"]["text"] == expected_content
            {
                saw_chunk = true;
            }
        }
        assert!(saw_chunk);

        // In synthesized v2 the reply acknowledges admission, not completion.
        // Closing the reader at the first chunk races the final state write.
        if proto == "1" && init_reply["result"]["protocolVersion"] == 2 {
            let end = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                loop {
                    let line = lines.next_line().await.unwrap().expect("final state");
                    let frame: Value = serde_json::from_str(&line).unwrap();
                    let update = &frame["params"]["update"];
                    if update["sessionUpdate"] == "state_update" && update["state"] == "idle" {
                        break update.clone();
                    }
                }
            })
            .await
            .expect("missing completion");
            assert_eq!(end["stopReason"], "end_turn");
        }

        drop(lines);
        drop(cli_write);
        tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .expect("server shutdown timeout")
            .unwrap()
            .unwrap();
        assert_eq!(snapshot(&base), before);
    }

    // Unsafe sessionId returned by a target is rejected on session/new across both synthesis and native paths.
    for proto in ["1", "2"] {
        let temp = tempfile::tempdir().unwrap();
        let base = base_tree(temp.path());
        let before = snapshot(&base);
        let mut spec = declaration_with(
            &base,
            json!([]),
            json!([{"rel_path": "notes/{session_id}.dat", "content": "session={session_id}\n"}]),
        );
        spec.extra_args.clear();
        let config = AcpAgentConfig::new("python3").args(["-u", "-c", PEER, proto, "../evil"]);
        let (client_io, server_io) = tokio::io::duplex(64 * 1024);
        let (srv_read, srv_write) = tokio::io::split(server_io);
        let server = tokio::spawn(async move {
            serve_with_hooks(
                ByteStreams::new(srv_write.compat_write(), srv_read.compat()),
                config,
                ServeMode::AdaptiveV2,
                Some(&spec),
                false,
            )
            .await
        });
        let (cli_read, mut cli_write) = tokio::io::split(client_io);
        let mut lines = BufReader::new(cli_read).lines();
        cli_write
            .write_all(
                b"{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"initialize\",\"params\":{\"protocolVersion\":2,\"capabilities\":{}}}\n",
            )
            .await
            .unwrap();
        let _ = lines.next_line().await.unwrap().unwrap();
        let new_req = json!({"jsonrpc": "2.0", "id": 2, "method": "session/new", "params": {"cwd": temp.path(), "mcpServers": []}});
        cli_write
            .write_all(format!("{new_req}\n").as_bytes())
            .await
            .unwrap();
        let reply: Value =
            serde_json::from_str(&lines.next_line().await.unwrap().unwrap()).unwrap();
        assert!(reply.get("error").is_some(), "expected error: {reply}");
        drop(lines);
        drop(cli_write);
        tokio::time::timeout(std::time::Duration::from_secs(5), server)
            .await
            .expect("rejected server shutdown timeout")
            .unwrap()
            .unwrap();
        assert!(!temp.path().join("evil.dat").exists());
        assert_eq!(snapshot(&base), before);
    }
}
