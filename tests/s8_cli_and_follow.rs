//! S8 conformance (`design/implementation.md` §6 S8, `design/protocol.md` §§6–7):
//! 1. Native `roger::Client::follow` reconnect across `after: 12` -> `13, 14, 15`
//!    without gap, duplicate, or settlement, `bounded: true` watermark stop when
//!    `16` commits after attachment, and pinned-deadline `Scanned` heartbeats
//!    across non-matching traffic.
//! 2. Full two-executable `roger` CLI + multi-daemon `wilco` integration covering
//!    `status|peers|pass|join|leave|identity|send|inbox|ack|receipt|blob|group|offer|claim|close|op-status`,
//!    live `--id` / `--owner` / `--peer` rotation with fresh QUIC RPK dial,
//!    2-hop remote `--authority` `blob` export, and fast `ipc_version` skew failure.

use roger::{
    Client, FollowActive, FollowEvent, FollowFilter, FollowOptions, Value, parse_json_value,
};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt as _;
use tokio::net::UnixListener;
use tokio::task::JoinHandle;
use wilco::peer::{Config, Node};

struct LiveDaemon {
    pub data_dir: PathBuf,
    pub socket: PathBuf,
    pub node: Arc<Node>,
    ipc_task: JoinHandle<()>,
}

impl LiveDaemon {
    async fn start(root: &Path) -> Self {
        let data_dir = root.join("data");
        let socket = root.join("run/peer.sock");
        let node = Node::start(Config {
            data_dir: data_dir.clone(),
            bind: SocketAddr::from(([127, 0, 0, 1], 0)),
            default_offer_ttl_ms: 300_000,
            discovery: false,
        })
        .await
        .expect("start wilco node");
        let listener = wilco::ipc_server::bind(&socket).expect("bind peer.sock");
        let ipc_task = tokio::spawn(wilco::ipc_server::accept_loop(node.clone(), listener));
        Self {
            data_dir,
            socket,
            node,
            ipc_task,
        }
    }
}

impl Drop for LiveDaemon {
    fn drop(&mut self) {
        self.ipc_task.abort();
        let _ = std::fs::remove_file(&self.socket);
    }
}

fn roger_json(daemon: &LiveDaemon, args: &[&str]) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("--data-dir")
        .arg(&daemon.data_dir)
        .arg("--socket")
        .arg(&daemon.socket)
        .arg("--json")
        .args(args)
        .output()
        .expect("invoke roger");
    assert!(
        out.status.success(),
        "roger {:?} failed (code {:?}):\nstdout: {}\nstderr: {}",
        args,
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    let text = String::from_utf8(out.stdout).expect("utf8 stdout");
    parse_json_value(text.trim()).expect("valid canonical JSON output")
}

fn roger_fail(data_dir: &Path, socket: &Path, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("--data-dir")
        .arg(data_dir)
        .arg("--socket")
        .arg(socket)
        .args(args)
        .output()
        .expect("invoke roger");
    assert!(
        !out.status.success(),
        "expected roger {:?} to fail, got stdout: {}",
        args,
        String::from_utf8_lossy(&out.stdout)
    );
    String::from_utf8_lossy(&out.stderr).to_string()
}

fn str_field<'a>(v: &'a Value, k: &str) -> &'a str {
    v.get(k)
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("missing {k} in {v:?}"))
}

#[tokio::test(flavor = "multi_thread")]
async fn native_follow_reconnect_watermark_bounded_and_scanned_heartbeat() {
    let tmp = tempfile::tempdir().unwrap();
    let daemon = LiveDaemon::start(&tmp.path().join("p")).await;

    let sender = Client::create(&tmp.path().join("sender"), &daemon.socket)
        .await
        .unwrap();
    let reader_dir = tmp.path().join("reader");
    let reader = Client::create(&reader_dir, &daemon.socket).await.unwrap();
    let reader_id = reader.id().to_string();

    let (active0, mut stream0) = reader
        .follow(
            "mail",
            FollowFilter::default(),
            FollowOptions {
                after: Some(0),
                lookback_ms: None,
                bounded: false,
                heartbeat_ms: 5_000,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        active0,
        FollowActive {
            after: 0,
            watermark: 0,
            truncated: false,
        }
    );

    // A quiet follower should not own the mailbox store between deliveries.
    let concurrent = Client::open(&reader_dir, &daemon.socket, &reader_id).await;
    assert!(concurrent.is_ok(), "waiting for mail held the client lock");
    concurrent
        .unwrap()
        .send_body(sender.id(), None, &[], "ready")
        .await
        .unwrap();

    for seq in 1..=12u64 {
        sender
            .send_body(
                &reader_id,
                Some(&format!("m-{seq}")),
                &[],
                &format!("msg-{seq}"),
            )
            .await
            .unwrap();
    }

    for expected_seq in 1..=12u64 {
        let ev = tokio::time::timeout(Duration::from_secs(5), stream0.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match ev {
            FollowEvent::Mail {
                item_id,
                position,
                delivery,
            } => {
                assert_eq!(position, expected_seq);
                assert_eq!(item_id, format!("mail:{reader_id}:{expected_seq}"));
                assert_eq!(delivery.seq, expected_seq);
                assert_eq!(
                    delivery.body(),
                    Some(format!("msg-{expected_seq}").as_str())
                );
            }
            other => panic!("expected Mail event, got {other:?}"),
        }
    }

    // Disconnect BOTH FollowStream and Client (closing the IPC socket).
    drop(stream0);
    drop(reader);

    // Commit deliveries 13 and 14 while reader is disconnected.
    for seq in [13u64, 14] {
        sender
            .send_body(
                &reader_id,
                Some(&format!("m-{seq}")),
                &[],
                &format!("msg-{seq}"),
            )
            .await
            .unwrap();
    }

    // Reopen Client on a fresh peer.sock connection and attach from after: 12.
    let reader = Client::open(&reader_dir, &daemon.socket, &reader_id)
        .await
        .unwrap();
    let (active12, mut live_stream) = reader
        .follow(
            "mail",
            FollowFilter::default(),
            FollowOptions {
                after: Some(12),
                lookback_ms: None,
                bounded: false,
                heartbeat_ms: 5_000,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        active12,
        FollowActive {
            after: 12,
            watermark: 14,
            truncated: false,
        }
    );

    // Commit delivery 15 immediately after follow_active(watermark=14) before reading replay.
    sender
        .send_body(&reader_id, Some("m-15"), &[], "msg-15")
        .await
        .unwrap();

    for expected_seq in [13u64, 14, 15] {
        let ev = tokio::time::timeout(Duration::from_secs(5), live_stream.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        match ev {
            FollowEvent::Mail {
                item_id,
                position,
                delivery,
            } => {
                assert_eq!(position, expected_seq);
                assert_eq!(item_id, format!("mail:{reader_id}:{expected_seq}"));
                assert_eq!(delivery.seq, expected_seq);
                assert!(!delivery.settled);
            }
            other => panic!("expected Mail {expected_seq}, got {other:?}"),
        }
    }

    // Multiplexed pull on the same Client while live_stream stays open confirms 13..=15 unsettled.
    let page = reader.pull(12, 10).await.unwrap();
    assert_eq!(page.messages.len(), 3);
    assert!(page.messages.iter().all(|m| !m.settled));

    // Attach bounded stream at after: 12 (watermark == 15), commit 16 before draining:
    // bounded stream stops at Done(15) then None, while live_stream receives 16.
    let (b_active, mut bounded_stream) = reader
        .follow(
            "mail",
            FollowFilter::default(),
            FollowOptions {
                after: Some(12),
                lookback_ms: None,
                bounded: true,
                heartbeat_ms: 5_000,
            },
        )
        .await
        .unwrap();
    assert_eq!(
        b_active,
        FollowActive {
            after: 12,
            watermark: 15,
            truncated: false,
        }
    );
    sender
        .send_body(&reader_id, Some("m-16"), &[], "msg-16")
        .await
        .unwrap();

    let mut bounded_seqs = Vec::new();
    while let Some(ev) = tokio::time::timeout(Duration::from_secs(5), bounded_stream.next())
        .await
        .unwrap()
        .unwrap()
    {
        match ev {
            FollowEvent::Mail { position, .. } => bounded_seqs.push(position),
            FollowEvent::Done { position } => {
                assert_eq!(position, 15);
            }
            other => panic!("unexpected bounded event {other:?}"),
        }
    }
    assert_eq!(bounded_seqs, vec![13, 14, 15]);
    assert!(bounded_stream.next().await.unwrap().is_none());

    // Live stream sees 16 cleanly.
    let ev16 = tokio::time::timeout(Duration::from_secs(5), live_stream.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    match ev16 {
        FollowEvent::Mail { position, .. } => assert_eq!(position, 16),
        other => panic!("expected Mail 16, got {other:?}"),
    }

    // Filtered live stream across non-matching traffic emits Scanned(17) on pinned heartbeat.
    let (_, mut filtered_stream) = reader
        .follow(
            "mail",
            FollowFilter {
                from: Some("ff".repeat(32)),
                ..FollowFilter::default()
            },
            FollowOptions {
                after: Some(16),
                lookback_ms: None,
                bounded: false,
                heartbeat_ms: 50,
            },
        )
        .await
        .unwrap();
    sender
        .send_body(&reader_id, Some("m-17"), &[], "non-matching-sender")
        .await
        .unwrap();
    let scanned_pos = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match filtered_stream.next().await.unwrap().unwrap() {
                FollowEvent::Scanned { position } if position >= 17 => break position,
                FollowEvent::Scanned { .. } => continue,
                other => panic!("filtered stream emitted non-matching item {other:?}"),
            }
        }
    })
    .await
    .unwrap();
    assert_eq!(scanned_pos, 17);
    // The application keeps its store outside the daemon's directory. Even
    // force cannot drop a locally committed but not yet submitted message.
    let outbound_dir = tmp.path().join("outbound");
    let outbound = Client::create(&outbound_dir, &daemon.socket).await.unwrap();
    let outbound_id = outbound.id().to_owned();
    outbound
        .prepare_body(&reader_id, Some("held"), &[], "pending")
        .await
        .unwrap();
    let refusal = outbound.unenroll(true).await.unwrap_err();
    assert_eq!(refusal.code(), Some("conflict"));
    let outbound = Client::open(&outbound_dir, &daemon.socket, &outbound_id)
        .await
        .unwrap();
    assert!(outbound.submit_pending().await.unwrap()[0].1.is_ok());
    outbound.unenroll(false).await.unwrap();
    assert!(
        !outbound_dir
            .join(format!("clients/{outbound_id}.key"))
            .exists()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn transfer_history_survives_reopen_and_reports_pruned_positions() {
    let tmp = tempfile::tempdir().unwrap();
    let daemon = LiveDaemon::start(&tmp.path().join("peer")).await;
    let client = Client::create(&daemon.data_dir, &daemon.socket)
        .await
        .unwrap();
    let id = client.id().to_owned();
    let (_, mut live) = client
        .follow(
            "transfers",
            FollowFilter::default(),
            FollowOptions::default(),
        )
        .await
        .unwrap();
    // Several writes before the reader runs can share a single signal.
    for pos in 1..=3 {
        assert_eq!(
            client.record_transfer("upload", &Value::Int(pos)).unwrap(),
            pos as u64
        );
    }
    for expected in 1..=3 {
        let next = tokio::time::timeout(Duration::from_secs(2), live.next())
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(next, Some(FollowEvent::Transfer {position, ..}) if position == expected));
    }
    drop(live);
    for pos in 4..=1026 {
        client.record_transfer("upload", &Value::Int(pos)).unwrap();
    }
    drop(client);
    let reopened = Client::open(&daemon.data_dir, &daemon.socket, &id)
        .await
        .unwrap();
    let (active, mut bounded) = reopened
        .follow(
            "transfers",
            FollowFilter::default(),
            FollowOptions {
                after: Some(1),
                bounded: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        active,
        FollowActive {
            after: 2,
            watermark: 1026,
            truncated: true
        }
    );
    assert!(matches!(
        bounded.next().await.unwrap(),
        Some(FollowEvent::Transfer {
            position: 3,
            transfer: Value::Int(3),
            ..
        })
    ));
    assert_eq!(
        reopened.get_transfer("upload").unwrap(),
        Some(Value::Int(1026))
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn roger_cli_end_to_end_live_rotation_and_ipc_version_skew() {
    let tmp = tempfile::tempdir().unwrap();

    // 1. Mismatched ipc_version: 2 fails fast with invalid_frame mentioning ipc_version.
    let skew_sock = tmp.path().join("skew.sock");
    let listener = UnixListener::bind(&skew_sock).unwrap();
    let skew_server = tokio::spawn(async move {
        if let Ok((mut stream, _)) = listener.accept().await {
            let _ = stream
                .write_all(b"{\"type\":\"roger\",\"proto\":\"rpp\",\"ipc_version\":2}\n")
                .await;
            let _ = stream.flush().await;
        }
    });
    let stderr = roger_fail(&tmp.path().join("skew-data"), &skew_sock, &["status"]);
    assert!(
        stderr.contains("invalid_frame") && stderr.contains("ipc_version"),
        "expected ipc_version rejection, got stderr: {stderr}"
    );
    let _ = skew_server.await;

    // 2. Boot two live wilco daemons F and Y.
    let f = LiveDaemon::start(&tmp.path().join("f")).await;
    let y = LiveDaemon::start(&tmp.path().join("y")).await;
    let f_id = f.node.id32().to_string();
    let y_id = y.node.id32().to_string();

    let st_f = roger_json(&f, &["status"]);
    assert_eq!(str_field(&st_f, "state"), "free");

    // Enroll Alice on F with --nick and check `identity list`.
    let alice = str_field(
        &roger_json(&f, &["identity", "create", "--nick", "alice"]),
        "id",
    )
    .to_string();
    let id_list = roger_json(&f, &["identity", "list"]);
    assert_eq!(id_list.get("owner_key"), Some(&Value::Bool(true)));
    let ids = id_list.get("identities").and_then(Value::as_arr).unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(ids[0].get("nick").and_then(Value::as_str), Some("alice"));

    let duplicate = roger_fail(
        &f.data_dir,
        &f.socket,
        &["identity", "create", "--nick", "alice"],
    );
    assert!(
        duplicate.contains("conflict") && duplicate.contains(&alice),
        "{duplicate}"
    );
    let offline = roger::list_identities(&f.data_dir, None).await.unwrap();
    assert_eq!(offline.len(), 1);
    assert_eq!(offline[0].nick.as_deref(), Some("alice"));
    let owner = roger::OwnerAuthority::open(&f.data_dir, &f.socket)
        .await
        .unwrap();
    let lock = std::fs::File::open(f.data_dir.join(format!("clients/{alice}.lock"))).unwrap();
    lock.try_lock().unwrap();
    roger_json(&f, &["--id", "alice", "group", "list"]);
    roger_json(&f, &["offers"]);
    assert_eq!(str_field(&roger_json(&f, &["status"]), "id"), f_id);
    assert!(roger_fail(&f.data_dir, &f.socket, &["identity", "use", "alice"]).contains("conflict"));
    drop((owner, lock));
    assert_eq!(
        str_field(&roger_json(&f, &["identity", "use", "alice"]), "id"),
        alice
    );

    let qualified = roger_json(&f, &["--id", "alice@self", "inbox"]);
    assert_eq!(str_field(&qualified, "id"), alice);

    // Open pass on Y; free client Alice joins F -> Y via CLI.
    let pass_y = roger_json(&y, &["pass"]);
    let uri_y = str_field(&pass_y, "uri").to_string();
    let joined = roger_json(&f, &["join", &uri_y, "--id", &alice]);
    assert_eq!(str_field(&joined, "peer"), y_id);
    assert_eq!(str_field(&joined, "state"), "bound");

    // Enroll Bob on Y and wait for F's `roger peers` to see Bob on Y.peer.
    let bob = str_field(
        &roger_json(&y, &["identity", "create", "--nick", "bob"]),
        "id",
    )
    .to_string();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let peers = roger_json(&f, &["peers"]);
            let has_bob = peers
                .get("boards")
                .and_then(Value::as_arr)
                .is_some_and(|bs| {
                    bs.iter().any(|b| {
                        b.get("board")
                            .and_then(|bd| bd.get("addresses"))
                            .and_then(Value::as_arr)
                            .is_some_and(|addrs| {
                                addrs
                                    .iter()
                                    .any(|a| a.get("address").and_then(Value::as_str) == Some(&bob))
                            })
                    })
                });
            if has_bob {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("Y.peer board with Bob propagated to F");

    roger_json(&f, &["peers", "alias", &y_id[..10], "remote"]);
    let who = roger_json(&f, &["who", "--reconnect"]);
    let people = who.get("clients").and_then(Value::as_arr).unwrap();
    assert!(
        people
            .iter()
            .any(|a| str_field(a, "handle") == "bob@remote")
    );
    assert!(people.iter().any(|a| str_field(a, "id") == alice));

    // Pre-rotation send `m-pre` from Alice (on F) to Bob (on Y).
    let pre_sent = roger_json(
        &f,
        &[
            "--as",
            "alice",
            "send",
            "--to",
            "bob@remote",
            "--mail",
            "m-pre",
            "--header",
            "x-seq=1",
            "--body",
            "before-rotation",
        ],
    );
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let inbox = roger_json(&y, &["inbox", "--id", &bob]);
            if inbox
                .get("messages")
                .and_then(Value::as_arr)
                .is_some_and(|m| !m.is_empty())
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let pre_env = str_field(&pre_sent, "envelope_sha256").to_string();
    let first = roger_json(&y, &["--as", "bob", "inbox", "--listen", "--once"]);
    assert_eq!(first.get("seq"), Some(&Value::Int(1)));
    let refused = roger_fail(&y.data_dir, &y.socket, &["identity", "remove", "bob"]);
    assert!(refused.contains("unacknowledged"), "{refused}");
    let prune = roger_json(&y, &["identity", "prune", "--nick", "bob"]);
    assert_eq!(
        prune.get("skipped").and_then(Value::as_arr).unwrap().len(),
        1
    );
    let unused = roger_json(&y, &["identity", "create", "--nick", "unused"]);
    let idle_id = str_field(&unused, "id");
    assert!(roger_fail(&y.data_dir, &y.socket, &["inbox"]).contains("choose a mailbox"));
    let listener = Client::open(&y.data_dir, &y.socket, idle_id).await.unwrap();
    let serving = listener.serve_acp().await.unwrap();
    let status = roger_json(&y, &["status"]);
    assert!(
        status
            .get("clients")
            .and_then(Value::as_arr)
            .unwrap()
            .iter()
            .any(|r| str_field(r, "id") == idle_id
                && r.get("acp_serving") == Some(&Value::Bool(true)))
    );
    assert!(
        roger_fail(
            &y.data_dir,
            &y.socket,
            &["send", "--as", "bob", "--to", "unused", "--body", "blocked"]
        )
        .contains("--force")
    );
    assert!(
        roger_fail(
            &y.data_dir,
            &y.socket,
            &["identity", "remove", "unused", "--force"]
        )
        .contains("conflict")
    );
    let inbox = roger_json(&y, &["inbox"]);
    assert_eq!(str_field(&inbox, "id"), bob);
    let alternate = roger_json(&y, &["identity", "use", "unused", "--auto-suffix"]);
    assert_eq!(str_field(&alternate, "nick"), "unused-2");
    let err = roger_fail(
        &y.data_dir,
        &y.socket,
        &["identity", "prune", "--id", "unused-2"],
    );
    assert!(err.contains("--nick"), "{err}");
    roger_json(&y, &["identity", "remove", "unused-2"]);
    drop(serving);
    listener.unenroll(false).await.unwrap();
    assert!(!y.node.db().is_enrolled(idle_id).unwrap());
    for ext in ["key", "lock", "redb"] {
        assert!(!y.data_dir.join(format!("clients/{idle_id}.{ext}")).exists());
    }
    let kept = roger_json(&y, &["identity", "create", "--nick", "unused"]);
    let kept_id = str_field(&kept, "id");
    // A lost key does not hide the dangling enrollment from its owner.
    std::fs::remove_file(y.data_dir.join(format!("clients/{kept_id}.key"))).unwrap();
    let prune = roger_json(&y, &["identity", "prune", "--unused-for", "7d"]);
    assert_eq!(prune.get("removed"), Some(&Value::Arr(vec![])));
    let prune = roger_json(&y, &["identity", "prune"]);
    assert_eq!(
        prune.get("removed"),
        Some(&Value::Arr(vec![Value::str(kept_id)]))
    );

    // Rotate client (--id), owner (--owner), and live daemon TLS key (--peer) on F!
    let rot_c = roger_json(&f, &["identity", "rotate", "--id", &alice]);
    assert_eq!(rot_c.get("key_seq").and_then(Value::as_u64), Some(1));
    let rot_o = roger_json(&f, &["identity", "rotate", "--owner"]);
    assert_eq!(rot_o.get("key_seq").and_then(Value::as_u64), Some(1));
    let rot_p = roger_json(&f, &["identity", "rotate", "--peer"]);
    assert_eq!(rot_p.get("key_seq").and_then(Value::as_u64), Some(1));

    // Boot third daemon K and pair K -> still-running rotated F over a fresh QUIC dial!
    let k = LiveDaemon::start(&tmp.path().join("k")).await;
    let carol = str_field(&roger_json(&k, &["identity", "create"]), "id").to_string();
    let pass_f = roger_json(&f, &["pass"]);
    let uri_f = str_field(&pass_f, "uri").to_string();
    let k_joined = roger_json(&k, &["join", &uri_f]);
    assert_eq!(str_field(&k_joined, "peer"), f_id);

    // Pre-rotation receipt at Y still verifies and matches pre_env after rotations!
    let pre_rec = roger_json(
        &f,
        &[
            "receipt",
            "--id",
            &alice,
            "--from",
            &alice,
            "--mail",
            "m-pre",
            "--authority",
            &y_id,
        ],
    );
    assert_eq!(str_field(&pre_rec, "envelope_sha256"), pre_env);

    // Post-rotation >16 KiB file send from rotated Alice to Bob, exercising blob + ack gating.
    let src_file = tmp.path().join("payload.bin");
    let payload_bytes: Vec<u8> = (0..40_960usize).map(|i| (i * 7 % 251) as u8).collect();
    std::fs::write(&src_file, &payload_bytes).unwrap();
    let _ = roger_json(
        &f,
        &[
            "send",
            "--id",
            &alice,
            "--to",
            &bob,
            "--mail",
            "m-blob",
            "--file",
            src_file.to_str().unwrap(),
        ],
    );
    let blob_root = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let inbox = roger_json(&y, &["inbox", "--id", &bob]);
            let msgs = inbox.get("messages").and_then(Value::as_arr).unwrap();
            if msgs.len() >= 2 {
                let root = msgs[1]
                    .get("record")
                    .and_then(|r| r.get("blob"))
                    .and_then(|b| b.get("root_sha256"))
                    .and_then(Value::as_str)
                    .unwrap()
                    .to_string();
                break root;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();

    // `roger ack` for seq 2 MUST refuse before `roger blob` makes the bytes durable locally!
    let ack_err = roger_fail(&y.data_dir, &y.socket, &["ack", "--id", &bob, "--seq", "2"]);
    assert!(
        ack_err.contains("not_found") && ack_err.contains("blob"),
        "expected un-fetched blob ack refusal, got: {ack_err}"
    );

    // Bounded slice read + full local export on Y.
    let slice_json = roger_json(
        &y,
        &[
            "blob", "--id", &bob, "--root", &blob_root, "--offset", "100", "--len", "32",
        ],
    );
    assert_eq!(
        roger::b64_decode(str_field(&slice_json, "data_base64")).unwrap(),
        payload_bytes[100..132]
    );
    let exported = tmp.path().join("bob-out.bin");
    roger_json(
        &y,
        &[
            "blob",
            "--id",
            &bob,
            "--root",
            &blob_root,
            "--out",
            exported.to_str().unwrap(),
        ],
    );
    assert_eq!(std::fs::read(&exported).unwrap(), payload_bytes);

    // 2-hop remote `--authority` blob fetch from K -> F -> Y!
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let peers_k = roger_json(&k, &["peers"]);
            let sees_y = peers_k
                .get("boards")
                .and_then(Value::as_arr)
                .is_some_and(|bs| {
                    bs.iter()
                        .any(|b| b.get("peer").and_then(Value::as_str) == Some(&y_id))
                });
            if sees_y {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    let remote_exported = tmp.path().join("carol-remote.bin");
    roger_json(
        &k,
        &[
            "blob",
            "--id",
            &carol,
            "--root",
            &blob_root,
            "--authority",
            &y_id,
            "--out",
            remote_exported.to_str().unwrap(),
        ],
    );
    assert_eq!(std::fs::read(&remote_exported).unwrap(), payload_bytes);

    // Now `roger ack --through 2` succeeds and `receipt` records Bob's settlement!
    let acked = roger_json(&y, &["ack", "--id", &bob, "--through", "2"]);
    assert_eq!(
        acked.get("settled_through").and_then(Value::as_u64),
        Some(2)
    );
    let blob_rec = roger_json(
        &f,
        &[
            "receipt",
            "--id",
            &alice,
            "--from",
            &alice,
            "--mail",
            "m-blob",
            "--authority",
            &y_id,
        ],
    );
    assert_eq!(
        blob_rec
            .get("settlements")
            .and_then(Value::as_arr)
            .unwrap()
            .len(),
        1
    );

    // Group create/list/subscribe/subscriptions/post/articles/retain/ack-gap/unsubscribe/retire.
    let group_name = format!("{f_id}.ops.msg");
    roger_json(
        &f,
        &[
            "group", "create", "--id", &alice, "--name", "ops.msg", "--op-id", "g-1",
        ],
    );
    let listed = roger_json(&y, &["group", "list", "--id", &bob, "--peer", &f_id]);
    assert!(
        listed
            .get("groups")
            .and_then(Value::as_arr)
            .unwrap()
            .iter()
            .any(|g| g.get("group").and_then(Value::as_str) == Some(&group_name))
    );
    let pat = format!("{f_id}.ops.*");
    roger_json(&y, &["group", "subscribe", "--id", &bob, "--pattern", &pat]);
    let subs = roger_json(&y, &["group", "subscriptions", "--id", &bob]);
    assert_eq!(
        subs.get("patterns").and_then(Value::as_arr).unwrap(),
        &vec![Value::str(&pat)]
    );
    for a in 1..=3 {
        roger_json(
            &f,
            &[
                "send",
                "--id",
                &alice,
                "--group",
                &group_name,
                "--body",
                &format!("art-{a}"),
            ],
        );
    }
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let arts = roger_json(
                &y,
                &["group", "articles", "--id", &bob, "--group", &group_name],
            );
            if arts
                .get("articles")
                .and_then(Value::as_arr)
                .is_some_and(|a| a.len() >= 3)
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    roger_json(
        &y,
        &["group", "unsubscribe", "--id", &bob, "--pattern", &pat],
    );

    // Offer / claim / close / op-status + leave.
    roger_json(
        &f,
        &[
            "offer", "--id", &alice, "--host", &f_id, "--op-id", "of-1", "--ttl-ms", "60000",
        ],
    );
    let claimed = roger_json(
        &f,
        &[
            "claim", "--id", &alice, "--host", &f_id, "--issuer", &alice, "--offer", "of-1",
            "--op-id", "cl-1",
        ],
    );
    assert_eq!(
        claimed
            .get("proof")
            .and_then(|p| p.get("body"))
            .and_then(|b| b.get("status"))
            .and_then(Value::as_str),
        Some("claimed")
    );
    roger_json(
        &f,
        &["offer", "--id", &alice, "--host", &f_id, "--op-id", "of-2"],
    );
    roger_json(
        &f,
        &[
            "close", "--id", &alice, "--host", &f_id, "--offer", "of-2", "--op-id", "cx-2",
        ],
    );
    let status_of2 = roger_json(
        &f,
        &[
            "op-status",
            "--id",
            &alice,
            "--host",
            &f_id,
            "--from",
            &alice,
            "--op-id",
            "of-2",
        ],
    );
    assert_eq!(
        status_of2
            .get("proof")
            .and_then(|p| p.get("body"))
            .and_then(|b| b.get("status"))
            .and_then(Value::as_str),
        Some("closed")
    );

    let left = roger_json(&k, &["leave", "--all"]);
    assert_eq!(str_field(&left, "state"), "free");

    // Admissions committed after startup: no active link or cached remote board.
    // A single send must dial, wait for the pushed roster, then resolve the nick.
    let z = LiveDaemon::start(&tmp.path().join("z")).await;
    let remote = roger_json(&z, &["identity", "use", "alice"]);
    for (from, to) in [(&f.node, &z.node), (&z.node, &f.node)] {
        from.db()
            .commit_admission(
                to.identity().chain(),
                &to.owner_chain().unwrap(),
                &to.local_addr().to_string(),
                from.tick_hlc().unwrap(),
            )
            .unwrap();
    }
    roger_json(&f, &["peers", "alias", z.node.id32(), "cold"]);
    let sent = roger_json(
        &f,
        &[
            "send",
            "--as",
            "alice",
            "--to",
            "alice@cold",
            "--body",
            "hello",
        ],
    );
    assert_eq!(str_field(&sent, "type"), "accepted");
    let queued = roger_json(&z, &["inbox", "--id", &str_field(&remote, "id")[..10]]);
    assert_eq!(queued.get("high_water"), Some(&Value::Int(1)));
    let ambiguous = roger_fail(
        &f.data_dir,
        &f.socket,
        &["send", "--as", "alice", "--to", "alice", "--body", "no"],
    );
    assert!(
        ambiguous.contains("alice@cold") && ambiguous.contains("connected="),
        "{ambiguous}"
    );
}
