//! S5 conformance (`implementation.md` §6, `protocol.md` §§1, 3, 4, 7): a
//! short-lived client on F submits a multi-chunk blob Mail and an `op` to offline
//! J via relay Y, receives F-signed `queued`, and exits. J reconnects to Y, the
//! board propagates to F, and F dispatches without polling or the client key,
//! recording J's signed `accepted` and `op_result` for a later reader on F. Y
//! keeps zero relay outbox.

mod common;

use common::{Daemon, Ipc};
use roger::Client;
use roger_wire::canon::Value;
use std::time::Duration;
use wilco::peer_db::PeerDb;

async fn pair(listener: &Daemon, joiner: &Daemon) {
    let listener_owner = listener.owner();
    let mut ipc_listener = Ipc::connect(listener, &listener_owner).await;
    let uri = ipc_listener.open().await;
    let joiner_owner = joiner.owner();
    let mut ipc_joiner = Ipc::connect(joiner, &joiner_owner).await;
    let joined = ipc_joiner.join(&joiner_owner, &joiner.id, &uri, 1).await;
    assert_eq!(
        joined.get("type").and_then(Value::as_str),
        Some("joined"),
        "{joined:?}"
    );
}

fn s(frame: &Value, key: &str) -> String {
    frame.get(key).and_then(Value::as_str).unwrap().to_string()
}

/// Poll an async predicate until it holds or the deadline elapses.
async fn wait_for<F, Fut>(mut pred: F, what: &str)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if pred().await {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {what}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Whether a `peers` reply's board for `relay` reports `target` connected.
fn peers_report_connected(peers: &Value, relay: &str, target: &str) -> bool {
    peers
        .get("boards")
        .and_then(Value::as_arr)
        .map(|boards| {
            boards.iter().any(|b| {
                b.get("peer").and_then(Value::as_str) == Some(relay)
                    && b.get("board")
                        .and_then(|board| board.get("peers"))
                        .and_then(Value::as_arr)
                        .map(|ps| {
                            ps.iter().any(|p| {
                                p.get("peer").and_then(Value::as_str) == Some(target)
                                    && p.get("connected").and_then(Value::as_bool) == Some(true)
                            })
                        })
                        .unwrap_or(false)
            })
        })
        .unwrap_or(false)
}

fn pattern_bytes(n: usize) -> Vec<u8> {
    let mut out = vec![0u8; n];
    let mut state = 0x9e37_79b9_7f4a_7c15u64;
    for chunk in out.chunks_mut(8) {
        state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut x = state;
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        x ^= x >> 31;
        for (i, b) in chunk.iter_mut().enumerate() {
            *b = (x >> (8 * i)) as u8;
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn queued_send_and_op_dispatch_after_reconnect() {
    let dir = tempfile::tempdir().unwrap();
    let f = Daemon::spawn(&dir.path().join("f"));
    let y = Daemon::spawn(&dir.path().join("y"));
    let j = Daemon::spawn(&dir.path().join("j"));
    let (y_id, j_id) = (y.id.clone(), j.id.clone());

    pair(&y, &f).await;
    pair(&y, &j).await;

    // A recipient enrolled at J and a sender enrolled at F.
    let recv_dir = dir.path().join("recv");
    let send_dir = dir.path().join("send");
    let recipient = Client::create(&recv_dir, &j.socket()).await.unwrap();
    let recipient_id = recipient.id().to_string();
    drop(recipient);
    let sender = Client::create(&send_dir, &f.socket()).await.unwrap();
    let sender_id = sender.id().to_string();

    // F learns the recipient's home (J) through propagated boards.
    wait_for(
        || async { sender.resolve(&recipient_id).await.ok().as_deref() == Some(j_id.as_str()) },
        "F to resolve the recipient's home at J",
    )
    .await;

    // J goes offline; Y's board reports it disconnected and that reaches F.
    let j_root = j.kill();
    wait_for(
        || async {
            let peers = sender.peers().await.unwrap();
            !peers_report_connected(&peers, &y_id, &j_id)
        },
        "F to see J disconnected via Y",
    )
    .await;

    // The sender submits a multi-chunk blob Mail and an op to offline J.
    let file = dir.path().join("payload");
    let bytes = pattern_bytes(2_000_000);
    std::fs::write(&file, &bytes).unwrap();
    let queued_mail = sender
        .send_file(&recipient_id, Some("m-1"), &[], &file)
        .await
        .unwrap();
    assert_eq!(s(&queued_mail, "type"), "queued");
    assert_eq!(s(&queued_mail, "kind"), "mail");
    assert_eq!(s(&queued_mail, "target_peer"), j_id);
    assert_eq!(s(&queued_mail, "mail"), "m-1");

    let queued_op = sender
        .submit_op(
            &j_id,
            "offer",
            Some("offer-1"),
            vec![("ttl_ms".to_string(), Value::Int(60_000))],
        )
        .await
        .unwrap();
    assert_eq!(s(&queued_op, "type"), "queued");
    assert_eq!(s(&queued_op, "kind"), "op");
    assert_eq!(s(&queued_op, "id"), "offer-1");

    // PENDING_SENDS stays intact until the target proof arrives; the client exits.
    let still_pending = sender.submit_pending().await.unwrap();
    assert_eq!(still_pending.len(), 1);
    assert_eq!(s(still_pending[0].1.as_ref().unwrap(), "type"), "queued");
    let err = sender.unenroll(true).await.unwrap_err();
    assert_eq!(err.code(), Some("conflict"));
    assert!(err.to_string().contains("pending local outbound"), "{err}");
    let err = roger::remove_identity(&f.root.join("data"), &f.socket(), &sender_id, true, None)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("conflict"), "{err}");
    assert!(
        err.to_string().contains("pending outbound custody"),
        "{err}"
    );

    // J reconnects on a fresh ephemeral port; the board propagates and F dispatches without polling.
    let j = Daemon::spawn(&j_root);

    // A later reader process on F recovers J's signed accepted and op_result.
    let reader_dir = dir.path().join("reader");
    let reader = Client::create(&reader_dir, &f.socket()).await.unwrap();
    wait_for(
        || async { reader.receipt(&sender_id, "m-1", &j_id, None).await.is_ok() },
        "F to record J's accepted proof",
    )
    .await;
    let receipt = reader
        .receipt(&sender_id, "m-1", &j_id, None)
        .await
        .unwrap();
    assert_eq!(
        s(&receipt, "envelope_sha256"),
        s(&queued_mail, "envelope_sha256")
    );
    let op_proof = reader
        .op_status(&j_id, &sender_id, "offer-1")
        .await
        .unwrap();
    assert_eq!(s(&op_proof, "type"), "op_result");
    let decision = op_proof.get("proof").unwrap().get("body").unwrap();
    assert_eq!(s(decision, "status"), "opened");
    assert_eq!(s(decision, "host"), j_id);

    // The recipient pulls, stores and exports the verified blob bytes.
    let recipient = Client::open(&recv_dir, &j.socket(), &recipient_id)
        .await
        .unwrap();
    wait_for(
        || async {
            recipient
                .pull(0, 10)
                .await
                .map(|p| !p.messages.is_empty())
                .unwrap_or(false)
        },
        "the recipient's delivery to arrive at J",
    )
    .await;
    let page = recipient.pull(0, 10).await.unwrap();
    assert_eq!(page.messages.len(), 1);
    assert!(recipient.store(&page.messages[0]).unwrap());
    let out = dir.path().join("export");
    let root = s(page.messages[0].record.get("blob").unwrap(), "root_sha256");
    recipient.export_blob(&root, &out).await.unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), bytes);
    recipient.ack(page.messages[0].seq).await.unwrap();
    drop(recipient);

    // The sender's pending Mail clears once it resubmits against the recorded proof.
    let sender = Client::open(&send_dir, &f.socket(), &sender_id)
        .await
        .unwrap();
    let settled = sender.submit_pending().await.unwrap();
    assert_eq!(settled.len(), 1);
    assert_eq!(s(settled[0].1.as_ref().unwrap(), "type"), "accepted");
    assert!(sender.submit_pending().await.unwrap().is_empty());
    drop(sender);
    drop(reader);

    // With the daemons stopped, inspect durable state: F's spool drained into
    // ORIGIN_PROOFS, and Y held zero relay outbox throughout.
    let f_root = f.kill();
    let y_root = y.kill();
    let j_root = j.kill();
    let f_db = PeerDb::open(&f_root.join("data/peer.redb")).unwrap();
    assert!(f_db.outbox_sends().unwrap().is_empty());
    assert!(f_db.outbox_ops().unwrap().is_empty());
    assert!(
        f_db.origin_proof("mail", &sender_id, "m-1")
            .unwrap()
            .is_some()
    );
    assert!(
        f_db.origin_proof("op", &sender_id, "offer-1")
            .unwrap()
            .is_some()
    );
    let y_db = PeerDb::open(&y_root.join("data/peer.redb")).unwrap();
    assert!(y_db.outbox_sends().unwrap().is_empty());
    assert!(y_db.outbox_ops().unwrap().is_empty());
    let j_db = PeerDb::open(&j_root.join("data/peer.redb")).unwrap();
    assert!(matches!(
        j_db.committed_mail(&sender_id, "m-1", &s(&queued_mail, "envelope_sha256"))
            .unwrap(),
        wilco::peer_db::Committed::Same(_)
    ));
}
