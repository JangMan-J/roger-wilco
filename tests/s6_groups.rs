//! S6 conformance (`implementation.md` §6, `protocol.md` §§4, 7): one reservation
//! per concrete name under racing creators, independent same-named groups at
//! another peer, exact-pattern replication through a relay with one mailbox
//! entry per Mail under overlapping patterns, retained replicas served while the
//! owner is offline, and refusal of any gap notice not signed by the owner.

mod common;

use common::{Daemon, Ipc};
use roger::Client;
use roger_crypto::ed25519_strict::b64_encode;
use roger_crypto::keychain::SecretIdentity;
use roger_crypto::sig::gap_signing_input;
use roger_wire::canon::Value;
use std::time::Duration;
use wilco::peer_db::PeerDb;

fn s(frame: &Value, key: &str) -> String {
    frame
        .get(key)
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_string()
}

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

fn payload(n: usize) -> Vec<u8> {
    (0..n)
        .map(|i| (i.wrapping_mul(2_654_435_761) >> 13) as u8)
        .collect()
}

fn gap_frame(
    group: &str,
    signer: &SecretIdentity,
    owner_chain: &SecretIdentity,
) -> Vec<(&'static str, Value)> {
    let input = gap_signing_input(group, 1, 2, 5).unwrap();
    vec![
        ("from_article", Value::Int(1)),
        ("group", Value::str(group)),
        ("group_owner_chain", owner_chain.chain().to_value()),
        ("hlc", Value::Int(5)),
        ("owner_sig", Value::str(b64_encode(&signer.sign(&input)))),
        (
            "owner_signer_key_seq",
            Value::Int(signer.active_key_seq() as i64),
        ),
        ("through_article", Value::Int(2)),
        ("type", Value::str("gap")),
    ]
}

#[tokio::test(flavor = "multi_thread")]
async fn groups_reserve_once_replicate_by_pattern_and_survive_owner_absence() {
    const F_BIND: &str = "127.0.0.1:19440";
    const Y_BIND: &str = "127.0.0.1:19441";
    const J_BIND: &str = "127.0.0.1:19442";
    let dir = tempfile::tempdir().unwrap();
    let f = Daemon::spawn_with_bind(&dir.path().join("f"), F_BIND);
    let y = Daemon::spawn_with_bind(&dir.path().join("y"), Y_BIND);
    let j = Daemon::spawn_with_bind(&dir.path().join("j"), J_BIND);
    let (f_peer, f_owner) = (f.peer_identity(), f.owner());
    let (y_peer, y_owner) = (y.peer_identity(), y.owner());
    let (j_peer, j_owner) = (j.peer_identity(), j.owner());
    let (f_addr, y_addr, j_addr) = (f.addr, y.addr, j.addr);
    let (f_root, y_root, j_root) = (f.kill(), y.kill(), j.kill());
    PeerDb::open(&f_root.join("data/peer.redb"))
        .unwrap()
        .commit_admission(y_peer.chain(), y_owner.chain(), &y_addr.to_string(), 1)
        .unwrap();
    // c1 first appears in an out-of-line board. Both intermediate and final
    // peers must fetch it before a one-hash home lookup can work.
    let f_db = PeerDb::open(&f_root.join("data/peer.redb")).unwrap();
    for i in 0..80 {
        let pad = SecretIdentity::create_client(f_peer.id32()).unwrap();
        f_db.enroll_client(pad.chain(), i).unwrap();
    }
    drop(f_db);
    let y_db = PeerDb::open(&y_root.join("data/peer.redb")).unwrap();
    y_db.commit_admission(f_peer.chain(), f_owner.chain(), &f_addr.to_string(), 1)
        .unwrap();
    y_db.commit_admission(j_peer.chain(), j_owner.chain(), &j_addr.to_string(), 2)
        .unwrap();
    drop(y_db);
    PeerDb::open(&j_root.join("data/peer.redb"))
        .unwrap()
        .commit_admission(y_peer.chain(), y_owner.chain(), &y_addr.to_string(), 1)
        .unwrap();
    let f = Daemon::spawn_with_bind(&f_root, F_BIND);
    let y = Daemon::spawn_with_bind(&y_root, Y_BIND);
    let j = Daemon::spawn_with_bind(&j_root, J_BIND);

    let c1 = Client::create(&dir.path().join("c1"), &f.socket())
        .await
        .unwrap();
    let c2 = Client::create(&dir.path().join("c2"), &f.socket())
        .await
        .unwrap();
    let cy_dir = dir.path().join("cy");
    let cy = Client::create(&cy_dir, &y.socket()).await.unwrap();
    let rj = Client::create(&dir.path().join("rj"), &j.socket())
        .await
        .unwrap();
    wait_for(
        || async { rj.resolve(c1.id()).await.ok().as_deref() == Some(f.id.as_str()) },
        "J to learn F's roster through Y",
    )
    .await;

    let peers = rj.peers().await.unwrap();
    let board = peers
        .get("boards")
        .unwrap()
        .as_arr()
        .unwrap()
        .iter()
        .find(|b| s(b, "peer") == f.id)
        .unwrap()
        .get("board")
        .unwrap();
    assert!(roger_wire::canon::canon_bytes(board).unwrap().len() > 16_384);

    // Two creators race for `ops.msg` at F: one reservation, one conflict.
    let (a, b) = tokio::join!(
        c1.create_group("ops.msg", Some("create-1")),
        c2.create_group("ops.msg", Some("create-2"))
    );
    let group = format!("{}.ops.msg", f.id);
    let (winner, winner_op) = match (&a, &b) {
        (Ok(_), Err(e)) => {
            assert_eq!(e.code(), Some("conflict"));
            (&c1, "create-1")
        }
        (Err(e), Ok(_)) => {
            assert_eq!(e.code(), Some("conflict"));
            (&c2, "create-2")
        }
        other => panic!("expected exactly one reservation, got {other:?}"),
    };
    let created = winner
        .op_status(&f.id, winner.id(), winner_op)
        .await
        .unwrap();
    let decision = created.get("proof").unwrap().get("body").unwrap();
    assert_eq!(s(decision, "status"), "created");
    assert_eq!(s(decision, "group"), group);

    // H (here Y) independently reserves its own `ops.msg`.
    let y_created = cy.create_group("ops.msg", Some("create-y")).await.unwrap();
    let y_decision = y_created.get("proof").unwrap().get("body").unwrap();
    assert_eq!(s(y_decision, "group"), format!("{}.ops.msg", y.id));

    // Catch up the article committed before either relay held interest.
    winner
        .post_body(&group, Some("m-1"), &[], "article 1")
        .await
        .unwrap();
    // J subscribes through Y with two overlapping patterns.
    rj.subscribe(&format!("{}.ops.*", f.id)).await.unwrap();
    rj.subscribe(&format!("{}.*.msg", f.id)).await.unwrap();
    assert_eq!(rj.subscriptions().await.unwrap().len(), 2);

    // F's group receives articles 1..7, then 8 with signed headers and a blob.
    for i in 2..=7u64 {
        let accepted = winner
            .post_body(
                &group,
                Some(&format!("m-{i}")),
                &[],
                &format!("article {i}"),
            )
            .await
            .unwrap();
        assert_eq!(accepted.get("article").and_then(Value::as_u64), Some(i));
    }
    let bytes = payload(300_000);
    let file = dir.path().join("article-8");
    std::fs::write(&file, &bytes).unwrap();
    let headers = vec![("ref".to_string(), "q-3\tcafé".to_string())];
    let accepted = winner
        .post_file(&group, Some("m-8"), &headers, &file)
        .await
        .unwrap();
    assert_eq!(accepted.get("article").and_then(Value::as_u64), Some(8));
    assert_eq!(s(&accepted, "group"), group);

    // J's mailbox holds each article once despite overlapping patterns.
    wait_for(
        || async {
            rj.pull(0, 50)
                .await
                .map(|p| p.messages.len() >= 8)
                .unwrap_or(false)
        },
        "eight replicated deliveries at J",
    )
    .await;
    let page = rj.pull(0, 50).await.unwrap();
    assert_eq!(page.messages.len(), 8);
    for (i, m) in page.messages.iter().enumerate() {
        assert_eq!(m.placement, Some((group.clone(), i as u64 + 1)));
        assert!(rj.store(m).unwrap());
    }
    let eighth = &page.messages[7];
    assert_eq!(
        eighth.record.get("headers"),
        Some(&roger_wire::canon::headers_to_value(&headers))
    );
    let root = s(eighth.record.get("blob").unwrap(), "root_sha256");
    let at_j = dir.path().join("at-j");
    rj.export_blob(&root, &at_j).await.unwrap();
    assert_eq!(std::fs::read(&at_j).unwrap(), bytes);
    assert!(rj.ack_gap(&group, 2).await.is_err());

    // The owner prunes past keep_last=6 and signs the gap.
    let mut f_owner_ipc = Ipc::connect(&f, &f.owner()).await;
    let retained = f_owner_ipc
        .request(vec![
            ("group", Value::str(group.clone())),
            ("keep_last", Value::Int(6)),
            ("type", Value::str("retain")),
        ])
        .await;
    assert_eq!(
        retained.get("pruned_through").and_then(Value::as_u64),
        Some(2),
        "{retained:?}"
    );
    let at_f = winner.articles(&group, 0, 10).await.unwrap();
    assert_eq!(at_f.first().map(|a| a.article), Some(3));

    wait_for(
        || async { rj.ack_gap(&group, 2).await.is_ok() },
        "signed gap through article two",
    )
    .await;
    assert!(
        rj.pull(0, 8)
            .await
            .unwrap()
            .messages
            .iter()
            .all(|item| !item.settled)
    );
    rj.ack_through(8).await.unwrap();

    // F goes offline: Y serves the verified article 8 and its blob.
    drop(f_owner_ipc);
    f.kill();
    let at_y = cy.articles(&group, 7, 10).await.unwrap();
    assert_eq!(at_y.len(), 1);
    assert_eq!((at_y[0].article, at_y[0].mail.as_str()), (8, "m-8"));
    assert_eq!(at_y[0].record.get("headers"), eighth.record.get("headers"));
    let from_y = dir.path().join("from-y");
    cy.export_blob(&root, &from_y).await.unwrap();
    assert_eq!(std::fs::read(&from_y).unwrap(), bytes);
    assert_eq!(rj.articles(&group, 0, 10).await.unwrap().len(), 8);

    // Y refuses gap notices not signed by the group owner, and accepts F's.
    let cy_key = SecretIdentity::load(&cy_dir.join(format!("clients/{}.key", cy.id()))).unwrap();
    drop(cy);
    let mut ipc = Ipc::connect(&y, &cy_key).await;
    let self_signed = ipc.request(gap_frame(&group, &cy_key, &cy_key)).await;
    assert_eq!(s(&self_signed, "code"), "unauthorized", "{self_signed:?}");
    let forged = ipc.request(gap_frame(&group, &cy_key, &f_peer)).await;
    assert_eq!(s(&forged, "code"), "unauthorized", "{forged:?}");
    let genuine = ipc.request(gap_frame(&group, &f_peer, &f_peer)).await;
    assert_eq!(s(&genuine, "type"), "acked_gap", "{genuine:?}");
}
