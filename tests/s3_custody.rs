//! S3 conformance (`implementation.md` §6, `protocol.md` §§3, 7): direct Mail
//! custody survives an origin crash between local commit and send, and a
//! recipient crash between storing and acknowledging, with one copy per Mail and
//! no skipped sequence.

mod common;

use common::Daemon;
use roger::Client;
use roger_wire::canon::Value;

fn s(frame: &Value, key: &str) -> String {
    frame.get(key).and_then(Value::as_str).unwrap().to_string()
}

#[tokio::test(flavor = "multi_thread")]
async fn custody_survives_origin_and_recipient_crashes() {
    let dir = tempfile::tempdir().unwrap();
    let p = Daemon::spawn(&dir.path().join("p"));
    let socket = p.socket();
    let alice_dir = dir.path().join("alice");
    let bob_dir = dir.path().join("bob");

    let alice = Client::create(&alice_dir, &socket).await.unwrap();
    let bob = Client::create(&bob_dir, &socket).await.unwrap();
    let (alice_id, bob_id) = (alice.id().to_string(), bob.id().to_string());
    let headers = vec![("ref".to_string(), "q-1".to_string())];

    // Origin stops after its local commit and before sending.
    let mail = alice
        .prepare_body(&bob_id, Some("m-1"), &headers, "hello")
        .await
        .unwrap();
    drop(alice);
    let alice = Client::open(&alice_dir, &socket, &alice_id).await.unwrap();
    let retried = alice.submit_pending().await.unwrap();
    assert_eq!(retried.len(), 1);
    let accepted = retried[0].1.as_ref().unwrap();
    assert_eq!(s(accepted, "type"), "accepted");
    assert_eq!(s(accepted, "mail"), mail);
    assert!(alice.submit_pending().await.unwrap().is_empty());
    // The local store refuses reusing the Mail ID for other content.
    let reused = alice.send_body(&bob_id, Some("m-1"), &[], "other").await;
    assert_eq!(reused.unwrap_err().code(), Some("conflict"));

    // The accepting peer refuses different signed content at (from, mail).
    let twin_dir = dir.path().join("alice-twin");
    std::fs::create_dir_all(twin_dir.join("clients")).unwrap();
    std::fs::copy(
        alice_dir.join(format!("clients/{alice_id}.key")),
        twin_dir.join(format!("clients/{alice_id}.key")),
    )
    .unwrap();
    let twin = Client::open(&twin_dir, &socket, &alice_id).await.unwrap();
    let conflict = twin.send_body(&bob_id, Some("m-1"), &[], "other").await;
    assert_eq!(conflict.unwrap_err().code(), Some("conflict"));
    drop(twin);

    // Recipient stores sequence 1 and stops before acknowledging it.
    let page = bob.pull(0, 10).await.unwrap();
    assert_eq!(page.messages.len(), 1);
    let first = &page.messages[0];
    assert_eq!((first.seq, first.body()), (1, Some("hello")));
    assert_eq!(
        first.record.get("headers"),
        Some(&roger_wire::canon::headers_to_value(&headers))
    );
    assert!(bob.store(first).unwrap());
    drop(bob);

    // Sequence 2 arrives while the recipient is down.
    alice
        .send_body(&bob_id, Some("m-2"), &[], "second")
        .await
        .unwrap();

    let bob = Client::open(&bob_dir, &socket, &bob_id).await.unwrap();
    // Acknowledging an unstored sequence is refused locally.
    assert_eq!(bob.ack(2).await.unwrap_err().code(), Some("not_found"));
    assert_eq!(bob.resend_unconfirmed_acks().await.unwrap(), vec![1]);
    let page = bob.pull(1, 10).await.unwrap();
    assert_eq!(page.messages.len(), 1);
    assert_eq!(page.messages[0].seq, 2);
    assert!(bob.store(&page.messages[0]).unwrap());
    bob.ack_through(2).await.unwrap();

    // Re-reading history neither duplicates Mail nor reopens settlement.
    let page = bob.pull(0, 10).await.unwrap();
    assert_eq!(page.high_water, 2);
    assert!(page.messages.iter().all(|m| m.settled));
    for m in &page.messages {
        assert!(!bob.store(m).unwrap());
    }
    let inbox = bob.inbox().unwrap();
    assert_eq!(
        inbox
            .iter()
            .map(|(seq, ok, _)| (*seq, *ok))
            .collect::<Vec<_>>(),
        vec![(1, true), (2, true)]
    );
    // A repeated ack of a settled item returns confirmation of that settlement.
    bob.ack(1).await.unwrap();

    // The sender recovers signed evidence of custody and settlement.
    let receipt = alice.receipt(&alice_id, "m-1", &p.id, None).await.unwrap();
    let settlements = receipt.get("settlements").and_then(Value::as_arr).unwrap();
    assert_eq!(settlements.len(), 1);
    assert_eq!(s(&settlements[0], "recipient"), bob_id);
    assert_eq!(
        s(&receipt, "envelope_sha256"),
        s(accepted, "envelope_sha256")
    );
    let unknown = alice.receipt(&alice_id, "m-404", &p.id, None).await;
    assert_eq!(unknown.unwrap_err().code(), Some("not_found"));
}
