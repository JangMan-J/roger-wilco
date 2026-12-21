use super::super::tests::pair;
use super::*;

// Real local streams. Send a well-framed wilco, not a mock verifier result.
async fn attempt(
    store: &Arc<Store>,
    key: &SecretIdentity,
    op: &str,
    replay: Option<Value>,
) -> (bool, Value) {
    let (stream, peer) = pair().await;
    let check = tokio::spawn(handshake(stream, store.clone(), "token".into()));
    let (read, mut write) = tokio::io::split(peer);
    let mut read = BufReader::new(read);
    let actor = SecretIdentity::create_client(store.client.home_peer()).unwrap();
    let control = json!({CONTROL:op,"client":actor.id32(),"epoch":store.epoch,"profile":store.profile,
        "token":"token","cursor":0,"nonce":random_id().unwrap()});
    write
        .write_all(format!("{control}\n").as_bytes())
        .await
        .unwrap();
    let greeting = receive(&mut read).await.unwrap();
    let salt = greeting["salt"].as_str().unwrap();
    let nonce = challenge(&control, salt).unwrap();
    let home = store.client.home_peer();
    verify(store.client.chain(), home, &nonce, &greeting["proof"]).unwrap();
    let sign = |who| encode(roger::local::proof(who, home, &nonce).unwrap()).unwrap();
    let answer = replay.unwrap_or_else(|| json!({"enrollment":sign(key),"client":sign(&actor)}));
    write
        .write_all(format!("{answer}\n").as_bytes())
        .await
        .unwrap();
    (check.await.unwrap().is_some(), answer)
}

#[tokio::test]
async fn only_pinned_current_client_can_attach_or_terminate_and_proofs_are_single_use() {
    let dir = tempfile::tempdir().unwrap();
    let store = Store::open(dir.path(), "profile", "a").unwrap();
    let first = SecretIdentity::load(&dir.path().join("enroller.key")).unwrap();
    let other = SecretIdentity::create_client(store.client.home_peer()).unwrap();
    for op in ["attach", "terminate"] {
        let (ok, proof) = attempt(&store, &first, op, None).await;
        assert!(ok);
        assert!(!attempt(&store, &first, op, Some(proof)).await.0);
        assert!(!attempt(&store, &other, op, None).await.0);
    }
    drop(store);
    let next = Store::open(dir.path(), "profile", "b").unwrap();
    assert!(!attempt(&next, &first, "terminate", None).await.0);
}

#[test]
fn transcript_is_canonical_and_binds_action_and_cursor() {
    let a = json!({CONTROL:"attach","cursor":3});
    let b = json!({"cursor":3,CONTROL:"attach"});
    assert_eq!(challenge(&a, "salt"), challenge(&b, "salt"));
    for changed in [
        json!({CONTROL:"terminate","cursor":3}),
        json!({CONTROL:"attach","cursor":2}),
    ] {
        assert_ne!(challenge(&a, "salt"), challenge(&changed, "salt"));
    }
}
