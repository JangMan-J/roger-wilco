//! §7: restore consumer state from an isolated replica, not from the old worker.
mod common;
use common::Daemon;
use roger::{
    Client, Destination, FollowEvent, FollowFilter, FollowOptions, MailClaimRef, OwnerAuthority,
    Payload,
};
use roger_wire::canon::{Value, canon_string, parse_json_value};
use std::time::Duration;
use wilco::link::{obj, req_str, req_u64};

fn text<'a>(record: &'a Value, key: &str) -> &'a str {
    req_str(record, key).unwrap()
}
fn decision(result: &Value) -> &Value {
    result.get("proof").unwrap().get("body").unwrap()
}

// A queued proof is local custody, not a decision. Query the offer, including
// after a competing request that does not receive an operation record of its own.
async fn claimed(client: &Client, host: &str, issuer: &str, offer: &str) -> Value {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            match client.op_status(host, issuer, offer).await {
                Ok(v) if text(decision(&v), "status") == "claimed" => return v,
                Ok(v) => assert_eq!(text(decision(&v), "status"), "opened"),
                Err(e) => assert_eq!(e.code(), Some("unavailable"), "{e}"),
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("signed decision at Y")
}

#[tokio::test(flavor = "multi_thread")]
async fn checkpoint_handoff_after_request_before_result() {
    let tmp = tempfile::tempdir().unwrap();
    let path = tmp.path();
    let y = Daemon::spawn(&path.join("y"));
    let j = Daemon::spawn(&path.join("j"));
    let (y_addr, j_addr) = (y.addr, j.addr);
    let issuer = Client::create(&path.join("issuer"), &y.socket())
        .await
        .unwrap();
    let first = Client::create(&path.join("first"), &j.socket())
        .await
        .unwrap();
    let owner = OwnerAuthority::open(&y.root.join("data"), &y.socket())
        .await
        .unwrap();
    first
        .join(text(&owner.open_pass(None).await.unwrap(), "uri"))
        .await
        .unwrap();
    let history = format!("{}.ops.msg", y.id);
    let state = format!("{}.ops.state", y.id);
    issuer.create_group("ops.msg", None).await.unwrap();
    issuer.create_group("ops.state", None).await.unwrap();
    let grant = MailClaimRef {
        host: y.id.clone(),
        issuer: issuer.id().into(),
        offer: "job-7".into(),
    };
    issuer.offer(&y.id, Some(&grant.offer), None).await.unwrap();
    for n in 1..=20 {
        issuer
            .post_body(&history, None, &[], &n.to_string())
            .await
            .unwrap();
    }
    first
        .claim(&y.id, &grant.issuer, &grant.offer, Some("claim-1"))
        .await
        .unwrap();
    let original = claimed(&first, &y.id, &grant.issuer, &grant.offer).await;
    assert_eq!(text(decision(&original), "actor"), first.id());
    assert_eq!(text(decision(&original), "id"), "claim-1");

    // Subscription attaches live before recovering existing concrete histories.
    first.subscribe(&format!("{}.ops.*", y.id)).await.unwrap();
    let articles = first.articles(&history, 0, 20).await.unwrap();
    assert_eq!(articles.len(), 20);
    let mut work = 0u64;
    for (i, a) in articles.iter().enumerate() {
        assert_eq!(a.article, i as u64 + 1);
        work += a.body().unwrap().parse::<u64>().unwrap();
    }
    let (_, mut commits) = first
        .follow("mail", FollowFilter::default(), FollowOptions::default())
        .await
        .unwrap();
    // The external action is a separately identified reservation at J. Its
    // host can report the result without issuing a second creation request.
    issuer
        .post_body(&history, None, &[], "result.21")
        .await
        .unwrap();
    let request = "create-21";
    let checkpoint = canon_string(&obj(vec![
        ("history", Value::str(&history)),
        ("through", Value::Int(20)),
        ("work", Value::Int(work as i64)),
        ("state", Value::str("x".repeat(300_000))),
        ("grant", grant.to_value()),
        ("request", Value::str(request)),
        ("name", Value::str("result.21")),
    ]))
    .unwrap();
    first
        .send(
            Destination::Group(&state),
            Payload::Body(&checkpoint),
            Some("checkpoint"),
            &[],
            Some(&grant),
        )
        .await
        .unwrap();
    // Observe both placements at J (including verified blob custody) before
    // triggering the request. The owner may send them in either order.
    let mut expected = vec![(history.clone(), 21), (state.clone(), 1)];
    while !expected.is_empty() {
        let event = tokio::time::timeout(Duration::from_secs(10), commits.next())
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        let FollowEvent::Mail { delivery, .. } = event else {
            panic!("unexpected stream event")
        };
        let placement = delivery.placement.unwrap();
        expected.remove(expected.iter().position(|p| p == &placement).unwrap());
    }
    let claimant = first.id().to_string();
    first
        .create_group("result.21", Some(request))
        .await
        .unwrap();
    // No consumer outcome or new checkpoint. Remove access to the first
    // worker's proofs, and crash both daemons before the handoff.
    drop((first, commits, owner, issuer));
    let y_root = y.kill();
    let j_root = j.kill();
    std::fs::remove_dir_all(path.join("first")).unwrap();
    let j = Daemon::spawn_with_bind(&j_root, &j_addr.to_string());
    let coordinator = Client::create(&path.join("coordinator"), &j.socket())
        .await
        .unwrap();
    let second = Client::create(&path.join("second"), &j.socket())
        .await
        .unwrap();
    let handoff = canon_string(&obj(vec![
        ("group", Value::str(&state)),
        ("claimant", Value::str(&claimant)),
    ]))
    .unwrap();
    coordinator
        .send_body(second.id(), Some("handoff"), &[], &handoff)
        .await
        .unwrap();
    let page = second.pull(0, 1).await.unwrap();
    let assignment = parse_json_value(page.messages[0].body().unwrap()).unwrap();
    let saved = second
        .articles(text(&assignment, "group"), 0, 1)
        .await
        .unwrap()
        .remove(0);
    assert_eq!(saved.from, text(&assignment, "claimant"));
    let root = text(saved.record.get("blob").unwrap(), "root_sha256");
    let out = path.join("recovered");
    second.export_blob(root, &out).await.unwrap();
    let bytes = std::fs::read_to_string(out).unwrap();
    assert_eq!(bytes, checkpoint);
    let saved = parse_json_value(&bytes).unwrap();
    let through = req_u64(&saved, "through").unwrap();
    assert_eq!((through, req_u64(&saved, "work").unwrap()), (20, 210));
    let (active, mut replay) = second
        .follow(
            "articles",
            FollowFilter {
                group: Some(text(&saved, "history").into()),
                ..Default::default()
            },
            FollowOptions {
                after: Some(through),
                bounded: true,
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(active.watermark, 21);
    let Some(FollowEvent::Article { article, .. }) = replay.next().await.unwrap() else {
        panic!("missing replicated 21")
    };
    assert_eq!(article.article, 21);
    assert_eq!(article.body(), Some(text(&saved, "name")));
    assert!(matches!(
        replay.next().await.unwrap(),
        Some(FollowEvent::Done { position: 21 })
    ));
    // Recovery only reads. An unknown ID leaves the checkpoint unchanged.
    let actor = text(&assignment, "claimant");
    let unknown = second.op_status(&j.id, actor, "unknown").await.unwrap_err();
    assert_eq!(unknown.code(), Some("not_found"));
    let result = second
        .op_status(&j.id, actor, text(&saved, "request"))
        .await
        .unwrap();
    assert_eq!(
        text(decision(&result), "group"),
        format!("{}.result.21", j.id)
    );
    let final_state = obj(vec![
        ("through", Value::Int(21)),
        ("result", result),
        ("history", Value::str(text(&saved, "history"))),
    ]);
    second
        .send_body(
            coordinator.id(),
            Some("completed"),
            &[],
            &canon_string(&final_state).unwrap(),
        )
        .await
        .unwrap();
    let restored = coordinator.pull(0, 1).await.unwrap();
    assert_eq!(
        req_u64(
            &parse_json_value(restored.messages[0].body().unwrap()).unwrap(),
            "through"
        )
        .unwrap(),
        21
    );

    let y = Daemon::spawn_with_bind(&y_root, &y_addr.to_string());
    let grant = MailClaimRef::from_value(saved.get("grant").unwrap()).unwrap();
    assert_eq!(grant.host, y.id);
    let observed = claimed(&second, &grant.host, &grant.issuer, &grant.offer).await;
    assert_eq!(observed.get("proof"), original.get("proof"));
    let mut reply = second
        .claim(&grant.host, &grant.issuer, &grant.offer, Some("claim-2"))
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(10), async {
        while text(&reply, "type") == "queued" {
            tokio::time::sleep(Duration::from_millis(15)).await;
            reply = second
                .submit_pending_ops()
                .await
                .unwrap()
                .remove(0)
                .1
                .unwrap();
        }
    })
    .await
    .expect("competing claim proof");
    assert_eq!(reply.get("opening"), original.get("opening"));
    assert_eq!(reply.get("proof"), original.get("proof"));
}
