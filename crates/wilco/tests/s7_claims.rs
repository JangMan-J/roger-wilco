//! §7: a reply lost at commit, a competing claim, expiry and clock rollback.
mod common;
use common::{Daemon, Ipc};
use redb::{Database, TableDefinition};
use roger::{Client, Destination, MailClaimRef, Payload};
use roger_crypto::{
    ed25519_strict::b64_encode,
    keychain::SecretIdentity,
    sig::{op_signing_input, sign_mail},
};
use roger_wire::{canon::Value, wire::now_unix_ms};
use std::time::Duration;
use wilco::link::{obj, req_str, req_u64};

fn decision(reply: &Value) -> &Value {
    reply.get("proof").unwrap().get("body").unwrap()
}
async fn race(daemon: &Daemon, who: &SecretIdentity, issuer: &str) {
    let body = obj(vec![
        ("op", Value::str("claim")),
        ("host", Value::str(&daemon.id)),
        ("from", Value::str(who.id32())),
        ("key_seq", Value::Int(0)),
        ("id", Value::str("race")),
        ("issuer", Value::str(issuer)),
        ("offer", Value::str("grant")),
    ]);
    let sig = who.sign(&op_signing_input(&body).unwrap().0);
    Ipc::connect(daemon, who)
        .await
        .submit_without_reading(vec![
            ("type", Value::str("op")),
            ("chain", who.chain().to_value()),
            ("body", body),
            ("sig", Value::str(b64_encode(&sig))),
        ])
        .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn retained_decision_survives_lost_replies_expiry_and_clock_rollback() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("host");
    let daemon = Daemon::spawn(&root);
    let host = daemon.id.clone();
    let clients = tmp.path().join("clients");
    let issuer = Client::create(&clients, &daemon.socket()).await.unwrap();
    let issuer_id = issuer.id().to_string();
    issuer.create_group("posts", Some("group")).await.unwrap();
    let group = format!("{host}.posts");
    for ttl in [0, i64::MAX] {
        assert_eq!(
            issuer
                .offer(&host, None, Some(ttl))
                .await
                .unwrap_err()
                .code(),
            Some("invalid_frame")
        );
    }
    issuer.offer(&host, Some("withdraw"), None).await.unwrap();
    let closed = issuer.close(&host, "withdraw", Some("stop")).await.unwrap();
    let retry = issuer
        .claim(&host, &issuer_id, "withdraw", Some("too-late"))
        .await
        .unwrap();
    assert_eq!(retry.get("proof"), closed.get("proof"));
    let opened = issuer
        .offer(&host, Some("grant"), Some(1500))
        .await
        .unwrap();
    let first = SecretIdentity::create_client(&host).unwrap();
    let second = SecretIdentity::create_client(&host).unwrap();
    tokio::join!(
        race(&daemon, &first, &issuer_id),
        race(&daemon, &second, &issuer_id)
    );
    let terminal = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let reply = issuer.op_status(&host, &issuer_id, "grant").await.unwrap();
            if req_str(decision(&reply), "status").unwrap() == "claimed" {
                break reply;
            }
        }
    })
    .await
    .unwrap();
    daemon.kill();
    drop(issuer);
    let daemon = Daemon::spawn(&root);
    let issuer = Client::open(&clients, &daemon.socket(), &issuer_id)
        .await
        .unwrap();
    let winner = req_str(decision(&terminal), "actor").unwrap();
    let (bob, carol) = if winner == first.id32() {
        (&first, &second)
    } else {
        (&second, &first)
    };
    assert_eq!(winner, bob.id32());
    let recovered = issuer.op_status(&host, &issuer_id, "grant").await.unwrap();
    assert_eq!(recovered.get("proof"), terminal.get("proof"));
    assert_eq!(recovered.get("opening"), opened.get("proof"));
    assert_eq!(
        issuer
            .op_status(&host, carol.id32(), "race")
            .await
            .unwrap_err()
            .code(),
        Some("not_found")
    );
    let expires = req_u64(decision(&recovered), "expires_ms").unwrap();
    assert_eq!(
        expires,
        req_u64(decision(&recovered), "at_ms").unwrap() + 1500
    );
    for who in [bob, carol] {
        who.save_0600(&clients.join(format!("clients/{}.key", who.id32())))
            .unwrap();
    }
    let losing = Client::open(&clients, &daemon.socket(), carol.id32())
        .await
        .unwrap();
    let claimant = Client::open(&clients, &daemon.socket(), bob.id32())
        .await
        .unwrap();
    let retry = losing
        .claim(&host, &issuer_id, "grant", Some("race"))
        .await
        .unwrap();
    assert_eq!(retry.get("proof"), recovered.get("proof"));
    let claim = MailClaimRef {
        issuer: issuer_id.clone(),
        host: host.clone(),
        offer: "grant".into(),
    };
    let send = |id| {
        obj(vec![
            ("kind", Value::str("direct")),
            ("from", Value::str(winner)),
            ("to", Value::str(&issuer_id)),
            ("body", Value::str("data")),
            ("mail", Value::str(id)),
            ("claim", claim.to_value()),
            ("hlc", Value::Int(1)),
        ])
    };
    let record = sign_mail(bob, &send("original")).unwrap();
    let submission = || {
        let mut pairs: Vec<_> = record
            .as_obj()
            .unwrap()
            .iter()
            .map(|(k, v)| (k.as_str(), v.clone()))
            .collect();
        pairs.extend([
            ("type", Value::str("send")),
            ("authority", Value::str(&host)),
        ]);
        pairs
    };
    let mut raw = Ipc::connect(&daemon, bob).await;
    let accepted = raw.request(submission()).await;
    assert_eq!(
        req_str(&accepted, "type").unwrap(),
        "accepted",
        "{accepted:?}"
    );
    assert_eq!(
        losing
            .send(
                Destination::Group(&group),
                Payload::Body("wrong"),
                None,
                &[],
                Some(&claim)
            )
            .await
            .unwrap_err()
            .code(),
        Some("unauthorized")
    );
    let posted = claimant
        .send(
            Destination::Group(&group),
            Payload::Body("ok"),
            None,
            &[],
            Some(&claim),
        )
        .await
        .unwrap();
    assert_eq!(req_u64(&posted, "article").unwrap(), 1);
    let left = expires.saturating_sub(now_unix_ms().unwrap() as u64);
    tokio::time::sleep(Duration::from_millis(left)).await;
    let retry = raw.request(submission()).await;
    assert_eq!(
        accepted.without_keys(&["req"]).unwrap(),
        retry.without_keys(&["req"]).unwrap()
    );
    assert_eq!(
        claimant
            .send(
                Destination::Direct(&issuer_id),
                Payload::Body("late"),
                None,
                &[],
                Some(&claim)
            )
            .await
            .unwrap_err()
            .code(),
        Some("unauthorized")
    );
    assert_eq!(issuer.pull(0, 20).await.unwrap().high_water, 1);
    drop((claimant, losing, issuer, raw));
    daemon.kill();
    {
        let db = Database::open(root.join("data/peer.redb")).unwrap();
        let txn = db.begin_write().unwrap();
        {
            use redb::ReadableTable;
            let mut meta = txn
                .open_table(TableDefinition::<&str, &[u8]>::new("META"))
                .unwrap();
            let clock = "host_clock_hwm_ms";
            let last = i64::from_be_bytes(
                meta.get(clock)
                    .unwrap()
                    .unwrap()
                    .value()
                    .try_into()
                    .unwrap(),
            );
            assert!(last >= expires as i64);
            meta.insert(clock, (last + 60000).to_be_bytes().as_slice())
                .unwrap();
        }
        txn.commit().unwrap();
    }
    let daemon = Daemon::spawn(&root);
    let claimant = Client::open(&clients, &daemon.socket(), bob.id32())
        .await
        .unwrap();
    assert_eq!(
        claimant
            .send(
                Destination::Direct(&issuer_id),
                Payload::Body("rollback"),
                None,
                &[],
                Some(&claim)
            )
            .await
            .unwrap_err()
            .code(),
        Some("unavailable")
    );
    let after = claimant
        .op_status(&host, &issuer_id, "grant")
        .await
        .unwrap();
    assert_eq!(after.get("proof"), recovered.get("proof"));
}
