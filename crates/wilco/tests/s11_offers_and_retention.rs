//! Multi-process daemon conformance for spooled blob-bearing offers across a
//! relay, aggregated wildcard subscriptions across downstream peers, and crash
//! persistence of `max_bytes` retention boundaries and offer blob expiry
//! (`design/offers-and-retention.md` §§1–3).

mod common;

use common::Daemon;
use roger::{Client, OfferOptions, OwnerAuthority, Payload};
use roger_wire::canon::Value;
use std::path::{Path, PathBuf};
use std::time::Duration;
use wilco::peer_db::PeerDb;

fn s<'a>(v: &'a Value, key: &str) -> &'a str {
    v.get(key)
        .and_then(Value::as_str)
        .unwrap_or_else(|| panic!("missing string {key:?} in {v:?}"))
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

fn pattern_bytes(seed: u64, n: usize) -> Vec<u8> {
    let mut out = vec![0u8; n];
    let mut state = seed;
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

fn chunk_hashes(desc: &Value) -> Vec<String> {
    desc.get("chunks")
        .and_then(Value::as_arr)
        .expect("inline chunk list")
        .iter()
        .map(|c| s(c, "sha256").to_string())
        .collect()
}

fn chunk_path(root: &Path, hash: &str) -> PathBuf {
    root.join("data/blobs/chunks").join(&hash[..2]).join(hash)
}

fn peers_report_connected(peers: &Value, relay: &str, target: &str) -> bool {
    peers
        .get("boards")
        .and_then(Value::as_arr)
        .is_some_and(|boards| {
            boards.iter().any(|b| {
                b.get("peer").and_then(Value::as_str) == Some(relay)
                    && b.get("board")
                        .and_then(|board| board.get("peers"))
                        .and_then(Value::as_arr)
                        .is_some_and(|ps| {
                            ps.iter().any(|p| {
                                p.get("peer").and_then(Value::as_str) == Some(target)
                                    && p.get("connected").and_then(Value::as_bool) == Some(true)
                            })
                        })
            })
        })
}

#[tokio::test(flavor = "multi_thread")]
async fn spooled_blob_offer_wildcards_and_max_bytes_survive_restart() {
    const F_BIND: &str = "127.0.0.1:19460";
    const Y_BIND: &str = "127.0.0.1:19461";
    const H_BIND: &str = "127.0.0.1:19462";
    const J2_BIND: &str = "127.0.0.1:19463";

    let dir = tempfile::tempdir().unwrap();
    let f = Daemon::spawn_with_bind(&dir.path().join("f"), F_BIND);
    let y = Daemon::spawn_with_bind(&dir.path().join("y"), Y_BIND);
    let h = Daemon::spawn_with_bind(&dir.path().join("h"), H_BIND);
    let j2 = Daemon::spawn_with_bind(&dir.path().join("j2"), J2_BIND);

    let (y_id, h_id) = (y.id.clone(), h.id.clone());
    let (f_peer, f_owner) = (f.peer_identity(), f.owner());
    let (y_peer, y_owner) = (y.peer_identity(), y.owner());
    let (h_peer, h_owner) = (h.peer_identity(), h.owner());
    let (j2_peer, j2_owner) = (j2.peer_identity(), j2.owner());
    let (f_addr, y_addr, h_addr, j2_addr) = (f.addr, y.addr, h.addr, j2.addr);
    let (f_root, y_root, h_root, j2_root) = (f.kill(), y.kill(), h.kill(), j2.kill());

    PeerDb::open(&f_root.join("data/peer.redb"))
        .unwrap()
        .commit_admission(y_peer.chain(), y_owner.chain(), &y_addr.to_string(), 1)
        .unwrap();
    let y_db = PeerDb::open(&y_root.join("data/peer.redb")).unwrap();
    y_db.commit_admission(f_peer.chain(), f_owner.chain(), &f_addr.to_string(), 1)
        .unwrap();
    y_db.commit_admission(h_peer.chain(), h_owner.chain(), &h_addr.to_string(), 2)
        .unwrap();
    y_db.commit_admission(j2_peer.chain(), j2_owner.chain(), &j2_addr.to_string(), 3)
        .unwrap();
    drop(y_db);
    PeerDb::open(&h_root.join("data/peer.redb"))
        .unwrap()
        .commit_admission(y_peer.chain(), y_owner.chain(), &y_addr.to_string(), 1)
        .unwrap();
    PeerDb::open(&j2_root.join("data/peer.redb"))
        .unwrap()
        .commit_admission(y_peer.chain(), y_owner.chain(), &y_addr.to_string(), 1)
        .unwrap();

    let f = Daemon::spawn_with_bind(&f_root, F_BIND);
    let y = Daemon::spawn_with_bind(&y_root, Y_BIND);
    let h = Daemon::spawn_with_bind(&h_root, H_BIND);
    let j2 = Daemon::spawn_with_bind(&j2_root, J2_BIND);

    let alice_dir = dir.path().join("alice");
    let alice = Client::create(&alice_dir, &f.socket()).await.unwrap();
    let alice_id = alice.id().to_string();
    let watch_f = Client::create(&dir.path().join("wf"), &f.socket())
        .await
        .unwrap();
    let watch_j2 = Client::create(&dir.path().join("wj2"), &j2.socket())
        .await
        .unwrap();
    let bob_h = Client::create(&dir.path().join("bh"), &h.socket())
        .await
        .unwrap();

    wait_for(
        || async { alice.resolve(bob_h.id()).await.ok().as_deref() == Some(h_id.as_str()) },
        "F to learn H via Y",
    )
    .await;
    wait_for(
        || async { watch_j2.resolve(bob_h.id()).await.ok().as_deref() == Some(h_id.as_str()) },
        "J2 to learn H via Y",
    )
    .await;

    // 1. F and J2 both subscribe to `<H>.openweights.compute.*` via Y (upstream aggregation).
    let pat = format!("{h_id}.openweights.compute.*");
    watch_f.subscribe(&pat).await.unwrap();
    watch_j2.subscribe(&pat).await.unwrap();

    bob_h
        .create_group("openweights.compute.gguf", None)
        .await
        .unwrap();
    let gguf = format!("{h_id}.openweights.compute.gguf");
    let owner_h = OwnerAuthority::open(&h_root.join("data"), &h.socket())
        .await
        .unwrap();
    owner_h
        .retain_group(&gguf, None, None, Some(2000))
        .await
        .unwrap();
    let pub_out = bob_h
        .open_offer(
            &h_id,
            OfferOptions {
                id: Some("agg-1"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::Body("shared compute slot")),
                group: Some(&gguf),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    assert!(pub_out.publication.as_ref().unwrap().result.is_ok());

    for (label, watcher) in [("F", &watch_f), ("J2", &watch_j2)] {
        wait_for(
            || async {
                watcher
                    .pull(0, 10)
                    .await
                    .map(|p| !p.messages.is_empty())
                    .unwrap_or(false)
            },
            &format!("{label} to receive replicated offer listing"),
        )
        .await;
    }

    // 2. H goes offline; Alice on F opens a blob-bearing offer at H -> receives `queued` and exits.
    drop((bob_h, owner_h));
    let h_root = h.kill();
    wait_for(
        || async {
            let peers = alice.peers().await.unwrap();
            !peers_report_connected(&peers, &y_id, &h_id)
        },
        "F to observe H disconnected via Y",
    )
    .await;

    let blob_bytes = pattern_bytes(707, 300_000);
    let blob_file = dir.path().join("spooled-offer.bin");
    std::fs::write(&blob_file, &blob_bytes).unwrap();
    let queued = alice
        .open_offer(
            &h_id,
            OfferOptions {
                id: Some("spooled-1"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::File(&blob_file)),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(s(&queued.opening, "type"), "queued");
    assert_eq!(s(&queued.opening, "kind"), "op");
    drop(alice);

    // 3. H restarts: persisted `max_bytes` survives restart AND F dispatches the spooled blob offer via Y!
    let h = Daemon::spawn_with_bind(&h_root, H_BIND);
    let reader = Client::create(&dir.path().join("reader"), &f.socket())
        .await
        .unwrap();
    wait_for(
        || async {
            reader
                .op_status(&h_id, &alice_id, "spooled-1")
                .await
                .is_ok()
        },
        "F to dispatch spooled blob offer to reconnected H",
    )
    .await;
    let status = reader
        .op_status(&h_id, &alice_id, "spooled-1")
        .await
        .unwrap();
    let blob_desc = status
        .get("proof")
        .unwrap()
        .get("request")
        .unwrap()
        .get("body")
        .unwrap()
        .get("blob")
        .unwrap();
    let root = s(blob_desc, "root_sha256");
    let chunks = chunk_hashes(blob_desc);
    // F released its outbox blob reference after settling ORIGIN_OUTBOX_OPS.
    wait_for(
        || async { chunks.iter().all(|c| !chunk_path(&f_root, c).exists()) },
        "F to reclaim outbox blob chunks after dispatch",
    )
    .await;
    // H holds the verified offer blob and serves it, while relay Y kept no blob chunks.
    for ch in &chunks {
        assert!(!chunk_path(&y_root, ch).exists());
        assert!(chunk_path(&h_root, ch).exists());
    }
    let reader_h = Client::create(&dir.path().join("reader_h"), &h.socket())
        .await
        .unwrap();
    let out = dir.path().join("spooled-out.bin");
    reader_h
        .export_blob_at(root, Some(&h_id), &out)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&out).unwrap(), blob_bytes);

    // Verify `max_bytes = 2000` survived H's restart by rejecting an oversized post before pruning.
    let err = reader_h
        .post_body(&gguf, Some("too-big"), &[], &"x".repeat(2500))
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("invalid_frame"));
    assert_eq!(reader_h.articles(&gguf, 0, 10).await.unwrap().len(), 1);

    drop((reader, reader_h, watch_f, watch_j2));
    let _ = (f.kill(), y.kill(), h.kill(), j2.kill());
    let f_db = PeerDb::open(&f_root.join("data/peer.redb")).unwrap();
    assert!(f_db.outbox_ops().unwrap().is_empty());
    assert!(
        f_db.origin_proof("op", &alice_id, "spooled-1")
            .unwrap()
            .is_some()
    );
    let h_db = PeerDb::open(&h_root.join("data/peer.redb")).unwrap();
    let rec = h_db.group(&gguf).unwrap().unwrap();
    assert_eq!(rec.get("max_bytes").and_then(Value::as_u64), Some(2000));
}
