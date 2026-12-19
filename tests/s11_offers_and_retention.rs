//! Multi-process daemon conformance for spooled blob-bearing offers across a
//! relay, aggregated wildcard subscriptions across downstream peers, and crash
//! persistence of `max_bytes` retention boundaries and offer blob expiry
//! (`design/offers-and-retention.md` §§1–3).

mod common;

use common::{Daemon, Ipc};
use roger::{Client, OfferOptions, Payload};
use roger_wire::canon::Value;
use std::path::{Path, PathBuf};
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
async fn spooled_blob_offer_wildcards_survive_restart() {
    let dir = tempfile::tempdir().unwrap();
    let f = Daemon::spawn(&dir.path().join("f"));
    let y = Daemon::spawn(&dir.path().join("y"));
    let h = Daemon::spawn(&dir.path().join("h"));
    let j2 = Daemon::spawn(&dir.path().join("j2"));

    let (y_id, h_id) = (y.id.clone(), h.id.clone());
    let (f_root, y_root) = (f.root.clone(), y.root.clone());

    pair(&y, &f).await;
    pair(&y, &h).await;
    pair(&y, &j2).await;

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
    drop(bob_h);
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

    // 3. H restarts on a fresh ephemeral port and F dispatches the spooled blob offer via Y.
    let h = Daemon::spawn(&h_root);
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

    reader_h
        .post_body(&gguf, Some("after-restart"), &[], &"x".repeat(2500))
        .await
        .unwrap();
    assert_eq!(reader_h.articles(&gguf, 0, 10).await.unwrap().len(), 2);

    drop((reader, reader_h, watch_f, watch_j2));
    let _ = (f.kill(), y.kill(), h.kill(), j2.kill());
    let f_db = PeerDb::open(&f_root.join("data/peer.redb")).unwrap();
    assert!(f_db.outbox_ops().unwrap().is_empty());
    assert!(
        f_db.origin_proof("op", &alice_id, "spooled-1")
            .unwrap()
            .is_some()
    );
}
