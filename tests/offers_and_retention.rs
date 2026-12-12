//! End-to-end verification of signed offer payloads, offer blob lifetimes,
//! optional group discovery (Peek / Watch / Decide) and `max_bytes` group
//! retention independent of mailbox delivery custody (`design/offers-and-retention.md`).

use roger::{
    Client, Descriptor, OfferOptions, OwnerAuthority, Payload, Value, parse_json_value,
    parse_offer_listing, verify_offer_listing,
};
use serde_json::{Value as Json, json};
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpStream;
use tokio::task::JoinHandle;
use wilco::peer::{Config, Node};

struct LiveDaemon {
    data_dir: PathBuf,
    socket: PathBuf,
    id: String,
    node: Arc<Node>,
    ipc_task: JoinHandle<()>,
}

impl LiveDaemon {
    async fn start(root: &Path, bind: &str) -> Self {
        let data_dir = root.join("data");
        let socket = root.join("run/peer.sock");
        let node = Node::start(Config {
            data_dir: data_dir.clone(),
            bind: bind.parse().expect("bind addr"),
            default_offer_ttl_ms: 300_000,
            discovery: false,
        })
        .await
        .expect("start wilco node");
        let id = node.id32().to_string();
        let listener = wilco::ipc_server::bind(&socket).expect("bind peer.sock");
        let ipc_task = tokio::spawn(wilco::ipc_server::accept_loop(node.clone(), listener));
        Self {
            data_dir,
            socket,
            id,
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
        tokio::time::sleep(Duration::from_millis(40)).await;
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

fn chunk_path(data_dir: &Path, hash: &str) -> PathBuf {
    data_dir.join("blobs/chunks").join(&hash[..2]).join(hash)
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
        "roger {:?} failed ({:?}):\nstdout: {}\nstderr: {}",
        args,
        out.status.code(),
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr),
    );
    parse_json_value(String::from_utf8(out.stdout).unwrap().trim()).expect("valid JSON")
}

struct Mcp {
    child: Child,
    addr: SocketAddr,
    path: String,
    token: String,
}

impl Drop for Mcp {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn spawn_mcp(d: &LiveDaemon) -> Mcp {
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["mcp", "--http", "127.0.0.1:0", "--data-dir"])
        .arg(&d.data_dir)
        .arg("--socket")
        .arg(&d.socket)
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn roger mcp");
    let mut line = String::new();
    std::io::BufRead::read_line(
        &mut std::io::BufReader::new(child.stdout.take().unwrap()),
        &mut line,
    )
    .unwrap();
    let url = line.trim().strip_prefix("http://").expect("listening URL");
    let (addr, path) = url.split_at(url.find('/').unwrap());
    let token = std::fs::read_to_string(d.data_dir.join("mcp.token")).unwrap();
    Mcp {
        child,
        addr: addr.parse().unwrap(),
        path: path.to_string(),
        token: token.trim().to_string(),
    }
}

async fn post(mcp: &Mcp, body: &Json) -> (u16, Vec<(String, String)>, BufReader<TcpStream>) {
    let mut stream = TcpStream::connect(mcp.addr).await.unwrap();
    let body = body.to_string();
    let req = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
         Accept: application/json, text/event-stream\r\nAuthorization: Bearer {}\r\n\
         Content-Length: {}\r\n\r\n{}",
        mcp.path,
        mcp.addr,
        mcp.token,
        body.len(),
        body
    );
    stream.write_all(req.as_bytes()).await.unwrap();
    let mut reader = BufReader::new(stream);
    let mut status_line = String::new();
    reader.read_line(&mut status_line).await.unwrap();
    let status: u16 = status_line
        .split_whitespace()
        .nth(1)
        .unwrap()
        .parse()
        .unwrap();
    let mut headers = Vec::new();
    loop {
        let mut line = String::new();
        reader.read_line(&mut line).await.unwrap();
        let line = line.trim_end();
        if line.is_empty() {
            break;
        }
        let (k, v) = line.split_once(':').unwrap();
        headers.push((k.trim().to_ascii_lowercase(), v.trim().to_string()));
    }
    (status, headers, reader)
}

async fn read_chunk(reader: &mut BufReader<TcpStream>) -> Option<Vec<u8>> {
    let mut size = String::new();
    if reader.read_line(&mut size).await.ok()? == 0 {
        return None;
    }
    let n = usize::from_str_radix(size.trim(), 16).ok()?;
    let mut data = vec![0u8; n + 2];
    reader.read_exact(&mut data).await.ok()?;
    data.truncate(n);
    (n > 0).then_some(data)
}

async fn rpc(mcp: &Mcp, method: &str, params: Json) -> Json {
    let msg = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let (status, headers, mut reader) = post(mcp, &msg).await;
    assert_eq!(status, 200);
    let mut body = Vec::new();
    if let Some((_, len)) = headers.iter().find(|(k, _)| k == "content-length") {
        body.resize(len.parse().unwrap(), 0);
        reader.read_exact(&mut body).await.unwrap();
    } else {
        while let Some(c) = read_chunk(&mut reader).await {
            body.extend(c);
        }
    }
    serde_json::from_slice(&body).unwrap()
}

struct Sse {
    reader: BufReader<TcpStream>,
    pending: String,
}

impl Sse {
    async fn open(mcp: &Mcp, id: i64, params: Json) -> Self {
        let msg = json!({"jsonrpc": "2.0", "id": id, "method": "events/stream", "params": params});
        let (status, headers, reader) = post(mcp, &msg).await;
        assert_eq!(status, 200);
        assert!(
            headers
                .iter()
                .any(|(k, v)| k == "content-type" && v == "text/event-stream")
        );
        Self {
            reader,
            pending: String::new(),
        }
    }

    async fn next(&mut self) -> Option<Json> {
        loop {
            if let Some(end) = self.pending.find("\n\n") {
                let event: String = self.pending.drain(..end + 2).collect();
                let data = event.trim().strip_prefix("data: ")?;
                return Some(serde_json::from_str(data).unwrap());
            }
            let c = tokio::time::timeout(Duration::from_secs(20), read_chunk(&mut self.reader))
                .await
                .expect("SSE frame within deadline")?;
            self.pending.push_str(std::str::from_utf8(&c).unwrap());
        }
    }

    async fn event(&mut self) -> Json {
        loop {
            let msg = self.next().await.expect("stream open");
            match msg["method"].as_str() {
                Some("notifications/events/event") => return msg["params"].clone(),
                Some("notifications/events/heartbeat") => continue,
                other => panic!("unexpected stream message {other:?}: {msg}"),
            }
        }
    }
}

async fn pair_daemons(listener: &LiveDaemon, joiner: &LiveDaemon) {
    let owner_l = OwnerAuthority::open(&listener.data_dir, &listener.socket)
        .await
        .unwrap();
    let owner_j = OwnerAuthority::open(&joiner.data_dir, &joiner.socket)
        .await
        .unwrap();
    let pass = owner_l.open_pass(None).await.unwrap();
    owner_j.join(s(&pass, "uri")).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn offer_payloads_relay_custody_and_blob_lifetime() {
    let tmp = tempfile::tempdir().unwrap();
    let f = LiveDaemon::start(&tmp.path().join("f"), "127.0.0.1:0").await;
    let y = LiveDaemon::start(&tmp.path().join("y"), "127.0.0.1:0").await;
    let h = LiveDaemon::start(&tmp.path().join("h"), "127.0.0.1:0").await;
    pair_daemons(&y, &f).await;
    pair_daemons(&y, &h).await;

    let alice_dir = tmp.path().join("alice");
    let alice = Client::create(&alice_dir, &f.socket).await.unwrap();
    let bob = Client::create(&tmp.path().join("bob"), &h.socket)
        .await
        .unwrap();
    let carol = Client::create(&tmp.path().join("carol"), &f.socket)
        .await
        .unwrap();
    let dave = Client::create(&tmp.path().join("dave"), &h.socket)
        .await
        .unwrap();

    wait_for(
        || async { alice.resolve(bob.id()).await.ok().as_deref() == Some(h.id.as_str()) },
        "F to learn H via Y",
    )
    .await;

    // 1. Existing payload-free offers remain valid.
    let plain = alice
        .offer(&h.id, Some("plain-1"), Some(60_000))
        .await
        .unwrap();
    assert_eq!(
        s(plain.get("proof").unwrap().get("body").unwrap(), "status"),
        "opened"
    );

    // 2. Inline text body offer across 2-hop relay F -> Y -> H; retry conflicts on different content.
    let text_out = alice
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("text-1"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::Body("24 GB VRAM available")),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    assert!(text_out.publication.is_none());
    let inspected = bob.op_status(&h.id, alice.id(), "text-1").await.unwrap();
    let req_body = inspected
        .get("proof")
        .unwrap()
        .get("request")
        .unwrap()
        .get("body")
        .unwrap();
    assert_eq!(s(req_body, "body"), "24 GB VRAM available");

    // Retrying with different content yields conflict both locally and at H.
    let local_conflict = alice
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("text-1"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::Body("different terms")),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(local_conflict.code(), Some("conflict"));

    // Twin client with fresh .redb using Alice's key hits H directly -> conflict.
    let twin_dir = tmp.path().join("alice-twin");
    std::fs::create_dir_all(twin_dir.join("clients")).unwrap();
    std::fs::copy(
        alice_dir.join(format!("clients/{}.key", alice.id())),
        twin_dir.join(format!("clients/{}.key", alice.id())),
    )
    .unwrap();
    let alice_id = alice.id().to_string();
    drop(alice);
    let twin = Client::open(&twin_dir, &f.socket, &alice_id).await.unwrap();
    let host_conflict = twin
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("text-1"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::Body("different terms")),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap_err();
    assert_eq!(host_conflict.code(), Some("conflict"));
    drop(twin);
    // Identical retry from a fresh store recovers H's original opening proof.
    let twin2_dir = tmp.path().join("alice-twin2");
    std::fs::create_dir_all(twin2_dir.join("clients")).unwrap();
    std::fs::copy(
        alice_dir.join(format!("clients/{alice_id}.key")),
        twin2_dir.join(format!("clients/{alice_id}.key")),
    )
    .unwrap();
    let twin2 = Client::open(&twin2_dir, &f.socket, &alice_id)
        .await
        .unwrap();
    let identical = twin2
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("text-1"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::Body("24 GB VRAM available")),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(
        identical.opening.get("proof"),
        text_out.opening.get("proof")
    );
    drop(twin2);
    let alice = Client::open(&alice_dir, &f.socket, &alice_id)
        .await
        .unwrap();

    // 3. Blob-bearing offer across relay F -> Y -> H; held while open, released on issuer withdrawal.
    let withdraw_bytes = pattern_bytes(101, 350_000);
    let withdraw_file = tmp.path().join("offer-withdraw.bin");
    std::fs::write(&withdraw_file, &withdraw_bytes).unwrap();
    let opened_w = alice
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("blob-withdraw"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::File(&withdraw_file)),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    let desc_w = opened_w
        .opening
        .get("proof")
        .unwrap()
        .get("request")
        .unwrap()
        .get("body")
        .unwrap()
        .get("blob")
        .unwrap()
        .clone();
    let root_w = s(&desc_w, "root_sha256").to_string();
    let chunks_w = chunk_hashes(&desc_w);
    // Relay Y did not persist any of the offer's blob chunks.
    for ch in &chunks_w {
        assert!(!chunk_path(&y.data_dir, ch).exists());
        assert!(chunk_path(&h.data_dir, ch).exists());
    }
    // Bob inspects the blob bytes before claiming.
    let bob_export = tmp.path().join("bob-withdraw.bin");
    bob.export_blob_at(&root_w, Some(&h.id), &bob_export)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&bob_export).unwrap(), withdraw_bytes);

    // Issuer withdraws -> H releases blob obligation, while op_status still shows the opening descriptor.
    alice
        .close(&h.id, "blob-withdraw", Some("close-w"))
        .await
        .unwrap();
    let after_close = carol
        .op_status(&h.id, alice.id(), "blob-withdraw")
        .await
        .unwrap();
    assert_eq!(
        s(
            after_close.get("proof").unwrap().get("body").unwrap(),
            "status"
        ),
        "closed"
    );
    assert_eq!(
        after_close
            .get("opening")
            .unwrap()
            .get("request")
            .unwrap()
            .get("body")
            .unwrap()
            .get("blob"),
        Some(&desc_w)
    );
    assert_eq!(
        carol
            .blob_at(&root_w, Some(&h.id))
            .await
            .err()
            .and_then(|e| e.code().map(str::to_string))
            .as_deref(),
        Some("not_found")
    );
    for ch in &chunks_w {
        assert!(!chunk_path(&h.data_dir, ch).exists());
    }

    // 4. Claim validity window holds blob; grant expiry releases obligation while opening proof remains.
    let expire_bytes = pattern_bytes(202, 350_000);
    let expire_file = tmp.path().join("offer-expire.bin");
    std::fs::write(&expire_file, &expire_bytes).unwrap();
    let opened_e = alice
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("blob-expire"),
                ttl_ms: Some(700),
                payload: Some(Payload::File(&expire_file)),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    let desc_e = opened_e
        .opening
        .get("proof")
        .unwrap()
        .get("request")
        .unwrap()
        .get("body")
        .unwrap()
        .get("blob")
        .unwrap()
        .clone();
    let root_e = s(&desc_e, "root_sha256").to_string();
    let chunks_e = chunk_hashes(&desc_e);
    let claimed = bob
        .claim(&h.id, alice.id(), "blob-expire", Some("claim-e"))
        .await
        .unwrap();
    let expires_ms = claimed
        .get("proof")
        .unwrap()
        .get("body")
        .unwrap()
        .get("expires_ms")
        .and_then(Value::as_u64)
        .unwrap();
    // While within [at_ms, expires_ms), carol fetches the offered bytes from H via Y.
    let carol_export = tmp.path().join("carol-expire.bin");
    carol
        .export_blob_at(&root_e, Some(&h.id), &carol_export)
        .await
        .unwrap();
    assert_eq!(std::fs::read(&carol_export).unwrap(), expire_bytes);

    // Wait past expires_ms: dave cannot fetch the blob, chunks are reclaimed, op_status still proves descriptor.
    let left = expires_ms.saturating_sub(roger::now_unix_ms().unwrap() as u64) + 50;
    tokio::time::sleep(Duration::from_millis(left)).await;
    assert_eq!(
        dave.blob_at(&root_e, Some(&h.id))
            .await
            .err()
            .and_then(|e| e.code().map(str::to_string))
            .as_deref(),
        Some("not_found")
    );
    for ch in &chunks_e {
        assert!(!chunk_path(&h.data_dir, ch).exists());
    }
    let after_exp = dave
        .op_status(&h.id, alice.id(), "blob-expire")
        .await
        .unwrap();
    assert_eq!(
        s(
            after_exp.get("proof").unwrap().get("body").unwrap(),
            "status"
        ),
        "claimed"
    );
    assert_eq!(
        after_exp
            .get("opening")
            .unwrap()
            .get("request")
            .unwrap()
            .get("body")
            .unwrap()
            .get("blob"),
        Some(&desc_e)
    );

    // 5. Shared blob across two open offers survives closing the first and reclaims on closing the second.
    let shared_bytes = pattern_bytes(303, 320_000);
    let shared_file = tmp.path().join("shared-offer.bin");
    std::fs::write(&shared_file, &shared_bytes).unwrap();
    let s1 = alice
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("shared-1"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::File(&shared_file)),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    let root_s = s(
        s1.opening
            .get("proof")
            .unwrap()
            .get("request")
            .unwrap()
            .get("body")
            .unwrap()
            .get("blob")
            .unwrap(),
        "root_sha256",
    )
    .to_string();
    alice
        .open_offer(
            &h.id,
            OfferOptions {
                id: Some("shared-2"),
                ttl_ms: Some(60_000),
                payload: Some(Payload::File(&shared_file)),
                ..OfferOptions::default()
            },
        )
        .await
        .unwrap();
    alice.close(&h.id, "shared-1", Some("cs-1")).await.unwrap();
    // Still held by shared-2.
    assert!(dave.blob_at(&root_s, Some(&h.id)).await.is_ok());
    alice.close(&h.id, "shared-2", Some("cs-2")).await.unwrap();
    // Fresh client cannot fetch once both closed.
    let eve = Client::create(&tmp.path().join("eve"), &h.socket)
        .await
        .unwrap();
    assert_eq!(
        eve.blob_at(&root_s, Some(&h.id))
            .await
            .err()
            .and_then(|e| e.code().map(str::to_string))
            .as_deref(),
        Some("not_found")
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn offer_group_discovery_peek_watch_decide_cli_and_mcp() {
    let tmp = tempfile::tempdir().unwrap();
    let p = LiveDaemon::start(&tmp.path().join("p"), "127.0.0.1:0").await;
    let j = LiveDaemon::start(&tmp.path().join("j"), "127.0.0.1:0").await;
    pair_daemons(&p, &j).await;

    let alice = Client::create(&p.data_dir, &p.socket).await.unwrap();
    let alice_id = alice.id().to_string();
    drop(alice);
    let bob = Client::create(&j.data_dir, &j.socket).await.unwrap();
    let bob_id = bob.id().to_string();
    drop(bob);
    let carol = Client::create(&j.data_dir, &j.socket).await.unwrap();
    let carol_id = carol.id().to_string();
    drop(carol);

    let mcp_p = spawn_mcp(&p);
    let mcp_j = spawn_mcp(&j);

    // Wait for J to see P's board.
    wait_for(
        || async {
            let res = rpc(
                &mcp_j,
                "tools/call",
                json!({"name": "peers", "arguments": {"id": bob_id}}),
            )
            .await;
            res["result"]["structuredContent"]["boards"]
                .as_array()
                .is_some_and(|bs| bs.iter().any(|b| b["peer"] == p.id))
        },
        "J to receive P's board",
    )
    .await;

    // 1. Bob starts watching `<P>.openweights.compute.*` via MCP `roger.mail` BEFORE the group exists.
    let pattern = format!("{}.openweights.compute.*", p.id);
    let mut bob_stream = Sse::open(
        &mcp_j,
        10,
        json!({
            "name": "roger.mail",
            "arguments": {"id": bob_id, "pattern": pattern},
            "cursor": "0",
            "heartbeatMs": 60_000,
        }),
    )
    .await;
    let active = bob_stream.next().await.unwrap();
    assert_eq!(active["method"], "notifications/events/active");

    // 2. Opening with a non-existent destination group succeeds on opening and reports publication error separately.
    let gguf_group = format!("{}.openweights.compute.gguf", p.id);
    let weights_bytes = pattern_bytes(404, 300_000);
    let weights_file = tmp.path().join("model.gguf");
    std::fs::write(&weights_file, &weights_bytes).unwrap();

    let failed_pub = rpc(
        &mcp_p,
        "tools/call",
        json!({
            "name": "offer",
            "arguments": {
                "id": alice_id,
                "action": "open",
                "host": p.id,
                "op_id": "gguf-1",
                "ttl_ms": 60_000,
                "file": weights_file.to_string_lossy(),
                "group": gguf_group,
            },
        }),
    )
    .await;
    assert_eq!(failed_pub["result"]["isError"], false, "{failed_pub}");
    let sc = &failed_pub["result"]["structuredContent"];
    assert_eq!(sc["opening"]["proof"]["body"]["status"], "opened");
    assert_eq!(sc["publication"]["status"], "error");
    assert_eq!(sc["publication"]["error"]["code"], "not_found");
    let retry_mail_id = sc["publication"]["mail"].as_str().unwrap().to_string();

    // 3. Create an empty group -> sends NO announcement.
    let meta_group = format!("{}.openweights.compute.meta", p.id);
    let created_meta = rpc(
        &mcp_p,
        "tools/call",
        json!({"name": "group", "arguments": {"id": alice_id, "action": "create", "name": "openweights.compute.meta"}}),
    )
    .await;
    assert_eq!(created_meta["result"]["isError"], false);

    // Create the target gguf group, then retry publication with the SAME Mail ID without issuing another grant.
    let created_gguf = rpc(
        &mcp_p,
        "tools/call",
        json!({"name": "group", "arguments": {"id": alice_id, "action": "create", "name": "openweights.compute.gguf"}}),
    )
    .await;
    assert_eq!(created_gguf["result"]["isError"], false);

    let retried = rpc(
        &mcp_p,
        "tools/call",
        json!({
            "name": "offer",
            "arguments": {
                "id": alice_id,
                "action": "open",
                "host": p.id,
                "op_id": "gguf-1",
                "ttl_ms": 60_000,
                "file": weights_file.to_string_lossy(),
                "group": gguf_group,
                "mail": retry_mail_id,
            },
        }),
    )
    .await;
    assert_eq!(retried["result"]["isError"], false, "{retried}");
    let rsc = &retried["result"]["structuredContent"];
    assert_eq!(rsc["opening"]["proof"], sc["opening"]["proof"]);
    assert_eq!(rsc["publication"]["status"], "accepted");
    assert_eq!(rsc["publication"]["mail"], retry_mail_id);
    assert_eq!(rsc["publication"]["proof"]["article"], 1);

    // 4. Watch: Bob receives the offer listing on `roger.mail` without receiving the 300 KiB offer blob!
    let ev = bob_stream.event().await;
    assert_eq!(ev["data"]["group"], gguf_group);
    assert_eq!(ev["data"]["article"], 1);
    assert!(ev["data"]["record"].get("blob").is_none());
    let body_text = ev["data"]["record"]["body"].as_str().unwrap();
    let watched_listing = parse_offer_listing(body_text).unwrap();
    assert_eq!(watched_listing.offer, "gguf-1");
    assert_eq!(watched_listing.host, p.id);
    assert_eq!(watched_listing.issuer, alice_id);
    drop(bob_stream);

    // 5. Peek: Carol (unsubscribed) lists groups by peer & prefix, and reads articles without subscribing or acking.
    let listed = rpc(
        &mcp_j,
        "tools/call",
        json!({
            "name": "group",
            "arguments": {
                "id": carol_id,
                "action": "list",
                "peer": p.id,
                "prefix": "openweights.compute",
            },
        }),
    )
    .await;
    assert_eq!(listed["result"]["isError"], false, "{listed}");
    let names: HashSet<&str> = listed["result"]["structuredContent"]["groups"]
        .as_array()
        .unwrap()
        .iter()
        .map(|g| g["group"].as_str().unwrap())
        .collect();
    assert!(names.contains(gguf_group.as_str()));
    assert!(names.contains(meta_group.as_str()));

    let articles = rpc(
        &mcp_j,
        "tools/call",
        json!({
            "name": "group",
            "arguments": {
                "id": carol_id,
                "action": "articles",
                "group": gguf_group,
                "after": 0,
                "limit": 10,
            },
        }),
    )
    .await;
    assert_eq!(articles["result"]["isError"], false, "{articles}");
    let arts = articles["result"]["structuredContent"]["articles"]
        .as_array()
        .unwrap();
    assert_eq!(arts.len(), 1);
    let art = &arts[0];
    assert_eq!(art["from"], alice_id);
    assert!(art["record"].get("blob").is_none());
    // Peeking neither subscribed Carol nor delivered anything into Carol's mailbox.
    let carol_subs = rpc(
        &mcp_j,
        "tools/call",
        json!({"name": "group", "arguments": {"id": carol_id, "action": "subscriptions"}}),
    )
    .await;
    assert!(
        carol_subs["result"]["structuredContent"]["patterns"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    let carol_inbox = rpc(
        &mcp_j,
        "tools/call",
        json!({"name": "inbox", "arguments": {"id": carol_id, "after": 0, "limit": 10}}),
    )
    .await;
    assert!(
        carol_inbox["result"]["structuredContent"]["messages"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    // 6. Decide: Carol verifies author, destination, and digest against `offer(action: status)` and reads the blob.
    let listing = parse_offer_listing(art["record"]["body"].as_str().unwrap()).unwrap();
    let status = rpc(
        &mcp_j,
        "tools/call",
        json!({
            "name": "offer",
            "arguments": {
                "id": carol_id,
                "action": "status",
                "host": listing.host,
                "issuer": listing.issuer,
                "offer": listing.offer,
            },
        }),
    )
    .await;
    assert_eq!(status["result"]["isError"], false, "{status}");
    let status_val = parse_json_value(&status["result"]["structuredContent"].to_string()).unwrap();
    let verified_open =
        verify_offer_listing(&alice_id, &gguf_group, &listing, &status_val).unwrap();
    let blob_root = s(
        verified_open
            .get("request")
            .unwrap()
            .get("body")
            .unwrap()
            .get("blob")
            .unwrap(),
        "root_sha256",
    );
    // Wrong destination group fails Decide verification.
    assert!(verify_offer_listing(&alice_id, &meta_group, &listing, &status_val).is_err());

    let slice = rpc(
        &mcp_j,
        "tools/call",
        json!({
            "name": "blob",
            "arguments": {
                "id": carol_id,
                "root_sha256": blob_root,
                "authority": p.id,
                "offset": 0,
                "length": 64,
            },
        }),
    )
    .await;
    assert_eq!(slice["result"]["isError"], false, "{slice}");
    let got_bytes = roger::b64_decode(
        slice["result"]["structuredContent"]["data_base64"]
            .as_str()
            .unwrap(),
    )
    .unwrap();
    assert_eq!(got_bytes, &weights_bytes[..64]);

    // 7. Pruning the listing does NOT withdraw the offer; claiming posts no automatic group broadcast.
    let post2 = rpc(
        &mcp_p,
        "tools/call",
        json!({"name": "send", "arguments": {"id": alice_id, "group": gguf_group, "body": "newer"}}),
    )
    .await;
    assert_eq!(post2["result"]["isError"], false);
    let pruned = rpc(
        &mcp_p,
        "tools/call",
        json!({"name": "group", "arguments": {"id": alice_id, "action": "retain", "group": gguf_group, "keep_last": 1}}),
    )
    .await;
    assert_eq!(pruned["result"]["structuredContent"]["pruned_through"], 1);

    let claimed = rpc(
        &mcp_j,
        "tools/call",
        json!({
            "name": "offer",
            "arguments": {
                "id": carol_id,
                "action": "claim",
                "host": p.id,
                "issuer": alice_id,
                "offer": "gguf-1",
            },
        }),
    )
    .await;
    assert_eq!(claimed["result"]["isError"], false, "{claimed}");
    assert_eq!(
        claimed["result"]["structuredContent"]["proof"]["body"]["status"],
        "claimed"
    );
    let arts_after_claim = rpc(
        &mcp_p,
        "tools/call",
        json!({"name": "group", "arguments": {"id": alice_id, "action": "articles", "group": gguf_group, "after": 0, "limit": 10}}),
    )
    .await;
    assert_eq!(
        arts_after_claim["result"]["structuredContent"]["articles"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // 8. MCP `offer(action: "open")` large file runs as a SEP-2663 Task when declared.
    let task_open = rpc(
        &mcp_p,
        "tools/call",
        json!({
            "name": "offer",
            "arguments": {
                "id": alice_id,
                "action": "open",
                "host": p.id,
                "op_id": "gguf-task",
                "file": weights_file.to_string_lossy(),
                "group": meta_group,
            },
            "_meta": {
                "io.modelcontextprotocol/protocolVersion": "2026-07-28",
                "io.modelcontextprotocol/clientCapabilities": {
                    "extensions": {"io.modelcontextprotocol/tasks": {}},
                },
            },
        }),
    )
    .await;
    assert_eq!(task_open["result"]["resultType"], "task", "{task_open}");
    let task_id = task_open["result"]["taskId"].as_str().unwrap().to_string();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let done = loop {
        let got = rpc(&mcp_p, "tasks/get", json!({"taskId": task_id})).await;
        if got["result"]["status"] != "working" {
            break got["result"].clone();
        }
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(Duration::from_millis(25)).await;
    };
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(
        done["result"]["structuredContent"]["opening"]["proof"]["body"]["status"],
        "opened"
    );
    assert_eq!(
        done["result"]["structuredContent"]["publication"]["status"],
        "accepted"
    );

    // 9. CLI `roger offer` with `--body` + `--group` and `--no-publish`.
    drop(mcp_p);
    let cli_pub = roger_json(
        &p,
        &[
            "offer",
            "--id",
            &alice_id,
            "--host",
            &p.id,
            "--op-id",
            "cli-1",
            "--body",
            "cli offer terms",
            "--group",
            &meta_group,
        ],
    );
    assert_eq!(
        s(
            cli_pub
                .get("opening")
                .unwrap()
                .get("proof")
                .unwrap()
                .get("body")
                .unwrap(),
            "status"
        ),
        "opened"
    );
    assert_eq!(s(cli_pub.get("publication").unwrap(), "status"), "accepted");

    let cli_nopub = roger_json(
        &p,
        &[
            "offer",
            "--id",
            &alice_id,
            "--host",
            &p.id,
            "--op-id",
            "cli-2",
            "--body",
            "unlisted",
            "--group",
            &meta_group,
            "--no-publish",
        ],
    );
    assert!(cli_nopub.get("publication").unwrap().is_null());
}

#[tokio::test(flavor = "multi_thread")]
async fn max_bytes_retention_independent_custody_and_chunk_sharing() {
    let tmp = tempfile::tempdir().unwrap();
    let p = LiveDaemon::start(&tmp.path().join("p"), "127.0.0.1:0").await;
    let j = LiveDaemon::start(&tmp.path().join("j"), "127.0.0.1:0").await;
    pair_daemons(&p, &j).await;

    let writer = Client::create(&tmp.path().join("writer"), &p.socket)
        .await
        .unwrap();
    let sub_p = Client::create(&tmp.path().join("sub_p"), &p.socket)
        .await
        .unwrap();
    let sub_j = Client::create(&tmp.path().join("sub_j"), &j.socket)
        .await
        .unwrap();
    let owner_p = OwnerAuthority::open(&p.data_dir, &p.socket).await.unwrap();

    wait_for(
        || async { sub_j.resolve(writer.id()).await.ok().as_deref() == Some(p.id.as_str()) },
        "J to see P's roster",
    )
    .await;

    // Group suffix `.512` is purely conventional; only owner retention sets a budget.
    writer.create_group("ops.claims.512", None).await.unwrap();
    let group = format!("{}.ops.claims.512", p.id);
    sub_p.subscribe(&group).await.unwrap();
    sub_j.subscribe(&group).await.unwrap();

    // `.peer` board rejects max_bytes, and max_bytes = 0 is rejected.
    let board = roger::peer_board_group(&p.id);
    assert_eq!(
        owner_p
            .retain_group(&board, Some(1), None, Some(1024))
            .await
            .unwrap_err()
            .code(),
        Some("invalid_frame")
    );
    assert_eq!(
        owner_p
            .retain_group(&group, None, None, Some(0))
            .await
            .unwrap_err()
            .code(),
        Some("invalid_frame")
    );

    // Configure a 3.2 MiB byte budget alone (no keep_last, no ttl_ms / no clock).
    let budget = 3_200 * 1024u64;
    let ret = owner_p
        .retain_group(&group, None, None, Some(budget))
        .await
        .unwrap();
    assert_eq!(ret.get("max_bytes").and_then(Value::as_u64), Some(budget));

    // Build two ~2.2 MiB blobs sharing a common FastCDC prefix (2 MiB, target chunk size 1 MiB)
    // with distinct 200 KiB tails, plus an oversized 3.4 MiB blob (> budget).
    let shared_prefix = pattern_bytes(11, 2_000_000);
    let mut bytes_a = shared_prefix.clone();
    bytes_a.extend_from_slice(&pattern_bytes(22, 200_000));
    let mut bytes_b = shared_prefix;
    bytes_b.extend_from_slice(&pattern_bytes(33, 200_000));
    let oversized = pattern_bytes(44, 3_400_000);

    let file_a = tmp.path().join("a.bin");
    let file_b = tmp.path().join("b.bin");
    let file_over = tmp.path().join("over.bin");
    std::fs::write(&file_a, &bytes_a).unwrap();
    std::fs::write(&file_b, &bytes_b).unwrap();
    std::fs::write(&file_over, &oversized).unwrap();

    // Post article 1 (450 KiB <= 600 KiB).
    let acc1 = writer
        .post_file(&group, Some("art-1"), &[], &file_a)
        .await
        .unwrap();
    assert_eq!(acc1.get("article").and_then(Value::as_u64), Some(1));

    // Oversized article (> budget) is rejected BEFORE pruning anything; article 1 stays intact.
    let err = writer
        .post_file(&group, Some("art-over"), &[], &file_over)
        .await
        .unwrap_err();
    assert_eq!(err.code(), Some("invalid_frame"));
    let arts_after_reject = writer.articles(&group, 0, 10).await.unwrap();
    assert_eq!(arts_after_reject.len(), 1);
    assert_eq!(arts_after_reject[0].article, 1);

    let desc_a = arts_after_reject[0].record.get("blob").unwrap().clone();
    let root_a = s(&desc_a, "root_sha256").to_string();
    let chunks_a: HashSet<String> = chunk_hashes(&desc_a).into_iter().collect();

    // Wait for replica J to receive article 1 before article 2 displaces it at P.
    wait_for(
        || async {
            sub_j
                .pull(0, 10)
                .await
                .map(|p| !p.messages.is_empty())
                .unwrap_or(false)
        },
        "J to replicate article 1",
    )
    .await;

    // Post article 2 (450 KiB): logical sum ~900 KiB > 600 KiB even though chunks are shared.
    // Atomically displaces article 1 at P and signs gap 1..=1.
    let acc2 = writer
        .post_file(&group, Some("art-2"), &[], &file_b)
        .await
        .unwrap();
    assert_eq!(acc2.get("article").and_then(Value::as_u64), Some(2));

    let arts_p = writer.articles(&group, 0, 10).await.unwrap();
    assert_eq!(arts_p.len(), 1);
    assert_eq!(arts_p[0].article, 2);
    let desc_b = arts_p[0].record.get("blob").unwrap().clone();
    let root_b = s(&desc_b, "root_sha256").to_string();
    let chunks_b: HashSet<String> = chunk_hashes(&desc_b).into_iter().collect();

    // Confirm A and B actually share FastCDC chunks and each has a unique tail chunk.
    let shared_chunks: Vec<String> = chunks_a.intersection(&chunks_b).cloned().collect();
    let only_a: Vec<String> = chunks_a.difference(&chunks_b).cloned().collect();
    let only_b: Vec<String> = chunks_b.difference(&chunks_a).cloned().collect();
    assert!(
        !shared_chunks.is_empty() && !only_a.is_empty() && !only_b.is_empty(),
        "expected shared prefix chunks and distinct tails: shared={} only_a={} only_b={}",
        shared_chunks.len(),
        only_a.len(),
        only_b.len()
    );

    // 1. Unsettled mailbox at P STILL holds its own reference to article 1's blob A!
    for ch in &chunks_a {
        assert!(chunk_path(&p.data_dir, ch).exists());
    }
    let page_p = sub_p.pull(0, 10).await.unwrap();
    assert_eq!(page_p.messages.len(), 2);
    let out_a = tmp.path().join("sub_p_a.bin");
    sub_p.export_blob(&root_a, &out_a).await.unwrap();
    assert_eq!(std::fs::read(&out_a).unwrap(), bytes_a);

    // 2. Settling delivery 1 releases only A's unique chunks; shared chunks survive for retained article 2!
    sub_p.store(&page_p.messages[0]).unwrap();
    sub_p.ack(1).await.unwrap();
    for ch in &only_a {
        assert!(
            !chunk_path(&p.data_dir, ch).exists(),
            "unique chunk {ch} of pruned+acked A should be reclaimed"
        );
    }
    for ch in &shared_chunks {
        assert!(
            chunk_path(&p.data_dir, ch).exists(),
            "shared chunk {ch} must survive for retained article 2"
        );
    }

    // 3. Conversely, acking delivery 2 settles the mailbox WITHOUT deleting retained history B!
    sub_p.store(&page_p.messages[1]).unwrap();
    sub_p.ack(2).await.unwrap();
    for ch in &chunks_b {
        assert!(
            chunk_path(&p.data_dir, ch).exists(),
            "retained article 2 chunk {ch} must survive mailbox ack"
        );
    }
    let fresh_reader = Client::create(&tmp.path().join("fresh"), &p.socket)
        .await
        .unwrap();
    let out_b = tmp.path().join("fresh_b.bin");
    fresh_reader.export_blob(&root_b, &out_b).await.unwrap();
    assert_eq!(std::fs::read(&out_b).unwrap(), bytes_b);

    // 4. Replica J records the owner's signed gap 1..=1 while keeping its own retained archive (G-39).
    wait_for(
        || async { sub_j.ack_gap(&group, 1).await.is_ok() },
        "replica J to record owner-signed gap 1..=1",
    )
    .await;
    wait_for(
        || async {
            sub_j
                .articles(&group, 0, 10)
                .await
                .map(|a| a.len())
                .unwrap_or(0)
                == 2
        },
        "replica J to retain both replicated articles",
    )
    .await;

    // 5. Budget reduction via CLI `roger group retain --max-bytes` prunes article 2 and reclaims
    //    shared chunks once the last obligation ends.
    drop(owner_p);
    let reduced = roger_json(
        &p,
        &["group", "retain", "--group", &group, "--max-bytes", "100"],
    );
    assert_eq!(
        reduced.get("pruned_through").and_then(Value::as_u64),
        Some(2)
    );
    assert_eq!(reduced.get("max_bytes").and_then(Value::as_u64), Some(100));
    assert!(writer.articles(&group, 0, 10).await.unwrap().is_empty());
    for ch in &chunks_b {
        assert!(
            !chunk_path(&p.data_dir, ch).exists(),
            "chunk {ch} should be reclaimed once last obligation ends"
        );
    }

    // 6. Combined limits (`keep_last` + `max_bytes`): exact canonical record charging,
    //    pruning the shortest oldest-first prefix satisfying both.
    writer.create_group("ops.combo", None).await.unwrap();
    let combo = format!("{}.ops.combo", p.id);
    for i in 1..=4u64 {
        writer
            .post_body(&combo, Some(&format!("c-{i}")), &[], &"z".repeat(400))
            .await
            .unwrap();
    }
    let combo_arts = writer.articles(&combo, 0, 10).await.unwrap();
    assert_eq!(combo_arts.len(), 4);
    let exact_two: u64 = combo_arts[2..4]
        .iter()
        .map(|a| roger::canon_bytes(&a.record).unwrap().len() as u64)
        .sum();
    let owner_p = OwnerAuthority::open(&p.data_dir, &p.socket).await.unwrap();
    // Exact sum of articles 3 and 4 fits; keeping 3 articles exceeds budget -> prune 1..=2.
    let combo_ret = owner_p
        .retain_group(&combo, Some(3), None, Some(exact_two))
        .await
        .unwrap();
    assert_eq!(
        combo_ret.get("pruned_through").and_then(Value::as_u64),
        Some(2)
    );
    let kept: Vec<u64> = writer
        .articles(&combo, 0, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.article)
        .collect();
    assert_eq!(kept, vec![3, 4]);

    // Reducing by 1 byte below the exact sum of articles 3 and 4 prunes article 3.
    let one_less = exact_two - 1;
    let combo_ret2 = owner_p
        .retain_group(&combo, Some(3), None, Some(one_less))
        .await
        .unwrap();
    assert_eq!(
        combo_ret2.get("pruned_through").and_then(Value::as_u64),
        Some(3)
    );
    let kept2: Vec<u64> = writer
        .articles(&combo, 0, 10)
        .await
        .unwrap()
        .into_iter()
        .map(|a| a.article)
        .collect();
    assert_eq!(kept2, vec![4]);

    // Verify P's persisted DB recorded the committed history boundary and budget.
    let rec = p.node.db().group(&combo).unwrap().unwrap();
    assert_eq!(rec.get("pruned_through").and_then(Value::as_u64), Some(3));
    assert_eq!(rec.get("max_bytes").and_then(Value::as_u64), Some(one_less));
    let _ = Descriptor::parse(&desc_b).unwrap();
}
