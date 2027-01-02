//! S9 conformance (`design/implementation.md` §6 S9, `design/protocol.md` §§6–7):
//! `roger mcp` over loopback HTTP resumes `events/stream` at `cursor:"12"` with
//! 13, 14 (committed while detached) and 15 (committed during reconnect) in order
//! without gap or duplicate and without settling them; `replayOnly:true` ends at
//! `watermarkCursor` on a quiet stream; webhooks answer `-32026`; `tools/list` is
//! identical with or without `owner.key`; loopback calls need no bearer token and
//! cross-origin calls fail `403`. Raw HTTP/1.1 keeps the check free of client libraries.

#[path = "common/mcp.rs"]
mod mcp_wire;

use roger::Client;
use serde_json::{Value, json};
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
    _node: Arc<Node>,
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
            _node: node,
            ipc_task,
        }
    }
}

impl Drop for LiveDaemon {
    fn drop(&mut self) {
        self.ipc_task.abort();
    }
}

struct Mcp {
    child: Child,
    addr: SocketAddr,
    path: String,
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
    Mcp {
        child,
        addr: addr.parse().unwrap(),
        path: path.to_string(),
    }
}

/// Write one POST and return the connection positioned after the headers.
async fn post(
    mcp: &Mcp,
    body: &Value,
    extra: &[(&str, &str)],
) -> (u16, Vec<(String, String)>, BufReader<TcpStream>) {
    let mut stream = TcpStream::connect(mcp.addr).await.unwrap();
    let (routing, body) = mcp_wire::request(body.clone());
    let body = body.to_string();
    let mut req = format!(
        "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\n\
         Accept: application/json, text/event-stream\r\n{routing}Content-Length: {}\r\n",
        mcp.path,
        mcp.addr,
        body.len()
    );
    for (k, v) in extra {
        req.push_str(&format!("{k}: {v}\r\n"));
    }
    req.push_str("\r\n");
    req.push_str(&body);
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

fn header<'a>(headers: &'a [(String, String)], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|(k, _)| k == name)
        .map(|(_, v)| v.as_str())
}

/// Read one HTTP/1.1 body chunk (`None` at the terminating zero chunk).
async fn chunk(reader: &mut BufReader<TcpStream>) -> Option<Vec<u8>> {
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

async fn rpc(mcp: &Mcp, method: &str, params: Value) -> Value {
    let msg = json!({"jsonrpc": "2.0", "id": 1, "method": method, "params": params});
    let (status, headers, mut reader) = post(mcp, &msg, &[]).await;
    assert_eq!(status, 200);
    let mut body = Vec::new();
    if let Some(len) = header(&headers, "content-length") {
        body.resize(len.parse().unwrap(), 0);
        reader.read_exact(&mut body).await.unwrap();
    } else {
        while let Some(c) = chunk(&mut reader).await {
            body.extend(c);
        }
    }
    serde_json::from_slice(&body).unwrap()
}

/// An open `events/stream` SSE response.
struct Sse {
    reader: BufReader<TcpStream>,
    pending: String,
}

impl Sse {
    async fn open(mcp: &Mcp, id: i64, params: Value) -> Self {
        let msg = json!({"jsonrpc": "2.0", "id": id, "method": "events/stream", "params": params});
        let (status, headers, reader) = post(mcp, &msg, &[]).await;
        assert_eq!(status, 200);
        assert_eq!(header(&headers, "content-type"), Some("text/event-stream"));
        Self {
            reader,
            pending: String::new(),
        }
    }

    async fn next(&mut self) -> Option<Value> {
        loop {
            if let Some(end) = self.pending.find("\n\n") {
                let event: String = self.pending.drain(..end + 2).collect();
                let data = event.trim().strip_prefix("data: ")?;
                return Some(serde_json::from_str(data).unwrap());
            }
            let c = tokio::time::timeout(Duration::from_secs(20), chunk(&mut self.reader))
                .await
                .expect("SSE frame within deadline")?;
            self.pending.push_str(std::str::from_utf8(&c).unwrap());
        }
    }

    /// Next `notifications/events/event`, skipping heartbeats.
    async fn event(&mut self) -> Value {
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

#[cfg(unix)]
#[tokio::test(flavor = "multi_thread")]
async fn mcp_resubscribe_reopens_a_disconnected_home_session() {
    let tmp = tempfile::tempdir().unwrap();
    let mut daemon = LiveDaemon::start(tmp.path()).await;
    let recipient = Client::create(&daemon.data_dir, &daemon.socket)
        .await
        .unwrap();
    let rid = recipient.id().to_owned();
    drop(recipient);
    let sender = Client::create(&tmp.path().join("sender"), &daemon.socket)
        .await
        .unwrap();

    // Relay the first session so we can sever it without killing MCP or the sender.
    let home = daemon.socket.clone();
    daemon.socket = tmp.path().join("relay.sock");
    let listener = tokio::net::UnixListener::bind(&daemon.socket).unwrap();
    let relay = tokio::spawn(async move {
        let (mut inbound, _) = listener.accept().await.unwrap();
        let mut outbound = tokio::net::UnixStream::connect(home).await.unwrap();
        tokio::io::copy_bidirectional(&mut inbound, &mut outbound)
            .await
            .unwrap();
    });
    let mcp = spawn_mcp(&daemon);
    let params = json!({"name":"roger.mail", "arguments":{"id":rid}, "cursor":"0"});
    let mut first = Sse::open(&mcp, 1, params.clone()).await;
    assert_eq!(
        first.next().await.unwrap()["method"],
        "notifications/events/active"
    );
    relay.abort();
    assert_eq!(
        first.next().await.unwrap()["method"],
        "notifications/events/terminated"
    );

    let listener = wilco::ipc_server::bind(&daemon.socket).unwrap();
    let restored = tokio::spawn(wilco::ipc_server::accept_loop(
        daemon._node.clone(),
        listener,
    ));
    sender
        .send_body(&rid, Some("missed"), &[], "while offline")
        .await
        .unwrap();
    let mut resumed = Sse::open(&mcp, 2, params).await;
    let active = resumed.next().await.unwrap();
    assert_eq!(active["method"], "notifications/events/active", "{active}");
    assert_eq!(resumed.event().await["eventId"], format!("mail:{rid}:1"));
    restored.abort();
}

#[tokio::test(flavor = "multi_thread")]
async fn mcp_stream_resume_replay_only_webhooks_and_loopback_auth() {
    let tmp = tempfile::tempdir().unwrap();
    let daemon = LiveDaemon::start(&tmp.path().join("p")).await;
    let recipient = Client::create(&daemon.data_dir, &daemon.socket)
        .await
        .unwrap();
    let rid = recipient.id().to_string();
    drop(recipient);
    let sender = Client::create(&tmp.path().join("sender"), &daemon.socket)
        .await
        .unwrap();
    let mcp = spawn_mcp(&daemon);

    // Loopback caller checks: no bearer is fine, foreign Origin -> 403.
    let ping = json!({"jsonrpc": "2.0", "id": 1, "method": "ping"});
    assert_eq!(post(&mcp, &ping, &[]).await.0, 200);
    assert_eq!(
        post(&mcp, &ping, &[("Origin", "https://evil.example")])
            .await
            .0,
        403
    );

    // Discovery advertises the events extension; webhooks are refused.
    let discovered = rpc(&mcp, "server/discover", json!({})).await;
    assert_eq!(discovered["result"]["protocolVersion"], "2026-07-28");
    assert!(
        discovered["result"]["capabilities"]["extensions"]
            .get("io.modelcontextprotocol/events")
            .is_some()
    );
    let hook = rpc(&mcp, "events/subscribe", json!({"name": "roger.mail"})).await;
    assert_eq!(hook["error"]["code"], -32026);

    // tools/list is the same schema with and without owner.key mounted.
    let with_owner = rpc(&mcp, "tools/list", json!({})).await;
    let owner_key = daemon.data_dir.join("owner.key");
    let parked = tmp.path().join("owner.key.parked");
    std::fs::rename(&owner_key, &parked).unwrap();
    let without_owner = rpc(&mcp, "tools/list", json!({})).await;
    std::fs::rename(&parked, &owner_key).unwrap();
    assert_eq!(with_owner["result"], without_owner["result"]);
    assert!(with_owner["result"]["tools"].as_array().unwrap().len() >= 12);

    let use_nick = json!({"name":"identity","arguments":{"action":"use","nick":"mcp-reader"}});
    let open = rpc(&mcp, "tools/call", use_nick.clone()).await;
    let reused = rpc(&mcp, "tools/call", use_nick).await;
    let local = open["result"]["structuredContent"]["id"].as_str().unwrap();
    assert_eq!(reused["result"]["structuredContent"]["id"], local);
    let who = rpc(&mcp, "tools/call", json!({"name":"who","arguments":{}})).await;
    assert!(
        who["result"]["structuredContent"]["clients"]
            .as_array()
            .unwrap()
            .iter()
            .any(|c| c["id"] == local && c["connected"] == true)
    );
    let sent=rpc(&mcp,"tools/call",json!({"name":"send","arguments":{"as":"mcp-reader","to":"mcp-reader@self","body":"hello"}})).await;
    assert_eq!(
        sent["result"]["structuredContent"]["status"], "accepted",
        "{sent}"
    );
    let outgoing = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("--data-dir")
        .arg(&daemon.data_dir)
        .arg("--socket")
        .arg(&daemon.socket)
        .args([
            "--as",
            "mcp-reader",
            "send",
            "--to",
            "mcp-reader",
            "--body",
            "second",
        ])
        .output()
        .unwrap();
    assert!(outgoing.status.success(), "{outgoing:?}");

    let inbox = rpc(
        &mcp,
        "tools/call",
        json!({"name":"inbox","arguments":{"id":"mcp-reader"}}),
    )
    .await;
    assert_eq!(
        inbox["result"]["structuredContent"]["messages"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    // Deliveries 1..=12, followed from the start and detached at cursor 12.
    for i in 1..=12 {
        sender
            .send_body(&rid, Some(&format!("m-{i}")), &[], &format!("note {i}"))
            .await
            .unwrap();
    }
    let follow = |cursor: Option<&str>, replay_only: bool| {
        let mut p = json!({"name": "roger.mail", "arguments": {"id": rid}, "heartbeatMs": 60_000});
        if let Some(c) = cursor {
            p["cursor"] = json!(c);
        }
        if replay_only {
            p["replayOnly"] = json!(true);
        }
        p
    };
    let mut first = Sse::open(&mcp, 7, follow(Some("0"), false)).await;
    let active = first.next().await.unwrap();
    assert_eq!(active["method"], "notifications/events/active");
    assert_eq!(
        active["params"]["_meta"]["io.modelcontextprotocol/subscriptionId"],
        7
    );
    assert_eq!(active["params"]["heartbeatMs"], 60_000);
    for i in 1..=12u64 {
        let ev = first.event().await;
        assert_eq!(ev["cursor"], i.to_string());
        assert_eq!(ev["eventId"], format!("mail:{rid}:{i}"));
        assert!(ev["timestamp"].as_str().unwrap().ends_with('Z'));
    }
    drop(first);

    // 13 and 14 commit while detached; 15 commits during the reconnect.
    for i in 13..=14 {
        sender
            .send_body(&rid, Some(&format!("m-{i}")), &[], &format!("note {i}"))
            .await
            .unwrap();
    }
    let mut resumed = Sse::open(&mcp, 8, follow(Some("12"), false)).await;
    sender
        .send_body(&rid, Some("m-15"), &[], "note 15")
        .await
        .unwrap();
    let active = resumed.next().await.unwrap();
    assert_eq!(active["params"]["cursor"], "12");
    let mut seen = Vec::new();
    for _ in 0..3 {
        let ev = resumed.event().await;
        assert_eq!(ev["data"]["settled"], false);
        seen.push((
            ev["cursor"].as_str().unwrap().to_string(),
            ev["eventId"].as_str().unwrap().to_string(),
        ));
    }
    assert_eq!(
        seen,
        (13..=15)
            .map(|i| (i.to_string(), format!("mail:{rid}:{i}")))
            .collect::<Vec<_>>()
    );
    drop(resumed);

    // Notification is not settlement: 13..=15 remain unsettled at the home peer.
    let inbox = rpc(
        &mcp,
        "tools/call",
        json!({"name": "inbox", "arguments": {"id": rid, "after": 12, "limit": 10}}),
    )
    .await;
    let page = &inbox["result"]["structuredContent"];
    assert_eq!(page["id"], rid);
    let messages = page["messages"].as_array().unwrap();
    assert_eq!(messages.len(), 3);
    assert!(messages.iter().all(|m| m["settled"] == false));

    // replayOnly on a quiet stream ends at its watermark without waiting.
    let mut replay = Sse::open(&mcp, 9, follow(Some("15"), true)).await;
    let active = replay.next().await.unwrap();
    assert_eq!(active["params"]["watermarkCursor"], "15");
    let mut finished = None;
    while let Some(msg) = replay.next().await {
        if msg.get("id").is_some() {
            finished = Some(msg);
            break;
        }
    }
    let finished = finished.expect("final events/stream response");
    assert_eq!(finished["id"], 9);
    assert_eq!(finished["result"]["watermarkCursor"], "15");
    assert!(
        replay.next().await.is_none(),
        "replayOnly stream must close"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn mcp_stdio_serves_the_same_static_tools() {
    let tmp = tempfile::tempdir().unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["mcp", "--data-dir"])
        .arg(tmp.path())
        .arg("--socket")
        .arg(tmp.path().join("absent.sock"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .expect("spawn roger mcp");
    {
        use std::io::Write as _;
        let stdin = child.stdin.as_mut().unwrap();
        for (id, method) in [
            (1, "server/discover"),
            (2, "tools/list"),
            (3, "events/unsubscribe"),
        ] {
            let (_, msg) =
                mcp_wire::request(json!({"jsonrpc":"2.0","id":id,"method":method,"params":{}}));
            writeln!(stdin, "{msg}").unwrap();
        }
    }
    drop(child.stdin.take());
    let out = child.wait_with_output().unwrap();
    let mut replies: Vec<Value> = String::from_utf8(out.stdout)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    replies.sort_by_key(|r| r["id"].as_i64());
    assert_eq!(replies.len(), 3);
    assert_eq!(replies[0]["result"]["protocolVersion"], "2026-07-28");
    assert!(
        replies[1]["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .any(|t| t["name"] == "join")
    );
    assert_eq!(replies[2]["error"]["code"], -32026);

    // Two stdio transports share a nickname pattern but each stream and tool
    // defaults to its own live mailbox, without an id in the subscription.
    let daemon = LiveDaemon::start(&tmp.path().join("sessions")).await;
    let start = || {
        let mut session = tokio::process::Command::new(env!("CARGO_BIN_EXE_roger"))
            .args([
                "mcp",
                "--ephemeral",
                "--nick",
                "{harness}-{cwd}",
                "--data-dir",
            ])
            .env("ROGER_HARNESS", "editor")
            .arg(&daemon.data_dir)
            .arg("--socket")
            .arg(&daemon.socket)
            .current_dir(&daemon.data_dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let input = session.stdin.take().unwrap();
        let output = BufReader::new(session.stdout.take().unwrap()).lines();
        (session, input, output)
    };
    async fn write(input: &mut tokio::process::ChildStdin, id: u64, method: &str, params: Value) {
        let (_, msg) =
            mcp_wire::request(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}));
        input
            .write_all(format!("{msg}\n").as_bytes())
            .await
            .unwrap();
    }
    async fn next(output: &mut tokio::io::Lines<BufReader<tokio::process::ChildStdout>>) -> Value {
        let line = tokio::time::timeout(Duration::from_secs(5), output.next_line())
            .await
            .unwrap()
            .unwrap()
            .expect("stdio reply");
        serde_json::from_str(&line).unwrap()
    }
    let (mut a, mut a_in, mut a_out) = start();
    write(
        &mut a_in,
        1,
        "events/stream",
        json!({"name":"roger.mail","arguments":{}}),
    )
    .await;
    assert_eq!(
        next(&mut a_out).await["method"],
        "notifications/events/active"
    );
    let (mut b, mut b_in, mut b_out) = start();
    write(&mut b_in, 1, "events/stream", json!({"name":"roger.mail"})).await;
    assert_eq!(
        next(&mut b_out).await["method"],
        "notifications/events/active"
    );
    let status = roger::daemon_status(&daemon.data_dir, &daemon.socket)
        .await
        .unwrap();
    let clients = roger::local_addresses(&status, "self");
    assert_eq!(clients.len(), 2);
    assert!(clients.iter().all(|c| c.connected));
    let first = clients
        .iter()
        .find(|a| a.nick.as_deref() == Some("editor-data"))
        .unwrap();
    let second = clients
        .iter()
        .find(|a| a.nick.as_deref() == Some("editor-data-2"))
        .unwrap();
    write(
        &mut b_in,
        2,
        "tools/call",
        json!({"name":"send","arguments":{"to":"editor-data","body":"hello"}}),
    )
    .await;
    assert_eq!(
        next(&mut b_out).await["result"]["structuredContent"]["id"],
        second.id
    );
    let push = next(&mut a_out).await;
    assert_eq!(push["method"], "notifications/events/event");
    assert_eq!(push["params"]["eventId"], format!("mail:{}:1", first.id));
    write(
        &mut a_in,
        2,
        "tools/call",
        json!({"name":"inbox","arguments":{}}),
    )
    .await;
    assert_eq!(
        next(&mut a_out).await["result"]["structuredContent"]["messages"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    write(
        &mut a_in,
        3,
        "tools/call",
        json!({"name":"ack","arguments":{"seq":1}}),
    )
    .await;
    assert_eq!(
        next(&mut a_out).await["result"]["structuredContent"]["settled_through"],
        1
    );
    write(
        &mut a_in,
        4,
        "tools/call",
        json!({"name":"send","arguments":{"to":"editor-data-2","body":"keep"}}),
    )
    .await;
    assert_eq!(
        next(&mut a_out).await["result"]["structuredContent"]["status"],
        "accepted"
    );
    assert_eq!(
        next(&mut b_out).await["method"],
        "notifications/events/event"
    );
    drop((a_in, b_in));
    for session in [&mut a, &mut b] {
        assert!(
            tokio::time::timeout(Duration::from_secs(5), session.wait())
                .await
                .unwrap()
                .unwrap()
                .success()
        );
    }
    assert!(!daemon._node.db().is_enrolled(&first.id).unwrap());
    assert!(daemon._node.db().is_enrolled(&second.id).unwrap());
    assert!(
        !daemon
            .data_dir
            .join(format!("clients/{}.key", first.id))
            .exists()
    );
    assert!(
        daemon
            .data_dir
            .join(format!("clients/{}.key", second.id))
            .is_file()
    );
}

fn declared(extensions: Value, elicitation: bool) -> Value {
    let mut caps = json!({"extensions": extensions});
    if elicitation {
        caps["elicitation"] = json!({"form": {}});
    }
    json!({
        "io.modelcontextprotocol/protocolVersion": "2026-07-28",
        "io.modelcontextprotocol/clientCapabilities": caps,
        "io.modelcontextprotocol/clientInfo": {"name": "s9", "version": "0"},
    })
}

async fn finished_task(mcp: &Mcp, task_id: &str) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let got = rpc(mcp, "tasks/get", json!({"taskId": task_id})).await;
        assert_eq!(got["result"]["resultType"], "complete", "{got}");
        if got["result"]["status"] != "working" {
            return got["result"].clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "task did not finish"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_export_error_survives_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let daemon = LiveDaemon::start(&tmp.path().join("p")).await;
    let client = Client::create(&daemon.data_dir, &daemon.socket)
        .await
        .unwrap();
    let id = client.id().to_owned();
    drop(client);
    let mcp = spawn_mcp(&daemon);
    let created = rpc(&mcp, "tools/call", json!({
        "name": "blob",
        "arguments": {"id": id, "root_sha256": "a".repeat(64), "path": tmp.path().join("missing")},
        "_meta": declared(json!({"io.modelcontextprotocol/tasks": {}}), false)
    })).await;
    let key = created["result"]["taskId"].as_str().unwrap();
    let failed = finished_task(&mcp, key).await;
    assert_eq!(failed["status"], "failed");
    assert!(failed["error"]["data"]["code"].is_string());
    drop(mcp);
    let reopened = spawn_mcp(&daemon);
    assert_eq!(finished_task(&reopened, key).await, failed);
}

#[tokio::test(flavor = "multi_thread")]
async fn mcp_results_carry_result_type_and_gate_tasks_and_elicitation() {
    let tmp = tempfile::tempdir().unwrap();
    let daemon = LiveDaemon::start(&tmp.path().join("p")).await;
    let r = Client::create(&daemon.data_dir, &daemon.socket)
        .await
        .unwrap();
    let rid = r.id().to_string();
    drop(r);
    let mcp = spawn_mcp(&daemon);

    let discovered = rpc(&mcp, "server/discover", json!({})).await;
    assert_eq!(discovered["result"]["resultType"], "complete");
    assert!(
        discovered["result"]["capabilities"]["extensions"]
            .get("io.modelcontextprotocol/tasks")
            .is_some()
    );
    assert_eq!(
        rpc(&mcp, "tools/list", json!({})).await["result"]["resultType"],
        "complete"
    );

    let file = tmp.path().join("large.txt");
    std::fs::write(&file, "x".repeat(40_000)).unwrap();
    let send = |mail: &str, meta: Option<Value>| {
        let mut p = json!({
            "name": "send",
            "arguments": {"id": rid, "to": rid, "file": file.to_string_lossy(), "mail": mail},
        });
        if let Some(m) = meta {
            p["_meta"] = m;
        }
        p
    };

    // Without the tasks capability a large file is sent synchronously.
    let plain = rpc(&mcp, "tools/call", send("big-1", None)).await;
    assert_eq!(plain["result"]["resultType"], "complete", "{plain}");
    assert_eq!(plain["result"]["isError"], false, "{plain}");
    assert_eq!(plain["result"]["structuredContent"]["status"], "accepted");

    // A caller that declared tasks gets a task handle with the design payload.
    let tasks_meta = declared(json!({"io.modelcontextprotocol/tasks": {}}), false);
    let created = rpc(&mcp, "tools/call", send("big-2", Some(tasks_meta))).await;
    let created = &created["result"];
    assert_eq!(created["resultType"], "task", "{created}");
    assert_eq!(created["status"], "working");
    assert_eq!(created["structuredContent"]["id"], rid);
    assert_eq!(created["structuredContent"]["mail"], "big-2");
    let task_id = created["taskId"].as_str().unwrap().to_string();
    let done = finished_task(&mcp, &task_id).await;
    assert_eq!(done["status"], "completed", "{done}");
    assert_eq!(done["result"]["structuredContent"]["status"], "accepted");
    assert_eq!(done["result"]["structuredContent"]["mail"], "big-2");

    let after_cancel = rpc(&mcp, "tasks/cancel", json!({"taskId":task_id})).await;
    assert_eq!(after_cancel["result"]["status"], "completed");
    let after_update = rpc(
        &mcp,
        "tasks/update",
        json!({"taskId":task_id,"inputResponses":{}}),
    )
    .await;
    assert_eq!(after_update["error"]["code"], -32602);

    // join without a pass: a tool error unless the caller declared elicitation.
    let join = |meta: Option<Value>| {
        let mut p = json!({"name": "join", "arguments": {"id": rid}});
        if let Some(m) = meta {
            p["_meta"] = m;
        }
        p
    };
    let refused = rpc(&mcp, "tools/call", join(None)).await;
    assert_eq!(refused["result"]["resultType"], "complete");
    assert_eq!(refused["result"]["isError"], true);
    let asked = rpc(&mcp, "tools/call", join(Some(declared(json!({}), true)))).await;
    assert_eq!(asked["result"]["resultType"], "input_required", "{asked}");
    assert_eq!(
        asked["result"]["inputRequests"]["pass"]["method"],
        "elicitation/create"
    );
    assert!(asked["result"]["requestState"].is_string());

    let mut retry = join(Some(declared(json!({}), true)));
    retry["inputResponses"] = json!({"pass":{"action":"decline"}});
    retry["requestState"] = json!("unrelated");
    assert_eq!(
        rpc(&mcp, "tools/call", retry.clone()).await["error"]["code"],
        -32602
    );
    retry["requestState"] = asked["result"]["requestState"].clone();
    assert_eq!(
        rpc(&mcp, "tools/call", retry.clone()).await["result"]["isError"],
        true
    );
    assert_eq!(
        rpc(&mcp, "tools/call", retry).await["error"]["code"],
        -32602
    );

    // Both sends were delivered.
    let inbox = rpc(
        &mcp,
        "tools/call",
        json!({"name": "inbox", "arguments": {"id": rid, "after": 0, "limit": 10}}),
    )
    .await;
    let mails: Vec<&str> = inbox["result"]["structuredContent"]["messages"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["mail"].as_str().unwrap())
        .collect();
    assert_eq!(mails, vec!["big-1", "big-2"]);
    drop(mcp);
    let reopened = spawn_mcp(&daemon);
    let replay = rpc(
        &reopened,
        "events/poll",
        json!({"name":"tasks","arguments":{"id":rid},"cursor":"1"}),
    )
    .await;
    assert_eq!(replay["result"]["events"][0]["data"]["taskId"], task_id);
    assert_eq!(
        replay["result"]["events"][0]["data"]["transfer"]["state"],
        "completed"
    );
    assert_eq!(replay["result"]["cursor"], "2");
    assert_eq!(
        rpc(&reopened, "tasks/get", json!({"taskId":task_id})).await["result"],
        done
    );
}
