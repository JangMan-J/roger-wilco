//! `roger acp open acp2/<v1 target>/<model>`: a v2 client in front of a v1
//! agent process, through the real `roger` binary.

use serde_json::{Value, json};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{ChildStdin, ChildStdout, Command};

/// Controlled ACP1 agent. Prompt text selects the behaviour; every agent
/// message carries a running count of v1 prompts the agent received.
const V1_AGENT: &str = r#"
import json, sys
count = 0
def send(msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)
def update(sid, u):
    send(dict(method="session/update", params=dict(sessionId=sid, update=u)))
def say(sid, text):
    update(sid, dict(sessionUpdate="agent_message_chunk", content=dict(type="text", text=text)))
lines = iter(sys.stdin)
for line in lines:
    msg = json.loads(line)
    method, mid, p = msg.get("method"), msg.get("id"), msg.get("params", {})
    if method == "initialize":
        assert p["protocolVersion"] == 1 and "clientCapabilities" in p, p
        caps = dict(loadSession=True, promptCapabilities=dict(image=True),
                    sessionCapabilities=dict(resume={}, close={}, list={}))
        send(dict(id=mid, result=dict(protocolVersion=1, agentCapabilities=caps,
                                      agentInfo=dict(name="v1-peer", version="1"),
                                      elicitation=p["clientCapabilities"].get("elicitation"))))
    elif method == "session/new":
        send(dict(id=mid, result=dict(sessionId="s1", modes=dict(currentModeId="d", availableModes=[]))))
    elif method == "session/prompt":
        count += 1
        assert "idempotencyKey" not in p, p
        sid, text = p["sessionId"], p["prompt"][0]["text"]
        if text == "fail":
            send(dict(id=mid, error=dict(code=-32000, message="Authentication required")))
            continue
        if text == "ask":
            send(dict(id="ask-1", method="elicitation/create",
                      params=dict(sessionId=sid, mode="form", message="Seat?",
                                  requestedSchema=dict(type="object", properties=dict(seat=dict(type="string"))))))
            answer = json.loads(next(lines))
            assert answer["id"] == "ask-1", answer
            say(sid, "seat=%s#%d" % (answer["result"]["content"]["seat"], count))
        elif text == "slow":
            say(sid, "working#%d" % count)
            note = json.loads(next(lines))
            assert note["method"] == "session/cancel", note
            send(dict(id=mid, result=dict(stopReason="cancelled")))
            continue
        else:
            say(sid, "%s#%d" % (text, count))
        send(dict(id=mid, result=dict(stopReason="end_turn")))
    elif mid is not None:
        send(dict(id=mid, result={}))
"#;

struct Peer {
    stdin: ChildStdin,
    lines: Lines<BufReader<ChildStdout>>,
    seen: Vec<Value>,
}

impl Peer {
    async fn send(&mut self, v: Value) {
        let mut line = v.to_string();
        line.push('\n');
        self.stdin.write_all(line.as_bytes()).await.unwrap();
    }

    /// Read until `done` matches a frame; returns every frame read.
    async fn until(&mut self, done: impl Fn(&Value) -> bool) -> Vec<Value> {
        let mut got = Vec::new();
        loop {
            let line = tokio::time::timeout(Duration::from_secs(10), self.lines.next_line())
                .await
                .unwrap_or_else(|_| panic!("timed out; read so far: {got:#?}"))
                .unwrap()
                .unwrap_or_else(|| panic!("roger closed stdout; read so far: {got:#?}"));
            let v: Value = serde_json::from_str(&line).unwrap();
            self.seen.push(v.clone());
            let stop = done(&v);
            got.push(v);
            if stop {
                return got;
            }
        }
    }

    /// Read through the update that reports foreground work stopped.
    async fn stopped(&mut self) -> Vec<Value> {
        // vocab-allow: ACP state_update wire value
        self.until(|v| v.pointer("/params/update/state") == Some(&json!("idle")))
            .await
    }
}

fn prompt(id: i64, text: &str, key: &str) -> Value {
    json!({"jsonrpc": "2.0", "id": id, "method": "session/prompt", "params": {
        "sessionId": "s1", "idempotencyKey": key, "prompt": [{"type": "text", "text": text}]}})
}

fn kinds(frames: &[Value]) -> Vec<String> {
    frames
        .iter()
        .map(|v| {
            match v
                .pointer("/params/update/sessionUpdate")
                .and_then(Value::as_str)
            {
                Some("state_update") => match v["params"]["update"]["state"].as_str().unwrap() {
                    // vocab-allow: ACP state_update wire value
                    "idle" => "state:stopped".to_owned(),
                    other => format!("state:{other}"),
                },
                Some(kind) => kind.to_owned(),
                None => match v.get("method").and_then(Value::as_str) {
                    Some(m) => format!("req:{m}"),
                    None if v.get("error").is_some() => format!("err:{}", v["id"]),
                    None => format!("ok:{}", v["id"]),
                },
            }
        })
        .collect()
}

fn text_of(frames: &[Value]) -> String {
    frames
        .iter()
        .filter(|v| {
            v.pointer("/params/update/sessionUpdate") == Some(&json!("agent_message_chunk"))
        })
        .map(|v| {
            v["params"]["update"]["content"]["text"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn v2_client_drives_a_v1_agent_through_synthesis() {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("targets.json");
    let catalog = json!({"include_defaults": false, "targets": [{
        "id": "py", "harness_label": "Py", "transport": "local", "acp_version": 1,
        "command": ["python3", "-u", "-c", V1_AGENT]}]});
    std::fs::write(&config, catalog.to_string()).unwrap();

    // The listing offers the synthesized face beside the native v1 key.
    let pinned = tmp.path().join("pinned.json");
    let mut with_models = catalog.clone();
    with_models["targets"][0]["models"] = json!([{"id": "m", "name": "M"}]);
    std::fs::write(&pinned, with_models.to_string()).unwrap();
    let list = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acp", "list", "--json", "--no-probe", "--config"])
        .arg(&pinned)
        .env("ROGER_ACP_CACHE", tmp.path().join("list-cache.json"))
        .output()
        .unwrap();
    assert!(list.status.success(), "{list:?}");
    let listing: Value = serde_json::from_slice(&list.stdout).unwrap();
    let keys: Vec<&str> = listing["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["key"].as_str().unwrap())
        .collect();
    assert_eq!(keys, ["acp1/py/m", "acp2/py/m"]);

    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acp", "open", "--config"])
        .arg(&config)
        .arg("acp2/py/m")
        .env("ROGER_ACP_CACHE", tmp.path().join("cache.json"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut peer = Peer {
        stdin: child.stdin.take().unwrap(),
        lines: BufReader::new(child.stdout.take().unwrap()).lines(),
        seen: Vec::new(),
    };

    // Handshake: v2 in, v2 out, v1 behind.
    peer.send(
        json!({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
        "protocolVersion": 2, "info": {"name": "test", "version": "1"},
        "capabilities": {"elicitation": {"form": {}}}}}),
    )
    .await;
    let init = peer.until(|v| v["id"] == 0).await.pop().unwrap();
    let r = &init["result"];
    assert_eq!(r["protocolVersion"], 2, "{init}");
    assert_eq!(r["info"]["name"], "v1-peer");
    assert_eq!(r["capabilities"]["session"]["prompt"]["image"], json!({}));
    assert_eq!(r["capabilities"]["_meta"]["roger.synthesis"]["from"], 1);

    peer.send(json!({"jsonrpc": "2.0", "id": 1, "method": "session/new",
        "params": {"cwd": "/tmp"}}))
        .await;
    let new = peer.until(|v| v["id"] == 1).await.pop().unwrap();
    assert_eq!(new["result"]["sessionId"], "s1");
    assert!(new["result"].get("modes").is_none(), "{new}");

    // Insertion: echo + running + receipt before output, the stop update after.
    peer.send(prompt(2, "hello", "k1")).await;
    let work = peer.stopped().await;
    assert_eq!(
        kinds(&work),
        [
            "user_message",
            "state:running",
            "ok:2",
            "agent_message_chunk",
            "state:stopped"
        ],
        "{work:#?}"
    );
    let message_id = work[2]["result"]["messageId"].clone();
    assert_eq!(work[0]["params"]["update"]["messageId"], message_id);
    assert!(work[3]["params"]["update"]["messageId"].is_string());
    assert_eq!(work[4]["params"]["update"]["stopReason"], "end_turn");
    assert_eq!(text_of(&work), "hello#1");

    // Retry of an inserted key: same receipt, nothing reaches the agent.
    peer.send(prompt(3, "hello", "k1")).await;
    let retry = peer.until(|v| v["id"] == 3).await;
    assert_eq!(kinds(&retry), ["ok:3"]);
    assert_eq!(retry[0]["result"]["messageId"], message_id);

    // Rejected before insertion: an RPC error, no echo, no state.
    peer.send(prompt(4, "fail", "k2")).await;
    let failed = peer.until(|v| v["id"] == 4).await;
    assert_eq!(kinds(&failed), ["err:4"]);
    assert_eq!(failed[0]["error"]["code"], -32000);

    // Elicitation blocks the work: requires_action, then running again.
    peer.send(prompt(5, "ask", "k3")).await;
    let asked = peer.until(|v| v["method"] == "elicitation/create").await;
    assert_eq!(
        kinds(&asked),
        [
            "user_message",
            "state:running",
            "ok:5",
            "req:elicitation/create"
        ]
    );
    let ask_id = asked[3]["id"].clone();
    let blocked = peer
        .until(|v| v.pointer("/params/update/state") == Some(&json!("requires_action")))
        .await;
    assert_eq!(kinds(&blocked), ["state:requires_action"]);
    peer.send(json!({"jsonrpc": "2.0", "id": ask_id,
        "result": {"action": "accept", "content": {"seat": "aisle"}}}))
        .await;
    let resumed = peer.stopped().await;
    assert_eq!(
        kinds(&resumed),
        ["state:running", "agent_message_chunk", "state:stopped"]
    );
    assert_eq!(
        text_of(&resumed),
        "seat=aisle#3",
        "the retry and the failure didn't reach the agent as extra prompts beyond #2"
    );

    // Cancel: stops with `cancelled`, and the same session keeps working.
    peer.send(prompt(6, "slow", "k4")).await;
    peer.until(|v| {
        v.pointer("/params/update/sessionUpdate") == Some(&json!("agent_message_chunk"))
    })
    .await;
    peer.send(json!({"jsonrpc": "2.0", "method": "session/cancel", "params": {"sessionId": "s1"}}))
        .await;
    let cancelled = peer.stopped().await;
    assert_eq!(
        cancelled.last().unwrap()["params"]["update"]["stopReason"],
        "cancelled"
    );
    peer.send(prompt(7, "again", "k5")).await;
    let again = peer.stopped().await;
    assert_eq!(text_of(&again), "again#5");

    // Keys are never echoed back to the client.
    assert!(
        !peer
            .seen
            .iter()
            .any(|v| v.to_string().contains("idempotencyKey"))
    );
    drop(peer);
    let _ = child.kill().await;
}
