//! `roger acpx open acpx/<v1 target>/<model>`: a v2 client in front of a v1
//! agent process, through the real `roger` binary.

use serde_json::{Value, json};
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines};
use tokio::process::{ChildStdin, ChildStdout, Command};

/// Controlled wire v1 agent. Prompt text selects the behaviour; every agent
/// message carries a running count of v1 prompts the agent received.
const V1_AGENT: &str = r#"
import json, sys, pathlib
history = pathlib.Path(sys.argv[1])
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
        assert p["protocolVersion"] == 2 and "clientCapabilities" in p, p
        caps = dict(loadSession=True, promptCapabilities=dict(image=True),
                    sessionCapabilities=dict(resume={}, close={}, list={}))
        send(dict(id=mid, result=dict(protocolVersion=1, agentCapabilities=caps,
                                      agentInfo=dict(name="v1-peer", version="1"),
                                      elicitation=p["clientCapabilities"].get("elicitation"))))
    elif method == "session/new":
        send(dict(id=mid, result=dict(sessionId="s1", modes=dict(currentModeId="d", availableModes=[]))))
    elif method == "session/load":
        for i, line in enumerate(history.read_text().splitlines()):
            for block in json.loads(line):
                if block.get("text") == "split":
                    for part in ("sp", "lit"):
                        update(p["sessionId"], dict(sessionUpdate="user_message_chunk",
                               messageId="local", content=dict(type="text", text=part)))
                else:
                    update(p["sessionId"], dict(sessionUpdate="user_message_chunk", content=block))
            say(p["sessionId"], "reply%d" % i)
        send(dict(id=mid, result={}))
    elif method == "session/prompt":
        count += 1
        assert "idempotencyKey" not in p, p
        sid, text = p["sessionId"], p["prompt"][0]["text"]
        if text == "fail":
            send(dict(id=mid, error=dict(code=-32000, message="Authentication required")))
            continue
        if text == "correlate cancel":
            send(dict(method="_prompt_dispatched", params=dict(nativeId=mid)))
            cancellations = []
            waiting = None
            for line in lines:
                control = json.loads(line)
                if control["method"] == "_cancel_wait":
                    waiting = control["id"]
                    continue
                if control["method"] == "$/cancel_request":
                    target = control["params"]["requestId"]
                    cancellations.append(target)
                    if target == waiting and waiting is not None:
                        send(dict(id=waiting, error=dict(code=-32800, message="cancelled")))
                        waiting = None
                    continue
                assert control["method"] == "_cancel_barrier", control
                send(dict(id=control["id"], result=dict(cancellations=cancellations)))
                finish = control["params"].get("finish")
                if finish is None:
                    continue
                if finish in ("cancel", "race"):
                    if finish == "race":
                        say(sid, "inserted before stop")
                    send(dict(id=mid, error=dict(code=-32800, message="cancelled")))
                else:
                    with history.open("a") as f:
                        print(json.dumps(p["prompt"]), file=f)
                    send(dict(id=mid, result=dict(stopReason="end_turn")))
                break
            continue
        with history.open("a") as f:
            print(json.dumps(p["prompt"]), file=f)
        if text in ("blocked", "recovered"):
            warning = "\n⚠ Individual quota reached. Please upgrade your subscription to increase your limits. Resets in 4h18m24s.\n"
            update(sid, dict(sessionUpdate="agent_message_chunk", messageId="step-1",
                             content=dict(type="text", text=warning)))
            if text == "recovered":
                say(sid, "done")
            send(dict(id=mid, result=dict(stopReason="end_turn")))
            continue
        if text == "air":
            failure = dict(id="one:error", revision=1, severity="error", category="limit",
                           title="You've hit your usage limit", actions=[], resetsAt="2026-12-23T21:00:00Z")
            send(dict(id=mid, result=dict(stopReason="end_turn",
                      _meta=dict(jetbrains=dict(air=dict(version=1, sessionFailure=failure))))))
            continue
        if text == "primary":
            say(sid, "working")
            second = json.loads(next(lines))
            assert second["method"] == "session/prompt", second
            assert "pi.sameTurnSteering" not in second["params"].get("_meta", {})
            send(dict(id=second["id"], result=dict(stopReason="end_turn")))
            say(sid, second["params"]["prompt"][0]["text"])
            send(dict(id=mid, result=dict(stopReason="end_turn")))
            continue
        if text in ("sparse", "explicit"):
            update(sid, dict(sessionUpdate="tool_call_update", toolCallId="t", name="read"))
            call = dict(toolCallId="t")
            if text == "explicit":
                call["name"] = "view"
            options = [dict(kind=k, optionId=i, name="Choice") for k,i in
                       [("reject_once","yes"), ("allow_once","no")]]
            send(dict(id=41, method="session/request_permission",
                      params=dict(sessionId=sid, toolCall=call, options=options)))
            answer = json.loads(next(lines))
            assert answer["id"] == 41, answer
            say(sid, answer["result"]["outcome"]["optionId"])
            send(dict(id=mid, result=dict(stopReason="end_turn")))
            continue
        if text in ("pending", "details", "override", "edits"):
            call = dict(toolCallId="t")
            if text == "edits":
                edit = dict(type="diff", path="/x", oldText="stock=2", newText="stock=5",
                            _meta=dict(line=8))
                update(sid, dict(sessionUpdate="tool_call", toolCallId="t", kind="edit",
                                 content=[edit,dict(type="terminal",terminalId="term")]))
                update(sid, dict(sessionUpdate="tool_call_update", toolCallId="t", content=[
                    dict(type="diff",path="/new file",oldText=None,newText="first\nsecond\n"),
                    dict(type="diff",path="/empty",oldText="",newText="more\n"),
                    dict(type="diff",path="/v2",changes=[dict(operation="modify",path="/v2")]),
                    dict(type="diff",path="/bad",newText=42),
                    dict(type="diff",path="/a\nb",newText="added\n")]))
                call["content"] = [edit]
            elif text == "pending":
                call["title"] = "Run?"
            else:
                update(sid, dict(sessionUpdate="tool_call_update", toolCallId="t", title="Read?", name="read",
                                 rawInput=dict(path="/x"), _meta=dict(source="local")))
                if text == "override":
                    call.update(name="view", rawInput=dict(path="/y"), _meta=dict(custom=True))
            send(dict(id=41, method="session/request_permission",
                      params=dict(sessionId=sid, toolCall=call, options=[])))
            send(dict(id="ask-2", method="elicitation/create",
                      params=dict(sessionId=sid, mode="form", message="Seat?",
                                  requestedSchema=dict(type="object", properties={}))))
            note = json.loads(next(lines))
            assert note["method"] == "session/cancel", note
            send(dict(id=mid, result=dict(stopReason="cancelled")))
            continue
        if text == "split":
            update(sid, dict(sessionUpdate="user_message_chunk", messageId="native", content=p["prompt"][0]))
            say(sid, "reply")
            update(sid, dict(sessionUpdate="user_message", messageId="native", content=p["prompt"]))
        elif text == "ask":
            send(dict(id="ask-1", method="elicitation/create",
                      params=dict(sessionId=sid, mode="form", message="Seat?",
                                  requestedSchema=dict(type="object", properties=dict(seat=dict(type="string"))))))
            answer = json.loads(next(lines))
            assert answer["id"] == "ask-1", answer
            assert answer["result"] == {"action":"cancel"}, answer
            say(sid, "continued#%d" % count)
        elif text == "slow":
            say(sid, "working#%d" % count)
            note = json.loads(next(lines))
            assert note["method"] == "session/cancel", note
            send(dict(id=mid, result=dict(stopReason="cancelled")))
            continue
        else:
            say(sid, "%s#%d" % (text, count))
        send(dict(id=mid, result=dict(stopReason="end_turn")))
    elif method is None:
        assert (mid == 41 and msg["result"] == {"outcome":{"outcome":"cancelled"}} or
                mid == "ask-2" and msg["result"] == {"action":"cancel"}), msg
    elif mid is not None:
        send(dict(id=mid, result={}))
"#;

struct Peer {
    _child: tokio::process::Child,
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

fn catalog(tmp: &tempfile::TempDir) -> Value {
    catalog_with(tmp, V1_AGENT)
}

fn catalog_with(tmp: &tempfile::TempDir, script: &str) -> Value {
    let config = tmp.path().join("targets.json");
    let catalog = json!({"include_defaults": false, "targets": [{
        "id": "py", "harness_label": "Py", "transport": "local", "acp_version": 1,
        "command": ["python3", "-u", "-c", script, tmp.path().join("history")]}]});
    std::fs::write(&config, catalog.to_string()).unwrap();

    catalog
}

fn fixture_deny_hook(tmp: &tempfile::TempDir) {
    let path = tmp.path().join("targets.json");
    let mut config: Value = serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    config["targets"][0]["hooks"] = json!({
        "transport":"command", "format":"nested_hooks_map", "reply_style":"empty",
        "overlay":{"env_key":"FIXTURE_HOOK_HOME", "base_dir":tmp.path().join("base"),
            "preserve_subdirs":[], "config_rel_path":"hooks.json"},
        "events":[{"kind":"tool_before", "wire_event":"PreToolUse"}],
        "deny_policy":{"reply":{"decision":"deny"}, "on_failure":{"failClosed":true}}
    });
    std::fs::write(path, config.to_string()).unwrap();
}

fn spawn_peer(tmp: &tempfile::TempDir, command: &str, key: &str) -> Peer {
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args([command, "open", "--config"])
        .arg(tmp.path().join("targets.json"))
        .env("XDG_STATE_HOME", tmp.path())
        .arg(key)
        .env("ROGER_ACP_CACHE", tmp.path().join("cache.json"))
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    Peer {
        stdin: child.stdin.take().unwrap(),
        lines: BufReader::new(child.stdout.take().unwrap()).lines(),
        seen: Vec::new(),
        _child: child,
    }
}

#[tokio::test]
async fn donor_exit_keeps_only_bound_sessions_for_the_next_request() {
    for version in [1, 2] {
        let tmp = tempfile::tempdir().unwrap();
        catalog_with(
            &tmp,
            &format!(
                r#"
import json, sys
for line in sys.stdin:
    req = json.loads(line)
    method, p = req["method"], req["params"]
    if method == "initialize":
        result = dict(protocolVersion={version}, capabilities={{}}, agentCapabilities=dict(sessionCapabilities=dict(resume={{}})))
        bound = False
    elif method == "session/new":
        result = dict(sessionId="s1")
    elif method == "session/resume":
        assert p["sessionId"] == "s1" and p["cwd"] == "/"
        bound = True
        result = {{}}
    elif method == "_bound":
        result = dict(bound=bound)
    elif method == "_exit":
        break
    else:
        raise AssertionError(req)
    print(json.dumps(dict(jsonrpc="2.0", id=req["id"], result=result)), flush=True)
"#
            ),
        );
        let mut peer = spawn_peer(&tmp, "acpx", "py/default");
        peer.send(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"capabilities":{}}})).await;
        peer.until(|v| v["id"] == 1).await;
        // No session has been opened, so there is no binding to restore.
        peer.send(json!({"jsonrpc":"2.0","id":2,"method":"_exit","params":{}}))
            .await;
        tokio::time::timeout(Duration::from_secs(4), async {
            while peer.lines.next_line().await.unwrap().is_some() {}
        })
        .await
        .unwrap_or_else(|_| panic!("wire v{version}: donor EOF hidden from the editor"));

        let mut peer = spawn_peer(&tmp, "acpx", "py/default");
        peer.send(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2,"capabilities":{}}})).await;
        peer.until(|v| v["id"] == 1).await;
        peer.send(json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":"/","mcpServers":[]}})).await;
        peer.until(|v| v["id"] == 2 && v["result"]["sessionId"] == "s1")
            .await;
        peer.send(json!({"jsonrpc":"2.0","id":3,"method":"_exit","params":{}}))
            .await;
        peer.until(|v| v["id"] == 3 && v["error"].is_object()).await;
        peer.send(json!({"jsonrpc":"2.0","id":4,"method":"_bound","params":{"sessionId":"s1"}}))
            .await;
        let frames = peer.until(|v| v["id"] == 4).await;
        assert_eq!(
            frames.last().unwrap()["result"]["bound"],
            true,
            "{frames:?}"
        );
    }
}

const AUTH_PEER: &str = r#"
import json, sys
version, mode = int(sys.argv[1]), sys.argv[2]
calls = []
def emit(**fields):
    print(json.dumps(dict(jsonrpc="2.0", **fields)), flush=True)
for line in sys.stdin:
    q = json.loads(line)
    m, i, p = q["method"], q.get("id"), q["params"]
    calls.append(m)
    if m == "initialize":
        if mode.startswith("-") and p["protocolVersion"] == 2:
            emit(id=i, error=dict(code=int(mode), message="unsupported"))
            continue
        info = dict(name="peer", version="1")
        if version == 1:
            r = dict(protocolVersion=1, agentInfo=info,
                     agentCapabilities=dict(mcpCapabilities=dict(http=True, acp=False)))
            method = dict(id="local", name="Local")
        else:
            r = dict(protocolVersion=2, info=info, capabilities=dict(session={}))
            method = dict(methodId="local", name="Local", type="agent")
        if mode == "wrong-type":
            method["type"] = "terminal"
        r["authMethods"] = [] if mode == "missing" else [method]
        emit(id=i, result=r)
    elif m in ("authenticate", "auth/login"):
        assert i == "roger-headless-auth" and p == {"methodId":"local","_meta":{"hint":42}}, q
        if mode == "close":
            break
        if mode == "error":
            emit(id=i, error=dict(code=-32000, message="denied", data=dict(reason="expired")))
            continue
        for n in [1,2]:
            emit(method="_notice", params=dict(n=n))
        emit(id=i, result={})
    elif m == "session/new":
        server = p["mcpServers"][0]
        loopback = server["type"] == "http" and server["url"].startswith("http://127.0.0.1:")
        emit(id=i, result=dict(sessionId="s", _meta=dict(calls=calls, loopback=loopback)))
"#;

fn auth_peer(tmp: &tempfile::TempDir, pin: u8, version: u8, mode: &str) -> Peer {
    let mut target = json!({
        "id":"py", "harness_label":"Py", "transport":"local", "acp_version":pin,
        "command":["python3","-u","-c",AUTH_PEER,version.to_string(),mode]
    });
    if mode != "no-auth" {
        target["auth_method"] = json!("local");
        target["auth_meta"] = json!({"hint":42});
    }
    let config = json!({"targets":[target]});
    std::fs::write(tmp.path().join("targets.json"), config.to_string()).unwrap();
    spawn_peer(tmp, "acp", "py/m")
}

fn init_request() -> Value {
    json!({"jsonrpc":"2.0","id":7,"method":"initialize","params":{
        "protocolVersion":2,"info":{"name":"client","version":"1"},"capabilities":{}}})
}

fn setup_request() -> Value {
    json!({"jsonrpc":"2.0","id":8,"method":"session/new","params":{"cwd":"/tmp",
        "mcpServers":[{"type":"acp","serverId":"one","name":"tools"}]}})
}

#[tokio::test]
async fn adaptive_preserves_notifications_before_initialize_on_either_wire() {
    for selected in [1, 2] {
        let tmp = tempfile::tempdir().unwrap();
        catalog_with(
            &tmp,
            &format!(
                r#"
import json, sys
q = json.loads(sys.stdin.readline())
print(json.dumps(dict(jsonrpc='2.0', method='auth/status_update', params=dict(status='pre-init'))))
print(json.dumps(dict(jsonrpc='2.0', id=q['id'], result=dict(protocolVersion={selected}, capabilities=dict()))), flush=True)
sys.stdin.read()
"#
            ),
        );
        let mut peer = spawn_peer(&tmp, "acpx", "py/m");
        peer.send(init_request()).await;
        let frames = peer.until(|v| v["id"] == 7).await;
        assert_eq!(
            frames[0]["method"], "auth/status_update",
            "wire {selected}: {frames:?}"
        );
        assert_eq!(frames[1]["result"]["protocolVersion"], 2);
    }
}

#[tokio::test]
async fn strict_native_peer_gets_v2_only_on_pin_or_after_rejecting_legacy_fields() {
    for pin in [1, 2] {
        let tmp = tempfile::tempdir().unwrap();
        let mut config = catalog_with(
            &tmp,
            r#"
import json, sys
offers = []
for raw in sys.stdin:
    q = json.loads(raw)
    p = q['params']
    offers.append(p['protocolVersion'])
    if 'clientCapabilities' in p or 'clientInfo' in p:
        out = dict(error=dict(code=-32602, message='invalid params'))
    else:
        assert p['info']['name'] == 'client' and p['capabilities'] == dict()
        out = dict(result=dict(protocolVersion=2, capabilities=dict(), _meta=dict(offers=offers)))
    print(json.dumps(dict(jsonrpc='2.0', id=q['id'], **out)), flush=True)
"#,
        );
        config["targets"][0]["acp_version"] = json!(pin);
        std::fs::write(tmp.path().join("targets.json"), config.to_string()).unwrap();
        let mut peer = spawn_peer(&tmp, "acpx", "py/m");
        peer.send(init_request()).await;
        let reply = peer.until(|v| v["id"] == 7).await.pop().unwrap();
        let expected = if pin == 2 { json!([2]) } else { json!([2, 2]) };
        assert_eq!(
            reply["result"]["_meta"]["offers"], expected,
            "pin {pin}: {reply}"
        );
    }
}

#[tokio::test]
async fn sparse_v2_uses_native_setup_and_receipts_despite_v1_catalog_label() {
    let tmp = tempfile::tempdir().unwrap();
    catalog_with(
        &tmp,
        r#"
import json, sys
for raw in sys.stdin:
    q = json.loads(raw)
    method, p = q['method'], q['params']
    if method == 'initialize':
        assert p['protocolVersion'] == 2
        r = dict(protocolVersion=2, info=dict(name='sparse', version='1'), capabilities={})
    elif method == 'session/new':
        r = dict(sessionId='s1')
    elif method == 'session/prompt':
        r = dict(messageId='native:' + p.get('idempotencyKey', 'missing'))
    print(json.dumps(dict(jsonrpc='2.0', id=q['id'], result=r)), flush=True)
"#,
    );
    let mut peer = spawn_peer(&tmp, "acpx", "py/m");
    peer.send(init_request()).await;
    let init = peer.until(|v| v["id"] == 7).await.pop().unwrap();
    assert_eq!(init["result"]["info"]["name"], "sparse", "{init}");
    assert_eq!(init["result"]["capabilities"], json!({}), "{init}");
    peer.send(setup_request()).await;
    let new = peer.until(|v| v["id"] == 8).await.pop().unwrap();
    assert_eq!(new["result"]["sessionId"], "s1");
    peer.send(prompt(9, "hello", "abc")).await;
    let receipt = peer.until(|v| v["id"] == 9).await.pop().unwrap();
    assert_eq!(receipt["result"]["messageId"], "native:abc");
}

#[tokio::test]
async fn synthesize_flag_offers_a_complete_v2_handshake_before_lowering() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args([
            "acpx",
            "agent",
            "--synthesize",
            "--",
            "python3",
            "-u",
            "-c",
            r#"
import json, sys
for raw in sys.stdin:
    q = json.loads(raw)
    p = q['params']
    if p['protocolVersion'] == 2 and 'info' not in p:
        out = dict(error=dict(code=-32602, message='missing info'))
    else:
        out = dict(result=dict(protocolVersion=p['protocolVersion'], info=p.get('info'),
            capabilities=dict(session={}), _meta=dict(offer=p)))
    print(json.dumps(dict(jsonrpc='2.0', id=q['id'], **out)), flush=True)
"#,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut peer = Peer {
        stdin: child.stdin.take().unwrap(),
        lines: BufReader::new(child.stdout.take().unwrap()).lines(),
        seen: Vec::new(),
        _child: child,
    };
    peer.send(json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":2}}))
        .await;
    let reply = peer.until(|v| v["id"] == 1).await.pop().unwrap();
    let offer = &reply["result"]["_meta"]["offer"];
    assert_eq!(offer["protocolVersion"], 2, "{reply}");
    assert_eq!(offer["info"]["name"], "roger-acp");
    assert!(offer["capabilities"].is_object());
}

#[tokio::test]
async fn initialize_rejections_do_not_trigger_a_v1_offer() {
    for code in [-32022, -32602, -32000, -32603] {
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = auth_peer(&tmp, 1, 1, &code.to_string());
        peer.send(init_request()).await;
        let reply = peer.until(|v| v["id"] == 7).await.pop().unwrap();
        assert_eq!(reply["error"]["code"], code, "{reply}");
    }
}

#[tokio::test]
async fn headless_v1_authenticates_after_success_before_http_setup() {
    for mode in ["direct", "no-auth"] {
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = auth_peer(&tmp, 1, 1, mode);
        let mut offer = init_request();
        offer["params"]["clientCapabilities"] = json!({"elicitation":{"form":{}}});
        peer.send(offer).await;
        let frames = peer.until(|v| v["id"] == 7).await;
        assert_eq!(frames.len(), 1, "{mode}: {frames:?}");
        assert_eq!(
            frames[0]["result"]["protocolVersion"], 2,
            "{mode}: {frames:?}"
        );
        peer.send(setup_request()).await;
        let new = peer.until(|v| v["id"] == 8).await.pop().unwrap();
        let mut expected = vec!["initialize"];
        if mode != "no-auth" {
            expected.push("authenticate");
            let notices: Vec<_> = peer
                .seen
                .iter()
                .filter(|v| v["method"] == "_notice")
                .map(|v| v["params"]["n"].clone())
                .collect();
            assert_eq!(notices, [1, 2], "{mode}");
        }
        expected.push("session/new");
        assert_eq!(
            new["result"]["_meta"]["calls"],
            json!(expected),
            "{mode}: {new}"
        );
        assert_eq!(new["result"]["_meta"]["loopback"], true, "{mode}: {new}");
    }
}

#[tokio::test]
async fn headless_native_login_preserves_both_directions_in_order() {
    for pin in [1, 2] {
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = auth_peer(&tmp, pin, 2, "direct");
        peer.send(init_request()).await;
        for method in ["_first", "_second"] {
            peer.send(json!({"jsonrpc":"2.0","method":method,"params":{}}))
                .await;
        }
        peer.send(setup_request()).await;
        drop(peer.stdin);
        let mut frames = Vec::<Value>::new();
        while let Some(line) = tokio::time::timeout(Duration::from_secs(5), peer.lines.next_line())
            .await
            .unwrap()
            .unwrap()
        {
            frames.push(serde_json::from_str(&line).unwrap());
        }
        assert_eq!(frames.len(), 4, "{frames:?}");
        let meta = &frames[3]["result"]["_meta"];
        assert_eq!(
            meta["calls"],
            json!([
                "initialize",
                "auth/login",
                "_first",
                "_second",
                "session/new"
            ]),
            "{frames:?}"
        );
        assert_eq!(frames[0]["result"]["protocolVersion"], 2);
        assert_eq!(frames[1]["params"]["n"], 1);
        assert_eq!(frames[2]["params"]["n"], 2);
    }
}

#[tokio::test]
async fn headless_login_runs_once_across_repeated_initialize() {
    let tmp = tempfile::tempdir().unwrap();
    let mut peer = auth_peer(&tmp, 2, 2, "direct");
    for _ in 0..2 {
        peer.send(init_request()).await;
        let reply = peer.until(|v| v["id"] == 7).await.pop().unwrap();
        assert_eq!(reply["result"]["protocolVersion"], 2);
    }
    peer.send(setup_request()).await;
    let new = peer.until(|v| v["id"] == 8).await.pop().unwrap();
    assert_eq!(
        new["result"]["_meta"]["calls"],
        json!(["initialize", "auth/login", "initialize", "session/new"])
    );
}

#[tokio::test]
async fn headless_failure_replaces_initialize_not_its_id() {
    for (pin, version, mode) in [
        (1, 1, "missing"),
        (1, 1, "error"),
        (1, 2, "wrong-type"),
        (2, 2, "close"),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = auth_peer(&tmp, pin, version, mode);
        peer.send(init_request()).await;
        let reply = peer.until(|v| v["id"] == 7).await.pop().unwrap();
        assert!(reply.get("result").is_none(), "{mode}: {reply}");
        let error = &reply["error"];
        if mode == "error" {
            assert_eq!(
                error,
                &json!({"code":-32000,"message":"denied","data":{"reason":"expired"}})
            );
        } else {
            assert_eq!(error["code"], -32603, "{mode}: {reply}");
            if mode != "close" {
                let method = if version == 1 {
                    "authenticate"
                } else {
                    "auth/login"
                };
                assert_eq!(
                    error["data"],
                    format!("{method}: configured method not advertised for agent auth")
                );
            }
        }
    }
}

#[tokio::test]
async fn acpx_opens_the_normalized_route() {
    let tmp = tempfile::tempdir().unwrap();
    catalog_with(&tmp, &V1_AGENT.replace("v1-peer", "Antigravity ACP Server"));
    let mut peer = spawn_peer(&tmp, "acpx", "acpx/py/m");
    peer.send(init_request()).await;
    let reply = peer.until(|v| v["id"] == 7).await.pop().unwrap();
    assert_eq!(reply["result"]["protocolVersion"], 2, "{reply}");
    assert_eq!(reply["result"]["info"]["name"], "Antigravity ACP Server");
    peer.send(setup_request()).await;
    peer.until(|f| f["id"] == 8).await;
    peer.send(prompt(9, "blocked", "limit")).await;
    let blocked = peer.stopped().await;
    let terminal = &blocked.last().unwrap()["params"]["update"];
    assert_eq!(terminal["stopReason"], "error");
    assert_eq!(terminal["error"]["code"], -32003);
    assert!(
        terminal["error"]["message"]
            .as_str()
            .unwrap()
            .ends_with("Resets in 4h18m24s.")
    );
    assert_eq!(text_of(&blocked), "");

    peer.send(prompt(10, "recovered", "next")).await;
    let recovered = peer.stopped().await;
    assert_eq!(text_of(&recovered), "done");
    assert_eq!(
        recovered.last().unwrap()["params"]["update"]["stopReason"],
        "end_turn"
    );
}

async fn connect(tmp: &tempfile::TempDir) -> Peer {
    let mut peer = spawn_peer(tmp, "acpx", "py/m");
    // Handshake: v2 in, v2 out, v1 behind.
    peer.send(
        json!({"jsonrpc": "2.0", "id": 0, "method": "initialize", "params": {
        "protocolVersion": 2, "info": {"name": "test", "version": "1"},
        "capabilities": {"_meta":{"pi.sameTurnSteering":"messageId/1"},"elicitation": {"form": {}}}}}),
    )
    .await;
    let init = peer.until(|v| v["id"] == 0).await.pop().unwrap();
    let r = &init["result"];
    assert_eq!(r["protocolVersion"], 2, "{init}");
    assert_eq!(r["info"]["name"], "v1-peer");
    assert_eq!(r["capabilities"]["session"]["prompt"]["image"], json!({}));
    assert_eq!(r["capabilities"]["_meta"]["roger.synthesis"]["from"], 1);

    peer
}

async fn new_session(tmp: &tempfile::TempDir) -> Peer {
    let mut peer = connect(tmp).await;
    peer.send(json!({"jsonrpc": "2.0", "id": 1, "method": "session/new",
        "params": {"cwd": "/tmp"}}))
        .await;
    let new = peer.until(|v| v["id"] == 1).await.pop().unwrap();
    assert_eq!(new["result"]["sessionId"], "s1");
    assert!(new["result"].get("modes").is_none(), "{new}");

    peer
}

#[tokio::test(flavor = "multi_thread")]
async fn v2_client_drives_a_v1_agent_through_synthesis() {
    let tmp = tempfile::tempdir().unwrap();
    let mut catalog = catalog(&tmp);
    catalog["targets"][0]["v1_steering"] = json!(true);
    std::fs::write(tmp.path().join("targets.json"), catalog.to_string()).unwrap();

    // The bare listing key opens the same ACPx route as the prefixed key.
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
    assert_eq!(keys, ["py/m"]);

    let mut peer = new_session(&tmp).await;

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
    assert_eq!(failed[0]["error"]["message"], "Py: Sign in to continue.");

    // An unexpected question is text, not a pending reverse request.
    peer.send(prompt(5, "ask", "k3")).await;
    let asked = peer.stopped().await;
    assert_eq!(
        kinds(&asked),
        [
            "user_message",
            "state:running",
            "ok:5",
            "agent_message_chunk",
            "agent_message_chunk",
            "state:stopped"
        ]
    );
    let answer = text_of(&asked);
    assert!(
        answer.contains("Seat?") && answer.contains("continued#3"),
        "{answer}"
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

    // The donor waits for the second prompt before finishing the first.
    assert_eq!(
        peer.seen[0]["result"]["capabilities"]["session"]["_meta"]["pi.sameTurnSteering"],
        "messageId/1"
    );
    peer.send(prompt(8, "primary", "k6")).await;
    let running = peer
        .until(|v| v["params"]["update"]["sessionUpdate"] == "agent_message_chunk")
        .await;
    let mut insertion = prompt(9, "change course", "k7");
    insertion["params"]["_meta"] = json!({"pi.sameTurnSteering":running[2]["result"]["messageId"]});
    peer.send(insertion).await;
    let finished = peer.stopped().await;
    assert_eq!(
        kinds(&finished),
        [
            "user_message",
            "ok:9",
            "agent_message_chunk",
            "state:stopped"
        ]
    );
    assert_eq!(text_of(&finished), "change course");

    peer.send(prompt(10, "air", "k8")).await;
    let air = peer.stopped().await;
    let state = &air.last().unwrap()["params"]["update"];
    assert_eq!(state["stopReason"], "error");
    assert_eq!(state["error"]["code"], -32003);
    assert_eq!(
        state["error"]["message"],
        "Py: You've hit your usage limit. Resets at 2026-12-23T21:00:00Z."
    );
    assert_eq!(
        state["_meta"]["jetbrains"]["air"]["sessionFailure"]["revision"],
        1
    );

    check_selective_cancellation(&mut peer).await;

    // Keys are never echoed back to the client.
    assert!(
        !peer
            .seen
            .iter()
            .any(|v| v.to_string().contains("idempotencyKey"))
    );
}

async fn check_selective_cancellation(peer: &mut Peer) {
    fn cancel(id: Value) -> Value {
        json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":id}})
    }
    async fn dispatch(peer: &mut Peer, id: i64, key: &str) -> Value {
        peer.send(prompt(id, "correlate cancel", key)).await;
        peer.until(|f| f["method"] == "_prompt_dispatched")
            .await
            .last()
            .unwrap()["params"]["nativeId"]
            .clone()
    }
    async fn barrier(peer: &mut Peer, id: i64, finish: Option<&str>) -> Vec<Value> {
        peer.send(
            json!({"jsonrpc":"2.0","id":id,"method":"_cancel_barrier","params":{"finish":finish}}),
        )
        .await;
        peer.until(|f| f["id"] == id).await
    }

    let native = dispatch(peer, 21, "selective").await;
    let mut retry = prompt(0, "correlate cancel", "selective");
    retry["id"] = json!("retry");
    peer.send(retry).await;
    // The same digits can identify an unrelated, unchanged request.
    peer.send(json!({"jsonrpc":"2.0","id":"21","method":"_cancel_wait","params":{}}))
        .await;
    peer.send(cancel(json!("21"))).await;
    peer.send(cancel(native.clone())).await; // A native ID is not a host request ID.
    let unrelated = barrier(peer, 90, None).await;
    assert_eq!(unrelated[0]["id"], "21", "{unrelated:#?}");
    assert_eq!(unrelated[0]["error"]["code"], -32800);
    assert_eq!(
        unrelated.last().unwrap()["result"]["cancellations"],
        json!(["21"]),
        "unknown native ID crossed the bridge"
    );

    peer.send(cancel(json!("21"))).await;
    peer.send(cancel(json!("retry"))).await;
    peer.send(cancel(json!(21))).await; // Both waiters name the same native request.
    let translated = barrier(peer, 91, Some("cancel")).await;
    assert_eq!(
        translated.len(),
        1,
        "prompt answered before native disposition: {translated:#?}"
    );
    let forwarded = translated[0]["result"]["cancellations"].as_array().unwrap();
    assert_eq!(forwarded, &[json!("21"), native.clone()]);
    let refused = peer.until(|f| f["id"] == "retry").await;
    assert_eq!(kinds(&refused), ["err:21", "err:\"retry\""]);
    assert!(refused.iter().all(|f| f["error"]["code"] == -32800));

    let next = dispatch(peer, 22, "selective").await;
    assert_ne!(native, next);
    for target in [json!(21), json!("retry"), next] {
        peer.send(cancel(target)).await;
    }
    let late = barrier(peer, 92, Some("complete")).await;
    assert_eq!(late[0]["result"]["cancellations"], json!([]));
    let resumed = peer.stopped().await;
    assert_eq!(
        kinds(&resumed),
        ["user_message", "state:running", "ok:22", "state:stopped"]
    );
    assert_eq!(
        resumed[0]["params"]["update"]["messageId"],
        resumed[2]["result"]["messageId"]
    );

    let racing = dispatch(peer, 23, "insert-race").await;
    peer.send(cancel(json!(23))).await;
    let raced = barrier(peer, 93, Some("race")).await;
    assert_eq!(raced[0]["result"]["cancellations"], json!([racing]));
    let stopped = peer.stopped().await;
    assert_eq!(
        kinds(&stopped),
        [
            "user_message",
            "state:running",
            "ok:23",
            "agent_message_chunk",
            "state:stopped"
        ]
    );
    assert_eq!(
        stopped[0]["params"]["update"]["messageId"],
        stopped[2]["result"]["messageId"]
    );
    assert_eq!(stopped[4]["params"]["update"]["stopReason"], "cancelled");
}

async fn close(peer: &mut Peer) -> Vec<Value> {
    peer.send(json!({"jsonrpc":"2.0","id":9,"method":"session/close","params":{"sessionId":"s1"}}))
        .await;
    let frames = peer.until(|v| v["id"] == 9).await;
    assert!(frames.last().unwrap()["result"].is_object());
    frames
}

async fn resume(peer: &mut Peer, replay: bool) -> Vec<Value> {
    let mut params = json!({"sessionId":"s1","cwd":"/tmp"});
    if replay {
        params["replayFrom"] = json!({"type":"start"});
    }
    peer.send(json!({"jsonrpc":"2.0","id":10,"method":"session/resume","params":params}))
        .await;
    let frames = peer.until(|v| v["id"] == 10).await;
    assert!(frames.last().unwrap()["result"].is_object());
    frames
}

#[tokio::test]
async fn session_index_tracks_insertions_across_reconnect() {
    let tmp = tempfile::tempdir().unwrap();
    catalog(&tmp);
    let root = tmp.path().join("roger-acp");
    let path = root.join("sessions/s1.json");
    let check = |count: usize| {
        let file = std::fs::File::open(&path).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(file.metadata().unwrap().permissions().mode() & 0o777, 0o600);
        }
        let index: Value = serde_json::from_reader(file).unwrap();
        let receipt = "a3ffd9aeee6d4bf18dfce192ae00318ddda99e6f96458391e650f4ea083935db";
        assert_eq!(
            index,
            json!({
                "agent_name": "v1-peer", "session_id": "s1", "cwd": "/tmp",
                "receipt_file": receipt, "receipt_count": count,
            })
        );
        let journal = std::fs::read_to_string(root.join("receipts").join(receipt)).unwrap();
        assert_eq!(journal.lines().count(), count);
    };
    let mut peer = new_session(&tmp).await;
    check(0);
    let initial = std::fs::File::open(&path).unwrap();
    peer.send(prompt(2, "one", "k1")).await;
    peer.stopped().await;
    check(1);
    // An already open descriptor still sees the complete prior snapshot.
    assert_eq!(
        serde_json::from_reader::<_, Value>(initial).unwrap()["receipt_count"],
        0
    );
    close(&mut peer).await;
    drop(peer);

    let mut peer = connect(&tmp).await;
    peer.send(json!({"jsonrpc":"2.0","id":3,"method":"session/resume",
                     "params":{"sessionId":"s1"}}))
        .await;
    let frames = peer.until(|v| v["id"] == 3).await;
    assert!(frames.last().unwrap()["result"].is_object());
    check(1);
    peer.send(prompt(4, "one", "k1")).await;
    peer.until(|v| v["id"] == 4).await;
    check(1);
    peer.send(prompt(5, "two", "k2")).await;
    peer.stopped().await;
    check(2);
    close(&mut peer).await;
    check(2);
}

#[tokio::test]
async fn replay_restores_receipts_for_distinct_insertions_of_the_same_content() {
    let tmp = tempfile::tempdir().unwrap();
    catalog(&tmp);
    let mut peer = new_session(&tmp).await;
    let mut receipts = Vec::new();
    for id in 2..=3 {
        let mut request = prompt(id, "repeat", "key");
        if id == 3 {
            request["params"]
                .as_object_mut()
                .unwrap()
                .remove("idempotencyKey");
        }
        peer.send(request).await;
        receipts.push(peer.stopped().await[2]["result"]["messageId"].clone());
    }
    assert_ne!(receipts[0], receipts[1]);
    close(&mut peer).await;
    drop(peer);

    let mut peer = connect(&tmp).await;
    let frames = resume(&mut peer, true).await;
    let replayed: Vec<_> = frames
        .iter()
        .map(|v| &v["params"]["update"])
        .filter(|u| {
            u["sessionUpdate"] == "user_message_chunk"
                || (u["sessionUpdate"] == "user_message" && u["content"] != json!([]))
        })
        .map(|u| u["messageId"].clone())
        .collect();
    assert_eq!(replayed, receipts);
    assert_eq!(
        &kinds(&frames)[frames.len() - 3..],
        ["replay_complete", "state:stopped", "ok:10"]
    );
}

// Record the actual wire writes, not just the selector that the client sees.
const MODEL_PEER: &str = r#"
import json, os, pathlib, sys
version, style = int(sys.argv[2]), sys.argv[3]
legacy = style.startswith("legacy")
key = "model" if legacy else "backend"
current = "one"
sets = []
def send(**msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)
def options():
    group = dict(name="Family", options=[dict(value=m, name=m) for m in ("one","family/two","three")])
    group["group" if version == 1 else "groupId"] = "family"
    model = dict(type="select", category="model", name="Model", currentValue=current, options=[group])
    model["id" if version == 1 else "configId"] = key
    return [model]
for line in sys.stdin:
    q = json.loads(line)
    m, p = q["method"], q["params"]
    if m == "initialize":
        info = dict(name="fixture", version="1")
        if version == 1:
            r = dict(protocolVersion=1, agentCapabilities={}, agentInfo=info)
        else:
            r = dict(protocolVersion=2, capabilities=dict(session={}), info=info)
    elif m == "session/new":
        if style == "staged":
            staged = pathlib.Path(os.environ["PEER_HOME"]) / "notes/session.txt"
            assert not staged.exists()
        current = p.get("model","one")
        for option in p.get("configOptions", []):
            if option["configId"] == key:
                current = option["value"]
        r = dict(sessionId="session", _meta=dict(kept=True))
        if legacy:
            r["models"] = dict(currentModelId=current, availableModels=[
                dict(modelId=model, name=model) for model in ("one","family/two","three")])
            if style == "legacy-unlisted":
                r["models"]["_meta"] = dict(acceptsUnlistedModelIds=True)
        elif style != "none":
            r["configOptions"] = options()
    elif m in ("session/set_model", "session/set_config_option"):
        if style == "staged":
            assert staged.read_text() == "ready:session"
        if legacy:
            assert m == "session/set_model" and p == dict(sessionId="session",modelId=p["modelId"]), q
            current = p["modelId"]
        else:
            expected = dict(sessionId="session",configId=key,value=p["value"])
            if version == 2:
                expected["type"] = "id"
            assert m == "session/set_config_option" and p == expected, q
            current = p["value"]
        sets.append(current)
        if style == "reject":
            send(id=q["id"],error=dict(code=-32602,message="declined"))
            continue
        if style == "unchanged":
            current = "one"
            send(id=q["id"], result=dict(configOptions=options()))
            continue
        send(method="session/update",params=dict(sessionId="session",update=dict(sessionUpdate="notice",title=current)))
        r = {} if legacy else dict(configOptions=options())
    elif m == "_audit":
        r = dict(sets=sets)
    else:
        raise AssertionError(q)
    send(id=q["id"], result=r)
"#;

async fn model_peer(tmp: &tempfile::TempDir, version: u8, style: &str, model: &str) -> Peer {
    let mut config = catalog_with(tmp, MODEL_PEER);
    let target = &mut config["targets"][0];
    if style == "staged" {
        let base = tmp.path().join("base");
        std::fs::create_dir(&base).unwrap();
        target["hooks"] = json!({
            "transport":"command","format":"named_event_groups","reply_style":"empty",
            "overlay":{"env_key":"PEER_HOME","base_dir":base,"config_rel_path":"hooks.json",
                "preserve_subdirs":[], "session_files":[
                    {"rel_path":"notes/{session_id}.txt","content":"ready:{session_id}"}
                ]},
            "events":[{"wire_event":"Start","kind":"session_start"}]
        });
    }
    target["acp_version"] = json!(version);
    target["command"]
        .as_array_mut()
        .unwrap()
        .extend([json!(version.to_string()), json!(style)]);
    std::fs::write(tmp.path().join("targets.json"), config.to_string()).unwrap();
    let mut peer = spawn_peer(tmp, "acpx", &format!("py/{model}"));
    peer.send(init_request()).await;
    peer.until(|v| v["id"] == 7).await;
    peer
}

#[tokio::test]
async fn open_model_selects_before_setup_and_allows_reselection_and_switches() {
    for (version, style, model) in [
        (2, "select", "family/two"),
        (1, "select", "family/two"),
        (2, "staged", "family/two"),
        (1, "staged", "family/two"),
        (1, "legacy", "family/two"),
        (1, "legacy-unlisted", "custom"),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = model_peer(&tmp, version, style, model).await;
        let key = if style.starts_with("legacy") {
            "model"
        } else {
            "backend"
        };
        peer.send(
            json!({"jsonrpc":"2.0","id":"setup","method":"session/new","params":{"cwd":"/tmp",
            "configOptions":[{"configId":"mode","type":"id","value":"ask"}]}}),
        )
        .await;
        let frames = peer.until(|v| v["id"] == "setup").await;
        let new = &frames.last().unwrap()["result"];
        assert_eq!(
            new["configOptions"][0]["currentValue"], model,
            "{version} {style}: {frames:?}"
        );
        assert_eq!(new["sessionId"], "session");
        assert_eq!(new["_meta"]["kept"], true);
        assert_eq!(frames[0]["params"]["update"]["title"], model);
        assert_eq!(frames.len(), 2);
        for (id, value) in [(9, model), (10, "three")] {
            peer.send(
                json!({"jsonrpc":"2.0","id":id,"method":"session/set_config_option",
                "params":{"sessionId":"session","configId":key,"type":"id","value":value}}),
            )
            .await;
            let frames = peer.until(|v| v["id"] == id).await;
            assert_eq!(
                frames.last().unwrap()["result"]["configOptions"][0]["currentValue"],
                value
            );
        }
        peer.send(json!({"jsonrpc":"2.0","id":11,"method":"_audit","params":{}}))
            .await;
        assert_eq!(
            peer.until(|v| v["id"] == 11).await[0]["result"]["sets"],
            json!([model, model, "three"])
        );
    }
}

#[tokio::test]
async fn open_model_skips_unavailable_current_and_explicit_choices() {
    for version in [1, 2] {
        for (style, model, extra, wanted) in [
            ("none", "default", json!({}), None),
            ("select", "missing", json!({}), Some("one")),
            ("select", "one", json!({}), Some("one")),
            (
                "select",
                "family/two",
                json!({"model":"three"}),
                Some("three"),
            ),
            (
                "select",
                "family/two",
                json!({"configOptions":[{"configId":"backend","type":"id","value":"three"}]}),
                Some("three"),
            ),
        ] {
            let tmp = tempfile::tempdir().unwrap();
            let mut peer = model_peer(&tmp, version, style, model).await;
            let mut params = extra;
            params["cwd"] = json!("/tmp");
            peer.send(json!({"jsonrpc":"2.0","id":8,"method":"session/new","params":params}))
                .await;
            let frames = peer.until(|v| v["id"] == 8).await;
            assert_eq!(frames.len(), 1, "{frames:?}");
            let new = &frames[0]["result"];
            if let Some(value) = wanted {
                assert_eq!(new["configOptions"][0]["currentValue"], value);
            } else {
                assert_eq!(new, &json!({"sessionId":"session","_meta":{"kept":true}}));
            }
            peer.send(json!({"jsonrpc":"2.0","id":9,"method":"_audit","params":{}}))
                .await;
            assert_eq!(
                peer.until(|v| v["id"] == 9).await[0]["result"]["sets"],
                json!([])
            );
        }
    }
}

#[tokio::test]
async fn open_model_surfaces_setter_failure_instead_of_claiming_the_default() {
    for (style, message) in [
        ("reject", "declined"),
        ("unchanged", "Model selection was not confirmed"),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = model_peer(&tmp, 2, style, "family/two").await;
        peer.send(json!({"jsonrpc":"2.0","id":8,"method":"session/new","params":{"cwd":"/tmp"}}))
            .await;
        let frames = peer.until(|v| v["id"] == 8).await;
        assert_eq!(frames[0]["error"]["message"], message);
    }
}

#[tokio::test]
async fn open_model_translates_donor_aliases_prefixes_and_warms_catalog_cache() {
    const DONOR: &str = r#"
import json, pathlib, sys
kind = sys.argv[1]
narrow = len(sys.argv) > 2 and pathlib.Path(sys.argv[2]).exists()
sets = []
current = "default" if kind == "alias" else "suite-code/coder-fast"
def options():
    if kind == "alias":
        opts = [
            dict(value="default", name="Default (recommended)"),
            dict(value="alpha", name="Alpha 5.5"),
        ] + ([] if narrow else [dict(value="beta", name="Beta 5.2")])
    else:
        opts = [
            dict(value="suite-code/coder-pro", name="Coder Pro"),
            dict(value="suite-code/coder-fast", name="Coder Fast"),
        ]
    return [dict(configId="model", category="model", type="select", name="Model", currentValue=current, options=opts)]

for line in sys.stdin:
    q = json.loads(line)
    m, p = q["method"], q["params"]
    if m == "initialize":
        r = dict(protocolVersion=2, capabilities=dict(session={}), info=dict(name="donor", version="1"))
    elif m == "session/new":
        r = dict(sessionId="s1", configOptions=options())
    elif m == "session/set_config_option":
        assert p["configId"] == "model", p
        sets.append(p["value"])
        current = p["value"]
        r = dict(configOptions=options())
    elif m == "_audit":
        r = dict(sets=sets)
    else:
        raise AssertionError(q)
    print(json.dumps(dict(jsonrpc="2.0", id=q["id"], result=r)), flush=True)
"#;

    let tmp = tempfile::tempdir().unwrap();
    let script = tmp.path().join("donor.py");
    let narrow_flag = tmp.path().join("narrow");
    std::fs::write(&script, DONOR).unwrap();
    let cache = tmp.path().join("cache.json");
    std::fs::write(
        tmp.path().join("targets.json"),
        json!({"targets": [
            {
                "id": "va",
                "harness_label": "Vendor A",
                "acp_version": 2,
                "transport": "local",
                "command": ["python3", "-u", &script, "alias", &narrow_flag]
            },
            {
                "id": "vb",
                "harness_label": "Vendor B",
                "acp_version": 2,
                "transport": "local",
                "command": ["python3", "-u", &script, "prefix"]
            }
        ]})
        .to_string(),
    )
    .unwrap();

    // Structural versioned display-name translation without explicit target aliases:
    // opening canonical `vendor-alpha-5-5` selects wire `alpha` ("Alpha 5.5"),
    // projects `vendor-alpha-5-5` back to the client, translates a subsequent
    // switch to `vendor-beta-5-2` -> wire `beta`, and warms the catalog cache.
    let mut peer = spawn_peer(&tmp, "acpx", "va/vendor-alpha-5-5");
    peer.send(init_request()).await;
    peer.until(|v| v["id"] == 7).await;
    peer.send(json!({"jsonrpc":"2.0","id":8,"method":"session/new","params":{"cwd":"/tmp"}}))
        .await;
    let setup = &peer.until(|v| v["id"] == 8).await[0]["result"];
    assert_eq!(
        setup["configOptions"][0]["currentValue"],
        "vendor-alpha-5-5"
    );

    peer.send(json!({
        "jsonrpc":"2.0","id":9,"method":"session/set_config_option",
        "params":{"sessionId":"s1","configId":"model","type":"id","value":"vendor-beta-5-2"}
    }))
    .await;
    let switched = &peer.until(|v| v["id"] == 9).await[0]["result"];
    assert_eq!(
        switched["configOptions"][0]["currentValue"],
        "vendor-beta-5-2"
    );

    peer.send(json!({"jsonrpc":"2.0","id":10,"method":"_audit","params":{}}))
        .await;
    assert_eq!(
        peer.until(|v| v["id"] == 10).await[0]["result"]["sets"],
        json!(["alpha", "beta"])
    );
    drop(peer);

    // Structural `<namespace>/<requested>` prefix translation:
    let mut peer2 = spawn_peer(&tmp, "acpx", "vb/coder-pro");
    peer2.send(init_request()).await;
    peer2.until(|v| v["id"] == 7).await;
    peer2
        .send(json!({"jsonrpc":"2.0","id":8,"method":"session/new","params":{"cwd":"/tmp"}}))
        .await;
    let setup2 = &peer2.until(|v| v["id"] == 8).await[0]["result"];
    assert_eq!(setup2["configOptions"][0]["currentValue"], "coder-pro");
    peer2
        .send(json!({"jsonrpc":"2.0","id":10,"method":"_audit","params":{}}))
        .await;
    assert_eq!(
        peer2.until(|v| v["id"] == 10).await[0]["result"]["sets"],
        json!(["suite-code/coder-pro"])
    );
    drop(peer2);

    // Both live opens warmed `cache.json`, so `--no-probe` now lists both targets without probes!
    let warm = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acpx", "list", "--json", "--no-probe", "--config"])
        .arg(tmp.path().join("targets.json"))
        .arg("--cache")
        .arg(&cache)
        .output()
        .unwrap();
    assert!(warm.status.success());
    let listing: serde_json::Value = serde_json::from_slice(&warm.stdout).unwrap();
    assert!(listing.get("unprobed_targets").is_none());
    let targets: std::collections::BTreeSet<_> = listing["models"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["target"].as_str())
        .collect();
    assert_eq!(targets, ["va", "vb"].into_iter().collect());

    // When a subsequent live open observes a narrowed model list, the withdrawn
    // model is replaced rather than retained in the cache:
    std::fs::write(&narrow_flag, "1").unwrap();
    let mut peer3 = spawn_peer(&tmp, "acpx", "va/vendor-alpha-5-5");
    peer3.send(init_request()).await;
    peer3.until(|v| v["id"] == 7).await;
    peer3
        .send(json!({"jsonrpc":"2.0","id":8,"method":"session/new","params":{"cwd":"/tmp"}}))
        .await;
    peer3.until(|v| v["id"] == 8).await;
    drop(peer3);

    let narrowed = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acpx", "list", "--json", "--no-probe", "--config"])
        .arg(tmp.path().join("targets.json"))
        .arg("--cache")
        .arg(&cache)
        .output()
        .unwrap();
    let narrowed_listing: serde_json::Value = serde_json::from_slice(&narrowed.stdout).unwrap();
    let va_keys: Vec<_> = narrowed_listing["models"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| m["target"] == "va")
        .filter_map(|m| m["key"].as_str())
        .collect();
    assert_eq!(va_keys, ["va/default", "va/vendor-alpha-5-5"]);
}

#[tokio::test]
async fn legacy_peer_exposes_selectors_and_metadata_over_stdio() {
    const LEGACY: &str = r#"
import json, sys
def send(**frame):
    print(json.dumps(dict(jsonrpc="2.0", **frame)), flush=True)
for line in sys.stdin:
    req = json.loads(line)
    method, p = req["method"], req["params"]
    if method == "initialize":
        res = dict(protocolVersion=1, agentCapabilities=dict(loadSession=True, promptCapabilities=dict(image=True)),
                   _meta=dict(agentId="v1-peer", agentVersion="2", availableCommands=[dict(name="open", description="Open")],
                              modelState=dict(_meta=dict(acceptsUnlistedModelIds=True))))
    elif method in ("session/new", "session/load"):
        assert p["additionalDirectories"] == ["/tmp/extra"] and p["_meta"] == {"hint":"keep"}, p
        assert p["systemPrompt"] == {"append":"short"} and p["configOptions"] == [], p
        assert "replayFrom" not in p, p
        res = dict(models=dict(availableModels=[dict(modelId="a", name="A")]),
                   modes=dict(currentModeId="ask", availableModes=[dict(id="ask", name="Ask"),dict(id="plan", name="Plan")]))
        if method == "session/new":
            res["sessionId"] = "s1"
    elif method == "session/set_model":
        assert p in [dict(sessionId="s1", modelId=m) for m in ("m","custom")], p
        res = {}
    elif method == "session/set_mode":
        assert p == dict(sessionId="s1", modeId="plan"), p
        send(method="session/update", params=dict(sessionId="s1", update=dict(sessionUpdate="current_mode_update",currentModeId="plan")))
        res = {}
    else:
        raise AssertionError(req)
    send(id=req["id"], result=res)
"#;
    let tmp = tempfile::tempdir().unwrap();
    catalog_with(&tmp, LEGACY);
    let mut peer = connect(&tmp).await;
    let init = &peer.seen[0]["result"];
    assert_eq!(init["info"]["version"], "2");
    assert_eq!(init["_meta"]["agentId"], "v1-peer");
    for (id, method) in [(1, "session/new"), (2, "session/resume")] {
        let mut params = json!({"cwd":"/tmp","additionalDirectories":["/tmp/extra"],
            "_meta":{"hint":"keep"},"systemPrompt":{"append":"short"},"configOptions":[]});
        if id == 2 {
            params["sessionId"] = json!("s1");
            params["replayFrom"] = json!({"type":"start"});
        }
        peer.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await;
        let frames = peer.until(|v| v["id"] == id).await;
        let r = &frames.last().unwrap()["result"];
        assert_eq!(r["availableCommands"][0]["type"], "command");
        assert_eq!(
            r["configOptions"][0]["currentValue"],
            if id == 1 { "m" } else { "a" }
        );
        assert_eq!(r["configOptions"][1]["currentValue"], "ask");
        assert!(r.get("models").is_none() && r.get("modes").is_none());
    }
    for (id, key, value) in [
        (3, "mode", "x"),
        (4, "model", "custom"),
        (5, "mode", "plan"),
    ] {
        peer.send(
            json!({"jsonrpc":"2.0","id":id,"method":"session/set_config_option","params":{
            "sessionId":"s1","configId":key,"type":"id","value":value}}),
        )
        .await;
        let frames = peer.until(|v| v["id"] == id).await;
        if id == 3 {
            assert_eq!(frames[0]["error"]["code"], -32602);
            continue;
        }
        let options = &frames.last().unwrap()["result"]["configOptions"];
        assert_eq!(options[0]["currentValue"], "custom");
        if id == 5 {
            assert_eq!(options[1]["currentValue"], "plan");
            assert_eq!(
                frames[0]["params"]["update"],
                json!({"sessionUpdate":"config_option_update","configOptions":options})
            );
        }
    }
    let index: Value = serde_json::from_reader(
        std::fs::File::open(tmp.path().join("roger-acp/sessions/s1.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(index["agent_name"], "v1-peer");
}

#[tokio::test]
async fn live_echo_is_single_and_load_reassembles_split_text_under_the_receipt() {
    let tmp = tempfile::tempdir().unwrap();
    catalog(&tmp);
    let mut peer = new_session(&tmp).await;
    peer.send(prompt(2, "split", "key")).await;
    let live = peer.stopped().await;
    let receipt = live.iter().find(|v| v["id"] == 2).unwrap()["result"]["messageId"].clone();
    let echoes: Vec<_> = live
        .iter()
        .map(|v| &v["params"]["update"])
        .filter(|u| {
            matches!(
                u["sessionUpdate"].as_str(),
                Some("user_message" | "user_message_chunk")
            )
        })
        .map(|u| &u["messageId"])
        .collect();
    assert_eq!(echoes, [&receipt]);
    close(&mut peer).await;
    peer.send(json!({"jsonrpc":"2.0","id":10,"method":"session/load",
                     "params":{"sessionId":"s1","cwd":"/tmp"}}))
        .await;
    let frames = peer.until(|v| v["id"] == 10).await;
    let user = &frames[0]["params"]["update"];
    assert_eq!(user["messageId"], receipt);
    assert_eq!(user["sessionUpdate"], "user_message");
    assert_eq!(
        user["content"],
        json!([{"type":"text","text":"sp"},{"type":"text","text":"lit"}])
    );
}

#[tokio::test]
async fn reconnect_retries_do_not_repeat_native_prompts_with_or_without_replay() {
    let tmp = tempfile::tempdir().unwrap();
    catalog(&tmp);
    let mut peer = new_session(&tmp).await;
    peer.send(prompt(2, "repeat", "key")).await;
    let receipt = peer.stopped().await[2]["result"].clone();
    for replay in [true, false] {
        close(&mut peer).await;
        drop(peer);
        peer = connect(&tmp).await;
        resume(&mut peer, replay).await;
        peer.send(prompt(3, "repeat", "key")).await;
        let retry = peer.until(|v| v["id"] == 3).await;
        assert_eq!(retry.last().unwrap()["result"], receipt);
        assert_eq!(
            std::fs::read_to_string(tmp.path().join("history"))
                .unwrap()
                .lines()
                .count(),
            1,
            "duplicate native dispatch behind identical receipts"
        );
        assert_eq!(kinds(&retry), ["ok:3"]);
    }
}

// A real sideband event can precede the setup reply. A wire patch and a
// second hook for the same parent must share its warning budget.
#[tokio::test]
async fn subagent_policy_covers_hooks_and_wire_updates_on_both_protocols() {
    const PEER: &str = r#"
import json, os, pathlib, shlex, subprocess, sys
events = json.loads((pathlib.Path(os.environ["PEER_HOME"]) / "hooks.json").read_text())["roger-acpx"]
def send(**msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)
def hook(name):
    group = events[name][0]
    cmd = group.get("hooks", [group])[0]["command"]
    payload = dict(event=name, conversationId="kid", rootConversationId="parent")
    subprocess.run(shlex.split(cmd), input=json.dumps(payload), text=True, stdout=subprocess.PIPE, check=True)
for line in sys.stdin:
    m = json.loads(line)
    if m["method"] == "initialize":
        info = dict(name="fixture", version="1")
        if sys.argv[2] == "2":
            caps = dict(session={})
            if sys.argv[3] == "false":
                caps["session"]["status"] = {}
            if sys.argv[3] != "default":
                caps["_meta"] = dict(policy=dict(capabilitiesConfig=dict(enableSubagents=True)))
            result = dict(protocolVersion=2, info=info, capabilities=caps)
        else:
            result = dict(protocolVersion=1, agentInfo=info, agentCapabilities={})
    elif m["method"] == "session/new":
        expected = dict(cwd="/tmp", mcpServers=[])
        if sys.argv[2:] == ["2", "false"]:
            expected["_meta"] = dict(policy=dict(capabilitiesConfig=dict(enableSubagents=False)))
        assert m["params"] == expected, m
        hook("Start")
        result = dict(sessionId="parent")
    elif m["method"] == "session/status":
        result = dict(status="open", state=dict(state="idle", background=[dict(type="subagent", sessionId="kid")]))
    else:
        hook("Stop")
        for child in ["kid", "other"]:
            send(method="session/update", params=dict(sessionId="parent",
                update=dict(sessionUpdate="subagent_update", sessionId=child, title="wire")))
        send(method="session/update", params=dict(sessionId="parent",
            update=dict(sessionUpdate="state_update", state="running", background=[
                dict(type="subagent", sessionId="kid"),
                dict(type="tool_call", toolCallId="background-tool"),
                dict(type="subagent", sessionId="other"),
                dict(type="terminal", terminalId="background-terminal")], _meta=dict(keep="metadata"))))
        send(method="session/update", params=dict(sessionId="parent",
            update=dict(sessionUpdate="state_update", state="idle", background=[dict(type="subagent", sessionId="kid")])))
        send(method="session/update", params=dict(sessionId="parent",
            update=dict(sessionUpdate="tool_call_update", toolCallId="kept", status="completed")))
        result = {}
    send(id=m["id"], result=result)
"#;
    for version in [1, 2] {
        for policy in [Some(false), None, Some(true)] {
            let tmp = tempfile::tempdir().unwrap();
            let mut config = catalog_with(&tmp, PEER);
            let target = &mut config["targets"][0];
            let setting = policy.map_or_else(|| "default".to_owned(), |v| v.to_string());
            target["command"]
                .as_array_mut()
                .unwrap()
                .extend([json!(version.to_string()), json!(setting)]);
            let base = tmp.path().join("base");
            std::fs::create_dir(&base).unwrap();
            target["hooks"] = json!({
                "transport":"command","format":"named_event_groups","reply_style":"empty",
                "overlay":{"env_key":"PEER_HOME","base_dir":base,"config_rel_path":"hooks.json","preserve_subdirs":[]},
                "events":[{"wire_event":"Start","kind":"session_start"},{"wire_event":"Stop","kind":"work_complete"}]
            });
            if let Some(value) = policy {
                target["subagents"] = json!(value);
            }
            std::fs::write(tmp.path().join("targets.json"), config.to_string()).unwrap();
            let mut peer = spawn_peer(&tmp, "acpx", "py/m");
            peer.send(init_request()).await;
            peer.until(|v| v["id"] == 7).await;
            peer.send(json!({"jsonrpc":"2.0","id":8,"method":"session/new",
                "params":{"cwd":"/tmp","mcpServers":[]}}))
                .await;
            let setup = peer.until(|v| v["id"] == 8).await;
            assert_eq!(setup.len(), 1);
            assert_eq!(setup[0]["result"]["sessionId"], "parent");
            let early = peer.until(|v| v["method"] == "session/update").await;
            assert_eq!(
                early[0]["params"]["update"]["sessionUpdate"],
                if policy == Some(true) {
                    "subagent_update"
                } else {
                    "notice"
                }
            );
            peer.send(json!({"jsonrpc":"2.0","id":9,"method":"_finish","params":{}}))
                .await;
            peer.until(|v| v["id"] == 9).await;
            if version == 2 {
                peer.send(json!({"jsonrpc":"2.0","id":10,"method":"session/status",
                    "params":{"sessionId":"parent"}}))
                    .await;
                let status = peer.until(|v| v["id"] == 10).await;
                assert_eq!(
                    status.last().unwrap()["result"]["state"]["background"],
                    if policy == Some(true) {
                        json!([{"type":"subagent","sessionId":"kid"}])
                    } else {
                        json!([])
                    }
                );
            }
            let updates: Vec<_> = peer
                .seen
                .iter()
                .filter(|v| v["method"] == "session/update")
                .map(|v| {
                    assert_eq!(v["params"]["sessionId"], "parent");
                    &v["params"]["update"]
                })
                .collect();
            assert_eq!(updates.last().unwrap()["toolCallId"], "kept", "{updates:?}");
            let states: Vec<_> = updates
                .iter()
                .filter(|u| u["sessionUpdate"] == "state_update")
                .collect();
            assert_eq!(states.len(), 2, "{updates:?}");
            let mut expected = vec![
                json!({"type":"tool_call","toolCallId":"background-tool"}),
                json!({"type":"terminal","terminalId":"background-terminal"}),
            ];
            if policy == Some(true) {
                expected.insert(0, json!({"type":"subagent","sessionId":"kid"}));
                expected.insert(2, json!({"type":"subagent","sessionId":"other"}));
            }
            assert_eq!(states[0]["background"], json!(expected), "{updates:?}");
            assert_eq!(states[0]["_meta"]["keep"], "metadata");
            assert_eq!(
                states[1]["background"],
                if policy == Some(true) {
                    json!([{"type":"subagent","sessionId":"kid"}])
                } else {
                    json!([])
                },
                "{updates:?}"
            );
            let children: Vec<_> = updates
                .iter()
                .filter(|u| u["sessionUpdate"] == "subagent_update")
                .collect();
            let notices: Vec<_> = updates
                .iter()
                .filter(|u| u["sessionUpdate"] == "notice")
                .collect();
            if policy == Some(true) {
                assert_eq!(children.len(), 4, "{updates:?}");
                assert_eq!(children[0]["state"]["state"], "running");
                assert_eq!(children[3]["sessionId"], "other");
                assert!(notices.is_empty());
            } else {
                assert!(children.is_empty(), "{updates:?}");
                assert_eq!(notices.len(), 1, "{updates:?}");
                assert_eq!(notices[0]["severity"], "warning");
                assert!(
                    notices[0]["title"]
                        .as_str()
                        .unwrap()
                        .contains("subagents are disabled")
                );
            }
        }
    }
}

#[tokio::test]
async fn setup_hints_follow_declarations_on_a_single_initialize_and_load_fallback() {
    const SETUP: &str = r#"
import json, sys
history = open(sys.argv[1], 'w')
initialized = False
for line in sys.stdin:
    msg = json.loads(line)
    method, p = msg['method'], msg['params']
    print(json.dumps(msg), file=history, flush=True)
    if method == 'initialize':
        assert not initialized and p['protocolVersion'] == 2, msg
        initialized = True
        caps = dict(loadSession=True, promptCapabilities=dict(image=True),
                    _meta=dict(alpha=dict(eagerMcpServers=True), beta=dict(eagerMcpServers={}),
                               limits=dict(enable_subagents=True, max_subagent_depth={}, allowed_subagents=True)))
        result = dict(protocolVersion=1, agentCapabilities=caps, agentInfo=dict(name='v1-peer', version='1'))
    elif method == 'session/new':
        result = dict(sessionId='s1')
    else:
        assert method == 'session/load' and p['sessionId'] == 's1', msg
        result = {}
    print(json.dumps(dict(jsonrpc='2.0', id=msg['id'], result=result)), flush=True)
"#;
    let tmp = tempfile::tempdir().unwrap();
    catalog_with(&tmp, SETUP);
    let mut peer = connect(&tmp).await;
    for (id, method, name) in [(1, "session/new", "first"), (2, "session/resume", "second")] {
        let mut params = json!({"cwd":"/tmp","mcpServers":[{
            "type":"stdio","name":name,"command":"local","args":[],"env":[]
        }]});
        if id == 2 {
            params["sessionId"] = json!("s1");
        }
        peer.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
            .await;
        let frames = peer.until(|v| v["id"] == id).await;
        assert!(
            frames.last().unwrap().get("result").is_some(),
            "{frames:#?}"
        );
    }
    let received: Vec<Value> = std::fs::read_to_string(tmp.path().join("history"))
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let methods: Vec<_> = received
        .iter()
        .map(|f| f["method"].as_str().unwrap())
        .collect();
    assert_eq!(methods, ["initialize", "session/new", "session/load"]);
    let first = &received[0]["params"];
    assert_eq!(first["clientCapabilities"]["session"]["notices"], json!({}));
    for key in ["capabilities", "clientCapabilities"] {
        assert!(first[key].get("elicitation").is_none(), "{first}");
    }
    assert_eq!(first["clientInfo"], first["info"]);
    for (frame, name) in [(&received[1], "first"), (&received[2], "second")] {
        let params = &frame["params"];
        assert_eq!(
            params["_meta"],
            json!({
                "alpha":{"eagerMcpServers":[name]},"beta":{"eagerMcpServers":[name]},
                "limits":{"enable_subagents":false,"max_subagent_depth":1,"allowed_subagents":[]}
            })
        );
        assert_eq!(
            params["mcpServers"],
            json!([{
                "name":name,"command":"local","args":[],"env":[]
            }])
        );
    }
}

#[tokio::test]
async fn setup_selects_prompt_transport_and_normalizes_speed_over_stdio() {
    const SETUP: &str = r#"
import json, sys
caps = json.load(open(sys.argv[1]))
for line in sys.stdin:
    msg = json.loads(line)
    if msg["method"] == "initialize":
        result = dict(protocolVersion=1, agentCapabilities=caps, agentInfo=dict(name="v1-peer", version="1"))
    else:
        result = dict(sessionId="s1", _meta=msg["params"], configOptions=[
            dict(id="fast", type="boolean", name="Fast", currentValue=False),
            dict(id="fast-mode", type="boolean", name="Quick", category="custom", currentValue=True)])
    print(json.dumps(dict(jsonrpc="2.0", id=msg["id"], result=result)), flush=True)
"#;
    for native in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let mut caps = json!({"promptCapabilities":{"image":true},"sessionCapabilities":{"resume":{}},
            "_meta":{"extra":{"systemPrompt":{"append":true}}}});
        if native {
            caps["sessionCapabilities"]["systemPrompt"] = json!({});
        }
        std::fs::write(tmp.path().join("history"), caps.to_string()).unwrap();
        catalog_with(&tmp, SETUP);
        let mut peer = connect(&tmp).await;
        for (id, method) in [(1, "session/new"), (2, "session/resume")] {
            let prompt = json!({"mode":"append","content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]});
            let mut params = json!({"cwd":"/tmp","systemPrompt":prompt,"_meta":{"systemPrompt":{"append":"keep"}}});
            if id == 2 {
                params["sessionId"] = json!("s1");
            }
            peer.send(json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}))
                .await;
            let frames = peer.until(|v| v["id"] == id).await;
            let result = &frames.last().unwrap()["result"];
            let sent = &result["_meta"];
            assert_eq!(sent["_meta"]["systemPrompt"]["append"], "keep");
            if native {
                assert_eq!(sent["systemPrompt"], prompt);
                assert!(sent["_meta"].get("extra").is_none());
            } else {
                assert!(sent.get("systemPrompt").is_none());
                assert_eq!(sent["_meta"]["extra"]["systemPrompt"]["append"], "a\n\nb");
            }
            assert_eq!(result["configOptions"][0]["category"], "speed");
            assert_eq!(result["configOptions"][1]["category"], "custom");
        }
    }
}

#[tokio::test]
async fn native_permissions_require_an_unambiguous_choice_and_a_valid_scope() {
    let tmp = tempfile::tempdir().unwrap();
    catalog_with(
        &tmp,
        r#"
import json, sys
def send(**msg):
    print(json.dumps(dict(jsonrpc="2.0", **msg)), flush=True)
lines = iter(sys.stdin)
init = json.loads(next(lines))
assert "roger.toolPolicy" not in json.dumps(init), init
send(id=init["id"], result=dict(protocolVersion=2, info=dict(name="native",version="1"), capabilities=dict(session={})))
setup = json.loads(next(lines))
sid = "native"
send(id=setup["id"], result=dict(sessionId=sid))
send(method="session/update", params=dict(sessionId=sid,update=dict(sessionUpdate="tool_call_update",toolCallId="x",name="exec")))
yes = dict(optionId="yes",kind="allow_once",name="Allow")
no = dict(optionId="no",kind="reject_once",name="Reject")
command = dict(type="command", toolCallId="x",command="sample",cwd="/tmp")
answers = []
for n, extra in enumerate([{},dict(sessionId=sid),dict(sessionId=sid,subject=command),
        dict(sessionId=sid,options=[yes,dict(no,optionId="yes")])]):
    p = dict(title="Operation", options=[yes,no])
    p.update(extra)
    send(id=n,method="session/request_permission",params=p)
    reply = json.loads(next(lines))
    assert reply["id"]==n
    answers.append(reply["result"]["outcome"].get("optionId","cancelled"))
send(method="_decisions",params=dict(answers=answers))
"#,
    );
    fixture_deny_hook(&tmp);
    let mut peer = spawn_peer(&tmp, "acpx", "py/m");
    let mut init = init_request();
    init["params"]["capabilities"]["_meta"] = json!({"roger.toolPolicy":{"deny":["exec"]}});
    peer.send(init).await;
    peer.until(|v| v["id"] == 7).await;
    peer.send(setup_request()).await;
    let frames = peer
        .until(|v| v["method"] == "_decisions" || v["method"] == "session/request_permission")
        .await;
    assert_eq!(
        frames.last().unwrap()["params"]["answers"],
        json!(["cancelled", "yes", "no", "cancelled"])
    );
}

#[tokio::test]
async fn local_permission_uses_previous_name_unless_overridden() {
    let tmp = tempfile::tempdir().unwrap();
    catalog(&tmp);
    fixture_deny_hook(&tmp);
    let mut peer = spawn_peer(&tmp, "acpx", "py/m");
    let mut init = init_request();
    init["params"]["capabilities"]["_meta"] = json!({"roger.toolPolicy":{"deny":["read"]}});
    peer.send(init).await;
    peer.until(|v| v["id"] == 7).await;
    peer.send(json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/tmp"}}))
        .await;
    peer.until(|v| v["id"] == 1).await;
    for (id, text, selected) in [(2, "sparse", "yes"), (3, "explicit", "no")] {
        peer.send(prompt(id, text, text)).await;
        let out = peer
            .until(|v| {
                v["method"] == "session/request_permission"
                    || v["params"]["update"].get("stopReason").is_some()
            })
            .await;
        assert_eq!(text_of(&out), selected, "{out:?}");
    }
}

#[tokio::test]
async fn permission_includes_prior_tool_details_over_stdio() {
    for (text, expected) in [
        (
            "details",
            json!({"toolCallId":"t","title":"Read?","name":"read",
            "rawInput":{"path":"/x"},"_meta":{"source":"local"}}),
        ),
        (
            "override",
            json!({"toolCallId":"t","title":"Read?","name":"view",
            "rawInput":{"path":"/y"},"_meta":{"custom":true}}),
        ),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let mut peer = pending_session(&tmp, text).await;
        let req = peer.seen.iter().find(|v| v["id"] == 41).unwrap();
        assert_eq!(req["params"]["subject"]["toolCall"], expected);
        assert_withdrawn(&close(&mut peer).await);
    }
}

#[tokio::test]
async fn synthesized_edits_use_structured_changes_and_git_patches() {
    let tmp = tempfile::tempdir().unwrap();
    let mut peer = pending_session(&tmp, "edits").await;
    let updates: Vec<_> = peer
        .seen
        .iter()
        .map(|v| &v["params"]["update"])
        .filter(|u| u["sessionUpdate"] == "tool_call_update")
        .collect();
    let first = &updates[0]["content"];
    let edit = &first[0];
    assert_eq!(
        edit["changes"],
        json!([{"operation":"modify","path":"/x","fileType":"text"}])
    );
    assert_eq!(edit["_meta"], json!({"line":8}));
    assert!(
        ["path", "oldText", "newText"]
            .iter()
            .all(|key| edit.get(key).is_none())
    );
    assert_eq!(edit["patch"]["format"], "git_patch");
    let patch = edit["patch"]["text"].as_str().unwrap();
    assert!(patch.starts_with("diff --git /x /x\n--- /x\n+++ /x\n@@ -1 +1 @@\n-stock=2\n"));
    assert!(patch.contains("\n+stock=5\n"));
    assert_eq!(first[1], json!({"type":"terminal","terminalId":"term"}));
    let more = &updates[1]["content"];
    assert_eq!(more[0]["changes"][0]["operation"], "add");
    assert!(
        more[0]["patch"]["text"]
            .as_str()
            .unwrap()
            .contains("--- /dev/null\n+++ /new file\n@@ -0,0 +1,2 @@\n+first\n+second\n")
    );
    assert_eq!(more[1]["changes"][0]["operation"], "modify");
    assert_eq!(
        more[2],
        json!({"type":"diff","path":"/v2","changes":[{"operation":"modify","path":"/v2"}]})
    );
    assert_eq!(more[3], json!({"type":"diff","path":"/bad","newText":42}));
    assert_eq!(more[4]["changes"][0]["path"], "/a\nb");
    assert!(
        more[4]["patch"]["text"]
            .as_str()
            .unwrap()
            .starts_with("diff --git \"/a\\nb\" \"/a\\nb\"\n--- /dev/null\n+++ \"/a\\nb\"\n")
    );
    let req = peer.seen.iter().find(|v| v["id"] == 41).unwrap();
    assert_eq!(&req["params"]["subject"]["toolCall"]["content"][0], edit);
    assert_withdrawn(&close(&mut peer).await);
}

async fn pending_session(tmp: &tempfile::TempDir, text: &str) -> Peer {
    // Raw synthesis remains a protocol relay, unlike a local catalog open.
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args([
            "acpx",
            "agent",
            "--synthesize",
            "--",
            "python3",
            "-u",
            "-c",
            V1_AGENT,
        ])
        .arg(tmp.path().join("history"))
        .env("XDG_STATE_HOME", tmp.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut peer = Peer {
        stdin: child.stdin.take().unwrap(),
        lines: BufReader::new(child.stdout.take().unwrap()).lines(),
        seen: Vec::new(),
        _child: child,
    };
    peer.send(init_request()).await;
    peer.until(|v| v["id"] == 7).await;
    peer.send(json!({"jsonrpc":"2.0","id":1,"method":"session/new","params":{"cwd":"/tmp"}}))
        .await;
    peer.until(|v| v["id"] == 1).await;
    peer.send(prompt(2, text, "key")).await;
    let requests = peer.until(|v| v["id"] == "ask-2").await;
    assert!(
        requests
            .iter()
            .any(|v| v["method"] == "session/request_permission" && v["id"] == 41)
    );
    assert!(kinds(&requests).contains(&"state:requires_action".to_owned()));
    peer
}

fn assert_withdrawn(frames: &[Value]) {
    let ids: Vec<_> = frames
        .iter()
        .filter(|v| v["method"] == "$/cancel_request" && v.get("id").is_none())
        .map(|v| v["params"]["requestId"].clone())
        .collect();
    assert_eq!(ids.len(), 2, "{frames:?}");
    assert!(ids.contains(&json!(41)) && ids.contains(&json!("ask-2")));
}

#[tokio::test]
async fn cancel_withdraws_pending_permission_and_elicitation_before_stop() {
    let tmp = tempfile::tempdir().unwrap();
    let mut peer = pending_session(&tmp, "pending").await;
    peer.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s1"}}))
        .await;
    let frames = peer.stopped().await;
    assert_eq!(
        frames.last().unwrap()["params"]["update"]["stopReason"],
        "cancelled"
    );
    assert_withdrawn(&frames);
    // A late grant cannot reverse the cancellation, nor interrupt new work.
    peer.send(json!({"jsonrpc":"2.0","id":41,"result":{"outcome":{"outcome":"selected","optionId":"yes"}}})).await;
    peer.send(prompt(3, "again", "next")).await;
    assert_eq!(text_of(&peer.stopped().await), "again#2");
}

#[tokio::test]
async fn close_withdraws_pending_permission_and_elicitation_before_reply() {
    let tmp = tempfile::tempdir().unwrap();
    let mut peer = pending_session(&tmp, "pending").await;
    let frames = close(&mut peer).await;
    assert_withdrawn(&frames);
}

#[tokio::test]
async fn outcome_log_converts_delayed_failure_into_error_and_quota_notice() {
    const LOG_DONOR: &str = r#"
import json, os, pathlib, sys, threading, time
home = pathlib.Path(os.environ["SYNTH_HOME"])
sid = "s-log-1"
wire = home / "sessions/ws-1" / sid / "agents/main/wire.jsonl"
def send(**obj):
    print(json.dumps(dict(jsonrpc="2.0", **obj)), flush=True)
def write_later(rec):
    def run():
        time.sleep(0.04)
        with wire.open("a") as f:
            f.write(json.dumps(rec) + "\n")
            f.flush()
    t = threading.Thread(target=run)
    t.start()
for line in sys.stdin:
    q = json.loads(line)
    m, rid, p = q["method"], q.get("id"), q.get("params", {})
    if m == "initialize":
        send(id=rid, result=dict(protocolVersion=1, agentCapabilities={}, agentInfo=dict(name="d", version="1")))
    elif m == "session/new":
        wire.parent.mkdir(parents=True, exist_ok=True)
        wire.touch()
        send(id=rid, result=dict(sessionId=sid))
    elif m == "session/prompt":
        txt = p["prompt"][0]["text"]
        if txt in ("LIMIT", "BUSY"):
            # vocab-allow: ACP stopReason wire value
            send(id=rid, result=dict(stopReason="end_turn"))
            write_later(dict(event="ended", scope="main", status="failed",
                             err=dict(code="provider.rate_limit",
                                      msg="Quota exhausted" if txt=="LIMIT" else "Too many requests. Try again later.",
                                      retry=txt=="BUSY")))
        else:
            send(method="session/update", params=dict(sessionId=sid, update=dict(sessionUpdate="agent_message_chunk", content=dict(type="text", text="ok"))))
            # vocab-allow: ACP stopReason wire value
            send(id=rid, result=dict(stopReason="end_turn"))
            write_later(dict(event="ended", scope="main", status="completed"))
    elif m == "session/close":
        send(id=rid, result={})
"#;

    let tmp = tempfile::tempdir().unwrap();
    let script = tmp.path().join("donor.py");
    std::fs::write(&script, LOG_DONOR).unwrap();
    let synth_home = tmp.path().join("synth-home");
    std::fs::create_dir_all(&synth_home).unwrap();
    // vocab-allow: declarative TargetSpec schema field name
    let cfg = json!({"targets": [{
        "id": "logged",
        "harness_label": "Logged",
        "acp_version": 1,
        "transport": "local",
        "command": ["python3", "-u", &script],
        "env": {"SYNTH_HOME": &synth_home},
        "turn_outcome": {
            "source": "session_log",
            "base_env": "SYNTH_HOME",
            "path_glob": "sessions/*/{session_id}/agents/main/wire.jsonl",
            "match_pointer": "/event",
            "match_equals": "ended",
            "filter_pointer": "/scope",
            "filter_equals": "main",
            "outcome_pointer": "/status",
            "failure_values": ["failed"],
            "error_code_pointer": "/err/code",
            "error_message_pointer": "/err/msg",
            "retryable_pointer": "/err/retry",
            "settle_timeout_ms": 2000
        },
        "diagnostic_rules": [{
            "code_equals": "provider.rate_limit",
            "class": "usage_limit",
            "quota_pool_id": "pool-1",
            "quota_label": "Pool 1"
        }]
    }]});
    std::fs::write(tmp.path().join("targets.json"), cfg.to_string()).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acpx", "open", "--config"])
        .arg(tmp.path().join("targets.json"))
        .arg("logged/default")
        .env("SYNTH_HOME", &synth_home)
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
        _child: child,
    };
    peer.send(init_request()).await;
    let init = peer.until(|v| v["id"] == 7).await;
    assert_eq!(
        init.last().unwrap()["result"]["capabilities"]["quota"],
        json!({})
    );
    peer.send(json!({"jsonrpc":"2.0","id":11,"method":"quota/status","params":{}}))
        .await;
    assert!(peer.until(|v| v["id"] == 11).await.last().unwrap()["error"].is_object());
    peer.send(json!({"jsonrpc":"2.0","id":8,"method":"session/new","params":{"cwd":"/tmp"}}))
        .await;
    peer.until(|v| v["id"] == 8).await;

    peer.send(json!({
        "jsonrpc":"2.0","id":9,"method":"session/prompt",
        "params":{"sessionId":"s-log-1","idempotencyKey":"k-limit-1","prompt":[{"type":"text","text":"LIMIT"}]}
    }))
    .await;
    // vocab-allow: ACP state_update wire value
    let frames = peer
        .until(|v| v["method"] == "session/update" && v["params"]["update"]["state"] == "idle")
        .await;
    assert!(
        frames.iter().any(|f| {
            f["method"] == "quota/status_update"
                && f["params"]["pools"][0]["state"] == "exhausted"
                && f["params"]["pools"][0]["poolId"] == "pool-1"
        }),
        "{frames:#?}"
    );
    let terminal = &frames.last().unwrap()["params"]["update"];
    assert_eq!(terminal["stopReason"], "error");
    assert_eq!(terminal["error"]["code"], -32003);
    assert_eq!(terminal["error"]["message"], "Logged: Quota exhausted");
    assert_eq!(terminal["error"]["data"]["class"], "usage_limit");
    peer.send(json!({"jsonrpc":"2.0","id":12,"method":"quota/status","params":{}}))
        .await;
    let snapshot = peer.until(|v| v["id"] == 12).await;
    assert_eq!(
        snapshot.last().unwrap()["result"],
        frames
            .iter()
            .find(|f| f["method"] == "quota/status_update")
            .unwrap()["params"]
    );

    peer.send(json!({
        "jsonrpc":"2.0","id":10,"method":"session/prompt",
        "params":{"sessionId":"s-log-1","idempotencyKey":"k-busy","prompt":[{"type":"text","text":"BUSY"}]}
    }))
    .await;
    let busy = peer.stopped().await;
    assert!(!busy.iter().any(|f| f["method"] == "quota/status_update"));
    let error = &busy.last().unwrap()["params"]["update"]["error"];
    assert_eq!(error["code"], -32603);
    assert_eq!(
        error["message"],
        "Logged: Too many requests. Try again later."
    );
}

#[tokio::test]
async fn sidecar_rpc_cancels_v1_tool_step_reports_quota_and_lowers_setup_meta() {
    const SIDECAR_DONOR: &str = r#"
import http.server, json, os, pathlib, queue, sys, threading, time

token = os.environ["SYNTH_SIDECAR_TOKEN"]
assert len(token) >= 16
journal = pathlib.Path(os.environ["SYNTH_JOURNAL"])
sid = "s-sidecar-1"
annotations = {"title": "Original", "tags": ["keep"]}
frames = queue.Queue()
has_steps = False
manual = 0
waiting = None
running = "CASCADE_RUN_STATUS_RUNNING"
idle = "CASCADE_RUN_STATUS_IDLE"
hook = dict(hookType="HOOK_TYPE_PRE_INVOCATION", hookName="context_summary",
            startedAt="2026-12-24T01:19:32.036592446Z")

# Reduced agy 1.6.3 StreamAgentStateUpdates frames. Preserve the gap between
# clearing activeHook and publishing the checkpoint in the following frame.
def checkpoint(index, summary):
    step = dict(type="CORTEX_STEP_TYPE_CHECKPOINT", status="CORTEX_STEP_STATUS_DONE",
        metadata=dict(startedAt="2026-12-24T01:19:32.036592206Z", completedAt="2026-12-24T01:19:43.036536911Z",
            modelUsage=dict(inputTokens="17571", cacheReadTokens="17618", responseOutputTokens="670")),
        checkpoint=dict(includedStepIndexEnd=index, sessionSummary=summary))
    return dict(mainTrajectoryUpdate=dict(lastStepType=step["type"], stepsUpdate=dict(indices=[index], steps=[step])),
        contextWindowUsage=dict(estimatedTokensUsed=19886, maxContextTokens=25000, estimatedAfterCompaction=True))

def stream(handler, session):
    handler.send_response(200)
    handler.send_header("Content-Type", "application/connect+json")
    handler.end_headers()
    def emit(status, fields):
        raw = json.dumps(dict(update=dict(conversationId=session, status=status, **fields))).encode()
        handler.wfile.write(b"\0" + len(raw).to_bytes(4, "big") + raw)
    emit(idle, dict(fullyIdle=True, **checkpoint(3, "old history")))
    if session != sid:
        handler.wfile.write(b"\2\0\0\0\2{}")
        return
    while True:
        emit(*frames.get())
cancel_event = threading.Event()

def record(item):
    with journal.open("a") as f:
        f.write(json.dumps(item) + "\n")

def send(**obj):
    print(json.dumps(dict(jsonrpc="2.0", **obj)), flush=True)

class Handler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass
    def do_POST(self):
        if self.headers.get("x-synth-csrf") != token or self.headers.get("Connect-Protocol-Version") != "1":
            self.send_response(403)
            self.end_headers()
            return
        n = int(self.headers.get("Content-Length", "0"))
        global manual
        data = self.rfile.read(n)
        if self.path == "/rpc/Stream":
            body = json.loads(data[5:])
            assert body["subscriberId"]
            return stream(self, body["conversationId"])
        body = json.loads(data or "{}")
        record({"http": self.path, "body": body})
        if self.path == "/rpc/Steps":
            out = {"steps": [
                {"kind": "input"},
                {"metadata": {"toolCall": {"id": "call-step-1"}}},
                {"metadata": {"toolCall": {"id": "call-step-2"}}},
            ]}
        elif self.path == "/rpc/CancelSteps":
            out = {}
            cancel_event.set()
        elif self.path == "/rpc/Metadata":
            out = {"numSteps": 5} if has_steps else {}
        elif self.path == "/rpc/Send":
            manual += 1
            out = {}
            frames.put((running, dict(activeHook=hook)))
            if manual == 1:
                frames.put((running, {}))
                frames.put((running, checkpoint(7, "manual summary")))
                frames.put((idle, dict(fullyIdle=True)))
        elif self.path == "/rpc/Cancel":
            if manual == 3:
                # Refused: the compaction goes on and ends by itself.
                self.send_response(500)
                self.send_header("Content-Length", "22")
                self.end_headers()
                self.wfile.write(b'{"message": "not now"}')
                frames.put((running, {}))
                frames.put((running, checkpoint(9, "kept summary")))
                frames.put((idle, dict(fullyIdle=True)))
                return
            out = {}
            frames.put(("CASCADE_RUN_STATUS_CANCELING", dict(activeHook=hook)))
            frames.put(("CASCADE_RUN_STATUS_CANCELING", {}))
            frames.put((idle, dict(fullyIdle=True, executorMetadata=dict(
                terminationReason="EXECUTOR_TERMINATION_REASON_USER_CANCELED"))))
        elif self.path == "/rpc/UpdateAnnotations":
            if body.get("cascadeId") != sid:
                # A bare 404 means a different listener, not a missing conversation.
                self.send_response(404)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(b'{"code":"not_found"}')
                return
            if not body.get("mergeAnnotations"):
                annotations.clear()
            annotations.update(body["annotations"])
            out = {}
        elif self.path == "/rpc/Quota":
            out = {"response": {"groups": [{"displayName": "Core Pool", "buckets": [
                {"bucketId": "p-weekly", "displayName": "Weekly", "window": "weekly",
                 "remainingFraction": 0.25, "resetTime": "2026-12-25T00:00:00Z"},
                {"bucketId": "p-5h", "window": "5h", "remainingFraction": 0.0}
            ]}]}}
        else:
            self.send_response(404)
            self.end_headers()
            return
        raw = json.dumps(out).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

class DummyHandler(http.server.BaseHTTPRequestHandler):
    def log_message(self, *args):
        pass
    def do_POST(self):
        self.send_response(404)
        self.end_headers()

dummy = http.server.ThreadingHTTPServer(("127.0.0.1", 0), DummyHandler)
srv = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
threading.Thread(target=dummy.serve_forever, daemon=True).start()
threading.Thread(target=srv.serve_forever, daemon=True).start()

def handle_prompt(rid):
    send(method="session/update", params=dict(sessionId=sid, update=dict(
        sessionUpdate="tool_call", toolCallId="question", name="choose", status="pending")))
    send(method="session/update", params=dict(sessionId=sid, update=dict(
        sessionUpdate="tool_call", toolCallId="call-step-2", name="exec_cmd", status="in_progress")))
    cancelled = cancel_event.wait(timeout=5.0)
    send(method="session/update", params=dict(sessionId=sid, update=dict(
        sessionUpdate="tool_call_update", toolCallId="call-step-2",
        status="failed" if cancelled else "completed")))
    send(method="session/update", params=dict(sessionId=sid, update=dict(
        sessionUpdate="agent_message_chunk",
        content=dict(type="text", text="cancelled-step-only" if cancelled else "not-cancelled"))))
    # vocab-allow: ACP stopReason wire value
    send(id=rid, result=dict(stopReason="end_turn"))

for line in sys.stdin:
    q = json.loads(line)
    m, rid, p = q["method"], q.get("id"), q.get("params", {})
    if m == "initialize":
        send(id=rid, result=dict(
            protocolVersion=1,
            agentCapabilities=dict(sessionCapabilities=dict(fork={}, list={}, additionalDirectories={}), mcpCapabilities=dict(http=True)),
            agentInfo=dict(name="d", version="1")))
    elif m == "session/new":
        record({"new_meta": p.get("_meta")})
        send(id=rid, result=dict(sessionId=sid))
        send(method="session/update", params=dict(sessionId=sid, update=dict(
            sessionUpdate="available_commands_update", availableCommands=[dict(name="plan", description="Plan")])))
    elif m == "session/fork":
        record({"fork_meta": p.get("_meta")})
        send(id=rid, result=dict(sessionId="s-forked-1"))
    elif m == "session/list":
        send(id=rid, result={"sessions":[{"sessionId": sid, "cwd":"/tmp", **annotations}]})
        if waiting:
            turn, text = waiting
            if text is None:
                waiting = None
                send(id=turn, result=dict(stopReason="end_turn"))
            else:
                waiting = (turn, None)
                if text == "automatic":
                    frames.put((running, {}))
                    frames.put((running, checkpoint(5, "automatic summary")))
                    frames.put((idle, dict(fullyIdle=True)))
                else:
                    frames.put((idle, dict(fullyIdle=True, mainTrajectoryUpdate=dict(lastStepError=dict(shortError="Summary unavailable")))))
    elif m == "session/set_title":
        send(id=rid, error={"code":-32601,"message":"Method not found: session/set_title"})
    elif m == "session/prompt":
        text = p["prompt"][0]["text"]
        record({"prompt": text})
        has_steps = True
        frames.put((running, dict(activeHook=hook)))
        if text == "go":
            time.sleep(.005)
            frames.put((running, {}))
            threading.Thread(target=handle_prompt, args=(rid,), daemon=True).start()
        elif text in ("automatic", "failed"):
            # The host releases the stream only after it sees in_progress.
            waiting = (rid, text)
        else:
            send(id=rid, error=dict(code=-32602, message="Unexpected text prompt"))
    elif m == "session/close":
        send(id=rid, result={})
"#;

    let tmp = tempfile::tempdir().unwrap();
    let script = tmp.path().join("donor.py");
    let journal = tmp.path().join("journal.jsonl");
    std::fs::write(&script, SIDECAR_DONOR).unwrap();
    let compaction = json!({
        "stream_path": "/rpc/Stream",
        "send_path": "/rpc/Send",
        "cancel_path": "/rpc/Cancel",
        "metadata_path": "/rpc/Metadata",
        "session_field": "cascadeId",
        "stream_session_field": "conversationId",
        "subscriber_field": "subscriberId",
        "session_file": "{session_id}.db",
        "send_body": {"items":[{"item":{"slashCommand":{"info":{"name":"compact"}}}}],"blocking":false,"propagateError":true},
        "steps_count_pointer": "/numSteps",
        "hook": "context_summary",
        "checkpoint": "CORTEX_STEP_TYPE_CHECKPOINT",
        "done": "CORTEX_STEP_STATUS_DONE",
        "running": "CASCADE_RUN_STATUS_RUNNING",
        "canceling": "CASCADE_RUN_STATUS_CANCELING",
        "idle": "CASCADE_RUN_STATUS_IDLE",
        "frame": {"update":"/update",
            "hook":"/activeHook/hookName","status":"/status","error":"/mainTrajectoryUpdate/lastStepError/shortError","steps":"/mainTrajectoryUpdate/stepsUpdate/steps",
            "indices":"/mainTrajectoryUpdate/stepsUpdate/indices","after":"/contextWindowUsage/estimatedTokensUsed",
            "after_estimated":"/contextWindowUsage/estimatedAfterCompaction"},
        "step": {"type":"/type","status":"/status","summary":"/checkpoint/sessionSummary",
            "first":"/checkpoint/includedStepIndexStart","last":"/checkpoint/includedStepIndexEnd",
            "input":"/metadata/modelUsage/inputTokens","cached":"/metadata/modelUsage/cacheReadTokens",
            "output":"/metadata/modelUsage/responseOutputTokens","started":"/metadata/startedAt",
            "completed":"/metadata/completedAt"},
    });
    let cfg = json!({"targets": [{
        "id": "bridged",
        "harness_label": "Bridged",
        "acp_version": 1,
        "transport": "local",
        "command": ["python3", "-u", &script],
        "env": {"SYNTH_JOURNAL": &journal},
        "setup_meta": {
            "namespace": "vendor_ns",
            "disable_builtin_tools_on_mcp_key": "disableBuiltInTools",
            "force_eager_mcp_tools_key": "forceAllToolsEager",
            "eager_mcp_servers_key": "eagerMcpServers",
            "additional_roots_key": "additionalRoots",
            "fork_point_key": "forkPoint"
        },
        "sidecar_rpc": {
            "token_env": "SYNTH_SIDECAR_TOKEN",
            "token_header": "x-synth-csrf",
            "headers": {"Connect-Protocol-Version": "1"},
            "compaction": compaction,
            "title": {
                "path": "/rpc/UpdateAnnotations",
                "session_field": "cascadeId",
                "annotations_field": "annotations",
                "title_field": "title",
                "merge_field": "mergeAnnotations"
            },
            "step_cancel": {
                "steps_path": "/rpc/Steps",
                "exclude_tools":["choose"],
                "cancel_path": "/rpc/CancelSteps",
                "session_field": "cascadeId",
                "steps_pointer": "/steps",
                "tool_id_pointer": "/metadata/toolCall/id",
                "indices_field": "stepIndices"
            },
            "quota": {
                "path": "/rpc/Quota",
                "groups_pointer": "/response/groups",
                "group_label_pointer": "/displayName",
                "buckets_pointer": "/buckets",
                "id_pointer": "/bucketId",
                "label_pointer": "/displayName",
                "window_pointer": "/window",
                "remaining_fraction_pointer": "/remainingFraction",
                "reset_time_pointer": "/resetTime"
            }
        }
    }]});
    std::fs::write(tmp.path().join("targets.json"), cfg.to_string()).unwrap();

    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acpx", "open", "--config"])
        .arg(tmp.path().join("targets.json"))
        .arg("bridged/default")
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
        _child: child,
    };

    peer.send(init_request()).await;
    let init = peer.until(|v| v["id"] == 7).await;
    let init_res = &init.last().unwrap()["result"];
    assert_eq!(init_res["capabilities"]["quota"], json!({}));
    assert_eq!(init_res["capabilities"]["session"]["title"], json!({}));
    let synth_list = init_res["capabilities"]["_meta"]["roger.synthesis"]["synthesized"]
        .as_array()
        .unwrap();
    assert!(synth_list.contains(&json!("tool_call/cancel")));
    assert!(synth_list.contains(&json!("quota/status")));

    peer.send(json!({
        "jsonrpc": "2.0",
        "id": 8,
        "method": "session/new",
        "params": {
            "cwd": "/tmp",
            "additionalDirectories": ["/tmp/extra"],
            "mcpServers": [{"type": "http", "name": "host_tools", "url": "http://127.0.0.1:9/mcp"}]
        }
    }))
    .await;
    let setup_frames = peer.until(|v| v["method"] == "quota/status_update").await;
    let quota_note = setup_frames.last().unwrap();
    assert_eq!(quota_note["params"]["pools"][0]["poolId"], "p-weekly");
    assert_eq!(
        quota_note["params"]["pools"][0]["label"],
        "Core Pool (weekly)"
    );
    assert_eq!(
        quota_note["params"]["pools"][0]["meters"][0]["usedPercent"],
        75.0
    );
    assert_eq!(quota_note["params"]["pools"][1]["state"], "exhausted");

    let turn = |id: i64, text: &str| {
        let mut p = prompt(id, text, &format!("sidecar-{id}"));
        p["params"]["sessionId"] = json!("s-sidecar-1");
        p
    };
    let offered = |v: &Value| {
        let u = &v["params"]["update"];
        u["sessionUpdate"] == "available_commands_update"
            && u["availableCommands"].as_array().is_some_and(|commands| {
                commands.iter().any(|c| c["name"] == "plan")
                    && commands.iter().any(|c| c["name"] == "compact")
            })
    };
    if !peer.seen.iter().any(offered) {
        let announced =
            tokio::time::timeout(std::time::Duration::from_secs(3), peer.until(offered)).await;
        assert!(
            announced.is_ok(),
            "no compact command alongside plan: {:#?}",
            peer.seen
        );
    }
    let cmds =
        &peer.seen.iter().find(|v| offered(v)).unwrap()["params"]["update"]["availableCommands"];
    let compact: Vec<_> = cmds
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["name"] == "compact")
        .collect();
    assert_eq!(compact.len(), 1);
    assert!(compact[0].get("input").is_none());

    peer.send(turn(93, "/compact")).await;
    let empty = peer.stopped().await;
    assert!(
        empty
            .iter()
            .any(|f| f["params"]["update"]["title"] == "Nothing to compact yet.")
    );
    assert_eq!(
        empty.last().unwrap()["params"]["update"]["stopReason"],
        "end_turn"
    );

    peer.send(json!({"jsonrpc":"2.0","id":81,"method":"quota/status","params":{}}))
        .await;
    let q_reply = peer.until(|v| v["id"] == 81).await;
    assert_eq!(
        q_reply.last().unwrap()["result"]["pools"][0]["poolId"],
        "p-weekly"
    );

    peer.send(json!({
        "jsonrpc": "2.0",
        "id": 82,
        "method": "session/fork",
        "params": {"sessionId": "s-sidecar-1", "cwd": "/tmp", "cursorId": "step-3"}
    }))
    .await;
    peer.until(|v| v["id"] == 82).await;

    peer.send(json!({"jsonrpc":"2.0","id":83,"method":"session/set_title",
        "params":{"sessionId":"missing-session","title":"Missing"}}))
        .await;
    let missing = peer.until(|v| v["id"] == 83).await;
    let error = &missing.last().unwrap()["error"];
    assert_eq!(error["code"], -32002);
    assert_eq!(error["data"]["sessionId"], "missing-session");
    peer.send(json!({"jsonrpc":"2.0","id":84,"method":"session/set_title",
        "params":{"sessionId":"s-sidecar-1","title":"N1 — native"}}))
        .await;
    assert_eq!(
        peer.until(|v| v["id"] == 84).await.last().unwrap()["result"],
        json!({"title":"N1 — native"})
    );

    peer.send(json!({
        "jsonrpc": "2.0",
        "id": 9,
        "method": "session/prompt",
        "params": {"sessionId": "s-sidecar-1", "idempotencyKey": "k-sc-1", "prompt": [{"type": "text", "text": "go"}]}
    }))
    .await;
    let tool_frames = peer
        .until(|v| {
            v["method"] == "session/update"
                && v["params"]["update"]["sessionUpdate"] == "tool_call_update"
                && v["params"]["update"]["status"] == "in_progress"
        })
        .await;
    let question = tool_frames
        .iter()
        .find(|v| v["params"]["update"]["toolCallId"] == "question")
        .unwrap();
    assert!(
        question["params"]["update"]["capabilities"]
            .get("cancel")
            .is_none()
    );
    assert_eq!(
        tool_frames.last().unwrap()["params"]["update"]["capabilities"],
        json!({"cancel": {}})
    );

    // Unknown toolCallId returns -32602 without calling CancelSteps
    peer.send(json!({
        "jsonrpc": "2.0",
        "id": 91,
        "method": "tool_call/cancel",
        "params": {"sessionId": "s-sidecar-1", "toolCallId": "nonexistent"}
    }))
    .await;
    let bad_cancel = peer.until(|v| v["id"] == 91).await;
    assert_eq!(bad_cancel.last().unwrap()["error"]["code"], -32602);

    // Known toolCallId resolves index [2] and cancels just that step
    peer.send(json!({
        "jsonrpc": "2.0",
        "id": 92,
        "method": "tool_call/cancel",
        "params": {"sessionId": "s-sidecar-1", "toolCallId": "call-step-2"}
    }))
    .await;
    let ok_cancel = peer.until(|v| v["id"] == 92).await;
    assert_eq!(ok_cancel.last().unwrap()["result"], json!({}));

    let _settled = peer
        .until(|v| {
            v["method"] == "session/update"
                && v["params"]["update"]["sessionUpdate"] == "state_update"
                && v["params"]["update"]["stopReason"] == "end_turn"
        })
        .await;
    assert!(
        peer.seen
            .iter()
            .any(|f| { f["params"]["update"]["content"]["text"] == "cancelled-step-only" }),
        "{:#?}",
        peer.seen
    );

    peer.send(json!({"jsonrpc":"2.0","id":94,"method":"session/list","params":{"cwd":"/tmp"}}))
        .await;
    let listed = peer.until(|v| v["id"] == 94).await;
    let native_row = &listed.last().unwrap()["result"]["sessions"][0];
    assert_eq!(native_row["sessionId"], "s-sidecar-1");
    assert_eq!(native_row["title"], "N1 — native");
    assert_eq!(native_row["tags"], json!(["keep"]));

    let phase = |v: &Value| v["params"]["update"]["sessionUpdate"] == "compaction_update";
    assert!(
        !peer.seen.iter().any(phase),
        "short hook or replayed checkpoint"
    );
    let mut ids = std::collections::HashSet::new();
    for (id, text, status, summary) in [
        (100, "automatic", "completed", "automatic summary"),
        (101, "/compact", "completed", "manual summary"),
        (102, "/compact", "cancelled", ""),
        (103, "failed", "failed", ""),
        (104, "/compact", "completed", "kept summary"),
    ] {
        let start = peer.seen.len();
        peer.send(turn(id, text)).await;
        peer.until(phase).await;
        if text != "/compact" {
            // Release the checkpoint first, then its ACP turn. The two
            // transports otherwise race, and the prompt can settle first.
            peer.send(json!({"jsonrpc":"2.0","id":id+10,"method":"session/list","params":{}}))
                .await;
            peer.until(phase).await;
            if status == "completed" {
                peer.until(|f| f["params"]["update"]["sessionUpdate"] == "notice")
                    .await;
            }
            peer.send(json!({"jsonrpc":"2.0","id":id+20,"method":"session/list","params":{}}))
                .await;
        } else if status == "cancelled" || id == 104 {
            peer.send(json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s-sidecar-1"}})).await;
        }
        peer.stopped().await;
        let events = &peer.seen[start..];
        let updates: Vec<_> = events
            .iter()
            .filter(|f| phase(f))
            .map(|f| &f["params"]["update"])
            .collect();
        assert_eq!(updates.len(), 2, "{events:#?}");
        assert_eq!(updates[0]["status"], "in_progress");
        let key = updates[0]["compactionId"].as_str().unwrap();
        assert!(!key.is_empty() && ids.insert(key.to_owned()));
        assert_eq!(updates[1]["compactionId"], key);
        assert_eq!(updates[1]["status"], status);
        if status == "completed" {
            assert_eq!(
                updates[1]["summary"],
                json!([{"type":"text","text":summary}])
            );
        } else if status == "failed" {
            assert_eq!(updates[1]["error"], "Summary unavailable");
        }
        if text == "automatic" {
            assert!(events.iter().any(|f| {
                let u = &f["params"]["update"];
                u["sessionUpdate"] == "notice"
                    && u["title"].as_str().is_some_and(|t| {
                        ["5 steps", "35.2k", "19.9k", "670"]
                            .iter()
                            .all(|part| t.contains(part))
                    })
            }));
        }
        if text == "/compact" {
            let receipts: Vec<_> = events.iter().filter(|f| f["id"] == id).collect();
            assert_eq!(receipts.len(), 1);
            assert!(receipts[0]["result"]["messageId"].is_string());
            let reason = if status == "cancelled" {
                "cancelled"
            } else {
                "end_turn"
            };
            assert_eq!(
                events.last().unwrap()["params"]["update"]["stopReason"],
                reason
            );
        }
    }

    let logged: Vec<Value> = std::fs::read_to_string(&journal)
        .unwrap()
        .lines()
        .map(|l| serde_json::from_str(l).unwrap())
        .collect();
    assert_eq!(
        logged[0]["new_meta"]["vendor_ns"],
        json!({
            "disableBuiltInTools": true,
            "forceAllToolsEager": true,
            "eagerMcpServers": ["host_tools"],
            "additionalRoots": ["/tmp/extra"]
        })
    );
    assert!(
        logged
            .iter()
            .any(|r| r["fork_meta"]["vendor_ns"]["forkPoint"] == json!({"messageId": "step-3"}))
    );
    assert!(!logged.iter().any(|v| v["prompt"] == "/compact"));
    let bodies = |path: &str| {
        logged
            .iter()
            .filter(|v| v["http"] == path)
            .map(|v| v["body"].clone())
            .collect::<Vec<_>>()
    };
    let request = json!({"cascadeId":"s-sidecar-1", "blocking":false, "propagateError":true,
        "items":[{"item":{"slashCommand":{"info":{"name":"compact"}}}}]});
    assert_eq!(
        bodies("/rpc/Send"),
        [request.clone(), request.clone(), request]
    );
    let cancel = json!({"cascadeId":"s-sidecar-1"});
    assert_eq!(bodies("/rpc/Cancel"), [cancel.clone(), cancel]);
    let cancel_calls: Vec<&Value> = logged
        .iter()
        .filter(|r| r["http"] == "/rpc/CancelSteps")
        .collect();
    assert_eq!(cancel_calls.len(), 1);
    assert_eq!(
        cancel_calls[0]["body"],
        json!({"cascadeId": "s-sidecar-1", "stepIndices": [2]})
    );
}
