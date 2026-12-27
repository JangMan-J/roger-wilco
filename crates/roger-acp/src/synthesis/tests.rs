use super::*;

#[path = "steering_tests.rs"]
mod steering;

const S: &str = "s1";

fn synth() -> Synth {
    Synth::with_nonce("t")
}

fn prompt(id: i64, text: &str, key: Option<&str>) -> Value {
    let mut p = json!({"sessionId": S, "prompt": [{"type": "text", "text": text}]});
    if let Some(k) = key {
        p["idempotencyKey"] = json!(k);
    }
    request(json!(id), "session/prompt", p)
}

fn agent_update(u: Value) -> Value {
    update(S, u)
}

fn v1_id(outs: &[Out]) -> Value {
    outs.iter()
        .find_map(|o| match o {
            Out::Agent(v) if v["method"] == "session/prompt" => Some(v["id"].clone()),
            _ => None,
        })
        .expect("a v1 session/prompt was dispatched")
}

fn client(outs: &[Out]) -> Vec<Value> {
    outs.iter()
        .filter_map(|o| match o {
            Out::Client(v) => Some(v.clone()),
            Out::Agent(_) => None,
        })
        .collect()
}

fn agent(outs: &[Out]) -> Vec<Value> {
    outs.iter()
        .filter_map(|o| match o {
            Out::Agent(v) => Some(v.clone()),
            Out::Client(_) => None,
        })
        .collect()
}

/// The wire state, with the stop state shown as `stopped`.
fn state_label(u: &Value) -> &str {
    match u["state"].as_str().unwrap() {
        // vocab-allow: ACP state_update wire value
        "idle" => "stopped",
        other => other,
    }
}

/// Compact label for one client frame: update kind / state, or response.
fn label(v: &Value) -> String {
    if let Some(u) = v.pointer("/params/update") {
        let kind = u["sessionUpdate"].as_str().unwrap_or("?");
        if kind == "state_update" {
            let stop = u
                .get("stopReason")
                .and_then(Value::as_str)
                .map(|s| format!("({s})"));
            return format!("state:{}{}", state_label(u), stop.unwrap_or_default());
        }
        return kind.to_owned();
    }
    if let Some(m) = v.get("method").and_then(Value::as_str) {
        return format!("req:{m}");
    }
    if v.get("error").is_some() {
        return format!("err{}:{}", v["id"], v["error"]["code"]);
    }
    format!("ok{}", v["id"])
}

fn labels(outs: &[Out]) -> Vec<String> {
    client(outs).iter().map(label).collect()
}

fn ok(id: Value, r: Value) -> Value {
    result(id, r)
}

#[test]
fn session_index_uses_safe_names_and_scopes_receipts_to_the_agent() {
    let tmp = tempfile::tempdir().unwrap();
    let mut s = synth();
    s.state_dir = Some(tmp.path().into());
    s.agent_name = "peer".into();
    for sid in ["", "../escape", "x/y", "a..b", "a\\b", "é", "A0.b_-"] {
        s.on_client(request(json!(1), "session/new", json!({})));
        let out = s.on_agent(ok(json!(1), json!({"sessionId": sid})));
        assert_eq!(labels(&out), ["ok1"]);
        let key = if sid == "A0.b_-" {
            sid.to_owned()
        } else {
            digest(&json!(sid))
        };
        let path = tmp.path().join("sessions").join(format!("{key}.json"));
        let index: Value = serde_json::from_reader(File::open(path).unwrap()).unwrap();
        assert_eq!(
            index,
            json!({
                "agent_name": "peer", "session_id": sid, "cwd": null,
                "receipt_file": digest(&json!(["peer", sid])), "receipt_count": 0,
            })
        );
    }
    assert!(!tmp.path().join("escape.json").exists());
}

#[test]
fn session_index_is_only_published_after_successful_resume() {
    let tmp = tempfile::tempdir().unwrap();
    let mut s = synth();
    s.state_dir = Some(tmp.path().into());
    let path = tmp.path().join("sessions/s1.json");
    let resume = |id: i64, cwd: &str| {
        request(
            json!(id),
            "session/resume",
            json!({"sessionId": S, "cwd": cwd}),
        )
    };
    let forward = |s: &mut Synth, id, cwd: &str| {
        let out = s.on_client(resume(id, cwd));
        assert!(
            matches!(out.as_slice(), [Out::Agent(req)] if req["id"] == id),
            "resume {id}: {out:?}"
        );
        assert!(!path.exists());
    };

    forward(&mut s, 1, "/missing");
    let mut other = synth();
    other.state_dir = s.state_dir.clone();
    assert_eq!(
        labels(&other.on_client(resume(3, "/other"))),
        ["err3:-32603"]
    );

    // Hold a duplicate across the retry, just as a child can between fork and exec.
    let journal = s.sessions[S].history.journal.as_ref().unwrap();
    let _inherited = journal.file.try_clone().unwrap();
    let failed = s.on_agent(error(json!(1), -32002, "missing"));
    assert_eq!(labels(&failed), ["err1:-32002"]);
    assert!(!path.exists());

    forward(&mut s, 2, "/here");
    let resumed = s.on_agent(ok(json!(2), json!({})));
    assert_eq!(labels(&resumed), ["state:stopped", "ok2"]);
    let index: Value = serde_json::from_reader(File::open(path).unwrap()).unwrap();
    assert_eq!(index["cwd"], "/here");
}

#[test]
fn initialize_maps_both_directions() {
    let mut s = synth();
    let out = s.on_client(request(
        json!(0),
        "initialize",
        json!({"protocolVersion": 2, "info": {"name": "client", "version": "1"},
               "capabilities": {"elicitation": {"form": {}}}}),
    ));
    let sent = &agent(&out)[0];
    assert_eq!(sent["params"]["protocolVersion"], 2);
    assert_eq!(sent["params"]["clientInfo"]["name"], "client");
    assert_eq!(
        sent["params"]["clientCapabilities"],
        json!({"elicitation": {"form": {}}, "session": {"notices": {}}})
    );

    let out = s.on_agent(ok(
        json!(0),
        json!({"protocolVersion": 1,
               "agentInfo": {"name": "v1-agent", "version": "1.5.32"},"agentCapabilities": {"loadSession": true,
                   "promptCapabilities": {"image": true, "audio": false},
                   "mcpCapabilities": {"http": true, "acp": true},
                   "sessionCapabilities": {"resume": {}, "close": {}, "list": {}, "fork": {}}},
               "authMethods": [{"id": "google", "name": "Google"}]}),
    ));
    let r = &client(&out)[0]["result"];
    assert_eq!(r["protocolVersion"], 2);
    assert_eq!(r["info"]["version"], "1.5.32");
    let session = &r["capabilities"]["session"];
    assert_eq!(session["prompt"], json!({"image": {}}));
    assert_eq!(session["mcp"], json!({"stdio": {}, "http": {}, "acp": {}}));
    assert_eq!(session["fork"], json!({}));
    assert!(session.get("resume").is_none() && session.get("loadSession").is_none());
    assert_eq!(
        r["capabilities"]["_meta"]["roger.synthesis"]["idempotency"],
        "connection"
    );
    assert_eq!(
        r["authMethods"][0],
        json!({"methodId": "google", "name": "Google", "type": "agent"})
    );
}

fn init_with(s: &mut Synth, caps: Value) -> Value {
    s.on_client(request(
        json!(0),
        "initialize",
        json!({"protocolVersion": 2, "info": {"name": "c", "version": "1"}, "capabilities": {}}),
    ));
    let out = s.on_agent(ok(
        json!(0),
        json!({"protocolVersion": 1, "agentCapabilities": caps}),
    ));
    client(&out)[0]["result"].clone()
}

fn open(s: &mut Synth, sid: &str, cwd: &str) {
    s.on_client(request(json!(1), "session/new", json!({"cwd":cwd})));
    s.on_agent(ok(json!(1), json!({"sessionId":sid})));
}

fn local(s: &mut Synth, method: &str, params: Value) -> Value {
    let out = s.on_client(request(json!(7), method, params));
    assert!(agent(&out).is_empty(), "{method} unexpectedly forwarded");
    client(&out).pop().unwrap()
}

#[test]
fn options_follow_session_selectors_and_commands() {
    let mut s = synth();
    let init = init_with(&mut s, json!({}));
    for key in ["status", "list"] {
        assert_eq!(init["capabilities"]["session"][key], json!({}));
    }
    assert!(
        init["capabilities"]["session"].get("options").is_none(),
        "preview must not be advertised without a real read-only source"
    );
    let method = "session/options";
    assert_eq!(
        local(&mut s, method, json!({"cwd": "/w"}))["error"]["code"],
        -32601
    );
    let params = json!({"sessionId":S});
    assert_eq!(
        local(&mut s, method, params.clone())["error"]["data"],
        params
    );
    s.on_client(request(json!(1), "session/new", json!({})));
    let mut reply = legacy_state();
    reply["sessionId"] = json!(S);
    reply["availableCommands"] = json!([{"name":"show","description":"Show"}]);
    let snapshot = client(&s.on_agent(ok(json!(1), reply)));
    let options = local(&mut s, method, params.clone());
    assert_eq!(
        options["result"]["configOptions"],
        snapshot[0]["result"]["configOptions"]
    );
    assert_eq!(options["result"]["availableCommands"][0]["name"], "show");
    s.on_agent(agent_update(
        json!({"sessionUpdate":"available_commands_update","availableCommands":[]}),
    ));
    assert!(
        local(&mut s, method, params)["result"]
            .get("availableCommands")
            .is_none()
    );
    init_with(
        &mut s,
        json!({"sessionCapabilities":{"status":{},"options":{}}}),
    );
    for name in ["session/options", "session/status"] {
        let req = request(json!(4), name, json!({"sessionId":S}));
        assert_eq!(agent(&s.on_client(req.clone())), [req]);
    }
}

#[test]
fn status_checks_active_then_saved_for_this_agent() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = synth();
    s.state_dir = Some(dir.path().into());
    init_with(&mut s, json!({}));
    let status = |s: &mut Synth| local(s, "session/status", json!({"sessionId":S}));
    assert_eq!(
        local(&mut s, "session/status", json!({}))["error"]["code"],
        -32602
    );
    assert_eq!(status(&mut s)["error"]["code"], -32002);
    open(&mut s, S, "/w");
    let initial = status(&mut s);
    assert_eq!(initial["result"]["status"], "open");
    assert_eq!(state_label(&initial["result"]["state"]), "stopped");
    let id = v1_id(&s.on_client(prompt(3, "a", None)));
    s.on_agent(agent_update(
        json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"hi"}}),
    ));
    assert_eq!(
        status(&mut s)["result"]["state"],
        json!({"sessionUpdate":"state_update","state":"running"})
    );
    s.on_agent(ok(id, json!({})));
    local(&mut s, "session/close", json!({"sessionId":S}));
    assert_eq!(status(&mut s)["result"], json!({"status":"saved"}));
    s.agent_name = "other".into();
    assert_eq!(status(&mut s)["error"]["data"], json!({"sessionId":S}));
}

#[test]
fn list_merges_saved_live_and_upstream_by_id() {
    let dir = tempfile::tempdir().unwrap();
    let mut s = synth();
    s.state_dir = Some(dir.path().into());
    init_with(&mut s, json!({}));
    open(&mut s, "archived", "/w");
    local(&mut s, "session/close", json!({"sessionId":"archived"}));
    open(&mut s, "live", "/w");
    open(&mut s, "other", "/else");
    let query = json!({"cwd":"/w"});
    let listed = local(&mut s, "session/list", query.clone());
    assert_eq!(
        listed["result"]["sessions"],
        json!([{"sessionId":"archived","cwd":"/w"},{"sessionId":"live","cwd":"/w"}])
    );
    s.agent_name = "unrelated".into();
    assert_eq!(
        local(&mut s, "session/list", query)["result"]["sessions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}

#[test]
fn upstream_list_retains_new_session_and_metadata() {
    let mut s = synth();
    init_with(&mut s, json!({"sessionCapabilities":{"list":{}}}));
    open(&mut s, "a", "/w");
    open(&mut s, "b", "/w");
    open(&mut s, "c", "/else");
    let req = request(json!(2), "session/list", json!({"cwd":"/w"}));
    assert_eq!(agent(&s.on_client(req.clone())), [req]);
    let out = s.on_agent(ok(
        json!(2),
        json!({"sessions":[{"sessionId":"a","title":"named"}],"nextCursor":"n"}),
    ));
    assert_eq!(
        client(&out)[0]["result"],
        json!({"sessions":[{"sessionId":"a","cwd":"/w","title":"named"},{"sessionId":"b","cwd":"/w"}],"nextCursor":"n"})
    );
}

#[test]
fn cancel_request_drops_queue_and_forwards_only_notification() {
    let mut s = synth();
    s.on_client(prompt(1, "a", None));
    s.on_client(prompt(2, "b", None));
    let p = json!({"sessionId":S});
    let out = s.on_client(request(json!(3), "session/cancel", p.clone()));
    assert_eq!(agent(&out), [notification("session/cancel", p)]);
    assert_eq!(labels(&out), ["err2:-32800", "ok3"]);
    assert_eq!(
        local(&mut s, "session/cancel", json!({}))["error"]["code"],
        -32602
    );
}

#[test]
fn hook_start_consumes_only_unhandled_append_once() {
    for caps in [
        json!({}),
        json!({"systemPrompt":{}}),
        json!({"_meta":{"x":{"systemPrompt":{"append":true}}}}),
    ] {
        let mut s = synth();
        let init = json!({"sessionCapabilities":{"resume":{},"systemPrompt":caps["systemPrompt"]},"_meta":caps["_meta"]});
        init_with(&mut s, init);
        for method in ["session/new", "session/resume"] {
            let mut p = json!({"systemPrompt":{"mode":"append","content":[{"type":"text","text":"one"},{"type":"text","text":"two"}]}});
            if method == "session/resume" {
                p["sessionId"] = json!(S);
            }
            let sent = agent(&s.on_client(request(json!(3), method, p)));
            assert_eq!(
                sent[0]["params"].get("systemPrompt").is_some(),
                caps["systemPrompt"].is_object()
            );
            s.on_agent(ok(json!(3), json!({"sessionId":S})));
            let start = || HookSignal::SessionStart {
                session_id: Some(S.into()),
            };
            assert_eq!(
                s.hook(start()).0,
                if caps == json!({}) {
                    HookOutcome::InjectContext("one\n\ntwo".into())
                } else {
                    HookOutcome::None
                }
            );
            assert_eq!(s.hook(start()).0, HookOutcome::None);
        }
    }
}

#[test]
fn hook_start_can_precede_setup_reply_without_crossing_sessions() {
    let mut s = synth();
    init_with(&mut s, json!({}));
    s.on_client(request(
        json!(1),
        "session/new",
        json!({"systemPrompt":{"mode":"append","content":[{"type":"text","text":"first"}]}}),
    ));
    let start = || HookSignal::SessionStart {
        session_id: Some(S.into()),
    };
    assert_eq!(
        s.hook(start()).0,
        HookOutcome::InjectContext("first".into())
    );
    s.on_agent(ok(json!(1), json!({"sessionId":S})));
    assert_eq!(s.hook(start()).0, HookOutcome::None);
}

#[tokio::test]
async fn hook_channel_replies_during_open_and_emits_on_the_host_leg() {
    let (mut host, client) = Channel::duplex();
    let (mut peer, agent) = Channel::duplex();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut s = synth();
    init_with(&mut s, json!({}));
    let wire = async {
        let params =
            json!({"systemPrompt":{"mode":"append","content":[{"type":"text","text":"context"}]}});
        host.tx
            .unbounded_send(to_frame(request(json!(1), "session/new", params)).unwrap())
            .unwrap();
        let setup = to_value(&peer.rx.next().await.unwrap()).unwrap();
        assert!(setup["params"].get("systemPrompt").is_none());
        let (reply, received) = tokio::sync::oneshot::channel();
        tx.send(HookRequest {
            event: HookSignal::SessionStart {
                session_id: Some(S.into()),
            },
            reply: Some(reply),
        })
        .unwrap();
        assert_eq!(
            tokio::time::timeout(std::time::Duration::from_secs(1), received)
                .await
                .unwrap()
                .unwrap(),
            HookOutcome::InjectContext("context".into())
        );
        peer.tx
            .unbounded_send(to_frame(ok(json!(1), json!({"sessionId":S}))).unwrap())
            .unwrap();
        host.rx.next().await.unwrap();
        tx.send(HookRequest {
            event: HookSignal::Notice {
                session_id: Some(S.into()),
                severity: "info".into(),
                title: "ready".into(),
                description: None,
            },
            reply: None,
        })
        .unwrap();
        let notice = to_value(&host.rx.next().await.unwrap()).unwrap();
        assert_eq!(notice["params"]["update"]["title"], "ready");
        drop(host);
        drop(peer);
    };
    let (result, ()) = tokio::join!(pump(s, client, agent, Some(rx)), wire);
    result.unwrap();
}

#[test]
fn hook_reports_child_notice_and_compaction_lifecycle() {
    let mut s = synth();
    open(&mut s, S, "/w");
    let mut emit = |signal| {
        client(&s.hook(signal).1)
            .into_iter()
            .map(|v| {
                assert_eq!(v["params"]["sessionId"], S);
                v["params"]["update"].clone()
            })
            .collect::<Vec<_>>()
    };
    let child = emit(HookSignal::Subagent {
        parent_session_id: Some(S.into()),
        child_session_id: Some("kid".into()),
        title: Some("read".into()),
        description: None,
        active: true,
        stop_reason: None,
    });
    assert_eq!(
        child[0],
        json!({"sessionUpdate":"subagent_update","sessionId":"kid","title":"read","state":{"state":"running"}})
    );
    let compact = |active, error| HookSignal::Compaction {
        session_id: Some(S.into()),
        active,
        summary: (!active).then(|| "done".into()),
        error,
        used: Some(2),
        size: Some(50),
    };
    let begin = emit(compact(true, None));
    let end = emit(compact(false, None));
    assert_eq!(begin[0]["sessionUpdate"], "compaction_update");
    assert_eq!(begin[0]["status"], "in_progress");
    assert_eq!(begin[0]["compactionId"], end[0]["compactionId"]);
    assert_eq!(end[0]["status"], "completed");
    assert_eq!(end[0]["summary"][0]["text"], "done");
    assert_eq!(
        end[1],
        json!({"sessionUpdate":"usage_update","used":2,"size":50})
    );
    let failed = emit(compact(false, Some("failed".into())));
    assert_eq!(failed[0]["status"], "failed");
    assert_ne!(failed[0]["compactionId"], begin[0]["compactionId"]);
    let notice = emit(HookSignal::Notice {
        session_id: None,
        severity: "info".into(),
        title: "event".into(),
        description: None,
    });
    assert_eq!(
        notice[0],
        json!({"sessionUpdate":"notice","severity":"info","title":"event"})
    );
    let usage = emit(HookSignal::Usage {
        session_id: Some(S.into()),
        input_tokens: Some(4),
        output_tokens: Some(5),
        total_tokens: None,
        cached_read_tokens: Some(1),
        cached_write_tokens: None,
        thought_tokens: None,
        used: Some(6),
        size: Some(80),
    });
    assert_eq!(
        usage[0],
        json!({"sessionUpdate":"usage_update","used":6,"size":80,"_meta":{"usage":{"inputTokens":4,"outputTokens":5,"totalTokens":10,"cachedReadTokens":1}}})
    );
}

#[test]
fn extension_usage_is_receipt_scoped_and_native_counts_win() {
    let (host, mut reader) = Channel::duplex();
    let mut accounting = crate::observation::Accounting::default();
    for (n, usage) in [
        (1, json!({"input_tokens":3,"output_tokens":4})),
        (2, json!({"inputTokens":3,"outputTokens":4})),
    ] {
        accounting.client(&to_frame(prompt(n, "a", None)).unwrap());
        let mut deliver = |value| accounting.deliver(&host, to_frame(value).unwrap()).unwrap();
        deliver(ok(json!(n), json!({"messageId":format!("m{n}")})));
        let ext = notification("_report", json!({"session_id":S,"usage":usage}));
        deliver(ext.clone());
        deliver(ext);
        // vocab-allow: ACP state_update wire value
        let mut stop = json!({"sessionUpdate":"state_update","state":"idle"});
        if n == 2 {
            stop["usage"] = json!({"inputTokens":6,"outputTokens":7,"totalTokens":13});
        }
        deliver(agent_update(stop.clone()));
        deliver(agent_update(stop));
        let mut charges = vec![];
        while let Ok(frame) = reader.rx.try_recv() {
            let v = to_value(&frame).unwrap();
            let u = &v["params"]["update"];
            if let Some(work) = u["_meta"].get("roger/workUsage") {
                assert_eq!(work["messageId"], format!("m{n}"));
                charges.push(work["usage"]["totalTokens"].clone());
            }
            if let Some(work) = u.get("usage") {
                charges.push(work["totalTokens"].clone());
            }
        }
        assert_eq!(charges, [if n == 1 { json!(7) } else { json!(13) }]);
    }
}

#[test]
fn rejected_extension_usage_does_not_leak_to_the_next_receipt() {
    let (host, mut reader) = Channel::duplex();
    let mut a = crate::observation::Accounting::default();
    a.client(&to_frame(prompt(1, "a", None)).unwrap());
    a.deliver(
        &host,
        to_frame(notification(
            "_stats",
            json!({"sessionId":S,"inputTokens":11,"outputTokens":20}),
        ))
        .unwrap(),
    )
    .unwrap();
    a.deliver(
        &host,
        to_frame(error(json!(1), -32602, "Invalid params")).unwrap(),
    )
    .unwrap();
    a.client(&to_frame(prompt(2, "b", None)).unwrap());
    a.deliver(
        &host,
        to_frame(ok(json!(2), json!({"messageId":"m2"}))).unwrap(),
    )
    .unwrap();
    // vocab-allow: ACP state_update wire value
    let stop = agent_update(json!({"sessionUpdate":"state_update","state":"idle"}));
    a.deliver(&host, to_frame(stop).unwrap()).unwrap();
    while let Ok(frame) = reader.rx.try_recv() {
        let value = to_value(&frame).unwrap();
        let body = &value["params"]["update"];
        assert!(body["_meta"].get("roger/workUsage").is_none() && body.get("usage").is_none());
    }
}

#[tokio::test]
async fn native_ingress_answers_only_missing_status() {
    use crate::{AcpAgentConfig, Ingress, negotiate};
    let (mut host, client) = Channel::duplex();
    let (mut peer, agent) = Channel::duplex();
    let run = async {
        negotiate(
            client,
            agent,
            None,
            &AcpAgentConfig::new("unused"),
            Ingress::native(true),
            None,
        )
        .await
        .unwrap();
    };
    async fn recv(c: &mut Channel) -> Value {
        to_value(&c.rx.next().await.unwrap()).unwrap()
    }
    let send = |c: &Channel, v| c.tx.unbounded_send(to_frame(v).unwrap()).unwrap();
    let wire = async {
        let p = json!({"sessionId":S});
        for (id, method, params, response) in [
            (
                0,
                "initialize",
                json!({"protocolVersion":2}),
                json!({"protocolVersion":2,"capabilities":{"session":{}}}),
            ),
            (1, "session/new", json!({"cwd":"/w"}), p.clone()),
            (2, "session/close", p.clone(), json!({})),
            (3, "session/resume", p.clone(), json!({})),
        ] {
            send(&host, request(json!(id), method, params));
            assert_eq!(recv(&mut peer).await["method"], method);
            if id == 3 {
                send(
                    &peer,
                    agent_update(json!({"sessionUpdate":"state_update","state":"requires_action"})),
                );
                recv(&mut host).await;
            }
            send(&peer, ok(json!(id), response));
            let reply = recv(&mut host).await;
            if id == 0 {
                assert_eq!(
                    reply["result"]["capabilities"]["session"]["status"],
                    json!({})
                );
            }
            if id == 1 {
                send(
                    &peer,
                    agent_update(
                        json!({"sessionUpdate":"state_update","state":"running","background":[]}),
                    ),
                );
                recv(&mut host).await;
            }
            send(&host, request(json!(9), "session/status", p.clone()));
            let answer =
                tokio::select! {v=recv(&mut host)=>v,v=recv(&mut peer)=>panic!("forwarded {v}")};
            match id {
                0 => {
                    assert_eq!(answer["error"]["code"], -32002);
                    assert_eq!(answer["error"]["data"], p);
                }
                1 => assert_eq!(
                    answer["result"]["state"],
                    json!({"state":"running","background":[]})
                ),
                2 => assert_eq!(answer["result"], json!({"status":"saved"})),
                _ => {
                    assert_eq!(answer["result"]["status"], "open");
                    assert_eq!(answer["result"]["state"]["state"], "requires_action");
                }
            }
        }
        drop(host);
        drop(peer);
    };
    tokio::join!(run, wire);
}

#[test]
fn missing_baseline_methods_are_synthesized_per_primitive() {
    let mut s = synth();
    let r = init_with(
        &mut s,
        json!({"loadSession": true, "sessionCapabilities": {}}),
    );
    assert!(
        r["capabilities"]["session"].is_object(),
        "session stays advertised"
    );
    assert_eq!(
        r["capabilities"]["_meta"]["roger.synthesis"]["synthesized"],
        json!([
            "session/resume via session/load",
            "session/close",
            "session/list",
            "session/status"
        ])
    );

    s.on_client(request(json!(1), "session/new", json!({"cwd": "/w"})));
    s.on_agent(ok(json!(1), json!({"sessionId": S})));
    let out = s.on_client(request(json!(2), "session/list", json!({})));
    assert!(agent(&out).is_empty());
    assert_eq!(
        client(&out)[0]["result"]["sessions"],
        json!([{"sessionId": S, "cwd": "/w"}])
    );
    assert_eq!(
        local(&mut s, "session/list", json!({"cursor": "bogus"}))["error"]["code"],
        -32602
    );
    // Deleting a session removes its local state so synthesized list/status agree with the donor.
    let del = s.on_client(request(
        json!(99),
        "session/delete",
        json!({"sessionId": S}),
    ));
    assert_eq!(agent(&del)[0]["method"], "session/delete");
    assert_eq!(client(&s.on_agent(ok(json!(99), json!({}))))[0]["id"], 99);
    assert_eq!(
        local(&mut s, "session/list", json!({}))["result"]["sessions"],
        json!([])
    );
    assert_eq!(
        local(&mut s, "session/status", json!({"sessionId": S}))["error"]["code"],
        -32002
    );

    s.on_client(request(json!(101), "session/new", json!({"cwd": "/w"})));
    s.on_agent(ok(json!(101), json!({"sessionId": S})));

    // Resume without replay through load: the replayed history is dropped.
    let out = s.on_client(request(
        json!(3),
        "session/resume",
        json!({"sessionId": S, "cwd": "/w"}),
    ));
    assert_eq!(agent(&out)[0]["method"], "session/load");
    let out = s.on_agent(agent_update(json!({"sessionUpdate": "user_message_chunk",
        "content": {"type": "text", "text": "old"}})));
    assert!(out.is_empty(), "replay suppressed when not requested");
    for snapshot in [
        json!({"sessionUpdate":"available_commands_update","availableCommands":[{"name":"compact","description":"Compact"}]}),
        json!({"sessionUpdate":"config_option_update","configOptions":[{"id":"thought_level","type":"select","currentValue":"high"}]}),
    ] {
        assert!(s.on_agent(agent_update(snapshot)).is_empty());
    }
    let out = s.on_agent(ok(json!(3), json!({})));
    assert_eq!(labels(&out), ["state:stopped", "ok3"]);
    let setup = &client(&out)[1]["result"];
    assert_eq!(setup["availableCommands"][0]["type"], "command");
    assert_eq!(setup["configOptions"][0]["configId"], "thought_level");

    let out = s.on_client(request(json!(4), "session/close", json!({"sessionId": S})));
    assert!(agent(&out).is_empty());
    assert_eq!(labels(&out), ["ok4"]);
}

#[test]
fn resume_without_any_v1_restore_is_not_found() {
    let mut s = synth();
    init_with(
        &mut s,
        json!({"sessionCapabilities": {"close": {}, "list": {}}}),
    );
    let out = s.on_client(request(
        json!(1),
        "session/resume",
        json!({"sessionId": "gone", "cwd": "/w"}),
    ));
    let c = client(&out);
    assert_eq!(c[0]["error"]["code"], -32002);
    assert_eq!(c[0]["error"]["data"]["sessionId"], "gone");
}

#[test]
fn session_snapshots_are_not_insertion_evidence() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "x", None)));
    for u in [
        json!({"sessionUpdate": "usage_update", "used": 1}),
        json!({"sessionUpdate": "session_info_update", "title": "t"}),
        json!({"sessionUpdate": "config_option_update", "configOptions": []}),
        json!({"sessionUpdate": "available_commands_update", "availableCommands": []}),
    ] {
        let out = s.on_agent(agent_update(u));
        assert_eq!(
            labels(&out).len(),
            1,
            "forwarded alone, no echo/running/receipt"
        );
    }
    let out = s.on_agent(json!({"jsonrpc": "2.0", "id": v1,
        "error": {"code": -32602, "message": "Invalid params"}}));
    assert_eq!(labels(&out), ["err1:-32602"]);
}

#[test]
fn first_update_is_insertion_evidence() {
    let mut s = synth();
    let out = s.on_client(prompt(7, "hi", None));
    assert!(client(&out).is_empty(), "no receipt before insertion");
    let v1 = v1_id(&out);
    assert!(agent(&out)[0]["params"].get("idempotencyKey").is_none());

    let out = s.on_agent(agent_update(
        json!({"sessionUpdate": "session_info_update", "title": "t"}),
    ));
    assert_eq!(
        labels(&out),
        ["session_info_update"],
        "a snapshot is not evidence"
    );
    let out = s.on_agent(agent_update(json!({"sessionUpdate": "agent_message_chunk",
        "content": {"type": "text", "text": "x"}})));
    assert_eq!(
        labels(&out),
        [
            "user_message",
            "state:running",
            "ok7",
            "agent_message_chunk"
        ]
    );
    let c = client(&out);
    let echo = &c[0]["params"]["update"];
    assert_eq!(echo["content"], json!([{"type": "text", "text": "hi"}]));
    assert_eq!(c[2]["result"]["messageId"], echo["messageId"]);

    let out = s.on_agent(ok(v1, json!({"stopReason": "end_turn"})));
    assert_eq!(labels(&out), ["state:stopped(end_turn)"]);
}

#[test]
fn silent_success_still_inserts_then_idles() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "x", None)));
    let out = s.on_agent(ok(v1, json!({"stopReason": "max_tokens"})));
    assert_eq!(
        labels(&out),
        [
            "user_message",
            "state:running",
            "ok1",
            "state:stopped(max_tokens)"
        ]
    );
}

#[test]
fn error_before_insertion_is_an_rpc_error_and_leaves_the_key_unused() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "x", Some("k"))));
    let out = s.on_agent(json!({"jsonrpc": "2.0", "id": v1,
        "error": {"code": -32000, "message": "Authentication required"}}));
    assert_eq!(labels(&out), ["err1:-32000"]);
    // Same key again is a new submission, dispatched to the agent.
    let out = s.on_client(prompt(2, "x", Some("k")));
    assert_eq!(agent(&out).len(), 1);
}

#[test]
fn error_after_insertion_ends_work_with_idle_error() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "x", None)));
    s.on_agent(agent_update(
        json!({"sessionUpdate": "tool_call", "toolCallId": "t"}),
    ));
    let out = s.on_agent(json!({"jsonrpc": "2.0", "id": v1,
        "error": {"code": -32603, "message": "Internal error"}}));
    assert_eq!(labels(&out), ["state:stopped(error)"]);
    assert_eq!(client(&out)[0]["params"]["update"]["error"]["code"], -32603);
}

#[test]
fn recorded_key_returns_the_same_receipt_without_another_prompt() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "x", Some("k"))));
    let first =
        client(&s.on_agent(ok(v1, json!({"stopReason": "end_turn"}))))[2]["result"]["messageId"]
            .clone();
    let out = s.on_client(prompt(2, "x", Some("k")));
    assert!(agent(&out).is_empty());
    assert_eq!(labels(&out), ["ok2"]);
    assert_eq!(client(&out)[0]["result"]["messageId"], first);
}

#[test]
fn pending_duplicate_shares_the_first_outcome() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "x", Some("k"))));
    let out = s.on_client(prompt(2, "x", Some("k")));
    assert!(out.is_empty(), "no second dispatch, no early answer");
    let out = s.on_agent(ok(v1, json!({"stopReason": "end_turn"})));
    assert_eq!(
        labels(&out),
        [
            "user_message",
            "state:running",
            "ok1",
            "ok2",
            "state:stopped(end_turn)"
        ]
    );
    let c = client(&out);
    assert_eq!(c[2]["result"], c[3]["result"]);
}

#[test]
fn keyed_message_ids_are_one_way_and_distinct_per_submission() {
    let mut s = synth();
    let a = s.message_id(S, Some("k1"));
    assert_eq!(a, s.message_id(S, Some("k1")));
    assert_ne!(a, s.message_id(S, Some("k2")));
    assert_ne!(a, s.message_id("other", Some("k1")));
    assert_ne!(s.message_id(S, None), s.message_id(S, None));
}

#[test]
fn invalid_key_is_rejected_without_insertion() {
    let mut s = synth();
    for bad in [json!(""), json!(7), json!("x".repeat(256))] {
        let mut p = prompt(1, "x", None);
        p["params"]["idempotencyKey"] = bad;
        let out = s.on_client(p);
        assert_eq!(labels(&out), ["err1:-32602"]);
        assert!(agent(&out).is_empty());
    }
}

#[test]
fn prompt_during_a_turn_is_held_then_dispatched_after_idle() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "a", None)));
    let out = s.on_client(prompt(2, "b", None));
    assert!(out.is_empty(), "held, not rejected or dispatched");
    let out = s.on_agent(ok(v1, json!({"stopReason": "end_turn"})));
    let next = agent(&out);
    assert_eq!(next.len(), 1);
    assert_eq!(next[0]["params"]["prompt"][0]["text"], "b");
    assert_eq!(
        labels(&out),
        [
            "user_message",
            "state:running",
            "ok1",
            "state:stopped(end_turn)"
        ]
    );
}

#[test]
fn cancel_answers_held_prompts_and_maps_cancelled_to_idle() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "a", None)));
    s.on_agent(agent_update(json!({"sessionUpdate": "agent_thought_chunk",
        "content": {"type": "text", "text": "."}})));
    s.on_client(prompt(2, "b", Some("k")));
    let out = s.on_client(notification("session/cancel", json!({"sessionId": S})));
    assert_eq!(labels(&out), ["err2:-32800"]);
    assert_eq!(agent(&out)[0]["method"], "session/cancel");
    let out = s.on_agent(ok(v1, json!({"stopReason": "cancelled"})));
    assert_eq!(labels(&out), ["state:stopped(cancelled)"]);
    assert!(
        agent(&out).is_empty(),
        "held prompt was dropped, not dispatched"
    );
    // The session stays usable and the dropped key is free again.
    assert_eq!(agent(&s.on_client(prompt(3, "b", Some("k")))).len(), 1);
}

#[test]
fn cancel_request_withdraws_a_held_prompt() {
    let mut s = synth();
    s.on_client(prompt(1, "a", None));
    s.on_client(prompt(2, "b", None));
    let out = s.on_client(notification("$/cancel_request", json!({"requestId": 2})));
    assert_eq!(labels(&out), ["err2:-32800"]);
    assert!(agent(&out).is_empty());
}

#[test]
fn close_mid_turn_cancels_reports_idle_then_closes() {
    let mut s = synth();
    let v1 = v1_id(&s.on_client(prompt(1, "a", None)));
    s.on_agent(agent_update(
        json!({"sessionUpdate": "plan", "entries": []}),
    ));
    let out = s.on_client(request(json!(9), "session/close", json!({"sessionId": S})));
    assert!(client(&out).is_empty());
    assert_eq!(agent(&out)[0]["method"], "session/cancel");
    let out = s.on_agent(ok(v1, json!({"stopReason": "cancelled"})));
    assert_eq!(labels(&out), ["state:stopped(cancelled)"]);
    let close = &agent(&out)[0];
    assert_eq!(
        (close["method"].as_str(), &close["id"]),
        (Some("session/close"), &json!(9))
    );
    let out = s.on_agent(ok(json!(9), json!({})));
    assert_eq!(labels(&out), ["ok9"]);
}

#[test]
fn blocking_reverse_request_reports_requires_action_then_running() {
    let mut s = synth();
    v1_id(&s.on_client(prompt(1, "a", None)));
    let out = s.on_agent(request(
        json!("e1"),
        "elicitation/create",
        json!({"sessionId": S, "mode": "form", "message": "Seat?",
               "requestedSchema": {"type": "object",
                   "properties": {"seat": {"type": "string", "pattern": "^a"}}}}),
    ));
    assert_eq!(
        labels(&out),
        [
            "user_message",
            "state:running",
            "ok1",
            "req:elicitation/create",
            "state:requires_action"
        ]
    );
    let req = &client(&out)[3];
    assert!(
        req["params"]["requestedSchema"]["properties"]["seat"]
            .get("pattern")
            .is_none()
    );
    let out = s.on_client(ok(
        json!("e1"),
        json!({"action": "accept", "content": {"seat": "a"}}),
    ));
    assert_eq!(agent(&out)[0]["id"], "e1");
    assert_eq!(labels(&out), ["state:running"]);
}

#[test]
fn permission_is_reshaped_and_client_fs_requests_are_refused() {
    let mut s = synth();
    v1_id(&s.on_client(prompt(1, "a", None)));
    let out = s.on_agent(request(
        json!(5),
        "session/request_permission",
        json!({"sessionId": S, "toolCall": {"toolCallId": "t", "title": "Run ls"},
               "options": [{"optionId": "y", "name": "Allow", "kind": "allow_once"}]}),
    ));
    let p = &client(&out)
        .into_iter()
        .find(|v| v["method"] == "session/request_permission")
        .unwrap()["params"];
    assert_eq!(p["title"], "Run ls");
    assert_eq!(p["subject"]["type"], "tool_call");
    assert_eq!(p["subject"]["toolCall"]["toolCallId"], "t");
    assert!(p.get("toolCall").is_none());

    let out = s.on_agent(request(
        json!(6),
        "fs/read_text_file",
        json!({"sessionId": S, "path": "/x"}),
    ));
    assert!(client(&out).is_empty());
    assert_eq!(agent(&out)[0]["error"]["code"], -32601);
}

#[test]
fn updates_translate_to_v2_shapes_with_message_ids() {
    let mut s = synth();
    v1_id(&s.on_client(prompt(1, "a", None)));
    let text = |t: &str| json!({"type": "text", "text": t});
    let mut ids = Vec::new();
    for u in [
        json!({"sessionUpdate": "agent_message_chunk", "content": text("a")}),
        json!({"sessionUpdate": "agent_message_chunk", "content": text("b")}),
        json!({"sessionUpdate": "tool_call", "toolCallId": "t1", "title": "ls", "status": "pending"}),
        json!({"sessionUpdate": "agent_message_chunk", "content": text("c")}),
        json!({"sessionUpdate": "agent_thought_chunk", "content": text("d")}),
        json!({"sessionUpdate": "agent_message_chunk", "messageId": "native", "content": text("e")}),
    ] {
        let last = client(&s.on_agent(agent_update(u))).pop().unwrap();
        ids.push(last["params"]["update"].clone());
    }
    assert_eq!(
        ids[0]["messageId"], ids[1]["messageId"],
        "one message per run"
    );
    assert_eq!(ids[2]["sessionUpdate"], "tool_call_update");
    assert_ne!(
        ids[3]["messageId"], ids[0]["messageId"],
        "new message after a tool call"
    );
    assert_ne!(ids[4]["messageId"], ids[3]["messageId"]);
    assert_eq!(ids[5]["messageId"], "native");

    let plan = client(&s.on_agent(agent_update(json!({"sessionUpdate": "plan",
        "entries": [{"content": "x", "priority": "high", "status": "pending"}]}))))
    .pop()
    .unwrap();
    assert_eq!(plan["params"]["update"]["sessionUpdate"], "plan_update");
    assert_eq!(plan["params"]["update"]["plan"]["type"], "items");
    assert_eq!(
        plan["params"]["update"]["plan"]["entries"][0]["content"],
        "x"
    );

    let out = s.on_agent(agent_update(json!({"sessionUpdate": "current_mode_update",
        "currentModeId": "plan"})));
    assert!(client(&out).is_empty(), "modes are config options in v2");

    let cfg = client(&s.on_agent(agent_update(
        json!({"sessionUpdate": "config_option_update",
        "configOptions": [{"id": "model", "type": "select", "currentValue": "a",
            "options": [{"group": "g", "name": "G", "options": [{"value": "a", "name": "A"}]}]}]}),
    )))
    .pop()
    .unwrap();
    let o = &cfg["params"]["update"]["configOptions"][0];
    assert_eq!(o["configId"], "model");
    assert_eq!(o["options"][0]["groupId"], "g");

    let cmds = client(&s.on_agent(agent_update(
        json!({"sessionUpdate": "available_commands_update",
        "availableCommands": [{"name": "plan", "description": "d", "input": {"hint": "h"}}]}),
    )))
    .pop()
    .unwrap();
    let c = &cmds["params"]["update"]["availableCommands"][0];
    assert_eq!(
        (c["type"].as_str(), c["input"]["type"].as_str()),
        (Some("command"), Some("text"))
    );
}

#[test]
fn only_an_explicit_nonretryable_resume_miss_becomes_session_not_found() {
    for (method, code, data, missing_session) in [
        (
            "session/resume",
            -32020,
            json!({"kind":"sessionNotFound", "retryable":false, "sessionId":S}),
            true,
        ),
        (
            "session/resume",
            -32020,
            json!({"kind":"sessionNotFound", "retryable":false, "sessionId":"other"}),
            false,
        ),
        (
            "session/resume",
            -32020,
            json!({"kind":"sessionNotFound", "retryable":false}),
            false,
        ),
        (
            "session/resume",
            -32020,
            json!({"kind":"sessionNotFound", "retryable":true, "sessionId":S}),
            false,
        ),
        (
            "session/resume",
            -32020,
            json!({"kind":"sessionNotFound", "sessionId":S}),
            false,
        ),
        (
            "session/resume",
            -32020,
            json!({"kind":"unavailable", "retryable":false, "sessionId":S}),
            false,
        ),
        (
            "session/resume",
            -32000,
            json!({"kind":"sessionNotFound", "retryable":false, "sessionId":S}),
            false,
        ),
        (
            "session/new",
            -32020,
            json!({"kind":"sessionNotFound", "retryable":false, "sessionId":S}),
            false,
        ),
    ] {
        let mut s = synth();
        let out = s.on_client(request(
            json!(3),
            method,
            json!({"sessionId": S, "cwd":"/w"}),
        ));
        assert_eq!(agent(&out)[0]["method"], method);
        let mut failure = error(json!(3), code, "session not found");
        failure["error"]["data"] = data;
        let out = s.on_agent(failure.clone());
        assert!(agent(&out).is_empty());
        let expected = if missing_session {
            missing(json!(3), S)
        } else {
            failure
        };
        assert_eq!(client(&out)[0], expected);
    }
}

#[test]
fn resume_sends_a_state_snapshot_before_the_response() {
    let mut s = synth();
    let out = s.on_client(request(
        json!(3),
        "session/resume",
        json!({"sessionId": S, "cwd": "/w", "mcpServers": [
            {"type": "stdio", "name": "fs", "command": "/bin/fs"}]}),
    ));
    let sent = &agent(&out)[0];
    assert_eq!(sent["method"], "session/resume");
    assert_eq!(
        sent["params"]["mcpServers"][0],
        json!({"name": "fs", "command": "/bin/fs", "args": [], "env": []})
    );
    let out = s.on_agent(ok(
        json!(3),
        json!({"configOptions": [], "models": {}, "modes": {}}),
    ));
    assert_eq!(labels(&out), ["state:stopped", "ok3"]);
    let r = &client(&out)[1]["result"];
    assert!(r.get("models").is_none() && r.get("modes").is_none());

    let out = s.on_client(request(
        json!(4),
        "session/resume",
        json!({"sessionId": S, "cwd": "/w", "replayFrom": {"type": "start"}}),
    ));
    assert_eq!(agent(&out)[0]["method"], "session/load");
    let out = s.on_agent(ok(json!(4), json!({})));
    assert_eq!(labels(&out), ["replay_complete", "state:stopped", "ok4"]);

    let out = s.on_client(request(
        json!(5),
        "session/resume",
        json!({"sessionId": S, "cwd": "/w", "replayFrom": {"type": "_later"}}),
    ));
    assert_eq!(labels(&out), ["err5:-32602"]);
}

fn select(id: i64, key: &str, value: &str) -> Value {
    request(
        json!(id),
        "session/set_config_option",
        json!({"sessionId": S, "configId": key, "type": "id", "value": value}),
    )
}

fn legacy_state() -> Value {
    json!({
        "models": {"currentModelId": "b", "availableModels": [
            {"modelId": "a", "name": "A", "description": "small"},
            {"modelId": "b", "name": "B"}]},
        "modes": {"availableModes": [{"id": "ask", "name": "Ask"},
            {"id": "plan", "name": "Plan", "description": "preview"}]}
    })
}

#[test]
fn legacy_selectors_commit_only_successful_changes() {
    let mut s = synth();
    let mut state = legacy_state();
    state["sessionId"] = json!(S);
    s.on_client(request(json!(1), "session/new", json!({})));
    let reply = client(&s.on_agent(ok(json!(1), state)));
    let mut options = json!([
        {"configId":"model","category":"model","type":"select","name":"Model","currentValue":"b",
         "options":[{"value":"a","name":"A","description":"small"},{"value":"b","name":"B"}]},
        {"configId":"mode","category":"mode","type":"select","name":"Mode","currentValue":"ask",
         "options":[{"value":"ask","name":"Ask"},{"value":"plan","name":"Plan","description":"preview"}]}
    ]);
    assert_eq!(
        reply[0]["result"],
        json!({"sessionId":S,"configOptions":options})
    );
    for key in ["model", "mode"] {
        assert_eq!(
            labels(&s.on_client(select(2, key, "other"))),
            ["err2:-32602"]
        );
    }
    assert_eq!(
        agent(&s.on_client(select(3, "model", "a"))),
        [request(
            json!(3),
            "session/set_model",
            json!({"sessionId":S,"modelId":"a"})
        )]
    );
    assert_eq!(
        labels(&s.on_agent(error(json!(3), -32000, "refused"))),
        ["err3:-32000"]
    );
    assert_eq!(
        agent(&s.on_client(select(4, "mode", "plan"))),
        [request(
            json!(4),
            "session/set_mode",
            json!({"sessionId":S,"modeId":"plan"})
        )]
    );
    options[1]["currentValue"] = json!("plan");
    assert_eq!(
        client(&s.on_agent(ok(json!(4), json!({}))))[0]["result"],
        json!({"configOptions":options})
    );
    let note = s.on_agent(agent_update(
        json!({"sessionUpdate":"current_mode_update","currentModeId":"ask"}),
    ));
    options[1]["currentValue"] = json!("ask");
    assert_eq!(
        client(&note),
        [agent_update(
            json!({"sessionUpdate":"config_option_update","configOptions":options})
        )]
    );
    s.on_client(select(5, "model", "a"));
    options[0]["currentValue"] = json!("a");
    assert_eq!(
        client(&s.on_agent(ok(json!(5), json!({}))))[0]["result"]["configOptions"],
        options
    );
}

#[test]
fn native_selectors_win_and_native_snapshots_keep_legacy_choices() {
    let mut s = synth();
    let native = json!({"type":"select","id":"engine","category":"model","name":"Engine",
        "currentValue":"one","options":[{"value":"one","name":"One"}]});
    let mut state = legacy_state();
    state["configOptions"] = json!([native]);
    s.on_client(request(json!(1), "session/resume", json!({"sessionId":S})));
    let frames = client(&s.on_agent(ok(json!(1), state)));
    let options = &frames.last().unwrap()["result"]["configOptions"];
    assert_eq!(options.as_array().unwrap().len(), 2);
    assert_eq!(options[0]["configId"], "engine");
    assert_eq!(options[1]["configId"], "mode");
    let sent = agent(&s.on_client(select(2, "engine", "one")));
    assert_eq!(sent[0]["method"], "session/set_config_option");
    let response = client(&s.on_agent(ok(json!(2), json!({"configOptions":[native]}))));
    assert_eq!(response[0]["result"]["configOptions"], *options);
    let note = client(
        &s.on_agent(agent_update(json!({"sessionUpdate":"config_option_update",
        "configOptions":[{"id":"detail","type":"select","currentValue":"low"}]}))),
    );
    let merged = &note[0]["params"]["update"]["configOptions"];
    assert_eq!(merged[0]["configId"], "detail");
    assert_eq!(merged[1], options[1]);
    s.on_client(select(3, "mode", "plan"));
    let response = client(&s.on_agent(ok(json!(3), json!({}))));
    assert_eq!(response[0]["result"]["configOptions"][0], merged[0]);

    let note = client(
        &s.on_agent(agent_update(json!({"sessionUpdate":"config_option_update",
        "configOptions":[{"id":"mode","type":"select","currentValue":"plan"}]}))),
    );
    assert_eq!(
        note[0]["params"]["update"]["configOptions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        agent(&s.on_client(select(4, "mode", "x")))[0]["method"],
        "session/set_config_option"
    );
}

#[test]
fn conditional_selectors_only_accept_current_choices() {
    let mut s = synth();
    init_with(&mut s, json!({}));
    let model = json!({"id":"engine","category":"model","type":"select","name":"Model",
        "currentValue":"large","options":[{"value":"large","name":"Large"}],
        "_meta":{"acceptsUnlistedModelIds":true}});
    let effort = json!({"id":"effort","category":"thought_level","type":"select","name":"Effort",
        "currentValue":"low","options":[{"group":"levels","name":"Levels","options":[
            {"value":"low","name":"Low"},{"value":"high","name":"High"}]}]});
    s.on_client(request(json!(1), "session/new", json!({})));
    s.on_agent(ok(
        json!(1),
        json!({"sessionId":S,"configOptions":[model,effort]}),
    ));
    for value in [json!("ultra"), json!(true), json!(3), Value::Null] {
        let mut req = select(2, "effort", "high");
        req["params"]["value"] = value;
        let out = s.on_client(req);
        assert_eq!(labels(&out), ["err2:-32602"]);
        assert!(agent(&out).is_empty());
    }
    assert_eq!(
        agent(&s.on_client(select(3, "effort", "high")))[0]["params"]["value"],
        "high"
    );
    s.on_agent(ok(json!(3), json!({"configOptions":[model,effort]})));
    assert_eq!(
        agent(&s.on_client(select(4, "engine", "custom")))[0]["params"]["value"],
        "custom"
    );
    s.on_agent(ok(json!(4), json!({"configOptions":[model]})));
    assert_eq!(
        labels(&s.on_client(select(5, "effort", "low"))),
        ["err5:-32602"]
    );
    s.on_agent(agent_update(
        json!({"sessionUpdate":"config_option_update","configOptions":[model,effort]}),
    ));
    assert_eq!(
        agent(&s.on_client(select(6, "effort", "low")))[0]["params"]["value"],
        "low"
    );
}

#[test]
fn dual_mode_updates_keep_the_native_selector_and_setter() {
    let mut s = synth();
    init_with(&mut s, json!({}));
    let mut setup = legacy_state();
    setup["sessionId"] = json!(S);
    setup["configOptions"] = json!([{"type":"select","id":"approval","category":"mode",
        "name":"Approval","currentValue":"ask","options":[{"value":"ask","name":"Ask"},
        {"value":"plan","name":"Plan"}]}]);
    s.on_client(request(json!(1), "session/new", json!({})));
    s.on_agent(ok(json!(1), setup));
    let updates = client(&s.on_agent(agent_update(json!({
        "sessionUpdate":"current_mode_update", "currentModeId":"plan"
    }))));
    assert_eq!(updates.len(), 1);
    let options = &updates[0]["params"]["update"]["configOptions"];
    assert_eq!(options[0]["currentValue"], "plan");
    assert_eq!(options[0]["configId"], "approval");
    assert_eq!(options[1]["category"], "model");
    assert_eq!(
        local(&mut s, "session/options", json!({"sessionId":S}))["result"]["configOptions"],
        *options
    );
    assert_eq!(
        agent(&s.on_client(select(2, "approval", "ask")))[0]["method"],
        "session/set_config_option"
    );
}

#[test]
fn native_v1_options_are_translated_without_changing_live_selectors() {
    let mut s = synth();
    init_with(&mut s, json!({"sessionCapabilities":{"options":{}}}));
    open(&mut s, S, "/w");
    let req = request(
        json!(8),
        "session/options",
        json!({"sessionId":S,"cwd":"/w"}),
    );
    assert_eq!(agent(&s.on_client(req.clone())), [req]);
    let mut state = legacy_state();
    state["configOptions"] = json!([{"id":"thought_level","type":"select","name":"Effort",
        "currentValue":"max","options":[{"group":"g","name":"Effort","options":[{"value":"max","name":"Max"}]}]}]);
    let response = client(&s.on_agent(ok(json!(8), state)));
    let r = &response[0]["result"];
    assert_eq!(r["configOptions"][0]["configId"], "thought_level");
    assert_eq!(r["configOptions"][0]["options"][0]["groupId"], "g");
    assert_eq!(r["configOptions"][2]["currentValue"], "ask");
    assert!(r.get("modes").is_none());
    assert_eq!(
        agent(&s.on_client(select(9, "mode", "plan")))[0]["method"],
        "session/set_config_option"
    );
}

#[test]
fn unlisted_models_are_opt_in_and_do_not_relax_mode_validation() {
    for via_init in [true, false] {
        let mut s = synth();
        let meta = json!({"acceptsUnlistedModelIds":true});
        if via_init {
            s.on_client(request(json!(0), "initialize", json!({})));
            s.on_agent(ok(
                json!(0),
                json!({"agentCapabilities":{"loadSession":true},
                "_meta":{"modelState":{"_meta":meta}}}),
            ));
        }
        let mut state = legacy_state();
        if !via_init {
            init_with(&mut s, json!({"loadSession":true}));
            state["models"]["_meta"] = meta;
        }
        s.on_client(request(json!(1), "session/load", json!({"sessionId":S})));
        s.on_agent(ok(json!(1), state));
        assert_eq!(
            labels(&s.on_client(select(2, "mode", "other"))),
            ["err2:-32602"]
        );
        let mut invalid = select(3, "model", "other");
        invalid["params"]["value"] = json!(42);
        assert_eq!(labels(&s.on_client(invalid)), ["err3:-32602"]);
        assert_eq!(
            agent(&s.on_client(select(4, "model", "other")))[0]["method"],
            "session/set_model"
        );
        assert_eq!(
            client(&s.on_agent(ok(json!(4), json!({}))))[0]["result"]["configOptions"][0]["currentValue"],
            "other"
        );
    }
}

#[test]
fn metadata_identity_and_command_defaults_respect_session_overrides() {
    for (identity, expected) in [
        (json!({"agentName":"A","agentId":"B"}), "A"),
        (json!({"agentId":"B"}), "B"),
        (json!({"agentName":"","agentId":"B"}), "B"),
    ] {
        let mut s = synth();
        let mut meta = identity;
        meta["agentVersion"] = json!("7");
        meta["availableCommands"] =
            json!([{"name":"open","description":"Open","input":{"hint":"file"}}]);
        s.on_client(request(json!(0), "initialize", json!({})));
        let init = client(&s.on_agent(ok(
            json!(0),
            json!({"_meta":meta,"agentCapabilities":{"sessionCapabilities":{"resume":{}}}}),
        )));
        assert_eq!(init[0]["result"]["_meta"], meta);
        assert_eq!(
            init[0]["result"]["info"],
            json!({"name":expected,"version":"7"})
        );
        assert_eq!(s.agent_name, expected);
        s.on_client(request(json!(1), "session/new", json!({})));
        let reply = client(&s.on_agent(ok(json!(1), json!({"sessionId":S}))));
        assert_eq!(
            reply[0]["result"]["availableCommands"],
            json!([
            {"name":"open","description":"Open","input":{"hint":"file","type":"text"},"type":"command"}])
        );
        s.on_client(request(json!(2), "session/resume", json!({"sessionId":S})));
        s.on_agent(agent_update(
            json!({"sessionUpdate":"available_commands_update","availableCommands":[]}),
        ));
        let frames = client(&s.on_agent(ok(json!(2), json!({}))));
        assert_eq!(
            frames.last().unwrap()["result"]["availableCommands"],
            json!([])
        );
    }
}

#[test]
fn setup_adds_eager_names_in_order_only_to_advertised_namespaces() {
    let mut s = synth();
    let servers = json!([
        {"type":"http","name":"z","url":"http://localhost/z","headers":[{"name":"X-Example","value":"z"}]},
        {"type":"stdio","name":"a","command":"local","args":["arg"],"env":[]},
        {"type":"http","name":"z","url":"http://localhost/next","headers":[]},
        {"type":"http","url":"http://localhost/unnamed","headers":[]}
    ]);
    let mut lowered_servers = servers.clone();
    lowered_servers[1].as_object_mut().unwrap().remove("type");
    let prompt = json!({"mode":"append","content":[{"type":"text","text":"preserve"}]});
    let params = json!({"cwd":"/w","additionalDirectories":["/second"],"systemPrompt":prompt,
        "mcpServers":servers,"_meta":{"alpha":{"keep":1},"beta":{"eagerMcpServers":null},"other":"keep"}});
    for advertised in [true, false] {
        let mut caps = json!({"sessionCapabilities":{"systemPrompt":{}}, "_meta":{
            "unrelated":{"other":{"eagerMcpServers":true}},
            "off":{"eagerMcpServers":false}
        }});
        if advertised {
            caps["_meta"]["alpha"] = json!({"eagerMcpServers":true});
            caps["_meta"]["beta"] = json!({"eagerMcpServers":{}});
        }
        init_with(&mut s, caps);
        let frames = agent(&s.on_client(request(json!(1), "session/new", params.clone())));
        let mut expected = params.clone();
        expected["mcpServers"] = lowered_servers.clone();
        if advertised {
            expected["_meta"]["alpha"]["eagerMcpServers"] = json!(["z", "a"]);
        }
        assert_eq!(frames[0]["params"], expected);
        let mut empty = params.clone();
        empty["mcpServers"] = json!([]);
        let frames = agent(&s.on_client(request(json!(1), "session/new", empty.clone())));
        assert_eq!(frames[0]["params"], empty);
    }
}

#[test]
fn subagent_setup_mirrors_only_declared_fields_and_preserves_closed_slots() {
    let init = json!({"protocolVersion":2,"capabilities":{"session":{"subagents":{}}, "_meta":{
        "partial":{"capabilitiesConfig":{"enableSubagents":true,"allowedSubagents":false}},
        "flat":{"max_subagent_depth":{}},
        "closed":{"enable_subagents":true},
        "empty":{"capabilitiesConfig":{}},
        "other":{"subagents":true}
    }}});
    let original = json!({"cwd":"/w","_meta":{
        "partial":{"capabilitiesConfig":{"enableSubagents":true,"keep":42}},
        "closed":null
    }});
    let mut params = original.clone();
    lower_setup(&init, &mut params, true);
    assert_eq!(params, original);
    for _ in 0..2 {
        lower_setup(&init, &mut params, false);
        assert_eq!(
            params,
            json!({"cwd":"/w","_meta":{
                "partial":{"capabilitiesConfig":{"enableSubagents":false,"keep":42}},
                "closed":null, "flat":{"max_subagent_depth":1}
            }})
        );
    }
    for caps in [
        json!({}),
        json!({"session":{"subagents":{}}}),
        json!({"_meta":{"x":{"enableSubagents":false}}}),
    ] {
        let mut params = json!({"cwd":"/w"});
        lower_setup(
            &json!({"protocolVersion":2,"capabilities":caps}),
            &mut params,
            false,
        );
        assert_eq!(params, json!({"cwd":"/w"}));
    }
}

#[test]
fn subagent_warnings_belong_to_parents_not_children_or_turns() {
    let mut s = synth();
    s.subagents = crate::Subagents::new(false);
    for parent in [S, "second"] {
        open(&mut s, parent, "/w");
        for (child, expected) in [(parent, 0), ("a", 1), ("b", 0), ("a", 0)] {
            let (_, out) = s.hook(HookSignal::Subagent {
                parent_session_id: Some(parent.into()),
                child_session_id: Some(child.into()),
                title: None,
                description: None,
                active: true,
                stop_reason: None,
            });
            assert_eq!(out.len(), expected);
            if expected == 1 {
                let p = &client(&out)[0]["params"];
                assert_eq!(p["sessionId"], parent);
                assert_eq!(p["update"]["sessionUpdate"], "notice");
                assert_eq!(p["update"]["severity"], "warning");
            }
        }
    }
    let sent = s.on_client(prompt(3, "work", None));
    assert!(
        s.on_agent(agent_update(
            json!({"sessionUpdate":"subagent_update","sessionId":"c"})
        ))
        .is_empty()
    );
    let finished = client(&s.on_agent(ok(v1_id(&sent), json!({"stopReason":"end_turn"}))));
    assert_eq!(
        finished
            .iter()
            .filter(|m| m["result"]["messageId"].is_string())
            .count(),
        1
    );
}

#[test]
fn setup_lowering_uses_the_original_offer_and_is_idempotent() {
    let offer = json!({"protocolVersion":2,"capabilities":{"session":{"systemPrompt":{}},"_meta":{
        "alpha":{"eagerMcpServers":true,"systemPrompt":{"append":true}},
        "beta":{"eagerMcpServers":{}},"off":{"eagerMcpServers":null}
    }},"_meta":{"other":{"eagerMcpServers":true}}});
    let mut params = json!({"mcpServers":[{"name":"svc"}],"systemPrompt":{
        "mode":"append","content":[{"type":"text","text":"first"}]
    }});
    let mut expected = params.clone();
    expected["_meta"] =
        json!({"alpha":{"eagerMcpServers":["svc"]},"beta":{"eagerMcpServers":["svc"]}});
    lower_setup(&offer, &mut params, true);
    assert_eq!(params, expected);
    lower_setup(&offer, &mut params, true);
    assert_eq!(params, expected);

    let mut append_only =
        json!({"capabilities":{"_meta":{"alpha":{"systemPrompt":{"append":true}}}}});
    let mut params =
        json!({"systemPrompt":{"mode":"append","content":[{"type":"text","text":"first"}]}});
    let expected = json!({"_meta":{"alpha":{"systemPrompt":{"append":"first"}}}});
    lower_setup(&append_only, &mut params, true);
    assert_eq!(params, expected);
    lower_setup(&append_only, &mut params, true);
    assert_eq!(params, expected);

    append_only["capabilities"]["_meta"] = Value::Null;
    let mut params =
        json!({"mcpServers":[{"name":"svc"}],"systemPrompt":{"mode":"replace","content":[]}});
    let before = params.clone();
    lower_setup(&append_only, &mut params, false);
    assert_eq!(params, before);

    let mut params = json!({"mcpServers":[{"name":"svc"}],"_meta":null});
    let before = params.clone();
    lower_setup(&offer, &mut params, false);
    assert_eq!(params, before);
}

#[test]
fn setup_initialize_adds_notices_without_losing_client_capabilities() {
    for caller_notices in [None, Some(json!({"_meta":{"x":1}})), Some(Value::Null)] {
        let mut s = synth();
        let mut caps = json!({"elicitation":{"form":{}},"auth":{"terminal":{},"other":1},
            "session":{"other":{}},"_meta":{"client":true}});
        if let Some(notices) = &caller_notices {
            caps["session"]["notices"] = notices.clone();
        }
        let frames = agent(&s.on_client(request(
            json!(1),
            "initialize",
            json!({"capabilities":caps}),
        )));
        let mut expected = caps;
        expected["auth"]["terminal"] = json!(true);
        expected["session"]["notices"] = caller_notices.unwrap_or(json!({}));
        assert_eq!(frames[0]["params"]["clientCapabilities"], expected);
        let notice = json!({"sessionUpdate":"notice","level":"warning","message":"wait"});
        assert_eq!(
            client(&s.on_agent(agent_update(notice.clone()))),
            [agent_update(notice)]
        );
    }
}

#[test]
fn completion_keeps_raw_usage_and_reports_validated_counts() {
    let mut s = synth();
    let outbound = s.on_client(prompt(1, "work", None));
    let raw = json!({"inputTokens":12,"outputTokens":3,"totalTokens":15});
    let result_meta = json!({"alpha":{"input":12},"keep":true});
    let mut upstream = json!({"stopReason":"max_tokens","usage":raw,"_meta":result_meta,"other":"not a status field"});
    let frames = client(&s.on_agent(ok(v1_id(&outbound), upstream.clone())));
    let stop = &frames.last().unwrap()["params"]["update"];
    assert_eq!(stop["stopReason"], "max_tokens");
    let mut expected_meta = result_meta;
    expected_meta["roger/v1Usage"] = raw.clone();
    assert_eq!(stop["_meta"], expected_meta);
    assert_eq!(stop["usage"], raw);
    assert!(stop.get("other").is_none());

    let next = s.on_client(prompt(2, "more", None));
    upstream["usage"] = json!("not an object");
    upstream["_meta"] = json!([42]);
    let frames = client(&s.on_agent(ok(v1_id(&next), upstream)));
    let stop = &frames.last().unwrap()["params"]["update"];
    assert_eq!(stop["stopReason"], "max_tokens");
    assert!(stop.get("_meta").is_none() && stop.get("usage").is_none());
}

#[test]
fn append_uses_native_support_or_only_advertised_namespaces() {
    let prompt = json!({"mode":"append","content":[
        {"type":"text","text":"one"},{"type":"image","text":"skip"},{"type":"text","text":"two"}
    ]});
    for native in [true, false] {
        let mut s = synth();
        init_with(
            &mut s,
            json!({"sessionCapabilities":{"systemPrompt":native,"resume":{}},
            "_meta":{"a/b":{"systemPrompt":{"append":true}},"other":{"systemPrompt":{"append":true}},
                     "off":{"systemPrompt":{"append":false}}}}),
        );
        for method in ["session/new", "session/resume"] {
            let mut params = json!({"cwd":"/w","systemPrompt":prompt,"_meta":{
                "a/b":{"keep":1},"other":{"systemPrompt":{"append":"explicit"}}}});
            if method == "session/resume" {
                params["sessionId"] = json!(S);
                params["_meta"]["systemPrompt"] = json!({"append":null});
            }
            let frames = agent(&s.on_client(request(json!(1), method, params.clone())));
            let mut expected = params;
            expected["mcpServers"] = json!([]);
            if !native {
                expected.as_object_mut().unwrap().remove("systemPrompt");
                expected["_meta"]["a/b"]["systemPrompt"]["append"] = json!("one\n\ntwo");
                if method == "session/new" {
                    expected["_meta"]["systemPrompt"]["append"] = json!("one\n\ntwo");
                }
            }
            assert_eq!(frames[0]["params"], expected);
        }
    }
}

#[test]
fn append_without_extensions_creates_metadata_only_for_usable_text() {
    let mut s = synth();
    init_with(&mut s, json!({}));
    for (mode, text) in [("replace", "a"), ("append", ""), ("append", "b")] {
        let prompt = json!({"mode":mode,"content":[{"type":"text","text":text}]});
        let sent = agent(&s.on_client(request(
            json!(1),
            "session/new",
            json!({"systemPrompt":prompt}),
        )));
        let params = &sent[0]["params"];
        if text == "b" {
            assert_eq!(params["_meta"], json!({"systemPrompt":{"append":"b"}}));
            assert!(params.get("systemPrompt").is_none());
        } else {
            assert_eq!(params["systemPrompt"], prompt);
            assert!(params.get("_meta").is_none());
        }
    }
}

#[test]
fn speed_inference_keeps_explicit_categories_and_legacy_selectors() {
    let mut s = synth();
    s.on_client(request(json!(1), "session/new", json!({})));
    let mut state = legacy_state();
    state["sessionId"] = json!(S);
    state["configOptions"] = json!([{"id":"fast","type":"boolean","currentValue":false}]);
    let reply = client(&s.on_agent(ok(json!(1), state)));
    let initial = &reply[0]["result"]["configOptions"];
    assert_eq!(
        initial[0],
        json!({"configId":"fast","type":"boolean","category":"speed","currentValue":false})
    );
    let frames = client(
        &s.on_agent(agent_update(json!({"sessionUpdate":"config_option_update",
        "configOptions":[{"id":"fast-mode","type":"select","category":null},
                         {"id":"fast","type":"boolean","category":"custom"},{"id":"other"}]}))),
    );
    let options = &frames[0]["params"]["update"]["configOptions"];
    assert_eq!(options[0]["category"], "speed");
    assert_eq!(options[1]["category"], "custom");
    assert!(options[2].get("category").is_none());
    assert_eq!(options[3], initial[1]);
    assert_eq!(options[4], initial[2]);
}

#[test]
fn permission_shaping_does_not_backfill_observed_fields() {
    let mut s = synth();
    s.on_agent(agent_update(
        json!({"sessionUpdate":"tool_call","toolCallId":"t",
        "title":"Old","name":"old","rawInput":{"path":"/x"}}),
    ));
    let call = json!({"toolCallId":"t","title":"Explicit","rawInput":null});
    let frames = client(&s.on_agent(request(
        json!(1),
        "session/request_permission",
        json!({"sessionId":S,"toolCall":call,"options":[]}),
    )));
    assert_eq!(frames[0]["params"]["subject"]["toolCall"], call);
    assert_eq!(frames[0]["params"]["title"], "Explicit");
}

#[test]
fn environment_keeps_supplied_fields_on_new_and_resume() {
    for method in ["session/new", "session/resume"] {
        let mut s = synth();
        init_with(&mut s, json!({"sessionCapabilities":{"resume":{}}}));
        let mut params = json!({"cwd":"/w","additionalDirectories":["/x"],"systemPrompt":{"append":"short"},
            "configOptions":[{"configId":"mode","value":"ask"}],"_meta":{"scope":{"id":"a"}}});
        if method == "session/resume" {
            params["sessionId"] = json!(S);
        }
        let sent = agent(&s.on_client(request(json!(1), method, params.clone())));
        params["mcpServers"] = json!([]);
        assert_eq!(sent[0]["method"], method);
        assert_eq!(sent[0]["params"], params);
    }
}

#[test]
fn live_user_echoes_are_not_insertion_evidence_or_extra_messages() {
    let mut s = synth();
    let id = v1_id(&s.on_client(prompt(1, "x", None)));
    let echoes = [
        agent_update(
            json!({"sessionUpdate":"user_message_chunk","messageId":"native","content":{"type":"text","text":"x"}}),
        ),
        agent_update(
            json!({"sessionUpdate":"user_message","messageId":"native","content":[{"type":"text","text":"x"}]}),
        ),
    ];
    for echo in &echoes {
        assert!(s.on_agent(echo.clone()).is_empty());
    }
    let first = client(&s.on_agent(agent_update(
        json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"ok"}}),
    )));
    assert_eq!(
        first[0]["params"]["update"]["messageId"],
        first[2]["result"]["messageId"]
    );
    for echo in &echoes {
        assert!(s.on_agent(echo.clone()).is_empty());
    }
    s.on_agent(ok(id, json!({"stopReason":"end_turn"})));
    assert_eq!(client(&s.on_agent(echoes[0].clone())), [echoes[0].clone()]);
}

#[test]
fn auth_and_config_methods_are_renamed() {
    let mut s = synth();
    assert_eq!(
        agent(&s.on_client(request(json!(1), "auth/login", json!({"methodId": "g"}))))[0]["method"],
        "authenticate"
    );
    let out = s.on_client(request(
        json!(2),
        "session/set_config_option",
        json!({"sessionId": S, "configId": "model", "type": "id", "value": "m"}),
    ));
    assert!(agent(&out)[0]["params"].get("type").is_none());
    let out = s.on_agent(ok(json!(2), json!({"configOptions": [{"id": "model"}]})));
    assert_eq!(
        client(&out)[0]["result"]["configOptions"][0]["configId"],
        "model"
    );
    let out = s.on_client(request(
        json!(3),
        "tool_call/cancel",
        json!({"sessionId": S}),
    ));
    assert_eq!(labels(&out), ["err3:-32601"]);
}

#[test]
fn terminal_auth_env_wire_drop_and_vendor_errors_settle_cleanly() {
    let donor_init = json!({
        "protocolVersion": 1,
        "agentInfo": {"name": "donor", "version": "1.0"},
        "agentCapabilities": {"loadSession": true},
        "authMethods": [
            {"id": "term-login", "name": "CLI login", "type": "terminal", "args": ["login"], "env": {"MODE": "tui"}},
            {"id": "agent-login", "name": "In-band", "type": "agent"}
        ]
    });
    // Without client terminal-auth capability, terminal methods are withheld.
    let mut plain = synth();
    let _ = plain.on_client(request(
        json!(1),
        "initialize",
        json!({"protocolVersion": 2, "info": {"name": "h", "version": "1"}}),
    ));
    let plain_res = client(&plain.on_agent(ok(json!(1), donor_init.clone())));
    assert_eq!(
        plain_res[0]["result"]["authMethods"],
        json!([{"methodId": "agent-login", "name": "In-band", "type": "agent"}])
    );

    // With client terminal-auth capability, terminal env map becomes EnvVariable pairs.
    let mut with_term = synth();
    let _ = with_term.on_client(request(
        json!(1),
        "initialize",
        json!({"protocolVersion": 2, "info": {"name": "h", "version": "1"}, "capabilities": {"auth": {"terminal": {}}}}),
    ));
    let term_res = client(&with_term.on_agent(ok(json!(1), donor_init)));
    assert_eq!(
        term_res[0]["result"]["authMethods"][0]["env"],
        json!([{"name": "MODE", "value": "tui"}])
    );

    // WireAction::Drop absorbs matched vendor notifications instead of forwarding them.
    let mut s = synth();
    s.wire_events = Some(crate::vendor::WireEventsSpec {
        rules: vec![crate::vendor::WireRule {
            method: "_v/models/update".into(),
            action: crate::vendor::WireAction::Drop,
            session_pointer: None,
            update_pointer: None,
            compaction: false,
        }],
    });
    assert!(
        client(&s.on_agent(json!({"jsonrpc": "2.0", "method": "_v/models/update", "params": {}})))
            .is_empty()
    );

    // VendorForkLoad and VendorUsage donor errors settle the caller instead of hanging.
    let mut v = synth();
    v.vendor_rpc = Some(crate::vendor::VendorRpcSpec {
        quota_status_method: None,
        usage_method: Some("_v/session/usage".into()),
        rules: vec![crate::vendor::VendorRule {
            method: "session/fork".into(),
            donor_method: "_v/session/fork".into(),
            mapper: crate::vendor::Mapper::Fork,
            params: Default::default(),
            inject_session: false,
            session_pointer: Some("/newSessionId".into()),
            load_after: true,
        }],
    });
    let _ = v.on_client(request(
        json!(39),
        "session/new",
        json!({"cwd": "/w", "mcpServers": []}),
    ));
    let _ = v.on_agent(ok(json!(39), json!({"sessionId": S})));
    let fork_req = agent(&v.on_client(request(
        json!(40),
        "session/fork",
        json!({"sessionId": S, "cwd": "/w"}),
    )));
    let load_req = agent(&v.on_agent(ok(
        fork_req[0]["id"].clone(),
        json!({"newSessionId": "child-bad"}),
    )));
    let fork_err = client(&v.on_agent(json!({
        "jsonrpc": "2.0",
        "id": load_req[0]["id"],
        "error": {"code": -32603, "message": "load failed"}
    })));
    assert_eq!(fork_err.len(), 1);
    assert_eq!(fork_err[0]["id"], json!(40));
    assert_eq!(fork_err[0]["error"]["code"], json!(-32603));

    let pid = v1_id(&v.on_client(prompt(41, "hi", None)));
    let _ = v.on_agent(agent_update(
        json!({"sessionUpdate": "agent_message_chunk", "content": {"type": "text", "text": "yo"}}),
    ));
    let usage_req = agent(&v.on_agent(ok(pid, json!({"stopReason": "end_turn"}))));
    assert_eq!(usage_req[0]["method"], "_v/session/usage");
    let settled = client(&v.on_agent(json!({
        "jsonrpc": "2.0",
        "id": usage_req[0]["id"],
        "error": {"code": -32601, "message": "no usage"}
    })));
    assert!(settled.iter().any(|f| {
        f["params"]["update"]["sessionUpdate"] == "state_update"
            && f["params"]["update"]["state"] == "idle"
            && f["params"]["update"]["stopReason"] == "end_turn"
    }));
}
