use super::*;
use std::time::Duration;

fn managed(steering: bool, read: bool) -> Synth {
    let mut link = managed::ManagedLink::new(read);
    link.v1_steering = steering;
    link.set_native_version(Some(1));
    Synth {
        managed: Some(link),
        ..synth()
    }
}

fn running(s: &mut Synth) -> Value {
    let first = v1_id(&s.on_client(prompt(1, "first", Some("first"))));
    assert_eq!(
        labels(&s.on_agent(agent_update(json!({
            "sessionUpdate":"agent_message_chunk",
            "content":{"type":"text","text":"original"}
        })))),
        [
            "user_message",
            "state:running",
            "ok1",
            "agent_message_chunk"
        ]
    );
    first
}

fn marked(id: i64, text: &str, key: Option<&str>) -> Value {
    let mut f = prompt(id, text, key);
    // with_nonce("t") issues the first native request, then this primary receipt.
    f["params"]["_meta"] = json!({managed::STEERING:"msg-t-2", "fixture.keep":true});
    f
}

fn steering(s: &mut Synth) -> Value {
    let out = s.on_client(marked(2, "steer", Some("second")));
    assert!(
        client(&out).is_empty(),
        "dispatch is not an insertion receipt"
    );
    let native = agent(&out);
    assert_eq!(
        native.len(),
        1,
        "steering must dispatch while P1 is running"
    );
    assert_eq!(native[0]["params"]["prompt"][0]["text"], "steer");
    assert!(native[0]["params"].get("idempotencyKey").is_none());
    assert_eq!(native[0]["params"]["_meta"], json!({"fixture.keep":true}));
    v1_id(&out)
}

#[test]
fn opt_in_early_steer_reply_does_not_end_the_primary_turn() {
    let mut s = managed(true, false);
    let p1 = running(&mut s);
    let p2 = steering(&mut s);
    assert_ne!(p1, p2);
    assert!(s.on_client(marked(3, "steer", Some("second"))).is_empty());
    let collision = s.on_client(marked(9, "different", Some("second")));
    assert_eq!(labels(&collision), ["err9:-32602"]);
    assert!(agent(&collision).is_empty());
    let out = s.on_agent(ok(p2, json!({"stopReason":"end_turn"})));
    assert_eq!(labels(&out), ["user_message", "ok2", "ok3"]);
    let messages = client(&out);
    let id = &messages[1]["result"]["messageId"];
    assert_eq!(messages[0]["params"]["update"]["messageId"], *id);
    assert_eq!(messages[2]["result"]["messageId"], *id);
    assert!(s.on_client(prompt(5, "third", Some("third"))).is_empty());
    let end = s.on_agent(ok(p1, json!({"stopReason":"end_turn"})));
    assert_eq!(labels(&end), ["state:stopped(end_turn)"]);
    assert_eq!(agent(&end)[0]["params"]["prompt"][0]["text"], "third");
    let again = s.on_client(marked(6, "steer", Some("second")));
    assert!(agent(&again).is_empty());
    assert_eq!(client(&again)[0]["result"]["messageId"], *id);
}

#[test]
fn opt_in_late_steer_reply_defers_primary_idle() {
    let mut s = managed(true, false);
    let p1 = running(&mut s);
    let p2 = steering(&mut s);
    assert!(
        s.on_agent(ok(p1, json!({"stopReason":"end_turn"})))
            .is_empty()
    );
    let out = s.on_agent(ok(p2.clone(), json!({"stopReason":"end_turn"})));
    assert_eq!(
        labels(&out),
        ["user_message", "ok2", "state:stopped(end_turn)"]
    );
    assert!(
        s.on_agent(ok(p2, json!({"stopReason":"end_turn"})))
            .is_empty()
    );
}

// Antigravity can answer the first native request before it streams the
// assistant's reply. Use the actual pump so a stale sleep is observable.
#[tokio::test(start_paused = true)]
async fn active_steered_output_outlives_the_primary_reply_grace() {
    let mut s = managed(true, false);
    let first = running(&mut s);
    let second = steering(&mut s);
    s.on_agent(ok(first, json!({"stopReason":"end_turn"})));
    let (client, mut host) = Channel::duplex();
    let (agent, peer) = Channel::duplex();
    let task = tokio::spawn(pump(s, client, agent, None));
    let emit = |frame| peer.tx.unbounded_send(to_frame(frame).unwrap()).unwrap();
    for kind in ["agent_thought_chunk", "agent_message_chunk"] {
        tokio::time::advance(Duration::from_secs(7)).await;
        emit(agent_update(
            json!({"sessionUpdate":kind,"content":{"type":"text","text":"progress"}}),
        ));
        let frame = host
            .rx
            .next()
            .await
            .expect("active steering was disconnected");
        assert_eq!(
            to_value(&frame).unwrap()["params"]["update"]["sessionUpdate"],
            kind
        );
    }
    emit(ok(second, json!({"stopReason":"end_turn"})));
    for expected in ["user_message", "ok2", "state:stopped(end_turn)"] {
        assert_eq!(
            label(&to_value(&host.rx.next().await.unwrap()).unwrap()),
            expected
        );
    }
    drop(peer);
    task.await.unwrap().unwrap();
}

#[tokio::test(start_paused = true)]
async fn only_foreground_progress_on_the_pending_live_turn_extends_steering() {
    let mut s = managed(true, false);
    let first = running(&mut s);
    steering(&mut s);
    s.on_agent(ok(first, json!({"stopReason":"end_turn"})));
    let deadline = s.steering_deadline().unwrap();
    tokio::time::advance(Duration::from_secs(5)).await;
    s.on_agent(agent_update(
        json!({"sessionUpdate":"available_commands_update", "availableCommands":[]}),
    ));
    let chunk =
        json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"partial"}});
    s.on_agent(update("other", chunk.clone()));
    s.on_agent(agent_update(
        json!({"sessionUpdate":"agent_thought_chunk","content":{"type":"text","text":""}}),
    ));
    assert_eq!(s.steering_deadline(), Some(deadline));
    s.on_client(notification("session/cancel", json!({"sessionId":S})));
    s.on_agent(agent_update(chunk));
    assert_eq!(s.steering_deadline(), Some(deadline));
}

#[tokio::test(start_paused = true)]
async fn close_and_request_cancel_do_not_keep_steering_alive() {
    for stop in [
        request(json!(5), "session/close", json!({"sessionId":S})),
        notification("$/cancel_request", json!({"requestId":2})),
    ] {
        let mut s = managed(true, false);
        let first = running(&mut s);
        steering(&mut s);
        s.on_agent(ok(first, json!({"stopReason":"end_turn"})));
        let deadline = s.steering_deadline();
        s.on_client(stop);
        tokio::time::advance(Duration::from_secs(5)).await;
        s.on_agent(agent_update(
            json!({"sessionUpdate":"agent_message_chunk","content":{"type":"text","text":"late"}}),
        ));
        assert_eq!(s.steering_deadline(), deadline);
    }
}

#[test]
fn steered_turn_uses_one_complete_usage_record_in_either_order() {
    let first = json!({"inputTokens":4,"outputTokens":5,"totalTokens":9});
    let second = json!({"inputTokens":11,"outputTokens":2,"totalTokens":13});
    for early in [false, true] {
        for primary in [Value::Null, first.clone()] {
            let mut s = managed(true, false);
            let a = ok(
                running(&mut s),
                json!({"stopReason":"end_turn","usage":primary}),
            );
            let b = ok(
                steering(&mut s),
                json!({"stopReason":"end_turn","usage":second}),
            );
            let (a, b) = if early { (b, a) } else { (a, b) };
            let mut out = s.on_agent(a);
            out.extend(s.on_agent(b));
            assert_eq!(
                labels(&out),
                ["user_message", "ok2", "state:stopped(end_turn)"]
            );
            let idle = &client(&out)[2]["params"]["update"];
            assert_eq!(
                &idle["usage"],
                if primary.is_null() { &second } else { &first }
            );
        }
    }
}

#[test]
fn session_cancellation_confirmed_by_the_last_native_request_stops_the_turn() {
    for requested in [true, false] {
        for as_error in [true, false] {
            let mut s = managed(true, false);
            let first = running(&mut s);
            let second = steering(&mut s);
            s.on_agent(ok(first, json!({"stopReason":"end_turn"})));
            if requested {
                s.on_client(notification("session/cancel", json!({"sessionId":S})));
            }
            let result = if as_error {
                error(second, -32800, "cancelled")
            } else {
                ok(second, json!({"stopReason":"cancelled"}))
            };
            let out = s.on_agent(result);
            let idle = if requested {
                "state:stopped(cancelled)"
            } else {
                "state:stopped(end_turn)"
            };
            assert_eq!(labels(&out), ["err2:-32800", idle]);
        }
    }
}

#[test]
fn opt_in_late_steer_error_does_not_invent_insertion_or_lose_idle() {
    let mut s = managed(true, false);
    let p1 = running(&mut s);
    let p2 = steering(&mut s);
    assert!(
        s.on_agent(ok(p1, json!({"stopReason":"end_turn"})))
            .is_empty()
    );
    let out = s.on_agent(error(p2, -32602, "not inserted"));
    assert_eq!(labels(&out), ["err2:-32602", "state:stopped(end_turn)"]);
    assert_eq!(
        agent(&s.on_client(prompt(3, "steer", Some("second")))).len(),
        1
    );
}

#[test]
fn opt_in_cancel_clears_held_work_but_waits_for_both_native_replies() {
    let mut s = managed(true, false);
    let p1 = running(&mut s);
    let p2 = steering(&mut s);
    assert!(s.on_client(prompt(3, "queued", Some("queued"))).is_empty());
    let out = s.on_client(notification("session/cancel", json!({"sessionId":S})));
    assert_eq!(labels(&out), ["err3:-32800"]);
    assert_eq!(agent(&out)[0]["method"], "session/cancel");
    assert!(
        s.on_agent(ok(p1, json!({"stopReason":"cancelled"})))
            .is_empty()
    );
    let out = s.on_agent(ok(p2, json!({"stopReason":"cancelled"})));
    assert_eq!(labels(&out), ["err2:-32800", "state:stopped(cancelled)"]);
    assert!(agent(&out).is_empty());
    assert_eq!(agent(&s.on_client(prompt(4, "recovery", None))).len(), 1);
}

#[test]
fn opt_in_request_cancel_is_lowered_to_only_the_native_steer_id() {
    let mut s = managed(true, false);
    let p1 = running(&mut s);
    let p2 = steering(&mut s);
    let out = s.on_client(notification("$/cancel_request", json!({"requestId":2})));
    assert_eq!(
        agent(&out),
        [notification("$/cancel_request", json!({"requestId":p2}))]
    );
    assert!(client(&out).is_empty());
    assert_eq!(
        labels(&s.on_agent(error(p2, -32800, "cancelled"))),
        ["err2:-32800"]
    );
    assert_eq!(
        labels(&s.on_agent(ok(p1, json!({"stopReason":"end_turn"})))),
        ["state:stopped(end_turn)"]
    );
}

#[test]
fn opt_in_close_waits_for_both_prompt_responses() {
    let mut s = managed(true, false);
    s.native.close = true;
    let p1 = running(&mut s);
    let p2 = steering(&mut s);
    let out = s.on_client(request(json!(5), "session/close", json!({"sessionId":S})));
    assert_eq!(agent(&out)[0]["method"], "session/cancel");
    assert!(
        s.on_agent(ok(p1, json!({"stopReason":"cancelled"})))
            .is_empty()
    );
    let out = s.on_agent(error(p2, -32800, "cancelled"));
    assert_eq!(labels(&out), ["err2:-32800", "state:stopped(cancelled)"]);
    assert_eq!(agent(&out)[0]["method"], "session/close");
    assert_eq!(labels(&s.on_agent(ok(json!(5), json!({})))), ["ok5"]);
}

#[test]
fn opt_in_malformed_success_fails_closed_instead_of_inventing_a_retryable_receipt() {
    let mut s = managed(true, false);
    let p1 = running(&mut s);
    let p2 = steering(&mut s);
    assert!(
        s.on_agent(ok(p1, json!({"stopReason":"end_turn"})))
            .is_empty()
    );
    let Err(e) = s.try_on_agent(ok(p2, json!({}))) else {
        panic!("malformed native success cannot establish an insertion")
    };
    assert_eq!(e.kind(), io::ErrorKind::InvalidData);
}

#[test]
fn opted_in_control_still_queues_before_running_and_during_requires_action() {
    let mut s = managed(true, false);
    let p1 = v1_id(&s.on_client(prompt(1, "first", None)));
    assert!(s.on_client(prompt(2, "not running", Some("k2"))).is_empty());
    assert_eq!(
        agent(&s.on_agent(ok(p1, json!({"stopReason":"end_turn"}))))[0]["params"]["prompt"][0]["text"],
        "not running"
    );
    let action = request(
        json!(22),
        "session/request_permission",
        json!({"sessionId":S,"toolCall":{"toolCallId":"test"},"options":[]}),
    );
    assert!(
        labels(&s.on_agent(action))
            .iter()
            .any(|i| i == "state:requires_action")
    );
    assert!(
        s.on_client(prompt(3, "not actionable", Some("k3")))
            .is_empty()
    );
}

#[tokio::test]
async fn already_waiting_native_completion_wins_a_race_with_marked_input() {
    // Both reads are ready before the pump starts. Only work with no observed
    // native terminal reply can be steered; scheduler choice is not authority.
    for _ in 0..32 {
        let mut s = managed(true, false);
        let p1 = running(&mut s);
        let (client, mut host) = Channel::duplex();
        let (agent, mut peer) = Channel::duplex();
        host.tx
            .unbounded_send(to_frame(marked(2, "too late", Some("late"))).unwrap())
            .unwrap();
        peer.tx
            .unbounded_send(to_frame(ok(p1, json!({"stopReason":"end_turn"}))).unwrap())
            .unwrap();
        let pump = tokio::spawn(pump(s, client, agent, None));
        let response = tokio::time::timeout(Duration::from_secs(1), async {
            tokio::select! {
                f = peer.rx.next() => panic!("already-completed primary received P2: {:?}", f.as_ref().and_then(to_value)),
                f = async {
                    while let Some(f) = host.rx.next().await {
                        if let Some(v) = to_value(&f) && v["id"] == 2 { return v; }
                    }
                    panic!("missing P2 rejection");
                } => f,
            }
        }).await.unwrap();
        assert_eq!(response["error"]["code"], -32000);
        pump.abort();
    }
}

#[test]
fn steering_must_name_the_live_primary_and_cannot_fall_back_to_a_later_turn() {
    let mut s = managed(true, false);
    let first = running(&mut s);
    let stale = marked(2, "delayed", Some("k2"));
    s.on_agent(ok(first, json!({"stopReason":"end_turn"})));
    s.on_client(prompt(3, "next", Some("next")));
    let started = s.on_agent(agent_update(json!({
        "sessionUpdate":"agent_message_chunk", "content":{"type":"text", "text":"next"}
    })));
    assert_eq!(labels(&started)[1], "state:running");
    let refused = s.on_client(stale);
    assert_eq!(labels(&refused), ["err2:-32000"]);
    assert!(agent(&refused).is_empty());
}

#[test]
fn steering_needs_one_text_block_a_key_and_a_primary_receipt() {
    let mut s = managed(true, false);
    running(&mut s);
    let mut invalid = marked(2, "steer", Some("k"));
    invalid["params"]["_meta"][managed::STEERING] = json!(true);
    let mut boolean = marked(2, "steer", Some("k"));
    boolean["params"]["_meta"][managed::STEERING] = json!(false);
    let mut image = marked(2, "steer", Some("k"));
    image["params"]["prompt"][0]["type"] = json!("image");
    for f in [
        invalid,
        boolean,
        image,
        marked(2, "steer", Some(" ")),
        marked(2, "steer", None),
        marked(2, "", Some("k")),
    ] {
        let out = s.on_client(f);
        assert_eq!(labels(&out), ["err2:-32602"]);
        assert!(agent(&out).is_empty());
    }
}

#[test]
fn serial_default_and_managed_read_refusal_do_not_change() {
    let mut ordinary = managed(false, false);
    let p1 = running(&mut ordinary);
    assert!(ordinary.on_client(prompt(2, "later", None)).is_empty());
    let out = ordinary.on_agent(ok(p1, json!({"stopReason":"end_turn"})));
    assert_eq!(agent(&out)[0]["params"]["prompt"][0]["text"], "later");
    let mut read = managed(true, true);
    running(&mut read);
    let refused = read.on_client(prompt(2, "refuse", Some("new-key")));
    assert_eq!(labels(&refused), ["err2:-32000"]);
    assert!(agent(&refused).is_empty());
}
