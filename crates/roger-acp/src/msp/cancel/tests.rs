//! Negative paths: an acknowledgement never becomes a success for the client
//! unless the host reports the selected item as cancelled.
use serde_json::Value;

use super::*;

const S: &str = "s1";

fn call(id: &str, status: &str, background: bool) -> Value {
    let mut item =
        json!({"kind":"toolCall","itemId":id,"callId":format!("prov-{id}"),"status":status});
    item["backgroundTarget"] = json!({"manualReleaseAdmissible":true,"foregroundWaitActive":!background,"backgroundRequested":background});
    item["background"] = json!(background);
    item
}

fn started(c: &mut Cancels, id: &str, background: bool) {
    assert!(
        c.observe(&json!({"sessionId":S,"item":call(id,"inProgress",background)}))
            .is_empty()
    );
}

fn settled(c: &mut Cancels, id: &str, status: &str) -> Vec<Out> {
    c.observe(&json!({"sessionId":S,"item":call(id,status,false)}))
}

fn ask(c: &mut Cancels, id: i64, tool: &str) -> Vec<Out> {
    c.request(json!(id), &json!({"sessionId":S,"toolCallId":tool}))
}

fn host_id(out: &[Out]) -> String {
    match &out[0] {
        Out::Host(frame) => frame["id"].as_str().unwrap().to_owned(),
        _ => panic!("expected a host command"),
    }
}

fn ack(id: &str, task: &str, status: &str) -> Value {
    json!({"result":{"commandId":id,"taskId":task,"status":status}})
}

fn is_error(out: &[Out], id: i64, code: i64) -> bool {
    matches!(out.first(), Some(Out::Client(f)) if f["id"] == id && f["error"]["code"] == code)
}

#[test]
fn background_rejection_never_reports_success() {
    let mut c = Cancels::default();
    started(&mut c, "fg", false);
    let id = host_id(&ask(&mut c, 1, "fg"));
    assert!(is_error(
        &c.reply(&id, &json!({"error":{"code":-32030}})).unwrap(),
        1,
        -32800
    ));
    // A late cancelled revision has nothing left to settle.
    assert!(settled(&mut c, "fg", "cancelled").is_empty());
}

#[test]
fn stop_failure_after_flip_is_not_a_success() {
    let mut c = Cancels::default();
    started(&mut c, "fg", false);
    let background = host_id(&ask(&mut c, 1, "fg"));
    let stop = host_id(
        &c.reply(&background, &ack(&background, "fg", "accepted"))
            .unwrap(),
    );
    assert_eq!(
        c.reply(&stop, &ack(&stop, "fg", "rejected"))
            .map(|o| is_error(&o, 1, -32800)),
        Some(true)
    );
    assert!(settled(&mut c, "fg", "cancelled").is_empty());
}

#[test]
fn cancellation_timeout() {
    let mut c = Cancels::default();
    started(&mut c, "bg", true);
    let id = host_id(&ask(&mut c, 7, "bg"));
    assert!(is_error(&c.expire(&json!(7)), 7, -32800));
    assert!(c.expire(&json!(7)).is_empty());
    assert!(c.reply(&id, &ack(&id, "bg", "accepted")).is_none());
    assert!(settled(&mut c, "bg", "cancelled").is_empty());
}

#[test]
fn terminal_before_stop_ack_is_not_a_success() {
    let mut c = Cancels::default();
    started(&mut c, "fg", false);
    let background = host_id(&ask(&mut c, 1, "fg"));
    assert!(is_error(&settled(&mut c, "fg", "cancelled"), 1, -32800));
    // The stale acknowledgement is no longer ours.
    assert!(
        c.reply(&background, &ack(&background, "fg", "accepted"))
            .is_none()
    );
}

#[test]
fn only_the_exact_live_item_id_is_selected() {
    let mut c = Cancels::default();
    started(&mut c, "fg", false);
    assert!(is_error(&ask(&mut c, 1, "prov-fg"), 1, -32602));
    assert!(is_error(&ask(&mut c, 2, "missing"), 2, -32602));
    let other = c.request(json!(3), &json!({"sessionId":"s2","toolCallId":"fg"}));
    assert!(is_error(&other, 3, -32602));
    let first = ask(&mut c, 4, "fg");
    assert!(
        matches!(&first[0], Out::Host(f) if f["method"] == "task/background" && f["params"]["taskId"] == "fg")
    );
    assert!(is_error(&ask(&mut c, 5, "fg"), 5, -32602));
    started(&mut c, "bg", true);
    let second = ask(&mut c, 6, "bg");
    assert!(matches!(&second[0], Out::Host(f) if f["method"] == "task/stop"));
    assert_eq!(c.clear("s1").len(), 2);
}
