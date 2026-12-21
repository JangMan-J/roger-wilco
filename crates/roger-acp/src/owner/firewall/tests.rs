use super::*;
use crate::synthesis::{Out, Synth};

fn firewall() -> Firewall {
    Firewall::new(
        Some(ManagedRead {
            workspace: "/w".into(),
            path: "/w/file".into(),
            server: "files".into(),
        }),
        "epoch",
    )
}

fn offer(f: &mut Firewall, generation: u64) -> (Value, Value) {
    f.attach(generation);
    let request = json!({"id":1,"method":"session/new","params":{
        "cwd":"/w","mcpServers":[{"name":"files","type":"acp","serverId":"slot"}]
    }});
    let Action::Host(discover) = f.begin_registration(request) else {
        panic!()
    };
    assert_eq!(discover["params"]["method"], "server/discover");
    let response = json!({"result":{"resultType":"complete","cacheScope":"private","ttlMs":0,
        "supportedVersions":[VERSION],"capabilities":{"tools":{}}}});
    let Some(Action::Host(list)) = f.host_reply(result(&discover["id"], response)) else {
        panic!()
    };
    assert_eq!(list["params"]["method"], "tools/list");
    assert_ne!(discover["id"], list["id"]);
    let inventory = json!({"resultType":"complete","cacheScope":"private","ttlMs":0,
        "tools":[{"name":"read","inputSchema":{"type":"object","properties":{"path":{"type":"string"}},
            "required":["path"],"additionalProperties":false}}]});
    (list["id"].clone(), inventory)
}

#[test]
fn reject_partial_stale_ambiguous_and_wider_inventory() {
    for field in [
        "nextCursor",
        "ttlMs",
        "requestState",
        "serverId",
        "cacheScope",
        "tools",
        "inputSchema",
    ] {
        let mut f = firewall();
        let (id, mut body) = offer(&mut f, 1);
        match field {
            "tools" => body[field] = json!([body["tools"][0], body["tools"][0]]),
            "inputSchema" => body["tools"][0][field]["additionalProperties"] = json!(true),
            "ttlMs" => body[field] = json!(5),
            _ => body[field] = json!("other"),
        }
        let Some(Action::Host(rejection)) = f.host_reply(result(&id, json!({"result":body})))
        else {
            panic!("{field}")
        };
        assert_eq!(rejection["error"]["code"], -32602);
        assert!(!f.registering() && f.registration.is_none());
    }
}

fn bind(f: &mut Firewall, generation: u64) {
    let (id, body) = offer(f, generation);
    let Some(Action::Ready(setup)) = f.host_reply(result(&id, json!({"result":body}))) else {
        panic!()
    };
    assert_eq!(setup["params"]["mcpServers"][0]["serverId"], f.stable);
    f.bind("s");
}

fn running() -> (Firewall, Synth) {
    let mut f = firewall();
    bind(&mut f, 1);
    let mut synth = f.link.test_synth();
    let params = json!({"sessionId":"s","prompt":[],"idempotencyKey":"key"});
    assert!(f.submit(json!("A"), &params));
    synth.on_client(json!({"id":"A","method":"session/prompt","params":params}));
    f.receipt(&json!("A"));
    assert_eq!(f.link.active(), Some(json!("A")));
    assert!(!f.submit(json!("other"), &json!({})));
    (f, synth)
}

fn read(f: &Firewall) -> Value {
    json!({"method":MCP,"id":41,"params":{"sessionId":"s","serverId":f.stable,"toolCallId":"tool",
        "requestId":"inner","method":"tools/call","params":{"name":"read","arguments":{"path":"/w/file"},
        "_meta":{"io.modelcontextprotocol/protocolVersion":VERSION,"io.modelcontextprotocol/clientCapabilities":{}}}}})
}

fn ask(f: &mut Firewall, synth: &mut Synth, request: Value) -> Action {
    let outputs = synth.on_agent(request);
    let [Out::Client(request)] = outputs.as_slice() else {
        panic!()
    };
    f.endpoint_request(request.clone())
}

#[test]
fn a_receipt_or_a_reused_slot_does_not_move_authority_to_b() {
    let (mut f, mut synth) = running();
    let request = read(&f);
    let Action::Callback(alias, sent) = ask(&mut f, &mut synth, request.clone()) else {
        panic!()
    };
    assert_eq!(sent["params"]["serverId"], "slot");
    let old = f.registration.as_ref().unwrap().lease;
    let actions = f.revoke();
    assert!(
        matches!(&actions[..], [Action::Endpoint(r),Action::Endpoint(c)]
        if r["id"] == alias && r["error"]["code"] == -32800 && c["method"] == "session/cancel")
    );
    assert!(f.revoke().is_empty());
    bind(&mut f, 2);
    assert_ne!(old.serial, f.registration.as_ref().unwrap().lease.serial);
    assert!(f.host_reply(result(&sent["id"], json!({}))).is_none());
    assert!(!f.submit(json!("B"), &json!({})));
    let Action::Endpoint(answer) = &actions[0] else {
        panic!()
    };
    synth.on_client(answer.clone());
    assert!(
        matches!(ask(&mut f,&mut synth,request),Action::Endpoint(v) if v["error"]["code"] == -32800)
    );
    assert!(f.calls.is_empty());
}

#[test]
fn only_exact_read_and_matching_current_response_cross_both_hops() {
    let (mut f, mut synth) = running();
    let request = read(&f);
    for field in ["name", "arguments", "task"] {
        let mut bad = request.clone();
        bad["params"]["params"][field] = if field == "arguments" {
            json!({"path":"/w/other"})
        } else {
            json!("other")
        };
        let Action::Endpoint(denial) = ask(&mut f, &mut synth, bad) else {
            panic!()
        };
        assert_eq!(denial["result"]["error"]["code"], -32602);
        synth.on_client(denial);
    }
    let Action::Callback(_, host) = ask(&mut f, &mut synth, request.clone()) else {
        panic!()
    };
    let mut duplicate = request;
    duplicate["id"] = json!("41");
    assert!(
        matches!(ask(&mut f,&mut synth,duplicate),Action::Endpoint(v) if v["result"]["error"]["code"] == -32602)
    );
    let body =
        json!({"result":{"resultType":"complete","content":[{"type":"text","text":"marker"}]}});
    let reply = result(&host["id"], body.clone());
    let mut crossed = reply.clone();
    crossed["result"]["requestId"] = json!("other");
    assert!(f.host_reply(crossed).is_none());
    let Some(Action::Endpoint(answer)) = f.host_reply(reply.clone()) else {
        panic!()
    };
    assert!(f.host_reply(reply).is_none());
    assert_eq!(
        synth.on_client(answer),
        vec![Out::Agent(result(&json!(41), body))]
    );
}
