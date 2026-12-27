use roger::{Client, OwnerAuthority, Value, parse_offer_listing, verify_offer_listing};
use roger_wire::wire::DEFAULT_OFFER_TTL_MS;
use serde_json::json;
use std::net::SocketAddr;
use std::process::Stdio;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use wilco::peer::{Config, Node};

const PYTHON_ACP_AGENT: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "initialize":
        assert msg["params"]["protocolVersion"] == 2, msg
        version = 1 if "clientCapabilities" in msg["params"] else 2
        info = {"name": "python-acp-agent", "version": "0.1.0"}
        if version == 2:
            result = {"protocolVersion": version, "info": info, "capabilities": {"session": {"mcp": {"acp": {}}}}}
        else:
            result = {"protocolVersion": version, "agentCapabilities": {"mcpCapabilities": {"http": True}}, "agentInfo": info}
    elif msg.get("method") == "session/new":
        server, = msg["params"]["mcpServers"]
        assert server == {"type": "acp", "name": "workspace", "serverId": "remote-tools"}
        params = {"serverId": server["serverId"], "method": "tools/list", "requestId": "local",
                  "params": {"_meta": {"io.modelcontextprotocol/protocolVersion": "2026-07-28",
                                      "io.modelcontextprotocol/clientCapabilities": {}}}}
        print(json.dumps({"jsonrpc": "2.0", "id": 2, "method": "mcp/message", "params": params}), flush=True)
        response = json.loads(next(sys.stdin))
        assert response["id"] == 2
        response = response["result"]
        result = {"sessionId": "ready", "_meta": {"tools": response["result"]["tools"]}}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;

async fn start_node(root: &std::path::Path, socket: &std::path::Path) -> Arc<Node> {
    let node = Node::start(Config {
        data_dir: root.to_path_buf(),
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        discovery: false,
        default_offer_ttl_ms: DEFAULT_OFFER_TTL_MS,
    })
    .await
    .unwrap();
    let listener = wilco::ipc_server::bind(socket).unwrap();
    tokio::spawn(wilco::ipc_server::accept_loop(node.clone(), listener));
    node
}

fn initialize_params(version: u8) -> serde_json::Value {
    if version == 2 {
        json!({
            "protocolVersion": version,
            "info": {"name": "roger-acp-test-client", "version": "0.1.0"}
        })
    } else {
        json!({"protocolVersion": version})
    }
}

fn initialize_line(version: u8) -> String {
    let params = initialize_params(version);
    format!(
        "{}\n",
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": params
        })
    )
}

async fn read_initialize_response(
    stdin: &mut tokio::process::ChildStdin,
    stdout: &mut BufReader<tokio::process::ChildStdout>,
    version: u8,
) -> serde_json::Value {
    stdin
        .write_all(initialize_line(version).as_bytes())
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut line))
        .await
        .expect("initialize response deadline")
        .unwrap();
    serde_json::from_str(line.trim()).unwrap()
}

#[test]
fn catalog_flags_and_normalized_keys_reach_the_acp_dispatcher() {
    for command in ["acp", "acpx"] {
        check_catalog_command(command);
    }
}

#[tokio::test]
async fn agent_and_serve_launch_only_a_selected_program() {
    let dir = tempfile::tempdir().unwrap();
    // Nothing is on PATH, so a guessed program cannot reach an installed one.
    for face in [
        &["agent"][..],
        &["serve"],
        &["serve", "--discoverable"],
        &["agent", "--arg", "acp"],
    ] {
        for spec in [None, Some("  ")] {
            let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_roger"));
            command
                .arg("acp")
                .args(face)
                .stdin(Stdio::null())
                .env("PATH", dir.path())
                .env("HOME", dir.path())
                .env_remove("ROGER_ACP_AGENT")
                .envs(spec.map(|s| ("ROGER_ACP_AGENT", s)));
            let output = command.output().unwrap();
            let said = String::from_utf8_lossy(&output.stderr);
            assert_eq!(output.status.code(), Some(2), "{face:?} {spec:?}: {said}");
            for way in ["--target", "-- PROGRAM", "ROGER_ACP_AGENT"] {
                assert!(said.contains(way), "{face:?} {spec:?}: {said}");
            }
        }
    }

    // The environment still selects one, with its own arguments.
    std::fs::write(dir.path().join("agent.py"), PYTHON_ACP_AGENT).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acp", "agent"])
        .current_dir(dir.path())
        .env("ROGER_ACP_AGENT", "python3 -I agent.py")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let reply = read_initialize_response(&mut stdin, &mut stdout, 2).await;
    assert_eq!(reply["result"]["info"]["name"], "python-acp-agent");
}

#[test]
fn cold_local_candidate_is_filtered_without_a_probe_or_cache_entry() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let config = home.join("targets.json");
    let local = json!({"id":"agy", "harness_label":"Antigravity", "transport":"local",
        "command":["python3", "-c", "import pathlib;pathlib.Path('launched').touch()"],
        "allow_models":["carbon", "hidden-one"], "exclude_models":["hidden-*"]});
    let list = |target: &serde_json::Value, id: &str| {
        std::fs::write(&config, json!({"targets":[target]}).to_string()).unwrap();
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
            .current_dir(home)
            .env("ROGER_ACP_CACHE", home.join("catalog.json"))
            .env("ROGER_ACP_CONFIG", &config)
            .args([
                "acp",
                "list",
                "--json",
                "--target",
                "agy",
                "--candidate",
                id,
            ])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let warning = String::from_utf8_lossy(&output.stderr);
        if target.get("allow_modles").is_some() {
            assert!(
                warning.contains("agy") && warning.contains("allow_modles"),
                "{warning}"
            );
            assert!(!warning.contains("private value"), "{warning}");
        } else {
            assert!(!warning.contains("unknown field"), "{warning}");
        }
        serde_json::from_slice::<serde_json::Value>(&output.stdout).unwrap()
    };
    let mut typo = local.clone();
    typo["allow_modles"] = json!(["private value"]);
    assert_eq!(list(&typo, "carbon")["candidate"]["key"], "agy/carbon");
    let result = list(&local, "carbon");
    assert_eq!(result["models"], json!([]));
    assert_eq!(result["candidate"]["key"], "agy/carbon");
    for id in ["hidden-one", "unlisted"] {
        assert!(list(&local, id).get("candidate").is_none());
    }
    let mut pinned = local.clone();
    pinned["models"] = json!([]);
    assert!(list(&pinned, "carbon").get("candidate").is_none());
    let remote =
        json!({"id":"agy", "harness_label":"Remote", "transport":"remote", "peer":"local"});
    assert!(list(&remote, "carbon").get("candidate").is_none());
    assert!(!home.join("launched").exists());
    assert!(!home.join("catalog.json").exists());
}

#[test]
fn targeted_listing_only_probes_the_requested_target_and_keeps_other_cached_rows() {
    let dir = tempfile::tempdir().unwrap();
    let home = dir.path();
    let config = home.join("targets.json");
    // In the concurrent phase, both processes must have read the old cache before either can commit.
    let peer = format!(
        r#"
import os, pathlib, time
root = pathlib.Path(os.environ['HOME'])
if (root / 'concurrent').exists():
    pathlib.Path(os.environ['PEER_COUNT_FILE'] + '.ready').touch()
    deadline = time.monotonic() + 4
    while len(list(root.glob('*.ready'))) < 2:
        assert time.monotonic() < deadline, 'probes serialized or missing'
        time.sleep(.01)
{STRICT_V1_PEER}"#
    );
    let local = |id: &str| {
        json!({
            "id": id, "harness_label": id, "acp_version": 1, "transport": "local",
            "command": ["python3", "-u", "-c", peer],
            "env": {"PEER_COUNT_FILE": home.join(id)}
        })
    };
    std::fs::write(
        &config,
        json!({"targets": [local("one"), local("one-more")]}).to_string(),
    )
    .unwrap();
    let list = |args: &[&str]| {
        let output = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
            .env("HOME", home)
            .env("XDG_CONFIG_HOME", home.join("config"))
            .env("XDG_STATE_HOME", home.join("state"))
            .env("XDG_CACHE_HOME", home.join("cache"))
            .env("ROGER_ACP_CACHE", home.join("catalog.json"))
            .env("ROGER_ACP_CONFIG", &config)
            .args(["acp", "list", "--json"])
            .args(args)
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let listing: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
        listing["models"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["key"].as_str().unwrap().to_owned())
            .collect::<Vec<_>>()
    };
    assert!(list(&["--target", "missing"]).is_empty());
    assert_eq!(list(&["--target", "one"]), ["one/default"]);
    assert!(!home.join("one-more").exists());
    // A stalled writer cannot hold a completed live lookup hostage. Keep the
    // lock until the reply or our deadline, then release it even on failure.
    std::thread::scope(|scope| {
        let lock = std::fs::File::options()
            .write(true)
            .open(home.join("catalog.json.lock"))
            .unwrap();
        lock.lock().unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        scope.spawn(move || tx.send(list(&["--target", "one-more"])));
        let reply = rx.recv_timeout(Duration::from_secs(2));
        drop(lock);
        assert_eq!(
            reply.expect("live listing blocked on cache lock"),
            ["one-more/default"]
        );
    });
    assert_eq!(list(&["--no-probe"]), ["one/default"]);
    assert_eq!(list(&["--target", "one-more"]), ["one-more/default"]);
    assert_eq!(list(&["--no-probe"]), ["one/default", "one-more/default"]);
    assert_eq!(
        std::fs::read_to_string(home.join("one")).unwrap(),
        "initialize\n"
    );
    assert_eq!(
        std::fs::read_to_string(home.join("one-more")).unwrap(),
        "initialize\ninitialize\n"
    );

    std::fs::remove_file(home.join("catalog.json")).unwrap();
    std::fs::write(home.join("concurrent"), "").unwrap();
    std::thread::scope(|scope| {
        let first = scope.spawn(|| list(&["--target", "one"]));
        assert_eq!(list(&["--target", "one-more"]), ["one-more/default"]);
        assert_eq!(first.join().unwrap(), ["one/default"]);
    });
    assert_eq!(list(&["--no-probe"]), ["one/default", "one-more/default"]);
}

fn check_catalog_command(command: &str) {
    let tmp = tempfile::tempdir().unwrap();
    let config = tmp.path().join("targets.json");
    let catalog = json!({"include_defaults":false,"targets":[{
        "id":"home","harness_label":"Home","transport":"remote","peer":"local",
        "acp_version":1,"exclude_models":["family/preset*"],
        "models":[{"id":"family/model","name":"Model"},{"id":"family/preset-a","name":"Preset"}]
    }]});
    std::fs::write(&config, catalog.to_string()).unwrap();
    let mut roger = std::process::Command::new(env!("CARGO_BIN_EXE_roger"));
    roger
        .arg(command)
        .env("ROGER_ACP_CACHE", tmp.path().join("cache.json"));
    let list = roger
        .args(["list", "--json", "--no-probe", "--config"])
        .arg(&config)
        .output()
        .unwrap();
    assert!(list.status.success(), "{list:?}");
    let result: serde_json::Value = serde_json::from_slice(&list.stdout).unwrap();
    assert_eq!(result["version"], 1);
    // An old `include_defaults` key is ignored; the user's exclusion hides the preset.
    let keys: Vec<_> = result["models"]
        .as_array()
        .unwrap()
        .iter()
        .map(|m| m["key"].clone())
        .collect();
    assert_eq!(keys, [json!("home/family/model")]);
    assert_eq!(result["models"][0]["acp_version"], 1);

    let plain = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
        .args([command, "list", "--no-probe", "--config"])
        .arg(&config)
        .env("ROGER_ACP_CACHE", tmp.path().join("cache.json"))
        .output()
        .unwrap();
    assert!(plain.status.success(), "{plain:?}");
    let text = String::from_utf8(plain.stdout).unwrap();
    assert_eq!(text.split('\t').nth(1), Some("ACPx"));

    // An unknown target fails before any peer connection.
    let open = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
        .args([command, "open", "--config"])
        .arg(config)
        .arg("missing/family/model")
        .output()
        .unwrap();
    assert_eq!(open.status.code(), Some(2));
    assert!(open.stdout.is_empty());
    assert!(String::from_utf8_lossy(&open.stderr).contains("missing"));
}

const SNAKE_TWIN_AGENT: &str = r#"
import json, sys
msg = json.loads(sys.stdin.readline())
caps = {
    "loadSession": True, "load_session": True,
    "mcpCapabilities": {"http": True}, "mcp_capabilities": {"http": True},
    "promptCapabilities": {"embeddedContext": True, "embedded_context": True},
    "vendor_only": 1,
    "_meta": {"vendor/a_b": 1, "aB": 2, "a_b": 3},
}
result = {"protocolVersion": 1, "agentInfo": {"name": "twins", "version": "1"}, "agentCapabilities": caps}
print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
sys.stdin.read()
"#;

// ACP extensibility: no custom fields at the root of a specification type.
#[tokio::test(flavor = "multi_thread")]
async fn initialize_drops_snake_case_twins_only() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args([
            "acp",
            "agent",
            "--",
            "python3",
            "-u",
            "-c",
            SNAKE_TWIN_AGENT,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let response = read_initialize_response(&mut stdin, &mut stdout, 1).await;
    let caps = &response["result"]["agentCapabilities"];
    assert_eq!(
        caps,
        &json!({
            "loadSession": true,
            "mcpCapabilities": {"http": true, "acp": true},
            "promptCapabilities": {"embeddedContext": true},
            "vendor_only": 1,
            "_meta": {"vendor/a_b": 1, "aB": 2, "a_b": 3},
        }),
        "{response}"
    );
    drop(stdin);
    let _ = child.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn agent_serves_acp_over_stdio() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("agent")
        .arg("--")
        .arg("python3")
        .arg("-u")
        .arg("-c")
        .arg(PYTHON_ACP_AGENT)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let response = read_initialize_response(&mut stdin, &mut stdout, 1).await;
    assert_eq!(
        response["result"]["agentInfo"]["name"],
        json!("python-acp-agent")
    );
    drop(stdin);
    let _ = child.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn local_agent_and_client_speak_over_wilco_quic_via_home_peers() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a");
    let b_dir = tmp.path().join("b");
    let a_socket = a_dir.join("peer.sock");
    let b_socket = b_dir.join("peer.sock");
    let a = start_node(&a_dir, &a_socket).await;
    let _b = start_node(&b_dir, &b_socket).await;

    // Pair B to A through A's owner pass and a client enrolled at B.
    let owner = OwnerAuthority::open(&a_dir, &a_socket).await.unwrap();
    let pass = owner.open_pass(None).await.unwrap();
    let uri = pass
        .get("uri")
        .and_then(Value::as_str)
        .expect("pass URI")
        .to_string();
    let pair_client = Client::create(&tmp.path().join("pair-client"), &b_socket)
        .await
        .unwrap();
    pair_client.join(&uri).await.unwrap();
    drop(pair_client);

    // Home peer A serves a local agent process; home peer B bridges local stdio to it.
    let mut serve = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("serve")
        .arg("--data-dir")
        .arg(&a_dir)
        .arg("--socket")
        .arg(&a_socket)
        .arg("--")
        .arg("python3")
        .arg("-u")
        .arg("-c")
        .arg(PYTHON_ACP_AGENT)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    for version in [1u8, 2u8] {
        let mut connect = Command::new(env!("CARGO_BIN_EXE_roger"))
            .arg("acp")
            .arg("connect")
            .arg("--data-dir")
            .arg(&b_dir)
            .arg("--socket")
            .arg(&b_socket)
            .arg("--peer")
            .arg(a.id32())
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap();

        let mut connect_in = connect.stdin.take().unwrap();
        let mut connect_out = BufReader::new(connect.stdout.take().unwrap());
        let response = tokio::time::timeout(
            Duration::from_secs(20),
            read_initialize_response(&mut connect_in, &mut connect_out, version),
        )
        .await
        .expect("ACP over home peers deadline");
        let name = if version == 2 {
            &response["result"]["info"]["name"]
        } else {
            &response["result"]["agentInfo"]["name"]
        };
        assert_eq!(name, &json!("python-acp-agent"), "{response}");

        if version == 1 {
            assert_eq!(
                response["result"]["agentCapabilities"]["mcpCapabilities"],
                json!({"http": true, "acp": true}),
                "{response}"
            );
        } else {
            assert_eq!(
                response["result"]["capabilities"]["session"]["mcp"],
                json!({"acp": {}})
            );
            tokio::time::timeout(
                Duration::from_secs(10),
                native_tool_round_trip(&mut connect_in, &mut connect_out),
            )
            .await
            .expect("MCP over ACP deadline");
        }
        drop(connect_in);
        let _ = connect.kill().await;
    }
    let _ = serve.kill().await;
}

// No admission, second peer, or shared client identity: just one authenticated socket.
#[tokio::test(flavor = "multi_thread")]
async fn local_socket_routes_by_alias_and_home_id() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let node = start_node(dir, &socket).await;
    let server = Client::create(dir, &socket).await.unwrap();
    let mut service = server.serve_acp().await.unwrap();
    server.status().await.unwrap(); // registration has crossed the socket
    for target in [vec!["--local"], vec!["--peer", node.id32()]] {
        let mut connect = Command::new(env!("CARGO_BIN_EXE_roger"))
            .arg("acp")
            .args(["connect", "--data-dir"])
            .arg(dir)
            .arg("--socket")
            .arg(&socket)
            .args(&target)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .unwrap();
        let mut writer = connect.stdin.take().unwrap();
        let mut reader = BufReader::new(connect.stdout.take().unwrap());
        let incoming = tokio::select! {
            status = connect.wait() => panic!("connect {target:?} exited early: {status:?}"),
            event = tokio::time::timeout(Duration::from_secs(5), service.next_incoming()) => event.unwrap().unwrap().unwrap()
        };
        assert_eq!(incoming.peer, node.id32());
        let stream = service.accept(incoming.stream).await.unwrap();
        assert_eq!(stream.peer(), Some(node.id32()));
        tokio::time::timeout(Duration::from_secs(5), async {
            writer
                .write_all(initialize_line(2).as_bytes())
                .await
                .unwrap();
            let request = stream.next_line().await.unwrap().unwrap();
            assert_eq!(request, initialize_line(2).trim());
            stream.send_line("reply").await.unwrap();
            let mut reply = String::new();
            reader.read_line(&mut reply).await.unwrap();
            assert_eq!(reply, "reply\n");
            if target == ["--local"] {
                // A server can exit while a client still has stdin open.
                drop(stream);
                assert!(connect.wait().await.unwrap().success());
                drop(writer);
            } else {
                drop(writer);
                assert_eq!(stream.next_line().await.unwrap(), None);
                assert!(connect.wait().await.unwrap().success());
            }
        })
        .await
        .expect("local ACP routing/close deadline");
    }
}

#[tokio::test]
async fn remote_open_model_waits_for_native_setter_and_relays_reverse_requests() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let _node = start_node(dir, &socket).await;
    let server = Client::create(dir, &socket).await.unwrap();
    let mut service = server.serve_acp().await.unwrap();
    server.status().await.unwrap();
    let config = dir.join("targets.json");
    std::fs::write(
        &config,
        json!({"targets":[{
            "id":"tunnel","transport":"remote","peer":"local","harness_label":"Tunnel",
            "data_dir":dir,"socket":socket,"subagents":true
        }]})
        .to_string(),
    )
    .unwrap();
    let mut picker = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acpx", "open", "tunnel/two", "--config"])
        .arg(config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = picker.stdin.take().unwrap();
    let mut stdout = BufReader::new(picker.stdout.take().unwrap()).lines();
    let exchange = async {
        let incoming = service.next_incoming().await.unwrap().unwrap();
        let stream = service.accept(incoming.stream).await.unwrap();
        stdin
            .write_all(initialize_line(2).as_bytes())
            .await
            .unwrap();
        assert_eq!(
            stream.next_line().await.unwrap().unwrap(),
            initialize_line(2).trim()
        );
        let init = json!({"jsonrpc":"2.0","id":1,"result":{"protocolVersion":2,"capabilities":{"session":{}}}});
        stream.send_line(&init.to_string()).await.unwrap();
        assert_eq!(stdout.next_line().await.unwrap().unwrap(), init.to_string());
        let new = json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{"cwd":dir}});
        stdin
            .write_all(format!("{new}\n").as_bytes())
            .await
            .unwrap();
        assert_eq!(stream.next_line().await.unwrap().unwrap(), new.to_string());
        let mut setup = json!({"jsonrpc":"2.0","id":2,"result":{"sessionId":"s","configOptions":[
            {"configId":"model","type":"select","currentValue":"one","options":[{"value":"one"},{"value":"two"}]}
        ]}});
        stream.send_line(&setup.to_string()).await.unwrap();
        let setter = tokio::select! {
            early = stdout.next_line() => panic!("premature session/new: {early:?}"),
            setter = stream.next_line() => setter.unwrap().unwrap(),
        };
        let setter: serde_json::Value = serde_json::from_str(&setter).unwrap();
        assert_eq!(setter["method"], "session/set_config_option");
        assert_eq!(
            setter["params"],
            json!({"sessionId":"s","configId":"model","type":"id","value":"two"})
        );
        let reverse = json!({"jsonrpc":"2.0","id":setter["id"],"method":"_reverse","params":{}});
        stream.send_line(&reverse.to_string()).await.unwrap();
        assert_eq!(
            stdout.next_line().await.unwrap().unwrap(),
            reverse.to_string()
        );
        let ack = json!({"jsonrpc":"2.0","id":setter["id"],"result":{}});
        stdin
            .write_all(format!("{ack}\n").as_bytes())
            .await
            .unwrap();
        assert_eq!(stream.next_line().await.unwrap().unwrap(), ack.to_string());
        setup["result"]["configOptions"][0]["currentValue"] = json!("two");
        stream
            .send_line(
                &json!({"jsonrpc":"2.0","id":setter["id"],"result":{
                    "configOptions":setup["result"]["configOptions"]
                }})
                .to_string(),
            )
            .await
            .unwrap();
        let reply = stdout.next_line().await.unwrap().unwrap();
        assert_eq!(
            serde_json::from_str::<serde_json::Value>(&reply).unwrap(),
            setup
        );
    };
    tokio::time::timeout(Duration::from_secs(5), exchange)
        .await
        .expect("remote open deadline");
}

#[tokio::test]
async fn local_acp_requires_a_live_server_and_leaves_other_peers_remote() {
    let tmp = tempfile::tempdir().unwrap();
    let socket = tmp.path().join("peer.sock");
    let node = start_node(tmp.path(), &socket).await;
    let client = Client::create(tmp.path(), &socket).await.unwrap();
    let missing = client.open_acp("local").await.err().unwrap();
    assert_eq!(missing.code(), Some("unavailable"));
    let mut serve = client.serve_acp().await.unwrap();
    let other = client.open_acp(&"f".repeat(64)).await.err().unwrap();
    assert_eq!(other.code(), Some("unauthorized"));
    let caller = client.open_acp(node.id32()).await.unwrap();
    let offer = serve.next_incoming().await.unwrap().unwrap();
    let worker = serve.accept(offer.stream).await.unwrap();
    let pending = client.open_acp("local").await.unwrap();
    drop(serve);
    // The accepted stream outlives the listener, but pending opens close with it.
    worker.send_line("last").await.unwrap();
    drop(worker);
    tokio::time::timeout(Duration::from_secs(3), async {
        assert_eq!(caller.next_line().await.unwrap().as_deref(), Some("last"));
        assert_eq!(caller.next_line().await.unwrap(), None);
        assert_eq!(pending.next_line().await.unwrap(), None);
    })
    .await
    .unwrap();
    let missing = client.open_acp(node.id32()).await.err().unwrap();
    assert_eq!(missing.code(), Some("unavailable"));
}

// Two outstanding RPCs have the same id in opposite directions.
async fn native_tool_round_trip(
    stdin: &mut tokio::process::ChildStdin,
    stdout: &mut BufReader<tokio::process::ChildStdout>,
) {
    let setup = json!({"jsonrpc":"2.0","id":2,"method":"session/new","params":{
        "cwd":std::env::current_dir().unwrap(),
        "mcpServers":[{"type":"acp","name":"workspace","serverId":"remote-tools"}]
    }});
    stdin
        .write_all(format!("{setup}\n").as_bytes())
        .await
        .unwrap();
    let mut line = String::new();
    stdout.read_line(&mut line).await.unwrap();
    let request: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(request["method"], "mcp/message");
    assert_eq!(request["params"]["method"], "tools/list");
    assert_eq!(request["params"]["requestId"], "local");
    assert_eq!(request["params"]["serverId"], "remote-tools");
    assert!(request["params"].get("sessionId").is_none());
    let tools = json!([{"name":"read","inputSchema":{"type":"object"}}]);
    let reply = json!({"jsonrpc":"2.0","id":request["id"],"result":{"result":{
        "tools":tools, "cacheScope":"private","ttlMs":0,"resultType":"complete"
    }}});
    stdin
        .write_all(format!("{reply}\n").as_bytes())
        .await
        .unwrap();
    line.clear();
    stdout.read_line(&mut line).await.unwrap();
    let response: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(response["id"], 2);
    assert_eq!(response["result"]["_meta"]["tools"], tools);
}

// A v1 peer that emits a notification before answering initialize, and offers
// a model select on session/new so discovery can advertise choices.
const NOTIFY_FIRST_V1_AGENT: &str = r#"
import json, sys
print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
    "sessionId": "s1", "update": {"sessionUpdate": "config_option_update", "configOptions": []}}}), flush=True)
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        result = {"protocolVersion": 1, "agentInfo": {"name": "notify-first", "version": "1"},
                  "agentCapabilities": {"_meta": {"controls": {"enableSubagents": True}}}}
    elif method == "session/new":
        print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "s1", "update": {"sessionUpdate": "subagent_update", "sessionId": "child"}}}), flush=True)
        result = {"sessionId": "s1", "_meta": msg["params"].get("_meta", {}),
                  "configOptions": [{"type": "select", "category": "model",
            "id": "model", "options": [{"value": "family/one", "name": "One"},
                                       {"value": "family/two", "name": "Two"}]}]}
    elif method == "session/prompt":
        print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "s1", "update": {"sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "ok"}}}}), flush=True)
        result = {"stopReason": "end_turn"}
    elif method in ("session/load", "session/resume", "session/close"):
        result = {}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;

// A native v2 peer whose backend reports missing sessions as -32603 with a
// specific diagnostic, plus one unrelated -32603 that must stay untouched.
const NATIVE_V2_REPAIR_AGENT: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    method = msg.get("method")
    if method == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {
            "protocolVersion": 2, "info": {"name": "native-v2", "version": "1"},
            "capabilities": {}}}), flush=True)
    elif method == "session/resume":
        sid = msg["params"]["sessionId"]
        if sid == "gone":
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32603, "message": "Internal error",
                "data": {"details": "no rollout found for thread id gone", "sessionId": "gone"}}}), flush=True)
        else:
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32603, "message": "Internal error",
                "data": {"details": "disk full", "sessionId": sid}}}), flush=True)
    else:
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {}}), flush=True)
"#;

// The setup reply introduces the session ID, then its queued updates follow.
async fn setup_update(stdout: &mut BufReader<tokio::process::ChildStdout>) -> serde_json::Value {
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut line))
        .await
        .expect("setup update deadline")
        .unwrap();
    let mut frame: serde_json::Value = serde_json::from_str(&line).unwrap();
    assert_eq!(frame["method"], "session/update");
    assert_eq!(frame["params"]["sessionId"], "s1");
    frame["params"]["update"].take()
}

// Send one request and collect notifications until its reply arrives.
async fn exchange(
    stdin: &mut tokio::process::ChildStdin,
    stdout: &mut BufReader<tokio::process::ChildStdout>,
    id: u64,
    method: &str,
    params: serde_json::Value,
) -> (Vec<serde_json::Value>, serde_json::Value) {
    stdin
        .write_all(
            format!(
                "{}\n",
                json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params})
            )
            .as_bytes(),
        )
        .await
        .unwrap();
    stdin.flush().await.unwrap();
    let mut updates = Vec::new();
    tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            let mut line = String::new();
            stdout.read_line(&mut line).await.unwrap();
            let frame: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
            if frame.get("id") == Some(&json!(id))
                && (frame.get("result").is_some() || frame.get("error").is_some())
            {
                return (updates, frame);
            }
            updates.push(frame);
        }
    })
    .await
    .expect("exchange deadline")
}

async fn spawn_serve(
    dir: &std::path::Path,
    socket: &std::path::Path,
    extra: &[&str],
    agent: &str,
) -> tokio::process::Child {
    Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("serve")
        .arg("--data-dir")
        .arg(dir)
        .arg("--socket")
        .arg(socket)
        // Concurrent peers reuse the same agent name and session id.
        .env("XDG_STATE_HOME", dir.join("state"))
        .env_remove("ROGER_ACP_DISCOVERY_GROUP")
        .args(extra)
        .arg("--")
        .arg("python3")
        .arg("-u")
        .arg("-c")
        .arg(agent)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

async fn connect_local(dir: &std::path::Path, socket: &std::path::Path) -> tokio::process::Child {
    Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("connect")
        .arg("--data-dir")
        .arg(dir)
        .arg("--socket")
        .arg(socket)
        .arg("--local")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn default_discovery_advertises_and_serves_v2_over_v1() {
    check_v1_discovery("--discoverable").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn explicit_acpx_discovery_adapts_a_v1_peer() {
    check_v1_discovery("--discoverable=acpx").await;
}

#[tokio::test(flavor = "multi_thread")]
async fn discoverable_v2_synthesizes_a_v1_peer_past_pre_reply_notifications() {
    check_v1_discovery("--discoverable=2").await;
}

async fn signed_body(client: &Client, group: &str) -> serde_json::Value {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Ok(articles) = client.articles(group, 0, 10).await {
                for article in articles {
                    let Some(listing) = article.body().and_then(|s| parse_offer_listing(s).ok())
                    else {
                        continue;
                    };
                    let Ok(status) = client
                        .op_status(&listing.host, &listing.issuer, &listing.offer)
                        .await
                    else {
                        continue;
                    };
                    if status
                        .get("proof")
                        .and_then(|p| p.get("body"))
                        .and_then(|b| b.get("status"))
                        .and_then(Value::as_str)
                        != Some("opened")
                    {
                        continue;
                    }
                    let Ok(opening) = verify_offer_listing(&article.from, group, &listing, &status)
                    else {
                        continue;
                    };
                    let Some(body) = opening
                        .get("request")
                        .and_then(|r| r.get("body"))
                        .and_then(|b| b.get("body"))
                        .and_then(Value::as_str)
                    else {
                        continue;
                    };
                    return serde_json::from_str::<serde_json::Value>(body).unwrap();
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("discovery offer deadline")
}

async fn check_v1_discovery(flag: &str) {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let node = start_node(dir, &socket).await;
    let client = Client::create(dir, &socket).await.unwrap();
    let mut serve = spawn_serve(dir, &socket, &[flag], NOTIFY_FIRST_V1_AGENT).await;
    let group = format!("{}.lfg.acpx", node.id32());
    let body = signed_body(&client, &group).await;
    assert_eq!(body["acp"], 2, "{body}");
    let groups = client.groups_for_peer(None, Some("lfg.")).await.unwrap();
    let names: Vec<_> = groups
        .get("groups")
        .and_then(Value::as_arr)
        .unwrap()
        .iter()
        .filter_map(|row| row.get("group").and_then(Value::as_str))
        .collect();
    assert_eq!(names, [group.as_str()]);
    let models: Vec<_> = body["models"]
        .as_array()
        .expect("models advertised")
        .iter()
        .map(|m| m["id"].clone())
        .collect();
    assert_eq!(models, [json!("family/one"), json!("family/two")], "{body}");

    let mut connect = connect_local(dir, &socket).await;
    let mut stdin = connect.stdin.take().unwrap();
    let mut stdout = BufReader::new(connect.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        initialize_params(2),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], 2, "{init}");
    let (_, new) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/new",
        json!({"cwd": dir, "mcpServers": []}),
    )
    .await;
    assert_eq!(new["result"]["sessionId"], json!("s1"), "{new}");
    let (updates, prompt) = exchange(
        &mut stdin,
        &mut stdout,
        3,
        "session/prompt",
        json!({
        "sessionId": "s1", "prompt": [{"type": "text", "text": "hello"}]}),
    )
    .await;
    assert!(prompt["result"]["messageId"].is_string(), "{prompt}");
    assert!(
        updates
            .iter()
            .any(|u| u["params"]["update"]["sessionUpdate"] == "user_message"),
        "{updates:?}"
    );
    stdin.write_all(b"{\"jsonrpc\":\"2.0\",\"method\":\"session/cancel\",\"params\":{\"sessionId\":\"s1\"}}\n").await.unwrap();
    drop(stdin);
    let _ = connect.kill().await;
    let _ = serve.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn serve_synthesize_flag_wraps_a_v1_peer_as_v2() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let _node = start_node(dir, &socket).await;
    let mut serve = spawn_serve(dir, &socket, &["--synthesize"], NOTIFY_FIRST_V1_AGENT).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut connect = connect_local(dir, &socket).await;
    let mut stdin = connect.stdin.take().unwrap();
    let mut stdout = BufReader::new(connect.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    let (updates, new) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/new",
        json!({"cwd": dir, "mcpServers": []}),
    )
    .await;
    assert_eq!(new["result"]["sessionId"], json!("s1"), "{new}");
    assert!(updates.is_empty(), "updates before session ID: {updates:?}");
    let first = setup_update(&mut stdout).await;
    assert_eq!(first["sessionUpdate"], "subagent_update");
    assert_eq!(first["sessionId"], "child");
    let (updates, prompt) = exchange(
        &mut stdin,
        &mut stdout,
        3,
        "session/prompt",
        json!({
        "sessionId": "s1", "prompt": [{"type": "text", "text": "hello"}]}),
    )
    .await;
    assert!(prompt["result"]["messageId"].is_string(), "{prompt}");
    assert!(
        updates
            .iter()
            .any(|u| u["params"]["update"]["sessionUpdate"] == "user_message"),
        "{updates:?}"
    );
    // The stopped state follows the reply; read until it arrives.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let mut line = String::new();
            stdout.read_line(&mut line).await.unwrap();
            let frame: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
            let u = &frame["params"]["update"];
            // vocab-allow: ACP state_update wire value
            if u["state"] == "idle" && u["stopReason"] == "end_turn" {
                return;
            }
        }
    })
    .await
    .expect("stopped state deadline");
    let (_, close) = exchange(
        &mut stdin,
        &mut stdout,
        4,
        "session/close",
        json!({"sessionId": "s1"}),
    )
    .await;
    assert!(close["result"].is_object(), "{close}");
    drop(stdin);
    let _ = connect.kill().await;
    assert_eq!(new["result"]["_meta"], json!({}));

    // The same standalone listener, now reached through a remote picker entry.
    let config = dir.join("targets.json");
    std::fs::write(
        &config,
        json!({"targets":[{
            "id":"tunnel","transport":"remote","peer":"local","harness_label":"Tunnel",
            "data_dir":dir,"socket":socket
        }]})
        .to_string(),
    )
    .unwrap();
    let mut picker = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args(["acpx", "open", "tunnel/m", "--config"])
        .arg(config)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut input = picker.stdin.take().unwrap();
    let mut output = BufReader::new(picker.stdout.take().unwrap());
    exchange(
        &mut input,
        &mut output,
        1,
        "initialize",
        initialize_params(2),
    )
    .await;
    let (updates, new) = exchange(
        &mut input,
        &mut output,
        2,
        "session/new",
        json!({"cwd":dir}),
    )
    .await;
    assert_eq!(
        new["result"]["_meta"],
        json!({"controls":{"enableSubagents":false}})
    );
    assert!(updates.is_empty(), "updates before session ID: {updates:?}");
    assert_eq!(setup_update(&mut output).await["severity"], "warning");
    let _ = picker.kill().await;
    let _ = serve.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn agent_synthesize_flag_wraps_a_v1_peer_as_v2() {
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .args([
            "acp",
            "agent",
            "--synthesize",
            "--",
            "python3",
            "-u",
            "-c",
            NOTIFY_FIRST_V1_AGENT,
        ])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    let (updates, new) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/new",
        json!({"cwd": "/tmp", "mcpServers": []}),
    )
    .await;
    assert_eq!(new["result"]["sessionId"], json!("s1"), "{new}");
    assert!(updates.is_empty(), "updates before session ID: {updates:?}");
    let first = setup_update(&mut stdout).await;
    assert_eq!(first["sessionUpdate"], "subagent_update");
    assert_eq!(first["sessionId"], "child");
    let (_, prompt) = exchange(
        &mut stdin,
        &mut stdout,
        3,
        "session/prompt",
        json!({
        "sessionId": "s1", "prompt": [{"type": "text", "text": "hello"}]}),
    )
    .await;
    assert!(prompt["result"]["messageId"].is_string(), "{prompt}");
    drop(stdin);
    let _ = child.kill().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn native_v2_missing_session_errors_are_repaired_like_v1() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let _node = start_node(dir, &socket).await;
    let mut serve = spawn_serve(dir, &socket, &[], NATIVE_V2_REPAIR_AGENT).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut connect = connect_local(dir, &socket).await;
    let mut stdin = connect.stdin.take().unwrap();
    let mut stdout = BufReader::new(connect.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    let (_, missing) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/resume",
        json!({"sessionId": "gone", "cwd": dir}),
    )
    .await;
    assert_eq!(missing["error"]["code"], json!(-32002), "{missing}");
    assert_eq!(
        missing["error"]["data"]["sessionId"],
        json!("gone"),
        "{missing}"
    );
    let (_, unrelated) = exchange(
        &mut stdin,
        &mut stdout,
        3,
        "session/resume",
        json!({"sessionId": "other", "cwd": dir}),
    )
    .await;
    assert_eq!(unrelated["error"]["code"], json!(-32603), "{unrelated}");
    drop(stdin);
    let _ = connect.kill().await;
    let _ = serve.kill().await;
}

// Reopen after killing Roger, without relying on its shutdown or a final flush.
fn recorded(root: &std::path::Path) -> Vec<(String, serde_json::Value)> {
    use redb::{ReadableDatabase, ReadableTable, TableDefinition};
    const EVENTS: TableDefinition<u64, &[u8]> = TableDefinition::new("ACP_RECORDS_V1");
    let path = root.join("roger-acp/records");
    assert!(path.is_dir(), "open left no records");
    let mut opens = std::fs::read_dir(path).unwrap();
    let dir = opens.next().unwrap().unwrap().path();
    assert!(opens.next().is_none());
    #[cfg(unix)]
    for path in [dir.clone(), dir.join("client.redb"), dir.join("client.key")] {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            std::fs::metadata(&path).unwrap().permissions().mode() & 0o077,
            0,
            "{path:?}"
        );
    }
    let client = roger::local::LocalClient::register(&dir).unwrap();
    let txn = client.database().begin_read().unwrap();
    let rows = txn.open_table(EVENTS).unwrap();
    rows.iter()
        .unwrap()
        .enumerate()
        .map(|(i, entry)| {
            let (pos, bytes) = entry.unwrap();
            let row: serde_json::Value = serde_json::from_slice(bytes.value()).unwrap();
            assert_eq!(pos.value(), i as u64 + 1);
            assert_eq!(row["position"], pos.value());
            let body = json!([
                row["position"],
                row["donor"],
                row["model"],
                row["direction"],
                row["line"]
            ]);
            let sig =
                roger_crypto::ed25519_strict::b64_decode_fixed(row["signature"].as_str().unwrap())
                    .unwrap();
            let signed = format!("roger.local.record.v1\0{body}");
            client
                .chain()
                .verify_sig_at(client.chain().active_key_seq(), signed.as_bytes(), &sig)
                .unwrap();
            let text = row["line"].as_str().unwrap();
            assert_eq!(row["donor"], "local");
            assert_eq!(row["model"], "family/model");
            (
                row["direction"].as_str().unwrap().to_owned(),
                serde_json::from_str(text).unwrap(),
            )
        })
        .collect()
}

const ADAPTIVE_V1_PEER: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        r = {"protocolVersion": 1, "agentInfo": {"name": "adaptive-peer", "version": "1"},
             "agentCapabilities": {}}
    elif m == "session/new":
        r = {"sessionId": "s1"}
    elif m == "session/prompt":
        print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "s1", "update": {"sessionUpdate": "agent_message_chunk",
            "content": {"type": "text", "text": "ok"}}}}), flush=True)
        r = {"stopReason": "end_turn"}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": r}), flush=True)
"#;

const ADAPTIVE_V2_PEER: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        r = {"protocolVersion": 2, "info": {"name": "adaptive-peer", "version": "1"},
             "capabilities": {"session": {}}}
    elif m == "session/new":
        r = {"sessionId": "s1"}
    elif m == "session/prompt" and msg["id"] == 4:
        print(json.dumps({"jsonrpc":"2.0","id":msg["id"],"error":{"code":-32603,"message":"Subscription quota exhausted."}}),flush=True)
        continue
    elif m == "session/prompt":
        for update in [
            {"sessionUpdate":"config_option_update","configOptions":[
                {"configId":"model","category":"model","currentValue":"family/model"},
                {"configId":"effort","category":"thought_level","currentValue":"high"}]},
            {"sessionUpdate":"tool_call_update","toolCallId":"total","name":"sum","status":"completed","rawOutput":"42"},
            {"sessionUpdate":"compaction_update","compactionId":"c","status":"completed","summary":[{"type":"text","text":"Keep 42"}]},
            {"sessionUpdate":"session_info_update","title":"Total"},
            {"sessionUpdate":"subagent_update","sessionId":"child","title":"helper"},
            {"sessionUpdate":"session_message","messageId":"task","senderSessionId":"s1",
             "recipientSessionId":"child","content":[{"type":"text","text":"Add them."}]},
            {"sessionUpdate":"usage_update","used":1,"size":2},
            {"sessionUpdate":"state_update","state":"running"}
        ]:
            print(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1","update":update}}))
        for i in range(128):
            kind = "agent_thought_chunk" if i < 32 else "agent_message_chunk"
            print(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{
                "sessionId":"s1","update":{"sessionUpdate":kind,"content":{"type":"text","text":str(i)}}}}))
        print(json.dumps({"jsonrpc":"2.0","method":"mcp/message","params":{"serverId":"lent",
            "requestId":"r1","method":"notifications/progress","params":{}}}))
        print(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{"sessionId":"s1",
            # // vocab-allow: ACP state_update wire value
            "update":{"sessionUpdate":"state_update","state":"idle","stopReason":"end_turn"}}}))
        r = {"messageId": "answer"}
    elif m == "session/cancel":
        print(json.dumps({"jsonrpc":"2.0","method":"session/update","params":{
            # // vocab-allow: ACP state_update wire value
            "sessionId":"s1","update":{"sessionUpdate":"state_update","state":"idle","stopReason":"cancelled"}}}),flush=True)
        continue
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": r}), flush=True)
"#;

#[tokio::test(flavor = "multi_thread")]
async fn normalized_open_adapts_in_place_when_the_peer_upgrades_to_v2() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let peer = dir.join("peer.py");
    std::fs::write(&peer, ADAPTIVE_V1_PEER).unwrap();
    let config = dir.join("targets.json");
    std::fs::write(
        &config,
        json!({"targets": [{"id": "local", "harness_label": "Home", "adapter": "acp",
            "acp_version": 1, "transport": "local",
            "command": ["python3", "-u", peer.to_str().unwrap()],
            "subagents": true, "models": [{"id": "family/model", "name": "Model"}]}]})
        .to_string(),
    )
    .unwrap();
    let open = |state: &str| {
        Command::new(env!("CARGO_BIN_EXE_roger"))
            .arg("acp")
            .arg("open")
            .arg("--config")
            .arg(&config)
            .arg("local/family/model")
            .env("XDG_STATE_HOME", dir.join(state))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .unwrap()
    };
    // v1 peer behind a normalized key: synthesized, marker present.
    let mut child = open("v1");
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    assert!(
        init["result"]["capabilities"]["_meta"]["roger.synthesis"].is_object(),
        "{init}"
    );
    drop(stdin);
    let _ = child.kill().await;
    // Same targets.json, peer rewritten in place to v2: fully native, no marker.
    std::fs::write(&peer, ADAPTIVE_V2_PEER).unwrap();
    let mut child = open("v2");
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    assert!(
        init["result"]["capabilities"]["session"].is_object(),
        "{init}"
    );
    assert!(
        init["result"]["capabilities"]["_meta"]["roger.synthesis"].is_null(),
        "{init}"
    );
    let (_, new) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/new",
        json!({"cwd": dir, "mcpServers": []}),
    )
    .await;
    assert_eq!(new["result"]["sessionId"], json!("s1"), "{new}");
    let prompt = json!({"sessionId":"s1","idempotencyKey":"k-signed","prompt":[{"type":"text","text":"Compute the total."}]});
    let (chunks, answer) =
        exchange(&mut stdin, &mut stdout, 3, "session/prompt", prompt.clone()).await;
    assert_eq!(chunks.len(), 138);
    // Cached receipt and local refusal have no donor leg due, yet still record signed from_host -> to_host.
    let (cached_notes, cached_reply) = exchange(
        &mut stdin,
        &mut stdout,
        30,
        "session/prompt",
        prompt.clone(),
    )
    .await;
    assert!(cached_notes.is_empty());
    assert_eq!(cached_reply["result"], answer["result"]);
    let (refused_notes, refused_reply) = exchange(
        &mut stdin,
        &mut stdout,
        31,
        "session/prompt",
        json!({"sessionId":"s1","prompt":"invalid"}),
    )
    .await;
    assert!(refused_notes.is_empty());
    assert_eq!(refused_reply["error"]["code"], -32602);
    let cancel = json!({"jsonrpc":"2.0","method":"session/cancel","params":{"sessionId":"s1"}});
    stdin
        .write_all(format!("{cancel}\n").as_bytes())
        .await
        .unwrap();
    let prompt2 = json!({"sessionId":"s1","idempotencyKey":"k-quota","prompt":[{"type":"text","text":"Compute the total."}]});
    let (stopped, error) = exchange(
        &mut stdin,
        &mut stdout,
        4,
        "session/prompt",
        prompt2.clone(),
    )
    .await;
    assert_eq!(stopped[0]["params"]["update"]["stopReason"], "cancelled");
    assert_eq!(error["error"]["code"], -32003);
    assert_eq!(
        error["error"]["message"],
        "Home: Subscription quota exhausted."
    );
    child.kill().await.unwrap();
    let events = recorded(&dir.join("v2"));
    for direction in ["from_host", "to_donor"] {
        assert!(events.contains(&(direction.into(), cancel.clone())));
    }
    let start = events
        .iter()
        .position(|(d, v)| d == "from_host" && v["method"] == "session/prompt")
        .unwrap();
    assert_eq!(events[start].1["params"], prompt);
    // Everything that passed is there: the handshake and setup too, on both sides.
    for direction in ["from_host", "to_donor"] {
        let sent: Vec<_> = events
            .iter()
            .filter(|(d, _)| d == direction)
            .filter_map(|(_, v)| v["method"].as_str())
            .collect();
        assert_eq!(&sent[..2], ["initialize", "session/new"], "{direction}");
    }
    assert!(
        events
            .iter()
            .any(|(d, v)| d == "from_donor" && v["result"]["sessionId"] == "s1")
    );
    assert_eq!(events[start + 1].0, "to_donor");
    assert_eq!(events[start + 1].1["params"]["prompt"], prompt["prompt"]);
    let original = json!({"jsonrpc":"2.0","id":4,"error":{
        "code":-32603,"message":"Subscription quota exhausted."
    }});
    let from_donor: Vec<_> = events[start + 2..]
        .iter()
        .filter(|(d, _)| d == "from_donor")
        .map(|(_, v)| v)
        .collect();
    assert!(
        from_donor.into_iter().eq(chunks
            .iter()
            .chain([&answer])
            .chain(&stopped)
            .chain([&original])),
        "from_donor"
    );
    let to_host: Vec<_> = events[start + 2..]
        .iter()
        .filter(|(d, _)| d == "to_host")
        .map(|(_, v)| v)
        .collect();
    assert!(
        to_host.into_iter().eq(chunks
            .iter()
            .chain([&answer, &cached_reply, &refused_reply])
            .chain(&stopped)
            .chain([&error])),
        "to_host"
    );
    // Neither id=30 (cached receipt) nor id=31 (local refusal) may appear in to_donor/from_donor,
    // and each records from_host immediately before to_host.
    for local_id in [30, 31] {
        assert!(
            !events.iter().any(
                |(d, v)| matches!(d.as_str(), "to_donor" | "from_donor") && v["id"] == local_id
            ),
            "unexpected donor frame for local id {local_id}"
        );
        let fh = events
            .iter()
            .position(|(d, v)| d == "from_host" && v["id"] == local_id)
            .expect("recorded from_host");
        let th = events
            .iter()
            .position(|(d, v)| d == "to_host" && v["id"] == local_id)
            .expect("recorded to_host");
        assert!(fh < th, "from_host ({fh}) must precede to_host ({th})");
    }
}

const HYDRATE_V2_PEER: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {
            "protocolVersion": 2, "info": {"name": "hydrate-peer", "version": "1"},
            "capabilities": {"session": {}}}}), flush=True)
    elif m == "session/new":
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {"sessionId": "s1"}}), flush=True)
        print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
            "sessionId": "s1", "update": {"sessionUpdate": "tool_call_update",
            "toolCallId": "tc1", "title": "Run ls", "kind": "execute",
            "rawInput": {"command": "ls"}, "_meta": {"vendor/x": 1}}}}), flush=True)
        print(json.dumps({"jsonrpc": "2.0", "id": "perm-1", "method": "session/request_permission",
            "params": {"sessionId": "s1", "subject": {"type": "tool_call",
            "toolCall": {"toolCallId": "tc1", "title": "Explicit"}},
            "options": [{"optionId": "y", "name": "Allow", "kind": "allow_once"}]}}), flush=True)
    else:
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {}}), flush=True)
"#;

#[tokio::test(flavor = "multi_thread")]
async fn native_v2_permission_hydrates_omitted_tool_call_fields_only() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let _node = start_node(dir, &socket).await;
    let mut serve = spawn_serve(dir, &socket, &[], HYDRATE_V2_PEER).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut connect = connect_local(dir, &socket).await;
    let mut stdin = connect.stdin.take().unwrap();
    let mut stdout = BufReader::new(connect.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    let (_, new) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/new",
        json!({"cwd": dir, "mcpServers": []}),
    )
    .await;
    assert_eq!(new["result"]["sessionId"], json!("s1"), "{new}");
    let mut line = String::new();
    stdout.read_line(&mut line).await.unwrap();
    let update: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
    assert_eq!(
        update["params"]["update"]["sessionUpdate"],
        json!("tool_call_update"),
        "{update}"
    );
    line.clear();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut line))
        .await
        .expect("permission deadline")
        .unwrap();
    let permission: serde_json::Value = serde_json::from_str(line.trim()).unwrap();
    let tool_call = &permission["params"]["subject"]["toolCall"];
    assert_eq!(tool_call["title"], json!("Explicit"), "{permission}");
    assert_eq!(tool_call["kind"], json!("execute"), "{permission}");
    assert_eq!(
        tool_call["rawInput"]["command"],
        json!("ls"),
        "{permission}"
    );
    assert_eq!(tool_call["_meta"]["vendor/x"], json!(1), "{permission}");
    stdin
        .write_all(b"{\"jsonrpc\":\"2.0\",\"id\":\"perm-1\",\"result\":{}}\n")
        .await
        .unwrap();
    drop(stdin);
    let _ = connect.kill().await;
    let _ = serve.kill().await;
}

const STRICT_V1_PEER: &str = r#"
import json, os, sys
count_file = os.environ.get("PEER_COUNT_FILE")
seen = 0
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        seen += 1
        if count_file:
            with open(count_file, "a") as f:
                f.write("initialize\n")
        if seen > 1:
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32600, "message": "initialize was already received"}}), flush=True)
            continue
        r = {"protocolVersion": 1, "agentInfo": {"name": "strict-peer", "version": "1"},
             "agentCapabilities": {}}
    elif m == "session/new":
        r = {"sessionId": "s1"}
    elif m == "session/close":
        r = {}
    else:
        continue
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": r}), flush=True)
"#;

#[tokio::test(flavor = "multi_thread")]
async fn adaptive_v2_sends_exactly_one_initialize_to_a_strict_v1_peer() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let peer = dir.join("peer.py");
    std::fs::write(&peer, STRICT_V1_PEER).unwrap();
    let count = dir.join("count.txt");
    let config = dir.join("targets.json");
    std::fs::write(
        &config,
        json!({"targets": [{"id": "local", "harness_label": "Home", "adapter": "acp",
            "acp_version": 1, "transport": "local",
            "command": ["python3", "-u", peer.to_str().unwrap()],
            "models": [{"id": "family/model", "name": "Model"}]}]})
        .to_string(),
    )
    .unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("open")
        .arg("--config")
        .arg(&config)
        .arg("acpx/local/family/model")
        .env("PEER_COUNT_FILE", &count)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    let (_, new) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/new",
        json!({"cwd": dir, "mcpServers": []}),
    )
    .await;
    assert_eq!(new["result"]["sessionId"], json!("s1"), "{new}");
    let (_, close) = exchange(
        &mut stdin,
        &mut stdout,
        3,
        "session/close",
        json!({"sessionId": "s1"}),
    )
    .await;
    assert!(close["result"].is_object(), "{close}");
    drop(stdin);
    let _ = child.kill().await;
    let lines = std::fs::read_to_string(&count).unwrap_or_default();
    assert_eq!(
        lines.lines().count(),
        1,
        "peer saw {}",
        lines.lines().count()
    );
}

const MESSAGE_REPAIR_V2_PEER: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {
            "protocolVersion": 2, "info": {"name": "message-repair", "version": "1"},
            "capabilities": {"session": {}}}}), flush=True)
    elif m == "session/resume":
        sid = msg["params"]["sessionId"]
        if sid == "gone":
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32603,
                "message": "Failed to read session gone; retry, or load it with session/load"}}), flush=True)
        elif sid == "other":
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32603,
                "message": "Failed to read session third; retry, or load it with session/load"}}), flush=True)
        else:
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32603, "message": "disk full",
                "data": {"details": "disk full"}}}), flush=True)
    else:
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {}}), flush=True)
"#;

#[tokio::test(flavor = "multi_thread")]
async fn message_only_missing_session_diagnostic_repairs_id_anchored() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let _node = start_node(dir, &socket).await;
    let mut serve = spawn_serve(dir, &socket, &[], MESSAGE_REPAIR_V2_PEER).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut connect = connect_local(dir, &socket).await;
    let mut stdin = connect.stdin.take().unwrap();
    let mut stdout = BufReader::new(connect.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    let (_, missing) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/resume",
        json!({"sessionId": "gone", "cwd": dir}),
    )
    .await;
    assert_eq!(missing["error"]["code"], json!(-32002), "{missing}");
    assert_eq!(
        missing["error"]["data"]["sessionId"],
        json!("gone"),
        "{missing}"
    );
    assert_eq!(
        missing["error"]["data"]["details"],
        json!("Failed to read session gone; retry, or load it with session/load"),
        "{missing}"
    );
    let (_, foreign) = exchange(
        &mut stdin,
        &mut stdout,
        3,
        "session/resume",
        json!({"sessionId": "other", "cwd": dir}),
    )
    .await;
    assert_eq!(foreign["error"]["code"], json!(-32603), "{foreign}");
    let (_, unrelated) = exchange(
        &mut stdin,
        &mut stdout,
        4,
        "session/resume",
        json!({"sessionId": "plain", "cwd": dir}),
    )
    .await;
    assert_eq!(unrelated["error"]["code"], json!(-32603), "{unrelated}");
    drop(stdin);
    let _ = connect.kill().await;
    let _ = serve.kill().await;
}

const UNKNOWN_SESSION_V2_PEER: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {
            "protocolVersion": 2, "info": {"name": "unknown-session", "version": "1"},
            "capabilities": {"session": {}}}}), flush=True)
    elif m == "session/resume":
        sid = msg["params"]["sessionId"]
        if sid == "gone":
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32602,
                "message": "Invalid params: Unknown sessionId: gone",
                "data": {"sessionId": "gone"}}}), flush=True)
        elif sid == "other":
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32602,
                "message": "Invalid params: Unknown sessionId: third",
                "data": {"sessionId": "third"}}}), flush=True)
        else:
            print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "error": {
                "code": -32602, "message": "Invalid params: missing cwd"}}), flush=True)
    else:
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": {}}), flush=True)
"#;

#[tokio::test(flavor = "multi_thread")]
async fn unknown_session_invalid_params_repairs_id_anchored_only() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let _node = start_node(dir, &socket).await;
    let mut serve = spawn_serve(dir, &socket, &[], UNKNOWN_SESSION_V2_PEER).await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let mut connect = connect_local(dir, &socket).await;
    let mut stdin = connect.stdin.take().unwrap();
    let mut stdout = BufReader::new(connect.stdout.take().unwrap());
    let (_, init) = exchange(
        &mut stdin,
        &mut stdout,
        1,
        "initialize",
        json!({
        "protocolVersion": 2, "info": {"name": "test-client", "version": "1"}}),
    )
    .await;
    assert_eq!(init["result"]["protocolVersion"], json!(2), "{init}");
    let (_, missing) = exchange(
        &mut stdin,
        &mut stdout,
        2,
        "session/resume",
        json!({"sessionId": "gone", "cwd": dir}),
    )
    .await;
    assert_eq!(missing["error"]["code"], json!(-32002), "{missing}");
    assert_eq!(
        missing["error"]["data"]["sessionId"],
        json!("gone"),
        "{missing}"
    );
    assert_eq!(
        missing["error"]["data"]["details"],
        json!("Invalid params: Unknown sessionId: gone"),
        "{missing}"
    );
    let (_, foreign) = exchange(
        &mut stdin,
        &mut stdout,
        3,
        "session/resume",
        json!({"sessionId": "other", "cwd": dir}),
    )
    .await;
    assert_eq!(foreign["error"]["code"], json!(-32602), "{foreign}");
    let (_, unrelated) = exchange(
        &mut stdin,
        &mut stdout,
        4,
        "session/resume",
        json!({"sessionId": "plain", "cwd": dir}),
    )
    .await;
    assert_eq!(unrelated["error"]["code"], json!(-32602), "{unrelated}");
    drop(stdin);
    let _ = connect.kill().await;
    let _ = serve.kill().await;
}

const CAPS_PEER: &str = r#"
import json, os, sys
mode = os.environ.get("CAPS_IMAGE", "true")
ver = int(os.environ.get("CAPS_VERSION", "1"))
window = os.environ.get("CAPS_WINDOW", "")
secret = os.environ.get("CAPS_SECRET", "")
key = "id" if ver == 1 else "configId"
for line in sys.stdin:
    msg = json.loads(line)
    m = msg.get("method")
    if m == "initialize":
        if ver == 1:
            caps = {}
            if mode != "absent":
                caps["promptCapabilities"] = {"image": mode == "true", "audio": False}
            r = {"protocolVersion": 1, "agentCapabilities": caps}
        else:
            sess = {} if mode == "absent" else {"prompt": {"image": {} if mode == "true" else None}}
            r = {"protocolVersion": 2, "info": {"name": "caps-peer", "version": "1"},
                 "capabilities": {"session": sess}}
    elif m == "session/new":
        opts = [
            {key: "model", "type": "select", "category": "model", "currentValue": "m-1",
             "options": [{"value": "m-1", "name": "One"}, {"value": "m-2", "name": "Two"}]},
            {key: "thought_level", "type": "select", "category": "thought_level", "currentValue": "high",
             "options": [{"name": "Effort", "options": [{"value": "low", "name": "Low"}, {"value": "high", "name": "High"}]},
                         {"value": "xhigh", "name": "XHigh"}]},
            {key: "speed", "type": "boolean", "category": "speed", "currentValue": True},
            {key: "mode", "type": "select", "category": "mode", "currentValue": "default",
             "options": [{"value": "default", "name": "Default", "description": "Standard"},
                         {"value": "plan", "name": "Plan"}]},
        ]
        r = {"sessionId": "s1", "configOptions": opts}
        if window == "size":
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "s1", "update": {"sessionUpdate": "usage_update", "used": 5, "size": 128000}}}), flush=True)
        if secret:
            print(json.dumps({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "s1", "update": {"sessionUpdate": "config_option_update",
                "configOptions": opts, "secret": secret}}}), flush=True)
    else:
        r = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": r}), flush=True)
"#;

async fn read_offer_models(
    dir: &std::path::Path,
    socket: &std::path::Path,
    home: &str,
) -> Vec<serde_json::Value> {
    let reader = dir.join("reader");
    std::fs::create_dir_all(&reader).unwrap();
    let _ = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("--data-dir")
        .arg(&reader)
        .arg("--socket")
        .arg(socket)
        .arg("identity")
        .arg("create")
        .output()
        .await
        .unwrap();
    let group = format!("{home}.lfg.acpx");
    for _ in 0..40 {
        let out = Command::new(env!("CARGO_BIN_EXE_roger"))
            .arg("--data-dir")
            .arg(&reader)
            .arg("--socket")
            .arg(socket)
            .arg("--json")
            .arg("offers")
            .arg("--group")
            .arg(&group)
            .output()
            .await
            .unwrap();
        if let Ok(value) = serde_json::from_slice::<serde_json::Value>(&out.stdout) {
            let items = value
                .as_array()
                .cloned()
                .unwrap_or_else(|| value["offers"].as_array().cloned().unwrap_or_default());
            for item in items {
                let body = item["body"].as_str().map(str::to_owned).or_else(|| {
                    item["opening"]["request"]["body"]["body"]
                        .as_str()
                        .map(str::to_owned)
                });
                if let Some(body) = body {
                    let parsed: serde_json::Value = serde_json::from_str(&body).unwrap();
                    if parsed["acp"] == json!(2) && parsed["models"].is_array() {
                        return parsed["models"].as_array().unwrap().clone();
                    }
                }
            }
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    panic!("no discovery offer with models appeared");
}

#[tokio::test(flavor = "multi_thread")]
async fn discovery_offer_and_catalog_list_carry_identical_capability_payloads() {
    let v1 = assert_discovery_catalog_parity(1, "true").await;
    let v2 = assert_discovery_catalog_parity(2, "false").await;
    // The route labels are unchanged; the changed image evidence appears on both surfaces.
    assert_eq!(v1["name"], v2["name"]);
    assert_eq!(v1["supports_images"], true);
    assert_eq!(v2["supports_images"], false);
}

async fn assert_discovery_catalog_parity(version: u8, image: &str) -> serde_json::Value {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let node = start_node(dir, &socket).await;
    let config = dir.join("targets.json");
    std::fs::write(
        &config,
        json!({"targets": [{"id": "caps", "harness_label": "Caps", "acp_version": 1,
            "transport": "local", "command": ["python3", "-u", "-c", CAPS_PEER],
            "env": {"CAPS_WINDOW": "size", "CAPS_VERSION": version.to_string(), "CAPS_IMAGE": image}}]})
        .to_string(),
    )
    .unwrap();
    let mut serve = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("serve")
        .arg("--data-dir")
        .arg(dir)
        .arg("--socket")
        .arg(&socket)
        .arg("--discoverable=2")
        .arg("--")
        .arg("python3")
        .arg("-u")
        .arg("-c")
        .arg(CAPS_PEER)
        .env("CAPS_WINDOW", "size")
        .env("CAPS_VERSION", version.to_string())
        .env("CAPS_IMAGE", image)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let offer_models = read_offer_models(dir, &socket, node.id32()).await;
    let list = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("list")
        .arg("--json")
        .arg("--config")
        .arg(&config)
        .arg("--cache")
        .arg(dir.join("cache.json"))
        .output()
        .await
        .unwrap();
    assert!(list.status.success());
    let listing: serde_json::Value = serde_json::from_slice(&list.stdout).unwrap();
    assert_eq!(offer_models.len(), 2);
    for offer_model in &offer_models {
        let id = offer_model["id"].as_str().unwrap();
        let row = listing["models"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["model_id"] == id && r["acp_version"] == version)
            .unwrap_or_else(|| panic!("missing list row for {id}"));
        let mut expected = row.clone();
        let obj = expected.as_object_mut().unwrap();
        for field in [
            "key",
            "target",
            "harness",
            "harness_label",
            "acp_version",
            "model_id",
            "display_name",
            "transport",
        ] {
            obj.remove(field);
        }
        let mut actual = offer_model.clone();
        let aobj = actual.as_object_mut().unwrap();
        aobj.remove("id");
        aobj.remove("name");
        assert_eq!(actual, expected, "offer vs list payload for {id}");
        assert_eq!(offer_model["name"], row["display_name"]);
    }
    let _ = serve.kill().await;
    offer_models.into_iter().find(|m| m["id"] == "m-1").unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn signed_offer_publishes_capabilities_not_setup_metadata_or_credentials() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let socket = dir.join("peer.sock");
    let node = start_node(dir, &socket).await;
    let secret = "tok-9f8e7d6c5b4a";
    let mut serve = Command::new(env!("CARGO_BIN_EXE_roger"))
        .arg("acp")
        .arg("serve")
        .arg("--data-dir")
        .arg(dir)
        .arg("--socket")
        .arg(&socket)
        .arg("--discoverable=2")
        .arg("--")
        .arg("python3")
        .arg("-u")
        .arg("-c")
        .arg(CAPS_PEER)
        .env("CAPS_SECRET", secret)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let offer_models = read_offer_models(dir, &socket, node.id32()).await;
    let raw = serde_json::to_string(&offer_models).unwrap();
    assert!(!raw.contains(secret), "credential leaked into offer");
    assert!(
        !raw.contains("configOptions"),
        "raw setup metadata leaked into offer"
    );
    assert!(
        !raw.contains("\"secret\""),
        "setup secret key leaked into offer"
    );
    assert!(
        raw.contains("supports_images"),
        "capability payload missing"
    );
    let _ = serve.kill().await;
}

/// The conductor's end of `roger acpx proxy`: raw JSON lines, no donor.
struct Conductor {
    child: std::process::Child,
    stdin: Option<std::process::ChildStdin>,
    lines: std::sync::mpsc::Receiver<String>,
}

impl Conductor {
    fn start() -> Self {
        use std::io::BufRead;
        let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_roger"))
            .args(["acp", "proxy"])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let stdout = std::io::BufReader::new(child.stdout.take().unwrap());
        let (tx, lines) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            for line in stdout.lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
        Self {
            stdin: child.stdin.take(),
            child,
            lines,
        }
    }

    fn line(&mut self, line: &str) {
        use std::io::Write;
        writeln!(self.stdin.as_mut().unwrap(), "{line}").expect("proxy stopped reading");
    }

    fn send(&mut self, mut message: serde_json::Value) {
        message["jsonrpc"] = json!("2.0");
        self.line(&message.to_string());
    }

    fn recv(&mut self) -> serde_json::Value {
        let line = self
            .lines
            .recv_timeout(Duration::from_secs(5))
            .expect("proxy sent nothing");
        serde_json::from_str(&line).unwrap()
    }

    /// A request the proxy must pass on, wrapped for the successor or plain.
    fn forwarded(
        &mut self,
        method: &str,
        params: &serde_json::Value,
        wrapped: bool,
    ) -> serde_json::Value {
        let message = self.recv();
        if wrapped {
            assert_eq!(message["method"], "proxy/successor", "{message}");
            assert_eq!(message["params"]["method"], method, "{message}");
            assert_eq!(&message["params"]["params"], params, "{message}");
        } else {
            assert_eq!(message["method"], method, "{message}");
            assert_eq!(&message["params"], params, "{message}");
        }
        message["id"].clone()
    }

    fn expect_error(&mut self, id: serde_json::Value, code: i64) {
        let reply = self.recv();
        assert_eq!(reply["id"], id, "{reply}");
        assert_eq!(reply["error"]["code"], code, "{reply}");
    }
}

impl Drop for Conductor {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

#[test]
fn standalone_proxy_forwards_both_ways_with_hop_local_ids() {
    let mut c = Conductor::start();
    let offer =
        json!({"protocolVersion":2,"info":{"name":"c","version":"1"},"capabilities":{},"_x":1});
    let successor = |method: &str, params: serde_json::Value| json!({"method": "proxy/successor", "params": {"method": method, "params": params}});

    // Only a v2 `proxy/initialize` opens the connection.
    c.send(json!({"id":"early","method":"session/list","params":{}}));
    c.expect_error(json!("early"), -32600);
    c.send(json!({"id":1,"method":"initialize","params":offer}));
    c.expect_error(json!(1), -32600);
    let mut old = offer.clone();
    old["protocolVersion"] = json!(1);
    c.send(json!({"id":2,"method":"proxy/initialize","params":old}));
    c.expect_error(json!(2), -32022);
    c.line("{nope");
    c.expect_error(json!(null), -32700);
    c.line(r#"[{"jsonrpc":"2.0","id":3,"method":"x"}]"#);
    c.expect_error(json!(null), -32600);

    c.send(json!({"id":"i","method":"proxy/initialize","params":offer}));
    let hop = c.forwarded("initialize", &offer, true);
    // Pipelined work or a concurrent `proxy/initialize` before the successor replies is refused.
    c.send(json!({"id":"pipelined","method":"session/list","params":{}}));
    c.expect_error(json!("pipelined"), -32600);
    c.send(json!({"id":"concurrent-init","method":"proxy/initialize","params":offer}));
    c.expect_error(json!("concurrent-init"), -32600);
    let agent = json!({"protocolVersion":2,"info":{"name":"a","version":"1"},"capabilities":{"session":{}},"_u":2});
    c.send(json!({"id":hop,"result":agent}));
    assert_eq!(c.recv(), json!({"jsonrpc":"2.0","id":"i","result":agent}));

    // Immediate renegotiation before any other request may repeat v2, while v1 is refused.
    c.send(json!({"id":"downgrade","method":"proxy/initialize","params":old}));
    c.expect_error(json!("downgrade"), -32022);
    c.send(json!({"id":"i2","method":"proxy/initialize","params":offer}));
    let hop2 = c.forwarded("initialize", &offer, true);
    c.send(json!({"id":hop2,"result":agent}));
    assert_eq!(c.recv(), json!({"jsonrpc":"2.0","id":"i2","result":agent}));

    // Toward the successor. `7` and `"7"` are different requests.
    let setup = json!({"cwd":"/","mcpServers":[]});
    c.send(json!({"id":7,"method":"session/new","params":setup}));
    let number = c.forwarded("session/new", &setup, true);
    // Once predecessor traffic has started, late `proxy/initialize` renegotiation is refused.
    c.send(json!({"id":"late-init","method":"proxy/initialize","params":offer}));
    c.expect_error(json!("late-init"), -32600);
    c.send(json!({"id":"7","method":"_v/ext","params":{"a":1}}));
    let string = c.forwarded("_v/ext", &json!({"a":1}), true);
    assert_ne!(number, string);
    c.send(json!({"method":"$/cancel_request","params":{"requestId":"7"}}));
    assert_eq!(
        c.recv(),
        json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":string}})
    );

    // A request-scoped elicitation names this hop's ID, and leaves with the caller's.
    let mut form = json!({"requestId":number,"mode":"form","message":"m",
        "requestedSchema":{"type":"object","properties":{}}});
    let mut ask = successor("elicitation/create", form.clone());
    ask["id"] = json!("e");
    c.send(ask);
    form["requestId"] = json!(7);
    let elicit = c.forwarded("elicitation/create", &form, false);
    c.send(json!({"id":elicit,"result":{"action":"cancel"}}));
    assert_eq!(
        c.recv(),
        json!({"jsonrpc":"2.0","id":"e","result":{"action":"cancel"}})
    );

    let failure = json!({"code":-32800,"message":"Request cancelled","data":{"k":[1,null]}});
    c.send(json!({"id":string,"error":failure}));
    assert_eq!(c.recv(), json!({"jsonrpc":"2.0","id":"7","error":failure}));
    c.send(json!({"id":number,"result":{"sessionId":"s","_u":true}}));
    assert_eq!(
        c.recv(),
        json!({"jsonrpc":"2.0","id":7,"result":{"sessionId":"s","_u":true}})
    );

    // Toward the predecessor, with cancellation staying on its hop.
    let permission = json!({"sessionId":"s","title":"t","options":[]});
    let mut ask = successor("session/request_permission", permission.clone());
    ask["id"] = json!("a");
    c.send(ask);
    let hop = c.forwarded("session/request_permission", &permission, false);
    c.send(json!({"method":"$/cancel_request","params":{"requestId":"a"}}));
    assert_eq!(
        c.recv(),
        json!({"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":hop}})
    );
    let outcome = json!({"outcome":{"outcome":"cancelled"}});
    c.send(json!({"id":hop,"result":outcome}));
    assert_eq!(c.recv(), json!({"jsonrpc":"2.0","id":"a","result":outcome}));

    // Notifications in both directions, and `mcp/message` in both its forms.
    let stop = json!({"sessionId":"s"});
    c.send(json!({"method":"session/cancel","params":stop}));
    let mut wrapped = successor("session/cancel", stop);
    wrapped["jsonrpc"] = json!("2.0");
    assert_eq!(c.recv(), wrapped);
    let update = json!({"sessionId":"s","update":{"sessionUpdate":"_x"}});
    c.send(successor("session/update", update.clone()));
    assert_eq!(
        c.recv(),
        json!({"jsonrpc":"2.0","method":"session/update","params":update})
    );
    let tools = json!({"serverId":"v","requestId":"r","method":"tools/list"});
    let mut ask = successor("mcp/message", tools.clone());
    ask["id"] = json!("m");
    c.send(ask);
    let hop = c.forwarded("mcp/message", &tools, false);
    c.send(json!({"id":hop,"result":{"result":{}}}));
    assert_eq!(
        c.recv(),
        json!({"jsonrpc":"2.0","id":"m","result":{"result":{}}})
    );
    c.send(json!({"method":"mcp/message","params":tools}));
    assert_eq!(c.recv()["params"]["method"], "mcp/message");

    // A broken envelope or an unknown scope is refused here.
    c.send(json!({"id":"b","method":"proxy/successor","params":{"params":{}}}));
    c.expect_error(json!("b"), -32602);
    form["requestId"] = json!("nobody");
    let mut ask = successor("elicitation/create", form);
    ask["id"] = json!("u");
    c.send(ask);
    c.expect_error(json!("u"), -32602);

    // A closing conductor gets an answer for what is still open.
    c.send(json!({"id":8,"method":"session/list","params":{}}));
    c.forwarded("session/list", &json!({}), true);
    drop(c.stdin.take());
    c.expect_error(json!(8), -32603);
    assert!(c.child.wait().unwrap().success());
}
