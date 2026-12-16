use roger::Client;
use roger_wire::canon::Value;
use serde_json::json;
use std::process::Stdio;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

const PYTHON_ACP_AGENT: &str = r#"
import json, sys
for line in sys.stdin:
    msg = json.loads(line)
    if msg.get("method") == "initialize":
        version = msg["params"]["protocolVersion"]
        info = {"name": "python-acp-agent", "version": "0.1.0"}
        if version == 2:
            result = {"protocolVersion": version, "info": info, "capabilities": {}}
        else:
            result = {"protocolVersion": version, "agentCapabilities": {}, "agentInfo": info}
        print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}), flush=True)
"#;

fn python_agent_command() -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_wilco-acp"));
    cmd.arg("agent")
        .arg("--")
        .arg("python3")
        .arg("-u")
        .arg("-c")
        .arg(PYTHON_ACP_AGENT);
    cmd
}

fn initialize_line() -> String {
    format!(
        "{}\n",
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {"protocolVersion": 1}
        })
    )
}

async fn read_initialize_response(
    stdin: &mut tokio::process::ChildStdin,
    stdout: &mut BufReader<tokio::process::ChildStdout>,
) -> serde_json::Value {
    stdin.write_all(initialize_line().as_bytes()).await.unwrap();
    stdin.flush().await.unwrap();
    let mut line = String::new();
    tokio::time::timeout(Duration::from_secs(10), stdout.read_line(&mut line))
        .await
        .expect("initialize response deadline")
        .unwrap();
    serde_json::from_str(line.trim()).unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn cli_agent_serves_acp_over_stdio() {
    let mut child = python_agent_command()
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    let mut stdin = child.stdin.take().unwrap();
    let mut stdout = BufReader::new(child.stdout.take().unwrap());

    let response = read_initialize_response(&mut stdin, &mut stdout).await;
    assert_eq!(
        response["result"]["agentInfo"]["name"],
        json!("python-acp-agent")
    );
    drop(stdin);
    let _ = child.kill().await;
}

async fn wait_for_path(path: &std::path::Path) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !path.exists() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for {}",
            path.display()
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn cli_serve_and_connect_relay_acp_over_peer_quic() {
    let tmp = tempfile::tempdir().unwrap();
    let a_dir = tmp.path().join("a");
    let b_dir = tmp.path().join("b");
    let a_socket = a_dir.join("peer.sock");
    let b_socket = b_dir.join("peer.sock");

    let mut a = Command::new(env!("CARGO_BIN_EXE_wilco-acp"))
        .args(["serve", "--no-discovery", "--bind", "127.0.0.1:0"])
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
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let mut a_stdout = BufReader::new(a.stdout.take().unwrap());
    let mut ready = String::new();
    a_stdout.read_line(&mut ready).await.unwrap();
    let mut fields = ready.split_whitespace();
    let _addr = fields.next().expect("serve address");
    let a_id = fields.next().expect("serve peer id").to_string();

    let mut b = Command::new(env!("CARGO_BIN_EXE_wilco-acp"))
        .args(["connect", "--no-discovery", "--bind", "127.0.0.1:0"])
        .arg("--data-dir")
        .arg(&b_dir)
        .arg("--socket")
        .arg(&b_socket)
        .arg("--peer")
        .arg(&a_id)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    wait_for_path(&a_socket).await;
    wait_for_path(&b_socket).await;

    // Pair B to A through A's owner pass and a home client enrolled on B.
    let owner = roger::OwnerAuthority::open(&a_dir, &a_socket)
        .await
        .unwrap();
    let pass = owner.open_pass(None).await.unwrap();
    let uri = pass
        .get("uri")
        .and_then(Value::as_str)
        .expect("pass URI")
        .to_string();
    let client = Client::create(&tmp.path().join("b-client"), &b_socket)
        .await
        .unwrap();
    client.join(&uri).await.unwrap();
    drop(client);

    let mut b_stdin = b.stdin.take().unwrap();
    let mut b_stdout = BufReader::new(b.stdout.take().unwrap());
    let response = tokio::time::timeout(
        Duration::from_secs(20),
        read_initialize_response(&mut b_stdin, &mut b_stdout),
    )
    .await
    .expect("ACP over QUIC deadline");
    assert_eq!(
        response["result"]["agentInfo"]["name"],
        json!("python-acp-agent")
    );

    drop(b_stdin);
    let _ = b.kill().await;
    let _ = a.kill().await;
}
