use agent_client_protocol::on_receive_request;
use agent_client_protocol::schema::ProtocolVersion;
use agent_client_protocol::v1::ConnectionTo;
use agent_client_protocol::v1::schema::{
    AgentCapabilities, Implementation, InitializeRequest, InitializeResponse,
};
use agent_client_protocol::v2::{ConnectionTo as V2ConnectionTo, schema as v2};
use agent_client_protocol::{Agent, BoxFuture, Client, Error as AcpError};
use roger_crypto::ed25519_strict::b64_encode;
use roger_crypto::keychain::SecretIdentity;
use roger_crypto::sig::join_signing_input;
use roger_wire::canon::Value;
use roger_wire::wire::DEFAULT_OFFER_TTL_MS;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use wilco::link::obj;
use wilco::peer::{Config, Node};
use wilco_acp::{AcpAgentConfig, AcpFace, AcpLauncher, WilcoAcpTransport};

async fn start_node(root: &std::path::Path) -> Arc<Node> {
    Node::start(Config {
        data_dir: root.to_path_buf(),
        bind: SocketAddr::from(([127, 0, 0, 1], 0)),
        discovery: false,
        default_offer_ttl_ms: DEFAULT_OFFER_TTL_MS,
    })
    .await
    .unwrap()
}

/// Pair B to A through A's owner pass; B's owner signs the rpp-join/1 record.
async fn pair(a: &Arc<Node>, b: &Arc<Node>, b_root: &std::path::Path) {
    let b_owner = SecretIdentity::load(&b_root.join("owner.key")).unwrap();
    let pass = a.open_pass(None).unwrap();
    let hlc = 1;
    let key_seq = b_owner.active_key_seq();
    let input = join_signing_input(b_owner.id32(), b.id32(), &pass.uri, key_seq, hlc).unwrap();
    let record = obj(vec![
        ("from", Value::str(b_owner.id32())),
        ("hlc", Value::Int(hlc)),
        ("key_seq", Value::Int(key_seq as i64)),
        ("peer", Value::str(b.id32())),
        ("target", Value::str(pass.uri)),
    ]);
    let sig = b64_encode(&b_owner.sign(&input));
    b.join(b_owner.chain(), &record, &sig).await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn acp_initialize_over_wilco_quic() {
    let tmp = tempfile::tempdir().unwrap();
    let a_root = tmp.path().join("a");
    let b_root = tmp.path().join("b");
    let a = start_node(&a_root).await;
    let b = start_node(&b_root).await;
    pair(&a, &b, &b_root).await;

    let mut incoming = b.take_acp_streams().expect("take b ACP receiver");
    let a_for_agent = a.clone();
    let agent = tokio::spawn(async move {
        let stream = tokio::time::timeout(Duration::from_secs(10), incoming.recv())
            .await
            .unwrap()
            .expect("inbound ACP stream");
        let transport = WilcoAcpTransport::new(stream);
        assert_eq!(transport.peer(), a_for_agent.id32());
        Agent
            .v1()
            .name("wilco-acp-test-agent")
            .on_receive_request(
                async move |initialize: InitializeRequest, responder, _cx| {
                    responder.respond(
                        InitializeResponse::new(initialize.protocol_version)
                            .agent_capabilities(AgentCapabilities::new())
                            .agent_info(Implementation::new("wilco-acp-test-agent", "0.1.0")),
                    )
                },
                on_receive_request!(),
            )
            .connect_to(transport)
            .await
            .unwrap();
    });

    let stream = a.open_acp(b.id32()).await.unwrap();
    let transport = WilcoAcpTransport::new(stream);
    assert_eq!(transport.peer(), b.id32());
    Client
        .v1()
        .connect_with(transport, |connection: ConnectionTo<Agent>| async move {
            let response = connection
                .send_request(InitializeRequest::new(ProtocolVersion::V1))
                .block_task()
                .await?;
            assert_eq!(
                response.agent_info.as_ref().map(|i| i.name.as_str()),
                Some("wilco-acp-test-agent")
            );
            Ok(())
        })
        .await
        .unwrap();

    agent.await.unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn acp_v2_initialize_over_wilco_quic() {
    let tmp = tempfile::tempdir().unwrap();
    let a_root = tmp.path().join("a");
    let b_root = tmp.path().join("b");
    let a = start_node(&a_root).await;
    let b = start_node(&b_root).await;
    pair(&a, &b, &b_root).await;

    let mut incoming = b.take_acp_streams().expect("take b ACP receiver");
    let a_for_agent = a.clone();
    let agent = tokio::spawn(async move {
        let stream = tokio::time::timeout(Duration::from_secs(10), incoming.recv())
            .await
            .unwrap()
            .expect("inbound ACP stream");
        let transport = WilcoAcpTransport::new(stream);
        assert_eq!(transport.peer(), a_for_agent.id32());
        Agent
            .v2()
            .name("wilco-acp-test-agent-v2")
            .on_receive_request(
                async move |initialize: v2::InitializeRequest, responder, _cx| {
                    responder.respond(
                        v2::InitializeResponse::new(
                            initialize.protocol_version,
                            v2::Implementation::new("wilco-acp-test-agent-v2", "0.1.0"),
                        )
                        .capabilities(v2::AgentCapabilities::new()),
                    )
                },
                on_receive_request!(),
            )
            .connect_to(transport)
            .await
            .unwrap();
    });

    let stream = a.open_acp(b.id32()).await.unwrap();
    let transport = WilcoAcpTransport::new(stream);
    assert_eq!(transport.peer(), b.id32());
    Client
        .v2()
        .connect_with(transport, |connection: V2ConnectionTo<Agent>| async move {
            let response = connection
                .send_request(v2::InitializeRequest::new(
                    ProtocolVersion::V2,
                    v2::Implementation::new("wilco-acp-test-client-v2", "0.1.0"),
                ))
                .block_task()
                .await?;
            assert_eq!(response.protocol_version, ProtocolVersion::V2);
            assert_eq!(response.info.name, "wilco-acp-test-agent-v2");
            Ok(())
        })
        .await
        .unwrap();

    agent.await.unwrap();
}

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

struct RecordingLauncher {
    config: AcpAgentConfig,
    seen: Arc<Mutex<Option<String>>>,
}

impl AcpLauncher for RecordingLauncher {
    fn launch(&self, peer: &str) -> BoxFuture<'_, Result<AcpAgentConfig, AcpError>> {
        let config = self.config.clone();
        let peer = peer.to_string();
        let seen = self.seen.clone();
        Box::pin(async move {
            *seen.lock().unwrap() = Some(peer);
            Ok(config)
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn peer_agent_process_serves_acp_over_wilco_quic() {
    let tmp = tempfile::tempdir().unwrap();
    let a_root = tmp.path().join("a");
    let b_root = tmp.path().join("b");
    let a = start_node(&a_root).await;
    let b = start_node(&b_root).await;
    pair(&a, &b, &b_root).await;

    let config = AcpAgentConfig::new("python3").args(["-u", "-c", PYTHON_ACP_AGENT]);
    let seen = Arc::new(Mutex::new(None));
    let launcher = RecordingLauncher {
        config,
        seen: seen.clone(),
    };
    let server = tokio::spawn(AcpFace::new(b.clone(), launcher).serve());

    let stream = a.open_acp(b.id32()).await.unwrap();
    Client
        .v1()
        .connect_with(
            WilcoAcpTransport::new(stream),
            |connection: ConnectionTo<Agent>| async move {
                let response = connection
                    .send_request(InitializeRequest::new(ProtocolVersion::V1))
                    .block_task()
                    .await?;
                assert_eq!(
                    response.agent_info.as_ref().map(|i| i.name.as_str()),
                    Some("python-acp-agent")
                );
                Ok(())
            },
        )
        .await
        .unwrap();

    let stream = a.open_acp(b.id32()).await.unwrap();
    Client
        .v2()
        .connect_with(
            WilcoAcpTransport::new(stream),
            |connection: V2ConnectionTo<Agent>| async move {
                let response = connection
                    .send_request(v2::InitializeRequest::new(
                        ProtocolVersion::V2,
                        v2::Implementation::new("wilco-acp-test-client-v2", "0.1.0"),
                    ))
                    .block_task()
                    .await?;
                assert_eq!(response.info.name, "python-acp-agent");
                Ok(())
            },
        )
        .await
        .unwrap();

    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(seen.lock().unwrap().as_deref(), Some(a.id32()));
    server.abort();
}
