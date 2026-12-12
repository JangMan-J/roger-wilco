//! S2 conformance (`implementation.md` §6, `protocol.md` §§1, 7): peer-only QUIC,
//! `0600` `peer.sock` enrollment, one-shot pass PAKE and `free`/`bound` join rules,
//! exercised against real `wilco` processes.

use roger_crypto::ed25519_strict::{KeyPair, b64_encode};
use roger_crypto::keychain::SecretIdentity;
use roger_crypto::sig::{join_signing_input, leave_signing_input, local_auth_signing_input};
use roger_wire::canon::Value;
use std::io::{BufRead as _, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use tokio::net::UnixStream;
use wilco::link::{FrameReader, obj, write_frame};

struct Daemon {
    child: Child,
    root: PathBuf,
    addr: SocketAddr,
    id: String,
}

impl Daemon {
    fn spawn(root: &Path) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_wilco"))
            .arg("--data-dir")
            .arg(root.join("data"))
            .arg("--socket")
            .arg(root.join("run/peer.sock"))
            .arg("--bind")
            .arg("127.0.0.1:0")
            .stdout(Stdio::piped())
            .spawn()
            .expect("spawn wilco");
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .expect("wilco ready line");
        let (addr, id) = line.trim().split_once(' ').expect("<addr> <id32>");
        Self {
            child,
            root: root.to_path_buf(),
            addr: addr.parse().unwrap(),
            id: id.to_string(),
        }
    }

    fn socket(&self) -> PathBuf {
        self.root.join("run/peer.sock")
    }

    fn owner(&self) -> SecretIdentity {
        SecretIdentity::load(&self.root.join("data/owner.key")).unwrap()
    }

    fn peer_identity(&self) -> SecretIdentity {
        SecretIdentity::load(&self.root.join("data/peer.key")).unwrap()
    }

    fn kill(mut self) -> PathBuf {
        self.child.kill().unwrap();
        self.child.wait().unwrap();
        self.root.clone()
    }
}

impl Drop for Daemon {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Ipc {
    reader: FrameReader<tokio::net::unix::OwnedReadHalf>,
    writer: tokio::net::unix::OwnedWriteHalf,
    next_req: i64,
}

impl Ipc {
    async fn connect(daemon: &Daemon, who: &SecretIdentity) -> Self {
        let stream = UnixStream::connect(daemon.socket()).await.unwrap();
        let (read, writer) = stream.into_split();
        let mut ipc = Self {
            reader: FrameReader::new(read),
            writer,
            next_req: 1,
        };
        let roger = ipc.reader.next().await.unwrap().unwrap();
        assert_eq!(roger.get("type").and_then(Value::as_str), Some("roger"));
        assert_eq!(roger.get("ipc_version").and_then(Value::as_i64), Some(1));
        let nonce = roger.get("nonce").and_then(Value::as_str).unwrap();
        let key_seq = who.active_key_seq();
        let input = local_auth_signing_input(who.id32(), &daemon.id, key_seq, nonce).unwrap();
        let wilco = obj(vec![
            ("auth_sig", Value::str(b64_encode(&who.sign(&input)))),
            ("chain", who.chain().to_value()),
            ("id", Value::str(who.id32())),
            ("ipc_version", Value::Int(1)),
            ("key_seq", Value::Int(key_seq as i64)),
            ("proto", Value::str("rpp")),
            ("role", Value::str("client")),
            ("type", Value::str("wilco")),
        ]);
        write_frame(&mut ipc.writer, &wilco).await.unwrap();
        ipc
    }

    async fn request(&mut self, mut pairs: Vec<(&str, Value)>) -> Value {
        let req = self.next_req;
        self.next_req += 1;
        pairs.push(("req", Value::Int(req)));
        write_frame(&mut self.writer, &obj(pairs)).await.unwrap();
        let reply = self.reader.next().await.unwrap().expect("reply");
        assert_eq!(
            reply.get("req").and_then(Value::as_i64),
            Some(req),
            "{reply:?}"
        );
        reply
    }

    async fn status(&mut self) -> Value {
        self.request(vec![("type", Value::str("status"))]).await
    }

    async fn open(&mut self) -> String {
        let opened = self.request(vec![("type", Value::str("open"))]).await;
        assert_eq!(ty(&opened), "opened", "{opened:?}");
        opened
            .get("uri")
            .and_then(Value::as_str)
            .unwrap()
            .to_string()
    }

    async fn join(&mut self, who: &SecretIdentity, peer: &str, target: &str, hlc: i64) -> Value {
        let key_seq = who.active_key_seq();
        let input = join_signing_input(who.id32(), peer, target, key_seq, hlc).unwrap();
        let record = obj(vec![
            ("from", Value::str(who.id32())),
            ("hlc", Value::Int(hlc)),
            ("key_seq", Value::Int(key_seq as i64)),
            ("peer", Value::str(peer)),
            ("target", Value::str(target)),
        ]);
        self.request(vec![
            ("join", record),
            ("sig", Value::str(b64_encode(&who.sign(&input)))),
            ("type", Value::str("join")),
        ])
        .await
    }

    async fn leave(&mut self, owner: &SecretIdentity, peer: &str, target: &str, hlc: i64) -> Value {
        let key_seq = owner.active_key_seq();
        let input = leave_signing_input(peer, Some(target), key_seq, hlc).unwrap();
        let record = obj(vec![
            ("hlc", Value::Int(hlc)),
            ("owner_key_seq", Value::Int(key_seq as i64)),
            ("peer", Value::str(peer)),
            ("target_peer", Value::str(target)),
        ]);
        self.request(vec![
            ("leave", record),
            ("sig", Value::str(b64_encode(&owner.sign(&input)))),
            ("type", Value::str("leave")),
        ])
        .await
    }
}

fn ty(frame: &Value) -> &str {
    frame.get("type").and_then(Value::as_str).unwrap_or("")
}

fn code(frame: &Value) -> &str {
    assert_eq!(ty(frame), "error", "{frame:?}");
    frame.get("code").and_then(Value::as_str).unwrap_or("")
}

fn strs(frame: &Value, key: &str) -> Vec<String> {
    frame
        .get(key)
        .and_then(Value::as_arr)
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_string())
        .collect()
}

/// Dial `daemon` over QUIC as `key`, send one greeting frame, return the reply.
async fn quic_greet(daemon: &Daemon, key: KeyPair, greeting: Value) -> Value {
    let key = Arc::new(key);
    let mut endpoint = quinn::Endpoint::client("127.0.0.1:0".parse().unwrap()).unwrap();
    endpoint.set_default_client_config(wilco::tls::client_config(&key).unwrap());
    let conn = endpoint
        .connect(daemon.addr, wilco::tls::TLS_SERVER_NAME)
        .unwrap()
        .await
        .unwrap();
    let (mut send, recv) = conn.open_bi().await.unwrap();
    write_frame(&mut send, &greeting).await.unwrap();
    let reply = FrameReader::new(recv).next().await.unwrap().expect("reply");
    conn.close(0u32.into(), b"done");
    reply
}

fn peer_wilco(daemon_key: &SecretIdentity, owner_chain: &SecretIdentity) -> Value {
    obj(vec![
        ("chain", daemon_key.chain().to_value()),
        ("id", Value::str(daemon_key.id32())),
        ("key_seq", Value::Int(daemon_key.active_key_seq() as i64)),
        ("owner_chain", owner_chain.chain().to_value()),
        ("proto", Value::str("rpp")),
        ("role", Value::str("peer")),
        ("type", Value::str("wilco")),
    ])
}

fn tempdir() -> tempfile::TempDir {
    tempfile::tempdir().unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn quic_rejects_client_role_wilco() {
    let dir = tempdir();
    let y = Daemon::spawn(&dir.path().join("y"));
    let client = SecretIdentity::create_client(&y.id).unwrap();
    let key = KeyPair::from_secret_bytes(*client.active_keypair().as_secret_bytes());
    let greeting = obj(vec![
        ("auth_sig", Value::str(b64_encode(&[0u8; 64]))),
        ("chain", client.chain().to_value()),
        ("id", Value::str(client.id32())),
        ("ipc_version", Value::Int(1)),
        ("key_seq", Value::Int(0)),
        ("proto", Value::str("rpp")),
        ("role", Value::str("client")),
        ("type", Value::str("wilco")),
    ]);
    let reply = quic_greet(&y, key, greeting).await;
    assert_eq!(code(&reply), "unauthorized");
}

#[tokio::test(flavor = "multi_thread")]
async fn pass_pairs_free_peer_once_and_bound_peer_only_by_owner() {
    let dir = tempdir();
    let y = Daemon::spawn(&dir.path().join("y"));
    let j = Daemon::spawn(&dir.path().join("j"));
    let k = Daemon::spawn(&dir.path().join("k"));

    // Enroll a home client on J over 0600 peer.sock; J starts free.
    let cj = SecretIdentity::create_client(&j.id).unwrap();
    let mut ipc_cj = Ipc::connect(&j, &cj).await;
    let st = ipc_cj.status().await;
    assert_eq!(st.get("state").and_then(Value::as_str), Some("free"));
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt as _;
        let mode = std::fs::metadata(j.socket()).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
    }

    // Only the owner opens a pass; a client session cannot.
    let denied = ipc_cj.request(vec![("type", Value::str("open"))]).await;
    assert_eq!(code(&denied), "unauthorized");

    // Y's owner opens a pass; J's home client redeems it while J is free.
    let y_owner = y.owner();
    let mut ipc_y_owner = Ipc::connect(&y, &y_owner).await;
    let uri = ipc_y_owner.open().await;
    let joined = ipc_cj.join(&cj, &j.id, &uri, 1).await;
    assert_eq!(ty(&joined), "joined", "{joined:?}");
    assert_eq!(
        joined.get("peer").and_then(Value::as_str),
        Some(y.id.as_str())
    );
    assert_eq!(joined.get("state").and_then(Value::as_str), Some("bound"));
    assert_eq!(
        strs(&ipc_y_owner.status().await, "admitted"),
        vec![j.id.clone()]
    );

    // A second peer replaying the consumed pass fails.
    let ck = SecretIdentity::create_client(&k.id).unwrap();
    let mut ipc_ck = Ipc::connect(&k, &ck).await;
    assert_eq!(
        code(&ipc_ck.join(&ck, &k.id, &uri, 1).await),
        "unauthorized"
    );

    // A client join on now-bound J fails even with a fresh, valid pass.
    let fresh = ipc_y_owner.open().await;
    assert_eq!(
        code(&ipc_cj.join(&cj, &j.id, &fresh, 2).await),
        "unauthorized"
    );
    // A bare `<slot>-<phrase>` from that bound client is refused before any lookup.
    assert_eq!(
        code(&ipc_cj.join(&cj, &j.id, "7-amber-wolf", 3).await),
        "unauthorized"
    );

    // Three wrong guesses exhaust a pass; the fourth (correct) attempt fails.
    let guarded = ipc_y_owner.open().await;
    let (prefix, _) = guarded.rsplit_once('/').unwrap();
    let slot = guarded
        .rsplit_once('/')
        .unwrap()
        .1
        .split_once('-')
        .unwrap()
        .0;
    for guess in 0..3 {
        let wrong = format!("{prefix}/{slot}-wrong-guess-{guess}");
        assert_eq!(
            code(&ipc_ck.join(&ck, &k.id, &wrong, 10 + guess).await),
            "unauthorized"
        );
    }
    assert_eq!(
        code(&ipc_ck.join(&ck, &k.id, &guarded, 20).await),
        "unauthorized"
    );
    let st = ipc_ck.status().await;
    assert_eq!(st.get("state").and_then(Value::as_str), Some("free"));

    // J restarts with its pins intact and authenticates to Y directly.
    drop(ipc_cj);
    let j_root = j.kill();
    let j = Daemon::spawn(&j_root);
    let mut ipc_cj = Ipc::connect(&j, &cj).await;
    assert_eq!(strs(&ipc_cj.status().await, "admitted"), vec![y.id.clone()]);
    let j_key = j.peer_identity();
    let tls_key = KeyPair::from_secret_bytes(*j_key.active_keypair().as_secret_bytes());
    let roger = quic_greet(&y, tls_key, peer_wilco(&j_key, &j.owner())).await;
    assert_eq!(ty(&roger), "roger", "{roger:?}");
    assert_eq!(roger.get("id").and_then(Value::as_str), Some(y.id.as_str()));

    // An unadmitted daemon (K) is refused on a direct greeting.
    let k_key = k.peer_identity();
    let tls_key = KeyPair::from_secret_bytes(*k_key.active_keypair().as_secret_bytes());
    let refused = quic_greet(&y, tls_key, peer_wilco(&k_key, &k.owner())).await;
    assert_eq!(code(&refused), "unauthorized");

    // J's owner joins bound J to K through a pass opened by K's owner.
    let k_owner = k.owner();
    let mut ipc_k_owner = Ipc::connect(&k, &k_owner).await;
    let k_uri = ipc_k_owner.open().await;
    let j_owner = j.owner();
    let mut ipc_j_owner = Ipc::connect(&j, &j_owner).await;
    let joined = ipc_j_owner.join(&j_owner, &j.id, &k_uri, 30).await;
    assert_eq!(ty(&joined), "joined", "{joined:?}");
    let mut admitted = strs(&ipc_j_owner.status().await, "admitted");
    admitted.sort();
    let mut expected = vec![y.id.clone(), k.id.clone()];
    expected.sort();
    assert_eq!(admitted, expected);
    assert_eq!(
        strs(&ipc_k_owner.status().await, "admitted"),
        vec![j.id.clone()]
    );

    // Owner leave removes K only; a replayed leave HLC is refused.
    let left = ipc_j_owner.leave(&j_owner, &j.id, &k.id, 40).await;
    assert_eq!(ty(&left), "left", "{left:?}");
    assert_eq!(strs(&left, "removed"), vec![k.id.clone()]);
    assert_eq!(left.get("state").and_then(Value::as_str), Some("bound"));
    assert_eq!(
        code(&ipc_j_owner.leave(&j_owner, &j.id, &k.id, 40).await),
        "unauthorized"
    );
    // A client cannot sign leave for its home peer.
    assert_eq!(
        code(&ipc_cj.leave(&cj, &j.id, &y.id, 50).await),
        "unauthorized"
    );
}
