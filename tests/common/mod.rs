//! Shared harness: run a real `wilco` process on a loopback UDP port.

#![allow(dead_code)]

use roger_crypto::ed25519_strict::b64_encode;
use roger_crypto::keychain::SecretIdentity;
use roger_crypto::sig::{join_signing_input, leave_signing_input, local_auth_signing_input};
use roger_wire::canon::Value;
use std::io::{BufRead as _, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use tokio::net::UnixStream;
use wilco::link::{FrameReader, obj, write_frame};

pub struct Daemon {
    child: Child,
    pub root: PathBuf,
    pub addr: SocketAddr,
    pub id: String,
}

impl Daemon {
    pub fn spawn(root: &Path) -> Self {
        Self::spawn_with_bind(root, "127.0.0.1:0")
    }

    pub fn spawn_with_bind(root: &Path, bind: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_wilco"))
            .arg("--data-dir")
            .arg(root.join("data"))
            .arg("--socket")
            .arg(root.join("run/peer.sock"))
            .arg("--bind")
            .arg(bind)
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

    pub fn socket(&self) -> PathBuf {
        self.root.join("run/peer.sock")
    }

    pub fn owner(&self) -> SecretIdentity {
        SecretIdentity::load(&self.root.join("data/owner.key")).unwrap()
    }

    pub fn peer_identity(&self) -> SecretIdentity {
        SecretIdentity::load(&self.root.join("data/peer.key")).unwrap()
    }

    pub fn kill(mut self) -> PathBuf {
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

/// Raw `peer.sock` session for frames the client library does not expose.
pub struct Ipc {
    reader: FrameReader<tokio::net::unix::OwnedReadHalf>,
    writer: tokio::net::unix::OwnedWriteHalf,
    next_req: i64,
}

impl Ipc {
    pub async fn connect(daemon: &Daemon, who: &SecretIdentity) -> Self {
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

    pub async fn submit_without_reading(mut self, mut pairs: Vec<(&str, Value)>) {
        pairs.push(("req", Value::Int(self.next_req)));
        write_frame(&mut self.writer, &obj(pairs)).await.unwrap();
    }

    pub async fn request(&mut self, mut pairs: Vec<(&str, Value)>) -> Value {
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

    pub async fn status(&mut self) -> Value {
        self.request(vec![("type", Value::str("status"))]).await
    }

    pub async fn open(&mut self) -> String {
        let opened = self.request(vec![("type", Value::str("open"))]).await;
        assert_eq!(ty(&opened), "opened", "{opened:?}");
        opened
            .get("uri")
            .and_then(Value::as_str)
            .unwrap()
            .to_string()
    }

    pub async fn join(
        &mut self,
        who: &SecretIdentity,
        peer: &str,
        target: &str,
        hlc: i64,
    ) -> Value {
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

    pub async fn leave(
        &mut self,
        owner: &SecretIdentity,
        peer: &str,
        target: &str,
        hlc: i64,
    ) -> Value {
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
