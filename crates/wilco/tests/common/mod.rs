//! Shared harness: run a real `wilco` process on a loopback UDP port.

#![allow(dead_code)]

use roger_crypto::keychain::SecretIdentity;
use std::io::{BufRead as _, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};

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
