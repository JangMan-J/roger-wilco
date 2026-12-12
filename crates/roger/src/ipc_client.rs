//! `0600` `peer.sock` transport (`ipc_version: 1`): verify the home daemon's
//! `roger` greeting, answer with client-role `wilco` signed under
//! `rpp-local-auth/1`, then exchange request/reply frames (`protocol.md` §1).

use crate::{Error, Result};
use roger_crypto::ed25519_strict::b64_encode;
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use roger_crypto::sig::local_auth_signing_input;
use roger_wire::canon::{Value, parse_control_frame};
use roger_wire::wire::{
    IPC_VERSION, MAX_CONTROL_FRAME_BYTES, RPP_PROTOCOL, encode_control_line, strip_control_line,
};
use std::io;
use std::path::Path;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};

fn invalid_frame(reason: impl Into<String>) -> Error {
    Error::Rejected {
        code: "invalid_frame".into(),
        reason: reason.into(),
    }
}

struct LineReader {
    inner: BufReader<OwnedReadHalf>,
    line: Vec<u8>,
}

impl LineReader {
    async fn next(&mut self) -> Result<Value> {
        loop {
            self.line.clear();
            loop {
                let buf = self.inner.fill_buf().await?;
                if buf.is_empty() {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "home peer closed peer.sock",
                    )
                    .into());
                }
                let (take, done) = match buf.iter().position(|&b| b == b'\n') {
                    Some(pos) => (pos, true),
                    None => (buf.len(), false),
                };
                if self.line.len() + take > MAX_CONTROL_FRAME_BYTES + 1 {
                    return Err(invalid_frame("control frame exceeds 524,288 bytes"));
                }
                self.line.extend_from_slice(&buf[..take]);
                self.inner.consume(if done { take + 1 } else { take });
                if done {
                    break;
                }
            }
            if let Some(text) = strip_control_line(&self.line)? {
                return Ok(parse_control_frame(text)?);
            }
        }
    }
}

/// A `peer.sock` connection whose daemon greeting has been verified.
pub(crate) struct Greeted {
    reader: LineReader,
    writer: OwnedWriteHalf,
    nonce: String,
    pub home: KeyChain,
}

pub(crate) struct Ipc {
    reader: LineReader,
    writer: OwnedWriteHalf,
    next_req: i64,
}

fn field<'a>(frame: &'a Value, key: &str) -> Result<&'a Value> {
    frame
        .get(key)
        .ok_or_else(|| invalid_frame(format!("roger greeting lacks {key}")))
}

impl Greeted {
    pub async fn connect(socket: &Path) -> Result<Self> {
        let stream = UnixStream::connect(socket).await?;
        let (read, writer) = stream.into_split();
        let mut reader = LineReader {
            inner: BufReader::new(read),
            line: Vec::new(),
        };
        let roger = reader.next().await?;
        if roger.get("type").and_then(Value::as_str) != Some("roger")
            || roger.get("proto").and_then(Value::as_str) != Some(RPP_PROTOCOL)
        {
            return Err(invalid_frame("expected roger greeting with proto rpp"));
        }
        if roger.get("ipc_version").and_then(Value::as_i64) != Some(IPC_VERSION) {
            return Err(invalid_frame("home peer speaks a different ipc_version"));
        }
        let home = KeyChain::from_value(field(&roger, "chain")?)?;
        let home_owner = KeyChain::from_value(field(&roger, "owner_chain")?)?;
        if !home.is_daemon()
            || roger.get("id").and_then(Value::as_str) != Some(home.id32())
            || roger.get("key_seq").and_then(Value::as_u64) != Some(home.active_key_seq())
        {
            return Err(invalid_frame("roger greeting chain does not match its id"));
        }
        home.verify_daemon_owner(&home_owner)?;
        let nonce = field(&roger, "nonce")?
            .as_str()
            .ok_or_else(|| invalid_frame("roger nonce"))?
            .to_string();
        Ok(Self {
            reader,
            writer,
            nonce,
            home,
        })
    }

    /// Send client-role `wilco` proving control of `who`'s active key.
    pub async fn authenticate(self, who: &SecretIdentity) -> Result<Ipc> {
        let key_seq = who.active_key_seq();
        let input = local_auth_signing_input(who.id32(), self.home.id32(), key_seq, &self.nonce)?;
        let pairs = vec![
            ("auth_sig", Value::str(b64_encode(&who.sign(&input)))),
            ("chain", who.chain().to_value()),
            ("id", Value::str(who.id32())),
            ("ipc_version", Value::Int(IPC_VERSION)),
            ("key_seq", Value::Int(key_seq as i64)),
            ("proto", Value::str(RPP_PROTOCOL)),
            ("role", Value::str("client")),
            ("type", Value::str("wilco")),
        ];
        let mut ipc = Ipc {
            reader: self.reader,
            writer: self.writer,
            next_req: 1,
        };
        ipc.write(&obj(pairs)).await?;
        Ok(ipc)
    }
}

pub(crate) fn obj(pairs: Vec<(&str, Value)>) -> Value {
    Value::Obj(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

impl Ipc {
    async fn write(&mut self, frame: &Value) -> Result<()> {
        let line = encode_control_line(frame)?;
        self.writer.write_all(&line).await?;
        self.writer.flush().await?;
        Ok(())
    }

    /// Send one request and return its reply; an `error` reply becomes
    /// [`Error::Rejected`].
    pub async fn request(&mut self, frame: Value) -> Result<Value> {
        let req = self.next_req;
        self.next_req += 1;
        let Value::Obj(mut pairs) = frame else {
            return Err(invalid_frame("request must be an object"));
        };
        pairs.retain(|(k, _)| k != "req");
        pairs.push(("req".to_string(), Value::Int(req)));
        self.write(&Value::Obj(pairs)).await?;
        let reply = self.reader.next().await?;
        if reply.get("type").and_then(Value::as_str) == Some("error") {
            let text = |k: &str| {
                reply
                    .get(k)
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_string()
            };
            return Err(Error::Rejected {
                code: text("code"),
                reason: text("reason"),
            });
        }
        if reply.get("req").and_then(Value::as_i64) != Some(req) {
            return Err(invalid_frame("reply does not echo the request's req"));
        }
        Ok(reply)
    }
}
