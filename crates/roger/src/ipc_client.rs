//! `0600` `peer.sock` transport (`ipc_version: 1`): verify the home daemon's
//! `roger` greeting, answer with client-role `wilco` signed under
//! `rpp-local-auth/1`, then multiplex concurrent requests and `follow` streams
//! by `req` (`protocol.md` §§1, 6).

use crate::{Error, Result};
use roger_crypto::ed25519_strict::b64_encode;
use roger_crypto::keychain::{KeyChain, SecretIdentity};
use roger_crypto::sig::local_auth_signing_input;
use roger_wire::canon::{Value, parse_control_frame};
use roger_wire::wire::{
    IPC_VERSION, MAX_CONTROL_FRAME_BYTES, RPP_PROTOCOL, encode_control_line, strip_control_line,
};
use std::collections::HashMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
#[cfg(unix)]
use tokio::net::unix::{OwnedReadHalf, OwnedWriteHalf};
#[cfg(windows)]
use tokio::net::windows::named_pipe::{ClientOptions, NamedPipeClient};
#[cfg(windows)]
type OwnedReadHalf = tokio::io::ReadHalf<NamedPipeClient>;
#[cfg(windows)]
type OwnedWriteHalf = tokio::io::WriteHalf<NamedPipeClient>;
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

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
    pub home_owner: KeyChain,
}

type PendingMap = Mutex<HashMap<i64, mpsc::UnboundedSender<Result<Value>>>>;

pub(crate) struct Ipc {
    writer: Arc<tokio::sync::Mutex<OwnedWriteHalf>>,
    pending: Arc<PendingMap>,
    next_req: Arc<AtomicI64>,
    reader_task: JoinHandle<()>,
}

impl Drop for Ipc {
    fn drop(&mut self) {
        self.reader_task.abort();
    }
}

pub(crate) struct RawStream {
    req: i64,
    rx: tokio::sync::Mutex<mpsc::UnboundedReceiver<Result<Value>>>,
    pending: Arc<PendingMap>,
    writer: Arc<tokio::sync::Mutex<OwnedWriteHalf>>,
    next_req: Arc<AtomicI64>,
}

impl RawStream {
    pub async fn next(&self) -> Option<Result<Value>> {
        self.rx.lock().await.recv().await
    }

    /// Write one frame on this stream's request id (e.g. ACP tunnel data).
    pub async fn send(&self, frame: Value) -> Result<()> {
        let Value::Obj(mut pairs) = frame else {
            return Err(invalid_frame("stream frame must be an object"));
        };
        pairs.retain(|(k, _)| k != "req");
        pairs.push(("req".to_string(), Value::Int(self.req)));
        let line = encode_control_line(&Value::Obj(pairs))?;
        let mut w = self.writer.lock().await;
        w.write_all(&line).await?;
        w.flush().await?;
        Ok(())
    }
}

impl Drop for RawStream {
    fn drop(&mut self) {
        self.pending.lock().unwrap().remove(&self.req);
        let unfollow_req = self.next_req.fetch_add(1, Ordering::Relaxed);
        let target_req = self.req;
        let writer = self.writer.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let frame = obj(vec![
                    ("req", Value::Int(unfollow_req)),
                    ("target_req", Value::Int(target_req)),
                    ("type", Value::str("unfollow")),
                ]);
                if let Ok(line) = encode_control_line(&frame) {
                    let mut guard = writer.lock().await;
                    let _ = guard.write_all(&line).await;
                    let _ = guard.flush().await;
                }
            });
        }
    }
}

struct PendingGuard {
    req: i64,
    pending: Arc<PendingMap>,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        self.pending.lock().unwrap().remove(&self.req);
    }
}

fn field<'a>(frame: &'a Value, key: &str) -> Result<&'a Value> {
    frame
        .get(key)
        .ok_or_else(|| invalid_frame(format!("roger greeting lacks {key}")))
}

#[cfg(windows)]
async fn connect_pipe(path: &Path) -> io::Result<NamedPipeClient> {
    use std::os::windows::ffi::OsStrExt;
    use windows_sys::Win32::{Foundation::ERROR_PIPE_BUSY, System::Pipes::WaitNamedPipeW};
    if !path.starts_with(r"\\.\pipe\") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "expected a local named pipe",
        ));
    }
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        match ClientOptions::new().open(path) {
            Err(e) if e.raw_os_error() == Some(ERROR_PIPE_BUSY as i32) => {
                let name: Vec<_> = path.as_os_str().encode_wide().chain([0]).collect();
                let wait = deadline
                    .saturating_duration_since(std::time::Instant::now())
                    .as_millis() as u32;
                if wait == 0 {
                    return Err(e);
                }
                tokio::task::spawn_blocking(move || {
                    // SAFETY: name is a terminated UTF-16 path valid throughout the blocking wait.
                    if unsafe { WaitNamedPipeW(name.as_ptr(), wait) } == 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(())
                    }
                })
                .await
                .map_err(io::Error::other)??;
            }
            result => return result,
        }
    }
}

impl Greeted {
    pub async fn connect(socket: &Path) -> Result<Self> {
        #[cfg(unix)]
        let (read, writer) = tokio::net::UnixStream::connect(socket).await?.into_split();
        #[cfg(windows)]
        let (read, writer) = tokio::io::split(connect_pipe(socket).await?);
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
            home_owner,
        })
    }

    /// Send client-role `wilco` proving control of `who`'s active key.
    pub async fn authenticate(mut self, who: &SecretIdentity, nick: Option<&str>) -> Result<Ipc> {
        let key_seq = who.active_key_seq();
        let input = local_auth_signing_input(who.id32(), self.home.id32(), key_seq, &self.nonce)?;
        let mut pairs = vec![
            ("auth_sig", Value::str(b64_encode(&who.sign(&input)))),
            ("chain", who.chain().to_value()),
            ("id", Value::str(who.id32())),
            ("ipc_version", Value::Int(IPC_VERSION)),
            ("key_seq", Value::Int(key_seq as i64)),
            ("proto", Value::str(RPP_PROTOCOL)),
            ("role", Value::str("client")),
            ("type", Value::str("wilco")),
        ];
        if let Some(n) = nick {
            pairs.push(("nick", Value::str(n)));
        }
        let line = encode_control_line(&obj(pairs))?;
        self.writer.write_all(&line).await?;
        self.writer.flush().await?;

        let pending: Arc<PendingMap> = Arc::new(Mutex::new(HashMap::new()));
        let pending_reader = pending.clone();
        let mut reader = self.reader;
        let reader_task = tokio::spawn(async move {
            loop {
                match reader.next().await {
                    Ok(frame) => {
                        if let Some(req) = frame.get("req").and_then(Value::as_i64) {
                            let tx = pending_reader.lock().unwrap().get(&req).cloned();
                            if let Some(tx) = tx {
                                let _ = tx.send(Ok(frame));
                            }
                        } else if frame.get("type").and_then(Value::as_str) == Some("error") {
                            let code = frame
                                .get("code")
                                .and_then(Value::as_str)
                                .unwrap_or("unavailable")
                                .to_string();
                            let reason = frame
                                .get("reason")
                                .and_then(Value::as_str)
                                .unwrap_or_default()
                                .to_string();
                            let waiters: Vec<_> = pending_reader
                                .lock()
                                .unwrap()
                                .drain()
                                .map(|(_, tx)| tx)
                                .collect();
                            for tx in waiters {
                                let _ = tx.send(Err(Error::Rejected {
                                    code: code.clone(),
                                    reason: reason.clone(),
                                }));
                            }
                            break;
                        }
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        let waiters: Vec<_> = pending_reader
                            .lock()
                            .unwrap()
                            .drain()
                            .map(|(_, tx)| tx)
                            .collect();
                        for tx in waiters {
                            let _ = tx.send(Err(match &err {
                                Error::Rejected { code, reason } => Error::Rejected {
                                    code: code.clone(),
                                    reason: reason.clone(),
                                },
                                Error::Io(io_err) => {
                                    io::Error::new(io_err.kind(), msg.clone()).into()
                                }
                            }));
                        }
                        break;
                    }
                }
            }
        });

        Ok(Ipc {
            writer: Arc::new(tokio::sync::Mutex::new(self.writer)),
            pending,
            next_req: Arc::new(AtomicI64::new(1)),
            reader_task,
        })
    }
}

pub(crate) fn obj(pairs: Vec<(&str, Value)>) -> Value {
    Value::Obj(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}

pub(crate) fn frame_to_result(reply: Value) -> Result<Value> {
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
    Ok(reply)
}

impl Ipc {
    pub(crate) fn is_closed(&self) -> bool {
        self.reader_task.is_finished()
    }

    async fn write_with_req(&self, frame: Value, req: i64) -> Result<()> {
        let Value::Obj(mut pairs) = frame else {
            return Err(invalid_frame("request must be an object"));
        };
        pairs.retain(|(k, _)| k != "req");
        pairs.push(("req".to_string(), Value::Int(req)));
        let line = encode_control_line(&Value::Obj(pairs))?;
        let mut w = self.writer.lock().await;
        w.write_all(&line).await?;
        w.flush().await?;
        Ok(())
    }

    /// Send one request and return its reply; an `error` reply becomes [`Error::Rejected`].
    pub async fn request(&self, frame: Value) -> Result<Value> {
        let req = self.next_req.fetch_add(1, Ordering::Relaxed);
        let (tx, mut rx) = mpsc::unbounded_channel();
        self.pending.lock().unwrap().insert(req, tx);
        let _guard = PendingGuard {
            req,
            pending: self.pending.clone(),
        };
        self.write_with_req(frame, req).await?;
        let reply = rx.recv().await.ok_or_else(|| {
            Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "home peer closed peer.sock before reply",
            ))
        })??;
        let reply = frame_to_result(reply)?;
        if reply.get("req").and_then(Value::as_i64) != Some(req) {
            return Err(invalid_frame("reply does not echo the request's req"));
        }
        Ok(reply)
    }

    /// Open a multi-frame stream (such as `follow`) keyed by `req`.
    pub async fn open_stream(&self, frame: Value) -> Result<RawStream> {
        let req = self.next_req.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = mpsc::unbounded_channel();
        self.pending.lock().unwrap().insert(req, tx);
        if let Err(err) = self.write_with_req(frame, req).await {
            self.pending.lock().unwrap().remove(&req);
            return Err(err);
        }
        Ok(RawStream {
            req,
            rx: tokio::sync::Mutex::new(rx),
            pending: self.pending.clone(),
            writer: self.writer.clone(),
            next_req: self.next_req.clone(),
        })
    }
}
