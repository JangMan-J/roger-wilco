//! LF-terminated control-frame I/O shared by QUIC Stream 0 and `peer.sock`
//! (`protocol.md` §1), plus the unsigned error codes.

use roger_wire::canon::{Value, parse_control_frame};
use roger_wire::wire::{MAX_CONTROL_FRAME_BYTES, encode_control_line, strip_control_line};
use std::io;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncWrite, AsyncWriteExt, BufReader};

/// Unsigned error codes (`protocol.md` §1).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Code {
    InvalidFrame,
    Unauthorized,
    NotFound,
    Conflict,
    Unavailable,
}

impl Code {
    pub fn as_str(self) -> &'static str {
        match self {
            Code::InvalidFrame => "invalid_frame",
            Code::Unauthorized => "unauthorized",
            Code::NotFound => "not_found",
            Code::Conflict => "conflict",
            Code::Unavailable => "unavailable",
        }
    }
}

/// A rejection reported to the caller as `{type:"error",[req,]code,reason}`.
#[derive(Debug)]
pub struct Reject {
    pub code: Code,
    pub reason: String,
}

impl Reject {
    pub fn new(code: Code, reason: impl Into<String>) -> Self {
        Self {
            code,
            reason: reason.into(),
        }
    }

    pub fn frame(&self, req: Option<i64>) -> Value {
        let mut pairs = vec![
            ("code".to_string(), Value::str(self.code.as_str())),
            ("reason".to_string(), Value::str(self.reason.clone())),
            ("type".to_string(), Value::str("error")),
        ];
        if let Some(req) = req {
            pairs.push(("req".to_string(), Value::Int(req)));
        }
        Value::Obj(pairs)
    }
}

impl From<io::Error> for Reject {
    fn from(e: io::Error) -> Self {
        let code = match e.kind() {
            io::ErrorKind::InvalidData | io::ErrorKind::InvalidInput => Code::InvalidFrame,
            io::ErrorKind::PermissionDenied => Code::Unauthorized,
            io::ErrorKind::NotFound => Code::NotFound,
            io::ErrorKind::AlreadyExists | io::ErrorKind::WouldBlock => Code::Conflict,
            _ => Code::Unavailable,
        };
        Reject::new(code, e.to_string())
    }
}

pub fn unauthorized(reason: impl Into<String>) -> Reject {
    Reject::new(Code::Unauthorized, reason)
}

pub fn invalid_frame(reason: impl Into<String>) -> Reject {
    Reject::new(Code::InvalidFrame, reason)
}

pub fn unavailable(reason: impl Into<String>) -> Reject {
    Reject::new(Code::Unavailable, reason)
}

/// Reads control frames, rejecting any line longer than 524,288 bytes before
/// the terminator without buffering past that bound.
pub struct FrameReader<R> {
    inner: BufReader<R>,
    line: Vec<u8>,
}

impl<R: AsyncRead + Unpin> FrameReader<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner: BufReader::new(inner),
            line: Vec::new(),
        }
    }

    /// Next decoded frame, or `None` at a clean end of stream.
    pub async fn next(&mut self) -> Result<Option<Value>, Reject> {
        loop {
            self.line.clear();
            if !self.read_line().await? {
                return Ok(None);
            }
            let Some(text) = strip_control_line(&self.line)? else {
                continue;
            };
            return Ok(Some(parse_control_frame(text)?));
        }
    }

    async fn read_line(&mut self) -> Result<bool, Reject> {
        // One byte of slack for an optional CR before LF.
        let limit = MAX_CONTROL_FRAME_BYTES + 1;
        loop {
            let available = self
                .inner
                .fill_buf()
                .await
                .map_err(|e| unavailable(format!("control stream read: {e}")))?;
            if available.is_empty() {
                if self.line.is_empty() {
                    return Ok(false);
                }
                return Err(invalid_frame("control stream ended inside a frame"));
            }
            let (take, done) = match available.iter().position(|&b| b == b'\n') {
                Some(pos) => (pos, true),
                None => (available.len(), false),
            };
            if self.line.len() + take > limit {
                return Err(invalid_frame(format!(
                    "control frame exceeds {MAX_CONTROL_FRAME_BYTES} bytes"
                )));
            }
            self.line.extend_from_slice(&available[..take]);
            self.inner.consume(if done { take + 1 } else { take });
            if done {
                return Ok(true);
            }
        }
    }
}

pub async fn write_frame<W: AsyncWrite + Unpin>(w: &mut W, frame: &Value) -> Result<(), Reject> {
    let line = encode_control_line(frame)?;
    w.write_all(&line)
        .await
        .map_err(|e| unavailable(format!("control stream write: {e}")))?;
    w.flush()
        .await
        .map_err(|e| unavailable(format!("control stream write: {e}")))
}

pub fn frame_type(frame: &Value) -> &str {
    frame.get("type").and_then(Value::as_str).unwrap_or("")
}

pub fn frame_req(frame: &Value) -> Option<i64> {
    frame.get("req").and_then(Value::as_i64)
}

pub fn req_str<'a>(frame: &'a Value, key: &str) -> Result<&'a str, Reject> {
    frame
        .get(key)
        .and_then(Value::as_str)
        .ok_or_else(|| invalid_frame(format!("missing string field {key:?}")))
}

pub fn req_u64(frame: &Value, key: &str) -> Result<u64, Reject> {
    frame
        .get(key)
        .and_then(Value::as_u64)
        .ok_or_else(|| invalid_frame(format!("missing nonnegative integer field {key:?}")))
}

pub fn req_field<'a>(frame: &'a Value, key: &str) -> Result<&'a Value, Reject> {
    frame
        .get(key)
        .ok_or_else(|| invalid_frame(format!("missing field {key:?}")))
}

pub fn obj(pairs: Vec<(&str, Value)>) -> Value {
    Value::Obj(pairs.into_iter().map(|(k, v)| (k.to_string(), v)).collect())
}
