//! One donor process and its control channel: line-delimited JSON both ways, with
//! `control_request` and `control_response` frames multiplexed among the messages.
use serde_json::{Value, json};
use std::{path::Path, process::Stdio, time::Duration};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::{ChildStdin, Command},
    sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel},
    task::JoinSet,
    time::timeout,
};

const FLAGS: [&str; 11] = [
    "--output-format",
    "stream-json",
    "--verbose",
    "--input-format",
    "stream-json",
    "--permission-prompt-tool=stdio",
    "--include-partial-messages",
    "--replay-user-messages",
    "--setting-sources",
    "",
    "--strict-mcp-config",
];
/// The donor's own tools that do not overlap a workspace the client lends.
const BESIDE_LENT: &str = "Skill,CronCreate,CronList,CronDelete";
/// How long a donor may take to leave after its input closes.
const LEAVE: Duration = Duration::from_secs(3);

/// What the bridge hears from its donors, by the number it gave each one.
pub(super) enum Event {
    Frame(u64, Value),
    /// The process is gone and its output is fully read.
    Closed(u64),
    /// Work that was asked to stop has had its time.
    Overdue(u64),
    /// The client has had its time to list the lent tools.
    Listed(u64),
}

enum Order {
    Line(Value),
    Kill,
}

/// The sending half. Dropping it closes the donor's input, which ends it.
pub(super) struct Line(UnboundedSender<Order>);

impl Line {
    /// A donor that already left reports it through `Event::Closed`.
    pub(super) fn send(&self, frame: Value) {
        let _ = self.0.send(Order::Line(frame));
    }

    /// A line to a donor that is on its way out.
    pub(super) fn closed() -> Self {
        Self(unbounded_channel().0)
    }

    pub(super) fn kill(&self) {
        let _ = self.0.send(Order::Kill);
    }
}

pub(super) fn request(id: &str, subtype: &str, mut body: Value) -> Value {
    body["subtype"] = json!(subtype);
    json!({"type":"control_request","request_id":id,"request":body})
}

pub(super) fn answer(id: &str, body: Value) -> Value {
    json!({"type":"control_response","response":{"subtype":"success","request_id":id,"response":body}})
}

pub(super) fn refuse(id: &str, why: &str) -> Value {
    json!({"type":"control_response","response":{"subtype":"error","request_id":id,"error":why}})
}

pub(super) fn user(id: &str, content: &[Value]) -> Value {
    json!({"type":"user","uuid":id,"parent_tool_use_id":null,"session_id":"",
        "message":{"role":"user","content":content}})
}

/// How one session's donor is started.
#[derive(Clone, Debug, Default, PartialEq)]
pub(super) struct Setup {
    pub cwd: String,
    pub dirs: Vec<String>,
    /// Names of the servers whose tools the client lends in-band.
    pub lent: Vec<String>,
    /// Servers the donor connects to by itself, in its own configuration format.
    pub external: serde_json::Map<String, Value>,
    /// Instructions, and whether they replace the donor's own.
    pub prompt: Option<(bool, String)>,
}

/// Which conversation the donor opens.
pub(super) enum Open<'a> {
    New(&'a str),
    Saved(&'a str, Option<&'a str>),
    /// Account and catalog questions only; nothing is written.
    Detached,
}

pub(super) fn args(setup: &Setup, open: &Open) -> Vec<String> {
    let mut args: Vec<String> = FLAGS.iter().map(|&f| f.into()).collect();
    let mut flag = |name: &str, value: &str| args.extend([name.to_owned(), value.to_owned()]);
    if !setup.lent.is_empty() {
        flag("--tools", BESIDE_LENT);
    }
    if !setup.external.is_empty() {
        let config = json!({"mcpServers":setup.external}).to_string();
        flag("--mcp-config", &config);
    }
    if let Some((replace, text)) = &setup.prompt {
        let name = if *replace {
            "--system-prompt"
        } else {
            "--append-system-prompt"
        };
        flag(name, text);
    }
    for dir in &setup.dirs {
        flag("--add-dir", dir);
    }
    match open {
        Open::New(id) => flag("--session-id", id),
        Open::Saved(id, at) => {
            flag("--resume", id);
            if let Some(at) = at {
                flag("--resume-session-at", at);
            }
        }
        Open::Detached => args.push("--no-session-persistence".into()),
    }
    args
}

/// Start a donor in its own process group. Its frames, and then its end, arrive on `events`.
pub(super) fn spawn(
    number: u64,
    program: &str,
    args: Vec<String>,
    cwd: &str,
    config_dir: Option<&Path>,
    events: UnboundedSender<Event>,
    running: &mut JoinSet<()>,
) -> std::io::Result<Line> {
    let mut command = Command::new(program);
    command
        .args(args)
        .current_dir(cwd)
        // Set when this process itself runs under such a donor.
        .env_remove("CLAUDECODE")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true);
    if std::env::var_os("CLAUDE_CODE_THINKING_DISPLAY").is_none() {
        command.env("CLAUDE_CODE_THINKING_DISPLAY", "summarized");
    }
    if let Some(dir) = config_dir {
        command.env("CLAUDE_CONFIG_DIR", dir);
    }
    #[cfg(unix)]
    command.process_group(0);
    let mut child = command.spawn()?;
    // Background commands of the donor outlive it unless their group is ended.
    #[cfg(unix)]
    let group = crate::group::Group::new(&child);
    let stdin = child.stdin.take().expect("piped stdin");
    let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
    let (tx, orders) = unbounded_channel();
    running.spawn(async move {
        let frames = events.clone();
        let mut reader = tokio::spawn(async move {
            while let Ok(Some(line)) = lines.next_line().await {
                if let Ok(frame) = serde_json::from_str(&line)
                    && frames.send(Event::Frame(number, frame)).is_err()
                {
                    return;
                }
            }
        });
        let left = tokio::select! {
            asked = deliver(stdin, orders) => !asked && timeout(LEAVE, child.wait()).await.is_ok(),
            _ = child.wait() => true,
        };
        if !left {
            let _ = child.kill().await;
        }
        #[cfg(unix)]
        drop(group);
        // The last frames can still be in the pipe; a survivor of the group cannot hold it.
        if timeout(LEAVE, &mut reader).await.is_err() {
            reader.abort();
        }
        let _ = events.send(Event::Closed(number));
    });
    Ok(Line(tx))
}

/// Write until the sender is dropped, or `true` when the donor is to be killed.
async fn deliver(mut stdin: ChildStdin, mut orders: UnboundedReceiver<Order>) -> bool {
    while let Some(order) = orders.recv().await {
        let Order::Line(frame) = order else {
            return true;
        };
        let mut line = frame.to_string();
        line.push('\n');
        if stdin.write_all(line.as_bytes()).await.is_err() || stdin.flush().await.is_err() {
            // The donor stopped reading; its exit follows.
            std::future::pending::<()>().await;
        }
    }
    false
}

/// Deliver one event later, unless the bridge is gone by then.
pub(super) fn later(after: Duration, event: Event, events: &UnboundedSender<Event>) {
    let events = events.clone();
    tokio::spawn(async move {
        // no-poll: one-shot deadline for a donor or client that never answers
        tokio::time::sleep(after).await;
        let _ = events.send(event);
    });
}
