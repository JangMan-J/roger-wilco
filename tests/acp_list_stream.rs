//! `roger acpx list --stream` at the command line, against scripted local agents.
#![cfg(unix)]
use serde_json::{Value, json};
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};

/// Logs each start and end. `gated` answers once the `release` file exists.
const AGENT: &str = r#"
import json, os, sys, time
folder, mode = sys.argv[1:]
def log(what):
    with open(folder + "/log", "a") as f:
        f.write(what + " " + mode + "\n")
log("start")
if mode == "broken":
    log("end")
    sys.exit(3)
for line in sys.stdin:
    msg = json.loads(line)
    error = None
    if msg["method"] == "initialize":
        result = {"protocolVersion": 1, "agentCapabilities": {}, "authMethods": [
            {"id": "login", "name": "Sign in", "type": "terminal", "args": ["login"]}]}
    elif msg["method"] == "session/new":
        while mode == "gated" and not os.path.exists(folder + "/release"):
            time.sleep(0.01)
        if mode == "signed-out":
            error = {"code": -32000, "message": "Authentication required"}
        result = {"sessionId": "s", "configOptions": [{"id": "model", "category": "model", "type": "select",
            "currentValue": "m", "options": [{"value": "m", "name": mode}]}]}
        log("end")
    else:
        result = {}
    print(json.dumps({"jsonrpc": "2.0", "id": msg["id"], **({"error": error} if error else {"result": result})}), flush=True)
"#;

struct Bench(tempfile::TempDir);

impl Bench {
    fn new(modes: &[&str]) -> Self {
        let bench = Self(tempfile::tempdir().unwrap());
        let mut targets = vec![json!({
            "id": "pinned", "harness_label": "Pinned", "transport": "local",
            "command": ["not-launched"], "models": [{"id": "fixed", "name": "Fixed"}]
        })];
        targets.extend(modes.iter().map(|mode| {
            json!({"id": mode, "harness_label": mode, "transport": "local",
                "command": ["python3", "-c", AGENT, bench.path(""), mode]})
        }));
        std::fs::write(
            bench.path("targets.json"),
            json!({"targets": targets}).to_string(),
        )
        .unwrap();
        bench
    }

    fn path(&self, name: &str) -> PathBuf {
        self.0.path().join(name)
    }

    fn list(&self, flags: &[&str]) -> Command {
        let mut command = Command::new(env!("CARGO_BIN_EXE_roger"));
        command
            .args(["acpx", "list"])
            .args(flags)
            .arg("--config")
            .arg(self.path("targets.json"))
            .arg("--cache")
            .arg(self.path("cache.json"));
        command
    }

    fn stream(&self) -> (Child, Events) {
        let mut child = self
            .list(&["--stream"])
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let events = Events(BufReader::new(child.stdout.take().unwrap()).lines());
        (child, events)
    }

    /// Cached rows, without starting an agent.
    fn cached(&self) -> Vec<Value> {
        let output = self.list(&["--json", "--no-probe"]).output().unwrap();
        keys(&serde_json::from_slice(&output.stdout).unwrap())
    }

    fn log(&self) -> Vec<String> {
        lines(&self.path("log"))
    }

    fn release(&self) {
        std::fs::write(self.path("release"), "").unwrap();
    }
}

struct Events(std::io::Lines<BufReader<ChildStdout>>);

impl Iterator for Events {
    type Item = Value;
    fn next(&mut self) -> Option<Value> {
        Some(serde_json::from_str(&self.0.next()?.unwrap()).unwrap())
    }
}

fn lines(path: &Path) -> Vec<String> {
    let text = std::fs::read_to_string(path).unwrap_or_default();
    text.lines().map(str::to_owned).collect()
}

fn keys(listing: &Value) -> Vec<Value> {
    let rows = listing["models"].as_array().unwrap();
    rows.iter().map(|row| row["key"].clone()).collect()
}

#[test]
fn known_rows_come_first_and_each_target_follows_when_its_own_probe_ends() {
    let bench = Bench::new(&["gated", "fast", "signed-out", "broken"]);
    let (mut child, mut events) = bench.stream();
    let first = events.next().expect("a listing before any agent answers");
    assert_eq!(first["event"], "listing");
    assert_eq!(keys(&first), ["pinned/fixed"]);
    let checking = first["unprobed_targets"].as_array().unwrap();
    let checking: Vec<_> = checking.iter().map(|t| t["target"].clone()).collect();
    assert_eq!(checking, ["gated", "fast", "signed-out", "broken"]);

    // The held target delays nobody else.
    let fast = events.next().unwrap();
    assert_eq!(
        (&fast["event"], &fast["target"]),
        (&json!("target"), &json!("fast"))
    );
    assert_eq!(
        (&fast["status"], keys(&fast)),
        (&json!("ready"), vec![json!("fast/m")])
    );
    let signed_out = events.next().unwrap();
    assert_eq!(signed_out["target"], "signed-out");
    assert_eq!(signed_out["status"], "auth_required");
    assert_eq!(signed_out["auth_methods"][0]["methodId"], "login");
    let broken = events.next().unwrap();
    assert_eq!(
        (&broken["target"], &broken["status"]),
        (&json!("broken"), &json!("failed"))
    );
    assert!(!broken["reason"].as_str().unwrap().is_empty());

    bench.release();
    let gated = events.next().unwrap();
    assert_eq!(
        (&gated["target"], keys(&gated)),
        (&json!("gated"), vec![json!("gated/m")])
    );
    assert!(events.next().is_none());
    assert!(child.wait().unwrap().success());

    // Never more than two agents at once, and each asked once.
    let mut running = 0;
    for line in bench.log() {
        running += if line.starts_with("start") { 1 } else { -1 };
        assert!(running <= 2, "{:?}", bench.log());
    }
    assert_eq!(bench.log().len(), 8);
    assert_eq!(bench.cached(), ["pinned/fixed", "gated/m", "fast/m"]);
}

#[test]
fn a_second_client_shares_a_running_probe_and_a_departed_one_does_not_stop_it() {
    let bench = Bench::new(&["gated"]);
    let (mut departed, mut events) = bench.stream();
    events.next().unwrap();
    while bench.log().is_empty() {
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    drop(events);
    let (mut child, mut events) = bench.stream();
    assert_eq!(
        events.next().unwrap()["unprobed_targets"][0]["target"],
        "gated"
    );
    bench.release();
    let report = events.next().unwrap();
    assert_eq!(
        (&report["status"], keys(&report)),
        (&json!("ready"), vec![json!("gated/m")])
    );
    assert!(child.wait().unwrap().success());
    assert!(departed.wait().unwrap().success());
    assert_eq!(bench.log(), ["start gated", "end gated"]);
    assert_eq!(bench.cached(), ["pinned/fixed", "gated/m"]);

    // A failure is not cached, so a later client asks again.
    let bench = Bench::new(&["broken"]);
    for _ in 0..2 {
        let (mut child, events) = bench.stream();
        assert_eq!(events.last().unwrap()["status"], "failed");
        assert!(child.wait().unwrap().success());
    }
    assert_eq!(bench.log().len(), 4);
}
