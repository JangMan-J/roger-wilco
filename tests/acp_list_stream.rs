//! `roger acpx list --stream` at the command line, against scripted local agents.
#![cfg(unix)]
use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::io::{BufRead, BufReader};
use std::path::{Path, PathBuf};
use std::process::{Child, ChildStdout, Command, Stdio};

/// Logs each start and end. `gated` modes answer once the `release` file exists.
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
        result = {"protocolVersion": 2, "capabilities": {}, "authMethods": [
            {"methodId": "login", "name": "Sign in", "type": "terminal", "args": ["login"]}]}
    elif msg["method"] == "session/new":
        while mode.startswith("gated") and not os.path.exists(folder + "/release"):
            time.sleep(0.01)
        if mode == "signed-out":
            error = {"code": -32000, "message": "Authentication required"}
        result = {"sessionId": "s", "configOptions": [{"configId": "model", "category": "model", "type": "select",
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
    let targets = ["gated", "gated-too", "fast", "signed-out", "broken"];
    let bench = Bench::new(&targets);
    let (mut child, mut events) = bench.stream();
    let first = events.next().expect("a listing before any agent answers");
    assert_eq!(first["event"], "listing");
    assert_eq!(keys(&first), ["pinned/fixed"]);
    let checking = first["unprobed_targets"].as_array().unwrap();
    let checking: Vec<_> = checking.iter().map(|t| t["target"].clone()).collect();
    assert_eq!(checking, targets);

    // Held targets delay nobody else.
    let mut next = |count| -> BTreeMap<String, Value> {
        let reports = events.by_ref().take(count);
        reports
            .map(|event| {
                assert_eq!(event["event"], "target");
                (event["target"].as_str().unwrap().to_owned(), event)
            })
            .collect()
    };
    let early = next(3);
    assert_eq!(early["fast"]["status"], "ready");
    assert_eq!(keys(&early["fast"]), ["fast/m"]);
    let signed_out = &early["signed-out"];
    assert_eq!(signed_out["status"], "auth_required");
    assert_eq!(signed_out["auth_methods"][0]["methodId"], "login");
    assert_eq!(early["broken"]["status"], "failed");
    assert!(!early["broken"]["reason"].as_str().unwrap().is_empty());

    bench.release();
    let late = next(2);
    assert_eq!(keys(&late["gated"]), ["gated/m"]);
    assert_eq!(keys(&late["gated-too"]), ["gated-too/m"]);
    assert!(next(1).is_empty());
    assert!(child.wait().unwrap().success());

    // Each agent was started once.
    assert_eq!(bench.log().len(), 2 * targets.len());
    assert_eq!(
        bench.cached(),
        ["pinned/fixed", "gated/m", "gated-too/m", "fast/m"]
    );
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
