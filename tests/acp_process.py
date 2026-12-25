"""Exercise real group shutdown, including a worker that retains the stdio pipes."""
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import tempfile
import time
import unittest


def host(roger, action):
    with subprocess.Popen(
        [roger, "acp", "open", "--config", "targets.json", "local/m"],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
    ) as proc:
        Path("roger.tmp").write_text(str(proc.pid))
        Path("roger.tmp").rename("roger")
        for i, (method, params) in enumerate(
            [
                (
                    "initialize",
                    dict(protocolVersion=2, info=dict(name="host", version="1")),
                ),
                ("session/new", dict(cwd=os.getcwd(), mcpServers=[])),
                (
                    "session/prompt",
                    dict(sessionId="s", prompt=[dict(type="text", text="work")]),
                ),
            ]
        ):
            proc.stdin.write(
                (
                    json.dumps(dict(jsonrpc="2.0", id=i, method=method, params=params))
                    + "\n"
                ).encode()
            )
            proc.stdin.flush()
            while True:
                line = proc.stdout.readline()
                if not line:
                    assert action == "kill-roger-before-receipt" and i == 2, (action, i)
                    Path("eof.tmp").write_text(str(i))
                    Path("eof.tmp").rename("eof")
                    proc.wait(timeout=8)
                    return
                frame = json.loads(line)
                if frame.get("id") == i:
                    assert "result" in frame, frame
                    break
        assert action != "kill-roger-before-receipt"
        Path("received.tmp").write_text("2")
        Path("received.tmp").rename("received")
        if action == "close":
            proc.stdin.close()
        proc.wait(timeout=8)


def busy(hold=False):
    for line in sys.stdin:
        req = json.loads(line)
        if req["method"] == "initialize":
            result = dict(
                protocolVersion=2,
                info=dict(name="busy", version="1"),
                capabilities=dict(session={}),
            )
        elif req["method"] == "session/new":
            result = dict(sessionId="s")
        elif req["method"] == "session/prompt":
            # Shell tools often start a new session to manage cancellation themselves.
            worker = subprocess.Popen(
                ["sleep", "90"], start_new_session=sys.platform == "linux"
            )
            if not hold:
                print(
                    json.dumps(
                        dict(jsonrpc="2.0", id=req["id"], result=dict(messageId="p"))
                    ),
                    flush=True,
                )
            Path("starting").write_text(f"{os.getppid()} {os.getpid()} {worker.pid}")
            Path("starting").rename("busy")
            worker.wait()
            continue
        else:
            continue
        print(json.dumps(dict(jsonrpc="2.0", id=req["id"], result=result)), flush=True)


def target():
    def record(signum, frame):
        Path(str(os.getpid())).touch()

    signal.signal(signal.SIGTERM, record)
    # Both processes inherit the handler and the stdio descriptors.
    if not os.fork():
        Path("ready").write_text(f"{os.getppid()} {os.getpid()} {os.getpgrp()}")
    elif sys.argv[2] == "eof":
        sys.stdin.read()
        return
    while True:
        signal.pause()


def send(pid, sig):
    try:
        os.kill(pid, sig)
        return True
    except ProcessLookupError:
        return False


class Groups(unittest.TestCase):
    def test_failure_keeps_stderr_tail(self):
        # Force protocol EOF before the diagnostic as well as testing normal exit.
        for early_eof in (False, True):
            with self.subTest(early_eof=early_eof):
                script = ("import os, sys; "
                          + ("os.close(1); " if early_eof else "")
                          + "print('x' * 100000, 'last diagnostic', file=sys.stderr); sys.exit(13)")
                command = [sys.executable, "-I", "-c", script]
                result = subprocess.run([sys.argv[1], "acpx", "agent", "--", *command],
                                        input=b"", capture_output=True, timeout=5)
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(b"exit status: 13", result.stderr)
                self.assertIn(b"last diagnostic", result.stderr[-256:])

    def test_cleanup(self):
        for route, action in [("agent", "eof"), ("agent", "stall"), ("agent", signal.SIGTERM),
                              ("open", signal.SIGINT), ("list", signal.SIGTERM)]:
            with self.subTest(route=route, action=action), tempfile.TemporaryDirectory() as root:
                self.check_group(Path(root), route, action)

        for action in (
            "close",
            "kill-host",
            "kill-roger-before-receipt",
            "kill-roger",
        ):
            with self.subTest(action=action), tempfile.TemporaryDirectory() as root:
                self.check_open(Path(root), action)

    def check_open(self, root, action):
        before_receipt = action == "kill-roger-before-receipt"
        script = [sys.executable, "-I", str(Path(__file__).resolve())]
        command = [*script, "busy", *(["hold"] if before_receipt else [])]
        (root / "targets.json").write_text(
            json.dumps(
                {
                    "targets": [
                        {
                            "id": "local",
                            "harness_label": "fixture",
                            "acp_version": 2,
                            "transport": "local",
                            "command": command,
                        }
                    ]
                }
            )
        )
        host_proc = subprocess.Popen(
            [*script, "host", sys.argv[1], action],
            cwd=root,
            env=dict(os.environ, XDG_STATE_HOME=str(root)),
        )
        pids = []
        try:
            ready = [root / "roger", root / "busy"]
            if not before_receipt:
                ready.append(root / "received")
            deadline = time.monotonic() + 5
            while not all(p.exists() and p.stat().st_size for p in ready):
                self.assertLess(time.monotonic(), deadline, host_proc.poll())
                time.sleep(0.01)
            if before_receipt:
                self.assertFalse((root / "received").exists())
            roger = int((root / "roger").read_text())
            pids = [roger, *map(int, (root / "busy").read_text().split())]
            if action == "kill-host":
                host_proc.kill()
            elif action in ("kill-roger-before-receipt", "kill-roger"):
                send(roger, signal.SIGKILL)
            status = host_proc.wait(timeout=6)
            self.assertEqual(status, -signal.SIGKILL if action == "kill-host" else 0)
            self.assertEqual((root / "eof").exists(), before_receipt)
            self.assertEqual((root / "received").exists(), not before_receipt)
            deadline = time.monotonic() + 4
            while any(send(p, 0) for p in pids) and time.monotonic() < deadline:
                time.sleep(0.02)
            self.assertEqual([p for p in pids if send(p, 0)], [], (action, pids))
            pids.clear()
        finally:
            host_proc.kill()
            host_proc.wait()
            for pid in pids:
                send(pid, signal.SIGKILL)

    def check_group(self, root, route, action):
        command = [sys.executable, "-I", str(Path(__file__).resolve()), "target", str(action)]
        config = root / "targets.json"
        config.write_text(json.dumps({"targets": [{"id": "local", "harness_label": "fixture",
            "acp_version": 2, "transport": "local", "command": command}]}))
        args = {"agent": ["--", *command], "open": ["--config", config, "local/m"],
                "list": ["--config", config, "--cache", root / "cache.json"]}[route]
        proc = subprocess.Popen([sys.argv[1], "acpx", route, *args], cwd=root, stdin=subprocess.PIPE)
        pids = []
        try:
            ready = root / "ready"
            deadline = time.monotonic() + 5
            while not ready.exists() or not ready.stat().st_size:
                self.assertLess(time.monotonic(), deadline, proc.poll())
                time.sleep(0.01)
            front, worker, group = map(int, ready.read_text().split())
            pids = [front, worker]
            if action in ("eof", "stall"):
                proc.stdin.close()
            else:
                proc.send_signal(action)
            self.assertEqual(proc.wait(timeout=5), 0)
            deadline = time.monotonic() + 2
            while any(send(pid, 0) for pid in pids) and time.monotonic() < deadline:
                time.sleep(0.01)
            self.assertEqual(group, front)
            self.assertFalse(send(front, 0), "front still present")
            self.assertFalse(send(worker, 0), "worker still present")
            self.assertFalse(send(-group, 0), "group still present")
            self.assertTrue((root / str(worker)).exists(), "worker missed TERM")
            if action != "eof":
                self.assertTrue((root / str(front)).exists(), "front missed TERM")
        finally:
            proc.kill()
            proc.wait()
            proc.stdin.close()
            for pid in pids:
                send(pid, signal.SIGKILL)


if __name__ == "__main__":
    if sys.argv[1] == "host":
        host(*sys.argv[2:])
    elif sys.argv[1] == "busy":
        busy(sys.argv[2:] == ["hold"])
    elif sys.argv[1] == "target":
        target()
    else:
        unittest.main(argv=sys.argv[:1])
