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
    if sys.argv[1] == "target":
        target()
    else:
        unittest.main(argv=sys.argv[:1])
