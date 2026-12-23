"""python tests/acp_cascade.py <roger-binary>

ACPv2 against a synthetic cascade host. The donor speaks just enough ACP for
the adapter to bootstrap, then serves the loopback language server itself, so
the adapter's socket-table discovery finds a listener the donor owns.
"""
import json
import os
import socket
import struct
import subprocess
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CASCADE = "11111111-2222-3333-4444-555555555555"


def envelope(flags, payload):
    body = json.dumps(payload).encode()
    return bytes([flags]) + struct.pack(">I", len(body)) + body


class Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, *_args):
        return

    def do_POST(self):
        raw = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        if self.headers.get("x-antigravity-csrf-token") != os.environ["CASCADE_TOKEN"]:
            self._json(401, {"code": "unauthenticated"})
            return
        method = self.path.rsplit("/", 1)[-1]
        if method == "StartCascade":
            body = json.loads(raw)
            assert body["source"] == "CORTEX_TRAJECTORY_SOURCE_CLI", body
            assert body["workspaceUris"][0].startswith("file://"), body
            self._json(200, {"cascadeId": CASCADE})
        elif method == "SendUserCascadeMessage":
            body = json.loads(raw)
            assert body["cascadeId"] == CASCADE, body
            # A blocking send is not answered until the reply exists, so a
            # client waiting on it cannot receive a receipt first.
            if body.get("blocking") is True:
                self.server.sent.set()
                self.server.finished.wait(5)
                self._json(200, {})
            else:
                self._json(200, {})
                self.server.sent.set()
        elif method == "StreamAgentStateUpdates":
            assert raw[:1] == b"\x00", raw[:8]
            self.server.sent.wait(5)
            time.sleep(0.4)
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            for flags, payload in self.server.frames:
                chunk = envelope(flags, payload)
                self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                self.wfile.flush()
            self.wfile.write(b"0\r\n\r\n")
            self.server.finished.set()
        elif method == "RetrieveUserQuotaSummary":
            self._json(200, {"response": {"groups": [{
                "displayName": "Plan",
                "buckets": [{"bucketId": "weekly", "displayName": "Weekly", "remainingFraction": 0.5}],
            }]}})
        else:
            self._json(404, {"code": "unimplemented"})

    def _json(self, status, body):
        data = json.dumps(body).encode()
        self.send_response(status)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)


FRAMES = [
    (0, {"update": {"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": []}}}}),
    (0, {"update": {"status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": [
                        {"plannerResponse": {"response": "A1_NATIVE"}}]}}}}),
    (0, {"update": {"status": "CASCADE_RUN_STATUS_RUNNING", "fullyIdle": False,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": [
                        {"plannerResponse": {"response": "A1_NATIVE_OK"}}]}}}}),
    (0, {"update": {"status": "CASCADE_RUN_STATUS_IDLE", "fullyIdle": True,
                    "mainTrajectoryUpdate": {"stepsUpdate": {"steps": []}}}}),
    (2, {}),
]


def serve():
    """Donor entry: answer the adapter's ACP bootstrap, then serve Connect."""
    token = os.environ["ANTIGRAVITY_SERVER_CSRF_TOKEN"]
    os.environ["CASCADE_TOKEN"] = token
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    server = ThreadingHTTPServer(("127.0.0.1", port), Handler, bind_and_activate=False)
    server.socket = sock
    server.sent = threading.Event()
    server.finished = threading.Event()
    server.frames = FRAMES
    server.server_bind = lambda: None
    server.server_activate()
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def emit(frame):
        sys.stdout.write(json.dumps(frame) + "\n")
        sys.stdout.flush()

    for line in sys.stdin:
        frame = json.loads(line)
        if frame.get("method") == "initialize":
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": 1}})
        elif frame.get("method") == "session/new":
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"sessionId": "bootstrap"}})
            break
    for line in sys.stdin:
        pass
    server.shutdown()


def drive(binary):
    child = subprocess.Popen(
        [binary, "acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )

    def call(i, method, **params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def read_until(match):
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if match(frame):
                return frame

    init = read_until(lambda f: f.get("id") == 1) if False else None
    call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
    init = read_until(lambda f: f.get("id") == 1 and "method" not in f)
    assert init["result"]["protocolVersion"] == 2, init

    call(2, "session/new", cwd="/work", mcpServers=[])
    created = read_until(lambda f: f.get("id") == 2 and "method" not in f)
    assert created["result"]["sessionId"] == CASCADE, created

    started = time.monotonic()
    call(3, "session/prompt", sessionId=CASCADE, idempotencyKey="c1",
         prompt=[{"type": "text", "text": "Reply exactly MARKER"}])
    receipt = read_until(lambda f: f.get("id") == 3 and "method" not in f)
    assert time.monotonic() - started < 0.25, "prompt receipt waited for the reply"
    assert receipt["result"]["messageId"], receipt
    text, settled = "", None
    while settled is None:
        frame = read_until(lambda _f: True)
        update = frame.get("params", {}).get("update", {})
        if update.get("sessionUpdate") == "agent_message_chunk":
            text += update["content"]["text"]
        if update.get("stopReason"):
            settled = update
    assert text == "A1_NATIVE_OK", text
    assert settled["state"] == os.environ["ACP_STOP_STATE"], settled

    call(4, "quota/status")
    quota = read_until(lambda f: f.get("id") == 4 and "method" not in f)
    assert quota["result"]["pools"][0]["meters"][0]["usedPercent"] == 50, quota

    child.kill()
    print("ok")


if __name__ == "__main__":
    if sys.argv[1:] == ["--donor"]:
        serve()
    else:
        drive(sys.argv[1])
