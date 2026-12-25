"""python tests/acp_cascade.py <roger-binary>

ACPv2 against a synthetic cascade host. The donor speaks just enough ACP for
the adapter to bootstrap, then serves the loopback language server itself, so
the adapter's socket-table discovery finds a listener the donor owns.
"""
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import tempfile
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

CASCADE = "11111111-2222-3333-4444-555555555555"
MISSING = "0a00a000-00a0-4000-8000-000000000000"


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
            self.server.trajectories[CASCADE] = {
                "trajectoryId": "traj-1",
                "status": "CASCADE_RUN_STATUS_IDLE",
                "createdTime": "2026-12-25T15:00:00Z",
                "workspaces": [{"workspaceFolderAbsoluteUri": body["workspaceUris"][0]}],
                "trajectoryMetadata": {"workspaceUris": body["workspaceUris"]},
            }
            self._json(200, {"cascadeId": CASCADE})
        elif method == "SubscribeToMcpServerStates":
            # Connect server stream: one PENDING frame, then READY after the
            # fixture delay (or never, in the timeout scenario).
            self.server.subscribed = True
            scenario = os.environ.get("ACP_SCENARIO")
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()

            def emit(payload):
                chunk = envelope(0, payload)
                self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
                self.wfile.flush()

            server_name = os.environ["ACP_READY_SERVER"]
            emit({"states": [{"spec": {"serverName": server_name},
                              "status": "MCP_SERVER_STATUS_PENDING"}], "isLoading": True})
            if scenario == "readiness":
                time.sleep(0.4)
                self.server.ready_at = time.monotonic()
                emit({"states": [{"spec": {"serverName": server_name},
                                  "status": "MCP_SERVER_STATUS_READY",
                                  "tools": [{"name": "early"}]}]})
            # Hold the stream open until the first send has been admitted.
            self.server.sent.wait(10)
        elif method == "SendUserCascadeMessage":
            body = json.loads(raw)
            assert body["cascadeId"] == CASCADE, body
            self.server.send_at = time.monotonic()
            if os.environ.get("ACP_READY_RECORD"):
                with open(os.environ["ACP_READY_RECORD"], "w") as out:
                    json.dump({"subscribed": self.server.subscribed,
                               "ready_at": self.server.ready_at,
                               "send_at": self.server.send_at}, out)
            # Every send removes the marketplace section, so the planner prefix
            # stays byte-stable across turns.
            config = body["cascadeConfig"]["plannerConfig"]
            assert config["promptSectionCustomizationConfig"]["removePromptSections"] == [
                "featured_plugins"], body
            if os.environ.get("ACP_SENDS_FILE"):
                with open(os.environ["ACP_SENDS_FILE"], "a") as out:
                    out.write(json.dumps(body["cascadeConfig"]) + "\n")
            # A blocking send is not answered until the reply exists, so a
            # client waiting on it cannot receive a receipt first.
            if body.get("blocking") is True:
                self.server.sent.set()
                self.server.finished.wait(5)
                self._json(200, {})
            else:
                self._json(200, {})
                self.server.sent.set()
        elif method == "HandleCascadeUserInteraction":
            body = json.loads(raw)
            self.server.answers.append(body)
            interaction = body["interaction"]
            assert body["cascadeId"] == CASCADE, body
            assert interaction["trajectoryId"] == "traj-a6", body
            if "elicitation" in interaction:
                assert interaction["stepIndex"] == 0, body
                if os.environ.get("ACP_ELICIT_MODE") != "forward":
                    assert interaction["elicitation"]["action"] == "cancel", body
                else:
                    assert interaction["elicitation"]["action"] == "accept", body
                    assert json.loads(interaction["elicitation"]["contentJson"]) == {"color": "green"}, body
                self.server.answered_elicit.set()
            elif "askQuestion" in interaction:
                assert interaction["stepIndex"] == 1, body
                assert interaction["askQuestion"]["cancelled"] is True, body
                self.server.answered_question.set()
            else:
                raise AssertionError(body)
            self._json(200, {})
        elif method == "CancelCascadeInvocation":
            body = json.loads(raw)
            assert body["cascadeId"] == CASCADE, body
            self.server.cancelled.set()
            self._json(200, {})
        elif method == "StreamAgentStateUpdates":
            assert raw[:1] == b"\x00", raw[:8]
            self.server.sent.wait(5)
            time.sleep(0.4)
            self.send_response(200)
            self.send_header("Content-Type", "application/connect+json")
            self.send_header("Transfer-Encoding", "chunked")
            self.end_headers()
            if os.environ.get("ACP_SCENARIO") == "interactions":
                self._stream_interactions()
                return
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
        elif method == "GetAuthStatus":
            valid = os.environ.get("ACP_AUTH_VALID", "1") == "1"
            self._json(200, {"authResult": {"hasValidAuth": valid}})
        elif method == "GetAllCascadeTrajectories":
            self._json(200, {"trajectorySummaries": dict(self.server.trajectories)})
        elif method == "GetConversationMetadata":
            body = json.loads(raw)
            cid = body.get("conversationId")
            if cid in self.server.trajectories:
                self._json(200, {"metadata": self.server.trajectories[cid]["trajectoryMetadata"]})
            else:
                self._json(404, {"code": "not_found", "message": f"not_found: trajectory not found: {cid}"})
        elif method == "UpdateConversationAnnotations":
            body = json.loads(raw)
            cid = body["cascadeId"]
            assert body.get("mergeAnnotations") is True, body
            if cid not in self.server.trajectories:
                self._json(404, {"code": "not_found", "message": f"not_found: trajectory not found: {cid}"})
                return
            title = body["annotations"]["title"]
            self.server.trajectories[cid].setdefault("annotations", {})["title"] = title
            self.server.titles.append((cid, title))
            self._json(200, {})
        elif method == "DeleteCascadeTrajectory":
            body = json.loads(raw)
            cid = body["cascadeId"]
            self.server.deleted.append(cid)
            self.server.trajectories.pop(cid, None)
            self._json(200, {})
        elif method == "LoadTrajectory":
            body = json.loads(raw)
            cid = body["cascadeId"]
            if cid in self.server.trajectories:
                self._json(200, {})
            else:
                self._json(404, {"code": "not_found", "message": f"not_found: trajectory not found: {cid}"})
        else:
            self._json(404, {"code": "unimplemented"})

    def _stream_interactions(self):
        def emit(payload):
            chunk = envelope(0, payload)
            self.wfile.write(b"%x\r\n%s\r\n" % (len(chunk), chunk))
            self.wfile.flush()

        def frame(status, quiet, steps):
            return {"update": {"status": status, "fullyIdle": quiet, "trajectoryId": "traj-a6",
                               "mainTrajectoryUpdate": {"stepsUpdate": {"steps": steps}}}}

        park_elicit = {"type": "CORTEX_STEP_TYPE_GENERIC", "status": "CORTEX_STEP_STATUS_WAITING",
                       "metadata": {"toolCall": {"id": "call_e", "name": "call_mcp_tool"}},
                       "generic": {"args": {"ServerName": "a6_fixture"}},
                       "requestedInteraction": {"elicitation": {
                           "mode": "form", "message": "A6 which color?",
                           "requestedSchemaJson": "{\"type\":\"object\",\"properties\":{\"color\":{\"type\":\"string\"}}}"}}}
        done_elicit = {"type": "CORTEX_STEP_TYPE_GENERIC", "status": "CORTEX_STEP_STATUS_DONE",
                       "metadata": {"toolCall": {"id": "call_e", "name": "call_mcp_tool"}},
                       "generic": {"output": "green"}}
        park_question = {"type": "CORTEX_STEP_TYPE_ASK_QUESTION", "status": "CORTEX_STEP_STATUS_WAITING",
                         "metadata": {"toolCall": {"id": "call_q", "name": "ask_question"}},
                         "requestedInteraction": {"askQuestion": {"questions": [
                             {"question": "Color?", "options": [{"id": "r", "text": "Red"}]}]}}}
        emit(frame("CASCADE_RUN_STATUS_RUNNING", False, [park_elicit]))
        assert self.server.answered_elicit.wait(5), "elicitation was never answered"
        emit(frame("CASCADE_RUN_STATUS_RUNNING", False, [done_elicit, park_question]))
        assert self.server.answered_question.wait(5), "question was never cancelled"
        assert self.server.cancelled.wait(5), "question cancel did not stop the invocation"
        emit(frame("CASCADE_RUN_STATUS_IDLE", True, []))
        self.wfile.write(b"0\r\n\r\n")
        self.server.finished.set()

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
    server.answers = []
    server.answered_elicit = threading.Event()
    server.answered_question = threading.Event()
    server.cancelled = threading.Event()
    server.subscribed = False
    server.ready_at = None
    server.send_at = None
    server.trajectories = {}
    server.titles = []
    server.deleted = []
    server.frames = FRAMES
    server.server_bind = lambda: None
    scenario = os.environ.get("ACP_SCENARIO", "")
    # A late listener simulates a session worker that binds its Connect port
    # a moment after it answers the bootstrap session.
    listener_delay = int(os.environ.get("ACP_LISTENER_DELAY_MS", "0"))
    if not listener_delay:
        server.server_activate()
    threading.Thread(target=server.serve_forever, daemon=True).start()

    def emit(frame):
        sys.stdout.write(json.dumps(frame) + "\n")
        sys.stdout.flush()

    def record(name, value):
        if os.environ.get("ACP_BOOTSTRAP_RECORD"):
            with open(os.environ["ACP_BOOTSTRAP_RECORD"], "a") as out:
                out.write(json.dumps({"kind": name, "at": time.monotonic(), "value": value}) + "\n")

    for line in sys.stdin:
        frame = json.loads(line)
        if scenario == "silent":
            # Never answers the bootstrap: the adapter must give up on its own.
            continue
        if frame.get("method") == "initialize":
            record("donor_initialize", None)
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": 1}})
        elif frame.get("method") == "session/new":
            if scenario == "bootstrap-unauth":
                emit({"jsonrpc": "2.0", "id": frame["id"], "error": {
                    "code": -32000, "message": "Authentication required"}})
                return
            # The worker reads the registry once, here.
            registry = None
            if "--data-dir" in sys.argv:
                registry = os.path.join(sys.argv[sys.argv.index("--data-dir") + 1], "config", "mcp_config.json")
            record("donor_session_new", json.load(open(registry))["mcpServers"] if registry else None)
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"sessionId": "bootstrap"}})
            if listener_delay:
                time.sleep(listener_delay / 1000)
                server.server_activate()
            break
    for line in sys.stdin:
        pass
    server.shutdown()


def drive(binary):
    # The donor is a separate process; it records each planner config here.
    sends_path = os.environ["ACP_SENDS_FILE"] = os.path.join(
        tempfile.gettempdir(), "acp-cascade-sends-%d" % os.getpid())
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
    # Without a managed profile there is nowhere to merge declarations.
    assert "_meta" not in init["result"]["capabilities"], init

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

    # A session created with a model sends the same removal with planModel beside
    # it; the session model overrides any per-prompt model.
    call(5, "session/new", cwd="/work", mcpServers=[], model="session-model")
    created = read_until(lambda f: f.get("id") == 5 and "method" not in f)
    assert created["result"]["sessionId"] == CASCADE, created
    call(6, "session/prompt", sessionId=CASCADE, idempotencyKey="c2",
         prompt=[{"type": "text", "text": "Reply exactly MARKER"}])
    read_until(lambda f: f.get("id") == 6 and "method" not in f)
    call(7, "session/close", sessionId=CASCADE)
    read_until(lambda f: f.get("id") == 7 and "method" not in f)

    child.kill()
    with open(sends_path) as recorded:
        sends = [json.loads(line) for line in recorded]
    os.unlink(sends_path)
    removal = {"promptSectionCustomizationConfig": {"removePromptSections": ["featured_plugins"]}}
    assert sends[0] == {"plannerConfig": removal}, sends
    assert sends[1] == {"plannerConfig": {**removal, "planModel": "session-model"}}, sends
    drive_lifecycle(binary)
    drive_auth_signed_out(binary)
    print("ok")


def drive_interactions(binary):
    """Elicitation parks cancel by default; forwarding is opt-in; questions cancel the invocation."""
    text_mode = os.environ.get("ACP_ELICIT_MODE") != "forward"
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

    caps = {"elicitation": {"form": {}, "url": {}}}
    if not text_mode:
        caps["_meta"] = {"roger.elicitation": "forward"}
    call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities=caps)
    read_until(lambda f: f.get("id") == 1 and "method" not in f)
    call(2, "session/new", cwd="/work", mcpServers=[])
    read_until(lambda f: f.get("id") == 2 and "method" not in f)
    call(3, "session/prompt", sessionId=CASCADE, idempotencyKey="a6",
         prompt=[{"type": "text", "text": "ask the fixture"}])
    read_until(lambda f: f.get("id") == 3 and "method" not in f)

    text, settled, completed, elicited = "", None, [], False
    while settled is None:
        line = child.stdout.readline()
        assert line, "adapter closed before settle"
        frame = json.loads(line)
        if frame.get("method") == "elicitation/create":
            assert not text_mode, "text mode still forwarded a form"
            elicited = True
            assert frame["params"]["mode"] == "form", frame
            assert frame["params"]["requestedSchema"]["properties"]["color"], frame
            assert frame["params"]["message"] == "A6 which color?", frame
            assert frame["params"]["sessionId"] == CASCADE, frame
            child.stdin.write(json.dumps({"jsonrpc": "2.0", "id": frame["id"], "result": {
                "action": "accept", "content": {"color": "green"}}}) + "\n")
            child.stdin.flush()
            continue
        if frame.get("method") == "elicitation/complete":
            completed.append(frame["params"]["elicitationId"])
            continue
        update = frame.get("params", {}).get("update", {})
        if update.get("sessionUpdate") == "agent_message_chunk":
            text += update["content"]["text"]
        if update.get("stopReason"):
            settled = update
    assert settled["stopReason"] == "cancelled", settled
    if text_mode:
        assert not elicited and not completed
        assert "A6 which color?" in text and "color" in text, text
    else:
        assert elicited and not completed, "only URL interactions send completion"
    child.kill()
    print("ok")


def drive_readiness(binary, scenario):
    """The first send waits for registry servers to be READY, within a bound."""
    root = tempfile.mkdtemp(prefix="acp-cascade-ready-")
    profile_dir = os.path.join(root, "profile")
    registry = os.path.join(root, "registry.json")
    server_name = "slow_marker"
    with open(registry, "w") as out:
        json.dump({"mcpServers": {} if scenario == "readiness-empty" else
                   {server_name: {"command": "/bin/false"}}}, out)
    wait_ms = {"readiness": "5000", "readiness-timeout": "400", "readiness-empty": "5000"}[scenario]
    os.environ["ACP_READY_SERVER"] = server_name
    os.environ["ACP_READY_RECORD"] = os.path.join(root, "donor.json")
    command = [binary, "acp", "cascade", "--profile-dir", profile_dir, "--profile-flag", "--data-dir",
               "--mcp-config", registry, "--mcp-ready-wait-ms", wait_ms, "--",
               sys.executable, "-I", __file__, "--donor"]
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)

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

    call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
    read_until(lambda f: f.get("id") == 1 and "method" not in f)
    call(2, "session/new", cwd="/work", mcpServers=[])
    read_until(lambda f: f.get("id") == 2 and "method" not in f)
    started = time.monotonic()
    call(3, "session/prompt", sessionId=CASCADE, idempotencyKey="r1",
         prompt=[{"type": "text", "text": "Reply exactly MARKER"}])
    read_until(lambda f: f.get("id") == 3 and "method" not in f)
    elapsed = time.monotonic() - started
    child.kill()
    # The donor is a separate process; it records what it saw to a side file.
    with open(os.path.join(root, "donor.json")) as recorded:
        seen = json.load(recorded)
    if scenario == "readiness":
        assert seen["subscribed"], seen
        assert seen["ready_at"] is not None and seen["ready_at"] <= seen["send_at"], (seen, elapsed)
        assert elapsed >= 0.4, elapsed
    elif scenario == "readiness-timeout":
        assert seen["subscribed"], seen
        assert seen["ready_at"] is None, seen
        assert elapsed >= 0.4, elapsed
    else:
        assert not seen["subscribed"], seen
        assert seen["send_at"] is not None, seen
    shutil.rmtree(root, ignore_errors=True)
    print("ok")


def drive_declared(binary, scenario):
    """Client-declared servers are merged before the donor's one registry read."""
    root = tempfile.mkdtemp(prefix="acp-cascade-declared-")
    profile_dir = os.path.join(root, "profile")
    registry = os.path.join(root, "registry.json")
    with open(registry, "w") as out:
        json.dump({"mcpServers": {"docs": {"url": "http://127.0.0.1:9/profile"}}}, out)
    record = os.path.join(root, "bootstrap.jsonl")
    command = [binary, "acp", "cascade", "--profile-dir", profile_dir, "--profile-flag", "--data-dir",
               "--mcp-config", registry]
    if scenario == "silent":
        command += ["--bootstrap-timeout-ms", "300"]
    command += ["--", sys.executable, "-I", __file__, "--donor"]
    env = {"ACP_BOOTSTRAP_RECORD": record}
    if scenario == "listener-delay":
        env["ACP_LISTENER_DELAY_MS"] = "400"
    if scenario == "silent":
        env["ACP_SCENARIO"] = "silent"
    sent = time.monotonic()
    child = subprocess.Popen(command, stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                             env={**os.environ, **env})

    def call(i, method, params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def reply(i):
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if "method" not in frame and frame.get("id") == i:
                return frame

    servers = [
        {"type": "stdio", "name": "notes", "command": "notes", "args": ["serve"], "env": {"N": "1"}},
        {"type": "http", "name": "web", "url": "http://127.0.0.1:10/mcp"},
        {"type": "http", "name": "docs", "url": "http://127.0.0.1:11/client"},
        {"type": "http", "name": "headed", "url": "http://127.0.0.1:12/mcp",
         "headers": [{"name": "Authorization", "value": "Bearer x"}]},
        {"type": "acp", "name": "acpish"},
    ]
    try:
        call(1, "initialize", {"protocolVersion": 2, "info": {"name": "probe", "version": "1"},
                               "capabilities": {}})
        init = reply(1)
        assert init["result"]["capabilities"]["_meta"] == {"roger": {"nativeMcpProfile": True}}, init
        started = time.monotonic()
        call(2, "session/new", {"cwd": "/work", "mcpServers": servers})
        created = reply(2)
        elapsed = time.monotonic() - started
        if scenario == "silent":
            assert "error" in created and "no initialize reply" in created["error"]["message"], created
            assert elapsed < 5, elapsed
        else:
            assert "result" in created, created
        if scenario == "declared":
            call(3, "session/new", {"cwd": "/work", "mcpServers": [
                {"type": "http", "name": "late", "url": "http://127.0.0.1:13/mcp"}]})
            later = reply(3)
            assert later["error"]["code"] == -32602, later
        if scenario == "listener-delay":
            assert elapsed >= 0.4, elapsed
    finally:
        try:
            child.stdin.close()
        except OSError:
            pass
        child.wait(timeout=30)
    if scenario == "silent":
        print("ok")
        return
    with open(record) as logged:
        events = [json.loads(line) for line in logged]
    assert [e["kind"] for e in events] == ["donor_initialize", "donor_session_new"], events
    # The donor's bootstrap came after the client's first session/new.
    assert events[0]["at"] >= sent, events
    read = events[1]["value"]
    if scenario == "declared":
        assert read["docs"] == {"url": "http://127.0.0.1:9/profile"}, read  # profile wins
        assert read["notes"] == {"command": "notes", "args": ["serve"], "env": {"N": "1"}}, read
        assert read["web"] == {"url": "http://127.0.0.1:10/mcp"}, read
        assert "headed" not in read and "acpish" not in read and "late" not in read, read
    print("ok")


def drive_lifecycle(binary):
    """Capabilities and lifecycle: auth/status, session/status, session/set_title, session/delete."""
    child = subprocess.Popen(
        [binary, "acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )

    def call(i, method, **params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def recv(i):
        notes = []
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if "method" not in frame and frame.get("id") == i:
                return frame, notes
            notes.append(frame)

    try:
        call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
        init, _ = recv(1)
        caps = init["result"]["capabilities"]
        assert caps["auth"]["status"] == {}, caps
        assert caps["session"]["delete"] == {}, caps
        assert caps["session"]["status"] == {}, caps
        assert caps["session"]["title"] == {}, caps

        # Cold auth/status before session/new bootstraps cleanly.
        call(2, "auth/status")
        auth, _ = recv(2)
        assert auth["result"] == {"state": "authenticated"}, auth

        # Missing sessionId / unknown session checks before creation.
        call(3, "session/status")
        assert recv(3)[0]["error"]["code"] == -32602
        call(4, "session/status", sessionId=MISSING)
        miss, _ = recv(4)
        assert miss["error"]["code"] == -32002 and miss["error"]["data"]["sessionId"] == MISSING, miss

        call(5, "session/set_title", sessionId=MISSING, title="Valid")
        miss_t, _ = recv(5)
        assert miss_t["error"]["code"] == -32002 and miss_t["error"]["data"]["sessionId"] == MISSING, miss_t
        call(6, "session/set_title", sessionId=CASCADE, title="   ")
        assert recv(6)[0]["error"]["code"] == -32602
        call(7, "session/set_title", sessionId=CASCADE, title="one\ntwo")
        assert recv(7)[0]["error"]["code"] == -32602

        call(8, "session/delete")
        assert recv(8)[0]["error"]["code"] == -32602
        call(9, "session/delete", sessionId=MISSING)
        assert recv(9)[0]["result"] == {}

        # Open session lifecycle.
        call(10, "session/new", cwd="/work", mcpServers=[])
        created, _ = recv(10)
        assert created["result"]["sessionId"] == CASCADE, created

        call(11, "session/status", sessionId=CASCADE)
        st, _ = recv(11)
        assert st["result"]["status"] == "open", st
        assert st["result"]["state"]["state"] in ("idle", "running"), st

        call(12, "session/set_title", sessionId=CASCADE, title="  Renamed Open  ")
        titled, notes = recv(12)
        assert titled["result"] == {"title": "Renamed Open"}, titled
        assert any(
            n.get("method") == "session/update"
            and n["params"]["update"].get("sessionUpdate") == "session_info_update"
            and n["params"]["update"].get("title") == "Renamed Open"
            for n in notes
        ), notes

        call(13, "session/list", cwd="/work")
        listed, _ = recv(13)
        assert listed["result"]["sessions"][0]["title"] == "Renamed Open", listed

        # Close -> status becomes saved; set_title still works on saved session.
        call(14, "session/close", sessionId=CASCADE)
        recv(14)
        call(15, "session/status", sessionId=CASCADE)
        st_saved, _ = recv(15)
        assert st_saved["result"] == {"status": "saved"}, st_saved
        call(16, "session/set_title", sessionId=CASCADE, title="Renamed Saved")
        titled_saved, _ = recv(16)
        assert titled_saved["result"] == {"title": "Renamed Saved"}, titled_saved

        # Delete -> removed from list; status and resume fail with -32002 + data.sessionId.
        call(17, "session/delete", sessionId=CASCADE)
        deleted, _ = recv(17)
        assert deleted["result"] == {}, deleted
        call(18, "session/list", cwd="/work")
        assert recv(18)[0]["result"]["sessions"] == []
        call(19, "session/status", sessionId=CASCADE)
        st_gone, _ = recv(19)
        assert st_gone["error"]["code"] == -32002 and st_gone["error"]["data"]["sessionId"] == CASCADE, st_gone
        call(20, "session/resume", sessionId=CASCADE, cwd="/work", mcpServers=[])
        res_gone, _ = recv(20)
        assert res_gone["error"]["code"] == -32002 and res_gone["error"]["data"]["sessionId"] == CASCADE, res_gone
    finally:
        child.kill()
        child.wait(timeout=5)


def drive_auth_signed_out(binary):
    """auth/status must report unauthenticated instead of -32000 when bootstrap requires auth."""
    env = {**os.environ, "ACP_SCENARIO": "bootstrap-unauth"}
    child = subprocess.Popen(
        [binary, "acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, env=env,
    )
    try:
        child.stdin.write(json.dumps({
            "jsonrpc": "2.0", "id": 1, "method": "initialize",
            "params": {"protocolVersion": 2, "info": {"name": "probe", "version": "1"}, "capabilities": {}},
        }) + "\n")
        child.stdin.flush()
        while True:
            frame = json.loads(child.stdout.readline())
            if "method" not in frame and frame.get("id") == 1:
                break
        child.stdin.write(json.dumps({
            "jsonrpc": "2.0", "id": 2, "method": "auth/status", "params": {},
        }) + "\n")
        child.stdin.flush()
        while True:
            frame = json.loads(child.stdout.readline())
            if "method" not in frame and frame.get("id") == 2:
                assert frame["result"] == {"state": "unauthenticated"}, frame
                break
    finally:
        child.kill()
        child.wait(timeout=5)


if __name__ == "__main__":
    if "--donor" in sys.argv[1:]:
        serve()
    elif os.environ.get("ACP_SCENARIO", "").startswith("readiness"):
        drive_readiness(sys.argv[1], os.environ["ACP_SCENARIO"])
    elif os.environ.get("ACP_SCENARIO", "").startswith("declared"):
        drive_declared(sys.argv[1], "declared")
    elif os.environ.get("ACP_SCENARIO", "") in ("listener-delay", "silent"):
        drive_declared(sys.argv[1], os.environ["ACP_SCENARIO"])
    elif os.environ.get("ACP_SCENARIO") == "interactions":
        drive_interactions(sys.argv[1])
    else:
        drive(sys.argv[1])
