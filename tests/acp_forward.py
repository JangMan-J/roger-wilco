"""A controlled ACP agent and its client, separated by the real Roger stdio process."""
import json
import os
import pathlib
import signal
import subprocess
import sys
import tempfile
import unittest
import urllib.error
import urllib.request

STOP_STATE = os.environ["ACP_STOP_STATE"]
VERSION = "2026-07-28"
LEGACY_CLIENTS = ("legacy", "anonymous", "legacy2")
PV = "io.modelcontextprotocol/protocolVersion"
CAPS = "io.modelcontextprotocol/clientCapabilities"
INFO = {"name": "test", "version": "1"}
FORM = {"elicitation": {"form": {}}}

MODEL = {"configId": "model", "type": "select", "name": "Model", "currentValue": "m",
         "options": [{"value": "m", "name": "Local"}]}
HTTP = {"type": "http", "name": "existing", "url": "http://127.0.0.1:1/mcp-foreign",
        "headers": [{"name": "Authorization", "value": "Bearer original"}]}
STATE = {"opaque": [1, "two"]}
ANSWER = {"choice": {"action": "accept", "content": {"answer": "ok"}}}


def handshake(name):
    if name in ("native", "http2", "legacy2"):
        mcp = {"http": {}, "acp": {}} if name == "native" else {"http": {}}
        return {"protocolVersion": 2, "info": INFO,
                "capabilities": {"session": {"mcp": mcp},
                                 "_meta": {"keep_me": True, "keepMe": False}}}
    result = {"protocolVersion": 1, "agentCapabilities": {
        "mcpCapabilities": {"http": True}, "sessionCapabilities": {"resume": {}, "close": {}}}}
    if name in ("unqualified", "unresumable"):
        del result["agentCapabilities"]["sessionCapabilities"]["resume"]
    if name == "nohttp":
        result["agentCapabilities"]["mcpCapabilities"]["http"] = False
    if name == "native1":
        result["agentCapabilities"]["mcpCapabilities"]["acp"] = True
    if name == "bad":
        result.pop("protocolVersion")
    if name != "anonymous":
        # Bridging follows the advertised capabilities, never the agent's name or version.
        result["agentInfo"] = ({"name": "Stateless ACP Server", "version": "1.5.32"}
                               if name == "stateless" else INFO)
    return result


def http_tools(server, legacy):
    assert server["type"] == "http" and server["url"].startswith("http://127.0.0.1:")
    auth = {h["name"]: h["value"] for h in server["headers"]}
    assert auth["Authorization"].startswith("Bearer ")
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def post(method, **p):
        headers = {"Content-Type": "application/json", "Accept": "application/json, text/event-stream"}
        msg = {"jsonrpc": "2.0", "method": method, "params": p}
        if not method.startswith("notifications/"):
            msg["id"] = method
        if not legacy:
            p["_meta"] = {PV: VERSION, CAPS: FORM, "progressToken": "stage"}
            headers.update({"MCP-Protocol-Version": VERSION, "MCP-Method": method})
            if "name" in p:
                headers["MCP-Name"] = p["name"]
        elif method != "initialize":
            headers["MCP-Protocol-Version"] = "2025-11-25"
            if method == "tools/call":
                p["_meta"] = {"progressToken": "stage", CAPS: FORM}
        data = json.dumps(msg).encode()
        request = urllib.request.Request(server["url"], data, {**headers, **auth})
        with opener.open(request, timeout=5) as response:
            if "id" not in msg:
                assert response.status == 202
                return
            if response.headers.get_content_type() == "text/event-stream":
                replies = [json.loads(line[5:]) for line in response if line.startswith(b"data:")]
                reply = replies[-1]
                assert replies[0]["method"] == "notifications/progress"
                assert replies[0]["params"] == {"progressToken": "stage", "progress": 1}
            else:
                reply = json.load(response)
            if method == "tools/call":
                assert response.headers.get_content_type() == "text/event-stream"
            assert reply["id"] == method, reply
            return reply["result"]

    def status(method, headers):
        request = urllib.request.Request(server["url"], method=method, headers=headers)
        try:
            with opener.open(request, timeout=5) as response:
                return [response.status, response.headers.get("Allow")]
        except urllib.error.HTTPError as error:
            return [error.code, error.headers.get("Allow")]

    versioned = {**auth, "MCP-Protocol-Version": VERSION, "Accept": "application/json, text/event-stream"}
    probes = {
        "get": status("GET", auth),
        "delete": status("DELETE", auth),
        "get_origin": status("GET", {**auth, "Origin": "http://example.invalid"}),
        "get_anonymous": status("GET", {}),
        "get_versioned": status("GET", versioned),
        "delete_versioned": status("DELETE", versioned),
    }
    if legacy:
        try:
            opener.open(urllib.request.Request(server["url"], b'{}', {"Content-Type": "application/json"}))
            raise AssertionError("anonymous access")
        except urllib.error.HTTPError as error:
            assert error.code == 401
        hello = post("initialize", protocolVersion="2025-11-25", clientInfo=INFO, capabilities={})
        assert hello["protocolVersion"] == "2025-11-25" and "tools" in hello["capabilities"]
        post("notifications/initialized")
    else:
        post("server/discover")
    tool, = post("tools/list")["tools"]
    args = {"name": tool["name"], "arguments": {"n": 7}}
    result = post("tools/call", **args)
    if not legacy:
        assert result["resultType"] == "input_required" and result["requestState"] == STATE
        result = post("tools/call", **args, requestState=result["requestState"], inputResponses=ANSWER)
    return result["content"][0]["text"], probes


def peer(name):
    init = handshake(name)
    for line in sys.stdin:
        msg = json.loads(line)
        method, p = msg["method"], msg["params"]
        if method == "initialize":
            result = init
        elif method in ("session/new", "session/resume"):
            result = {"sessionId": "s", "configOptions": [MODEL]}
            if p["mcpServers"]:
                server = p["mcpServers"][0]
                if name != "native":
                    assert p["mcpServers"][1:] == [HTTP]
                    assert set(server) == {"name", "type", "url", "headers", "_meta"}
                    assert server["_meta"] == {"source": "client"}
                    answer, probes = http_tools(server, name in LEGACY_CLIENTS)
                    result = {"sessionId": "s", "_meta": {"answer": answer, "probes": probes}}
                else:
                    assert server["type"] == "acp"
        elif method == "session/prompt":
            assert p["idempotencyKey"] == "key"
            for u in ({"sessionUpdate": "user_message", "messageId": "u", "content": p["prompt"]},
                      {"sessionUpdate": "state_update", "state": "running"},
                      {"sessionUpdate": "agent_message_chunk", "messageId": "a",
                       "content": {"type": "text", "text": "answer"}},
                      {"sessionUpdate": "state_update", "state": STOP_STATE, "stopReason": "end_turn"}):
                emit(method="session/update", params={"sessionId": "s", "update": u})
            result = {"messageId": "u"}
        else:
            result = {}
        emit(id=msg["id"], result=result)


def emit(**msg):
    print(json.dumps({"jsonrpc": "2.0", **msg}), flush=True)


class Forward(unittest.TestCase):
    def start(self, name, version):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        config = pathlib.Path(tmp.name) / "targets.json"
        config.write_text(json.dumps({"targets": [{
            "id": name, "harness_label": name, "transport": "local", "acp_version": version,
            "command": [sys.executable, "-I", __file__, "--peer", name]}]}))
        child = subprocess.Popen([ROGER, "acp", "open", "--config", config, f"acp{version}/{name}/m"],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.addCleanup(child.stdout.close)
        self.addCleanup(child.wait, 5)
        self.addCleanup(child.kill)
        self.addCleanup(child.stdin.close)
        self.pipe = child
        params = {"info": INFO, "capabilities": FORM} if version == 2 else {
            "clientInfo": INFO, "clientCapabilities": FORM}
        self.send(id="init", method="initialize", params={"protocolVersion": version, **params})
        return self.recv()

    def send(self, **msg):
        print(json.dumps({"jsonrpc": "2.0", **msg}), file=self.pipe.stdin, flush=True)

    def recv(self):
        return json.loads(self.pipe.stdout.readline())

    def test_native(self):
        name = "native"
        self.assertEqual(self.start(name, 2)["result"], handshake(name))
        self.send(id=2, method="session/new", params={"cwd": "/tmp", "mcpServers": [
            {"type": "acp", "name": "tool", "serverId": "one"}]})
        self.assertEqual(self.recv()["result"]["configOptions"], [MODEL])
        self.send(id=3, method="session/prompt", params={"sessionId": "s", "idempotencyKey": "key",
                  "prompt": [{"type": "text", "text": "local"}]})
        updates = [self.recv()["params"]["update"] for _ in range(4)]
        self.assertEqual(self.recv(), {"jsonrpc": "2.0", "id": 3, "result": {"messageId": "u"}})
        self.assertEqual(updates[0]["messageId"], "u")
        self.assertEqual(updates[1]["state"], "running")
        self.assertEqual(updates[2]["content"]["text"], "answer")
        self.assertEqual(updates[3], {"sessionUpdate": "state_update", "state": STOP_STATE, "stopReason": "end_turn"})

    def test_pinned_version(self):
        reply = self.start("legacy", 2)
        self.assertEqual(reply["id"], "init")
        self.assertEqual(reply.get("error", {}).get("code"), -32022, reply)

    def test_unbridged(self):
        # An agent that already speaks MCP over ACP, or offers no HTTP MCP, keeps its handshake.
        for name in ("native1", "nohttp"):
            self.assertEqual(self.start(name, 1)["result"], handshake(name))

    def test_missing_version(self):
        reply = self.start("bad", 2)
        self.assertEqual(reply["id"], "init")
        self.assertEqual(reply["error"]["code"], -32600)

    def test_tools(self):
        for name in ("stateless", "modern", "legacy", "anonymous", "unresumable", "http2", "legacy2"):
            with self.subTest(name=name):
                version = handshake(name)["protocolVersion"]
                init = self.start(name, version)["result"]
                if version == 2:
                    self.assertEqual(init, handshake("native"))
                else:
                    self.assertIs(init["agentCapabilities"]["mcpCapabilities"].get("acp"), True, init)
                seen = set()
                ops = ("session/new",) if name == "unresumable" else ("session/new", "session/resume")
                for op in ops:
                    tool = {"type": "acp", "name": "tool", "serverId": op, "_meta": {"source": "client"}}
                    params = {"cwd": "/tmp", "mcpServers": [tool, HTTP]}
                    if op == "session/resume":
                        params["sessionId"] = "s"
                    self.send(id=op, method=op, params=params)
                    calls = []
                    while True:
                        msg = self.recv()
                        if msg.get("method") != "mcp/message":
                            break
                        p = msg["params"]
                        self.assertEqual(p["serverId"], op)
                        self.assertNotIn(p["requestId"], seen)
                        seen.add(p["requestId"])
                        inner = p["params"]
                        self.assertEqual(inner["_meta"][PV], VERSION)
                        self.assertEqual(inner["_meta"][CAPS], {} if name in LEGACY_CLIENTS else FORM)
                        calls.append(p["method"])
                        result = {"resultType": "complete", "_meta": {"io.modelcontextprotocol/serverInfo": INFO}}
                        if p["method"] == "server/discover":
                            result.update(supportedVersions=[VERSION], capabilities={"tools": {}})
                        elif p["method"] == "tools/list":
                            result["tools"] = [{"name": "demo", "inputSchema": {"type": "object"}}]
                        else:
                            self.assertEqual((inner["name"], inner["arguments"]), ("demo", {"n": 7}))
                            self.assertEqual(inner["_meta"]["progressToken"], "stage")
                            self.send(method="mcp/message", params={
                                "serverId": op, "requestId": p["requestId"], "method": "notifications/progress",
                                "params": {"progressToken": "stage", "progress": 1}})
                            if name not in LEGACY_CLIENTS and "requestState" not in inner:
                                result.update(resultType="input_required", requestState=STATE)
                            else:
                                if name not in LEGACY_CLIENTS:
                                    self.assertEqual(inner["inputResponses"], ANSWER)
                                    self.assertEqual(inner["requestState"], STATE)
                                result["content"] = [{"type": "text", "text": "worked"}]
                        self.send(id=msg["id"], result={"result": result})
                    self.assertEqual(calls, ["server/discover", "tools/list", "tools/call"] +
                                     (["tools/call"] if name not in LEGACY_CLIENTS else []))
                    self.assertEqual(msg["id"], op)
                    self.assertEqual(msg["result"]["_meta"]["answer"], "worked")
                    probes = msg["result"]["_meta"]["probes"]
                    # Refused locally, in this order: browser origin, missing key, then method.
                    self.assertEqual(probes["get_origin"][0], 403, probes)
                    self.assertEqual(probes["get_anonymous"][0], 401, probes)
                    self.assertEqual(probes["get"], [405, "POST"], probes)
                    self.assertEqual(probes["delete"], [405, "POST"], probes)
                    # A 2026-07-28 request of any method passes the key check and reaches the
                    # SDK listener, which answers it (see legacy.rs for the relay itself).
                    for method in ("get_versioned", "delete_versioned"):
                        self.assertNotIn(probes[method][0], (401, 403), probes)


if __name__ == "__main__":
    if sys.argv[1] == "--peer":
        peer(sys.argv[2])
    else:
        ROGER = sys.argv.pop(1)
        signal.alarm(35)
        unittest.main(verbosity=2)
