"""`roger acp appserver` through ordinary open, against a fake app-server. No model, no network."""
import json
import os
import pathlib
import queue
import subprocess
import sys
import tempfile
import threading
import unittest


def donor(log):
    def note(**entry):
        with open(log, "a") as f:
            print(json.dumps(entry), file=f)

    def send(**message):
        print(json.dumps(message), flush=True)

    def tell(method, **params):
        send(method=method, params={"threadId": "th1", **params})

    def done(status="completed", **error):
        tell("turn/completed", turn={"id": "t1", "status": status, "items": [], **error})

    later = []

    def read(wanted=None):
        # A real server takes requests while a tool call is out; keep what is not the one waited for.
        if wanted is None and later:
            return later.pop(0)
        line = sys.stdin.readline()
        if not line:
            sys.exit(0)
        message = json.loads(line)
        note(**message)
        if wanted is not None and message.get("id") != wanted:
            later.append(message)
            return read(wanted)
        return message

    model = lambda name, hidden=False: {
        "id": name, "model": name, "displayName": name.upper(), "description": name, "hidden": hidden,
        "defaultReasoningEffort": "medium", "isDefault": name == "m",
        "supportedReasoningEfforts": [{"reasoningEffort": e, "description": e} for e in ("low", "medium")]}
    while True:
        m = read()
        method, rid, p = m.get("method"), m.get("id"), m.get("params", {})
        if method == "initialize":
            assert p["capabilities"]["experimentalApi"] is True
            send(id=rid, result={})
        elif method == "model/list":
            send(id=rid, result={"data": [model("m"), model("n"), model("unseen", True)]})
        elif method == "thread/start" and p.get("ephemeral"):
            send(id=rid, result={"thread": {"id": "side"}, "model": "m", "reasoningEffort": "low"})
        elif method == "turn/start" and p["threadId"] == "side":
            send(id=rid, result={"turn": {"id": "s1", "status": "inProgress", "items": []}})
            item = {"type": "agentMessage", "id": "n1", "text": json.dumps({"title": "Reading a file"})}
            send(method="item/completed", params={"threadId": "side", "turnId": "s1", "item": item, "completedAtMs": 0})
            send(method="turn/completed", params={"threadId": "side", "turn": {"id": "s1", "status": "completed", "items": []}})
        elif method == "thread/name/set":
            send(id=rid, result={})
            tell("thread/name/updated", threadName=p["name"])
        elif method == "thread/start":
            send(id=rid, result={"thread": {"id": "th1"}, "model": "m", "reasoningEffort": "medium"})
        elif method == "thread/resume":
            # Only thread/start takes dynamic tools: a thread keeps what it started with.
            sid = p["threadId"]
            if sid == "gone":
                send(id=rid, error={"code": -32600, "message": f"no rollout found for thread id {sid}"})
                continue
            rollout = f"{log}.{sid}.jsonl"
            tools = {} if sid == "bare" else {"dynamic_tools": [{"type": "namespace", "name": "pi"}]}
            with open(rollout, "w") as f:
                print(json.dumps({"type": "session_meta", "payload": {"id": sid, **tools}}), file=f)
            items = [{"type": "userMessage", "id": "u0", "content": [{"type": "text", "text": "earlier"}]},
                     {"type": "agentMessage", "id": "a0", "text": "answered"}]
            send(id=rid, result={"thread": {"id": sid, "path": rollout, "turns": [{"items": items}]},
                                 "model": "n", "reasoningEffort": "low"})
        elif method == "turn/start":
            text = p["input"][0]["text"]
            send(id=rid, result={"turn": {"id": "t1", "status": "inProgress", "items": []}})
            tell("turn/started", turn={"id": "t1"})
            if text == "go":
                tell("item/reasoning/summaryTextDelta", itemId="r1", turnId="t1", summaryIndex=0, delta="Looking.")
                call = {"type": "dynamicToolCall", "id": "call1", "namespace": "pi", "tool": "read",
                        "arguments": {"path": "a"}, "status": "inProgress"}
                tell("item/started", item=call, turnId="t1", startedAtMs=0)
                send(id="ask1", method="item/tool/call", params={"threadId": "th1", "turnId": "t1",
                     "callId": "call1", "namespace": "pi", "tool": "read", "arguments": {"path": "a"}})
                answer = read("ask1")
                tell("item/completed", item={**call, "status": "completed", "success": answer["result"]["success"],
                     "contentItems": answer["result"]["contentItems"]}, turnId="t1", completedAtMs=1)
                tell("item/agentMessage/delta", itemId="a1", turnId="t1", delta="It says X.")
                tell("thread/tokenUsage/updated", turnId="t1", tokenUsage={"modelContextWindow": 100,
                     "total": {}, "last": {"inputTokens": 7, "cachedInputTokens": 3, "outputTokens": 2,
                     "reasoningOutputTokens": 0, "totalTokens": 9}})
                tell("item/completed", item={"type": "agentMessage", "id": "a1", "text": "It says X."},
                     turnId="t1", completedAtMs=2)
                done()
            elif text == "fail":
                body = json.dumps({"error": {"message": "The model is overloaded."}})
                done("failed", error={"message": body, "codexErrorInfo": "serverOverloaded"})
            elif text == "ask":
                send(id="q1", method="item/tool/requestUserInput", params={"threadId": "th1", "turnId": "t1",
                     "itemId": "q", "isBlocking": True, "questions": [{"id": "c", "header": "Colour",
                     "question": "Red or blue?", "options": [{"label": "Red"}, {"label": "Blue"}]}]})
        elif method == "turn/steer":
            assert p["expectedTurnId"] == "t1"
            send(id=rid, result={"turnId": "t1"})
        elif method == "turn/interrupt":
            send(id=rid, result={})
            done("interrupted")
        elif method == "thread/compact/start":
            send(id=rid, result={})
            tell("turn/started", turn={"id": "t1"})
            item = {"type": "contextCompaction", "id": "c1"}
            tell("item/started", item=item, turnId="t1", startedAtMs=0)
            tell("item/completed", item=item, turnId="t1", completedAtMs=1)
            done()
        elif rid is not None and method is not None:
            send(id=rid, result={})


class Face(unittest.TestCase):
    def test_one_session(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = pathlib.Path(tmp.name)
        log = root / "donor.log"
        command = [ROGER, "acp", "appserver", "--config", json.dumps({"features": {"shell_tool": False}}),
                   "--", sys.executable, "-I", str(pathlib.Path(__file__).resolve()), "donor", str(log)]
        (root / "targets.json").write_text(json.dumps({"targets": [{
            "id": "local", "harness_label": "fixture", "acp_version": 2, "transport": "local",
            "command": command}]}))
        child = subprocess.Popen([ROGER, "acp", "open", "--config", root / "targets.json", "local/m"],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                                 env={**os.environ, "XDG_STATE_HOME": str(root)})
        lines = queue.Queue()
        threading.Thread(target=lambda: [lines.put(line) for line in child.stdout], daemon=True).start()
        self.addCleanup(child.stdout.close)
        self.addCleanup(child.wait, 5)
        self.addCleanup(child.stdin.close)
        calls = []

        def send(**message):
            print(json.dumps({"jsonrpc": "2.0", **message}), file=child.stdin, flush=True)

        def read():
            message = json.loads(lines.get(timeout=5))
            if message.get("method") == "mcp/message":
                p = message["params"]
                if p["method"] == "tools/list":
                    page = p["params"].get("cursor")
                    tool = {"name": "read" if page else "bash", "description": "d", "inputSchema": {"type": "object"}}
                    send(id=message["id"], result={"result": {"tools": [tool], **({} if page else {"nextCursor": "2"})}})
                else:
                    calls.append(p)
                    send(id=message["id"], result={"result": {"content": [{"type": "text", "text": "X"}]}})
            return message

        def until(done):
            seen = [read()]
            while not done(seen[-1]):
                seen.append(read())
            return seen

        def answer(rid):
            return lambda m: m.get("id") == rid and "method" not in m

        def request(rid, method, **params):
            send(id=rid, method=method, params=params)
            return until(answer(rid))[-1]

        def idle(m):
            return m.get("params", {}).get("update", {}).get("stopReason") is not None

        def work(rid, text):
            send(id=rid, method="session/prompt", params={"sessionId": "th1", "idempotencyKey": str(rid),
                 "prompt": [{"type": "text", "text": text}]})
            frames = until(idle)
            self.assertTrue(any(f.get("id") == rid and "messageId" in f.get("result", {}) for f in frames)
                            or any(answer(rid)(f) for f in until(answer(rid))))
            return [f["params"]["update"] for f in frames if f.get("method") == "session/update"]

        def sent(method):
            return [e.get("params") for e in map(json.loads, log.read_text().splitlines()) if e.get("method") == method]

        hello = request(1, "initialize", protocolVersion=2, info={"name": "t", "version": "1"}, capabilities={})
        self.assertIn("systemPrompt", hello["result"]["capabilities"]["session"])
        servers = [{"type": "acp", "name": "pi", "serverId": "s1"}]
        new = request(2, "session/new", cwd=tmp.name, mcpServers=servers,
                      systemPrompt={"mode": "append", "content": [{"type": "text", "text": "Be brief."}]})
        # The host sends a donor's own /compact only where the donor lists it.
        def offered(m):
            return m.get("params", {}).get("update", {}).get("sessionUpdate") == "available_commands_update"
        [listed] = [m for m in until(offered) if offered(m)]
        self.assertEqual([c["name"] for c in listed["params"]["update"]["availableCommands"]], ["compact"])
        self.assertEqual(sent("thread/start")[0]["developerInstructions"], "Be brief.")
        options = {o["configId"]: o for o in new["result"]["configOptions"]}
        self.assertEqual([o["value"] for o in options["model"]["options"]], ["m", "n"])
        [started] = sent("thread/start")
        self.assertEqual(started["config"], {"features": {"shell_tool": False}})
        [space] = started["dynamicTools"]
        self.assertEqual((space["type"], space["name"], [t["name"] for t in space["tools"]]),
                         ("namespace", "pi", ["bash", "read"]))
        request(3, "session/set_config_option", sessionId="th1", configId="reasoning_effort", type="id", value="low")

        # A turn with the client's tool in it. The new session is named from its first words.
        updates = work(4, "go")
        def named(m):
            return m.get("params", {}).get("update", {}).get("sessionUpdate") == "session_info_update"
        if not any(u["sessionUpdate"] == "session_info_update" for u in updates):
            until(named)
        self.assertEqual(sent("thread/name/set"), [{"threadId": "th1", "name": "Reading a file"}])
        side = sent("thread/start")[1]
        self.assertEqual((side["ephemeral"], side["sandbox"], "dynamicTools" in side), (True, "read-only", False))
        self.assertEqual([(p["serverId"], p["method"], p["params"]["name"], p["toolCallId"], p["sessionId"]) for p in calls],
                         [("s1", "tools/call", "read", "call1", "th1")])
        [turn] = [t for t in sent("turn/start") if t["threadId"] == "th1"]
        self.assertEqual((turn["model"], turn["effort"], turn["summary"]), ("m", "low", "auto"))
        [reply] = [e for e in map(json.loads, log.read_text().splitlines()) if e.get("id") == "ask1"]
        self.assertEqual(reply["result"], {"success": True, "contentItems": [{"type": "inputText", "text": "X"}]})
        by = {}
        for u in updates:
            by.setdefault(u["sessionUpdate"], []).append(u)
        calls_seen = [u for u in by["tool_call_update"] if u.get("status")]
        self.assertEqual((calls_seen[0]["status"], calls_seen[-1]["status"]), ("in_progress", "completed"))
        # Roger's own attribution names the lent server on the donor's row.
        self.assertTrue(any("roger/mcp" in u.get("_meta", {}) for u in by["tool_call_update"]))
        self.assertEqual([u["content"]["text"] for u in by["agent_message_chunk"]], ["It says X."])
        self.assertEqual([u["content"]["text"] for u in by["agent_thought_chunk"]], ["Looking."])
        self.assertNotIn("agent_message", by)
        self.assertEqual((by["usage_update"][-1]["used"], by["usage_update"][-1]["size"]), (9, 100))
        self.assertEqual(updates[-1]["stopReason"], "end_turn")
        self.assertEqual(updates[-1]["usage"]["cachedReadTokens"], 3)

        # A failure is told in words, under the protocol's code.
        failed = work(5, "fail")[-1]
        self.assertEqual((failed["error"]["code"], failed["error"]["message"]), (-32603, "The model is overloaded."))

        # A second prompt steers; a cancel interrupts.
        send(id=6, method="session/prompt", params={"sessionId": "th1", "prompt": [{"type": "text", "text": "wait"}]})
        until(lambda m: m.get("params", {}).get("update", {}).get("state") == "running")
        request(7, "session/prompt", sessionId="th1", prompt=[{"type": "text", "text": "also this"}])
        self.assertEqual(sent("turn/steer")[-1]["input"][0]["text"], "also this")
        send(method="session/cancel", params={"sessionId": "th1"})
        self.assertEqual(until(idle)[-1]["params"]["update"]["stopReason"], "cancelled")
        self.assertEqual(sent("turn/interrupt")[-1], {"threadId": "th1", "turnId": "t1"})

        kinds = [(u["sessionUpdate"], u.get("status")) for u in work(8, "/compact")]
        self.assertIn(("compaction_update", "completed"), kinds)
        self.assertEqual(sent("thread/compact/start"), [{"threadId": "th1"}])

        # A saved session comes back with its history and the lent tools it began with.
        send(id=20, method="session/resume", params={"sessionId": "th1", "cwd": tmp.name, "mcpServers": servers,
                                                     "replayFrom": {"type": "start"}})
        frames = until(answer(20))
        self.assertEqual({o["configId"]: o["currentValue"] for o in frames[-1]["result"]["configOptions"]},
                         {"model": "n", "reasoning_effort": "low"})
        replayed = [(u["sessionUpdate"], u["content"][0]["text"]) for f in frames
                    if (u := f.get("params", {}).get("update")) and "content" in u]
        self.assertEqual(replayed, [("user_message", "earlier"), ("agent_message", "answered")])
        self.assertEqual(sent("thread/resume")[-1]["config"], {"features": {"shell_tool": False}})
        # One the host cannot use again is "not found", so the host carries the conversation into a new one:
        # unknown to the donor, or begun without the tools now lent.
        for rid, sid in ((21, "gone"), (22, "bare")):
            refused = request(rid, "session/resume", sessionId=sid, cwd=tmp.name, mcpServers=servers)
            self.assertEqual((refused["error"]["code"], refused["error"]["data"]), (-32002, {"sessionId": sid}))

        # The donor's question reaches the person, and the work stops for the answer.
        asked = work(9, "ask")
        self.assertEqual([u["content"][0]["text"] for u in asked if u["sessionUpdate"] == "agent_message"],
                         ["Red or blue?\n- Red\n- Blue"])
        self.assertEqual(asked[-1]["stopReason"], "cancelled")


if __name__ == "__main__":
    if sys.argv[1] == "donor":
        donor(sys.argv[2])
    else:
        ROGER = sys.argv.pop(1)
        unittest.main(verbosity=2)
