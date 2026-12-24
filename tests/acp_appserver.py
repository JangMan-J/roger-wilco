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
    late_side = None
    delay_side = False
    active = False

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
        "supportedReasoningEfforts": [{"reasoningEffort": e, "description": e}
                                      for e in (("low", "medium") if name == "n" else ("low", "medium", "high"))]}
    while True:
        m = read()
        method, rid, p = m.get("method"), m.get("id"), m.get("params", {})
        if method == "initialize":
            assert p["capabilities"]["experimentalApi"] is True
            send(id=rid, result={})
        elif method == "model/list":
            send(id=rid, result={"data": [model("m"), model("n"), model("unseen", True)]})
        elif method == "thread/start" and p.get("ephemeral"):
            if delay_side:
                late_side = rid
                continue
            send(id=rid, result={"thread": {"id": "side"}, "model": "m", "reasoningEffort": "low"})
        elif method == "turn/start" and p["threadId"] == "side":
            send(id=rid, result={"turn": {"id": "s1", "status": "inProgress", "items": []}})
            item = {"type": "agentMessage", "id": "n1", "text": json.dumps({"title": "Reading a file"})}
            send(method="item/completed", params={"threadId": "side", "turnId": "s1", "item": item, "completedAtMs": 0})
            send(method="turn/completed", params={"threadId": "side", "turn": {"id": "s1", "status": "completed", "items": []}})
        elif method == "thread/name/set":
            if p["threadId"] == "gone":
                send(id=rid, error={"code": -32600, "message": "no rollout found for thread id gone"})
                continue
            if p["name"] == "Refused":
                send(id=rid, error={"code": -32603, "message": "Could not save title"})
                continue
            if late_side is not None:
                # A manual rename overtook the pending title thread. Drain its reply first.
                send(id=late_side, result={"thread": {"id": "late"}})
                late_side = None
                cleanup = read()
                assert cleanup["params"]["threadId"] == "late"
                send(id=cleanup["id"], result={})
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
            # Persisted declarations are ordered independently of the new tools/list.
            functions = ["pi_mcp__files__read", "other" if sid == "changed" else "bash"]
            tools = {} if sid == "bare" else {"dynamic_tools": [{
                "type": "namespace", "name": "other" if sid == "foreign" else "workspace",
                "tools": [{"type": "function", "name": name} for name in functions]}]}
            with open(rollout, "w") as f:
                print(json.dumps({"type": "session_meta", "payload": {"id": sid, **tools}}), file=f)
            items = [{"type": "userMessage", "id": "u0", "content": [{"type": "text", "text": "earlier"}]},
                     {"type": "dynamicToolCall", "id": "old", "namespace": "workspace", "tool": "pi_mcp__files__read",
                      "arguments": {"path": "old"}, "status": "completed", "success": True},
                     {"type": "agentMessage", "id": "a0", "text": "answered"}]
            turns = [{"items": items, "status": "completed", "id": "earlier"}]
            if active:
                turns.append({"items": [], "status": "inProgress", "id": "t1"})
            status = {"type": "active", "activeFlags": []} if active or sid == "missing-id" else {"type": "idle"}
            send(id=rid, result={"thread": {"id": sid, "path": rollout, "status": status, "name": "Saved", "turns": turns},
                                 "model": "n", "reasoningEffort": "low"})
        elif method == "turn/start":
            text = p["input"][0]["text"]
            send(id=rid, result={"turn": {"id": "t1", "status": "inProgress", "items": []}})
            tell("turn/started", turn={"id": "t1"})
            if text == "go":
                silent = {"type": "reasoning", "id": "r0", "summary": []}
                tell("item/started", item=silent, turnId="t1", startedAtMs=1)
                tell("item/completed", item=silent, turnId="t1", completedAtMs=6)
                tell("item/started", item={**silent, "id": "r1"}, turnId="t1", startedAtMs=7)
                tell("item/reasoning/summaryTextDelta", itemId="r1", turnId="t1", summaryIndex=0, delta="Looking.")
                for item_id, summary in (("r1", "Looking."), ("r2", "Found it.")):
                    tell("item/completed", item={"type": "reasoning", "id": item_id, "summary": [summary]},
                         turnId="t1", completedAtMs=8)
                call = {"type": "dynamicToolCall", "id": "call1", "namespace": "workspace", "tool": "pi_mcp__files__read",
                        "arguments": {"path": "a"}, "status": "inProgress"}
                tell("item/started", item=call, turnId="t1", startedAtMs=0)
                send(id="ask1", method="item/tool/call", params={"threadId": "th1", "turnId": "t1",
                     "callId": "call1", "namespace": "workspace", "tool": "pi_mcp__files__read", "arguments": {"path": "a"}})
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
            elif text == "wait":
                active = True
            elif text == "race":
                delay_side = True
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
            active = False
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
                    tool = {"name": "mcp__files__read" if page else "bash", "description": "d", "inputSchema": {"type": "object"}}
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
        servers = [{"type": "acp", "name": "workspace", "serverId": "s1"}]
        new = request(2, "session/new", cwd=tmp.name, mcpServers=servers,
                      systemPrompt={"mode": "append", "content": [{"type": "text", "text": "Be brief."}]})
        # The host sends a donor's own /compact only where the donor lists it.
        with self.subTest("initial commands"):
            self.assertEqual([c["name"] for c in new["result"].get("availableCommands", [])], ["compact"])
        self.assertEqual(sent("thread/start")[0]["developerInstructions"], "Be brief.")
        options = {o["configId"]: o for o in new["result"]["configOptions"]}
        self.assertEqual([o["value"] for o in options["model"]["options"]], ["m", "n"])
        [started] = sent("thread/start")
        self.assertEqual(started["config"], {"features": {"shell_tool": False}})
        [space] = started["dynamicTools"]
        self.assertEqual((space["type"], space["name"], [t["name"] for t in space["tools"]]),
                         ("namespace", "workspace", ["bash", "pi_mcp__files__read"]))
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
                         [("s1", "tools/call", "mcp__files__read", "call1", "th1")])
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
        self.assertTrue(any(u.get("_meta", {}).get("roger/mcp") == {
            "scope": "tool", "serverId": "s1", "serverName": "workspace", "toolName": "mcp__files__read",
            "requestId": calls[0]["requestId"]} for u in by["tool_call_update"]))
        self.assertEqual([u["content"]["text"] for u in by["agent_message_chunk"]], ["It says X."])
        self.assertEqual([u["content"]["text"] for u in by["agent_thought_chunk"]], ["Looking."])
        # The donor can announce reasoning without sharing any words. A completion
        # without content leaves prior chunks intact.
        thoughts = [u for u in updates if u["sessionUpdate"].startswith("agent_thought")]
        self.assertEqual([(u["messageId"], u.get("_meta", {}).get("roger/thought"), u.get("content"))
                          for u in thoughts], [
            ("r0", "started", None), ("r0", "completed", None),
            ("r1", "started", None), ("r1", None, {"type": "text", "text": "Looking."}),
            ("r1", "completed", None), ("r2", "completed", [{"type": "text", "text": "Found it."}]),
        ])
        self.assertNotIn("agent_message", by)
        self.assertEqual((by["usage_update"][-1]["used"], by["usage_update"][-1]["size"]), (9, 100))
        self.assertEqual(updates[-1]["stopReason"], "end_turn")
        self.assertEqual(updates[-1]["usage"]["cachedReadTokens"], 3)

        with self.subTest("rename"):
            rename = request(10, "session/set_title", sessionId="th1", title="  My title  ")
            self.assertEqual(rename.get("result"), {"title": "My title"})
        with self.subTest("rename failed"):
            refused = request(11, "session/set_title", sessionId="th1", title="Refused")
            self.assertEqual(refused.get("error"), {"code": -32603, "message": "Could not save title"})
        with self.subTest("inactive session"):
            gone = request(12, "session/set_title", sessionId="gone", title="New")
            self.assertEqual(gone["error"]["code"], -32002)
            self.assertEqual(gone["error"]["data"], {"sessionId": "gone"})

        # Switching to a model that lacks the previous effort selects its own default.
        request(13, "session/set_config_option", sessionId="th1", configId="reasoning_effort", type="id", value="high")
        selected = request(14, "session/set_config_option", sessionId="th1", configId="model", type="id", value="n")
        with self.subTest("model effort"):
            self.assertEqual({o["configId"]: o["currentValue"] for o in selected["result"]["configOptions"]},
                             {"model": "n", "reasoning_effort": "medium"})

        # A failure is told in words, under the protocol's code.
        failed = work(5, "fail")[-1]
        self.assertEqual((failed["error"]["code"], failed["error"]["message"]), (-32603, "The model is overloaded."))

        # A second prompt steers; a cancel interrupts.
        send(id=6, method="session/prompt", params={"sessionId": "th1", "prompt": [{"type": "text", "text": "wait"}]})
        until(lambda m: m.get("params", {}).get("update", {}).get("state") == "running")
        send(id=15, method="session/resume", params={"sessionId": "th1", "cwd": tmp.name, "mcpServers": servers})
        self.assertEqual(until(answer(15))[-2]["params"]["update"]["state"], "running")
        request(7, "session/prompt", sessionId="th1", prompt=[{"type": "text", "text": "also this"}])
        self.assertEqual(sent("turn/steer"), [{"threadId": "th1", "expectedTurnId": "t1",
                                               "input": [{"type": "text", "text": "also this"}]}])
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
        updates = [f["params"]["update"]["sessionUpdate"] for f in frames if f.get("method") == "session/update"]
        with self.subTest("replay"):
            self.assertEqual(updates, ["user_message", "tool_call_update", "agent_message", "replay_complete",
                                       "session_info_update", "state_update"])
            self.assertEqual(frames[-3]["params"]["update"]["title"], "Saved")
            self.assertEqual(frames[-1]["result"]["availableCommands"], new["result"]["availableCommands"])
        self.assertEqual(frames[-2]["params"]["update"]["state"], "idle")
        servers = [{"type": "acp", "name": "workspace", "serverId": "s2"}]
        send(id=24, method="session/resume", params={"sessionId": "th1", "cwd": tmp.name, "mcpServers": servers})
        resumed = until(answer(24))
        self.assertEqual(resumed[-2]["params"]["update"]["state"], "idle")
        self.assertFalse(any(f.get("params", {}).get("update", {}).get("sessionUpdate") == "replay_complete"
                             for f in resumed))
        work(25, "go")
        self.assertEqual((calls[-1]["serverId"], calls[-1]["params"]["name"]), ("s2", "mcp__files__read"))
        refused = request(23, "session/resume", sessionId="th1", cwd=tmp.name, mcpServers=servers,
                          replayFrom={"type": "unknown"})
        self.assertEqual(refused["error"]["code"], -32602)
        self.assertEqual(sent("thread/resume")[-1]["config"], {"features": {"shell_tool": False}})
        # One the host cannot use again is "not found", so the host carries the conversation into a new one:
        # unknown to the donor, or begun without the tools now lent.
        for rid, sid in ((21, "gone"), (22, "bare"), (26, "foreign"), (27, "changed")):
            with self.subTest(sid):
                refused = request(rid, "session/resume", sessionId=sid, cwd=tmp.name, mcpServers=servers)
                self.assertEqual(refused.get("error", {}).get("code"), -32002)
                self.assertEqual(refused["error"]["data"], {"sessionId": sid})

        missing = request(28, "session/resume", sessionId="missing-id", cwd=tmp.name, mcpServers=servers)
        self.assertEqual(missing.get("error", {}).get("code"), -32603)

        # The donor's question reaches the person, and the work stops for the answer.
        asked = work(9, "ask")
        self.assertEqual([u["content"][0]["text"] for u in asked if u["sessionUpdate"] == "agent_message"],
                         ["Red or blue?\n- Red\n- Blue"])
        self.assertEqual(asked[-1]["stopReason"], "cancelled")

        request(30, "session/new", cwd=tmp.name, mcpServers=servers)
        work(31, "race")
        rename = request(32, "session/set_title", sessionId="th1", title="Manual")
        self.assertEqual(rename.get("result"), {"title": "Manual"})
        self.assertIn({"threadId": "late"}, sent("thread/unsubscribe"))
        self.assertNotIn("late", [t["threadId"] for t in sent("turn/start")])


if __name__ == "__main__":
    if sys.argv[1] == "donor":
        donor(sys.argv[2])
    else:
        ROGER = sys.argv.pop(1)
        unittest.main(verbosity=2)
