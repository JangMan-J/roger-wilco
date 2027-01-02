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
    compact_held = False
    pending_read = None
    login = None
    # What the app-server keeps: activity in seconds, and whether it is loaded or archived.
    row = lambda sid, at, cwd="/w", **more: {"id": sid, "cwd": cwd, "name": None, "recencyAt": at, "updatedAt": at + 90,
                                             "loaded": False, "archived": False, **more}
    threads = {t["id"]: t for t in (row("w1", 10, name="First"), row("w2", 20), row("w3", 30), row("a1", 25, archived=True),
                                    row("a2", 5, archived=True), row("a3", 1, archived=True), row("broken", 3, cwd="/x", loaded=True))}

    deleted = set()
    quota = {"error": "account authentication required to read rate limits"}
    account = {"account": None, "requiresOpenaiAuth": True}
    # The turns of each thread by id, the client id each turn's user message arrived with, and unload delay.
    history, client_ids, delay, user_input = {}, {}, {}, {}
    skill_enabled = True

    def native(t):
        status = {"type": "notLoaded"}
        if t["loaded"]:
            status = {"type": "active", "activeFlags": []} if active and t["id"] == "th1" else {"type": "idle"}
        if t["id"] == "broken":
            status = {"type": "systemError"}
        return {**{k: v for k, v in t.items() if k not in ("loaded", "archived")}, "status": status, "turns": [],
                "path": rollout(t["id"])}

    def rollout(sid):
        # Persisted declarations are ordered independently of the new tools/list.
        path = f"{log}.{sid}.jsonl"
        functions = ["pi_mcp__files__read", "other" if sid == "changed" else "bash"]
        tools = {} if sid == "bare" else {"dynamic_tools": [{
            "type": "namespace", "name": "other" if sid == "foreign" else "workspace",
            "tools": [{"type": "function", "name": name} for name in functions]}]}
        with open(path, "w") as f:
            print(json.dumps({"type": "session_meta", "payload": {"id": sid, **tools}}), file=f)
        return path

    def refuse(rid, message, code=-32600):
        send(id=rid, error={"code": code, "message": message})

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
        "serviceTiers": [{"id": "priority", "name": "Fast"}] if name == "m" and log.endswith("skills.log") else [],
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
        elif method == "skills/list":
            assert p["forceReload"] is True
            def skill(name, enabled=True):
                return {"name": name, "description": name, "enabled": enabled, "path": f"/{name}/SKILL.md"}
            send(id=rid, result={"data": [{"cwd": "/different", "skills": [skill("other")]}, *[
                {"cwd": cwd, "skills": [skill("probe", skill_enabled), skill("disabled", False),
                    skill("duplicate"), skill("duplicate"), skill("  "), skill("compact")]}
                for cwd in p["cwds"]]]})
        elif method == "thread/settings/update":
            if p.get("approvalPolicy") == "never" and log.endswith("skills.log"):
                later.append(read())  # Wait for a read before acknowledging the settings.
            send(id=rid, result={})
            tell("thread/settings/updated", threadId=p["threadId"], threadSettings=p)
        elif method == "config/read":
            chosen = {"/w": ("n", "low"), "/plain": (None, None), "/stale": ("unlisted", "high")}.get(p["cwd"], ("m", "medium"))
            send(id=rid, result={"config": {"model": chosen[0], "model_reasoning_effort": chosen[1]}})
        elif method == "account/login/start":
            login = str(rid)
            if p["type"] == "chatgpt":
                send(id=rid, result={"type": "chatgpt", "loginId": login, "authUrl": "https://example.org/login"})
            else:
                assert p["type"] == "chatgptDeviceCode"
                send(id=rid, result={"type": p["type"], "loginId": login,
                                     "verificationUrl": "https://example.org/device", "userCode": "SAMPLE"})
        elif method == "account/login/cancel":
            assert p == {"loginId": login}
            send(id=rid, result={"status": "canceled"})
            send(method="account/login/completed", params={"loginId": login, "success": False})
            login = None
        elif method == "account/logout":
            account = {"account": None, "requiresOpenaiAuth": True}
            send(id=rid, result={})
        elif method == "account/read":
            assert p == {}
            if login:
                account = {"account": {"type": "chatgpt", "planType": "plus"}}
                send(method="account/login/completed", params={"loginId": login, "success": True})
                login = None
            if "error" in account:
                refuse(rid, account["error"], -32603)
            else:
                send(id=rid, result=account)
        elif method == "account/rateLimits/read":
            if "error" in quota:
                refuse(rid, quota["error"])
            else:
                send(id=rid, result=quota)
        elif method == "thread/unsubscribe":
            sid = p["threadId"]
            known = threads.get(sid, {}).get("loaded")
            send(id=rid, result={"status": "unsubscribed" if known else "notLoaded"})
            # A thread goes at once only where it was loaded with that setting.
            if known and delay.get(sid) == 0 and not (active and sid == "th1"):
                threads[sid]["loaded"] = False
                send(method="thread/status/changed", params={"threadId": sid, "status": {"type": "notLoaded"}})
                send(method="thread/closed", params={"threadId": sid})
        elif method == "thread/fork":
            sid, before = p["threadId"], p.get("beforeTurnId")
            assert p["excludeTurns"] is True and sid in threads
            kept = history.get(sid, [])
            history["child"] = kept[:kept.index(before)] if before else list(kept)
            threads["child"] = {**threads[sid], "id": "child", "cwd": p["cwd"], "loaded": True}
            delay["child"] = p["config"].get("thread_unload_delay_secs")
            send(id=rid, result={"thread": native(threads["child"]), "model": p.get("model", "m"),
                                 "reasoningEffort": p["config"].get("model_reasoning_effort"),
                                 "approvalPolicy": p.get("approvalPolicy", "on-request"), "serviceTier": p.get("serviceTier")})
        elif method == "thread/revert":
            sid, before = p["threadId"], p["beforeTurnId"]
            if active:
                active = False
                done("interrupted")
            if before not in history.get(sid, []):
                refuse(rid, f"turn not found: {before}")
                continue
            del history[sid][history[sid].index(before):]
            send(id=rid, result={"thread": native(threads[sid])})
            send(method="thread/reverted", params={"threadId": sid})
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
            threads["th1"]["name"] = p["name"]
            send(id=rid, result={})
            tell("thread/name/updated", threadName=p["name"])
        elif method == "thread/read":
            if p["threadId"] == "refresh-skill":
                skill_enabled = False
                send(method="skills/changed", params={})
            if p["threadId"] == "cancel-read":
                pending_read = rid
                continue
            if pending_read is not None:
                send(id=pending_read, result={"thread": {"id": "cancel-read"}})
                pending_read = None
            if p["threadId"] == "not-an-id":
                refuse(rid, "invalid thread id: invalid character")
            elif p["threadId"] not in threads:
                refuse(rid, f"thread not loaded: {p['threadId']}")
            else:
                send(id=rid, result={"thread": native(threads[p["threadId"]])})
                if compact_held:
                    tell("item/completed", item={"type": "contextCompaction", "id": "c1"}, turnId="t1", completedAtMs=1)
                    done()
                    compact_held = False
        elif method == "thread/list":
            wanted = p.get("includedThreadIds")
            if wanted == ["not-an-id"]:
                refuse(rid, "invalid included thread id: invalid character", -32602)
                continue
            # Omitting the provider list hides threads of every provider but the configured one.
            rows = [t for t in threads.values() if p.get("modelProviders") == [] and t["archived"] == bool(p.get("archived"))
                    and p.get("cwd") in (None, t["cwd"]) and (wanted is None or t["id"] in wanted)]
            rows.sort(key=lambda t: -t["recencyAt"] if p.get("sortKey") == "recency_at" else t["id"])
            cursor, start = p.get("cursor"), 0
            if cursor is not None:
                at, _, last = cursor.partition("|")
                if not last:
                    refuse(rid, f"invalid cursor: {cursor}")
                    continue
                start = [t["id"] for t in rows].index(last) + 1
            page = rows[start:start + 2]
            more = f"{page[-1]['recencyAt']}|{page[-1]['id']}" if rows[start + 2:] else None
            send(id=rid, result={"data": [native(t) for t in page], "nextCursor": more})
        elif method in ("thread/archive", "thread/unarchive"):
            archive, sid = method == "thread/archive", p["threadId"]
            thread = threads.get(sid)
            if sid == "not-an-id":
                refuse(rid, "invalid session id: invalid character")
            elif sid == "broken":
                refuse(rid, "Could not move the rollout")
            elif thread is None or thread["archived"] == archive:
                refuse(rid, f"no {'' if archive else 'archived '}rollout found for thread id {sid}")
            else:
                if archive and sid == "th1" and active:
                    active = False
                    done("interrupted")
                thread.update(archived=archive, loaded=False)
                send(id=rid, result={} if archive else {"thread": native(thread)})
                send(method=method + "d", params={"threadId": sid})
        elif method == "thread/delete":
            sid = p["threadId"]
            if sid == "not-an-id":
                refuse(rid, "invalid thread id: invalid character")
            elif sid == "broken":
                refuse(rid, "Could not remove the rollout")
            elif sid not in threads:
                refuse(rid, f"no rollout found for thread id {sid}")
            else:
                if sid == "th1" and active:
                    active = False
                    done("interrupted")
                del threads[sid]
                deleted.add(sid)
                send(id=rid, result={})
                send(method="thread/deleted", params={"threadId": sid})
        elif method == "thread/start":
            deleted.discard("th1")
            threads["th1"] = row("th1", 40, p["cwd"], loaded=True, model="m", reasoningEffort="high")
            history["th1"] = []
            delay["th1"] = p["config"].get("thread_unload_delay_secs")
            send(id=rid, result={"thread": {"id": "th1"}, "model": p.get("model", "m"),
                                 "reasoningEffort": p["config"].get("model_reasoning_effort", "medium"),
                                 "approvalPolicy": p.get("approvalPolicy", "on-request"), "serviceTier": p.get("serviceTier")})
        elif method == "thread/resume":
            # Only thread/start takes dynamic tools: a thread keeps what it started with.
            sid = p["threadId"]
            if sid in threads:
                threads[sid]["loaded"] = True
                delay[sid] = p["config"].get("thread_unload_delay_secs")
            if sid == "gone" or sid in deleted:
                send(id=rid, error={"code": -32600, "message": f"no rollout found for thread id {sid}"})
                continue
            items = [{"type": "userMessage", "id": "u0", "content": [
                         {"type": "skill", "name": "probe", "path": "/probe/SKILL.md"}, {"type": "text", "text": "earlier"}]},
                     {"type": "dynamicToolCall", "id": "old", "namespace": "workspace", "tool": "pi_mcp__files__read",
                      "arguments": {"path": "old"}, "status": "completed", "success": True},
                     {"type": "agentMessage", "id": "a0", "text": "answered"}]
            turns = [{"items": items, "status": "completed", "id": "earlier"}]
            own = [name for name in history.get(sid, []) if name != "t1"]
            if own:
                turns = [{"id": name, "status": "completed", "items": [
                    {"type": "userMessage", "id": f"u-{name}", "clientId": client_ids.get((sid, name)),
                     "content": user_input.get((sid, name), [{"type": "text", "text": name}])}]} for name in own]
            if active:
                turns.append({"items": [], "status": "inProgress", "id": "t1"})
            status = {"type": "active", "activeFlags": []} if active or sid == "missing-id" else {"type": "idle"}
            send(id=rid, result={"thread": {"id": sid, "path": rollout(sid), "status": status, "name": "Saved", "turns": turns},
                                 "model": p.get("model", "n"), "reasoningEffort": p["config"].get("model_reasoning_effort", "low"),
                                 "approvalPolicy": p.get("approvalPolicy", "on-request"), "serviceTier": p.get("serviceTier")})
        elif method == "turn/start":
            text = next(b["text"] for b in p["input"] if b["type"] == "text")
            if text in ("slow", "refuse"):
                # The next request overtakes the start of this turn.
                later.append(read())
            if text == "refuse":
                refuse(rid, "The model cannot be used")
                continue
            # "turn X", "tool X", "limits JSON" and "account JSON" are short turns with an id of their own.
            word, _, rest = text.partition(" ")
            turn = {"turn": rest, "tool": rest, "limits": "limits", "account": "account"}.get(word, "t1")
            history.setdefault(p["threadId"], []).append(turn)
            if p["input"][0]["type"] == "skill":
                user_input[(p["threadId"], turn)] = p["input"]
            if p.get("clientUserMessageId") is not None:
                client_ids[(p["threadId"], turn)] = p["clientUserMessageId"]
            send(id=rid, result={"turn": {"id": turn, "status": "inProgress", "items": []}})
            tell("turn/started", threadId=p["threadId"], turn={"id": turn})
            if turn != "t1":
                if word == "tool":
                    send(id="ask2", method="item/tool/call", params={"threadId": p["threadId"], "turnId": turn,
                         "callId": "call3", "namespace": "workspace", "tool": "bash", "arguments": {}})
                    read("ask2")
                if word == "limits":
                    limits = json.loads(rest)
                    quota = limits.get("read", quota)
                    for update in limits.get("updates", []):
                        send(method="account/rateLimits/updated", params={"rateLimits": update})
                if word == "account":
                    change = json.loads(rest)
                    account = change.get("read", account)
                    for update in change.get("updates", []):
                        send(method="account/updated", params=update)
                tell("turn/completed", threadId=p["threadId"], turn={"id": turn, "status": "completed", "items": []})
            elif text.startswith("FIFO ") or text == "/compact":
                done()
            elif word == "approval":
                for key in ("cmd", "file"):
                    method = "commandExecution" if key == "cmd" else "fileChange"
                    detail = {"command": "pwd", "availableDecisions": ["accept", "cancel"]} if key == "cmd" else {"grantRoot": "/w"}
                    send(method=f"item/{method}/requestApproval", id=key,
                         params={"threadId": "th1", "turnId": turn, "itemId": key, **detail})
                if rest == "resolve":
                    tell("serverRequest/resolved", requestId="cmd")
                    done()
                elif rest == "cancel":
                    active = True
                elif rest == "refuse":
                    assert read("file")["result"] == {"decision": "decline"}
                    assert read("cmd")["result"] == {"decision": "cancel"}
                    done()
                else:
                    assert read("file")["result"] == {"decision": "acceptForSession"}
                    assert read("cmd")["result"] == {"decision": "accept"}
                    done()
            elif text == "go":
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
            elif text in ("wait", "slow"):
                active = True
            elif text == "hold":
                active = True
                send(id="held", method="item/tool/call", params={"threadId": "th1", "turnId": "t1",
                     "callId": "call2", "namespace": "workspace", "tool": "bash", "arguments": {"command": "hold"}})
            elif text == "race":
                delay_side = True
                done()
            elif text == "fail":
                body = json.dumps({"error": {"message": "The model is overloaded."}})
                done("failed", error={"message": body, "codexErrorInfo": "serverOverloaded"})
            elif text == "terminals":
                for pid in ("441", "442"):
                    item = {"type": "commandExecution", "id": "cmd-" + pid, "processId": pid,
                            "source": "unifiedExecStartup", "status": "inProgress", "command": "job", "cwd": "/w"}
                    tell("item/started", item=item, turnId=turn, startedAtMs=0)
                tell("item/commandExecution/outputDelta", itemId="cmd-441", turnId=turn, delta="hi\n")
                done()
            elif text == "ask":
                send(id="q1", method="item/tool/requestUserInput", params={"threadId": "th1", "turnId": "t1",
                     "itemId": "q", "isBlocking": True, "questions": [{"id": "c", "header": "Colour",
                     "question": "Red or blue?", "options": [{"label": "Red"}, {"label": "Blue"}]}]})
        elif method == "thread/backgroundTerminals/terminate":
            pid = p["processId"]
            send(id=rid, result={"terminated": True})
            item = {"type": "commandExecution", "id": "cmd-" + pid, "processId": pid,
                    "source": "unifiedExecStartup", "status": "failed", "exitCode": -1,
                    "aggregatedOutput": "hi\n" if pid == "441" else "ok"}
            tell("item/completed", item=item, turnId="t1", completedAtMs=5)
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
            # Finish once a subsequent read gets to the donor.
            compact_held = True
        elif rid is not None and method is not None:
            send(id=rid, result={})


class Face(unittest.TestCase):
    def test_one_session(self):
        self.exercise(direct=False)

    def test_direct_requests(self):
        self.exercise(direct=True)

    def exercise(self, direct):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = pathlib.Path(tmp.name)
        log = root / "donor.log"
        command = [ROGER, "acp", "appserver", "--config", json.dumps({"features": {"shell_tool": False}}),
                   "--", sys.executable, "-I", str(pathlib.Path(__file__).resolve()), "donor", str(log)]
        (root / "targets.json").write_text(json.dumps({"targets": [{
            "id": "local", "harness_label": "fixture", "acp_version": 2, "transport": "local",
            "command": command}]}))
        outer = [ROGER, "acp", "open", "--config", root / "targets.json", "local/m"]
        child = subprocess.Popen(command if direct else outer,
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
                elif p["params"]["arguments"].get("command") == "hold":
                    pass
                else:
                    calls.append(p)
                    token = p["params"]["_meta"]["progressToken"]

                    def progress(server, offered, n):
                        send(method="mcp/message", params={
                            "method": "notifications/progress", "serverId": server, "requestId": p["requestId"],
                            "params": {"progressToken": offered, "progress": n, "total": 5, "message": "Reading"}})

                    progress("other", token, 1)
                    progress(p["serverId"], "wrong", 2)
                    progress(p["serverId"], token, 3)
                    send(id=message["id"], result={"result": {"content": [{"type": "text", "text": "X"}]}})
                    progress(p["serverId"], token, 4)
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

        hello = request(1, "initialize", protocolVersion=2, info={"name": "t", "version": "1"},
                        capabilities={"elicitation": {"url": {}}} if direct else {"session": {"rewind": {}}})
        self.assertIn("systemPrompt", hello["result"]["capabilities"]["session"])
        with self.subTest("capabilities"):
            offered = hello["result"]["capabilities"]
            self.assertLessEqual({"list", "status", "archive", "delete", "options", "fork"}, set(offered["session"]))
            self.assertIn("quota", offered)
            self.assertEqual(offered.get("auth"), {"status": {}})
            # The client declares rewind and each cursor grants it; the agent has no field for it.
            self.assertNotIn("rewind", offered["session"])
        servers = [{"type": "acp", "name": "workspace", "serverId": "s1"}]
        # Catalog opens settle tool permissions locally. Exercise the reverse RPC directly.
        if direct:
            with self.subTest("request-scoped sign-in"):
                self.assertEqual({m["methodId"] for m in hello["result"].get("authMethods", [])},
                                 {"chatgpt", "chatgpt_device_code"})
                self.assertEqual(request(499, "auth/login", methodId="unknown")["error"]["code"], -32602)
                for rid, method in [(501, "chatgpt_device_code"), (502, "chatgpt"), (503, "chatgpt")]:
                    send(id=rid, method="auth/login", params={"methodId": method})
                    question = until(lambda m: m.get("method") == "elicitation/create")[-1]
                    self.assertEqual(question["params"]["requestId"], rid)
                    if rid == 501:
                        self.assertIn("SAMPLE", question["params"]["message"])
                        self.assertEqual(request(500, "auth/login", methodId="chatgpt")["error"]["code"], -32600)
                        send(method="$/cancel_request", params={"requestId": rid})
                        frames = until(answer(rid))
                        self.assertEqual(frames[-1]["error"]["code"], -32800)
                        self.assertTrue(any(m.get("method") == "$/cancel_request" and
                                            m["params"]["requestId"] == question["id"] for m in frames))
                        send(id=question["id"], result={"action": "accept"})
                    elif rid == 502:
                        send(id=question["id"], result={"action": "decline"})
                        self.assertEqual(until(answer(rid))[-1]["error"]["code"], -32000)
                    else:
                        send(id=question["id"], result={"action": "accept"})
                        # Trigger the fixture's out-of-band completion.
                        send(id=504, method="auth/status", params={})
                        frames = until(answer(rid))
                        self.assertEqual(frames[-1]["result"], {})
                        self.assertTrue(any(m.get("method") == "elicitation/complete" and
                                            m["params"]["elicitationId"] == question["params"]["elicitationId"] for m in frames))
                        self.assertTrue(any(m.get("method") == "auth/status_update" and
                                            m["params"]["state"] == "authenticated" for m in frames))
                self.assertEqual(len(sent("account/login/cancel")), 2)
                send(id=505, method="auth/logout", params={})
                frames = until(answer(505))
                self.assertEqual(frames[-1]["result"], {})
                self.assertTrue(any(m.get("method") == "auth/status_update" and
                                    m["params"]["state"] == "unauthenticated" for m in frames))

            request(2, "session/new", cwd=tmp.name, mcpServers=servers)
            def select_option(ask, kind):
                opt = next(o for o in ask["params"]["options"] if o["kind"] == kind)
                send(id=ask["id"], result={"outcome": {"outcome": "selected", "optionId": opt["optionId"]}})

            for rid, action in enumerate(("choose", "refuse", "resolve", "cancel"), 510):
                send(id=rid, method="session/prompt", params={"sessionId": "th1", "idempotencyKey": str(rid),
                     "prompt": [{"type": "text", "text": "approval " + action}]})
                cmd, file = [until(lambda m: m.get("method") == "session/request_permission")[-1] for _ in range(2)]
                self.assertEqual(cmd["params"]["subject"]["toolCall"]["toolCallId"], "cmd")
                self.assertNotIn("allow_always", [o["kind"] for o in cmd["params"]["options"]])
                if action == "refuse":
                    select_option(file, "reject_once")
                    send(id=cmd["id"], result={"outcome": {"outcome": "cancelled"}})
                    until(idle)
                elif action == "choose":
                    select_option(file, "allow_always")
                    select_option(cmd, "allow_once")
                    until(idle)
                else:
                    if action == "cancel":
                        send(method="session/cancel", params={"sessionId": "th1"})
                    withdrawn = {m["params"]["requestId"] for m in until(idle) if m.get("method") == "$/cancel_request"}
                    self.assertEqual(withdrawn, {cmd["id"], file["id"]})
                    select_option(cmd, "allow_once")
                    select_option(file, "allow_always")

            # A round trip flushes responses to withdrawn callbacks. No late grant.
            request(515, "auth/status")
            decisions = [(m["id"], m["result"]["decision"]) for m in map(json.loads, log.read_text().splitlines())
                         if m.get("id") in ("cmd", "file") and "result" in m]
            self.assertEqual(decisions[:4], [("file", "acceptForSession"), ("cmd", "accept"),
                                              ("file", "decline"), ("cmd", "cancel")])
            self.assertCountEqual(decisions[4:], [("file", "cancel"), ("file", "cancel"), ("cmd", "cancel")])
            return

        self.assertFalse(hello["result"].get("authMethods"))
        new = request(2, "session/new", cwd=tmp.name, mcpServers=servers,
                      systemPrompt={"mode": "append", "content": [{"type": "text", "text": "Be brief."}]})
        # The host sends a donor's own /compact only where the donor lists it.
        with self.subTest("initial commands"):
            self.assertEqual([c["name"] for c in new["result"].get("availableCommands", [])], ["compact"])
            self.assertNotIn("skill", offered["session"]["prompt"])
            self.assertEqual(sent("skills/list"), [])
        self.assertEqual(sent("thread/start")[0]["developerInstructions"], "Be brief.")
        options = {o["configId"]: o for o in new["result"]["configOptions"]}
        self.assertEqual([o["value"] for o in options["model"]["options"]], ["m", "n"])
        [started] = sent("thread/start")
        # Nothing lingers after a close, whatever else the caller configures.
        config = {"features": {"shell_tool": False}, "thread_unload_delay_secs": 0}
        with self.subTest("start config"):
            self.assertEqual(started["config"], config)
        for rid, blocks in enumerate((
            [{"type": "text", "text": "keep"}, {"type": "resource", "resource": {"uri": "file:///probe.pdf", "mimeType": "application/pdf", "blob": "eA=="}}],
            [{"type": "text", "text": "/compact with guidance"}],
            [{"type": "skill", "name": "probe"}, {"type": "text", "text": "keep"}],
        ), 400):
            bad = request(rid, "session/prompt", sessionId="th1", prompt=blocks)
            self.assertEqual(bad.get("error", {}).get("code"), -32602, bad)
        self.assertEqual(sent("turn/start"), [])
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
        self.assertEqual([(u["toolCallId"], u["rawOutput"]) for u in by["tool_call_update"]
                          if "progress" in (u.get("rawOutput") or {})],
                         [("call1", {"progress": 3, "progressTotal": 5, "progressMessage": "Reading"})])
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
        self.assertEqual((updates[-1]["usage"]["inputTokens"], updates[-1]["usage"]["cachedReadTokens"]), (4, 3))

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
                             {"model": "n", "reasoning_effort": "medium", "mode": "on-request"})

        # A failure is told in words, under the protocol's code.
        failed = work(5, "fail")[-1]
        self.assertEqual((failed["error"]["code"], failed["error"]["message"]), (-32603, "The model is overloaded."))

        # Only a prompt naming the active receipt can steer. A resume keeps the active receipt.
        steering = "roger.sameTurnSteering"
        def prompt(rid, text, **extra):
            send(id=rid, method="session/prompt", params={"sessionId": "th1", "prompt": [{"type": "text", "text": text}], **extra})

        prompt(6, "wait")
        first = until(answer(6))[-1]["result"]["messageId"]
        until(lambda m: m.get("params", {}).get("update", {}).get("state") == "running")
        send(id=15, method="session/resume", params={"sessionId": "th1", "cwd": tmp.name, "mcpServers": servers})
        self.assertEqual(until(answer(15))[-2]["params"]["update"]["state"], "running")
        prompt(16, "invalid", _meta={steering: True})
        self.assertEqual(until(answer(16))[-1].get("error", {}).get("code"), -32602)
        prompt(17, "not this turn", _meta={steering: "previous"})
        self.assertEqual(until(answer(17))[-1]["error"]["code"], -32000)
        prompt(7, "also this", _meta={steering: first})
        steering_frames = until(answer(7))
        self.assertFalse(any(f.get("params", {}).get("update", {}).get("state") == "running" for f in steering_frames))
        steered = steering_frames[-1]
        self.assertEqual(sent("turn/steer"), [{"threadId": "th1", "expectedTurnId": "t1",
                                               "clientUserMessageId": steered["result"]["messageId"],
                                               "input": [{"type": "text", "text": "also this"}]}])
        prompt(18, "turn dropped by session/cancel")
        send(method="session/cancel", params={"sessionId": "th1"})
        cancelled = until(idle)
        self.assertEqual([f["error"]["code"] for f in cancelled if answer(18)(f)], [-32800])
        self.assertEqual(cancelled[-1]["params"]["update"]["stopReason"], "cancelled")
        self.assertEqual(sent("turn/interrupt")[-1], {"threadId": "th1", "turnId": "t1"})

        prompt(8, "/compact")
        prompt(40, "turn dropped by request id")
        prompt("40", "FIFO first")
        prompt(41, "FIFO second")
        send(method="$/cancel_request", params={"requestId": 40})
        frames = until(answer(40))
        self.assertEqual(frames[-1].get("error", {}).get("code"), -32800)
        self.assertFalse(any(answer(i)(f) for i in ("40", 41) for f in frames))
        self.assertEqual([t for t in sent("turn/start") if t["input"][0]["text"].startswith("FIFO ")], [])
        send(id=42, method="session/status", params={"sessionId": "th1"})
        frames += until(idle)  # The read releases the compaction, not either queued prompt.
        kinds = [(u["sessionUpdate"], u.get("status")) for f in frames if (u := f.get("params", {}).get("update"))]
        self.assertIn(("compaction_update", "completed"), kinds)
        self.assertEqual(sum(f.get("params", {}).get("update", {}).get("state") == "running" for f in frames), 1)
        for queued in ("40", 41):
            self.assertTrue(any(answer(queued)(f) for f in until(idle)))
        self.assertEqual([t["input"][0]["text"] for t in sent("turn/start") if t["input"][0]["text"].startswith("FIFO ")],
                         ["FIFO first", "FIFO second"])
        self.assertEqual(sent("thread/compact/start"), [{"threadId": "th1"}])


        # A saved session comes back with its history and the lent tools it began with.
        send(id=20, method="session/resume", params={"sessionId": "th1", "cwd": tmp.name, "mcpServers": servers,
                                                     "replayFrom": {"type": "start"},
                                                     "configOptions": [{"configId": "model", "type": "id", "value": "m"},
                                                                       {"configId": "reasoning_effort", "type": "id", "value": "high"}]})
        frames = until(answer(20))
        self.assertEqual({o["configId"]: o["currentValue"] for o in frames[-1]["result"]["configOptions"]},
                         {"model": "m", "reasoning_effort": "high", "mode": "on-request"})
        replayed = [(u["sessionUpdate"], u["content"][0]["text"]) for f in frames
                    if (u := f.get("params", {}).get("update")) and "content" in u]
        self.assertEqual(replayed, [("user_message", "/probe"), ("agent_message", "answered")])
        earlier = next(f["params"]["update"] for f in frames
                       if f.get("params", {}).get("update", {}).get("sessionUpdate") == "user_message")
        self.assertEqual(earlier["content"][1], {"type": "text", "text": "earlier"})
        updates = [f["params"]["update"]["sessionUpdate"] for f in frames if f.get("method") == "session/update"]
        with self.subTest("replay"):
            self.assertEqual(updates, ["user_message", "cursor_update", "tool_call_update", "agent_message",
                                       "replay_complete", "session_info_update", "state_update"])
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
        with self.subTest("resume config"):
            self.assertEqual(sent("thread/resume")[-1]["config"], config)
        # One the host cannot use again is "not found", so the host carries the conversation into a new one:
        # unknown to the donor, or begun without the tools now lent.
        for rid, sid in ((21, "gone"), (22, "bare"), (26, "foreign"), (27, "changed")):
            with self.subTest(sid):
                refused = request(rid, "session/resume", sessionId=sid, cwd=tmp.name, mcpServers=servers)
                self.assertEqual(refused.get("error", {}).get("code"), -32002)
                self.assertEqual(refused["error"]["data"], {"sessionId": sid})

        missing = request(28, "session/resume", sessionId="missing-id", cwd=tmp.name, mcpServers=servers)
        self.assertEqual(missing.get("error", {}).get("code"), -32603)

        with self.subTest("selective cancellation after foreground completion"):
            started = work(601, "terminals")
            first, second = [u["terminalId"] for u in started if u["sessionUpdate"] == "terminal_update"]
            self.assertNotEqual(first, second)
            self.assertNotIn(first, ("441", "442"))
            for rid, method, target, pid, terminal, status in [
                (602, "terminal/cancel", {"terminalId": first}, "441", first, "failed"),
                (603, "tool_call/cancel", {"toolCallId": "cmd-442"}, "442", second, "cancelled"),
            ]:
                send(id=rid, method=method, params={"sessionId": "th1", **target})
                frames = until(lambda m: m.get("params", {}).get("update", {}).get("status") == status or "error" in m)
                self.assertIn({"jsonrpc": "2.0", "id": rid, "result": {}}, frames)
                self.assertEqual(sent("thread/backgroundTerminals/terminate")[-1], {"threadId": "th1", "processId": pid})
                updates = [f["params"]["update"] for f in frames if f.get("method") == "session/update"]
                self.assertEqual(updates[-1]["toolCallId"], "cmd-" + pid)
                self.assertEqual(updates[-2]["exitStatus"], {})
                self.assertEqual(updates[-2]["terminalId"], terminal)
                started.extend(updates)
            self.assertEqual([(u["terminalId"], u["data"]) for u in started if u["sessionUpdate"] == "terminal_output_chunk"],
                             [(first, "aGkK"), (second, "b2s=")])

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

        # Status is read from the donor and opens nothing.
        def status(rid, sid):
            return request(rid, "session/status", sessionId=sid)
        resumes = len(sent("thread/resume"))
        with self.subTest("status"):
            reads = len(sent("thread/read"))
            self.assertEqual(status(40, "th1").get("result"), {"status": "open", "state": {"state": "idle"}})
            self.assertEqual(status(41, "w1").get("result"), {"status": "saved"})
            # Loaded, but what its foreground does is not reported: that is not idle.
            self.assertEqual(status(42, "broken").get("result"), {"status": "open"})
            for rid, sid in ((43, "gone"), (44, "not-an-id")):
                lost = status(rid, sid)
                self.assertEqual((lost.get("error", {}).get("code"), lost.get("error", {}).get("data")),
                                 (-32002, {"sessionId": sid}))
            self.assertEqual(sent("thread/read")[reads:reads + 2], [{"threadId": "th1"}, {"threadId": "w1"}])
            self.assertEqual(len(sent("thread/resume")), resumes)

        def listed(rid, **params):
            answer = request(rid, "session/list", **params)
            self.assertIn("result", answer)
            return [s["sessionId"] for s in answer["result"]["sessions"]], answer["result"].get("nextCursor"), answer["result"]
        with self.subTest("list"):
            ids, cursor, page = listed(50, cwd="/w")
            self.assertEqual(ids, ["w3", "w2"])
            ids, end, page = listed(51, cwd="/w", cursor=cursor)
            self.assertIsNone(end)
            self.assertEqual(page["sessions"], [{"sessionId": "w1", "cwd": "/w", "title": "First", "archived": False,
                                                 "updatedAt": "1970-01-01T00:00:10Z"}])
            ids, cursor, page = listed(52, cwd="/w", archived="only")
            self.assertEqual((ids, {s["archived"] for s in page["sessions"]}), (["a1", "a2"], {True}))
            self.assertEqual(listed(53, cwd="/w", archived="only", cursor=cursor)[0], ["a3"])
            # Both native lists, each row once, through to the end.
            seen, cursor = [], None
            for rid in range(54, 58):
                ids, cursor, page = listed(rid, cwd="/w", archived="include", **({"cursor": cursor} if cursor else {}))
                seen += [(s["sessionId"], s["archived"]) for s in page["sessions"]]
                if cursor is None:
                    break
            self.assertEqual(seen, [("w3", False), ("w2", False), ("a1", True), ("w1", False), ("a2", True), ("a3", True)])
            self.assertEqual(listed(58, cwd="/nowhere")[0], [])
            for rid, bad in enumerate(({"cursor": "bogus"}, {"cursor": "bogus", "archived": "include"},
                                       {"cursor": "archived:bogus", "archived": "include"},
                                       {"cwd": "w"}, {"archived": "sometimes"}), 60):
                with self.subTest(bad):
                    self.assertEqual(request(rid, "session/list", **bad).get("error", {}).get("code"), -32602)

        # Archiving stops the work and withdraws the tool call the host still holds.
        with self.subTest("archive"):
            send(id=70, method="session/prompt", params={"sessionId": "th1", "prompt": [{"type": "text", "text": "hold"}]})
            [held] = [f for f in until(lambda m: m.get("method") == "mcp/message") if f.get("method") == "mcp/message"]
            self.assertEqual(status(71, "th1").get("result"), {"status": "open", "state": {"state": "running"}})
            send(id=72, method="session/archive", params={"sessionId": "th1"})
            frames = until(answer(72))
            self.assertEqual(frames[-1].get("result"), {})
            self.assertEqual([f["params"]["update"]["stopReason"] for f in frames if idle(f)], ["cancelled"])
            self.assertEqual([f["params"]["requestId"] for f in frames if f.get("method") == "$/cancel_request"], [held["id"]])
            self.assertEqual(status(73, "th1").get("result"), {"status": "saved"})
            self.assertEqual(request(74, "session/prompt", sessionId="th1", prompt=[{"type": "text", "text": "go"}])
                             .get("error", {}).get("code"), -32002)
            self.assertEqual(request(75, "session/archive", sessionId="th1").get("result"), {})
            self.assertEqual(listed(76, cwd=tmp.name)[0], [])
            self.assertEqual(listed(77, cwd=tmp.name, archived="only")[0], ["th1"])
        with self.subTest("unarchive"):
            for rid in (80, 81):
                self.assertEqual(request(rid, "session/unarchive", sessionId="th1").get("result"), {})
            [back] = listed(82, cwd=tmp.name)[2]["sessions"]
            self.assertEqual((back["sessionId"], back["title"], back["archived"]), ("th1", "Manual", False))
            self.assertEqual(status(83, "th1").get("result"), {"status": "saved"})
            self.assertEqual(len(sent("thread/resume")), resumes)
            self.assertIn("result", request(84, "session/resume", sessionId="th1", cwd=tmp.name, mcpServers=servers))
        for rid, (method, sid, code) in enumerate((
                ("archive", "gone", -32002), ("unarchive", "gone", -32002), ("archive", "not-an-id", -32002),
                ("unarchive", "not-an-id", -32002), ("archive", "broken", -32603)), 90):
            with self.subTest(method, sid=sid):
                refused = request(rid, f"session/{method}", sessionId=sid)
                self.assertEqual(refused.get("error", {}).get("code"), code)
                if code == -32002:
                    self.assertEqual(refused["error"]["data"], {"sessionId": sid})

        def hold(rid):
            send(id=rid, method="session/prompt", params={"sessionId": "th1", "prompt": [{"type": "text", "text": "hold"}]})
            return until(lambda m: m.get("method") == "mcp/message")[-1]["id"]

        def ended(frames, held=None):
            """The final state and any withdrawal reach the host before the answer."""
            self.assertEqual(frames[-1].get("result"), {})
            self.assertEqual([f["params"]["update"]["stopReason"] for f in frames if idle(f)], ["cancelled"])
            self.assertEqual([f["params"]["requestId"] for f in frames if f.get("method") == "$/cancel_request"],
                             [held] if held else [])

        def since(mark):
            stops = ("turn/interrupt", "thread/unsubscribe", "thread/delete")
            return [e["method"] for e in map(json.loads, log.read_text().splitlines()[mark:]) if e.get("method") in stops]

        def mark():
            return len(log.read_text().splitlines())

        def reopen(rid):
            request(rid, "session/resume", sessionId="th1", cwd=tmp.name, mcpServers=servers)

        with self.subTest("close active work"):
            held, at = hold(100), mark()
            prompt(109, "queued until close")
            send(id=101, method="session/close", params={"sessionId": "th1"})
            frames = until(answer(101))
            self.assertEqual([f["error"]["code"] for f in frames if answer(109)(f)], [-32800])
            ended(frames, held)
            self.assertEqual(since(at), ["turn/interrupt", "thread/unsubscribe"])
            self.assertEqual(status(102, "th1").get("result"), {"status": "saved"})
        with self.subTest("close before the turn starts"):
            reopen(103)
            at = mark()
            prompt(104, "slow")
            prompt(1090, "queued before donor admission")
            for rid in (105, 106):
                send(id=rid, method="session/close", params={"sessionId": "th1"})
            send(id=107, method="session/prompt", params={"sessionId": "th1", "prompt": [{"type": "text", "text": "late"}]})
            send(id=108, method="session/status", params={"sessionId": "w1"})
            frames = until(answer(106))
            ended([f for f in frames if f.get("id") not in (105, 107, 108)])
            answers = {f["id"]: f for f in frames if "method" not in f}
            self.assertEqual(answers[105].get("result"), {})
            self.assertIn("messageId", answers[104].get("result", {}))
            self.assertEqual(answers[1090].get("error", {}).get("code"), -32800)
            self.assertEqual(answers[107].get("error", {}).get("code"), -32002)
            self.assertEqual(since(at), ["turn/interrupt", "thread/unsubscribe"])
        with self.subTest("close when the turn is refused"):
            reopen(110)
            at = mark()
            send(id=111, method="session/prompt", params={"sessionId": "th1", "prompt": [{"type": "text", "text": "refuse"}]})
            send(id=112, method="session/close", params={"sessionId": "th1"})
            send(id=113, method="session/status", params={"sessionId": "w1"})
            frames = until(answer(112))
            self.assertEqual(frames[-1].get("result"), {})
            self.assertEqual([f["error"]["code"] for f in frames if f.get("id") == 111], [-32603])
            self.assertEqual(since(at), ["thread/unsubscribe"])
        with self.subTest("close idle"):
            reopen(114)
            at = mark()
            self.assertEqual(request(115, "session/close", sessionId="th1").get("result"), {})
            self.assertEqual(since(at), ["thread/unsubscribe"])

        def absent(rid, sid):
            for n, (method, params) in enumerate((("status", {}), ("resume", {"cwd": tmp.name, "mcpServers": servers}),
                                                  ("delete", {}))):
                lost = request(rid + n, f"session/{method}", sessionId=sid, **params)
                self.assertEqual((lost.get("error", {}).get("code"), lost.get("error", {}).get("data")),
                                 (-32002, {"sessionId": sid}), method)
            seen, cursor = [], None
            for n in range(3, 9):
                ids, cursor, _ = listed(rid + n, archived="include", **({"cursor": cursor} if cursor else {}))
                seen += ids
                if cursor is None:
                    break
            self.assertIsNone(cursor)
            self.assertNotIn(sid, seen)

        with self.subTest("delete active work"):
            reopen(120)
            held, at = hold(121), mark()
            send(id=122, method="session/delete", params={"sessionId": "th1"})
            ended(until(answer(122)), held)
            self.assertEqual(since(at), ["turn/interrupt", "thread/delete"])
            absent(123, "th1")
        for rid, sid in ((140, "w1"), (150, "a1")):
            with self.subTest("delete stored", sid=sid):
                self.assertEqual(request(rid, "session/delete", sessionId=sid).get("result"), {})
                absent(rid + 1, sid)
        for rid, sid, code in ((160, "not-an-id", -32002), (161, "", -32602), (162, "broken", -32603)):
            with self.subTest("delete refused", sid=sid):
                self.assertEqual(request(rid, "session/delete", sessionId=sid).get("error", {}).get("code"), code)
        self.assertEqual(status(163, "broken").get("result"), {"status": "open"})

        def current(answer):
            return {o["configId"]: o["currentValue"] for o in answer["result"]["configOptions"]}

        def count():
            return [len(sent(m)) for m in ("thread/start", "thread/resume", "thread/fork")]

        with self.subTest("options"):
            before = count()
            new = request(200, "session/options", cwd="/w")
            self.assertEqual(current(new), {"model": "n", "reasoning_effort": "low", "mode": "on-request"})
            self.assertEqual([c["name"] for c in new["result"]["availableCommands"]], ["compact"])
            self.assertEqual(sent("config/read")[-1], {"cwd": "/w"})
            # Nothing configured: the donor's default model, and no effort made up for it.
            self.assertEqual(current(request(201, "session/options", cwd="/plain", sessionId=None)), {"model": "m", "mode": "on-request"})
            stale_opts = request(301, "session/options", cwd="/stale")["result"]["configOptions"]
            self.assertTrue(all(len(o["options"]) >= 1 for o in stale_opts))
            dup_mcp = request(302, "session/new", cwd=tmp.name, mcpServers=[
                {"type": "acp", "name": "dup", "serverId": "s1"},
                {"type": "acp", "name": "dup", "serverId": "s2"}])
            self.assertEqual(dup_mcp.get("error", {}).get("code"), -32602)
            for rid, method, extra in ((303, "session/prompt", {"prompt": [{"type": "text", "text": "x"}]}),
                                       (304, "session/set_config_option", {"configId": "model", "type": "id", "value": "m"})):
                miss = request(rid, method, sessionId="gone", **extra)
                self.assertEqual((miss["error"]["code"], miss["error"].get("data")), (-32002, {"sessionId": "gone"}))
            for rid, bad in enumerate(({}, {"cwd": "w"}), 202):
                self.assertEqual(request(rid, "session/options", **bad).get("error", {}).get("code"), -32602)
            lost = request(204, "session/options", cwd="/w", sessionId="gone")
            self.assertEqual((lost["error"]["code"], lost["error"].get("data")), (-32002, {"sessionId": "gone"}))
            self.assertEqual(count(), before)

            config_reads = len(sent("config/read"))
            send(id=308, method="session/options", params={"cwd": "/w", "sessionId": "cancel-read"})
            send(method="$/cancel_request", params={"requestId": 308})
            self.assertEqual(until(answer(308))[-1].get("error", {}).get("code"), -32800)
            send(id=309, method="session/status", params={"sessionId": "w1"})
            self.assertFalse(any(answer(308)(f) for f in until(answer(309))))
            self.assertEqual(len(sent("config/read")), config_reads)

        with self.subTest("initial options"):
            pick = lambda config, value, kind="id": {"configId": config, "type": kind, "value": value}
            made = request(210, "session/new", cwd=tmp.name, mcpServers=servers, configOptions=[
                pick("model", "n"), pick("reasoning_effort", "low"), pick("unheard", True, "boolean"),
                pick("mode", "invalid"), pick("speed", "invalid")])
            self.assertEqual(current(made), {"model": "n", "reasoning_effort": "low", "mode": "on-request"})
            # An open session answers for itself, a saved one from what the donor kept.
            reads = len(sent("thread/read"))
            self.assertEqual(current(request(211, "session/options", cwd=tmp.name, sessionId="th1")), current(made))
            self.assertEqual(len(sent("thread/read")), reads)
            request(212, "session/close", sessionId="th1")
            self.assertEqual(current(request(213, "session/options", cwd=tmp.name, sessionId="th1")),
                             {"model": "m", "reasoning_effort": "high", "mode": "on-request"})
            self.assertEqual(status(214, "th1").get("result"), {"status": "saved"})
            for method in ("new", "resume", "fork"):
                before = count()
                bad_inputs = ({}, [pick("model", "n"), pick("model", True, "boolean")], [pick("", "n")],
                              [{"type": "id", "value": "n"}], [pick("model", True)],
                              [pick("other", "true", "boolean")], [pick("other", "x", "select")])
                for rid, bad in enumerate(bad_inputs, 320):
                    params = {"sessionId": "th1"} if method != "new" else {}
                    reply = request(rid, f"session/{method}", cwd=tmp.name, configOptions=bad, **params)
                    self.assertEqual(reply.get("error", {}).get("code"), -32602, (method, bad))
                self.assertEqual(count(), before)

        with self.subTest("auth and quota"):
            self.assertEqual(request(219, "auth/status").get("result"), {"state": "unauthenticated"})
            self.assertEqual(request(220, "quota/status").get("error", {}).get("code"), -32000)
            request(221, "session/new", cwd=tmp.name, mcpServers=servers)
            held_cancel = hold(306)
            send(method="session/cancel", params={"sessionId": "th1"})
            cancelled_frames = until(idle)
            self.assertEqual([f["params"]["requestId"] for f in cancelled_frames if f.get("method") == "$/cancel_request"],
                             [held_cancel])

            def auth_turn(rid, **change):
                send(id=rid, method="session/prompt", params={"sessionId": "th1", "prompt": [
                    {"type": "text", "text": "account " + json.dumps(change)}]})
                frames = until(idle)
                send(id=rid + 1000, method="session/status", params={"sessionId": "th1"})
                frames += until(answer(rid + 1000))
                return [f["params"] for f in frames if f.get("method") == "auth/status_update"]

            self.assertEqual(auth_turn(320, read={"account": None, "requiresOpenaiAuth": False},
                                       updates=[{"authMode": None}]),
                             [{"state": "not_required"}])
            self.assertEqual(request(321, "auth/status").get("result"), {"state": "not_required"})
            self.assertEqual(auth_turn(322, read={"error": "workspace routing discovery failed"},
                                       updates=[{"authMode": "chatgpt", "planType": "plus"}]),
                             [{"state": "unknown"}])
            signed_in = {"account": {"type": "chatgpt", "email": "u@example.test", "planType": "plus",
                                     "workspaceName": "Lab"}, "requiresOpenaiAuth": True}
            expected_auth = {"state": "authenticated", "accounts": [
                {"label": "ChatGPT Plus", "active": True, "email": "u@example.test", "organization": "Lab"}]}
            self.assertEqual(auth_turn(323, read=signed_in,
                                       updates=[{"authMode": "chatgpt", "planType": "plus"}]),
                             [expected_auth])
            # Duplicate notifications or routing-ready pings emit no redundant auth/status_update.
            self.assertEqual(auth_turn(324, updates=[{"authMode": "chatgpt", "planType": "plus",
                                                      "reason": "workspaceRoutingReady"}]), [])

            window = lambda used, mins=None, at=None: {"usedPercent": used, "windowDurationMins": mins, "resetsAt": at}
            limit = lambda **more: {"limitId": "plan", "limitName": None, "primary": None, "secondary": None,
                                    "rateLimitReachedType": None, **more}
            whole = {"ordinaryUsageAllowed": True, "rateLimits": limit(), "rateLimitsByLimitId": {
                "plan": limit(primary=window(12, 300, 1798300000), secondary=window(40, 10080),
                              credits={"hasCredits": True, "unlimited": False, "balance": "37.25"},
                              individualLimit={"unit": "usd", "limit": "50.00", "used": "12.50",
                                               "remainingPercent": 75, "resetsAt": 1798300000},
                              spendControlReached=False),
                "spark": {**limit(primary=window(100, 90), rateLimitReachedType="rate_limit_reached"),
                          "limitId": "spark", "limitName": "Spark"}}}

            def limits(rid, **change):
                send(id=rid, method="session/prompt", params={"sessionId": "th1", "prompt": [
                    {"type": "text", "text": "limits " + json.dumps(change)}]})
                return [f["params"]["pools"] for f in until(idle) if f.get("method") == "quota/status_update"]
            sparse = limit(primary=window(13))
            [first] = limits(222, updates=[limit(), sparse, sparse])
            self.assertEqual(first, [{"poolId": "plan", "meters": [{"meterId": "primary", "usedPercent": 13}]}])
            limits(223, read=whole)
            five = {"meterId": "primary", "usedPercent": 12, "window": "PT5H", "resetsAt": "2026-12-26T15:46:40Z"}
            week = {"meterId": "secondary", "usedPercent": 40, "window": "P7D"}
            spark = {"poolId": "spark", "label": "Spark", "state": "exhausted",
                     "meters": [{"meterId": "primary", "usedPercent": 100, "window": "PT90M", "status": "exceeded"}]}
            credits_pool = {"poolId": "credits", "label": "Credits", "state": "available", "meters": [
                {"meterId": "balance", "unit": "credits", "remaining": 37.25},
                {"meterId": "spend_cap", "label": "Monthly spend limit", "window": "P1M", "unit": "USD",
                 "used": 12.5, "limit": 50.0, "resetsAt": "2026-12-26T15:46:40Z"}]}
            self.assertEqual(request(224, "quota/status").get("result"),
                             {"pools": [{"poolId": "plan", "state": "available", "meters": [five, week]},
                                        spark, credits_pool]})
            self.assertEqual(sent("account/rateLimits/read")[-1], {"excludeResetCreditDetails": True})
            # A sparse update keeps the other window, its length, its reset, and account credits.
            [merged] = limits(225, updates=[limit(), limit(primary=window(12)), sparse])
            self.assertEqual(merged, [{"poolId": "plan", "state": "available",
                                       "meters": [{**five, "usedPercent": 13}, week]}, spark, credits_pool])
            # Credit-only account with depleted balance and unlimited monthly cap omits empty plan windows.
            limits(325, read={"ordinaryUsageAllowed": None, "rateLimits": limit(
                credits={"hasCredits": False, "unlimited": False, "balance": "0"},
                individualLimit={"unit": "credit", "limit": "unlimited", "used": "9.5", "remainingPercent": 100},
                spendControlReached=True)})
            self.assertEqual(request(326, "quota/status").get("result"), {"pools": [
                {"poolId": "credits", "label": "Credits", "state": "exhausted", "meters": [
                    {"meterId": "balance", "unit": "credits", "remaining": 0.0, "status": "exceeded"},
                    {"meterId": "spend_cap", "label": "Monthly spend limit", "window": "P1M", "unit": "credits",
                     "used": 9.5, "status": "exceeded"}]}]})
            limits(226, read={"error": "chatgpt authentication required to read rate limits"})
            self.assertEqual(request(227, "quota/status").get("result"), {"pools": []})

        def cursors(frames):
            return [(u["cursorId"], u["anchor"], u["capabilities"]) for f in frames
                    if (u := f.get("params", {}).get("update", {})).get("sessionUpdate") == "cursor_update"]

        def turn(rid, text, sid="th1"):
            send(id=rid, method="session/prompt", params={"sessionId": sid, "prompt": [{"type": "text", "text": text}]})
            frames = until(idle)
            said = [u["messageId"] for f in frames if (u := f.get("params", {}).get("update", {})).get("sessionUpdate") == "user_message"]
            return frames, said

        said_by_turn = {}
        with self.subTest("cursors"):
            request(230, "session/new", cwd=tmp.name, mcpServers=servers)
            grants = {"fork": {}, "rewind": {}}
            # Each stands before the message that began the turn, and has the turn's own name.
            for rid, name in ((231, "a"), (232, "b"), (233, "c")):
                frames, [message] = turn(rid, f"turn {name}")
                said_by_turn[name] = message
                self.assertEqual(sent("turn/start")[-1]["clientUserMessageId"], message)
                self.assertEqual(cursors(frames), [(name, {"type": "user_message", "messageId": message,
                                                          "position": "before"}, grants)])
            held = hold(234)
            primary = sent("turn/start")[-1]["clientUserMessageId"]
            prompt(235, "steer", _meta={steering: primary})
            self.assertEqual(cursors(until(answer(235))), [])

        with self.subTest("rewind"):
            # A cursor nobody was given must not reach the donor: it would stop the work.
            for rid, bad in ((240, "nope"), (241, "")):
                self.assertEqual(request(rid, "session/rewind", sessionId="th1", cursorId=bad).get("error", {}).get("code"), -32602)
            self.assertEqual(sent("thread/revert"), [])
            self.assertEqual(status(242, "th1").get("result"), {"status": "open", "state": {"state": "running"}})
            send(id=243, method="session/rewind", params={"sessionId": "th1", "cursorId": "b"})
            frames = until(answer(243))
            ended(frames, held)
            self.assertEqual(frames[-2]["params"]["update"], {"sessionUpdate": "session_rewound", "cursorId": "b"})
            self.assertEqual(sent("thread/revert"), [{"threadId": "th1", "beforeTurnId": "b"}])
            for rid, cut in ((244, "b"), (245, "c"), (246, "t1")):
                self.assertEqual(request(rid, "session/rewind", sessionId="th1", cursorId=cut).get("error", {}).get("code"), -32602)
            self.assertEqual(request(247, "session/rewind", sessionId="gone", cursorId="a").get("error", {}).get("code"), -32002)
            frames, [msg_d] = turn(248, "turn d")
            said_by_turn["d"] = msg_d
            self.assertEqual([c[0] for c in cursors(frames)], ["d"])

        with self.subTest("fork"):
            request(250, "session/set_config_option", sessionId="th1", configId="model", type="id", value="n")
            request(251, "session/set_config_option", sessionId="th1", configId="reasoning_effort", type="id", value="low")
            for rid, bad in ((252, "nope"), (253, "b")):
                self.assertEqual(request(rid, "session/fork", sessionId="th1", cwd=tmp.name, mcpServers=servers,
                                         cursorId=bad).get("error", {}).get("code"), -32602)
            # The fork keeps its source's tools, so other ones cannot be lent to it.
            self.assertEqual(request(254, "session/fork", sessionId="th1", cwd=tmp.name, mcpServers=[])
                             .get("error", {}).get("code"), -32602)
            lost = request(255, "session/fork", sessionId="gone", cwd=tmp.name, mcpServers=servers)
            self.assertEqual((lost["error"]["code"], lost["error"].get("data")), (-32002, {"sessionId": "gone"}))
            self.assertEqual(sent("thread/fork"), [])
            fork = {"threadId": "th1", "cwd": tmp.name, "excludeTurns": True, "model": "n",
                    "approvalPolicy": "on-request", "serviceTier": None, "config": {**config, "model_reasoning_effort": "low"}}
            for rid, cut in ((256, {}), (260, {"cursorId": "d"})):
                if cut:
                    request(2580, "session/set_config_option", sessionId="th1", configId="model", type="id", value="m")
                    request(2581, "session/set_config_option", sessionId="th1", configId="reasoning_effort", type="id", value="high")
                    cut["configOptions"] = [pick("model", "n"), pick("reasoning_effort", "bogus")]
                branch = request(rid, "session/fork", sessionId="th1", cwd=tmp.name, mcpServers=servers, **cut)
                self.assertEqual(branch.get("result", {}).get("sessionId"), "child")
                expected_effort = "medium" if cut else "low"
                self.assertEqual(current(branch), {"model": "n", "reasoning_effort": expected_effort, "mode": "on-request"})
                self.assertEqual([c["name"] for c in branch["result"]["availableCommands"]], ["compact"])
                native = {**fork, **({"beforeTurnId": "d", "config": {**config, "model_reasoning_effort": "medium"}} if cut else {})}
                self.assertEqual(sent("thread/fork")[-1], native)
                # A cursor belongs to the session it was announced on.
                self.assertEqual(request(rid + 1, "session/rewind", sessionId="child", cursorId="a")
                                 .get("error", {}).get("code"), -32602)
                frames, _ = turn(rid + 2, "tool e", "child")
                self.assertEqual(len(cursors(frames)), 1)
                started = sent("turn/start")[-1]
                self.assertEqual((started["model"], started["effort"]), ("n", expected_effort))
                self.assertEqual((calls[-1]["sessionId"], calls[-1]["serverId"], calls[-1]["params"]["name"]), ("child", "s2", "bash"))
                self.assertEqual(request(rid + 3, "session/close", sessionId="child").get("result"), {})
            self.assertEqual(status(270, "th1").get("result"), {"status": "open", "state": {"state": "idle"}})
        with self.subTest("cursors after a resume"):
            def resume(rid, **more):
                send(id=rid, method="session/resume", params={"sessionId": "th1", "cwd": tmp.name, "mcpServers": servers, **more})
                return until(answer(rid))
            whole = {"replayFrom": {"type": "start"}}

            def rewound(rid, cut):
                send(id=rid, method="session/rewind", params={"sessionId": "th1", "cursorId": cut})
                frames = until(answer(rid))
                self.assertEqual(frames[-1].get("result"), {})
                self.assertEqual(frames[-2]["params"]["update"], {"sessionUpdate": "session_rewound", "cursorId": cut})
                self.assertEqual(sent("thread/revert")[-1], {"threadId": "th1", "beforeTurnId": cut})
            _, [msg_e] = turn(280, "turn e")
            said_by_turn["e"] = msg_e
            _, [msg_f] = turn(281, "turn f")
            said_by_turn["f"] = msg_f
            # A silent resume announces none, and those the host holds stay good.
            self.assertEqual(cursors(resume(282)), [])
            rewound(283, "f")
            # A replay names the same turns and the original user message IDs, right after each message and before the marker.
            frames = resume(284, **whole)
            kinds = [f["params"]["update"]["sessionUpdate"] for f in frames if f.get("method") == "session/update"]
            self.assertEqual(kinds, ["user_message", "cursor_update"] * 3 + ["replay_complete", "session_info_update", "state_update"])
            replayed_msgs = [f["params"]["update"]["messageId"] for f in frames
                             if f.get("params", {}).get("update", {}).get("sessionUpdate") == "user_message"]
            self.assertEqual(replayed_msgs, [said_by_turn[name] for name in "ade"])
            self.assertEqual([(c[0], c[1]["messageId"], c[2]) for c in cursors(frames)],
                             [(name, said_by_turn[name], grants) for name in "ade"])
            rewound(285, "d")
            self.assertEqual(request(286, "session/rewind", sessionId="th1", cursorId="e").get("error", {}).get("code"), -32602)
            # What the rewind dropped does not come back.
            self.assertEqual([c[0] for c in cursors(resume(287, **whole))], ["a"])
            # A closed session can still be forked at a cursor.
            request(288, "session/close", sessionId="th1")
            branch = request(289, "session/fork", sessionId="th1", cwd=tmp.name, mcpServers=servers, cursorId="a")
            self.assertEqual(branch.get("result", {}).get("sessionId"), "child")
            self.assertEqual(sent("thread/fork")[-1]["beforeTurnId"], "a")

        with self.subTest("negotiated skills and settings"):
            child.stdin.close()
            child.wait(5)
            log = root / "skills.log"
            child = subprocess.Popen([*command[:-1], str(log)], stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                                     text=True, env={**os.environ, "XDG_STATE_HOME": str(root)})
            lines = queue.Queue()
            threading.Thread(target=lambda: [lines.put(line) for line in child.stdout], daemon=True).start()
            self.addCleanup(child.stdout.close)
            self.addCleanup(child.wait, 5)
            self.addCleanup(child.stdin.close)
            init = request(500, "initialize", protocolVersion=2, info={"name": "t", "version": "1"},
                           capabilities={"session": {"commands": {"skill": {}}}})
            self.assertEqual(init["result"]["capabilities"]["session"]["prompt"]["skill"], {})
            commands = lambda r: [(c["type"], c["name"]) for c in r["result"]["availableCommands"]]
            expected = [("command", "compact"), ("skill", "probe")]
            self.assertEqual(commands(request(501, "session/options", cwd=tmp.name)), expected)
            made = request(502, "session/new", cwd=tmp.name, mcpServers=servers,
                           configOptions=[pick("mode", "untrusted"), pick("speed", "priority")])
            self.assertEqual(commands(made), expected)
            self.assertEqual((current(made)["mode"], current(made)["speed"]), ("untrusted", "priority"))
            self.assertEqual(sent("thread/start")[-1]["approvalPolicy"], "untrusted")
            self.assertEqual(sent("thread/start")[-1]["serviceTier"], "priority")
            self.assertTrue(all(q == {"cwds": [tmp.name], "forceReload": True} for q in sent("skills/list")))
            skill = {"type": "skill", "name": "probe"}
            text = {"type": "text", "text": "turn skill"}
            image = {"type": "image", "mimeType": "image/png", "data": "eA=="}
            blob = {"type": "resource", "resource": {"uri": "file:///ctx", "mimeType": "text/plain", "blob": "Y2Fmw6k="}}
            link = {"type": "resource_link", "uri": "file:///unreadable", "name": "link"}
            for rid, blocks in enumerate(([text, skill], [skill, skill], [text, {**image, "data": "bad!"}],
                                         [text, {**blob, "resource": {**blob["resource"], "blob": "/w=="}}]), 503):
                bad = request(rid, "session/prompt", sessionId="th1", prompt=blocks)
                self.assertEqual(bad.get("error", {}).get("code"), -32602, bad)
            self.assertEqual(sent("turn/start"), [])
            receipt = request(507, "session/prompt", sessionId="th1", prompt=[skill, text, image, blob, link])
            self.assertIn("messageId", receipt["result"])
            until(idle)
            [started] = [t for t in sent("turn/start") if t["threadId"] == "th1"]
            self.assertEqual(started["serviceTier"], "priority")
            self.assertEqual(started["input"], [{**skill, "path": "/probe/SKILL.md"}, text,
                {"type": "image", "url": "data:image/png;base64,eA=="},
                {"type": "text", "text": "café"}, {"type": "text", "text": "file:///unreadable"}])

            send(id=508, method="session/resume", params={"sessionId": "th1", "cwd": tmp.name, "mcpServers": servers,
                 "replayFrom": {"type": "start"}, "configOptions": [pick("model", "m")]})
            replay = until(answer(508))
            self.assertEqual(commands(replay[-1]), expected)
            replayed = next(f["params"]["update"] for f in replay
                            if f.get("params", {}).get("update", {}).get("messageId") == receipt["result"]["messageId"]
                            and f["params"]["update"]["sessionUpdate"] == "user_message")
            self.assertEqual(replayed["content"][0], skill)
            send(id=509, method="session/set_config_option", params={"sessionId": "th1", **pick("mode", "never")})
            prompt(510, "turn gated")
            send(id=511, method="session/status", params={"sessionId": "th1"})
            change = until(answer(509))
            self.assertEqual(current(change[-1])["mode"], "never")
            self.assertFalse(any(answer(510)(f) for f in change))
            until(idle)
            ledger = [f["method"] for f in map(json.loads, log.read_text().splitlines()) if f.get("method")]
            change_at = max(i for i, name in enumerate(ledger) if name == "thread/settings/update")
            self.assertEqual(ledger[change_at:change_at + 3], ["thread/settings/update", "thread/read", "turn/start"])
            branch = request(512, "session/fork", sessionId="th1", cwd=tmp.name, mcpServers=servers)
            self.assertEqual(commands(branch), expected)
            switched = request(513, "session/set_config_option", sessionId="th1", **pick("model", "n"))
            self.assertNotIn("speed", current(switched))
            self.assertIsNone(sent("thread/settings/update")[-1]["serviceTier"])
            self.assertEqual(request(514, "session/set_config_option", sessionId="th1", **pick("speed", "priority"))["error"]["code"], -32602)

            request(515, "session/status", sessionId="refresh-skill")
            refreshed = until(lambda f: f.get("params", {}).get("sessionId") == "th1" and
                              f["params"].get("update", {}).get("sessionUpdate") == "available_commands_update")[-1]
            self.assertEqual([c["name"] for c in refreshed["params"]["update"]["availableCommands"]], ["compact"])
            before = len(sent("turn/start"))
            self.assertEqual(request(516, "session/prompt", sessionId="th1", prompt=[skill, text])["error"]["code"], -32602)
            self.assertEqual(len(sent("turn/start")), before)
            embedded = {"type": "resource", "resource": {"uri": "file:///note", "text": "/compact"}}
            self.assertIn("messageId", request(517, "session/prompt", sessionId="th1", prompt=[embedded])["result"])
            until(idle)
            self.assertEqual(sent("thread/compact/start"), [])
            self.assertEqual(sent("turn/start")[-1]["input"], [{"type": "text", "text": "/compact"}])


if __name__ == "__main__":
    if sys.argv[1] == "donor":
        donor(sys.argv[2])
    else:
        ROGER = sys.argv.pop(1)
        unittest.main(verbosity=2)
