"""python tests/acp_streamjson.py <roger-binary>

ACPv2 against a synthetic stream-json donor. The donor keeps the habits of a real one that
an adapter can trip over: it repeats the control answers it is given, waits for an answer
even to an MCP notification, reports the end of a prompt after its result, refuses to
create a session that exists or to resume one that does not, and saves on disk.
"""
import json
import os
import queue
import re
import subprocess
import sys
import tempfile
import threading
import uuid
from pathlib import Path


def text(words):
    return [{"type": "text", "text": words}]


class Donor:
    """One process: `--session-id` or `--resume`, then frames on stdin until it closes."""

    def __init__(self, argv):
        flag = lambda name: argv[argv.index(name) + 1] if name in argv else None
        self.argv, self.lock = argv, threading.Lock()
        self.root = Path(os.environ["CLAUDE_CONFIG_DIR"])
        with (self.root / "starts").open("a") as log:
            log.write(json.dumps(argv) + "\n")
        self.sid = flag("--resume") or flag("--session-id")
        slug = re.sub("[^a-zA-Z0-9]", "-", os.getcwd())
        self.file = self.root / "projects" / slug / f"{self.sid}.jsonl"
        if flag("--resume") and not self.file.exists():
            self.emit(type="result", subtype="error_during_execution", is_error=True, errors=["No conversation found"])
            sys.exit(1)
        if flag("--resume-session-at") and (self.root / "refuse").exists():
            sys.exit("No message found")
        if flag("--session-id") and self.file.exists():
            sys.exit("Session ID is already in use")
        rows = [json.loads(r) for r in self.file.read_text().splitlines()] if self.file.exists() else []
        self.leaf = flag("--resume-session-at") or next((r["uuid"] for r in reversed(rows) if "parentUuid" in r), None)
        assert not flag("--resume-session-at") or any(r.get("uuid") == self.leaf for r in rows)
        self.model, self.effort, self.lent = "big-1", "medium", []
        self.answers, self.queued, self.steers, self.folding = {}, queue.Queue(), [], False
        self.stopped, self.n = threading.Event(), 0
        threading.Thread(target=self.work, daemon=True).start()

    def emit(self, **frame):
        with self.lock:
            sys.stdout.write(json.dumps({"parent_tool_use_id": None, "session_id": "s", **frame}) + "\n")
            sys.stdout.flush()

    def save(self, kind, content, ident=None):
        ident = ident or str(uuid.uuid4())
        self.file.parent.mkdir(parents=True, exist_ok=True)
        with self.file.open("a") as out:
            out.write(json.dumps({"type": kind, "uuid": ident, "parentUuid": self.leaf, "isSidechain": False,
                                  "cwd": os.getcwd(), "sessionId": self.sid, "timestamp": "2026-12-27T00:00:00.000Z",
                                  "message": {"role": kind, "content": content}}) + "\n")
        self.leaf = ident
        return ident

    def ask(self, wait=True, **request):
        ident, box = str(uuid.uuid4()), queue.Queue()
        self.answers[ident] = box
        self.emit(type="control_request", request_id=ident, request=request)
        return box.get(timeout=10) if wait else box

    def mcp(self, server, **message):
        reply = self.ask(subtype="mcp_message", server_name=server, message={"jsonrpc": "2.0", **message})
        assert reply["mcp_response"].get("id") == message.get("id"), reply
        return reply["mcp_response"]["result"]

    def read(self):
        for line in sys.stdin:
            frame = json.loads(line)
            if frame["type"] == "control_response":
                self.emit(**frame)  # the real one repeats these
                self.answers.pop(frame["response"]["request_id"]).put(frame["response"].get("response"))
            elif frame["type"] == "control_request":
                threading.Thread(target=self.control, args=(frame["request_id"], frame["request"])).start()
            elif self.folding:
                self.lifecycle(frame["uuid"], "queued")
                self.steers.append(frame)
            else:
                self.lifecycle(frame["uuid"], "queued")
                self.queued.put(frame)

    def control(self, ident, ask):
        def reply(body=None, error=None):
            kind = {"subtype": "error", "error": error} if error else {"subtype": "success", "response": body or {}}
            self.emit(type="control_response", response={"request_id": ident, **kind})
        kind = ask["subtype"]
        if kind == "initialize":
            for name in ask["sdkMcpServers"]:
                self.mcp(name, id=0, method="initialize", params={"protocolVersion": "2025-11-25"})
            levels = ["low", "medium", "high"]
            reply({"account": {"email": "a@example.org", "subscriptionType": "Plus"},
                   "commands": [{"name": n, "description": n, "argumentHint": ""} for n in ("compact", "clear")],
                   "models": [{"value": v, "resolvedModel": m, "displayName": v, "description": "", "supportsAutoMode": v != "small",
                               "supportedEffortLevels": levels} for v, m in (("default", "big-1"), ("small", "small-1"))]})
            for name in ask["sdkMcpServers"]:
                assert self.mcp(name, method="notifications/initialized") == {}
                self.lent += [(name, t["name"]) for t in self.mcp(name, id=1, method="tools/list")["tools"]]
        elif kind == "get_settings":
            reply({"applied": {"model": self.model, "effort": self.effort}})
        elif kind == "set_model":
            self.model = f"{ask.get('model', 'big')}-1"
            reply({"model": self.model})
        elif kind == "apply_flag_settings":
            self.effort = ask["settings"]["effortLevel"]
            reply()
        elif kind == "get_usage":
            reply({"rate_limits": {"five_hour": {"utilization": 16, "utilization_precise": 16.5,
                                                 "resets_at": "2026-12-27T03:00:00+00:00"}, "extra_usage": {"utilization": 3}}})
        elif kind == "interrupt":
            assert ask["cancel_queued"] is True
            for frame in self.steers:
                self.lifecycle(frame["uuid"], "cancelled")
            self.steers = []
            self.stopped.set()
            reply({"still_queued": []})
        elif kind == "cancel_async_message":
            hit = [f for f in self.steers if f["uuid"] == ask["message_uuid"]]
            self.steers = [f for f in self.steers if f not in hit]
            for frame in hit:
                self.lifecycle(frame["uuid"], "cancelled")
            reply({"cancelled": bool(hit)})
        elif kind == "rename_session":
            self.emit(type="system", subtype="session_title_changed", title=ask["title"])
            reply()
        elif kind == "stop_task":
            self.emit(type="system", subtype="task_notification", task_id=ask["task_id"], status="stopped")
            reply()
        elif kind == "set_permission_mode":
            reply({"mode": ask["mode"]})
        else:
            reply(error=f"unknown {kind}")

    def lifecycle(self, ident, state):
        self.emit(type="command_lifecycle", command_uuid=ident, state=state)

    def echo(self, frame):
        self.save("user", frame["message"]["content"], frame["uuid"])
        self.emit(type="user", uuid=frame["uuid"], isReplay=True, message=frame["message"])

    def message(self, *blocks):
        """One model call: streamed, with each finished block repeated whole."""
        self.n += 1
        ident = f"msg_{self.n}"
        event = lambda **e: self.emit(type="stream_event", event=e)
        event(type="message_start", message={"id": ident, "model": self.model, "usage": {
            "input_tokens": 1, "cache_read_input_tokens": 20, "cache_creation_input_tokens": 300, "output_tokens": 1}})
        for index, block in enumerate(blocks):
            event(type="content_block_start", index=index, content_block={**block, "text": "", "thinking": "", "input": {}})
            if block["type"] in ("text", "thinking"):
                event(type="content_block_delta", index=index,
                      delta={"type": f"{block['type']}_delta", block["type"]: block[block["type"]]})
            saved = self.save("assistant", [block])
            self.emit(type="assistant", uuid=saved, message={"id": ident, "model": self.model, "content": [block]})
            event(type="content_block_stop", index=index)
        event(type="message_delta", usage={"output_tokens": 4000, "output_tokens_details": {"thinking_tokens": 7}})
        event(type="message_stop")

    def tool_result(self, call, content, **more):
        block = {"type": "tool_result", "tool_use_id": call, "content": content, **more}
        self.emit(type="user", uuid=self.save("user", [block]), message={"role": "user", "content": [block]})

    def work(self):
        while True:
            frame = self.queued.get()
            self.stopped.clear()
            self.calls, says = 0, frame["message"]["content"][-1].get("text", "")
            self.lifecycle(frame["uuid"], "started")
            end = {"subtype": "success", "is_error": False, "stop_reason": "end_turn"}
            if says == "/compact":
                self.emit(type="system", subtype="status", status="compacting")
                self.emit(type="system", subtype="compact_boundary", compact_metadata={"post_tokens": 99})
                self.emit(type="user", isSynthetic=True, message={"role": "user", "content":
                          "This session is being continued from a previous conversation.\nSummary:\nKEPT"})
                self.echo(frame)
            else:
                self.echo(frame)
                self.folding = True
                end.update(self.answer(says) or {})
                self.folding = False
            usage = {"input_tokens": self.calls, "cache_read_input_tokens": 20 * self.calls,
                     "cache_creation_input_tokens": 300 * self.calls, "output_tokens": 4000 * self.calls}
            self.emit(type="rate_limit_event", rate_limit_info={"status": "allowed", "unifiedWindows": {
                "five_hour": {"utilization": 0.18, "resetsAt": 1798340400}}})
            self.emit(type="result", usage=usage, total_cost_usd=0.5, modelUsage={self.model: {"contextWindow": 1000}}, **end)
            self.lifecycle(frame["uuid"], "completed")
            late, self.steers = self.steers, []
            for steer in late:
                self.queued.put(steer)

    def say(self, *blocks):
        self.calls += 1
        self.message(*blocks)

    def answer(self, says):
        tool = lambda name, **given: {"type": "tool_use", "id": f"call_{name}", "name": name, "input": given}
        if says == "lent":
            name = f"mcp__{self.lent[0][0]}__{self.lent[0][1]}"
            self.say({"type": "thinking", "thinking": "hm"}, {**tool(name, a=1), "id": "call_lent"})
            allowed = self.ask(subtype="can_use_tool", tool_name=name, input={"a": 1}, tool_use_id="call_lent")
            assert allowed == {"behavior": "allow", "updatedInput": {"a": 1}}, allowed
            got = self.mcp(self.lent[0][0], id=2, method="tools/call", params={
                "name": self.lent[0][1], "arguments": {"a": 1}, "_meta": {"claudecode/toolUseId": "call_lent", "progressToken": 2}})
            self.tool_result("call_lent", got["content"])
            for steer in self.steers:
                self.echo(steer)
                self.lifecycle(steer["uuid"], "started")
            joined, self.steers = [s["message"]["content"][0]["text"] for s in self.steers], []
            self.say({"type": "text", "text": " ".join([got["content"][0]["text"], *joined])})
        elif says == "native":
            self.say(tool("Bash", command="rm x"))
            said = self.ask(subtype="can_use_tool", tool_name="Bash", input={"command": "rm x"}, tool_use_id="call_Bash")
            self.tool_result("call_Bash", said.get("message", "ran"), is_error=said["behavior"] == "deny")
            self.say({"type": "text", "text": said["behavior"]})
        elif says == "question":
            asked = {"questions": [{"question": "Which?", "header": "H", "options": [{"label": "A"}, {"label": "B"}]}]}
            self.say(tool("AskUserQuestion", **asked))
            said = self.ask(subtype="can_use_tool", tool_name="AskUserQuestion", input=asked, tool_use_id="call_AskUserQuestion")
            self.tool_result("call_AskUserQuestion", "ok")
            self.say({"type": "text", "text": said["updatedInput"]["answers"]["Which?"]})
        elif says == "background":
            self.say({**tool("Bash", command="sleep 9"), "id": "call_bg"})
            self.emit(type="system", subtype="task_started", task_id="t1", tool_use_id="call_bg", is_backgrounded=True)
            self.tool_result("call_bg", "Running in the background")
            self.say({"type": "text", "text": "started"})
        elif says == "slow":
            self.say({**tool("Bash", command="sleep 9"), "id": "call_slow"})
            assert self.stopped.wait(10)
            # The donor appends this correction to its ordinary rejection text.
            self.tool_result("call_slow", "The user doesn't want to proceed with this tool use. "
                             "Correction to the text above: this call was stopped while running, not refused before it ran.",
                             is_error=True)
            return {"subtype": "error_during_execution", "is_error": True, "terminal_reason": "aborted_streaming"}
        elif says == "fail":
            return {"is_error": True, "api_error_status": 401, "result": "Sign in again"}
        elif says == "die":
            os._exit(3)
        else:
            self.say({"type": "text", "text": f"echo {says}"})


class Client:
    def __init__(self, roger, root, **caps):
        self.root, self.n, self.seen, self.calls, self.held = root, 0, [], [], False
        self.proc = subprocess.Popen(
            [roger, "acpx", "streamjson", "--config-dir", str(root / "config"), "--", sys.executable, "-I", __file__, "--donor"],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.hello = self.call("initialize", protocolVersion=2, info={"name": "t", "version": "1"},
                               capabilities={"session": {"rewind": {}}, **caps})["result"]

    def send(self, **frame):
        self.proc.stdin.write(json.dumps({"jsonrpc": "2.0", **frame}) + "\n")
        self.proc.stdin.flush()

    def request(self, method, **params):
        self.n += 1
        self.send(id=self.n, method=method, params=params)
        return self.n

    def notify(self, method, **params):
        self.send(method=method, params=params)

    def next(self):
        line = self.proc.stdout.readline()
        assert line, "the adapter closed"
        frame = json.loads(line)
        self.seen.append(frame)
        if "method" in frame and "id" in frame:
            self.serve(frame)
        return frame

    def serve(self, frame):
        p, answer = frame["params"], None
        if frame["method"] == "mcp/message" and p["method"] == "tools/list":
            answer = {"result": {"tools": [{"name": "look", "description": "", "inputSchema": {"type": "object"}}]}}
        elif frame["method"] == "mcp/message":
            self.calls.append(frame)
            if self.held:
                return
            answer = {"result": {"content": text("SEEN")}}
        elif frame["method"] == "session/request_permission":
            answer = {"outcome": {"outcome": "selected", "optionId": self.choice}}
        elif frame["method"] == "elicitation/create":
            answer = {"action": "accept", "content": {"q0": "B"}}
        self.send(id=frame["id"], result=answer)

    def until(self, match, since=0):
        for frame in self.seen[since:]:
            if match(frame):
                return frame
        while not match(frame := self.next()):
            pass
        return frame

    def reply(self, ident):
        return self.until(lambda f: "method" not in f and f.get("id") == ident)

    def call(self, method, **params):
        return self.reply(self.request(method, **params))

    def prompt(self, sid, words, **more):
        return self.request("session/prompt", sessionId=sid, prompt=text(words), **more)

    def settled(self, since):
        self.until(lambda f: update(f).get("stopReason"), since)
        return self.updates(since)

    def updates(self, since):
        return [update(f) for f in self.seen[since:] if update(f)]

    def run(self, sid, words):
        since = len(self.seen)
        ident = self.prompt(sid, words)
        rows = self.settled(since)
        assert "result" in self.reply(ident), self.reply(ident)
        return rows


def update(frame):
    return frame["params"]["update"] if frame.get("method") == "session/update" else {}


def answer(rows):
    return "".join(u["content"]["text"] for u in rows if u["sessionUpdate"] == "agent_message_chunk")


def current(frame):
    return {o["configId"]: o["currentValue"] for o in frame["result"]["configOptions"]}


def of(rows, kind):
    return [u for u in rows if u["sessionUpdate"] == kind]


def drive(roger):
    root = Path(tempfile.mkdtemp(prefix="acp-streamjson-"))
    (root / "config").mkdir()
    (root / "work").mkdir()
    stopped = os.environ["ACP_STOP_STATE"]
    cwd, starts = str(root / "work"), root / "config" / "starts"
    started = lambda: [json.loads(r) for r in starts.read_text().splitlines()] if starts.exists() else []
    lent = [{"type": "acp", "name": "ws", "serverId": "srv"}]
    c = Client(roger, root, elicitation={"form": {}})

    # Stored sessions are the client's to look at without starting anything.
    assert c.call("session/list")["result"] == {"sessions": []}
    missing = str(uuid.uuid4())
    for method in ("session/status", "session/archive", "session/unarchive"):
        assert c.call(method, sessionId=missing)["error"]["code"] == -32002, method
    assert c.call("session/resume", sessionId=missing, cwd=cwd, mcpServers=[])["error"]["code"] == -32002
    small = {"configId": "model", "type": "id", "value": "small"}
    for bad in ([small, small], {"model": "small"}, [{"configId": "x", "type": "_x", "value": 1}],
                [{"configId": "x", "type": "boolean", "value": "true"}]):
        assert c.call("session/new", cwd=cwd, mcpServers=[], configOptions=bad)["error"]["code"] == -32602, bad
    assert not started()

    # Account questions share one donor that saves nothing.
    auth = c.call("auth/status")["result"]
    assert auth == {"state": "authenticated", "accounts": [{"label": "Plus", "active": True, "email": "a@example.org"}]}, auth
    [pool] = c.call("quota/status")["result"]["pools"]
    assert [(m["meterId"], m["usedPercent"]) for m in pool["meters"]] == [("five_hour", 16.5)], pool
    preview = c.call("session/options", cwd=cwd, mcpServers=[])
    assert current(preview) == {"model": "default", "thought_level": "medium", "mode": "default"}, preview
    assert [a["name"] for a in preview["result"]["availableCommands"]] == ["compact"]
    [probe] = started()
    assert "--no-session-persistence" in probe

    # What is not offered is ignored: `auto` is not, for the model chosen before it.
    new = c.call("session/new", cwd=cwd, mcpServers=lent, additionalDirectories=["/tmp"],
                 systemPrompt={"mode": "append", "content": text("Be brief")},
                 configOptions=[{"configId": "nope", "type": "id", "value": "x"}, small,
                                {"configId": "thought_level", "type": "id", "value": "low"},
                                {"configId": "mode", "type": "id", "value": "auto"}])
    assert current(new) == {"model": "small", "thought_level": "low", "mode": "default"}, new
    sid, argv = new["result"]["sessionId"], started()[-1]
    for flag, value in [("--tools", "Skill,CronCreate,CronList,CronDelete"), ("--append-system-prompt", "Be brief"),
                        ("--add-dir", "/tmp"), ("--session-id", sid)]:
        assert argv[argv.index(flag) + 1] == value, argv
    for config, value in [("model", "zzz"), ("nope", "x"), ("mode", "auto")]:
        assert c.call("session/set_config_option", sessionId=sid, configId=config, type="id", value=value)["error"]["code"] == -32602

    # A lent call names its tool row. Meanwhile one prompt joins, one waits, two are withdrawn.
    c.held, since = True, len(c.seen)
    primary = c.reply(c.prompt(sid, "lent"))["result"]["messageId"]
    c.until(lambda f: c.calls, since)
    call = c.calls[0]["params"]
    assert (call["serverId"], call["sessionId"], call["toolCallId"]) == ("srv", sid, "call_lent"), call
    # The token goes along as the donor offered it. It is not the request's own id.
    assert call["params"]["_meta"]["claudecode/toolUseId"] == "call_lent" and call["params"]["_meta"]["progressToken"] == 2
    assert call["requestId"] not in (2, "2"), call
    [mark] = c.hello["capabilities"]["session"]["_meta"]
    steer = lambda target: {"_meta": {mark: target}}
    assert c.reply(c.prompt(sid, "x", **steer("stale")))["error"]["code"] == -32000
    assert c.reply(c.prompt(sid, "x", **steer("")))["error"]["code"] == -32602
    joins, regret = c.prompt(sid, "JOINED", **steer(primary)), c.prompt(sid, "REGRET", **steer(primary))
    dropped, waits = c.prompt(sid, "dropped"), c.prompt(sid, "waits")
    for ident in (regret, dropped):
        c.notify("$/cancel_request", requestId=ident)
        assert c.reply(ident)["error"]["code"] == -32800
    c.held = False
    c.send(id=c.calls[0]["id"], result={"result": {"content": text("SEEN")}})
    rows = c.settled(since)
    assert "result" in c.reply(joins)
    assert answer(rows) == "SEEN JOINED", rows
    assert [(u.get("name"), u["status"]) for u in of(rows, "tool_call_update")] == [
        ("look", "pending"), ("look", "in_progress"), (None, "completed")], rows
    assert [u["content"]["text"] for u in of(rows, "agent_thought_chunk")] == ["hm"]
    each = {"inputTokens": 321, "outputTokens": 4000, "totalTokens": 4321, "cachedReadTokens": 20,
            "cachedWriteTokens": 300, "thoughtTokens": 7}
    assert [u["usage"] for u in of(rows, "token_usage")] == [each, each], rows
    assert rows[-1]["usage"]["totalTokens"] == 8642 and rows[-1]["background"] == [], rows[-1]
    [cursor] = of(rows, "cursor_update")
    assert cursor["anchor"]["type"] == "agent_message" and cursor["capabilities"] == {"fork": {}, "rewind": {}}, cursor
    first = c.seen.index(next(f for f in c.seen[since:] if update(f).get("stopReason")))
    assert answer(c.settled(first + 1)) == "echo waits" and "result" in c.reply(waits)
    quota = [f for f in c.seen if f.get("method") == "quota/status_update"]
    assert [q["params"]["pools"][0]["meters"][0]["usedPercent"] for q in quota] == [18], quota

    # Compaction takes no insertion; a prompt sent during it waits.
    rows = c.run(sid, "/compact")
    assert [u["status"] for u in of(rows, "compaction_update")] == ["in_progress", "completed"], rows
    assert of(rows, "compaction_update")[-1]["summary"] == text("KEPT")
    assert c.reply(c.prompt(sid, "/clear"))["error"]["code"] == -32602

    # Cancel drops what waits, ends the work as cancelled, and leaves the session usable.
    since = len(c.seen)
    c.reply(c.prompt(sid, "slow"))
    waits = c.prompt(sid, "never")
    c.notify("session/cancel", sessionId=sid)
    assert c.reply(waits)["error"]["code"] == -32800
    rows = c.settled(since)
    assert rows[-1]["stopReason"] == "cancelled"
    stopped_call = of(rows, "tool_call_update")[-1]
    assert stopped_call["toolCallId"] == "call_slow" and stopped_call["status"] == "cancelled", stopped_call
    failed = c.run(sid, "fail")[-1]
    assert failed["error"] == {"code": -32000, "message": "Sign in again"}, failed
    assert c.call("session/set_title", sessionId=sid, title=" Named ")["result"] == {"title": "Named"}

    # A resume with other tools takes another donor on the same conversation.
    since = len(c.seen)
    again = c.call("session/resume", sessionId=sid, cwd=cwd, mcpServers=[], replayFrom={"type": "start"})
    assert current(again)["model"] == "small", again
    argv = started()[-1]
    assert "--tools" not in argv and argv[argv.index("--resume") + 1] == sid, argv
    rows = c.updates(since)
    kinds = [u["sessionUpdate"] for u in rows]
    assert kinds[-2:] == ["replay_complete", "state_update"] and "tool_call" not in kinds, kinds
    assert of(rows, "tool_call_update")[-1]["status"] == "cancelled", rows
    said = {u["content"][0]["text"]: u["messageId"] for u in of(rows, "user_message")}
    cursors = [u["cursorId"] for u in of(rows, "cursor_update")]
    assert said["waits"] in cursors and said["lent"] not in cursors, (said, cursors)

    # The donor's own tools ask the person, and a question is a form.
    for c.choice, words, status in [("allow", "allow", "completed"), ("reject", "deny", "failed")]:
        rows = c.run(sid, "native")
        assert answer(rows) == words and of(rows, "tool_call_update")[-1]["status"] == status, rows
        assert [u["state"] for u in of(rows, "state_update")] == ["running", "requires_action", "running", stopped], rows
    assert answer(c.run(sid, "question")) == "B"

    # Background work stays listed after the prompt, and stops on request.
    rows = c.run(sid, "background")
    assert rows[-1]["background"] == [{"type": "tool_call", "toolCallId": "call_bg"}], rows[-1]
    since = len(c.seen)
    assert c.call("tool_call/cancel", sessionId=sid, toolCallId="call_bg")["result"] == {}
    assert [u.get("status") or u["background"] for u in c.updates(since)] == ["cancelled", []], c.updates(since)

    # A donor that dies fails its prompt only.
    died = c.run(sid, "die")[-1]
    assert died["stopReason"] == "error" and answer(c.run(sid, "alive")) == "echo alive", died

    # Rewind before a prompt, then branch; a fork keeps through its cursor.
    since = len(c.seen)
    assert c.call("session/rewind", sessionId=sid, cursorId=said["waits"])["result"] == {}
    assert c.updates(since) == [{"sessionUpdate": "session_rewound", "cursorId": said["waits"]}]
    assert answer(c.run(sid, "branch")) == "echo branch"
    assert "--resume-session-at" in started()[-1]
    fork = c.call("session/fork", sessionId=sid, cwd=cwd, mcpServers=[], cursorId=cursor["cursorId"])
    child = fork["result"]["sessionId"]
    assert child != sid and current(fork)["model"] == "small", fork

    # A cut that the donor cannot open leaves the conversation as it was.
    (root / "config" / "refuse").touch()
    branch = of(c.updates(since), "user_message")[0]["messageId"]
    assert c.call("session/rewind", sessionId=sid, cursorId=branch)["error"]["code"] == -32603
    (root / "config" / "refuse").unlink()
    assert answer(c.run(sid, "still here")) == "echo still here"

    # Put away, bring back, and remove. An open session is closed first.
    count = len(started())
    listed = lambda **p: {s["sessionId"]: s for s in c.call("session/list", cwd=cwd, **p)["result"]["sessions"]}
    assert set(listed()) == {sid, child}
    c.reply(c.prompt(sid, "slow"))
    waits = c.prompt(sid, "never")
    assert c.call("session/archive", sessionId=sid)["result"] == {} and c.reply(waits)["error"]["code"] == -32800
    assert set(listed()) == {child} and listed(archived="only")[sid]["archived"] is True
    assert c.call("session/unarchive", sessionId=sid)["result"] == {} and set(listed()) == {sid, child}
    assert c.call("session/status", sessionId=sid)["result"] == {"status": "saved"}
    assert c.call("session/set_title", sessionId=sid, title="Saved")["result"] == {"title": "Saved"}
    assert listed()[sid]["title"] == "Saved"
    for gone in (child, sid):
        assert c.call("session/delete", sessionId=gone)["result"] == {}
    assert listed() == {} and len(started()) == count
    c.proc.stdin.close()
    assert c.proc.wait(timeout=15) == 0
    print("ok")


if __name__ == "__main__":
    if "--donor" in sys.argv:
        Donor(sys.argv).read()
    else:
        drive(sys.argv[1])
