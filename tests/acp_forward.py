"""A controlled ACP agent and its client, separated by the real Roger stdio process."""
import itertools
import json
import os
import pathlib
import select
import signal
import shlex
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
    if name in ("native", "http2", "legacy2", "setup2"):
        mcp = {"http": {}, "acp": {}} if name == "native" else {"http": {}}
        meta = {"keep_me": True, "keepMe": False}
        if name == "setup2":
            meta["alpha"] = {"eagerMcpServers": {}, "systemPrompt": {"append": True}}
        return {"protocolVersion": 2, "info": INFO,
                "capabilities": {"session": {"mcp": mcp}, "_meta": meta}}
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


def http_tools(server, legacy, before_call=None, call_meta=None):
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
            if method == "tools/call" and call_meta:
                p["_meta"].update(call_meta)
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
    if before_call:
        before_call(tool["name"], args["arguments"])
    result = post("tools/call", **args)
    if call_meta is not None:
        assert result["resultType"] == "complete"
    elif not legacy:
        assert result["resultType"] == "input_required" and result["requestState"] == STATE
        result = post("tools/call", **args, requestState=result["requestState"], inputResponses=ANSWER)
    return result["content"][0]["text"], probes


SERVER = {"type": "acp", "name": "a_b", "serverId": "one"}
TOOL = "c_d"
CLAIM = "roger/mcp"
ATTR = {"serverId": "one", "serverName": "a_b", "scope": "tool", "toolName": TOOL}
COUNTS = {"inputTokens": 7, "outputTokens": 2, "totalTokens": 12, "cachedReadTokens": 3}


def report(event="tool_call_update", sid="s", **fields):
    return {"method": "session/update", "params": {"sessionId": sid, "update": {"sessionUpdate": event, **fields}}}


def ask(call, **meta):
    return {"method": "session/request_permission", "id": "ask", "params": {
        "sessionId": "s", "subject": {"type": "tool_call", "toolCall": call},
        "options": [{"optionId": "once", "kind": "allow_once", "name": "Once"}], "_meta": meta}}


def reverse(method, rid, **fields):
    return {"method": "mcp/message", "id": rid, "params": {
        "method": method, "requestId": "inner:" + rid, "serverId": "one", "params": {}, **fields}}


def reused_calls(native, msg, step):
    linked, plain = ("call-1", "call-2") if step % 2 == 0 else ("call-2", "call-1")
    if native:
        emit(id=msg["id"], result={"messageId": f"u{step}"})
        emit(**report("state_update", state="running"))

    def link():
        req = reverse("tools/call", str(step), sessionId="s", toolCallId=linked, params={"name": TOOL})
        emit(**req)
        assert json.loads(sys.stdin.readline())["id"] == req["id"]

    early = step % 4 < 2
    if early:
        link()
    start = "tool_call_update" if native else "tool_call"
    emit(**report(start, toolCallId=linked, name="a_b:c_d", status="in_progress",
                  rawInput={"step": step}, _meta={"clear": 1}))
    emit(**report(start, toolCallId=plain, title="Local", status="in_progress"))
    emit(**report(toolCallId=linked, rawOutput={"step": step}, _meta={"clear": None}))
    if not early:
        link()
    emit(**report(toolCallId=plain, rawOutput={"local": step}, status="completed"))
    emit(**report(toolCallId=linked, status=("completed", "failed", "cancelled")[step % 3]))
    if native:
        emit(**report("state_update", state=STOP_STATE, stopReason="end_turn"))
    else:
        emit(id=msg["id"], result={"stopReason": "end_turn"})


def scripted(name):
    notes = []
    for line in sys.stdin:
        msg = json.loads(line)
        if "method" not in msg:
            continue
        if "id" not in msg:
            notes.append(msg)
            continue
        p = msg["params"]
        result = {}
        if msg["method"] == "initialize":
            result = handshake("native" if name == "reports" else "native1")
        elif msg["method"] in ("session/new", "session/resume", "session/load"):
            result = {"sessionId": p.get("sessionId", p.get("_meta", {}).get("sid", "s"))}
            for server in p["mcpServers"]:
                if server["type"] != "acp":
                    continue
                for index, params in enumerate(({}, {"cursor": "next"})):
                    # Reverse and forward outer IDs intentionally coincide.
                    req = reverse("tools/list", str(index), serverId=server["serverId"], params=params)
                    emit(**{**req, "id": msg["id"]})
                    reply = json.loads(sys.stdin.readline())
                    while reply.get("method") == "mcp/message":
                        notes.append(reply)
                        reply = json.loads(sys.stdin.readline())
                    assert reply["id"] == msg["id"]
            if p.get("_meta", {}).get("fail"):
                emit(id=msg["id"], error={"code": -32002, "message": "missing"})
                continue
        elif msg["method"] == "_notes":
            result = {"notes": notes}
        elif msg["method"] == "_drain":
            assert not sys.stdin.readline()
            emit(**report(toolCallId="x", title="Flushed"))
            emit(**report(toolCallId="x", status="completed"))
            return
        elif msg["method"] == "_reports":
            for frame in p["frames"]:
                if name == "reports1" and frame["method"] == "session/request_permission":
                    params = frame["params"]
                    params["toolCall"] = params.pop("subject")["toolCall"]
                emit(**frame)
        elif msg["method"] == "session/prompt":
            text = p["prompt"][0].get("text", "")
            if text.startswith("reuse:"):
                reused_calls(name == "reports", msg, int(text.split(":")[1]))
                continue
            if text.startswith("counts:"):
                usage = json.loads(text.split(":", 1)[1])
                if name == "reports1":
                    emit(id=msg["id"], result={"stopReason": "end_turn", "usage": usage})
                    continue
                emit(id=msg["id"], result={"messageId": "u"})
                emit(**report("user_message", messageId="u", content=p["prompt"]))
                emit(**report("state_update", state=STOP_STATE, stopReason="end_turn", usage=usage))
                continue
            if name == "reports":
                emit(id=msg["id"], result={"messageId": "u"})
                emit(**report("user_message", messageId="u", content=p["prompt"]))
                emit(**report("state_update", state="running"))
            emit(**report("agent_message_chunk", content={"type": "text", "text": "answer"}))
            if name == "reports1" and p["prompt"][0]["text"] == "completion":
                for _ in range(2):
                    emit(**report("usage_update", _meta={"details": {"turnUsage": COUNTS}}))
                emit(id=msg["id"], result={"stopReason": "end_turn", "usage": {**COUNTS, "totalTokens": 20}})
                continue
            for used in (60, 60, 70):
                emit(**report("usage_update", used=used, size=100,
                              _meta={"details": {"turnUsage": COUNTS}}))
            if name == "reports":
                emit(**report("state_update", state=STOP_STATE, stopReason="end_turn", usage={"inputTokens": 8}))
                continue
            result = {"stopReason": "end_turn"}
        emit(id=msg["id"], result=result)


def hook_peer(native):
    if "APP_HOME" not in os.environ:
        init = json.loads(sys.stdin.readline())
        result = handshake("http2" if native else "legacy")
        result["_meta"] = {"unmounted": True}
        emit(id=init["id"], result=result)
        for _ in sys.stdin:
            pass
        return
    home = pathlib.Path(os.environ["APP_HOME"])
    assert sys.argv[-1] == "--extra"
    events = json.loads((home / "hooks.json").read_text())["roger-acpx"]

    def hook(event, **payload):
        handler = events[event][0]
        command = handler.get("hooks", [handler])[0]["command"]
        args = shlex.split(command)
        assert args[1:4] == ["acpx", "hook", "--endpoint"]
        data = {"event": event, "conversationId": "s", **payload}
        return json.loads(subprocess.check_output(args, input=json.dumps(data).encode(), timeout=5))

    conflict = "--conflict" in sys.argv
    own_id = "--own-id" in sys.argv or conflict
    alias = "--alias" in sys.argv or own_id
    hook_session = "other" if conflict else "s"
    hook_id = "item" if own_id and "--report-first" in sys.argv else "part1"

    def before_call(name, arguments):
        if alias:
            assert hook("PreToolUse", conversationId=hook_session, hookEventName="pre_tool_use", hook_event_name="PreToolUse",
                        toolUseId=hook_id, toolName="wrapper", toolInput={"name": name, "input": arguments}) == {}
        else:
            assert hook("PreToolUse", toolCall={"id": "call", "name": name, "args": arguments}) == {}

    for line in sys.stdin:
        msg = json.loads(line)
        op, p = msg["method"], msg["params"]
        if op == "initialize":
            result = handshake("http2" if native else "legacy")
            if native:
                result["capabilities"]["session"]["systemPrompt"] = {}
        elif op == "session/new":
            assert ("systemPrompt" in p) == native
            server, = p["mcpServers"]
            child = {"conversationId": "kid", "rootConversationId": "s"}
            assert hook("Start", agentName="helper", **child) == {}
            context = hook("Start")
            assert hook("Start") == {}
            result = {"sessionId": "s", "_meta": {"context": context, "overlay": str(home)}}
        elif op == "session/prompt":
            if alias:
                for kind, counts in [("response_completed", {"inputTokens": 0, "outputTokens": 0}),
                                     ("turn_completed", {**COUNTS, "cacheCreationTokens": 1, "reasoningTokens": 2})]:
                    emit(method="_event", params={"sessionId": "s", "update": {"sessionUpdate": kind, "usage": counts}})
            if native:
                emit(id=msg["id"], result={"messageId": "m"})
            emit(**report("agent_message_chunk", content={"type": "text", "text": "begin"}, messageId="a"))
            assert hook("Stop", terminationReason="cancelled", **child) == {}
            assert hook("Begin") == {}
            assert hook("Finish", summary="short", estimatedTokenCount=12) == {}
            assert hook("Notify", message="ready") == {}
            assert hook("Stop") == {}
            canonical = ("item" if native or own_id else "part1\npart2") if alias else "call"
            call = report("tool_call_update" if native else "tool_call", toolCallId=canonical,
                          _meta={"ns": {"providerToolCallId": "part1"}} if canonical == "item" else {},
                          name="a_b:demo", title="a_b:demo", kind="read", status="completed")
            if "--report-first" in sys.argv:
                emit(**call)
            call_meta = {"callId": "part1", "taskId": "item"} if own_id else None
            answer, _ = http_tools(server, not own_id, before_call, call_meta)
            assert answer == "worked"
            assert hook("PostToolUse", conversationId=hook_session, toolCallId=hook_id if alias else "call") == {}
            if "--report-first" not in sys.argv:
                emit(**call)
            if not alias:
                assert hook("Stop", usage=COUNTS) == {}
            assert hook("Notify", message="done") == {}
            if native:
                emit(**report("state_update", state=STOP_STATE, stopReason="end_turn"))
                continue
            result = {"stopReason": "end_turn"}
        else:
            result = {}
        emit(id=msg["id"], result=result)


def ingress_peer(native_status):
    cancelled = []
    resumes = []
    for line in sys.stdin:
        msg = json.loads(line)
        method, p = msg["method"], msg.get("params", {})
        if method == "initialize":
            result = handshake("native")
            caps = result["capabilities"]["session"]
            caps.update(fork={}, title={}, delete={})
            offer = p["capabilities"]
            assert offer["_meta"]["roger.elicitation"] == ("text" if native_status else "forward"), offer
            assert ("form" in offer.get("elicitation", {})) == (not native_status), offer
            assert "roger.toolPolicy" not in offer["_meta"], offer
            if native_status:
                caps["status"] = {}
            else:
                caps.update(archive={}, systemPrompt={}, additionalDirectories={})
        elif method == "session/new" and p["cwd"] == "/delayed":
            # Keep another opening pending through resume and fork.
            delayed = msg["id"]
            emit(method="session/update", params={"sessionId": "delayed", "update": {
                "sessionUpdate": "state_update", "state": "running"}})
            continue
        elif method == "session/new":
            result = {"sessionId": "fresh"}
            emit(id="permission", method="session/request_permission", params={
                "sessionId": "fresh", "toolCall": {"toolCallId": "one", "name": "write"},
                "options": [{"optionId": "yes", "kind": "allow_once", "name": "Yes"},
                            {"optionId": "no", "kind": "reject_once", "name": "No"}]})
            assert json.loads(sys.stdin.readline())["result"]["outcome"]["optionId"] == ("yes" if native_status else "no")
            emit(method="session/update", params={"sessionId": "orphan", "update": {
                "sessionUpdate": "state_update", "state": "running"}})
        elif method == "session/list":
            if p.get("cursor") == "bad":
                emit(id=msg["id"], error={"code": -32603, "message": "Internal error",
                                          "data": {"details": "invalid cursor: bad"}})
                continue
            result = p.get("_meta", {}).get("page", {"sessions": []})
        elif method == "session/cancel":
            cancelled.append(msg)
            if "id" in msg:
                emit(id=msg["id"], error={"code": -32601, "message": "Method not found"})
            continue
        elif method == "_cancelled":
            result = {"messages": cancelled}
        elif p.get("_meta", {}).get("reject"):
            emit(id=msg["id"], error={"code": -32603, "message": "declined"})
            continue
        elif method == "session/fork":
            result = {"sessionId": "branch"}
            emit(method="session/update", params={"sessionId": p["sessionId"], "update": {
                "sessionUpdate": "state_update", "state": STOP_STATE}})
        elif method == "session/set_title":
            result = {"title": p["title"].strip()}
        elif method == "session/resume":
            resumes.append(p)
            def update(tag, **fields):
                emit(method="session/update", params={"sessionId": p["sessionId"],
                     "update": {"sessionUpdate": tag, **fields}})
            if "replayFrom" in p:
                update("user_message", messageId="start", content=[{"type": "text", "text": "first"}])
                update("cursor_update", cursorId="cut", capabilities={"fork": {}},
                       anchor={"type": "user_message", "messageId": "start", "position": "after"})
                update("replay_complete")
                update("session_info_update", title="Source")
            update("state_update", state=STOP_STATE)
            result = {}
        elif method == "session/status":
            assert native_status
            result = {"status": "saved"}
        elif method == "_disconnect":
            return
        elif method == "_resumes":
            result = {"items": resumes}
        else:
            result = {}
        if method in ("session/new", "session/resume", "session/fork") and not native_status:
            custom = method == "session/fork"
            assert p["systemPrompt"] == {"mode": "append", "content": [
                {"type": "text", "text": "client" if custom else "target"}]}, p
            assert p["additionalDirectories"] == (["/mine", "/shared", "/extra"] if custom else ["/shared", "/extra"]), p
            assert p["configOptions"] == [
                {"type": "id", "configId": "mode", "value": "manual" if custom else "auto"},
                {"type": "boolean", "configId": "speed", "value": True}], p
        if method == "session/new" and native_status:
            assert "systemPrompt" not in p and not p.get("additionalDirectories"), p
        if method in ("session/new", "session/fork"):
            for state in ("running", STOP_STATE):
                emit(method="session/update", params={"sessionId": result["sessionId"],
                     "update": {"sessionUpdate": "state_update", "state": state}})
        emit(id=msg["id"], result=result)
        if method == "session/fork":
            emit(id=delayed, error={"code": -32603, "message": "declined"})


STOPPED = {"code": -32603, "message": "The session worker stopped."}


def recovering_peer():
    sid = "bound"
    stopped = False
    history = pathlib.Path(os.environ["XDG_STATE_HOME"]) / "history"
    bound = False
    settings = {}
    for line in sys.stdin:
        msg = json.loads(line)
        method, p = msg["method"], msg["params"]
        if method == "initialize":
            result = handshake("native")
        elif method in ("session/new", "session/resume"):
            assert p["cwd"] == "/work" and p["mcpServers"] == []
            if method == "session/new":
                assert not history.exists()
                history.touch()
            else:
                assert p["sessionId"] == sid and "replayFrom" not in p
                if "refuse" in history.read_text().splitlines():
                    emit(id=msg["id"], error={"code": -32002, "message": "No transcript", "data": {"sessionId": sid}})
                    continue
                settings.clear()
                with history.open("a") as f:
                    print("resume", file=f)
                emit(method="session/update", params={"sessionId": sid, "update": {
                    "sessionUpdate": "state_update", "state": STOP_STATE}})
            bound, stopped = True, False
            result = {"configOptions": [MODEL]}
            if method == "session/new":
                result["sessionId"] = sid
        elif method in ("session/set_config_option", "session/set_mode"):
            assert bound and p["sessionId"] == sid
            key, value = p.get("configId", "mode"), p.get("value", p.get("modeId"))
            if value == "refused":
                emit(id=msg["id"], error={"code": -32602, "message": "Bad setting"})
                continue
            settings[key] = value
            result = {}
        elif method == "session/cancel":
            with history.open("a") as f:
                print("cancel", file=f)
            continue
        elif method == "tool_call/cancel":
            assert bound and p["sessionId"] == sid
            result = {}
        elif method == "session/prompt":
            assert bound and p["sessionId"] == sid
            text = p["prompt"][0]["text"]
            with history.open("a") as f:
                print(text, file=f)
            if text == "grant":
                emit(id=msg["id"], result={"messageId": "grant-msg"})
                emit(method="session/update", params={"sessionId": sid, "update": {
                    "sessionUpdate": "tool_call_update", "toolCallId": "live-tool",
                    "status": "in_progress", "capabilities": {"cancel": {}}}})
                emit(method="session/update", params={"sessionId": sid, "update": {
                    "sessionUpdate": "state_update", "state": STOP_STATE,
                    "background": [{"type": "tool_call", "toolCallId": "live-tool"}]}})
                continue
            if text == "finished":
                emit(method="session/update", params={"sessionId": sid, "update": {
                    "sessionUpdate": "state_update", "state": STOP_STATE, "stopReason": "end_turn"}})
                emit(id=msg["id"], result={"messageId": "done"})
                continue
            if text in ("exit", "refuse", "notify"):
                sys.exit(12)
            if text == "accepted":
                emit(id=msg["id"], result={"messageId": "receipt"})
                sys.exit(13)
            if text == "changed":
                emit(id=msg["id"], error={"code": STOPPED["code"], "message": "private new wording",
                                         "data": {"sessionId": sid, "detail": "hidden"}})
                continue
            if text == "stop":
                stopped = True
            if stopped or text == "foreign":
                emit(id=msg["id"], error={**STOPPED, "data": {"sessionId": sid if stopped else "other"}})
                continue
            result = {"messageId": text, "_meta": {"history": history.read_text().splitlines(), "settings": settings}}
            if text == "between":
                emit(id=msg["id"], result=result)
                emit(method="session/update", params={"sessionId": sid, "update": {
                    "sessionUpdate": "state_update", "state": STOP_STATE, "stopReason": "end_turn"}})
                return
        else:
            raise AssertionError(msg)
        emit(id=msg["id"], result=result)


def peer(name):
    if name in ("recover", "exiting"):
        return recovering_peer()
    if name in ("tracked", "declared"):
        return ingress_peer(name == "declared")
    if name in ("hook1", "hook2"):
        return hook_peer(name == "hook2")
    if name in ("reports", "reports1"):
        return scripted(name)
    init = handshake(name)
    for line in sys.stdin:
        msg = json.loads(line)
        method, p = msg["method"], msg["params"]
        if method == "_reports":
            for frame in p["frames"]:
                emit(**frame)
            emit(id=msg["id"], result={})
            continue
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
                    if name == "setup2":
                        result["_meta"]["observedSetup"] = {
                            "mcpTypes": [s["type"] for s in p["mcpServers"]],
                            "hints": p.get("_meta"),
                            "hasPrompt": "systemPrompt" in p,
                        }
                else:
                    assert server["type"] == "acp"
        elif method == "session/prompt":
            if p.get("idempotencyKey") == "limit":
                # A subscription refusal before insertion is not a transient internal error.
                emit(id=msg["id"], error={
                    "code": -32603,
                    "message": "API error 429 [request_id=trace]: Subscription quota exhausted. (rate_limit_error)",
                    "data": {"error": {"kind": "modelError", "retryable": False,
                                       "quota": {"limitKind": "tierLimit", "resetsAtMs": 1797884527000}}}})
                continue
            if p.get("idempotencyKey") in ("coalesced", "parked"):
                # Wait for _release so multiple waiters and cancellations cross in flight.
                seen_cancels = []
                while True:
                    extra = json.loads(sys.stdin.readline())
                    if extra.get("method") == "$/cancel_request":
                        seen_cancels.append(extra["params"]["requestId"])
                        continue
                    assert extra.get("method") == "_release", extra
                    emit(id=extra["id"], result={"cancels": seen_cancels})
                    break
                mid = "u-" + p["idempotencyKey"]
                emit(method="session/update", params={"sessionId": "s", "update": {
                    "sessionUpdate": "state_update", "state": STOP_STATE, "stopReason": "end_turn"}})
                emit(id=msg["id"], result={"messageId": mid})
                continue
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
    def start(self, name, version, synthesize=True, stderr=None):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        config = pathlib.Path(tmp.name) / "targets.json"
        config.write_text(json.dumps({"targets": [{
            "id": name, "harness_label": name, "transport": "local", "acp_version": 1 if name == "reports1" else version,
            "command": [sys.executable, "-I", __file__, "--peer", name],
            **({"worker_stopped": STOPPED} if name == "recover" else {}),
            **({"tool_policy": {"deny": ["write"]}, "elicitation": "forward",
                "system_prompt_append": "target", "additional_directories": ["/shared", "/extra"],
                "default_config": {"mode": "auto", "speed": True}}
               if name in ("tracked", "declared") else {})}]}))
        # Exercise permission hydration on the relay. Catalog opens now answer
        # locally, so there is no client-facing permission payload to inspect.
        if name in ("reports", "reports1"):
            route = ["agent", "--target", name]
            if name == "reports1" and synthesize:
                route.append("--synthesize")
        else:
            route = ["agent", "--target", name] if version == 1 else ["open", f"acpx/{name}/m"]
        child = subprocess.Popen([ROGER, "acpx", *route, "--config", config],
                                 stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, stderr=stderr,
                                 env={**os.environ, "XDG_STATE_HOME": tmp.name})
        self.addCleanup(child.stdout.close)
        self.addCleanup(child.wait, 5)
        self.addCleanup(child.kill)
        self.addCleanup(child.stdin.close)
        self.pipe = child
        params = {"info": INFO, "capabilities": FORM} if version == 2 else {
            "clientInfo": INFO, "clientCapabilities": FORM}
        if name == "declared":
            params["capabilities"] = {**FORM, "_meta": {
                "roger.elicitation": "text", "roger.toolPolicy": {"deny": []}}}
        self.send(id="init", method="initialize", params={"protocolVersion": version, **params})
        return self.recv()

    def send(self, **msg):
        print(json.dumps({"jsonrpc": "2.0", **msg}), file=self.pipe.stdin, flush=True)

    def recv(self):
        return json.loads(self.pipe.stdout.readline())

    def setup_session(self, servers, method="session/new", sid="s", fail=False, listed=TOOL, progress=False):
        params = {"cwd": "/tmp", "mcpServers": servers, "_meta": {"sid": sid, "fail": fail}}
        if method != "session/new":
            params["sessionId"] = sid
        self.send(id=7, method=method, params=params)
        while True:
            msg = self.recv()
            if msg.get("method") == "session/update":
                continue
            if msg.get("method") != "mcp/message":
                self.assertEqual("error" in msg, fail, msg)
                return
            p = msg["params"]
            page = p["params"].get("cursor")
            tool = listed if page else "first"
            result = {"tools": [{"name": tool, "inputSchema": {"type": "object"}}]}
            if not page:
                result["nextCursor"] = "next"
                if progress:
                    for server in ("wrong", p["serverId"]):
                        self.send(method="mcp/message", params={"method": "notifications/progress",
                                  "serverId": server, "requestId": p["requestId"], "params": {"progress": 1}})
            self.send(id=msg["id"], result={"result": result})

    def reports(self, *frames):
        self.send(id=8, method="_reports", params={"frames": frames})
        out = []
        while True:
            msg = self.recv()
            if not msg.get("method"):
                self.assertEqual(msg["id"], 8)
                return out
            p = msg["params"]
            if msg["method"] == "session/request_permission":
                self.assertEqual(p["options"][0]["optionId"], "once")
                out.append(p["subject"]["toolCall"])
                self.send(id=msg["id"], result={"outcome": {"outcome": "cancelled"}})
            elif msg["method"] == "mcp/message":
                self.send(id=msg["id"], result={"result": {"content": []}})
            else:
                out.append(p["update"])

    def test_patch_stream(self):
        for name in ("reports", "reports1"):
            with self.subTest(name=name):
                self.start(name, 2)
                self.setup_session([SERVER])
                self.setup_session([], sid="other")
                key = {"toolCallId": "t"}
                item = {"type": "content", "content": {"type": "text", "text": "line"}}
                frames = self.reports(
                    report("tool_call", **key, title="Check", name="mcp_a_b_c_d", rawInput={"x": 1},
                           locations=[{"path": "/old"}], kind="read", capabilities={"cancel": {}},
                           _meta={CLAIM: {"fake": True}, "keep": 1, "gone": 2}),
                    report(**key, sid="other", title="Other"),
                    report(**key, status="in_progress", locations=[], rawOutput=3, _meta={"gone": None}),
                    report("tool_call_content_chunk", **key, content=item, _meta={"chunk": True}),
                    report(**key, status="completed"),
                    ask({**key, "title": "Explicit", "kind": None}),
                    report(**key, name=None, rawInput=None, capabilities=None, content=[]),
                    report(**key), report(**key, sid="other"))
                first, other, patch, chunk, snapshot, permission, _, cleared, last = frames
                self.assertEqual(first["_meta"][CLAIM], ATTR)
                self.assertEqual(patch["name"], "mcp_a_b_c_d")
                self.assertEqual(patch["locations"], [])
                self.assertEqual(chunk["content"], item)
                self.assertEqual(snapshot["content"], [item])
                self.assertEqual(snapshot["_meta"], {"keep": 1, CLAIM: ATTR})
                self.assertEqual(permission, {**{k: v for k, v in snapshot.items() if k != "sessionUpdate"},
                                              "title": "Explicit", "kind": None})
                for field in ("name", "rawInput", "capabilities"):
                    self.assertIsNone(cleared.get(field))
                self.assertEqual(cleared["content"], [])
                self.assertNotIn(CLAIM, cleared["_meta"])
                self.assertEqual(last, other)
                permission, = self.reports(ask(key))
                self.assertIsNone(permission.get("name"))
                self.assertIsNone(permission.get("rawInput"))

    def test_reused_call_ids_across_completed_work(self):
        for name in ("reports", "reports1"):
            with self.subTest(name=name):
                self.start(name, 2)
                self.setup_session([SERVER])
                for step in range(12):
                    self.send(id=9, method="session/prompt", params={"sessionId": "s",
                              "prompt": [{"type": "text", "text": f"reuse:{step}"}]})
                    calls = {"call-1": [], "call-2": []}
                    while True:
                        msg = self.recv()
                        if msg.get("method") == "mcp/message":
                            self.assertEqual(msg["params"]["requestId"], f"inner:{step}")
                            self.send(id=msg["id"], result={"result": {"content": []}})
                        elif msg.get("id") == 9:
                            self.assertIn("messageId", msg["result"])
                        else:
                            u = msg["params"]["update"]
                            if u.get("state") == STOP_STATE:
                                break
                            if u.get("toolCallId"):
                                calls[u["toolCallId"]].append(u)
                    linked = calls["call-1" if step % 2 == 0 else "call-2"]
                    plain = calls["call-2" if step % 2 == 0 else "call-1"]
                    self.assertEqual(len(plain), 2, (step, plain))
                    self.assertNotIn("rawOutput", plain[0])
                    for event in plain:
                        self.assertNotIn("rawInput", event)
                        self.assertNotIn(CLAIM, event.get("_meta", {}))
                    self.assertEqual(plain[-1]["rawOutput"], {"local": step})
                    early = step % 4 < 2
                    self.assertEqual(len(linked), 3 if early else 4, (step, linked))
                    self.assertNotIn("rawOutput", linked[0])
                    self.assertIsNone(linked[1]["_meta"]["clear"])
                    self.assertNotIn("clear", linked[-1]["_meta"])
                    for index, event in enumerate(linked):
                        expected = {**ATTR, "requestId": f"inner:{step}"} if early or index >= 2 else ATTR
                        self.assertEqual(event["_meta"][CLAIM], expected)
                        self.assertEqual(event["rawInput"], {"step": step})
                        if index:
                            self.assertEqual(event["rawOutput"], {"step": step})

    def test_attribution_and_links(self):
        self.start("reports", 2)
        self.setup_session([SERVER, HTTP])
        def link(call):
            return reverse("tools/call", call, sessionId="s", toolCallId=call, params={"name": TOOL})
        a, b, late, via_meta, server, bare, conflict, unknown = self.reports(
            link("a"), report(toolCallId="a", title="a_b: c_d"),
            report(toolCallId="b", name="mcp__a_b__c_d"), link("b"),
            report(toolCallId="c", _meta={"ns": {"toolName": "a_b/c_d"}}),
            ask({"toolCallId": "approve", "rawInput": {"serverName": "a_b"}}, is_mcp_tool_approval=True),
            report(toolCallId="d", name=TOOL, _meta={CLAIM: ATTR}),
            report(toolCallId="e", name="a_b:c_d", title="a_b:first"),
            report(toolCallId="f", title="existing:c_d", _meta={CLAIM: ATTR}))
        self.assertEqual(a["_meta"][CLAIM], {**ATTR, "requestId": "inner:a"})
        self.assertEqual(b["_meta"][CLAIM], ATTR)
        self.assertEqual(late["toolCallId"], "b")
        self.assertEqual(late["_meta"][CLAIM], {**ATTR, "requestId": "inner:b"})
        self.assertEqual(via_meta["_meta"][CLAIM], ATTR)
        self.assertEqual(server["_meta"][CLAIM], {"scope": "server", "serverName": "a_b", "serverId": "one"})
        for unmatched in (bare, conflict, unknown):
            self.assertNotIn(CLAIM, unmatched.get("_meta", {}))

    def test_structured_wrapper(self):
        server = SERVER["name"]
        args = {"ServerName": server, "ToolName": "codemode",
                "Arguments": {"code": "return await tools.read({path:'marker'});"}}
        call = {"toolCallId": "wrapped", "name": "call_mcp_tool", "title": "MCP Tool codemode",
                "rawInput": args}
        scope = {"serverId": SERVER["serverId"], "serverName": server, "scope": "server"}
        expected = {**scope, "scope": "tool", "toolName": "codemode"}
        for name in ("reports", "reports1"):
            self.start(name, 2)
            self.setup_session([SERVER], listed="codemode")
            start, patch, permission = self.reports(
                report("tool_call", **call, status="in_progress"),
                report(**call, status="pending"), ask(call))
            for event in (start, patch, permission):
                with self.subTest(name=name, event=event.get("sessionUpdate", "permission")):
                    self.assertEqual(event.get("_meta", {}).get(CLAIM), expected)
                    self.assertEqual(event["rawInput"], args)
            server_only, = self.reports(ask({"toolCallId": "approval", "rawInput": {"ServerName": server}},
                                            is_mcp_tool_approval=True))
            with self.subTest(name=name, event="server"):
                self.assertEqual(server_only.get("_meta", {}).get(CLAIM), scope)
            for i, change in enumerate((
                {"rawInput": {**args, "ToolName": "not_listed"}},
                {"rawInput": {**args, "serverName": "other"}},
                {"rawInput": {**args, "toolName": "first"}},
                {"name": "write_file"},
            )):
                bad = {**call, **change, "toolCallId": str(i)}
                update, permission = self.reports(report(**bad), ask(bad, is_mcp_tool_approval=True))
                for event in (update, permission):
                    self.assertNotIn(CLAIM, event.get("_meta", {}), event)

    def test_permission_after_replacement(self):
        for name in ("reports", "reports1"):
            with self.subTest(name=name):
                self.start(name, 2)
                self.setup_session([SERVER])
                self.reports(report(toolCallId="r", name="a_b:c_d", rawInput={"old": True}))
                self.setup_session([], "session/resume")
                fresh, = self.reports(ask({"toolCallId": "r"}))
                self.assertEqual(fresh, {"toolCallId": "r"})

    def test_registration_lifetime(self):
        self.start("reports", 2)
        self.setup_session([SERVER])
        self.setup_session([{**SERVER, "name": "bad"}], "session/resume", fail=True)
        old, failed = self.reports(report(toolCallId="a", name="a_b:first"),
                                   report(toolCallId="b", name="bad:c_d"))
        self.assertEqual(old["_meta"][CLAIM]["toolName"], "first")
        self.assertNotIn(CLAIM, failed.get("_meta", {}))
        self.setup_session([], "session/resume")
        stale, replaced = self.reports(report(toolCallId="a"), report(toolCallId="b", name="a_b:c_d"))
        self.assertNotIn("name", stale)
        self.assertNotIn(CLAIM, replaced.get("_meta", {}))

    def test_final_drain(self):
        self.start("reports", 2)
        self.setup_session([])
        self.send(id=11, method="_drain", params={})
        self.pipe.stdin.close()
        self.assertEqual(self.recv()["params"]["update"]["title"], "Flushed")
        self.assertEqual(self.recv()["params"]["update"]["title"], "Flushed")

    def test_scope_invalidation(self):
        self.start("reports", 2)
        self.setup_session([SERVER], progress=True)
        # notifications/tools/list_changed is dropped before reaching the donor or resetting
        # Roger's attribution inventory, so both sides stay pinned to the initial listing.
        self.send(method="mcp/message", params={"method": "notifications/tools/list_changed",
                                               "serverId": "one", "requestId": "refresh", "params": {}})
        self.send(method="mcp/message", params={"method": "notifications/progress",
                                               "serverId": "one", "requestId": "r1", "params": {"progress": 1}})
        self.send(id=9, method="_notes", params={})
        seen = self.recv()["result"]["notes"]
        # Only the live progress for this server reached the peer.
        self.assertEqual([(n["params"]["serverId"], n["params"]["requestId"]) for n in seen],
                         [("one", "inner:0")])
        pinned, = self.reports(report(toolCallId="a", title="a_b:c_d"))
        self.assertEqual(pinned["_meta"][CLAIM], ATTR)
        self.setup_session([SERVER], "session/resume")
        one, two, three = self.reports(
            ask({"toolCallId": "one", "rawInput": {"serverName": "a_b", "toolName": TOOL}},
                is_mcp_tool_approval=True),
            report(toolCallId="two", name="mcp_a_b_c_d", _meta={"ns": {"serverId": "wrong"}}),
            report(toolCallId="three", name="a_b/c_d", _meta={"ns": {"toolName": "a_b/missing"}}))
        self.assertEqual(one["_meta"][CLAIM], ATTR)
        for item in (two, three):
            self.assertNotIn(CLAIM, item.get("_meta", {}))
        self.send(id=10, method="session/close", params={"sessionId": "s"})
        self.assertEqual(self.recv()["id"], 10)
        closed, = self.reports(ask({"toolCallId": "two"}))
        self.assertEqual(closed, {"toolCallId": "two"})

    def test_scope_invalidation_synthesized(self):
        # The same drop guards the v1 synthesized path (HTTP MCP polyfill), where the
        # client notification would otherwise be adapted and forwarded to the donor.
        self.start("reports1", 1)
        self.setup_session([SERVER], progress=True)
        self.send(method="mcp/message", params={"method": "notifications/tools/list_changed",
                                               "serverId": "one", "requestId": "refresh", "params": {}})
        self.send(method="mcp/message", params={"method": "notifications/progress",
                                               "serverId": "one", "requestId": "r1", "params": {"progress": 1}})
        self.send(id=9, method="_notes", params={})
        seen = self.recv()["result"]["notes"]
        self.assertEqual([(n["params"]["serverId"], n["params"]["requestId"]) for n in seen],
                         [("one", "inner:0")])

    def test_counts_only_and_context(self):
        self.start("reports", 2)
        self.setup_session([])
        cost = {"amount": 0.5, "currency": "credits"}
        data = {"details": {"usage": {"size": 100, "used": 50, "cost": cost}}}
        frames = self.reports(report("user_message", messageId="work", content=[]),
                              report("usage_update", used=60, _meta=data),
                              report("usage_update", size=0, cost=None),
                              report("usage_update", _meta={"scope": {"turnUsage": COUNTS}}),
                              report("usage_update", _meta={"scope": {"turnUsage": COUNTS}}),
                              report("state_update", state=STOP_STATE, messageId="work"),
                              report("state_update", state=STOP_STATE, messageId="work", usage=COUNTS))
        _, usage, reset, raw, work, terminal, repeated = frames
        self.assertNotIn("roger/workUsage", raw["_meta"])
        self.assertEqual((usage["used"], usage["size"], usage["cost"]), (60, 100, cost))
        self.assertEqual(reset, {"sessionUpdate": "usage_update", "cost": None})
        self.assertNotIn("used", work)
        self.assertEqual(work["_meta"]["roger/workUsage"], {"messageId": "work", "usage": COUNTS})
        self.assertNotIn("usage", terminal)
        self.assertNotIn("usage", repeated)
        # Native completion supersedes earlier count snapshots.
        native = self.reports(report("user_message", messageId="next", content=[]),
                              report("usage_update", _meta={"detail": {"turnUsage": COUNTS}}),
                              report("state_update", state=STOP_STATE, messageId="next",
                                     usage={**COUNTS, "totalTokens": 20}))
        self.assertFalse(any("roger/workUsage" in u.get("_meta", {}) for u in native))
        self.assertEqual(native[-1]["usage"]["totalTokens"], 20)

    def test_usage(self):
        for name in ("reports", "reports1"):
            with self.subTest(name=name):
                self.start(name, 2)
                self.setup_session([])
                self.send(id=9, method="session/prompt",
                          params={"sessionId": "s", "prompt": [{"type": "text", "text": "go"}]})
                usage = []
                while True:
                    msg = self.recv()
                    if msg.get("id") == 9:
                        receipt = msg["result"]["messageId"]
                        continue
                    u = msg["params"]["update"]
                    if u["sessionUpdate"] == "usage_update":
                        usage.append(u)
                    if u.get("state") == STOP_STATE:
                        break
                self.assertEqual([v["used"] for v in usage], [60, 70])
                self.assertEqual(u["usage"], {**COUNTS, "inputTokens": 8 if name == "reports" else 7})
                self.setup_session([], "session/resume")
                more = self.reports(report("user_message", messageId=receipt, content=[]),
                                    report("state_update", state=STOP_STATE, usage=COUNTS))
                self.assertNotIn("usage", more[-1])

    def test_cached_tokens_are_counted_apart_from_input(self):
        # Some agents put cached tokens inside inputTokens, others beside them. Clients see one meaning:
        # apart, with a total that is the sum of the parts. Counts as real agents sent them, except the last.
        def counts(*values):
            keys = ("inputTokens", "outputTokens", "cachedReadTokens", "cachedWriteTokens", "thoughtTokens", "totalTokens")
            return {k: v for k, v in zip(keys, values) if v is not None}

        cases = (
            (counts(43132, 66, 42880, None, 46, 43198), 252),
            (counts(160, 30, 23, 5, 6, 190), 132),
            (counts(2, 137, 13852, 13884, None, 27875), 2),
            (counts(12342, 1959, 86340, 0, 1351, 100641), 12342),
            (counts(9, 5, 4, None, 3, 17), 5),  # thoughts beside the output
        )
        for name, version in (("reports", 2), ("reports1", 2), ("reports1", 1)):
            for sent, separate in cases:
                with self.subTest(name=name, version=version, sent=sent):
                    self.start(name, version, synthesize=version == 2)
                    self.setup_session([])
                    self.send(id=9, method="session/prompt", params={
                        "sessionId": "s", "prompt": [{"type": "text", "text": "counts:" + json.dumps(sent)}]})
                    while True:
                        msg = self.recv()
                        done = msg.get("result", {}) if version == 1 else msg.get("params", {}).get("update", {})
                        if "stopReason" in done:
                            break
                    self.assertEqual(done["usage"], {**sent, "inputTokens": separate})
                    if name == "reports1" and version == 2:
                        self.assertEqual(done["_meta"]["roger/v1Usage"], sent)

    def test_synthesized_completion_usage_is_charged_once(self):
        self.start("reports1", 2)
        self.setup_session([])
        params = {"sessionId": "s", "idempotencyKey": "completion",
                  "prompt": [{"type": "text", "text": "completion"}]}
        self.send(id=9, method="session/prompt", params=params)
        receipt = None
        updates = []
        while True:
            msg = self.recv()
            if msg.get("id") == 9:
                receipt = msg["result"]["messageId"]
                continue
            update = msg["params"]["update"]
            updates.append(update)
            if update.get("state") == STOP_STATE:
                break
        self.assertTrue(receipt)
        self.assertEqual([u["usage"] for u in updates if "usage" in u], [{**COUNTS, "totalTokens": 20}])
        self.assertFalse(any("roger/workUsage" in u.get("_meta", {}) for u in updates))
        self.assertEqual(updates[-1]["_meta"]["roger/v1Usage"]["totalTokens"], 20)
        self.send(id=10, method="session/prompt", params=params)
        self.assertEqual(self.recv()["result"], {"messageId": receipt})
        repeated, = self.reports(report("state_update", state=STOP_STATE, messageId=receipt, usage=COUNTS))
        self.assertNotIn("usage", repeated)

    def test_live_hooks(self):
        flags = (False, True)
        cases = itertools.product(("open", "agent"), flags, flags, ("direct", "alias", "own-id"))
        for route, native, first, mode in itertools.chain(cases, [("open", True, True, "conflict")]):
            with self.subTest(route=route, native=native, report_first=first, mode=mode), tempfile.TemporaryDirectory() as tmp:
                alias = mode != "direct"
                own_id = mode in ("own-id", "conflict")
                canonical = ("item" if native or own_id else "part1\npart2") if alias else "call"
                base = pathlib.Path(tmp) / "base"
                base.mkdir()
                events = {"Start": "session_start", "Stop": "work_complete", "Notify": "notice",
                          "Begin": "compaction_begin", "Finish": "compaction_finish",
                          "PreToolUse": "tool_before", "PostToolUse": "tool_after"}
                hooks = {"transport": "command", "format": "named_event_groups", "reply_style": "inject_system_steps",
                         "extra_args": ["--extra"], "events": [{"wire_event": k, "kind": v} for k, v in events.items()],
                         "overlay": {"env_key": "APP_HOME", "base_dir": str(base), "config_rel_path": "hooks.json", "preserve_subdirs": []}}
                target = {"id": "local", "harness_label": "fixture", "transport": "local", "acp_version": 2 if native else 1,
                          "command": [sys.executable, "-I", __file__, "--peer", "hook2" if native else "hook1"],
                          "hooks": hooks, "subagents": True}
                if first:
                    target["command"].append("--report-first")
                if alias:
                    target["command"].append("--" + mode)
                config = pathlib.Path(tmp) / "targets.json"
                config.write_text(json.dumps({"targets": [target]}))
                args = ["local/m"] if route == "open" else ["--target", "local"]
                if route == "agent" and not native:
                    args.append("--synthesize")
                with subprocess.Popen([ROGER, "acpx", route, "--config", config, *args],
                                      stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
                                      env={**os.environ, "XDG_RUNTIME_DIR": tmp, "XDG_STATE_HOME": tmp}) as child:
                    self.pipe = child
                    self.send(id=1, method="initialize", params={"protocolVersion": 2, "info": INFO, "capabilities": FORM})
                    init = self.recv()
                    self.assertNotIn("error", init)
                    self.assertFalse(init["result"].get("_meta", {}).get("unmounted"), "hook overlay not mounted")
                    self.assertEqual(init["result"]["protocolVersion"], 2)
                    self.send(id=2, method="session/new", params={"cwd": tmp, "mcpServers": [SERVER],
                              "systemPrompt": {"mode": "append", "content": [{"type": "text", "text": "parent"}]}})
                    updates = []
                    while (msg := self.recv()).get("method") == "session/update":
                        updates.append(msg["params"]["update"])
                    meta = msg["result"]["_meta"]
                    self.assertEqual(meta["context"], {} if native else {"injectSteps": [{"systemMessage": {"systemMessage": "parent"}}]})
                    self.assertTrue(pathlib.Path(meta["overlay"]).is_dir())
                    self.send(id=3, method="session/prompt", params={"sessionId": "s", "prompt": [{"type": "text", "text": "test"}]})
                    linked = None
                    while True:
                        msg = self.recv()
                        if msg.get("id") == 3 and not msg.get("method"):
                            self.assertIn("messageId", msg["result"])
                            continue
                        p = msg["params"]
                        if msg["method"] == "mcp/message":
                            result = {"resultType": "complete", "_meta": {"io.modelcontextprotocol/serverInfo": INFO}}
                            if p["method"] == "server/discover":
                                result.update(supportedVersions=[VERSION], capabilities={"tools": {}})
                            elif p["method"] == "tools/list":
                                result["tools"] = [{"name": "demo", "inputSchema": {"type": "object"}}]
                            else:
                                envelope = p
                                saw_report = any(u.get("toolCallId") == canonical for u in updates)
                                self.assertEqual(p["params"]["_meta"]["progressToken"], "stage")
                                linked = p["requestId"]
                                self.send(method="mcp/message", params={"serverId": "one", "requestId": linked,
                                          "method": "notifications/progress", "params": {"progressToken": "stage", "progress": 1}})
                                result["content"] = [{"type": "text", "text": "worked"}]
                            self.send(id=msg["id"], result={"result": result})
                            continue
                        self.assertEqual(p["sessionId"], "s")
                        if msg["method"] == "_event":
                            continue
                        self.assertEqual(msg["method"], "session/update")
                        updates.append(p["update"])
                        if p["update"].get("state") == STOP_STATE:
                            break
                    self.assertIsNotNone(linked)
                    self.assertEqual(saw_report, first)
                    expected = "part1" if alias and not first else canonical
                    pair = (envelope.get("sessionId"), envelope.get("toolCallId"))
                    self.assertEqual(pair, (None, None) if mode == "conflict" else ("s", expected))
                    call_meta = envelope["params"]["_meta"]
                    self.assertNotIn("roger/toolCallId", call_meta)
                    if own_id:
                        self.assertEqual((call_meta[PV], call_meta["callId"], call_meta["taskId"]), (VERSION, "part1", "item"))
                    linked_calls = [u["toolCallId"] for u in updates if u.get("_meta", {}).get(CLAIM, {}).get("requestId") == linked]
                    self.assertEqual(linked_calls, [] if mode == "conflict" else [canonical])
                    def by(kind):
                        return [u for u in updates if u["sessionUpdate"] == kind]
                    children = by("subagent_update")
                    self.assertEqual([(u["sessionId"], u["state"]["state"]) for u in children], [("kid", "running"), ("kid", STOP_STATE)])
                    self.assertEqual(children[-1]["state"]["stopReason"], "cancelled")
                    self.assertEqual([u["title"] for u in by("notice")], ["ready", "done"])
                    first, last = by("compaction_update")
                    self.assertEqual(first["compactionId"], last["compactionId"])
                    self.assertEqual([first["status"], last["status"]], ["in_progress", "completed"])
                    usage = by("usage_update")
                    self.assertEqual(usage[0]["used"], 12)
                    self.assertTrue(all(len(u) > 1 for u in usage))
                    expected_usage = {**COUNTS, "cachedWriteTokens": 1, "thoughtTokens": 2} if alias else COUNTS
                    self.assertEqual([u["_meta"]["roger/workUsage"]["usage"] for u in usage if "roger/workUsage" in u.get("_meta", {})], [expected_usage])
                self.assertEqual(child.returncode, 0)
                self.assertFalse(pathlib.Path(meta["overlay"]).exists())
                self.assertFalse(list(base.iterdir()))

    def test_recover_on_the_same_connection(self):
        for failure in ("stop", "exit", "accepted", "refuse", "between", "notify"):
            with self.subTest(failure=failure):
                warnings = tempfile.TemporaryFile(mode="w+")
                self.addCleanup(warnings.close)
                self.start("recover" if failure == "stop" else "exiting", 2, stderr=warnings)
                self.send(id=2, method="session/new", params={"cwd": "/work", "mcpServers": []})
                self.assertEqual(self.recv()["result"]["sessionId"], "bound")

                def prompt(i, text):
                    self.send(id=i, method="session/prompt", params={
                        "sessionId": "bound", "idempotencyKey": text, "prompt": [{"type": "text", "text": text}]})
                    line = self.pipe.stdout.readline()
                    self.assertTrue(line, "Roger closed the client's connection")
                    reply = json.loads(line)
                    self.assertEqual(reply.get("id"), i, reply)
                    return reply

                self.assertEqual(prompt(3, "foreign")["error"]["data"]["sessionId"], "other")
                self.assertEqual(warnings.tell(), 0)
                for i in (11, 12):
                    self.assertEqual(prompt(i, "changed")["error"]["message"], "private new wording")
                warnings.seek(0)
                self.assertEqual(warnings.read(), 'warning: target "recover": worker_stopped message mismatch for code -32603; not resuming\n'
                                 if failure == "stop" else "")
                self.send(id=9, method="session/set_mode", params={"sessionId": "bound", "modeId": "plan"})
                self.assertIn("result", self.recv())
                for value in ("low", "high", "refused"):
                    self.send(id=10, method="session/set_config_option", params={
                        "sessionId": "bound", "configId": "effort", "type": "id", "value": value})
                    self.assertEqual("error" in self.recv(), value == "refused")
                self.send(id=8, method="session/prompt", params={"sessionId": "bound", "idempotencyKey": "finished",
                          "prompt": [{"type": "text", "text": "finished"}]})
                self.assertEqual(self.recv()["params"]["update"]["stopReason"], "end_turn")
                self.assertEqual(self.recv()["result"]["messageId"], "done")
                reply = prompt(4, failure)
                if failure == "stop":
                    self.assertEqual(reply["error"], {**STOPPED, "data": {"sessionId": "bound"}})
                elif failure == "between":
                    self.assertEqual(self.recv()["params"]["update"]["stopReason"], "end_turn")
                    # The peer returns immediately after completion. EOF would be readable too.
                    self.assertFalse(select.select([self.pipe.stdout], [], [], .25)[0], "Unexpected EOF after completion")
                elif failure == "accepted":
                    self.assertEqual(reply["result"]["messageId"], "receipt")
                    line = self.pipe.stdout.readline()
                    self.assertTrue(line, "No terminal error after the receipt")
                    event = json.loads(line)["params"]
                    self.assertEqual(event["sessionId"], "bound")
                    self.assertEqual(event["update"]["state"], STOP_STATE)
                    self.assertEqual(event["update"]["stopReason"], "error")
                else:
                    self.assertIn("error", reply)
                # A transport retry with the old key must not run the failed work.
                if failure == "notify":
                    self.send(method="session/cancel", params={"sessionId": "bound"})
                if failure in ("stop", "exit", "accepted"):
                    self.assertIn("error", prompt(5, failure))
                reply = prompt(6, "continue")
                if failure == "refuse":
                    self.assertEqual(reply["error"]["message"], "No transcript")
                    self.assertTrue(select.select([self.pipe.stdout], [], [], 3)[0], "Client stuck after refused resume")
                    self.assertEqual(self.pipe.stdout.readline(), "")
                    continue
                self.assertIn("result", reply)
                meta = reply["result"]["_meta"]
                self.assertEqual(meta["history"], ["foreign", "changed", "changed", "finished", failure, "resume", "continue"])
                self.assertEqual(meta["settings"], {"mode": "plan", "effort": "high"})
                # Retrying an already-settled key after reconnect returns its receipt without a second insertion.
                self.assertEqual(prompt(77, "finished")["result"]["messageId"], "done")
                # Private reinitialization and resume must keep public session ownership for cancel and live grants.
                self.assertEqual(prompt(78, "grant")["result"]["messageId"], "grant-msg")
                for _ in range(2):
                    self.assertEqual(self.recv()["method"], "session/update")
                self.send(id=79, method="tool_call/cancel", params={"sessionId": "bound", "toolCallId": "live-tool"})
                self.assertEqual(self.recv(), {"jsonrpc": "2.0", "id": 79, "result": {}})
                self.send(method="session/cancel", params={"sessionId": "bound"})
                after = prompt(80, "after")["result"]["_meta"]["history"]
                self.assertEqual(after, ["foreign", "changed", "changed", "finished", failure,
                                         "resume", "continue", "grant", "cancel", "after"])

    def test_native_list_keeps_open_sessions(self):
        for name in ("tracked", "declared"):
            with self.subTest(name=name):
                self.start(name, 2)

                def call(method, **params):
                    self.send(id=method, method=method, params=params)
                    if method == "session/resume":
                        if "replayFrom" in params:
                            for tag in ("user_message", "cursor_update", "replay_complete", "session_info_update"):
                                self.assertEqual(self.recv()["params"]["update"]["sessionUpdate"], tag)
                        self.assertEqual(self.recv()["params"]["update"]["state"], STOP_STATE)
                    if method == "session/fork":
                        self.assertEqual(self.recv()["params"]["sessionId"], params["sessionId"])
                    reply = self.recv()
                    self.assertEqual(reply["id"], method)
                    if method in ("session/new", "session/fork"):
                        for state in ("running", STOP_STATE):
                            note = self.recv()["params"]
                            self.assertEqual(note["sessionId"], reply["result"]["sessionId"])
                            self.assertEqual(note["update"]["state"], state)
                    return reply["result"]

                def listed(**params):
                    return call("session/list", **params)["sessions"]

                extra = {"archived": False} if name == "tracked" else {}
                fresh = {"sessionId": "fresh", "cwd": "/a", **extra}
                resumed = {"sessionId": "old", "cwd": "/b", **extra}
                loaded = {"sessionId": "loaded", "cwd": "", **extra}
                self.assertEqual(call("session/new", cwd="/a", mcpServers=[]), {"sessionId": "fresh"})
                self.assertEqual(listed(), [fresh])
                self.send(id=5, method="session/list")
                self.assertEqual(self.recv()["result"]["sessions"], [fresh])
                self.assertEqual(call("session/list", _meta={"page": {"sessions": None}}), {"sessions": None})
                call("session/resume", sessionId="old", cwd="/b")
                self.assertEqual(listed(cwd="/a"), [fresh])
                self.assertEqual(listed(cwd="/b"), [resumed])
                self.assertEqual(listed(cwd="/other"), [])
                page = {"sessions": [{"sessionId": "z", "cwd": "/z", **extra}, {**fresh, "title": "keep"}],
                        "nextCursor": "next", "_meta": {"kept": True}}
                self.assertEqual(call("session/list", cursor="more", cwd="/b", _meta={"page": page}),
                                 {**page, "sessions": [*page["sessions"], resumed]})
                self.assertEqual(call("session/list", _meta={"page": page}),
                                 {**page, "sessions": [*page["sessions"], resumed]})
                self.send(id=7, method="session/list", params={"cursor": "bad"})
                self.assertEqual(self.recv()["error"]["code"], -32602)
                call("session/load", sessionId="loaded")
                self.assertEqual(listed(cwd=""), [loaded])
                for method, sid in (("session/close", "fresh"), ("session/resume", "failed")):
                    self.send(id=8, method=method, params={"sessionId": sid, "_meta": {"reject": True}})
                    self.assertIn("error", self.recv())
                self.assertCountEqual(listed(), [fresh, resumed, loaded])
                call("session/close", sessionId="fresh")
                call("session/delete", sessionId="old")
                self.assertEqual(listed(), [loaded])
                call("session/delete", sessionId="loaded")
                self.assertEqual(listed(), [])
                if name == "tracked":
                    self.assertEqual(call("session/status", sessionId="fresh"), {"status": "saved"})
                    self.send(id=9, method="session/status", params={"sessionId": "old"})
                    self.assertEqual(self.recv()["error"]["code"], -32002)
                    self.assertEqual(call("session/status", sessionId="z"), {"status": "saved"})

                self.send(id="delayed", method="session/new", params={"cwd": "/delayed", "mcpServers": []})
                call("session/resume", sessionId="source", cwd="/a", replayFrom={"type": "start"})
                source = {"sessionId": "source", "cwd": "/a", "title": "Source", **extra}
                self.assertEqual(listed(), [source])
                overrides = {"systemPrompt": {"mode": "append", "content": [{"type": "text", "text": "client"}]},
                             "additionalDirectories": ["/mine", "/shared"],
                             "configOptions": [{"type": "id", "configId": "mode", "value": "manual"}]}
                branch = call("session/fork", sessionId="source", cwd="/c", cursorId="cut",
                              **(overrides if name == "tracked" else {}))
                self.assertEqual(branch, {"sessionId": "branch"})
                refused = self.recv()
                self.assertEqual(refused["id"], "delayed")
                self.assertIn("error", refused)
                row = {**branch, "cwd": "/c", **extra}
                self.assertEqual(listed(cwd="/c"), [row])
                self.assertEqual(call("session/set_title", **branch, title="  Stored  "), {"title": "Stored"})
                row["title"] = "Stored"
                for op in ("set_title", "archive", "delete"):
                    if op == "archive" and not extra:
                        continue
                    params = {**branch, "_meta": {"reject": True}}
                    if op == "set_title":
                        params["title"] = "wrong"
                    self.send(id=10, method="session/" + op, params=params)
                    self.assertIn("error", self.recv())
                    self.assertEqual(listed(cwd="/c"), [row])
                if name == "tracked":
                    self.assertEqual(call("session/status", **branch), {
                        "status": "open", "state": {"state": STOP_STATE, "background": []}})
                    self.assertEqual(listed(archived="only"), [])
                    for _ in range(2):
                        call("session/archive", **branch)
                        self.assertEqual(listed(), [source])
                        self.assertEqual(call("session/status", **branch), {"status": "saved"})
                    archived = {**row, "archived": True}
                    page = {"sessions": [archived], "nextCursor": "page"}
                    self.assertEqual(call("session/list", archived="only", _meta={"page": page}), page)
                    self.assertCountEqual(listed(archived="include", _meta={"page": page}), [archived, source])
                    for _ in range(2):
                        call("session/unarchive", **branch)
                        self.assertEqual(call("session/status", **branch), {"status": "saved"})
                    call("session/set_title", **branch, title="Inactive")
                    call("session/resume", **branch, cwd="/c")
                    self.assertEqual(listed(cwd="/c"), [{**row, "title": "Inactive"}])
                    call("session/delete", **branch)
                    self.assertEqual(listed(archived="include"), [source])
                    self.send(id=11, method="session/status", params=branch)
                    self.assertEqual(self.recv()["error"]["data"], branch)
                else:
                    # A read after process loss must not reattach the fork. Only work does.
                    self.send(id=12, method="_disconnect", params={})
                    self.assertIn("error", self.recv())
                    self.assertEqual(call("session/status", **branch), {"status": "saved"})
                    self.assertEqual(call("_resumes")["items"], [])
                    call("session/set_config_option", **branch, configId="x", type="id", value="y")
                    self.assertEqual(call("_resumes")["items"], [{**branch, "cwd": "/c", "configOptions": [
                        {"type": "id", "configId": "mode", "value": "auto"},
                        {"type": "boolean", "configId": "speed", "value": True}]}])

    def test_native_cancel_request_acknowledges_without_peer_reply(self):
        self.start("declared", 2)
        params = {"sessionId": "fresh", "_meta": {"why": "stop"}}
        self.send(id="cancel", method="session/cancel", params=params)
        self.assertEqual(self.recv(), {"jsonrpc": "2.0", "id": "cancel", "result": {}})
        self.send(id=2, method="_cancelled", params={})
        self.assertEqual(self.recv()["result"]["messages"],
                         [{"jsonrpc": "2.0", "method": "session/cancel", "params": params}])

    def test_native(self):
        name = "native"
        expected = handshake(name)
        expected["capabilities"]["session"]["status"] = {}
        self.assertEqual(self.start(name, 2)["result"], expected)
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

        # This peer would insert again. A retry only returns the receipt.
        self.send(id="3", method="session/prompt", params={"sessionId": "s", "idempotencyKey": "key",
                  "prompt": [{"type": "text", "text": "local"}]})
        self.assertEqual(self.recv(), {"jsonrpc": "2.0", "id": "3", "result": {"messageId": "u"}})
        # Close + resume must retain committed receipts so a retry does not insert again.
        self.send(id="close-s", method="session/close", params={"sessionId": "s"})
        self.assertEqual(self.recv()["id"], "close-s")
        self.send(id="resume-s", method="session/resume", params={"sessionId": "s", "cwd": "/tmp", "mcpServers": []})
        self.assertEqual(self.recv()["id"], "resume-s")
        self.send(id="retry-after-resume", method="session/prompt", params={
            "sessionId": "s", "idempotencyKey": "key", "prompt": [{"type": "text", "text": "local"}]})
        self.assertEqual(self.recv(), {"jsonrpc": "2.0", "id": "retry-after-resume", "result": {"messageId": "u"}})
        # Malformed frames must be answered locally with id: null without reaching the donor.
        print("{nope", file=self.pipe.stdin, flush=True)
        bad_json = self.recv()
        self.assertIsNone(bad_json["id"])
        self.assertEqual(bad_json["error"]["code"], -32700)
        print('[{"jsonrpc":"2.0","id":1,"method":"session/list"}]', file=self.pipe.stdin, flush=True)
        bad_batch = self.recv()
        self.assertIsNone(bad_batch["id"])
        self.assertEqual(bad_batch["error"]["code"], -32600)
        for method, params, code in [
                ("initialize", {"protocolVersion": 2, "info": INFO, "capabilities": {}}, -32600),
                ("proxy/successor", {"method": "initialize"}, -32600),
                ("session/new", {"cwd": "/tmp", "mcpServers": "bad"}, -32602),
                ("session/resume", {"sessionId": 123, "cwd": "/tmp"}, -32602),
                ("session/set_config_option", {"sessionId": "s", "configId": 123, "value": "m"}, -32602),
                ("session/cancel", {"sessionId": 123}, -32602),
                ("session/prompt", {"sessionId": "s", "idempotencyKey": "", "prompt": []}, -32602),
                ("session/update", {"sessionId": "s"}, -32600)]:
            self.send(id=30, method=method, params=params)
            self.assertEqual(self.recv()["error"]["code"], code, (method, params))

        # A cancelled waiter beside a live one must not cancel the live waiter's submission.
        for rid in (40, 41):
            self.send(id=rid, method="session/prompt", params={
                "sessionId": "s", "idempotencyKey": "coalesced", "prompt": [{"type": "text", "text": "one"}]})
        self.send(method="$/cancel_request", params={"requestId": 40})
        self.send(id="rel-1", method="_release", params={})
        seen_replies = {}
        while len(seen_replies) < 3:
            frame = self.recv()
            if "id" in frame:
                seen_replies[frame["id"]] = frame
        self.assertEqual(seen_replies["rel-1"]["result"]["cancels"], [])
        self.assertEqual(seen_replies[40]["result"]["messageId"], "u-coalesced")
        self.assertEqual(seen_replies[41]["result"]["messageId"], "u-coalesced")

        # A waiter arriving after cancellation of the first waiter must share an already-inserted receipt, not insert twice.
        self.send(id=42, method="session/prompt", params={
            "sessionId": "s", "idempotencyKey": "parked", "prompt": [{"type": "text", "text": "two"}]})
        self.send(method="$/cancel_request", params={"requestId": 42})
        self.send(id=43, method="session/prompt", params={
            "sessionId": "s", "idempotencyKey": "parked", "prompt": [{"type": "text", "text": "two"}]})
        self.send(id="rel-2", method="_release", params={})
        seen_replies = {}
        while len(seen_replies) < 3:
            frame = self.recv()
            if "id" in frame:
                seen_replies[frame["id"]] = frame
        self.assertEqual(seen_replies["rel-2"]["result"]["cancels"], [42])
        self.assertEqual(seen_replies[42]["result"]["messageId"], "u-parked")
        self.assertEqual(seen_replies[43]["result"]["messageId"], "u-parked")

        self.send(id=4, method="session/prompt", params={"sessionId": "s", "idempotencyKey": "limit",
                  "prompt": [{"type": "text", "text": "more"}]})
        refusal = self.recv()
        self.assertEqual(refusal["id"], 4)
        limit = refusal["error"]
        self.assertEqual(limit["code"], -32003)
        self.assertEqual(limit["message"], "native: Subscription quota exhausted. Resets at 2026-12-21T20:22:07Z.")
        self.assertEqual(limit["data"]["resetsAt"], "2026-12-21T20:22:07Z")
        self.assertFalse(limit["data"]["error"]["retryable"])

        def failed(text, code=-32603, **data):
            return report("state_update", state=STOP_STATE, stopReason="error",
                          error=dict(code=code, message=text, data=data))

        body = json.dumps({"error": {"type": "invalid_request_error", "message": "Model is overloaded."}})
        quota = "5-hour third-party usage limit reached. Switch to Gemini models or wait for your limit to reset. Resets in 4h20m37s."
        raw = f"transport error (ResourceExhausted, HTTP 429): {quota}: RESOURCE_EXHAUSTED (code 429): {quota}"
        reports = self.reports(
            failed(body),
            failed(raw),
            failed("Authentication required: Failed to authenticate: OAuth session expired and could not be refreshed", -32000),
            failed("unexpected status 401 Unauthorized: Your authentication token has expired. Please try refreshing it., url: https://invalid.test"),
            failed("Quota exceeded", -32003, poolId="plan", meterId="five_hour", resetsAt="2026-12-23T20:00:00Z"),
            failed("WebSocket closed 1000"),
            failed("Internal error", codexErrorInfo="organizationSpendLimitExceeded"),
            failed("Internal error", errorKind="rate_limit", rateLimit={
                "status": "rejected", "rateLimitType": "seven_day", "resetsAt": 1797884527}),
            failed("429 " + json.dumps({"error": {"type": "rate_limit_error",
                   "message": "This request would exceed your account's rate limit. Please try again later."}})),
            failed("Internal error", codexErrorInfo={"responseStreamDisconnected": {"httpStatusCode": 503}}),
            failed("Internal error", details="Connection lost mid-response"),
            failed("You've hit your session limit · resets 3:45pm"),
            failed("Internal error", sdkErrorCode="USAGE_LIMIT_EXCEEDED"),
            failed("API Error: Server is temporarily limiting requests (not your usage limit)"),
            failed("internal: conn closed"),
            failed("Internal error", errorKind="rate_limit", rateLimit={"status":"allowed_warning"}),
            failed("429: " + json.dumps({"message": "You've reached your 5-hour usage limit. Your quota will reset when the current 5-hour window ends.", "type":"exceeded_current_quota_error"})),
            report("state_update", state=STOP_STATE, stopReason="cancelled", error={"message": raw}),
        )
        self.assertEqual([(u["error"]["code"], u["error"]["message"]) for u in reports[:-1]], [
            (-32603, "native: Model is overloaded."),
            (-32003, "native: " + quota),
            (-32000, "native: Your sign-in expired. Sign in again."),
            (-32000, "native: Your sign-in expired. Sign in again."),
            (-32003, "native: 5-hour usage limit reached. Resets at 2026-12-23T20:00:00Z."),
            (-32603, "native: The connection closed before the response finished."),
            (-32003, "native: Your organization reached its spending limit."),
            (-32003, "native: Weekly usage limit reached. Resets at 2026-12-21T20:22:07Z."),
            (-32603, "native: This request would exceed your account's rate limit. Please try again later."),
            (-32603, "native: The connection closed before the response finished."),
            (-32603, "native: Connection lost mid-response"),
            (-32003, "native: You've hit your session limit · resets 3:45pm"),
            (-32003, "native: Usage limit reached."),
            (-32603, "native: The service is temporarily limiting requests. Try again later."),
            (-32603, "native: The connection closed before the response finished."),
            (-32603, "native: Too many requests. Try again later."),
            (-32003, "native: You've reached your 5-hour usage limit. Your quota will reset when the current 5-hour window ends."),
        ])
        self.assertEqual(reports[4]["error"]["data"]["poolId"], "plan")
        self.assertEqual(reports[-1]["error"]["message"], raw)

        # The peer reports the failure both as a paragraph and as a terminal error.
        notice = ("You’ve hit your usage limit. Upgrade to Pro (https://chatgpt.com/explore/pro), "
                  "visit https://chatgpt.com/settings/usage to purchase more credits or try again at 7:19 PM.")
        echo = report("agent_message_chunk", messageId="a", content={"type": "text", "text": notice + "\n\n"})
        stop = failed(notice, -32003, poolId="credits", meterId="balance")
        normal = report("state_update", state=STOP_STATE, stopReason="end_turn")
        other = report("state_update", sid="child", state=STOP_STATE, stopReason="error", error=stop["params"]["update"]["error"])
        seen = self.reports(echo, stop, echo, normal, echo, other, echo, failed("WebSocket closed 1000"))
        self.assertEqual(len(seen), 7)
        self.assertEqual(seen[0]["error"], {
            "code": -32003, "data": {"poolId":"credits", "meterId":"balance"},
            "message": "native: You’ve hit your usage limit. Try again at 7:19 PM."})
        self.assertEqual([seen[i] for i in (1, 3, 5)], [echo["params"]["update"]] * 3)
        self.assertEqual(seen[2], normal["params"]["update"])
        self.assertEqual(seen[4], seen[0])
        self.assertEqual(seen[6]["error"]["code"], -32603)
        self.assertEqual(self.reports(failed(notice))[0]["error"]["code"], -32003)

        blocked = {"failure": "openai", "message": "Request blocked: The provider declined this request."}
        refused, invalid, reset, timeout, incomplete = self.reports(
            failed("Invalid params", -32602, **blocked),
            failed("Invalid params", -32602, messageDetail="ordinary validation"),
            failed("Connection error.: ECONNRESET: The socket connection was closed unexpectedly."),
            failed("Request timed out.: This operation was aborted (20)"),
            failed("Antigravity stream ended without a finish reason"))
        self.assertEqual(refused["error"], {"code": -32602, "data": blocked,
                         "message": "native: " + blocked["message"]})
        self.assertEqual(invalid["error"]["message"], "Invalid params")
        self.assertEqual(reset["error"]["message"], "native: The connection closed before the response finished.")
        self.assertEqual(timeout["error"]["message"], "native: The model service did not respond in time.")
        self.assertEqual(incomplete["error"]["message"], "native: The response ended before the model finished.")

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
        for name in ("stateless", "modern", "legacy", "anonymous", "unresumable", "http2", "legacy2", "setup2"):
            with self.subTest(name=name):
                version = handshake(name)["protocolVersion"]
                init = self.start(name, version)["result"]
                if version == 2:
                    expected = handshake(name if name == "setup2" else "native")
                    expected["capabilities"]["session"]["mcp"]["acp"] = {}
                    expected["capabilities"]["session"]["status"] = {}
                    self.assertEqual(init, expected)
                else:
                    self.assertIs(init["agentCapabilities"]["mcpCapabilities"].get("acp"), True, init)
                seen = set()
                ops = ("session/new",) if name == "unresumable" else ("session/new", "session/resume")
                for op in ops:
                    tool = {"type": "acp", "name": "tool", "serverId": op, "_meta": {"source": "client"}}
                    params = {"cwd": "/tmp", "mcpServers": [tool, HTTP]}
                    if op == "session/resume":
                        params["sessionId"] = "s"
                    if name == "setup2":
                        params["systemPrompt"] = {"mode": "append", "content": [{"type": "text", "text": op}]}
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
                    if name == "setup2":
                        self.assertEqual(msg["result"]["_meta"]["observedSetup"], {
                            "mcpTypes": ["http", "http"],
                            "hints": {"alpha": {"eagerMcpServers": ["tool", "existing"],
                                                "systemPrompt": {"append": op}}},
                            "hasPrompt": False,
                        })
                    if version == 2:
                        observed, = self.reports(report(toolCallId="r", name="tool:demo"))
                        self.assertEqual(observed["_meta"][CLAIM], {"serverId": op, "serverName": "tool",
                                                                    "scope": "tool", "toolName": "demo"})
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
