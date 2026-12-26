"""python tests/acp_msp.py <roger-binary> — ACPv2 selective stop against synthetic MSP."""
import asyncio
import json
import os
import sys
import tempfile
import time
from pathlib import Path
from uuid import UUID

WORK = os.environ["MSP_WORK"]
READY_STATE = os.environ["ACP_STOP_STATE"]

SESSION = "01a29c19-baf7-7ac3-ba82-5b54507ebf23"
TARGET = "01a29c19-d324-7932-af33-72f76e3b7221"
SIBLING = "01a29c19-c9f1-77e0-a405-8f096b3d0018"
CHILD = "01a29c19-d325-73ae-b8de-62ba847b6c8f"


def peer():
    def emit(**frame):
        print(json.dumps(dict(jsonrpc="2.0", **frame)), flush=True)

    def event(method, **params):
        nonlocal seq
        seq += 1
        pos = dict(id=str(UUID(int=seq, version=4)), sequence=seq)
        source = dict(stream=dict(kind="session", id=SESSION), first=pos, last=pos)
        emit(method=method, params=dict(sessionId=SESSION, viewCursor=f"v15:{SESSION}:{seq}",
                                        sourceRange=source, **params))

    def tool(key, revision, status="inProgress", background=False):
        call = "call_" + key.replace("-", "")
        item = dict(kind="toolCall", itemId=key, callId=call, turnId=request, tool="bash",
                    args=json.dumps(dict(command="sleep 15" if key == TARGET else "sleep 14")),
                    revision=revision, status=status)
        if background:
            item.update(background=True, backgroundInitiator="user")
        if status == "inProgress":
            item["backgroundTarget"] = dict(toolCallId=call, manualReleaseAdmissible=True,
                foregroundWaitActive=revision > 1 and not background, backgroundRequested=background)
        elif status == "cancelled":
            item["failureReason"] = "cancelled by runtime client"
        method = "started" if revision == 1 else "updated" if status == "inProgress" else "completed"
        event("item/" + method, item=item)

    seq = 0
    commands = set()
    expected = iter(["initialize", "initialized", "usage/read", *["account/read"] * 5,
                     *["usage/refresh"] * 5, "session/start", f"{WORK}/start", "task/background",
                     "task/stop", "session/fork", "session/leave"])
    credentials = iter(["accountLogin", "loggedOut", "envKey", "apiKey", "futureLane"])
    refreshes = iter([-32080, -32081, -32082, "empty", "success"])
    pending_refresh = None
    loaded = running = False
    for line in sys.stdin:
        frame = json.loads(line)
        method, p = frame["method"], frame.get("params", {})
        if method == "model/list":
            assert p == {} or (loaded and p in ({"sessionId": SESSION}, {"sessionId": CHILD})), p
            if pending_refresh is not None:
                emit(id=pending_refresh, result=dict(usage=dict(window=dict(usedPercent=7), weekly=dict(usedPercent=23))))
                pending_refresh = None
            model = dict(modelId="test-model", displayLabel="test-model", providerId="meta", profileId=None,
                         isActive=bool(p), isDefault=True, variants=["medium", "high"], defaultReasoningEffort="high")
            emit(id=frame["id"], result=dict(models=[model], providerId="meta", profileId=None, source="fakeCatalog"))
            continue
        if method == "session/read":
            assert p == dict(sessionId=p["sessionId"], excludeItems=True)
            if p["sessionId"] != SESSION:
                emit(id=frame["id"], error=dict(code=-32020, message="not found",
                     data=dict(kind="sessionNotFound", sessionId=p["sessionId"], retryable=False)))
            else:
                state = ("running" if running else READY_STATE) if loaded else "notLoaded"
                emit(id=frame["id"], result=dict(session=dict(sessionId=SESSION, status=state,
                     modelId="test-model", activeTurnId=request if running else None,
                     approvalMode=dict(mode="onRequest", source="startup", lastCommandId=None))))
            continue
        if method == "view/page":
            assert not loaded and p["sessionId"] == SESSION and p["direction"] == "backward"
            if not p.get("cursor"):
                emit(id=frame["id"], result=dict(events=[dict(method="session/nameChanged")], nextCursor="prior"))
            else:
                assert p["cursor"] == "prior"
                emit(id=frame["id"], result=dict(events=[dict(method="session/reasoningEffortChanged",
                     params=dict(sessionId=SESSION, reasoningEffort="medium"))], nextCursor=None))
            continue
        assert method == next(expected, None), frame
        if method in ("usage/read", "account/read", "usage/refresh"):
            assert p == {}, frame
            rid = frame["id"]
            if method == "usage/read":
                emit(id=rid, result={})
            elif method == "account/read":
                account = dict(state=next(credentials), credentialRequired=True,
                               label="private", avatarUrl="https://example.org/private")
                emit(method="account/changed", params=account)
                emit(id=rid, result=account)
            else:
                outcome = next(refreshes)
                if isinstance(outcome, int):
                    emit(id=rid, error=dict(code=outcome, message="unavailable"))
                elif outcome == "empty":
                    emit(id=rid, result={})
                else:
                    # Hold the refresh until the catalog request, behind both quota callers.
                    pending_refresh = rid
            continue
        if method == "initialized":
            continue
        rid = frame["id"]
        if method == "initialize":
            emit(id=rid, result=dict(serverInfo=dict(name="muse", version="1.5.1"), userAgent="test",
                museHome="/tmp", platformFamily="unix", platformOs="linux", grantedCapabilities=[],
                experimentalApi=p["capabilities"].get("experimentalApi") is True, schema=dict(version=1, compatibilityEpoch=2, fingerprint="sha256:" + "0" * 64)))
            continue
        cmd = p["commandId"]
        assert UUID(cmd).version == 7 and cmd not in commands, frame
        commands.add(cmd)
        if method == "session/start":
            loaded = True
            work = Path(p["workspaceRoot"])
            session = dict(sessionId=SESSION, workspaceRoot=str(work), status=READY_STATE, activeTurnId=None,
                           path="", providerId="meta", modelId="test-model", turnCount=0, forkedFrom=None,
                           approvalMode=dict(mode="onRequest", source="startup", lastCommandId=None),
                           createdAt="2026-01-01T00:00:00Z", updatedAt="2026-01-01T00:00:00Z")
            emit(method="session/started", params=dict(session=session))
            emit(id=rid, result=dict(session=session, viewCursor="pending:seam-c-session-view-fold"))
            continue
        assert p["sessionId"] == SESSION, frame
        ack = dict(commandId=cmd, status="accepted")
        if method == "session/leave":
            loaded = False
            emit(id=rid, result=ack)
            event("session/leaveCompleted", commandId=cmd, outcome="released")
        elif method == "session/fork":
            assert p["cutPoint"] == {"lastTurnId": request}, p
            emit(id=rid, result=dict(session=dict(sessionId=CHILD, modelId="test-model")))
        elif method == f"{WORK}/start":
            running = True
            assert any(part.get("text") == "go" for part in p["input"]), frame
            request = cmd
            emit(id=rid, result=dict(ack, turnId=request, startedNewTurn=True, disposition="started"))
            event(f"{WORK}/started", turnId=request, commandId=cmd)
            for key in (SIBLING, TARGET):
                tool(key, 1)
                tool(key, 2)
        else:
            assert p["taskId"] == TARGET, frame
            if method == "task/background":
                tool(TARGET, 3, background=True)
            emit(id=rid, result=dict(ack, taskId=TARGET))
            if method == "task/stop":
                # Admission isn't completion. Even another call's terminal must not settle it.
                tool(SIBLING, 3, "completed")
                deadline = time.monotonic() + 10
                while not (work / "release").exists():
                    assert time.monotonic() < deadline, "cancel barrier timed out"
                    time.sleep(.01)
                tool(TARGET, 4, "cancelled", background=True)
                event("item/completed", item=dict(kind="agentMessage", itemId="answer", turnId=request,
                                                  revision=1, text="done"))
                running = False
                event(f"{WORK}/completed", turnId=request, terminal="completed")


async def drive(binary, work):
    proc = await asyncio.create_subprocess_exec(binary, "acp", "msp", "--", sys.executable, "-I",
        str(Path(__file__).resolve()), "--peer", env=dict(os.environ, XDG_STATE_HOME=str(work)),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
    replies, calls, finished, updates = {}, {}, [], []
    auth_updates = []
    release = work / "release"

    def send(rid, method, **params):
        msg = dict(jsonrpc="2.0", id=rid, method=method, params=params)
        proc.stdin.write((json.dumps(msg) + "\n").encode())

    async def until(ready):
        while not ready():
            line = await proc.stdout.readline()
            assert line, ("unexpected EOF", replies, calls)
            f = json.loads(line)
            if "id" in f:
                rid = f["id"]
                assert rid not in replies and "method" not in f, f
                assert rid != 5 or release.exists(), ("premature cancel response", f)
                replies[rid] = f
            elif f.get("method") == "auth/status_update":
                auth_updates.append(f["params"])
            elif f.get("method") == "session/update":
                u = f["params"]["update"]
                updates.append(u)
                if u["sessionUpdate"] in ("tool_call", "tool_call_update"):
                    assert f["params"]["sessionId"] == sid, f
                    key = u["toolCallId"]
                    if u.get("status") in ("failed", "cancelled"):
                        assert release.exists() and key == target, f
                    calls.setdefault(key, {}).update(u)
                elif u.get("stopReason"):
                    assert u["sessionUpdate"] == "state_update" and u["state"] == READY_STATE, f
                    assert release.exists() and f["params"]["sessionId"] == sid, f
                    finished.append(u["stopReason"])

    try:
        send(1, "initialize", protocolVersion=2, info=dict(name="test", version="1"), capabilities={})
        await until(lambda: 1 in replies)
        assert replies[1]["result"]["protocolVersion"] == 2
        async def inspect(rid, method, **params):
            count = len(updates)
            send(rid, method, **params)
            await until(lambda: rid in replies)
            assert len(updates) == count, updates[count:]
            return replies[rid]

        assert replies[1]["result"]["capabilities"].get("auth") == {"status": {}}, replies[1]
        states = ["authenticated", "unauthenticated", "authenticated", "authenticated", "unknown"]
        for rid, state in enumerate(states, 22):
            status = await inspect(rid, "auth/status")
            assert status["result"] == {"state": state}, status
        assert auth_updates == [{"state": s} for s in states], auth_updates
        for rid in range(27, 31):
            assert (await inspect(rid, "quota/status"))["error"]["code"] == -32603
        send(31, "quota/status")
        send(32, "quota/status")
        preview = await inspect(10, "session/options", cwd=str(work))
        await until(lambda: 31 in replies and 32 in replies)
        quota = replies[31]["result"]
        assert [(p["poolId"], p["meters"][0]["usedPercent"]) for p in quota["pools"]] == [
            ("window", 7), ("weekly", 23)]
        assert replies[32]["result"] == quota
        assert (await inspect(33, "quota/status"))["result"] == quota

        assert "result" in preview, preview
        caps = replies[1]["result"]["capabilities"]["session"]
        assert caps.get("options") == caps.get("status") == {}, caps
        options = preview["result"]["configOptions"]
        assert [(o["configId"], o["currentValue"]) for o in options] == [
            ("model", "test-model"), ("thought_level", "high"), ("mode", "onRequest")]
        for i, method in enumerate(("session/status", "session/options"), 11):
            args = {"cwd": str(work)} if i == 12 else {}
            err = (await inspect(i, method, sessionId=TARGET, **args))["error"]
            assert err["code"] == -32002 and err["data"] == {"sessionId": TARGET}, err

        send(2, "session/new", cwd=str(work), mcpServers=[])
        await until(lambda: 2 in replies)
        sid = replies[2]["result"]["sessionId"]
        assert replies[2]["result"]["configOptions"] == options
        assert (await inspect(13, "session/status", sessionId=sid))["result"] == {
            "status": "open", "state": {"state": READY_STATE}}
        bound = await inspect(14, "session/options", sessionId=sid, cwd=str(work))
        assert bound["result"]["configOptions"] == options
        send(3, "session/prompt", sessionId=sid, idempotencyKey="first", prompt=[dict(type="text", text="go")])
        await until(lambda: 3 in replies and len(calls) == 2 and all(
            c.get("status") == "in_progress" and c.get("capabilities", {}).get("cancel") == {} for c in calls.values()))
        assert replies[3]["result"]["messageId"], replies[3]
        assert (await inspect(15, "session/status", sessionId=sid))["result"] == {
            "status": "open", "state": {"state": "running"}}
        sibling, target = calls
        assert (sibling, target) == (SIBLING, TARGET), calls
        send(8, "session/prompt", sessionId=sid, idempotencyKey="first", prompt=[dict(type="text", text="go")])
        await until(lambda: 8 in replies)
        assert replies[8]["result"] == replies[3]["result"]

        def cancel(rid, session=sid):
            send(rid, "tool_call/cancel", sessionId=session, toolCallId=target)

        cancel(4, "wrong-session")
        await until(lambda: 4 in replies)
        missing = replies[4]["error"]
        assert missing["code"] == -32002 and missing.get("data") == {"sessionId": "wrong-session"}, missing
        cancel(5)
        await until(lambda: calls[sibling]["status"] == "completed")
        cancel(6)  # duplicate while the native stop is admitted but not terminal
        await until(lambda: 6 in replies)
        assert "error" in replies[6] and calls[target]["status"] == "in_progress", replies
        release.touch()
        await until(lambda: 5 in replies and finished)
        assert replies[5].get("result") == {} and finished == ["end_turn"], replies
        assert calls[target]["status"] == "cancelled" and calls[sibling]["status"] == "completed", calls
        cancel(7)  # stale after terminal
        await until(lambda: 7 in replies)
        assert "error" in replies[7], replies[7]
        cursors = [u for u in updates if u["sessionUpdate"] == "cursor_update"]
        assert len(cursors) == 1, cursors
        cursor = cursors[0]
        assert cursor["anchor"] == dict(type="agent_message", messageId="answer", position="after")
        assert cursor["capabilities"] == {"fork": {}}
        send(16, "session/fork", sessionId=sid, cwd=str(work), cursorId="unknown")
        await until(lambda: 16 in replies)
        assert replies[16]["error"]["code"] == -32602
        send(17, "session/fork", sessionId=sid, cwd=str(work), cursorId=cursor["cursorId"])
        await until(lambda: 17 in replies)
        assert replies[17]["result"]["sessionId"] == CHILD
        send(18, "session/close", sessionId=sid)
        await until(lambda: 18 in replies)
        assert replies[18]["result"] == {}
        assert (await inspect(19, "session/status", sessionId=sid))["result"] == {"status": "saved"}
        saved = await inspect(20, "session/options", sessionId=sid, cwd=str(work))
        assert saved["result"]["configOptions"][1]["currentValue"] == "medium"
        assert (await inspect(21, "session/status", sessionId=sid))["result"] == {"status": "saved"}
        for rid, method, extra in ((40, "auth/login", {"methodId": "m"}), (41, "auth/logout", {}),
                                   (42, "providers/list", {})):
            assert (await inspect(rid, method, **extra))["error"]["code"] == -32601
    finally:
        release.touch()
        proc.stdin.close()
        try:
            await asyncio.wait_for(proc.wait(), 2)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
    assert proc.returncode == 0, proc.returncode


if __name__ == "__main__":
    if sys.argv[1] == "--peer":
        peer()
    else:
        with tempfile.TemporaryDirectory() as root:
            asyncio.run(asyncio.wait_for(drive(sys.argv[1], Path(root)), 15))
