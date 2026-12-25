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
    expected = iter(["initialize", "initialized", "session/start", f"{WORK}/start", "task/background", "task/stop"])
    for line in sys.stdin:
        frame = json.loads(line)
        method, p = frame["method"], frame.get("params", {})
        if method == "model/list":
            model = dict(modelId="test-model", displayLabel="test-model", providerId="meta", profileId=None,
                         isActive=True, isDefault=True, description=None, releaseDate=None,
                         contextLimit=None, outputLimit=None, cost=None)
            emit(id=frame["id"], result=dict(models=[model], providerId="meta", profileId=None, source="fakeCatalog"))
            continue
        if method == "usage/read":
            emit(id=frame["id"], result={})
            continue
        assert method == next(expected, None), frame
        if method == "initialized":
            continue
        rid = frame["id"]
        if method == "initialize":
            emit(id=rid, result=dict(serverInfo=dict(name="muse", version="1.5.1"), userAgent="test",
                museHome="/tmp", platformFamily="unix", platformOs="linux", grantedCapabilities=[],
                experimentalApi=True, schema=dict(version=1, compatibilityEpoch=2, fingerprint="sha256:" + "0" * 64)))
            continue
        cmd = p["commandId"]
        assert UUID(cmd).version == 7 and cmd not in commands, frame
        commands.add(cmd)
        if method == "session/start":
            work = Path(p["workspaceRoot"])
            session = dict(sessionId=SESSION, workspaceRoot=str(work), status=READY_STATE, activeTurnId=None,
                           path="", providerId="meta", modelId="test-model", turnCount=0, forkedFrom=None,
                           createdAt="2026-01-01T00:00:00Z", updatedAt="2026-01-01T00:00:00Z")
            emit(method="session/started", params=dict(session=session))
            emit(id=rid, result=dict(session=session, viewCursor="pending:seam-c-session-view-fold"))
            continue
        assert p["sessionId"] == SESSION, frame
        ack = dict(commandId=cmd, status="accepted")
        if method == f"{WORK}/start":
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
                event(f"{WORK}/completed", turnId=request, terminal="completed")


async def drive(binary, work):
    proc = await asyncio.create_subprocess_exec(binary, "acp", "msp", "--", sys.executable, "-I",
        str(Path(__file__).resolve()), "--peer", env=dict(os.environ, XDG_STATE_HOME=str(work)),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
    replies, calls, finished = {}, {}, []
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
            elif f.get("method") == "session/update":
                u = f["params"]["update"]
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
        send(2, "session/new", cwd=str(work), mcpServers=[])
        await until(lambda: 2 in replies)
        sid = replies[2]["result"]["sessionId"]
        send(3, "session/prompt", sessionId=sid, idempotencyKey="first", prompt=[dict(type="text", text="go")])
        await until(lambda: 3 in replies and len(calls) == 2 and all(
            c.get("status") == "in_progress" and c.get("capabilities", {}).get("cancel") == {} for c in calls.values()))
        assert replies[3]["result"]["messageId"], replies[3]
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
