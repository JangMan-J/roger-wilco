#!/usr/bin/env python3
"""Run with `python tests/acp_msp_session.py <roger binary>`.

Self-hosted MSP peer: echo can complete a request before ACP sees its first
chunk, so the peer holds the first request open until it receives request/interrupt.
"""

import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import uuid

WORK = os.environ["MSP_WORK"]
READY_STATE = os.environ["ACP_STOP_STATE"]

FIRST = "hold this request"
SECOND = "use the same session"
READY = "first request is active"
ANSWER = "second request completed"


def frame(**fields):
    return dict(jsonrpc="2.0", **fields)


def peer():
    def read(method):
        msg = json.loads(sys.stdin.readline())
        assert msg.get("jsonrpc") == "2.0" and msg.get("method") == method, msg
        return msg

    def emit(**fields):
        print(json.dumps(frame(**fields)), flush=True)

    def reply(req, **result):
        emit(id=req["id"], result=result)

    def note(method, **params):
        emit(method=method, params=params)

    init = read("initialize")
    assert init["params"]["clientInfo"]["name"], init
    reply(
        init, serverInfo=dict(name="fixture", version="1"), userAgent="fixture/1",
        museHome=os.environ["HOME"], platformFamily="unix", platformOs="linux",
        schema=dict(version=1, fingerprint="sha256:" + "0" * 64, compatibilityEpoch=2),
        grantedCapabilities=[], experimentalApi=False, sessionDurability="ephemeral",
    )
    assert "id" not in read("initialized")
    reply(read("usage/read"))
    start = read("session/start")
    assert start["params"]["workspaceRoot"] == os.getcwd(), start
    assert start["params"]["commandId"], start
    sid = str(uuid.uuid4())
    sequence = 0

    def event(method, *, durable=True, **params):
        nonlocal sequence
        sequence += 1
        if durable:
            record = dict(id=str(uuid.uuid4()), sequence=sequence)
            params["sourceRange"] = dict(stream=dict(kind="session", id=sid), first=record, last=record)
        note(method, sessionId=sid, viewCursor=f"v15:{sid}:{sequence}", **params)

    now = "2026-01-01T00:00:00Z"
    session = dict(sessionId=sid, path="", status=READY_STATE, activeTurnId=None,
                   createdAt=now, updatedAt=now, workspaceRoot=os.getcwd(),
                   providerId="fixture", modelId="test-model", turnCount=0, forkedFrom=None)
    note("session/started", session=session)
    reply(start, session=session, viewCursor=f"v15:{sid}:0")

    previous = None
    for prompt, text in ((FIRST, READY), (SECOND, ANSWER)):
        while (request := json.loads(sys.stdin.readline())).get("method") == "model/list":
            assert request.get("jsonrpc") == "2.0", request
            assert request.get("params", {}).get("sessionId", sid) == sid, request
            reply(request, models=[dict(modelId="test-model", displayLabel="test-model")])
        assert request.get("jsonrpc") == "2.0" and request.get("method") == f"{WORK}/start", request
        params = request["params"]
        assert params["sessionId"] == sid, request
        assert params["input"] == [dict(type="text", text=prompt)], request
        turn_id = params["commandId"]
        assert turn_id and turn_id != previous, request
        previous = turn_id
        reply(request, commandId=turn_id, status="accepted", turnId=turn_id,
              startedNewTurn=True, disposition="started")
        event(f"{WORK}/started", turnId=turn_id, commandId=turn_id)
        item = dict(itemId=str(uuid.uuid4()), turnId=turn_id, kind="agentMessage",
                    status="inProgress", revision=1, text="", messagePhase="finalAnswer")
        event("item/started", durable=False, item=item)
        event("item/delta", durable=False, itemId=item["itemId"], field="text", delta=text)
        event("item/completed", item=dict(item, revision=2, status="completed", text=text))
        terminal = "completed"
        if prompt == FIRST:
            interrupt = read(f"{WORK}/interrupt")
            params = interrupt["params"]
            # An omitted turnId targets the session's sole foreground request.
            assert params["sessionId"] == sid and params.get("turnId", turn_id) == turn_id, interrupt
            assert params["commandId"] and params["commandId"] != turn_id, interrupt
            reply(interrupt, commandId=params["commandId"], status="accepted", turnId=turn_id)
            terminal = "cancelled"
        event(f"{WORK}/completed", turnId=turn_id, terminal=terminal)

    # Stdio EOF tears down the fixture. Any extra native request is unexpected.
    assert not sys.stdin.readline(), "unexpected request after the two prompts"


async def exercise(binary, directory):
    env = {"PATH": os.defpath, "MSP_WORK": WORK, "ACP_STOP_STATE": READY_STATE}
    for key in ("HOME", "XDG_CONFIG_HOME", "XDG_CACHE_HOME", "XDG_DATA_HOME",
                "XDG_STATE_HOME", "XDG_RUNTIME_DIR", "TMPDIR"):
        private = directory / key.lower()
        private.mkdir(mode=0o700)
        env[key] = str(private)
    proc = await asyncio.create_subprocess_exec(
        binary, "acp", "msp", "--", sys.executable, "-I", str(Path(__file__).resolve()), "--peer",
        cwd=directory, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
    )

    async def send(**fields):
        proc.stdin.write((json.dumps(frame(**fields)) + "\n").encode())
        await proc.stdin.drain()

    async def read(stage):
        line = await proc.stdout.readline()
        assert line, f"ACP closed while awaiting {stage}"
        msg = json.loads(line)
        assert msg.get("jsonrpc") == "2.0" and "error" not in msg, (stage, msg)
        return msg

    async def request(rid, method, **params):
        await send(id=rid, method=method, params=params)
        while (msg := await read(method)).get("id") != rid:
            pass
        return msg["result"]

    async def prompt(rid, text, expected, stop, *, cancel=False):
        await send(id=rid, method="session/prompt", params=dict(
            sessionId=sid, idempotencyKey=f"request-{rid}", prompt=[dict(type="text", text=text)],
        ))
        received = ""
        requested_cancel = replied = settled = False
        while not (replied and settled):
            msg = await read(f"prompt {rid} ({stop})")
            if msg.get("id") == rid:
                message_id = msg["result"].get("messageId")
                assert isinstance(message_id, str) and message_id, msg
                replied = True
            if msg.get("method") != "session/update":
                continue
            params = msg["params"]
            assert params["sessionId"] == sid, msg
            update = params["update"]
            kind = update.get("sessionUpdate")
            if kind == "agent_message_chunk" and update["content"]["type"] == "text":
                received += update["content"]["text"]
                if cancel and not requested_cancel and expected in received:
                    await send(method="session/cancel", params=dict(sessionId=sid))
                    requested_cancel = True
            if kind == "state_update" and update.get("state") == READY_STATE:
                assert update.get("stopReason") == stop, msg
                assert not cancel or requested_cancel, "request settled before session/cancel"
                settled = True
        assert expected in received, (rid, received)
        assert cancel or READY not in received, f"previous request leaked text: {received!r}"

    try:
        async with asyncio.timeout(12):
            init = await request(1, "initialize", protocolVersion=2, capabilities={},
                                 info=dict(name="fixture", version="1"))
            assert init.get("protocolVersion") == 2, init
            sid = (await request(2, "session/new", cwd=str(directory), mcpServers=[]))["sessionId"]
            assert isinstance(sid, str) and sid
            await prompt(3, FIRST, READY, "cancelled", cancel=True)
            await prompt(4, SECOND, ANSWER, "end_turn")
            proc.stdin.close()
            assert await proc.wait() == 0, proc.returncode
    finally:
        if proc.returncode is None:
            proc.kill()
            await proc.wait()


if __name__ == "__main__":
    if sys.argv[1:] == ["--peer"]:
        peer()
    elif len(sys.argv) == 2:
        binary = str(Path(sys.argv[1]).resolve(strict=True))
        with tempfile.TemporaryDirectory(prefix="acp-msp-session-") as directory:
            asyncio.run(exercise(binary, Path(directory)))
        print("PASS: MSP session, streamed request, whole-request interrupt, and session reuse")
    else:
        raise SystemExit(__doc__)
