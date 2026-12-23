#!/usr/bin/env python3
"""Drive the shipped `roger acpx owner` + `open --managed` with a v1 or v2 donor.

Proves the managed-ownership boundary at the process level: the donor survives
an attachment EOF mid-prompt; a second adapter rebinds to the same donor PID/start
and session with no second native initialize/session/new; an explicit close
reaps the donor and ends the owner. The owner's exit code and its teardown
record must both describe a clean drain before PASS is printed. Run via
tests/managed_owner.rs, which sets ROGER_BIN to the freshly built binary.
Synthetic donor; no model inference.
"""
import asyncio, json, os, sys, time
from pathlib import Path
from identity import alive

ROOT = Path(__file__).resolve().parent
ROGER = os.environ["ROGER_BIN"]
WORK = ROOT / "work"; WORK.mkdir(exist_ok=True)
STATEBASE = ROOT / "state"; STATEBASE.mkdir(exist_ok=True)
STATE = STATEBASE / "roger-acp"
CONFIG = ROOT / "targets.json"
DONOR = ROOT / "donor.py"
KEY = "synth/m"

MODE = os.environ.get("DONOR_MODE", "continuity")
CONFIG.write_text(json.dumps({"targets": [dict(
    id="synth", harness_label="Synth", acp_version=2 if MODE == "sparse-v2" else 1, transport="local",
    command=[sys.executable, str(DONOR)])]}))

env = dict(os.environ)
env.update(DONOR_ROOT=str(ROOT), DONOR_WORK=str(WORK), HOME=str(ROOT), XDG_STATE_HOME=str(STATEBASE),
           XDG_CONFIG_HOME=str(ROOT / "config"), XDG_CACHE_HOME=str(ROOT / "cache"))

def donor_identity():
    for line in (ROOT / "donor.jsonl").read_text().splitlines():
        row = json.loads(line)
        if row["event"] == "start":
            return row["identity"]
    raise RuntimeError("no donor start")


missing_version = []

async def reader(proc, q):
    while True:
        raw = await proc.stdout.readline()
        if not raw:
            return
        line = raw.decode().strip()
        if not line:
            continue
        try:
            frame = json.loads(line)
        except json.JSONDecodeError:
            continue
        if frame.get("jsonrpc") != "2.0":
            missing_version.append(frame.get("method", frame.get("id")))
        await q.put(frame)

async def wait_resp(q, rid, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        frame = await asyncio.wait_for(q.get(), timeout=max(0.01, end - time.time()))
        if frame.get("id") == rid and ("result" in frame or "error" in frame):
            if "error" in frame:
                raise RuntimeError(f"error reply {rid}: {frame['error']}")
            return frame["result"]
    raise RuntimeError(f"timeout waiting response {rid}")

async def wait_chunk(q, substr, timeout=20):
    end = time.time() + timeout
    while time.time() < end:
        frame = await asyncio.wait_for(q.get(), timeout=max(0.01, end - time.time()))
        u = frame.get("params", {}).get("update", {})
        if u.get("sessionUpdate") == "agent_message_chunk":
            if substr in u.get("content", {}).get("text", ""):
                return
    raise RuntimeError(f"timeout waiting chunk {substr!r}")

async def adapter():
    proc = await asyncio.create_subprocess_exec(
        ROGER, "acpx", "open", "--managed", KEY, "--config", str(CONFIG),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE, env=env)
    q = asyncio.Queue()
    task = asyncio.create_task(reader(proc, q))
    return proc, q, task

async def send(proc, obj):
    proc.stdin.write((json.dumps(obj) + "\n").encode()); await proc.stdin.drain()

def req(rid, method, **params):
    return dict(jsonrpc="2.0", id=rid, method=method, params=params)

async def main():
    owner = await asyncio.create_subprocess_exec(
        ROGER, "acpx", "owner", "--key", KEY, "--config", str(CONFIG), "--state", str(STATE),
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE, env=env)
    for _ in range(200):
        if list(STATE.glob("owner/*/sock")):
            break
        await asyncio.sleep(0.025)
    else:
        raise RuntimeError("owner socket never appeared")
    for _ in range(200):
        if (ROOT / "donor.jsonl").exists() and any(
                json.loads(l)["event"] == "start" for l in (ROOT / "donor.jsonl").read_text().splitlines()):
            break
        await asyncio.sleep(0.025)
    ident = donor_identity()

    # A: bootstrap + first prompt, then detach mid-prompt (stdin EOF, no close).
    a, aq, atask = await adapter()
    policy = {"_meta": {"roger.toolPolicy": {"deny": ["blocked"]}}}
    await send(a, req(12, "initialize", protocolVersion=2, capabilities=policy))
    refused = await asyncio.wait_for(aq.get(), 5)
    assert refused['id'] == 12 and 'cannot enforce' in refused['error']['message'], refused
    await send(a, req(1, "initialize", protocolVersion=2, capabilities={"auth": {"terminal": {}}}))
    init = await wait_resp(aq, 1)
    assert init.get("protocolVersion") == 2
    # No live session: tell a restoring client exactly which ID is absent.
    await send(a, req(11, "session/resume", sessionId="retired", cwd=str(WORK), mcpServers=[]))
    missing = await asyncio.wait_for(aq.get(), 5)
    await send(a, req(2, "session/new", cwd=str(WORK), mcpServers=[]))
    started = await wait_resp(aq, 2)
    sid = started["sessionId"]
    if MODE != "sparse-v2":
        await send(a, req(8, "session/set_config_option", sessionId=sid, configId="effort", type="id", value="high"))
        selected = await wait_resp(aq, 8)
    await send(a, req(3, "session/prompt", sessionId=sid, idempotencyKey="first", prompt=[dict(type="text", text="first")]))
    await wait_chunk(aq, "before EOF")
    a.stdin.close()
    await asyncio.wait_for(a.wait(), timeout=10)
    atask.cancel()
    assert alive(ident), "donor died on attachment EOF"
    (ROOT / "release-detached").write_text("1")
    (ROOT / "release-completion").write_text("1")
    await asyncio.sleep(0.5)
    assert alive(ident), "donor died while detached"

    # No replay cursor means no old transcript, even after detached activity.
    restored, rq, rtask = await adapter()
    # A fresh writer cannot attach an unenforced deny policy either.
    await send(restored, req(10, "initialize", protocolVersion=2, capabilities=policy))
    mismatch = await asyncio.wait_for(rq.get(), 5)
    assert mismatch["id"] == 10 and mismatch["error"]["code"] == -32602, mismatch
    await send(restored, req(1, "initialize", protocolVersion=2, capabilities={}))
    assert await wait_resp(rq, 1) == init
    params = dict(sessionId=sid, cwd=str(WORK), mcpServers=[])
    refusals = []
    for change in [dict(sessionId="different"), dict(cwd=str(ROOT)), dict(replayFrom={"type":"start"}),
                   dict(mcpServers=[dict(type="acp", name="extra", serverId="extra")]),
                   dict(additionalDirectories=[str(ROOT)]), dict(systemPrompt={"mode":"replace", "content":[]})]:
        await send(restored, req(11, "session/resume", **(params | change)))
        refusals.append(await asyncio.wait_for(rq.get(), 5))
    await send(restored, req(12, "session/resume", **params))
    resumed = await asyncio.wait_for(rq.get(), 5)
    await send(restored, req(13, "session/resume", **params))
    refusals.append(await asyncio.wait_for(rq.get(), 5))
    restored.stdin.close()
    await asyncio.wait_for(restored.wait(), timeout=10)
    rtask.cancel()

    # B: reattach, replayed bootstrap (no native setup), new prompt, close.
    b, bq, btask = await adapter()
    await send(b, req(1, "initialize", protocolVersion=2, clientCapabilities={}))
    assert await wait_resp(bq, 1) == init, "changed negotiated result on reattach"
    await send(b, req(2, "session/new", cwd=str(WORK), mcpServers=[]))
    rebound = await wait_resp(bq, 2)
    assert rebound["sessionId"] == sid, "session changed across reattach"
    await send(b, req(4, "session/prompt", sessionId=sid, idempotencyKey="second", prompt=[dict(type="text", text="second")]))
    receipt = await wait_resp(bq, 4)
    assert receipt.get("messageId"), "no prompt receipt"
    await wait_chunk(bq, "echo:second")
    assert alive(ident), "donor replaced across reattach"
    await send(b, req(5, "session/close", sessionId=sid))
    assert (await wait_resp(bq, 5)) == {}
    b.stdin.close()
    await asyncio.wait_for(b.wait(), timeout=10)
    btask.cancel()
    for _ in range(200):
        if not alive(ident):
            break
        await asyncio.sleep(0.025)
    assert not alive(ident), "donor still alive after explicit close"
    counts = json.loads((ROOT / "counts.json").read_text())
    assert counts["initialize"] == 1, f"second native initialize: {counts}"
    assert counts["session_new"] == 1, f"second native session/new: {counts}"
    assert counts["prompt"] == 2, counts
    assert counts["close"] == 1, counts
    owner_code = await asyncio.wait_for(owner.wait(), timeout=10)
    assert owner_code == 0, f"owner exit code {owner_code}"

    # The teardown record is the verdict source: a close ACK and a reaped donor
    # do not prove the donor was not signalled.
    records = list(STATE.glob("owner/*/teardown.json"))
    assert len(records) == 1, f"expected one teardown record, found {len(records)}"
    record = json.loads(records[0].read_text())
    assert record["reason"] == "close-acked", record
    assert record["close_settled"] == "result", record
    assert record["eof_sent"] is True, record
    assert record["signals_sent"] == [], f"donor was signalled: {record['signals_sent']}"
    assert record["exit"] == {"code": 0}, record["exit"]
    assert record["group_empty_after"] is True, record
    assert record["uncertain"] is False, record
    assert record["endpoint_result"] == "ok", record
    assert record["teardown_requests"] == ["session/close"], record
    assert record["child"]["pid"] == ident["pid"], record["child"]
    assert record["child"]["start_ticks"] == ident["start_ticks"], record["child"]
    assert record["owner"]["pid"] == owner.pid, record["owner"]
    left = sorted(p.name for p in records[0].parent.iterdir())
    assert left == ["teardown.json"], f"binding files left behind: {left}"
    incoming = [json.loads(line) for line in (ROOT / "donor.jsonl").read_text().splitlines()]
    offers = [row["frame"]["params"] for row in incoming
              if row["event"] == "rx" and row["frame"].get("method") == "initialize"]
    assert [p["protocolVersion"] for p in offers] == [2], offers
    assert offers[0]["info"]["name"] == "roger-acp"
    assert offers[0]["capabilities"] == {}, offers
    if MODE == "sparse-v2":
        assert "clientInfo" not in offers[0] and "clientCapabilities" not in offers[0], offers
    else:
        assert offers[0]["clientCapabilities"] == {"session": {"notices": {}}}, offers
    wire = 2 if MODE in ("native-v2", "sparse-v2") else 1
    assert init["capabilities"]["_meta"]["roger.managed"]["protocolVersion"] == wire, init
    if wire == 2:
        assert receipt["messageId"] == "native:second", receipt
    if MODE == "sparse-v2":
        assert "session" not in init["capabilities"], init
    else:
        session = init["capabilities"]["session"]
        assert session["mcp"] == {}, session
        if wire == 2:
            assert session["prompt"]["image"] == {} and "options" not in session, session
        else:
            assert session["options"] == {}, session
    # The bootstrap is sent after replay: it must not roll selectors or commands back.
    assert started["configOptions"][0]["currentValue"] == "low", started
    assert rebound["configOptions"][0]["currentValue"] == "high", rebound
    assert rebound["configOptions"][0]["configId"] == "effort", rebound
    if MODE != "sparse-v2":
        assert rebound["configOptions"] == selected["configOptions"]
    assert [c["name"] for c in rebound["availableCommands"]] == ["compact"], rebound
    assert missing["id"] == 11 and missing["error"]["code"] == -32002, missing
    assert missing["error"]["data"] == {"sessionId":"retired"}, missing
    assert all(f.get("error", {}).get("code") == -32602 for f in refusals), refusals
    assert resumed.get("id") == 12 and resumed.get("result") == {
        key: rebound[key] for key in ("configOptions", "availableCommands", "_meta") if key in rebound
    }, resumed
    assert not any(row["event"] == "rx" and row["frame"].get("method") == "session/resume" for row in incoming)
    assert not missing_version, f"strict SDK rejects unversioned ACP frames: {missing_version}"
    print("VERDICT: PASS", counts, record["reason"], record["exit"])

asyncio.run(asyncio.wait_for(main(), timeout=90))