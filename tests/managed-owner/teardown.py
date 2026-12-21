#!/usr/bin/env python3
"""Teardown record controls for `roger acpx owner`, run via tests/managed_owner.rs.

The owner writes one teardown record per run. These cases check that a forced
reap is never recorded as clean and that every exit path is named:
- forced-term / forced-kill: the donor ignores EOF; the record shows the signal.
- close-timeout: the close is never answered; the record is uncertain and names
  the kill that followed.
- signal: SIGTERM to the owner records reason "signal" and removes the binding.
- stale: SIGKILL to the owner leaves socket, token and pid file; the next
  adapter recognizes the dead owner and starts a fresh one.
- out-of-group: a descendant outside the donor's process group survives; the
  record says "not-checked" rather than gone.
- terminate-active: terminate during a held prompt sends no cancel or close.
- close-error / close-pipelined / terminate-handshake: settled outcomes.
Synthetic donor; no model inference.
"""
import asyncio, json, os, signal, sys, time
from pathlib import Path
from identity import alive

ROOT = Path(__file__).resolve().parent
ROGER = os.environ["ROGER_BIN"]
KEY = "synth/m"




def journal(d):
    path = d / "donor.jsonl"
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def methods(d):
    return [row.get("frame", {}).get("method") for row in journal(d) if row["event"] == "rx"]


def write_config(d):
    d.mkdir(parents=True, exist_ok=True)
    (d / "work").mkdir(exist_ok=True)
    config = d / "targets.json"
    config.write_text(json.dumps({"targets": [dict(
        id="synth", harness_label="Synth", acp_version=1, transport="local",
        command=[sys.executable, str(ROOT / "donor.py")])]}))
    return config


async def reader(proc, q):
    while True:
        raw = await proc.stdout.readline()
        if not raw:
            await q.put({"event": "eof"})
            return
        try:
            await q.put(json.loads(raw))
        except json.JSONDecodeError:
            continue


async def wait_for(fn, timeout=10):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        found = fn()
        if found:
            return found
        await asyncio.sleep(0.025)
    return None


async def start_owner(d, mode="", **extra):
    config = write_config(d)
    state = d / "state"
    env = dict(os.environ, DONOR_ROOT=str(d), DONOR_WORK=str(d / "work"), DONOR_MODE=mode,
               XDG_STATE_HOME=str(state), **extra)
    proc = await asyncio.create_subprocess_exec(
        ROGER, "acpx", "owner", "--key", KEY, "--config", str(config), "--state", str(state / "roger-acp"),
        stdin=asyncio.subprocess.DEVNULL, stdout=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE, env=env)
    binding = await wait_for(lambda: next(state.glob("roger-acp/owner/*"), None))
    assert binding, "owner socket never appeared"
    ident = await wait_for(lambda: next((r["identity"] for r in journal(d) if r["event"] == "start"), None))
    assert ident, "donor never started"
    return Case(proc, binding, ident, config, env, d)


class Case:
    def __init__(self, proc, binding, ident, config, env, d):
        self.proc, self.binding, self.ident = proc, binding, ident
        self.config, self.env, self.d = config, env, d

    slot = None

    async def attach(self):
        slot = ["--binding", self.slot] if self.slot else []
        proc = await asyncio.create_subprocess_exec(
            ROGER, "acpx", "open", "--managed", *slot, KEY, "--config", str(self.config),
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE, env=self.env)
        q = asyncio.Queue()
        asyncio.create_task(reader(proc, q))
        return proc, q

    async def send(self, proc, obj):
        proc.stdin.write((json.dumps(obj) + "\n").encode())
        await proc.stdin.drain()

    async def reply(self, q, rid, timeout=5):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            try:
                frame = await asyncio.wait_for(q.get(), timeout=max(0.01, deadline - time.monotonic()))
            except asyncio.TimeoutError:
                return None
            if frame.get("id") == rid:
                return frame
        return None

    async def bootstrap(self):
        proc, q = await self.attach()
        await self.send(proc, dict(jsonrpc="2.0", id=1, method="initialize", params=dict(protocolVersion=2, clientCapabilities={})))
        assert (await self.reply(q, 1))["result"]["protocolVersion"] == 2
        await self.send(proc, dict(jsonrpc="2.0", id=2, method="session/new", params=dict(cwd=str(self.d / "work"), mcpServers=[])))
        new = await self.reply(q, 2)
        assert new and "result" in new, new
        sid = new["result"]["sessionId"]
        return proc, q, sid

    async def finish(self, timeout=20):
        code = await asyncio.wait_for(self.proc.wait(), timeout=timeout)
        path = self.binding / "teardown.json"
        assert path.exists(), "no teardown record"
        record = json.loads(path.read_text())
        assert record["child"]["pid"] == self.ident["pid"], record
        assert record["child"]["start_ticks"] == self.ident["start_ticks"], record
        assert record["owner"]["pid"] == self.proc.pid, record
        return code, record

    def cleanup(self):
        for pid in [self.ident["pid"]]:
            try:
                os.kill(pid, signal.SIGKILL)
            except OSError:
                pass
        try:
            self.proc.kill()
        except ProcessLookupError:
            pass


async def forced_job():
    case = await start_owner(ROOT / "forced-job", "stubborn-job")
    proc, q, sid = await case.bootstrap()
    child = next(r["identity"] for r in journal(case.d) if r["event"] == "grandchild")
    assert alive(child)
    await case.send(proc, dict(jsonrpc="2.0", id=5, method="session/close", params=dict(sessionId=sid)))
    assert await case.reply(q, 5) == {"jsonrpc": "2.0", "id": 5, "result": {}}, "close not acknowledged"
    code, record = await case.finish()
    assert code == 0 and record["reason"] == "close-acked" and record["close_settled"] == "result", record
    assert record["signals_sent"] == ["TERMINATE_JOB"] and record["exit"] == {"code": 1}, record
    assert record["group_empty_after"] is True and not alive(child) and not alive(case.ident), record
    print("forced-job: close acknowledged, donor and descendant terminated")


async def forced_term():
    case = await start_owner(ROOT / "forced-term", "stubborn")
    proc, q, sid = await case.bootstrap()
    await case.send(proc, dict(jsonrpc="2.0", id=5, method="session/close", params=dict(sessionId=sid)))
    assert await case.reply(q, 5) == {"jsonrpc": "2.0", "id": 5, "result": {}}, "close not acknowledged"
    code, record = await case.finish()
    assert code == 0 and record["reason"] == "close-acked", (code, record)
    assert record["signals_sent"] == ["TERM"], record
    assert record["exit"] == {"code": 143}, record
    assert record["group_empty_after"] is True, record
    print("forced-term: close acknowledged, donor TERMed and recorded", record["signals_sent"])


async def forced_kill():
    case = await start_owner(ROOT / "forced-kill", "stubborn-ignore-term")
    proc, q, sid = await case.bootstrap()
    await case.send(proc, dict(jsonrpc="2.0", id=5, method="session/close", params=dict(sessionId=sid)))
    assert await case.reply(q, 5) == {"jsonrpc": "2.0", "id": 5, "result": {}}, "close not acknowledged"
    code, record = await case.finish()
    assert code == 0 and record["reason"] == "close-acked", (code, record)
    assert record["signals_sent"] == ["TERM", "KILL"], record
    assert record["exit"] == {"signal": 9}, record
    print("forced-kill: donor KILLed after TERM, recorded as such")


async def close_timeout():
    case = await start_owner(ROOT / "close-timeout", "stubborn", DONOR_CLOSE_SILENT="1")
    proc, q, sid = await case.bootstrap()
    await case.send(proc, dict(jsonrpc="2.0", id=5, method="session/close", params=dict(sessionId=sid)))
    assert await case.reply(q, 5, timeout=3) is None, "close unexpectedly answered"
    code, record = await case.finish(timeout=25)
    stderr = (await case.proc.communicate())[1].decode()
    assert code == 2 and "close timed out" in stderr, (code, stderr)
    assert record["reason"] == "close-timeout", record
    assert record["close_settled"] == "none", record
    assert record["uncertain"] is True, record
    assert record["signals_sent"] == (["TERMINATE_JOB"] if os.name == "nt" else ["TERM"]), record
    assert record["teardown_requests"] == ["session/close"], record
    print("close-timeout: uncertain exit 2, the kill that followed is recorded")


async def owner_signal():
    case = await start_owner(ROOT / "signal", "stubborn")
    case.proc.send_signal(signal.SIGTERM)
    code, record = await case.finish()
    assert code == 0 and record["reason"] == "signal", (code, record)
    assert record["signals_sent"] == ["TERM"], record
    assert sorted(p.name for p in case.binding.iterdir()) == ["teardown.json"], "binding files left"
    print("signal: SIGTERM to the owner recorded, binding removed")


async def stale_binding():
    case = await start_owner(ROOT / "stale", "stubborn")
    first = json.loads((case.binding / "pid").read_text())
    assert len(first["client"]) == 64 and first["client"] != first["enroller"]
    proc, q, sid = await case.bootstrap()
    case.proc.send_signal(signal.SIGKILL)
    await asyncio.wait_for(case.proc.wait(), 10)
    assert alive(case.ident), "donor should outlive a killed owner"
    assert await asyncio.wait_for(proc.wait(), 5) == 0
    pinned = dict(case.env, ROGER_ACP_OWNER_EPOCH=first["epoch"])
    async def refuse_old_epoch():
        adapter = await asyncio.create_subprocess_exec(
            ROGER, "acpx", "open", "--managed", KEY, "--config", str(case.config),
            env=pinned, stdin=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        _, stderr = await asyncio.wait_for(adapter.communicate(), 5)
        assert adapter.returncode == 2 and b"owner" in stderr, stderr
    await refuse_old_epoch()
    assert sorted(p.name for p in case.binding.iterdir()) == ["pid", "sock", "token"], "killed owner left no binding"
    # The next adapter finds a refused socket and a dead pid: it starts a fresh owner.
    proc, q, sid = await case.bootstrap()  # bootstrap fails if no reply arrives
    second = await wait_for(lambda: [r["identity"] for r in journal(ROOT / "stale") if r["event"] == "start" and r["identity"]["pid"] != case.ident["pid"]])
    assert second, "no fresh owner started for the stale binding"
    assert not (case.binding / "teardown.json").exists(), "a killed owner cannot record; the record belongs to the next run"
    current = json.loads((case.binding / "pid").read_text())
    assert current["client"] == first["client"] and current["peer"] == first["peer"]
    assert current["enroller"] != first["enroller"] and current["epoch"] != first["epoch"]
    await refuse_old_epoch()
    await case.send(proc, {"rogerOwner": "terminate"})
    report = await wait_for(lambda: json.loads((case.binding / "teardown.json").read_text())
                            if not (case.binding / "sock").exists() else None)
    assert report and report["reason"] == "terminate"
    prior = report["previous"]
    assert prior["epoch"] == first["epoch"] and prior["outcome"] == "interrupted-uncertain", prior
    assert prior["child"]["pid"] == case.ident["pid"] and prior["revoked"]["generation"] == 1
    assert prior["leader_identity_matches"] is True
    if sys.platform == "linux" and prior["orphan"] == "leader-exited":
        assert not alive(case.ident), "reported exit of a live orphan"
    else:
        assert prior["orphan"] == "unconfirmed", prior
        case.cleanup()
    print("stale: stable client, retired lease, rotated epoch and enroller", prior["orphan"])


async def out_of_group():
    case = await start_owner(ROOT / "out-of-group", "grandchild-setsid")
    grandchild = await wait_for(lambda: next((r["identity"] for r in journal(ROOT / "out-of-group") if r["event"] == "grandchild"), None))
    proc, q, sid = await case.bootstrap()
    await case.send(proc, dict(jsonrpc="2.0", id=5, method="session/close", params=dict(sessionId=sid)))
    await case.reply(q, 5)
    code, record = await case.finish()
    await asyncio.sleep(0.3)
    assert code == 0 and record["reason"] == "close-acked", (code, record)
    assert record["signals_sent"] == [] and record["exit"] == {"code": 0}, record
    assert record["group_empty_after"] is True, record
    assert record["descendants_outside_group"] == "not-checked", record
    assert alive(grandchild), "descendant outside the group should survive the group reap"
    os.kill(grandchild["pid"], signal.SIGKILL)
    print("out-of-group: group empty, surviving descendant reported as not-checked")


async def terminate_active():
    case = await start_owner(ROOT / "terminate-active", "stubborn", DONOR_GATE_PROMPT="1")
    proc, q, sid = await case.bootstrap()
    await case.send(proc, dict(jsonrpc="2.0", id=4, method="session/prompt", params=dict(sessionId=sid, prompt=[dict(type="text", text="held")])))
    assert await wait_for(lambda: "session/prompt" in methods(ROOT / "terminate-active")), "prompt not dispatched"
    await case.send(proc, {"rogerOwner": "terminate"})
    code, record = await case.finish()
    await case.reply(q, 4, timeout=1)
    assert code == 0 and record["reason"] == "terminate", (code, record)
    assert record["teardown_requests"] == [], record
    assert record["inflight_at_teardown"] == 1, record
    assert record["signals_sent"] == (["TERMINATE_JOB"] if os.name == "nt" else ["TERM"]), record
    native = methods(ROOT / "terminate-active")
    assert "session/cancel" not in native and "session/close" not in native, native
    print("terminate-active: no cancel or close sent, in-flight count recorded")


async def close_error():
    case = await start_owner(ROOT / "close-error", "close-error")
    proc, q, sid = await case.bootstrap()
    await case.send(proc, dict(jsonrpc="2.0", id=5, method="session/close", params=dict(sessionId=sid)))
    reply = await case.reply(q, 5)
    assert reply and reply["jsonrpc"] == "2.0" and reply["error"]["code"] == -32002, reply
    code, record = await case.finish()
    assert code == 0 and record["reason"] == "close-error", (code, record)
    assert record["close_settled"] == "error" and record["signals_sent"] == [], record
    print("close-error: error reply settles the close, donor exited on EOF")


async def close_pipelined():
    case = await start_owner(ROOT / "close-pipelined", "config-gate")
    proc, q, sid = await case.bootstrap()
    await case.send(proc, dict(jsonrpc="2.0", id=4, method="session/set_config_option", params=dict(sessionId=sid, configId="x", value="y")))
    await case.send(proc, dict(jsonrpc="2.0", id=5, method="session/close", params=dict(sessionId=sid)))
    await asyncio.sleep(0.5)
    (ROOT / "close-pipelined" / "release-config").write_text("1")
    assert await case.reply(q, 4) == {"jsonrpc": "2.0", "id": 4, "result": {}}, "config reply lost"
    assert await case.reply(q, 5) == {"jsonrpc": "2.0", "id": 5, "result": {}}, "close reply lost"
    code, record = await case.finish()
    assert code == 0 and record["reason"] == "close-acked" and record["signals_sent"] == [], (code, record)
    print("close-pipelined: an earlier reply does not settle the close")


async def terminate_handshake():
    case = await start_owner(ROOT / "terminate-handshake")
    run = json.loads((case.binding / "pid").read_text())
    token = (case.binding / "token").read_text().strip()
    reader, writer = await asyncio.open_unix_connection(str(case.binding / "sock"))
    writer.write((json.dumps(dict(rogerOwner="terminate", token=token, epoch=run["epoch"],
                                  profile=run["profile"])) + "\n").encode())
    await writer.drain()
    assert json.loads(await asyncio.wait_for(reader.readline(), 5))["rogerOwner"] == "rejected"
    writer.close()
    await writer.wait_closed()
    assert case.proc.returncode is None, "a bearer alone terminated the owner"
    control = await asyncio.create_subprocess_exec(
        ROGER, "acpx", "owner", "--terminate", "--key", KEY, "--config", str(case.config),
        "--state", str(case.binding.parent.parent), env=case.env, stderr=asyncio.subprocess.PIPE)
    _, stderr = await asyncio.wait_for(control.communicate(), 8)
    assert control.returncode == 0, stderr
    code, record = await case.finish(timeout=8)
    assert code == 0 and record["reason"] == "terminate", (code, record)
    assert record["signals_sent"] == [] and record["exit"] == {"code": 0}, record
    print("terminate-handshake: donor exited on EOF, nothing signalled")


async def parallel_bindings():
    # Same key, config, state root, workspace, and donor-reported session ID.
    # Only the explicit binding name distinguishes these connections.
    root = ROOT / "n"
    config = write_config(root)
    state = root / "state"
    env = dict(os.environ, DONOR_ROOT=str(root), DONOR_WORK=str(root / "work"),
               DONOR_MODE="", XDG_STATE_HOME=str(state))
    cases = [Case(None, None, None, config, env, root) for _ in range(4)]
    for i, case in enumerate(cases):
        case.slot = f"connection-{i}"
    sessions = await asyncio.gather(*(case.bootstrap() for case in cases))
    assert len({sid for _, _, sid in sessions}) == 1
    base = state / "roger-acp"
    owners = [json.loads(p.read_text()) for p in base.glob("owner/*/pid")]
    for field in ["pid", "client", "enroller", "profile", "epoch"]:
        assert len({row[field] for row in owners}) == len(cases), (field, owners)
    assert len(list(base.glob("clients/*/client.redb"))) == len(cases)
    assert len(list(base.glob("clients/*/synthesis/receipts/*"))) == len(cases)
    duplicate, _ = await cases[0].attach()
    assert await asyncio.wait_for(duplicate.wait(), 5) == 2
    assert b"writer held" in await duplicate.stderr.read()

    async def close(i):
        proc, q, sid = sessions[i]
        await cases[i].send(proc, dict(jsonrpc="2.0", id=3, method="session/close", params=dict(sessionId=sid)))
        assert (await cases[i].reply(q, 3))["result"] == {}
        assert await asyncio.wait_for(proc.wait(), 5) == 0

    await close(0)
    assert await wait_for(lambda: len(list(base.glob("owner/*/sock"))) == 3)
    assert sum(alive(row) for row in owners) >= 3
    await asyncio.gather(*(close(i) for i in range(1, len(cases))))
    assert await wait_for(lambda: not list(base.glob("owner/*/sock")))
    records = [json.loads(p.read_text()) for p in base.glob("owner/*/teardown.json")]
    assert len(records) == len(cases)
    assert len({r["child"]["pid"] for r in records}) == len(cases)
    assert all(r["reason"] == "close-acked" and r["generations"] == 1 for r in records)
    print("parallel: four owners, clients, leases, databases, donors and close records")


async def main():
    if os.name == "nt":
        cases = [("forced-job", forced_job)]
    else:
        cases = [("forced-term", forced_term), ("forced-kill", forced_kill),
                 ("signal", owner_signal), ("stale", stale_binding), ("out-of-group", out_of_group),
                 ("terminate-handshake", terminate_handshake)]
    cases.extend([("parallel", parallel_bindings), ("close-timeout", close_timeout), ("terminate-active", terminate_active),
                  ("close-error", close_error), ("close-pipelined", close_pipelined)])
    for name, case in cases:
        directory = ROOT / name
        for path in directory.glob("release-*"):
            path.unlink()
        await case()
    print("VERDICT: PASS")



if __name__ == "__main__":
    asyncio.run(asyncio.wait_for(main(), timeout=180))
