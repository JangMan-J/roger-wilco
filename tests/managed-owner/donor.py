#!/usr/bin/env python3
"""Synthetic native v1 ACP donor. Real process; logs identity and setup counts.
Stays alive until its stdin EOFs (owner close/terminate). First prompt pauses
mid-turn on gate files so a client can detach while work is in flight."""
import json, os, sys, time
from pathlib import Path

ROOT = Path(os.environ["DONOR_ROOT"])
WORK = os.environ["DONOR_WORK"]
SESSION = "native-session-1"
JOURNAL = ROOT / "donor.jsonl"

def identity(pid):
    fields = Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()
    return dict(pid=pid, start_ticks=int(fields[19]), ppid=int(fields[1]), pgid=int(fields[2]))

def journal(event, **kw):
    with JOURNAL.open("a") as f:
        f.write(json.dumps(dict(event=event, t=time.time(), **kw)) + "\n")

def send(obj):
    journal("tx", frame=obj)
    sys.stdout.write(json.dumps(obj) + "\n"); sys.stdout.flush()

def reply(rid, result):
    send(dict(jsonrpc="2.0", id=rid, result=result))

def chunk(text):
    send(dict(jsonrpc="2.0", method="session/update", params=dict(
        sessionId=SESSION, update=dict(sessionUpdate="agent_message_chunk",
        content=dict(type="text", text=text)))))

def gate(name):
    p = ROOT / name
    for _ in range(2000):
        if p.exists() and p.read_text().strip() == "1":
            return
        time.sleep(0.01)
    raise RuntimeError(f"gate {name} never released")

counts = dict(initialize=0, session_new=0, prompt=0, close=0)
journal("start", identity=identity(os.getpid()))
first_prompt = True
for raw in sys.stdin:
    raw = raw.strip()
    if not raw:
        continue
    frame = json.loads(raw)
    journal("rx", frame=frame)
    method = frame.get("method")
    params = frame.get("params", {}) or {}
    rid = frame.get("id")
    if method == "initialize":
        counts["initialize"] += 1
        assert params.get("protocolVersion") == 1, f"expected v1, got {params}"
        reply(rid, dict(protocolVersion=1, authMethods=[],
            agentInfo=dict(name="synthetic-donor", version="1"),
            agentCapabilities=dict(sessionCapabilities=dict(close=True))))
    elif method == "session/new":
        counts["session_new"] += 1
        assert params.get("cwd") == WORK, f"cwd {params.get('cwd')} != {WORK}"
        reply(rid, dict(sessionId=SESSION))
    elif method == "session/prompt":
        counts["prompt"] += 1
        assert params.get("sessionId") == SESSION
        text = "".join(b.get("text", "") for b in params.get("prompt", []) if b.get("type") == "text")
        if first_prompt:
            first_prompt = False
            chunk("before EOF; ")
            gate("release-detached")
            chunk("while detached; ")
            gate("release-completion")
            chunk("completed once.")
            reply(rid, dict(stopReason="end_turn"))
        else:
            chunk(f"echo:{text}")
            reply(rid, dict(stopReason="end_turn"))
    elif method == "session/close":
        counts["close"] += 1
        reply(rid, {})
    elif method in ("session/set_config_option", "session/set_mode"):
        reply(rid, {})
    elif rid is not None:
        reply(rid, {})
    # notifications ignored
journal("stdin-eof", counts=counts)
(ROOT / "counts.json").write_text(json.dumps(counts))