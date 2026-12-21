#!/usr/bin/env python3
"""Synthetic v1 or v2 ACP donor. Real process; logs identity and setup counts.
Stays alive until its stdin EOFs (owner close/terminate). First prompt pauses
mid-prompt on gate files so a client can detach while work is in flight.

Teardown modes, selected with DONOR_MODE, for the teardown record tests:
- default: exits on stdin EOF, answers a close with an empty result.
- "stubborn": ignores stdin EOF; a handler logs SIGTERM and exits 143.
- "stubborn-ignore-term": as above and ignores SIGTERM (only SIGKILL ends it).
- "close-error": answers a close with -32002.
- "config-gate": holds a config reply until the file `release-config` reads 1.
- "grandchild-inherit": forks a child that keeps the inherited stdout pipe open.
- "grandchild-setsid": forks a child in its own session and process group.
DONOR_CLOSE_SILENT=1 leaves a close unanswered. DONOR_GATE_PROMPT=1 holds the
prompt's reply until `release-prompt` reads 1."""
import json, os, signal, sys, time
from pathlib import Path
from identity import identity

ROOT = Path(os.environ["DONOR_ROOT"])
WORK = os.environ["DONOR_WORK"]
MODE = os.environ.get("DONOR_MODE", "")
SESSION = "native-session-1"
JOURNAL = ROOT / "donor.jsonl"

def journal(event, **kw):
    with JOURNAL.open("a") as f:
        f.write(json.dumps(dict(event=event, t=time.time(), **kw)) + "\n")

def on_term(signum, frame):
    journal("signal", sig=signum)
    sys.exit(143)

signal.signal(signal.SIGTERM, on_term)
if MODE == "stubborn-ignore-term":
    signal.signal(signal.SIGTERM, signal.SIG_IGN)
journal("start", identity=identity(os.getpid()), mode=MODE)

if MODE == "stubborn-job":
    import subprocess
    worker = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(180)"])
    journal("grandchild", identity=identity(worker.pid))

if MODE in ("grandchild-inherit", "grandchild-setsid"):
    pid = os.fork()
    if pid == 0:
        if MODE == "grandchild-setsid":
            os.setsid()
        signal.signal(signal.SIGTERM, on_term)
        journal("grandchild", identity=identity(os.getpid()))
        if MODE == "grandchild-setsid":
            os.dup2(os.open(os.devnull, os.O_WRONLY), 1)
        while True:
            time.sleep(1)
    journal("spawned", pid=pid)

def send(obj):
    journal("tx", frame=obj)
    sys.stdout.write(json.dumps(obj) + "\n"); sys.stdout.flush()

def reply(rid, result):
    send(dict(jsonrpc="2.0", id=rid, result=result))

def chunk(text):
    send(dict(jsonrpc="2.0", method="session/update", params=dict(
        sessionId=SESSION, update=dict(sessionUpdate="agent_message_chunk",
        content=dict(type="text", text=text)))))

def choices(level):
    key = "configId" if native else "id"
    return [{key: "effort", "category": "thought_level", "type": "select", "name": "Reasoning effort",
             "currentValue": level, "options": [dict(name=v, value=v) for v in ("low", "high")]}]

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
        native = MODE in ("native-v2", "sparse-v2") and params.get("protocolVersion") == 2
        if native:
            caps = {} if MODE == "sparse-v2" else dict(session=dict(prompt=dict(image={}), mcp=dict(http={})))
            reply(rid, dict(protocolVersion=2, info=dict(name="synthetic-donor", version="2"), capabilities=caps))
        else:
            reply(rid, dict(protocolVersion=1, authMethods=[],
                agentInfo=dict(name="synthetic-donor", version="1"),
                agentCapabilities=dict(sessionCapabilities=dict(close=True))))
    elif method == "session/new":
        counts["session_new"] += 1
        assert params.get("cwd") == WORK, f"cwd {params.get('cwd')} != {WORK}"
        setup = dict(sessionId=SESSION)
        if MODE in ("continuity", "native-v2", "sparse-v2"):
            setup["configOptions"] = choices("low")
        reply(rid, setup)
    elif method == "session/prompt":
        counts["prompt"] += 1
        if os.environ.get("DONOR_GATE_PROMPT") == "1":
            gate("release-prompt")
        assert params.get("sessionId") == SESSION
        text = "".join(b.get("text", "") for b in params.get("prompt", []) if b.get("type") == "text")
        if native:
            reply(rid, dict(messageId="native:" + params["idempotencyKey"]))
        if first_prompt:
            first_prompt = False
            chunk("before EOF; ")
            gate("release-detached")
            if MODE == "sparse-v2":
                send(dict(jsonrpc="2.0", method="session/update", params=dict(sessionId=SESSION,
                    update=dict(sessionUpdate="config_option_update", configOptions=choices("high")))))
            cmd = dict(name="compact", description="Compact the conversation")
            if native:
                cmd["type"] = "command"
            send(dict(jsonrpc="2.0", method="session/update", params=dict(sessionId=SESSION,
                update=dict(sessionUpdate="available_commands_update", availableCommands=[cmd]))))
            send(dict(jsonrpc="2.0", method="session/update", params=dict(sessionId="another-session",
                update=dict(sessionUpdate="config_option_update", configOptions=[]))))
            chunk("while detached; ")
            gate("release-completion")
            chunk("completed once.")
        else:
            chunk(f"echo:{text}")
        if native:
            send(dict(jsonrpc="2.0", method="session/update", params=dict(
                sessionId=SESSION, update=dict(sessionUpdate="state_update", state="idle", stopReason="end_turn"))))
        else:
            reply(rid, dict(stopReason="end_turn"))
    elif method == "session/close":
        counts["close"] += 1
        if os.environ.get("DONOR_CLOSE_SILENT") == "1":
            journal("close-silent")
        elif MODE == "close-error":
            send(dict(jsonrpc="2.0", id=rid, error=dict(code=-32002, message="Resource not found")))
        else:
            reply(rid, {})
    elif method in ("session/set_config_option", "session/set_mode"):
        if MODE == "config-gate":
            gate("release-config")
        if params.get("configId") == "effort":
            assert params.get("type") == ("id" if native else None)
            reply(rid, dict(configOptions=choices(params["value"])))
        else:
            reply(rid, {})
    elif rid is not None:
        reply(rid, {})
    # notifications ignored
journal("stdin-eof", counts=counts)
if MODE.startswith("stubborn"):
    while True:
        time.sleep(1)
journal("exit")
(ROOT / "counts.json").write_text(json.dumps(counts))