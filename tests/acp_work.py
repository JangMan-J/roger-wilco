"""Public ACP trace with a recording peer and two independently stoppable processes."""
import base64
import json
import os
import subprocess
import sys
import tempfile
from contextlib import ExitStack
from pathlib import Path
from threading import Timer


def emit(out, **frame):
    print(json.dumps(dict(jsonrpc="2.0", **frame)), file=out, flush=True)


def worker(key):
    for command in sys.stdin.buffer:
        if command == b"stop\n":
            sys.stdout.buffer.write(b"stopped\n")
            return 23
        sys.stdout.buffer.write(f"{key}:{os.getpid()}:".encode() + command)


def peer(stack):
    seen, children, output = [], {}, {}

    def report(key):
        child = children[key]
        update = dict(sessionUpdate="terminal_update", terminalId=key,
                      output=dict(data=base64.b64encode(output[key]).decode()))
        if child.returncode is None:
            update["capabilities"] = dict(cancel={})
        else:
            update["exitStatus"] = dict(exitCode=child.returncode)
        emit(sys.stdout, method="session/update", params=dict(sessionId="b", update=update))

    def ping(key, command):
        child = children[key]
        child.stdin.write(command)
        child.stdin.flush()
        data = child.stdout.readline()
        assert data, (key, command)
        output[key] = output.get(key, b"") + data
        report(key)

    def background():
        running = [dict(type="terminal", terminalId=key)
                   for key, child in children.items() if child.returncode is None]
        emit(sys.stdout, method="session/update", params=dict(sessionId="b", update=dict(
            sessionUpdate="state_update", state=os.environ["ACP_STOP_STATE"], background=running)))

    for line in sys.stdin:
        frame = json.loads(line)
        method, p = frame["method"], frame["params"]
        meta = p.get("_meta", {})
        result = {}
        if method == "initialize":
            result = dict(protocolVersion=2, info=dict(name="fixture", version="1"),
                          capabilities=dict(session=dict(fork={}, delete={}, archive={})))
        elif method == "session/new":
            if meta.get("fail"):
                emit(sys.stdout, id=frame["id"], error=dict(code=-32002, message="missing", data=dict(sessionId=p.get("sessionId", "ghost"))))
                continue
            result = dict(sessionId=meta["name"])
        elif method == "session/resume" and meta.get("fail"):
            emit(sys.stdout, id=frame["id"], error=dict(code=-32002, message="missing", data=dict(sessionId=p["sessionId"])))
            continue
        elif method == "session/resume" and meta.get("park"):
            # Receive a second overlapping resume check before finishing this one.
            other = json.loads(sys.stdin.readline())
            assert other["method"] == "session/list", other
            emit(sys.stdout, method="session/update", params=dict(
                sessionId=p["sessionId"], update=dict(sessionUpdate="replay_complete")))
            emit(sys.stdout, method="session/update", params=dict(
                sessionId=p["sessionId"], update=dict(sessionUpdate="state_update", state=os.environ["ACP_STOP_STATE"], background=[])))
            emit(sys.stdout, id=frame["id"], result={})
            emit(sys.stdout, id=other["id"], result=dict(sessions=[], _meta=dict(seen=seen)))
            continue
        elif method == "session/list":
            result = dict(sessions=[], _meta=dict(seen=seen))
            if meta.get("start"):
                for key in ("target", "sibling"):
                    child = stack.enter_context(subprocess.Popen(
                        [sys.executable, "-I", "-u", __file__, "--worker", key],
                        stdin=subprocess.PIPE, stdout=subprocess.PIPE))
                    stack.callback(child.kill)  # On failure kill before Popen.__exit__ waits.
                    children[key] = child
                    ping(key, b"ready\n")
                background()
                result["_meta"]["pids"] = {key: child.pid for key, child in children.items()}
        elif method == "terminal/cancel" and p["sessionId"] == "b":
            key = p["terminalId"]
            child = children[key]
            assert child.returncode is None, key
            tail, _ = child.communicate(b"stop\n")
            output[key] += tail
            report(key)
            background()
        elif method == "session/resume" and p["sessionId"] == "b":
            report("target")
            emit(sys.stdout, method="session/update", params=dict(
                sessionId="b", update=dict(sessionUpdate="replay_complete")))
            ping("sibling", b"alive\n")
            background()
        elif method == "session/delete" and p["sessionId"] == "b":
            sibling = children["sibling"]
            sibling.communicate()
            assert sibling.returncode == 0
        elif method == "session/fork":
            result = dict(sessionId="fork")
        if method in ("tool_call/cancel", "terminal/cancel", "session/cancel", "session/rewind", "session/fork"):
            seen.append(frame.get("id"))
        for sid, update in meta.get("events", []):
            emit(sys.stdout, method="session/update", params=dict(sessionId=sid, update=update))
        if "id" in frame:
            emit(sys.stdout, id=frame["id"], result=result)


def trace(proc):
    serial, expected, updates = 0, [], []

    def call(method, events=(), error=None, **p):
        nonlocal serial
        updates.clear()
        serial += 1
        if events:
            p["_meta"] = dict(events=events)
        emit(proc.stdin, id=serial, method=method, params=p)
        if method in ("terminal/cancel", "tool_call/cancel", "session/rewind", "session/fork") and error in (None, -32603):
            expected.append(serial)
        while True:
            reply = json.loads(proc.stdout.readline())
            if "id" in reply:
                break
            assert reply["method"] == "session/update", reply
            updates.append(reply["params"])
        assert reply["id"] == serial, reply
        if error is None:
            assert "result" in reply, reply
            return reply["result"]
        assert reply.get("error", {}).get("code") == error, (method, error, reply)
        if error == -32002:
            assert reply["error"]["data"]["sessionId"] == p["sessionId"]

    def push(*events):
        got = call("session/list", events)["_meta"]["seen"]
        assert got == expected, (got, expected)

    def tool(sid="a", key="x", **patch):
        return sid, dict(sessionUpdate="tool_call_update", toolCallId=key, **patch)

    def terminal(sid="a", **patch):
        return sid, dict(sessionUpdate="terminal_update", terminalId="x", **patch)

    def cursor(key, anchor=None, **patch):
        if anchor:
            patch["anchor"] = dict(type="tool_call", toolCallId=anchor, position="before")
        return "a", dict(sessionUpdate="cursor_update", cursorId=key, **patch)

    def stop(sid="a", key="x", error=None):
        call("tool_call/cancel", sessionId=sid, toolCallId=key, error=error)

    def rewind(key, error=None, events=()):
        call("session/rewind", events, error, sessionId="a", cursorId=key)

    grant = {"cancel": {}}
    allow = {"rewind": {}, "fork": {}}
    done = os.environ["ACP_STOP_STATE"]
    call("initialize", protocolVersion=2, info=dict(name="host", version="1"),
         capabilities=dict(session=dict(rewind={})))
    for sid in ("a", "b"):
        call("session/new", cwd=os.getcwd(), _meta=dict(name=sid))
    push(tool(capabilities=grant), terminal(), tool("b"), tool(title="patched"))
    stop("b", error=-32602)
    call("terminal/cancel", sessionId="a", terminalId="x", error=-32602)
    stop()
    push(tool(capabilities=None), terminal(capabilities=grant), terminal(capabilities=None))
    call("terminal/cancel", sessionId="a", terminalId="x", error=-32602)
    push(terminal(capabilities=grant), terminal(command="run"),
         tool("b", capabilities=grant))
    stop(error=-32602)
    call("terminal/cancel", sessionId="a", terminalId="x")
    push(terminal(exitStatus={}), terminal(capabilities=grant), tool(capabilities=grant),
         ("a", dict(sessionUpdate="state_update", state=done, background=[dict(type="tool_call", toolCallId="x")])))
    call("terminal/cancel", sessionId="a", terminalId="x", error=-32602)
    stop()
    push(tool(status="completed"), tool(capabilities=grant), ("a", dict(sessionUpdate="state_update", state=done, background=[])))
    stop(error=-32602)
    push(tool(key="keep", capabilities=grant), tool(key="cut", capabilities=grant),
         tool(key="later", capabilities=grant), cursor("later", "later", capabilities=allow),
         cursor("point", "cut", capabilities=allow), cursor("point", capabilities={}))
    rewind("point", -32602)
    push(cursor("point", capabilities={"fork": {}}))
    rewind("point", -32602)
    push(cursor("point", capabilities=allow), cursor("point"))
    call("session/rewind", sessionId="b", cursorId="point", error=-32602)
    call("session/fork", sessionId="a", cursorId="point", cwd=os.getcwd())
    stop("fork", "keep", -32602)
    rewind("point", -32603)  # Success without the required update is not a rewind.
    rewind("point", events=[("a", dict(sessionUpdate="session_rewound", cursorId="point"))])
    rewind("point", -32602)
    rewind("later", -32602)
    stop(key="later", error=-32602)
    stop(key="keep")
    push(cursor("kept", "keep", capabilities=allow),
         ("a", dict(sessionUpdate="session_rewound", cursorId="kept")))
    rewind("kept", -32602)
    stop(key="keep", error=-32602)
    push(tool(key="other", capabilities=grant))
    replay = [tool(key="old", capabilities=grant), cursor("history", "old", capabilities=allow),
              ("a", dict(sessionUpdate="replay_complete")), terminal(capabilities=grant),
              ("a", dict(sessionUpdate="subagent_update", sessionId="child")),
              tool("child", capabilities=grant), ("child", dict(sessionUpdate="replay_complete")),
              ("a", dict(sessionUpdate="state_update", state=done, background=[dict(type="terminal", terminalId="x")]))]
    call("session/resume", replay, sessionId="a", cwd=os.getcwd(), replayFrom=dict(type="start"))
    stop(key="other", error=-32602)
    stop(key="old", error=-32602)
    stop("child", error=-32602)
    emit(proc.stdin, method="session/cancel", params=dict(sessionId="child"))
    push()  # Child was announced but never granted session cancellation.
    call("session/delete", sessionId="child", error=-32602)
    call("session/close", sessionId="child", error=-32602)
    call("terminal/cancel", sessionId="a", terminalId="x")
    push(("a", dict(sessionUpdate="subagent_update", sessionId="child")), tool("child", capabilities=grant))
    stop("child")
    push(("a", dict(sessionUpdate="subagent_update", sessionId="child", capabilities=grant)))
    emit(proc.stdin, method="session/cancel", params=dict(sessionId="child"))
    expected.append(None)
    push(("a", dict(sessionUpdate="subagent_update", sessionId="child", capabilities={})))
    emit(proc.stdin, method="session/cancel", params=dict(sessionId="child"))
    call("session/cancel", sessionId="child", error=-32602)
    push(("a", dict(sessionUpdate="subagent_update", sessionId="child", capabilities=grant)))
    call("session/cancel", sessionId="child")
    expected.append(None)
    push(("a", dict(sessionUpdate="subagent_update", sessionId="child", capabilities=None)))
    emit(proc.stdin, method="session/cancel", params=dict(sessionId="child"))
    call("session/cancel", sessionId="child", error=-32602)
    push()
    # A replayed cursor is current, unlike the replayed cancel grant refused above.
    rewind("history", events=[("a", dict(sessionUpdate="session_rewound", cursorId="history"))])
    rewind("history", -32602)
    # A silent resume keeps the cursors, but no cancel grant and no child.
    rewound = lambda key: [("a", dict(sessionUpdate="session_rewound", cursorId=key))]
    settled = ("a", dict(sessionUpdate="state_update", state=done, background=[]))
    push(tool(key="s0", capabilities=grant), cursor("c0", "s0", capabilities=allow),
         ("a", dict(sessionUpdate="subagent_update", sessionId="mid")),
         tool(key="s1", capabilities=grant), cursor("c1", "s1", capabilities=allow))
    call("session/resume", sessionId="a", cwd=os.getcwd(), _meta={"fail": True}, error=-32002)
    stop(key="s0")  # The refused resume changed nothing.
    call("session/resume", [settled], sessionId="a", cwd=os.getcwd())
    stop(key="s0", error=-32602)
    stop("mid", error=-32002)
    # New work goes after the kept entities, also where a child stood between them.
    push(tool(key="s2", capabilities=grant), cursor("c2", "s2", capabilities=allow),
         tool(key="s1", capabilities=grant))
    rewind("c2", events=rewound("c2"))
    stop(key="s1")
    rewind("c2", -32602)
    call("session/resume", [settled], sessionId="a", cwd=os.getcwd())
    push(cursor("c2", capabilities=allow))
    rewind("c2", -32602)  # Nor does a silent resume revive an invalid cursor.
    rewind("c1", events=rewound("c1"))
    # Failed resume on an unknown session must not leave a cancellable binding.
    call("session/resume", sessionId="ghost", cwd=os.getcwd(), _meta={"fail": True}, error=-32002)
    emit(proc.stdin, method="session/cancel", params=dict(sessionId="ghost"))
    stop("ghost", error=-32002)
    push()
    # Overlapping replay resume while replay sync is pending must be refused locally.
    serial += 1
    parked_id = serial
    emit(proc.stdin, id=parked_id, method="session/resume",
         params=dict(sessionId="a", cwd=os.getcwd(), replayFrom=dict(type="start"), _meta=dict(park=True)))
    serial += 1
    overlap_id = serial
    emit(proc.stdin, id=overlap_id, method="session/resume",
         params=dict(sessionId="a", cwd=os.getcwd(), replayFrom=dict(type="start")))
    overlap_reply = json.loads(proc.stdout.readline())
    assert overlap_reply["id"] == overlap_id and overlap_reply["error"]["code"] == -32600, overlap_reply
    serial += 1
    list_id = serial
    emit(proc.stdin, id=list_id, method="session/list", params={})
    done_frames = []
    while len(done_frames) < 2:
        msg = json.loads(proc.stdout.readline())
        if "id" in msg:
            done_frames.append(msg)
    assert {m["id"] for m in done_frames} == {parked_id, list_id}, done_frames
    rewind("c0", -32602)  # A replay starts over, and did not announce this one.
    # Replayed session_rewound must invalidate the rewound cursor against anchorless patches.
    call("session/resume", [tool(key="r1", capabilities=grant), cursor("rcut", "r1", capabilities=allow),
         ("a", dict(sessionUpdate="session_rewound", cursorId="rcut")),
         ("a", dict(sessionUpdate="replay_complete")),
         cursor("rcut", capabilities=allow),
         ("a", dict(sessionUpdate="state_update", state=done, background=[]))],
         sessionId="a", cwd=os.getcwd(), replayFrom=dict(type="start"))
    rewind("rcut", -32602)
    # Pipelined duplicate session/rewind for the same cursor must reject the second before dispatch.
    push(tool(key="p1", capabilities=grant), cursor("pcut", "p1", capabilities=allow))
    serial += 1
    r1_id = serial
    expected.append(r1_id)
    serial += 1
    r2_id = serial
    emit(proc.stdin, id=r1_id, method="session/rewind", params=dict(
        sessionId="a", cursorId="pcut", _meta=dict(events=[("a", dict(sessionUpdate="session_rewound", cursorId="pcut"))])))
    emit(proc.stdin, id=r2_id, method="session/rewind", params=dict(sessionId="a", cursorId="pcut"))
    seen_rewinds = {}
    while len(seen_rewinds) < 2:
        msg = json.loads(proc.stdout.readline())
        if "id" in msg:
            seen_rewinds[msg["id"]] = msg
    assert "result" in seen_rewinds[r1_id], seen_rewinds
    assert seen_rewinds[r2_id].get("error", {}).get("code") == -32602, seen_rewinds
    push()
    call("session/resume", [tool(key="fresh", capabilities=grant),
         ("a", dict(sessionUpdate="subagent_update", sessionId="new-child")),
         tool("new-child", capabilities=grant),
         ("a", dict(sessionUpdate="state_update", state=done, background=[dict(type="tool_call", toolCallId="fresh")]))],
         sessionId="a", cwd=os.getcwd())
    stop(key="fresh")
    stop("new-child")
    call("terminal/cancel", sessionId="a", terminalId="x", error=-32602)
    stop("child", error=-32002)
    push(("a", dict(sessionUpdate="subagent_update", sessionId="child")), tool("child", capabilities=grant))
    call("session/close", sessionId="a")
    stop("child", error=-32002)
    stop("new-child", error=-32002)
    stop("a", error=-32002)
    stop("b")
    call("session/archive", sessionId="fork")
    stop("fork", error=-32002)

    # Check the process, not just admission. PID-bearing output comes from
    # each worker, including a fresh reply from the sibling after cancellation.
    def outputs():
        rows = {}
        for event in updates:
            row = event["update"]
            if row["sessionUpdate"] == "terminal_update":
                key = row["terminalId"]
                assert event["sessionId"] == "b" and key not in rows, event
                rows[key] = (base64.b64decode(row["output"]["data"], validate=True), row.get("exitStatus"))
        return rows

    def running(*keys):
        snapshot = updates[-1]["update"]
        assert snapshot["sessionUpdate"] == "state_update" and snapshot["state"] == done, updates
        assert snapshot["background"] == [dict(type="terminal", terminalId=key) for key in keys], updates

    started = call("session/list", _meta={"start": True})["_meta"]
    before = outputs()
    assert set(before) == {"target", "sibling"}, before
    running("target", "sibling")
    pids = started["pids"]
    assert pids["target"] != pids["sibling"]
    for key, pid in pids.items():
        assert before[key] == (f"{key}:{pid}:ready\n".encode(), None), before

    result = call("terminal/cancel", sessionId="b", terminalId="target")
    assert result == {}, result
    stopped = (before["target"][0] + b"stopped\n", {"exitCode": 23})
    assert outputs() == {"target": stopped}, updates
    running("sibling")
    call("terminal/cancel", sessionId="b", terminalId="target", error=-32602)
    assert not updates, updates
    push()  # The peer's request log excludes the late retry.
    call("session/resume", sessionId="b", cwd=os.getcwd(), replayFrom=dict(type="start"))
    assert outputs() == {"target": stopped,
                         "sibling": (before["sibling"][0] + f"sibling:{pids['sibling']}:alive\n".encode(), None)}, updates
    assert [u["update"]["sessionUpdate"] for u in updates] == [
        "terminal_update", "replay_complete", "terminal_update", "state_update"]
    running("sibling")
    call("session/delete", sessionId="b")
    stop("b", error=-32002)
    push()


if __name__ == "__main__":
    if sys.argv[1] == "--worker":
        sys.exit(worker(sys.argv[2]))
    elif sys.argv[1] == "--peer":
        with ExitStack() as stack:
            peer(stack)
    else:
        with tempfile.TemporaryDirectory() as tmp:
            env = {**os.environ, "HOME": tmp, "XDG_STATE_HOME": tmp, "XDG_CONFIG_HOME": tmp,
                   "XDG_CACHE_HOME": tmp, "XDG_DATA_HOME": tmp, "XDG_RUNTIME_DIR": tmp}
            binary = Path(sys.argv[1]).resolve()
            with subprocess.Popen([binary, "acp", "agent", "--", sys.executable, "-I", __file__, "--peer"],
                                  stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True, cwd=tmp, env=env) as proc:
                deadline = Timer(15, proc.kill)
                deadline.start()
                try:
                    trace(proc)
                finally:
                    proc.stdin.close()
                    try:
                        status = proc.wait()
                    finally:
                        deadline.cancel()
                        deadline.join()
                assert status == 0
