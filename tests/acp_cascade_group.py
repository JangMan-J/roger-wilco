"""python tests/acp_cascade_group.py <roger-binary>

The cascade donor is started in its own process group. A synthetic donor
fronts a child it never reaps; after the bridge ends (cleanly or on an error)
that child must be gone.
"""
import json
import os
import subprocess
import sys
import time

def serve():
    """Donor entry: start an unreaped child, answer the ACP bootstrap, drain stdin."""
    child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(600)"])
    with open(os.environ["ACP_TREE_PID"], "w") as out:
        out.write(str(child.pid))
    for line in sys.stdin:
        frame = json.loads(line)
        if frame.get("method") == "initialize":
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"protocolVersion": 1}})
        elif frame.get("method") == "session/new":
            emit({"jsonrpc": "2.0", "id": frame["id"], "result": {"sessionId": "bootstrap"}})
            break
    for line in sys.stdin:
        pass
    # Leaves without waiting for the child, as a frontend that fails to reap.
    os._exit(0)


def emit(frame):
    sys.stdout.write(json.dumps(frame) + "\n")
    sys.stdout.flush()


def alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def drive(binary, mode):
    root = os.environ["ACP_TREE_PID"] = os.path.join(
        __import__("tempfile").mkdtemp(prefix="acp-cascade-group-"), "child.pid"
    )
    child = subprocess.Popen(
        [binary, "acp", "cascade", "--", sys.executable, "-I", __file__, "--donor"],
        stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True,
    )

    def call(i, method, **params):
        child.stdin.write(json.dumps(
            {"jsonrpc": "2.0", "id": i, "method": method, "params": params}) + "\n")
        child.stdin.flush()

    def read_until(match):
        while True:
            line = child.stdout.readline()
            assert line, "adapter closed early"
            frame = json.loads(line)
            if match(frame):
                return frame

    call(1, "initialize", protocolVersion=2, info={"name": "probe", "version": "1"}, capabilities={})
    read_until(lambda f: f.get("id") == 1 and "method" not in f)
    call(2, "session/new", cwd="/work", mcpServers=[])
    # No language server is listening, so the cascade start fails; the donor
    # tree is what matters here.
    read_until(lambda f: f.get("id") == 2 and "method" not in f)
    if mode == "clean":
        child.stdin.close()
    else:
        # A frame the adapter cannot parse ends the bridge with an error.
        child.stdin.write("not json\n")
        child.stdin.flush()
        child.stdin.close()
    code = child.wait(timeout=30)
    with open(root) as recorded:
        grandchild = int(recorded.read())
    deadline = time.monotonic() + 5
    while alive(grandchild) and time.monotonic() < deadline:
        time.sleep(0.05)
    assert not alive(grandchild), f"{mode}: donor child {grandchild} survived the bridge"
    if mode == "clean":
        assert code == 0, code
    else:
        assert code != 0, code
    print("ok")


if __name__ == "__main__":
    if "--donor" in sys.argv[1:]:
        serve()
    else:
        drive(sys.argv[1], os.environ.get("ACP_TREE_MODE", "clean"))
