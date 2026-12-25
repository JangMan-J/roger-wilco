"""Exercise the public checker with synthetic transport traces, not a donor."""
import json
from pathlib import Path
import subprocess
import tempfile


def rpc(sender, **fields):
    return {"sender": sender, "frame": {"jsonrpc": "2.0", **fields}}


def update(tag, **fields):
    return rpc("agent", method="session/update",
               params=dict(sessionId="s", update=dict(sessionUpdate=tag, **fields)))


def exchange(method, params, result, *between, sender="client"):
    peer = {"client": "agent", "agent": "client", "conductor": "proxy", "proxy": "conductor"}
    return [rpc(sender, id=1, method=method, params=params), *between,
            rpc(peer[sender], id=1, result=result)]


def run(folder, *traces, expected=0):
    paths = []
    for i, trace in enumerate(traces):
        path = folder / f"{i}.jsonl"
        path.write_text("".join(json.dumps(msg) + "\n" for msg in trace))
        paths.append(path)
    p = subprocess.run(["uv", "run", Path(__file__).with_name("measure.py"), "--json", *paths],
                       capture_output=True, text=True)
    assert "private-marker" not in p.stdout + p.stderr
    if not p.stdout:
        raise AssertionError(p.stderr)
    report = json.loads(p.stdout)
    assert p.returncode == expected, [t["issues"] for t in report["connections"]]
    return report


def check(folder):
    client = dict(protocolVersion=2, info=dict(name="host", version="1"),
                  capabilities=dict(session=dict(rewind={}, promptSuggestions={}), elicitation=dict(url={})))
    agent = dict(protocolVersion=2, info=dict(name="bridge", version="1"),
                 authMethods=[dict(type="agent", methodId="login", name="Login")],
                 capabilities=dict(session=dict(title={}, fork={}, status={}, archive={}, delete={},
                                                options={}, mcp=dict(acp={})),
                                   auth=dict(status={}), providers={}, quota={}))
    init = exchange("initialize", client, agent)
    s = dict(sessionId="s")
    text = dict(type="text", text="private-marker")
    work = dict(**s, prompt=[text], idempotencyKey="key")
    receipt = dict(messageId="msg")
    setup = init + exchange("session/new", dict(cwd="/", mcpServers=[
        dict(type="acp", name="server", serverId="srv")]), s)
    mcp = dict(serverId="srv", requestId="i", method="tools/list")
    allowed = dict(cancel={})
    index = run(folder)
    settled = index["state_tags"]["IdleStateUpdate"]
    quiet = update("state_update", state=settled, background=[])
    info = update("session_info_update", title="title")
    cancel_child = rpc("client", method="session/cancel", params=dict(sessionId="child"))
    child = update("subagent_update", sessionId="child", capabilities=allowed)
    tool = update("tool_call_update", toolCallId="t", status="in_progress", capabilities=allowed)
    terminal = update("terminal_update", terminalId="term", capabilities=allowed)
    cursor = update("cursor_update", cursorId="pt", capabilities=dict(rewind={}),
                    anchor=dict(type="user_message", messageId="msg", position="after"))
    moved = update("cursor_update", cursorId="pt", capabilities=dict(rewind={}),
                   anchor=dict(type="user_message", messageId="replayed", position="after"))
    # Opposite-direction requests share ID 1; the string "1" is independent.
    prompt = exchange("session/prompt", work, receipt,
        rpc("client", id="1", method="session/list"),
        *exchange("mcp/message", mcp, dict(result=None),
                  rpc("client", method="mcp/message", params=mcp), sender="agent"),
        rpc("agent", id="1", result=dict(sessions=[])),
        update("user_message", **receipt))
    trace = [
        *setup, *prompt, *exchange("session/prompt", work, receipt),
        *exchange("auth/login", dict(methodId="login"), {}),
        *exchange("auth/status", {}, dict(state="authenticated")),
        rpc("agent", method="auth/status_update", params=dict(state="authenticated")),
        *exchange("providers/list", {}, dict(providers=[])),
        *exchange("providers/set", dict(providerId="p", apiType="vertex", baseUrl="https://example.org"), {}),
        *exchange("providers/disable", dict(providerId="p"), {}),
        *exchange("quota/status", {}, dict(pools=[])),
        rpc("agent", method="quota/status_update", params=dict(pools=[])),
        *exchange("session/options", dict(cwd="/"), {}),
        *exchange("session/set_title", dict(**s, title="title"), dict(title="title"), info),
        *exchange("session/status", s, dict(status="open")),
        *exchange("session/fork", dict(**s, cwd="/"), dict(sessionId="fork")),
        *exchange("session/request_permission", dict(**s, title="Permit?", options=[
            dict(optionId="once", name="Once", kind="allow_once")]), dict(outcome=dict(outcome="cancelled")),
            rpc("agent", method="$/cancel_request", params=dict(requestId=1)), sender="agent"),
        *exchange("elicitation/create", dict(**s, mode="url", message="Open", url="https://example.org",
                                             elicitationId="url"), dict(action="accept"), sender="agent"),
        rpc("agent", method="elicitation/complete", params=dict(elicitationId="url")),
        update("state_update", state="running"), child, tool, terminal,
        update("state_update", state=settled, background=[
            dict(type="subagent", sessionId="child"), dict(type="tool_call", toolCallId="t"),
            dict(type="terminal", terminalId="term")]),
        cancel_child,
        *exchange("tool_call/cancel", dict(**s, toolCallId="t"), {}),
        *exchange("terminal/cancel", dict(**s, terminalId="term"), {}),
        update("tool_call_content_chunk", toolCallId="t", content=dict(type="content", content=text)),
        update("terminal_output_chunk", terminalId="term", data="YQ=="),
        update("terminal_update", terminalId="term", exitStatus=dict(exitCode=1)),
        update("tool_call_update", toolCallId="t", status="cancelled"), quiet,
        *[update(tag, messageId=tag) for tag in ("agent_message", "agent_thought", "session_message")],
        *[update(f"{tag}_chunk", messageId=tag, content=text)
          for tag in ("agent_message", "agent_thought", "user_message", "session_message")],
        update("plan_update", plan=dict(type="items", planId="p", entries=[])),
        update("plan_removed", planId="p"), update("available_commands_update", availableCommands=[]),
        update("config_option_update", configOptions=[]),
        *exchange("session/set_config_option", dict(**s, type="boolean", configId="option", value=True),
                  dict(configOptions=[])),
        update("usage_update"), update("token_usage", usage=dict(totalTokens=4)),
        update("notice", severity="info", title="Notice"),
        update("compaction_update", compactionId="c"),
        update("compaction_summary_chunk", compactionId="c", content=text),
        update("prompt_suggestions_update", suggestions=[]),
        cursor,
        # A replay can place the same cursor by another message ID, and the last anchor holds.
        *exchange("session/resume", dict(**s, cwd="/", replayFrom=dict(type="start")), {},
                  moved, update("replay_complete"), quiet), moved,
        *exchange("session/rewind", dict(**s, cursorId="pt"), {}, update("session_rewound", cursorId="pt")),
        *exchange("session/close", s, {}),
        *exchange("session/resume", dict(**s, cwd="/", replayFrom=dict(type="start")), {},
                  update("replay_complete"), quiet),
        *exchange("session/archive", s, {}), *exchange("session/unarchive", s, {}),
        *exchange("session/delete", s, {}), *exchange("auth/logout", {}, {}),
        *exchange("_private", {}, {}), update("_custom"),
    ]
    proxy = [
        *exchange("proxy/initialize", client, agent,
                  *exchange("proxy/successor", dict(method="initialize", params=client), agent, sender="proxy"),
                  sender="conductor"),
        rpc("conductor", method="proxy/successor", params=dict(method="session/update", params=quiet["frame"]["params"])),
        rpc("proxy", method="proxy/successor", params=dict(method="session/cancel", params=s)),
    ]
    # A whole conductor link: plain frames are the predecessor's side of the chain.
    def plain(method, params, result, sender="conductor"):
        return [dict(msg, frame=dict(msg["frame"], id=7)) for msg in exchange(method, params, result, sender=sender)]

    ask = dict(**s, title="Allow?", options=[dict(optionId="y", name="Allow", kind="allow_once")])
    link = proxy[:4]
    chain = [
        *link,
        *plain("session/new", dict(cwd="/", mcpServers=[]), s),
        *plain("session/list", {}, dict(sessions=[])),
        rpc("conductor", method="session/cancel", params=s),
        rpc("proxy", method="session/update", params=quiet["frame"]["params"]),
        *plain("session/request_permission", ask, dict(outcome=dict(outcome="cancelled")), sender="proxy"),
    ]
    run(folder, chain)
    report = run(folder, trace, proxy)
    assert len(report["observed"]) == 35 and not report["unobserved"]
    assert len(report["observed_forms"]) == 37 and not report["unobserved_forms"]
    assert len(report["connections"][0]["updates"]) == 29  # includes the open variant

    # Mutations outside the SDK's type guarantees and schema validation alone.
    errors = [
        (exchange("initialize", dict(client, protocolVersion=1), dict(agent, protocolVersion=1)), "negotiate"),
        (setup + [rpc("client", id=2**53, method="session/list")], "envelope"),
        (setup + [rpc("agent", id=2, method="session/prompt", params=work)], "direction"),
        (setup + exchange("session/prompt", work, {}), "PromptResponse"),
        (setup + [prompt[0], prompt[0], prompt[-1]], "reused"),
        (setup + [prompt[0], rpc("agent", id="1", result=receipt)], "opposite-side"),
        (setup + [prompt[0], rpc("agent", id=1, error=dict(code=-32022, message="version"))], "envelope"),
        (setup + exchange("session/prompt", dict(**s, prompt=[dict(type="image", data="", mimeType="image/png")]),
                          receipt), "prompt content"),
        (setup + prompt + exchange("session/prompt", work, dict(messageId="changed")), "receipt-key-changed"),
        (setup + [update("subagent_update", sessionId="child"), cancel_child], "Child cancellation"),
        (setup + [tool, update("tool_call_update", toolCallId="t", capabilities=None)]
         + exchange("tool_call/cancel", dict(**s, toolCallId="t"), {}), "without advertised"),
        (setup + [quiet, update("state_update", state="running")], "omitted"),
        (init + exchange("session/resume", dict(**s, cwd="/", replayFrom=dict(type="start")), {}, quiet),
         "replay-marker-missing"),
        (init + exchange("session/resume", dict(**s, cwd="/"), {}), "resume-state-missing"),
        (init + [rpc("client", id=1, method="session/list")], "missing response"),
        (exchange("initialize", client, dict(agent, capabilities={})) +
         [rpc("agent", method="quota/status_update", params=dict(pools=[]))], "quota not advertised"),
        (setup + [update("cursor_update", cursorId="pt")], "anchor"),
        (setup + [cursor, moved], "anchor changed"),
        (setup + [cursor] + exchange("session/resume", dict(**s, cwd="/"), {}, moved, quiet), "anchor changed"),
        (setup + [cursor] + exchange("session/resume", dict(**s, cwd="/", replayFrom=dict(type="start")), {},
                                     update("replay_complete"), quiet)
         + exchange("session/rewind", dict(**s, cursorId="pt"), {}), "cursor grant"),
        (setup + exchange("session/rewind", dict(**s, cursorId="pt"), {}), "cursor grant"),
        (setup + prompt + [cursor] + exchange("session/rewind", dict(**s, cursorId="pt"), {}), "session_rewound"),
        (init + [rpc("client", id=1, method="auth/status"),
                 rpc("agent", id=1, error=dict(code=-32000, message="sign in"))], "auth/status"),
        (init + [rpc("client", id=1, method="session/status", params=s),
                 rpc("agent", id=1, error=dict(code=-32002, message="gone"))], "sessionId"),
        (init + exchange("elicitation/create", dict(mode="url", message="Open", requestId=1,
                        elicitationId="e", url="https://example.org"), dict(action="decline"), sender="agent"),
         "elicitation scope"),
        (proxy + exchange("proxy/successor", dict(method="session/prompt", params=work), {}, sender="proxy"),
         "PromptResponse"),
    ]
    bare = [dict(msg) for msg in link]
    for i in (2, 3):  # The successor, and so the chain, advertises no `session`.
        bare[i] = dict(bare[i], frame=dict(bare[i]["frame"], result=dict(agent, capabilities={})))
    errors += [
        (link + [rpc("proxy", id=7, method="session/prompt", params=work)], "direction"),
        (link + [rpc("conductor", method="session/update", params=quiet["frame"]["params"])], "direction"),
        (link + [rpc("conductor", id=7, method="initialize", params=client)], "direction"),
        (link + [rpc("conductor", id=7, method="session/new", params=dict(mcpServers=[]))], "NewSessionRequest"),
        (link + plain("session/list", {}, {}), "ListSessionsResponse"),
        (bare + [rpc("proxy", method="quota/status_update", params=dict(pools=[]))], "quota not advertised"),
    ]
    bad = run(folder, *(t for t, _ in errors), expected=1)
    assert not bad["connections"][0]["methods"]
    for (_, expected), connection in zip(errors, bad["connections"], strict=True):
        assert any(expected in i["rule"] for i in connection["issues"]), (expected, connection["issues"])
    print(f"35 ACPv2 methods, 37 forms, 28 named updates + extension, {len(errors)} mutations")


with tempfile.TemporaryDirectory() as tmp:
    check(Path(tmp))
