"""ACPv2 draft negotiation observations; no frame validation or payload logging."""


def has(obj, *path):
    for key in path:
        if not isinstance(obj, dict):
            return False
        obj = obj.get(key)
    return isinstance(obj, dict)  # {} advertises; null and omission do not


# Capability paths with explicit request prerequisites in the draft.
METHODS = {
    "session/delete": ("session", "delete"),
    "session/fork": ("session", "fork"),
    "session/archive": ("session", "archive"),
    "session/unarchive": ("session", "archive"),
    "session/status": ("session", "status"),
    "session/options": ("session", "options"),
    "session/set_title": ("session", "title"),
    "auth/status": ("auth", "status"),
    "quota/status": ("quota",),
    "providers/list": ("providers",),
    "providers/set": ("providers",),
    "providers/disable": ("providers",),
}
BASE = {"session/new", "session/list", "session/resume", "session/close",
        "session/prompt", "session/cancel"}
SETUP = {"session/new", "session/resume", "session/fork"}
BLOCKS = {"image": "image", "audio": "audio", "resource": "embeddedContext", "skill": "skill"}


def bad_prompt(blocks, caps):
    """Only recognized optional types/positions; future variants are unknown."""
    bad = False
    positions = []
    for i, block in enumerate(blocks):
        typ = block.get("type")
        if typ in BLOCKS and not has(caps, "session", "prompt", BLOCKS[typ]):
            bad = True
        if typ == "skill":
            positions.append(i)
    if positions and not has(caps, "session", "prompt", "skill", "inline"):
        bad |= len(positions) != 1 or positions[0] != 0
    return bad


def bad_transport(params, caps):
    for server in params.get("mcpServers") or []:
        typ = server.get("type")
        if typ == "sse" or (typ in {"stdio", "http", "acp"} and not has(caps, "session", "mcp", typ)):
            return True
    return False


class Rules:
    def __init__(self):
        self.agent = None
        self.client = None
        self.auth = False

    def observe(self, line, sender, method, kind, body, params):
        # `params` on the matched initialization response is its own request,
        # avoiding an outstanding-request stack and supporting interleaving.
        if sender == "agent" and method == "initialize" and kind == "result":
            if body.get("protocolVersion") != 2:
                self.agent = self.client = None
                self.auth = False
                return
            self.agent = body.get("capabilities") or {}
            self.client = params.get("capabilities") or {}
            self.auth = bool(body.get("authMethods"))
            if any(x.get("type") == "terminal" for x in body.get("authMethods", [])) and not has(self.client, "auth", "terminal"):
                yield "agent: terminal auth not negotiated"
            return
        if self.agent is None:
            return  # version/initialization failures belong to another rule
        agent, client = self.agent, self.client
        auth_methods = {"auth/login", "auth/logout"}
        supported = (method in METHODS and has(agent, *METHODS[method])) or (method in BASE and has(agent, "session")) or (method in auth_methods and self.auth)
        if sender == "client" and kind in {"request", "notification"}:
            if (method in METHODS and not has(agent, *METHODS[method])) or (method in auth_methods and not self.auth):
                yield "client: method not advertised"
            if method == "session/list" and body.get("archived") is not None and not has(agent, "session", "archive"):
                yield "client: archive filter not advertised"
            if method in SETUP | {"session/options"} and body.get("additionalDirectories") is not None and not has(agent, "session", "additionalDirectories"):
                yield "client: additional directories not advertised"
            if method in SETUP:
                if body.get("configOptions") is not None and not has(agent, "session", "options"):
                    yield "client: initial options not advertised"
                system = body.get("systemPrompt")
                if system is not None:
                    if not has(agent, "session", "systemPrompt"):
                        yield "client: system prompt not advertised"
                    if system.get("mode") == "override" and not has(agent, "session", "systemPrompt", "mode", "override"):
                        yield "client: system prompt override not advertised"
                    if any(b.get("type") != "text" for b in system.get("content", [])):
                        yield "client: unsupported system prompt content"
                if bad_transport(body, agent):
                    yield "client: MCP transport not advertised"
            if method == "session/prompt" and bad_prompt(body.get("prompt", []), agent):
                yield "client: prompt content not advertised"
        if sender == "agent" and kind == "error" and body.get("code") == -32601 and supported:
            yield "agent: advertised method not implemented"
        if sender == "agent" and kind == "result":
            if method == "session/prompt" and bad_prompt(params.get("prompt", []), agent):
                yield "agent: accepted unsupported prompt content"
            if method in SETUP:
                if bad_transport(params, agent):
                    yield "agent: accepted unsupported MCP transport"
                system = params.get("systemPrompt") or {}
                if (system.get("mode") == "override" and not has(agent, "session", "systemPrompt", "mode", "override")) or any(b.get("type") != "text" for b in system.get("content", [])):
                    yield "agent: accepted unsupported system prompt"
        if sender == "agent" and kind in {"result", "notification"}:
            if kind == "notification" and method == "auth/status_update" and not has(agent, "auth", "status"):
                yield "agent: auth status not advertised"
            if kind == "notification" and method == "quota/status_update" and not has(agent, "quota"):
                yield "agent: quota not advertised"
            update = body.get("update", {}) if method == "session/update" else {}
            typ = update.get("sessionUpdate")
            if typ == "prompt_suggestions_update":
                if not has(client, "session", "promptSuggestions"):
                    yield "agent: prompt suggestions not negotiated"
                for suggestion in update.get("suggestions", []):
                    if any(b.get("type") in ("image", "audio", "resource") and
                           (not has(agent, "session", "prompt", BLOCKS[b["type"]]) or
                            not has(client, "session", "promptSuggestions", BLOCKS[b["type"]]))
                           for b in suggestion.get("prompt", [])):
                        yield "agent: suggestion content not negotiated"
                        break
            if (typ == "session_rewound" or (typ == "cursor_update" and has(update, "capabilities", "rewind"))) and not has(client, "session", "rewind"):
                yield "agent: rewind not negotiated"
            commands = update.get("availableCommands", []) if typ == "available_commands_update" else (body.get("availableCommands", []) if kind == "result" and method in SETUP | {"session/options"} else [])
            if any(c.get("type") == "skill" for c in commands or []):
                if not has(client, "session", "commands", "skill"):
                    yield "agent: skill command not negotiated"
                if not has(agent, "session", "prompt", "skill"):
                    yield "agent: skill command lacks prompt capability"
        if sender == "agent" and kind == "request" and method == "elicitation/create":
            mode = body.get("mode")
            if mode in {"form", "url"} and not has(client, "elicitation", mode):
                yield "agent: elicitation mode not negotiated"
