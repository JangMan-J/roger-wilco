"""One ordered ACPv2 connection. Retain identities and lifecycle facts only."""
from collections import defaultdict

IDS = {"tool_call": "toolCallId", "terminal": "terminalId", "subagent": "sessionId"}
UPDATES = {name + "_update": name for name in IDS}
FINAL = {"failed", "cancelled", "completed"}


class Rules:
    def __init__(self, settled):
        self.settled = settled
        self.items = defaultdict(dict)  # session -> (type, id) -> (status, cancel)
        self.parent, self.background, self.quiet = {}, {}, {}
        self.pending, self.resuming = {}, {}

    def _snapshot(self, sid, u):
        old, items, listed = self.background.get(sid), self.items[sid], set()
        if u.get("background") is None:
            if sid in self.background:
                self.background[sid] = None
                yield "Background reporting omitted after a concrete snapshot"
            return
        for entry in u["background"]:
            if (tag := entry["type"]) not in IDS:
                continue
            key = tag, entry[IDS[tag]]
            if key in listed:
                yield "Background snapshot lists the same entity twice"
            elif key not in items:
                yield "Background entity listed before announcement"
            elif items[key][0] in FINAL or (tag == "subagent" and self.quiet.get(key[1])):
                yield "Background snapshot lists finished work"
            listed.add(key)
        for key in (old or set()) - listed:
            if u["state"] == self.settled and key[0] != "subagent" and key in items and items[key][0] not in FINAL:
                yield "Settled snapshot removed background work without an outcome"
        self.background[sid] = listed

    def observe(self, line, sender, method, kind, body, params):
        sid = params.get("sessionId")
        closing = method in ("session/close", "session/delete", "session/archive") and kind == "result"
        if closing or method == "session/resume":
            tree = {sid}
            while more := {c for c, p in self.parent.items() if p in tree} - tree:
                tree.update(more)
            for s in tree:
                self.resuming.pop(s, None)
                if closing:
                    self.items.pop(s, None)
                    self.parent.pop(s, None)
                elif kind == "result":
                    continue
                elif kind == "request":
                    self.resuming[s] = params.get("replayFrom") is not None
                self.quiet.pop(s, None)
                self.background.pop(s, None)
                if s in self.parent:
                    self.items[self.parent[s]].pop(("subagent", s), None)
            return
        if method in ("terminal/cancel", "tool_call/cancel"):
            tag = method.partition("/")[0]
            key = tag, params[IDS[tag]]
            status, allowed = self.items[sid].get(key, (None, False))
            # Overlapping replies have no IDs here. Require every candidate to be ineligible.
            count, invalid = self.pending.pop((sid, key), (0, True))
            if kind == "request":
                self.pending[sid, key] = count + 1, invalid and (not allowed or status in FINAL)
                if not allowed:
                    yield "Selective cancellation requested without advertised capability"
            elif count:
                if count > 1:
                    self.pending[sid, key] = count - 1, invalid
                if invalid and kind == "result":
                    yield "Agent accepted cancellation of an ineligible entity"
            return
        if method == "session/cancel" and sid in self.parent:
            if sid in self.resuming or not self.items[self.parent[sid]].get(("subagent", sid), (None, False))[1]:
                yield "Child cancellation requested without current capability"
        if sender != "agent" or kind not in ("request", "notification"):
            return
        u = body["update"] if method == "session/update" else {}
        name = u.get("sessionUpdate")
        if name == "replay_complete" and sid in self.resuming:
            self.resuming[sid] = False
        if name == "session_rewound":
            self.background.pop(sid, None)
        if name == "state_update":
            self.quiet[sid] = u["state"] == self.settled and u.get("background") == []
            if not self.resuming.get(sid):
                yield from self._snapshot(sid, u)
        if method == "session/request_permission" and (body.get("subject") or {}).get("type") == "tool_call":
            u, tag = body["subject"]["toolCall"], "tool_call"
        elif (tag := UPDATES.get(name)) is None:
            return
        key = tag, u[IDS[tag]]
        status, allowed = self.items[sid].get(key, (None, False))
        if "capabilities" in u:
            allowed = isinstance((u["capabilities"] or {}).get("cancel"), dict)
        if tag == "subagent":
            self.parent[key[1]] = sid
            if sid in self.resuming:
                self.resuming.setdefault(key[1], self.resuming[sid])
            if self.resuming.get(sid):
                return
            if "state" in u:
                state = u["state"] or {}
                self.quiet[key[1]] = state.get("state") == self.settled and state.get("background") == []
        elif tag == "terminal" and "exitStatus" in u:
            status = "completed" if u["exitStatus"] is not None else None
        elif tag == "tool_call" and "status" in u:
            new = "pending" if u["status"] is None else u["status"]
            if not self.resuming.get(sid) and status != new and (status in FINAL or status and new == "pending"):
                yield "Tool status changed after completion or returned to pending"
            status = new
        self.items[sid][key] = status, allowed
        if (sid, key) in self.pending and allowed and status not in FINAL:
            self.pending[sid, key] = self.pending[sid, key][0], False
