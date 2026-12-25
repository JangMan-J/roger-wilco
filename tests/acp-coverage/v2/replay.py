"""Evidence-only ACPv2 replay and receipt checks on one normalized connection."""
from collections import Counter

_CUT = {'session/close', 'session/delete', 'session/archive', 'session/rewind'}

class _Replay:
    def __init__(self, sid, cold):
        self.pending, self.ambiguous, self.cold = 1, False, cold
        self.members, self.marked, self.synced = {sid}, set(), False


class Rules:
    def __init__(self):
        self.replays, self.receipts = {}, {}
        self.known, self.late, self.crossing = set(), set(), set()
        self.prompts, self.silent = Counter(), Counter()
        self.last_state = {}
        self.cursors, self.rewound = {}, {}

    def observe(self, line, sender, method, kind, body, params):
        sid = params.get('sessionId')
        if sender == 'client' and kind == 'request':
            if method in ('session/fork', 'session/rewind') and params.get('cursorId') is not None:
                _, grants = self.cursors.get((sid, params['cursorId']), (None, {}))
                if not isinstance(grants.get(method.split('/')[1]), dict):
                    yield 'missing cursor grant'
            if method == 'session/resume':
                if params.get('replayFrom') is not None:
                    # The replay announces the cursors anew, possibly by other message IDs.
                    self.cursors = {key: v for key, v in self.cursors.items() if key[0] != sid}
                r = self.replays.get(sid)
                if params.get('replayFrom') is None:
                    self.silent[sid] += 1
                    if r:
                        r.cold = False  # Current child associations can belong to silent sync.
                elif r:
                    r.pending += 1
                    r.ambiguous = True  # The normalized API omits request IDs.
                else:
                    self.replays[sid] = _Replay(sid, sid not in self.known and not self.silent[sid])
            elif method == 'session/prompt':
                self.prompts[sid] += 1
            elif method in _CUT:
                self._cut(sid)
        elif sender == 'agent' and kind == 'notification' and method == 'session/update':
            u = body['update']
            tag = u['sessionUpdate']
            if tag == 'state_update':
                self.last_state[sid] = line
            if tag == 'cursor_update':
                key = sid, u['cursorId']
                anchor, grants = self.cursors.get(key, (None, {}))
                if anchor is None and u.get('anchor') is None:
                    yield 'missing first cursor anchor'
                if anchor is not None and u.get('anchor') is not None and u['anchor'] != anchor:
                    yield 'cursor anchor changed'
                self.cursors[key] = anchor or u.get('anchor'), u.get('capabilities', grants) or {}
            if tag == 'session_rewound':
                key = sid, u['cursorId']
                self.cursors.pop(key, None)
                self.rewound[key] = line
            yield from self._update(sid, u)
        elif sender == 'agent' and kind in ('result', 'error'):
            if method == 'session/resume':
                if params.get('replayFrom') is None:
                    self.silent[sid] -= 1
                    if kind == 'result' and self.last_state.get(sid, 0) < line:
                        yield 'resume-state-missing'
                else:
                    yield from self._resume(sid, kind)
            if kind == 'result' and method in _CUT:
                self._cut(sid)
                if method == 'session/rewind':
                    if self.rewound.get((sid, params['cursorId']), 0) < line:
                        yield 'missing session_rewound before success'
                else:
                    self.cursors = {key: v for key, v in self.cursors.items() if key[0] != sid}
            if kind == 'result' and method in ('session/new', 'session/resume', 'session/rewind'):
                owner = body['sessionId'] if method == 'session/new' else sid
                self.known.add(owner)
                self.receipts.setdefault(owner, ({}, {}))
            if method == 'session/prompt':
                yield from self._receipt(sid, kind, body, params.get('idempotencyKey'))

    def _update(self, sid, update):
        tag = update['sessionUpdate']
        if tag == 'session_rewound' and sid in self.receipts:
            self._cut(sid)
            self.receipts[sid] = ({}, {})
        owners = [r for r in self.replays.values() if sid in r.members]
        if not owners and tag != 'replay_complete':
            self.known.add(sid)
        for r in owners:
            r.ambiguous |= len(owners) > 1
            if tag == 'subagent_update' and (sid not in r.marked or r.ambiguous):
                r.members.add(update['sessionId'])
        if tag == 'replay_complete':
            if not owners and not any(r.ambiguous for r in self.replays.values()):
                if sid not in self.late:
                    yield 'replay-marker-unexpected'
                self.late.discard(sid)
            if len(owners) == 1 and not owners[0].ambiguous and sid in owners[0].marked:
                yield 'replay-marker-duplicate'
            for r in owners:
                r.marked.add(sid)
        r = self.replays.get(sid)
        if tag == 'state_update' and r and sid in r.marked:
            r.synced = True

    def _resume(self, sid, kind):
        r = self.replays[sid]
        r.pending -= 1
        if not r.pending:
            del self.replays[sid]
        if kind != 'result' or r.ambiguous:
            return
        if sid not in r.marked:
            self.late.add(sid)
            yield 'replay-marker-missing'
        else:
            if r.cold and (missing := r.members - r.marked):
                self.late.update(missing)
                yield 'replay-child-marker-missing'
            if not r.synced:
                yield 'replay-state-missing'

    def _cut(self, sid):
        self.receipts.pop(sid, None)
        if self.prompts[sid]:
            self.crossing.add(sid)

    def _receipt(self, sid, kind, body, key):
        if not self.prompts[sid]:
            return
        self.prompts[sid] -= 1
        if sid in self.crossing:
            if not self.prompts[sid]:
                self.crossing.remove(sid)
            return
        if kind != 'result' or sid not in self.receipts:
            return
        keys, ids = self.receipts[sid]
        mid = body['messageId']
        if key in keys and keys[key] != mid:
            yield 'receipt-key-changed'
        elif mid in ids and (key is None or ids[mid] != key):
            yield 'receipt-id-reused'
        else:
            ids[mid] = key
            if key is not None:
                keys[key] = mid
