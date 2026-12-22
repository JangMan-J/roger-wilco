"""Offline Grok lifecycle regression: python3 drive.py /path/to/roger [fork points rewind refused compact]."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

HERE = Path(__file__).resolve().parent
CASES = ('fork', 'points', 'rewind', 'refused', 'compact')
SOURCE = '90ab430b-1245-45dc-9424-2b0da1448f37'
CHILD = '7d772ede-d90f-4955-b7d0-a87879f9a3ce'
# Client extensions, not standard ACPv2 request methods.
POINTS = '_fixture/rewind/points'
COMPACT = '_fixture/compact'


def require(condition, *details):
    if not condition:
        raise AssertionError(' '.join(map(str, details)))


def catalog(folder):
    # Head fork in the same workspace. Grok requires both directory fields.
    rules = [
        dict(method='session/fork', donor_method='_x.ai/session/fork', mapper='fork',
             params=dict(sourceSessionId='/sessionId', sourceCwd='/cwd', newCwd='/cwd'),
             session_pointer='/newSessionId'),
        dict(method=POINTS, donor_method='_x.ai/rewind/points', inject_session=True),
        dict(method='session/rewind', donor_method='_x.ai/rewind/execute', mapper='rewind',
             params=dict(sessionId='/sessionId', targetPromptIndex='/_meta/fixture/index',
                         mode='/_meta/fixture/mode', force='/_meta/fixture/force')),
        dict(method=COMPACT, donor_method='_x.ai/compact_conversation', inject_session=True),
    ]
    enabled = {'fork': [0], 'points': [1], 'rewind': [1, 2], 'refused': [1, 2], 'compact': [3]}
    rules = [rules[i] for i in enabled[folder.name]]
    wire = dict(method='_x.ai/session_notification', action='session_update',
                session_pointer='/sessionId', update_pointer='/update', compaction=True)
    target = dict(id='local', harness_label='fixture', transport='local', acp_version=1,
                  command=[sys.executable, '-I', str(HERE / 'acp_vendor_lifecycle_peer.py'), str(folder)],
                  vendor_rpc=dict(rules=rules), wire_events=dict(rules=[wire]))
    path = folder / 'targets.json'
    path.write_text(json.dumps(dict(include_defaults=False, targets=[target]), indent=2))
    return str(path)


def audit(folder, prompts, expected):
    sent = [f for side, f in map(json.loads, (folder/'donor.jsonl').read_text().splitlines()) if side == 'roger']
    require([f['params']['protocolVersion'] for f in sent if f['method'] == 'initialize'] == [2], 'missing v2 offer')
    require([f['method'] for f in sent].count('session/new') == 1, 'fork replaced by new')
    require([f['params'] for f in sent if f['method'] == 'session/prompt'] == prompts, 'wrong prompt destination or replay')
    vendor = [(f['method'], f['params']) for f in sent if f['method'].startswith('_x.ai/')]
    require(vendor == expected, 'wrong vendor requests', vendor, 'expected', expected)
    require(not any(f['method'] in ('session/cancel', 'session/fork', 'session/rewind', COMPACT, POINTS)
                    for f in sent), 'untranslated or blanket action')


async def drive(proc, folder, case, log):
    serial, prompts, expected = 0, [], []
    cwd = str(folder / 'source')
    Path(cwd).mkdir()

    async def exchange(method, params, scope=SOURCE):
        nonlocal serial
        serial += 1
        req = dict(jsonrpc='2.0', id=serial, method=method, params=params)
        print(json.dumps(['client', req]), file=log)
        proc.stdin.write((json.dumps(req)+'\n').encode())
        await proc.stdin.drain()
        reply, rows = None, []
        while True:
            line = await proc.stdout.readline()
            require(line, 'EOF during', method, 'see stderr')
            f = json.loads(line)
            print(json.dumps(['roger', f]), file=log)
            if 'id' in f:
                require('method' not in f and f['id'] == serial and reply is None, 'unexpected RPC', f)
                reply = f
                if method != 'session/prompt' or 'error' in f:
                    return reply, rows  # A post-response event cannot satisfy rewind ordering.
                require(f['result'].get('messageId'), 'missing prompt receipt', f)
            elif f.get('method') == 'session/update':
                require(f['params']['sessionId'] == scope, 'wrong update session', f)
                u = f['params']['update']
                rows.append(u)
                if u['sessionUpdate'] == 'state_update' and u.get('stopReason'):
                    require(method == 'session/prompt' and reply and u['state'] == 'idle'
                            and u['stopReason'] == 'end_turn', 'unexpected completion', f)
                    return reply, rows

    async def call(method, params, scope=SOURCE):
        reply, rows = await exchange(method, params, scope)
        require(isinstance(reply.get('result'), dict), method, reply)
        return reply['result'], rows

    async def prompt(sid, text, history):
        p = dict(sessionId=sid, prompt=[dict(type='text', text=text)])
        prompts.append(p)
        result, rows = await call('session/prompt', dict(p, idempotencyKey=f'key-{serial}'), sid)
        require(any(u['sessionUpdate'] == 'user_message' and u['messageId'] == result['messageId'] for u in rows), rows)
        actual = ''.join(u['content']['text'] for u in rows if u['sessionUpdate'] == 'agent_message_chunk')
        require(actual == history, 'wrong retained history', sid, actual, 'expected', history)

    async def points():
        expected.append(('_x.ai/rewind/points', dict(sessionId=SOURCE)))
        result, rows = await call(POINTS, dict(sessionId=SOURCE))
        return result['rewind_points'], [u for u in rows if u['sessionUpdate'] == 'cursor_update']

    hello, _ = await call('initialize', dict(protocolVersion=2, info=dict(name='fixture', version='1'),
                                            capabilities=dict(session=dict(rewind={}))))
    require(hello['protocolVersion'] == 2, hello)
    session, _ = await call('session/new', dict(cwd=cwd, mcpServers=[]))
    require(session['sessionId'] == SOURCE, session)
    await prompt(SOURCE, 'KEEP', 'KEEP')
    if case == 'fork':
        expected.append(('_x.ai/session/fork', dict(sourceSessionId=SOURCE, sourceCwd=cwd, newCwd=cwd)))
        fork, _ = await call('session/fork', dict(sessionId=SOURCE, cwd=cwd, mcpServers=[]), CHILD)
        require(fork.get('sessionId') == CHILD and 'history' not in fork, 'wrong child id', fork)
        status, _ = await call('session/status', dict(sessionId=CHILD), CHILD)
        require(status.get('status') == 'open', 'fork did not bind live child', status)
        await prompt(CHILD, 'CHILD', 'KEEP / CHILD')
        await prompt(SOURCE, 'PARENT', 'KEEP / PARENT')
        require(isinstance(hello['capabilities']['session'].get('fork'), dict), 'fork not advertised', hello)
    elif case == 'compact':
        expected.append(('_x.ai/compact_conversation', dict(sessionId=SOURCE)))
        result, rows = await call(COMPACT, dict(sessionId=SOURCE))
        require(result == {}, 'expected compaction acknowledgement', result)
        events = [u for u in rows if u['sessionUpdate'] == 'compaction_update']
        require([u.get('status') for u in events] == ['in_progress', 'completed'], 'compaction phases', rows)
        require(events[0].get('compactionId') and events[0]['compactionId'] == events[1]['compactionId'], events)
        require(not any(u['sessionUpdate'].startswith('auto_compact_') for u in rows), 'raw compaction update', rows)
    else:
        await prompt(SOURCE, 'DROP', 'KEEP / DROP')
        entries, cursors = await points()
        require([(p['prompt_index'], p['prompt_preview']) for p in entries] == [(0, 'KEEP'), (1, 'DROP')], entries)
        require(len({p['messageId'] for p in entries if p.get('messageId')}) == 2, entries)
        if case != 'points':
            point = entries[1]
            # Fixture-assisted cursor: this exercises mapping, not automatic cursor discovery.
            require(len(cursors) == 1 and cursors[0]['capabilities']['rewind'] == {}
                    and cursors[0]['anchor'] == dict(type='agent_message', position='after', messageId='answer-1'), cursors)
            cursor = cursors[0]['cursorId']
            force = case == 'rewind'
            meta = dict(index=point['prompt_index'], mode='conversation_only', force=force)
            expected.append(('_x.ai/rewind/execute', dict(sessionId=SOURCE, targetPromptIndex=1,
                                                         mode='conversation_only', force=force)))
            reply, rows = await exchange('session/rewind', dict(sessionId=SOURCE, cursorId=cursor, _meta=dict(fixture=meta)))
            rewound = [u['cursorId'] for u in rows if u['sessionUpdate'] == 'session_rewound']
            if force:
                require(reply.get('result') == {}, 'expected empty rewind acknowledgement', reply)
                require(rewound == [cursor], 'missing pre-response session_rewound', rows)
            else:
                require('error' in reply and 'result' not in reply and not rewound, 'acknowledged success:false', reply, rows)
            remaining, _ = await points()
            require(remaining == (entries[:1] if force else entries), 'rewind did not retain expected prefix')
            await prompt(SOURCE, 'NEXT', 'KEEP / NEXT' if force else 'KEEP / DROP / NEXT')
    audit(folder, prompts, expected)


async def run(binary, folder):
    folder.mkdir()
    env = dict(PATH=os.environ['PATH'], HOME=str(folder), TMPDIR=str(folder), PI_ACP_OFFLINE='1',
               XDG_STATE_HOME=str(folder), XDG_CONFIG_HOME=str(folder), XDG_CACHE_HOME=str(folder), TOKIO_WORKER_THREADS='2')
    try:
        with (folder / 'acp.jsonl').open('w', buffering=1) as log, (folder / 'stderr').open('w') as err:
            proc = await asyncio.create_subprocess_exec(binary, 'acp', 'open', '--config', catalog(folder), 'local/fixture',
                cwd=folder, env=env, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=err)
            try:
                await asyncio.wait_for(drive(proc, folder, folder.name, log), 8)
            finally:
                proc.stdin.close()
                try:
                    await asyncio.wait_for(proc.wait(), 2)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
            require(proc.returncode == 0, 'Roger exit', proc.returncode)
        return 'PASS'
    except Exception as exc:
        return f'RED {type(exc).__name__}: {exc}'


async def main():
    binary = Path(sys.argv[1]).resolve()
    cases = sys.argv[2:] or CASES
    require(set(cases) <= set(CASES) and len(set(cases)) == len(cases), cases)
    root = Path(tempfile.mkdtemp(prefix='acp-vendor-lifecycle.'))
    print(root)
    with (root / 'pins.sha256').open('w') as pins:
        for path in (binary, HERE / 'acp_vendor_lifecycle.py', HERE / 'acp_vendor_lifecycle_peer.py'):
            with path.open('rb') as f:
                print(hashlib.file_digest(f, 'sha256').hexdigest(), path, sep='  ', file=pins)
    results = dict(zip(cases, await asyncio.gather(*(run(binary, root / case) for case in cases))))
    (root / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    for case, outcome in results.items():
        print(case, outcome)
    return any(r != 'PASS' for r in results.values())


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
