"""Offline Grok extension checks: python3 drive.py /path/to/roger [quota commands usage plan]."""
import asyncio
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import sys
import tempfile

HERE = Path(__file__).resolve().parent
CASES = ('quota', 'commands', 'usage', 'plan', 'context', 'mixed', 'resumed')
SID = '0e523026-a291-4bc5-abcb-96960b0b21ea'


def require(condition, *details):
    if not condition:
        raise AssertionError(' '.join(map(str, details)))


def catalog(folder):
    rules = [dict(method='quota/status', donor_method='_x.ai/account/usage', mapper='quota'),
             dict(method='session/options', donor_method='_x.ai/commands/list', mapper='commands'),
             dict(method='session/usage', donor_method='_x.ai/session/usage', mapper='usage', inject_session=True)]
    wire = dict(method='_x.ai/session_notification', action='session_update',
                session_pointer='/sessionId', update_pointer='/update')
    target = dict(id='local', harness_label='fixture', transport='local', acp_version=1,
                  command=[sys.executable, '-I', str(HERE / 'acp_vendor_peer.py'), str(folder)],
                  vendor_rpc=dict(rules=rules), wire_events=dict(rules=[wire]),
                  context_usage=dict(used_pointer='/_meta/totalTokens', size_pointer='/_meta/totalContextTokens'))
    path = folder / 'targets.json'
    path.write_text(json.dumps(dict(include_defaults=False, targets=[target]), indent=2))
    return str(path)


def quota(body):
    require('sessionId' not in body and len(body.get('pools', [])) == 1, 'expected one global pool', body)
    pool, = body['pools']
    require(pool.get('poolId') and pool.get('label') == 'Fixture Plan' and len(pool['meters']) == 1, pool)
    meter, = pool['meters']
    require(meter.get('meterId') and meter.get('usedPercent') == 42.5, 'wrong plan meter', meter)
    require(meter.get('window') in ('P7D', 'P1W', 'PT168H'), 'expected weekly ISO 8601 duration', meter)
    reset = meter.get('resetsAt')
    require(reset and datetime.fromisoformat(reset.replace('Z', '+00:00')) == datetime(2030, 1, 8, tzinfo=timezone.utc),
            'expected RFC 3339 reset instant', meter)


def commands(body):
    rows = body.get('availableCommands', [])
    require(len(rows) == 2 and all(c.get('type') == 'command' for c in rows), 'missing typed commands', body)
    by_name = {c['name']: c for c in rows}
    require(by_name['compact']['description'] == 'Compress history' and by_name['compact'].get('input') is None, rows)
    scope = by_name['scope']
    require(scope['description'] == 'Choose scope' and scope['input']['type'] == 'text'
            and scope['input']['hint'] == 'file|tree', 'lost input hint', scope)


def audit(folder, case, init, reply, turns):
    donor = [f for side, f in map(json.loads, (folder / 'donor.jsonl').read_text().splitlines()) if side == 'roger']
    requests = [f['method'] for f in donor]
    require([f['params']['protocolVersion'] for f in donor if f['method'] == 'initialize'] == [2], requests)
    require(not any(m.startswith('x.ai/') for m in requests), 'bare extension method', requests)
    if case == 'quota':
        require('_x.ai/account/usage' in requests and 'quota/status' not in requests, 'expected vendor quota RPC', requests, reply)
        quota(reply['result'])
        require(isinstance(init['capabilities'].get('quota'), dict), 'quota not advertised', init)
    elif case == 'commands':
        require('_x.ai/commands/list' in requests, 'expected live command list', requests, reply)
        commands(reply['result'])
    elif case == 'usage':
        reads = [f for f in donor if f['method'] == '_x.ai/session/usage']
        require(len(reads) >= 2 and all(f['params'].get('sessionId') == SID for f in reads),
                'expected a scoped usage read per turn', requests, reads)
        keys = ('inputTokens', 'outputTokens', 'totalTokens', 'cachedReadTokens', 'cachedWriteTokens', 'thoughtTokens')
        for rows, expected in zip(turns, [(73, 11, 111, 20, 7, 4), (13, 5, 22, 3, 1, 2)], strict=True):
            usage = rows[-1].get('usage') or {}
            require(tuple(usage.get(k) for k in keys) == expected, 'idle work expected', expected, 'got', usage)
    elif case in ('mixed', 'resumed'):
        charged = [[(rows[-1].get('usage') or {}).get(k) for k in ('totalTokens', 'cachedWriteTokens', 'thoughtTokens')]
                   for rows in turns]
        # Resuming: the first read cannot tell this turn from earlier work, so it only sets the baseline.
        require(charged == ([[111, 7, 4], [22, 1, 2]] if case == 'mixed' else [[None] * 3, [15, 0, 0]]), 'work charged per turn', charged)
    elif case == 'context':
        gauges = [[(u.get('used'), u.get('size')) for u in rows if u['sessionUpdate'] == 'usage_update'] for rows in turns]
        require(gauges == [[(21774, 256000)], [], [(22082, 128000)]], 'context after each turn', gauges)
    else:
        updates = [u for u in turns[0] if u['sessionUpdate'] == 'plan_update']
        require(len(updates) == 1, 'expected one unwrapped plan_update', updates)
        plan = updates[0]['plan']
        require(plan['type'] == 'items' and plan['planId'] == 'g1-check', plan)
        require([(e['content'], e['priority'], e['status']) for e in plan['entries']] == [
            ('Read the fixture', 'medium', 'completed'), ('Check the result', 'high', 'in_progress')], plan)
        wire = [f for side, f in map(json.loads, (folder / 'acp.jsonl').read_text().splitlines()) if side == 'roger']
        require(not any(f.get('method') == '_x.ai/session_notification' for f in wire), 'raw envelope leaked')


async def drive(proc, folder, case, log):
    async def receive():
        line = await proc.stdout.readline()
        require(line, 'unexpected EOF; see stderr')
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=log)
        require(f['jsonrpc'] == '2.0' and not ('method' in f and 'id' in f), 'unexpected request', f)
        return f

    async def exchange(rid, method, **params):
        req = dict(jsonrpc='2.0', id=rid, method=method, params=params)
        print(json.dumps(['client', req]), file=log)
        proc.stdin.write((json.dumps(req) + '\n').encode())
        await proc.stdin.drain()
        reply, rows = None, []
        while True:
            f = await receive()
            if 'id' in f:
                require(f['id'] == rid and reply is None, 'unexpected rpc id', f)
                if method != 'session/prompt':
                    return f
                reply = f
                require(reply.get('result', {}).get('messageId'), 'no prompt receipt', reply)
            elif f.get('method') == 'session/update':
                require(f['params']['sessionId'] == SID, 'wrong session', f)
                u = f['params']['update']
                rows.append(u)
                if u['sessionUpdate'] == 'state_update' and u['state'] == 'idle' and u.get('stopReason'):
                    require(method == 'session/prompt' and reply and u['stopReason'] == 'end_turn', 'unexpected terminal', f)
                    receipt = reply['result']['messageId']
                    require(any(x['sessionUpdate'] in ('user_message', 'user_message_chunk') and x.get('messageId') == receipt
                                for x in rows), 'missing prompt insertion', rows)
                    require(any(x.get('state') == 'running' for x in rows), 'missing running', rows)
                    return rows

    hello = await exchange(1, 'initialize', protocolVersion=2, info=dict(name='fixture', version='1'), capabilities={})
    init = hello['result']
    require(init['protocolVersion'] == 2, hello)
    turns = []
    if case == 'quota':
        reply = await exchange(2, 'quota/status')
    elif case == 'commands':
        reply = await exchange(2, 'session/options', cwd=str(folder))
    else:
        if case == 'resumed':
            reply = await exchange(2, 'session/resume', sessionId=SID, cwd=str(folder), mcpServers=[])
            require('result' in reply, 'resume failed', reply)
        else:
            reply = await exchange(2, 'session/new', cwd=str(folder), mcpServers=[])
            require(reply.get('result', {}).get('sessionId') == SID, 'new session failed', reply)
        for n in range(1, dict(usage=3, context=4, mixed=3, resumed=3).get(case, 2)):
            if case == 'context' and n == 2:
                changed = await exchange(9, 'session/set_config_option', sessionId=SID, configId='model', type='id', value='small')
                require('result' in changed, changed)
            turns.append(await exchange(n+2, 'session/prompt', sessionId=SID, idempotencyKey=f'key-{n}',
                                        prompt=[dict(type='text', text=f'probe {n}')]))
    audit(folder, case, init, reply, turns)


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
    root = Path(tempfile.mkdtemp(prefix='acp-vendor.'))
    print(root)
    with (root / 'pins.sha256').open('w') as pins:
        for path in (binary, HERE / 'acp_vendor.py', HERE / 'acp_vendor_peer.py'):
            with path.open('rb') as f:
                print(hashlib.file_digest(f, 'sha256').hexdigest(), path, sep='  ', file=pins)
    results = dict(zip(cases, await asyncio.gather(*(run(binary, root / case) for case in cases))))
    (root / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    for case, outcome in results.items():
        print(case, outcome)
    return any(r != 'PASS' for r in results.values())


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
