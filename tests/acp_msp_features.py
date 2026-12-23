"""Offline: python3 drive.py [/path/to/roger] [work context quota effort steer question]."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

ROOT = Path(__file__).resolve().parent
MARK = 'pi.sameTurnSteering'
CASES = ('work', 'context', 'quota', 'effort', 'steer', 'question', 'exhausted')


def require(ok, *detail):
    if not ok:
        raise AssertionError(' '.join(map(str, detail)))


def selector(result, value):
    rows = [r for r in result.get('configOptions', []) if r.get('category') == 'thought_level']
    require(len(rows) == 1, 'missing/duplicate thought_level', result)
    row = rows[0]
    require(row['type'] == 'select' and row['currentValue'] == value, 'wrong effort', row)
    require([x['value'] for x in row['options']] == ['high', 'xhigh'], 'wrong choices', row)
    return row['configId']


def audit(case, folder, frames, terminals):
    wire = [json.loads(line) for line in (folder/'msp.jsonl').read_text().splitlines()]
    sent = [f for who, f in wire if who == 'roger']
    methods = [f.get('method') for f in sent]
    require(not set(methods).intersection({'turn/cancel', 'turn/interrupt', 'userInput/answer'}), methods)
    if case == 'effort':
        require(methods.count('session/setReasoningEffort') == 1, methods)
        return
    require(methods.count('turn/start') == len(terminals) == (2 if case == 'work' else 1), methods, terminals)
    updates = [f['params']['update'] for f in frames if f.get('method') == 'session/update']
    if case == 'work':
        for terminal, expected in zip(terminals, [(160, 30, 190, 23, 5, 6), (9, 3, 12, 0, 0, 0)]):
            usage = terminal.get('usage') or {}
            keys = ('inputTokens', 'outputTokens', 'totalTokens', 'cachedReadTokens', 'cachedWriteTokens', 'thoughtTokens')
            require(tuple(usage.get(k, 0) for k in keys) == expected, 'work expected', expected, 'got', usage)
        require(not any('used' in u or 'size' in u for u in updates if u['sessionUpdate']=='usage_update'),
                'work reported as occupancy')
    else:
        require(terminals[0].get('usage') is None, 'invented token counts', terminals)
    if case == 'context':
        gauges = [(u.get('used'), u.get('size')) for u in updates if u['sessionUpdate'] == 'usage_update']
        require(gauges == [(731, 8192)], 'context', gauges)
    if case == 'quota':
        snapshots = [f['params']['pools'] for f in frames if f.get('method') == 'quota/status_update']
        require(snapshots, 'missing quota/status_update')
        pools = snapshots[-1]
        require(len(pools) == 2 and len({p['poolId'] for p in pools}) == 2, 'quota pools', pools)
        require(sorted(m['usedPercent'] for p in pools for m in p['meters']) == [27, 100], 'percentages', pools)
        for p in pools:
            require(len(p['meters']) == 1 and p['meters'][0]['meterId'], p)
            weekly = 'week' in (p['poolId'] + p.get('label', '')).lower()
            require(p['meters'][0]['usedPercent'] == (100 if weekly else 27), 'window swapped', pools)
    if case == 'steer':
        require(methods.count('turn/steer') == 1, methods)
    if case == 'question':
        receipts = [f for f in sent if f.get('id') == 'presentation-34' and 'method' not in f]
        require(len(receipts) == 1 and receipts[0].get('result') == {} and 'error' not in receipts[0],
                'presentation receipt', receipts)
        require(methods.count('userInput/cancel') == 1, 'missing/duplicate userInput/cancel', methods)
        chunks = []
        for u in updates:
            if u['sessionUpdate'] in ('agent_message_chunk', 'agent_message'):
                require(isinstance(u.get('messageId'), str) and u['messageId'], 'missing messageId', u)
                parts = u['content'] if isinstance(u['content'], list) else [u['content']]
                chunks.extend(b['text'] for b in parts if b.get('type') == 'text')
        require(''.join(chunks).count('Which paint color?') == 1, 'question missing or duplicated', chunks)


async def exercise(proc, case, log, frames, terminals):
    sid = None
    def send(rid, method, **params):
        f = dict(jsonrpc='2.0', id=rid, method=method, params=params)
        print(json.dumps(['client', f]), file=log)
        proc.stdin.write((json.dumps(f)+'\n').encode())

    async def receive(rid=None, reject=False):
        while True:
            line = await proc.stdout.readline()
            require(line, 'unexpected EOF waiting for', rid or 'terminal')
            f = json.loads(line)
            print(json.dumps(['roger', f]), file=log)
            frames.append(f)
            if 'id' in f:
                require(rid is not None and f['id'] == rid and 'method' not in f, 'unexpected RPC', f)
                require(('error' in f) == reject, 'unexpected response', f)
                return f.get('result')
            require(f['method'] not in ('elicitation/create', 'session/request_permission'), f)
            if f['method'] == 'session/update':
                require(sid is None or f['params']['sessionId'] == sid, f)
                u = f['params']['update']
                if u['sessionUpdate'] == 'state_update' and u.get('stopReason'):
                    expected = 'error' if case == 'exhausted' else 'end_turn'
                    require(u['state'] == 'idle' and u['stopReason'] == expected, u)
                    if case == 'exhausted':
                        require(u['error']['code'] == -32003, u)
                        require(u['error']['data']['resetsAt'] == '2026-12-21T20:22:07Z', u)
                    terminals.append(u)
                    if rid is None:
                        return u

    send(1, 'initialize', protocolVersion=2, info=dict(name='test', version='1'),
         capabilities={'_meta': {MARK: 'messageId/1'}})
    init = await receive(1)
    require(init['protocolVersion'] == 2, init)
    send(2, 'session/new', cwd=str(Path(log.name).parent), mcpServers=[])
    setup = await receive(2)
    sid = setup['sessionId']
    if case == 'effort':
        key = next((r['configId'] for r in setup.get('configOptions', [])
                    if r.get('category') == 'thought_level'), 'thought_level')
        send(3, 'session/set_config_option', sessionId=sid, configId=key, value='xhigh')
        reply = await receive(3)
        require(selector(setup, 'high') == selector(reply, 'xhigh'), 'selector identity changed')
        return
    for n in range(2 if case == 'work' else 1):
        send(3+n, 'session/prompt', sessionId=sid, idempotencyKey=f'go-{n}', prompt=[dict(type='text', text='go')])
        receipt = (await receive(3+n))['messageId']
        require(isinstance(receipt, str) and receipt, 'missing prompt receipt')
        if case == 'steer':
            steer = dict(sessionId=sid, prompt=[dict(type='text', text='adjust')])
            send(4, 'session/prompt', **steer, idempotencyKey='stale', _meta={MARK: 'not-the-receipt'})
            await receive(4, reject=True)
            send(5, 'session/prompt', **steer, idempotencyKey='insert', _meta={MARK: receipt})
            inserted = (await receive(5))['messageId']
            require(isinstance(inserted, str) and inserted and inserted != receipt, 'steer receipt', inserted)
            require(init['capabilities']['session'].get('_meta', {}).get(MARK) == 'messageId/1', 'missing grant')
        if len(terminals) <= n:
            await receive()
        events = [f['params']['update'] for f in frames if f.get('method') == 'session/update']
        require(any(u.get('messageId') == receipt and u['sessionUpdate'] in ('user_message', 'user_message_chunk')
                    for u in events), 'missing primary insertion', receipt)
        require(sum(u.get('state') == 'running' for u in events) >= n + 1, 'missing running state')


async def check(binary, root, case):
    folder = root / case
    folder.mkdir()
    env = dict(PATH=os.environ['PATH'], HOME=str(folder), TMPDIR=str(folder), PI_ACP_OFFLINE='1',
               XDG_CACHE_HOME=str(folder), XDG_CONFIG_HOME=str(folder), XDG_STATE_HOME=str(folder), TOKIO_WORKER_THREADS='2')
    frames, terminals = [], []
    try:
        with (folder/'acp.jsonl').open('w', buffering=1) as log, (folder/'stderr').open('w') as err:
            proc = await asyncio.create_subprocess_exec(binary, 'acp', 'msp', '--', sys.executable, '-I',
                str(ROOT/'acp_msp_features_peer.py'), case, str(folder), cwd=folder, env=env, stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE, stderr=err)
            try:
                await asyncio.wait_for(exercise(proc, case, log, frames, terminals), 6)
            finally:
                proc.stdin.close()
                try:
                    await asyncio.wait_for(proc.wait(), 2)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
            require(proc.returncode == 0, 'exit', proc.returncode)
        audit(case, folder, frames, terminals)
        return 'PASS'
    except Exception as exc:
        return f'RED {type(exc).__name__}: {exc}'


async def main():
    binary = str(Path(sys.argv[1] if sys.argv[1:] else shutil.which('roger')).resolve())
    cases = sys.argv[2:] or CASES
    require(set(cases) <= set(CASES) and len(set(cases)) == len(cases), cases)
    root = Path(tempfile.mkdtemp(prefix='acp-msp-features.'))
    print(root)
    with (root/'pins.sha256').open('w') as pins:
        for path in (Path(binary), ROOT/'acp_msp_features.py', ROOT/'acp_msp_features_peer.py'):
            with path.open('rb') as fh:
                print(hashlib.file_digest(fh, 'sha256').hexdigest(), path, sep='  ', file=pins)
    results = await asyncio.gather(*(check(binary, root, case) for case in cases))
    report = dict(zip(cases, results))
    (root/'results.json').write_text(json.dumps(report, indent=2)+'\n')
    for name, value in report.items():
        print(name, value)
    return any(v != 'PASS' for v in results)


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
