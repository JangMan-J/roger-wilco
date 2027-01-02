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
MARK = 'roger.sameTurnSteering'
CASES = ('work', 'prior', 'thought', 'length', 'content_filter', 'context', 'quota', 'effort', 'switch', 'empty-list', 'notice', 'resumed', 'steer', 'question', 'form', 'exhausted')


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


SHALLOW = ['minimal', 'low', 'medium', 'high', 'xhigh']
DEEP = SHALLOW + ['max']


def choices(result):
    rows = {r['configId']: r for r in result.get('configOptions', [])}
    effort = rows.get('thought_level')
    return (rows['model']['currentValue'],
            [x['value'] for x in effort['options']] if effort else None,
            effort['currentValue'] if effort else None)


def audit(case, folder, frames, terminals):
    wire = [json.loads(line) for line in (folder/'msp.jsonl').read_text().splitlines()]
    sent = [f for who, f in wire if who == 'roger']
    methods = [f.get('method') for f in sent]
    if case == 'form':
        natives = [f['method'] for f in sent if f.get('method', '').startswith(('userInput/', 'turn/interrupt'))]
        require(natives == ['userInput/interrupt'] * 5, 'host settlements', natives)
        inputs = [f['params']['input'][0]['text'] for f in sent if f.get('method') == 'turn/start']
        asked = 'You asked:\nWhich sizes?\nMy answer: S, L\nWhich paint color?\nMy answer: Red\n'
        require(inputs == ['go', asked, 'go', 'go', 'go', 'go'], 'prompts sent to the host', inputs)
        return
    require(not set(methods).intersection({'turn/cancel', 'turn/interrupt', 'userInput/answer'}), methods)
    if case == 'effort':
        require(methods.count('session/setReasoningEffort') == 1, methods)
        return
    if case == 'empty-list':
        require(methods.count('session/setModel') == 1, methods)
        return
    if case == 'switch':
        tiers = [f['params']['reasoningEffort'] for f in sent if f.get('method') == 'session/setReasoningEffort']
        require(tiers == ['max', 'high', 'low', 'high', 'ultra'], 'tiers sent to the host', tiers)
        chosen = [f['params']['model']['modelId'] for f in sent if f.get('method') == 'session/setModel']
        require(chosen == ['shallow', 'deep', 'plain', 'shallow', 'top'], 'models sent to the host', chosen)
        return
    if case == 'resumed':
        kinds = [f['params']['update']['sessionUpdate'] for f in frames if f.get('method') == 'session/update']
        require(kinds == ['state_update'], 'resume without replay', kinds)
        return
    require(methods.count('turn/start') == len(terminals) == (2 if case == 'work' else 1), methods, terminals)
    updates = [f['params']['update'] for f in frames if f.get('method') == 'session/update']
    if case == 'work':
        calls = [u for u in updates if u['sessionUpdate'] == 'token_usage']
        require([(u['usage']['inputTokens'], u['usage']['outputTokens'], u['usage']['totalTokens'])
                 for u in calls] == [(100,17,117),(60,13,73),(9,3,12)], 'counted-once SDK calls', calls)
        require(calls[0]['usage']['cachedReadTokens'] == 15 and calls[0]['usage']['thoughtTokens'] == 4,
                'cache and reasoning should be subsets', calls)
        for terminal, expected in zip(terminals, [(160, 30, 190, 23, 5, 6), (9, 3, 12, 0, 0, 0)]):
            usage = terminal.get('usage') or {}
            keys = ('inputTokens', 'outputTokens', 'totalTokens', 'cachedReadTokens', 'cachedWriteTokens', 'thoughtTokens')
            require(tuple(usage.get(k, 0) for k in keys) == expected, 'work expected', expected, 'got', usage)
        require(not any('used' in u or 'size' in u for u in updates if u['sessionUpdate']=='usage_update'),
                'work reported as occupancy')
    elif case != 'prior':
        require(terminals[0].get('usage') is None, 'invented token counts', terminals)
    if case == 'prior':
        usage = terminals[0].get('usage') or {}
        got = tuple(usage.get(k, 0) for k in ('inputTokens', 'outputTokens', 'totalTokens',
                                              'cachedReadTokens', 'cachedWriteTokens', 'thoughtTokens'))
        require(got == (160, 30, 190, 23, 5, 6), 'earlier work charged again', got)
    if case == 'thought':
        require('RAW-REASONING' not in json.dumps(frames), 'raw reasoning reached the host', updates)
        shown = [u['content']['text'] for u in updates if u['sessionUpdate'] == 'agent_thought_chunk']
        require(shown == ['First part', '\nSecond part'], 'summary stream', shown)
        phases = [(u['messageId'], u['_meta']['roger/thought'], u.get('content'))
                  for u in updates if u['sessionUpdate'] == 'agent_thought']
        require(phases == [('r1','started',None), ('r1','completed',None),
                           ('r2','started',None), ('r2','completed',None),
                           ('r3','completed',[dict(type='text', text='Public summary')])], phases)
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
        require(methods.count('userInput/interrupt') == 1 and 'userInput/cancel' not in methods,
                'missing/duplicate userInput/interrupt', methods)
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
                    expected = {'length':'max_tokens', 'content_filter':'refusal',
                                'exhausted':'error'}.get(case, 'end_turn')
                    require(u['state'] == 'idle' and u['stopReason'] == expected, u)
                    if case == 'exhausted':
                        require(u['error']['code'] == -32003, u)
                        require(u['error']['data']['resetsAt'] == '2026-12-21T20:22:07Z', u)
                    terminals.append(u)
                    if rid is None:
                        return u

    send(1, 'initialize', protocolVersion=2, info=dict(name='test', version='1'),
         capabilities={'_meta': {MARK: 'messageId/1'},
                       **({'elicitation': {'form': {}}} if case == 'form' else {})})
    init = await receive(1)
    require(init['protocolVersion'] == 2, init)
    if case == 'quota':
        require(init['capabilities'].get('quota') == {}, 'quota not advertised', init)
        send(19, 'quota/status')
        await receive(19, reject=True)  # The seed contained no account snapshot.
    if case == 'resumed':
        stored = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
        send(2, 'session/resume', sessionId=stored, cwd=str(Path(log.name).parent), mcpServers=[])
        setup = await receive(2)
        require(choices(setup) == ('shallow', SHALLOW, 'xhigh'), 'resumed selectors', choices(setup))
        return
    send(2, 'session/new', cwd=str(Path(log.name).parent), mcpServers=[])
    setup = await receive(2)
    sid = setup['sessionId']
    if case == 'form':
        async def until(found):
            while True:
                line = await proc.stdout.readline()
                require(line, 'unexpected EOF')
                f = json.loads(line)
                print(json.dumps(['roger', f]), file=log)
                frames.append(f)
                require('error' not in f, f)
                if found(f):
                    return f

        def state(f):
            u = f.get('params', {}).get('update', {})
            return u.get('state') if u.get('sessionUpdate') == 'state_update' else None

        def reply(rid, **result):
            proc.stdin.write((json.dumps(dict(jsonrpc='2.0', id=rid, result=result))+'\n').encode())

        good = dict(action='accept', content=dict(color='Red', size=['S', 'L']))
        def prompt(rid, text='go'):
            send(rid, 'session/prompt', sessionId=sid, idempotencyKey=f'go-{rid}', prompt=[dict(type='text', text=text)])

        answers = [good, dict(action='decline'), dict(action='cancel'),
                   dict(action='accept', content=dict(color='Green', size=['S'])), 'close']
        for n, answer in enumerate(answers):
            prompt(3+n)
            end = await until(lambda f: state(f) == 'idle')
            require(end['params']['update']['stopReason'] == 'end_turn', n, end)
            form = await until(lambda f: f.get('method') == 'elicitation/create')
            params = form['params']
            require(params['sessionId'] == sid and params['mode'] == 'form' and params['toolCallId'], params)
            require('Which paint color?' in params['message'], params)
            schema = params['requestedSchema']
            require(list(schema['properties']) == schema['required'] == ['size', 'color'], 'order', schema)
            size, color = schema['properties']['size'], schema['properties']['color']
            require(size['type'] == 'array' and size['minItems'] == 1 and size['maxItems'] == 2
                    and [o['const'] for o in size['items']['anyOf']] == ['S', 'M', 'L'], size)
            require(color['type'] == 'string' and [o['const'] for o in color['oneOf']] == ['Blue', 'Red'], color)
            if answer == 'close':
                send(20, 'session/close', sessionId=sid)
                await until(lambda f: f.get('method') == '$/cancel_request' and f['params']['requestId'] == form['id'])
                await until(lambda f: f.get('id') == 20)
                reply(form['id'], **good)  # Too late; must not reach the host.
                break
            reply(form['id'], **answer)
            if answer is good:  # The answer is a new prompt that Roger sends itself.
                message = await until(lambda f: f.get('params', {}).get('update', {}).get('sessionUpdate') == 'user_message')
                require('My answer: Red' in message['params']['update']['content'][0]['text'], message)
                await until(lambda f: state(f) == 'idle')
        require(sum(f.get('method') == 'elicitation/create' for f in frames) == 5, 'one form per question')
        return
    if case == 'empty-list':
        send(3, 'session/set_config_option', sessionId=sid, configId='model', value='alternate')
        require(choices(await receive(3)) == ('alternate', None, None), 'empty catalog switch failed')
        return
    if case == 'switch':
        require(choices(setup) == ('deep', DEEP, 'high'), 'first selectors', choices(setup))
        steps = [  # (selector, value, expected selectors, or None for a refusal)
            ('thought_level', 'max', ('deep', DEEP, 'max')),
            ('model', 'shallow', ('shallow', SHALLOW, 'high')),
            ('thought_level', 'max', None),
            ('thought_level', 'low', ('shallow', SHALLOW, 'low')),
            ('model', 'deep', ('deep', DEEP, 'low')),
            ('model', 'plain', ('plain', None, None)),
            ('thought_level', 'high', None),
            ('model', 'shallow', ('shallow', SHALLOW, 'low')),
            ('model', 'nope', None),
            ('model', 'top', ('top', ['high', 'max'], 'high')),
            ('thought_level', 'max', ('top', ['high', 'max'], 'max')),
        ]
        wrong = []
        for rid, (key, value, expected) in enumerate(steps, 3):
            send(rid, 'session/set_config_option', sessionId=sid, configId=key, value=value)
            while True:
                line = await proc.stdout.readline()
                require(line, 'unexpected EOF')
                f = json.loads(line)
                print(json.dumps(['roger', f]), file=log)
                if f.get('id') == rid:
                    break
            got = None if 'error' in f else choices(f['result'])
            if got != expected or (expected is None and f['error']['code'] != -32602):
                wrong.append((rid - 2, key, value, got))
        require(not wrong, 'selector steps (number, selector, value, got)', wrong)
        return
    if case == 'effort':
        key = next((r['configId'] for r in setup.get('configOptions', [])
                    if r.get('category') == 'thought_level'), 'thought_level')
        send(3, 'session/set_config_option', sessionId=sid, configId=key, value='xhigh')
        reply = await receive(3)
        require(selector(setup, 'high') == selector(reply, 'xhigh'), 'selector identity changed')
        return
    if case == 'notice':
        send(3, 'session/prompt', sessionId=sid, idempotencyKey='go', prompt=[dict(type='text', text='go')])
        await receive(3)
        if not terminals:
            await receive()
        seen = [choices(u) for u in (f['params']['update'] for f in frames if f.get('method') == 'session/update')
                if u['sessionUpdate'] == 'config_option_update']
        require(seen and seen[-1] == ('shallow', SHALLOW, 'medium'), 'host changes not shown', seen)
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
            send(6, 'session/prompt', **steer, idempotencyKey='insert', _meta={MARK: receipt})
            require((await receive(6))['messageId'] == inserted, 'retry inserted steering twice')
            require(init['capabilities']['session'].get('_meta', {}).get(MARK) == 'messageId/1', 'missing grant')
        if len(terminals) <= n:
            await receive()
        events = [f['params']['update'] for f in frames if f.get('method') == 'session/update']
        require(any(u.get('messageId') == receipt and u['sessionUpdate'] in ('user_message', 'user_message_chunk')
                    for u in events), 'missing primary insertion', receipt)
        require(sum(u.get('state') == 'running' for u in events) >= n + 1, 'missing running state')
        if case == 'quota':
            send(20, 'quota/status')
            latest = [f['params'] for f in frames if f.get('method') == 'quota/status_update'][-1]
            require(await receive(20) == latest, 'query and latest meter update disagree')


async def check(binary, root, case):
    folder = root / case
    folder.mkdir()
    env = dict(PATH=os.environ['PATH'], HOME=str(folder), TMPDIR=str(folder), PI_ACP_OFFLINE='1',
               XDG_CACHE_HOME=str(folder), XDG_CONFIG_HOME=str(folder), XDG_STATE_HOME=str(folder), TOKIO_WORKER_THREADS='2')
    frames, terminals = [], []
    try:
        with (folder/'acp.jsonl').open('w', buffering=1) as log, (folder/'stderr').open('w') as err:
            args = ['acp', 'msp', '--', sys.executable, '-I',
                    str(ROOT/'acp_msp_features_peer.py'), case, str(folder)]
            if case == 'form':
                target = dict(id='local', harness_label='test', transport='local', acp_version=2,
                              command=[binary, *args])
                config = folder/'targets.json'
                config.write_text(json.dumps(dict(include_defaults=False, targets=[target])))
                args = ['acp', 'open', '--config', str(config), '--agent-default', 'local/default']
            proc = await asyncio.create_subprocess_exec(binary, *args, cwd=folder, env=env,
                stdin=asyncio.subprocess.PIPE,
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
