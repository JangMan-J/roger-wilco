"""Offline ACPv2 regression. python3 drive.py [/path/to/roger] [case ...]."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

HERE = Path(__file__).resolve().parent
SRC = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
FORK = '01a29c19-bb87-7135-9040-b1cd1205d377'
CHILD = '01a29c19-c9f1-77e0-a405-8f096b3d0018'
TOOL = '01a29c19-d324-7932-af33-000000000002'
PNG = 'iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII='
ACTIVE = '01a29c19-d324-7932-af33-00000000000b'
CASES = ('resume', 'snapshot', 'silent', 'rebind', 'denied', 'active', 'during', 'early', 'overlap', 'released', 'withdraw',
         'fork', 'child', 'plan', 'subagent', 'roots', 'developer', 'stdio', 'image', 'combined')


def check(ok, *detail):
    if not ok:
        raise AssertionError(' '.join(map(str, detail)))


def text(value):
    return dict(type='text', text=value)


def replay(rows, mode):
    types = [u['sessionUpdate'] for u in rows]
    check('tool_call' not in types, 'v1 tool_call on ACPv2', types)
    history = [u for u in rows if u['sessionUpdate'] in ('user_message', 'agent_message', 'tool_call_update',
               'user_message_chunk', 'agent_message_chunk', 'tool_call_content_chunk')]
    check(types.count('state_update') == 1, 'need one pre-response state snapshot', types)
    state = rows[types.index('state_update')]
    check(state['state'] == 'idle' and not state.get('stopReason'), 'not a ready session', state)
    if mode == 'silent':
        check(not history and 'replay_complete' not in types, 'unsolicited history', types)
        return
    check([u['sessionUpdate'] for u in history] == ['user_message', 'tool_call_update', 'agent_message'],
          'missing, duplicate or reordered replay', types)
    user, tool, agent = history
    check(user['messageId'] and agent['messageId'] and user['messageId'] != agent['messageId'], history)
    check(user['content'] == [text('Read sample')] and agent['content'] == [text('Found sample')], history)
    check(tool['toolCallId'] == TOOL and tool['status'] == 'completed' and tool['name'] == 'read', tool)
    check(tool['rawInput'] == {'path':'sample'} and tool['rawOutput'] == 'old evidence', tool)
    check((tool.get('capabilities') or {}).get('cancel') is None, 'historical call cancellable', tool)
    end = types.index('agent_message')
    if mode != 'fork':
        check(types.count('replay_complete') == 1 and end < types.index('replay_complete'), 'replay boundary', types)
        end = types.index('replay_complete')
    check(end < types.index('state_update'), 'snapshot before replay finished', types)


def live(rows, case):
    if case == 'plan':
        plans = [u['plan'] for u in rows if u['sessionUpdate'] == 'plan_update']
        check(len(plans) == 2 and all(isinstance(p, dict) for p in plans), 'expected two plan objects', plans)
        check(plans[0]['planId'] and plans[0]['planId'] == plans[1]['planId'], 'plan revisions', plans)
        for plan, states in zip(plans, [['completed','in_progress','pending'], ['completed','completed','in_progress']]):
            check(plan['type'] == 'items' and [r['content'] for r in plan['entries']] == ['Inspect','Change','Check'], plan)
            check([r['status'] for r in plan['entries']] == states and all(r['priority'] for r in plan['entries']), plan)
    elif case == 'subagent':
        children = [u for u in rows if u['sessionUpdate'] == 'subagent_update']
        check(len(children) == 2 and all(u['sessionId'] == CHILD for u in children), 'child association', children)
        check([u['state']['state'] for u in children] == ['running','idle'], 'child states', children)
    elif case not in ('fork', 'child'):
        check(any(u['sessionUpdate']=='agent_message' and u.get('messageId') and u['content']==[text('Setup accepted')]
                  for u in rows), 'missing setup confirmation', rows)


def native(folder, case, caps):
    frames = [f for who,f in map(json.loads, (folder/'msp.jsonl').read_text().splitlines()) if who=='roger']
    def params(method):
        found = [f['params'] for f in frames if f.get('method') == method]
        check(len(found)==1, 'expected one', method, found)
        return found[0]
    if case == 'denied':
        check(not any(f.get('method')=='session/resume' for f in frames), 'sent without sessionMcp')
    if case == 'rebind':
        requests = [f['params'] for f in frames if f.get('method')=='session/resume']
        http = dict(transport='streamableHttp', url='http://127.0.0.1:1/mcp', headers={'X-Test':'fixture'})
        local = dict(transport='stdio', command=str(folder/'never-executed'), args=['read'], env={'A':'b'})
        rosters = [p.get('config', {}).get('mcpServers', {}) for p in requests]
        check(rosters == [{'sample':http}, {'sample':local}, {}], 'resume MCP rosters', rosters)
    if case in ('active','during','early','overlap'):
        interrupts = [f['params']['turnId'] for f in frames if f.get('method')=='turn/interrupt']
        check(interrupts == ([] if case=='during' else [ACTIVE]), 'wrong request interrupted', interrupts)
    if case in ('resume','snapshot','silent','child'):
        req = params('session/resume')
        check(req['sessionId'] == (FORK if case=='child' else SRC), req)
        check(req.get('history', 'auto') in ('auto','inline','snapshot','anchored'), 'invalid MSP history preference', req)
        if case!='silent':
            check(not req.get('excludeItems'), 'replay excluded', req)
        if case!='child':
            check(not any(f.get('method') in ('session/start','turn/start') for f in frames), 'resume substituted')
    if case in ('fork','child'):
        check(isinstance(caps.get('fork'), dict), 'fork not advertised', caps)
        check(params('session/fork')['sessionId']==SRC, 'wrong fork source')
    if case not in ('roots','developer','stdio','image','combined'):
        return
    start = params('session/start')
    config = start.get('config', {})
    parts = params('turn/start')['input']
    if case in ('roots','combined'):
        check(isinstance(caps.get('additionalDirectories'), dict), 'roots not advertised', caps)
        roots = [str(folder/n) for n in ('project','extra-a','extra-b')]
        check(start['workspaceRoots'] == roots and start.get('workspaceRoot',roots[0])==roots[0], start)
    if case in ('developer','combined'):
        check(isinstance(caps.get('systemPrompt'), dict), 'systemPrompt not advertised', caps)
        check(config.get('developerPrompt') == 'Use fixtures only.', 'developer prompt', config)
    if case in ('stdio','combined'):
        check('sessionMcp' in params('initialize')['capabilities']['requestedCapabilities'], 'MCP not negotiated')
        check(isinstance(caps.get('mcp',{}).get('stdio'), dict), 'stdio not advertised', caps)
        server = config['mcpServers']['sample']
        check(server['transport']=='stdio' and server['command']==str(folder/'never-executed'), server)
        check(server['args']==['--label','two words'] and server['env']=={'ALPHA':'a','BETA':'b c'}, server)
    expected = [text('go')]
    if case in ('image','combined'):
        check(isinstance(caps.get('prompt',{}).get('image'), dict), 'image not advertised', caps)
        expected.extend([dict(type='image', base64Data=PNG, mediaType='image/png'), text('after')])
    check(parts == expected, 'native input changed', parts)


async def exercise(proc, folder, case, log):
    serial = 0
    def cancel():
        req = dict(jsonrpc='2.0', method='session/cancel', params=dict(sessionId=SRC))
        print(json.dumps(['client', req]), file=log)
        proc.stdin.write((json.dumps(req)+'\n').encode())

    def request(method, params):
        nonlocal serial
        serial += 1
        req = dict(jsonrpc='2.0', id=serial, method=method, params=params)
        print(json.dumps(['client', req]), file=log)
        proc.stdin.write((json.dumps(req)+'\n').encode())
        return serial

    async def call(method, params, scope=SRC):
        pending = {request(method, params)}
        rows, result = [], None
        while True:
            line = await proc.stdout.readline()
            check(line, 'EOF during', method)
            f = json.loads(line)
            print(json.dumps(['roger', f]), file=log)
            if 'id' in f:
                if case=='denied' and method=='session/resume':
                    check(f['id']==serial and f.get('error',{}).get('code')==-32602, 'ungranted MCP', f)
                    return None, rows
                check(f['id'] in pending and 'method' not in f and result is None and 'result' in f, method, f)
                pending.remove(f['id'])
                if pending:
                    continue
                result = f['result']
                if method != 'session/prompt':
                    return result, rows  # No post-reply updates can satisfy pre-reply history assertions.
                check(result.get('messageId'), result)
            elif f.get('method') == 'session/update':
                check(f['params']['sessionId']==scope, 'wrong update session', f)
                u = f['params']['update']
                rows.append(u)
                if case=='overlap' and method=='session/resume' and len(rows)==1:
                    # A second silent rebind while the first catalog response is held.
                    pending.add(request(method, params))
                if case=='early' and method=='session/resume' and u['sessionUpdate']=='state_update' and not u.get('stopReason'):
                    check(u['state']=='running', 'not running during model/list', u)
                    cancel()
                if method=='session/prompt' and u['sessionUpdate']=='state_update' and u.get('stopReason'):
                    check(result and u['state']=='idle' and u['stopReason']=='end_turn', f)
                    return result, rows

    init,_ = await call('initialize', dict(protocolVersion=2, info=dict(name='fixture',version='1'), capabilities={}))
    check(init['protocolVersion']==2, init)
    caps = init['capabilities']['session']
    setup = dict(cwd=str(folder/'project'), mcpServers=[])
    if case in ('rebind','denied'):
        http = dict(type='http', name='sample', url='http://127.0.0.1:1/mcp',
                    headers=[dict(name='X-Test',value='fixture')])
        local = dict(type='stdio', name='sample', command=str(folder/'never-executed'),
                     args=['read'], env=[dict(name='A',value='b')])
        for servers in ([[http]] if case=='denied' else [[http], [local], []]):
            _, rows = await call('session/resume', dict(setup, sessionId=SRC, mcpServers=servers))
            if case=='rebind':
                replay(rows, 'silent')
    elif case == 'released':
        bind = request('session/resume', dict(setup, sessionId=SRC))
        state = json.loads(await proc.stdout.readline())
        check(state['params']['update']['sessionUpdate']=='state_update', state)
        leave = request('session/close', dict(sessionId=SRC))
        replies = [json.loads(await proc.stdout.readline()) for _ in range(2)]
        by_id = {f['id']:f for f in replies}
        check(by_id[leave].get('result')=={} and by_id[bind].get('error',{}).get('code')==-32002,
              'late catalog revived released session', replies)
    elif case == 'withdraw':
        await call('session/resume', dict(setup, sessionId=SRC))
        ask = json.loads(await proc.stdout.readline())
        check(ask['method']=='session/request_permission', ask)
        cancel()
        withdrawn = json.loads(await proc.stdout.readline())
        check(withdrawn.get('method')=='$/cancel_request' and withdrawn['params']['requestId']==ask['id'],
              'approval left open', withdrawn)
        _, tail = await call('session/list', dict(cwd=setup['cwd']))
        check(tail[-1].get('stopReason')=='cancelled', tail)
    elif case in ('active','during','early','overlap'):
        _, rows = await call('session/resume', dict(setup, sessionId=SRC))
        if case in ('active','overlap'):
            cancel()
        # A list reply orders earlier interrupts and completions without sleeps.
        _, tail = await call('session/list', dict(cwd=setup['cwd']))
        states = [(u['state'], u.get('stopReason')) for u in rows+tail if u['sessionUpdate']=='state_update']
        reason = 'end_turn' if case=='during' else 'cancelled'
        prior = [('idle', None)] if case=='overlap' else []
        check(states == prior + [('running', None), ('idle', reason)], 'resumed request lifecycle', states)
        if case=='during':
            check([u['content'] for u in rows if u['sessionUpdate']=='agent_message']==[[text('Late result')]], rows)
            cancel()  # A late model/list reply must not revive completed work.
            await call('session/list', dict(cwd=setup['cwd']))
    elif case in ('resume','snapshot','silent'):
        params = dict(setup, sessionId=SRC)
        if case != 'silent':
            params['replayFrom'] = dict(type='start')
        _, rows = await call('session/resume', params)
        replay(rows, case)
    else:
        if case in ('roots','combined'):
            setup['additionalDirectories'] = [str(folder/n) for n in ('extra-a','extra-b')]
        if case in ('developer','combined'):
            setup['systemPrompt'] = dict(mode='append', content=[text('Use fixtures only.')])
        if case in ('stdio','combined'):
            setup['mcpServers'] = [dict(type='stdio', name='sample', command=str(folder/'never-executed'),
                args=['--label','two words'], env=[dict(name='ALPHA',value='a'),dict(name='BETA',value='b c')])]
        session,_ = await call('session/new', setup)
        check(session['sessionId']==SRC, session)
        prompt = [text('Read sample' if case in ('fork','child') else 'go')]
        if case in ('image','combined'):
            prompt.extend([dict(type='image', data=PNG, mimeType='image/png'),text('after')])
        _, rows = await call('session/prompt', dict(sessionId=SRC, idempotencyKey='seed', prompt=prompt))
        live(rows, case)
        if case in ('fork','child'):
            fork, rows = await call('session/fork', dict(setup, sessionId=SRC), FORK)
            check(fork['sessionId']==FORK and 'history' not in fork, fork)
            if case == 'child':
                _, rows = await call('session/resume', dict(setup,sessionId=FORK,replayFrom=dict(type='start')), FORK)
            replay(rows, case)
    native(folder,case,caps)


async def run(binary, root, case):
    folder = root/case
    for name in ('project','extra-a','extra-b'):
        (folder/name).mkdir(parents=True)
    env = dict(PATH=os.environ['PATH'], HOME=str(folder), TMPDIR=str(folder), PI_ACP_OFFLINE='1',
               XDG_CACHE_HOME=str(folder), XDG_CONFIG_HOME=str(folder), XDG_STATE_HOME=str(folder), TOKIO_WORKER_THREADS='2')
    try:
        with (folder/'acp.jsonl').open('w', buffering=1) as log, (folder/'stderr').open('w') as err:
            proc = await asyncio.create_subprocess_exec(binary, 'acp', 'msp', '--', sys.executable, '-I',
                str(HERE/'acp_msp_lifecycle_peer.py'), case, str(folder), cwd=folder, env=env, stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE, stderr=err)
            try:
                await asyncio.wait_for(exercise(proc,folder,case,log), 6)
            finally:
                proc.stdin.close()
                try:
                    await asyncio.wait_for(proc.wait(), 2)
                except asyncio.TimeoutError:
                    proc.kill()
                    await proc.wait()
            check(proc.returncode==0, 'exit', proc.returncode)
        return 'PASS'
    except Exception as exc:
        return f'RED {type(exc).__name__}: {exc}'


async def main():
    binary = str(Path(sys.argv[1] if sys.argv[1:] else shutil.which('roger')).resolve())
    cases = sys.argv[2:] or CASES
    check(set(cases)<=set(CASES) and len(set(cases))==len(cases), cases)
    root = Path(tempfile.mkdtemp(prefix='acp-msp-lifecycle.'))
    print(root)
    with (root/'pins.sha256').open('w') as pins:
        for path in (Path(binary), HERE/'acp_msp_lifecycle.py', HERE/'acp_msp_lifecycle_peer.py'):
            with path.open('rb') as fh:
                print(hashlib.file_digest(fh,'sha256').hexdigest(), path, sep='  ', file=pins)
    verdict = dict(zip(cases, await asyncio.gather(*(run(binary,root,case) for case in cases))))
    (root/'results.json').write_text(json.dumps(verdict,indent=2)+'\n')
    for label, result in verdict.items():
        print(label, result)
    return any(v!='PASS' for v in verdict.values())


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
