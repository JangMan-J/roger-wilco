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
         'fork', 'child', 'plan', 'subagent', 'roots', 'developer', 'stdio', 'image', 'combined',
         'resource', 'cursor', 'retained', 'receipt', 'lost-ack', 'resume-starting', 'replay-overlap', 'replay-early', 'missing-history', 'close-starting', 'replay-cut', 'deepen', 'hook-refused', 'hook-unavailable')


def check(ok, *detail):
    if not ok:
        raise AssertionError(' '.join(map(str, detail)))


def text(value):
    return dict(type='text', text=value)


def uid(n):
    return f'01a29c19-d324-7932-af33-{n:012x}'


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
    if case == 'cursor':
        check(not any(f.get('method') == 'session/resume' for f in frames), 'invalid cursor reached donor')
    if case == 'retained':
        check(params('session/resume')['history'] == 'anchored', 'plan-bearing snapshot not requested')
    if case == 'replay-early':
        requests = [f for f in frames if f.get('method')=='session/resume']
        check(len(requests)==2, 'early overlapping request reached donor', requests)
    if case == 'replay-overlap':
        requests = [f['params'] for f in frames if f.get('method')=='session/resume']
        check(len(requests)==3 and [r['history'] for r in requests]==['anchored','snapshot','anchored'],
              'overlap reached donor or silent blocked', requests)
    if case == 'deepen':
        declared = [f['params'] for f in frames if f.get('method') == 'hook/declare']
        check(len(declared) == 1 and declared[0]['hooks'][0]['event'] == 'preToolUse', declared)
        hook_replies = [f['result']['answer'] for f in frames if f.get('id') in ('hk-1', 'hk-2', 'hk-3')]
        check(hook_replies == ['deny', 'continue', 'continue'], 'hook guard answers', hook_replies)
        fork_req = [f['params'] for f in frames if f.get('method') == 'session/fork'][0]
        check('loan' in fork_req.get('config', {}).get('mcpServers', {}), 'fork lost mcpServers', fork_req)
        check('modelId' not in fork_req, 'fork sent unchecked modelId', fork_req)
        check(fork_req.get('config', {}).get('developerPrompt') == 'Fork instructions', fork_req)
        fork_turns = [f['params'] for f in frames if f.get('method') == 'turn/start' and f['params']['sessionId'] == FORK]
        check(len(fork_turns) == 2 and all(t.get('workspaceRoots') == [str(folder/'project'), str(folder/'extra-a')] for t in fork_turns),
              'fork pending_roots lost after refused turn', fork_turns)
        warm_resumes = [f['params'] for f in frames if f.get('method') == 'session/resume']
        check(len(warm_resumes) == 1 and 'workspaceRoot' not in warm_resumes[0] and 'modelId' not in warm_resumes[0],
              'warm resume sent workspaceRoot or modelId', warm_resumes)
        recap_cancels = [f['params'] for f in frames if f.get('method') == 'recap/cancel']
        check(len(recap_cancels) == 1 and set(recap_cancels[0]) == {'sessionId', 'commandId'}, recap_cancels)
        cmp_req = [f['params'] for f in frames if f.get('method') == 'session/compact'][0]
        check(cmp_req.get('instructions') == 'keep architecture decisions', cmp_req)
        raw = [json.loads(line) for line in (folder/'msp.jsonl').read_text().splitlines()]
        i_list = next(i for i, (who, f) in enumerate(raw) if who == 'roger' and f.get('method') == 'session/list')
        i_done = next(i for i, (who, f) in enumerate(raw)
                      if who == 'host' and f.get('method') == 'item/completed' and f['params']['item']['itemId'] == uid(62))
        i_skill = next(i for i, (who, f) in enumerate(raw)
                       if who == 'roger' and f.get('method') == 'turn/start' and f['params']['input'][0].get('selector') == 'fix-issue')
        check(i_list < i_done < i_skill, 'queued prompt bypassed active auto compaction', i_list, i_done, i_skill)
        return
    if case not in ('roots','developer','stdio','image','combined','resource'):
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
    if case == 'resource':
        link = parts.pop(1)
        check(link['type']=='text' and '@' not in link['text'], 'link became a mention', link)
        check(json.loads(link['text'].removeprefix('Resource link: ')) == dict(
            type='resource_link', uri='file:///not-read', name='@notes', description='See document'), link)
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

    async def call(method, params, scope=SRC, expect_error=None):
        pending = {request(method, params)}
        rows, result = [], None
        while True:
            line = await proc.stdout.readline()
            check(line, 'EOF during', method)
            f = json.loads(line)
            print(json.dumps(['roger', f]), file=log)
            if 'id' in f:
                wanted = expect_error if expect_error is not None else (
                    -32602 if case in ('denied','cursor') and method=='session/resume' else None)
                if wanted is not None:
                    check(f['id']==serial and f.get('error',{}).get('code')==wanted, method, 'wrong error', f)
                    check(not rows, method, 'emitted updates on failure', rows)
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

    init_caps = (
        dict(elicitation=dict(url={}, form={}), session=dict(commands=dict(skill={})))
        if case == 'deepen'
        else {}
    )
    handshake = dict(protocolVersion=2, info=dict(name='fixture',version='1'), capabilities=init_caps)
    if case in ('hook-refused', 'hook-unavailable'):
        await call('initialize', handshake, expect_error=-32603)
        await call('session/new', dict(cwd=str(folder/'project'), mcpServers=[]), expect_error=-32600)
        return
    init,_ = await call('initialize', handshake)
    check(init['protocolVersion']==2, init)
    caps = init['capabilities']['session']
    setup = dict(cwd=str(folder/'project'), mcpServers=[])
    if case == 'deepen':
        check(init.get('authMethods') == [dict(
            type='agent', methodId='device_code', name='Device sign-in',
            description='Open the verification URL and confirm the device code')], init)
        check(caps.get('prompt') == dict(image={}, embeddedContext={}, skill={}), caps)
        # 1. URL device-code auth/login -> accept -> elicitation/complete, early grant -> withdrawal, cancel -> -32800, logout, not_required
        login_id = request('auth/login', dict(methodId='device_code'))
        elicit = json.loads(await proc.stdout.readline())
        print(json.dumps(['roger', elicit]), file=log)
        check(elicit.get('method') == 'elicitation/create'
              and elicit['params']['mode'] == 'url'
              and elicit['params']['requestId'] == login_id
              and 'CODE-77' in elicit['params']['message'], elicit)
        elicit_id = elicit['params']['elicitationId']
        ans = dict(jsonrpc='2.0', id=elicit['id'], result=dict(action='accept'))
        print(json.dumps(['client', ans]), file=log)
        proc.stdin.write((json.dumps(ans)+'\n').encode())
        # Trigger peer's post-accept loginCompleted via auth/status
        probe_id = request('auth/status', {})
        seen_l1 = {}
        got_complete = False
        while login_id not in seen_l1 or probe_id not in seen_l1 or not got_complete:
            f = json.loads(await proc.stdout.readline())
            print(json.dumps(['roger', f]), file=log)
            if f.get('method') == 'elicitation/complete':
                check(f['params'] == dict(elicitationId=elicit_id), f)
                got_complete = True
            elif 'id' in f:
                seen_l1[f['id']] = f
        check(seen_l1[login_id].get('result') == {}, seen_l1)
        check(seen_l1[probe_id].get('result') == dict(state='not_required'), seen_l1)

        # 1b. Early account/loginCompleted before client answers elicitation/create withdraws question & succeeds
        early_login = request('auth/login', dict(methodId='device_code'))
        elicit_early = json.loads(await proc.stdout.readline())
        print(json.dumps(['roger', elicit_early]), file=log)
        check(elicit_early.get('method') == 'elicitation/create', elicit_early)
        seen_early = [json.loads(await proc.stdout.readline()), json.loads(await proc.stdout.readline())]
        for f in seen_early:
            print(json.dumps(['roger', f]), file=log)
        check(seen_early[0].get('method') == '$/cancel_request'
              and seen_early[0]['params']['requestId'] == elicit_early['id'], seen_early)
        check(seen_early[1].get('id') == early_login and seen_early[1].get('result') == {}, seen_early)

        cancel_login = request('auth/login', dict(methodId='device_code'))
        elicit2 = json.loads(await proc.stdout.readline())
        print(json.dumps(['roger', elicit2]), file=log)
        check(elicit2.get('method') == 'elicitation/create', elicit2)
        cmsg = dict(jsonrpc='2.0', method='$/cancel_request', params=dict(requestId=cancel_login))
        print(json.dumps(['client', cmsg]), file=log)
        proc.stdin.write((json.dumps(cmsg)+'\n').encode())
        seen_c = [json.loads(await proc.stdout.readline()), json.loads(await proc.stdout.readline())]
        for f in seen_c:
            print(json.dumps(['roger', f]), file=log)
        check(seen_c[0].get('method') == '$/cancel_request' and seen_c[0]['params']['requestId'] == elicit2['id'], seen_c)
        check(seen_c[1].get('id') == cancel_login and seen_c[1].get('error', {}).get('code') == -32800, seen_c)

        out_res, _ = await call('auth/logout', {})
        check(out_res == {}, out_res)
        st_res, _ = await call('auth/status', {})
        check(st_res == dict(state='not_required'), st_res)

        # 2. Override systemPrompt & malformed configOptions rejected with -32602
        await call('session/new', dict(setup, systemPrompt=dict(mode='override', content=[text('no')])), expect_error=-32602)
        await call('session/new', dict(setup, configOptions=[
            dict(configId='mode', type='id', value='allowAll'),
            dict(configId='mode', type='id', value='onRequest'),
        ]), expect_error=-32602)
        await call('session/new', dict(setup, configOptions=[
            dict(configId='mode', type='bogus', value='allowAll'),
        ]), expect_error=-32602)

        # 3. session/new with mcpServers, configOptions(thought_level, mode), skills in availableCommands (no early config_option_update)
        mcp_srv = dict(type='stdio', name='loan', command=str(folder/'never-executed'), args=[], env=[])
        created, new_rows = await call('session/new', dict(
            setup,
            mcpServers=[mcp_srv],
            configOptions=[
                dict(configId='thought_level', type='id', value='low'),
                dict(configId='mode', type='id', value='promptUnmatched'),
            ],
        ))
        check(not any(u['sessionUpdate'] == 'config_option_update' for u in new_rows), new_rows)
        opts = {o['configId']: o['currentValue'] for o in created['configOptions']}
        check(opts == dict(model='model35', thought_level='low', mode='promptUnmatched'), created)
        cmds = [(c['type'], c['name'], bool(c.get('input'))) for c in created['availableCommands']]
        check(cmds == [('command', 'compact', True), ('skill', 'fix-issue', False)], cmds)

        # 4. Change approval mode via session/set_config_option
        set_mode, _ = await call('session/set_config_option', dict(
            sessionId=SRC, configId='mode', type='id', value='allowAll'))
        check({o['configId']: o['currentValue'] for o in set_mode['configOptions']}['mode'] == 'allowAll', set_mode)

        # 5. EmbeddedContext (text + PDF) + position-0 skill + invalid skill (-32032 -> -32602) + invalid binary (-32602)
        await call('session/prompt', dict(sessionId=SRC, prompt=[
            dict(type='resource', resource=dict(uri='file:///a.bin', mimeType='application/octet-stream', blob='AA=='))
        ]), expect_error=-32602)
        await call('session/prompt', dict(sessionId=SRC, prompt=[
            dict(type='skill', name='missing-skill')
        ]), expect_error=-32602)
        _, rows1 = await call('session/prompt', dict(sessionId=SRC, idempotencyKey='rich-1', prompt=[
            dict(type='resource', resource=dict(uri='file:///doc/@readme.txt', text='alpha')),
            dict(type='resource', resource=dict(uri='file:///spec.pdf', mimeType='application/pdf', blob='JVBERi0xLjQK')),
        ]))
        check(any(u['sessionUpdate'] == 'cursor_update' for u in rows1), 'compaction wiped cursor', rows1)
        check(any(u['sessionUpdate'] == 'compaction_update' and u.get('status') == 'in_progress' for u in rows1), rows1)
        # Send the next prompt BEFORE background compaction completes; Roger must hold it until uid(62) completes.
        skill_req = request('session/prompt', dict(sessionId=SRC, idempotencyKey='skill-1', prompt=[
            dict(type='skill', name='fix-issue'),
            text('target bug 9'),
        ]))
        list_req = request('session/list', dict(cwd=setup['cwd']))
        post_compact = []
        rows2 = []
        list_done = False
        skill_res = None
        skill_idle = False
        while not (list_done and skill_res and skill_idle and any(u['sessionUpdate'] == 'available_commands_update' for u in rows2)):
            f = json.loads(await proc.stdout.readline())
            print(json.dumps(['roger', f]), file=log)
            if f.get('id') == list_req:
                check('result' in f, 'session/list failed', f)
                list_done = True
            elif f.get('id') == skill_req:
                check('result' in f and post_compact == ['compaction_summary_chunk', 'compaction_update'],
                      'skill prompt admitted before compaction finished', post_compact, f)
                skill_res = f['result']
            elif f.get('method') == 'session/update':
                u = f['params']['update']
                if skill_res is None and u['sessionUpdate'] in ('compaction_summary_chunk', 'compaction_update'):
                    post_compact.append(u['sessionUpdate'])
                    if u['sessionUpdate'] == 'compaction_update':
                        check(u.get('status') == 'completed', u)
                else:
                    rows2.append(u)
                    if skill_res is not None and u['sessionUpdate'] == 'state_update' and u.get('state') == 'idle':
                        check(u.get('stopReason') == 'end_turn', u)
                        skill_idle = True
        check(post_compact == ['compaction_summary_chunk', 'compaction_update'], post_compact)

        # 6. /compact <guidance> forwards instructions under experimentalApi
        _, rows_c = await call('session/prompt', dict(sessionId=SRC, idempotencyKey='cmp-1', prompt=[
            text('/compact keep architecture decisions')
        ]))
        check(any(u['sessionUpdate'] == 'compaction_update' and u.get('status') == 'completed' for u in rows_c), rows_c)

        # 7. $/cancel_request on held prompt, read-only session/status, and _msp/recap/request
        hold_turn = request('session/prompt', dict(sessionId=SRC, idempotencyKey='hold-1', prompt=[text('hold-active')]))
        # Wait for running state_update so next prompt is held in queue
        while True:
            f = json.loads(await proc.stdout.readline())
            print(json.dumps(['roger', f]), file=log)
            if f.get('id') == hold_turn:
                continue
            if f.get('method') == 'session/update' and f['params']['update'].get('state') == 'running':
                break
        queued_p = request('session/prompt', dict(sessionId=SRC, idempotencyKey='drop-me', prompt=[text('never-sent')]))
        st_req = request('session/status', dict(sessionId=SRC))
        rc_req = request('_msp/recap/request', dict(sessionId=SRC))
        for target_id in (queued_p, st_req, rc_req):
            c = dict(jsonrpc='2.0', method='$/cancel_request', params=dict(requestId=target_id))
            print(json.dumps(['client', c]), file=log)
            proc.stdin.write((json.dumps(c)+'\n').encode())
        cancelled_ids = set()
        perm = None
        w_perm = None
        while len(cancelled_ids) < 3 or perm is None or w_perm is None:
            f = json.loads(await proc.stdout.readline())
            print(json.dumps(['roger', f]), file=log)
            if f.get('method') == 'session/request_permission':
                perm = f
            elif f.get('method') == '$/cancel_request':
                w_perm = f
            elif 'id' in f and 'method' not in f:
                check(f.get('error', {}).get('code') == -32800, 'expected -32800', f)
                cancelled_ids.add(f['id'])
        check(cancelled_ids == {queued_p, st_req, rc_req}, cancelled_ids)
        check([o['kind'] for o in perm['params']['options']] == ['allow_once', 'reject_once'], perm)
        check(perm['params']['subject']['toolCall']['toolCallId'] == uid(77), perm)
        check(w_perm['params']['requestId'] == perm['id'], w_perm)
        cancel()
        while True:
            f = json.loads(await proc.stdout.readline())
            print(json.dumps(['roger', f]), file=log)
            if f.get('method') == 'session/update' and f['params']['update'].get('stopReason') == 'cancelled':
                break

        # 8. Warm session/resume omits workspaceRoot, ignores unavailable initial options, applies valid options before replay, preserves has_mcp
        warm_res, warm_rows = await call('session/resume', dict(
            setup,
            sessionId=SRC,
            replayFrom=dict(type='start'),
            configOptions=[
                dict(configId='model', type='id', value='no-such-model'),
                dict(configId='thought_level', type='id', value='bogus-effort'),
                dict(configId='mode', type='id', value='denyUnmatched'),
            ],
        ))
        check(not any(u['sessionUpdate'] == 'config_option_update' for u in warm_rows), warm_rows)
        check(any(u['sessionUpdate'] == 'replay_complete' for u in warm_rows), warm_rows)
        w_opts = {o['configId']: o['currentValue'] for o in warm_res['configOptions']}
        check(w_opts['model'] == 'model35' and w_opts['mode'] == 'denyUnmatched', warm_res)

        # 9. session/fork setup parity: preserves mcpServers, chains mode & thought_level, keeps sticky additionalDirectories across refused turn
        forked, _ = await call('session/fork', dict(
            cwd=str(folder/'project'),
            sessionId=SRC,
            mcpServers=[mcp_srv],
            additionalDirectories=[str(folder/'extra-a')],
            systemPrompt=dict(mode='append', content=[text('Fork instructions')]),
            configOptions=[
                dict(configId='model', type='id', value='no-such-model'),
                dict(configId='thought_level', type='id', value='high'),
                dict(configId='mode', type='id', value='onRequest'),
            ],
        ), FORK)
        f_opts = {o['configId']: o['currentValue'] for o in forked['configOptions']}
        check(f_opts == dict(model='model35', thought_level='high', mode='onRequest'), forked)
        await call('session/prompt', dict(sessionId=FORK, prompt=[dict(type='skill', name='missing-skill')]), FORK, expect_error=-32602)
        await call('session/prompt', dict(sessionId=FORK, idempotencyKey='fork-p1', prompt=[text('fork-turn')]), FORK)
        native(folder, case, caps)
        return
    if case == 'replay-cut':
        _, rows = await call('session/resume', dict(setup, sessionId=SRC, replayFrom=dict(type='start')))
        answers = [u['content'][0]['text'] for u in rows if u['sessionUpdate']=='agent_message']
        check(answers == ['Found sample', 'Updated sample'], 'repeated or dropped answer at replay cut', answers)
        kinds = [u['sessionUpdate'] for u in rows]
        check(kinds.index('replay_complete') < kinds.index('state_update') < len(rows)-1, kinds)
        return
    if case == 'close-starting':
        await call('session/new', setup)
        submit = dict(sessionId=SRC, idempotencyKey='pending', prompt=[text('Read sample')])
        a = request('session/prompt', submit)
        close = request('session/close', dict(sessionId=SRC))
        replies, updates = {}, []
        while len(replies) < 2:
            f = json.loads(await proc.stdout.readline())
            if 'id' in f:
                check('result' in f, 'lost committed prompt on close', f)
                replies[f['id']] = f['result']
            else:
                updates.append(f['params']['update'])
        check(list(replies)==[a,close] and updates[-1].get('stopReason')=='cancelled', replies, updates)
        await call('session/resume', dict(setup, sessionId=SRC))
        again = request('session/prompt', submit)
        f = json.loads(await proc.stdout.readline())
        check(f.get('id')==again and f.get('result')==replies[a], f)
        return
    if case == 'resume-starting':
        await call('session/new', setup)
        submit = dict(sessionId=SRC, idempotencyKey='pending', prompt=[text('Read sample')])
        a = request('session/prompt', submit)
        b = request('session/prompt', submit)
        cancel()
        resume = request('session/resume', dict(setup, sessionId=SRC))
        seen = {}
        while len(seen) < 4:
            f = json.loads(await proc.stdout.readline())
            if 'id' in f:
                check('result' in f, 'admission lost during resume', f)
                seen[f['id']] = f['result']
            elif f['params']['update'].get('stopReason'):
                seen['stopped'] = f['params']['update']['stopReason']
        check(seen[a] == seen[b] and seen[resume]['sessionId']==SRC and seen['stopped']=='cancelled', seen)
        return
    if case in ('receipt','lost-ack'):
        submit = dict(sessionId=SRC, idempotencyKey='logical-attempt', prompt=[text('Read sample')])
        inserted = folder/'inserted'
        if not inserted.exists():
            await call('session/new', setup)
            if case == 'lost-ack':
                request('session/prompt', submit)
                check(not await proc.stdout.readline() and inserted.exists(), 'expected lost admission')
            else:
                result,_ = await call('session/prompt', submit)
                check(result['messageId'] == inserted.read_text(), 'wrong insertion ID')
            return
        original = inserted.read_text()
        budget = (folder/'budget').exists()
        for cursor in ([None] if budget else [None, dict(type='start')]):
            _, rows = await call('session/resume', dict(setup, sessionId=SRC, replayFrom=cursor))
            replay(rows, 'resume' if cursor else 'silent')
            if cursor:
                check(rows[0]['messageId'] == original, 'receipt changed on replay', rows[0])
            rid = request('session/prompt', submit)
            line = await proc.stdout.readline()
            check(line, 'lost retry reply')
            reply = json.loads(line)
            check(reply.get('id') == rid and reply.get('result') == dict(messageId=original),
                  'retry after reconnect must return original receipt', reply, original)
            check(inserted.read_text()==original, 'retry caused a second insertion')
        return
    if case == 'replay-early':
        params = dict(setup, sessionId=SRC, replayFrom=dict(type='start'))
        first = request('session/resume', params)
        second = request('session/resume', params)
        f = json.loads(await proc.stdout.readline())
        check(f.get('id')==second and f.get('error',{}).get('code')==-32600,
              'overlap before native response not rejected', f)
        release = request('session/list', dict(cwd=setup['cwd']))
        pending, rows = {first, release}, []
        while pending:
            f = json.loads(await proc.stdout.readline())
            if f.get('method')=='session/update':
                rows.append(f['params']['update'])
                continue
            check(f.get('id') in pending and 'result' in f, 'first replay did not finish', f)
            pending.remove(f['id'])
        replay(rows, 'resume')
        _, rows = await call('session/resume', params)
        replay(rows, 'resume')
        kinds = [u['sessionUpdate'] for u in rows]
        check(kinds.index('replay_complete') < kinds.index('session_info_update'),
              'live title leaked into replay', kinds)
        check([u['title'] for u in rows if 'title' in u and u['sessionUpdate']=='session_info_update']
              == ['new label'], 'lost live rename', rows)
    elif case == 'replay-overlap':
        params = dict(setup, sessionId=SRC, replayFrom=dict(type='start'))
        first = request('session/resume', params)
        rows = []
        while not any(u['sessionUpdate']=='state_update' for u in rows):
            f = json.loads(await proc.stdout.readline())
            check(f.get('method')=='session/update', 'first resume replied too early', f)
            rows.append(f['params']['update'])
        second = request('session/resume', params)
        silent = request('session/resume', dict(setup, sessionId=SRC))
        pending = {second, silent}
        while pending:
            f = json.loads(await proc.stdout.readline())
            if 'id' not in f:
                continue
            check(f['id'] in pending, 'first replay finished before release', f)
            pending.remove(f['id'])
            if f['id']==second:
                check(f.get('error',{}).get('code')==-32600, 'overlapping replay not rejected', f)
            else:
                check('result' in f, 'silent resume blocked', f)
        release = request('session/list', dict(cwd=setup['cwd']))
        pending = {first, release}
        while pending:
            f = json.loads(await proc.stdout.readline())
            check(f.get('id') in pending and 'result' in f, 'first replay did not finish', f)
            pending.remove(f['id'])
        replay(rows, 'resume')
        _, rows = await call('session/resume', params)
        replay(rows, 'resume')
    elif case == 'missing-history':
        params = dict(setup, sessionId=SRC, replayFrom=dict(type='start'))
        for _ in range(3):
            await call('session/resume', params, expect_error=-32603)
        _, rows = await call('session/resume', params)
        check([u['sessionUpdate'] for u in rows].count('replay_complete')==1, 'empty replay lacked marker', rows)
    elif case == 'cursor':
        for cursor in (dict(type='unknown'), dict(type='message', messageId='missing'), {}, 'start', 42):
            await call('session/resume', dict(setup, sessionId=SRC, replayFrom=cursor))
    elif case == 'retained':
        _, rows = await call('session/resume', dict(setup, sessionId=SRC, replayFrom=dict(type='start')))
        replay(rows, 'snapshot')
        check('PRIVATE reasoning' not in json.dumps(rows), 'private reasoning leaked')
        thoughts = [u for u in rows if u['sessionUpdate']=='agent_thought']
        compact = [u for u in rows if u['sessionUpdate']=='compaction_update']
        plans = [u['plan'] for u in rows if u['sessionUpdate']=='plan_update']
        missing = []
        if not (len(thoughts)==2 and thoughts[0]['messageId']==uid(20)
                and thoughts[0]['content']==[text('public\nsummary')]
                and thoughts[1]['messageId']==uid(22) and thoughts[1]['content']==[]):
            missing.append('public thought')
        if not (len(compact)==4 and compact[0]['compactionId']==uid(21)
                and compact[0]['status']=='completed' and compact[0]['summary']==[text('condensed')]
                and compact[1]['compactionId']==uid(23) and compact[1]['summary']==[]
                and compact[2]['compactionId']==uid(24) and compact[2]['status']=='in_progress'
                and compact[3]['compactionId']==uid(25) and compact[3]['status']=='failed'):
            missing.append('compaction')
        if not (len(plans)==1 and plans[0]['planId']==SRC and plans[0]['entries']==[
                dict(content='Inspect', status='completed', priority='medium')]):
            missing.append('plan')
        check(not missing, 'missing retained entities:', missing)
        check(all(rows.index(u) < next(i for i,x in enumerate(rows) if x['sessionUpdate']=='replay_complete')
                  for u in rows if u['sessionUpdate'] in ('agent_thought','compaction_update','plan_update')),
              'retained entities after replay boundary', rows)
    elif case in ('rebind','denied'):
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
        if case == 'resource':
            prompt.extend([dict(type='resource_link', uri='file:///not-read', name='@notes', description='See document',
                                _meta={'internal':'client-only'}),
                           dict(type='image', data=PNG, mimeType='image/png'), text('after')])
        _, rows = await call('session/prompt', dict(sessionId=SRC, idempotencyKey='seed', prompt=prompt))
        live(rows, case)
        if case in ('fork','child'):
            fork, rows = await call('session/fork', dict(setup, sessionId=SRC), FORK)
            check(fork['sessionId']==FORK and 'history' not in fork, fork)
            if case == 'child':
                _, rows = await call('session/resume', dict(setup,sessionId=FORK,replayFrom=dict(type='start')), FORK)
            replay(rows, case)
    native(folder,case,caps)


async def run(binary, root, case, restart=False):
    folder = root/case
    for name in ('project','extra-a','extra-b'):
        (folder/name).mkdir(parents=True, exist_ok=restart)
    env = dict(PATH=os.environ['PATH'], HOME=str(folder), TMPDIR=str(folder), PI_ACP_OFFLINE='1',
               XDG_CACHE_HOME=str(folder), XDG_CONFIG_HOME=str(folder), XDG_STATE_HOME=str(folder), TOKIO_WORKER_THREADS='2')
    try:
        mode = 'a' if restart else 'w'
        with (folder/'acp.jsonl').open(mode, buffering=1) as log, (folder/'stderr').open(mode) as err:
            guarded = case in ('deepen', 'hook-refused', 'hook-unavailable')
            msp_args = ['acp', 'msp', *(['--client-hooks'] if guarded else []), '--',
                        sys.executable, '-I', str(HERE/'acp_msp_lifecycle_peer.py'), case, str(folder)]
            proc = await asyncio.create_subprocess_exec(binary, *msp_args,
                cwd=folder, env=env, stdin=asyncio.subprocess.PIPE,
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
        if case in ('receipt','lost-ack') and not restart:
            return await run(binary, root, case, restart=True)
        if case == 'lost-ack' and not (folder/'budget').exists():
            (folder/'budget').touch()  # A third process gets no history, only the session state.
            return await run(binary, root, case, restart=True)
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
