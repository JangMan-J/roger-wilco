"""Offline catalog -> ACPv2 -> MSP permission check. python permissions.py <roger>"""
import asyncio
import json
import os
import sys
import tempfile
from pathlib import Path
from uuid import UUID

WORK = os.environ["MSP_WORK"]
READY_STATE = os.environ["ACP_STOP_STATE"]

SID = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
TASK = '01a29c19-d324-7932-af33-72f76e3b7221'
APPROVAL = '01a29c19-d324-796b-8f0c-69cfc7e5c89b'
REQ = dict(approvalId=APPROVAL, sourceIndex=0)
# Put abort before deny: the adapter's cancelled-outcome fallback must not pass as a policy denial.
OPTIONS = [('c41', 'approvedForSession', 'session'), ('c55', 'abort', 'once'),
           ('c86', 'denied', 'once'), ('c23', 'approved', 'once')]


def peer(root, name):
    def send(**fields):
        print(json.dumps(dict(jsonrpc='2.0', **fields)), flush=True)

    def receive(method):
        msg = json.loads(sys.stdin.readline())
        assert 'roger.toolPolicy' not in json.dumps(msg), msg
        assert msg.get('method') == method, msg
        return msg.get('id'), msg.get('params', {})

    def event(method, seq, **params):
        pos = dict(id=TASK, sequence=seq)
        source = dict(stream=dict(kind='session', id=SID), first=pos, last=pos)
        payload = dict(sessionId=SID, turnId=request, viewCursor=f'v15:{SID}:{seq}', sourceRange=source, **params)
        send(method=method, params=payload)
        return payload

    rid, _ = receive('initialize')
    send(id=rid, result=dict(serverInfo=dict(name='test', version='1'), userAgent='test', museHome=str(root),
        platformFamily='unix', platformOs='linux', grantedCapabilities=[], experimentalApi=False,
        schema=dict(version=1, fingerprint='sha256:' + '0' * 64)))
    receive('initialized')
    qid, _ = receive('usage/read')
    send(id=qid, result={})
    rid, setup = receive('session/start')
    assert setup['approvalMode'] == 'onRequest' and setup['workspaceRoot'] == str(root), setup
    (root / 'start-model.json').write_text(json.dumps(setup.get('modelId')))
    session = dict(sessionId=SID, modelId=setup.get('modelId', 'donor-default'), providerId='test', workspaceRoot=str(root),
                   path='', status=READY_STATE, activeTurnId=None, turnCount=0, forkedFrom=None,
                   createdAt='2026-01-01T00:00:00Z', updatedAt='2026-01-01T00:00:00Z')
    send(method='session/started', params=dict(session=session))
    send(id=rid, result=dict(session=session, viewCursor='pending:seam-c-session-view-fold'))
    rid, _ = receive('model/list')
    send(id=rid, error=dict(code=-32601, message='No catalog'))
    rid, prompt = receive(f"{WORK}/start")
    assert prompt['sessionId'] == SID, prompt
    request = prompt['commandId']
    send(id=rid, result=dict(commandId=request, status='accepted', turnId=request, startedNewTurn=True, disposition='started'))
    event(f"{WORK}/started", 1, commandId=request)
    raw = json.dumps(dict(command='printf bash'))
    item = dict(kind='toolCall', tool=name, itemId=TASK, callId='call_unrelated', turnId=request, args=raw)
    event('item/started', 2, item=dict(item, revision=1, status='inProgress'))
    subject = dict(kind='shell', command='printf bash', stages=[]) if name == 'bash' else dict(kind='tool', toolName=name)
    approval = event('approval/requested', 3, approvalId=APPROVAL, currentRequirementId=REQ,
        taskId=TASK, itemId=TASK, toolCallId=item['callId'], toolName=name, rawArgs=raw, subject=subject,
        judgeEscalated=False, protectedWrite=False, availableChoices=[dict(choiceId=k, label=d, decision=d, scope=s)
                                                                    for k, d, s in OPTIONS])
    send(id='present-7', method='approval/request', params=approval)
    receipt = json.loads(sys.stdin.readline())
    assert receipt.get('id') == 'present-7' and receipt.get('result') == {} and 'error' not in receipt, receipt
    rid, p = receive('approval/decide')
    assert p['sessionId'] == SID and p['approvalId'] == APPROVAL and p['requirementId'] == REQ, p
    cmd = p['commandId']
    assert UUID(cmd).version == 7 and cmd not in (setup['commandId'], request), p
    choice = p['choiceId']
    assert choice in ('c23', 'c86'), p
    allowed = choice == 'c23'
    send(id=rid, result=dict(commandId=cmd, approvalId=APPROVAL, status='accepted', terminal=True))
    event('approval/resolved', 4, approvalId=APPROVAL, itemId=TASK, resolvedBy='user', stageEvidence=[],
          decision='approved' if allowed else 'denied', policyResult='allow' if allowed else 'deny')
    event('item/completed', 5, item=dict(item, revision=2, status='completed' if allowed else 'rejected'))
    (root / 'decision.json').write_text(json.dumps(p))
    event(f"{WORK}/completed", 6, terminal='completed')
    for line in sys.stdin:
        (root / 'unexpected').write_text(line)
        raise AssertionError(line)


async def drive(roger, root, name, ban, setup_options, expected_model, agent_default=False):
    command = [roger, 'acp', 'msp', '--', sys.executable, str(Path(__file__).resolve()), '--peer', str(root), name]
    hooks = dict(transport='command', format='nested_hooks_map', reply_style='empty',
        overlay=dict(env_key='FIXTURE_HOOK_HOME', base_dir=str(root / 'base'), preserve_subdirs=[], config_rel_path='hooks.json'),
        events=[dict(kind='tool_before', wire_event='PreToolUse')],
        deny_policy=dict(reply=dict(decision='deny'), on_failure=dict(failClosed=True)))
    target = dict(id='local', harness_label='test', transport='local', acp_version=2, command=command, hooks=hooks)
    open_args = ['--agent-default', 'local/default'] if agent_default else ['local/test-model']
    config = root / 'targets.json'
    config.write_text(json.dumps(dict(include_defaults=False, targets=[target])))
    env = dict(os.environ, HOME=str(root), XDG_STATE_HOME=str(root), XDG_CONFIG_HOME=str(root),
               XDG_CACHE_HOME=str(root), ROGER_ACP_CACHE=str(root / 'cache.json'))
    proc = await asyncio.create_subprocess_exec(roger, 'acp', 'open', '--config', str(config), *open_args,
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, env=env)
    settled = False

    async def exchange(rid=None, method=None, **params):
        nonlocal settled
        if method:
            msg = dict(jsonrpc='2.0', id=rid, method=method, params=params)
            proc.stdin.write((json.dumps(msg) + '\n').encode())
        while method or not settled:
            line = await proc.stdout.readline()
            assert line, 'unexpected EOF'
            f = json.loads(line)
            assert 'error' not in f and 'roger.toolPolicy' not in line.decode(), f
            if 'id' in f:
                assert method and f['id'] == rid and 'method' not in f, f
                return f['result']
            assert f.get('method') not in ('session/request_permission', 'elicitation/create'), f
            u = f.get('params', {}).get('update', {})
            if u.get('stopReason'):
                assert f['params']['sessionId'] == sid and u['state'] == READY_STATE and u['stopReason'] == 'end_turn', f
                settled = True

    try:
        caps = {'_meta': {'roger.toolPolicy': {'deny': ['bash']}}} if ban else {}
        init = await exchange(1, 'initialize', protocolVersion=2, info=dict(name='test', version='1'), capabilities=caps)
        assert init['protocolVersion'] == 2
        bound = await exchange(2, 'session/new', cwd=str(root), mcpServers=[], **setup_options)
        sid = bound['sessionId']
        start_model = json.loads((root / 'start-model.json').read_text())
        assert start_model == (expected_model or None), ('initial MSP model', start_model, expected_model)
        assert bound['configOptions'][0]['currentValue'] == (expected_model or 'donor-default'), bound
        ack = await exchange(3, 'session/prompt', sessionId=sid, idempotencyKey='test', prompt=[dict(type='text', text='go')])
        assert ack['messageId'], ack
        await exchange()
    finally:
        proc.stdin.close()
        try:
            await asyncio.wait_for(proc.wait(), 3)
        except asyncio.TimeoutError:
            proc.kill()
            await proc.wait()
    assert proc.returncode == 0 and not (root / 'unexpected').exists(), proc.returncode
    decision = json.loads((root / 'decision.json').read_text())
    expected = 'c86' if ban and name == 'bash' else 'c23'
    assert decision['choiceId'] == expected, (name, ban, decision)
    print('PASS', name, 'deny=bash' if ban else 'default', 'reject_once' if expected == 'c86' else 'allow_once')


if __name__ == '__main__':
    if sys.argv[1] == '--peer':
        peer(Path(sys.argv[2]), sys.argv[3])
    else:
        initial = dict(configOptions=[dict(configId='model', type='id', value='client-option')])
        for tool, banned, setup, model, default in [
            ('bash', False, {}, 'test-model', False),
            ('bash', True, initial, 'client-option', False),
            ('bash_extra', True, dict(model='client-legacy'), 'client-legacy', False),
            ('bash', False, {}, '', True),
        ]:
            with tempfile.TemporaryDirectory() as tmp:
                asyncio.run(asyncio.wait_for(drive(sys.argv[1], Path(tmp), tool, banned, setup, model, default), 15))
