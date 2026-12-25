"""Offline MSP control regressions. Usage: python3 drive.py /path/to/roger [case ...]."""
import asyncio
import hashlib
import json
import os
from pathlib import Path
import shutil
import sys
import tempfile

from uuid import UUID

HERE = Path(__file__).resolve().parent
PARENT = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
CHILD = '01a29c19-c9f1-77e0-a405-8f096b3d0018'
TARGET = 'worker:review/7'
NOTE = 'Check résumé ✓'
CONTROLS = {'interrupt':'subagent/interrupt', 'stop':'subagent/stop', 'message':'subagent/sendMessage'}
SLASH = ('slash', 'slash-early', 'slash-cancel', 'slash-late-noop', 'slash-noop', 'slash-failed', 'slash-rejected')
COMPACTIONS = ('auto', 'compact', 'noop', 'unavailable', 'mismatch', *SLASH)
CASES = (*COMPACTIONS, 'list', *CONTROLS, 'cancel', 'points', 'rewind', 'stale', 'stable')
# Private requests, not SDK verbs. Keep the provisional ACP names in one place.
PREFIX = '_msp/'


def check(ok, *detail):
    if not ok:
        raise AssertionError(' '.join(map(str, detail)))


def phases(rows, expected):
    events = [u for u in rows if u['sessionUpdate'] == 'compaction_update']
    check([u.get('status') for u in events] == [s for final in expected for s in ('in_progress', final)],
          'wrong compaction phases', events)
    ids = [e.get('compactionId') for e in events]
    check(all(ids) and ids[::2] == ids[1::2] and len(set(ids)) == len(expected), 'compaction identity', ids)


def audit(folder, case):
    wire = [f for side, f in map(json.loads, (folder/'msp.jsonl').read_text().splitlines()) if side == 'roger']
    methods = [f['method'] for f in wire]
    check(methods.count('session/start') == 1 and methods.count('turn/start') == (2 if case in
          ('points','rewind','stale','stable') else 1), 'duplicate or missing native work', methods)
    check(methods.count('turn/interrupt') == int(case == 'slash-cancel'), methods)
    check(not set(methods).intersection({'turn/steer','session/close','session/fork',
          'session/resume','task/stop','task/stopAll'}), 'unexpected broad action', methods)
    commands = [f['params']['commandId'] for f in wire if 'commandId' in f.get('params', {})]
    check(len(commands) == len(set(commands)) and all(UUID(c).version == 7 for c in commands), commands)
    def params(name):
        return [f['params'] for f in wire if f['method'] == name]

    if case in COMPACTIONS:
        check(len(params('session/compact')) == int(case != 'auto'), 'compact count', methods)
        if case in SLASH:
            check(params('turn/start')[0]['input'][0]['text'] == 'KEEP', 'compact reached the model', wire)
    if case == 'list':
        check(params('subagent/list') == [dict(sessionId=PARENT)], methods)
    targets = [m for m in methods if m.startswith('subagent/') and m != 'subagent/list']
    if case in CONTROLS or case == 'cancel':
        method = CONTROLS.get(case, 'subagent/stop')
        check(targets == [method], 'wrong native child operation', targets)
        p, = params(method)
        expected = dict(sessionId=PARENT, subagentId=TARGET, commandId=p['commandId'])
        if case == 'message':
            expected['body'] = NOTE
        elif case != 'cancel':
            expected['reason'] = 'only this worker'
        elif 'reason' in p:
            expected['reason'] = p['reason']
        check(p == expected, 'wrong child or payload', p)
    else:
        check(not targets, targets)
    if case in ('points','rewind','stale','stable'):
        check(params('initialize')[0]['capabilities'].get('experimentalApi') is True, 'no experimentalApi opt-in')
        if case == 'stable':
            check(not any(m.startswith('session/rewind') for m in methods), 'experimental method despite denial')
        else:
            check(len(params('session/rewindPoints')) == (2 if case=='points' else 1), methods)
        check(len(params('session/rewind')) == int(case in ('rewind','stale')), methods)


async def exercise(proc, folder, case, log):
    rows = []
    serial = 0

    async def receive():
        line = await proc.stdout.readline()
        check(line, 'EOF; see stderr')
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=log)
        if 'id' in f:
            check('method' not in f and f['id'] == serial, 'unexpected reply or reverse request', f)
            return f
        check(f.get('method') == 'session/update', 'non-session event', f)
        check(f['params']['sessionId'] == PARENT, 'wrong ACP scope', f)
        row = f['params']['update']
        check(row['sessionUpdate'] != 'session_rewound', 'false in-place rewind on admission', row)
        rows.append(row)

    async def call(method, params, *, reject=False, notify=False):
        nonlocal serial
        serial += 1
        f = dict(jsonrpc='2.0', method=method, params=params)
        if not notify:
            f['id'] = serial
        print(json.dumps(['client', f]), file=log)
        proc.stdin.write((json.dumps(f)+'\n').encode())
        await proc.stdin.drain()
        if notify:
            return
        while True:
            reply = await receive()
            if reply is not None:
                if reject:
                    check('error' in reply and 'result' not in reply, 'expected refusal', method, reply)
                    return reply['error']
                check(isinstance(reply.get('result'), dict), method, reply)
                return reply['result']

    async def wait(test, label):
        while not any(test(u) for u in rows):
            try:
                check(await asyncio.wait_for(receive(), 2) is None, 'duplicate reply')
            except asyncio.TimeoutError:
                raise AssertionError('missing ' + label) from None

    async def prompt(text, hold=False):
        rows.clear()
        ack = await call('session/prompt', dict(sessionId=PARENT, idempotencyKey=text,
                         prompt=[dict(type='text', text=text)]))
        check(ack.get('messageId'), ack)
        if not hold:
            await check_finished()
        else:
            await wait(lambda u: u['sessionUpdate']=='subagent_update' and u['sessionId']==CHILD,
                       'live child association')
        check(any(u['sessionUpdate']=='user_message' and u['messageId']==ack['messageId'] for u in rows), rows)

    async def check_finished():
        await wait(lambda u: u['sessionUpdate']=='state_update' and u.get('stopReason'), 'parent end_turn')
        check([u.get('stopReason') for u in rows if u['sessionUpdate']=='state_update' and
               u['state']=='idle' and u.get('stopReason')] == ['end_turn'], rows)
        parts = [block['text'] for u in rows if u['sessionUpdate'] in ('agent_message','agent_message_chunk')
                 for block in (u['content'] if isinstance(u['content'], list) else [u['content']])]
        check(''.join(parts) == 'Parent continued', 'parent did not continue', rows)

    hello = await call('initialize', dict(protocolVersion=2, info=dict(name='fixture',version='1'),
                       capabilities=dict(session=dict(rewind={}))))
    check(hello['protocolVersion'] == 2, hello)
    session = await call('session/new', dict(cwd=str(folder/'project'), mcpServers=[]))
    check(session['sessionId'] == PARENT, session)
    scope = dict(sessionId=PARENT)

    if case in COMPACTIONS:
        await prompt('KEEP')
        if case in SLASH:
            check(any(c.get('name') == 'compact' and c.get('type') == 'command' and not c.get('input')
                      for c in session.get('availableCommands', [])), 'compact command not offered', session)
            rows.clear()
            request = dict(scope, idempotencyKey='compact-once', prompt=[dict(type='text', text='/compact')])
            if case == 'slash-rejected':
                error = await call('session/prompt', request, reject=True)
                check(error.get('message') == 'Compaction unavailable' and not rows, error, rows)
                return
            ack = await call('session/prompt', request)
            check(not rows, 'native outcome overtook receipt', rows)
            if case == 'slash-cancel':
                await call('session/cancel', scope, notify=True)
            await wait(lambda u: u.get('stopReason'), 'end of compact command')
            reason = {'slash-cancel':'cancelled', 'slash-failed':'error'}.get(case, 'end_turn')
            check([(u.get('state'), u.get('stopReason')) for u in rows if u['sessionUpdate']=='state_update']
                  == [('running', None), ('idle', reason)], rows)
            echo, = [u for u in rows if u['sessionUpdate']=='user_message']
            check(echo['messageId'] == ack['messageId'] and echo['content'] == request['prompt'], rows)
            check(rows[-1].get('state') == 'idle', 'ended before the native outcome', rows)
            if case == 'slash-noop':
                phases(rows, [])
                check('no_compactable_history' in json.dumps(rows), 'no noop explanation', rows)
            else:
                phases(rows, [{'slash-failed':'failed','slash-cancel':'cancelled'}.get(case, 'completed')])
                if case == 'slash-late-noop':
                    check('no_compactable_history' in json.dumps(rows), 'no deferred noop explanation', rows)
                if case == 'slash-failed':
                    check('summarizer_failed' in rows[-1]['error']['message'], rows)
            check(await call('session/prompt', request) == ack, 'retried compact lost its receipt')
        elif case == 'auto':
            phases(rows, ['completed', 'failed', 'cancelled'])
        else:
            rows.clear()
            reject = case in ('unavailable','mismatch')
            result = await call(PREFIX+'session/compact', scope, reject=reject)
            if reject:
                if case == 'mismatch':
                    check(result.get('code') == -32603, result)
                phases(rows, [])
                return
            native, = [f['params'] for side, f in map(json.loads,(folder/'msp.jsonl').read_text().splitlines())
                       if side=='roger' and f.get('method')=='session/compact']
            check(result.get('commandId')==native['commandId'], 'wrong command echo', result)
            if case == 'noop':
                check(result.get('status') == 'noop' and result.get('reason') == 'no_compactable_history', result)
                phases(rows, [])
            else:
                check(result.get('status')=='accepted', 'missing compact admission', result)
                await wait(lambda u: u['sessionUpdate']=='compaction_update' and u.get('status')=='completed',
                           'manual terminal compaction after the request ended')
                phases(rows, ['completed'])
    elif case in CONTROLS or case in ('list','cancel'):
        await prompt('KEEP', hold=True)
        live = [u for u in rows if u['sessionUpdate']=='subagent_update' and u['sessionId']==CHILD]
        check(live[-1]['state']['state']=='running', live)
        if case == 'list':
            result = await call(PREFIX+'subagent/list', scope)
            roster = result['subagents']
            check([(s['agentPath'], s.get('childSessionId'), s['controlStatus'], s['resultReady']) for s in roster] ==
                  [('archive','01a29c19-d324-7932-af33-000000000007','resultReady',True),
                   ('reviewer', CHILD, 'running',False), ('writer',None,'starting',False)]
                  and roster[1]['subagentId']==TARGET, roster)
        elif case == 'cancel':
            check(live[-1].get('capabilities',{}).get('cancel') == {}, 'child cancel not granted', live)
            await call('session/cancel', dict(sessionId=CHILD), notify=True)
        else:
            data = dict(body=NOTE) if case=='message' else dict(reason='only this worker')
            await call(PREFIX+CONTROLS[case], dict(scope, subagentId=TARGET, **data))
        await check_finished()
        states = [u['state'] for u in rows if u['sessionUpdate']=='subagent_update' and u['sessionId']==CHILD]
        check([s['state'] for s in states]==['running','idle'], states)
        if case in ('stop','cancel'):
            check(states[-1].get('stopReason')=='cancelled', states)
    else:
        await prompt('KEEP')
        await prompt('DROP')
        query = dict(scope, limit=1) if case=='points' else scope
        result = await call(PREFIX+'session/rewindPoints', query, reject=case=='stable')
        if case == 'stable':
            return
        check(result.get('sourceInstanceId')=='actor:current/38' and result.get('sessionId')==PARENT
              and result['emptyReason'] is None and result['olderHistoryUnavailable'] is False, result)
        if case == 'points':
            exact, = result['candidates']
            check(result['nextCursor']=='rc1.next-page', result)
            page = await call(PREFIX+'session/rewindPoints', dict(query, cursor=result['nextCursor']))
            check(page['nextCursor'] is None and page['sourceInstanceId']==result['sourceInstanceId']
                  and page['sessionId']==PARENT, page)
            blocked, = page['candidates']
        else:
            check(result['nextCursor'] is None, result)
            exact, blocked = result['candidates']
        check(blocked['capability']=='blocked' and blocked['losses']==[dict(reason='unsupported',count=2)]
              and exact['capability']=='exact' and exact['selection']=='selection:38+opaque/== '
              and exact['unitId']=='unit-2' and exact['displayText']=='DROP', result)
        if case in ('rewind','stale'):
            payload = dict(scope, sourceInstanceId=result['sourceInstanceId'], selection=exact['selection'],
                           backgroundTasks='keep', childSessionId='01a29c19-d324-7932-af33-000000000055',
                           publicationCommandId='01a29c19-d324-7932-af33-000000000056')
            result = await call(PREFIX+'session/rewind', payload, reject=case=='stale')
            native = [f['params'] for side, f in map(json.loads,(folder/'msp.jsonl').read_text().splitlines())
                      if side=='roger' and f.get('method')=='session/rewind']
            check(len(native)==1 and native[0] == dict(payload,commandId=native[0]['commandId']), native)
            if case=='rewind':
                check(result.get('commandId')==native[0]['commandId'] and result.get('status')=='accepted',
                      'need attempt handle, not completion', result)
            bad = await call('session/rewind', dict(scope, cursorId='unannounced'), reject=True)
            check(bad['code'] in (-32601,-32602), 'unannounced ACP cursor', bad)


async def run(binary, root, case):
    folder = root/case
    (folder/'project').mkdir(parents=True)
    env = dict(PATH=os.environ['PATH'], HOME=str(folder), TMPDIR=str(folder), PI_ACP_OFFLINE='1',
               XDG_CACHE_HOME=str(folder), XDG_CONFIG_HOME=str(folder), XDG_STATE_HOME=str(folder), TOKIO_WORKER_THREADS='2')
    try:
        with (folder/'acp.jsonl').open('w', buffering=1) as log, (folder/'stderr').open('w') as err:
            proc = await asyncio.create_subprocess_exec(binary, 'acp', 'msp', '--', sys.executable, '-I',
                str(HERE/'acp_msp_controls_peer.py'), case, str(folder), cwd=folder, env=env, stdin=asyncio.subprocess.PIPE,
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
        audit(folder, case)
        check(not (folder/'stderr').stat().st_size, 'see stderr')
        return 'PASS'
    except Exception as exc:
        return f'RED {type(exc).__name__}: {exc}'


async def main():
    binary = str(Path(sys.argv[1] if sys.argv[1:] else shutil.which('roger')).resolve())
    cases = sys.argv[2:] or CASES
    check(set(cases)<=set(CASES) and len(set(cases))==len(cases), cases)
    root = Path(tempfile.mkdtemp(prefix='acp-msp-controls.'))
    print(root)
    with (root/'pins.sha256').open('w') as pins:
        for path in (Path(binary), HERE/'acp_msp_controls.py', HERE/'acp_msp_controls_peer.py'):
            with path.open('rb') as fh:
                print(hashlib.file_digest(fh,'sha256').hexdigest(), path, sep='  ', file=pins)
    verdict = dict(zip(cases, await asyncio.gather(*(run(binary,root,case) for case in cases))))
    (root/'results.json').write_text(json.dumps(verdict,indent=2)+'\n')
    for label, result in verdict.items():
        print(label, result)
    return any(v!='PASS' for v in verdict.values())


if __name__ == '__main__':
    sys.exit(asyncio.run(main()))
