"""Synthetic MSP host. No subprocesses, MCP connections, provider calls or filesystem tools."""
import json
import sys
from pathlib import Path
from uuid import UUID

SOURCE = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
FORK = '01a29c19-bb87-7135-9040-b1cd1205d377'
SUB = '01a29c19-c9f1-77e0-a405-8f096b3d0018'
STAMP = '2026-01-01T00:00:00Z'


def uid(n):
    return f'01a29c19-d324-7932-af33-{n:012x}'


def transcript(turn_id):
    base = dict(turnId=turn_id, revision=1, status='completed', recordedAt=STAMP)
    return [dict(base, kind='userMessage', itemId=uid(1), commandId=turn_id, text='Read sample'),
            dict(base, kind='toolCall', itemId=uid(2), callId='call_provider_only', tool='read',
                 args='{"path":"sample"}', visibleOutput='old evidence'),
            dict(base, kind='agentMessage', itemId=uid(3), text='Found sample')]


def host(case, folder):
    log = (folder/'msp.jsonl').open('w', buffering=1)
    commands = set()
    seq = 0
    root = str(folder/'project')
    inserted = folder/'inserted'
    history = transcript(inserted.read_text() if inserted.exists() else uid(10))
    origin = None
    held_models = None
    admission = None
    held_once = False
    held_resume = None
    resumes = 0

    def emit(**body):
        frame = dict(jsonrpc='2.0', **body)
        print(json.dumps(['host', frame]), file=log)
        print(json.dumps(frame), flush=True)

    def event(method, **fields):
        nonlocal seq
        seq += 1
        pos = dict(id=uid(100+seq), sequence=seq)
        source = dict(stream=dict(kind='session', id=SOURCE), first=pos, last=pos)
        emit(method=method, params=dict(sessionId=SOURCE, viewCursor=f'v15:{SOURCE}:{seq}', sourceRange=source, **fields))

    def session(sid, count):
        return dict(sessionId=sid, workspaceRoot=root, status='idle', activeTurnId=None,
                    modelId='model35', providerId='fixture', path='', turnCount=count,
                    forkedFrom=origin if sid == FORK else None, createdAt=STAMP, updatedAt=STAMP)

    def live(turn_id):
        nonlocal history
        event('turn/started', turnId=turn_id, commandId=turn_id)
        if case in ('fork', 'child'):
            history = transcript(turn_id)
            for row in history:
                event('item/completed', item=row)
        elif case == 'plan':
            for revision, states in enumerate([('completed', 'inProgress', 'pending'),
                                               ('completed', 'completed', 'inProgress')], 1):
                rows = [dict(text=t, status=s) for t, s in zip(('Inspect', 'Change', 'Check'), states)]
                event('session/todoListChanged', items=rows, revision=revision, sourceTool='todo_write')
        elif case == 'subagent':
            sub = dict(kind='subagent', itemId=uid(4), turnId=turn_id, subagentId=uid(5), childSessionId=SUB,
                       agentPath='reviewer', depth=1, role='reviewer', objective='Review sample')
            event('item/started', item=dict(sub, revision=1, status='inProgress', controlStatus='running'))
            event('item/completed', item=dict(sub, revision=2, status='completed', controlStatus='resultReady',
                  resultStatus='completed', result=dict(summary='Checked', artifactRefs=[], evidenceRefs=[])))
        else:
            event('item/completed', item=dict(kind='agentMessage', turnId=turn_id, itemId=uid(6),
                                             status='completed', revision=1, text='Setup accepted'))
        event('turn/completed', turnId=turn_id, terminal='completed')

    for line in sys.stdin:
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=log)
        method, rid, p = f.get('method'), f.get('id'), f.get('params', {})
        if method == 'initialize':
            grants = [v for v in p['capabilities'].get('requestedCapabilities', []) if v == 'sessionMcp']
            if case == 'denied':
                grants = []
            emit(id=rid, result=dict(serverInfo=dict(name='fixture', version='1'), userAgent='fixture',
                 museHome=str(folder), platformFamily='unix', platformOs='linux', grantedCapabilities=grants,
                 experimentalApi=False, schema=dict(version=1, compatibilityEpoch=2, fingerprint='sha256:'+'0'*64)))
        elif method == 'initialized':
            continue
        elif method == 'usage/read':
            emit(id=rid, result={})
        elif method == 'model/list':
            row = dict(modelId='model35', displayLabel='Test', providerId='fixture', profileId=None,
                       isActive=True, isDefault=True, description=None, releaseDate=None, cost=None,
                       contextLimit=None, outputLimit=None, variants=[])
            models = dict(models=[row], providerId='fixture', profileId=None, source='fakeCatalog')
            if case == 'resume-starting' and admission:
                emit(id=admission, result=dict(status='accepted', commandId=admission, turnId=admission))
            if case == 'during':
                event('item/completed', item=dict(kind='agentMessage', turnId=uid(11), itemId=uid(12),
                                                  status='completed', revision=1, text='Late result'))
                event('turn/completed', turnId=uid(11), terminal='completed')
            if case in ('early','released') or (case == 'overlap' and not held_models) or (case == 'replay-overlap' and not held_once):
                held_models = rid, models
                held_once = True
            else:
                emit(id=rid, result=models)
                if held_models and case != 'replay-overlap':
                    emit(id=held_models[0], result=held_models[1])
                    held_models = None
            if case == 'withdraw':
                emit(id='pending', method='approval/request', params=dict(sessionId=SOURCE, turnId=uid(11),
                     approvalId=uid(14), taskId=uid(13), toolName='read', availableChoices=[
                         dict(choiceId='yes', scope='once', decision='approved', label='Yes')]))
        elif not method and f.get('id')=='pending':
            assert f['result']=={}, f
        elif method == 'session/leave' and case == 'close-starting':
            emit(id=rid, result=dict(commandId=p['commandId'], status='accepted'))
            event('turn/completed', turnId=admission, terminal='cancelled')
            event('session/leaveCompleted', commandId=p['commandId'], outcome='released')
            emit(id=admission, result=dict(status='accepted', commandId=admission, turnId=admission))
        elif method == 'session/leave' and case == 'released':
            emit(id=rid, result=dict(commandId=p['commandId'], status='accepted'))
            emit(method='session/leaveCompleted', params=dict(sessionId=SOURCE, commandId=p['commandId'],
                                                            outcome='released'))
            emit(id=held_models[0], result=held_models[1])
        elif method == 'turn/interrupt':
            if case == 'resume-starting':
                assert admission and p['turnId'] == admission, f
                emit(id=rid, result=dict(commandId=p['commandId'], status='accepted'))
                event('turn/completed', turnId=admission, terminal='cancelled')
                continue
            assert p['sessionId'] == SOURCE and p['turnId'] == uid(11), f
            emit(id=rid, result=dict(commandId=p['commandId'], status='accepted'))
            event('turn/completed', turnId=uid(11), terminal='cancelled')
            if held_models:
                emit(id=held_models[0], result=held_models[1])
                held_models = None
        elif method == 'session/list':
            emit(id=rid, result=dict(sessions=[session(SOURCE, 1)]))
            if case == 'replay-overlap' and held_models:
                emit(id=held_models[0], result=held_models[1])
                held_models = None
            if case == 'replay-early' and held_resume:
                emit(id=held_resume[0], result=held_resume[1])
                held_resume = None
        elif method in ('session/start', 'session/resume', 'session/fork', 'turn/start'):
            cmd = p['commandId']
            assert UUID(cmd).version == 7 and cmd not in commands, f
            commands.add(cmd)
            if method == 'session/start':
                s = session(SOURCE, 0)
                emit(method='session/started', params=dict(session=s))
                emit(id=rid, result=dict(session=s, viewCursor='pending:seam-c-session-view-fold'))
            elif method == 'turn/start':
                assert p['sessionId'] == SOURCE, f
                if case in ('resume-starting','close-starting'):
                    assert not admission
                    admission = cmd
                    continue
                if case in ('receipt','lost-ack'):
                    inserted.write_text(cmd)
                    if case == 'lost-ack':
                        # A durable insertion but the connection died before admission arrived.
                        return
                emit(id=rid, result=dict(status='accepted', commandId=cmd, turnId=cmd,
                                        startedNewTurn=True, disposition='started'))
                live(cmd)
            else:
                sid = p['sessionId']
                if method == 'session/fork':
                    assert sid == SOURCE and origin is None and 'cutPoint' not in p, f
                    origin = dict(commandId=cmd, sessionId=SOURCE, cutExplicit=False, cutCursor='head')
                    sid = FORK
                assert sid == (FORK if origin else SOURCE), f
                envelope = dict(mode='inline', items=history, snapshot=None)
                if case == 'missing-history':
                    resumes += 1
                    envelope = [None, dict(mode='none', items=None, snapshot=None),
                                dict(mode='inline', items=None, snapshot=None),
                                dict(mode='inline', items=[], snapshot=None)][min(resumes-1, 3)]
                if case in ('snapshot', 'retained') or p.get('history') == 'snapshot':
                    # Reduced MSP snapshot: inline is a preference, not a guarantee.
                    items = list(history)
                    state = dict(items=items)
                    if case == 'retained':
                        items.extend([dict(itemId=uid(20), kind='reasoning', status='completed',
                                           summary=['public', 'summary'], text='PRIVATE reasoning'),
                                      dict(itemId=uid(21), kind='compaction', status='completed',
                                           text='condensed'),
                                      dict(itemId=uid(22), kind='reasoning', status='completed',
                                           text='PRIVATE reasoning'),
                                      dict(itemId=uid(23), kind='compaction', status='completed'),
                                      dict(itemId=uid(24), kind='compaction', status='inProgress'),
                                      dict(itemId=uid(25), kind='compaction', status='timedOut')])
                        state['todoList'] = dict(items=[dict(text='Inspect', status='completed')],
                                                 revision=1, sourceTool='todo_write')
                    snapshot = dict(schemaVersion=15, viewCursor=f'v15:{sid}:5', state=state)
                    envelope = dict(mode='snapshot', items=None, snapshot=snapshot)
                if p.get('excludeItems'):
                    envelope = dict(mode='none', items=None, snapshot=None, noneReason='excluded')
                if (folder/'budget').exists():
                    envelope = dict(mode='none', noneReason='historyBudget')
                bound = session(sid, 1)
                if case == 'replay-cut':
                    bound.update(status='running', activeTurnId=uid(10))
                    event('item/completed', item=history[-1])
                    event('item/completed', item=dict(history[-1], itemId=uid(55), text='Updated sample'))
                if case == 'resume-starting':
                    bound.update(status='running', activeTurnId=admission)
                if case in ('active','during','early','withdraw') or (case=='overlap' and held_models):
                    bound.update(status='running', activeTurnId=uid(11))
                result = dict(session=bound, viewCursor=f'v15:{sid}:5', history=envelope, pendingRequests=[])
                if case == 'replay-early' and not held_once:
                    held_resume = rid, result
                    held_once = True
                else:
                    if case == 'replay-early':
                        event('session/nameChanged', name='new label')
                    emit(id=rid, result=result)
        else:
            raise AssertionError(f)


if __name__ == '__main__':
    host(sys.argv[1], Path(sys.argv[2]))
