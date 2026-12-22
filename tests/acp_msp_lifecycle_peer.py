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


def transcript(turn):
    base = dict(turnId=turn, revision=1, status='completed', recordedAt=STAMP)
    return [dict(base, kind='userMessage', itemId=uid(1), commandId=turn, text='Read sample'),
            dict(base, kind='toolCall', itemId=uid(2), callId='call_provider_only', tool='read',
                 args='{"path":"sample"}', visibleOutput='old evidence'),
            dict(base, kind='agentMessage', itemId=uid(3), text='Found sample')]


def host(case, folder):
    log = (folder/'msp.jsonl').open('w', buffering=1)
    commands = set()
    seq = 0
    root = str(folder/'project')
    history = transcript(uid(10))
    origin = None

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

    def session(sid, turns):
        return dict(sessionId=sid, workspaceRoot=root, status='idle', activeTurnId=None,
                    modelId='model35', providerId='fixture', path='', turnCount=turns,
                    forkedFrom=origin if sid == FORK else None, createdAt=STAMP, updatedAt=STAMP)

    def live(turn):
        nonlocal history
        event('turn/started', turnId=turn, commandId=turn)
        if case in ('fork', 'child'):
            history = transcript(turn)
            for row in history:
                event('item/completed', item=row)
        elif case == 'plan':
            for revision, states in enumerate([('completed', 'inProgress', 'pending'),
                                               ('completed', 'completed', 'inProgress')], 1):
                rows = [dict(text=t, status=s) for t, s in zip(('Inspect', 'Change', 'Check'), states)]
                event('session/todoListChanged', items=rows, revision=revision, sourceTool='todo_write')
        elif case == 'subagent':
            sub = dict(kind='subagent', itemId=uid(4), turnId=turn, subagentId=uid(5), childSessionId=SUB,
                       agentPath='reviewer', depth=1, role='reviewer', objective='Review sample')
            event('item/started', item=dict(sub, revision=1, status='inProgress', controlStatus='running'))
            event('item/completed', item=dict(sub, revision=2, status='completed', controlStatus='resultReady',
                  resultStatus='completed', result=dict(summary='Checked', artifactRefs=[], evidenceRefs=[])))
        else:
            event('item/completed', item=dict(kind='agentMessage', turnId=turn, itemId=uid(6),
                                             status='completed', revision=1, text='Setup accepted'))
        event('turn/completed', turnId=turn, terminal='completed')

    for line in sys.stdin:
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=log)
        method, rid, p = f['method'], f.get('id'), f.get('params', {})
        if method == 'initialize':
            grants = [v for v in p['capabilities'].get('requestedCapabilities', []) if v == 'sessionMcp']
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
            emit(id=rid, result=dict(models=[row], providerId='fixture', profileId=None, source='fakeCatalog'))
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
                if p.get('excludeItems'):
                    envelope = dict(mode='none', items=None, snapshot=None, noneReason='excluded')
                emit(id=rid, result=dict(session=session(sid, 1), viewCursor=f'v15:{sid}:5',
                                        history=envelope, pendingRequests=[]))
        else:
            raise AssertionError(f)


if __name__ == '__main__':
    host(sys.argv[1], Path(sys.argv[2]))
