"""Offline MSP control peer. No real tools, workspace operations, or model calls."""
import json
from pathlib import Path
import sys
from uuid import UUID

PARENT = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
CHILD = '01a29c19-c9f1-77e0-a405-8f096b3d0018'
TARGET = 'worker:review/7'
INSTANCE = 'actor:current/38'
SELECTION = 'selection:38+opaque/== '
NOTE = 'Check résumé ✓'
STAMP = '2026-01-01T00:00:00Z'
SAVED = '01a29c19-d324-7932-af33-000000000031'
PAGE = 'p:test cursor/+=='



def uid(n):
    return f'01a29c19-d324-7932-af33-{n:012x}'


def roster():
    return [dict(subagentId='worker:complete', childSessionId=uid(7), agentPath='archive', depth=1,
                 controlStatus='resultReady', resultReady=True),
            dict(subagentId=TARGET, childSessionId=CHILD, agentPath='reviewer', name='Review', depth=1,
                 controlStatus='running', resultReady=False),
            dict(subagentId='worker:starting', agentPath='writer', depth=1,
                 controlStatus='starting', resultReady=False)]


def points(p):
    candidates = [dict(unitId='unit-2', selection=SELECTION, capability='exact', displayText='DROP', losses=[]),
                  dict(unitId='unit-1', selection='not-actionable', capability='blocked',
                       displayText='KEEP', losses=[dict(reason='unsupported', count=2)])]
    cursor, limit = p.get('cursor'), p.get('limit', 50)
    assert cursor in (None, 'rc1.next-page') and 1 <= limit <= 200, p
    start = int(cursor is not None)
    end = start + limit
    return dict(sessionId=PARENT, sourceInstanceId=INSTANCE, nextCursor='rc1.next-page' if end < 2 else None,
                emptyReason=None, olderHistoryUnavailable=False, candidates=candidates[start:end])


def host(case, folder):
    log = (folder/'msp.jsonl').open('w', buffering=1)
    commands = set()
    seq, turn_id, count, experimental = 0, None, 0, False
    attempt = None
    loaded, name = False, 'initial name'

    def emit(**fields):
        frame = dict(jsonrpc='2.0', **fields)
        print(json.dumps(['host', frame], ensure_ascii=False), file=log)
        print(json.dumps(frame), flush=True)

    def event(method, **fields):
        nonlocal seq
        seq += 1
        pos = dict(id=uid(100+seq), sequence=seq)
        source = dict(stream=dict(kind='session', id=PARENT), first=pos, last=pos)
        emit(method=method, params=dict(sessionId=PARENT, viewCursor=f'v15:{PARENT}:{seq}',
                                        sourceRange=source, **fields))

    def finish():
        event('item/completed', item=dict(kind='agentMessage', itemId=uid(20+count), turnId=turn_id,
              revision=1, status='completed', text='Parent continued'))
        event('turn/completed', turnId=turn_id, terminal='completed')

    def compact(trigger, outcome, n):
        item = dict(kind='compaction', turnId=turn_id, itemId=uid(n), trigger=trigger, tokensBefore=8192)
        event('item/started', item=dict(item, revision=1, status='inProgress'))
        if outcome == 'compacted':
            item.update(status='completed', tokensAfter=1024, strategyId='summary', summarizedThrough='anchor:38')
        elif outcome == 'noop':
            item.update(status='completed', reason='no_compactable_history')
        else:
            item.update(status=outcome, reason='summarizer_failed' if outcome == 'failed' else 'cancelled')
        event('item/completed', item=dict(item, revision=2, outcome=outcome))

    def child(done=False):
        row = roster()[1]
        item = dict(kind='subagent', turnId=turn_id, itemId=uid(8), agentPath=row['agentPath'], depth=1,
                    subagentId=TARGET, childSessionId=CHILD, role='reviewer', objective='Review changes')
        if not done:
            event('item/started', item=dict(item, revision=1, status='inProgress', controlStatus='running'))
        else:
            cancelled = case in ('stop', 'cancel')
            event('item/completed', item=dict(item, revision=2, status='cancelled' if cancelled else 'completed',
                                              controlStatus='closed' if cancelled else 'resultReady'))

    for line in sys.stdin:
        frame = json.loads(line)
        print(json.dumps(['roger', frame], ensure_ascii=False), file=log)
        method, rid, p = frame['method'], frame.get('id'), frame.get('params', {})
        cmd = p.get('commandId')
        if cmd is not None:
            assert UUID(cmd).version == 7 and cmd not in commands, frame
            commands.add(cmd)
        if method == 'initialize':
            caps = p.get('capabilities', {})
            experimental = caps.get('experimentalApi') is True and case != 'stable'
            grants = [n for n in caps.get('requestedCapabilities', []) if n == 'sessionMcp']
            emit(id=rid, result=dict(serverInfo=dict(name='fixture', version='1'), userAgent='fixture',
                 museHome=str(folder), platformFamily='unix', platformOs='linux', grantedCapabilities=grants,
                 experimentalApi=experimental, schema=dict(version=1, compatibilityEpoch=2, fingerprint='sha256:'+'0'*64)))
        elif method == 'initialized':
            continue
        elif method == 'usage/read':
            emit(id=rid, result={})
        elif method == 'session/list':
            cwd = p.get('workspaceRoot')
            here = str(folder/'project')
            cursor = p.get('cursor')
            parent = dict(sessionId=PARENT, workspaceRoot=here, title='generated preview', updatedAt=STAMP)
            saved = dict(sessionId=SAVED, workspaceRoot=str(folder/'other'), title='stale preview',
                         name='stored name', updatedAt=STAMP)
            child_row = dict(sessionId=CHILD, workspaceRoot=here, name='child', kind='subagent')
            if case == 'titles':
                if not loaded:
                    parent['name'] = name
                saved['workspaceRoot'] = here
                emit(id=rid, result=dict(sessions=[parent,saved], nextCursor=None))
            elif cwd == here and cursor is None:
                emit(id=rid, result=dict(sessions=[parent,child_row], nextCursor=None))
            elif cwd is not None or cursor not in (None, PAGE, ''):
                emit(id=rid, error=dict(code=-32602, message='invalid session/list cursor',
                                        data=dict(kind='invalidParams')))
            else:
                sessions, more = {None:([parent,child_row],PAGE), PAGE:([saved],''), '':([],None)}[cursor]
                emit(id=rid, result=dict(sessions=sessions, nextCursor=more))
        elif method == 'session/rename':
            assert case == 'titles' and cmd, frame
            sid = p['sessionId']
            if sid not in (PARENT, SAVED):
                emit(id=rid, error=dict(code=-32020, message='not found',
                                       data=dict(kind='sessionNotFound', sessionId=sid)))
            elif sid == SAVED or not loaded:
                emit(id=rid, error=dict(code=-32024, message='session is not loaded on this host',
                                       data=dict(kind='sessionNotLoaded', sessionId=sid)))
            elif '\x00' in p['name']:
                emit(id=rid, error=dict(code=-32030, message='session/rename rejected: name_invalid',
                                       data=dict(kind='commandRejected', reason='name_invalid', commandId=cmd)))
            elif p['name'] == 'Pending':
                emit(id=rid, result=dict(commandId=cmd, status='accepted'))
            else:
                name = p['name'].lower()
                emit(id=rid, result=dict(commandId=cmd, status='accepted', name=name))
                event('session/nameChanged', name=name, generatedName='automatic title')
        elif method == 'session/leave':
            assert case == 'titles' and loaded and p['sessionId'] == PARENT, frame
            loaded = False
            emit(id=rid, result=dict(commandId=cmd, status='accepted'))
            emit(method='session/leaveCompleted', params=dict(sessionId=PARENT, commandId=cmd, outcome='released'))
        elif method == 'model/list':
            row = dict(modelId='test-model', displayLabel='Test', providerId='fixture', profileId=None,
                       isActive=True, isDefault=True, description=None, releaseDate=None, cost=None,
                       contextLimit=None, outputLimit=None, variants=[])
            emit(id=rid, result=dict(models=[row], providerId='fixture', profileId=None, source='fakeCatalog'))
        elif method == 'session/start':
            loaded = True
            s = dict(sessionId=PARENT, workspaceRoot=str(folder/'project'), status='idle', activeTurnId=None,
                     modelId='test-model', providerId='fixture', path='', turnCount=0, forkedFrom=None,
                     createdAt=STAMP, updatedAt=STAMP)
            emit(method='session/started', params=dict(session=s))
            emit(id=rid, result=dict(session=s, viewCursor='pending:seam-c-session-view-fold'))
            if case == 'titles':
                event('session/nameChanged', name=name, generatedName='automatic title')
        elif method == 'turn/start':
            assert p['sessionId'] == PARENT and cmd, frame
            count += 1
            turn_id = cmd
            emit(id=rid, result=dict(status='accepted', commandId=cmd, turnId=turn_id,
                                     startedNewTurn=True, disposition='started'))
            event('turn/started', turnId=turn_id, commandId=cmd)
            if case in ('list','interrupt','stop','message','cancel'):
                child()  # Keep the parent live until a targeted command arrives.
                continue
            if case == 'auto':
                for n, outcome in enumerate(('compacted', 'failed', 'cancelled'), 40):
                    compact('auto', outcome, n)
            finish()
        elif method == 'session/compact':
            assert turn_id and cmd and p.get('turnId', turn_id) == turn_id and p['sessionId'] == PARENT, frame
            assert set(p) <= {'sessionId','commandId','turnId'}, frame
            if case in ('unavailable', 'slash-rejected'):
                emit(id=rid, error=dict(code=-32030, message='Compaction unavailable',
                     data=dict(kind='commandRejected', commandId=cmd, retryable=False, reason='compaction_unavailable')))
            elif case == 'mismatch':
                emit(id=rid, result=dict(commandId=uid(77), status='accepted'))
            elif case in ('noop', 'slash-noop'):
                emit(id=rid, result=dict(commandId=cmd, status='noop', reason='no_compactable_history'))
            else:
                if case == 'slash-early':
                    compact('manual', 'compacted', 50)
                emit(id=rid, result=dict(commandId=cmd, status='accepted'))
                if case not in ('slash-early', 'slash-cancel'):
                    outcome = {'slash-failed':'failed', 'slash-late-noop':'noop'}.get(case, 'compacted')
                    compact('manual', outcome, 50)
        elif method == 'turn/interrupt' and case == 'slash-cancel':
            assert 'turnId' not in p and p['sessionId'] == PARENT, frame
            emit(id=rid, result=dict(commandId=cmd, status='accepted'))
            compact('manual', 'cancelled', 50)
        elif method == 'subagent/list':
            assert p == dict(sessionId=PARENT), frame
            emit(id=rid, result=dict(subagents=roster()))
            if case == 'list':
                child(True)
                finish()
        elif method in ('subagent/stop', 'subagent/interrupt', 'subagent/sendMessage'):
            assert cmd and p['sessionId'] == PARENT and p['subagentId'] == TARGET, frame
            if method == 'subagent/sendMessage':
                assert p['body'] == NOTE, frame
            emit(id=rid, result=dict(commandId=cmd, status='accepted'))
            child(True)
            finish()
        elif method.startswith('session/rewind'):
            assert experimental and p.get('sessionId') == PARENT, frame
            if method == 'session/rewindPoints':
                assert set(p) <= {'sessionId','cursor','limit'}, frame
                emit(id=rid, result=points(p))
            elif method == 'session/rewind':
                assert cmd and attempt is None and p['selection'] == SELECTION, frame
                assert p['backgroundTasks'] == 'keep' and p['sourceInstanceId'] == INSTANCE, frame
                assert p['childSessionId'] != PARENT and p['publicationCommandId'], frame
                if case == 'stale':
                    emit(id=rid, error=dict(code=-32030, message='Source replaced',
                         data=dict(kind='commandRejected', commandId=cmd, retryable=False, reason='rewind_source_changed')))
                else:
                    attempt = dict(commandId=cmd, publicationCommandId=p['publicationCommandId'],
                                   childSessionId=p['childSessionId'], backgroundTasks='keep', sourceInstanceId=INSTANCE,
                                   phase='preparing', publicationState='pending', sourcePause='notRequested',
                                   error=None, attachCommandId=None, stopProgress=None, stopFailure=None)
                    emit(id=rid, result=dict(commandId=cmd, status='accepted'))
            elif method == 'session/rewindRead':
                assert not cmd and (not p.get('attemptId') or p['attemptId'] == attempt['commandId']), frame
                work = dict(state='known', continuingCount=0, endingPersistentMonitorCount=0) if p.get('includeWork') else None
                emit(id=rid, result=dict(sessionId=PARENT, sourceInstanceId=INSTANCE, automaticContinuation='enabled',
                     backgroundWork=work, rewindAvailability=dict(state='available'),
                     attempt=attempt if p.get('attemptId') else None))
            else:
                raise AssertionError(frame)
        else:
            raise AssertionError(frame)


if __name__ == '__main__':
    host(sys.argv[1], Path(sys.argv[2]))
