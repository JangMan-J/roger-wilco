"""Synthetic stable MSP host. Reads one isolated scenario on stdio; no provider."""
import json
import sys
from pathlib import Path
from uuid import UUID

SID = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
FIRST_ID = '01a29c19-bb87-7135-9040-b1cd1205d377'
NEXT = '01a29c19-d324-7932-af33-72f76e3b7221'
QUESTION = '01a29c19-c9f1-77e0-a405-8f096b3d0018'
MODEL = 'test-model'
STAMP = '2026-01-01T00:00:00Z'


def stored(root, model, count):
    return dict(sessionId=SID, workspaceRoot=root, status='idle', activeTurnId=None, path='', providerId='local',
                modelId=model, turnCount=count, forkedFrom=None, createdAt=STAMP, updatedAt=STAMP)


def run(case, folder):
    seq = starts = 0
    commands = set()
    turn_id = None
    wire = (folder / 'msp.jsonl').open('w', buffering=1)

    def emit(**frame):
        body = dict(jsonrpc='2.0', **frame)
        print(json.dumps(['host', body]), file=wire)
        print(json.dumps(body), flush=True)

    def event(method, **fields):
        nonlocal seq
        seq += 1
        pos = dict(id=str(UUID(int=seq, version=4)), sequence=seq)
        source = dict(stream=dict(kind='session', id=SID), first=pos, last=pos)
        p = dict(sessionId=SID, viewCursor=f'v15:{SID}:{seq}', sourceRange=source, **fields)
        emit(method=method, params=p)
        return p

    def finish():
        event('turn/completed', turnId=turn_id, terminal='completed')

    def tokens(raw, prompt, output, read, write, thought, cumulative):
        usage = dict(inputTokens=raw, outputTokens=output, cachedTokens=read, cacheReadTokens=read,
                     cacheWriteTokens=write, reasoningTokens=thought)
        event('session/tokenUsage', turnId=turn_id, modelId=MODEL, usage=usage,
              promptTokens=prompt, totalTokens=prompt + output, cumulative=cumulative)

    def begin(p):
        if case == 'work':
            if starts == 1:
                # Cache can be beside or inside raw input. The counted-once field is promptTokens.
                tokens(80, 100, 17, 15, 5, 4, dict(promptTokens=100, outputTokens=17, totalTokens=117,
                                                  cacheReadTokens=15, cacheWriteTokens=5))
                tokens(60, 60, 13, 8, 0, 2, dict(promptTokens=160, outputTokens=30, totalTokens=190,
                                                 cacheReadTokens=23, cacheWriteTokens=5))
            else:
                tokens(9, 9, 3, 0, 0, 0, dict(promptTokens=169, outputTokens=33, totalTokens=202,
                                              cacheReadTokens=23, cacheWriteTokens=5))
        elif case == 'prior':
            # A session with earlier work behind it (resume): the running total does not start at zero.
            tokens(80, 100, 17, 15, 5, 4, dict(promptTokens=1100, outputTokens=217, totalTokens=1317,
                                              cacheReadTokens=1015, cacheWriteTokens=205))
            tokens(60, 60, 13, 8, 0, 2, dict(promptTokens=1160, outputTokens=230, totalTokens=1390,
                                             cacheReadTokens=1023, cacheWriteTokens=205))
        elif case == 'thought':
            def item(revision, status, **more):
                return dict(itemId='r1', turnId=turn_id, kind='reasoning', revision=revision, status=status, **more)
            # On reattach a delta may be the first surviving frame of a reasoning item.
            emit(method='item/delta', params=dict(sessionId=SID, viewCursor=f'v15:{SID}:d', itemId='r1',
                                                  field='text', delta='RAW-REASONING before start'))
            event('item/started', item=item(1, 'inProgress'))
            for field, delta in (('summary.0', 'First part'), ('summary.1', 'Second part'),
                                 ('text', 'RAW-REASONING delta')):
                emit(method='item/delta', params=dict(sessionId=SID, viewCursor=f'v15:{SID}:d', itemId='r1',
                                                      field=field, delta=delta))
            event('item/completed', item=item(2, 'completed', summary=['First part', 'Second part'],
                                              text='RAW-REASONING whole'))
            event('item/started', item=dict(itemId='r2', turnId=turn_id, kind='reasoning', revision=1,
                                            status='inProgress'))
            event('item/completed', item=dict(itemId='r2', turnId=turn_id, kind='reasoning', revision=2,
                                              status='completed', summary=[], text='RAW-REASONING only',
                                              fallbackText='RAW-REASONING fallback'))
            event('item/completed', item=dict(itemId='r3', turnId=turn_id, kind='reasoning', revision=1,
                                              status='completed', summary=['Public summary']))
        elif case in ('length', 'content_filter'):
            event('turn/completed', turnId=turn_id, terminal='completed', finishReason=case)
            return
        elif case == 'notice':
            event('session/modelChanged', modelId='shallow', providerId='local', source='policy')
            event('session/reasoningEffortChanged', reasoningEffort='medium', source='policy')
        elif case == 'context':
            event('session/contextUsage', pressure='normal', usedTokens=731, windowTokens=8192)
        elif case == 'quota':
            # Host-global, not a session-scoped notification.
            emit(method='usage/changed', params=dict(tier='test', observedAtMs=1893456000000,
                 window=dict(usedPercent=27, resetsAtMs=1893474000000, windowDurationMins=300),
                 weekly=dict(usedPercent=100, resetsAtMs=1894060800000)))
        elif case == 'exhausted':
            event('turn/completed', turnId=turn_id, terminal='failed',
                  error=dict(kind='modelError', message='Subscription quota exhausted.', retryable=False,
                             quota=dict(limitKind='tierLimit', resetsAtMs=1797884527000)))
            return
        elif case == 'question':
            q = dict(id='color', header='Color', question='Which paint color?', selection=dict(mode='single'),
                     options=[dict(label='Blue'), dict(label='Red')])
            request = event('userInput/requested', turnId=turn_id, itemId=NEXT, toolCallId='call_native',
                            userInputId=QUESTION, toolName='ask_user', questions=[q])
            emit(id='presentation-34', method='userInput/request', params=request)
            return
        elif case == 'form':
            options = lambda *labels: [dict(label=x, description=x + ' one') for x in labels]
            questions = [dict(id='size', header='Size', question='Which sizes?', options=options('S', 'M', 'L'),
                              selection=dict(mode='multiple', maxSelections=2)),
                         dict(id='color', header='Color', question='Which paint color?', options=options('Blue', 'Red'),
                              selection=dict(mode='single'))]
            if p['input'][0]['text'] != 'go':
                return finish()
            request = event('userInput/requested', turnId=turn_id, itemId=NEXT, toolCallId='call_native',
                            userInputId=f'ask-{starts}', toolName='ask_user', questions=questions)
            emit(id=f'form-{starts}', method='userInput/request', params=request)
            if starts == 1:  # The host re-issues a pending prompt on subscribe.
                emit(id='form-again', method='userInput/request', params=request)
            return
        elif case == 'steer':
            return  # Wait for a steering request.
        finish()

    for line in sys.stdin:
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=wire)
        method, rid, p = f.get('method'), f.get('id'), f.get('params', {})
        if method is None and case == 'form':
            assert f.get('result') == {}, f
            continue
        if method is None:
            assert rid == 'presentation-34', f
            if 'error' in f:
                finish()  # Let pre-feature binaries settle; the driver checks the receipt separately.
            continue
        if method == 'initialize':
            emit(id=rid, result=dict(serverInfo=dict(name='synthetic', version='1'), userAgent='fixture',
                 museHome=str(folder), platformFamily='unix', platformOs='linux', grantedCapabilities=[],
                 experimentalApi=False, schema=dict(version=1, compatibilityEpoch=2, fingerprint='sha256:' + '0'*64)))
            continue
        if method == 'initialized':
            continue
        if method == 'model/list':
            model = dict(modelId=MODEL, displayLabel='Test', providerId='local', profileId=None,
                         isActive=True, isDefault=True, description=None, releaseDate=None, cost=None,
                         contextLimit=8192, outputLimit=1024, defaultReasoningEffort='high', variants=['high', 'xhigh'],
                         reasoningEffortVariants=[dict(tier='high'), dict(tier='xhigh')])
            if case in ('switch', 'notice', 'resumed'):
                efforts = ['minimal', 'low', 'medium', 'high', 'xhigh']
                rows = [('deep', efforts + ['max']), ('shallow', efforts), ('plain', []), ('top', ['high', 'ultra'])]
                models = [dict(model, modelId=name, variants=tiers, defaultReasoningEffort='high' if tiers else None)
                          for name, tiers in rows]
                emit(id=rid, result=dict(models=models, providerId='local', profileId=None, source='fakeCatalog'))
                continue
            emit(id=rid, result=dict(models=[] if case == 'empty-list' else [model], providerId='local', profileId=None, source='fakeCatalog'))
            continue
        if method == 'session/resume':
            assert case == 'resumed' and p['sessionId'] == SID, f
            session = stored(str(folder), 'shallow', 1)
            # As the schema says: excluded items serve no folded state; a snapshot carries the standing effort.
            history = dict(mode='none', items=None, snapshot=None, noneReason='excluded')
            if not p.get('excludeItems') and p.get('history') == 'snapshot':
                state = dict(reasoningEffort=dict(reasoningEffort='xhigh', source='user'))
                history = dict(mode='snapshot', items=None, snapshot=dict(state=state))
            emit(id=rid, result=dict(session=session, viewCursor=f'v15:{SID}:5', history=history,
                                     pendingRequests=[]))
            continue
        if method == 'usage/read':
            emit(id=rid, result={})
            continue
        cmd = p['commandId']
        assert UUID(cmd).version == 7 and cmd not in commands, f
        commands.add(cmd)
        ack = dict(commandId=cmd, status='accepted')
        if method == 'session/start':
            session = stored(p['workspaceRoot'], 'deep' if case in ('switch', 'notice') else MODEL, 0)
            emit(method='session/started', params=dict(session=session))
            emit(id=rid, result=dict(session=session, viewCursor='pending:seam-c-session-view-fold'))
            continue
        assert p['sessionId'] == SID, f
        if method == 'session/setReasoningEffort':
            assert case == 'switch' or (case == 'effort' and p['reasoningEffort'] == 'xhigh'), f
            emit(id=rid, result=ack)
            event('session/reasoningEffortChanged', reasoningEffort=p['reasoningEffort'], source='user')
        elif method == 'session/setModel' and case in ('switch', 'empty-list'):
            emit(id=rid, result=ack)
        elif method == 'turn/start':
            starts += 1
            assert starts == 1 or case == 'form' or (case == 'work' and starts == 2), f
            turn_id = FIRST_ID if starts == 1 else NEXT if case != 'form' else f'turn-{starts}'
            assert turn_id != cmd and (case == 'form' or p['input'] == [dict(type='text', text='go')]), f
            emit(id=rid, result=dict(ack, turnId=turn_id, startedNewTurn=True, disposition='started'))
            event('turn/started', turnId=turn_id, commandId=cmd)
            begin(p)
        elif method == 'turn/steer':
            assert case == 'steer' and p['expectedTurnId'] == turn_id, f
            assert p['input'] == [dict(type='text', text='adjust')], f
            emit(id=rid, result=dict(ack, turnId=turn_id))
            finish()
        elif case in ('form', 'question') and method in ('userInput/interrupt', 'userInput/cancel'):
            assert p['userInputId'] == (f'ask-{starts}' if case == 'form' else QUESTION), f
            emit(id=rid, result=dict(ack, userInputId=p['userInputId']))
            event('userInput/settled', userInputId=p['userInputId'], outcome='interrupted', answers=[],
                  clarification=None, decidedAt=STAMP, decidedByCommandId=cmd, reason=None)
            event('turn/completed', turnId=turn_id, terminal='cancelled' if method == 'userInput/interrupt' else 'completed')
        elif case == 'form' and method == 'session/leave':
            emit(id=rid, result=ack)
            emit(method='session/leaveCompleted', params=dict(sessionId=SID, commandId=cmd, outcome='released'))
        else:
            raise AssertionError(f)


if __name__ == '__main__':
    run(sys.argv[1], Path(sys.argv[2]))
