"""Synthetic stable MSP host. Reads one isolated scenario on stdio; no provider."""
import json
import sys
from pathlib import Path
from uuid import UUID

SID = '01a29c19-baf7-7ac3-ba82-5b54507ebf23'
TURN = '01a29c19-bb87-7135-9040-b1cd1205d377'
NEXT = '01a29c19-d324-7932-af33-72f76e3b7221'
QUESTION = '01a29c19-c9f1-77e0-a405-8f096b3d0018'
MODEL = 'test-model'
STAMP = '2026-01-01T00:00:00Z'


def run(case, folder):
    seq = starts = 0
    commands = set()
    turn = None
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
        event('turn/completed', turnId=turn, terminal='completed')

    def tokens(raw, prompt, output, read, write, thought, cumulative):
        usage = dict(inputTokens=raw, outputTokens=output, cachedTokens=read, cacheReadTokens=read,
                     cacheWriteTokens=write, reasoningTokens=thought)
        event('session/tokenUsage', turnId=turn, modelId=MODEL, usage=usage,
              promptTokens=prompt, totalTokens=prompt + output, cumulative=cumulative)

    def begin():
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
        elif case == 'context':
            event('session/contextUsage', pressure='normal', usedTokens=731, windowTokens=8192)
        elif case == 'quota':
            # Host-global, not a session-scoped notification.
            emit(method='usage/changed', params=dict(tier='test', observedAtMs=1893456000000,
                 window=dict(usedPercent=27, resetsAtMs=1893474000000, windowDurationMins=300),
                 weekly=dict(usedPercent=100, resetsAtMs=1894060800000)))
        elif case == 'exhausted':
            event('turn/completed', turnId=turn, terminal='failed',
                  error=dict(kind='modelError', message='Subscription quota exhausted.', retryable=False,
                             quota=dict(limitKind='tierLimit', resetsAtMs=1797884527000)))
            return
        elif case == 'question':
            q = dict(id='color', header='Color', question='Which paint color?', selection=dict(mode='single'),
                     options=[dict(label='Blue'), dict(label='Red')])
            request = event('userInput/requested', turnId=turn, itemId=NEXT, toolCallId='call_native',
                            userInputId=QUESTION, toolName='ask_user', questions=[q])
            emit(id='presentation-34', method='userInput/request', params=request)
            return
        elif case == 'steer':
            return  # Only an actual turn/steer can release this turn.
        finish()

    for line in sys.stdin:
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=wire)
        method, rid, p = f.get('method'), f.get('id'), f.get('params', {})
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
            emit(id=rid, result=dict(models=[model], providerId='local', profileId=None, source='fakeCatalog'))
            continue
        if method == 'usage/read':
            emit(id=rid, result={})
            continue
        cmd = p['commandId']
        assert UUID(cmd).version == 7 and cmd not in commands, f
        commands.add(cmd)
        ack = dict(commandId=cmd, status='accepted')
        if method == 'session/start':
            session = dict(sessionId=SID, workspaceRoot=p['workspaceRoot'], status='idle', activeTurnId=None,
                           path='', providerId='local', modelId=MODEL, turnCount=0, forkedFrom=None,
                           createdAt=STAMP, updatedAt=STAMP)
            emit(method='session/started', params=dict(session=session))
            emit(id=rid, result=dict(session=session, viewCursor='pending:seam-c-session-view-fold'))
            continue
        assert p['sessionId'] == SID, f
        if method == 'session/setReasoningEffort':
            assert case == 'effort' and p['reasoningEffort'] == 'xhigh', f
            emit(id=rid, result=ack)
            event('session/reasoningEffortChanged', reasoningEffort='xhigh', source='user')
        elif method == 'turn/start':
            starts += 1
            assert starts == 1 or (case == 'work' and starts == 2), f
            turn = TURN if starts == 1 else NEXT
            assert turn != cmd and p['input'] == [dict(type='text', text='go')], f
            emit(id=rid, result=dict(ack, turnId=turn, startedNewTurn=True, disposition='started'))
            event('turn/started', turnId=turn, commandId=cmd)
            begin()
        elif method == 'turn/steer':
            assert case == 'steer' and p['expectedTurnId'] == turn, f
            assert p['input'] == [dict(type='text', text='adjust')], f
            emit(id=rid, result=dict(ack, turnId=turn))
            finish()
        elif method == 'userInput/cancel':
            assert case == 'question' and p['userInputId'] == QUESTION, f
            emit(id=rid, result=dict(ack, userInputId=QUESTION))
            event('userInput/settled', userInputId=QUESTION, outcome='cancelled', answers=[], clarification=None,
                  decidedAt=STAMP, decidedByCommandId=cmd, reason=None)
            finish()
        else:
            raise AssertionError(f)


if __name__ == '__main__':
    run(sys.argv[1], Path(sys.argv[2]))
