"""Grok-style ACPv1 stdio donor. Pure JSON lines, no external services."""
import json
from pathlib import Path
import sys

SID = '0e523026-a291-4bc5-abcb-96960b0b21ea'
MODEL = dict(id='model', category='model', type='select', name='Model', currentValue='fixture',
             options=[dict(value='fixture', name='Offline fixture')])
COMMANDS = [dict(name='compact', description='Compress history', input=None),
            dict(name='scope', description='Choose scope', input=dict(hint='file|tree'))]
PLAN = dict(sessionUpdate='plan_update', plan=dict(type='items', planId='g1-check', entries=[
    dict(content='Read the fixture', priority='medium', status='completed'),
    dict(content='Check the result', priority='high', status='in_progress')]))


def usage(turn):
    # Session totals. A second completion adds 17 input and 5 output, not 117 and 16.
    inp, out, read, write, thought = [(0, 0, 0, 0, 0), (100, 11, 20, 7, 4), (117, 16, 23, 8, 6)][turn]
    return dict(usage=dict(inputTokens=inp, outputTokens=out, totalTokens=inp + out,
                           cachedReadTokens=read, cacheCreationTokens=write, reasoningTokens=thought,
                           modelCalls=turn, apiDurationMs=turn * 250, numTurns=turn))


def main(folder):
    log = (folder / 'donor.jsonl').open('w', buffering=1)
    turn = 0

    def send(**body):
        frame = dict(jsonrpc='2.0', **body)
        print(json.dumps(['donor', frame]), file=log)
        print(json.dumps(frame), flush=True)

    for line in sys.stdin:
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=log)
        method, params = f.get('method'), f.get('params') or {}
        if 'id' not in f:
            continue
        rid = f['id']
        if method == 'initialize':
            # The installed donor omits agentInfo and uses UUID metadata. No fallback commands.
            result = dict(protocolVersion=1, agentCapabilities=dict(loadSession=True,
                          sessionCapabilities=dict(list={}, resume={}, close={}),
                          _meta={'x.ai/session/turns/list': True}), authMethods=[],
                          _meta=dict(agentId='b712adc7-7dde-44bc-87b1-98c1e58b8705',
                                     agentVersion='2.0.21', grokShell=False))
        elif method == 'session/new':
            result = dict(sessionId=SID, configOptions=[MODEL])
        elif method == 'session/set_config_option':
            result = dict(configOptions=[MODEL])
        elif method == '_x.ai/account/usage':
            result = dict(kind='planUsage', plan='Fixture Plan', period='weekly', usedPercent=42.5,
                          resetsAtMs=1894060800000, onDemand=dict(mode='off', usedCents=777), partialFailure=None)
        elif method == '_x.ai/commands/list':
            result = dict(commands=COMMANDS, tools=[])
        elif method == '_x.ai/session/usage':
            if params.get('sessionId') != SID:
                send(id=rid, error=dict(code=-32602, message='Expected native sessionId'))
                continue
            result = usage(turn)
        elif method == 'session/prompt':
            assert params['sessionId'] == SID and params['prompt'] == [dict(type='text', text=f'probe {turn+1}')], f
            turn += 1
            send(method='_x.ai/session_notification', params=dict(sessionId=SID, update=PLAN))
            send(method='session/update', params=dict(sessionId=SID, update=dict(
                sessionUpdate='agent_message_chunk', content=dict(type='text', text=f'reply {turn}'))))
            result = dict(stopReason='end_turn')  # No prompt usage: only the vendor read can supply it.
        elif method == 'session/close':
            result = {}
        else:
            send(id=rid, error=dict(code=-32601, message='Method not found'))
            continue
        send(id=rid, result=result)


if __name__ == '__main__':
    main(Path(sys.argv[1]))
