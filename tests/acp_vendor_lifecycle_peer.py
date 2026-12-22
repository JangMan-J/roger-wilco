"""Synthetic Grok Build v1 peer. Mirrors G2 probe4/5, with in-memory session history."""
import json
from pathlib import Path
import sys

SOURCE = '90ab430b-1245-45dc-9424-2b0da1448f37'
CHILD = '7d772ede-d90f-4955-b7d0-a87879f9a3ce'
MODEL = dict(id='model', category='model', type='select', name='Model', currentValue='fixture',
             options=[dict(value='fixture', name='Offline fixture')])


def main(folder):
    log = (folder / 'donor.jsonl').open('w', buffering=1)
    sessions = {}
    serial = 0
    announced = False

    def send(**body):
        frame = dict(jsonrpc='2.0', **body)
        print(json.dumps(['donor', frame]), file=log)
        print(json.dumps(frame), flush=True)

    for line in sys.stdin:
        f = json.loads(line)
        print(json.dumps(['roger', f]), file=log)
        if 'id' not in f:
            continue
        rid, method, p = f['id'], f['method'], f.get('params') or {}
        sid = p.get('sessionId')

        def notify(kind, **data):
            send(method='_x.ai/session_notification', params=dict(sessionId=sid, update=dict(sessionUpdate=kind, **data)))

        if method == 'initialize':
            result = dict(protocolVersion=1, agentCapabilities=dict(loadSession=True,
                          sessionCapabilities=dict(list={}, resume={}, close={}), _meta={'x.ai/session/turns/list': True}),
                          authMethods=[], _meta=dict(agentId='b712adc7-7dde-44bc-87b1-98c1e58b8705',
                                                       agentVersion='2.0.21', grokShell=False))
        elif method == 'session/new' and not sessions:
            sessions[SOURCE] = []
            result = dict(sessionId=SOURCE, configOptions=[MODEL])
        elif method == '_x.ai/session/fork':
            expected = dict(sourceSessionId=SOURCE, sourceCwd=str(folder / 'source'), newCwd=str(folder / 'source'))
            if p != expected or CHILD in sessions or not sessions.get(SOURCE):
                send(id=rid, error=dict(code=-32602, message='bad sourceSessionId/sourceCwd/newCwd or duplicate fork'))
                continue
            sessions[CHILD] = sessions[SOURCE].copy()
            result = dict(newSessionId=CHILD, chatMessagesCopied=4, updatesCopied=4, planStateCopied=False,
                          newCwd=p['newCwd'], parentSessionId=SOURCE)
        elif sid not in sessions:
            send(id=rid, error=dict(code=-32002, message='Session not found'))
            continue
        elif method in ('session/set_config_option', 'session/resume'):
            result = dict(configOptions=[MODEL])
        elif method == 'session/prompt':
            serial += 1
            message = p['prompt'][0]['text']
            points = sessions[sid]
            mid = f'a7d9a2b2-6468-4335-96d7-{serial:012x}'
            points.append(dict(prompt_index=len(points), created_at=f'2026-12-22T07:36:{serial:02d}.518+00:00',
                               num_file_snapshots=0, has_file_changes=False, prompt_preview=message, messageId=mid))
            reply = ' / '.join(row['prompt_preview'] for row in points)
            send(method='session/update', params=dict(sessionId=sid, update=dict(sessionUpdate='agent_message_chunk', messageId=f'answer-{serial}',
                 content=dict(type='text', text=reply))))
            notify('turn_completed', prompt_id=mid, stop_reason='end_turn', elapsed_ms=8)
            result = dict(stopReason='end_turn')
        elif method == '_x.ai/rewind/points':
            # Cursor assistance isolated to the rewind tests, not a claim about Grok discovery.
            if folder.name in ('rewind', 'refused') and not announced:
                notify('cursor_update', cursorId='g2-before-drop', capabilities=dict(rewind={}),
                       anchor=dict(type='agent_message', position='after', messageId='answer-1'))
                announced = True
            result = dict(rewind_points=sessions[sid])
        elif method == '_x.ai/rewind/execute':
            key = p.get('targetPromptIndex')
            if type(key) is not int or not 0 <= key < len(sessions[sid]) or p.get('mode', 'conversation_only') != 'conversation_only':
                send(id=rid, error=dict(code=-32602, message='targetPromptIndex required; conversation only'))
                continue
            success = p.get('force') is True
            result = dict(success=success, target_prompt_index=key, mode='conversation_only',
                          reverted_files=[], clean_files=[], conflicts=[], prompt_text=None, error=None)
            if success:
                result['prompt_text'] = sessions[sid][key]['prompt_preview']
                result['_meta'] = {'x.ai/session/turnsBackwardsCursor': '11854711149214195140:1'}
                del sessions[sid][key:]
        elif method == '_x.ai/compact_conversation':
            notify('auto_compact_started', tokens_used=21347, context_window=256000, percentage=8,
                   reason='Compacting to fit the context window', no_estimate=True)
            notify('auto_compact_completed', tokens_before=21347, tokens_after=9351, elapsed_ms=4694, summary_preview=None)
            result = {}
        elif method == 'session/close':
            result = {}
        else:
            send(id=rid, error=dict(code=-32601, message='Method not found'))
            continue
        send(id=rid, result=result)


if __name__ == '__main__':
    main(Path(sys.argv[1]))
