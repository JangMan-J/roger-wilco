#!/usr/bin/env python3
"""Synthetic ACPv2 peer + host; captures actual Roger host-wire frames as JSONL."""
import json
import os
from pathlib import Path
import queue
import subprocess
import sys
import tempfile
import threading

TEXT = {'type': 'text', 'text': 'synthetic'}
S = {'sessionId': 's'}
def option(value):
    return {'configId': 'option', 'name': 'Synthetic', 'type': 'boolean', 'currentValue': value}
CAPS = {'session': {'title': {}, 'fork': {}, 'status': {}, 'archive': {}, 'delete': {},
                    'options': {}, 'mcp': {'acp': {}}}, 'auth': {'status': {}}, 'providers': {}, 'quota': {}}

def put(out, **frame):
    print(json.dumps({'jsonrpc': '2.0', **frame}, separators=(',', ':')), file=out, flush=True)

def peer():
    state = {'sessions': {}, 'auth': False, 'providers': {}, 'cancel': [], 'messages': [], 'reverse': {}}
    def update(tag, **body):
        if tag == 'state_update' and 'background' in state and 'background' not in body:
            body['background'] = list(state['background'])
        put(sys.stdout, method='session/update', params={'sessionId': 's', 'update': {'sessionUpdate': tag, **body}})
    for line in sys.stdin:
        f = json.loads(line); method = f.get('method'); p = f.get('params', {}); rid = f.get('id')
        state['messages'].append({'method': method, 'params': p, 'id': rid})
        if method == 'initialize':
            result = {'protocolVersion': 2, 'info': {'name': 'synthetic-peer', 'version': '1'},
                      'authMethods': [{'type': 'agent', 'methodId': 'login', 'name': 'Login'}], 'capabilities': CAPS}
        elif method == 'session/new':
            state['sessions']['s'] = {'cwd': p['cwd'], 'title': None, 'archived': False, 'open': True, 'history': []}
            state['option'] = False
            result = {'sessionId': 's', 'configOptions': [option(False)]}
        elif method == 'session/list':
            result = {'sessions': [{'sessionId': k, 'cwd': v['cwd'], 'title': v['title'], 'archived': v['archived']}
                                   for k, v in state['sessions'].items() if not v['archived']]}
        elif method == 'session/prompt':
            history = state['sessions']['s']['history']; history.append(p['prompt'])
            message = 'msg' if len(history) == 1 else f'msg{len(history)}'
            update('user_message', messageId=message, content=p['prompt'])
            update('state_update', state='running')
            update('agent_message_chunk', messageId=f'answer{len(history)}', content=TEXT)
            update('state_update', state='idle', stopReason='end_turn')
            result = {'messageId': message}
        elif method == '_reverse':
            state['children'] = {'child': 'running', 'sibling': 'running'}
            # Same numeric ID as the outstanding host request tests opposite-direction correlation.
            put(sys.stdout, id=rid, method='session/request_permission', params={**S, 'title': 'Permit?',
                'options': [{'optionId': 'once', 'name': 'Once', 'kind': 'allow_once'}]})
            put(sys.stdout, method='$/cancel_request', params={'requestId': rid})
            put(sys.stdout, id='elic', method='elicitation/create', params={**S, 'mode': 'url',
                'message': 'Open', 'url': 'https://example.org', 'elicitationId': 'url'})
            put(sys.stdout, id='mcp', method='mcp/message', params={'serverId': 'srv', 'requestId': 'inner', 'method': 'tools/list'})
            remaining = {rid, 'elic', 'mcp'}
            while remaining:
                response = json.loads(sys.stdin.readline())
                if response.get('method') == 'mcp/message':
                    state['mcp_notification'] = response['params']
                    continue
                assert response.get('id') in remaining and 'result' in response, response
                remaining.remove(response['id']); state['reverse'][str(response['id'])] = response['result']
            put(sys.stdout, method='elicitation/complete', params={'elicitationId': 'url'})
            put(sys.stdout, method='auth/status_update', params={'state': 'unauthenticated'})
            put(sys.stdout, method='quota/status_update', params={'pools': []})
            update('state_update', state='running')
            update('subagent_update', sessionId='child', capabilities={'cancel': {}})
            update('tool_call_update', toolCallId='t', title='Synthetic tool', status='in_progress', capabilities={'cancel': {}})
            update('terminal_update', terminalId='term', capabilities={'cancel': {}})
            state['background'] = [{'type': 'subagent', 'sessionId': 'child'},
                {'type': 'tool_call', 'toolCallId': 't'}, {'type': 'terminal', 'terminalId': 'term'}]
            update('state_update', state='idle', background=state['background'])
            update('cursor_update', cursorId='pt', capabilities={'rewind': {}},
                   anchor={'type': 'user_message', 'messageId': 'msg', 'position': 'after'})
            result = {'replies': state['reverse']}
        elif method == 'session/set_title':
            state['sessions']['s']['title'] = p['title']; update('session_info_update', title=p['title']); result = {'title': p['title']}
        elif method == 'session/set_config_option':
            if p['configId'] != 'option' or not isinstance(p.get('value'), bool):
                put(sys.stdout, id=rid, error={'code': -32602, 'message': 'Invalid option'})
                continue
            state['option'] = p['value']; result = {'configOptions': [option(p['value'])]}
        elif method == 'session/fork':
            state['sessions']['fork'] = {**state['sessions']['s'], 'history': list(state['sessions']['s']['history'])}
            result = {'sessionId': 'fork'}
        elif method == 'session/rewind':
            state['sessions']['s']['history'] = state['sessions']['s']['history'][:1]
            state['background'] = []
            update('session_rewound', cursorId=p['cursorId']); result = {}
        elif method == 'session/status':
            if p['sessionId'] not in state['sessions']:
                put(sys.stdout, id=rid, error={'code': -32002, 'message': 'Session not found', 'data': {'sessionId': p['sessionId']}})
                continue
            if p.get('_meta', {}).get('park'):
                cancel = json.loads(sys.stdin.readline()); state['cancel'].append(cancel)
                assert cancel.get('method') == '$/cancel_request', cancel
            result = {'status': 'open' if state['sessions']['s']['open'] else 'saved'}
        elif method == 'session/close':
            state['sessions']['s']['open'] = False; result = {}
        elif method == 'session/resume':
            state['sessions']['s']['open'] = True
            if p.get('replayFrom') is not None:
                for i, prompt in enumerate(state['sessions']['s']['history']):
                    update('user_message', messageId='msg' if i == 0 else f'msg{i+1}', content=prompt)
                update('replay_complete')
            update('state_update', state='idle', background=[]); result = {}
        elif method in ('session/archive', 'session/unarchive'):
            state['sessions']['s']['archived'] = method == 'session/archive'
            state['sessions']['s']['open'] = False
            result = {}
        elif method == 'session/delete':
            del state['sessions']['s']; result = {}
        elif method == 'tool_call/cancel':
            state['background'] = [b for b in state['background'] if b.get('toolCallId') != p['toolCallId']]
            state['tool_cancelled'] = p['toolCallId']; update('tool_call_update', toolCallId=p['toolCallId'], status='cancelled'); result = {}
        elif method == 'terminal/cancel':
            state['background'] = [b for b in state['background'] if b.get('terminalId') != p['terminalId']]
            state['terminal_cancelled'] = p['terminalId']; update('terminal_update', terminalId=p['terminalId'], exitStatus={'exitCode': 1}); result = {}
        elif method == 'session/cancel':
            state['cancel'].append(f)
            if p['sessionId'] in state.get('children', {}):
                state['children'][p['sessionId']] = 'stopped'
                state['background'] = [b for b in state['background'] if b.get('sessionId') != p['sessionId']]
                update('subagent_update', sessionId=p['sessionId'], state={'state': 'idle', 'background': []})
            continue
        elif method == 'mcp/message' and rid is None:
            state['mcp_notification'] = p; continue
        elif method == '$/cancel_request':
            state['cancel'].append(f); continue
        elif method == 'auth/login': state['auth'] = True; result = {}
        elif method == 'auth/logout': state['auth'] = False; result = {}
        elif method == 'auth/status': result = {'state': 'authenticated' if state['auth'] else 'unauthenticated'}
        elif method == 'providers/set': state['providers'][p['providerId']] = p; result = {}
        elif method == 'providers/disable': state['providers'].pop(p['providerId'], None); result = {}
        elif method == 'providers/list':
            configured = state['providers'].get('p')
            current = {'apiType': configured['apiType'], 'baseUrl': configured['baseUrl']} if configured else None
            result = {'providers': [{'providerId': 'p', 'supported': ['vertex'], 'required': False, 'current': current}]}
        elif method == 'quota/status': result = {'pools': []}
        elif method == 'session/options': result = {}
        elif method == '_state': result = state
        else:
            if rid is None: continue
            put(sys.stdout, id=rid, error={'code': -32601, 'message': 'fixture method not implemented'}); continue
        if rid is not None: put(sys.stdout, id=rid, result=result)

def run(binary, route, directory):
    directory.mkdir(parents=True, exist_ok=True)
    capture = directory / f'{route}.jsonl'
    events, recv = [], queue.Queue()
    home = directory / 'home'; home.mkdir(exist_ok=True)
    env = dict(os.environ, HOME=str(home), XDG_CONFIG_HOME=str(home/'config'), XDG_STATE_HOME=str(home/'state'),
               XDG_CACHE_HOME=str(home/'cache'), TMPDIR=str(directory))
    with tempfile.TemporaryDirectory(dir=directory, prefix='fixture-') as tmp:
        config = Path(tmp)/'targets.json'
        config.write_text(json.dumps({'include_defaults': False, 'targets': [{'id': 'synthetic', 'harness_label': 'synthetic',
            'transport': 'local', 'acp_version': 2,
            'command': [sys.executable, '-I', str(Path(__file__).resolve()), '--peer']}]}))
        cmd = [str(binary), 'acp', 'agent', '--config', str(config), '--target', 'synthetic'] if route == 'agent' else [
            str(binary), 'acp', 'open', '--config', str(config), '--agent-default', 'synthetic/default']
        with (directory/f'{route}.stderr').open('w') as err:
            proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err, text=True, env=env, cwd=tmp)
            def reader():
                for line in proc.stdout:
                    try: recv.put(json.loads(line))
                    except Exception as exc: recv.put(exc)
                recv.put(None)
            threading.Thread(target=reader, daemon=True).start()
            def send(**f):
                frame = {'jsonrpc': '2.0', **f}; events.append({'sender': 'client', 'frame': frame})
                print(json.dumps(frame), file=proc.stdin, flush=True)
            def get():
                try: f = recv.get(timeout=8)
                except queue.Empty: raise AssertionError('Roger output timeout')
                if not isinstance(f, dict): raise AssertionError(f'Roger closed or malformed output: {f}')
                events.append({'sender': 'agent', 'frame': f}); return f
            def wait(rid, error=False):
                while True:
                    f = get(); method = f.get('method')
                    if method and 'id' in f:
                        if method == 'session/request_permission': result = {'outcome': {'outcome': 'cancelled'}}
                        elif method == 'elicitation/create': result = {'action': 'accept'}
                        elif method == 'mcp/message':
                            send(method='mcp/message', params={'serverId': f['params']['serverId'],
                                 'requestId': f['params']['requestId'], 'method': 'notifications/progress',
                                 'params': {'progressToken': 'inner', 'progress': 1}})
                            result = {'result': {'tools': []}}
                        else: raise AssertionError(f'unexpected reverse request: {f}')
                        send(id=f['id'], result=result)
                    elif 'id' in f and not method:
                        assert f['id'] == rid, (rid, f)
                        if error:
                            assert 'error' in f, f
                            return f['error']
                        assert 'result' in f, f
                        return f['result']
            def req(rid, method, params):
                send(id=rid, method=method, params=params); return wait(rid)
            try:
                r = req(1, 'initialize', {'protocolVersion': 2, 'info': {'name': 'synthetic-host', 'version': '1'},
                    'capabilities': {'session': {'rewind': {}, 'promptSuggestions': {}}, 'elicitation': {'url': {}}}})
                assert r['protocolVersion'] == 2
                created = req(2, 'session/new', {'cwd': tmp, 'mcpServers': [{'type': 'acp', 'name': 'server', 'serverId': 'srv'}]})
                assert created['sessionId'] == 's' and created['configOptions'][0]['currentValue'] is False
                assert req(3, 'session/prompt', {**S, 'prompt': [TEXT], 'idempotencyKey': 'key'})['messageId'] == 'msg'
                start = len(events)
                reverse = req(4, '_reverse', {})['replies']
                seen_methods = {e['frame'].get('method') for e in events[start:] if e['sender'] == 'agent'}
                assert {'elicitation/complete', 'auth/status_update', 'quota/status_update'} <= seen_methods
                assert reverse['4']['outcome']['outcome'] == ('cancelled' if route == 'agent' else 'selected')
                assert reverse['elic']['action'] == 'accept'
                assert reverse['mcp']['result']['tools'] == []
                assert req(5, 'session/set_title', {**S, 'title': 'Stored'})['title'] == 'Stored'
                assert req(6, 'session/list', {})['sessions'][0]['title'] == 'Stored'
                changed = req(7, 'session/set_config_option', {**S, 'type': 'boolean', 'configId': 'option', 'value': True})
                assert changed['configOptions'][0]['currentValue'] is True
                send(id=39, method='session/set_config_option', params={**S, 'type': 'boolean', 'configId': 'missing', 'value': True})
                assert wait(39, error=True)['code'] == -32602
                assert req(8, 'session/fork', {**S, 'cwd': tmp})['sessionId'] == 'fork'
                assert req(33, 'session/prompt', {**S, 'prompt': [TEXT], 'idempotencyKey': 'key2'})['messageId'] == 'msg2'
                req(9, 'auth/login', {'methodId': 'login'})
                assert req(10, 'auth/status', {})['state'] == 'authenticated'
                req(11, 'providers/set', {'providerId': 'p', 'apiType': 'vertex', 'baseUrl': 'https://example.org'})
                assert req(12, 'providers/list', {})['providers'][0]['current']['apiType'] == 'vertex'
                req(13, 'providers/disable', {'providerId': 'p'})
                assert req(34, 'providers/list', {})['providers'][0].get('current') is None
                req(14, 'quota/status', {})
                start = len(events)
                req(15, 'session/options', {'cwd': tmp})
                assert not any(e['frame'].get('method') == 'session/update' for e in events[start:])
                send(method='session/cancel', params={'sessionId': 'child'})
                start = len(events)
                req(16, 'tool_call/cancel', {**S, 'toolCallId': 't'})
                updates = [e['frame'].get('params', {}).get('update', {}) for e in events[start:]]
                assert any(u.get('toolCallId') == 't' and u.get('status') == 'cancelled' for u in updates)
                if route == 'agent':
                    assert any(u.get('sessionId') == 'child' and u.get('state', {}).get('state') == 'idle' for u in updates)
                start = len(events)
                req(17, 'terminal/cancel', {**S, 'terminalId': 'term'})
                updates = [e['frame'].get('params', {}).get('update', {}) for e in events[start:]]
                assert any(u.get('terminalId') == 'term' and u.get('exitStatus', {}).get('exitCode') == 1 for u in updates)
                send(id=18, method='session/status', params={**S, '_meta': {'park': True}})
                send(method='$/cancel_request', params={'requestId': 18})
                assert wait(18)['status'] == 'open'
                req(19, 'session/rewind', {**S, 'cursorId': 'pt'})
                after_rewind = req(35, '_state', {})
                assert len(after_rewind['sessions']['s']['history']) == 1
                assert len(after_rewind['sessions']['fork']['history']) == 1
                req(20, 'session/close', S)
                assert req(36, 'session/status', S)['status'] == 'saved'
                start = len(events)
                req(21, 'session/resume', {**S, 'cwd': tmp, 'replayFrom': {'type': 'start'}})
                replay = [e['frame'].get('params', {}).get('update', {}).get('sessionUpdate') for e in events[start:]]
                assert replay.index('user_message') < replay.index('replay_complete')
                req(22, 'session/archive', S)
                req('repeat', 'session/archive', S)
                assert all(item['sessionId'] != 's' for item in req(23, 'session/list', {})['sessions'])
                req(24, 'session/unarchive', S)
                req('again', 'session/unarchive', S)
                assert any(item['sessionId'] == 's' for item in req(25, 'session/list', {})['sessions'])
                req(26, 'session/delete', S)
                send(id=38, method='session/status', params=S)
                assert wait(38, error=True)['code'] == -32002
                req(27, 'auth/logout', {})
                assert req(37, 'auth/status', {})['state'] == 'unauthenticated'
                snapshot = req(28, '_state', {})
                assert not snapshot['auth'] and 's' not in snapshot['sessions'] and 'fork' in snapshot['sessions']
                assert snapshot['option'] is True and snapshot['providers'] == {}
                # The registered target disables children. No announcement,
                # no grant: Roger ignores the attempted child cancellation.
                assert snapshot['children'] == {'child': 'stopped' if route == 'agent' else 'running', 'sibling': 'running'}
                assert snapshot['tool_cancelled'] == 't' and snapshot['terminal_cancelled'] == 'term'
                forwarded = snapshot.get('mcp_notification', {}).get('requestId') == 'inner'
                print(f'{route}: MCP notification forwarded to synthetic peer: {forwarded}')
                assert any(c.get('method') == 'session/cancel' and c['params']['sessionId'] == 'child' for c in snapshot['cancel']) == (route == 'agent')
                assert any(c.get('method') == '$/cancel_request' and c['params']['requestId'] == 18 for c in snapshot['cancel'])
                print(f'{route}: PASS synthetic state and reverse correlation; capture={capture}; frames={len(events)}')
                assert forwarded, 'host MCP notification did not reach synthetic peer'
            finally:
                capture.write_text(''.join(json.dumps(e, separators=(',', ':'))+'\n' for e in events))
                proc.stdin.close()
                try: proc.wait(timeout=5)
                except subprocess.TimeoutExpired: proc.kill(); proc.wait()
                proc.stdout.close()

if __name__ == '__main__':
    if len(sys.argv) > 1 and sys.argv[1] == '--peer': peer()
    else:
        with tempfile.TemporaryDirectory() as scratch:
            for route in ('agent', 'open'):
                run(Path(sys.argv[1]).resolve(), route, Path(sys.argv[2] if len(sys.argv) > 2 else scratch))
