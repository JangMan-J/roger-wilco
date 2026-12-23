#!/usr/bin/env python3
"""Exercise catalog ACP initialize, generated command hooks, and a no-approval tool turn."""
import asyncio
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile


def fixture(cwd, version):
    overlay = Path(os.environ['BAN_FIXTURE_HOME'])
    hooks = json.loads((overlay / 'hooks.json').read_text())['hooks'].get('PreToolUse', [])
    # The broker and the static gate are separate command hooks.
    (overlay.parent / 'endpoint.json').unlink()
    for line in sys.stdin:
        msg = json.loads(line)
        method = msg['method']
        p = msg.get('params', {})
        if method == 'initialize':
            assert 'roger.toolPolicy' not in line, msg
            result = dict(protocolVersion=version, info=dict(name='fixture', version='1'), capabilities=dict(session={}))
            if version == 1:
                result = dict(protocolVersion=1, agentInfo=dict(name='fixture', version='1'), agentCapabilities={})
        elif method == 'session/new':
            result = dict(sessionId='s1')
        elif method == 'session/prompt':
            for name, marker in [('shell.exec', 'banned-ran'), ('shellXexec', 'allowed-ran')]:
                denied = False
                for rule in hooks:
                    if not re.search(rule.get('matcher', '.*'), name):
                        continue
                    for handler in rule['hooks']:
                        call = subprocess.run(handler['command'], shell=True, text=True, capture_output=True,
                            input=json.dumps(dict(hookEventName='PreToolUse', sessionId='s1', toolName=name)), timeout=2)
                        if call.returncode:
                            denied |= handler.get('failClosed', False)
                        else:
                            verdict = json.loads(call.stdout)
                            if verdict.get('decision') == 'deny':
                                assert handler.get('failClosed') is True, handler
                                denied = True
                if not denied:
                    (cwd / marker).touch()
            result = dict(stopReason='end_turn') if version == 1 else dict(messageId='turn')
        elif method == 'session/set_config_option':
            result = {}
        else:
            raise AssertionError(msg)
        print(json.dumps(dict(jsonrpc='2.0', id=msg['id'], result=result)), flush=True)


async def exercise(binary, declared, policy, version):
    with tempfile.TemporaryDirectory(prefix='roger-ban-') as root:
        cwd = Path(root)
        cfg = cwd / 'targets.json'
        hooks = dict(transport='command', format='nested_hooks_map', reply_style='empty',
            overlay=dict(env_key='BAN_FIXTURE_HOME', base_dir=root + '/base', config_rel_path='hooks.json', preserve_subdirs=[]),
            events=[dict(wire_event='PreToolUse', kind='tool_before', matcher='.*', timeout_secs=1)])
        if declared:
            hooks['deny_policy'] = dict(reply=dict(decision='deny', reason='tool policy'),
                aliases={'exec_command': 'shell.exec'}, on_failure={'failClosed': True})
        cfg.write_text(json.dumps(dict(include_defaults=False, targets=[dict(id='fixture', harness_label='fixture',
            transport='local', acp_version=version, hooks=hooks,
            command=[sys.executable, __file__, '--fixture', root, str(version)])])))
        env = dict(os.environ, XDG_RUNTIME_DIR=root + '/runtime', ROGER_ACP_CACHE=root + '/cache.json')
        proc = await asyncio.create_subprocess_exec(binary, 'acp', 'open', '--config', str(cfg), 'fixture/sample',
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, env=env)

        async def request(rid, method, **params):
            proc.stdin.write((json.dumps(dict(jsonrpc='2.0', id=rid, method=method, params=params)) + '\n').encode())
            await proc.stdin.drain()
            while line := await proc.stdout.readline():
                frame = json.loads(line)
                if frame.get('id') == rid:
                    return frame
            raise AssertionError(f'closed before {method}')

        try:
            async with asyncio.timeout(8):
                cap = {'_meta': {'roger.toolPolicy': {'deny': ['exec_command']}}} if policy else {}
                opened = await request(1, 'initialize', protocolVersion=2, capabilities=cap, info=dict(name='r3',version='1'))
                if not declared and policy:
                    assert 'cannot enforce' in json.dumps(opened.get('error', {})).lower(), opened
                else:
                    assert opened.get('result', {}).get('protocolVersion') == 2, opened
                    setup = await request(2, 'session/new', cwd=root, mcpServers=[])
                    assert setup.get('result', {}).get('sessionId') == 's1', setup
                    await request(3, 'session/prompt', sessionId='s1', idempotencyKey='one', prompt=[dict(type='text', text='run both')])
                    assert (cwd/'allowed-ran').exists(), 'the allow control did not run'
                    assert (cwd/'banned-ran').exists() != policy, 'blocked tool ran without a permission request or available hook broker'
        finally:
            proc.stdin.close()
            try:
                await asyncio.wait_for(proc.wait(), 4)
            except TimeoutError:
                proc.kill()
                await proc.wait()


if __name__ == '__main__':
    if sys.argv[1] == '--fixture':
        fixture(Path(sys.argv[2]), int(sys.argv[3]))
    else:
        for args in [(True, True, 1), (True, True, 2), (True, False, 2), (False, True, 2)]:
            asyncio.run(exercise(sys.argv[1], *args))
