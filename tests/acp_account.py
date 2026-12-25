"""Offline account trace: python3 -I tests/acp_account.py /path/to/roger. Synthetic stateful agent only."""
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile
import time

AUTH_REQUIRED, INVALID, UNKNOWN_METHOD, BROKEN = -32000, -32602, -32601, -32603
ACCOUNT_METHODS = ('auth/login', 'auth/logout', 'auth/status', 'providers/list', 'providers/set',
                   'providers/disable', 'quota/status')
SIGNED_OUT = dict(state='unauthenticated', accounts=[])
SIGNED_IN = dict(state='authenticated', accounts=[dict(label='Fixture plan', active=True)])


def pools(used):
    return [dict(poolId='plan', meters=[dict(meterId='sessions', usedPercent=used)])]


def agent(profile, log):
    """A full agent keeps sign-in, provider and usage state. A sparse one has no account methods."""
    wire = open(log, 'a', buffering=1)
    signed_in, sessions, once = False, 0, dict()
    providers = dict(
        main=dict(supported=['_alpha', '_gamma'], required=True,
                  current=dict(apiType='_alpha', baseUrl='https://default.test/main')),
        alt=dict(supported=['_beta'], required=False,
                 current=dict(apiType='_beta', baseUrl='https://default.test/alt')))

    def send(**frame):
        print(json.dumps(dict(jsonrpc='2.0', **frame)), flush=True)

    def status():
        return SIGNED_IN if signed_in else SIGNED_OUT

    for line in sys.stdin:
        frame = json.loads(line)
        method, rid, params = frame.get('method'), frame.get('id'), frame.get('params') or {}
        print(json.dumps([method, params]), file=wire)

        def ok(result):
            send(id=rid, result=result)

        def fail(code, message):
            send(id=rid, error=dict(code=code, message=message))

        if rid is None:
            continue
        if method == 'initialize':
            caps, methods = dict(session={}), []
            if profile == 'full':
                caps.update(auth=dict(status={}), providers={}, quota={})
                methods = [dict(type='agent', methodId='browser', name='Browser'),
                           dict(type='terminal', methodId='tui', name='Terminal')]
            ok(dict(protocolVersion=2, info=dict(name='fixture', version='1'), capabilities=caps,
                    authMethods=methods))
        elif method == '_fx/next':  # One canned reply, to stand for a faulty agent.
            once[params['method']] = params['result']
            ok({})
        elif method == '_fx/emit':
            send(method=params['method'], params=params['params'])
            ok({})
        elif method in once:
            ok(once.pop(method))
        elif method in ACCOUNT_METHODS and profile != 'full':
            fail(UNKNOWN_METHOD, 'Method not found')
        elif method == 'session/new':
            if profile == 'full' and not signed_in:
                fail(AUTH_REQUIRED, 'Authentication required')
                continue
            sessions += 1
            if profile == 'full':
                send(method='quota/status_update', params=dict(pools=pools(10 * sessions)))
            route = {name: row['current'] for name, row in providers.items() if row['current']}
            ok(dict(sessionId=f's{sessions}', _meta={'fixture.route': route}))
        elif method == 'auth/status':
            ok(status())
        elif method in ('auth/login', 'auth/logout'):
            if method == 'auth/login' and params.get('methodId') != 'browser':
                fail(INVALID, 'Unknown method')
                continue
            signed_in = method == 'auth/login'
            send(method='auth/status_update', params=status())
            ok({})
        elif method == 'providers/list':
            ok(dict(providers=[dict(providerId=name, supported=row['supported'], required=row['required'],
                                    **({'current': row['current']} if row['current'] else {}))
                               for name, row in providers.items()]))
        elif method == 'providers/set':
            row = providers.get(params['providerId'])
            if not row or params['apiType'] not in row['supported']:
                fail(INVALID, 'Invalid provider configuration')
                continue
            row['current'] = dict(apiType=params['apiType'], baseUrl=params['baseUrl'])
            ok({})
        elif method == 'providers/disable':
            row = providers.get(params['providerId'])
            if row and row['required']:
                fail(INVALID, 'Provider is required')
                continue
            if row:
                row['current'] = None
            ok({})
        elif method == 'quota/status':
            ok(dict(pools=pools(10 * sessions)))
        else:
            ok({})


class Host:
    def __init__(self, roger, root, profile):
        self.root = root
        self.log = root / f'{profile}.jsonl'
        self.log.touch()
        env = dict(PATH=os.environ['PATH'], HOME=str(root), XDG_CONFIG_HOME=str(root), XDG_STATE_HOME=str(root),
                   XDG_CACHE_HOME=str(root), XDG_DATA_HOME=str(root), XDG_RUNTIME_DIR=str(root),
                   TOKIO_WORKER_THREADS='2')
        self.errors = (root / f'{profile}.stderr').open('wb')
        self.child = subprocess.Popen(
            [roger, 'acp', 'agent', '--', sys.executable, '-I', str(Path(__file__).resolve()), '--agent', profile,
             str(self.log)], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.errors, env=env, cwd=root)
        self.buffer, self.serial, self.seen = b'', 0, []
        offer = dict(protocolVersion=2, info=dict(name='host', version='1'), capabilities=dict(auth=dict(terminal={})))
        assert 'result' in self.call('initialize', offer)

    def read(self):
        end = time.time() + 5
        while b'\n' not in self.buffer:
            ready, _, _ = select.select([self.child.stdout], [], [], max(0, end - time.time()))
            assert ready, 'no reply'
            chunk = os.read(self.child.stdout.fileno(), 65536)
            assert chunk, 'connection closed'
            self.buffer += chunk
        line, self.buffer = self.buffer.split(b'\n', 1)
        assert b'SECRET' not in line, 'a provider header reached the host'
        return json.loads(line)

    def call(self, method, params=None):
        self.serial += 1
        frame = dict(jsonrpc='2.0', id=self.serial, method=method, params=params or {})
        self.child.stdin.write((json.dumps(frame) + '\n').encode())
        self.child.stdin.flush()
        self.seen = []
        while True:
            reply = self.read()
            if reply.get('id') == self.serial and 'method' not in reply:
                return reply
            self.seen.append(reply)

    def notified(self, method):
        """Notifications of `method` delivered before the last reply."""
        return [frame['params'] for frame in self.seen if frame.get('method') == method]

    def reached(self, method):
        return sum(json.loads(line)[0] == method for line in self.log.read_text().splitlines())

    def ok(self, method, params=None):
        before = self.reached(method)
        reply = self.call(method, params)
        assert 'result' in reply, (method, params, reply)
        assert self.reached(method) == before + 1, ('not answered by the agent', method, params)
        return reply['result']

    def error(self, method, params=None, code=INVALID, reaches=False):
        """An error reply; `reaches` says whether the agent is the one to give it."""
        before = self.reached(method)
        reply = self.call(method, params)
        assert reply.get('error', {}).get('code') == code, (method, params, code, reply)
        assert self.reached(method) == before + reaches, ('wrong side refused', method, params)

    def emit(self, method, params):
        self.call('_fx/emit', dict(method=method, params=params))
        return self.notified(method)

    def next_reply(self, method, result):
        self.call('_fx/next', dict(method=method, result=result))

    def close(self):
        self.child.stdin.close()
        try:
            self.child.wait(3)
        except subprocess.TimeoutExpired:
            self.child.kill()
            self.child.wait()
        self.errors.close()


def setting(name, api, url='https://gateway.test/v1'):
    return dict(providerId=name, apiType=api, baseUrl=url, headers={'x-key': 'SECRET'})


def full(host):
    setup = dict(cwd=str(host.root), mcpServers=[])

    def account(expected):
        got = host.ok('auth/status')
        assert got['state'] == expected['state'] and got.get('accounts', []) == expected['accounts'], got

    def changed(expected):
        updates = host.notified('auth/status_update')
        assert len(updates) == 1, ('status update', updates)
        assert updates[0]['state'] == expected['state'] and updates[0].get('accounts', []) == expected['accounts'], \
            updates

    def listing():
        rows = host.ok('providers/list')['providers']
        return {row['providerId']: row.get('current') for row in rows}

    def route():
        return host.ok('session/new', setup)['_meta']['fixture.route']

    def usage(used):
        assert host.ok('quota/status')['pools'] == pools(used)

    # Signed out: status answers, protected work does not, and only real methods sign in.
    account(SIGNED_OUT)
    host.error('session/new', setup, AUTH_REQUIRED, reaches=True)
    host.error('auth/login', dict(methodId='nope'))
    host.error('auth/login', dict(methodId='tui'))
    account(SIGNED_OUT)
    host.error('session/new', setup, AUTH_REQUIRED, reaches=True)

    host.ok('auth/login', dict(methodId='browser'))
    changed(SIGNED_IN)
    account(SIGNED_IN)
    default = dict(apiType='_alpha', baseUrl='https://default.test/main')
    other = dict(apiType='_beta', baseUrl='https://default.test/alt')
    assert route() == dict(main=default, alt=other)
    assert host.notified('quota/status_update') == [dict(pools=pools(10))]
    usage(10)

    # A listing decides what Roger can refuse; a change reaches both listing and use.
    assert listing() == dict(main=default, alt=other)
    host.error('providers/set', setting('ghost', '_alpha'))
    host.error('providers/set', setting('main', '_beta'))
    host.error('providers/disable', dict(providerId='main'))
    assert listing() == dict(main=default, alt=other)
    host.ok('providers/set', setting('main', '_gamma'))
    moved = dict(apiType='_gamma', baseUrl='https://gateway.test/v1')
    assert listing() == dict(main=moved, alt=other)
    assert route() == dict(main=moved, alt=other)
    host.ok('providers/disable', dict(providerId='alt'))
    assert listing() == dict(main=moved, alt=None)
    assert route() == dict(main=moved)
    host.ok('providers/disable', dict(providerId='ghost'))  # Idempotent at the agent.
    assert listing() == dict(main=moved, alt=None)
    usage(30)

    # Logout takes the access away again, and the old listing no longer decides.
    host.ok('auth/logout')
    changed(SIGNED_OUT)
    account(SIGNED_OUT)
    host.error('session/new', setup, AUTH_REQUIRED, reaches=True)
    host.error('providers/set', setting('ghost', '_alpha'), reaches=True)
    listing()
    host.error('providers/set', setting('ghost', '_alpha'))
    host.ok('auth/login', dict(methodId='browser'))
    host.error('providers/set', setting('ghost', '_alpha'), reaches=True)
    listing()
    assert host.emit('auth/status_update', SIGNED_IN) == [SIGNED_IN]
    host.error('providers/set', setting('ghost', '_alpha'), reaches=True)

    # Faulty replies are errors, not state.
    host.next_reply('auth/status', {})
    host.error('auth/status', code=BROKEN, reaches=True)
    row = dict(providerId='ghost', supported=['_alpha'], required=False)
    host.next_reply('providers/list', dict(providers=[row, row]))
    host.error('providers/list', code=BROKEN, reaches=True)
    host.next_reply('quota/status', dict(pools=pools(1) + pools(2)))
    host.error('quota/status', code=BROKEN, reaches=True)
    usage(30)

    # A usage notification replaces the snapshot; a broken one is not delivered.
    assert host.emit('quota/status_update', dict(pools=pools(120))) == [dict(pools=pools(120))]
    assert host.emit('quota/status_update', dict(pools=pools(1) + pools(2))) == []
    repeated = [dict(meterId='m'), dict(meterId='m')]
    assert host.emit('quota/status_update', dict(pools=[dict(poolId='p', meters=repeated)])) == []


def sparse(host):
    """Nothing advertised: requests keep passing through, account notifications do not."""
    assert host.ok('session/new', dict(cwd=str(host.root), mcpServers=[]))['sessionId'] == 's1'
    requests = [('auth/login', dict(methodId='anything')), ('auth/logout', None), ('auth/status', None),
                ('providers/list', None), ('providers/set', setting('ghost', '_alpha')),
                ('providers/disable', dict(providerId='ghost')), ('quota/status', None)]
    for method, params in requests:
        host.error(method, params, UNKNOWN_METHOD, reaches=True)
    assert host.emit('auth/status_update', SIGNED_IN) == [], 'status update without auth.status'
    assert host.emit('quota/status_update', dict(pools=pools(1))) == [], 'quota update without quota'


def main():
    roger = str(Path(sys.argv[1]).resolve())
    root = Path(tempfile.mkdtemp(prefix='acp-account.'))
    failed = False
    for name, trace in (('full', full), ('sparse', sparse)):
        host = None
        try:
            host = Host(roger, root, name)
            trace(host)
            print(name, 'PASS')
        except AssertionError as error:
            failed = True
            print(name, 'RED', error)
        finally:
            if host:
                host.close()
    return failed


if __name__ == '__main__':
    if sys.argv[1] == '--agent':
        agent(*sys.argv[2:])
    else:
        sys.exit(main())
