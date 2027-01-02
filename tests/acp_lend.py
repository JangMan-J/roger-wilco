"""Public boundary: Roger lends one host tool to a donor-spawned stdio child."""
import json
import os
from pathlib import Path
import select
import subprocess
import sys
import tempfile

VERSION = '2026-07-28'
INFO = 'io.modelcontextprotocol/serverInfo'
RUNNING = 'Bash job bg-1122aabb is running in the background. Its result will arrive automatically; continue independent work. Use bash_jobs if progress or cancellation is needed.'


def put(file, **message):
    file.write((json.dumps(dict(jsonrpc='2.0', **message)) + '\n').encode())
    file.flush()


def get(file):
    if not select.select([file], [], [], 10)[0]:
        raise AssertionError('stdio reply timed out')
    line = file.readline()
    assert line, 'stdio closed before reply'
    return json.loads(line)


def donor():
    child = None
    for line in sys.stdin.buffer:
        frame = json.loads(line)
        method = frame.get('method')
        p = frame.get('params', {})
        if method == 'initialize':
            result = {'protocolVersion':2, 'info':{'name':'lend-check','version':'1'},
                      'capabilities':{'session':{'mcp':{'http':{}}}}}
        elif method == 'session/new':
            server, = p['mcpServers']
            result = {'sessionId':'witness', '_meta':{'transport':server['type']}}
            assert 'ROGER_ACP_LEND_STDIO' not in os.environ, 'Roger leaked lend profile env'
            if server['type'] == 'stdio':
                socket = Path(server['args'][-1])
                assert socket.is_socket() and socket.parent.stat().st_mode & 0o777 == 0o700
                result['_meta']['socket'] = str(socket)
                child = subprocess.Popen([server['command'], *server['args']], stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0)
                put(child.stdin, id=1, method='initialize', params={'protocolVersion':'2025-11-25','capabilities':{},'clientInfo':{'name':'fixture','version':'1'}})
                assert get(child.stdout)['result']['capabilities'] == {'tools':{}}
                put(child.stdin, method='notifications/initialized')
                put(child.stdin, id=2, method='tools/list')
                assert [t['name'] for t in get(child.stdout)['result']['tools']] == ['stamp','bash']
                result['_meta']['helper'] = child.pid
        elif method == 'session/prompt':
            assert child is not None
            put(sys.stdout.buffer, id=frame['id'], result={'messageId':'m1'})
            put(child.stdin,id=7,method='tools/call',params={'name':'bash','arguments':{'command':'known background job'}})
            notice=get(child.stdout)['result']['content'][0]['text']
            assert 'job-1122aabb' in notice and 'finish this turn now' in notice, notice
            put(child.stdin,id=8,method='tools/call',params={'name':'bash','arguments':{'command':'stdout imitation'}})
            assert get(child.stdout)['result']['content'][0]['text']==RUNNING
            put(child.stdin, id=3, method='tools/call', params={'name':'stamp','arguments':{'value':'probe'},'_meta':{'progressToken':'held'}})
            progress = get(child.stdout)
            assert progress['method'] == 'notifications/progress' and progress['params']['progressToken'] == 'held', progress
            reply = get(child.stdout)
            assert reply['id'] == 3
            put(sys.stdout.buffer, method='session/update', params={'sessionId':'witness','update':{'sessionUpdate':'agent_message_chunk','content':reply['result']['content'][0]}})
            put(child.stdin, id=4, method='tools/call', params={'name':'stamp','arguments':{'value':'question'}})
            question = get(child.stdout)
            assert question['id']==4 and question['result']['isError'] is True, question
            put(child.stdin, id=5, method='tools/call', params={'name':'stamp','arguments':{'value':'cancel'}})
            started = get(child.stdout)
            assert started['method']=='notifications/progress', started
            put(child.stdin, method='notifications/cancelled', params={'requestId':5})
            put(child.stdin,id=6,method='ping')
            ping = get(child.stdout)
            assert ping['id']==6 and ping['result']=={}, ping
            # vocab-allow: ACP state_update wire value
            put(sys.stdout.buffer, method='session/update', params={'sessionId':'witness','update':{'sessionUpdate':'state_update','state':'idle','stopReason':'end_turn'}})
            continue
        elif method == 'session/close':
            if child is not None:
                child.stdin.close()
                assert child.wait(timeout=5) == 0
                child = None
            result = {}
        else:
            continue
        if 'id' in frame:
            put(sys.stdout.buffer, id=frame['id'], result=result)


def host(roger):
    with tempfile.TemporaryDirectory() as scratch:
        p=Path(scratch)
        config=p/'targets.json'
        config.write_text(json.dumps({'include_defaults':False,'targets':[{'id':'lend-check','harness_label':'Lend test','transport':'local','acp_version':2,'command':sys.executable,'args':[str(Path(__file__).resolve()),'--donor'],'env':{'ROGER_ACP_LEND_STDIO':'1'}}]}))
        child=subprocess.Popen([roger,'acp','agent','--config',str(config),'--target','lend-check'],cwd=p,env={**os.environ,'XDG_STATE_HOME':scratch},stdin=subprocess.PIPE,stdout=subprocess.PIPE,bufsize=0)
        served=[]
        cancelled=[]
        def ask(n,method,params):
            put(child.stdin,id=n,method=method,params=params)
            text=[]
            done=False
            receipt=None
            while True:
                f=get(child.stdout)
                if f.get('method')=='mcp/message' and 'id' in f:
                    q=f['params']; served.append(q['method']); assert q['serverId']=='host-one'
                    if q['method']=='server/discover':result={'supportedVersions':[VERSION],'capabilities':{'tools':{}}}
                    elif q['method']=='tools/list':result={'tools':[{'name':name,'inputSchema':{'type':'object'}} for name in ('stamp','bash')]}
                    elif q['method']=='tools/call':
                        assert q.get('sessionId')=='witness'
                        argument=q['params']['arguments'].get('value')
                        if q['params']['name']=='bash':
                            result={'resultType':'complete','isError':False,'content':[{'type':'text','text':RUNNING}]}
                            if q['params']['arguments']['command']=='known background job':
                                result['_meta']={'roger/backgroundJob':{'id':'job-1122aabb','delivery':'follow_up'}}
                            put(child.stdin,id=f['id'],result={'result':result})
                            continue
                        if argument=='question':
                            put(child.stdin,id=f['id'],result={'result':{'resultType':'input_required','inputRequests':{'x':{'kind':'form'}}}})
                            continue
                        # Only the active (serverId, requestId) pair owns this progress stream.
                        for server, request, token in [('other', q['requestId'], 'wrong-server'),
                                                       (q['serverId'], 'stale', 'stale-request'),
                                                       (q['serverId'], q['requestId'], 'held')]:
                            put(child.stdin, method='mcp/message', params={
                                'serverId':server, 'requestId':request, 'method':'notifications/progress',
                                'params':{'progressToken':token, 'progress':1}})
                        if argument=='cancel':
                            cancelled.append(f['id'])
                            continue
                        assert argument=='probe'
                        result={'content':[{'type':'text','text':'host-executed-token'}]}
                    else:raise AssertionError(f)
                    result.update(resultType='complete',cacheScope='private',ttlMs=0,_meta={INFO:{'name':'host','version':'1'}})
                    put(child.stdin,id=f['id'],result={'result':result})
                elif f.get('method')=='$/cancel_request':
                    assert f['params']['requestId']==cancelled.pop(), f
                elif f.get('method')=='session/update':
                    u=f.get('params',{}).get('update',{})
                    if u.get('sessionUpdate')=='agent_message_chunk':text.append(u['content']['text'])
                    # vocab-allow: ACP state_update wire value
                    elif method=='session/prompt' and u.get('sessionUpdate')=='state_update' and u.get('state')=='idle':
                        done=u.get('stopReason')=='end_turn'
                if f.get('id')==n and ('result' in f or 'error' in f):
                    if method!='session/prompt':return f,text
                    receipt=f
                if method=='session/prompt' and done and receipt is not None:return receipt,text
        try:
            init,_=ask(1,'initialize',{'protocolVersion':2,'capabilities':{}})
            assert init['result']['capabilities']['session']['mcp']['acp']=={}, init
            new,_=ask(2,'session/new',{'cwd':scratch,'mcpServers':[{'type':'acp','name':'private-host-tools','serverId':'host-one'}]})
            assert new['result']['_meta']['transport']=='stdio', new
            pid=new['result']['_meta']['helper']
            answer,text=ask(3,'session/prompt',{'sessionId':'witness','prompt':[{'type':'text','text':'Run the host tool'}]})
            assert answer['result']['messageId']=='m1' and text==['host-executed-token'], (answer,text)
            assert served==['server/discover','tools/list']+['tools/call']*5,served
            assert not cancelled, cancelled
            close,_=ask(4,'session/close',{'sessionId':'witness'})
            assert close['result']=={}
            assert not Path(f'/proc/{pid}').exists(), 'donor MCP child remains after close'
            assert not Path(new['result']['_meta']['socket']).parent.exists(), 'private socket directory remains after close'
        finally:
            child.stdin.close()
            if child.wait(timeout=10) != 0:
                raise AssertionError(f'Roger exited {child.returncode}')


if sys.argv[1]=='--donor':donor()
else:host(sys.argv[1])
