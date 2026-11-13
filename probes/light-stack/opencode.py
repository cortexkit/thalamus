"""Measure a person-style OpenCode TUI and its private background service."""
import base64
import json
import os
from pathlib import Path
import signal
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.request
import urllib.parse
from typing import Any
from http.server import ThreadingHTTPServer

from terminal import Terminal

REPO = Path.cwd()
sys.path.insert(0, str(REPO))
from probes.pi.mock_provider import Mock

root = Path(sys.argv[1]) / 'opencode'
for name in ['home', 'work', 'config', 'data', 'state', 'cache']:
    (root / name).mkdir(parents=True)
env = {key: value for key, value in os.environ.items() if not key.startswith('OPENCODE_')
       and key not in ['OPENAI_API_KEY', 'ANTHROPIC_API_KEY']}
env.update({f'XDG_{name.upper()}_HOME': str(root / name) for name in ['config', 'data', 'state', 'cache']})
env.update({'HOME': str(root / 'home'), 'TERM': 'xterm-256color', 'OPENCODE_DISABLE_AUTOUPDATE': 'true',
    'OPENCODE_DISABLE_DEFAULT_PLUGINS': 'true', 'LIGHT_STACK_RUN': root.name + str(time.time_ns()),
    'LIGHT_STACK_LOG': str(root / 'plugin.jsonl')})
binary = str(Path(sys.argv[1]) / 'oc/opencode')
server = ThreadingHTTPServer(('127.0.0.1', 0), Mock)
threading.Thread(target=server.serve_forever, daemon=True).start()
config = {'model': 'probe/probe', 'permission': {'*': 'allow', 'ls_measure': 'ask'}, 'enabled_providers': ['probe'],
    'provider': {'probe': {'npm': '@ai-sdk/openai-compatible', 'name': 'Loopback probe',
        'options': {'baseURL': f'http://127.0.0.1:{server.server_port}/v1', 'apiKey': 'dummy'},
        'models': {'probe': {'name': 'Probe', 'limit': {'context': 32768, 'output': 1024}}}}},
    'plugins': [(REPO / 'probes/light-stack/opencode-plugin').as_uri()], 'compaction': {'auto': False}}
config_path = root / 'work/opencode.json'
config_path.write_text(json.dumps(config))
env['OPENCODE_CONFIG'] = str(config_path)
final = 'final' in sys.argv[2:]
tool_only = 'tool' in sys.argv[2:]
commands_only = 'commands' in sys.argv[2:]
followup = final or 'followup' in sys.argv[2:]
evidence = REPO / ('.cortexkit/internal-docs/investigations/light-stack-opencode-commands.json' if commands_only else
                  '.cortexkit/internal-docs/investigations/light-stack-opencode-tool.json' if tool_only else
                  '.cortexkit/internal-docs/investigations/light-stack-opencode-final.json' if final else
                  '.cortexkit/internal-docs/investigations/light-stack-opencode-followup.json' if followup else
                   '.cortexkit/internal-docs/investigations/light-stack-opencode-surfaces.json')
result: dict[str, Any] = {'help': subprocess.run([binary, '--help'], env=env, cwd=root / 'work', capture_output=True, text=True, timeout=15).stdout,
    'service_help': subprocess.run([binary, 'service', '--help'], env=env, cwd=root / 'work', capture_output=True, text=True, timeout=15).stdout}
term = Terminal([binary], env, root / 'work', root / 'raw.bin', columns=160 if followup else 120)
pids = set()


# Every process this run starts inherits this variable, and nothing else has it.
MARKER = ('LIGHT_STACK_RUN=' + env['LIGHT_STACK_RUN']).encode()


def carries_marker(pid):
    try:
        return MARKER in Path(f'/proc/{pid}/environ').read_bytes().split(b'\0')
    except OSError:
        return False


def record_pids():
    for path in Path('/proc').glob('[0-9]*/environ'):
        if carries_marker(int(path.parent.name)):
            pids.add(int(path.parent.name))


def stop_own(pid):
    """Ask one recorded process to stop, only if it is still this run's process.

    A recorded id may belong to another job's process by now: the build server
    is shared, and an id is reused once its process is gone. The handle is taken
    first and names one process for good, so the marker check and the signal
    can't land on two different processes.
    """
    if pid <= 1:
        return
    try:
        handle = os.pidfd_open(pid)
    except OSError:
        return
    try:
        if carries_marker(pid):
            signal.pidfd_send_signal(handle, signal.SIGTERM)
    except ProcessLookupError:
        pass
    finally:
        os.close(handle)


def get(url, timeout=2, auth=None):
    try:
        request = urllib.request.Request(url, headers={'Authorization': auth} if auth else {})
        with urllib.request.urlopen(request, timeout=timeout) as response:
            return {'status': response.status, 'headers': dict(response.headers), 'body': response.read(262144).decode()}
    except urllib.error.HTTPError as error:
        return {'status': error.code, 'headers': dict(error.headers), 'body': error.read(8192).decode()}
    except Exception as error:
        return {'error': str(error)}


try:
    term.pump(8)
    record_pids()
    result['startup'] = term.capture()
    captures = []
    initial_actions = [
        ('slash discovery', '/ls-', 1), ('clear', '\x15', .4),
        ('notice', '/ls-ui notice\r', 1), ('dialog', '/ls-ui confirm\r', 1), ('dialog answer', '\r', 1),
        ('select', '/ls-ui select\r', 1), ('select answer', '\r', 1),
        ('input', '/ls-ui input\r', 1), ('input answer', 'measurement reason\r', 1),
    ] if not followup else [('full slash list', '/', 1), ('clear', '\x15', .4),
        ('exact slash name', '/ls-ui', 1), ('clear', '\x15', .4)]
    if tool_only:
        initial_actions = []
    if commands_only:
        initial_actions = [('server slash discovery', '/ls-', 1), ('clear', '\x15', .3),
                           ('server command', '/ls-server hello\r', 1)]
    for title, keys, delay in initial_actions:
        term.send(keys, delay)
        captures.append({'step': title, 'screen': term.capture()})
    term.send('LS_PLAIN_TUI\r', 4)
    result['after_prompt'] = term.capture()
    record_pids()
    result['status'] = subprocess.run([binary, 'service', 'status'], env=env, cwd=root / 'work', capture_output=True, text=True, timeout=10).__dict__
    service = json.loads((root / 'state/opencode/service.json').read_text())
    auth = 'Basic ' + base64.b64encode(('opencode:' + service['password']).encode()).decode()
    base = service['url']
    result['authenticated'] = {route: get(base + route, auth=auth) for route in ['/api/plugin', '/api/session', '/api/config']}
    result['plugin_locations'] = {query: get(base + '/api/plugin?' + query, auth=auth) for query in [
        urllib.parse.urlencode({'directory': str(root / 'work')}),
        urllib.parse.urlencode({'location': json.dumps({'directory': str(root / 'work')})}),
        urllib.parse.urlencode({'location.directory': str(root / 'work')}),
        urllib.parse.urlencode({'location[directory]': str(root / 'work')}),
    ]}
    sessions = json.loads(result['authenticated']['/api/session']['body'])
    result['messages'] = {session['id']: get(base + '/api/session/' + session['id'] + '/message?limit=100&order=asc', auth=auth)
        for session in sessions.get('data', [])}
    event_lines = []
    def follow():
        try:
            request = urllib.request.Request(base + '/api/event', headers={'Authorization': auth})
            with urllib.request.urlopen(request, timeout=8) as response:
                result['event_headers'] = dict(response.headers)
                for line in response:
                    event_lines.append(line.decode().rstrip())
                    if len(event_lines) > 150:
                        break
        except Exception as error:
            result['event_stop'] = str(error)
    event_thread = threading.Thread(target=follow, daemon=True)
    event_thread.start()
    later_actions = [('sidebar', '/ls-ui sidebar\r', 1), ('panel', '/ls-ui panel\r', 1)] if followup else []
    if final:
        later_actions += [('panel close', '\x07', 1)]
    later_actions += [('permission', 'LS_PERMISSION\r', 1), ('permission answer', '\r', 2)]
    if followup:
        later_actions += [('added tool', 'HEAD_FIXTURE\r', 3)]
    if tool_only:
        later_actions = [('added tool', 'HEAD_FIXTURE\r', 2), ('overflow', 'OVERFLOW\r', 2),
                         ('manual compaction', '/compact\r', 3)]
    if commands_only:
        later_actions = [('manual compaction completion', '/compact\r', .5),
                         ('manual compaction execution', '\r', 3)]
    for title, keys, delay in later_actions:
        term.send(keys, delay)
        captures.append({'step': title, 'screen': term.capture()})
    result['captures'] = captures
    result['files'] = {str(path.relative_to(root)): path.read_text(errors='replace')[:12000]
        for parent in ['home', 'state', 'config', 'cache'] for path in (root / parent).rglob('*')
        if path.is_file() and path.stat().st_size < 20000 and path.suffix not in ['.db', '.sqlite']}
    sockets = set()
    for pid in pids:
        for path in Path(f'/proc/{pid}/fd').glob('*'):
            try:
                link = os.readlink(path)
                if link.startswith('socket:['):
                    sockets.add(link[8:-1])
            except OSError:
                pass
    listeners = []
    for family in ['tcp', 'tcp6']:
        for line in Path('/proc/net/' + family).read_text().splitlines()[1:]:
            fields = line.split()
            if fields[3] == '0A' and fields[9] in sockets:
                address, port = fields[1].split(':')
                listeners.append({'family': family, 'address_hex': address, 'port': int(port, 16),
                    'routes': {route: get(f'http://127.0.0.1:{int(port, 16)}{route}')
                        for route in ['/api/plugin', '/api/session', '/api/event', '/event']}})
    result['listeners'] = listeners
    result['model_requests'] = Mock.requests
    result['event_lines'] = event_lines
    result['plugin_log'] = (root / 'plugin.jsonl').read_text() if (root / 'plugin.jsonl').exists() else ''
finally:
    record_pids()
    result['recorded_pids'] = sorted(pids)
    term.close()
    for pid in pids - {term.process.pid}:
        stop_own(pid)
    server.shutdown()
    server.server_close()
    for name, value in result.get('files', {}).items():
        if name.endswith('/service.json'):
            document = json.loads(value)
            if 'password' in document:
                document['password'] = '<generated private fixture password redacted>'
            result['files'][name] = json.dumps(document)
    evidence.write_text(json.dumps(result, indent=2, default=str))
print(f'Evidence: {evidence}', flush=True)
