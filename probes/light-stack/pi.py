"""Measure Pi's interactive extension surfaces against the existing loopback model."""
import json
import os
import signal
from pathlib import Path
import sys
import threading
from http.server import ThreadingHTTPServer

from terminal import Terminal

REPO = Path.cwd()
sys.path.insert(0, str(REPO))
from probes.pi.mock_provider import Mock

root = Path(sys.argv[1]) / 'pi'
root.mkdir()
selected = sys.argv[2:]
evidence = REPO / ('.cortexkit/internal-docs/investigations/light-stack-pi-termination.json' if selected and all('terminate' in x for x in selected) else
                   '.cortexkit/internal-docs/investigations/light-stack-pi-supplement.json' if selected else
                   '.cortexkit/internal-docs/investigations/light-stack-pi.json')
server = ThreadingHTTPServer(('127.0.0.1', 0), Mock)
threading.Thread(target=server.serve_forever, daemon=True).start()
results = {}


def run(label, actions):
    if selected and label not in selected:
        return
    case = root / label
    for name in ['home', 'agent', 'sessions', 'work', 'config', 'data', 'state', 'cache']:
        (case / name).mkdir(parents=True)
    (case / 'agent/models.json').write_text(json.dumps({'providers': {'probe': {
        'baseUrl': f'http://127.0.0.1:{server.server_port}/v1', 'api': 'openai-completions', 'apiKey': 'dummy',
        'models': [{'id': 'probe', 'name': 'Probe', 'contextWindow': 32768, 'maxTokens': 1024, 'input': ['text'], 'reasoning': False}],
    }}}))
    (case / 'agent/settings.json').write_text(json.dumps({'defaultProvider': 'probe', 'defaultModel': 'probe',
        'compaction': {'enabled': False}, 'retry': {'enabled': False}, 'showChangelog': False}))
    log = case / 'extension.jsonl'
    env = {**os.environ, 'HOME': str(case / 'home'), 'XDG_CONFIG_HOME': str(case / 'config'),
        'XDG_DATA_HOME': str(case / 'data'), 'PI_CODING_AGENT_DIR': str(case / 'agent'),
        'XDG_STATE_HOME': str(case / 'state'), 'XDG_CACHE_HOME': str(case / 'cache'),
        'PI_OFFLINE': '1', 'PI_SKIP_VERSION_CHECK': '1', 'PI_TELEMETRY': '0', 'TERM': 'xterm-256color',
        'LIGHT_STACK_LOG': str(log)}
    argv = [str(REPO / 'pi-extension/thalamus/node_modules/.bin/pi'), '--no-extensions',
        '--extension', str(REPO / 'probes/light-stack/pi-extension.mjs'), '--extension', str(REPO / 'probes/light-stack/pi-peer.mjs'),
        '--session-dir', str(case / 'sessions'), '--no-skills', '--no-prompt-templates', '--no-context-files',
        '--no-mcp', '--no-approve', '--offline', '--provider', 'probe', '--model', 'probe']
    term = Terminal(argv, env, case / 'work', case / 'raw.bin')
    captures = []
    try:
        term.pump(3)
        captures.append({'step': 'startup', 'screen': term.capture()})
        for title, keys, wait in actions:
            if keys == '<SIGTERM>':
                term.process.send_signal(signal.SIGTERM)
                term.pump(wait)
            else:
                term.send(keys, wait)
            captures.append({'step': title, 'screen': term.capture(), 'exit': term.process.poll()})
    finally:
        term.close()
    results[label] = {'pid': term.process.pid, 'argv': argv, 'captures': captures,
        'log': [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else [],
        'exit': term.process.returncode}
    evidence.write_text(json.dumps(results, indent=2))
    print(f'{label}: {len(results[label]["log"])} extension events, {len(captures)} screens, exit={term.process.returncode}', flush=True)


try:
    run('surfaces', [
        ('slash list', '/ls-', 1), ('clear', '\x03', .3),
        ('argument hint', '/ls-ui ', 1), ('clear', '\x03', .3),
        ('notice', '/ls-ui notice\r', 1), ('confirm', '/ls-ui confirm\r', .6), ('confirm answer', '\r', .6),
        ('select', '/ls-ui select\r', .6), ('select answer', '\r', .6),
        ('input', '/ls-ui input\r', .6), ('input answer', 'measurement reason\r', .6),
        ('overlay', '/ls-ui overlay\r', .6), ('overlay answer', '\r', .6),
        ('peer', '/ls-peer\r', .6), ('builtin tool', 'TOOL_TURN\r', 2),
        ('footer', '/ls-ui footer\r', .6),
    ])
    for mode in ['hook', 'execute', 'hook-abort-signal', 'execute-abort-signal',
                 'hook-abort', 'execute-abort', 'hook-shutdown-signal', 'execute-shutdown-signal',
                 'hook-shutdown', 'execute-shutdown', 'hook-terminate-signal', 'execute-terminate-signal']:
        actions = [('mode', f'/ls-mode {mode}\r', .5), ('question', 'HEAD_FIXTURE\r', 1)]
        if mode in ['hook', 'execute']:
            actions += [('answer', '\r', 2)]
        elif 'terminate' in mode:
            actions += [('terminate while waiting', '<SIGTERM>', 2)]
        else:
            actions += [('after cancellation', '', 4), ('dismiss if still open', '\x1b', 1)]
        run(mode, actions)
    results['model_requests'] = Mock.requests
finally:
    server.shutdown()
    server.server_close()
    evidence.write_text(json.dumps(results, indent=2))
print(f'Evidence: {evidence}')
