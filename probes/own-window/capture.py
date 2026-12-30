"""Capture real personal windows, with OpenCode's loader importing an absolute version path."""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import threading
from http.server import ThreadingHTTPServer

REPO = Path.cwd()
sys.path[:0] = [str(REPO / 'probes/light-stack'), str(REPO)]
from terminal import Terminal
from probes.pi.mock_provider import Mock

SCRATCH = Path(sys.argv[1])
APP = sys.argv[2]
CASES = sys.argv[3:] or ['80-dark', '80-light', '160-dark', '160-light']
OUT = REPO / 'target/own-window'
OUT.mkdir(parents=True, exist_ok=True)
MODEL = ThreadingHTTPServer(('127.0.0.1', 0), Mock)
threading.Thread(target=MODEL.serve_forever, daemon=True).start()
BASE = f'http://127.0.0.1:{MODEL.server_port}/v1'


def write(path, data):
    path.write_text(json.dumps(data))


def stage(source, destination):
    shutil.copytree(REPO / source, destination, ignore=shutil.ignore_patterns('node_modules', 'test'))
    vendor = destination / 'vendor/subc-client'
    shutil.copyfile(REPO / 'probes/own-window/client.mjs', vendor / 'consumer.js')
    (vendor / 'connection-file-discovery.js').write_text('export const discoverConnectionFile = async () => "probe";\n')


def until(term, text, seconds):
    for _ in range(seconds * 4):
        term.pump(.25)
        if text in term.capture():
            return True
    return False


def run(case):
    width, theme = case.split('-')
    root = SCRATCH / f'{APP}-{case}'
    for directory in ['home', 'agent', 'sessions', 'work', 'config/opencode', 'data', 'state', 'cache']:
        (root / directory).mkdir(parents=True)
    env = {key: value for key, value in os.environ.items() if not key.startswith(('OPENCODE_', 'THALAMUS_', 'PI_'))}
    env.update({f'XDG_{key.upper()}_HOME': str(root / key) for key in ['config', 'data', 'state', 'cache']})
    log = root / 'module.jsonl'
    env.update(HOME=str(root / 'home'), TERM='xterm-256color', OWN_WINDOW_LOG=str(log),
               COLORFGBG='0;15' if theme == 'light' else '15;0')
    if APP == 'pi':
        version = root / 'version'
        stage('pi-extension/thalamus', version)
        env.update(PI_CODING_AGENT_DIR=str(root / 'agent'), PI_OFFLINE='1', PI_SKIP_VERSION_CHECK='1', PI_TELEMETRY='0')
        write(root / 'agent/models.json', {'providers': {'probe': {
            'baseUrl': BASE, 'api': 'openai-completions', 'apiKey': 'dummy',
            'models': [{'id': 'probe', 'name': 'Probe', 'contextWindow': 32768, 'maxTokens': 1024, 'input': ['text'], 'reasoning': False}],
        }}})
        write(root / 'agent/settings.json', {'theme': theme, 'defaultProvider': 'probe', 'defaultModel': 'probe',
              'compaction': {'enabled': False}, 'retry': {'enabled': False}, 'showChangelog': False})
        argv = [str(SCRATCH / 'pi/node_modules/.bin/pi'), '--no-extensions', '--extension', str(version / 'own/index.ts'),
                '--session-dir', str(root / 'sessions'), '--no-skills', '--no-prompt-templates', '--no-context-files',
                '--no-mcp', '--no-approve', '--offline', '--provider', 'probe', '--model', 'probe']
    else:
        version = root / 'installed' / 'versions' / 'opencode2-version'
        stage('opencode2-plugin/thalamus', version)
        fixed = root / 'installed' / 'fixed'
        shutil.copytree(REPO / 'probes/own-window/loader', fixed)
        config = root / 'work/opencode.json'
        write(config, {'model': 'probe/probe', 'enabled_providers': ['probe'], 'permission': {'*': 'allow'},
              'provider': {'probe': {'npm': '@ai-sdk/openai-compatible', 'name': 'Loopback probe',
              'options': {'baseURL': BASE, 'apiKey': 'dummy'},
              'models': {'probe': {'name': 'Probe', 'limit': {'context': 32768, 'output': 1024}}}}},
              'plugins': [fixed.as_uri()], 'compaction': {'auto': False}})
        env.update(OPENCODE_CONFIG=str(config), OPENCODE_DISABLE_AUTOUPDATE='true', OPENCODE_DISABLE_DEFAULT_PLUGINS='true',
                   OWN_WINDOW_ENTRY=str(version / 'own/window/index.ts'))
        argv = [str(SCRATCH / APP / 'opencode')]

    label = f'{APP}-{case}'
    background = b'ffff/ffff/ffff' if theme == 'light' else b'0000/0000/0000'
    term = Terminal(argv, env, root / 'work', root / 'raw.bin', columns=int(width), rows=42, background=background)
    heading = 'CortexKit 59%' if APP == 'pi' else 'summaries from 130K'
    try:
        if APP == 'pi':
            until(term, heading, 12)
        else:
            term.pump(5)
            term.send('LS_PLAIN_TUI\r', 5)
            if not until(term, heading, 2):
                # The host hides its sidebar in narrow terminals until explicitly opened.
                term.send('\x18', .3)
                term.send('b', 1)
                until(term, heading, 4)
        panel = term.capture()
        (OUT / f'{label}-panel.txt').write_text(panel + '\n')
        if APP != 'pi' and width == '80' and heading in panel:
            term.send('\x18', .3)
            term.send('b', 1)
        term.send('/ctx-status\r', 1)
        if APP != 'pi' and 'Prompt parts' not in term.capture():
            term.send('\r', 1)
        until(term, 'Prompt parts', 6)
        dialog = term.capture()
        (OUT / f'{label}-dialog.txt').write_text(dialog + '\n')
        seen = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
        modes = [entry['theme'] for entry in seen if 'theme' in entry]
        diagnostics = [entry for entry in seen if 'method' not in entry]
        print(f'{label}: theme={modes or theme} calls={[x["method"] for x in seen if "method" in x]} loader={diagnostics}', flush=True)
        assert heading in panel, f'{label}: panel missing; {panel}'
        for expected in ['Prompt parts', 'Tool definitions', '14K · 12%', 'Nightly work', 'Esc to close', '╰']:
            assert expected in dialog, f'{label}: missing {expected}; {dialog}'
        assert any(entry.get('method') == 'personal.status' for entry in seen), seen
        if APP != 'pi':
            assert modes == [theme], modes
            assert any(entry.get('params', {}).get('window') is True for entry in seen), seen
            assert not any(entry.get('method') == 'personal.open' for entry in seen), seen
    finally:
        term.close()
        if APP != 'pi':
            subprocess.run([*argv, 'service', 'stop'], env=env, cwd=root / 'work', timeout=10, capture_output=True)


errors = []
try:
    for case in CASES:
        try:
            run(case)
        except Exception as error:
            errors.append(case)
            print(f'{type(error).__name__}: {error}', file=sys.stderr, flush=True)
finally:
    MODEL.shutdown()
    MODEL.server_close()
if errors:
    sys.exit(f'Failed cases: {", ".join(errors)}')
