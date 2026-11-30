"""Check recorded observations, not host capabilities that were never exercised."""
import json
from pathlib import Path
import sys

root = Path('target/evidence/light-stack')
checks = 0


def load(name):
    return json.loads((root / f'light-stack-{name}.json').read_text())


def check(condition, label):
    global checks
    if not condition:
        raise AssertionError(label)
    checks += 1
    print(f'PASS {label}')


def screens(case):
    return '\n'.join(capture['screen'] for capture in case['captures'])


def tool_completed(case):
    events = [json.loads(line.removeprefix('data: ')) for line in case['event_lines'] if line.startswith('data: ')]
    starts = {tuple(event['data'][key] for key in ('sessionID', 'assistantMessageID', 'id'))
              for event in events if event['type'] == 'session.tool.input.started'
              and event['data']['name'] == 'head_fixture_image'}
    completed = {event['data']['id'] for event in events if event['type'] == 'session.tool.success'
                 and tuple(event['data'][key] for key in ('sessionID', 'assistantMessageID', 'id')) in starts
                 and {'type': 'text', 'text': 'LS_TOOL_RESULT'} in event['data']['content']}
    # The terminal summarizes the tool by count; the events and next request identify it.
    visible = any(capture['step'] == 'added tool' and 'HEAD_FIXTURE' in capture['screen']
                  and '+ 1 thought, 1 tool' in capture['screen'] for capture in case['captures'])
    tails = [request['body']['messages'][-1] for request in case['model_requests']]
    return visible and any(current['role'] == 'user' and current['content'] == 'HEAD_FIXTURE'
                           and following['role'] == 'tool' and following.get('tool_call_id') in completed
                           and following['content'] == 'LS_TOOL_RESULT'
                           for current, following in zip(tails, tails[1:]))


pi = load('pi')
supplement = load('pi-supplement')
termination = load('pi-termination')
for marker in ['ls-ui       [t] Measure UI surfaces', '→ notice', 'Warning: LS_NOTICE',
               'LS_CONFIRM', 'LS_CHOICE', 'LS_INPUT', 'LS_OVERLAY', 'LS_CUSTOM_FOOTER', 'LS_STATUS tick=']:
    check(marker in screens(supplement['surfaces']), f'Pi visible {marker}')
for kind, answer in [('confirm', True), ('select', 'Allow once'), ('input', 'measurement reason'), ('overlay', 'closed')]:
    check(any(row.get('kind') == kind and row.get('answer') == answer for row in supplement['surfaces']['log']), f'Pi {kind} answer')
for where in ['hook', 'execute']:
    check(any(row.get('kind') == 'question_answer' and row.get('answer') is True for row in pi[where]['log']), f'Pi {where} answered')
    signalled = pi[f'{where}-abort-signal']
    check(any(row.get('kind') == 'question_answer' and row.get('aborted') is True and row.get('answer') is False
              for row in signalled['log']), f'Pi {where} abort signal dismissed')
    unsignalled = pi[f'{where}-abort']
    after = next(capture for capture in unsignalled['captures'] if capture['step'] == 'after cancellation')
    check(f'LS_TOOL_{where}' in after['screen'], f'Pi {where} without signal remains open')
    ended = termination[f'{where}-terminate-signal']
    check(any(row.get('kind') == 'shutdown' for row in ended['log']) and
          any(row.get('kind') == 'question_answer' and row.get('aborted') is True for row in ended['log']), f'Pi {where} process end')
requests = supplement['model_requests']
check(any('read' in [tool['function']['name'] for tool in request['body'].get('tools', [])] and
          'ls_peer' in [tool['function']['name'] for tool in request['body'].get('tools', [])] for request in requests), 'Pi additive tool catalog')
check(any('LS_PEER_CONTEXT' in json.dumps(request['body']) and 'You are a coding assistant running inside pi' in json.dumps(request['body'])
          for request in requests), 'Pi peer context and own system coexist')
check('PROBE_TOOL' in screens(supplement['surfaces']), 'Pi builtin bash executed')

oc = load('opencode-surfaces')
wide = load('opencode-followup')
tool = load('opencode-tool')
commands = load('opencode-commands')
for marker in ['LS_TOAST', 'LS_CONFIRM', 'LS_CHOICE', 'LS_INPUT', 'LS_STATUS tick=']:
    check(marker in screens(oc), f'OpenCode visible {marker}')
for kind, answer in [('confirm_answer', True), ('select_answer', 'allow'), ('input_answer', 'measurement reason'), ('permission_answer', None)]:
    rows = list(map(json.loads, oc['plugin_log'].splitlines()))
    check(any(row['kind'] == kind and (row.get('answer') == answer if answer is not None else row.get('allowed') is True) for row in rows), f'OpenCode {kind}')
check('LS_SIDEBAR module panel' in wide['after_prompt'], 'OpenCode sidebar')
check('LS_LARGE_PANEL' in screens(wide), 'OpenCode large panel')
check('/ls-server    LS server command [ARG]' in screens(commands), 'OpenCode server slash discovery')
check(any(row['kind'] == 'server_command' and row['invocation']['prompt']['text'] == 'hello'
          for row in map(json.loads, commands['plugin_log'].splitlines())), 'OpenCode server command invoked')
check(any(reply['status'] == 401 for listener in oc['listeners'] for route, reply in listener['routes'].items() if route == '/api/session'), 'OpenCode unauthenticated refused')
check(bool(oc['messages']) and all(reply['status'] == 200 and 'LS_PLAIN_TUI' in reply['body'] for reply in oc['messages'].values()), 'OpenCode separate-process message read')
check(any('session.' in line for line in oc['event_lines']), 'OpenCode live session events')
registry = next(reply for query, reply in tool['plugin_locations'].items() if query.startswith('location%5B'))
check(any(item.get('id') == 'light-stack-server' and item['state']['status'] == 'active' and item['features'].get('tui')
          for item in json.loads(registry['body'])['data']), 'OpenCode plugin name features state')
check(tool_completed(tool), 'OpenCode added tool completed')
check(any('LS_APPENDED_SYSTEM' in json.dumps(request['body']) and 'You are an AI agent running in OpenCode' in json.dumps(request['body'])
          for request in tool['model_requests']), 'OpenCode system append preserved original')
check('compaction_hook' not in tool['plugin_log'] and 'Session failed' in screens(tool), 'OpenCode overflow with auto false did not compact')
check('compaction_hook' in commands['plugin_log'] and 'Compaction summary did not match the required template' in screens(commands), 'OpenCode manual compaction still reaches hook')

if '--redact' in sys.argv:
    redacted = 0
    for path in root.glob('light-stack-opencode-*.json'):
        document = json.loads(path.read_text())
        for name, value in document.get('files', {}).items():
            if name.endswith('/service.json'):
                service = json.loads(value)
                if 'password' in service:
                    service['password'] = '<generated private fixture password redacted>'
                    document['files'][name] = json.dumps(service)
                    redacted += 1
        path.write_text(json.dumps(document, indent=2))
    print(f'Redacted {redacted} private service discovery/config records')
print(f'{checks} measurement assertions passed; 0 failed')
