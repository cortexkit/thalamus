#!/usr/bin/env python3
"""Run Claude Code through a private daemon/gateway; report statuses, counts and hashes."""

import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import shlex
import signal
import subprocess
import sys
import tempfile
import time
import uuid
import zlib

HERE = Path(__file__).resolve().parent
REPO = HERE.parents[1]
sys.path.insert(0, str(REPO / 'probes/cc_step_replay'))
from replay import (active_lineage, decision_rows, read_mc_session_status,
                    start_private_daemon, stop_private_processes)  # noqa: E402
from ctx_reduce_mcp import SCHEMA, WIRE_NAME  # noqa: E402
from g8 import finish_run, ObservationRelay, Violation  # noqa: E402
from privacy_relay import PrivacyRelay  # noqa: E402
from drop_check import (assess_drop, FILLER_TURNS, FILLER_READS, filler_file, MAX_EXTRA_TURNS,
                        gateway_step_snapshot, mc_summary, measure_drop_exchange, scenario_prompts)  # noqa: E402
from failure_evidence import log_redactor, retain_failure_logs  # noqa: E402

BINDING_BETA = 'thinking-binding-controls-2026-08-01'


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def fingerprint(path):
    if not path.exists():
        return {'exists': False}
    raw = path.read_bytes()
    return {'exists': True, 'bytes': len(raw), 'sha256': sha(raw),
            'mode': path.stat().st_mode & 0o777}


def load(path):
    return json.loads(path.read_bytes())


def blocks(body):
    return [block for message in body.get('messages', [])
            if isinstance(message.get('content'), list) for block in message['content']]


def marker_ttls(body):
    """Cache-marker lifetimes on the request actually sent, in prompt-cache order.

    The gateway reports `expired_cache` only after the longest lifetime sent on the
    previous request has passed, so a run that waits shorter than that sees no expiry.
    Claude Code signed in with a subscription writes one-hour markers itself. Values are
    the marker's `ttl`, or "default" when the marker has none (Anthropic's five minutes).
    """
    found = []
    carriers = list(body.get('tools', []))
    system = body.get('system')
    carriers += system if isinstance(system, list) else []
    carriers += blocks(body)
    for carrier in carriers:
        marker = carrier.get('cache_control') if isinstance(carrier, dict) else None
        if isinstance(marker, dict):
            found.append(marker.get('ttl', 'default'))
    return found


def history_shape(body):
    messages = body.get('messages', [])
    rows = []
    for index, message in enumerate(messages):
        content = message.get('content', [])
        content = content if isinstance(content, list) else []
        thinking = [b for b in content if b.get('type') in ('thinking', 'redacted_thinking')]
        rows.append({'index': index, 'role': message.get('role'),
                     'thinking_blocks': len(thinking),
                     'signed_thinking_blocks': sum(b.get('type') == 'redacted_thinking'
                                                  or bool(b.get('signature')) for b in thinking)})
    assistants = [r for r in rows if r['role'] == 'assistant']
    return {'messages': rows, 'role_counts': dict(Counter(r['role'] for r in rows)),
            'newest_assistant_thinking_blocks': assistants[-1]['thinking_blocks'] if assistants else None}


def beta_summary(value, provenance):
    entries = [entry.strip() for entry in value.split(',') if entry.strip()]
    return {'value': value, 'entries_once': len(entries) == len(set(entries)),
            'provenance': provenance}


def error_type(raw, headers=()):
    encoding = next((v.lower() for k, v in headers if k.lower() == 'content-encoding'), '')
    if encoding in ('gzip', 'deflate'):
        try:
            decoder = zlib.decompressobj(31 if encoding == 'gzip' else 15)
            raw = decoder.decompress(raw, 16 * 1024 * 1024 + 1)
            if len(raw) > 16 * 1024 * 1024 or not decoder.eof:
                return None
        except zlib.error:
            return None
    values = []
    try:
        values.append(json.loads(raw))
    except (ValueError, UnicodeDecodeError):
        for line in raw.splitlines():
            if line.startswith(b'data: '):
                try:
                    values.append(json.loads(line[6:]))
                except ValueError:
                    pass
    for value in values:
        kind = value.get('error', {}).get('type')
        if isinstance(kind, str) and re.fullmatch(r'[a-z_]{1,80}', kind):
            return kind
    return None


def measure_exchange(meta_path, provider_records, drop_marker=None):
    stem = meta_path.name.removesuffix('-req-meta.json')
    base = meta_path.parent
    request = load(meta_path)
    original = load(base / (stem + '-req-body'))
    forwarded = base / (stem + '-fwd-body')
    if not forwarded.exists():
        forwarded = base / (stem + '-fwd-body-rejected')
    if not forwarded.exists():
        return None
    raw = forwarded.read_bytes()
    body = json.loads(raw)
    response_path = base / (stem + '-resp-meta.json')
    response = load(response_path) if response_path.exists() else {}
    response_raw = (base / (stem + '-resp-body')).read_bytes() if (base / (stem + '-resp-body')).exists() else b''
    headers = request['headers']
    inbound_beta = ','.join(v for k, v in headers if k.lower() == 'anthropic-beta')
    control = body.get('thinking', {}).get('block_binding', {}).get('prefix_mismatch_behavior') == 'drop_block'
    added = control and 'block_binding' not in original.get('thinking', {})
    beta = inbound_beta
    if added and BINDING_BETA not in [x.strip() for x in beta.split(',')]:
        beta = ','.join(x for x in (beta.strip(), BINDING_BETA) if x)
    observed = next((r for r in provider_records if r['body_sha256'] == sha(raw)), None)
    beta_evidence = beta_summary(beta, 'reconstructed_from_inbound_beta_and_gateway_binding_decision')
    if observed:
        beta_evidence = beta_summary(observed['beta'], 'observed_by_fake_provider')
        beta_evidence['matches_reconstruction'] = observed['beta'] == beta
    thinking = body.get('thinking', {})
    safe_thinking = {key: thinking[key] for key in ('type', 'budget_tokens', 'display') if key in thinking}
    tools = [t for t in body.get('tools', []) if t.get('name') == WIRE_NAME]
    signed = [b for b in blocks(body) if b.get('type') == 'redacted_thinking'
              or (b.get('type') == 'thinking' and b.get('signature'))]
    refusals = base / (stem + '-fwd-refusal.json')
    result = {'exchange_id': request['exchange_id'], 'model': body.get('model'),
            'thinking': safe_thinking, 'thinking_binding_drop_block': control,
            'anthropic_beta': beta_evidence, 'signed_thinking_blocks': len(signed),
            'cache_marker_ttls': marker_ttls(body),
            'signed_blocks_sha256': [sha(json.dumps(b, sort_keys=True).encode()) for b in signed],
            'ctx_reduce_exact_surface': len(tools) == 1 and tools[0].get('input_schema') == SCHEMA,
            'received_history_shape': history_shape(original),
            'forwarded_history_shape': history_shape(body),
            'dropped_placeholder': bool(re.search(rb'\[dropped (?:\xc2\xa7|\\u00a7)\d+(?:\xc2\xa7|\\u00a7)\]', raw)),
            'forwarded_bytes': len(raw), 'forwarded_sha256': sha(raw),
            'upstream_status': response.get('status'),
            'error_type': error_type(response_raw, response.get('headers', [])),
            'response_bytes': len(response_raw), 'response_sha256': sha(response_raw),
            'refused_upstream_status': load(refusals)['upstream_status'] if refusals.exists() else None}
    if drop_marker is not None:
        decoded = response_raw
        encoding = next((v.lower() for k, v in response.get('headers', []) if k.lower() == 'content-encoding'), '')
        if encoding in ('gzip', 'deflate'):
            decoded = zlib.decompress(decoded, 31 if encoding == 'gzip' else 15)
        result['drop'] = measure_drop_exchange((base / (stem + '-req-body')).read_bytes(),
                                               raw, decoded, drop_marker)
    return result


def decision_summary(row):
    timing = row.get('step_timing') or {}
    result = {'exchange_id': row['exchange_id'], 'outcome': row['outcome'],
            'reason': row.get('reason'),
            'mc_calls': {name: timing.get(name + '_count', 0) for name in
                         ('setup', 'compaction_step', 'transform_hook', 'other_mc')},
            'prefix_rebuilding': timing.get('prefix_rebuilding'),
            'mc_step_answer': timing.get('mc_step_answer')}
    reason = row.get('reason') or ''
    if re.match(r'^compaction\.step: endpoint_[a-z_]+: \{', reason):
        result['endpoint_diagnostic'] = json.loads(reason.split(': ', 2)[2])
    return result


def assess_rebuild(report):
    expiry = [d for turn in report['turns'] if turn['turn'] == 3 for d in turn['decisions']
              if d['prefix_rebuilding'] == 'expired_cache' and d['mc_calls']['compaction_step'] > 0]
    exchanges = {e['exchange_id']: e for turn in report['turns'] for e in turn['exchanges']}
    report['expired_cache_sent'] = bool(expiry)
    report['expired_rebuild_dispatched'] = any(
        d['mc_step_answer'] == 'compaction_message' and d['outcome'] == 'rewritten'
        and 200 <= (exchanges.get(d['exchange_id'], {}).get('upstream_status') or 0) < 300
        for d in expiry)
    report['fenced_rebuild_decisions'] = [d for d in expiry if d['mc_step_answer'] == 'compaction_message'
                                        and d['outcome'] != 'rewritten']
    if not expiry:
        return 2, 'expired_cache_not_observed'
    if not report['expired_rebuild_dispatched']:
        return 1, 'expired_rebuild_not_dispatched'
    return 0, None


def start_fake(private, processes, with_drop=False, marker=None):
    # The provider exports only body hashes and anthropic-beta, never authorization
    # headers or request text. Full gateway captures remain inside the scratch root.
    program = '''
import {startFakeProvider} from PROVIDER;
import {appendFileSync} from 'node:fs';
import {createHash} from 'node:crypto';
const provider = await startFakeProvider({liveStep: {filePath: FILE, withDrop: DROP, marker: MARKER},
  observeRequest(record, raw) {
    if (record.path === '/v1/messages') appendFileSync(OUTPUT, JSON.stringify({
      body_sha256: createHash('sha256').update(raw).digest('hex'),
      beta: record.headers['anthropic-beta'] ?? ''}) + '\\n');
  }});
console.log(provider.url);
'''.replace('PROVIDER', json.dumps((HERE / 'fake_provider.mjs').as_uri())).replace(
        'FILE', json.dumps(str(private / 'project/tiny.txt'))).replace(
        'DROP', json.dumps(with_drop)).replace(
        'MARKER', json.dumps(marker)).replace(
        'OUTPUT', json.dumps(str(private / 'provider.jsonl')))
    log = open(private / 'fake.log', 'wb')
    child = subprocess.Popen(['node', '--input-type=module', '-e', program],
                             stdout=subprocess.PIPE, stderr=log, start_new_session=True,
                             env={'PATH': os.environ.get('PATH', ''), 'HOME': str(private),
                                  'TMPDIR': str(private)})
    processes.append(child)
    import select
    if not select.select([child.stdout], [], [], 15)[0]:
        raise RuntimeError('fake_provider_start')
    url = child.stdout.readline().decode().strip()
    if not re.fullmatch(r'http://127\.0\.0\.1:\d+', url):
        raise RuntimeError('fake_provider_address')
    return url.removeprefix('http://')


def wait_for_claude(child, captures):
    deadline = time.monotonic() + 180
    while True:
        try:
            return child.wait(timeout=0.2)
        except subprocess.TimeoutExpired:
            # A rejected rewrite becomes a retryable 503 to Claude Code. Stop at
            # the first provider refusal instead of spending quota on CLI retries.
            # The refusal marker precedes the bounded error-body read. Wait for
            # response metadata so stopping the CLI cannot race report extraction.
            refused = []
            for path in captures.glob('*-resp-meta.json'):
                try:
                    status = load(path)['status']
                    if not 200 <= status < 300:
                        refused.append(path)
                except (ValueError, KeyError):
                    pass
            if refused:
                # This probe started `child` itself and still holds it, so the pid is reserved
                # while it runs. Its group is not signalled: the CLI's own tool children were
                # never created here.
                if child.poll() is None:
                    child.terminate()
                return child.wait(timeout=10)
            if time.monotonic() >= deadline:
                raise RuntimeError('claude_timeout')


def claude_environment(private, bound, fake):
    # Preserve live OAuth's HOME/config, but never inherit alternate provider routes,
    # instance tokens, API helpers or custom headers from an unrelated launch.
    env = {k: v for k, v in os.environ.items() if not k.startswith((
        'ANTHROPIC_', 'AIPROXY_', 'SUBC_', 'MAGIC_CONTEXT_', 'CK_', 'CLAUDE_',
        'OPENAI_', 'BROCA_', 'AWS_', 'GOOGLE_', 'NODE_OPTIONS'))}
    if not fake and 'CLAUDE_CONFIG_DIR' in os.environ:
        env['CLAUDE_CONFIG_DIR'] = os.environ['CLAUDE_CONFIG_DIR']
    env.update({'ANTHROPIC_BASE_URL': 'http://' + bound,
                'ANTHROPIC_CUSTOM_HEADERS': 'x-ck-instance: ' + str(uuid.uuid4()),
                'CLAUDE_CODE_DISABLE_NONESSENTIAL_TRAFFIC': '1',
                'DISABLE_TELEMETRY': '1', 'DISABLE_ERROR_REPORTING': '1',
                'DISABLE_AUTOUPDATER': '1', 'ENABLE_TOOL_SEARCH': 'false',
                'TMPDIR': str(private)})
    if fake:
        env.update({'HOME': str(private / 'home'),
                    'CLAUDE_CONFIG_DIR': str(private / 'claude-config'),
                    'ANTHROPIC_API_KEY': 'private-fake-provider-not-a-real-key'})
        (private / 'claude-config').mkdir()
        (private / 'claude-config/.claude.json').write_text(json.dumps({
            'hasCompletedOnboarding': True, 'bypassPermissionsModeAccepted': True}))
    return env


def claude_command(args, private, session):
    g8 = getattr(args, 'g8_output', None) is not None
    command = [str(args.claude), '-p', '--output-format', 'json', '--model', args.model,
               '--debug-file', str(private / 'claude-debug.log'),
               '--setting-sources=', '--settings', str(private / 'settings.json'),
               '--mcp-config', str(private / 'mcp.json'), '--strict-mcp-config',
               '--no-chrome', '--disable-slash-commands', '--tools', 'Read,Write,Bash' if g8 else 'Read',
               '--allowedTools', 'Read', WIRE_NAME]
    if g8:
        command += ['Write', 'Bash(ls:*)', 'Bash(wc:*)']
    command += ['--permission-mode', 'dontAsk',
               '--max-turns', '6']
    if session:
        # A resumed session must not also receive --session-id or --continue.
        command += ['--resume', session]
    return command


def read_provider_records(private):
    path = private / 'provider.jsonl'
    return [json.loads(line) for line in path.read_text().splitlines()] if path.exists() else []


def private_root(g8):
    # Resolve /tmp's macOS alias before using this path as the real MC project.
    root = Path(tempfile.mkdtemp(prefix='g8-live-' if g8 else 'cc-live-', dir='/tmp')).resolve()
    root.chmod(0o700)
    return root


def g8_coverage(captures):
    bodies = [load(path) for path in captures.glob('*-req-body')]
    reminder = any(message.get('role') == 'user' and isinstance(message.get('content'), list)
        and len([b for b in message['content'] if b.get('type') == 'text']) >= 2
        and any('<system-reminder>' in b.get('text', '') for b in message['content'])
        for body in bodies for message in body.get('messages', []))
    signed = any(block.get('type') == 'thinking' and block.get('signature')
                 for body in bodies for block in blocks(body))
    return {'attached_system_reminder': reminder, 'signed_thinking': bool(signed),
            'adaptive_thinking': any(body.get('thinking', {}).get('type') == 'adaptive' for body in bodies),
            'tool_calls': any(block.get('type') == 'tool_use' for body in bodies for block in blocks(body)),
            'tool_results': any(block.get('type') == 'tool_result' for body in bodies for block in blocks(body))}


def export_step_envelopes(tee, output):
    """Write each compaction.step's params without message bodies, for diagnosis.

    The gateway's test-only tee records every Magic Context call exactly. Message and
    source entries are replaced by their byte length and SHA-256, so the file keeps the
    status envelope (estimate, previous usage, geometry, context window, served marks)
    and none of the conversation text.
    """
    def strip(value):
        if isinstance(value, dict):
            out = {}
            for key, item in value.items():
                if key in ('messages', 'raw_message', 'source', 'sources', 'text', 'content') and item is not None:
                    raw = json.dumps(item, separators=(',', ':')).encode()
                    out[key] = {'omitted_bytes': len(raw), 'sha256': sha(raw),
                                'count': len(item) if isinstance(item, list) else None}
                else:
                    out[key] = strip(item)
            return out
        if isinstance(value, list):
            return [strip(item) for item in value]
        return value
    rows = []
    for line in tee.read_text().splitlines():
        row = json.loads(line)
        if row.get('method') in ('compaction.step', 'compaction.setup'):
            rows.append({'sequence': row['sequence'], 'method': row['method'],
                         'request_id': row.get('request_id'), 'error_code': row.get('error_code'),
                         'params': strip(row.get('params'))})
    output.parent.mkdir(parents=True, exist_ok=True)
    fd = os.open(output, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, 'w') as out:
        json.dump(rows, out, indent=1)
    return {'rows': len(rows), 'path_sha256': sha(str(output).encode())}


def run(args):
    g8 = getattr(args, 'g8_output', None) is not None
    drop_check = getattr(args, 'drop_check', False)
    marker = os.urandom(12).hex() if drop_check else None
    if drop_check and args.context_limit_tokens is None:
        args.context_limit_tokens = 24000
    args.hook_tee = g8 or (drop_check and getattr(args, 'step_envelopes', None) is not None)
    report = {'format': 1, 'fake_upstream': args.fake_upstream, 'turns': [],
              'with_drop': args.with_drop,
              'context_limit_tokens': args.context_limit_tokens,
              'wait_seconds': args.wait_seconds, 'expired_cache_sent': False,
              'exit_code': 2, 'measurement_error': None}
    if drop_check:
        assert marker is not None
        report['drop_check'] = {'marker_sha256': sha(marker.encode()), 'marker_bytes': len(marker),
                               'max_extra_turns': MAX_EXTRA_TURNS, 'filler_turns': FILLER_TURNS,
                               'core_proven': False, 'counter_delta': {}}
        report['reduce_enqueue_failure'] = None
    processes = []
    relay = None
    privacy = None
    private = None
    transcript_dir = None
    chrome = Path.home() / '.claude/chrome/chrome-native-host'
    before = fingerprint(chrome)
    try:
        if drop_check and (g8 or args.with_drop):
            raise RuntimeError('incompatible_drop_check_mode')
        for key in ('daemon', 'mc', 'mc_store', 'gateway', 'bundle', 'claude', 'control'):
            path = getattr(args, key)
            if not path.is_file():
                raise RuntimeError('missing_' + key)
        if args.wait_seconds < 0:
            raise RuntimeError('negative_wait')
        if args.context_limit_tokens is not None and args.context_limit_tokens <= 0:
            raise RuntimeError('invalid_context_limit')
        private = private_root(g8)
        upstream = start_fake(private, processes, args.with_drop, marker) if args.fake_upstream else None
        _, connection, status, _, advertised, bundle, fixture = start_private_daemon(
            private, args, upstream, processes)
        if not advertised or advertised.raw() != bundle.read_bytes():
            raise RuntimeError('bundle_pin_mismatch')
        bound = status['bound_addr']
        counter_before = status.get('ctx_reduce', {})
        if not re.fullmatch(r'127\.0\.0\.1:\d+', bound):
            raise RuntimeError('non_loopback_gateway')
        report['inputs'] = {key: fingerprint(getattr(args, key)) for key in
                            ('daemon', 'mc', 'gateway', 'bundle')}
        report['store_fixture'] = fixture
        if g8:
            relay = ObservationRelay(private, args.control, bound)
        privacy = PrivacyRelay(relay.bound if relay else bound)
        env = claude_environment(private, privacy.bound, args.fake_upstream)
        project = private / 'project'
        (project / 'tiny.txt').write_text('A small private context reduction fixture.\n' * 64)
        if drop_check:
            assert marker is not None
            (project / 'tiny.txt').write_text('Private reduction marker: ' + marker + '\n')
            for number in range(1, FILLER_READS + 1):
                # Magic Context frees a message from its protection window only after
                # enough newer tool output, measured in tokens. About 3 KB per file keeps
                # four reads well above that floor at the reduced test geometry.
                (project / filler_file(number)).write_text(''.join(
                    'Harmless filler file %d, line %d: garden pebble willow meadow lantern.\n'
                    % (number, line) for line in range(45)))
        if g8:
            (project / 'notes.txt').write_text('red green blue\nThese are harmless fixture colors.\n')
        # An exclusive scratch cwd lets us remove only this run's persisted transcript.
        config = Path(env.get('CLAUDE_CONFIG_DIR', str(Path(env['HOME']) / '.claude')))
        transcript_dir = config / 'projects' / re.sub(r'[^a-zA-Z0-9]', '-', str(project))
        if transcript_dir.exists():
            transcript_dir = None
            raise RuntimeError('transcript_directory_collision')
        settings = {
            'disableAllHooks': True, 'disableBundledSkills': True,
            'enabledPlugins': {'cc-plugin-agents-md@builtin': False,
                               'cc-plugin-plugin-authoring@builtin': False}}
        if g8:
            shutil.copyfile(HERE / 'g8_prompt_hook.py', private / 'g8_prompt_hook.py')
            settings['disableAllHooks'] = False
            settings['hooks'] = {'UserPromptSubmit': [{'hooks': [{'type': 'command',
                'command': shlex.join([sys.executable, str(private / 'g8_prompt_hook.py')])}]}]}
        (private / 'settings.json').write_text(json.dumps(settings))
        shutil.copyfile(HERE / 'ctx_reduce_mcp.py', private / 'ctx_reduce_mcp.py')
        (private / 'mcp.json').write_text(json.dumps({'mcpServers': {'subc': {
            'command': sys.executable, 'args': [str(private / 'ctx_reduce_mcp.py')]}}}))
        # Asking for a short reasoning step first makes adaptive thinking likely, so the
        # history the later turns resend carries signed thinking blocks; without them the
        # check never tests that Anthropic accepts a rebuilt prefix ahead of a signature.
        # "ultrathink" is Claude Code's own keyword for its highest thinking effort.
        first_prompt = ('LIVE_STEP_CHECK_READ: ultrathink. First reason carefully, without tools, about '
                        'whether 9.11 or 9.9 is larger and why. Then read only the file '
                        'tiny.txt once. ')
        if args.with_drop:
            first_prompt += ('Then call mcp__subc__magic-context_ctx_reduce with {"drop":"N"}, '
                             'replacing N with the numeric §N§ tag of that Read tool result '
                             'in the rendered history. Do not guess a tag. ')
        first_prompt += 'Do not use any other tools. Afterwards reply briefly.'
        prompts = [first_prompt,
            'A plain follow-up: acknowledge this message briefly without using tools.',
            'A final plain follow-up: acknowledge briefly without using tools.']
        if drop_check:
            prompts = scenario_prompts(first_prompt)
        if g8:
            prompts = load(HERE / 'g8_conversation.json')
        session = None
        for number, prompt in enumerate(prompts, 1):
            # In the drop check, `--drop-expiry-wait` pauses after the drop turn until the
            # prompt cache has expired, so the next turn crosses an `expired_cache` rebuild:
            # one of the passes that, by Magic Context's rule, apply queued drops.
            if drop_check and args.drop_expiry_wait and number == 3:
                started = time.monotonic()
                time.sleep(args.wait_seconds)
                report['actual_wait_seconds'] = round(time.monotonic() - started, 3)
            if number == 3 and not g8 and not drop_check:
                # The CLI has already exited after consuming turn two's final response:
                # this wait starts no earlier than the gateway's clean completion.
                started = time.monotonic()
                time.sleep(args.wait_seconds)
                report['actual_wait_seconds'] = round(time.monotonic() - started, 3)
            command = claude_command(args, private, session) + [prompt]
            stdout = private / ('turn-%d.json' % number)
            stderr = private / ('turn-%d.log' % number)
            with stdout.open('wb') as out, stderr.open('wb') as err:
                child = subprocess.Popen(command, cwd=project, env=env, stdout=out, stderr=err,
                                         stdin=subprocess.DEVNULL, start_new_session=True)
                processes.append(child)
                wait_for_claude(child, private / 'gateway-captures')
            if relay and relay.errors:
                raise relay.errors[0]
            if privacy.errors:
                raise privacy.errors[0]
            records = read_provider_records(private)
            seen = {e['exchange_id'] for t in report['turns'] for e in t['exchanges']}
            exchanges = [measure_exchange(path, records, marker) for path in sorted(
                (private / 'gateway-captures').glob('*-req-meta.json'))]
            exchanges = [e for e in exchanges if e and e['exchange_id'] not in seen]
            current = json.loads(subprocess.check_output([str(args.control), 'status',
                str(connection), str(project)], stderr=subprocess.DEVNULL, timeout=90))
            seen_decisions = {d['exchange_id'] for t in report['turns'] for d in t['decisions']}
            # A locally refused step may never dispatch upstream. Keep its row too:
            # otherwise a CLI retry can hide the very expiry decision being measured.
            raw_decisions = [row for row in decision_rows(private / 'state')
                             if row['exchange_id'] not in seen_decisions]
            decisions = [decision_summary(row) for row in raw_decisions]
            if drop_check:
                for decision in decisions:
                    reason = decision.pop('reason')
                    decision['reason_sha256'] = sha(reason.encode()) if reason else None
            report['turns'].append({'turn': number, 'claude_exit_code': child.returncode,
                                    'exchanges': exchanges, 'decisions': decisions,
                                    'gateway_only_decisions': sum(d['exchange_id'] not in
                                        {e['exchange_id'] for e in exchanges} for d in decisions)})
            report['ctx_reduce'] = {k: v for k, v in current.get('ctx_reduce', {}).items()
                                    if isinstance(v, (int, bool))}
            if drop_check:
                observed = active_lineage(private / 'data', raw_decisions)
                envelope = read_mc_session_status(args.control, connection, project, observed['lineage']) if observed['lineage'] else {}
                report['turns'][-1]['mc_status'] = mc_summary(envelope)
                report['turns'][-1]['gateway_step_snapshot'] = gateway_step_snapshot(observed['current'])
                report['drop_check']['counter_delta'] = {k: v - counter_before.get(k, 0)
                    for k, v in report['ctx_reduce'].items() if type(v) is int}
                report['drop_check']['extra_turns'] = max(0, number - 2 - FILLER_TURNS)
                report['drop_check']['filler_bytes_sent'] = sum(len(p.encode()) for p in prompts[2:number])
            report['expired_cache_sent'] = number == 3 and any(
                d['prefix_rebuilding'] == 'expired_cache' and d['mc_calls']['compaction_step'] > 0
                for d in decisions)
            statuses = [s for t in report['turns'] for e in t['exchanges'] for s in
                        (e['upstream_status'], e['refused_upstream_status']) if s is not None]
            if any(not 200 <= s < 300 for s in statuses):
                report['exit_code'] = 1
                break
            if child.returncode or not exchanges or any(e['upstream_status'] is None for e in exchanges):
                raise RuntimeError('claude_turn_unmeasured')
            result = load(stdout)
            resumed = result.get('session_id')
            if not isinstance(resumed, str) or not re.fullmatch(r'[a-fA-F0-9-]{36}', resumed):
                raise RuntimeError('missing_session_id')
            if session and session != resumed:
                raise RuntimeError('session_changed')
            session = resumed
            if drop_check and number >= 2 + FILLER_TURNS:
                final = number == len(prompts)
                code, error = assess_drop(report, final=final)
                report['exit_code'], report['measurement_error'] = code, error
                if code == 0 or code == 1 or final:
                    break
        else:
            all_exchanges = [e for t in report['turns'] for e in t['exchanges']]
            if not all(e['ctx_reduce_exact_surface'] for e in all_exchanges):
                raise RuntimeError('ctx_reduce_surface_unmeasured')
            if args.with_drop and not report.get('ctx_reduce', {}).get('server_queued', 0):
                raise RuntimeError('drop_not_enqueued')
            if g8:
                report['g8_coverage'] = g8_coverage(private / 'gateway-captures')
                if not all(report['g8_coverage'].values()):
                    raise RuntimeError('g8_required_request_shapes_not_observed')
                assert relay is not None
                report['g8_hooks'] = finish_run(private, args.control, args.g8_output, relay.events)
                report['exit_code'] = 0
            else:
                report['exit_code'], report['measurement_error'] = assess_rebuild(report)
    except Exception as exc:
        # Exceptions can include stderr, keys, or conversation text. Export only a
        # fixed local failure code or the exception class, never its arbitrary text.
        code = str(exc)
        report['measurement_error'] = code if re.fullmatch(r'[a-z_]{1,80}', code) else type(exc).__name__
        if isinstance(exc, Violation):
            report['g8_error'] = str(exc)
    finally:
        evidence_redactor = None
        evidence_redaction_error = None
        if drop_check and private is not None:
            try:
                # The daemon may remove its connection file on shutdown. Learn its
                # credentials before stopping it, but collect flushed logs afterwards.
                evidence_redactor = log_redactor(private, marker)
            except Exception as exc:
                evidence_redaction_error = type(exc).__name__
        try:
            stop_private_processes(processes)
            if privacy:
                privacy.close()
            if relay:
                relay.close()
            if transcript_dir is not None and transcript_dir.exists():
                shutil.rmtree(transcript_dir)
        except Exception:
            report['measurement_error'] = 'process_or_transcript_cleanup_failed'
            report['exit_code'] = 2 if report['exit_code'] != 1 else 1
        report['chrome_native_host_unchanged'] = before == fingerprint(chrome)
        if not report['chrome_native_host_unchanged']:
            report['measurement_error'] = 'chrome_native_host_changed'
            if report['exit_code'] != 1:
                report['exit_code'] = 2
        if drop_check and report['exit_code'] != 0:
            try:
                if private is None:
                    report['failure_evidence'] = {'error': 'private_root_not_created', 'sources': {}}
                elif evidence_redaction_error:
                    report['failure_evidence'] = {'error': evidence_redaction_error, 'sources': {}}
                else:
                    report['failure_evidence'], report['reduce_enqueue_failure'] = retain_failure_logs(
                        private, args.output, marker, redact=evidence_redactor)
            except Exception as exc:
                # Do not replace the original measurement failure with a collection
                # failure, or export exception text that might contain credentials.
                report['failure_evidence'] = {'error': type(exc).__name__, 'sources': {}}
        if drop_check and getattr(args, 'step_envelopes', None) is not None and private is not None:
            try:
                report['step_envelopes'] = export_step_envelopes(private / 'hooks.jsonl', args.step_envelopes)
            except Exception as exc:
                report['step_envelopes'] = {'error': type(exc).__name__}
        try:
            if private is not None:
                shutil.rmtree(private)
        except OSError:
            report['measurement_error'] = 'private_root_cleanup_failed'
            report['exit_code'] = 2 if report['exit_code'] != 1 else 1
        report['private_root_removed'] = private is None or not private.exists()
    args.output.parent.mkdir(parents=True, exist_ok=True)
    with os.fdopen(os.open(args.output, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'w') as out:
        json.dump(report, out, indent=2)
        out.write('\n')
    return report['exit_code']


def build_parser():
    parser = argparse.ArgumentParser(description=__doc__)
    for key in ('daemon', 'mc', 'mc-store', 'gateway', 'bundle'):
        parser.add_argument('--' + key, type=lambda p: Path(p).resolve(), required=True)
    parser.add_argument('--claude', type=lambda p: Path(p).resolve(), default=Path('/opt/homebrew/bin/claude'))
    parser.add_argument('--model', default='claude-sonnet-5-5')
    parser.add_argument('--wait-seconds', type=float, default=330)
    parser.add_argument('--step-envelopes', type=Path,
                        help='drop check: write each compaction step and setup envelope, without '
                             'message bodies, to this 0600 file (needs a replay-harness gateway)')
    parser.add_argument('--drop-expiry-wait', action='store_true',
                        help='drop check: wait --wait-seconds after the drop turn, so the next '
                             'turn crosses a prompt-cache expiry')
    parser.add_argument('--context-limit-tokens', type=int,
                        help='Override the gateway usable_soft; the real usable_hard is unchanged')
    parser.add_argument('--output', type=lambda p: Path(p).resolve(), required=True)
    parser.add_argument('--fake-upstream', action='store_true')
    parser.add_argument('--with-drop', action='store_true',
                         help='Also call ctx_reduce; requires MC to render numeric tool-result tags')
    parser.add_argument('--drop-check', action='store_true',
                        help='Prove a delivered tagged drop removes a marker; defaults usable_soft to 24000')
    parser.add_argument('--g8-output', type=lambda p: Path(p).resolve(),
                        help='Run the ten-turn G8 script, tee hooks, and write checked fixture JSON here')
    parser.add_argument('--control', type=lambda p: Path(p).resolve(),
                        default=REPO / 'probes/cc_step_replay/target/release/cc-step-replay-control',
                        help='Existing private-daemon status helper; build command is in README.md')
    parser.set_defaults(repo=REPO, profile=False, private_env_excludes=(
        'CLAUDE_', 'CK_', 'AWS_', 'GOOGLE_', 'GEMINI_', 'NODE_OPTIONS',
        'NODE_EXTRA_CA_CERTS', 'HTTPS_PROXY', 'HTTP_PROXY', 'ALL_PROXY'))
    return parser


if __name__ == '__main__':
    os.umask(0o077)
    raise SystemExit(run(build_parser().parse_args()))
