#!/usr/bin/env python3
"""Replay recorded Claude Code requests, or save the raw `claude_code` JSON value from Magic Context's describe response."""
import argparse
import collections
import concurrent.futures
import hashlib
import http.client
import http.server
import json
import math
import os
from pathlib import Path
import re
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import threading
import time
from typing import cast
from measurements import ServedReplay, assert_stable_served, latency_targets, require_release_build


def digest(value):
    return hashlib.sha256(value).hexdigest()


def _status_error_name(value):
    if isinstance(value, BaseException):
        if isinstance(value, subprocess.TimeoutExpired):
            return 'control_timeout'
        if isinstance(value, subprocess.CalledProcessError):
            return 'control_exit_%s' % value.returncode
        return type(value).__name__
    if isinstance(value, dict):
        for key in ('code', 'error', 'name'):
            name = value.get(key)
            if isinstance(name, str) and re.fullmatch('[A-Za-z0-9_.-]{1,80}', name):
                return name
            if isinstance(name, dict):
                nested_name = _status_error_name(name)
                if nested_name != 'status_error':
                    return nested_name
        if value.get('ok') is False:
            return 'status_error'
    return 'status_error'


def _safe_cc_pending(value):
    if value is None:
        return None
    if not isinstance(value, dict) or type(value.get('count')) is not int or value['count'] < 0:
        return {'error': 'invalid_cc_pending'}
    reasons = value.get('reasons')
    if not isinstance(reasons, dict) or any(
            not isinstance(name, str) or not re.fullmatch('[A-Za-z0-9_.-]{1,80}', name)
            or type(count) is not int or count < 0 for name, count in reasons.items()):
        return {'error': 'invalid_cc_pending'}
    return {'count': value['count'], 'reasons': dict(sorted(reasons.items()))}


def read_mc_session_status(control, connection, project, lineage_id):
    output = subprocess.check_output(
        [str(control), 'session-status', str(connection), str(project), lineage_id],
        timeout=90)
    try:
        return json.loads(output)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {'error': 'invalid_status_json'}


def read_admission_tags(lineage_ids, status_reader, cc_pending=None, provider_sessions=None):
    """Read runner-owned tag status; accept old Magic Context replies only when analyzing historical replay reports."""
    statuses = {}
    pending = cc_pending if cc_pending is not None else {}
    for lineage_id in lineage_ids:
        conversation_hash = digest(lineage_id.encode())[:16]
        try:
            status = status_reader(lineage_id)
        except Exception as error:
            error_name = _status_error_name(error)
            statuses[conversation_hash] = {'error': error_name}
            pending[conversation_hash] = {'error': error_name}
            continue
        if not isinstance(status, dict):
            statuses[conversation_hash] = {'error': 'invalid_status_reply'}
            pending[conversation_hash] = {'error': 'invalid_status_reply'}
            continue
        if any(key in status for key in ('error', 'code')) or status.get('ok') is False:
            error_name = _status_error_name(status)
            if error_name == 'unknown_method':
                error_name = 'gateway_without_replay_harness'
            statuses[conversation_hash] = {'error': error_name}
            pending[conversation_hash] = {'error': error_name}
            continue
        provider_session = status.get('provider_session')
        if not isinstance(provider_session, str) or not isinstance(status.get('runner', status.get('mc')), dict):
            statuses[conversation_hash] = {'error': 'invalid_status_reply'}
            pending[conversation_hash] = {'error': 'invalid_status_reply'}
            continue
        if provider_sessions is not None:
            provider_sessions[conversation_hash] = digest(provider_session.encode())
        status = status.get('runner', status.get('mc'))
        if any(key in status for key in ('error', 'code')) or status.get('ok') is False:
            error_name = _status_error_name(status)
            statuses[conversation_hash] = {'error': error_name}
            pending[conversation_hash] = {'error': error_name}
            continue
        raw_pending = status.get('cc_pending', 'absent')
        pending[conversation_hash] = 'absent' if raw_pending == 'absent' else _safe_cc_pending(raw_pending)
        if 'admission_tags' not in status:
            statuses[conversation_hash] = 'absent'
            continue
        value = status['admission_tags']
        if (not isinstance(value, dict) or type(value.get('enabled')) is not bool
                or not isinstance(value.get('reason'), str)
                or not re.fullmatch('[A-Za-z0-9_.-]{1,80}', value['reason'])):
            statuses[conversation_hash] = {'error': 'invalid_admission_tags'}
            continue
        statuses[conversation_hash] = {'enabled': value['enabled'], 'reason': value['reason']}
    return statuses


def admission_tag_reason_counts(statuses):
    counts = collections.Counter()
    for value in statuses.values():
        if value == 'absent':
            reason = 'absent'
        elif isinstance(value, dict):
            reason = value.get('reason') or value.get('error') or 'invalid'
        else:
            reason = 'invalid'
        counts[reason] += 1
    return dict(sorted(counts.items()))


def eligible_hook_coverage(turns):
    """Return True when any decision made a pre_user or post_assistant hook call (the hooks that can tag), False when complete timing shows none, and None when timing is missing."""
    saw_timing = False
    complete = True
    for turn in turns:
        rows = turn.get('step_timing')
        if not isinstance(rows, list) or not rows:
            complete = False
            continue
        for timing in rows:
            if not isinstance(timing, dict):
                complete = False
                continue
            saw_timing = True
            for phase in ('pre_user', 'post_assistant'):
                if type(timing.get('transform_hook_%s_count' % phase)) is not int:
                    complete = False
                elif timing['transform_hook_%s_count' % phase] > 0:
                    return True
    if saw_timing and complete:
        return False
    return None


def tagging_turns(session):
    """Return only the turns served on the lineage whose Magic Context status was read, so another lineage's hooks and tags cannot satisfy the check; with no recorded lineage, return every turn."""
    turns = session.get('turns', [])
    lineage = session.get('active_lineage_sha256')
    return [turn for turn in turns if turn.get('lineage_sha256') == lineage[:16]] if lineage else turns


def expect_tagging_failures(admission_tags, sessions, total_tagged_parts, expect=True):
    if not expect:
        return []
    failures = []
    for conversation_hash, status in sorted(admission_tags.items()):
        if status == 'absent':
            failures.append('conversation %s: admission_tags absent' % conversation_hash)
        elif isinstance(status, dict) and 'error' in status:
            failures.append('conversation %s: MC status error %s' % (conversation_hash, status['error']))
        elif (not isinstance(status, dict) or status.get('enabled') is not True
              or status.get('reason') != 'enabled'):
            reason = status.get('reason', 'invalid') if isinstance(status, dict) else 'invalid'
            enabled = status.get('enabled', 'invalid') if isinstance(status, dict) else 'invalid'
            failures.append('conversation %s: admission tagging enabled=%s reason=%s'
                            % (conversation_hash, enabled, reason))

    if total_tagged_parts == 0:
        unknown = sum(eligible_hook_coverage(tagging_turns(session)) is None for session in sessions)
        note = ('; eligibility could not be determined for %d conversation(s), so the zero-tag check was used'
                % unknown) if unknown else ''
        failures.append('served_replay.tagged_parts is 0%s' % note)

    for session in sessions:
        conversation_hash = (session.get('active_lineage_sha256') or session.get('session_sha256', ''))[:16]
        status = admission_tags.get(conversation_hash)
        if not isinstance(status, dict) or status.get('enabled') is not True or status.get('reason') != 'enabled':
            continue
        turns = tagging_turns(session)
        if sum(len(turn.get('tagged_parts', [])) for turn in turns) == 0 and eligible_hook_coverage(turns) is True:
            failures.append('conversation %s: no tagged parts despite pre_user/post_assistant hook coverage'
                            % conversation_hash)
    return failures


def percentile(values, fraction):
    return sorted(values)[max(0, math.ceil(len(values) * fraction) - 1)] if values else None


# JSON's decoder returns character offsets. Translate to bytes before comparing
# signed blocks, so escaped strings and non-ASCII text are measured on the wire.
class Span:
    def __init__(self, text, start, end, value, children=None):
        self.text, self.start, self.end, self.value = text, start, end, value
        self.children = children

    def raw(self):
        return self.text[self.start:self.end].encode()


def parse_spans(raw):
    text = raw.decode()
    decoder = json.JSONDecoder()

    def parse(pos):
        while text[pos].isspace():
            pos += 1
        start = pos
        if text[pos] == '{':
            children = {}
            pos += 1
            while True:
                while text[pos].isspace():
                    pos += 1
                if text[pos] == '}':
                    pos += 1
                    break
                key, pos = decoder.raw_decode(text, pos)
                while text[pos].isspace():
                    pos += 1
                assert text[pos] == ':'
                child, pos = parse(pos + 1)
                children[key] = child
                while text[pos].isspace():
                    pos += 1
                if text[pos] == ',':
                    pos += 1
                else:
                    assert text[pos] == '}'
            return Span(text, start, pos, {k: v.value for k, v in children.items()}, children), pos
        if text[pos] == '[':
            children = []
            pos += 1
            while True:
                while text[pos].isspace():
                    pos += 1
                if text[pos] == ']':
                    pos += 1
                    break
                child, pos = parse(pos)
                children.append(child)
                while text[pos].isspace():
                    pos += 1
                if text[pos] == ',':
                    pos += 1
                else:
                    assert text[pos] == ']'
            return Span(text, start, pos, [v.value for v in children], children), pos
        value, pos = decoder.raw_decode(text, pos)
        return Span(text, start, pos, value), pos

    span, end = parse(0)
    assert not text[end:].strip()
    return span


def signed_blocks(root):
    found = {'thinking': [], 'redacted_thinking': []}
    for message in root.children.get('messages', Span('', 0, 0, [], [])).children:
        content = message.children.get('content')
        if content and isinstance(content.children, list):
            for block in content.children:
                if isinstance(block.value, dict) and block.value.get('type') in found:
                    found[block.value['type']].append(block.raw())
    return found


def m0_prefix(root):
    # m0 anchors the first MC-supplied history message. Its last cacheable block
    # ends the prefix measured for cache stability. System/tool cache_control
    # breakpoints occur earlier in the envelope and are not this history anchor.
    messages = root.children.get('messages')
    if not messages or not messages.children:
        return None
    content = messages.children[0].children.get('content')
    if not content or not isinstance(content.children, list):
        return None
    cacheable = [b for b in content.children if isinstance(b.value, dict)
                 and b.value.get('type') in ('text', 'tool_use', 'tool_result')]
    if not cacheable or 'cache_control' not in cacheable[-1].value:
        return None
    block = cacheable[-1]
    return root.text[:block.end].encode()


def first_difference(left, right):
    return next((i for i, (a, b) in enumerate(zip(left, right)) if a != b), min(len(left), len(right)))


def cache_ordered_body(root):
    # Anthropic caches tools before system before messages, irrespective of the
    # envelope's key order. Keep each value's exact wire spelling for comparisons.
    return b'\n'.join(root.children[key].raw() for key in ('tools', 'system', 'messages')
                      if key in root.children)


def signed_fidelity(source, forwarded):
    counts = {}
    for kind, blocks in forwarded.items():
        remaining = iter(source[kind])
        matches = sum(any(original == block for original in remaining) for block in blocks)
        counts[kind] = {'forwarded': len(blocks), 'matches': matches,
                        'mismatches': len(blocks) - matches}
    return counts


def field_fingerprints(raw):
    root = parse_spans(raw)
    return {name: {'bytes': len(span.raw()), 'sha256': digest(span.raw())}
            for name, span in (root.children or {}).items()}


def receipt_counts(value):
    counts = {'bootstrap': 0, 'channel2': 0}
    if isinstance(value, dict):
        for key, child in value.items():
            if key in ('bootstrap', 'bootstrap_complete') and isinstance(child, dict):
                counts['bootstrap'] += 1
            if key in ('channel2_receipt', 'channel2_delivered_id') and child is not None:
                counts['channel2'] += 1
            # Tool input schemas and frozen bundles can name receipts without
            # carrying one. Restrict this check to protocol values, not promises.
            if key not in ('input', 'input_schema', 'frozen_bundle', 'claude_code'):
                nested = receipt_counts(child)
                for kind in counts:
                    counts[kind] += nested[kind]
    elif isinstance(value, list):
        for child in value:
            nested = receipt_counts(child)
            for kind in counts:
                counts[kind] += nested[kind]
    return counts


def marker_count(value):
    if isinstance(value, dict):
        return int('cache_control' in value) + sum(marker_count(v) for k, v in value.items()
                                                  if k not in ('input', 'cache_control'))
    if isinstance(value, list):
        return sum(marker_count(v) for v in value)
    return 0


def http_post(addr, path, raw, headers, trace=None):
    client = http.client.HTTPConnection(addr, timeout=90)
    started = time.perf_counter()
    client.request('POST', path, raw, headers)
    response = client.getresponse()
    header_ms = (time.perf_counter() - started) * 1000
    if trace is not None:
        trace['started'] = started
    body = response.read()
    client.close()
    return response.status, body, header_ms


class ReplayServer(http.server.ThreadingHTTPServer):
    private: Path
    mode: str
    records: list
    records_lock: threading.Lock
    response_statuses: dict[int, int]


class FakeUpstream(http.server.BaseHTTPRequestHandler):
    protocol_version = 'HTTP/1.1'

    def log_message(self, format, *args):
        pass

    def do_POST(self):
        server = cast(ReplayServer, self.server)
        received = time.perf_counter()
        body = self.rfile.read(int(self.headers['content-length']))
        body_read = time.perf_counter()
        mode = server.mode
        trace = {'received': received, 'body_read': body_read}
        if mode == 'gateway':
            with server.records_lock:
                index = len(server.records)
                path = server.private / ('forward-%05d.json' % index)
                path.write_bytes(body)
                headers = list(self.headers.items())
                path.with_suffix('.headers.json').write_text(json.dumps(headers))
                server.records.append((path, headers, trace))
            status = getattr(server, 'response_statuses', {}).get(index, 200)
            if not 200 <= status < 300:
                refusal = b'{"type":"error","error":{"type":"overloaded_error","message":"synthetic refusal"}}'
                self.send_response(status)
                self.send_header('content-type', 'application/json')
                self.send_header('content-length', str(len(refusal)))
                self.end_headers()
                trace['headers_sent'] = time.perf_counter()
                self.wfile.write(refusal)
                return
        usage = max(1, len(body) // 4)
        message = {'id': 'msg_replay', 'type': 'message', 'role': 'assistant', 'model': 'claude-replay',
                   'content': [], 'stop_reason': None, 'stop_sequence': None,
                   'usage': {'input_tokens': usage, 'output_tokens': 1,
                             'cache_read_input_tokens': 0, 'cache_creation_input_tokens': 0}}
        events = [('message_start', {'type': 'message_start', 'message': message}),
                  ('content_block_start', {'type': 'content_block_start', 'index': 0,
                                           'content_block': {'type': 'text', 'text': ''}}),
                  ('content_block_delta', {'type': 'content_block_delta', 'index': 0,
                                           'delta': {'type': 'text_delta', 'text': 'OK'}}),
                  ('content_block_stop', {'type': 'content_block_stop', 'index': 0}),
                  ('message_delta', {'type': 'message_delta', 'delta': {'stop_reason': 'end_turn',
                                                                     'stop_sequence': None},
                                     'usage': {'output_tokens': 2}}),
                  ('message_stop', {'type': 'message_stop'})]
        sse = ''.join('event: %s\ndata: %s\n\n' % (name, json.dumps(data)) for name, data in events).encode()
        self.send_response(200)
        self.send_header('content-type', 'text/event-stream')
        self.send_header('request-id', 'req-private-replay')
        self.send_header('content-length', str(len(sse)))
        self.end_headers()
        if mode == 'gateway':
            trace['headers_sent'] = time.perf_counter()
        for frame in sse.split(b'\n\n'):
            if frame:
                self.wfile.write(frame + b'\n\n')
                self.wfile.flush()


def load_inventory(root):
    groups = collections.defaultdict(list)
    for path in root.glob('*-req-meta.json'):
        try:
            meta = json.loads(path.read_bytes())
            headers = {k.lower(): v for k, v in dict(meta['headers']).items()}
            sid = headers.get('x-claude-code-session-id')
            body = path.with_name(path.name.replace('-req-meta.json', '-req-body'))
            if not sid or not body.exists() or meta['method'] != 'POST':
                continue
            raw = body.read_bytes()
            obj = json.loads(raw)
            if not isinstance(obj.get('messages'), list):
                continue
            groups[sid].append({'meta': path, 'body': body, 'timestamp': meta['received_at_ms'],
                                'size': len(raw), 'messages': len(obj['messages']),
                                'agent': headers.get('x-claude-code-agent-id'),
                                'thinking': b'"thinking"' in raw})
        except (KeyError, ValueError, OSError, TypeError):
            continue
    for requests in groups.values():
        requests.sort(key=lambda r: (r['timestamp'], r['meta'].name))
    return groups


def select_sessions(groups, count):
    selected = []
    def add(sid):
        if sid not in selected:
            selected.append(sid)
    ranked = sorted(groups, key=lambda sid: max(r['size'] for r in groups[sid]), reverse=True)
    add(ranked[0])
    for sid in ranked:
        if any(r['agent'] for r in groups[sid]):
            add(sid)
    for sid in ranked:
        if len(groups[sid]) > 2 and any(r['thinking'] for r in groups[sid]):
            add(sid)
        if len(selected) >= count:
            return selected[:count]
    for sid in ranked:
        add(sid)
    return selected[:count]


def active_lineage(data_home, decisions):
    """Observe the gateway-selected head, never infer it from session epochs."""
    result = {'lineage': None, 'current': None, 'sources': []}
    if not decisions:
        return {**result, 'status': 'decision_absent'}
    key = decisions[-1].get('resolved_key')
    if not key:
        return {**result, 'status': 'resolved_key_absent'}
    path = data_home / 'cortexkit/thalamus/store.db'
    if not path.exists():
        return {**result, 'status': 'store_absent'}
    conn = sqlite3.connect('file:%s?mode=ro' % path, uri=True)
    try:
        # Keep head, lineage and source reads in one SQLite snapshot. Other
        # sessions may be committing their own heads while this turn is observed.
        conn.execute('BEGIN')
        row = conn.execute('SELECT state_json FROM cc_step_head WHERE conversation_key=?', (key,)).fetchone()
        if row is None:
            return {**result, 'status': 'head_absent'}
        head = json.loads(row[0])
        rows = conn.execute('SELECT lineage_id,state_json FROM cc_step_lineage').fetchall()
        states = {lid: json.loads(value) for lid, value in rows}
        candidates = [(lid, value) for lid, value in states.items()
                      if value['scope']['conversation_key'] == key and value['scope']['epoch'] == head['fork']
                      and value['scope']['project'] == head['project']]
        if len(candidates) != 1:
            return {**result, 'status': 'lineage_absent' if not candidates else 'lineage_ambiguous'}
        lineage, current = candidates[0]
        async_state(conn, current)
        try:
            context_row = conn.execute('SELECT context_json FROM cc_step_provider_context WHERE lineage_id=?',
                                       (lineage,)).fetchone()
            context = json.loads(context_row[0]) if context_row else None
        except sqlite3.OperationalError:
            context = None
        descent = context.get('descends_from') if context else None
        parent_lineage = descent['lineage_id'] if descent else None
        if parent_lineage is None and head['fork']:
            parents = [lid for lid, value in states.items()
                       if value['scope']['conversation_key'] == key and value['scope']['epoch'] == head['fork'] - 1
                       and value['scope']['project'] == head['project']]
            if len(parents) == 1:
                parent_lineage = parents[0]
        return {'status': 'selected', 'lineage': lineage, 'current': current,
                 'sources': source_rows(conn, lineage), 'descent': descent,
                 'served_records': served_rows(conn, lineage, current),
                'fork_context_known': context is not None, 'parent_lineage': parent_lineage,
                'fork_expected': bool(descent or head['fork']),
                'parent_sources': source_rows(conn, parent_lineage) if parent_lineage in states else None}
    except sqlite3.OperationalError:
        return {**result, 'status': 'store_tables_unavailable'}
    finally:
        conn.close()


def source_rows(conn, lineage):
    return [{'ordinal': ordinal, 'source_sha256': digest(bytes(ingest)), 'mid_sha256': digest(mid.encode())}
            for ordinal, mid, ingest in conn.execute(
                'SELECT ordinal,mid,ingest FROM cc_step_source WHERE lineage_id=? ORDER BY ordinal', (lineage,))]


def async_state(conn, current):
    """Read the applied engine version, never substitute a merely fetched view."""
    try:
        bindings = conn.execute('SELECT session_ref,binding FROM cc_async_compaction_binding').fetchall()
    except sqlite3.OperationalError:
        return
    for reference, raw in bindings:
        if json.loads(raw)['scope'] != current['scope']:
            continue
        row = conn.execute('SELECT v.view FROM runner_compaction_applied a '
                           'JOIN runner_compaction_view v ON v.session=a.session AND v.version=a.version '
                           'WHERE a.session=?', (reference,)).fetchone()
        current['async_session_ref'] = reference
        if row:
            current['async_view'] = json.loads(row[0])
        else:
            row = conn.execute('SELECT answer FROM cc_async_compaction_setup WHERE session_ref=?',
                               (reference,)).fetchone()
            if row:
                current['async_initial'] = json.loads(row[0])['initial']
        return


def async_wire_indices(current, carried):
    """Map only unchanged transcript messages; provider edits are final, not replay drift."""
    view = current.get('async_view')
    initial = current.get('async_initial')
    if view is None and initial is None:
        return None
    ranges = view['ranges'] if view else [dict(kind='replace', **initial['range'],
                                              bytes=json.dumps(initial['replacement']))]
    cursor = index = 0
    indices = {}
    for item in ranges:
        for ordinal in range(cursor, min(item['from'], carried + 1)):
            indices[ordinal] = index
            index += 1
        if item['kind'] == 'replace':
            index += len(json.loads(item['bytes']))
        else:
            edited = {edit['ordinal'] for edit in item.get('edits', [])}
            for ordinal in range(item['from'], min(item['to'], carried + 1)):
                if ordinal not in edited:
                    indices[ordinal] = index
                index += 1
        cursor = item['to']
    for ordinal in range(cursor, carried + 1):
        indices[ordinal] = index
        index += 1
    return indices


HOOK_KINDS = ('pre_user', 'post_assistant', 'post_tool')
HOOK_FAILURE_CODE = re.compile(r'[a-z][a-z0-9_]*(?::[a-z][a-z0-9_]*)*\Z')
FAILURE_DEBUG_CODE = re.compile(
    r'^(Terminal|Unavailable|Refused)\s*\{\s*code:\s*"([^"]+)"(?:,|\s*\})')


def hook_failure_code(reason):
    if not isinstance(reason, str):
        return 'other'
    failure = FAILURE_DEBUG_CODE.match(reason)
    if failure:
        code = failure.group(2)
        if HOOK_FAILURE_CODE.fullmatch(code):
            return '%s:%s' % (failure.group(1).lower(), code)
        return 'other'
    if HOOK_FAILURE_CODE.fullmatch(reason):
        return reason
    return 'other'


def hook_kind_for_record(record, source):
    for container in (record, record.get('fence')):
        if not isinstance(container, dict):
            continue
        for field in ('hook', 'hook_kind'):
            kind = container.get(field)
            if kind in HOOK_KINDS:
                return kind
    if not isinstance(source, dict):
        return None
    role = source.get('role')
    if role == 'assistant':
        return 'post_assistant'
    if role == 'user':
        content = source.get('content')
        if isinstance(content, list) and any(
                isinstance(block, dict) and block.get('type') == 'tool_result' for block in content):
            return 'post_tool'
        return 'pre_user'
    return None


def hook_failure_report(data_home, lineage_ids):
    totals = {kind: collections.Counter() for kind in HOOK_KINDS}
    by_lineage = {}
    store_path = data_home / 'cortexkit/thalamus/store.db'
    if not store_path.is_file():
        return {'hook_failures_by_lineage': by_lineage,
                'hook_failures_by_kind': {kind: {} for kind in HOOK_KINDS},
                'hook_failures_total': 0}
    try:
        conn = sqlite3.connect('file:%s?mode=ro' % store_path, uri=True)
    except sqlite3.Error:
        return {'hook_failures_by_lineage': by_lineage,
                'hook_failures_by_kind': {kind: {} for kind in HOOK_KINDS},
                'hook_failures_total': 0}
    try:
        conn.execute('BEGIN')
        for lineage in sorted(set(lineage_ids)):
            sources = {mid: ingest for mid, ingest in conn.execute(
                'SELECT mid,ingest FROM cc_step_source WHERE lineage_id=?', (lineage,))}
            counts = {kind: collections.Counter() for kind in HOOK_KINDS}
            records = conn.execute(
                'SELECT source_mid,record_json FROM cc_step_record WHERE lineage_id=?', (lineage,))
            for mid, encoded in records:
                try:
                    record = json.loads(encoded)
                    answer = record.get('answer') if isinstance(record, dict) else None
                    outcome = answer.get('outcome') if isinstance(answer, dict) else None
                    unavailable = outcome.get('Unavailable') if isinstance(outcome, dict) else None
                    if not isinstance(unavailable, dict):
                        continue
                    source = json.loads(sources[mid]) if mid in sources else None
                    kind = hook_kind_for_record(record, source)
                    if kind is None:
                        continue
                    code = hook_failure_code(unavailable.get('reason'))
                except (TypeError, ValueError, UnicodeDecodeError):
                    continue
                counts[kind][code] += 1
            key = digest(lineage.encode())
            by_lineage[key] = {
                'hook_failures_by_kind': {kind: dict(counts[kind]) for kind in HOOK_KINDS},
                'hook_failures_total': sum(sum(counts[kind].values()) for kind in HOOK_KINDS),
            }
            for kind in HOOK_KINDS:
                totals[kind].update(counts[kind])
    except sqlite3.Error:
        by_lineage = {}
        totals = {kind: collections.Counter() for kind in HOOK_KINDS}
    finally:
        conn.close()
    return {
        'hook_failures_by_lineage': by_lineage,
        'hook_failures_by_kind': {kind: dict(totals[kind]) for kind in HOOK_KINDS},
        'hook_failures_total': sum(sum(totals[kind].values()) for kind in HOOK_KINDS),
    }


def served_rows(conn, lineage, current):
    try:
        view = (current or {}).get('lane', {}).get('applied')
        completion = conn.execute('SELECT carried_through FROM cc_step_completion WHERE lineage_id=? '
                                  'ORDER BY dispatch_seq DESC LIMIT 1', (lineage,)).fetchone()
        indices = async_wire_indices(current, completion[0]) if completion else None
        head = len(json.loads(view['bytes'])) if view else 0
        rows = conn.execute('SELECT r.source_mid,r.record_json,s.ordinal FROM cc_step_record r '
                            'JOIN cc_step_source s ON s.lineage_id=r.lineage_id AND s.mid=r.source_mid '
                            'WHERE r.lineage_id=? ORDER BY s.ordinal', (lineage,))
        result = []
        for mid, raw, ordinal in rows:
            record = json.loads(raw)
            if record.get('served') is not None:
                applied = ((record.get('answer') or {}).get('outcome') or {}).get('Applied', [])
                parts = [subject['part'] for subject in applied
                         if json.loads(bytes(subject['operations']))]
                index = head + ordinal - view['range_to'] if (view and completion
                    and view['range_to'] <= ordinal <= completion[0]) else None
                if indices is not None:
                    index = indices.get(ordinal)
                result.append({'mid': mid, 'served': record['served']['bytes'], 'parts': parts,
                               'wire_index': index})
        return result
    except sqlite3.OperationalError:
        return []


def stripped_messages(control, raw):
    result = subprocess.run([str(control), 'strip'], input=raw + b'\n',
                            stdout=subprocess.PIPE, check=True, timeout=30)
    return [message.encode() for message in json.loads(result.stdout)]


class MidContinuity:
    """Check append-only source identities and the persisted fork boundary."""
    def __init__(self):
        self.history = {}
        self.forks = {}
        self.last_by_agent = {}

    def observe(self, observed, agent=None):
        result = {'comparisons': 0, 'comparisons_by_kind': collections.Counter(),
                  'mismatches': [], 'fork_resets': [], 'coverage_gaps': []}
        lineage = observed['lineage']
        if lineage is None:
            result['coverage_gaps'].append({'cause': observed['status']})
            return result
        sources = {row['ordinal']: row for row in observed['sources']}
        previous = self.history.get(lineage, {})
        descent = observed['descent']
        parent_lineage = observed['parent_lineage']
        if not parent_lineage and lineage not in self.history:
            parent_lineage = self.last_by_agent.get(agent)
        if parent_lineage and observed['fork_context_known']:
            self.forks.setdefault(lineage, (parent_lineage, descent['through_ordinal'] if descent else None))
        fork = self.forks.get(lineage)
        parent_rows = observed['parent_sources']
        if parent_rows is None and fork and fork[0] in self.history:
            parent_rows = list(self.history[fork[0]].values())
        parent = {row['ordinal']: row for row in parent_rows or []}
        if fork:
            parent.update(self.history.get(fork[0], {}))
        through = fork[1] if fork else None
        fork_comparable = fork and parent_rows is not None
        if (parent_lineage or observed['fork_expected']) and not observed['fork_context_known']:
            result['coverage_gaps'].append({'cause': 'fork_context_absent'})
        elif (fork and not fork_comparable) or (observed['fork_expected'] and not fork):
            result['coverage_gaps'].append({'cause': 'fork_parent_sources_absent'})

        def compare(kind, row, old):
            result['comparisons'] += 1
            result['comparisons_by_kind'][kind] += 1
            cause = None
            if row['source_sha256'] != old['source_sha256']:
                cause = kind + '_source_changed'
            elif row['mid_sha256'] != old['mid_sha256']:
                cause = kind + '_mid_changed'
            if cause:
                result['mismatches'].append({**row, 'cause': cause, 'previous_mid_sha256': old['mid_sha256']})

        for ordinal, row in sources.items():
            if ordinal in previous:
                compare('same_lineage', row, previous[ordinal])
            elif fork_comparable and through is not None and ordinal <= through:
                if ordinal in parent:
                    compare('inherited', row, parent[ordinal])
                else:
                    result['coverage_gaps'].append({'cause': 'inherited_parent_source_absent', 'ordinal': ordinal})
            elif fork_comparable:
                result['comparisons'] += 1
                parent_mid_rows = [old for old in parent.values() if old['mid_sha256'] == row['mid_sha256']]
                if parent_mid_rows:
                    same_bytes = any(old['source_sha256'] == row['source_sha256'] for old in parent_mid_rows)
                    if same_bytes:
                        # Session-wide tags point to message bytes by ID, so reuse is safe only when those bytes match.
                        result['comparisons_by_kind']['fork_tail_reused_same_bytes'] += 1
                    else:
                        result['comparisons_by_kind']['fork_tail'] += 1
                        result['mismatches'].append({**row,
                                                     'cause': 'fork_tail_mid_reused_different_bytes',
                                                     'previous_source_sha256': parent_mid_rows[0]['source_sha256']})
                else:
                    result['comparisons_by_kind']['fork_tail'] += 1
                    if any(old['source_sha256'] == row['source_sha256'] for old in parent.values()):
                        result['fork_resets'].append(row)
        for ordinal, row in previous.items():
            if ordinal not in sources:
                result['mismatches'].append({**row, 'cause': 'same_lineage_source_missing'})
        if fork_comparable and lineage not in self.history and through is not None:
            for ordinal, row in parent.items():
                if ordinal <= through and ordinal not in sources:
                    result['mismatches'].append({**row, 'cause': 'inherited_source_missing'})
        # Remember the first identity at each ordinal, including repeated ingest
        # bytes at different ordinals, so a later return to a lineage is checked.
        baseline = self.history.setdefault(lineage, {})
        for ordinal, row in sources.items():
            baseline.setdefault(ordinal, row)
        self.last_by_agent[agent] = lineage
        return result


def store_sizes(data_home):
    result = {}
    for module in ('thalamus', 'magic-context'):
        root = data_home / 'cortexkit' / module
        result[module] = sum(path.stat().st_size for path in root.rglob('*') if path.is_file())
    return result


def store_files(data_home):
    result = {}
    for module in ('thalamus', 'magic-context'):
        root = data_home / 'cortexkit' / module
        known = {name: (root / name).stat().st_size if (root / name).exists() else 0
                 for name in ('store.db', 'store.db-wal', 'store.db-shm',
                              'context.db', 'context.db-wal', 'context.db-shm')}
        known['other_files_bytes'] = sum(path.stat().st_size for path in root.rglob('*')
                                         if path.is_file() and str(path.relative_to(root)) not in known)
        result[module] = known
    return result


def store_tables(data_home):
    result = {}
    for path in sorted(data_home.rglob('*.db')):
        conn = sqlite3.connect('file:%s?mode=ro' % path, uri=True)
        try:
            conn.execute('BEGIN')
            tables = [row[0] for row in conn.execute("SELECT name FROM sqlite_master WHERE type='table'")]
            counts = {name: conn.execute('SELECT COUNT(*) FROM "' + name.replace('"', '""') + '"').fetchone()[0]
                      for name in tables}
            try:
                objects = {name: {'pages_bytes': pages, 'payload_bytes': payload, 'unused_bytes': unused}
                           for name, pages, payload, unused in conn.execute(
                               'SELECT name,SUM(pgsize),SUM(payload),SUM(unused) FROM dbstat GROUP BY name')}
                available = True
            except sqlite3.OperationalError:
                objects, available = {}, False
            for name, count in counts.items():
                objects.setdefault(name, {})['rows'] = count
            result[str(path.relative_to(data_home))] = {'dbstat_available': available, 'objects': objects}
        finally:
            conn.close()
    return result


def table_growth(before, after, turns):
    result = {}
    for path in sorted(before.keys() | after.keys()):
        old, new = before.get(path, {}).get('objects', {}), after.get(path, {}).get('objects', {})
        changes = {}
        for name in sorted(old.keys() | new.keys()):
            delta = {field: new.get(name, {}).get(field, 0) - old.get(name, {}).get(field, 0)
                     for field in old.get(name, {}).keys() | new.get(name, {}).keys()}
            if any(delta.values()):
                changes[name] = {'delta': delta, 'per_attempted_turn': {
                    field: round(value / turns, 3) if turns else None for field, value in delta.items()}}
        result[path] = changes
    return result


def decision_rows(state_dir):
    # Other sessions may still be appending a row. An unterminated last line is
    # retried on the next snapshot, rather than treated as a corrupt decision.
    return [json.loads(line) for path in sorted((state_dir / 'decisions').glob('*.jsonl'))
            for line in path.read_text().splitlines(keepends=True) if line.endswith('\n')]


def session_records(server, sid):
    with server.records_lock:
        return [record for record in server.records
                if dict((k.lower(), v) for k, v in record[1]).get('x-claude-code-session-id') == sid]


def run_sessions(corpus, worker, concurrent_pass):
    # A worker consumes one entire session in capture order. Parallelism is only
    # between sessions, so no two turns of the same session can race.
    if concurrent_pass:
        with concurrent.futures.ThreadPoolExecutor(max_workers=len(corpus)) as pool:
            return list(pool.map(worker, corpus))
    results = []
    for item in corpus:
        result = worker(item)
        results.append(result)
        if result.get('stopped_at_refusal'):
            break
    return results


TIMING_FIELDS = ('total_us', 'gateway_local_us', 'mc_wait_us', 'setup_wait_us', 'setup_count',
                 'compaction_step_wait_us', 'compaction_step_count', 'transform_hook_wait_us',
                 'transform_hook_count', 'other_mc_wait_us', 'other_mc_count', 'first_step_after_setup')
HOOK_TIMING_FIELDS = tuple(
    field
    for kind in ('pre_user', 'post_assistant', 'post_tool')
    for field in (f'transform_hook_{kind}_wait_us', f'transform_hook_{kind}_count')
)
ASYNC_TIMING_FIELDS = tuple(
    field for kind in ('ride', 'view_get', 'wait_view')
    for field in (f'{kind}_wait_us', f'{kind}_count')
)


def decision_timing(row):
    timing = row.get('step_timing')
    if not isinstance(timing, dict):
        return None
    if any(name not in timing for name in TIMING_FIELDS):
        return None
    if type(timing['first_step_after_setup']) is not bool:
        return None
    if any(type(timing[name]) is not int or timing[name] < 0 for name in TIMING_FIELDS[:-1]):
        return None
    normalized = {name: timing[name] for name in TIMING_FIELDS}
    for name in HOOK_TIMING_FIELDS + tuple(name for name in ASYNC_TIMING_FIELDS if name in timing):
        value = timing.get(name, 0)
        if type(value) is not int or value < 0:
            return None
        normalized[name] = value
    for name in ('est_tokens', 'counted_request_bytes', 'view_version'):
        if name in timing:
            value = timing[name]
            if type(value) is not int or value < 0:
                return None
            normalized[name] = value
    for name in ('estimate_basis', 'apply_cause'):
        if name in timing:
            normalized[name] = timing[name]
    return normalized


def distribution(values):
    return {'count': len(values), 'p50_us': percentile(values, .5), 'p99_us': percentile(values, .99)}


def timing_breakdown(rows):
    timings = [value for row in rows if (value := decision_timing(row)) is not None]
    calls = {}
    for kind, prefix in (('compaction.setup', 'setup'), ('compaction.step', 'compaction_step'),
                         ('transform.hook', 'transform_hook'), ('other', 'other_mc'),
                         ('compaction.ride', 'ride'), ('view.get', 'view_get'),
                         ('compaction.wait_view', 'wait_view')):
        active = [t for t in timings if t.get(prefix + '_count', 0)]
        calls[kind] = {**distribution([t[prefix + '_wait_us'] for t in active]),
                       'rpc_count': sum(t[prefix + '_count'] for t in active)}
        for phase, first in (('first_after_setup', True), ('steady_state', False)):
            subset = [t for t in active if t['first_step_after_setup'] is first]
            calls[kind][phase] = {**distribution([t[prefix + '_wait_us'] for t in subset]),
                                 'rpc_count': sum(t[prefix + '_count'] for t in subset)}
    for hook_kind in ('pre_user', 'post_assistant', 'post_tool'):
        prefix = f'transform_hook_{hook_kind}'
        active = [t for t in timings if t[prefix + '_count']]
        calls[f'transform.hook.{hook_kind}'] = {
            **distribution([t[prefix + '_wait_us'] for t in active]),
            'rpc_count': sum(t[prefix + '_count'] for t in active),
            'avg_wait_us_per_call': _average_wait_per_call(active, prefix),
        }
        for phase, first in (('first_after_setup', True), ('steady_state', False)):
            subset = [t for t in active if t['first_step_after_setup'] is first]
            calls[f'transform.hook.{hook_kind}'][phase] = {
                **distribution([t[prefix + '_wait_us'] for t in subset]),
                'rpc_count': sum(t[prefix + '_count'] for t in subset),
                'avg_wait_us_per_call': _average_wait_per_call(subset, prefix),
            }
    return {'decision_rows': len(rows), 'missing_timing_rows': len(rows) - len(timings),
            'gateway_local': distribution([t['gateway_local_us'] for t in timings]),
            'mc_wait': distribution([t['mc_wait_us'] for t in timings]), 'mc_calls': calls,
            'sample_scope': 'per_decision_summed_RPC_wait_by_kind_not_individual_page_percentiles',
            'first_scope': 'first_step_attempt_after_successful_setup_includes_refused_steps',
            'gateway_scope': 'plan_elapsed_minus_instrumented_MC_wait'}


def _average_wait_per_call(timings, prefix):
    count = sum(t[prefix + '_count'] for t in timings)
    if not count:
        return None
    return sum(t[prefix + '_wait_us'] for t in timings) / count


def view_measurement(view):
    if not view:
        return None
    return {name: view.get(name) for name in ('version', 'sha256', 'range_from', 'range_to', 'byte_length')}


def view_change(old, new, same_lineage):
    if new is None or (same_lineage and old == new):
        return None
    if not same_lineage or old is None:
        return 'initial_head_insertion' if new.get('range_to', 0) else 'empty_view_initialization'
    if new.get('range_to', 0) > old.get('range_to', 0):
        return 'covered_range_advance'
    if old.get('sha256') != new.get('sha256'):
        return 'covered_view_replacement'
    return 'view_metadata_change'


def shrink_reason(transition, changed, effect):
    if transition:
        return transition['cause']
    if changed:
        return 'cacheable_' + '_and_'.join(changed) + '_bytes_changed'
    return effect or 'unexplained'


def provider_evidence(current):
    template = (current or {}).get('lane', {}).get('status_template')
    if template is None:
        return {'status_template': 'absent'}
    status = json.loads(template)
    if 'async_session_ref' in (current or {}):
        return {'status_template': 'persisted_async_render_context',
                'session_sha256': digest(current['async_session_ref'].encode()),
                'applied_view_version': (current.get('async_view') or {}).get('view_version'),
                'window': status.get('window')}
    return {'status_template': 'persisted_answered_step', **context_evidence(status)}


def context_evidence(status):
    descent = status.get('descends_from')
    return {'session_sha256': digest(status['session'].encode()) if status.get('session') else None,
            'descends_from': bool(descent),
            'parent_lineage_sha256': digest(descent['lineage_id'].encode())[:16] if descent else None,
            'through_ordinal': descent.get('through_ordinal') if descent else None}


def served_replay_key(agent, provider):
    """Compare a message's tagged bytes only within one Magic Context conversation.

    A fork that keeps no prefix starts a fresh provider session, which is a new
    conversation for Magic Context: it tags the reused messages anew, so their
    bytes legitimately differ from the parent session's. Within one provider
    session a message id must always carry the same tagged bytes.
    """
    return agent, (provider or {}).get('session_sha256')


def provider_context(data_home, lineage):
    if lineage is None:
        return {'provider_context': 'absent'}
    conn = sqlite3.connect('file:%s?mode=ro' % (data_home / 'cortexkit/thalamus/store.db'), uri=True)
    try:
        row = conn.execute('SELECT context_json FROM cc_step_provider_context WHERE lineage_id=?', (lineage,)).fetchone()
        return {'provider_context': 'persisted_first_write', **context_evidence(json.loads(row[0]))} if row else {
            'provider_context': 'absent'}
    except sqlite3.OperationalError:
        return {'provider_context': 'table_unavailable'}
    finally:
        conn.close()


def retained_count(old, new):
    count = 0
    for a, b in zip(old, new):
        if a != b:
            break
        count += 1
    return count


def safe_headers(meta):
    # Preserve captured session, agent, instance, beta and SDK headers. Drop
    # transport headers regenerated by the client and replace credentials: this
    # loopback server needs no real secrets and records every forwarded header.
    return {k: ('private-replay-not-a-key' if k.lower() in ('authorization', 'x-api-key') else v)
            for k, v in dict(meta['headers']).items()
            if k.lower() not in ('host', 'content-length', 'connection', 'accept-encoding')}


def cut_transcript(raw):
    messages = json.loads(raw)['messages']
    result = []
    for index, message in enumerate(messages):
        blocks = message.get('content', [])
        blocks = [{'type': 'text', 'text': blocks}] if isinstance(blocks, str) else blocks
        result.append({'role': message['role'],
                       'text': '\n'.join(b.get('text', '') for b in blocks if b.get('type') == 'text'),
                       'tool_use_ids': [b['id'] for b in blocks if b.get('type') == 'tool_use'],
                       'tool_result_ids': [b['tool_use_id'] for b in blocks if b.get('type') == 'tool_result'],
                       'handle': 'replay-h%d' % index})
    return result


def safe_code(body):
    try:
        obj = json.loads(body)
        value = obj.get('error', {})
        value = value.get('code') or value.get('type') or obj.get('code') or 'unknown'
        return value if re.fullmatch('[A-Za-z0-9_.-]{1,100}', str(value)) else 'non-token-code'
    except (ValueError, AttributeError):
        return 'non-json'


def stage_bundle(source, destination, repo):
    # An advertised bundle is a byte pin, not merely an equivalent JSON value.
    if source:
        destination.write_bytes(source.read_bytes())
    else:
        bundle = json.loads((repo / 'crates/thalamus-module/src/step_contract/vectors/transform.json').read_text())['bundle']
        destination.write_text(json.dumps(bundle))


def stage_store(source, destination):
    destination.parent.mkdir(parents=True, exist_ok=True)
    shutil.copyfile(source, destination)
    # The standalone fixture has no live WAL; inspect it without creating sidecars.
    conn = sqlite3.connect('file:%s?mode=ro&immutable=1' % destination, uri=True)
    try:
        version = conn.execute('PRAGMA user_version').fetchone()[0]
    finally:
        conn.close()
    return {'bytes': destination.stat().st_size, 'sha256': digest(destination.read_bytes()),
            'sqlite_user_version': version}


def start_private_daemon(private, args, upstream, processes):
    for name in ('config/cortexkit', 'runtime', 'data', 'state', 'bin', 'home', 'project'):
        (private / name).mkdir(parents=True, exist_ok=True)
    for name, source in [('ckdev-subc', args.daemon), ('ckdev-mc', args.mc), ('ckdev-thalamus', args.gateway)]:
        shutil.copyfile(source, private / 'bin' / name)
        (private / 'bin' / name).chmod(0o700)
    env = {k: v for k, v in os.environ.items()
           if not k.startswith(('SUBC_', 'AIPROXY_', 'MAGIC_CONTEXT_', 'ANTHROPIC_', 'OPENAI_', 'BROCA_')
                               + getattr(args, 'private_env_excludes', ()))}
    env.update({'HOME': str(private / 'home'), 'XDG_CONFIG_HOME': str(private / 'config'),
                'XDG_RUNTIME_DIR': str(private / 'runtime'), 'XDG_DATA_HOME': str(private / 'data'),
                 'XDG_CACHE_HOME': str(private / 'cache'), 'SUBC_PORT': '0'})
    env.pop('THALAMUS_HOOK_TEE', None)
    context_db = private / 'data/cortexkit/magic-context/context.db'
    store_fixture = None
    if args.mc_store:
        store_fixture = stage_store(args.mc_store, context_db)
    else:
        provision = subprocess.run(['bun', 'run', 'packages/cli/src/index.ts', 'doctor', 'store', 'init'],
                                   cwd=args.mc_source, env=env, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        if provision.returncode:
            raise RuntimeError('offline MC store provisioning failed: ' + provision.stderr.decode(errors='replace')[:500])
    if not context_db.exists():
        raise RuntimeError('MC doctor did not provision the private context.db')
    config = {'version': 1, 'storage': {'backend': 'sqlite', 'data_home': str(private / 'data')},
              'modules': {
                  'magic-context': {'program': str(private / 'bin/ckdev-mc'), 'args': [],
                                    'env': {'MAGIC_CONTEXT_STORAGE_DIR': str(private / 'data/cortexkit/magic-context')}},
                  'thalamus': {'program': str(private / 'bin/ckdev-thalamus'), 'reserved': True, 'args': [],
                               'env': {'AIPROXY_LISTEN': '127.0.0.1:0', 'AIPROXY_CAPTURE_DIR': str(private / 'gateway-captures'),
                                       'AIPROXY_STATE_DIR': str(private / 'state'),
                                       'CK_LOG': 'debug',
                                        'AIPROXY_TRANSFORM_TARGET': 'magic-context'}}}}
    # Omitting the override selects the gateway's real HTTPS provider transport.
    if upstream is not None:
        config['modules']['thalamus']['env']['AIPROXY_UPSTREAM_HTTP'] = upstream
    if getattr(args, 'context_limit_tokens', None) is not None:
        config['modules']['thalamus']['env']['AIPROXY_CONTEXT_LIMIT_TOKENS'] = str(args.context_limit_tokens)
    if getattr(args, 'hook_tee', False):
        config['modules']['thalamus']['env']['THALAMUS_HOOK_TEE'] = str(private / 'hooks.jsonl')
    if getattr(args, 'profile', False) and not getattr(args, 'no_latency', False):
        config['modules']['thalamus']['env']['THALAMUS_CC_STEP_PROFILE'] = '1'
    bus_binary = getattr(args, 'bus', None)
    bus_launcher = getattr(args, 'bus_launcher', None)
    if not bus_binary or not bus_launcher:
        raise RuntimeError('async replay requires --bus and --bus-launcher; a missing view_ready path is not a valid replay')
    bus_env = dict(env, CK_BUS_BIN=str(bus_binary))
    bus_process = subprocess.Popen([str(bus_launcher), str(private / 'runtime/subc-connection.json')],
                                   env=bus_env, stdout=subprocess.PIPE, stderr=open(private / 'bus.log', 'wb'),
                                   start_new_session=True)
    processes.append(bus_process)
    bootstrap = json.loads(bus_process.stdout.readline())
    config['modules']['ckbus'] = {'program': str(bus_binary), 'reserved': True, 'args': [],
                                 'env': dict(bootstrap['ckbus_env'])}
    (private / 'config/cortexkit/subc.jsonc').write_text(json.dumps(config))
    log = open(private / 'daemon.log', 'wb')
    daemon = subprocess.Popen([str(private / 'bin/ckdev-subc')], env=env, stdout=log, stderr=log,
                              start_new_session=True)
    processes.append(daemon)
    connection = private / 'runtime/subc-connection.json'
    deadline = time.monotonic() + 60
    while not connection.exists():
        if daemon.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError('private daemon failed to start; no corpus escaped')
        time.sleep(0.05)
    status = json.loads(subprocess.check_output([str(args.control), 'status', str(connection),
                                                 str(private / 'project')], timeout=150))
    describe_raw = subprocess.check_output([str(args.control), 'describe', str(connection),
                                             str(private / 'project')], timeout=90)
    describe = json.loads(describe_raw)
    if 'anthropic-messages' not in describe.get('serializer_profiles', []):
        raise RuntimeError('Magic Context lacks anthropic-messages; refusing incompatible replay')
    advertised = parse_spans(describe_raw)
    bundle_path = private / 'compaction-describe.json'
    bundle_path.write_bytes(describe_raw)
    return env, connection, status, describe_raw, advertised, bundle_path, store_fixture


def write_discovered_bundle(describe_raw, output):
    if 'anthropic-messages' in json.loads(describe_raw).get('serializer_profiles', []):
        output.write_bytes(describe_raw)
        output.chmod(0o600)
        print('discovered async compaction describe', len(describe_raw), 'bytes', flush=True)
        return
    advertised = (parse_spans(describe_raw).children or {}).get('claude_code')
    if advertised is None or advertised.value is None:
        raise SystemExit('Magic Context did not advertise a claude_code value')
    raw = advertised.raw()
    output.write_bytes(raw)
    output.chmod(0o600)
    print('discovered Claude Code bundle', len(raw), 'bytes sha256', digest(raw), flush=True)


def stop_private_processes(processes):
    """Stop the processes this replay launched, each through its own child handle.

    The handle reserves the pid until the child is reaped, so a signal through it can only
    reach that child. Its process group is not signalled: other members were started by the
    daemon, not by this replay, and none of them was recorded when it started.
    """
    for child in processes:
        if child.poll() is not None:
            continue
        try:
            child.terminate()
            child.wait(timeout=10)
        except (ProcessLookupError, subprocess.TimeoutExpired):
            child.kill()
            try:
                child.wait(timeout=5)
            except subprocess.TimeoutExpired:
                # Reporting is all that is left: the handle is still ours, so the pid is
                # reserved, and no other process's number can stand in for this one.
                print('replay child %s survived SIGKILL' % child.pid)


def discover_bundle(args):
    os.umask(0o077)
    private = Path(tempfile.mkdtemp(prefix='cc-step-replay-'))
    processes = []
    try:
        # The daemon requires an upstream address, but discovery only calls its
        # control socket, so keep this unused endpoint local and start no server.
        setup = start_private_daemon(private, args, '127.0.0.1:1', processes)
        write_discovered_bundle(setup[3], args.discover_bundle)
    finally:
        stop_private_processes(processes)
        shutil.rmtree(private)
        print('private daemon, copied store and logs deleted', flush=True)


def attachment_refusal(live, label):
    transform = live.get('transform', {})
    field = 'last_raw_only_fence_reason' if label == 'raw_only_fence' else 'last_unavailable_reason'
    reason = transform.get(field) or ''
    return reason if reason.startswith(('attach:', 'setup:')) else None


def normal_stop_refusal(live, label, status, replay_feature):
    if replay_feature or 200 <= status < 300 or label == 'managed_summary_requires_compaction_hook':
        return None
    field = 'last_raw_only_fence_reason' if label == 'raw_only_fence' else 'last_unavailable_reason'
    return live.get('transform', {}).get(field) or label


def refusal_label(response):
    try:
        message = json.loads(response).get('error', {}).get('message')
    except (ValueError, AttributeError):
        message = None
    if message == ("This conversation's context is managed, so Claude Code's own summary was not sent; "
                   "compaction needs the Thalamus compaction hook. (managed_summary_requires_compaction_hook)"):
        return 'managed_summary_requires_compaction_hook'
    if b'guidance unavailable for the advertised ctx_reduce surface' in response:
        return 'guidance_unavailable'
    return 'raw_only_fence' if b'raw_only_fence' in response else 'unavailable'


def refusal_fingerprint(reason):
    # Only local field-name refusals are safe text. Provider messages may contain
    # source content or identifiers, so export a fingerprint for those instead.
    local = re.fullmatch(r'[a-z_]+: ([a-z_]+): \1', reason)
    fixed = reason in ('compaction.step: invalid_params: context_window must be known and positive',
                       'compaction.step: invalid_params: invalid provider lineage_id',
                       'compaction.step: misconfigured: native block removal requires a complete covered message',
                       'managed_summary_requires_compaction_hook')
    return {'reason': reason if local or fixed else 'provider_diagnostic_redacted',
             'reason_bytes': len(reason.encode()), 'reason_sha256': digest(reason.encode())}


def phase_profiles(private):
    labels = {'messages', 'bytes', 'ingest', 'ledger', 'status', 'render',
               'outbound', 'other', 'fingerprint', 'mid', 'hooks', 'mc_wait'}
    async_labels = labels.difference({'status', 'hooks'}) | {'view_apply', 'admission'}
    profiles = {'plan': [], 'publication': []}
    for path in sorted(private.rglob('*.log')):
        for line in path.read_text(errors='replace').splitlines():
            for marker, kind, keys in [('CC_STEP_PROFILE', 'plan', labels | async_labels),
                                       ('CC_STEP_PUBLICATION', 'publication', {'bytes', 'elapsed_us'})]:
                if marker not in line:
                    continue
                # Log transports can quote the message as JSON; accept only the
                # fixed numeric fields, never export surrounding diagnostic text.
                payload = line.split(marker, 1)[1].replace('\\"', '"')
                row = {key: int(value) for key, value in re.findall(r'"([a-z_]+)":\s*(\d+)', payload)
                       if key in keys}
                if (kind == 'plan' and set(row) in (labels, async_labels)) or (kind != 'plan' and set(row) == keys):
                    profiles[kind].append(row)
    return profiles


def omit_latency_results(summary):
    """Keep functional replay evidence without publishing timings from a test build."""
    omitted = {'latency_p50_ms', 'latency_p99_ms', 'latency_breakdown', 'mid_latency',
               'gateway_local_targets', 'phase_profile', 'component_costs', 'step_timing',
               'added_header_ms', 'baseline_header_ms', 'gateway_header_ms', 'plan_wall_ms',
               'loopback_timing_ms', 'elapsed_ms', 'wall_ms'}

    def strip(value):
        if isinstance(value, dict):
            return {key: strip(item) for key, item in value.items() if key not in omitted}
        if isinstance(value, list):
            return [strip(item) for item in value]
        return value

    summary = strip(summary)
    summary['latency'] = 'not_measured'
    summary['latency_reason'] = '--no-latency selects functional replay, not performance measurement'
    return summary


def write_report(summary, output, no_latency):
    if no_latency:
        summary = omit_latency_results(summary)
    output.write_text(json.dumps(summary, indent=2) + '\n')
    return summary


def replay(args):
    if not args.no_latency and args.build_receipt is None:
        raise ValueError('--build-receipt is required for latency reports')
    build = ({'mode': 'functional', 'executable_sha256': digest(args.gateway.read_bytes())}
             if args.no_latency else require_release_build(args.gateway, args.build_receipt))
    os.umask(0o077)
    private = Path(tempfile.mkdtemp(prefix='cc-step-replay-'))
    processes = []
    server = None
    baseline_server = None
    try:
        groups = load_inventory(args.captures)
        selected = select_sessions(groups, args.sessions)
        corpus = []
        for sid in selected:
            requests = []
            for index, entry in enumerate(groups[sid]):
                name = '%s-%04d' % (digest(sid.encode())[:16], index)
                body = private / (name + '-body')
                meta = private / (name + '-meta.json')
                shutil.copyfile(entry['body'], body)
                shutil.copyfile(entry['meta'], meta)
                requests.append((body, meta))
            corpus.append((sid, requests))
        server = ReplayServer(('127.0.0.1', 0), FakeUpstream)
        server.private, server.mode, server.records = private, 'gateway', []
        server.records_lock = threading.Lock()
        threading.Thread(target=server.serve_forever, daemon=True).start()
        upstream = '127.0.0.1:%d' % server.server_port
        baseline_server = ReplayServer(('127.0.0.1', 0), FakeUpstream)
        baseline_server.mode = 'baseline'
        threading.Thread(target=baseline_server.serve_forever, daemon=True).start()
        baseline_upstream = '127.0.0.1:%d' % baseline_server.server_port
        env, connection, status, describe_raw, advertised, bundle_path, store_fixture = start_private_daemon(
            private, args, upstream, processes)
        bound = status['bound_addr']
        summary = {'format': 7, 'pass': 'concurrent' if args.concurrent else 'sequential',
                   'build': build, 'host_load_average_start': os.getloadavg(),
                   'sessions': [], 'store_fixture': store_fixture,
                   'compaction_describe': {'bytes': len(describe_raw), 'sha256': digest(describe_raw),
                                          'validated_serializer_profile': 'anthropic-messages'},
                    'mc_description_fields': field_fingerprints(describe_raw), 'usage_is_synthetic': True,
                    'outbound_validation': [], 'normal_attach_strict': not args.replay_feature,
                    'replay_feature': args.replay_feature, 'expect_tagging': args.expect_tagging}
        stopped_at_attach = False
        stopped_at_refusal = False
        initial_sizes = store_sizes(private / 'data')
        initial_tables = store_tables(private / 'data')
        initial_files = store_files(private / 'data')
        all_latencies = []
        validated_paths = []
        stop_event = threading.Event()

        def run_session(item):
            sid, requests = item
            stopped_at_refusal = stopped_at_attach = False
            report = {'session_sha256': digest(sid.encode()), 'requests': len(requests), 'input_bytes': 0,
                      'max_input_bytes': 0, 'max_messages': 0, 'corpus_sha256': '', 'served': 0,
                      'refusals': [], 'signed_blocks': {'thinking': 0, 'redacted_thinking': 0},
                      'signed_mismatches': [], 'input_signed_blocks': {'thinking': 0, 'redacted_thinking': 0},
                      'reduce_schemas': {}, 'markers_max': 0, 'prefix_pairs': 0,
                       'prefix_missing': 0, 'prefix_changes': [], 'lineage_changes': [],
                       'expected_summary_refusals': 0, 'post_summary_transitions': [], 'managed_lineage_transitions': [],
                       'agent_requests': 0, 'agent_lineages': {}, 'side_candidates': [],
                        'turns': [], 'hook_cuts': [], 'managed_rewrites': 0, 'pass_through': 0,
                        'nonmanaged_byte_identical': 0, 'nonmanaged_changed': 0,
                       'cache_prefix_samples': [], 'cache_prefix_shrinks': [],
                       'forwarded_receipts': {'bootstrap': 0, 'channel2': 0},
                        'source_mid_comparisons': 0, 'source_mid_mismatches': [],
                        'source_mid_fork_resets': [],
                        'source_mid_comparisons_by_kind': collections.Counter(),
                        'source_mid_mismatches_by_cause': collections.Counter(),
                        'source_mid_coverage_gaps': [],
                        'view_changes': [],
                       'signed_fidelity': {k: {'forwarded': 0, 'matches': 0, 'mismatches': 0}
                                           for k in ('thinking', 'redacted_thinking')}}
            corpus_hash = hashlib.sha256()
            previous_prefix = previous_view = previous_main = previous_lineage = None
            status_lineage = None
            replayed_lineages = set()
            before_sizes = store_sizes(private / 'data')
            turn_sizes = before_sizes
            before_tables = store_tables(private / 'data')
            before_files = store_files(private / 'data')
            latencies = []
            last_by_agent = {}
            previous_cache = {}
            mid_continuity = MidContinuity()
            previous_managed = {}
            pending_summary = {}
            previous_lane_view = {}
            served_replays = {}
            known_messages = None
            for turn, (body_path, meta_path) in enumerate(requests, 1):
                if stop_event.is_set():
                    break
                raw = body_path.read_bytes()
                meta = json.loads(meta_path.read_bytes())
                headers = safe_headers(meta)
                source_root = parse_spans(raw)
                assert isinstance(source_root.children, dict)
                source_signed = signed_blocks(source_root)
                for kind, blocks in source_signed.items():
                    report['input_signed_blocks'][kind] += len(blocks)
                for tool in source_root.children.get('tools', Span('', 0, 0, [], [])).children:
                    if tool.value.get('name') == 'mcp__subc__magic-context_ctx_reduce':
                        schema = tool.children['input_schema']
                        report['reduce_schemas'].setdefault(digest(schema.raw()), {
                            'bytes': len(schema.raw()), 'top_keys': sorted(schema.value),
                            'drop_keys': sorted(schema.value.get('properties', {}).get('drop', {})), 'count': 0})['count'] += 1
                agent = headers.get('x-claude-code-agent-id')
                report['agent_requests'] += bool(agent)
                report['input_bytes'] += len(raw)
                report['max_input_bytes'] = max(report['max_input_bytes'], len(raw))
                obj = json.loads(raw)
                report['max_messages'] = max(report['max_messages'], len(obj['messages']))
                corpus_hash.update(hashlib.sha256(raw).digest())
                corpus_hash.update(hashlib.sha256(meta_path.read_bytes()).digest())
                _, _, baseline_ms = http_post(baseline_upstream, meta['path'], raw, headers)
                count = len(session_records(server, sid))
                decisions_before = {row['exchange_id'] for row in decision_rows(private / 'state')
                                    if row['session_id'] == sid}
                loopback_trace = {}
                status_code, response, gateway_ms = http_post(bound, meta['path'], raw, headers, loopback_trace)
                added = gateway_ms - baseline_ms
                latencies.append(added)
                all_latencies.append(added)
                live = json.loads(subprocess.check_output(
                    [str(args.control), 'status', str(connection), str(private / 'project')], timeout=150))
                new_decisions = [row for row in decision_rows(private / 'state')
                                 if row['session_id'] == sid and row['exchange_id'] not in decisions_before]
                managed = any(row['outcome'] == 'rewritten' for row in new_decisions)
                observed = active_lineage(private / 'data', new_decisions)
                lineage, current = observed['lineage'], observed['current']
                if lineage is not None:
                    replayed_lineages.add(lineage)
                if not agent:
                    status_lineage = lineage
                view = (current or {}).get('lane', {}).get('applied')
                lineage_hash = digest(lineage.encode())[:16] if lineage else None
                view_key = (view or {}).get('view_id'), (view or {}).get('version')
                turn_report = {'turn': turn, 'input_bytes': len(raw), 'input_sha256': digest(raw),
                                'input_messages': len(obj['messages']),
                                'status': status_code, 'added_header_ms': round(added, 3),
                               'baseline_header_ms': round(baseline_ms, 3),
                                'lineage_sha256': lineage_hash, 'lineage_selection': observed['status'],
                                'view_version': view_key[1],
                                 'view_sha256': (view or {}).get('sha256'), 'managed_rewrite': managed,
                                 'applied_range_from': (view or {}).get('range_from'),
                                 'applied_range_to': (view or {}).get('range_to'),
                                 'applied_bytes': (view or {}).get('byte_length')}
                turn_report['plan_wall_ms'] = [row['wall_ms'] for row in new_decisions]
                turn_report['step_timing'] = [decision_timing(row) for row in new_decisions]
                turn_report['decision_outcomes'] = [row['outcome'] for row in new_decisions]
                after_turn_sizes = store_sizes(private / 'data')
                turn_report['store_growth_bytes'] = {k: v - turn_sizes[k]
                    for k, v in after_turn_sizes.items()}
                turn_report['store_growth_scope'] = 'shared_store_between_session_turns'
                turn_sizes = after_turn_sizes
                turn_report['host_load_average'] = os.getloadavg()
                turn_report['gateway_header_ms'] = round(gateway_ms, 3)
                provider = provider_context(private / 'data', lineage)
                turn_report['provider_context'] = provider
                turn_report['answered_step_status'] = provider_evidence(current)
                old = previous_managed.get(agent)
                prior_view = previous_lane_view.get(agent)
                observed_view = view_measurement(view)
                effect = view_change(prior_view[1] if prior_view else None, observed_view,
                                     bool(prior_view and prior_view[0] == lineage))
                if effect:
                    report['view_changes'].append({'turn': turn, 'kind': effect,
                                                    'before': prior_view[1] if prior_view else None,
                                                    'after': observed_view, 'managed_forward': managed})
                if observed_view:
                    previous_lane_view[agent] = (lineage, observed_view)
                transition = None
                sources_ordered = [row['source_sha256'] for row in observed['sources']]
                if old and old['lineage'] != lineage and lineage is not None:
                    retained = retained_count(old['sources'], sources_ordered)
                    transition = {'turn': turn, 'previous_turn': old['turn'],
                                  'previous_lineage_sha256': digest(old['lineage'].encode())[:16],
                                  'lineage_sha256': lineage_hash, 'retained_source_prefix': retained,
                                  'kind': 'retained_prefix_switch' if retained else 'nothing_retained_fork',
                                  'cause': 'post_native_summary_history' if agent in pending_summary else 'captured_history_divergence',
                                  'status': status_code, 'managed_forward': managed,
                                  'provider_session_changed': (old['provider'].get('session_sha256') != provider.get('session_sha256'))
                                      if provider.get('session_sha256') else None,
                                  'provider_status': provider}
                    report['managed_lineage_transitions'].append(transition)
                if agent in pending_summary and (managed or transition):
                    report['post_summary_transitions'].append({
                        'refusal_turn': pending_summary.pop(agent), 'next_lane_turn': turn,
                        'transition': transition or {'kind': 'lineage_unchanged', 'provider_status': provider}})
                label = None
                if not 200 <= status_code < 300:
                    label = refusal_label(response)
                    report['refusals'].append({'turn': turn, 'status': status_code, 'code': safe_code(response),
                                               'gateway_label': label})
                    if label == 'managed_summary_requires_compaction_hook':
                        report['expected_summary_refusals'] += 1
                        report['refusals'][-1].update({'expected': True, **refusal_fingerprint(label)})
                        pending_summary[agent] = turn
                    # Refusal bodies can include session/path details. Keep them only
                    # in the disposable 0700 directory; export HTTP status, safe_code()
                    # and the allowlisted gateway label, never raw exception bodies.
                    (private / ('refusal-%s-%04d.json' % (report['session_sha256'][:16], turn))).write_bytes(response)
                else:
                    report['served'] += 1
                    report['managed_rewrites' if managed else 'pass_through'] += 1
                records = session_records(server, sid)[count:]
                assert len(records) <= 1, 'gateway retried or sent duplicate upstream bodies'
                assert bool(records) == (200 <= status_code < 300), 'missing forwarded session correlation'
                wire = stripped_messages(args.control, records[0][0].read_bytes()) if records else []
                turn_report.update(served_replays.setdefault(
                    served_replay_key(agent, provider), ServedReplay()).observe(
                    observed.get('served_records', []), wire))
                if records:
                    forwarded_path, sent_headers, upstream_trace = records[0]
                    turn_report['loopback_timing_ms'] = {
                        'client_start_to_upstream_received': round((upstream_trace['received'] - loopback_trace['started']) * 1000, 3),
                        'upstream_body_read': round((upstream_trace['body_read'] - upstream_trace['received']) * 1000, 3),
                        'upstream_body_read_to_headers_sent': round((upstream_trace['headers_sent'] - upstream_trace['body_read']) * 1000, 3)}
                    forwarded = forwarded_path.read_bytes()
                    if not managed:
                        turn_report['pass_through_byte_identical'] = forwarded == raw
                        report['nonmanaged_byte_identical' if forwarded == raw else 'nonmanaged_changed'] += 1
                    turn_report['forwarded_bytes'] = len(forwarded)
                    turn_report['forwarded_sha256'] = digest(forwarded)
                    validated_paths.append(forwarded_path)
                    rendered = parse_spans(forwarded)
                    assert isinstance(rendered.children, dict)
                    turn_report['forwarded_receipts'] = receipt_counts(rendered.value)
                    turn_report['dropped_placeholders'] = len(re.findall(rb'\[dropped (?:\xc2\xa7|\\u00a7)[0-9]+(?:\xc2\xa7|\\u00a7)\]', forwarded))
                    for kind, amount in turn_report['forwarded_receipts'].items():
                        report['forwarded_receipts'][kind] += amount
                    wire_signed = signed_blocks(rendered)
                    fidelity = signed_fidelity(source_signed, wire_signed)
                    turn_report['signed_fidelity'] = fidelity
                    for kind, counts in fidelity.items():
                        for name, count in counts.items():
                            report['signed_fidelity'][kind][name] += count
                    for kind, source_blocks in source_signed.items():
                        report['signed_blocks'][kind] += len(wire_signed[kind])
                        # MC compaction can replace earlier messages, removing signed
                        # blocks there. Surviving blocks must remain byte-identical and
                        # in source order; unchanged views also forbid unexplained loss.
                        remaining = iter(source_blocks)
                        for block in wire_signed[kind]:
                            if not any(original == block for original in remaining):
                                report['signed_mismatches'].append({'turn': turn, 'kind': kind})
                                break
                        if not (view or {}).get('range_to', 0) and source_blocks != wire_signed[kind]:
                            report['signed_mismatches'].append({'turn': turn, 'kind': kind, 'reason': 'loss_without_coverage'})
                        elif view_key == previous_view and len(source_blocks) != len(wire_signed[kind]):
                            report['signed_mismatches'].append({'turn': turn, 'kind': kind, 'reason': 'unexplained_loss'})
                    count_markers = marker_count(rendered.value)
                    report['markers_max'] = max(report['markers_max'], count_markers)
                    turn_report['markers'] = count_markers
                    if managed:
                        if lineage is not None:
                            previous_managed[agent] = {'turn': turn, 'lineage': lineage, 'sources': sources_ordered,
                                                       'provider': provider}
                        ordered = cache_ordered_body(rendered)
                        previous = previous_cache.get(agent)
                        if previous:
                            previous_turn, previous_body, previous_shared = previous[:3]
                            shared = first_difference(previous_body, ordered)
                            sample = {'turn': turn, 'previous_turn': previous_turn,
                                      'shared_bytes': shared, 'previous_bytes': len(previous_body),
                                      'current_bytes': len(ordered), 'shared_sha256': digest(ordered[:shared]),
                                      'shrinks': previous_shared is not None and shared < previous_shared}
                            report['cache_prefix_samples'].append(sample)
                            if sample['shrinks']:
                                old_parts = previous[3]
                                parts = rendered.children
                                changed = [name for name in ('tools', 'system')
                                           if old_parts.get(name) != (parts[name].raw() if name in parts else None)]
                                cause = shrink_reason(transition, changed, effect)
                                report['cache_prefix_shrinks'].append({**sample, 'reason': cause})
                        else:
                            shared = None
                        previous_cache[agent] = (turn, ordered, shared, {
                            name: rendered.children[name].raw() if name in rendered.children else None
                            for name in ('tools', 'system')})
                    if not agent:
                        prefix = m0_prefix(rendered) if view else None
                        if prefix is None:
                            report['prefix_missing'] += 1
                        elif previous_prefix is not None:
                            report['prefix_pairs'] += 1
                            if prefix != previous_prefix:
                                report['prefix_changes'].append({'turn': turn,
                                    'starts_at_byte': first_difference(previous_prefix, prefix),
                                    'previous_turn': previous_main,
                                    'reason': 'view_or_epoch_change' if view_key != previous_view or lineage != previous_lineage else 'unexplained'})
                        previous_prefix, previous_view = prefix, view_key
                        previous_main, previous_lineage = turn, lineage
                if agent:
                    report['agent_lineages'].setdefault(digest(agent.encode())[:16], []).append(lineage_hash)
                else:
                    if report['turns'] and lineage_hash != report['turns'][-1]['lineage_sha256']:
                        report['lineage_changes'].append({'turn': turn, 'lineage_sha256': lineage_hash})
                    messages = obj['messages']
                    if known_messages and len(messages) <= len(known_messages):
                        shared = 0
                        for a, b in zip(messages, known_messages):
                            if a != b:
                                break
                            shared += 1
                        if shared == len(messages) or (len(messages) == len(known_messages) and shared + 1 == len(messages)):
                            report['side_candidates'].append({'turn': turn, 'lineage_sha256': lineage_hash})
                    if known_messages is None or len(messages) > len(known_messages):
                        known_messages = messages
                continuity = mid_continuity.observe(observed, agent)
                report['source_mid_comparisons'] += continuity['comparisons']
                report['source_mid_comparisons_by_kind'].update(continuity['comparisons_by_kind'])
                report['source_mid_mismatches_by_cause'].update(row['cause'] for row in continuity['mismatches'])
                for field, rows in (('source_mid_mismatches', continuity['mismatches']),
                                    ('source_mid_fork_resets', continuity['fork_resets']),
                                    ('source_mid_coverage_gaps', continuity['coverage_gaps'])):
                    report[field].extend({'turn': turn, 'lineage_sha256': lineage_hash, **row} for row in rows)
                turn_report['source_mid_comparisons_by_kind'] = dict(continuity['comparisons_by_kind'])
                turn_report['source_mid_mismatches_by_cause'] = dict(collections.Counter(
                    row['cause'] for row in continuity['mismatches']))
                report['turns'].append(turn_report)
                last_by_agent[agent] = (raw, headers)
                reason = normal_stop_refusal(live, label, status_code, args.replay_feature)
                if reason:
                    if new_decisions and new_decisions[-1].get('reason'):
                        reason = new_decisions[-1]['reason']
                    fingerprint = refusal_fingerprint(reason)
                    report['refusals'][-1].update(fingerprint)
                    report['stop_refusal'] = {'session_sha256': report['session_sha256'],
                                              'turn': turn, 'status': status_code, **fingerprint,
                                              'step_timing': turn_report['step_timing']}
                    stopped_at_attach = attachment_refusal(live, label) is not None
                    if stopped_at_attach:
                        report['attach_refusal'] = report['stop_refusal']
                    stopped_at_refusal = True
                    stop_event.set()
                    print('stopping refusal', reason, 'decision timing', turn_report['step_timing'], flush=True)
                    break
            for agent, (raw, headers) in ([] if stop_event.is_set() else last_by_agent.items()):
                cut = {'protocol_version': 2, 'session_id': sid, 'agent_id': agent,
                       'trigger': 'manual', 'messages': cut_transcript(raw)}
                status_code, response, elapsed = http_post(bound, '/thalamus/v1/compaction-cut',
                                                         json.dumps(cut).encode(), {'content-type': 'application/json'})
                answer = json.loads(response)
                decline = answer.get('decline')
                report['hook_cuts'].append({'agent_sha256': digest(agent.encode())[:16] if agent else None,
                                           'status': status_code, 'replacement': 'replacement' in answer,
                                           'elapsed_ms': round(elapsed, 3),
                                           'decline': decline if isinstance(decline, str) and re.fullmatch('[A-Za-z0-9_ .:/-]{1,160}', decline) else bool(decline)})
            report['corpus_sha256'] = corpus_hash.hexdigest()
            report['planned_requests'], report['requests'] = len(requests), len(report['turns'])
            report['latency_p50_ms'], report['latency_p99_ms'] = percentile(latencies, .5), percentile(latencies, .99)
            after_sizes = store_sizes(private / 'data')
            report['store_growth_bytes'] = {k: after_sizes[k] - before_sizes[k] for k in after_sizes}
            after_tables = store_tables(private / 'data')
            report['store_table_growth'] = table_growth(before_tables, after_tables, len(report['turns']))
            after_files = store_files(private / 'data')
            report['store_file_growth'] = {module: {name: size - before_files[module][name]
                                                   for name, size in files.items()}
                                           for module, files in after_files.items()}
            report['store_growth_scope'] = 'overlapping_shared_store_window_not_session_attributable' if args.concurrent else 'isolated_session_window_includes_end_hook_cuts'
            report['latency_breakdown'] = timing_breakdown([
                {'step_timing': timing} for turn in report['turns'] for timing in turn['step_timing']])
            report['stopped_at_refusal'], report['stopped_at_attach'] = stopped_at_refusal, stopped_at_attach
            report['pending_summary_transitions'] = len(pending_summary)
            report['agent_lineages'] = {k: sorted(set(v), key=str) for k, v in report['agent_lineages'].items()}
            report['active_lineage_sha256'] = digest(status_lineage.encode()) if status_lineage else None
            pending, provider_sessions = {}, {}
            if status_lineage:
                report['admission_tags'] = read_admission_tags(
                    [status_lineage],
                    lambda lineage_id: read_mc_session_status(args.control, connection, private / 'project', lineage_id),
                    pending, provider_sessions)
            else:
                key = report['session_sha256'][:16]
                report['admission_tags'] = {key: {'error': 'lineage_unknown'}}
                pending[key] = {'error': 'lineage_unknown'}
            report['cc_pending'] = pending
            report['provider_sessions'] = provider_sessions
            print('session', report['session_sha256'][:16], 'served', report['served'], '/', len(requests), flush=True)
            report['_replayed_lineage_ids'] = sorted(replayed_lineages)
            return report

        summary['sessions'] = run_sessions(corpus, run_session, args.concurrent)
        for session_report in summary['sessions']:
            try:
                failure_report = hook_failure_report(
                    private / 'data', session_report.pop('_replayed_lineage_ids', []))
            except Exception:
                failure_report = {
                    'hook_failures_by_lineage': {},
                    'hook_failures_by_kind': {kind: {} for kind in HOOK_KINDS},
                    'hook_failures_total': 0,
                }
            session_report.update(failure_report)
        lineage_counts = {}
        for session_report in summary['sessions']:
            for lineage_hash, lineage_report in session_report['hook_failures_by_lineage'].items():
                counts = lineage_counts.setdefault(
                    lineage_hash, {kind: collections.Counter() for kind in HOOK_KINDS})
                for kind in HOOK_KINDS:
                    counts[kind].update(lineage_report['hook_failures_by_kind'][kind])
        summary['hook_failures_by_lineage'] = {
            lineage_hash: {
                'hook_failures_by_kind': {kind: dict(counts[kind]) for kind in HOOK_KINDS},
                'hook_failures_total': sum(sum(counts[kind].values()) for kind in HOOK_KINDS),
            }
            for lineage_hash, counts in lineage_counts.items()
        }
        summary['hook_failures_by_kind'] = {
            kind: dict(sum((counts[kind] for counts in lineage_counts.values()), collections.Counter()))
            for kind in HOOK_KINDS
        }
        summary['hook_failures_total'] = sum(
            sum(counts[kind].values()) for counts in lineage_counts.values() for kind in HOOK_KINDS)
        summary['admission_tags'] = {key: value for session in summary['sessions']
                                     for key, value in session['admission_tags'].items()}
        summary['admission_tag_counts_by_reason'] = admission_tag_reason_counts(summary['admission_tags'])
        summary['cc_pending'] = {key: value for session in summary['sessions']
                                 for key, value in session['cc_pending'].items()}
        summary['admission_tagging_conversations'] = [
            {'native_session_sha256': session['session_sha256'],
             'lineage_sha256': session['active_lineage_sha256'],
             'provider_session_sha256': next(iter(session['provider_sessions'].values()), None)}
            for session in summary['sessions']]
        summary['admission_tagging_hook_coverage'] = {}
        for session in summary['sessions']:
            coverage = eligible_hook_coverage(tagging_turns(session))
            key = (session['active_lineage_sha256'] or session['session_sha256'])[:16]
            summary['admission_tagging_hook_coverage'][key] = (
                'observed' if coverage is True else 'not_observed' if coverage is False else 'unknown')
        stopped_at_refusal = any(s['stopped_at_refusal'] for s in summary['sessions'])
        stopped_at_attach = any(s['stopped_at_attach'] for s in summary['sessions'])
        for report in summary['sessions']:
            for name in ('stop_refusal', 'attach_refusal'):
                if name in report:
                    summary[name] = report[name]
        validation = subprocess.run([str(args.control), 'validate'],
                                    input=''.join(str(p) + '\n' for p in validated_paths).encode(),
                                    stdout=subprocess.PIPE, check=True)
        results = [json.loads(row) for row in validation.stdout.splitlines()]
        summary['outbound_validation'] = {'checked': len(results), 'passed': sum(r['valid'] for r in results),
                                           'failed': [i for i, r in enumerate(results) if not r['valid']]}
        summary['overall'] = {'requests': sum(len(s['turns']) for s in summary['sessions']),
                              'planned_requests': sum(len(requests) for _, requests in corpus),
                              'planned_session_sha256': [digest(sid.encode()) for sid, _ in corpus],
                               'stopped_at_attach': stopped_at_attach,
                               'stopped_at_refusal': stopped_at_refusal,
                               'served': sum(s['served'] for s in summary['sessions']),
                               'managed_rewrites': sum(s['managed_rewrites'] for s in summary['sessions']),
                                'pass_through': sum(s['pass_through'] for s in summary['sessions']),
                                'nonmanaged_byte_identical': sum(s['nonmanaged_byte_identical'] for s in summary['sessions']),
                                'nonmanaged_changed': sum(s['nonmanaged_changed'] for s in summary['sessions']),
                                'expected_summary_refusals': sum(s['expected_summary_refusals'] for s in summary['sessions']),
                               'cache_prefix_pairs': sum(len(s['cache_prefix_samples']) for s in summary['sessions']),
                               'cache_prefix_shrinks': sum(len(s['cache_prefix_shrinks']) for s in summary['sessions']),
                               'forwarded_receipts': {k: sum(s['forwarded_receipts'][k] for s in summary['sessions'])
                                                      for k in ('bootstrap', 'channel2')},
                               'signed_fidelity': {k: {name: sum(s['signed_fidelity'][k][name] for s in summary['sessions'])
                                                       for name in ('forwarded', 'matches', 'mismatches')}
                                                   for k in ('thinking', 'redacted_thinking')},
                              'latency_p50_ms': percentile(all_latencies, .5),
                              'latency_p99_ms': percentile(all_latencies, .99),
                              'store_growth_bytes': {k: v - initial_sizes[k] for k, v in store_sizes(private / 'data').items()}}
        # Export counts of fixed diagnostic strings, not log text: daemon logs
        # can include session identities, local paths and raw provider error text.
        tokens = collections.Counter()
        for path in private.rglob('*.log'):
            text = path.read_text(errors='replace')
            for token in ('missing or unsupported frozen bundle', 'REPLAY ONLY', 'setup_missing',
                           'invalid_params', 'raw_view', 'profile_generation', 'provider_generation',
                          'principal', 'subscription', 'unfrozen_insertion'):
                tokens[token] += text.count(token)
        summary['diagnostic_token_counts'] = dict(tokens)
        if args.profile and not args.no_latency:
            summary['phase_profile'] = phase_profiles(private)
        live = json.loads(subprocess.check_output([str(args.control), 'status', str(connection), str(private / 'project')], timeout=150))
        summary['gateway_status'] = {key: live[key] for key in ('transform', 'guidance_smoke', 'ctx_reduce', 'compaction_seen')}
        for field in ('last_raw_only_fence_reason', 'last_unavailable_reason'):
            reason = summary['gateway_status']['transform'].get(field)
            if reason:
                summary['gateway_status']['transform'][field] = refusal_fingerprint(reason)
        summary['mid_latency'] = live.get('mid_latency')
        summary['guidance_probe'] = json.loads(subprocess.check_output(
            [str(args.control), 'guidance', str(connection), str(private / 'state'), selected[0]], timeout=90))
        decisions = collections.Counter()
        summary['decision_rows'] = []
        for path in (private / 'state/decisions').glob('*.jsonl'):
            for line in path.read_text().splitlines():
                row = json.loads(line)
                reason = row.get('reason') or ''
                summary['decision_rows'].append({'fields': field_fingerprints(line.encode()),
                                                  'outcome': row.get('outcome', 'unknown'),
                                                  'exchange_id': row.get('exchange_id'),
                                                  'wall_ms': row.get('wall_ms'),
                                                  'step_timing': decision_timing(row),
                                                 **refusal_fingerprint(reason)})
                if reason == 'setup: raw_view: raw_view':
                    decisions['raw_only_fence: setup: raw_view: raw_view'] += 1
                elif reason == 'attach: claude_code: claude_code':
                    decisions['raw_only_fence: attach: claude_code: claude_code'] += 1
                elif 'guidance unavailable for the advertised ctx_reduce surface' in reason:
                    decisions['guidance unavailable for the advertised ctx_reduce surface'] += 1
                elif 'context_db_missing' in reason:
                    decisions['context_db_missing'] += 1
                else:
                    decisions[row.get('outcome', 'unknown')] += 1
        summary['decision_labels'] = dict(decisions)
        schema_paths = [body for _, requests in corpus for body, _ in requests]
        classified = subprocess.run([str(args.control), 'validate'], input=''.join(str(p) + '\n' for p in schema_paths).encode(),
                                    stdout=subprocess.PIPE, check=True)
        summary['input_reduce_surfaces'] = dict(collections.Counter(json.loads(row)['reduce_surface']
                                               for row in classified.stdout.splitlines()))
        summary['store_table_counts'] = {}
        for path in (private / 'data').rglob('*.db'):
            conn = sqlite3.connect('file:%s?mode=ro' % path, uri=True)
            summary['store_table_counts'][str(path.relative_to(private / 'data'))] = conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE type='table'").fetchone()[0]
            conn.close()
        final_tables = store_tables(private / 'data')
        final_files = store_files(private / 'data')
        summary['store_tables'] = {'before': initial_tables, 'after': final_tables,
                                  'growth': table_growth(initial_tables, final_tables, summary['overall']['requests'])}
        summary['store_files'] = {'before': initial_files, 'after': final_files,
                                 'growth': {module: {name: size - initial_files[module][name]
                                                    for name, size in files.items()}
                                            for module, files in final_files.items()}}
        summary['latency_breakdown'] = timing_breakdown(summary['decision_rows'])
        turns = [turn for session in summary['sessions'] for turn in session['turns']]
        summary['served_replay'] = {
            'tagged_parts': sum(len(turn['tagged_parts']) for turn in turns),
            'replays': sum(len(turn['replays']) for turn in turns),
            'served_messages_changed': sum(turn['served_messages_changed'] for turn in turns),
            'served_wire_mismatches': sum(turn['served_wire_mismatches'] for turn in turns),
            'coverage': 'committed_MIDs_compared_across_turns_and_exact_transport_free_wire_matches'}
        summary['gateway_local_targets'] = latency_targets(turns, percentile)
        summary['host_load_average_end'] = os.getloadavg()
        if not args.no_latency:
            costs = subprocess.run([str(args.control), 'costs'], stdout=subprocess.PIPE,
                                   check=True, timeout=30)
            summary['component_costs'] = json.loads(costs.stdout)
        failures = expect_tagging_failures(
            summary['admission_tags'], summary['sessions'], summary['served_replay']['tagged_parts'],
            args.expect_tagging)
        summary = write_report(summary, args.output, args.no_latency)
        assert_stable_served(turns)
        if failures:
            raise ValueError('expected admission tagging was not observed: ' + '; '.join(failures))
        print('outbound validated', len(results), 'overall', summary['overall'], flush=True)
    finally:
        stop_private_processes(processes)
        if server:
            server.shutdown()
            server.server_close()
        if baseline_server:
            baseline_server.shutdown()
            baseline_server.server_close()
        shutil.rmtree(private)
        print('private corpus, forwarded bodies, stores and logs deleted', flush=True)


class ReplayArgumentParser(argparse.ArgumentParser):
    def parse_args(self, args=None, namespace=None):
        parsed = super().parse_args(args, namespace)
        if parsed.expect_tagging and not parsed.no_latency:
            self.error('--expect-tagging requires --no-latency; replay-harness is test-only')
        return parsed


def build_parser():
    parser = ReplayArgumentParser(description=__doc__)
    parser.add_argument('--repo', type=Path, default=Path(__file__).resolve().parents[2])
    parser.add_argument('--captures', type=Path, default=Path.home() / '.local/share/cortexkit/thalamus/aiproxy-dump')
    parser.add_argument('--daemon', type=Path, required=True)
    parser.add_argument('--bus', type=Path, help='ck-bus binary for the private broker only')
    parser.add_argument('--bus-launcher', type=Path, help='release replay-bus helper from this probe workspace')
    parser.add_argument('--mc', type=Path, required=True)
    store = parser.add_mutually_exclusive_group(required=True)
    store.add_argument('--mc-source', type=Path, help='Read-only pinned MC source for offline doctor store init')
    store.add_argument('--mc-store', type=Path, help='Read-only pre-provisioned context.db fixture to copy into the private run')
    parser.add_argument('--gateway', type=Path, required=True)
    parser.add_argument('--control', type=Path, required=True)
    parser.add_argument('--build-receipt', type=Path, help='Executable-bound Cargo release receipt from build_receipt.py')
    parser.add_argument('--no-latency', action='store_true',
                        help='Functional replay only; omit latency, phase and component-cost results')
    parser.add_argument('--sessions', type=int, choices=range(5, 11), default=8)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--output', type=Path, help='Write the replay report here')
    mode.add_argument('--discover-describe', '--discover-bundle', dest='discover_bundle', type=Path, metavar='OUT',
                      help='Write async role.describe bytes and exit')
    parser.add_argument('--replay-feature', action='store_true')
    parser.add_argument('--expect-tagging', action='store_true',
                        help='Fail after writing the report unless admission tagging is enabled and observed')
    parser.add_argument('--concurrent', action='store_true', help='Parallel sessions; turns within each session remain sequential')
    parser.add_argument('--profile', action='store_true', help='Opt-in numeric gateway phase timers')
    parser.add_argument('--bundle', type=Path, help='Deprecated historical input; async replay does not configure a bundle')
    return parser


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.discover_bundle:
        discover_bundle(args)
    else:
        replay(args)


if __name__ == '__main__':
    main()
