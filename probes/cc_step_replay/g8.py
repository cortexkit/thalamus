#!/usr/bin/env python3
"""Build Magic Context replay fixtures from recorded MC RPCs and gateway commits.

The tee supplies exact provider requests/answers; SQLite records and captured
forwarded messages supply the operations and bytes actually used by the gateway.
"""

import argparse
from collections import defaultdict
import copy
import hashlib
import http.client
import http.server
import json
import os
from pathlib import Path
import pwd
import re
import sqlite3
import sys
import tempfile
import threading
import time

from replay import stripped_messages

TAG = re.compile(r'§(0|[1-9][0-9]*)§ ')
# Do not consume the `n` in a JSON-escaped newline immediately before an email.
EMAIL = re.compile(r"(?<!\\)[A-Za-z0-9.!#$%&'*+/=?^_`{|}~-]+@[A-Za-z0-9](?:[A-Za-z0-9.-]*[A-Za-z0-9])?")


class Violation(ValueError):
    pass


def require(condition, message):
    if not condition:
        raise Violation(message)


def json_lines(path):
    return [json.loads(line) for line in Path(path).read_text().splitlines() if line.strip()]


def read_store(path):
    """One consistent read transaction; never acquire the gateway's writer lease."""
    conn = sqlite3.connect(Path(path).resolve().as_uri() + '?mode=ro', uri=True)
    conn.row_factory = sqlite3.Row
    try:
        conn.execute('PRAGMA query_only=ON')
        conn.execute('BEGIN')
        records = {(r['lineage_id'], r['source_mid']): json.loads(r['record_json'])
                   for r in conn.execute('SELECT * FROM cc_step_record')}
        sources = [dict(r) for r in conn.execute('SELECT lineage_id,ordinal,mid,ingest FROM cc_step_source')]
        contexts = {r['lineage_id']: json.loads(r['context_json'])
                    for r in conn.execute('SELECT * FROM cc_step_provider_context')}
        completions = [dict(r) for r in conn.execute('SELECT * FROM cc_step_completion ORDER BY dispatch_seq')]
        services = {r['lineage_id']: r['served_through_ordinal']
                    for r in conn.execute('SELECT * FROM cc_step_service')}
        return {'records': records, 'sources': sources, 'contexts': contexts,
                'completions': completions, 'services': services}
    finally:
        conn.close()


def subject(params):
    return (params['subject_mid'], params['hook'], params.get('subject_part'))


def part(params):
    return params.get('subject_part') or {'pre_user': 'user', 'post_assistant': 'assistant'}[params['hook']]


def decode_answer(row):
    raw = row.get('answer_bytes')
    return json.loads(bytes(raw)) if raw is not None else None


def allocated(answer):
    return {int(match.group(1)) for op in (answer or {}).get('ops', [])
            for match in TAG.finditer(op.get('text', ''))}


def body_numbers(messages):
    # Decode JSON escapes, but never serialize message bytes used in expectations.
    def strings(value):
        if isinstance(value, str):
            yield value
        elif isinstance(value, list):
            for item in value:
                yield from strings(item)
        elif isinstance(value, dict):
            for item in value.values():
                yield from strings(item)
    return {int(m.group(1)) for raw in messages for text in strings(json.loads(raw))
            for m in TAG.finditer(text)}


def normalize(params, lineages):
    """Normalize protocol identities, not user text, raw JSON, or tool arguments."""
    result = copy.deepcopy(params)
    if params.get('lineage_id') is not None and params['lineage_id'] not in lineages:
        lineages[params['lineage_id']] = 'L' if not lineages else 'L%d' % (len(lineages) + 1)
    def visit(value):
        if isinstance(value, dict):
            for key, item in value.items():
                if key in ('session', 'session_id'):
                    value[key] = 'cc'
                elif key == 'harness':
                    value[key] = 'claude-code'
                elif key == 'lineage_id' and item is not None:
                    if item not in lineages:
                        lineages[item] = 'L' if not lineages else 'L%d' % (len(lineages) + 1)
                    value[key] = lineages[item]
                elif key not in ('message', 'raw_message', 'blocks', 'params'):
                    visit(item)
        elif isinstance(value, list):
            for item in value:
                visit(item)
    visit(result)
    return result


def expected_for(row, store, events):
    params = row['params']
    name = row['request_id'] + '/' + part(params)
    record = store['records'].get((row['lineage_id'], params['subject_mid']))
    if record is not None:
        require(record['fence']['request_id'] == row['request_id'], 'hook fence does not match frozen record: ' + name)
    answer = decode_answer(row)
    expected = {'answer_bytes': row.get('answer_bytes')}
    code = row.get('error_code') or (answer or {}).get('error', {}).get('code')
    outcome = (record or {}).get('answer') or {}
    outcome = outcome.get('outcome')
    if code:
        expected['hook_error'] = code
    elif outcome and 'Applied' in outcome:
        matches = [s for s in outcome['Applied'] if s['part'] == part(params)]
        require(len(matches) == 1, 'missing committed subject: ' + name)
        expected['applied'] = json.loads(bytes(matches[0]['operations']))
    elif outcome and 'Unavailable' in outcome:
        expected['unavailable'] = outcome['Unavailable']['reason']
    else:
        require(code, 'missing frozen outcome or hook error: ' + name)
    served = (record or {}).get('served')
    if served is not None:
        expected['served'] = served['bytes']
    else:
        candidates = [event['subjects'][params['subject_mid']] for event in events
                      if event['lineage_id'] == row['lineage_id']
                      and event['through_sequence'] >= row['sequence']
                      and params['subject_mid'] in event['subjects']]
        require(candidates, 'missing forwarded message bytes for hook: ' + name)
        expected['served'] = candidates[0]
    return expected


def check_invariants(rows, store, events):
    """Only completed sends prove service; a saved tagged message alone does not."""
    offers = {}
    owners = {}
    served = defaultdict(set)
    burned = defaultdict(set)
    burned_subjects = defaultdict(set)
    previous_bodies = {}
    failed = defaultdict(set)
    cursor = 0
    previous_sequence = 0
    previous_through = 0
    for row in rows:
        require(row['sequence'] > previous_sequence, 'tee sequence is not strictly monotonic')
        previous_sequence = row['sequence']
    rows = [row for row in rows if row.get('method', 'transform.hook') == 'transform.hook']
    for event in events:
        session = event['provider_session']
        through = event['through_sequence']
        require(through >= previous_through, 'forwarding evidence is not in hook order')
        previous_through = through
        while cursor < len(rows) and rows[cursor]['sequence'] <= through:
            row = rows[cursor]
            cursor += 1
            params = row['params']
            provider = row['provider_session']
            require(provider == params['session'], 'tee provider session mismatch')
            require(row['lineage_id'] == params['lineage_id'], 'tee lineage mismatch')
            key = (provider, subject(params))
            numbers = allocated(decode_answer(row))
            identity = (params['raw_message'], params.get('blocks'), params.get('subject_part'))
            old = offers.get(key)
            if old is not None and old['identity'] == identity:
                require(numbers == old['numbers'] and (decode_answer(row) or {}).get('ops', []) == old['ops'],
                        'invariant (c): exact unserved retry changed number or splice: ' + row['request_id'])
            else:
                for number in numbers:
                    require((provider, number) not in owners or owners[(provider, number)] == key,
                            'invariant (b): distinct subjects share number %d' % number)
                    require(not served[provider] or number > max(served[provider]),
                            'invariant (a): new offer %d is not above served numbers' % number)
                    owners[(provider, number)] = key
                offers[key] = {'numbers': numbers, 'identity': identity,
                               'ops': (decode_answer(row) or {}).get('ops', [])}
            if key in burned_subjects[provider]:
                burned[provider].update(numbers)
            for lost in params.get('unserved_subjects') or []:
                lost_key = (provider, subject(lost))
                burned_subjects[provider].add(lost_key)
                if lost_key in offers:
                    burned[provider].update(offers[lost_key]['numbers'])
        numbers = body_numbers(event['messages'])
        require(not (numbers & burned[session]),
                'invariant (d): burned number appears in a later forwarded body: %s' % sorted(numbers & burned[session]))
        for _, lost in burned_subjects[session]:
            if lost[0] in event['subjects']:
                require(not body_numbers([event['subjects'][lost[0]]]),
                        'invariant (d): burned subject appears tagged: ' + lost[0])
        lineage = event['lineage_id']
        for mid, raw in event['subjects'].items():
            key = (session, mid)
            if key in previous_bodies and (body_numbers([raw]) or body_numbers([previous_bodies[key]])):
                require(previous_bodies[key] == raw,
                        'invariant (c): retry changed spliced bytes for ' + mid)
            previous_bodies[key] = raw
        completion = event['completion']
        watermark = event['served_through_ordinal']
        if completion['state'] == 'clean':
            require(watermark is not None and watermark >= completion['carried_through'],
                    'invariant (e): clean completion did not promote its subjects: ' + completion['request_id'])
            served[session].update(numbers)
            failed[lineage].difference_update(event['subjects'])
        else:
            for mid, raw in event['subjects'].items():
                carried = body_numbers([raw])
                if any(provider == session and key[0] == mid and offer['numbers'] & carried
                       for (provider, key), offer in offers.items()):
                    failed[lineage].add(mid)
        # Failed sends must retain the tag numbers already saved for their subjects.
        for mid in failed[lineage]:
            record = store['records'].get((lineage, mid))
            if record is None or record.get('answer') is None:
                raise Violation('invariant (e): refused/crashed send lost its frozen number: ' + mid)
            for (provider, key), offer in offers.items():
                if provider != session or key[0] != mid or not offer['numbers']:
                    continue
                outcome = record['answer']['outcome']
                committed = [s for s in outcome.get('Applied', [])
                             if s['part'] == (key[2] or {'pre_user': 'user', 'post_assistant': 'assistant'}.get(key[1]))]
                require(len(committed) == 1 and allocated({'ops': json.loads(bytes(committed[0]['operations']))}) == offer['numbers'],
                        'invariant (e): refused/crashed send changed its frozen number: ' + mid)
    require(cursor == len(rows), 'missing forwarding/completion evidence after hook ' + rows[cursor]['request_id']
            if cursor < len(rows) else '')


def build_fixture(rows, store, events):
    # Keep failed attempts in calls and check_invariants so discarded allocations
    # are still checked for reuse. Only answered attempts supply hook expectations.
    hooks = [row for row in rows if row.get('method', 'transform.hook') == 'transform.hook'
             and not row.get('error_code')]
    require(hooks, 'no transform.hook calls recorded')
    require(events, 'no forwarded request evidence')
    check_invariants(rows, store, events)
    lineages = {}
    calls = []
    for row in rows:
        call = {'sequence': row['sequence'], 'method': row.get('method', 'transform.hook'),
                'params': normalize(row['params'], lineages)}
        if row.get('error_code'):
            call['expected_error'] = row['error_code']
        else:
            call['expected_answer_bytes'] = row['answer_bytes']
        calls.append(call)
    by_sequence = {call['sequence']: call for call in calls}
    fixture = {'calls': calls, 'hooks': [
        {'sequence': row['sequence'], 'params': copy.deepcopy(by_sequence[row['sequence']]['params']),
         'expected': expected_for(row, store, events)} for row in hooks]}
    check_cross_references(fixture)
    return fixture


def check_cross_references(fixture):
    calls = {call['sequence']: call for call in fixture['calls']}
    for hook in fixture['hooks']:
        call = calls.get(hook['sequence'])
        require(call is not None and call['method'] == 'transform.hook' and call['params'] == hook['params'],
                'hook/call cross-reference mismatch at sequence %s' % hook['sequence'])


def check_answer_payloads(fixture):
    """Validate metadata against UTF-8 payload bytes, never JSON reserialization."""
    objects = []

    def visit(value, sequence, path):
        if isinstance(value, dict):
            objects.append((sequence, path, value))
            for key, item in value.items():
                visit(item, sequence, path + '.' + key)
        elif isinstance(value, list):
            for index, item in enumerate(value):
                visit(item, sequence, path + '[%d]' % index)

    for group, key in (('calls', 'expected_answer_bytes'), ('hooks', 'answer_bytes')):
        for entry in fixture[group]:
            raw = (entry if group == 'calls' else entry['expected']).get(key)
            if raw is not None:
                try:
                    answer = json.loads(bytes(raw))
                except (json.JSONDecodeError, UnicodeDecodeError):
                    continue
                visit(answer, entry['sequence'], group + '.' + key)

    def payload_bytes(value):
        payload = value.get('payload', value.get('bytes'))
        if isinstance(payload, dict):
            payload = payload.get('bytes') if payload.get('kind') == 'inline' else None
        if isinstance(payload, str):
            return payload.encode('utf-8')
        if isinstance(payload, list) and all(type(n) is int and 0 <= n <= 255 for n in payload):
            return bytes(payload)
        return None

    views = {}
    for _, _, value in objects:
        payload = payload_bytes(value)
        if payload is not None and 'view_id' in value:
            views[(value['view_id'], value.get('version'))] = payload

    for sequence, path, value in objects:
        payload = payload_bytes(value)
        if payload is None and 'view_id' in value:
            payload = views.get((value['view_id'], value.get('version')))
        if payload is None:
            continue
        checks = [(path, value)]
        # With no retained tail, the hook replacement head is the entire raw view.
        # A nonempty tail has its own head bytes, checked through a recorded view read.
        if value.get('retained_tail') == [] and isinstance(value.get('cut_replacement_ref'), dict):
            checks.append((path + '.cut_replacement_ref', value['cut_replacement_ref']))
        for field_path, metadata in checks:
            for field, actual in (('byte_length', len(payload)), ('sha256', hashlib.sha256(payload).hexdigest())):
                if field in metadata:
                    require(metadata[field] == actual,
                            'answer payload mismatch at sequence %s: %s.%s' % (sequence, field_path, field))


def private_email(address):
    # The replacement address is public fixture data, not an account identifier.
    return address.lower() != 'user@example.com' and not address.lower().endswith('@anthropic.com')


def fixture_text(fixture, private_root=None):
    """Check privacy without changing recorded bytes, even for a live private root."""
    username = pwd.getpwuid(os.getuid()).pw_name
    user_pattern = re.compile(r'\b' + re.escape(username) + r'\b')

    def check(text):
        for category, present in (
                ('home_path', '/Users/' in text),
                ('private_temp_path', '/var/folders' in text),
                ('username', username != 'user' and user_pattern.search(text)),
                ('email', any(private_email(match.group()) for match in EMAIL.finditer(text)))):
            require(not present, 'fixture privacy check: ' + category)

    def visit(value, key=None):
        if key in ('answer_bytes', 'expected_answer_bytes') and isinstance(value, list):
            text = bytes(value).decode('utf-8', errors='surrogateescape')
            check(text)
            try:
                visit(json.loads(text))
            except json.JSONDecodeError:
                pass
        if isinstance(value, dict):
            for name, item in value.items():
                visit(item, name)
        elif isinstance(value, list):
            for item in value:
                visit(item)
        elif isinstance(value, str):
            check(value)

    visit(fixture)
    check_cross_references(fixture)
    check_answer_payloads(fixture)
    text = json.dumps(fixture, ensure_ascii=False, indent=2) + '\n'
    check(text)
    return text


def write_fixture(path, fixture, private_root=None):
    """Only replace an existing fixture after every check has passed."""
    check_cross_references(fixture)
    text = fixture_text(fixture, private_root)
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, temporary = tempfile.mkstemp(prefix='.' + path.name, dir=path.parent)
    try:
        with os.fdopen(fd, 'w') as out:
            out.write(text)
        os.replace(temporary, path)
    finally:
        if os.path.exists(temporary):
            os.unlink(temporary)


def observe(private, control, seen=None):
    """Read evidence before the driver deletes its temporary stores and captures.

    The gateway removes old completed-send rows when admitting the next request.
    Observe each send first, matching the end of the forwarded message array to
    exact stored source/served bytes in ordinal order, not decoded message text.
    """
    private = Path(private)
    seen = seen if seen is not None else set()
    store = read_store(private / 'data/cortexkit/thalamus/store.db')
    deadline = time.monotonic() + 5
    while any(c['state'] == 'opened' for c in store['completions']) and time.monotonic() < deadline:
        time.sleep(0.01)
        store = read_store(private / 'data/cortexkit/thalamus/store.db')
    rows = json_lines(private / 'hooks.jsonl')
    captures = []
    for meta_path in (private / 'gateway-captures').glob('*-req-meta.json'):
        stem = meta_path.name.removesuffix('-req-meta.json')
        base = meta_path.parent
        path = base / (stem + '-fwd-body')
        if not path.exists():
            path = base / (stem + '-fwd-body-rejected')
        if not path.exists() or not (base / (stem + '-resp-meta.json')).exists():
            continue
        meta = json.loads(meta_path.read_bytes())
        if 'messages' not in json.loads(path.read_bytes()):
            continue
        captures.append((meta['received_at_ms'], stem, path))
    captures.sort()
    captures = [capture for capture in captures if capture[1] not in seen]
    require(len(captures) <= 1, 'missing per-send observations: more than one new forwarded capture')
    results = []
    used = {entry for entry in seen if isinstance(entry, tuple) and entry[0] != 'hook_sequence'}
    previous_through = max((entry[1] for entry in seen if isinstance(entry, tuple)
                            and entry[0] == 'hook_sequence'), default=0)
    sources = defaultdict(list)
    for source in store['sources']:
        sources[source['lineage_id']].append(source)
    for _, stem, path in captures:
        messages = [raw.decode() for raw in stripped_messages(control, path.read_bytes())]
        hooks = [r for r in rows if r['sequence'] > previous_through
                 and r.get('method', 'transform.hook') == 'transform.hook']
        through = max((r['sequence'] for r in rows), default=0)
        hook_lineages = {r['lineage_id'] for r in hooks}
        require(len(hook_lineages) <= 1, 'overlapping hook lineages in capture ' + stem)
        candidates = []
        # Consider only the first unused completion in each lineage's dispatch order.
        oldest = {}
        for completion in store['completions']:
            lid = completion['lineage_id']
            key = (lid, completion['request_id'])
            if key not in used:
                oldest.setdefault(lid, completion)
        for lid, completion in oldest.items():
            if hook_lineages and lid not in hook_lineages:
                continue
            tail = sorted((s for s in sources[lid] if s['ordinal'] <= completion['carried_through']),
                          key=lambda s: s['ordinal'])
            mapped = {}
            for source, raw in zip(reversed(tail), reversed(messages)):
                record = store['records'].get((lid, source['mid'])) or {}
                frozen = record.get('served')
                known = frozen['bytes'] if frozen else bytes(source['ingest']).decode()
                if raw != known:
                    break
                mapped[source['mid']] = raw
            if mapped or (hook_lineages == {lid} and len(oldest) == 1):
                candidates.append((len(mapped), lid, completion, mapped))
        require(candidates, 'missing store/forwarded-byte correlation for capture ' + stem)
        best = max(c[0] for c in candidates)
        candidates = [c for c in candidates if c[0] == best]
        require(len(candidates) == 1, 'ambiguous store/forwarded-byte correlation for capture ' + stem)
        _, lid, completion, mapped = candidates[0]
        used.add((lid, completion['request_id']))
        seen.add((lid, completion['request_id']))
        seen.add(('hook_sequence', through))
        seen.add(stem)
        # Save the completion and service watermark before the next request removes history.
        results.append({'lineage_id': lid, 'provider_session': store['contexts'][lid]['session'],
                        'through_sequence': through, 'completion': completion,
                        'served_through_ordinal': store['services'][lid],
                        'messages': messages, 'subjects': mapped})
    return results


class ObservationRelay:
    """Buffer each live response until the gateway records its completion.

    Claude Code may start another tool request as soon as the response stream ends.
    Buffering leaves time to read the completed-send row before the gateway removes
    it at the next request. Request and response body bytes are passed intact.
    """

    def __init__(self, private, control, gateway):
        self.private, self.control, self.gateway = private, control, gateway
        self.events, self.seen, self.errors = [], set(), []
        self.lock = threading.Lock()
        owner = self

        class Handler(http.server.BaseHTTPRequestHandler):
            protocol_version = 'HTTP/1.1'

            def log_message(self, format, *args):
                pass

            def do_POST(self):
                with owner.lock:
                    upstream = http.client.HTTPConnection(owner.gateway, timeout=180)
                    try:
                        body = self.rfile.read(int(self.headers.get('content-length', '0')))
                        headers = {key: value for key, value in self.headers.items()
                                   if key.lower() not in ('host', 'content-length', 'connection', 'transfer-encoding')}
                        upstream.request('POST', self.path, body, headers)
                        response = upstream.getresponse()
                        payload = response.read()
                        if self.path.split('?')[0] == '/v1/messages':
                            try:
                                owner.events.extend(observe(owner.private, owner.control, owner.seen))
                            except Exception as exc:
                                owner.errors.append(exc)
                        self.send_response(response.status)
                        for key, value in response.getheaders():
                            if key.lower() not in ('content-length', 'connection', 'transfer-encoding'):
                                self.send_header(key, value)
                        self.send_header('content-length', str(len(payload)))
                        self.end_headers()
                        self.wfile.write(payload)
                    except Exception as exc:
                        owner.errors.append(exc)
                        self.send_error(502, 'private G8 observation relay failed')
                    finally:
                        upstream.close()

        self.server = http.server.ThreadingHTTPServer(('127.0.0.1', 0), Handler)
        self.thread = threading.Thread(target=self.server.serve_forever, daemon=True)
        self.thread.start()
        self.bound = '%s:%d' % self.server.server_address

    def close(self):
        self.server.shutdown()
        self.server.server_close()
        self.thread.join()


def finish_run(private, control, output, observations=None):
    private = Path(private)
    events = observations if observations is not None else observe(private, control)
    with os.fdopen(os.open(private / 'g8-observations.jsonl', os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), 'w') as out:
        for event in events:
            out.write(json.dumps(event) + '\n')
    rows = json_lines(private / 'hooks.jsonl')
    fixture = build_fixture(rows, read_store(private / 'data/cortexkit/thalamus/store.db'), events)
    require(any(allocated(decode_answer(row)) for row in rows
                if row.get('method', 'transform.hook') == 'transform.hook'), 'no admission-tag allocations observed')
    write_fixture(output, fixture)
    return len(fixture['hooks'])


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tee', type=Path, required=True)
    parser.add_argument('--store', type=Path, required=True, help='Gateway private SQLite step store (read-only)')
    parser.add_argument('--observations', type=Path, required=True,
                        help='Private client-side completion/forwarding observations JSONL from the driver')
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        fixture = build_fixture(json_lines(args.tee), read_store(args.store), json_lines(args.observations))
        write_fixture(args.output, fixture)
        print('G8: wrote %d checked hook exchanges' % len(fixture['hooks']))
        return 0
    except (Violation, ValueError, KeyError, sqlite3.Error, OSError) as exc:
        print('G8: ' + str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
