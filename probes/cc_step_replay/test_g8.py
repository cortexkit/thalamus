import hashlib
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch

from g8 import (Violation, build_fixture, check_invariants, normalize, observe,
                read_store, write_fixture)


def raw(text):
    return json.dumps({'role': 'user', 'content': text}, ensure_ascii=False, separators=(',', ':'))


def hook(sequence, mid, number, ordinal, **extra):
    params = {'session': 'provider-real', 'harness': 'native', 'lineage_id': 'lineage-real',
              'subject_mid': mid, 'subject_ordinal': ordinal, 'hook': 'pre_user',
              'raw_message': raw(mid), 'message': json.loads(raw(mid)), 'blocks': [mid]}
    params.update(extra)
    answer = {'answer': 'ops', 'ops': [{'op': 'prepend', 'block': 0, 'text': '§%d§ ' % number}]}
    return {'sequence': sequence, 'method': 'transform.hook', 'params': params, 'answer_bytes': list(json.dumps(answer).encode()),
            'provider_session': params['session'], 'lineage_id': params['lineage_id'],
            'request_id': 'request-' + mid, 'recorded_at_unix_ms': sequence * 100}


def record(row, unavailable=None):
    ops = json.loads(bytes(row['answer_bytes']))['ops']
    return {'fence': {'request_id': row['request_id'], 'parts': ['user']},
            'answer': {'outcome': {'Unavailable': {'reason': unavailable}} if unavailable else
                       {'Applied': [{'part': 'user', 'operations': list(json.dumps(ops).encode()), 'tags': []}]}},
            'served': {'bytes': raw(ops[0]['text'] + row['params']['subject_mid'])} if not unavailable else None}


def passing():
    first = hook(1, 'm1', 1, 0)
    retry = hook(2, 'm1', 1, 0)
    second = hook(3, 'm2', 2, 1)
    refused = hook(4, 'm3', 3, 2)
    last = hook(5, 'm4', 4, 3, unserved_subjects=[{'subject_mid': 'm3', 'hook': 'pre_user'}])
    rows = [first, retry, second, refused, last]
    records = {('lineage-real', row['params']['subject_mid']): record(row) for row in rows}
    records[('lineage-real', 'm3')] = record(refused, 'applicator_refused:not_fresh')
    store = {'records': records}
    events = []
    for sequence, mid, number, state, watermark in [(1, 'm1', 1, 'unclean', None),
            (2, 'm1', 1, 'clean', 0), (3, 'm2', 2, 'clean', 1),
            (4, 'm3', None, 'clean', 2), (5, 'm4', 4, 'clean', 3)]:
        body = raw(('§%d§ ' % number if number else '') + mid)
        events.append({'provider_session': 'provider-real', 'lineage_id': 'lineage-real',
                       'through_sequence': sequence, 'messages': [body], 'subjects': {mid: body},
                       'served_through_ordinal': watermark,
                       'completion': {'request_id': 'send-%d' % sequence, 'state': state,
                                      'carried_through': max(0, sequence - 2)}})
    return rows, store, events


class ForcedRetryFixtureTests(unittest.TestCase):
    def test_lost_attempt_stays_in_calls_and_committing_resend_supplies_hook(self):
        rows, store, events = passing()
        rows[0]['error_code'] = 'replay_hook_crash'
        # The gateway never sent this attempt upstream; the tee retained the
        # discarded provider bytes to check that the resend reuses its tag number.
        events = events[1:]
        fixture = build_fixture(rows, store, events)
        self.assertEqual(fixture['calls'][0]['expected_error'], 'replay_hook_crash')
        self.assertNotIn('expected_answer_bytes', fixture['calls'][0])
        self.assertEqual(fixture['calls'][0]['params'], fixture['calls'][1]['params'])
        self.assertEqual([h['sequence'] for h in fixture['hooks']], [2, 3, 4, 5])
        self.assertEqual(fixture['hooks'][0]['expected']['answer_bytes'], rows[1]['answer_bytes'])

    def test_lost_attempt_still_checks_retry_number_and_splice(self):
        rows, store, events = passing()
        rows[0]['error_code'] = 'replay_hook_crash'
        rows[1] = hook(2, 'm1', 9, 0)
        with self.assertRaisesRegex(Violation, r'invariant \(c\)'):
            build_fixture(rows, store, events[1:])


class InvariantTests(unittest.TestCase):
    def test_passing_allocations_retry_burn_and_refused_then_clean(self):
        rows, store, events = passing()
        fixture = build_fixture(rows, store, events)
        self.assertEqual(len(fixture['hooks']), 5)
        first = fixture['hooks'][0]
        self.assertEqual(first['params']['session'], 'cc')
        self.assertEqual(first['params']['lineage_id'], 'L')
        self.assertEqual(first['params']['harness'], 'claude-code')
        self.assertEqual(first['params']['raw_message'], rows[0]['params']['raw_message'])
        self.assertEqual(first['expected']['served'], raw('§1§ m1'))
        self.assertEqual(first['expected']['answer_bytes'], rows[0]['answer_bytes'])
        self.assertEqual(fixture['hooks'][3]['expected']['unavailable'], 'applicator_refused:not_fresh')
        self.assertEqual(fixture['hooks'][3]['expected']['served'], raw('m3'))

    def test_a_new_offer_must_exceed_every_previously_served_number(self):
        rows, store, events = passing()
        rows[2] = hook(3, 'm2', 0, 1)
        with self.assertRaisesRegex(Violation, r'invariant \(a\)'):
            check_invariants(rows, store, events)

    def test_b_distinct_subjects_cannot_share_a_number(self):
        rows, store, events = passing()
        rows[2] = hook(3, 'm2', 1, 1)
        with self.assertRaisesRegex(Violation, r'invariant \(b\)'):
            check_invariants(rows, store, events)

    def test_c_exact_unserved_retry_reuses_number_and_operations(self):
        rows, store, events = passing()
        rows[1] = hook(2, 'm1', 2, 0)
        with self.assertRaisesRegex(Violation, r'invariant \(c\)'):
            check_invariants(rows, store, events)

    def test_c_retry_must_reuse_actual_spliced_bytes(self):
        rows, store, events = passing()
        events[1]['subjects']['m1'] = raw('§1§ changed')
        with self.assertRaisesRegex(Violation, r'invariant \(c\)'):
            check_invariants(rows, store, events)

    def test_d_burned_subject_cannot_reappear_tagged(self):
        rows, store, events = passing()
        events[-1]['messages'].append(raw('§3§ burned'))
        with self.assertRaisesRegex(Violation, r'invariant \(d\)'):
            check_invariants(rows, store, events)

    def test_burn_report_can_include_a_subject_whose_hook_was_never_called(self):
        rows, store, events = passing()
        rows[-1]['params']['unserved_subjects'].append({'subject_mid': 'uncalled', 'hook': 'post_tool',
                                                     'subject_part': 'tool-uncalled'})
        fixture = build_fixture(rows, store, events)
        self.assertEqual([row['sequence'] for row in fixture['hooks']], [1, 2, 3, 4, 5])
        self.assertEqual(fixture['hooks'][-1], {
            'sequence': 5,
            'params': {
                'session': 'cc', 'harness': 'claude-code', 'lineage_id': 'L',
                'subject_mid': 'm4', 'subject_ordinal': 3, 'hook': 'pre_user',
                'raw_message': '{"role":"user","content":"m4"}',
                'message': {'role': 'user', 'content': 'm4'}, 'blocks': ['m4'],
                'unserved_subjects': [
                    {'subject_mid': 'm3', 'hook': 'pre_user'},
                    {'subject_mid': 'uncalled', 'hook': 'post_tool', 'subject_part': 'tool-uncalled'},
                ],
            },
            'expected': {
                'answer_bytes': list(b'{"answer": "ops", "ops": [{"op": "prepend", "block": 0, "text": "\\u00a74\\u00a7 "}]}'),
                'applied': [{'op': 'prepend', 'block': 0, 'text': '§4§ '}],
                'served': '{"role":"user","content":"§4§ m4"}',
            },
        })

    def test_e_next_clean_completion_must_promote_after_refusal(self):
        rows, store, events = passing()
        events[1]['served_through_ordinal'] = None
        with self.assertRaisesRegex(Violation, r'invariant \(e\)'):
            check_invariants(rows, store, events)

    def test_e_crashed_send_keeps_its_frozen_allocation(self):
        rows, store, events = passing()
        store['records'][('lineage-real', 'm1')]['answer'] = None
        events[0]['completion']['state'] = 'opened'
        with self.assertRaisesRegex(Violation, r'invariant \(e\)'):
            check_invariants(rows, store, events)

    def test_e_refused_send_cannot_change_its_committed_number(self):
        rows, store, events = passing()
        store['records'][('lineage-real', 'm1')] = record(hook(1, 'm1', 9, 0))
        with self.assertRaisesRegex(Violation, r'invariant \(e\)'):
            check_invariants(rows, store, events)

    def test_missing_forwarded_bytes_names_hook(self):
        rows, store, events = passing()
        events[3]['subjects'].clear()
        with self.assertRaisesRegex(Violation, 'missing forwarded message bytes for hook: request-m3/user'):
            build_fixture(rows, store, events)

    def test_hook_error_without_frozen_answer_uses_tee_code(self):
        rows, store, events = passing()
        row = rows[0]
        row['answer_bytes'] = None
        row['error_code'] = 'provider_busy'
        store['records'][('lineage-real', 'm1')]['answer'] = None
        # A later retry's saved message may supply bytes, but must not replace this error code.
        from g8 import expected_for
        expected = expected_for(row, store, events)
        self.assertEqual(expected['hook_error'], 'provider_busy')

    def test_normalization_reaches_descent_but_not_user_payload(self):
        params = {'lineage_id': 'child', 'session': 'session', 'harness': 'other',
                  'descends_from': {'lineage_id': 'parent'},
                  'message': {'session': 'do-not-touch'}, 'raw_message': 'session child'}
        result = normalize(params, {})
        self.assertEqual(result['lineage_id'], 'L')
        self.assertEqual(result['descends_from']['lineage_id'], 'L2')
        self.assertEqual(result['message'], params['message'])
        self.assertEqual(result['raw_message'], params['raw_message'])
        self.assertEqual(params['session'], 'session')

    def test_sequences_must_be_strictly_monotonic(self):
        rows, store, events = passing()
        rows[1]['sequence'] = 1
        with self.assertRaisesRegex(Violation, 'strictly monotonic'):
            build_fixture(rows, store, events)


class CallTests(unittest.TestCase):
    def test_all_methods_retries_errors_and_reports_in_tee_order(self):
        rows, store, events = passing()
        reports = {'served_through_ordinal': 12, 'unserved_subjects': [
            {'subject_mid': 'not-offered', 'hook': 'post_tool', 'subject_part': 'tool-1'}]}
        prefix = []
        for method in ('role.describe', 'transform.declare', 'compaction.setup',
                       'compaction.step', 'compaction.step'):
            prefix.append({'sequence': len(prefix) + 1, 'method': method,
                           'params': {'session': 'provider-real', 'harness': 'native',
                                      'lineage_id': 'lineage-real',
                                      'descends_from': {'lineage_id': 'parent'}, **reports},
                           'answer_bytes': list(b' {"answer":"ready"}\n')})
        for row in rows:
            row['sequence'] += len(prefix)
            row['params']['descends_from'] = {'lineage_id': 'parent'}
            row['params']['served_through_ordinal'] = 12
        for event in events:
            event['through_sequence'] += len(prefix)
        suffix = [
            {'sequence': 11, 'method': 'session.status', 'params': {'v': 1, 'session_id': 'provider-real'},
             'answer_bytes': list(b' {"status":"ok"}\n')},
            {'sequence': 12, 'method': 'compaction.view.read', 'params': {'lineage_id': 'third'},
             'answer_bytes': None, 'error_code': 'view_missing'}]
        fixture = build_fixture(prefix + rows + suffix, store, events)
        calls = fixture['calls']
        self.assertEqual([c['sequence'] for c in calls], list(range(1, 13)))
        self.assertEqual([c['method'] for c in calls],
                         [r['method'] for r in prefix + rows + suffix])
        for call, row in zip(calls, prefix + rows + suffix):
            if row.get('error_code'):
                self.assertEqual(call['expected_error'], row['error_code'])
                self.assertNotIn('expected_answer_bytes', call)
            else:
                self.assertEqual(call['expected_answer_bytes'], row['answer_bytes'])
                self.assertNotIn('expected_error', call)
        self.assertEqual(calls[3]['params'], calls[4]['params'])
        self.assertEqual(calls[3]['expected_answer_bytes'], calls[4]['expected_answer_bytes'])
        self.assertEqual(calls[3]['params']['unserved_subjects'], reports['unserved_subjects'])
        self.assertEqual(calls[3]['params']['served_through_ordinal'], 12)
        self.assertEqual(calls[9]['params']['unserved_subjects'], rows[-1]['params']['unserved_subjects'])
        self.assertEqual(calls[9]['params']['served_through_ordinal'], 12)
        for call in calls[:10]:
            self.assertEqual(call['params']['session'], 'cc')
            self.assertEqual(call['params']['harness'], 'claude-code')
            self.assertEqual(call['params']['lineage_id'], 'L')
            self.assertEqual(call['params']['descends_from']['lineage_id'], 'L2')
        self.assertEqual(calls[10]['params'], {'v': 1, 'session_id': 'cc'})
        self.assertEqual(calls[11]['params']['lineage_id'], 'L3')
        self.assertEqual([h['sequence'] for h in fixture['hooks']], list(range(6, 11)))
        for hook_entry, call in zip(fixture['hooks'], calls[5:10]):
            self.assertEqual(hook_entry['params'], call['params'])

    def test_cross_reference_rejects_missing_wrong_method_or_params(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / 'fixture.json'
            output.write_text('keep me')
            for broken in ('missing', 'method', 'params'):
                with self.subTest(broken=broken):
                    fixture = build_fixture(*passing())
                    if broken == 'missing':
                        fixture['calls'].pop(0)
                    elif broken == 'method':
                        fixture['calls'][0]['method'] = 'compaction.step'
                    else:
                        fixture['calls'][0]['params']['session'] = 'wrong'
                    with self.assertRaisesRegex(Violation, 'hook/call cross-reference mismatch'):
                        write_fixture(output, fixture)
                    self.assertEqual(output.read_text(), 'keep me')


class PrivacyTests(unittest.TestCase):
    @patch('g8.pwd.getpwuid')
    def test_live_output_rejects_private_email_in_answers(self, getpwuid):
        getpwuid.return_value.pw_name = 'alice'
        fixture = build_fixture(*passing())
        fixture['calls'][0]['expected_answer_bytes'] = list(b'{"text":"other@elsewhere.org"}')
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / 'fixture.json'
            output.write_text('keep me')
            with self.assertRaisesRegex(Violation, 'privacy check: email'):
                write_fixture(output, fixture, private_root='/private/tmp/g8-live-run')
            self.assertEqual(output.read_text(), 'keep me')

    @patch('g8.pwd.getpwuid')
    def test_live_output_preserves_public_payload_and_answer_bytes(self, getpwuid):
        getpwuid.return_value.pw_name = 'alice'
        private = '/private/tmp/g8-live-random'
        text = ('<system-reminder>\n# userEmail\nuser@example.com\n</system-reminder> '
                    + private + '/project /tmp/g8-live-random/tool user user-extra malice '
                    'support@anthropic.com user@example.com')
        fixture = build_fixture(*passing())
        fixture['hooks'][0]['params']['raw_message'] = text
        fixture['calls'][0]['params']['raw_message'] = text
        fixture['hooks'][0]['expected']['served'] = text
        answer = (' {"text":' + json.dumps(text) + '}\n').encode()
        fixture['hooks'][0]['expected']['answer_bytes'] = list(answer)
        fixture['calls'][0]['expected_answer_bytes'] = list(answer)
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / 'fixture.json'
            write_fixture(output, fixture, private_root=private)
            result = json.loads(output.read_text())
        self.assertEqual(result['hooks'][0]['params']['raw_message'], text)
        self.assertEqual(result['calls'][0]['params']['raw_message'], text)
        self.assertEqual(result['hooks'][0]['expected']['served'], text)
        self.assertEqual(bytes(result['calls'][0]['expected_answer_bytes']), answer)
        self.assertEqual(bytes(result['hooks'][0]['expected']['answer_bytes']), answer)
        self.assertEqual(fixture['hooks'][0]['expected']['served'], text)

    @patch('g8.pwd.getpwuid')
    def test_live_output_refuses_residual_home_path_without_replacing_output(self, getpwuid):
        getpwuid.return_value.pw_name = 'alice'
        fixture = build_fixture(*passing())
        fixture['hooks'][0]['expected']['served'] = '/Users/someone-else/private.txt'
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / 'fixture.json'
            output.write_text('keep me')
            with self.assertRaisesRegex(Violation, 'privacy check: home_path'):
                write_fixture(output, fixture, private_root='/var/folders/run')
            self.assertEqual(output.read_text(), 'keep me')

    @patch('g8.pwd.getpwuid')
    def test_synthetic_output_has_the_same_final_privacy_checks(self, getpwuid):
        getpwuid.return_value.pw_name = 'alice'
        for text, category in [('/Users/other/home', 'home_path'),
                               ('/private/var/folders/other', 'private_temp_path'),
                               ('hello alice!', 'username'), ('other@elsewhere.org', 'email')]:
            for encoded in (False, True):
                for live in (False, True):
                    with self.subTest(category=category, encoded=encoded, live=live), tempfile.TemporaryDirectory() as root:
                        fixture = build_fixture(*passing())
                        if encoded:
                            fixture['calls'][0]['expected_answer_bytes'] = list(json.dumps({'text': text}).encode())
                        else:
                            fixture['hooks'][0]['expected']['served'] = text
                        output = Path(root) / 'fixture.json'
                        with self.assertRaisesRegex(Violation, 'privacy check: ' + category):
                            write_fixture(output, fixture, private_root='/private/tmp/g8-live-run' if live else None)
                        self.assertFalse(output.exists())


class PayloadTests(unittest.TestCase):
    def fixture(self):
        payload = '[ {"text":"café\\n\\\"quoted\\\"", "n":1.00} ]'
        metadata = {'byte_length': len(payload.encode()), 'sha256': hashlib.sha256(payload.encode()).hexdigest()}
        view = {'view_id': 'raw', 'version': 1, **metadata,
                'payload': {'kind': 'inline', 'bytes': payload}, 'retained_tail': [],
                'cut_replacement_ref': {'view_id': 'head', 'version': 1, **metadata}}
        fixture = build_fixture(*passing())
        fixture['calls'].append({'sequence': 99, 'method': 'compaction.step', 'params': {},
                                'expected_answer_bytes': list(json.dumps({'compaction': {'raw_view': view}}).encode())})
        return fixture

    def test_payload_metadata_preserves_utf8_and_exact_json_spelling(self):
        fixture = self.fixture()
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / 'fixture.json'
            write_fixture(output, fixture)
            self.assertEqual(json.loads(output.read_text()), fixture)

    def test_payload_invariant_rejects_tampered_bytes_and_metadata(self):
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / 'fixture.json'
            output.write_text('keep me')
            for broken in ('payload', 'sha256', 'byte_length', 'head_sha256', 'head_byte_length'):
                with self.subTest(broken=broken):
                    fixture = self.fixture()
                    answer = json.loads(bytes(fixture['calls'][-1]['expected_answer_bytes']))
                    view = answer['compaction']['raw_view']
                    if broken == 'payload':
                        view['payload']['bytes'] += ' '
                        field = 'raw_view.byte_length'
                    elif broken.startswith('head_'):
                        key = broken.removeprefix('head_')
                        view['cut_replacement_ref'][key] = 0 if key == 'byte_length' else '0' * 64
                        field = 'raw_view.cut_replacement_ref.' + key
                    else:
                        view[broken] = 0 if broken == 'byte_length' else '0' * 64
                        field = 'raw_view.' + broken
                    fixture['calls'][-1]['expected_answer_bytes'] = list(json.dumps(answer).encode())
                    with self.assertRaisesRegex(Violation, 'sequence 99: .*' + field.replace('.', r'\.')):
                        write_fixture(output, fixture)
                    self.assertEqual(output.read_text(), 'keep me')

    def test_hook_answer_payload_and_recorded_view_references_are_checked(self):
        fixture = self.fixture()
        head = {'view_id': 'different-head', 'version': 1, 'bytes': 'head', 'byte_length': 4,
                'sha256': hashlib.sha256(b'head').hexdigest()}
        answer = json.loads(bytes(fixture['calls'][-1]['expected_answer_bytes']))
        view = answer['compaction']['raw_view']
        view['retained_tail'] = [{'endpoint': {'message_id': 'kept', 'part_index': 0}}]
        view['cut_replacement_ref'] = {k: v for k, v in head.items() if k != 'bytes'}
        fixture['calls'][-1]['expected_answer_bytes'] = list(json.dumps(answer).encode())
        fixture['calls'].append({'sequence': 100, 'method': 'compaction.view.read', 'params': {},
                                'expected_answer_bytes': list(json.dumps(head).encode())})
        with tempfile.TemporaryDirectory() as root:
            output = Path(root) / 'fixture.json'
            write_fixture(output, fixture)
            view['cut_replacement_ref']['byte_length'] = 10
            fixture['calls'][-2]['expected_answer_bytes'] = list(json.dumps(answer).encode())
            with self.assertRaisesRegex(Violation, 'sequence 99: .*cut_replacement_ref.byte_length'):
                write_fixture(output, fixture)
            fixture = self.fixture()
            fixture['hooks'][0]['expected']['answer_bytes'] = list(b'{"payload":{"kind":"inline","bytes":"x"},"byte_length":2}')
            with self.assertRaisesRegex(Violation, 'sequence 1: hooks.answer_bytes.byte_length'):
                write_fixture(output, fixture)


class StoreTests(unittest.TestCase):
    def make_store(self, path):
        rows, store, events = passing()
        conn = sqlite3.connect(path)
        conn.executescript('''
        CREATE TABLE cc_step_record(lineage_id TEXT, source_mid TEXT, record_json TEXT);
        CREATE TABLE cc_step_source(lineage_id TEXT, ordinal INTEGER, mid TEXT, ingest BLOB);
        CREATE TABLE cc_step_provider_context(lineage_id TEXT, context_json TEXT);
        CREATE TABLE cc_step_completion(lineage_id TEXT, dispatch_seq INTEGER);
        CREATE TABLE cc_step_service(lineage_id TEXT, served_through_ordinal INTEGER);
        ''')
        for (lid, mid), record_value in store['records'].items():
            conn.execute('INSERT INTO cc_step_record VALUES(?,?,?)', (lid, mid, json.dumps(record_value)))
        conn.commit()
        conn.close()
        return rows, events

    def test_real_sqlite_input_is_read_only_and_output_is_private(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            db = root / 'gateway.db'
            rows, events = self.make_store(db)
            before = db.read_bytes()
            loaded = read_store(db)
            fixture = build_fixture(rows, loaded, events)
            output = root / 'fixture.json'
            write_fixture(output, fixture)
            self.assertEqual(db.read_bytes(), before)
            self.assertEqual(output.stat().st_mode & 0o777, 0o600)
            self.assertEqual(json.loads(output.read_text()), fixture)

    def test_cli_violation_does_not_replace_existing_fixture(self):
        with tempfile.TemporaryDirectory() as root:
            root = Path(root)
            rows, events = self.make_store(root / 'gateway.db')
            rows[2] = hook(3, 'm2', 0, 1)
            for filename, items in [('tee.jsonl', rows), ('events.jsonl', events)]:
                (root / filename).write_text(''.join(json.dumps(item) + '\n' for item in items))
            output = root / 'out.json'
            output.write_text('keep me')
            result = subprocess.run([sys.executable, str(Path(__file__).with_name('g8.py')),
                '--tee', str(root / 'tee.jsonl'), '--store', str(root / 'gateway.db'),
                '--observations', str(root / 'events.jsonl'), '--output', str(output)], capture_output=True)
            self.assertEqual(result.returncode, 1)
            self.assertIn(b'invariant (a)', result.stderr)
            self.assertEqual(output.read_text(), 'keep me')


class ObservationTests(unittest.TestCase):
    def test_observation_joins_real_store_rows_and_keeps_control_stripped_bytes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / 'data/cortexkit/thalamus/store.db'
            db.parent.mkdir(parents=True)
            conn = sqlite3.connect(db)
            conn.executescript('''
            CREATE TABLE cc_step_record(lineage_id TEXT, source_mid TEXT, record_json TEXT);
            CREATE TABLE cc_step_source(lineage_id TEXT, ordinal INTEGER, mid TEXT, ingest BLOB);
            CREATE TABLE cc_step_provider_context(lineage_id TEXT, context_json TEXT);
            CREATE TABLE cc_step_completion(lineage_id TEXT, request_id TEXT, dispatch_seq INTEGER,
                carried_through INTEGER, state TEXT);
            CREATE TABLE cc_step_service(lineage_id TEXT, served_through_ordinal INTEGER);
            ''')
            row = hook(1, 'm1', 1, 0)
            row['recorded_at_unix_ms'] = 1000
            frozen = record(row)
            # Escaping and whitespace here must survive the collector unchanged.
            served = '{ "role":"user", "content":"\\u00a71\\u00a7 m1" }'
            frozen['served']['bytes'] = served
            conn.execute('INSERT INTO cc_step_record VALUES(?,?,?)', ('lineage-real', 'm1', json.dumps(frozen)))
            conn.execute('INSERT INTO cc_step_source VALUES(?,?,?,?)', ('lineage-real', 0, 'm1', raw('m1').encode()))
            conn.execute('INSERT INTO cc_step_provider_context VALUES(?,?)', ('lineage-real', '{"session":"provider-real"}'))
            conn.execute('INSERT INTO cc_step_completion VALUES(?,?,?,?,?)', ('lineage-real', 'send1', 1, 0, 'clean'))
            conn.execute('INSERT INTO cc_step_service VALUES(?,?)', ('lineage-real', 0))
            conn.commit()
            conn.close()
            (root / 'hooks.jsonl').write_text(json.dumps(row) + '\n')
            captures = root / 'gateway-captures'
            captures.mkdir()
            (captures / '01-req-meta.json').write_text('{"received_at_ms":900}')
            (captures / '01-resp-meta.json').write_text('{"status":200}')
            forwarded = b'{"messages":[{"role":"user","content":"cached","cache_control":{"type":"ephemeral"}}]}'
            (captures / '01-fwd-body').write_bytes(forwarded)
            seen = set()
            with patch('g8.stripped_messages', return_value=[served.encode()]) as strip:
                events = observe(root, Path('/control'), seen)
                strip.assert_called_once_with(Path('/control'), forwarded)
                self.assertEqual(observe(root, Path('/control'), seen), [])
            self.assertEqual(events[0]['subjects'], {'m1': served})
            self.assertEqual(events[0]['through_sequence'], 1)
            self.assertEqual(build_fixture([row], read_store(db), events)['hooks'][0]['expected']['served'], served)
            # Next admission prunes the preceding completion; its observation stays usable.
            second = hook(2, 'm2', 2, 1)
            second_record = record(second)
            second_served = second_record['served']['bytes']
            conn = sqlite3.connect(db)
            conn.execute('DELETE FROM cc_step_completion')
            conn.execute('INSERT INTO cc_step_completion VALUES(?,?,?,?,?)', ('lineage-real', 'send2', 2, 1, 'clean'))
            conn.execute('INSERT INTO cc_step_source VALUES(?,?,?,?)', ('lineage-real', 1, 'm2', raw('m2').encode()))
            conn.execute('INSERT INTO cc_step_record VALUES(?,?,?)', ('lineage-real', 'm2', json.dumps(second_record)))
            conn.execute('UPDATE cc_step_service SET served_through_ordinal=1')
            conn.commit()
            conn.close()
            with (root / 'hooks.jsonl').open('a') as tee:
                tee.write(json.dumps(second) + '\n')
            (captures / '02-req-meta.json').write_text('{"received_at_ms":2000}')
            (captures / '02-resp-meta.json').write_text('{"status":200}')
            (captures / '02-fwd-body').write_bytes(forwarded)
            with patch('g8.stripped_messages', return_value=[served.encode(), second_served.encode()]):
                next_events = observe(root, Path('/control'), seen)
            self.assertEqual(len(next_events), 1)
            self.assertEqual(next_events[0]['completion']['request_id'], 'send2')
            self.assertEqual(len(build_fixture([row, second], read_store(db), events + next_events)['hooks']), 2)


class SyntheticDriverTests(unittest.TestCase):
    def test_capture_corpus_has_fork_retry_and_refusal_shapes(self):
        from replay import load_inventory
        corpus = Path(__file__).parent / 'g8/synthetic'
        inventory = load_inventory(corpus)
        self.assertEqual(len(inventory), 1)
        requests = next(iter(inventory.values()))
        self.assertEqual(len(requests), 8)
        bodies = [json.loads(r['body'].read_bytes()) for r in requests]
        self.assertEqual(bodies[4], bodies[5])
        self.assertEqual(bodies[6], bodies[7])
        self.assertEqual(bodies[3]['messages'][:3], bodies[4]['messages'][:3])
        self.assertNotEqual(bodies[3]['messages'][3], bodies[4]['messages'][3])
        self.assertEqual(json.loads(requests[6]['meta'].read_bytes())['replay_upstream_status'], 503)
        self.assertEqual(len(bodies[0]['messages'][0]['content']), 2)
        self.assertIn('<system-reminder>', bodies[0]['messages'][0]['content'][1]['text'])
        self.assertTrue(bodies[1]['messages'][1]['content'][0]['signature'])
        self.assertEqual(bodies[1]['messages'][2]['content'][0]['type'], 'tool_result')

    def test_fake_upstream_refuses_only_the_selected_request_then_completes(self):
        import threading
        from replay import ReplayServer, FakeUpstream, http_post
        with tempfile.TemporaryDirectory() as directory:
            server = ReplayServer(('127.0.0.1', 0), FakeUpstream)
            server.private, server.mode = Path(directory), 'gateway'
            server.records, server.records_lock = [], threading.Lock()
            server.response_statuses = {0: 529}
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            try:
                address = '%s:%d' % server.server_address
                status, body, _ = http_post(address, '/v1/messages', b'{}', {'content-type': 'application/json'})
                self.assertEqual(status, 529)
                self.assertEqual(json.loads(body)['error']['type'], 'overloaded_error')
                status, body, _ = http_post(address, '/v1/messages', b'{}', {'content-type': 'application/json'})
                self.assertEqual(status, 200)
                self.assertIn(b'message_stop', body)
                self.assertEqual(len(server.records), 2)
            finally:
                server.shutdown()
                server.server_close()
                thread.join()

    def test_live_observation_relay_keeps_body_bytes_and_observes_before_returning(self):
        import threading
        from g8 import ObservationRelay
        from replay import ReplayServer, FakeUpstream, http_post
        with tempfile.TemporaryDirectory() as directory:
            server = ReplayServer(('127.0.0.1', 0), FakeUpstream)
            server.private, server.mode = Path(directory), 'gateway'
            server.records, server.records_lock = [], threading.Lock()
            thread = threading.Thread(target=server.serve_forever, daemon=True)
            thread.start()
            relay = None
            try:
                with patch('g8.observe', return_value=[{'observed': True}]) as observation:
                    relay = ObservationRelay(Path(directory), Path('/control'), '%s:%d' % server.server_address)
                    body = b'{ "messages": [], "opaque": "\\u0041" }'
                    status, payload, _ = http_post(relay.bound, '/v1/messages', body, {'x-test': 'kept'})
                    self.assertEqual(status, 200)
                    self.assertIn(b'message_stop', payload)
                    observation.assert_called_once()
                    self.assertEqual(relay.events, [{'observed': True}])
                    self.assertEqual(relay.errors, [])
                    self.assertEqual(server.records[0][0].read_bytes(), body)
                    self.assertIn(('x-test', 'kept'), server.records[0][1])
            finally:
                if relay:
                    relay.close()
                server.shutdown()
                server.server_close()
                thread.join()


if __name__ == '__main__':
    unittest.main()
