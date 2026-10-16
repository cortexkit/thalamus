"""Synthetic controls for the replay's raw-byte measurements; no corpus is needed."""
import unittest
import tempfile
import json
import sqlite3
import stat
import contextlib
import io
from pathlib import Path
from replay import parse_spans, signed_blocks, m0_prefix, first_difference, marker_count, select_sessions, stage_bundle, stage_store, attachment_refusal, refusal_fingerprint, cache_ordered_body, signed_fidelity, field_fingerprints, receipt_counts, normal_stop_refusal, refusal_label, store_tables, table_growth, provider_evidence, retained_count, provider_context, store_files
from replay import decision_timing, timing_breakdown, run_sessions, view_change, shrink_reason, session_records, ReplayServer, FakeUpstream, decision_rows, phase_profiles
from replay import active_lineage, MidContinuity, digest, hook_failure_report, served_replay_key
from replay import build_parser, write_discovered_bundle, read_admission_tags, admission_tag_reason_counts, expect_tagging_failures, write_report


class BundleDiscovery(unittest.TestCase):
    def test_discovery_arguments_select_bundle_output_without_replay_report(self):
        args = build_parser().parse_args([
            '--daemon', 'daemon', '--mc', 'mc', '--mc-store', 'store.db',
            '--gateway', 'gateway', '--control', 'control', '--discover-bundle', 'bundle.json'])
        self.assertEqual(args.discover_bundle, Path('bundle.json'))
        self.assertIsNone(args.output)

    def test_discovery_writes_advertised_raw_bytes_unchanged(self):
        describe = b'{"claude_code": {  "format" : 1, "label": "x"  }, "other": 2}'
        expected = b'{  "format" : 1, "label": "x"  }'
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'bundle.json'
            write_discovered_bundle(describe, output)
            self.assertEqual(output.read_bytes(), expected)
            self.assertEqual(stat.S_IMODE(output.stat().st_mode), 0o600)

    def test_missing_advertised_bundle_exits_without_writing_output(self):
        with tempfile.TemporaryDirectory() as directory:
            for name, describe in [('missing', b'{"other": true}'), ('null', b'{"claude_code": null}')]:
                output = Path(directory) / (name + '.json')
                with self.subTest(name=name):
                    with self.assertRaisesRegex(SystemExit, 'did not advertise a claude_code value') as raised:
                        write_discovered_bundle(describe, output)
                    self.assertNotEqual(raised.exception.code, 0)
                    self.assertFalse(output.exists())


class AdmissionTagging(unittest.TestCase):
    def setUp(self):
        self.session_id = 'synthetic-claude-session'
        self.session_hash = digest(self.session_id.encode())
        self.conversation_hash = self.session_hash[:16]

    def read_status(self, payload):
        calls = []

        def reader(session_id):
            calls.append(session_id)
            if not any(key in payload for key in ('code', 'error')):
                return {'provider_session': 'provider-session', 'mc': payload}
            return payload

        cc_pending = {}
        statuses = read_admission_tags([self.session_id], reader, cc_pending)
        return statuses, cc_pending, calls

    def session(self, tagged_parts=(), step_timing=None, session_id=None):
        session_id = session_id or self.session_id
        turn = {'tagged_parts': list(tagged_parts), 'step_timing': step_timing}
        return {'session_sha256': digest(session_id.encode()), 'turns': [turn]}

    def test_everything_enabled_with_tags_passes(self):
        statuses, cc_pending, calls = self.read_status({
            'admission_tags': {'enabled': True, 'reason': 'enabled'},
            'cc_pending': None,
        })
        session = self.session([{'part_sha256': 'part'}], [
            {'transform_hook_pre_user_count': 1, 'transform_hook_post_assistant_count': 0}])

        self.assertEqual(statuses, {self.conversation_hash: {'enabled': True, 'reason': 'enabled'}})
        self.assertEqual(cc_pending, {self.conversation_hash: None})
        self.assertEqual(calls, [self.session_id])
        self.assertEqual(expect_tagging_failures(statuses, [session], 1), [])

    def test_enabled_without_tagged_parts_fails(self):
        statuses, _, _ = self.read_status({'admission_tags': {'enabled': True, 'reason': 'enabled'}})
        session = self.session(step_timing=[None])

        failures = expect_tagging_failures(statuses, [session], 0)

        self.assertTrue(any('tagged_parts is 0' in failure for failure in failures), failures)
        self.assertTrue(any('eligibility could not be determined' in failure for failure in failures), failures)

    def test_enabled_conversation_without_tags_fails_when_hook_coverage_is_positive(self):
        other_session_id = 'other-claude-session'
        statuses = {
            self.conversation_hash: {'enabled': True, 'reason': 'enabled'},
            digest(other_session_id.encode())[:16]: {'enabled': True, 'reason': 'enabled'},
        }
        eligible_without_tags = self.session(step_timing=[{
            'transform_hook_pre_user_count': 0, 'transform_hook_post_assistant_count': 1,
        }])
        other = self.session([{'part_sha256': 'part'}], [
            {'transform_hook_pre_user_count': 0, 'transform_hook_post_assistant_count': 1}], other_session_id)

        failures = expect_tagging_failures(statuses, [eligible_without_tags, other], 1)

        self.assertTrue(any(self.conversation_hash in failure and 'no tagged parts' in failure
                            for failure in failures), failures)

    def test_plan_predates_auto_tag_reason_fails_and_is_named(self):
        statuses, _, _ = self.read_status({
            'admission_tags': {'enabled': False, 'reason': 'plan_predates_auto_tag'},
            'cc_pending': {'count': 2, 'reasons': {'waiting': 2}},
        })
        session = self.session([{'part_sha256': 'part'}])

        failures = expect_tagging_failures(statuses, [session], 1)

        self.assertTrue(any('plan_predates_auto_tag' in failure for failure in failures), failures)
        self.assertTrue(any(self.conversation_hash in failure for failure in failures), failures)

    def test_absent_field_is_recorded_and_ignored_without_flag(self):
        statuses, cc_pending, _ = self.read_status({'cc_pending': {'count': 0, 'reasons': {}}})

        self.assertEqual(statuses, {self.conversation_hash: 'absent'})
        self.assertEqual(cc_pending, {self.conversation_hash: {'count': 0, 'reasons': {}}})
        self.assertEqual(admission_tag_reason_counts(statuses), {'absent': 1})
        self.assertEqual(expect_tagging_failures(statuses, [], 1, expect=False), [])

    def test_absent_field_fails_with_expect_tagging(self):
        statuses, _, _ = self.read_status({'cc_pending': None})

        failures = expect_tagging_failures(statuses, [], 1)

        self.assertTrue(any(self.conversation_hash in failure and 'absent' in failure for failure in failures),
                        failures)

    def test_status_error_is_recorded_by_name_and_fails(self):
        statuses, cc_pending, _ = self.read_status({'code': 'route_unbound'})

        self.assertEqual(statuses, {self.conversation_hash: {'error': 'route_unbound'}})
        self.assertEqual(cc_pending, {self.conversation_hash: {'error': 'route_unbound'}})
        self.assertEqual(admission_tag_reason_counts(statuses), {'route_unbound': 1})
        self.assertTrue(any('route_unbound' in failure
                            for failure in expect_tagging_failures(statuses, [], 1)), statuses)
        nested, _, _ = self.read_status({'error': {'code': 'route_unbound'}})
        self.assertEqual(nested, {self.conversation_hash: {'error': 'route_unbound'}})

    def test_expect_tagging_flag_is_available(self):
        args = build_parser().parse_args([
            '--daemon', 'daemon', '--mc', 'mc', '--mc-store', 'store.db',
            '--gateway', 'gateway', '--control', 'control', '--output', 'report.json',
            '--expect-tagging', '--no-latency'])

        self.assertTrue(args.expect_tagging)
        self.assertTrue(args.no_latency)
        self.assertFalse(args.replay_feature)
        self.assertIsNone(args.build_receipt)

    def test_expect_tagging_requires_no_latency(self):
        stderr = io.StringIO()
        with contextlib.redirect_stderr(stderr), self.assertRaises(SystemExit) as raised:
            build_parser().parse_args([
                '--daemon', 'daemon', '--mc', 'mc', '--mc-store', 'store.db',
                '--gateway', 'gateway', '--control', 'control', '--output', 'report.json',
                '--expect-tagging'])
        self.assertEqual(raised.exception.code, 2)
        self.assertIn('--expect-tagging requires --no-latency', stderr.getvalue())

    def test_unknown_management_op_names_gateway_without_replay_harness(self):
        statuses, cc_pending, _ = self.read_status({'error': {'code': 'unknown_method'}})
        error = {'error': 'gateway_without_replay_harness'}
        self.assertEqual(statuses, {self.conversation_hash: error})
        self.assertEqual(cc_pending, {self.conversation_hash: error})
        self.assertTrue(any('gateway_without_replay_harness' in failure
                            for failure in expect_tagging_failures(statuses, [], 1)))

    def test_status_uses_lineage_and_records_hashed_provider_session(self):
        lineage_id = 'ledger-lineage'
        lineage_hash = digest(lineage_id.encode())
        provider_session = 'inherited-provider-session'
        calls, pending, provider_sessions = [], {}, {}

        def reader(lineage):
            calls.append(lineage)
            return {'provider_session': provider_session,
                    'mc': {'admission_tags': {'enabled': True, 'reason': 'enabled'}, 'cc_pending': None}}

        statuses = read_admission_tags([lineage_id], reader, pending, provider_sessions)
        self.assertEqual(calls, [lineage_id])
        self.assertEqual(statuses, {lineage_hash[:16]: {'enabled': True, 'reason': 'enabled'}})
        self.assertEqual(provider_sessions, {lineage_hash[:16]: digest(provider_session.encode())})
        self.assertEqual(pending, {lineage_hash[:16]: None})
        session = self.session(step_timing=[{
            'transform_hook_pre_user_count': 1, 'transform_hook_post_assistant_count': 0}])
        session['active_lineage_sha256'] = lineage_hash
        session['turns'][0]['lineage_sha256'] = lineage_hash[:16]
        self.assertTrue(any(lineage_hash[:16] in failure and 'no tagged parts' in failure
                            for failure in expect_tagging_failures(statuses, [session], 1)))

    def test_old_lineage_tags_cannot_satisfy_current_lineage_hook_coverage(self):
        lineage_hash = digest(b'current-lineage')
        session = self.session(step_timing=[{
            'transform_hook_pre_user_count': 1, 'transform_hook_post_assistant_count': 0}])
        session['active_lineage_sha256'] = lineage_hash
        session['turns'][0]['lineage_sha256'] = lineage_hash[:16]
        session['turns'].insert(0, {'lineage_sha256': digest(b'old-lineage')[:16],
                                    'tagged_parts': ['old-part']})
        statuses = {lineage_hash[:16]: {'enabled': True, 'reason': 'enabled'}}
        failures = expect_tagging_failures(statuses, [session], 1)
        self.assertTrue(any(lineage_hash[:16] in failure and 'no tagged parts' in failure
                            for failure in failures), failures)

    def test_unknown_lineage_is_recorded_by_name_and_fails(self):
        statuses, cc_pending, _ = self.read_status({'code': 'lineage_unknown'})
        self.assertEqual(statuses, {self.conversation_hash: {'error': 'lineage_unknown'}})
        self.assertEqual(cc_pending, {self.conversation_hash: {'error': 'lineage_unknown'}})
        self.assertTrue(any('lineage_unknown' in failure
                            for failure in expect_tagging_failures(statuses, [], 1)))


class FunctionalReports(unittest.TestCase):
    def test_no_latency_report_omits_timings_and_keeps_functional_evidence(self):
        summary = {
            'sessions': [{'turns': [{'tagged_parts': ['part'], 'step_timing': [{'total_us': 8}],
                                    'plan_wall_ms': [1], 'added_header_ms': 2, 'baseline_header_ms': 3,
                                    'gateway_header_ms': 5, 'loopback_timing_ms': {'client': 6}}],
                          'hook_cuts': [{'replacement': True, 'elapsed_ms': 1}],
                          'latency_p50_ms': 2, 'latency_p99_ms': 3, 'latency_breakdown': {}}],
            'overall': {'served': 1, 'latency_p50_ms': 2, 'latency_p99_ms': 3},
            'decision_rows': [{'outcome': 'rewritten', 'wall_ms': 1, 'step_timing': {}}],
            'admission_tagging_hook_coverage': {'conversation': 'observed'},
            'latency_breakdown': {}, 'mid_latency': {}, 'gateway_local_targets': {},
            'phase_profile': {}, 'component_costs': {},
        }
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'report.json'
            write_report(summary, output, no_latency=True)
            report = json.loads(output.read_text())
        self.assertEqual(report, {
            'sessions': [{'turns': [{'tagged_parts': ['part']}], 'hook_cuts': [{'replacement': True}]}],
            'overall': {'served': 1}, 'decision_rows': [{'outcome': 'rewritten'}],
            'admission_tagging_hook_coverage': {'conversation': 'observed'},
            'latency': 'not_measured',
            'latency_reason': '--no-latency selects functional replay, not performance measurement',
        })


class ServedReplayKeys(unittest.TestCase):
    def test_tagged_bytes_are_compared_within_one_provider_session_only(self):
        from measurements import ServedReplay
        replays = {}

        def observe(session, served):
            key = served_replay_key('main', {'session_sha256': session})
            record = {'mid': 'ccs-1', 'served': served, 'parts': [], 'wire_index': None}
            return replays.setdefault(key, ServedReplay()).observe([record], [])

        self.assertEqual(observe('session-a', '§1§ text')['served_messages_changed'], 0)
        # A fresh provider session after a fork retags the reused message: not a change.
        self.assertEqual(observe('session-b', '§9§ text')['served_messages_changed'], 0)
        # The same session serving different bytes for the message is a change.
        self.assertEqual(observe('session-a', '§2§ text')['served_messages_changed'], 1)
        self.assertNotEqual(served_replay_key('main', {'session_sha256': 'a'}),
                            served_replay_key('main', {'session_sha256': 'b'}))
        self.assertNotEqual(served_replay_key('main', {'session_sha256': 'a'}),
                            served_replay_key('agent-1', {'session_sha256': 'a'}))


class HookFailureReports(unittest.TestCase):
    def test_unavailable_reasons_are_grouped_by_source_hook_kind(self):
        lineage = 'synthetic-lineage'
        sources = [
            ('pre-user', {'role': 'user', 'content': 'private user text'}),
            ('assistant', {'role': 'assistant', 'content': 'private assistant text'}),
            ('tool-result', {'role': 'user', 'content': [
                {'type': 'tool_result', 'content': 'private tool result text'}]}),
            ('record-hook', {'role': 'assistant', 'content': 'private overridden text'}),
        ]
        reasons = [
            ('pre-user', 'applicator_refused:append', {}),
            ('assistant', 'Unavailable { code: "unpaired_tool_result", message: "secret failure detail" }', {}),
            ('tool-result', 'provider returned secret backend text', {}),
            ('record-hook', 'Refused { code: "late", message: "private refusal text", retryable: false }',
             {'hook': 'post_tool'}),
        ]
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / 'cortexkit/thalamus/store.db'
            db.parent.mkdir(parents=True)
            with sqlite3.connect(db) as conn:
                conn.execute('CREATE TABLE cc_step_source (lineage_id TEXT, ordinal INTEGER, mid TEXT, ingest BLOB, provenance BLOB)')
                conn.execute('CREATE TABLE cc_step_record (lineage_id TEXT, source_mid TEXT, request_id TEXT, record_json TEXT)')
                for index, (mid, source) in enumerate(sources):
                    conn.execute('INSERT INTO cc_step_source VALUES (?,?,?,?,?)',
                                 (lineage, index, mid, json.dumps(source).encode(), b''))
                for mid, reason, extra in reasons:
                    record = {**extra, 'answer': {'outcome': {'Unavailable': {'reason': reason}}}}
                    conn.execute('INSERT INTO cc_step_record VALUES (?,?,?,?)',
                                 (lineage, mid, mid, json.dumps(record)))
            original = db.read_bytes()

            report = hook_failure_report(root, [lineage])

            expected = {
                'pre_user': {'applicator_refused:append': 1},
                'post_assistant': {'unavailable:unpaired_tool_result': 1},
                'post_tool': {'other': 1, 'refused:late': 1},
            }
            self.assertEqual(report['hook_failures_by_kind'], expected)
            self.assertEqual(report['hook_failures_total'], 4)
            per_lineage = report['hook_failures_by_lineage'][digest(lineage.encode())]
            self.assertEqual(per_lineage['hook_failures_by_kind'], expected)
            self.assertEqual(per_lineage['hook_failures_total'], 4)
            self.assertEqual(db.read_bytes(), original)
            for private_text in ('private user text', 'private assistant text',
                                 'private tool result text', 'secret failure detail',
                                 'secret backend text', 'private refusal text'):
                self.assertNotIn(private_text, repr(report))


class LineageMeasurements(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.home = Path(self.directory.name)
        self.db = self.home / 'cortexkit/thalamus/store.db'
        self.db.parent.mkdir(parents=True)
        with sqlite3.connect(self.db) as conn:
            conn.execute('CREATE TABLE cc_step_head (conversation_key TEXT PRIMARY KEY, state_json TEXT NOT NULL)')
            conn.execute('CREATE TABLE cc_step_lineage (lineage_id TEXT PRIMARY KEY, state_json TEXT NOT NULL)')
            conn.execute('CREATE TABLE cc_step_source (lineage_id TEXT, ordinal INTEGER, mid TEXT, ingest BLOB)')
            conn.execute('CREATE TABLE cc_step_provider_context (lineage_id TEXT PRIMARY KEY, context_json TEXT NOT NULL)')

    def add_lineage(self, lineage, key, fork, sources=(), descent=None):
        state = {'scope': {'project': 'project', 'conversation_key': key, 'epoch': fork},
                 'lane': {'applied': {'version': fork}}}
        with sqlite3.connect(self.db) as conn:
            conn.execute('INSERT INTO cc_step_lineage VALUES (?,?)', (lineage, json.dumps(state)))
            conn.executemany('INSERT INTO cc_step_source VALUES (?,?,?,?)',
                             [(lineage, ordinal, mid, ingest) for ordinal, (mid, ingest) in enumerate(sources)])
            conn.execute('INSERT INTO cc_step_provider_context VALUES (?,?)',
                         (lineage, json.dumps({'session': lineage, 'descends_from': descent})))

    def set_head(self, key, fork):
        with sqlite3.connect(self.db) as conn:
            conn.execute('INSERT OR REPLACE INTO cc_step_head VALUES (?,?)',
                         (key, json.dumps({'project': 'project', 'fork': fork})))

    def observe(self, key):
        return active_lineage(self.home, [{'resolved_key': key}])

    def test_active_lineage_uses_decision_key_and_head_fork_not_latest_epoch(self):
        key, stale_key = 'private-session\u241f2', 'private-session\u241f9'
        self.add_lineage('parent', key, 0, [('parent-mid', b'parent')])
        self.add_lineage('selected', key, 1, [('selected-mid', b'selected')])
        self.add_lineage('stale', stale_key, 7,
                         [('stale-mid-0', b'stale-0'), ('stale-mid-1', b'stale-1'), ('stale-mid-2', b'stale-2')])
        self.set_head(key, 1)
        self.set_head(stale_key, 7)
        state_dir = self.home / 'state'
        (state_dir / 'decisions').mkdir(parents=True)
        (state_dir / 'decisions/rows.jsonl').write_text(
            json.dumps({'exchange_id': 1, 'resolved_key': stale_key}) + '\n' +
            json.dumps({'exchange_id': 2, 'resolved_key': key}) + '\n')
        original = self.db.read_bytes()
        observed = active_lineage(self.home, decision_rows(state_dir)[1:])
        self.assertEqual(observed['lineage'], 'selected')
        self.assertEqual(observed['status'], 'selected')
        self.assertEqual(observed['current']['lane']['applied']['version'], 1)
        self.assertEqual(len(observed['sources']), 1)
        self.assertEqual(self.db.read_bytes(), original)

    def test_missing_decision_or_head_never_falls_back_to_a_stored_lineage(self):
        self.add_lineage('old', 'key', 0)
        self.assertEqual(active_lineage(self.home, [])['status'], 'decision_absent')
        self.assertEqual(active_lineage(self.home, [{}])['status'], 'resolved_key_absent')
        self.assertEqual(self.observe('key')['status'], 'head_absent')
        self.set_head('key', 1)
        self.assertEqual(self.observe('key')['status'], 'lineage_absent')
        self.assertIsNone(self.observe('key')['lineage'])

    def test_fork_keeps_inherited_mid_and_allocates_new_tail_mid(self):
        self.add_lineage('parent', 'key', 0, [('keep', b'first'), ('old-tail', b'tail')])
        self.add_lineage('child', 'key', 1, [('keep', b'first'), ('new-tail', b'tail')],
                         {'lineage_id': 'parent', 'through_ordinal': 0})
        tracker = MidContinuity()
        self.set_head('key', 0)
        tracker.observe(self.observe('key'))
        self.set_head('key', 1)
        result = tracker.observe(self.observe('key'))
        self.assertEqual(result['comparisons_by_kind'], {'inherited': 1, 'fork_tail': 1})
        self.assertEqual(result['comparisons'], 2)
        self.assertEqual(result['mismatches'], [])
        self.assertEqual(result['coverage_gaps'], [])
        self.assertEqual(result['fork_resets'], [{'ordinal': 1, 'source_sha256': digest(b'tail'),
                                                 'mid_sha256': digest(b'new-tail')}])
        repeat = tracker.observe(self.observe('key'))
        self.assertEqual(repeat['comparisons_by_kind'], {'same_lineage': 2})
        self.assertEqual(repeat['mismatches'], [])

    def test_same_lineage_mid_change_is_reported_with_cause(self):
        self.add_lineage('lineage', 'key', 0, [('first', b'repeated'), ('second', b'repeated')])
        self.set_head('key', 0)
        tracker = MidContinuity()
        tracker.observe(self.observe('key'))
        with sqlite3.connect(self.db) as conn:
            conn.execute('UPDATE cc_step_source SET mid=? WHERE ordinal=0', ('changed',))
        result = tracker.observe(self.observe('key'))
        self.assertEqual(result['comparisons'], 2)
        self.assertEqual(result['mismatches'], [{'ordinal': 0, 'source_sha256': digest(b'repeated'),
                                               'mid_sha256': digest(b'changed'),
                                               'previous_mid_sha256': digest(b'first'),
                                               'cause': 'same_lineage_mid_changed'}])
        self.assertNotIn('repeated', json.dumps(result))

    def test_fork_tail_mid_reuse_with_different_bytes_is_a_mismatch(self):
        self.add_lineage('parent', 'key', 0, [('keep', b'first'), ('old-tail', b'old')])
        self.add_lineage('child', 'key', 1, [('changed', b'first'), ('old-tail', b'new')],
                         {'lineage_id': 'parent', 'through_ordinal': 0})
        self.set_head('key', 1)
        result = MidContinuity().observe(self.observe('key'))
        self.assertEqual(result['comparisons_by_kind'], {'inherited': 1, 'fork_tail': 1})
        self.assertEqual([row['cause'] for row in result['mismatches']],
                         ['inherited_mid_changed', 'fork_tail_mid_reused_different_bytes'])
        self.assertEqual([row['ordinal'] for row in result['mismatches']], [0, 1])
        self.assertEqual(result['mismatches'][1]['previous_source_sha256'], digest(b'old'))
        self.assertEqual(result['coverage_gaps'], [])

    def test_fork_tail_fresh_mid_with_same_bytes_is_a_fork_reset(self):
        self.add_lineage('parent', 'key', 0, [('old', b'same')])
        self.add_lineage('child', 'key', 1, [('new', b'same')])
        self.set_head('key', 1)
        result = MidContinuity().observe(self.observe('key'))
        self.assertEqual(result['comparisons_by_kind'], {'fork_tail': 1})
        self.assertEqual(result['fork_resets'], [{'ordinal': 0, 'source_sha256': digest(b'same'),
                                                 'mid_sha256': digest(b'new')}])
        self.assertEqual(result['mismatches'], [])

    def test_fork_tail_reused_mid_with_same_bytes_is_not_a_mismatch(self):
        self.add_lineage('parent', 'key', 0, [('old', b'same')])
        self.add_lineage('child', 'key', 1, [('old', b'same')])
        self.set_head('key', 1)
        result = MidContinuity().observe(self.observe('key'))
        self.assertEqual(result['comparisons'], 1)
        self.assertEqual(result['comparisons_by_kind'], {'fork_tail_reused_same_bytes': 1})
        self.assertEqual(result['mismatches'], [])
        self.assertEqual(result['fork_resets'], [])

    def test_return_to_lineage_uses_its_history_not_the_previous_lineage(self):
        self.add_lineage('parent', 'key', 0, [('old', b'same')])
        self.add_lineage('child', 'key', 1, [('new', b'same')])
        tracker = MidContinuity()
        self.set_head('key', 0)
        tracker.observe(self.observe('key'))
        self.set_head('key', 1)
        tracker.observe(self.observe('key'))
        self.set_head('key', 0)
        result = tracker.observe(self.observe('key'))
        self.assertEqual(result['comparisons_by_kind'], {'same_lineage': 1})
        self.assertEqual(result['mismatches'], [])

    def test_resolved_key_switch_allows_same_mid_for_same_bytes(self):
        self.add_lineage('old', 'before', 0, [('old-mid', b'same')])
        self.add_lineage('new', 'after', 0, [('old-mid', b'same')])
        self.set_head('before', 0)
        self.set_head('after', 0)
        tracker = MidContinuity()
        tracker.observe(self.observe('before'))
        result = tracker.observe(self.observe('after'))
        self.assertEqual(result['comparisons_by_kind'], {'fork_tail_reused_same_bytes': 1})
        self.assertEqual(result['mismatches'], [])

    def test_agents_do_not_share_a_continuity_baseline(self):
        self.add_lineage('main', 'main-key', 0, [('mid', b'same')])
        self.add_lineage('agent', 'agent-key', 0, [('mid', b'same')])
        self.set_head('main-key', 0)
        self.set_head('agent-key', 0)
        tracker = MidContinuity()
        tracker.observe(self.observe('main-key'))
        result = tracker.observe(self.observe('agent-key'), agent='agent-id')
        self.assertEqual(result['comparisons'], 0)
        self.assertEqual(result['mismatches'], [])

    def test_missing_fork_context_is_a_coverage_gap_not_a_mid_reset(self):
        self.add_lineage('parent', 'key', 0, [('keep', b'first')])
        self.add_lineage('child', 'key', 1, [('changed', b'first')])
        self.set_head('key', 1)
        with sqlite3.connect(self.db) as conn:
            conn.execute("DELETE FROM cc_step_provider_context WHERE lineage_id='child'")
        result = MidContinuity().observe(self.observe('key'))
        self.assertEqual(result['comparisons'], 0)
        self.assertEqual(result['coverage_gaps'], [{'cause': 'fork_context_absent'}])
        self.assertEqual(result['fork_resets'], [])


class WireMeasurements(unittest.TestCase):
    def test_phase_profiles_export_only_complete_fixed_numeric_fields(self):
        import json
        row = dict.fromkeys(('messages', 'bytes', 'ingest', 'ledger', 'status', 'render',
                             'outbound', 'other', 'fingerprint', 'mid', 'hooks', 'mc_wait'), 7)
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            payload = {**row, 'private_numeric_id': 42, 'private_text': 'never export'}
            (path / 'gateway.log').write_text(
                'CC_STEP_PROFILE ' + json.dumps(payload) + '\n' +
                json.dumps({'message': 'CC_STEP_PROFILE ' + json.dumps(payload)}) + '\n' +
                'CC_STEP_PROFILE {"bytes":1}\n' +
                'CC_STEP_PUBLICATION {"bytes":8,"elapsed_us":9,"private_numeric_id":42}\n')
            result = phase_profiles(path)
            self.assertEqual(result, {'plan': [row, row], 'publication': [{'bytes': 8, 'elapsed_us': 9}]})
            self.assertNotIn('private', str(result))

    def test_signed_block_spelling_and_utf8_are_measured_as_bytes(self):
        raw = b'{"messages":[{"role":"assistant","content":[ {"type":"thinking", "thinking":"caf\\u00e9", "signature":"a"}, {"type":"redacted_thinking", "data":"b"}]}]}'
        blocks = signed_blocks(parse_spans(raw))
        self.assertEqual(blocks['thinking'], [b'{"type":"thinking", "thinking":"caf\\u00e9", "signature":"a"}'])
        self.assertEqual(blocks['redacted_thinking'], [b'{"type":"redacted_thinking", "data":"b"}'])

    def test_m0_is_not_the_system_marker(self):
        raw = b'{"system":[{"type":"text","text":"s","cache_control":{}}],"messages":[{"role":"user","content":[{"type":"text","text":"h","cache_control":{}},{"type":"thinking","thinking":"x"}]}]}'
        self.assertEqual(m0_prefix(parse_spans(raw)), raw[:raw.index(b',{"type":"thinking"')])

    def test_m0_absent_when_last_cacheable_block_is_unmarked(self):
        raw = b'{"messages":[{"role":"user","content":[{"type":"text","text":"a","cache_control":{}},{"type":"text","text":"b"}]}]}'
        self.assertIsNone(m0_prefix(parse_spans(raw)))

    def test_first_difference_uses_wire_byte_coordinates(self):
        self.assertEqual(first_difference('éa'.encode(), 'éb'.encode()), 2)
        self.assertEqual(first_difference(b'abc', b'abcd'), 3)

    def test_cache_order_is_tools_system_messages_not_envelope_order(self):
        raw = b'{"messages": [1], "system": ["\\u00e9"], "tools": [ {"name":"t"} ], "model":"ignored"}'
        self.assertEqual(cache_ordered_body(parse_spans(raw)), b'[ {"name":"t"} ]\n["\\u00e9"]\n[1]')

    def test_signed_fidelity_counts_forwarded_blocks_not_compacted_input(self):
        source = {'thinking': [b'a', b'b', b'c'], 'redacted_thinking': [b'd']}
        forwarded = {'thinking': [b'b', b'c'], 'redacted_thinking': [b'd']}
        counts = signed_fidelity(source, forwarded)
        self.assertEqual(counts['thinking'], {'forwarded': 2, 'matches': 2, 'mismatches': 0})
        self.assertEqual(counts['redacted_thinking'], {'forwarded': 1, 'matches': 1, 'mismatches': 0})

    def test_signed_fidelity_flags_changed_spelling_and_reordering(self):
        counts = signed_fidelity({'thinking': [b'a', b'b'], 'redacted_thinking': []},
                                 {'thinking': [b'b', b'a'], 'redacted_thinking': [b'new']})
        self.assertEqual(counts['thinking']['mismatches'], 1)
        self.assertEqual(counts['redacted_thinking']['mismatches'], 1)

    def test_decision_fields_export_only_sizes_and_hashes(self):
        fields = field_fingerprints(b'{"outcome":"raw_only_fence","session_id":"private","fill_limit":null}')
        self.assertEqual(fields['session_id']['bytes'], len(b'"private"'))
        self.assertEqual(len(fields['session_id']['sha256']), 64)
        self.assertNotIn('private', str(fields))
        self.assertEqual(set(fields), {'outcome', 'session_id', 'fill_limit'})

    def test_receipts_are_detected_without_counting_capability_promises(self):
        self.assertEqual(receipt_counts({'claude_code': {'bootstrap_complete': False},
                                        'frozen_bundle': {'bootstrap_complete': True}}),
                         {'bootstrap': 0, 'channel2': 0})
        self.assertEqual(receipt_counts({'params': {'bootstrap': {'source_sha256': 'x'},
                                                  'channel2_receipt': {'request_id': 'y'},
                                                  'channel2_delivered_id': 'z'}}),
                         {'bootstrap': 1, 'channel2': 2})

    def test_markers_inside_tool_input_are_not_provider_directives(self):
        self.assertEqual(marker_count({'input': {'cache_control': {}}, 'cache_control': {}}), 1)

    def test_selection_includes_longest_and_agent_cohort(self):
        groups = {'long': [{'size': 999, 'agent': None, 'thinking': True}],
                  'agent': [{'size': 1, 'agent': 'abc', 'thinking': False}]}
        self.assertEqual(select_sessions(groups, 5), ['long', 'agent'])

    def test_advertised_bundle_is_copied_without_reserializing(self):
        with tempfile.TemporaryDirectory() as directory:
            source, destination = Path(directory) / 'source', Path(directory) / 'bundle'
            raw = b'{"b":false,"a":1}\n'
            source.write_bytes(raw)
            stage_bundle(source, destination, Path(directory))
            self.assertEqual(destination.read_bytes(), raw)

    def test_store_fixture_is_copied_and_original_stays_unchanged(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'fixture.db'
            destination = Path(directory) / 'private/context.db'
            with sqlite3.connect(source) as conn:
                conn.execute('PRAGMA user_version=100')
            original = source.read_bytes()
            metadata = stage_store(source, destination)
            self.assertEqual(metadata['sqlite_user_version'], 100)
            with sqlite3.connect(destination) as conn:
                conn.execute('CREATE TABLE private_only (id INTEGER)')
            self.assertEqual(source.read_bytes(), original)
            self.assertNotEqual(destination.read_bytes(), original)

    def test_setup_fence_uses_its_own_status_reason_and_stops(self):
        live = {'transform': {'last_raw_only_fence_reason': 'setup: raw_view: raw_view',
                              'last_unavailable_reason': 'side request: no view yet'}}
        self.assertEqual(attachment_refusal(live, 'raw_only_fence'), 'setup: raw_view: raw_view')
        self.assertIsNone(attachment_refusal(live, 'unavailable'))

    def test_advertisement_fence_stops_but_later_lane_refusal_does_not(self):
        self.assertEqual(attachment_refusal({'transform': {'last_raw_only_fence_reason': 'attach: claude_code: claude_code'}},
                                           'raw_only_fence'), 'attach: claude_code: claude_code')
        self.assertIsNone(attachment_refusal({'transform': {'last_raw_only_fence_reason': 'view: invalid'}}, 'raw_only_fence'))

    def test_normal_replay_stops_on_step_refusal_not_only_attachment(self):
        reason = 'compaction.step: invalid_params: context_window must be known and positive'
        live = {'transform': {'last_raw_only_fence_reason': reason, 'last_unavailable_reason': 'stale'}}
        self.assertEqual(normal_stop_refusal(live, 'raw_only_fence', 503, False), reason)
        self.assertIsNone(normal_stop_refusal(live, None, 200, False))
        self.assertIsNone(normal_stop_refusal(live, 'raw_only_fence', 503, True))

    def test_native_summary_refusal_is_recorded_but_does_not_stop(self):
        import json
        body = json.dumps({'error': {'message': "This conversation's context is managed, so Claude Code's own summary was not sent; compaction needs the Thalamus compaction hook. (managed_summary_requires_compaction_hook)"}}).encode()
        label = refusal_label(body)
        self.assertEqual(label, 'managed_summary_requires_compaction_hook')
        self.assertIsNone(normal_stop_refusal({'transform': {'last_unavailable_reason': 'stale'}}, label, 503, False))
        self.assertEqual(refusal_fingerprint(label)['reason'], label)

    def test_different_refusal_still_stops_even_when_it_mentions_summary_fence(self):
        body = b'{"error":{"message":"provider failure: managed_summary_requires_compaction_hook"}}'
        label = refusal_label(body)
        self.assertEqual(label, 'unavailable')
        self.assertEqual(normal_stop_refusal({}, label, 503, False), 'unavailable')

    def test_dbstat_growth_measures_actual_table_and_index_pages_read_only(self):
        import sqlite3
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / 'store.db'
            with sqlite3.connect(db) as conn:
                conn.execute('CREATE TABLE sources (id INTEGER PRIMARY KEY, body BLOB)')
                conn.execute('CREATE INDEX body_idx ON sources(body)')
            before = store_tables(root)
            with sqlite3.connect(db) as conn:
                conn.execute('INSERT INTO sources(body) VALUES (?)', (b'x' * 8192,))
            original = db.read_bytes()
            after = store_tables(root)
            self.assertEqual(db.read_bytes(), original)
            growth = table_growth(before, after, 2)['store.db']
            self.assertEqual(growth['sources']['delta']['rows'], 1)
            self.assertGreater(growth['sources']['delta']['payload_bytes'], 8192)
            self.assertGreater(growth['body_idx']['delta']['payload_bytes'], 8192)
            self.assertEqual(growth['sources']['per_attempted_turn']['rows'], .5)

    def test_store_file_sizes_do_not_export_private_sidecar_names(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            module = root / 'cortexkit/thalamus'
            module.mkdir(parents=True)
            (module / 'store.db-wal').write_bytes(b'1234')
            (module / 'private-session').write_bytes(b'12')
            sizes = store_files(root)
            self.assertEqual(sizes['thalamus']['store.db-wal'], 4)
            self.assertEqual(sizes['thalamus']['other_files_bytes'], 2)
            self.assertNotIn('private-session', str(sizes))

    def test_provider_template_exposes_descent_without_raw_identities(self):
        import json
        evidence = provider_evidence({'lane': {'status_template': json.dumps({
            'session': 'private-session', 'descends_from': {'lineage_id': 'private-lineage', 'through_ordinal': 2}})}})
        self.assertTrue(evidence['descends_from'])
        self.assertEqual(evidence['through_ordinal'], 2)
        self.assertNotIn('private', str(evidence))
        self.assertEqual(retained_count(['a', 'b'], ['a', 'c']), 1)
        self.assertEqual(retained_count(['a'], ['b']), 0)

    def test_provider_context_is_observed_even_without_answered_step_template(self):
        import sqlite3
        import json
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            db = root / 'cortexkit/thalamus/store.db'
            db.parent.mkdir(parents=True)
            with sqlite3.connect(db) as conn:
                conn.execute('CREATE TABLE cc_step_provider_context (lineage_id TEXT PRIMARY KEY, context_json TEXT NOT NULL)')
                conn.execute('INSERT INTO cc_step_provider_context VALUES (?,?)', ('fork', json.dumps({'session': 'fork'})))
            original = db.read_bytes()
            evidence = provider_context(root, 'fork')
            self.assertEqual(db.read_bytes(), original)
            self.assertEqual(evidence['provider_context'], 'persisted_first_write')
            self.assertFalse(evidence['descends_from'])
            self.assertNotIn('fork', str(evidence))

    def test_provider_refusal_text_is_fingerprinted_not_exported(self):
        local = 'setup: raw_view: raw_view'
        self.assertEqual(refusal_fingerprint(local)['reason'], local)
        private = 'setup: provider_error: private source content'
        self.assertEqual(refusal_fingerprint(private)['reason'], 'provider_diagnostic_redacted')
        self.assertNotIn(private, str(refusal_fingerprint(private)))

    def test_known_context_window_diagnostic_is_an_exact_label_not_a_pattern(self):
        reason = 'compaction.step: invalid_params: context_window must be known and positive'
        self.assertEqual(refusal_fingerprint(reason)['reason'], reason)
        self.assertEqual(refusal_fingerprint(reason + ': private')['reason'], 'provider_diagnostic_redacted')

    def test_new_decision_timings_preserve_counts_and_summed_page_waits(self):
        timing = {'total_us': 240, 'gateway_local_us': 20, 'mc_wait_us': 220,
                  'setup_wait_us': 30, 'setup_count': 1, 'compaction_step_wait_us': 90,
                  'compaction_step_count': 3, 'transform_hook_wait_us': 90, 'transform_hook_count': 4,
                  'transform_hook_pre_user_wait_us': 10, 'transform_hook_pre_user_count': 1,
                  'transform_hook_post_assistant_wait_us': 20, 'transform_hook_post_assistant_count': 1,
                  'transform_hook_post_tool_wait_us': 60, 'transform_hook_post_tool_count': 2,
                  'other_mc_wait_us': 10, 'other_mc_count': 2, 'first_step_after_setup': True}
        self.assertEqual(decision_timing({'step_timing': timing}), timing)
        steady = {**timing, 'compaction_step_wait_us': 40, 'compaction_step_count': 1,
                  'transform_hook_wait_us': 60, 'transform_hook_count': 3,
                  'transform_hook_pre_user_wait_us': 0, 'transform_hook_pre_user_count': 0,
                  'transform_hook_post_assistant_wait_us': 20,
                  'transform_hook_post_assistant_count': 1,
                  'transform_hook_post_tool_wait_us': 40, 'transform_hook_post_tool_count': 2,
                  'first_step_after_setup': False, 'setup_count': 0, 'setup_wait_us': 0}
        result = timing_breakdown([{'step_timing': timing}, {'step_timing': steady}, {}])
        steps = result['mc_calls']['compaction.step']
        self.assertEqual((steps['count'], steps['rpc_count'], steps['p50_us'], steps['p99_us']), (2, 4, 40, 90))
        self.assertEqual(steps['first_after_setup']['p50_us'], 90)
        self.assertEqual(steps['steady_state']['p99_us'], 40)
        self.assertEqual(result['gateway_local']['count'], 2)
        self.assertEqual(result['missing_timing_rows'], 1)
        self.assertEqual(result['mc_calls']['compaction.setup']['rpc_count'], 1)
        post_tool = result['mc_calls']['transform.hook.post_tool']
        self.assertEqual((post_tool['count'], post_tool['rpc_count'], post_tool['p50_us'],
                          post_tool['p99_us'], post_tool['avg_wait_us_per_call']),
                         (2, 4, 40, 60, 25))
        self.assertEqual(post_tool['first_after_setup']['avg_wait_us_per_call'], 30)
        self.assertEqual(result['mc_calls']['transform.hook.pre_user']['p50_us'], 10)
        self.assertEqual(result['mc_calls']['transform.hook.post_assistant']['rpc_count'], 2)

    def test_legacy_decision_timings_without_hook_kind_fields_still_parse(self):
        timing = {'total_us': 20, 'gateway_local_us': 10, 'mc_wait_us': 10,
                  'setup_wait_us': 0, 'setup_count': 0, 'compaction_step_wait_us': 0,
                  'compaction_step_count': 0, 'transform_hook_wait_us': 10,
                  'transform_hook_count': 1, 'other_mc_wait_us': 0, 'other_mc_count': 0,
                  'first_step_after_setup': False}
        parsed = decision_timing({'step_timing': timing})
        self.assertIsNotNone(parsed)
        self.assertEqual(parsed['transform_hook_post_tool_wait_us'], 0)
        self.assertEqual(parsed['transform_hook_post_tool_count'], 0)
        self.assertEqual(timing_breakdown([{'step_timing': timing}])['missing_timing_rows'], 0)

    def test_missing_decision_timing_is_unknown_not_zero(self):
        for row in ({}, {'step_timing': None}, {'step_timing': {'gateway_local_us': 4}}):
            self.assertIsNone(decision_timing(row))
        result = timing_breakdown([{}])
        self.assertEqual(result['missing_timing_rows'], 1)
        self.assertEqual(result['gateway_local'], {'count': 0, 'p50_us': None, 'p99_us': None})

    def test_decision_reader_ignores_only_an_unfinished_concurrent_append(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'decisions').mkdir()
            path = root / 'decisions/rows.jsonl'
            path.write_text('{"exchange_id":1}\n{"exchange_id":')
            self.assertEqual(decision_rows(root), [{'exchange_id': 1}])
            path.write_text('{"exchange_id":1}\n{"exchange_id":2}\n')
            self.assertEqual(decision_rows(root), [{'exchange_id': 1}, {'exchange_id': 2}])

    def test_concurrent_sessions_keep_turn_order_and_overlap(self):
        import threading
        barrier = threading.Barrier(2)
        seen = []
        lock = threading.Lock()
        def worker(item):
            sid, turns = item
            barrier.wait(timeout=5)
            for turn in turns:
                with lock:
                    seen.append((sid, turn))
            return {'session': sid}
        reports = run_sessions([('a', [1, 2, 3]), ('b', [1, 2, 3])], worker, True)
        self.assertEqual(reports, [{'session': 'a'}, {'session': 'b'}])
        self.assertEqual([turn for sid, turn in seen if sid == 'a'], [1, 2, 3])
        self.assertEqual([turn for sid, turn in seen if sid == 'b'], [1, 2, 3])

    def test_sequential_sessions_stop_before_starting_the_next_session(self):
        seen = []
        def worker(item):
            seen.append(item)
            return {'stopped_at_refusal': True}
        self.assertEqual(len(run_sessions(['a', 'b'], worker, False)), 1)
        self.assertEqual(seen, ['a'])

    def test_concurrent_forwarded_records_are_correlated_by_captured_session_header(self):
        import threading
        server = ReplayServer(('127.0.0.1', 0), FakeUpstream)
        try:
            server.records_lock = threading.Lock()
            server.records = [('first', [('X-Claude-Code-Session-Id', 'a')], {}),
                              ('other', [('x-claude-code-session-id', 'b')], {}),
                              ('last', [('x-claude-code-session-id', 'a')], {})]
            self.assertEqual([record[0] for record in session_records(server, 'a')], ['first', 'last'])
        finally:
            server.server_close()

    def test_prefix_shrink_attribution_distinguishes_head_range_and_summary_fork(self):
        empty = {'range_to': 0, 'sha256': 'empty'}
        head = {'range_to': 1, 'sha256': 'head'}
        self.assertEqual(view_change(None, head, False), 'initial_head_insertion')
        self.assertEqual(view_change(empty, head, True), 'covered_range_advance')
        self.assertEqual(view_change(head, {**head, 'sha256': 'fold'}, True), 'covered_view_replacement')
        self.assertEqual(view_change(empty, empty, False), 'empty_view_initialization')
        self.assertEqual(shrink_reason({'cause': 'post_native_summary_history'}, [], None), 'post_native_summary_history')
        self.assertEqual(shrink_reason(None, [], 'initial_head_insertion'), 'initial_head_insertion')
        self.assertEqual(shrink_reason(None, [], None), 'unexplained')

    def test_lineage_diagnostic_is_allowlisted_exactly_without_source_suffixes(self):
        reason = 'compaction.step: invalid_params: invalid provider lineage_id'
        self.assertEqual(refusal_fingerprint(reason)['reason'], reason)
        self.assertEqual(refusal_fingerprint(reason + ': private')['reason'], 'provider_diagnostic_redacted')


if __name__ == '__main__':
    unittest.main()
