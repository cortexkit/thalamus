"""Pair original messages with their exact tagged wire bytes, without private captures."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest
from typing import Any

from measurements import (ServedReplay, assert_stable_served, build_receipt,
                          latency_targets, require_release_build)
from replay import percentile, served_rows, timing_breakdown, TIMING_FIELDS

PAIRS = json.loads((Path(__file__).parent / 'fixtures/paired.json').read_bytes())


def record(pair, index=0):
    return {'mid': pair['mid'], 'served': pair['served'], 'parts': ['text-0'], 'wire_index': index}


class ServedMeasurements(unittest.TestCase):
    def test_paired_first_send_then_exact_replay_reports_parts_and_zero_changes(self):
        observer = ServedReplay()
        records = [record(pair, n) for n, pair in enumerate(PAIRS)]
        wire = [pair['served'].encode() for pair in PAIRS]
        first = observer.observe(records, wire)
        second = observer.observe(records, wire)
        self.assertEqual(len(first['tagged_parts']), 5)
        self.assertEqual(first['forwarded_served_matches'], 5)
        self.assertEqual(first['replays'], [])
        self.assertEqual(len(second['replays']), 5)
        self.assertEqual(second['served_messages_changed'], 0)
        assert_stable_served([first, second])
        self.assertNotIn('fixture-', json.dumps(second))
        self.assertNotIn('private', json.dumps(second))

    def test_changed_committed_bytes_fail_stability_by_mid(self):
        observer = ServedReplay()
        pair = PAIRS[0]
        observer.observe([record(pair)], [pair['served'].encode()])
        changed = {**record(pair), 'served': PAIRS[1]['served']}
        turn = observer.observe([changed], [])
        self.assertEqual(turn['served_messages_changed'], 1)
        with self.assertRaisesRegex(ValueError, 'changed between turns'):
            assert_stable_served([turn])

    def test_changed_forwarded_bytes_fail_even_with_unchanged_record(self):
        observer = ServedReplay()
        pair = PAIRS[0]
        observer.observe([record(pair)], [pair['served'].encode()])
        turn = observer.observe([record(pair)], [pair['original'].encode()])
        self.assertEqual(turn['served_messages_changed'], 1)
        self.assertEqual(turn['served_wire_mismatches'], 1)
        self.assertEqual(turn['replays'], [])
        with self.assertRaises(ValueError):
            assert_stable_served([turn])

    def test_first_send_wire_mismatch_is_not_zero_change_success(self):
        turn = ServedReplay().observe([record(PAIRS[0])], [PAIRS[0]['original'].encode()])
        self.assertEqual(turn['served_messages_changed'], 0)
        with self.assertRaisesRegex(ValueError, 'differs from committed'):
            assert_stable_served([turn])

    def test_cut_or_refusal_is_absence_not_byte_change(self):
        observer = ServedReplay()
        pair = PAIRS[0]
        observer.observe([record(pair)], [pair['served'].encode()])
        for records, wire in [([record(pair)], []),
                              ([{**record(pair), 'wire_index': None}], [b'{}'])]:
            turn = observer.observe(records, wire)
            self.assertEqual(turn['forwarded_served_matches'], 0)
            self.assertEqual(turn['served_messages_changed'], 0)
            assert_stable_served([turn])

    def test_store_observation_maps_tail_not_synthetic_head_or_side_extra(self):
        conn = sqlite3.connect(':memory:')
        self.addCleanup(conn.close)
        conn.executescript('CREATE TABLE cc_step_record(lineage_id,source_mid,record_json);'
                           'CREATE TABLE cc_step_source(lineage_id,mid,ordinal);'
                           'CREATE TABLE cc_step_completion(lineage_id,dispatch_seq,carried_through);')
        for n, pair in enumerate(PAIRS):
            stored = {'served': {'bytes': pair['served']}, 'answer': {'outcome': {'Applied': [
                {'part': 'text-0', 'operations': list(b"[{\"prepend\":\"tag\"}]")},
                {'part': 'noop', 'operations': list(b'[]')}]}}}
            conn.execute('INSERT INTO cc_step_record VALUES(?,?,?)', ('lane', pair['mid'], json.dumps(stored)))
            conn.execute('INSERT INTO cc_step_source VALUES(?,?,?)', ('lane', pair['mid'], n))
        conn.execute('INSERT INTO cc_step_completion VALUES(?,?,?)', ('lane', 1, 4))
        conn.execute('INSERT INTO cc_step_completion VALUES(?,?,?)', ('lane', 2, 3))
        rows = served_rows(conn, 'lane', {'lane': {'applied': {'range_to': 2, 'bytes': '[{}]'}}})
        self.assertEqual([row['wire_index'] for row in rows], [None, None, 1, 2, None])
        self.assertEqual(rows[2]['parts'], ['text-0'])
        turn = ServedReplay().observe(rows, [b'{}', PAIRS[2]['served'].encode(),
                                             PAIRS[3]['served'].encode(), b'{"side":"extra"}'])
        self.assertEqual(turn['forwarded_served_matches'], 2)
        self.assertEqual(turn['served_wire_mismatches'], 0)


class ReleaseMeasurements(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.gateway = Path(temporary.name) / 'ck-thalamus'
        self.gateway.write_bytes(b'synthetic executable')
        self.receipt = Path(temporary.name) / 'build.json'
        self.artifact = {'reason': 'compiler-artifact', 'target': {'name': 'ck-thalamus'},
                         'executable': str(self.gateway),
                         'profile': {'opt_level': '3', 'debug_assertions': False}}

    def test_release_profile_bound_to_executable_bytes(self):
        self.receipt.write_text(json.dumps(build_receipt(self.gateway, [self.artifact])))
        self.assertEqual(require_release_build(self.gateway, self.receipt)['mode'], 'release')
        self.gateway.write_bytes(b'changed executable')
        with self.assertRaisesRegex(ValueError, 'does not match'):
            require_release_build(self.gateway, self.receipt)

    def test_debug_profile_cannot_produce_latency_receipt(self):
        artifact = {**self.artifact, 'profile': {'opt_level': '0', 'debug_assertions': True}}
        with self.assertRaisesRegex(ValueError, 'optimized build'):
            build_receipt(self.gateway, [artifact])

    def test_debug_receipt_cannot_admit_latency(self):
        receipt = build_receipt(self.gateway, [self.artifact])
        receipt['profile']['debug_assertions'] = True
        self.receipt.write_text(json.dumps(receipt))
        with self.assertRaisesRegex(ValueError, 'optimized build'):
            require_release_build(self.gateway, self.receipt)

    def test_replay_harness_receipt_cannot_admit_latency(self):
        artifact = {**self.artifact, 'features': ['replay-harness']}
        receipt = build_receipt(self.gateway, [artifact])
        self.assertEqual(receipt['features'], ['replay-harness'])
        self.receipt.write_text(json.dumps(receipt))
        with self.assertRaisesRegex(ValueError, 'without replay-harness'):
            require_release_build(self.gateway, self.receipt)

    def test_unrelated_cargo_artifact_is_not_a_build_receipt(self):
        with self.assertRaisesRegex(ValueError, 'no ck-thalamus artifact'):
            build_receipt(self.gateway, [{**self.artifact, 'executable': '/another/binary'}])

    def test_latency_targets_use_decision_local_cost_and_report_missing_coverage(self):
        turns = [{'input_messages': 400, 'step_timing': [{'gateway_local_us': 24000}]},
                 {'input_messages': 1500, 'step_timing': [{'gateway_local_us': 59000}]},
                 {'input_messages': 1600, 'step_timing': [{'gateway_local_us': 100000}]}]
        result = latency_targets(turns, percentile)
        self.assertEqual(result['400']['p99_us'], 24000)
        self.assertEqual(result['1500']['p99_us'], 59000)
        self.assertTrue(result['400']['within_target'])
        self.assertTrue(result['1500']['within_target'])
        self.assertIsNone(latency_targets([], percentile)['400']['within_target'])
        self.assertIsNone(latency_targets(turns[:1], percentile)['1500']['within_target'])

    def test_timing_split_reports_p50_p99_of_each_instrumented_rpc_kind(self):
        timing: dict[str, Any] = dict.fromkeys(TIMING_FIELDS, 0)
        timing['first_step_after_setup'] = False
        timing.update(setup_wait_us=4, setup_count=1, compaction_step_wait_us=5,
                      compaction_step_count=1, transform_hook_wait_us=6, transform_hook_count=1,
                      gateway_local_us=7)
        result = timing_breakdown([{'step_timing': timing}])
        self.assertEqual(result['gateway_local']['p99_us'], 7)
        for kind, value in [('compaction.setup', 4), ('compaction.step', 5), ('transform.hook', 6)]:
            self.assertEqual(result['mc_calls'][kind]['p50_us'], value)
            self.assertEqual(result['mc_calls'][kind]['p99_us'], value)


if __name__ == '__main__':
    unittest.main()
