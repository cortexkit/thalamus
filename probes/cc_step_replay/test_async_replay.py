import json
from pathlib import Path
import tempfile
import unittest

from replay import (async_wire_indices, decision_timing, timing_breakdown, TIMING_FIELDS,
                    read_admission_tags, write_discovered_bundle)


class AsyncReplay(unittest.TestCase):
    def test_only_unchanged_keep_messages_are_compared_to_frozen_served_bytes(self):
        current = {'async_view': {'ranges': [
            {'kind': 'replace', 'from': 0, 'to': 2,
             'bytes': '[{"role":"user","content":"head"}]'},
            {'kind': 'keep', 'from': 2, 'to': 4,
             'edits': [{'ordinal': 2, 'part': '0', 'drop': True}]},
        ]}}
        self.assertEqual(async_wire_indices(current, 4), {3: 2, 4: 3})

    def test_recorded_setup_insertion_offsets_the_entire_raw_tail(self):
        current = {'async_initial': {'range': {'from': 0, 'to': 0},
                                    'replacement': [{'role': 'user', 'content': 'head'}]}}
        self.assertEqual(async_wire_indices(current, 2), {0: 1, 1: 2, 2: 3})

    def test_async_rpc_waits_and_estimate_basis_survive_latency_receipts(self):
        timing = dict.fromkeys(TIMING_FIELDS, 0)
        timing.update(total_us=130, gateway_local_us=25, mc_wait_us=105,
                      first_step_after_setup=False, ride_count=1, ride_wait_us=100,
                      view_get_count=1, view_get_wait_us=5, est_tokens=123,
                      counted_request_bytes=492, estimate_basis='cold')
        parsed = decision_timing({'step_timing': timing})
        self.assertEqual(parsed['estimate_basis'], 'cold')
        result = timing_breakdown([{'step_timing': timing}])
        self.assertEqual(result['gateway_local']['p99_us'], 25)
        self.assertEqual(result['mc_calls']['compaction.ride']['p99_us'], 100)
        self.assertEqual(result['mc_calls']['view.get']['rpc_count'], 1)
        self.assertEqual(result['mc_calls']['transform.hook']['rpc_count'], 0)

    def test_runner_tag_status_does_not_require_a_magic_context_status_rpc(self):
        statuses = read_admission_tags(['lineage'], lambda _: {
            'provider_session': 'native-session',
            'runner': {'admission_tags': {'enabled': True, 'reason': 'enabled'}}})
        self.assertEqual(list(statuses.values()), [{'enabled': True, 'reason': 'enabled'}])

    def test_async_describe_receipt_preserves_bytes_without_a_sync_bundle(self):
        raw = b'{ "serializer_profiles" : ["anthropic-messages"], "majors": [] }'
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory) / 'describe.json'
            write_discovered_bundle(raw, output)
            self.assertEqual(output.read_bytes(), raw)
            self.assertIn('anthropic-messages', json.loads(output.read_bytes())['serializer_profiles'])
