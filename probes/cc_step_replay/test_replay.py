"""Synthetic controls for the replay's raw-byte measurements; no corpus is needed."""
import unittest
import tempfile
from pathlib import Path
from replay import parse_spans, signed_blocks, m0_prefix, first_difference, marker_count, select_sessions, stage_bundle, stage_store, attachment_refusal, refusal_fingerprint


class WireMeasurements(unittest.TestCase):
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

    def test_provider_refusal_text_is_fingerprinted_not_exported(self):
        local = 'setup: raw_view: raw_view'
        self.assertEqual(refusal_fingerprint(local)['reason'], local)
        private = 'setup: provider_error: private source content'
        self.assertEqual(refusal_fingerprint(private)['reason'], 'provider_diagnostic_redacted')
        self.assertNotIn(private, str(refusal_fingerprint(private)))


if __name__ == '__main__':
    unittest.main()
