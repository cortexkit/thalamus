import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

from cache_attribution import inspect


class AttributionTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.captures = self.root / "captures"
        self.transforms = self.root / "transforms"
        self.captures.mkdir()
        self.transforms.mkdir()
        self.database = self.root / "store.db"
        self.session = "session_one"
        self.lineage = self.session + "␟42"
        self.fp = "a" * 64
        self.alert = {"exchange": "7", "session": self.session}
        self.write(self.captures / "7-req-meta.json", {
            "received_at_ms": 1000,
            "headers": [["x-claude-code-session-id", self.session]],
        })
        self.request = {"session_id": self.lineage, "full_array_fingerprint": self.fp,
                        "request_observed_at_ms": 999}
        self.write(self.transforms / (self.fp[:16] + ".request.json"), self.request)
        self.write(self.transforms / ("1010-" + self.fp[:16] + ".response.json"), {
            "full_array_fingerprint": self.fp, "materialize_reason": "lineage_descent"})
        self.write(self.transforms / ("1010-" + self.fp[:16] + ".meta.json"), {
            "conversation_key": self.lineage, "ts_ms": 1010, "full_array_fingerprint": self.fp})
        with sqlite3.connect(self.database) as conn:
            conn.execute("CREATE TABLE mc_pass_trace(session_id TEXT, scheduler_interesting_history TEXT)")

    @staticmethod
    def write(path, value):
        path.write_text(json.dumps(value))

    def run_probe(self):
        return inspect(self.captures, self.transforms, self.database, self.alert)

    def add_decision(self, lineage=None):
        with sqlite3.connect(self.database) as conn:
            conn.execute("INSERT INTO mc_pass_trace VALUES (?,?)", (
                lineage or self.lineage,
                json.dumps([{"request_observed_at_ms": 999, "full_array_fingerprint": self.fp,
                             "scheduler_decision": "Force85"}]),
            ))

    def test_exact_decision_join_does_not_grant_entitlement(self):
        self.add_decision()
        result = self.run_probe()
        self.assertEqual(result["decision"]["scheduler_decision"], "Force85")
        self.assertEqual(result["entitlement"], "requires_review")

    def test_absent_decision_is_explicit_and_request_still_matches(self):
        self.assertIsNone(self.run_probe()["decision"])

    def test_session_underscore_is_not_a_sql_wildcard(self):
        self.add_decision("sessionXone␟42")
        self.assertIsNone(self.run_probe()["decision"])

    def test_request_timestamp_mismatch_is_refused(self):
        self.add_decision()
        self.request["request_observed_at_ms"] = 1005
        self.write(self.transforms / (self.fp[:16] + ".request.json"), self.request)
        with self.assertRaisesRegex(ValueError, "timestamp"):
            self.run_probe()

    def test_multiple_responses_are_refused_not_arbitrarily_selected(self):
        self.add_decision()
        self.write(self.transforms / ("1011-" + self.fp[:16] + ".response.json"), {
            "full_array_fingerprint": self.fp})
        with self.assertRaisesRegex(ValueError, "found 2"):
            self.run_probe()


if __name__ == "__main__":
    unittest.main()
