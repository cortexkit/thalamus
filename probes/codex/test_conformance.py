"""Fast checks that the offline conformance observer compares real wire inputs."""
from email.message import Message
import json
from pathlib import Path
import tempfile
import unittest

from conformance import Backend, changed, SECRET


class ConformanceTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.backend = Backend(Path(self.directory.name))
        self.addCleanup(self.directory.cleanup)
        self.addCleanup(self.backend.close)
        self.raw = b'{ "input": [] }'
        self.incoming = [("host", "127.0.0.1:1234"), ("authorization", "Bearer dummy"),
                         ("x-ck-instance", "launch"), ("session-id", "thread"),
                         ("content-type", "application/json")]
        self.backend.inputs.append({"sent_headers": self.incoming, "sent_raw": self.raw})
        self.outgoing = [("session-id", "thread"), ("content-type", "application/json"),
                         ("authorization", f"Bearer e30.eyJjaGF0Z3B0X2FjY291bnRfaWQiOiJhIn0.{SECRET}-v0"),
                         ("chatgpt-account-id", "a")]

    def record(self, headers=None, raw=None):
        class Request:
            path = "/backend-api/codex/responses"
            headers = Message()
        request = Request()
        for k, v in self.outgoing if headers is None else headers:
            request.headers[k] = v
        self.backend.record(request, self.raw if raw is None else raw)

    def test_exact_forwarding_records_no_secret(self):
        self.record()
        self.assertEqual(self.backend.errors, [])
        record = (Path(self.directory.name) / "upstream.jsonl").read_text()
        self.assertNotIn(SECRET, record)
        self.assertEqual(json.loads(record)["raw"].encode(), self.raw)

    def test_dummy_bearer_account_and_unplanned_headers_are_detected(self):
        for headers in [self.outgoing + [("authorization", "Bearer dummy")],
                        [(k, v) for k, v in self.outgoing if k != "chatgpt-account-id"],
                        self.outgoing + [("x-ck-instance", "launch")]]:
            with self.subTest(header_names=[k for k, _ in headers]):
                self.backend.errors.clear()
                self.record(headers=headers)
                self.assertTrue(self.backend.errors)

    def test_body_is_compared_as_bytes_not_json(self):
        self.record(raw=b'{"input":[]}')
        self.assertIn("forwarded body is not byte-identical", self.backend.errors)

    def test_passthrough_header_order_cannot_be_changed(self):
        self.record(headers=[self.outgoing[1], self.outgoing[0], *self.outgoing[2:]])
        self.assertIn("unplanned header diff", self.backend.errors)

    def test_lane_fault_does_not_hide_behind_the_dummy_key_rule(self):
        path, headers, raw = changed("/codex/v1/responses", self.incoming, self.raw, "claude-lane")
        self.assertEqual(path, "/v1/messages")
        self.assertEqual(raw, self.raw)
        self.assertNotIn("authorization", [k for k, _ in headers])
        self.assertIn(("x-ck-instance", "launch"), headers)

    def test_duplicate_fault_retains_header_multiplicity(self):
        _, headers, _ = changed("/codex/v1/responses", self.incoming, self.raw, "duplicate-token")
        self.assertEqual(headers.count(("x-ck-instance", "launch")), 2)


if __name__ == "__main__":
    unittest.main()
