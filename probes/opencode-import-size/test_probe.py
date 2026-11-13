"""Tests of the measurement driver, not of OpenCode's implementation."""

import contextlib
import copy
import io
import json
import os
from pathlib import Path
import tempfile
import unittest

import probe


class PayloadTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(dir=os.environ["TMPDIR"])
        self.addCleanup(self.temp.cleanup)
        self.server = probe.Server("/not-executed", Path(self.temp.name) / "server")
        self.template = {
            "info": {"id": "ses_template", "location": {"directory": "/unused"}},
            "messages": [
                {"id": "msg_user", "type": "user", "text": "original", "time": {"created": 1}},
                {"id": "msg_assistant", "type": "assistant", "time": {"created": 2},
                 "content": [{"id": "call_original", "type": "tool",
                              "state": {"content": [{"type": "text", "text": "original"}]}}]},
            ],
        }

    def generate(self, count, **kwargs):
        with contextlib.redirect_stdout(io.StringIO()):
            path, sid, prefix = probe.payload(self.template, self.server, count, **kwargs)
        return json.loads(path.read_text()), sid, prefix

    def test_realistic_distribution_and_alternation(self):
        original = copy.deepcopy(self.template)
        body, sid, prefix = self.generate(200)
        messages = body["messages"]
        sizes = [len(json.dumps(message, separators=(",", ":")).encode()) for message in messages]
        self.assertEqual(sizes.count(1024), 195)
        self.assertEqual(sizes.count(200_000), 4)
        self.assertEqual(sizes.count(550_000), 1)
        self.assertEqual(len({message["id"] for message in messages}), 200)
        self.assertEqual([message["type"] for message in messages], ["user", "assistant"] * 100)
        self.assertEqual(messages[-1]["id"], f"msg_{prefix}00000199")
        self.assertEqual(messages[1]["content"][0]["time"]["completed"], 1794500000012)
        self.assertEqual(body["info"]["id"], sid)
        self.assertEqual(self.template, original)

    def test_second_import_uses_disjoint_ids_but_same_session(self):
        first, sid, _ = self.generate(2)
        second, second_sid, _ = self.generate(2, sid=sid, start=2)
        self.assertEqual(second_sid, sid)
        self.assertFalse({m["id"] for m in first["messages"]} & {m["id"] for m in second["messages"]})
        self.assertGreater(second["messages"][0]["time"]["created"], first["messages"][-1]["time"]["created"])

    def test_compact_profile_changes_bytes_not_message_count(self):
        body, _, _ = self.generate(60, profile="compact")
        self.assertEqual(len(body["messages"]), 60)
        self.assertTrue(all(len(json.dumps(m, separators=(",", ":")).encode()) == 700
                            for m in body["messages"]))


if __name__ == "__main__":
    unittest.main()
