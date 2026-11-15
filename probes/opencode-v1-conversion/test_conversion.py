"""Offline checks of the generator and the conversion model; no OpenCode binary.

Run on a build server: TMPDIR="$job" python3 -B -m unittest discover \
  -s probes/opencode-v1-conversion -p test_conversion.py -v
"""

import json
import os
from pathlib import Path
import sqlite3
import tempfile
import unittest

import conversion


class GeneratorTest(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory(dir=os.environ.get("TMPDIR"))
        self.path = Path(self.folder.name) / "source.db"

    def tearDown(self):
        self.folder.cleanup()

    def test_session_has_the_requested_size_ids_and_order(self):
        session = conversion.generate(self.path, 600, 3, 50, 1000, seed=1)
        db = sqlite3.connect(self.path)
        rows = db.execute("SELECT id, time_created, data FROM message WHERE session_id = ? "
                          "ORDER BY time_created, id", (session,)).fetchall()
        self.assertEqual(len(rows), 600)
        self.assertTrue(session.startswith("ses_"))
        self.assertTrue(all(r[0].startswith("msg_") and len(r[0]) == 30 for r in rows))
        # Ids ascend with time, as OpenCode's ascending ids do.
        self.assertEqual([r[0] for r in rows], sorted(r[0] for r in rows))
        self.assertEqual(db.execute("SELECT COUNT(*) FROM session").fetchone()[0], 4)
        self.assertEqual(db.execute("SELECT COUNT(*) FROM event").fetchone()[0], 1000)
        self.assertEqual(db.execute('SELECT COUNT(*) FROM "migration"').fetchone()[0], 47)
        # Message data holds no id or session id: those are columns in OpenCode 1.
        self.assertFalse(any("id" in json.loads(r[2]) or "sessionID" in json.loads(r[2]) for r in rows))
        db.close()

    def test_model_drops_unfinished_compaction_and_adds_rows(self):
        session = conversion.generate(self.path, 600, 0, 50, 0, seed=2)
        db = sqlite3.connect(self.path)
        messages = db.execute("SELECT id, session_id, time_created, time_updated, data FROM message").fetchall()
        parts = {}
        for row in db.execute("SELECT id, message_id, session_id, time_created, time_updated, data FROM part"):
            parts.setdefault(row[1], []).append(row)
        db.close()
        rows, _ = conversion.expected_rows(messages, parts)
        types = [r["type"] for r in rows]
        self.assertEqual(types.count("compaction"), 1)
        self.assertEqual([r["seq"] for r in rows], list(range(len(rows))))
        self.assertEqual(types[-1], "system")
        self.assertTrue(rows[-1]["data"]["text"].startswith("The available tools have changed."))
        source = {m[0] for m in messages}
        # The unfinished pair (user + summary) and the finished summary leave no row.
        dropped = source - {r["id"] for r in rows}
        self.assertEqual(len(dropped), 3)
        self.assertEqual(session[:4], "ses_")


if __name__ == "__main__":
    unittest.main()
