"""Checks of the probe's own logic, with no OpenCode server: run with
`python3 -B -m unittest discover -s probes/opencode-row-move -p test_probe.py -v`."""

import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))
import rehearse  # noqa: E402
import standin  # noqa: E402

# The three tables the writer touches, as OpenCode 2.2.3 creates them (from its schema).
DDL = [
    """CREATE TABLE `project` (`id` text PRIMARY KEY)""",
    """CREATE TABLE `session_v2` (`id` text PRIMARY KEY, `project_id` text NOT NULL,
       `directory` text NOT NULL, `title` text,
       CONSTRAINT `fk` FOREIGN KEY (`project_id`) REFERENCES `project`(`id`) ON DELETE CASCADE)""",
    """CREATE TABLE `session_message` (`id` text PRIMARY KEY, `session_id` text NOT NULL,
       `type` text NOT NULL, `seq` integer NOT NULL, `time_created` integer NOT NULL,
       `time_updated` integer NOT NULL, `data` text NOT NULL,
       CONSTRAINT `fk_m` FOREIGN KEY (`session_id`) REFERENCES `session_v2`(`id`) ON DELETE CASCADE)""",
    """CREATE UNIQUE INDEX `session_message_session_seq_idx` ON `session_message` (`session_id`,`seq`)""",
    """CREATE TABLE `event_sequence` (`aggregate_id` text PRIMARY KEY, `seq` integer NOT NULL, `owner_id` text)""",
    """CREATE TABLE `session_part` (`message_id` text NOT NULL, `session_id` text NOT NULL)""",
    """CREATE TABLE `blob_ref` (`session_id` text NOT NULL, `hash` text NOT NULL)""",
    """CREATE TABLE `instruction_state` (`session_id` text PRIMARY KEY)""",
    """CREATE TABLE `instruction_entry` (`session_id` text NOT NULL)""",
    """CREATE TABLE `event` (`aggregate_id` text NOT NULL)""",
]
TEMPLATES = {
    "user": {"time": {"created": 1}, "text": "x"},
    "assistant": {"time": {"created": 1, "completed": 2}, "agent": "build",
                  "content": [{"type": "tool", "id": "c", "name": "bash", "executed": False,
                               "state": {"status": "completed", "input": {"command": "n"},
                                         "content": [{"type": "text", "text": "r"}]},
                               "time": {"created": 1}}]},
}


class WriterTest(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp())
        self.dest = self.tmp / "dest.db"
        with sqlite3.connect(self.dest) as connection:
            connection.execute("PRAGMA journal_mode=WAL")
            for sql in DDL:
                connection.execute(sql)
            connection.execute("INSERT INTO project VALUES ('p1')")
        self.source = rehearse.make_rows(self.tmp / "src.db", DDL[2], TEMPLATES, 11, "t")

    def write(self, **plan):
        plan = {"dest_db": str(self.dest), "source_db": str(self.source["path"]),
                "source_session": self.source["sid"], "session_id": "ses_moved", "batch": 4,
                "order": "session-last", "session_row": {"project_id": "p1", "directory": "/w",
                                                         "title": "t"}, **plan}
        path = self.tmp / "plan.json"
        path.write_text(json.dumps(plan))
        out = subprocess.run([sys.executable, "-B", str(HERE / "writer.py"), str(path)],
                             capture_output=True, text=True, env={**os.environ})
        self.assertEqual(out.returncode, 0, out.stdout + out.stderr)
        return [json.loads(line) for line in out.stdout.splitlines()]

    def rows(self):
        with sqlite3.connect(self.dest) as connection:
            return connection.execute("SELECT id, type, seq FROM session_message ORDER BY seq").fetchall()

    def test_marker_before_newest_takes_the_number_after_the_second_newest(self):
        marker_id = rehearse.marker_id(self.source, "before-newest", False)
        records = self.write(marker={"position": "before-newest", "checkpoint": 1,
                                     "model": rehearse.MARKER_MODEL, "summary": "S",
                                     "id": marker_id})
        rows = self.rows()
        self.assertEqual([r[2] for r in rows], list(range(12)))
        self.assertEqual(rows[10][:2], (marker_id, "compaction"))
        self.assertEqual(rows[11][0], self.source["ids"][-1])
        self.assertEqual([r[0] for r in rows], rehearse.expected_ids(
            self.source, "before-newest", False, marker_id))
        with sqlite3.connect(self.dest) as connection:
            data = json.loads(connection.execute("SELECT data FROM session_message WHERE id=?",
                                                 (marker_id,)).fetchone()[0])
            sequence = connection.execute("SELECT seq FROM event_sequence").fetchone()[0]
        self.assertEqual(data["metadata"]["cortexkit_checkpoint"]["through"], self.source["ids"][-2])
        self.assertNotIn("keepID", data["metadata"])
        self.assertEqual(sequence, 11)
        check = next(r for r in records if r["kind"] == "foreign_key_check")
        self.assertEqual(check["connection_foreign_keys"], 0)
        self.assertEqual(check["results"]["session_message"], [])

    def test_session_row_is_written_last_in_its_own_transaction(self):
        records = self.write()
        labels = [r["label"] for r in records if r["kind"] == "txn"]
        self.assertEqual(labels, ["session_message"] * 3 + ["event_sequence", "session_v2"])

    def test_omit_last_ends_the_sequence_at_the_row_before(self):
        self.write(omit_last=True)
        rows = self.rows()
        self.assertEqual(len(rows), 10)
        self.assertNotIn(self.source["ids"][-1], [r[0] for r in rows])
        with sqlite3.connect(self.dest) as connection:
            self.assertEqual(connection.execute("SELECT seq FROM event_sequence").fetchone()[0], 9)

    def test_refuses_a_destination_holding_one_of_the_ids(self):
        self.write()
        path = self.tmp / "plan.json"
        plan = json.loads(path.read_text())
        plan["session_id"] = "ses_other"
        path.write_text(json.dumps(plan))
        out = subprocess.run([sys.executable, "-B", str(HERE / "writer.py"), str(path)],
                             capture_output=True, text=True)
        self.assertEqual(out.returncode, 3)
        self.assertIn("message ids exist", out.stdout)


class StandInTest(unittest.TestCase):
    def test_digest_names_rows_in_request_order(self):
        body = {"messages": [{"role": "system", "content": "s"},
                             {"role": "user", "content": "ROW 0 user"},
                             {"role": "assistant", "content": None, "tool_calls": [{}]},
                             {"role": "tool", "content": [{"type": "text", "text": "ROW 1 tool"}]}]}
        self.assertEqual([d["row"] for d in standin.digest(body)], [None, 0, None, 1])

    def test_summary_request_is_recognised(self):
        body = {"messages": [{"role": "user", "content": "You MUST summarize the conversation above into"}]}
        self.assertTrue(standin.summary_requested(body))
        self.assertFalse(standin.summary_requested({"messages": [{"role": "user", "content": "hi"}]}))


if __name__ == "__main__":
    unittest.main()
