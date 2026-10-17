"""Fast, model-free checks for row-log framing and the probe's isolation fences."""
import json
from pathlib import Path
import sqlite3
import tempfile
import unittest

from host import HERE
from process_guard import ProcessGroupManager, ensure_private_port  # pyright: ignore[reportMissingImports]
from probe import private_db
from rows import MIB, connect, export, insert


class RowLogTests(unittest.TestCase):
    def setUp(self):
        (HERE / "scratch").mkdir(exist_ok=True)
        self.temp = tempfile.TemporaryDirectory(dir=HERE / "scratch", prefix="unit-")
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.db = self.root / "opencode.db"
        with sqlite3.connect(self.db) as conn:
            conn.executescript("""
                CREATE TABLE session(id TEXT PRIMARY KEY,parent_id TEXT);
                CREATE TABLE message(id TEXT PRIMARY KEY,session_id TEXT,time_created INTEGER,data TEXT);
                CREATE TABLE part(id TEXT PRIMARY KEY,message_id TEXT,session_id TEXT,time_created INTEGER,data TEXT);
                CREATE TABLE todo(session_id TEXT,position INTEGER,content TEXT,PRIMARY KEY(session_id,position));
                INSERT INTO session VALUES ('root',NULL),('child','root'),('grandchild','child'),('unrelated',NULL);
                INSERT INTO message VALUES ('m','root',1,'{"role":"user"}');
                INSERT INTO part VALUES ('p','m','root',1,'{ "type": "text", "text": "original" }');
            """)

    def records(self, name):
        return [json.loads(line) for line in (self.root / name).read_bytes().splitlines()]

    def test_descendants_are_included_without_unrelated_root(self):
        result, _ = export(self.db, "root", self.root / "first")
        sessions = [row["key"] for row in self.records("first") if row["table"] == "session"]
        self.assertEqual(sessions, ["child", "grandchild", "root"])
        self.assertEqual(result["scanned_rows"], 5)

    def test_unchanged_export_is_empty_but_scans_all_rows(self):
        _, hashes = export(self.db, "root", self.root / "first")
        result, _ = export(self.db, "root", self.root / "second", hashes)
        self.assertEqual(result["scanned_rows"], 5)
        self.assertEqual(result["emitted_rows"], 0)
        self.assertEqual((self.root / "second").read_bytes(), b"")

    def test_incremental_preserves_stored_json_text(self):
        _, hashes = export(self.db, "root", self.root / "first")
        text = '{ "type": "text", "text": "same semantic value, different stored bytes" }'
        with connect(self.db) as conn:
            conn.execute("UPDATE part SET data=? WHERE id='p'", (text,))
        result, _ = export(self.db, "root", self.root / "second", hashes)
        self.assertEqual(result["emitted_rows"], 1)
        self.assertEqual(self.records("second")[0]["row"]["data"], text)

    def test_export_tombstone_for_deleted_part(self):
        _, hashes = export(self.db, "root", self.root / "first")
        with connect(self.db) as conn:
            conn.execute("DELETE FROM part WHERE id='p'")
        result, _ = export(self.db, "root", self.root / "second", hashes)
        self.assertEqual(result["emitted_rows"], 1)
        self.assertEqual(self.records("second"), [{"table": "part", "key": "p", "deleted": True}])

    def test_large_rows_reassemble_across_door_chunks(self):
        with connect(self.db) as conn:
            insert(conn, "part", {"id": "large", "message_id": "m", "session_id": "root", "time_created": 2,
                                   "data": json.dumps({"type": "text", "text": "é" * MIB}, ensure_ascii=False)})
        result, _ = export(self.db, "root", self.root / "first")
        raw = (self.root / "first").read_bytes()
        chunks = [raw[offset:offset + MIB] for offset in range(0, len(raw), MIB)]
        self.assertEqual(result["door_records_1mib"], 3)
        self.assertEqual(result["records_over_1mib"], 1)
        self.assertTrue(all(len(chunk) <= MIB for chunk in chunks))
        self.assertEqual(b"".join(chunks), raw)
        self.assertEqual(json.loads(b"".join(chunks).splitlines()[-1])["key"], "large")

    def test_todo_composite_key(self):
        with connect(self.db) as conn:
            insert(conn, "todo", {"session_id": "child", "position": 7, "content": "child todo"})
        export(self.db, "root", self.root / "first")
        self.assertEqual([row["key"] for row in self.records("first") if row["table"] == "todo"], [["child", 7]])

    def test_readonly_connection_cannot_write(self):
        with connect(self.db, readonly=True) as conn:
            with self.assertRaises(sqlite3.OperationalError):
                conn.execute("DELETE FROM session")

    def test_private_db_refuses_external_file_and_symlink(self):
        self.assertEqual(private_db(self.root, self.db), self.db)
        with self.assertRaises(ValueError):
            private_db(HERE.parent, self.db)
        link = self.root / "escape.db"
        link.symlink_to(Path(__file__).resolve())
        with self.assertRaises(ValueError):
            private_db(self.root, link)

    def test_private_port_guard_refuses_9999(self):
        with self.assertRaises(ValueError):
            ensure_private_port(9999)
        ensure_private_port(12345)

    def test_process_guard_refuses_operator_port_before_spawn(self):
        with ProcessGroupManager("agent-data-unit", private_dir=self.root) as guard:
            with self.assertRaises(ValueError):
                guard.start(["never-executed", str(self.root), "--port", "9999"], runtime_dir=self.root)
            self.assertFalse(guard.processes)


if __name__ == "__main__":
    unittest.main(verbosity=2)
