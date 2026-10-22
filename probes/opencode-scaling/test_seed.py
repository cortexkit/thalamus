#!/usr/bin/env python3
"""Unit tests for the scaling seeder. They need no OpenCode: `build` is driven against a
small stand-in executable that answers `--version` and imports the export into the same
three tables OpenCode's import writes."""

from __future__ import annotations

import json
import os
import sqlite3
import stat
import sys
import tempfile
import textwrap
import unittest
from contextlib import closing
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import seed  # noqa: E402


def load(profile: seed.Profile, project: str = "/p") -> list[dict]:
    _, stream, _ = seed.messages(profile, project)
    return list(stream)


def content(message: dict) -> dict:
    """A message with every id, time and session reference removed: what it says."""
    def strip(value):
        if isinstance(value, dict):
            return {k: strip(v) for k, v in value.items()
                    if k not in {"id", "sessionID", "messageID", "parentID", "time", "callID"}}
        if isinstance(value, list):
            return [strip(v) for v in value]
        return value
    return strip(message)


class ExportShape(unittest.TestCase):
    def test_counts_and_window(self):
        for n, w in [(2, 0), (10, 4), (300, 40), (1000, 200)]:
            profile = seed.Profile(n, w, seed=7)
            messages = load(profile)
            self.assertEqual(len(messages), n)
            window = seed.window_after_marker(messages)
            self.assertEqual(len(window), w, (n, w))
            self.assertTrue(all(not any(p["type"] == "compaction" for p in m["parts"]) for m in window))

    def test_marker_is_a_completed_compaction(self):
        messages = load(seed.Profile(60, 10, seed=3))
        user, summary = messages[48], messages[49]
        self.assertEqual(user["info"]["role"], "user")
        self.assertEqual([p["type"] for p in user["parts"]], ["compaction"])
        self.assertEqual(summary["info"]["parentID"], user["info"]["id"])
        self.assertTrue(summary["info"]["summary"])
        self.assertEqual(summary["info"]["finish"], "stop")
        self.assertNotIn("error", summary["info"])

    def test_bad_profiles_are_refused(self):
        for n, w in [(1, 0), (5, 4), (5, 1), (3, 0)]:
            with self.assertRaises(ValueError, msg=(n, w)):
                seed.Profile(n, w).check()

    def test_turns_are_finished_and_well_formed(self):
        messages = load(seed.Profile(2000, 300, seed=11))
        ids = [m["info"]["id"] for m in messages]
        self.assertEqual(len(set(ids)), len(ids))
        created = [m["info"]["time"]["created"] for m in messages]
        self.assertEqual(created, sorted(created))
        self.assertEqual(len(set(created)), len(created), "OpenCode orders by creation time")
        self.assertLess(created[-1], 1_900_000_000_000, "seeded messages must predate any run")
        parent = None
        for index, message in enumerate(messages):
            info = message["info"]
            part_ids = [p["id"] for p in message["parts"]]
            self.assertEqual(part_ids, sorted(part_ids), "OpenCode orders parts by id")
            self.assertTrue(all(p["messageID"] == info["id"] for p in message["parts"]))
            self.assertTrue(all(p["sessionID"] == info["sessionID"] for p in message["parts"]))
            if info["role"] == "user":
                self.assertIn("model", info)
                if index:
                    self.assertEqual(messages[index - 1]["info"].get("finish"), "stop",
                                     "every turn ends with a finished stop step")
                parent = info["id"]
                continue
            self.assertEqual(info["parentID"], parent)
            for key in ("modelID", "providerID", "mode", "agent", "path", "cost", "tokens", "finish"):
                self.assertIn(key, info)
            self.assertIn("completed", info["time"])
            types = [p["type"] for p in message["parts"]]
            self.assertEqual(types[0], "step-start")
            self.assertEqual(types[-1], "step-finish")
            self.assertEqual(message["parts"][-1]["reason"], info["finish"])
            if info["finish"] == "tool-calls":
                tools = [p for p in message["parts"] if p["type"] == "tool"]
                self.assertTrue(tools)
                for tool in tools:
                    state = tool["state"]
                    self.assertEqual(state["status"], "completed")
                    for key in ("input", "output", "title", "metadata", "time"):
                        self.assertIn(key, state)
        self.assertEqual(messages[-1]["info"]["role"], "assistant")
        self.assertEqual(messages[-1]["info"]["finish"], "stop")

    def test_mix_includes_reasoning_text_and_varied_tool_outputs(self):
        messages = load(seed.Profile(3000, 100, seed=5, large_every=200, large_bytes=50_000))
        parts = [p for m in messages for p in m["parts"]]
        kinds = {p["type"] for p in parts}
        self.assertTrue({"text", "reasoning", "tool", "step-start", "step-finish", "compaction"} <= kinds)
        sizes = [len(p["state"]["output"]) for p in parts if p["type"] == "tool"]
        self.assertGreater(len(sizes), 500)
        self.assertLess(min(sizes), 1_024)
        self.assertGreater(sum(1 for s in sizes if s > 6_144), 0)
        large = sum(1 for s in sizes if s == 50_000)
        self.assertGreaterEqual(large, len(sizes) // 200 - 1)
        self.assertGreater(large, 0)

    def test_window_content_does_not_depend_on_n(self):
        small = seed.window_after_marker(load(seed.Profile(400, 120, seed=9)))
        large = seed.window_after_marker(load(seed.Profile(5000, 120, seed=9)))
        self.assertEqual([content(m) for m in small], [content(m) for m in large])
        calls = [p["callID"] for m in small for p in m["parts"] if p["type"] == "tool"]
        self.assertEqual(calls, [p["callID"] for m in large for p in m["parts"] if p["type"] == "tool"])
        other = seed.window_after_marker(load(seed.Profile(400, 120, seed=10)))
        self.assertNotEqual([content(m) for m in small], [content(m) for m in other])

    def test_export_is_deterministic_and_valid_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            a, b = Path(tmp, "a.json"), Path(tmp, "b.json")
            first = seed.generate_export(seed.Profile(500, 50, seed=2), "/p", a)
            second = seed.generate_export(seed.Profile(500, 50, seed=2), "/p", b)
            self.assertEqual(first, {**second, "export_bytes": first["export_bytes"]})
            self.assertEqual(a.read_bytes(), b.read_bytes())
            data = json.loads(a.read_text())
            self.assertEqual(data["info"]["id"], first["session_id"])
            self.assertTrue(data["info"]["id"].startswith("ses_"))
            self.assertEqual(len(data["messages"]), 500)
            self.assertEqual(first["window"], 50)
            self.assertEqual(sum(len(m["parts"]) for m in data["messages"]), first["parts"])
            third = seed.generate_export(seed.Profile(500, 50, seed=3), "/p", b)
            self.assertNotEqual(first["export_sha256"], third["export_sha256"])

    def test_ids_follow_opencode_format(self):
        ids = seed.Ids(seed.random.Random(1))
        first = ids.make("msg", 1_735_689_600_000)
        second = ids.make("msg", 1_735_689_600_000)
        later = ids.make("msg", 1_735_689_600_001)
        for value in (first, second, later):
            self.assertRegex(value, r"^msg_[0-9a-f]{12}[0-9A-Za-z]{14}$")
        self.assertLess(first[:16], second[:16])
        self.assertLess(second[:16], later[:16])
        # identifier.ts encodes timestamp * 0x1000 + counter in the low 48 bits.
        self.assertEqual(int(first[4:16], 16), (1_735_689_600_000 * 0x1000 + 1) & 0xFFFFFFFFFFFF)
        descending = ids.make("ses", 1_735_689_600_000, descending=True)
        self.assertEqual(int(descending[4:16], 16),
                         ~(1_735_689_600_000 * 0x1000 + 1) & 0xFFFFFFFFFFFF)


FAKE_OPENCODE = textwrap.dedent("""\
    #!/usr/bin/env python3
    # Stands in for OpenCode: `--version`, and `import` into the tables OpenCode writes.
    import json, os, sqlite3, sys
    from pathlib import Path
    if sys.argv[1] == "--version":
        print("1.18.35"); sys.exit(0)
    assert sys.argv[1] == "import"
    for key in ("HOME", "XDG_DATA_HOME", "OPENCODE_CONFIG"):
        assert os.environ[key].startswith(os.environ["SEED_TEST_ROOT"]), key
    assert "SEED_TEST_LEAK" not in os.environ
    with open(os.environ.get("SEED_TEST_LOG"), "a") as log:
        log.write("import\\n")
    data = json.load(open(sys.argv[2]))
    folder = Path(os.environ["XDG_DATA_HOME"]) / "opencode"
    folder.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(folder / "opencode.db")
    db.execute("CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT, time_created INT, data TEXT)")
    db.execute("CREATE TABLE part(id TEXT PRIMARY KEY, message_id TEXT, session_id TEXT, data TEXT)")
    sid = data["info"]["id"]
    for m in data["messages"]:
        db.execute("INSERT INTO message VALUES (?,?,?,?)", (m["info"]["id"], sid, m["info"]["time"]["created"], "{}"))
        for p in m["parts"]:
            db.execute("INSERT INTO part VALUES (?,?,?,?)", (p["id"], m["info"]["id"], sid, "{}"))
    db.commit()
    print("Imported session: " + sid)
    """)


def opencode_tables(path: Path) -> sqlite3.Connection:
    """The three tables as OpenCode 1.18.35 declares them (packages/core/src/session/sql.ts)."""
    conn = sqlite3.connect(path)
    conn.executescript("""
        CREATE TABLE session(id TEXT PRIMARY KEY, title TEXT);
        CREATE TABLE message(id TEXT PRIMARY KEY, session_id TEXT NOT NULL,
            time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
        CREATE TABLE part(id TEXT PRIMARY KEY, message_id TEXT NOT NULL, session_id TEXT NOT NULL,
            time_created INTEGER NOT NULL, time_updated INTEGER NOT NULL, data TEXT NOT NULL);
    """)
    return conn


class Graft(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.seed_db = Path(self.tmp.name, "seed.db")
        self.live_db = Path(self.tmp.name, "live.db")
        with closing(opencode_tables(self.seed_db)) as conn:
            conn.execute("INSERT INTO session VALUES ('ses_seed', 'seed')")
            for i in range(5):
                conn.execute("INSERT INTO message VALUES (?, 'ses_seed', ?, ?, ?)",
                             (f"msg_{i}", 100 + i, 100 + i, json.dumps({"role": "user", "i": i})))
                conn.execute("INSERT INTO part VALUES (?, ?, 'ses_seed', ?, ?, ?)",
                             (f"prt_{i}", f"msg_{i}", 100 + i, 100 + i, json.dumps({"type": "text"})))
            conn.execute("INSERT INTO message VALUES ('msg_other', 'ses_other', 1, 1, '{}')")
            conn.commit()
        with closing(opencode_tables(self.live_db)) as conn:
            conn.execute("INSERT INTO session VALUES ('ses_live', 'live')")
            conn.execute("INSERT INTO message VALUES ('msg_live', 'ses_live', 5000, 5000, '{}')")
            conn.commit()

    def tearDown(self):
        self.tmp.cleanup()

    def test_copies_rows_under_the_live_session_unchanged(self):
        result = seed.graft(self.seed_db, self.live_db, "ses_seed", "ses_live")
        self.assertEqual((result["messages"], result["parts"]), (5, 5))
        with closing(sqlite3.connect(self.live_db)) as live, closing(sqlite3.connect(self.seed_db)) as source:
            copied = live.execute("SELECT id, time_created, time_updated, data FROM message "
                                  "WHERE session_id='ses_live' AND id != 'msg_live' ORDER BY id").fetchall()
            original = source.execute("SELECT id, time_created, time_updated, data FROM message "
                                      "WHERE session_id='ses_seed' ORDER BY id").fetchall()
            self.assertEqual(copied, original)
            parts = live.execute("SELECT id, message_id, session_id, data FROM part ORDER BY id").fetchall()
            self.assertEqual(parts, [(f"prt_{i}", f"msg_{i}", "ses_live", '{"type": "text"}') for i in range(5)])
            self.assertIsNone(live.execute("SELECT 1 FROM message WHERE id='msg_other'").fetchone())

    def test_refuses_history_newer_than_the_live_session(self):
        with closing(sqlite3.connect(self.live_db)) as conn:
            conn.execute("UPDATE message SET time_created=102")
            conn.commit()
        with self.assertRaisesRegex(RuntimeError, "older than the seeded"):
            seed.graft(self.seed_db, self.live_db, "ses_seed", "ses_live")

    def test_refuses_an_unknown_session_or_a_different_schema(self):
        with self.assertRaisesRegex(RuntimeError, "no session"):
            seed.graft(self.seed_db, self.live_db, "ses_seed", "ses_missing")
        with closing(sqlite3.connect(self.live_db)) as conn:
            conn.execute("ALTER TABLE part ADD COLUMN extra TEXT")
            conn.commit()
        with self.assertRaisesRegex(RuntimeError, "part table differs"):
            seed.graft(self.seed_db, self.live_db, "ses_seed", "ses_live")
        with closing(sqlite3.connect(self.live_db)) as conn:
            self.assertEqual(conn.execute("SELECT count(*) FROM message").fetchone()[0], 1,
                             "a refused graft left rows behind")


class BuildAndCache(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.root = Path(self.tmp.name).resolve() / "rig"
        self.binary = Path(self.tmp.name) / "opencode"
        self.binary.write_text(FAKE_OPENCODE)
        self.binary.chmod(self.binary.stat().st_mode | stat.S_IXUSR)
        self.log = Path(self.tmp.name) / "log"
        self.log.write_text("")
        os.environ["SEED_TEST_ROOT"] = str(self.root)
        os.environ["SEED_TEST_LOG"] = str(self.log)
        os.environ["SEED_TEST_LEAK"] = "operator value"

    def tearDown(self):
        for key in ("SEED_TEST_ROOT", "SEED_TEST_LOG", "SEED_TEST_LEAK"):
            os.environ.pop(key, None)
        self.tmp.cleanup()

    def test_build_imports_once_then_reuses_the_cache(self):
        # The stand-in reads these from the environment it is given, so pass them through
        # the allowlist for this test only.
        real = seed.private_env
        seed.private_env = lambda sandbox: {**real(sandbox),
                                            "SEED_TEST_ROOT": os.environ["SEED_TEST_ROOT"],
                                            "SEED_TEST_LOG": os.environ["SEED_TEST_LOG"]}
        try:
            profile = seed.Profile(200, 30, seed=4)
            first = seed.build(self.binary, self.root, profile)
            self.assertFalse(first["cached"])
            self.assertEqual(first["messages"], 200)
            self.assertEqual(first["window"], 30)
            self.assertEqual(first["database"], "data/opencode/opencode.db")
            second = seed.build(self.binary, self.root, profile)
            self.assertTrue(second["cached"])
            self.assertEqual(self.log.read_text().count("import"), 1)
            self.assertEqual(second["export_sha256"], first["export_sha256"])
            sandbox = seed.materialize(self.root, second)
            db = sandbox / second["database"]
            self.assertEqual(seed.count_rows(db, second["session_id"]), (200, second["parts"]))
            self.assertTrue((sandbox / "project" / ".git").is_dir())
            # A run's writes land in the copy, never in the cache.
            with closing(sqlite3.connect(db)) as conn:
                conn.execute("DELETE FROM part")
                conn.commit()
            cached = self.root / "cache" / second["key"] / "tree" / second["database"]
            self.assertEqual(seed.count_rows(cached, second["session_id"])[1], second["parts"])
            other = seed.build(self.binary, self.root, seed.Profile(200, 40, seed=4))
            self.assertNotEqual(other["key"], first["key"])
            self.assertEqual(self.log.read_text().count("import"), 2)
        finally:
            seed.private_env = real

    def test_private_env_carries_nothing_from_the_operator(self):
        os.environ["OPENCODE_CONFIG"] = "/operator/opencode.json"
        try:
            env = seed.private_env(self.root / "sandbox")
        finally:
            del os.environ["OPENCODE_CONFIG"]
        self.assertNotIn("SEED_TEST_LEAK", env)
        for key in ("HOME", "XDG_CONFIG_HOME", "XDG_DATA_HOME", "XDG_STATE_HOME",
                    "XDG_CACHE_HOME", "TMPDIR", "OPENCODE_CONFIG"):
            self.assertTrue(env[key].startswith(str(self.root / "sandbox")), key)

    def test_config_refuses_the_operator_port(self):
        with self.assertRaises(RuntimeError):
            seed.opencode_config(model_port=9999)
        config = seed.opencode_config(model_port=4321, plugin=Path("/x/plugin.mjs"))
        self.assertEqual(config["plugin"], ["file:///x/plugin.mjs"])
        self.assertEqual(config["provider"]["probe"]["options"]["baseURL"], "http://127.0.0.1:4321/v1")


if __name__ == "__main__":
    unittest.main()
