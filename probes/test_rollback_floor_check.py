#!/usr/bin/env python3
"""Tests for rollback_floor_check.py against stand-in binaries and a real SQLite store."""
from __future__ import annotations

import io
import json
import os
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import rollback_floor_check as probe  # noqa: E402

EXECUTABLE_WRITER = Path(__file__).resolve().parents[1] / "tests/support/executable.sh"

class RollbackFloorCheck(unittest.TestCase):
    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.root = Path(self.dir.name)

    def tearDown(self) -> None:
        self.dir.cleanup()

    def store(self, versions: dict[str, int]) -> str:
        path = self.root / "store.db"
        conn = sqlite3.connect(path)
        conn.execute("CREATE TABLE cortexkit_schema_version (namespace TEXT, version INTEGER)")
        for namespace, top in versions.items():
            for version in range(1, top + 1):
                conn.execute(
                    "INSERT INTO cortexkit_schema_version VALUES (?, ?)", (namespace, version)
                )
        conn.commit()
        conn.close()
        return str(path)

    def binary(self, name: str, chains: dict[str, int] | None) -> str:
        """A stand-in ck-thalamus. None stands for a build that predates the flag."""
        path = self.root / name
        if chains is None:
            body = 'echo "unrecognised argument --migration-chains" >&2; exit 1'
        else:
            body = f"echo '{json.dumps(chains)}'"
        subprocess.run(
            ["/bin/sh", str(EXECUTABLE_WRITER), str(path)],
            input=f"#!/bin/sh\n{body}\n".encode(), check=True,
        )
        return str(path)

    def run_probe(self, *argv: str) -> tuple[int, str]:
        out = io.StringIO()
        with redirect_stdout(out):
            code = probe.main(list(argv))
        return code, out.getvalue()

    PRODUCTION = {"mid": 4, "deferred_commands": 2, "descent_edges": 1, "d5_gateway": 2}

    def test_boolean_migration_versions_are_refused(self) -> None:
        for value in (True, False):
            with self.subTest(value=value):
                staged = self.binary("staged", {"numeric": 1, "boolean": value})
                with self.assertRaisesRegex(probe.CannotMeasure, "not namespace -> version"):
                    probe.binary_chains(staged)

    def window(self, store: str, first: int) -> None:
        with sqlite3.connect(store) as conn:
            conn.executescript("CREATE TABLE harness_runner_window(session_ref TEXT,lineage TEXT,first_ordinal INTEGER); CREATE TABLE harness_runner_lineage(session_ref TEXT,lineage TEXT,entry_count INTEGER);")
            conn.execute("INSERT INTO harness_runner_window VALUES ('s','l',?)", (first,))
            conn.execute("INSERT INTO harness_runner_lineage VALUES ('s','l',20)")

    def test_pruned_runner_window_refuses_a_pre_window_rollback(self) -> None:
        store = self.store({"harness_runner": 7, "runner_window": 1})
        self.window(store, 10)
        staged = self.binary("staged", {"harness_runner": 7, "runner_window": 1})
        rollback = self.binary("rollback-05986fc95", {"harness_runner": 7})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("rollback_runner_window_unsupported", out)
        supported = self.binary("rollback-window", {"harness_runner": 7, "runner_window": 1})
        code, out = self.run_probe("--staged", staged, "--rollback", supported, "--store", store)
        self.assertEqual(code, 0, out)
        code, out = self.run_probe("--staged", staged, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("rollback_runner_window_unsupported", out)

    def test_an_open_move_with_sealed_parts_refuses_a_build_without_them(self) -> None:
        store = self.store({"thalamus_closed_parts": 1})
        with sqlite3.connect(store) as conn:
            conn.execute("CREATE TABLE harness_runner_sealed_move(cut_id TEXT, left_at INTEGER)")
            conn.execute("INSERT INTO harness_runner_sealed_move VALUES ('done', 5)")
        knows = self.binary("knows", {"thalamus_closed_parts": 1})
        older = self.binary("older", {"thalamus_ledger": 1})
        code, out = self.run_probe("--staged", knows, "--rollback", older, "--store", store)
        self.assertEqual(code, 0, out)
        with sqlite3.connect(store) as conn:
            conn.execute("INSERT INTO harness_runner_sealed_move VALUES ('open', NULL)")
        code, out = self.run_probe("--staged", knows, "--rollback", older, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("REFUSAL thalamus_closed_parts 1 rollback_sealed_move_unsupported", out)
        code, out = self.run_probe("--staged", older, "--rollback", knows, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("REFUSAL thalamus_closed_parts 1 staged_sealed_move_unsupported", out)
        code, out = self.run_probe("--staged", knows, "--rollback", knows, "--store", store)
        self.assertEqual(code, 0, out)

    def test_unpruned_runner_window_keeps_the_old_rollback(self) -> None:
        store = self.store({"harness_runner": 7, "runner_window": 1})
        self.window(store, 0)
        staged = self.binary("staged", {"harness_runner": 7, "runner_window": 1})
        rollback = self.binary("rollback-05986fc95", {"harness_runner": 7})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)

    def test_import_work_blocks_only_a_build_that_cannot_finish_it(self) -> None:
        chain = "thalamus_import_deletion"
        store = self.store({"thalamus": 1})
        knows = self.binary("knows", {"thalamus": 1, chain: 1})
        older = self.binary("older", {"thalamus": 1})

        def place(staged: str, rollback: str) -> tuple[int, str]:
            return self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)

        code, out = place(knows, older)
        self.assertEqual(code, 0, out)
        with sqlite3.connect(store) as conn:
            conn.executescript("""
                INSERT INTO cortexkit_schema_version VALUES ('thalamus_import_deletion',1);
                CREATE TABLE thalamus_import_claim(harness TEXT, session TEXT, phase TEXT);
                CREATE TABLE thalamus_import_preparation(harness TEXT, session TEXT, state TEXT);
                CREATE TABLE thalamus_import_deletion(harness TEXT, session TEXT);
                CREATE TABLE thalamus_import_pending_release(session_ref_new TEXT);
                INSERT INTO thalamus_import_deletion VALUES ('pi','repeat'), ('opencode2','repeat');
                INSERT INTO thalamus_import_claim VALUES ('pi','repeat','installed'), ('pi','first','claimed');
                INSERT INTO thalamus_import_preparation VALUES ('pi','repeat','claimed');
            """)
        code, out = place(knows, older)
        self.assertEqual(code, 0, out)
        with sqlite3.connect(store) as conn:
            conn.execute("UPDATE thalamus_import_claim SET phase='prepared' WHERE session='repeat'")
            conn.execute("INSERT INTO thalamus_import_preparation VALUES ('opencode2','repeat','ready')")
            conn.execute("INSERT INTO thalamus_import_pending_release VALUES ('released')")
        code, out = place(knows, older)
        self.assertEqual(code, 1, out)
        self.assertIn("REFUSAL thalamus_import_deletion 1 rollback_import_work_unsupported", out)
        self.assertIn("2 open re-import(s) and 1 owed release(s)", out)
        code, out = place(older, knows)
        self.assertEqual(code, 1, out)
        self.assertIn("staged_import_work_unsupported", out)
        code, out = place(knows, knows)
        self.assertEqual(code, 0, out)

        with sqlite3.connect(store) as conn:
            conn.execute("DROP TABLE thalamus_import_pending_release")
        code, out = place(knows, older)
        self.assertEqual(code, 2, out)
        self.assertIn("COULD NOT MEASURE", out)

    def test_a_pre_window_staged_build_cannot_open_pruned_sessions(self) -> None:
        store = self.store({"harness_runner": 7, "runner_window": 1})
        self.window(store, 10)
        staged = self.binary("staged", {"harness_runner": 7})
        rollback = self.binary("rollback-window", {"harness_runner": 7, "runner_window": 1})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("staged_runner_window_unsupported", out)

    def test_the_squashed_ledger_can_open_a_pruned_window(self) -> None:
        store = self.store({"harness_runner": 8, "runner_window": 3})
        self.window(store, 10)
        staged = self.binary("squash", {"thalamus": 1, "thalamus_high_water": 1, "thalamus_ledger": 1})
        rollback = self.binary("squash-point", {"harness_runner": 8, "runner_window": 3})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("SAFE", out)
        code, out = self.run_probe("--staged", rollback, "--rollback", staged, "--store", store)
        self.assertEqual(code, 0, out)

        unsupported = self.binary("pre-window", {"harness_runner": 8})
        code, out = self.run_probe("--staged", unsupported, "--rollback", unsupported, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("staged_runner_window_unsupported", out)
        self.assertIn("rollback_runner_window_unsupported", out)

    def test_equal_chains_plus_a_new_one_are_safe(self) -> None:
        store = self.store(self.PRODUCTION)
        staged = self.binary(
            "staged", {"mid": 4, "deferred_commands": 2, "descent_edges": 1, "hook_cut": 1}
        )
        code, out = self.run_probe("--staged", staged, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("hook_cut: staged 1, not in store (new chain", out)
        self.assertIn("d5_gateway: store 2, not applied by staged (leftover", out)

    def test_the_steer_ledger_chain_is_new_and_safe_beside_the_applied_chains(self) -> None:
        # The build that adds the steer ledger leaves every chain the store holds where it
        # is and adds one of its own, which a rollback binary ignores.
        store = self.store({"mid": 4, "deferred_commands": 2, "descent_edges": 1, "hook_cut": 1})
        staged = self.binary(
            "staged",
            {
                "mid": 4,
                "deferred_commands": 2,
                "descent_edges": 1,
                "hook_cut": 1,
                "steer_ledger": 1,
            },
        )
        code, out = self.run_probe("--staged", staged, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("steer_ledger: staged 1, not in store (new chain", out)
        self.assertIn("hook_cut: staged 1 = store 1", out)

    def test_the_signed_floor_chain_is_new_and_safe_beside_the_applied_chains(self) -> None:
        # The build that keeps each session's signed floor in a table of its own adds one
        # chain, which a rollback binary ignores, and moves no chain the store holds.
        store = self.store(self.STAGED_HARNESS)
        staged = self.binary("signed-floor", {**self.STAGED_HARNESS, "runner_signed_floor": 1})
        rollback = self.binary("rollback", self.STAGED_HARNESS)
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("runner_signed_floor: staged 1, not in store (new chain", out)

    def test_raising_a_chain_the_store_holds_is_refused(self) -> None:
        # A new build that raises the `mid` chain from 4 to 5, which the store's rollback
        # binary stops short of: the case that once left production refusing every turn.
        store = self.store(self.PRODUCTION)
        staged = self.binary("staged", {"mid": 5, "deferred_commands": 2, "descent_edges": 1})
        code, out = self.run_probe("--staged", staged, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("mid: staged build migrates 4 -> 5", out)

    def test_harness_delete_namespace_is_ignored_by_rollback(self) -> None:
        store = self.store({"harness_ledger": 5, "harness_delete": 1})
        staged = self.binary("staged-harness", {"harness_ledger": 5, "harness_delete": 1})
        rollback = self.binary("rollback-harness", {"harness_ledger": 5})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("harness_delete", out)

    def test_landed_receipt_text_index_keeps_the_previous_rollback_floor(self) -> None:
        previous = {"harness_ledger": 5, "harness_delivery_handed": 1}
        current = {**previous, "harness_delivery_landed_text": 1}
        staged = self.binary("staged-harness", current)
        rollback = self.binary("rollback-harness", previous)
        for versions in (previous, current):
            with self.subTest(versions=versions):
                path = self.root / "store.db"
                path.unlink(missing_ok=True)
                code, out = self.run_probe(
                    "--staged", staged, "--rollback", rollback, "--store", self.store(versions)
                )
                self.assertEqual(code, 0, out)
                self.assertIn("harness_delivery_landed_text: staged 1", out)

    def test_harness_open_namespace_preserves_deployed_rollback_floor(self) -> None:
        store = self.store({"harness_ledger": 5, "harness_delete": 1, "harness_open": 1})
        staged = self.binary("staged-harness", {"harness_ledger": 5, "harness_delete": 1, "harness_open": 1})
        rollback = self.binary("rollback-harness", {"harness_ledger": 5, "harness_delete": 1})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("harness_open", out)

    def test_harness_shim_namespace_is_a_new_chain_rollback_ignores(self) -> None:
        # The first build with the shim journal meets a store that has never held it.
        store = self.store({"harness_ledger": 5, "harness_delete": 1, "harness_open": 1})
        staged = self.binary(
            "staged-harness",
            {"harness_ledger": 5, "harness_delete": 1, "harness_open": 1, "harness_shim": 1},
        )
        rollback = self.binary(
            "rollback-harness", {"harness_ledger": 5, "harness_delete": 1, "harness_open": 1}
        )
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("harness_shim: staged 1, not in store (new chain", out)

    # The deployed 38f67de9 harness has no runner namespace. Runner-system storage is v2 of
    # harness_runner, so the deployed build treats it as an unknown leftover when reopening.
    DEPLOYED_HARNESS = {"harness_ledger": 5, "harness_ui": 1, "harness_user_bridge": 1}
    # This build keeps runner-system v2 and leaves the removed user-bridge rows untouched.
    STAGED_HARNESS = {
        "harness_ledger": 5,
        "harness_ui": 1,
        "harness_delete": 1,
        "harness_open": 1,
        "harness_runner": 2,
        "harness_shim": 1,
        "runner_uploads": 1,
        "runner_media": 1,
    }

    def test_harness_runner_namespace_places_over_the_deployed_build(self) -> None:
        store = self.store(self.DEPLOYED_HARNESS)
        staged = self.binary("staged-harness", self.STAGED_HARNESS)
        rollback = self.binary("rollback-harness", self.DEPLOYED_HARNESS)
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("harness_runner: staged 2, not in store (new chain, rollback ignores it)", out)
        self.assertIn("runner_uploads: staged 1, not in store (new chain, rollback ignores it)", out)
        self.assertIn("runner_media: staged 1, not in store (new chain, rollback ignores it)", out)
        self.assertIn("harness_user_bridge: store 1, not applied by staged (leftover, ignored)", out)

    def test_deployed_build_still_opens_a_store_the_runner_build_migrated(self) -> None:
        store = self.store(self.STAGED_HARNESS)
        deployed = self.binary("deployed-harness", self.DEPLOYED_HARNESS)
        code, out = self.run_probe("--staged", deployed, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("harness_runner: store 2, not applied by staged (leftover, ignored)", out)
        self.assertIn("runner_uploads: store 1, not applied by staged (leftover, ignored)", out)
        self.assertIn("runner_media: store 1, not applied by staged (leftover, ignored)", out)
        self.assertIn("harness_shim: store 1, not applied by staged (leftover, ignored)", out)
        self.assertIn("harness_user_bridge: staged 1, not in store (new chain, rollback ignores it)", out)

    def test_runner_v1_is_not_a_rollback_for_runner_v2(self) -> None:
        store = self.store({**self.STAGED_HARNESS, "harness_runner": 1})
        staged = self.binary("runner-v2", self.STAGED_HARNESS)
        rollback = self.binary("runner-v1", {**self.STAGED_HARNESS, "harness_runner": 1})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("harness_runner: staged build migrates 1 -> 2", out)

    def test_runner_v2_rollback_opens_its_own_store(self) -> None:
        store = self.store(self.STAGED_HARNESS)
        staged = self.binary("runner-v2", self.STAGED_HARNESS)
        rollback = self.binary("rollback-v2", self.STAGED_HARNESS)
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)

    def test_old_rollback_falls_back_to_the_store_and_still_refuses(self) -> None:
        store = self.store(self.PRODUCTION)
        staged = self.binary("staged", {"mid": 5, "deferred_commands": 2, "descent_edges": 1})
        rollback = self.binary("rollback", None)
        code, out = self.run_probe(
            "--staged", staged, "--store", store, "--rollback", rollback,
            "--rollback-predates-chains",
        )
        self.assertEqual(code, 1, out)
        self.assertIn("rollback cannot report its chains", out)
        self.assertIn("REFUSAL mid 5 rollback_unknown", out.splitlines())

    def test_a_rollback_that_cannot_be_measured_is_not_an_old_build(self) -> None:
        store = self.store(self.PRODUCTION)
        staged = self.binary("staged", self.PRODUCTION)
        missing = str(self.root / "no-such-rollback")
        old = self.binary("rollback", None)
        for rollback in (missing, old):
            code, out = self.run_probe("--staged", staged, "--store", store, "--rollback", rollback)
            self.assertEqual(code, 2, out)
            self.assertIn("COULD NOT MEASURE", out)
            self.assertNotIn("SAFE", out)

    def test_the_predates_flag_restores_the_store_fallback_and_says_so(self) -> None:
        store = self.store(self.PRODUCTION)
        staged = self.binary("staged", self.PRODUCTION)
        rollback = self.binary("rollback", None)
        code, out = self.run_probe(
            "--staged", staged, "--store", store, "--rollback", rollback,
            "--rollback-predates-chains",
        )
        self.assertEqual(code, 0, out)
        self.assertIn("--rollback-predates-chains was given", out)
        self.assertIn("SAFE", out)

    def test_each_refusal_prints_one_machine_matchable_line(self) -> None:
        store = self.store({"mid": 4, "harness_runner": 3, "d5_gateway": 2})
        staged = self.binary("staged", {"mid": 5, "harness_runner": 2, "d5_gateway": 2})
        rollback = self.binary("rollback", {"mid": 4, "harness_runner": 3, "d5_gateway": 2})
        code, out = self.run_probe("--staged", staged, "--store", store, "--rollback", rollback)
        self.assertEqual(code, 1, out)
        refusals = [line for line in out.splitlines() if line.startswith("REFUSAL ")]
        self.assertEqual(refusals, [
            "REFUSAL harness_runner 3 staged_below_store",
            "REFUSAL mid 5 rollback_below_staged",
        ])
        # The machine lines follow every human line.
        self.assertEqual(out.splitlines()[-2:], refusals)

    def test_runner_compaction_namespace_is_a_new_chain_rollback_ignores(self) -> None:
        store = self.store({"runner_tags": 1})
        staged = self.binary("staged-runner", {"runner_tags": 1, "runner_compaction": 1})
        rollback = self.binary("rollback-runner", {"runner_tags": 1})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("runner_compaction: staged 1, not in store (new chain", out)
        with sqlite3.connect(store) as conn:
            conn.execute("INSERT INTO cortexkit_schema_version VALUES ('runner_compaction', 1)")
        code, out = self.run_probe("--staged", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("runner_compaction: store 1, not applied by staged (leftover", out)

    def test_gateway_runner_tags_are_a_new_chain_rollback_ignores(self) -> None:
        store = self.store({"mid": 4, "cc_step_state": 7})
        staged = self.binary("staged-gateway", {"mid": 4, "cc_step_state": 7, "runner_tags": 1})
        rollback = self.binary("rollback-gateway", {"mid": 4, "cc_step_state": 7})
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("runner_tags: staged 1, not in store (new chain", out)
        with sqlite3.connect(store) as conn:
            conn.execute("INSERT INTO cortexkit_schema_version VALUES ('runner_tags', 1)")
        code, out = self.run_probe("--staged", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("runner_tags: store 1, not applied by staged (leftover", out)

    def test_async_gateway_namespaces_preserve_564b907_rollback_floor(self) -> None:
        deployed = {"mid": 4, "deferred_commands": 2, "descent_edges": 1}
        additions = {
            "cc_step_state": 8,
            "runner_tags": 1,
            "runner_compaction": 1,
            "cc_async_compaction": 2,
            "cc_reminders": 1,
            "cc_usage_token_ratio": 1,
        }
        staged = self.binary("async-gateway", {**deployed, **additions})
        rollback = self.binary("gateway-564b907", deployed)
        store = self.store(deployed)
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        for namespace in additions:
            self.assertIn(f"{namespace}: staged {additions[namespace]}, not in store (new chain", out)
        with sqlite3.connect(store) as conn:
            for namespace, top in additions.items():
                for version in range(1, top + 1):
                    conn.execute(
                        "INSERT INTO cortexkit_schema_version VALUES (?, ?)", (namespace, version)
                    )
        code, out = self.run_probe("--staged", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        for namespace in additions:
            self.assertIn(f"{namespace}: store {additions[namespace]}, not applied by staged (leftover", out)
    def test_high_water_namespace_is_a_new_chain_rollback_ignores(self) -> None:
        # The first build with the restore-rewind check adds its own namespace beside the
        # runner chains it protects. A rollback that predates it ignores the namespace,
        # and the check's own build still opens a store a rollback kept writing to.
        before = {"runner_tags": 1, "runner_compaction": 1}
        store = self.store(before)
        staged = self.binary("staged-high-water", {**before, "high_water": 1})
        rollback = self.binary("rollback-runner", before)
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("high_water: staged 1, not in store (new chain", out)
        with sqlite3.connect(store) as conn:
            conn.execute("INSERT INTO cortexkit_schema_version VALUES ('high_water', 1)")
        code, out = self.run_probe("--staged", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("high_water: store 1, not applied by staged (leftover", out)
        code, out = self.run_probe("--staged", staged, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("high_water: staged 1 = store 1", out)

    def test_restart_survival_namespaces_are_new_chains_rollback_ignores(self) -> None:
        # Restart survival keeps request-id answers and the host messages a restored store
        # lacked in namespaces of their own. A build before them places over a store that
        # holds them, and they place over a store that doesn't.
        before = {"harness_runner": 8, "runner_tool_calls": 1, "high_water": 1}
        added = {"runner_request_answers": 1, "runner_restore_calls": 1}
        store = self.store(before)
        staged = self.binary("staged-restart-survival", {**before, **added})
        rollback = self.binary("rollback-before-restart-survival", before)
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        for namespace in added:
            self.assertIn(f"{namespace}: staged 1, not in store (new chain", out)
        with sqlite3.connect(store) as conn:
            for namespace in added:
                conn.execute("INSERT INTO cortexkit_schema_version VALUES (?, 1)", (namespace,))
        code, out = self.run_probe("--staged", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        for namespace in added:
            self.assertIn(f"{namespace}: store 1, not applied by staged (leftover", out)

    def test_a_rollback_that_reaches_the_new_version_makes_it_safe(self) -> None:
        store = self.store(self.PRODUCTION)
        staged = self.binary("staged", {"mid": 5, "deferred_commands": 2, "descent_edges": 1})
        rollback = self.binary("rollback", {"mid": 5, "deferred_commands": 2, "descent_edges": 1})
        code, out = self.run_probe("--staged", staged, "--store", store, "--rollback", rollback)
        self.assertEqual(code, 0, out)
        self.assertIn("rollback applies 5: safe", out)

    def test_submit_call_indexes_preserve_the_main_store_rollback_floor(self) -> None:
        before = {"thalamus": 1, "thalamus_ledger": 1, "thalamus_high_water": 1}
        chain = "thalamus_submit_call_index"
        store = self.store(before)
        staged = self.binary("staged-submit-call-index", {**before, chain: 1})
        rollback = self.binary("rollback-before-submit-call-index", before)
        code, out = self.run_probe("--staged", staged, "--rollback", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn(f"{chain}: staged 1, not in store (new chain", out)

        with sqlite3.connect(store) as conn:
            conn.execute("INSERT INTO cortexkit_schema_version VALUES (?, 1)", (chain,))
        code, out = self.run_probe("--staged", rollback, "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn(f"{chain}: store 1, not applied by staged (leftover", out)

    def test_a_staged_build_below_the_store_is_refused(self) -> None:
        store = self.store(self.PRODUCTION)
        staged = self.binary("staged", {"mid": 3, "deferred_commands": 2, "descent_edges": 1})
        code, out = self.run_probe("--staged", staged, "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("mid: staged build ends at 3 but the store is at 4", out)

    def test_a_staged_build_without_the_flag_cannot_be_measured(self) -> None:
        store = self.store(self.PRODUCTION)
        staged = self.binary("staged", None)
        code, out = self.run_probe("--staged", staged, "--store", store)
        self.assertEqual(code, 2, out)

    def test_an_empty_or_missing_store_cannot_be_measured(self) -> None:
        staged = self.binary("staged", {"mid": 4})
        code, out = self.run_probe("--staged", staged, "--store", self.store({}))
        self.assertEqual(code, 2, out)
        code, out = self.run_probe("--staged", staged, "--store", str(self.root / "absent.db"))
        self.assertEqual(code, 2, out)

    def test_the_store_is_opened_read_only(self) -> None:
        path = self.store(self.PRODUCTION)
        before = os.stat(path).st_mtime_ns
        self.run_probe("--staged", self.binary("staged", self.PRODUCTION), "--store", path)
        self.assertEqual(os.stat(path).st_mtime_ns, before)
        self.assertFalse(Path(path + "-wal").exists())

    def test_the_store_named_is_the_one_that_is_read(self) -> None:
        # What each name means as a part of a URI, beside the file it names.
        for name, other in (("copy%20one", "copy one"), ("copy#two", "copy")):
            for folder, chains in ((name, {"mid": 9}), (other, {"mid": 4})):
                (self.root / folder).mkdir(exist_ok=True)
                os.replace(self.store(chains), self.root / folder / "store.db")
            before = sorted(self.root.rglob("*"))
            code, out = self.run_probe(
                "--staged", self.binary("staged", {"mid": 4}),
                "--store", str(self.root / name / "store.db"),
            )
            self.assertEqual(code, 1, out)
            self.assertEqual(sorted(p for p in self.root.rglob("*") if p.name != "staged"),
                             [p for p in before if p.name != "staged"])

    def wal_copy(self) -> str:
        """A store in WAL journal mode, closed so neither -wal nor -shm remains.

        That is what `sqlite3 store.db ".backup copy.db"` leaves for the live store.
        """
        path = self.store(self.PRODUCTION)
        conn = sqlite3.connect(path)
        self.assertEqual(conn.execute("PRAGMA journal_mode=WAL").fetchone()[0], "wal")
        conn.close()
        self.assertFalse(Path(path + "-wal").exists())
        self.assertFalse(Path(path + "-shm").exists())
        return path

    def test_a_wal_mode_backup_without_shm_is_read(self) -> None:
        path = self.wal_copy()
        # Whether a plain read-only open of such a copy fails depends on the SQLite
        # build: it fails on macOS, where deploys run, and succeeds on the Linux CI
        # runner. Either way the probe must measure the copy; where the plain open
        # fails, it must have taken the immutable read.
        try:
            probe.read_versions(probe.store_uri(path))
            plain_open_fails = False
        except sqlite3.Error:
            plain_open_fails = True
        for name in ("-shm", "-wal"):
            Path(path + name).unlink(missing_ok=True)
        code, out = self.run_probe(
            "--staged", self.binary("staged", self.PRODUCTION), "--store", path
        )
        self.assertEqual(code, 0, out)
        if plain_open_fails:
            self.assertIn("read as immutable", out)

    def test_versions_still_in_the_wal_are_read(self) -> None:
        # An immutable read ignores the -wal file, so a copy whose newest version is
        # only in its WAL must be read through the WAL, never as immutable.
        path = self.wal_copy()
        writer = sqlite3.connect(path)
        writer.execute("PRAGMA wal_autocheckpoint=0")
        writer.execute("INSERT INTO cortexkit_schema_version VALUES ('mid', 5)")
        writer.commit()
        copy_dir = self.root / "copy"
        copy_dir.mkdir()
        for suffix in ("", "-wal"):
            Path(str(copy_dir / "store.db") + suffix).write_bytes(
                Path(path + suffix).read_bytes()
            )
        writer.close()
        copy = str(copy_dir / "store.db")
        staged = dict(self.PRODUCTION, mid=5)
        code, out = self.run_probe("--staged", self.binary("staged", staged), "--store", copy)
        self.assertEqual(code, 0, out)
        self.assertIn("mid: staged 5 = store 5", out)
        self.assertNotIn("read as immutable", out)

    HARNESS = {"harness_ledger": 5, "harness_delete": 1, "harness_open": 1}

    def adopt(self, applied: int, records: int | None) -> str:
        """A harness store that has applied `applied` journaled removals, with a journal of
        `records` records beside it (None: no journal)."""
        path = self.store(self.HARNESS)
        conn = sqlite3.connect(path)
        conn.execute(
            "CREATE TABLE cortexkit_removals (id INTEGER PRIMARY KEY CHECK (id = 1), "
            "applied_removal_seq INTEGER NOT NULL)"
        )
        conn.execute("INSERT INTO cortexkit_removals VALUES (1, ?)", (applied,))
        conn.commit()
        conn.close()
        if records is not None:
            journal = self.root / "removals" / "journal"
            journal.parent.mkdir()
            lines = ['{"format":1,"owner":{"module_id":"thalamus-harness","storage_namespace":"default"}}']
            lines += [
                f'{{"seq":{seq},"kind":"head_backup_stream","ids":["r{seq}"],"at_ms":0,"crc":"00000000"}}'
                for seq in range(1, records + 1)
            ]
            journal.write_text("\n".join(lines) + "\n")
        return path

    def test_a_store_without_a_journal_says_so(self) -> None:
        store = self.store(self.HARNESS)
        code, out = self.run_probe("--staged", self.binary("staged", self.HARNESS), "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("removals journal: none", out)

    def test_an_adopted_journal_is_reported_with_what_a_rollback_means(self) -> None:
        store = self.adopt(applied=2, records=2)
        code, out = self.run_probe("--staged", self.binary("staged", self.HARNESS), "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("removals journal: 2 records, store applied 2", out)
        self.assertIn("before 0.4.0 opens this store and ignores the journal", out)

    def test_a_torn_final_journal_line_is_not_counted(self) -> None:
        store = self.adopt(applied=1, records=1)
        journal = self.root / "removals" / "journal"
        journal.write_text(journal.read_text() + '{"seq":2,"kind":"head_')
        code, out = self.run_probe("--staged", self.binary("staged", self.HARNESS), "--store", store)
        self.assertEqual(code, 0, out)
        self.assertIn("removals journal: 1 records, store applied 1", out)

    def test_applied_removals_without_a_journal_are_refused(self) -> None:
        store = self.adopt(applied=3, records=None)
        code, out = self.run_probe("--staged", self.binary("staged", self.HARNESS), "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("removals/journal is missing", out)

    def test_a_journal_behind_the_store_is_refused(self) -> None:
        store = self.adopt(applied=3, records=2)
        code, out = self.run_probe("--staged", self.binary("staged", self.HARNESS), "--store", store)
        self.assertEqual(code, 1, out)
        self.assertIn("the journal ends at record 2, before the 3", out)


if __name__ == "__main__":
    unittest.main()
