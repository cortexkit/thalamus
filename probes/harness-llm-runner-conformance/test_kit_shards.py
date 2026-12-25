#!/usr/bin/env python3
"""Pure launcher checks: no host, worktree creation, compiler or build server."""

import copy
import unittest
from unittest.mock import patch

import kit_shards as kit


SHA = "1234567890abcdef1234567890abcdef12345678"


def evidence(report, **overrides):
    result = {
        "commit": SHA,
        "report": report,
        "job_exit": 0,
        "abnormal_exits": 0,
        "cases_executed": len(kit.parse_report(report)),
        "filtered_exit": 1 if "FAIL " in report else 0,
        "filtered_result": "failed" if "FAIL " in report else "passed",
        "suite_exit": 101 if "FAIL " in report else 0,
    }
    result.update(overrides)
    return result


class Inventory(unittest.TestCase):
    def test_all_rows_including_not_applicable_are_split_round_robin(self):
        text = ("Published kit 0.9.0: 4 cases. No live adapter was run.\n"
                "| Case | Status | Adapter requirements / reason |\n|---|---|---|\n"
                "| `fast` | unverified | Real daemon |\n"
                "| `slow` | unverified | Real daemon |\n"
                "| `unused` | not applicable | Undeclared group |\n"
                "| `last` | unverified | Real daemon |\n")
        self.assertEqual(kit.inventory(text), ["fast", "slow", "unused", "last"])
        self.assertEqual(kit.split_cases(kit.inventory(text), 3),
                         [["fast", "last"], ["slow"], ["unused"]])

    def test_missing_or_duplicate_inventory_row_is_rejected(self):
        for rows in ("| `only` | unverified | x |\n",
                     "| `only` | unverified | x |\n| `only` | unverified | x |\n"):
            with self.subTest(rows=rows), self.assertRaises(ValueError):
                kit.inventory("Published kit 1.0: 2 cases.\n" + rows)

    def test_empty_or_too_many_shards_are_rejected(self):
        for names, shards in (([], 1), (["a"], 0), (["a"], 2), (["a", "a"], 1)):
            with self.subTest(names=names, shards=shards), self.assertRaises(ValueError):
                kit.split_cases(names, shards)


class Reports(unittest.TestCase):
    def test_report_formats_keep_duplicate_rows_and_details(self):
        self.assertEqual(kit.parse_report(
            "Kit report\nPASS normal\nFAIL gap: unsupported\nSKIP absent not enabled\n"
            "N/A irrelevant: no group\nPASS normal\nVERDICT failed\n"), [
                ("normal", "PASS", "PASS normal"),
                ("gap", "FAIL", "FAIL gap: unsupported"),
                ("absent", "SKIP", "SKIP absent not enabled"),
                ("irrelevant", "N/A", "N/A irrelevant: no group"),
                ("normal", "PASS", "PASS normal"),
            ])

    def test_empty_and_malformed_reports_are_rejected(self):
        for text in ("VERDICT passed", "PASS", "FAIL bad-name: detail"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                kit.parse_report(text)

    def test_packets_require_exactly_one_object(self):
        self.assertEqual(kit.parse_packet("other output\n" + kit.PACKET + '{"commit":"x"}\n'),
                         {"commit": "x"})
        for text in ("no report", kit.PACKET + "[]", kit.PACKET + "{}\n" + kit.PACKET + "{}"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                kit.parse_packet(text)

    def test_a_gap_named_with_a_host_counts_for_that_host_alone(self):
        text = "pi:one # Pi only\nboth # every host\nclaude-code:one # another reason\n"
        self.assertEqual(kit.known_gaps(text), {"both": "every host"})
        self.assertEqual(kit.known_gaps(text, "pi"), {"one": "Pi only", "both": "every host"})
        for bad in ("windows:one # x\n", "pi: # x\n", "one # x\npi:one # x\n",
                    "pi:one # x\none # x\n", "pi:one # x\npi:one # x\n"):
            with self.assertRaises(ValueError):
                kit.known_gaps(bad)

    def test_known_gaps_require_unique_names_and_reasons(self):
        self.assertEqual(kit.known_gaps(""), {})
        self.assertEqual(kit.known_gaps("# No unjudgeable adapter cases\n\n"), {})
        self.assertEqual(kit.known_gaps("# heading\n\ngap # unavailable\n"),
                         {"gap": "unavailable"})
        for text in ("gap", "gap #", "bad-name # why", "gap # why\ngap # twice"):
            with self.subTest(text=text), self.assertRaises(ValueError):
                kit.known_gaps(text)

    def test_collector_counts_lines_not_occurrences_and_requires_trace(self):
        log = ("FILTERED_KIT_CASES_EXECUTED 1\nFILTERED_KIT_RESULT passed\n"
               "FILTERED_KIT_SUITE_EXIT 0\n")
        with patch.object(kit, "git", return_value=SHA), patch.object(
                kit.Path, "read_text", side_effect=[log, "PASS normal\n",
                                                   "exited abnormally exited abnormally\nok\n"]), patch(
                "builtins.print") as output:
            kit.collect("evidence", "filtered.log", "0")
        packet = kit.parse_packet(output.call_args.args[0])
        self.assertEqual(packet["abnormal_exits"], 1)
        with patch.object(kit, "git", return_value=SHA), patch.object(
                kit.Path, "read_text", side_effect=[log, "PASS normal\n", FileNotFoundError]):
            with self.assertRaises(FileNotFoundError):
                kit.collect("evidence", "filtered.log", "0")

    def test_one_deliberate_crash_per_case_is_not_counted(self):
        crash = ("run-x/suite/{}/data/cortexkit/run/logs/subc.log: WARN subc: supervised "
                 "module exited abnormally (crash) module_id=thalamus-harness")
        deliberate = crash.format("plan_mid_run_apply_restart")
        other = crash.format("main")
        self.assertEqual(kit.abnormal_exits(deliberate), 0)
        self.assertEqual(kit.abnormal_exits(deliberate + "\n" + deliberate), 1)
        self.assertEqual(kit.abnormal_exits(deliberate + "\n" + other), 1)
        self.assertEqual(kit.abnormal_exits(other), 1)


class Arguments(unittest.TestCase):
    def test_malformed_sha_is_rejected_before_git_or_filesystem_access(self):
        for sha in ("HEAD", "a" * 39, "g" * 40, "a" * 41, ""):
            with self.subTest(sha=sha), patch.object(kit, "git") as git:
                with self.assertRaisesRegex(ValueError, "full 40-character"):
                    kit.preflight(sha, "3", "shards", "subconscious", "gaps")
                git.assert_not_called()

    def test_tag_object_sha_and_invalid_shard_counts_are_rejected(self):
        with patch.object(kit, "git", return_value="0" * 40):
            with self.assertRaisesRegex(ValueError, "not a tag object"):
                kit.preflight(SHA, "3", "shards", "subconscious", "gaps")
        for shards in ("0", "-1", "", "1.5", "many", "03", "9" * 30):
            with self.subTest(shards=shards), patch.object(kit, "git", return_value=SHA):
                with self.assertRaisesRegex(ValueError, "positive integer"):
                    kit.preflight(SHA, shards, "shards", "subconscious", "gaps")

    def test_dirty_later_destination_is_refused_during_preflight(self):
        replies = [SHA, "/repository", "/repository/.git", "/source",
                   "/scratch/thalamus-kitshard-1", "/repository/.git", "",
                   "/scratch/thalamus-kitshard-2", "/repository/.git", " M tracked"]
        with patch.object(kit, "git", side_effect=replies), patch.object(
                kit.Path, "read_text", return_value="gap # unavailable"), patch.object(
                kit.Path, "is_dir", return_value=True), patch.object(
                kit.Path, "is_symlink", return_value=False), patch.object(
                kit.os.path, "lexists", return_value=True):
            with self.assertRaisesRegex(ValueError, "worktree has tracked changes.*kitshard-2"):
                kit.preflight(SHA, "2", "/scratch", "/source", "gaps")


class Decisions(unittest.TestCase):
    def setUp(self):
        self.names = ["normal", "gap", "unused", "skipped"]
        self.assignments = [["normal", "unused"], ["gap", "skipped"]]
        self.gaps = {"gap": "adapter does not implement observations"}
        self.shards = [evidence("PASS normal\nN/A unused: unsupported\n"),
                       evidence("FAIL gap: unsupported\nSKIP skipped: unavailable\n")]

    def decision(self, shards=None):
        return kit.decide(self.names, self.assignments, self.gaps,
                          self.shards if shards is None else shards, SHA)

    def test_clean_pass_prints_counts_and_fail_and_skip_details(self):
        summaries, errors = self.decision()
        self.assertEqual(errors, [])
        self.assertIn("shard 1: commit " + SHA, summaries)
        self.assertIn("shard 1: cases executed 2; 1 PASS, 0 FAIL, 0 SKIP, 1 N/A", summaries)
        self.assertIn("shard 2: FAIL gap: unsupported", summaries)
        self.assertIn("shard 2: SKIP skipped: unavailable", summaries)
        self.assertIn("shard 2: abnormal module exits 0", summaries)

    def test_clean_pass_without_gaps(self):
        summaries, errors = kit.decide(["first", "second"], [["first"], ["second"]], {},
                                     [evidence("PASS first\n"), evidence("PASS second\n")], SHA)
        self.assertEqual(errors, [])
        self.assertIn("shard 2: cases executed 1; 1 PASS, 0 FAIL, 0 SKIP, 0 N/A", summaries)

    def test_unknown_failure_fails(self):
        self.shards[0] = evidence("FAIL normal: broken\nN/A unused: unsupported\n")
        self.assertIn("shard 1: unknown failure: normal", self.decision()[1])

    def test_known_gap_that_passes_must_be_removed(self):
        self.shards[1] = evidence("PASS gap\nSKIP skipped: unavailable\n")
        self.assertIn("shard 2: gap: no longer a gap, remove it", self.decision()[1])

    def test_case_missing_from_every_shard_fails(self):
        self.shards[0] = evidence("PASS normal\n")
        self.assertIn("case missing from every shard: unused", self.decision()[1])

    def test_case_run_twice_in_same_or_different_shards_fails(self):
        for index in (0, 1):
            shards = copy.deepcopy(self.shards)
            shards[index] = evidence(shards[index]["report"] + "PASS normal\n")
            with self.subTest(index=index):
                self.assertIn("case run 2 times: normal", self.decision(shards)[1])

    def test_one_abnormal_exit_fails(self):
        self.shards[0]["abnormal_exits"] = 1
        self.assertIn("shard 1: abnormal module exits must be 0", self.decision()[1])

    def test_job_failure_missing_report_and_wrong_commit_fail(self):
        for update in ({"job_exit": 124}, {"report": ""}, {"commit": "0" * 40},
                       {"cases_executed": 1}, {"suite_exit": 137},
                       {"filtered_exit": 1}, {"filtered_result": "failed"}):
            shards = copy.deepcopy(self.shards)
            shards[0].update(update)
            with self.subTest(update=update):
                self.assertTrue(self.decision(shards)[1])
        self.assertTrue(self.decision(self.shards[:1])[1])

    def test_unknown_gap_and_crossed_assignments_fail(self):
        self.gaps["obsolete"] = "no longer in kit"
        self.assertIn("known gap is not in the inventory: obsolete", self.decision()[1])
        self.shards.reverse()
        self.assertIn("shard 1: report cases do not match its assigned cases", self.decision()[1])

    def test_a_kit_with_crash_cases_needs_one_to_pass_in_some_shard(self):
        names = ["crash_at_Admitted", "crash_at_Terminal", "plain"]
        assignments = [["crash_at_Admitted", "plain"], ["crash_at_Terminal"]]
        missing = "no crash case passed in any shard: the kit needs at least one kill of a real process"
        # One shard holds only a skipped crash case, so its own run made no kill and its
        # suite exited 101; the other shard's crash case passed, which satisfies the kit.
        split = [evidence("PASS crash_at_Admitted\nPASS plain\n"),
                 evidence("SKIP crash_at_Terminal: unavailable\n", suite_exit=101)]
        self.assertEqual(kit.decide(names, assignments, {}, split, SHA)[1], [])
        # No crash case ran anywhere: every shard is excused alone, the kit as a whole is not.
        none = [evidence("SKIP crash_at_Admitted: unavailable\nPASS plain\n", suite_exit=101),
                evidence("SKIP crash_at_Terminal: unavailable\n", suite_exit=101)]
        self.assertEqual(kit.decide(names, assignments, {}, none, SHA)[1], [missing])


if __name__ == "__main__":
    unittest.main()
