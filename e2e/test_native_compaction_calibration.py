#!/usr/bin/env python3
"""Unit checks for native compaction request detection and fault isolation."""

import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import native_compaction_calibration as calibration


class CompactionClassificationTests(unittest.TestCase):
    def test_summary_faults_require_trailing_authored_instruction(self):
        summary = [
            {"role": "user", "content": [{"type": "text", "text": "warmup"}]},
            {"role": "assistant", "content": [{"type": "text", "text": "ack"}]},
            {
                "role": "user",
                "content": [
                    {"type": "text", "text": "existing user text"},
                    {
                        "type": "text",
                        "text": calibration.COMPACTION_PREFIX + ": create the summary",
                    },
                ],
            },
        ]
        ordinary = [
            {
                "role": "user",
                "content": [
                    {
                        "type": "text",
                        "text": "Documentation quotes " + calibration.COMPACTION_PREFIX,
                    }
                ],
            }
        ]

        self.assertTrue(calibration.compaction_match(summary)["is_compaction"])
        self.assertEqual(
            calibration.fault_for_request(summary, 1, -1, 125)["status"], 503
        )
        ordinary_fault = calibration.fault_for_request(ordinary, 0, -1, 125)
        self.assertFalse(ordinary_fault["match"]["is_compaction"])
        self.assertEqual(ordinary_fault["status"], 200)
        self.assertEqual(ordinary_fault["delay_seconds"], 0)

    def test_quoted_tool_output_is_not_a_summary(self):
        messages = [
            {
                "role": "user",
                "content": [
                    {
                        "type": "tool_result",
                        "tool_use_id": "toolu_fake",
                        "content": calibration.COMPACTION_PREFIX + ": quoted source",
                    }
                ],
            }
        ]
        self.assertFalse(calibration.compaction_match(messages)["is_compaction"])

    def test_latest_assistant_message_prevents_stale_instruction_match(self):
        messages = [
            {"role": "user", "content": calibration.COMPACTION_PREFIX + ": stale"},
            {"role": "assistant", "content": "newest authored message"},
            {"role": "system", "content": "trailing reminder"},
        ]
        match = calibration.compaction_match(messages)
        self.assertFalse(match["is_compaction"])
        self.assertEqual(match["newest_authored_role"], "assistant")

    def test_first_two_summary_attempts_are_refused_then_success_is_unmodified(self):
        messages = [
            {"role": "user", "content": calibration.COMPACTION_PREFIX + ": summarize"}
        ]
        statuses = [
            calibration.fault_for_request(messages, attempt, 2, 0)["status"]
            for attempt in range(1, 5)
        ]
        self.assertEqual(statuses, [503, 503, 200, 200])

    def test_first_120_second_refusal_then_success_plan_is_summary_only(self):
        summary = [
            {"role": "user", "content": calibration.COMPACTION_PREFIX + ": summarize"}
        ]
        ordinary = [{"role": "user", "content": "ordinary"}]
        plan = [
            {"status": 503, "delay_seconds": 120},
            {"status": 200, "delay_seconds": 0},
        ]
        observed = [
            calibration.fault_for_request(summary, attempt, 0, 0, plan)
            for attempt in (1, 2, 3)
        ]
        self.assertEqual(
            [(fault["status"], fault["delay_seconds"]) for fault in observed],
            [(503, 120.0), (200, 0.0), (200, 0.0)],
        )
        self.assertEqual(
            calibration.fault_for_request(ordinary, 0, -1, 125, plan),
            {
                "status": 200,
                "delay_seconds": 0,
                "match": calibration.compaction_match(ordinary),
            },
        )


class HistoryAcceptanceTests(unittest.TestCase):
    def setUp(self):
        self.summary_marker = "NATIVE_COMPACTION_SUMMARY::case"
        self.warmups = ["WARMUP::case::1", "WARMUP::case::2"]

    def test_success_requires_summary_marker_to_replace_warmup_history(self):
        following = {
            "messages": [
                {"role": "user", "content": self.summary_marker},
                {"role": "assistant", "content": "ack"},
                {"role": "user", "content": "post-compaction probe"},
            ]
        }
        facts = calibration.history_facts(following, self.summary_marker, self.warmups)
        self.assertTrue(
            calibration.history_contract(facts, self.warmups, expect_replacement=True)[
                "passed"
            ]
        )

        stale = {
            "messages": following["messages"]
            + [{"role": "user", "content": self.warmups[0]}]
        }
        stale_facts = calibration.history_facts(stale, self.summary_marker, self.warmups)
        self.assertFalse(
            calibration.history_contract(
                stale_facts, self.warmups, expect_replacement=True
            )["passed"]
        )

    def test_native_transcript_requires_real_compact_boundary_and_summary(self):
        rows = [
            {"type": "user", "message": {"content": self.warmups[0]}},
            {"type": "system", "subtype": "compact_boundary"},
            {"type": "user", "message": {"content": self.summary_marker}},
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "transcript.jsonl"
            path.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
            facts = calibration.native_transcript_facts(
                path, self.summary_marker, self.warmups
            )
        self.assertTrue(facts["summary_marker_present"])
        self.assertEqual(facts["compact_boundary_count"], 1)

    def test_automatic_fallback_is_terminal_only_after_exact_prompt_response(self):
        prompt = "AUTO_TRIGGER::case Return a short acknowledgement."
        request = {
            "event": "request",
            "request_kind": "ordinary",
            "request_number": 9,
            "newest_authored_text_sha256": [
                calibration.sha256_bytes(prompt.encode())
            ],
        }
        self.assertIsNone(
            calibration.completed_ordinary_for_prompt([request], prompt)
        )
        response = {
            "event": "response",
            "request_number": 9,
            "http_status_sent": 200,
            "outcome": "completed",
        }
        pair = calibration.completed_ordinary_for_prompt(
            [request, response], prompt
        )
        self.assertEqual(pair, (request, response))
        self.assertIsNone(
            calibration.completed_ordinary_for_prompt(
                [request, response], "AUTO_TRIGGER::other"
            )
        )

    def test_terminal_refusal_requires_original_history_without_replacement(self):
        following = {
            "messages": [
                {"role": "user", "content": marker} for marker in self.warmups
            ]
            + [{"role": "user", "content": "post-error probe"}]
        }
        facts = calibration.history_facts(following, self.summary_marker, self.warmups)
        verdict = calibration.history_contract(
            facts, self.warmups, expect_replacement=False
        )
        self.assertTrue(verdict["passed"])
        self.assertFalse(facts["summary_marker_present"])
        self.assertFalse(facts["successful_compact_boundary_present"])


if __name__ == "__main__":
    unittest.main()
