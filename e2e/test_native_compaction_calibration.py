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


class D5RefusalEnvelopeTests(unittest.TestCase):
    @staticmethod
    def fixture():
        path = Path(__file__).resolve().parent / "fixtures" / "d5-preservation-refusal-envelopes.json"
        return json.loads(path.read_text(encoding="utf-8"))

    def test_all_four_candidate_envelopes_match_independent_literal_fixtures(self):
        fixture = self.fixture()
        self.assertEqual(fixture["status"], 503)
        self.assertEqual(fixture["content_type"], "application/json")
        self.assertEqual(
            {case["code"] for case in fixture["cases"]},
            set(calibration.D5_REFUSAL_MESSAGES),
        )
        self.assertEqual(
            [case["code"] for case in fixture["cases"] if case["native_case_driven"]],
            ["d5_carry_proof_missing"],
        )
        for case in fixture["cases"]:
            with self.subTest(code=case["code"]):
                body = calibration.d5_refusal_body(case["code"])
                self.assertEqual(body, case["body_utf8"].encode("utf-8"))
                self.assertEqual(len(body), case["byte_length"])
                self.assertEqual(calibration.sha256_bytes(body), case["sha256"])
                self.assertEqual(
                    json.loads(body),
                    {
                        "error": {
                            "code": case["code"],
                            "message": case["message"],
                            "type": "overloaded_error",
                        },
                        "type": "error",
                    },
                )

    def test_legacy_calibration_envelope_stays_byte_identical_without_opt_in(self):
        self.assertEqual(
            calibration.refusal_body("", "legacy refusal"),
            b'{"type": "error", "error": {"type": "overloaded_error", "message": "legacy refusal"}}',
        )
        with self.assertRaisesRegex(ValueError, "unknown D5 refusal code"):
            calibration.d5_refusal_body("d5_unknown")

    def test_coded_refusal_contract_requires_503_retry_then_200(self):
        case = next(
            case
            for case in calibration.CASES
            if case["name"] == "d5-coded-refusal-manual-carry-proof-missing"
        )
        marker = " mc-d5:123e4567-e89b-42d3-a456-426614174000:aaaaaaaaaaaaaaaaaaaa"
        expected = case["expected_refusal_body"]
        refusal = {
            "request_number": 7,
            "http_status": 503,
            "outcome": "completed",
            "response_completed_monotonic_seconds": 10.0,
            "capture": {
                "content_type": "application/json",
                "utf8": expected,
                "matches_recorded_event": True,
            },
        }
        retry = {
            "request_number": 8,
            "summary_attempt": 2,
            "request_started_monotonic_seconds": 11.0,
            "recognition": {"is_compaction": True},
            "capture": {"matches_recorded_event": True},
        }
        success = {
            "request_number": 8,
            "http_status": 200,
            "outcome": "completed",
            "capture": {
                "content_type": "text/event-stream",
                "utf8": "event: content_block_delta\ndata: " + marker + "\n\n",
                "matches_recorded_event": True,
            },
        }
        summary_rows = [{"attempt": 1}, {"attempt": 2}]
        passed = calibration.coded_refusal_retry_contract(
            case, summary_rows, retry, refusal, success, marker
        )
        self.assertTrue(passed["passed"], passed["failures"])

        refusal["response_completed_monotonic_seconds"] = 12.0
        delayed_log = calibration.coded_refusal_retry_contract(
            case, summary_rows, retry, refusal, success, marker
        )
        self.assertTrue(delayed_log["passed"], delayed_log["failures"])
        success["request_number"] = 9
        wrong_response = calibration.coded_refusal_retry_contract(
            case, summary_rows, retry, refusal, success, marker
        )
        self.assertIn("successful response did not belong to the summary retry", wrong_response["failures"])
        success["request_number"] = 8
        retry["request_number"] = 7
        wrong_retry = calibration.coded_refusal_retry_contract(
            case, summary_rows, retry, refusal, success, marker
        )
        self.assertIn("summary retry did not follow the refused request", wrong_retry["failures"])
        retry["request_number"] = 8

        refusal["capture"]["utf8"] = expected.replace("d5_carry_proof_missing", "wrong")
        rejected = calibration.coded_refusal_retry_contract(
            case, summary_rows, retry, refusal, success, marker
        )
        self.assertFalse(rejected["passed"])
        self.assertIn(
            "HTTP 503 bytes did not equal the independently specified literal",
            rejected["failures"],
        )


class ReceiptMarkerTests(unittest.TestCase):
    marker = (
        " mc-d5:123e4567-e89b-42d3-a456-426614174000:aaaaaaaaaaaaaaaaaaaa"
    )

    @staticmethod
    def native_wrapper(inner):
        return (
            "This session is being continued from a previous conversation.\n\n"
            f"Summary:\n{inner}\n\n"
            "If you need specific details from before compaction, read the transcript."
        )

    def transcript_facts(self, inner):
        rows = [
            {"type": "system", "subtype": "compact_boundary"},
            {
                "type": "user",
                "isCompactSummary": True,
                "message": {
                    "role": "user",
                    "content": self.native_wrapper(inner),
                },
            },
        ]
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "transcript.jsonl"
            path.write_text("\n".join(json.dumps(row) for row in rows) + "\n")
            return calibration.native_compact_summary_facts(path, self.marker)

    def test_receipt_marker_has_exact_random_wire_encoding_and_byte_count(self):
        markers = [calibration.generate_receipt_marker() for _ in range(32)]
        self.assertEqual(len(set(markers)), len(markers))
        for marker in markers:
            facts = calibration.receipt_marker_facts(marker)
            self.assertTrue(facts["valid"], facts["errors"])
            self.assertEqual(facts["ascii_bytes"], 64)
            self.assertEqual(facts["uuid_version"], 4)
            self.assertEqual(facts["nonce_bytes"], 12)
            self.assertEqual(marker, marker.lower())
        noncanonical = self.marker[:-1] + "b"
        rejected = calibration.receipt_marker_facts(noncanonical)
        self.assertFalse(rejected["valid"])
        self.assertIn(
            "receipt nonce has non-canonical unused trailing bits",
            rejected["errors"],
        )

    def test_shape_extraction_uses_direct_text_on_first_user_message(self):
        anchor = calibration.RECEIPT_INNER_TEXT + self.marker
        request = {
            "messages": [
                {"role": "assistant", "content": "earlier"},
                {
                    "role": "user",
                    "content": [
                        {
                            "type": "tool_result",
                            "tool_use_id": "toolu_control",
                            "content": "nested" + self.marker,
                        },
                        {"type": "text", "text": self.native_wrapper(anchor)},
                    ],
                },
                {"role": "user", "content": "later" + self.marker},
            ]
        }
        facts = calibration.first_native_user_message_facts(request, self.marker)
        self.assertEqual(facts["message_index"], 1)
        self.assertEqual(facts["direct_marker_count"], 1)
        self.assertEqual(facts["tool_result_marker_count"], 1)
        self.assertEqual(facts["inner_anchor"], anchor)
        self.assertFalse(facts["inner_anchor_has_summary_tags"])

    def test_first_actual_request_uses_recorded_order_and_skips_title_call(self):
        events = [
            {
                "event": "request",
                "request_kind": "summary",
                "request_number": 7,
            },
            {
                "event": "response",
                "request_number": 7,
                "http_status_sent": 200,
                "outcome": "completed",
                "response_completed_monotonic_seconds": 10.0,
            },
            {
                "event": "request",
                "request_kind": "ordinary",
                "request_number": 8,
                "message_count": 1,
                "request_started_monotonic_seconds": 11.0,
                "path": "/v1/messages?beta=true",
                "newest_authored_text_prefixes": [
                    "<session>\nprompt\n</session>\n\nWrite the title in the predominant language"
                ],
            },
            {
                "event": "request",
                "request_kind": "ordinary",
                "request_number": 9,
                "message_count": 3,
                "request_started_monotonic_seconds": 11.1,
                "path": "/v1/messages?beta=true",
                "newest_authored_text_prefixes": ["actual conversation turn"],
            },
            {
                "event": "request",
                "request_kind": "ordinary",
                "request_number": 10,
                "request_started_monotonic_seconds": 12.0,
                "path": "/v1/messages?beta=true",
                "newest_authored_text_prefixes": ["later explicit probe"],
            },
        ]
        first = calibration.first_actual_ordinary_after_successful_summary(events)
        self.assertEqual(first["request_number"], 9)
        events[1]["response_completed_monotonic_seconds"] = 11.5
        self.assertEqual(
            calibration.first_actual_ordinary_after_successful_summary(events)["request_number"],
            9,
        )

    def test_inside_summary_contract_preserves_one_marker_without_tags(self):
        response = calibration.receipt_summary_response(self.marker, "inside")
        self.assertEqual(len(response.encode("ascii")), 198)
        anchor = calibration.RECEIPT_INNER_TEXT + self.marker
        request = {
            "messages": [
                {"role": "user", "content": self.native_wrapper(anchor)},
            ]
        }
        verdict = calibration.receipt_marker_contract(
            calibration.receipt_response_facts(response, self.marker),
            calibration.first_native_user_message_facts(request, self.marker),
            self.transcript_facts(anchor),
            self.marker,
            expected=True,
        )
        self.assertTrue(verdict["passed"], verdict["failures"])

    def test_after_summary_control_records_either_client_observation(self):
        response = calibration.receipt_summary_response(self.marker, "after")
        self.assertEqual(len(response.encode("ascii")), 198)
        request = {
            "messages": [
                {
                    "role": "user",
                    "content": self.native_wrapper(calibration.RECEIPT_INNER_TEXT),
                }
            ]
        }
        response_facts = calibration.receipt_response_facts(response, self.marker)
        request_facts = calibration.first_native_user_message_facts(request, self.marker)
        verdict = calibration.receipt_marker_contract(
            response_facts,
            request_facts,
            self.transcript_facts(calibration.RECEIPT_INNER_TEXT),
            self.marker,
            expected=None,
        )
        surviving_anchor = calibration.RECEIPT_INNER_TEXT + self.marker
        surviving_request = {
            "messages": [
                {"role": "user", "content": self.native_wrapper(surviving_anchor)}
            ]
        }
        contrary = calibration.receipt_marker_contract(
            response_facts,
            calibration.first_native_user_message_facts(
                surviving_request, self.marker
            ),
            self.transcript_facts(surviving_anchor),
            self.marker,
            expected=None,
        )
        self.assertEqual(response_facts["marker_count"], 1)
        self.assertEqual(response_facts["summary_payload"], calibration.RECEIPT_INNER_TEXT)
        self.assertEqual(request_facts["direct_marker_count"], 0)
        self.assertEqual(verdict["observation"], "absent")
        self.assertTrue(verdict["passed"], verdict["failures"])
        self.assertEqual(contrary["observation"], "survived")
        self.assertTrue(contrary["passed"], contrary["failures"])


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
