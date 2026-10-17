"""Unit tests for the legacy replay probe's report parsing, analysis and diffing.

Run: python3 -m unittest discover -s probes/cc_legacy_replay -p 'test_*.py'
"""

import copy
import json
import sys
import tempfile
import unittest
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))
import fixtures  # noqa: E402
import legacy_replay  # noqa: E402
import report as rep  # noqa: E402


def body(messages, system=None, tools=None):
    value = {"model": "claude-opus-4-7", "messages": messages}
    if system is not None:
        value["system"] = system
    if tools is not None:
        value["tools"] = tools
    return json.dumps(value, separators=(",", ":")).encode()


def user(text, marker=False):
    block = {"type": "text", "text": text}
    if marker:
        block["cache_control"] = {"type": "ephemeral"}
    return {"role": "user", "content": [block]}


def assistant(text, signature=None):
    content = [{"type": "thinking", "thinking": "", "signature": signature}] if signature else []
    content.append({"type": "text", "text": text})
    return {"role": "assistant", "content": content}


SYSTEM = [{"type": "text", "text": "billing"},
          {"type": "text", "text": "You are Claude Code.", "cache_control": {"type": "ephemeral"}}]


class CorpusCase(unittest.TestCase):
    """A generated synthetic corpus, shared by the tests that need real-shaped bodies."""

    @classmethod
    def setUpClass(cls):
        cls.tmp = tempfile.TemporaryDirectory()
        cls.root = Path(cls.tmp.name) / "captures"
        fixtures.write_corpus(cls.root, "/workspace/replay-project")
        cls.captures, cls.skipped = legacy_replay.load_captures(cls.root)

    @classmethod
    def tearDownClass(cls):
        cls.tmp.cleanup()


class DecisionRows(unittest.TestCase):
    def test_rows_keep_only_the_fields_the_report_uses_and_count_malformed_lines(self):
        text = "\n".join([
            json.dumps({"ts_ms": 1, "exchange_id": 3, "session_id": "s", "resolved_key": "k",
                        "agent_class": "parent", "nmsgs": 9, "outcome": "rewritten", "reason": None,
                        "wall_ms": 2, "consecutive_degrades": 0, "dropped_rows": 0}),
            "{not json",
            json.dumps({"exchange_id": 4}),
            "",
            json.dumps({"exchange_id": 5, "outcome": "unavailable", "reason": "transform error: store_opening \u2014 x"}),
        ])
        rows, malformed = rep.parse_decision_rows(text)
        self.assertEqual(malformed, 2)
        self.assertEqual([r["exchange_id"] for r in rows], [3, 5])
        self.assertNotIn("session_id", rows[0])
        self.assertNotIn("resolved_key", rows[0])
        self.assertEqual(rows[1]["outcome"], "unavailable")


class Reasons(unittest.TestCase):
    def test_mc_error_frames_keep_only_their_code(self):
        reason = "transform error: store_lease_wait \u2014 waiting on /Users/someone/context.db"
        self.assertEqual(rep.reason_class(reason), "transform error")
        self.assertEqual(rep.mc_error_code(reason), "store_lease_wait")
        self.assertIsNone(rep.mc_error_code("decode: bad"))

    def test_classes_drop_detail_after_the_step_and_fold_digits(self):
        self.assertEqual(rep.reason_class("decode: unexpected token near \"secret text\""), "decode")
        self.assertEqual(rep.reason_class("transform call deadline exceeded after 30000ms"),
                         "transform call deadline exceeded after Nms")
        self.assertEqual(rep.reason_class("lineage: Conflict { key: \"x\" }"), "lineage")
        self.assertEqual(rep.reason_class("weird/path \"quoted\" head"), "non-token-reason")
        self.assertIsNone(rep.reason_class(None))

    def test_both_gateway_validator_sites_are_recognised_and_classified(self):
        post = "post-encode outbound gate: messages[3] system is followed by 'user' (must be 'assistant' or end the array)"
        final = "final outbound gate after guidance: 5 cache_control markers exceed the cap of 4"
        self.assertEqual(rep.gateway_validator_failure(post),
                         ("post-encode outbound gate", "system_not_followed_by_assistant"))
        self.assertEqual(rep.gateway_validator_failure(final),
                         ("final outbound gate after guidance", "cache_markers_over_4"))
        self.assertEqual(rep.gateway_validator_failure("post-encode outbound gate: novel wording"),
                         ("post-encode outbound gate", "unclassified"))
        self.assertIsNone(rep.gateway_validator_failure("decode: outbound gate mentioned later"))

    def test_error_bodies_yield_their_type_token_never_the_message(self):
        self.assertEqual(rep.safe_error_type(b'{"type":"error","error":{"type":"overloaded_error","message":"m"}}'),
                         "overloaded_error")
        self.assertEqual(rep.safe_error_type(b"thalamus upstream error: x"), "non-json")
        self.assertEqual(rep.safe_error_type(b'{"error":{"type":"has spaces and / slashes"}}'), "non-token-code")


class Status(unittest.TestCase):
    STATUS = {"transform_installed": True,
              "transform": {"turns_observed": 7, "rewritten": 5, "passthrough": 1, "unavailable": 1,
                            "raw_only_fence": 0, "peer_refused": 0, "refusals": 1, "raw_retries": 0},
              "ctx_reduce": {"armed": 3, "tool_unauthorized": 1, "tool_refused_now": False,
                             "intercepted": 0, "parse_failed": 0},
              "attach_epoch_check": {"status": "ok", "detail": None, "rechecks": 2},
              "guidance_smoke": {"enabled": True},
              "current_boot": {"failure_count": 1},
              "decision_log_dropped_rows": 0, "decision_log_write_failures": 0}

    def test_selected_counters_are_read(self):
        picked = rep.parse_status(self.STATUS)
        self.assertEqual(picked["turns_observed"], 7)
        self.assertEqual(picked["ctx_reduce_armed"], 3)
        self.assertEqual(picked["ctx_reduce_tool_unauthorized"], 1)
        self.assertEqual(picked["attach_epoch_check"], "ok")
        self.assertEqual(picked["attach_epoch_rechecks"], 2)
        self.assertEqual(picked["absent_fields"], [])

    def test_a_renamed_counter_reads_as_absent_not_zero(self):
        status = copy.deepcopy(self.STATUS)
        del status["ctx_reduce"]["armed"]
        picked = rep.parse_status(status)
        self.assertIsNone(picked["ctx_reduce_armed"])
        self.assertEqual(picked["absent_fields"], ["ctx_reduce_armed"])
        self.assertEqual(len(rep.parse_status(None)["absent_fields"]), len(rep.STATUS_FIELDS))

    def test_free_text_status_values_are_not_copied(self):
        status = copy.deepcopy(self.STATUS)
        status["attach_epoch_check"]["status"] = "value skew: {\"tagger\": 3}"
        self.assertEqual(rep.parse_status(status)["attach_epoch_check"], "non-token-value")


class SignedThinking(unittest.TestCase):
    def test_byte_identical_blocks_match_and_altered_ones_do_not(self):
        source = body([user("q"), assistant("a", "c2lnLW9uZQ=="), user("r"), assistant("b", "c2lnLXR3bw==")])
        same = rep.signed_fidelity(rep.signed_blocks(rep.parse_spans(source)),
                                   rep.signed_blocks(rep.parse_spans(source)))
        self.assertEqual(same["thinking"], {"forwarded": 2, "byte_identical": 2, "mismatches": 0})
        altered = source.replace(b"c2lnLXR3bw==", b"c2lnLXR3bx==")
        diff = rep.signed_fidelity(rep.signed_blocks(rep.parse_spans(source)),
                                   rep.signed_blocks(rep.parse_spans(altered)))
        self.assertEqual(diff["thinking"], {"forwarded": 2, "byte_identical": 1, "mismatches": 1})

    def test_reencoding_a_block_counts_as_a_mismatch(self):
        # Same JSON value, different wire spelling: the provider verifies bytes.
        source = b'{"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"\\u00e9","signature":"s"}]}]}'
        forwarded = '{"messages":[{"role":"assistant","content":[{"type":"thinking","thinking":"\u00e9","signature":"s"}]}]}'.encode()
        result = rep.signed_fidelity(rep.signed_blocks(rep.parse_spans(source)),
                                     rep.signed_blocks(rep.parse_spans(forwarded)))
        self.assertEqual(result["thinking"]["mismatches"], 1)

    def test_one_source_block_cannot_vouch_for_two_forwarded_copies(self):
        source = body([user("q"), assistant("a", "c2ln")])
        doubled = body([user("q"), assistant("a", "c2ln"), user("r"), assistant("a", "c2ln")])
        result = rep.signed_fidelity(rep.signed_blocks(rep.parse_spans(source)),
                                     rep.signed_blocks(rep.parse_spans(doubled)))
        self.assertEqual(result["thinking"], {"forwarded": 2, "byte_identical": 1, "mismatches": 1})


class Validator(CorpusCase):
    def test_classes(self):
        cases = {
            b"not json": "not_json",
            body([]): "empty_messages",
            body([{"role": "system", "content": "x"}, user("q")]): "first_message_system",
            body([user("q"), {"role": "system", "content": "x"}, user("r")]): "system_not_followed_by_assistant",
            body([user("q"), {"role": "tool", "content": "x"}]): "unsupported_role",
            body([user("q"), assistant("a", "s1"), assistant("b", "s2")]): "merged_reasoning_turns",
            body([user("q"), {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t9"}]}]):
                "orphan_tool_result",
            body([user("q"), {"role": "assistant", "content": [{"type": "tool_use", "id": "t1", "name": "R", "input": {}}]},
                  user("no answer")]): "unanswered_tool_use",
            body([user("a", True), user("b", True), user("c", True)], system=SYSTEM + [
                {"type": "text", "text": "x", "cache_control": {"type": "ephemeral"}}]): "cache_markers_over_4",
        }
        for raw, expected in cases.items():
            self.assertEqual(rep.validate_outbound(raw), expected, raw[:80])

    def test_markers_nested_in_tool_results_count(self):
        nested = {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "content": [
            {"type": "text", "text": "x", "cache_control": {"type": "ephemeral"}}]}]}
        self.assertEqual(rep.cache_marker_count(json.loads(body([nested], system=SYSTEM))), 2)

    def test_every_synthetic_body_is_one_the_provider_would_accept(self):
        # Including the in-array system shape: real Claude Code sends nothing the
        # provider refuses, so a fixture that does would report refusals that
        # production never sees.
        for capture in self.captures:
            self.assertIsNone(rep.validate_outbound(capture["body"]))


class Prefix(unittest.TestCase):
    def view(self, messages, system=SYSTEM):
        return rep.prefix_view(body(messages, system=system, tools=[{"name": "Read"}]))

    def turn(self, source, forwarded=None, outcome="rewritten"):
        return {"source": source, "forwarded": forwarded or source, "outcome": outcome}

    def test_a_breakpoint_moving_to_the_newest_message_is_not_a_shrink(self):
        first = self.view([user("q", marker=True)])
        second = self.view([user("q"), assistant("a"), user("r", marker=True)])
        self.assertEqual(rep.classify_transition(self.turn(first), self.turn(second)), ("stable", None))

    def test_changed_bytes_in_kept_history_are_an_unexplained_shrink(self):
        source1 = self.view([user("q"), assistant("a")])
        source2 = self.view([user("q"), assistant("a"), user("r")])
        forwarded2 = self.view([user("q"), assistant("a "), user("r")])
        self.assertEqual(rep.classify_transition(self.turn(source1), self.turn(source2, forwarded2)),
                         ("shrink", None))

    def test_a_harness_restart_explains_the_shrink(self):
        before = self.view([user("q"), assistant("a"), user("r")])
        after = self.view([user("fresh start")])
        self.assertEqual(rep.classify_transition(self.turn(before), self.turn(after)),
                         ("shrink", "harness_history_changed"))
        new_system = self.view([user("q"), assistant("a"), user("r"), assistant("b")],
                               system=[{"type": "text", "text": "other"}])
        self.assertEqual(rep.classify_transition(self.turn(before), self.turn(new_system)),
                         ("shrink", "harness_system_or_tools_changed"))

    def test_a_fold_that_removes_more_history_explains_the_shrink(self):
        source1 = self.view([user("q"), assistant("a"), user("r")])
        source2 = self.view([user("q"), assistant("a"), user("r"), assistant("b"), user("s")])
        folded = self.view([user("summary"), assistant("b"), user("s")])
        self.assertEqual(rep.classify_transition(self.turn(source1), self.turn(source2, folded)),
                         ("shrink", "transform_removed_history"))

    def test_switching_between_rewrite_and_raw_explains_the_shrink(self):
        source1 = self.view([user("q"), assistant("a")])
        rewritten1 = self.view([user("head"), user("q"), assistant("a")])
        source2 = self.view([user("q"), assistant("a"), user("r")])
        self.assertEqual(rep.classify_transition(self.turn(source1, rewritten1),
                                                 self.turn(source2, outcome="passthrough")),
                         ("shrink", "rewrite_raw_transition"))

    def test_refused_turns_are_skipped_and_side_requests_keep_their_own_stream(self):
        v1 = self.view([user("q")])
        v2 = self.view([user("q"), assistant("a"), user("r")])
        side = self.view([user("title please")], system=[{"type": "text", "text": "title"}])
        turns = [
            {"session": "s1", "agent": None, "outcome": rep.NO_ROW, "source_view": side, "forwarded_view": side},
            {"session": "s1", "agent": None, "outcome": "rewritten", "source_view": v1, "forwarded_view": v1},
            {"session": "s1", "agent": None, "outcome": "unavailable", "source_view": v2, "forwarded_view": None},
            {"session": "s1", "agent": None, "outcome": "rewritten", "source_view": v2, "forwarded_view": v2},
            {"session": "s1", "agent": "sub", "outcome": "rewritten", "source_view": side, "forwarded_view": side},
        ]
        result = rep.prefix_stability(turns)["sessions"]["s1"]
        self.assertEqual(result["lineages"], 3)
        self.assertEqual(result["transitions"], 1)
        self.assertEqual(result["stable"], 1)

    def test_unmarked_keeps_wire_spelling_apart_from_markers(self):
        raw = b'{"a":"\\u00e9","b":[{"cache_control":{"type":"ephemeral"},"t":1}]}'
        self.assertEqual(rep.unmarked(rep.parse_spans(raw)), b'{"a":"\\u00e9","b":[{"t":1}]}')


def synthetic_turns(captures, outcomes=None, refuse=()):
    """Observe each capture as if the gateway forwarded it with two extra messages
    in front of the harness's own, the way an MC rewrite prepends its material."""
    turns = []
    for index, capture in enumerate(captures):
        if index in refuse:
            turns.append(legacy_replay.observe_turn(
                index, capture, 503, b'{"type":"error","error":{"type":"overloaded_error","message":"m"}}', []))
            continue
        obj = json.loads(capture["body"])
        if "tools" in obj:
            obj["messages"] = [{"role": "user", "content": "head"}, {"role": "assistant", "content": "ok"}] + obj["messages"]
        forwarded = json.dumps(obj, ensure_ascii=False, separators=(",", ":")).encode()
        turns.append(legacy_replay.observe_turn(index, capture, 200, b"", [forwarded]))
    return turns


def decision_rows(captures, refuse=(), reason="transform error: store_opening \u2014 opening"):
    rows = []
    for index, capture in enumerate(captures):
        if "tools" not in json.loads(capture["body"]):
            continue  # a title-generation request (no tools): the gateway plans no transform for it
        refused = index in refuse
        rows.append({"exchange_id": index, "outcome": "unavailable" if refused else "rewritten",
                     "reason": reason if refused else None, "agent_class": "parent", "nmsgs": 1})
    return rows


STATUS = {"transform_installed": True, "attach_epoch_check": {"status": "ok", "rechecks": 0},
          "guidance_smoke": {"enabled": True}, "current_boot": {"failure_count": 0},
          "decision_log_dropped_rows": 0, "decision_log_write_failures": 0,
          "ctx_reduce": {"armed": 4, "tool_unauthorized": 0, "tool_refused_now": False, "intercepted": 0,
                         "parse_failed": 0},
          "transform": {"turns_observed": 0, "rewritten": 0, "passthrough": 0, "unavailable": 0,
                        "raw_only_fence": 0, "peer_refused": 0, "refusals": 0, "raw_retries": 0}}


def make_report(captures, refuse=(), status=None, reason=None):
    turns = synthetic_turns(captures, refuse=refuse)
    rows = decision_rows(captures, refuse=refuse, **({"reason": reason} if reason else {}))
    status = copy.deepcopy(status or STATUS)
    status["transform"]["turns_observed"] = len(rows)
    inputs = {"captures_sha256": "a" * 64, "gateway_sha256": "b" * 64, "daemon_sha256": "c" * 64}
    return rep.build_report(turns, status, status, rows, 0, inputs)


class Reports(CorpusCase):
    def test_counts_on_a_realistic_corpus(self):
        report = make_report(self.captures, refuse=(5,))
        t = report["turns"]
        self.assertEqual(t["sent"], len(self.captures))
        self.assertEqual(t["refused"], 1)
        self.assertEqual(t["refused_reasons"], {"unavailable: transform error": 1})
        self.assertEqual(report["mc"]["error_codes"], {"store_opening": 1})
        self.assertEqual(t["outcomes"][rep.NO_ROW], 2)  # the two title-generation requests, which the gateway does not plan
        self.assertGreater(report["signed_thinking"]["forwarded"], 10)
        self.assertEqual(report["signed_thinking"]["mismatches"], 0)
        self.assertIn("refused_turns", report["health"])
        self.assertIn("mc_error_codes", report["health"])
        self.assertNotIn("decision_rows_missing", report["health"])

    def test_report_is_content_free_and_the_guard_can_fire(self):
        report = make_report(self.captures)
        bodies = [c["body"] for c in self.captures]
        rep.assert_content_free(report, bodies)
        leaky = copy.deepcopy(report)
        leaky["per_turn"][3]["outcome"] = "Why does the lease retry give up"
        with self.assertRaises(AssertionError):
            rep.assert_content_free(leaky, bodies)
        quoting = copy.deepcopy(report)
        quoting["per_turn"][3]["outcome"] = '{"role":"user"}'
        with self.assertRaises(AssertionError):
            rep.assert_content_free(quoting, bodies)

    def test_gateway_labels_quoted_by_a_conversation_are_not_leaks(self):
        report = make_report(self.captures, refuse=(5,))
        bodies = [c["body"] for c in self.captures] + [body([user("we saw transform error and store_opening")])]
        rep.assert_content_free(report, bodies)


class Diff(CorpusCase):
    def test_identical_runs(self):
        a = make_report(self.captures)
        result = rep.diff_reports(a, copy.deepcopy(a))
        self.assertEqual(result["verdict"], "identical")
        self.assertTrue(result["comparable"])

    def test_a_candidate_refusing_more_turns_is_a_regression_naming_the_turn(self):
        baseline = make_report(self.captures)
        candidate = make_report(self.captures, refuse=(7,))
        result = rep.diff_reports(baseline, candidate)
        self.assertEqual(result["verdict"], "regression")
        self.assertIn("turns.refused", result["regressions"])
        self.assertIn("mc.error_codes.store_opening", result["regressions"])
        self.assertIn("refused_turns", result["new_problems"])
        self.assertEqual([c["turn"] for c in result["turn_outcome_changes"]], [7])
        self.assertEqual(result["turn_outcome_changes"][0]["candidate"], "unavailable")
        back = rep.diff_reports(candidate, baseline)
        self.assertIn("turns.refused", back["improvements"])
        self.assertEqual(back["new_problems"], [])

    def test_an_epoch_check_leaving_ok_is_a_regression(self):
        baseline = make_report(self.captures)
        status = copy.deepcopy(STATUS)
        status["attach_epoch_check"]["status"] = "value_skew"
        candidate = make_report(self.captures, status=status)
        result = rep.diff_reports(baseline, candidate)
        self.assertIn("mc.epoch_check_final", result["regressions"])
        self.assertIn("mc_epoch_check_not_ok", result["new_problems"])

    def test_different_forwarded_bytes_are_a_change_located_by_field(self):
        baseline = make_report(self.captures)
        candidate = copy.deepcopy(baseline)
        candidate["per_turn"][2]["forwarded_sha"] = "0" * 16
        candidate["per_turn"][2]["forwarded_fields"]["messages"] = "1" * 16
        result = rep.diff_reports(baseline, candidate)
        self.assertEqual(result["verdict"], "changed")
        self.assertEqual(result["turns_with_different_forwarded_bytes"], 1)
        self.assertEqual(result["forwarded_fields_differing"], {"messages": 1})

    def test_system_blocks_are_described_by_origin_and_their_differences_located(self):
        source = body([user("q")], system=SYSTEM)
        guidance = {"type": "text", "text": "guidance v1"}
        forwarded = body([user("q")], system=[dict(SYSTEM[0], cache_control={"type": "ephemeral"}), SYSTEM[1], guidance])
        blocks = rep.system_blocks(forwarded, source)
        self.assertEqual([b["origin"] for b in blocks], ["source:0", "source:1", "added"])
        reordered = body([user("q")], system=[{"text": "billing", "type": "text"}])
        self.assertEqual(rep.system_blocks(reordered, source)[0]["origin"], "source_reencoded:0")
        self.assertEqual(blocks[2]["bytes"], len(json.dumps(guidance, separators=(",", ":"))))
        newer = rep.system_blocks(body([user("q")], system=SYSTEM + [{"type": "text", "text": "guidance v2!"}]), source)
        baseline = make_report(self.captures)
        candidate = copy.deepcopy(baseline)
        baseline["per_turn"][2]["forwarded_system_blocks"] = blocks
        candidate["per_turn"][2]["forwarded_system_blocks"] = newer
        candidate["per_turn"][2]["forwarded_sha"] = "0" * 16
        result = rep.diff_reports(baseline, candidate)
        self.assertEqual(len(result["system_blocks_differing"]), 1)
        entry = result["system_blocks_differing"][0]
        self.assertEqual((entry["index"], entry["turns"]), (2, 1))
        self.assertEqual(list(entry["baseline"]), ["added bytes:%d sha:%s" % (blocks[2]["bytes"], blocks[2]["sha"])])
        self.assertTrue(list(entry["candidate"])[0].startswith("added bytes:%d " % newer[2]["bytes"]))

    def test_runs_over_different_captures_are_flagged_incomparable(self):
        baseline = make_report(self.captures)
        candidate = copy.deepcopy(baseline)
        candidate["inputs"]["captures_sha256"] = "d" * 64
        result = rep.diff_reports(baseline, candidate)
        self.assertFalse(result["comparable"])
        self.assertEqual(result["notes"], ["inputs_differ:captures_sha256"])

    def test_unexplained_shrinks_and_signed_mismatches_are_regressions(self):
        baseline = make_report(self.captures)
        candidate = copy.deepcopy(baseline)
        candidate["prefix_stability"]["totals"]["shrinks_unexplained"] = 2
        candidate["signed_thinking"]["mismatches"] = 1
        candidate["signed_thinking"]["byte_identical"] -= 1
        result = rep.diff_reports(baseline, candidate)
        for field in ("prefix_stability.totals.shrinks_unexplained", "signed_thinking.mismatches",
                      "signed_thinking.byte_identical"):
            self.assertIn(field, result["regressions"])


class Captures(CorpusCase):
    def test_sessions_replay_in_capture_order_one_after_another(self):
        sessions = [c["session_id"] for c in self.captures]
        # Each session's turns are contiguous and sessions keep first-seen order.
        runs = [s for i, s in enumerate(sessions) if i == 0 or sessions[i - 1] != s]
        self.assertEqual(len(runs), len(set(sessions)))
        self.assertEqual(len(set(sessions)), 3)
        self.assertEqual(self.skipped, {})

    def test_a_reordered_capture_directory_replays_by_received_time(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            for name, sid, at in (("000", "s-b", 30), ("001", "s-a", 10), ("002", "s-b", 20), ("003", "s-a", 40)):
                (root / (name + "-req-body")).write_bytes(body([user(name)]))
                (root / (name + "-req-meta.json")).write_text(json.dumps({
                    "exchange_id": int(name), "method": "POST", "path": "/v1/messages?beta=true",
                    "headers": [["x-claude-code-session-id", sid]], "received_at_ms": at}))
            (root / "004-req-body").write_bytes(b"{}")
            (root / "004-req-meta.json").write_text(json.dumps({
                "exchange_id": 4, "method": "POST", "path": "/v1/messages/count_tokens",
                "headers": [["x-claude-code-session-id", "s-a"]], "received_at_ms": 5}))
            captures, skipped = legacy_replay.load_captures(root)
        self.assertEqual([json.loads(c["body"])["messages"][0]["content"][0]["text"] for c in captures],
                         ["001", "003", "002", "000"])
        self.assertEqual(skipped, {"not_messages_post": 1})

    def test_replay_headers_replace_credentials_and_redacted_instance_tokens(self):
        capture = self.captures[1]
        headers = legacy_replay.replay_headers(capture["headers"], capture["session_id"])
        names = [n.lower() for n, _ in headers]
        for dropped in ("host", "content-length", "connection", "accept-encoding"):
            self.assertNotIn(dropped, names)
        values = dict((n.lower(), v) for n, v in headers)
        self.assertEqual(values["authorization"], "Bearer private-replay-not-a-key")
        self.assertRegex(values["x-ck-instance"], r"^replay-[0-9a-f]{24}$")
        self.assertEqual(values["x-claude-code-session-id"], capture["session_id"])
        # Kept headers stay in capture order.
        kept = [n for n, _ in capture["headers"] if n.lower() not in legacy_replay.DROPPED_HEADERS]
        self.assertEqual([n for n, _ in headers], kept)
        # One stable token per session, as one wrapper launch would carry.
        other = legacy_replay.replay_headers(self.captures[2]["headers"], self.captures[2]["session_id"])
        self.assertEqual(dict(other)["x-ck-instance"], values["x-ck-instance"])
        real = legacy_replay.replay_headers([("x-ck-instance", "tok-123")], "s")
        self.assertEqual(real, [("x-ck-instance", "tok-123")])


class PrivateStack(unittest.TestCase):
    def test_config_launches_only_private_ckdev_copies_on_loopback(self):
        private = Path("/tmp/cc-legacy-replay-example")
        config = legacy_replay.subc_config(private, 43210, context_limit_tokens=5000)
        programs = [m["program"] for m in config["modules"].values()]
        self.assertEqual(sorted(programs), [str(private / "bin/ckdev-mc"), str(private / "bin/ckdev-thalamus")])
        gateway = config["modules"]["thalamus"]["env"]
        self.assertEqual(gateway["AIPROXY_LISTEN"], "127.0.0.1:0")
        self.assertEqual(gateway["AIPROXY_UPSTREAM_HTTP"], "127.0.0.1:43210")
        self.assertEqual(gateway["AIPROXY_TRANSFORM_TARGET"], "magic-context")
        self.assertEqual(gateway["AIPROXY_CONTEXT_LIMIT_TOKENS"], "5000")
        self.assertTrue(config["modules"]["thalamus"]["reserved"])
        for value in list(gateway.values()) + [config["storage"]["data_home"],
                                               config["modules"]["magic-context"]["env"]["MAGIC_CONTEXT_STORAGE_DIR"]]:
            if "/" in value and not value.startswith("127.0.0.1"):
                self.assertTrue(value.startswith(str(private)), value)

    def test_environment_points_every_home_into_the_private_directory(self):
        private = Path("/tmp/cc-legacy-replay-example")
        os_environ = dict(legacy_replay.os.environ)
        try:
            legacy_replay.os.environ.update({"SUBC_CONNECTION_FILE": "/live", "AIPROXY_LISTEN": "127.0.0.1:8378",
                                             "MAGIC_CONTEXT_STORAGE_DIR": "/live/mc", "CK_LOG": "debug"})
            env = legacy_replay.private_env(private)
        finally:
            legacy_replay.os.environ.clear()
            legacy_replay.os.environ.update(os_environ)
        for key in ("HOME", "XDG_CONFIG_HOME", "XDG_RUNTIME_DIR", "XDG_DATA_HOME", "XDG_CACHE_HOME", "TMPDIR"):
            self.assertTrue(env[key].startswith(str(private)), key)
        self.assertEqual(env["SUBC_PORT"], "0")
        for key in ("SUBC_CONNECTION_FILE", "AIPROXY_LISTEN", "MAGIC_CONTEXT_STORAGE_DIR", "CK_LOG"):
            self.assertNotIn(key, env)

    def test_live_ports_are_refused(self):
        for port in (8378, 9999):
            with self.assertRaises(RuntimeError):
                legacy_replay.check_port("gateway", port)
        legacy_replay.check_port("gateway", 51234)


class SyntheticCorpus(CorpusCase):
    def test_bodies_have_claude_code_structure(self):
        conversational = [json.loads(c["body"]) for c in self.captures if len(json.loads(c["body"])["messages"]) > 1]
        self.assertGreater(len(conversational), 10)
        for obj in conversational:
            self.assertGreaterEqual(len(obj["system"]), 2)
            self.assertTrue(obj["system"][0]["text"].startswith("x-anthropic-billing-header:"))
            self.assertTrue(any("cache_control" in b for b in obj["system"]))
            self.assertIn("cache_control", obj["messages"][-1]["content"][-1])
            self.assertLessEqual(rep.cache_marker_count(obj), 4)
        parents = [o for o in conversational if len(o["tools"]) > 5]
        reduce_tool = [t for t in parents[0]["tools"] if t["name"] == "mcp__subc__magic-context_ctx_reduce"]
        self.assertEqual(reduce_tool[0]["input_schema"],
                         {"type": "object", "required": ["drop"], "additionalProperties": False,
                          "properties": {"drop": reduce_tool[0]["input_schema"]["properties"]["drop"]}})
        self.assertEqual(set(reduce_tool[0]["input_schema"]["properties"]["drop"]), {"type", "description"})
        raw = b"".join(c["body"] for c in self.captures)
        self.assertIn(b'"type":"thinking"', raw)
        self.assertIn(b'"signature":"', raw)
        self.assertIn(b"\\n", raw)
        self.assertIn("\u2014".encode(), raw)

    def test_corpus_covers_subagent_side_request_in_array_scope_and_clear(self):
        agents = {c["agent"] for c in self.captures if c["agent"]}
        self.assertEqual(len(agents), 1)
        side = [c for c in self.captures if len(json.loads(c["body"])["messages"]) == 1
                and "tools" not in json.loads(c["body"])]
        self.assertEqual(len(side), 2)
        in_array = [c for c in self.captures if b"\"role\":\"system\"" in c["body"] and not c["agent"]]
        self.assertTrue(in_array)
        by_session = {}
        for c in self.captures:
            by_session.setdefault(c["session_id"], []).append(len(json.loads(c["body"])["messages"]))
        self.assertTrue(any(any(b < a for a, b in zip(n, n[1:])) for n in by_session.values()),
                        "one session must restart its history")


if __name__ == "__main__":
    unittest.main()
