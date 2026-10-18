import hashlib
import json
from pathlib import Path
import unittest

from managed_system import check_managed_system


ROOT = Path(__file__).resolve().parents[2]


class ManagedSystemTests(unittest.TestCase):
    def test_pinned_prepared_bytes_match_the_captured_body(self):
        vectors = json.loads((ROOT / "crates/thalamus-harness-module/testdata/mc-relay-pi-v1/relay-pi-v1.json").read_text())
        expected = next(case["expected"] for case in vectors["cases"] if case["id"] == "system-prompt-first-turn")
        body = {"messages": [{"role": "system", "content": expected["systemPrompt"]}]}
        self.assertEqual(check_managed_system(body, expected["digest"]), {
            "status": "managed", "expected_digest": expected["digest"], "actual_digest": expected["digest"],
        })
        body["messages"][0]["content"] += " "
        self.assertEqual(check_managed_system(body, expected["digest"])["status"], "unmanaged")

    def test_real_pi_recording_checks_wire_system_not_an_expected_proxy(self):
        fixture = json.loads((ROOT / "pi-extension/thalamus/test/fixtures/pi-1.3.0-request.json").read_text())
        for step in fixture["steps"]:
            body = step["before_provider_request"]["payload"]
            digest = hashlib.sha256(step["context"]["systemPrompt"].encode("utf-8")).hexdigest()
            self.assertEqual(check_managed_system(body, digest)["status"], "managed")
            self.assertEqual(check_managed_system(body, "0" * 64)["status"], "unmanaged")

    def test_multi_block_system_requires_exactly_one_prepared_block(self):
        prepared = "Magic Context's exact prepared prompt."
        digest = hashlib.sha256(prepared.encode("utf-8")).hexdigest()
        body = {"messages": [
            {"role": "system", "content": "You are Claude Code."},
            {"role": "developer", "content": prepared},
            {"role": "system", "content": [{"type": "text", "text": "Later provider update."}]},
        ]}
        result = check_managed_system(body, digest)
        self.assertEqual(result["status"], "managed")
        self.assertEqual(result["expected_digest"], digest)
        self.assertEqual(result["actual_digests"], [
            hashlib.sha256(text.encode("utf-8")).hexdigest()
            for text in ("You are Claude Code.", prepared, "Later provider update.")
        ])

        body["messages"].append({"role": "system", "content": prepared})
        self.assertEqual(check_managed_system(body, digest)["reason"], "ambiguous_provider_system")
        body["messages"].pop(1)
        body["messages"].pop()
        self.assertEqual(check_managed_system(body, digest)["reason"], "prepared_prompt_missing")

    def test_refused_requires_zero_requests_and_this_steps_named_diagnostic(self):
        for reason in (
                "system_prompt_missing", "system_prompt_modified", "system_prompt_duplicated",
                "system_prompt_unmanaged_alongside"):
            evidence = {"code": "THALAMUS_MODEL_SEND_REFUSED", "reason": reason, "hook": "pi.before_provider_request"}
            self.assertEqual(check_managed_system(None, None, evidence), {"status": "refused", "evidence": evidence})
        self.assertEqual(check_managed_system(None, None)["status"], "unmanaged")
        evidence = {"code": "THALAMUS_MODEL_SEND_REFUSED", "reason": "system_prompt_modified", "hook": "pi.before_provider_request"}
        self.assertEqual(check_managed_system(None, None, {**evidence, "reason": "PRIVATE error"})["status"], "unmanaged")
        body = {"messages": [{"role": "developer", "content": "sent anyway"}]}
        self.assertEqual(check_managed_system(body, "0" * 64, evidence)["status"], "unmanaged")

    def test_missing_digest_or_ambiguous_shape_never_claims_managed(self):
        for body in ({}, {"messages": []}, {"messages": [{"role": "system", "content": [
                {"type": "text", "text": "one"}, {"type": "text", "text": "two"}]}]},
                {"messages": [{"role": "system", "content": {"text": "unreadable"}}]}):
            self.assertEqual(check_managed_system(body, "0" * 64)["status"], "unmanaged")
        self.assertEqual(check_managed_system({"messages": []}, None)["status"], "unmanaged")


if __name__ == "__main__":
    unittest.main()
