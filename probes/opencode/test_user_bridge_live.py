"""Refusal interpretation without starting OpenCode or touching its state."""
from argparse import Namespace
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from probes.opencode import user_bridge_live as live


class UserBridgeRefusalEvidence(unittest.TestCase):
    def probe(self, error="THALAMUS_MODEL_SEND_REFUSED"):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        base = Path(directory.name)
        probe = live.Probe.__new__(live.Probe)
        probe.root, probe.evidence, probe.password = base / "runtime", base / "retained", "private-password"
        probe.root.mkdir()
        (probe.root / "host.log").write_text(f'timestamp=now level=ERROR ref=err_probe error="Error: {error}" cause="private-password"\n')
        return probe

    def test_private_reply_accepts_only_zero_sends_for_this_prompt(self):
        probe = self.probe()
        reply = {"code": "THALAMUS_MODEL_SEND_REFUSED"}
        with patch.object(live.Mock, "requests", [{"old_request": True}]):
            self.assertEqual(probe.refusal(reply, 1, timeout=0), {"marker": "THALAMUS_MODEL_SEND_REFUSED", "source": "reply"})
            self.assertIsNone(probe.refusal(reply, 0, timeout=0))

    def test_stock_reply_uses_retained_redacted_host_log(self):
        probe = self.probe()
        reply = json.dumps({"name": "UnknownError", "data": {"ref": "err_probe"}})
        with patch.object(live.Mock, "requests", []):
            evidence = probe.refusal(reply, 0, timeout=0)
            self.assertEqual(evidence, {"marker": "THALAMUS_MODEL_SEND_REFUSED", "source": "retained-server-log", "ref": "err_probe", "log": str(probe.evidence / "host.log")})
            self.assertNotIn("private-password", (probe.evidence / "host.log").read_text())
            (probe.root / "host.log").write_text('timestamp=now ref=err_probe error="DifferentError"\n')
            self.assertIsNone(probe.refusal(reply, 0, timeout=0))

    def test_unknown_error_with_another_cause_is_not_a_refusal(self):
        probe = self.probe("DifferentError")
        with patch.object(live.Mock, "requests", []):
            self.assertIsNone(probe.refusal({"name": "UnknownError", "data": {"ref": "err_probe"}}, 0, timeout=0))

    def test_stock_reply_cannot_hide_a_provider_send(self):
        probe = self.probe()
        with patch.object(live.Mock, "requests", [{"body": {}}]):
            self.assertIsNone(probe.refusal({"name": "UnknownError", "data": {"ref": "err_probe"}}, 0, timeout=0))

    def test_stock_reply_waits_for_delayed_log_flush(self):
        probe = self.probe()
        clock = [0.0]
        # Simulate a record arriving after the old two-second deadline.
        visible_at = 3.0

        def refresh():
            probe.evidence.mkdir(parents=True, exist_ok=True)
            if clock[0] >= visible_at:
                (probe.evidence / "host.log").write_text('timestamp=now ref=err_probe error="THALAMUS_MODEL_SEND_REFUSED"\n')

        def advance(seconds):
            clock[0] += seconds

        with patch.object(live.Mock, "requests", []), patch.object(probe, "retain_evidence", side_effect=refresh), patch.object(live.time, "monotonic", side_effect=lambda: clock[0]), patch.object(live.time, "sleep", side_effect=advance):
            evidence = probe.refusal(json.dumps({"name": "UnknownError", "data": {"ref": "err_probe"}}), 0)
        self.assertIsNotNone(evidence)
        self.assertGreater(clock[0], 2)
        self.assertLess(clock[0], live.REFUSAL_LOG_WAIT_SECONDS)

    def test_prompt_keeps_the_current_reply_separate_from_old_history(self):
        probe = self.probe("DifferentError")
        reply = json.dumps({"name": "UnknownError", "data": {"ref": "err_probe"}})
        history = [{"old_error": "THALAMUS_MODEL_SEND_REFUSED"}]
        probe.call = Mock(side_effect=[(500, reply), (200, history)])
        status, current, transcript = probe.prompt("session", "new prompt")
        self.assertEqual(status, 500)
        self.assertEqual(current, reply)
        self.assertEqual(json.loads(transcript), [reply, history])
        with patch.object(live.Mock, "requests", []):
            self.assertIsNone(probe.refusal(current, 0, timeout=0), "an old history error counted as this prompt's refusal")

    def test_default_evidence_is_retained_outside_the_private_runtime(self):
        guard = Mock()
        guard.new_runtime_dir.return_value = Path("/scratch/private-run")
        with patch.object(live, "ProcessGroupManager", return_value=guard):
            probe = live.Probe(Namespace(evidence=None))
        self.assertEqual(probe.evidence, live.ROOT / ".cortexkit/internal-docs/research/user-bridge-live/private-run")


if __name__ == "__main__":
    unittest.main()
