"""Refusal evidence uses one server record, not nearby unrelated error text."""
import io
import json
from email.message import Message
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import urllib.error

from probes.opencode.refusal_evidence import MODEL_SEND_REFUSED, model_refusal_evidence
from probes.opencode import probe


class RefusalEvidence(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.log = Path(directory.name) / "retained-server.log"
        self.reply = {"name": "UnknownError", "data": {"ref": "err_05c9b6a4"}}

    def record(self, ref="err_05c9b6a4", error=MODEL_SEND_REFUSED):
        # Same key/value framing as the retained stock OpenCode ERROR entry.
        return f'timestamp=2026-10-18T09:29:03.097Z level=ERROR run=41fa490c message=failed ref={ref} error="Error: {error}" cause="Error: {error}\\n    at gate"\n'

    def test_direct_reply_is_evidence_without_a_server_log(self):
        evidence = model_refusal_evidence({"code": MODEL_SEND_REFUSED}, [], self.log)
        self.assertEqual(evidence, {"marker": MODEL_SEND_REFUSED, "source": "reply"})
        self.assertFalse(self.log.exists())

    def test_stock_unknown_error_matches_the_retained_record(self):
        self.log.write_text(self.record())
        evidence = model_refusal_evidence(self.reply, [], self.log)
        self.assertEqual(evidence, {"marker": MODEL_SEND_REFUSED, "source": "retained-server-log", "ref": "err_05c9b6a4", "log": str(self.log)})

    def test_http_error_json_body_uses_the_retained_record(self):
        self.log.write_text(self.record())
        error = urllib.error.HTTPError("http://127.0.0.1:1/message", 500, "failed", Message(), io.BytesIO(json.dumps(self.reply).encode()))
        with patch("urllib.request.urlopen", side_effect=error):
            status, reply = probe.request("http://127.0.0.1:1", "POST", "/message")
        self.assertEqual(status, 500)
        self.assertIsInstance(reply, str, "the fixture must exercise the real HTTPError return type")
        self.assertEqual(model_refusal_evidence(reply, [], self.log), {"marker": MODEL_SEND_REFUSED, "source": "retained-server-log", "ref": "err_05c9b6a4", "log": str(self.log)})
        self.log.write_text(self.record(error="DifferentError"))
        self.assertIsNone(model_refusal_evidence(reply, [], self.log))

    def test_unknown_ref_with_a_different_error_is_rejected(self):
        self.log.write_text(self.record(error="DifferentError"))
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))

    def test_ref_cannot_match_a_different_log_record(self):
        self.log.write_text(self.record(ref="err_other") + self.record(error="DifferentError"))
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))

    def test_quoted_payload_ref_is_not_the_record_ref(self):
        self.log.write_text(self.record(ref="err_other", error=MODEL_SEND_REFUSED + " ref=err_05c9b6a4"))
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))

    def test_marker_from_another_line_is_not_evidence(self):
        self.log.write_text(self.record(error="DifferentError") + json.dumps({"code": MODEL_SEND_REFUSED}) + "\n")
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))

    def test_marker_in_a_stack_filename_is_not_a_named_refusal(self):
        self.log.write_text('timestamp=now ref=err_05c9b6a4 error="DifferentError" cause="DifferentError\\n    at /tmp/THALAMUS_MODEL_SEND_REFUSED.mjs:1"\n')
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))

    def test_provider_requests_disqualify_both_reply_forms(self):
        self.log.write_text(self.record())
        self.assertIsNone(model_refusal_evidence({"code": MODEL_SEND_REFUSED}, [{"body": {}}], self.log))
        self.assertIsNone(model_refusal_evidence(self.reply, [{"body": {}}], self.log))

    def test_a_send_during_evidence_refresh_disqualifies_the_prompt(self):
        sent = []

        def refresh():
            self.log.write_text(self.record())
            sent.append({"body": {}})

        self.assertIsNone(model_refusal_evidence(self.reply, lambda: sent, self.log, refresh=refresh))

    def test_refresh_writes_the_retained_file_before_validation(self):
        evidence = model_refusal_evidence(self.reply, [], self.log, refresh=lambda: self.log.write_text(self.record()))
        self.assertEqual(evidence, {"marker": MODEL_SEND_REFUSED, "source": "retained-server-log", "ref": "err_05c9b6a4", "log": str(self.log)})

    def test_incomplete_trailing_cause_uses_only_complete_earlier_fields(self):
        self.log.write_text('timestamp=now ref=err_05c9b6a4 error="Error: THALAMUS_MODEL_SEND_REFUSED" cause="unfinished')
        self.assertIsNotNone(model_refusal_evidence(self.reply, [], self.log))
        self.log.write_text('timestamp=now ref=err_other error="DifferentError" cause="ref=err_05c9b6a4 THALAMUS_MODEL_SEND_REFUSED')
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))
        self.log.write_text('timestamp=now ref=err_05c9b6a4 error="DifferentError" cause="THALAMUS_MODEL_SEND_REFUSED')
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))

    def test_missing_log_or_missing_ref_is_not_evidence(self):
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))
        self.assertIsNone(model_refusal_evidence({"name": "UnknownError", "data": {}}, [], self.log))

    def test_json_log_record_requires_the_same_ref_and_error(self):
        self.log.write_text(json.dumps({"ref": "err_05c9b6a4", "error": MODEL_SEND_REFUSED}) + "\n")
        self.assertIsNotNone(model_refusal_evidence(self.reply, [], self.log))
        self.log.write_text(json.dumps({"ref": "err_05c9b6a4", "error": "WrappedError", "cause": "Error: " + MODEL_SEND_REFUSED}) + "\n")
        self.assertIsNotNone(model_refusal_evidence(self.reply, [], self.log))
        self.log.write_text(json.dumps({"ref": "err_other", "error": MODEL_SEND_REFUSED}) + "\n")
        self.assertIsNone(model_refusal_evidence(self.reply, [], self.log))


if __name__ == "__main__":
    unittest.main()
