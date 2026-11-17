"""Check generated rehearsal fixtures, without starting a host."""
import tempfile
import unittest
from pathlib import Path

from loader_probe import COMMON, LoaderModule, loader_text, version_folder


class Recorder:
    def log(self, *args, **kwargs):
        pass


class LoaderFixtures(unittest.TestCase):
    def test_original_loader_does_not_blacklist_or_require_completion(self):
        _, loader, entry = loader_text()
        self.assertNotIn("failures.has", loader)
        self.assertNotIn("mod.complete", loader)
        self.assertIn("await import(path)", loader)
        self.assertIn("codemode:false", entry)

    def test_guarded_loader_checks_completion_and_every_delegate_before_commit(self):
        common, loader, entry = loader_text(True, "thalamus")
        self.assertIn('Symbol.for("swap-probe.failedPaths")', common)
        self.assertIn("failures.has(wanted)", loader)
        self.assertIn("failures.add(wanted)", loader)
        self.assertLess(loader.index("mod.complete !== wanted"), loader.index("await mod.create"))
        self.assertLess(loader.index('typeof candidate[name] !== "function"'), loader.index("current = candidate"))
        self.assertIn('["prompt", "context", "tool", "gate"]', loader)
        self.assertIn('permission:"thalamus"', entry)

    def test_version_calls_also_report_process_failures(self):
        # Version modules make the ordinary calls after a failed loader import.
        self.assertIn('failed_paths:[...globalThis[Symbol.for("swap-probe.failedPaths")]]', COMMON)

    def test_completion_marker_is_last_statement_even_in_throwing_fixture(self):
        with tempfile.TemporaryDirectory() as directory:
            path = version_folder(Path(directory), "throw", "throw", complete=True)
            text = path.read_text()
            self.assertLess(text.index('throw new Error("PROBE_TOP_LEVEL_THROW")'), text.index("export const complete"))
            self.assertTrue(text.rstrip().endswith('";'))
            self.assertIn(path.as_uri(), text.splitlines()[-1])
            self.assertTrue((path.parent / "identity.ts").exists())

    def test_registration_reply_and_fetch_failure(self):
        capture = Recorder()
        module = LoaderModule(capture, ["session-a"], Path("/probe/A/index.ts"))
        answer = module.reply("/oc2/registrations", {"version": "A"})
        assert answer is not None
        reply, status = answer
        self.assertEqual(status, 200)
        self.assertEqual(reply["sessions"][0]["session_id"], "session-a")
        self.assertEqual(reply["sessions"][0]["allowed"], ["probe_tick"])
        module.fail_version = "bad"
        answer = module.reply("/oc2/registrations", {"version": "bad"})
        assert answer is not None
        self.assertEqual(answer[1], 503)


if __name__ == "__main__":
    unittest.main()
