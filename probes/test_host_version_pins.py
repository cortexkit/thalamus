"""Check the real-host rigs use the releases staged by the current fetchers."""

from pathlib import Path
import unittest


ROOT = Path(__file__).resolve().parent.parent


class HostVersionPinsTests(unittest.TestCase):
    def test_macos_stager_pins_the_current_archives_and_binaries(self):
        script = (ROOT / "probes/macos-hosts/fetch.sh").read_text()
        for expected in (
            "@opencode/cli-darwin-arm64@2.3.0",
            "@anthropic-ai/claude-code-darwin-arm64@2.1.326",
            "pi-1.5.2-dependencies.tar.gz",
            "= 'opencode v2.3.0' ]",
            "= '2.1.326 (Claude Code)' ]",
            "= '1.5.2' ]",
            "sha512-ey2HOWX2DK2YJrKta5a+pcvIlkiCyJJsN7NjkJZPsVg9TDXpQWE1OJLWVFqjxZcWNtaMjvKYlrlCY6g8Z2Lb+A==",
            "sha512-u6Gk/xJdrSVbnJ4LsObftgY8/oAWv0YNkWmIirPtLrf80ocIve1VeJeoQTLJ5IkgQOSEIHMTt5V5McY/25cdPg==",
            "9f3147cae4ca323827d3ca39451b0d3431b2906e79a08e9b09d1eb34bb703f52",
            "e214ad76dcc0e846b03be28ed1c2734aacd4e27acb527cb7f8a9e2bed644e837",
        ):
            with self.subTest(expected=expected):
                self.assertIn(expected, script)
        for stale in ("2.2.3", "2.1.318", "1.5.0"):
            self.assertNotIn(stale, script)

    def test_conformance_and_restart_rigs_accept_current_hosts(self):
        files = (
            "probes/harness-llm-runner-conformance/linux-kit.sh",
            "crates/thalamus-harness-module/tests/restart_survival_real.rs",
        )
        launcher = (ROOT / files[0]).read_text()
        self.assertIn('host_version="opencode v2.3.0"', launcher)
        self.assertIn('host_version="2.1.326 (Claude Code)"', launcher)
        self.assertIn('[[ $("$PI_BIN" --version) == "1.5.2" ]]', launcher)
        restart = (ROOT / files[1]).read_text()
        self.assertIn('version(&opencode2, &scratch.join("opencode2")),\n            "opencode v2.3.0"', restart)
        self.assertIn('version(&pi, &scratch.join("pi")),\n            "1.5.2"', restart)
        rig = (ROOT / "probes/harness-llm-runner-conformance/tests/support/rig.rs").read_text()
        self.assertIn('assert_eq!(version_of(&opencode), "opencode v2.3.0")', rig)


if __name__ == "__main__":
    unittest.main()
