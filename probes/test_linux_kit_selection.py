#!/usr/bin/env python3
"""The filtered entry point preserves selections without running the whole kit."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest


class Selection(unittest.TestCase):
    def test_named_selection_delegates_without_positional_binary_arguments(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / "linux-kit.sh"
            shutil.copyfile(Path(__file__).parent / "harness-llm-runner-conformance/linux-kit.sh", script)
            (root / "filtered-kit.sh").write_text('printf "selected=%s\\n" "$KIT_CASES"\n')
            environment = dict(os.environ, KIT_CASES="restart_survival_model_step,restart_survival_event_log")
            result = subprocess.run(["bash", str(script)], env=environment, capture_output=True, text=True)
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout, "selected=" + environment["KIT_CASES"] + "\n")

    def test_filtered_mode_never_silently_ignores_legacy_binary_arguments(self):
        script = Path(__file__).parent / "harness-llm-runner-conformance/linux-kit.sh"
        result = subprocess.run(["bash", str(script), "a-repository", "a-binary"],
                                env=dict(os.environ, KIT_CASES="restart_survival_model_step"),
                                capture_output=True, text=True)
        self.assertEqual(result.returncode, 2)
        self.assertIn("accepts no positional arguments", result.stderr)

    def test_filtered_entrypoint_exports_default_and_caller_tmpdir(self):
        script = Path(__file__).parent / "harness-llm-runner-conformance/filtered-kit.sh"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            watchdog = root / "probes/linux_resource_watchdog.py"
            watchdog.parent.mkdir()
            watchdog.write_text('import os; print(os.environ["TMPDIR"])\n')
            environment = dict(os.environ, KIT_PROOF_REPOSITORY=str(root),
                               LINUX_FILTERED_EVIDENCE=str(root / "evidence"))
            environment.pop("KIT_RESOURCE_WATCHDOG_PID", None)
            environment.pop("TMPDIR", None)
            self.assertEqual(subprocess.check_output(["bash", script], env=environment, text=True).strip(), "/tmp")
            environment["TMPDIR"] = temporary
            self.assertEqual(subprocess.check_output(["bash", script], env=environment, text=True).strip(), temporary)

    @unittest.skipUnless(os.uname().sysname == "Linux", "the full kit is Linux-only")
    def test_full_kit_builds_test_holder_and_selects_loopback_cases(self):
        kit = Path(__file__).parent / "harness-llm-runner-conformance/linux-kit.sh"
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)

            def write(path, text, mode=0o644):
                path = root / path
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
                path.chmod(mode)
                return path

            def git(*args):
                return subprocess.check_output(["git", *args], cwd=root, text=True).strip()

            git("init", "-q")
            git("-c", "user.name=Test", "-c", "user.email=test@example.invalid", "-c",
                "commit.gpgsign=false", "commit", "--allow-empty", "-qm", "fixture")
            pin = git("rev-parse", "HEAD")
            script = write("probes/harness-llm-runner-conformance/linux-kit.sh", kit.read_text())
            write("Cargo.toml", f'[workspace.metadata.subc-test-daemon]\nrev = "{pin}"\n')
            write("pi-extension/thalamus/package.json", '{"devDependencies":{"@earendil-works/pi-coding-agent":"1.7.0"}}')
            pi = write("bin/pi", "#!/bin/sh\necho 1.7.0\n", 0o755)
            opencode = write("bin/opencode", "#!/bin/sh\necho 'opencode v2.4.3'\n", 0o755)
            opencode_244 = write("bin/opencode-2.4.4", "#!/bin/sh\necho 'opencode v2.4.4'\n", 0o755)
            claude = write("bin/claude", "#!/bin/sh\necho '2.1.332 (Claude Code)'\n", 0o755)
            for name, executable in [("opencode", opencode), ("claude-code", claude)]:
                write(f"probes/{name}-linux/fetch.sh", f'mkdir -p "$1"; cp "{executable}" "$1/"\n')
            write("bin/cargo", r'''#!/bin/sh
printf '%s\t%s\t%s\n' "${TMPDIR-}" "${THALAMUS_TEST_HOLDER_IMAGE-}" "$*" >> "$CARGO_CALLS"
case "$*" in
    *'--bin ck-subc --bin ck-bus'*)
        echo '{"reason":"compiler-artifact","target":{"name":"ck-subc"},"executable":"/unused/ck-subc"}'
        echo '{"reason":"compiler-artifact","target":{"name":"ck-bus"},"executable":"/unused/ck-bus"}' ;;
    *real_runner_conformance*)
        echo 'PASS fixture' > "$CONFORMANCE_REPORT" ;;
esac
''', 0o755)
            write("bin/rustc", "#!/bin/sh\necho 'test stub'\n", 0o755)

            opencode_exclusions = [
                "long_session_cost::", "opencode2_turn_cost_at_1k_and_150k_messages",
                "opencode2_turn_cost_by_turns_taken", "opencode2_unasked_step_cost_by_window_size",
                "opencode2_server_cost_by_concurrent_capped_sessions",
            ]
            for host, binary, exclusions in [
                ("opencode2", opencode, opencode_exclusions),
                ("opencode2", opencode_244, opencode_exclusions),
                ("claude-code", claude, ["real_claude_code_renders_a_view_mid_tool_loop_on_a_live_model"]),
            ]:
                with self.subTest(host=host, binary=binary.name):
                    calls = root / f"{binary.name}-calls"
                    target = root / "build"
                    environment = dict(os.environ, PATH=f"{root}/bin:{os.environ['PATH']}", KIT_HOST=host,
                                       KIT_CASES="", PI_BIN=str(pi), CARGO_TARGET_DIR=str(target),
                                       CARGO_CALLS=str(calls), THALAMUS_TEST_HOLDER_IMAGE="",
                                       LINUX_KIT_EVIDENCE=str(root / f"{binary.name}-evidence"))
                    environment.pop("TMPDIR", None)
                    result = subprocess.run(
                        ["bash", "-c", 'export KIT_RESOURCE_WATCHDOG_PID=$PPID; exec bash "$@"',
                         "kit-test", script, root, binary], env=environment, capture_output=True, text=True, timeout=45,
                    )
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    records = [line.split("\t", 2) for line in calls.read_text().splitlines()]
                    build = next((i for i, (_, _, args) in enumerate(records) if "--bin ck-thalamus-harness" in args), None)
                    if build is None:
                        self.fail("the real suite needs a test-support holder build")
                    self.assertEqual(records[build][0:2], ["/tmp", ""])
                    self.assertIn("--features test-support", records[build][2])
                    _, holder, run = records[build + 1]
                    self.assertEqual(holder, str(target / "debug/ck-thalamus-harness"))
                    self.assertTrue(run.startswith("nextest run "), run)
                    self.assertIn("--features test-support", run)
                    self.assertIn("--run-ignored only", run)
                    self.assertIn(f"test(/^runner::tests_{host.replace('-', '_')}_real::/)", run)
                    self.assertIn("and not test(/::", run)
                    for excluded in exclusions:
                        self.assertIn(excluded, run)


if __name__ == "__main__":
    unittest.main()
