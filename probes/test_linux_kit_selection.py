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
            write("pi-extension/thalamus/package.json", '{"devDependencies":{"@earendil-works/pi-coding-agent":"1.12.0"}}')
            pi = write("bin/pi", "#!/bin/sh\necho 1.12.0\n", 0o755)
            opencode = write("bin/opencode", "#!/bin/sh\necho 'opencode v2.4.6'\n", 0o755)
            opencode_250 = write("bin/opencode-2.5.0", "#!/bin/sh\necho 'opencode v2.5.0'\n", 0o755)
            opencode_251 = write("bin/opencode-2.5.1", "#!/bin/sh\necho 'opencode v2.5.1'\n", 0o755)
            opencode_262 = write("bin/opencode-2.6.2", "#!/bin/sh\necho 'opencode v2.6.2'\n", 0o755)
            opencode_263 = write("bin/opencode-2.6.3", "#!/bin/sh\necho 'opencode v2.6.3'\n", 0o755)
            opencode_264 = write("bin/opencode-2.6.4", "#!/bin/sh\necho 'opencode v2.6.4'\n", 0o755)
            opencode_265 = write("bin/opencode-2.6.5", "#!/bin/sh\necho 'opencode v2.6.5'\n", 0o755)
            opencode_266 = write("bin/opencode-2.6.6", "#!/bin/sh\necho 'opencode v2.6.6'\n", 0o755)
            opencode_267 = write("bin/opencode-2.6.7", "#!/bin/sh\necho 'opencode v2.6.7'\n", 0o755)
            opencode_245 = write("bin/opencode-2.4.5", "#!/bin/sh\necho 'opencode v2.4.5'\n", 0o755)
            opencode_244 = write("bin/opencode-2.4.4", "#!/bin/sh\necho 'opencode v2.4.4'\n", 0o755)
            claude = write("bin/claude", "#!/bin/sh\necho '2.1.358 (Claude Code)'\n", 0o755)
            claude_357 = write("bin/claude-2.1.357", "#!/bin/sh\necho '2.1.357 (Claude Code)'\n", 0o755)
            claude_356 = write("bin/claude-2.1.356", "#!/bin/sh\necho '2.1.356 (Claude Code)'\n", 0o755)
            claude_355 = write("bin/claude-2.1.355", "#!/bin/sh\necho '2.1.355 (Claude Code)'\n", 0o755)
            claude_354 = write("bin/claude-2.1.354", "#!/bin/sh\necho '2.1.354 (Claude Code)'\n", 0o755)
            claude_353 = write("bin/claude-2.1.353", "#!/bin/sh\necho '2.1.353 (Claude Code)'\n", 0o755)
            claude_352 = write("bin/claude-2.1.352", "#!/bin/sh\necho '2.1.352 (Claude Code)'\n", 0o755)
            claude_351 = write("bin/claude-2.1.351", "#!/bin/sh\necho '2.1.351 (Claude Code)'\n", 0o755)
            claude_350 = write("bin/claude-2.1.350", "#!/bin/sh\necho '2.1.350 (Claude Code)'\n", 0o755)
            claude_349 = write("bin/claude-2.1.349", "#!/bin/sh\necho '2.1.349 (Claude Code)'\n", 0o755)
            claude_348 = write("bin/claude-2.1.348", "#!/bin/sh\necho '2.1.348 (Claude Code)'\n", 0o755)
            claude_347 = write("bin/claude-2.1.347", "#!/bin/sh\necho '2.1.347 (Claude Code)'\n", 0o755)
            claude_346 = write("bin/claude-2.1.346", "#!/bin/sh\necho '2.1.346 (Claude Code)'\n", 0o755)
            claude_341 = write("bin/claude-2.1.341", "#!/bin/sh\necho '2.1.341 (Claude Code)'\n", 0o755)
            rollback = write("bin/rollback/claude", "#!/bin/sh\necho '2.1.337 (Claude Code)'\n", 0o755)
            older_rollback = write("bin/older-rollback/claude", "#!/bin/sh\necho '2.1.336 (Claude Code)'\n", 0o755)
            previous = write("bin/previous/claude", "#!/bin/sh\necho '2.1.335 (Claude Code)'\n", 0o755)
            older = write("bin/older/claude", "#!/bin/sh\necho '2.1.332 (Claude Code)'\n", 0o755)
            write("probes/opencode-linux/fetch.sh", r'''mkdir -p "$1"
printf '#!/bin/sh\necho "opencode v%s"\n' "${2:-2.4.6}" > "$1/opencode"
chmod +x "$1/opencode"
''')
            write("probes/claude-code-linux/fetch.sh", '''mkdir -p "$1"
printf '%s\n' "${2:-2.1.358}" >> "$CLAUDE_FETCH_CALLS"
printf '#!/bin/sh\necho "%s (Claude Code)"\n' "${2:-2.1.358}" > "$1/claude"
chmod +x "$1/claude"
''')
            write("bin/cargo", r'''#!/bin/sh
printf '%s\t%s\t%s\n' "${TMPDIR-}" "${THALAMUS_TEST_HOLDER_IMAGE-}" "$*" >> "$CARGO_CALLS"
case "$*" in
    *'--bin ck-subc --bin ck-bus'*)
        echo '{"reason":"compiler-artifact","target":{"name":"ck-subc"},"executable":"/unused/ck-subc"}'
        echo '{"reason":"compiler-artifact","target":{"name":"ck-bus"},"executable":"/unused/ck-bus"}' ;;
    *real_runner_conformance*)
        echo 'PASS fixture' > "$CONFORMANCE_REPORT" ;;
    *'--run-ignored only'*)
        if [ "$KIT_HOST" = opencode2 ]; then "$THALAMUS_OPENCODE2_COMPARE_BIN" --version; fi ;;
esac
''', 0o755)
            write("bin/rustc", "#!/bin/sh\necho 'test stub'\n", 0o755)

            opencode_exclusions = [
                "long_session_cost::", "opencode2_turn_cost_at_1k_and_150k_messages",
                "opencode2_turn_cost_by_turns_taken", "opencode2_unasked_step_cost_by_window_size",
                "opencode2_server_cost_by_concurrent_capped_sessions",
            ]
            claude_exclusions = ["real_claude_code_renders_a_view_mid_tool_loop_on_a_live_model"]
            compare_versions = {
                opencode: "2.4.5",
                opencode_244: "2.4.5",
                opencode_245: "2.4.6",
                opencode_250: "2.4.6",
                opencode_251: "2.5.0",
                opencode_262: "2.5.1",
                opencode_263: "2.5.1",
                opencode_264: "2.5.1",
                opencode_265: "2.5.1",
                opencode_266: "2.5.1",
                opencode_267: "2.5.1",
            }
            for host, binary, version, fetched, exclusions in [
                ("opencode2", opencode, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_251, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_262, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_263, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_264, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_265, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_266, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_267, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_250, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_245, "2.1.358", "2.1.358", opencode_exclusions),
                ("opencode2", opencode_244, "2.1.358", "2.1.358", opencode_exclusions),
                ("claude-code", claude, "2.1.358", "2.1.357", claude_exclusions),
                ("claude-code", claude_357, "2.1.357", "2.1.356", claude_exclusions),
                ("claude-code", claude_356, "2.1.356", "2.1.355", claude_exclusions),
                ("claude-code", claude_355, "2.1.355", "2.1.354", claude_exclusions),
                ("claude-code", claude_354, "2.1.354", "2.1.353", claude_exclusions),
                ("claude-code", claude_353, "2.1.353", "2.1.352", claude_exclusions),
                ("claude-code", claude_352, "2.1.352", "2.1.351", claude_exclusions),
                ("claude-code", claude_351, "2.1.351", "2.1.350", claude_exclusions),
                ("claude-code", claude_350, "2.1.350", "2.1.349", claude_exclusions),
                ("claude-code", claude_349, "2.1.349", "2.1.348", claude_exclusions),
                ("claude-code", claude_348, "2.1.348", "2.1.347", claude_exclusions),
                ("claude-code", claude_347, "2.1.347", "2.1.346", claude_exclusions),
                ("claude-code", claude_346, "2.1.346", "2.1.341", claude_exclusions),
                ("claude-code", claude_341, "2.1.341", "2.1.337", claude_exclusions),
                ("claude-code", rollback, "2.1.337", "2.1.336", claude_exclusions),
                ("claude-code", older_rollback, "2.1.336", "2.1.335", claude_exclusions),
                ("claude-code", previous, "2.1.335", "2.1.332", claude_exclusions),
                ("claude-code", older, "2.1.332", "2.1.331", claude_exclusions),
            ]:
                with self.subTest(host=host, binary=binary.name, claude_version=version):
                    calls = root / f"{binary.name}-{version}-calls"
                    fetch_calls = root / f"{binary.name}-{version}-claude-fetch"
                    target = root / "build"
                    environment = dict(os.environ, PATH=f"{root}/bin:{os.environ['PATH']}", KIT_HOST=host,
                                       KIT_CASES="", PI_BIN=str(pi), CARGO_TARGET_DIR=str(target),
                                       CARGO_CALLS=str(calls), CLAUDE_FETCH_CALLS=str(fetch_calls),
                                       THALAMUS_TEST_HOLDER_IMAGE="", THALAMUS_OPENCODE2_COMPARE_BIN="",
                                       LINUX_KIT_EVIDENCE=str(root / f"{binary.name}-evidence"))
                    environment.pop("TMPDIR", None)
                    result = subprocess.run(
                        ["bash", "-c", 'export KIT_RESOURCE_WATCHDOG_PID=$PPID; exec bash "$@"',
                         "kit-test", script, root, binary], env=environment, capture_output=True, text=True, timeout=45,
                    )
                    self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                    self.assertIn(f"Claude Code: {version} (Claude Code)", result.stdout)
                    if host == "opencode2":
                        self.assertIn(f"\nopencode v{compare_versions[binary]}\n", result.stdout)
                    self.assertEqual(fetch_calls.read_text().splitlines(), [fetched])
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
                    self.assertEqual("real_opencode2_responses_adds_only_status_to_a_replayed_tool_call" in run,
                                      binary in (opencode_244, opencode_250, opencode_251, opencode_262, opencode_263, opencode_264, opencode_265, opencode_266, opencode_267))
                    self.assertEqual("real_opencode2_responses_replays_tool_calls_without_changing_request_bytes" in run,
                                      host == "opencode2" and binary not in (opencode_250, opencode_251, opencode_262, opencode_263, opencode_264, opencode_265, opencode_266, opencode_267))
                    self.assertEqual("real_opencode2_responses_image_rollback_changes_only_default_detail" in run,
                                      host == "opencode2" and binary not in (opencode_262, opencode_263, opencode_264, opencode_265, opencode_266, opencode_267))
                    for excluded in exclusions:
                        self.assertIn(excluded, run)


if __name__ == "__main__":
    unittest.main()
