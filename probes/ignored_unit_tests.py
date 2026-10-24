#!/usr/bin/env python3
"""Refuse an ignored unit test, because CI has nowhere to run one.

The workspace verifies itself with two commands, and between them is a gap the
shape of exactly one thing:

    cargo test --workspace --lib --bins        unit tests, ignored ones SKIPPED
    cargo nextest run -E 'kind(test)' --run-ignored=all    tests/ only

The first skips anything marked ignored. The second runs ignored tests, but
`kind(test)` selects integration targets under tests/ and never lib or bins. So
a test marked ignored inside lib or bins is run by NEITHER command, and the
`--run-ignored=all` sitting in plain view makes it look covered.

Every registered exception below is deliberate: it needs a local capture corpus,
a pinned third-party executable, or a release-mode measurement. Corpus and host
tests fail loudly when their required inputs are absent. Their names are listed below.
They are not the problem. The problem is the next one, added for an ordinary
reason -- a slow test, a flaky one, one parked mid-refactor -- which will report
nothing forever while appearing to be part of the suite.

So this refuses any ignored lib or bins test that is not on the list, and says
what to do instead. Adding a name here is a deliberate act with a reason
attached, which is the point: the trap is not that these tests exist, it is that
nothing announces when one joins them.

Exit codes:
    0  every ignored unit test is a known corpus replay
    1  an unlisted ignored unit test exists, so it runs nowhere
    2  the check could not run, or could not prove itself able to see anything
"""

from __future__ import annotations

import re
import subprocess
import sys

# nextest colourises test names when it believes something is watching, and it
# believes that on CI even though the output is piped. The escapes land inside
# the name, so a literal comparison matches nothing and every known test reads
# as newly unlisted and newly departed at once -- which is how this first ran.
# Asking it not to colourise is the fix; stripping as well covers a version that
# colourises anyway, since the failure is silent in the direction of alarm.
ANSI = re.compile(r"\x1b\[[0-9;]*m")

# Ignored lib/bins tests that are known to need the local capture corpus. Each
# reads a directory named by an environment variable and fails when it is
# absent, so none can pass without the evidence it claims to check.
CORPUS_REPLAYS = {
    "thalamus-core reduce_intercept::tests::replay_captured_anthropic_response_is_semantically_complete",
}

# Ignored lib tests that drive a real third-party program CI doesn't install. Each reads
# the program's path from an environment variable and fails when it is absent; they are
# run by hand on a machine that has the program, and their fake-backed siblings are the
# CI gate. Kept apart from CORPUS_REPLAYS because what they need is different.
LOCAL_HOST_BINARY = {
    # Private pinned hosts expose the effective bootstrap config/runtime; no operator state or quota.
    "thalamus-harness-opencode host::tests::real_opencode_bootstrap_config",
    # THALAMUS_OPENCODE_BIN (1.18.35) and a not-yet-existing THALAMUS_LIVE_EVIDENCE: one private
    # host start, timed, proving OpenCode's config-dir npm install has nothing to do.
    "thalamus-harness-opencode host::tests::real_opencode_config_dirs_need_no_install",
    "thalamus-harness-pi host::tests::real_pi_bootstrap_config",
    # THALAMUS_OPENCODE_BIN (1.18.35), python3: the llm-runner/v1 surface admits a private
    # session, sends, steers, reads, checks status and subscribes; loopback fake model.
    "thalamus-harness-module runner::tests::real_opencode1_llm_runner_session",
    "thalamus-harness-module runner::tests::subscribe_live::real_opencode1_subscribe_streams_reasoning_and_a_tool",
    "thalamus-harness-module runner::real_system_tests::real_opencode1_frozen_system_and_fail_closed",
    "thalamus-harness-module runner::real_system_tests::real_opencode1_run_limits_reach_the_provider_request",
    # THALAMUS_OPENCODE_BIN (must be OpenCode 1.18.35), git and python3 (loopback model):
    # a runner session whose plan root is a scratch git repository loads none of its
    # .opencode plugin, agents, commands, opencode.json, AGENTS.md or skills, offers only the
    # plan's tools rooted at the repository, never shows the model the host's session
    # folder, survives a call to an absent tool, and writes nothing into the repository.
    "thalamus-harness-module runner::real_system_tests::real_opencode1_session_is_sealed_from_its_repository",
    # THALAMUS_OPENCODE_BIN (1.18.35) and python3 (loopback model): a module tool's
    # 5,000-line, 300 KB result reaches the model whole, with no truncation hint and no file
    # saved under the host's private data folder.
    "thalamus-harness-module runner::real_system_tests::real_opencode1_large_module_tool_result_is_not_truncated",
    # THALAMUS_OPENCODE_BIN (1.18.35) and python3 (loopback model): an image upload
    # OpenCode re-encodes before saving still completes its run, and media_read serves
    # the uploaded bytes; a small image saved unchanged is the control.
    "thalamus-harness-module runner::real_system_tests::real_opencode1_re_encoded_image_attachment_completes_and_stays_readable",
    # THALAMUS_OPENCODE_BIN (1.18.35), THALAMUS_SCALING_OUT and python3; started only by
    # probes/opencode-scaling/drive.py. Times real OpenCode steps through the runner and the
    # plugin on private hosts seeded with 1,000 and 150,000 messages, loopback model, no quota.
    # It records evidence and asserts no timing, so a pass says only that the run finished.
    "thalamus-harness-module runner::scaling_tests::real_opencode1_scaling_step_cost",
    # THALAMUS_OPENCODE_BIN (1.18.35): a private server stopped as a module restart does,
    # then deletion of its owned state; no prompts, operator database, provider
    # credentials, or model requests.
    "thalamus-harness-module opencode::tests::real_private_host_delete_after_shutdown",
    # THALAMUS_OMP_BIN names private OMP 18.11.1 dist/cli.js; THALAMUS_BUN_BIN names
    # Bun 1.4.2. Empty private HOME/cwd, no tools, loopback fake model; never user quota.
    "thalamus-harness-omp host::tests::real_omp_private_host",
    # THALAMUS_CODEX_BIN: pinned codex-cli 0.144.0 with fresh HOME/CODEX_HOME/XDG;
    # loopback fake Responses provider, no operator auth or provider quota.
    "thalamus-harness-codex host::tests::real_codex_private_host",
    # THALAMUS_CODEX_BIN: the runner on the same sealed host and loopback fake provider;
    # send, held steer, module-held queue and a winning interrupt. No operator auth or quota.
    "thalamus-harness-codex runner::live_tests::real_codex_runner_send_steer_queue_and_interrupt",
    # THALAMUS_CODEX_BIN: the same sealed host and loopback fake Responses provider; the model
    # calls a fake module tool once through the authenticated MCP front, then apply_patch adds
    # one file inside the private workspace under Codex's network-off workspace-write sandbox.
    "thalamus-harness-codex mcp::tests::live_tests::real_codex_module_tool_and_apply_patch",
    # THALAMUS_CODEX_BIN: same rig; Codex's own sandboxed shell reads the front's bearer from
    # the sealed config and tries an authenticated tools/call; the front must see nothing,
    # while the same command run outside the sandbox (positive control) reaches it.
    "thalamus-harness-codex mcp::tests::live_tests::real_codex_sandboxed_shell_cannot_reach_the_front",
    # THALAMUS_CODEX_BIN: the sealed gateway launch from HostLauncher, through a loopback
    # fake gateway to a loopback fake backend; registration before spawn, the Codex CLI
    # identity pair and x-ck-instance on every request. No operator auth or quota.
    "thalamus-harness-codex gateway::tests::live::real_codex_through_a_fake_gateway",
    # Run via probes/codex/run_conformance.sh: the module integration test starts
    # a private daemon, the shipping gateway and fake vault, router and ChatGPT.
    # THALAMUS_CODEX_BIN names Codex 0.144.0; THALAMUS_CODEX_DRIVER_BIN names this
    # built test executable; THALAMUS_SUBCONSCIOUS_ROOT is the pinned daemon source.
    # The driver receives THALAMUS_CODEX_OBSERVER_PORT (wire recorder),
    # THALAMUS_CODEX_BRIDGE_PORT (attested management), THALAMUS_CODEX_GATEWAY_PORT
    # (actual proxy), and THALAMUS_CODEX_EVIDENCE (private evidence directory).
    # python3 must be on PATH. Upstreams are loopback fakes; no account is used.
    "thalamus-harness-codex runner::conformance::real_codex_gateway_conformance_driver",
    # Claude Code at /opt/homebrew/bin/claude (2.1.291) and Node: record dummy-key
    # requests with new empty HOME/config directories and a private Thalamus plugin
    # copy against fake_provider.mjs. THALAMUS_NODE_BIN optionally names Node.
    # No operator ~/.claude, production gateway, or provider quota.
    "thalamus-core upstream_credential::shape::tests::real_claude_dummy_key_native_shape_recording",
    # Needs CK_SUBC_BIN (a ck-subc built at the subconscious commit pinned in Cargo.toml)
    # and a privately installed standard OpenCode 1.18.35. Drives the llm-runner
    # conformance kit over real daemon management routes, with a scripted loopback
    # model and the kit's conformance_echo tool module running under the test daemon.
    "harness-llm-runner-conformance::live real_runner_conformance",
    # CK_SUBC_BIN and CK_BUS_BIN select test builds; CK_NATS_SERVER_BIN (or PATH)
    # selects nats-server. CK_BUS_TESTKIT_REQUIRE=1 refuses missing prerequisites.
    # The kit starts isolated processes/state, never installed ck-* defaults or operator data.
    # Separate workspace because testkit 0.1.0 links newer SUBC wire crates.
    "harness-session-events-bus-smoke::bus session_events::live::tests::private_daemon_publication_smoke",
    # THALAMUS_OPENCODE_BIN: the installed opencode, started on a private port and state dir.
    "thalamus-harness-opencode host::tests::real_opencode_private_host",
    # THALAMUS_OPENCODE_BIN (must be OpenCode 1.18.35): the bridge token stays out of the
    # model's shell tool and the server's launch environment, and the plugin still completes
    # its admission handshake with the module, using a loopback model and bridge rig.
    "thalamus-harness-opencode host::tests::real_opencode_bridge_token_stays_out_of_tool_shell",
    # THALAMUS_OPENCODE2_BIN: a private OpenCode 2.0.26 from `probes/opencode2/install.sh`, never
    # the operator's install. Readiness, auth, stop and failed-bridge refusal; the token proof
    # above on 2.x; and SIGKILL escalation reporting, not signalling, detached tool groups.
    "thalamus-harness-opencode host::tests::real_opencode2_private_host",
    "thalamus-harness-opencode host::tests::real_opencode2_refuses_v1_only_bridge",
    "thalamus-harness-opencode host::tests::real_opencode2_bridge_token_stays_out_of_tool_shell",
    "thalamus-harness-opencode host::tests::real_opencode2_kill_escalation_reports_tool_groups",
    # THALAMUS_OPENCODE_BIN (1.18.35): native tools off and on through the private host's
    # bridge, with a loopback fake model and a fake tool provider.
    "thalamus-harness-module opencode::tests::real_opencode_native_tools_off_and_on_provider_envelope",
    # THALAMUS_OPENCODE2_BIN: a private OpenCode 2.0.26 (probes/opencode2/install.sh), driven
    # with probes/opencode2/host.py's scripted model on a private port and scratch root.
    "thalamus-harness-opencode runner_v2::live_tests::real_opencode2_runner_private_host",
    # THALAMUS_PI_BIN: the pinned Pi 1.3.0 release, on a private agent dir against the probes'
    # loopback fake provider (probes/pi/mock_provider.py); never the operator's ~/.pi.
    "thalamus-harness-pi host::tests::real_pi_private_host",
    # THALAMUS_PI_BIN: Pi 1.3.0 with a private agent dir; probes/pi/mock_provider.py is the model.
    "thalamus-harness-pi runner::live_tests::real_pi_runner_delivery_turns_and_interrupt",
    # THALAMUS_CLAUDE_BIN: Claude Code 2.1.291 with private HOME/config and the loopback
    # fake_provider.mjs as the model; init, idle EOF, and cleanup of a busy Claude process
    # left orphaned after its owner died. No real provider usage or billing is consumed.
    "thalamus-harness-claude host::tests::real_claude_private_host_init_eof_and_busy_owner_sweep",
    # THALAMUS_CLAUDE_BIN: Claude Code 2.1.291 with private HOME/config and scrubbed tool env.
    # Node (THALAMUS_NODE_BIN optionally overrides its path) runs the loopback model in
    # probes/claude-code/fake_provider.mjs; a real subagent calls the session's MCP server
    # without spending API quota.
    "thalamus-harness-claude mcp::tests::live::real_claude_subagent_tool_attribution",
}

# These two tests print release-mode timing and write-volume samples, not pass/fail
# correctness claims. Running them in CI's debug build would measure a different
# workload; ordinary step-ledger and step-lane regressions remain non-ignored.
LOCAL_BENCHMARKS = {
    "thalamus-core mid::cc_step_state::tests::store_cost_per_edit_at_conversation_sizes",
    "thalamus-harness-module opencode_rows::tests::timing::activation_lock_window",
    "thalamus-runner-core compaction::performance::long_session_boundary_benchmark",
}

# Explicit capacity proofs, run on Linux with --ignored --nocapture. 175,000 synthetic
# rows exceed SQLite's single-value limit (prints time, peak RSS and database/WAL size).
LOCAL_CAPACITY = {
    "thalamus-harness-module runner::store::entries::tests::stores_175000_entries_beyond_single_value_limit_and_pages",
    # Builds a store with about 2.1 GB of head-backup scan tables and prints how long
    # moving them into scan.db takes and the peak extra disk it uses.
    "thalamus-harness-module opencode_rows::tests::scan_cache::scan_table_move_time_and_peak_disk_at_production_size",
}

# pending S6: shim resync batch becomes a lineage change
PENDING_SHIM_RESYNC = {
    "thalamus-harness-module runner::tests::compaction_cost::cold_paths_rebuild_every_entry_deliberately",
    "thalamus-harness-module runner::tests::compaction_counters::compaction_costs_at_20000",
    "thalamus-harness-module runner::tests::user_commands::policy::user_command_policy_is_plan_derived_and_survives_recovery_and_lineage_replacement",
    "thalamus-harness-module runner::tests::part_identity::computed_identity_survives_filtered_sibling_and_reopen",
    "thalamus-harness-module runner::tests::compaction_tests::native_marker_is_written_only_after_its_covering_view_applies",
    "thalamus-harness-module runner::tests::compaction_tests::history_version_rises_on_resync_not_appends",
    "thalamus-harness-module runner::tests::compaction_tests::host_edit_recomputes_numbers_on_a_new_lineage_and_announces_descent",
    "thalamus-harness-module runner::tests::tool_result_sends::a_landing_that_renumbers_shown_parts_moves_the_session_to_a_new_lineage",
    "thalamus-harness-module runner::tests::tool_result_sends::a_call_finishing_later_renumbers_only_on_a_new_lineage",
    "thalamus-harness-module runner::tests::tool_result_sends::a_revert_while_idle_is_read_at_once_with_new_numbers_on_a_new_lineage",
    "thalamus-harness-module runner::tests::tool_result_sends::tool_result_replay_maps_native_id_after_sibling_reorder",
    "thalamus-harness-module runner::tests::projections::lineage_change_byte_cap_and_frame_refusals_match_the_full_readers",
    "thalamus-harness-module runner::tests::entry_authority::lineage_transition_reopens_with_prefix_tags_and_reclaims_old_bodies",
    "thalamus-harness-module runner::tests::compaction_source::store_reads_match_the_complete_list_across_a_host_edit_a_crash_cut_and_a_native_cut",
    "thalamus-harness-module runner::tests::upgrade::reads_freeze_finished_entries_and_change_lineage_on_host_edits",
}

REGISTERED = CORPUS_REPLAYS | LOCAL_HOST_BINARY | LOCAL_BENCHMARKS | LOCAL_CAPACITY | PENDING_SHIM_RESYNC

# Test modules that compile only on Linux (`#![cfg(target_os = "linux")]`): they start and
# stop real host processes, which the fleet's process rule allows only on the Linux build
# machines. On any other system their registered tests are missing from the listing by
# design, so they are checked only on Linux. A new Linux-only module not named here shows up
# on other systems as VANISHED, which is the safe way for this list to be out of date.
LINUX_ONLY_MODULES = (
    "harness-llm-runner-conformance::live ",
    "thalamus-harness-claude host::tests::",
    "thalamus-harness-claude mcp::tests::live::",
    "thalamus-harness-codex host::tests::",
    "thalamus-harness-codex mcp::tests::live_tests::",
    "thalamus-harness-codex runner::live_tests::",
    "thalamus-harness-module runner::scaling_tests::",
    "thalamus-harness-opencode host::tests::",
    "thalamus-harness-pi host::tests::",
)
for module in LINUX_ONLY_MODULES:
    assert any(name.startswith(module) for name in REGISTERED), f"no registered test in {module!r}"
if sys.platform != "linux":
    REGISTERED = {
        name for name in REGISTERED if not name.startswith(LINUX_ONLY_MODULES)
    }


def listed(run_ignored: str) -> set[str]:
    """Names of lib/bins tests under one ignored-selection mode."""
    return listed_in(run_ignored, ["--workspace", "--lib", "--bins"]) | listed_in(
        run_ignored,
        ["--manifest-path", "probes/harness-session-events-bus/Cargo.toml", "--test", "bus"],
    ) | listed_in(
        run_ignored,
        ["--manifest-path", "probes/harness-llm-runner-conformance/Cargo.toml", "--test", "live"],
    )


def listed_in(run_ignored: str, selection: list[str]) -> set[str]:
    # --locked: a stale lockfile must fail this check. Without it, cargo quietly rewrites
    # the lockfile, which dirties the checkout and hides the staleness from everyone else.
    result = subprocess.run(
        [
            "cargo",
            "nextest",
            "list",
            "--locked",
            *selection,
            "--color",
            "never",
            f"--run-ignored={run_ignored}",
        ],
        capture_output=True,
        text=True,
    )
    if result.returncode != 0:
        print(f"cargo nextest list failed:\n{result.stderr.strip()[:400]}", file=sys.stderr)
        sys.exit(2)
    # One fully qualified name per line, already in the form a filter accepts.
    return {
        stripped
        for line in result.stdout.splitlines()
        if (stripped := ANSI.sub("", line).strip())
    }


def main() -> int:
    ignored = listed("ignored-only")
    every = listed("all")

    # A filter returning nothing must be shown capable of returning something,
    # or an empty result reads as a clean workspace when it may mean the list
    # command changed shape and nothing was examined at all.
    if not every:
        print(
            "no lib/bins tests found at all, so this check cannot see anything -- "
            "the listing command or its output format has changed",
            file=sys.stderr,
        )
        return 2

    unlisted = sorted(ignored - REGISTERED)
    departed = sorted(REGISTERED - ignored)

    # A registered replay can leave the ignored set two ways, and only one is benign.
    # If the test is still in the full listing it simply lost its #[ignore] and the
    # registry needs a line removed. If it is absent from the listing entirely it no
    # longer exists -- a `mod x_tests;` line deleted takes its whole file with it and
    # rustc says nothing, because an undeclared module is not an error. The suite then
    # SHRINKS instead of failing: measured here, dropping one mod line took the run from
    # 836 tests to 831 while still reporting "ok. 174 passed".
    vanished = [name for name in departed if name not in every]
    unignored = [name for name in departed if name in every]

    for name in unignored:
        print(f"  NOTE     {name}\n           no longer ignored; drop it from CORPUS_REPLAYS")

    if vanished:
        for name in vanished:
            print(f"  VANISHED  {name}")
        print(
            "\nA registered corpus replay is no longer in the test listing at all, so it is\n"
            "not merely un-ignored -- it is gone, and nothing failed to say so. The usual\n"
            "cause is a deleted `mod <file>_tests;` declaration, which silently removes every\n"
            "test in that file.\n"
            "\n"
            "Restore the declaration, or delete the name from CORPUS_REPLAYS in this file if\n"
            "the test was removed deliberately.",
            file=sys.stderr,
        )
        return 1

    if not unlisted:
        print(
            f"checked {len(every)} unit tests: "
            f"{len(ignored)} ignored, all registered (corpus, local binary, or release benchmark)"
        )
        return 0

    for name in unlisted:
        print(f"  RUNS NOWHERE  {name}")
    print(
        "\nAn ignored test in lib or bins is skipped by `cargo test --lib --bins` and\n"
        "excluded from `nextest -E 'kind(test)'`, so CI never runs it.\n"
        "\n"
        "Move it to tests/ , where --run-ignored=all does run it. If it genuinely needs\n"
        "the local capture corpus, add it to CORPUS_REPLAYS in this file with the\n"
        "environment variable it reads."
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
