# Harness llm-runner private-daemon conformance

`real_runner_conformance` is an opt-in Mac integration test of the published
`cortexkit-role-llm-runner-conformance = 0.8.7` kit against the real
`ck-thalamus-harness` process and stock OpenCode **1.18.35**. It is not a CI job.
The kit is a dev-dependency of this separate workspace, with its own lockfile;
its SUBC 0.32 dependencies stay isolated from production's 0.31 graph. The runner
contract matches the production workspace's 0.3.8 pin.
The module is consumed by path with its opt-in `test-support` and
`runner-crash-hooks` features. The binary uses the module's actual `src/main.rs`,
not a replacement wire server. The kit and runner contract are pinned exactly
(`=0.8.7`, `=0.3.8`; the kit requires a matching llm-runner 0.3.x). Keeping this
probe outside the root workspace isolates the kit's SUBC 0.32 dependencies from
production's 0.31 graph, preserving the lock/daemon invariant checked by
`probes/pin_reachability.py`.

The `inventory` example prints all 132 published cases with their requirements,
read from the kit's own `CASES`:

```sh
cargo run --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --example inventory
```

## What is real

The test starts a private daemon at the revision in root
`Cargo.toml`'s `[workspace.metadata.subc-test-daemon]`. It supervises the harness,
three scope owners and a tool provider. Every supervised executable passes through
`cortexkit_test_support::ckdev_binary`; the daemon never launches a guessed
`target/` path. The explicit daemon binary is a Cargo-reported build artifact,
and its source checkout must match the root revision before the test starts.

Routes are authenticated with credentials minted for three private scope-owner
processes: `conformance-owner` (the session owner), `conformance-stranger` (a caller
the runner must refuse) and `conformance-sender` (the module a plan names in
`senders`, for the delivery-order cases). `route.open` asks the daemon for the
management route bound to
`(opencode, private project root, kit session name)`. The daemon stamps its
principal and scope. `RunnerRoute` returns the actual RESPONSE or ERROR body;
it **does not unwrap `result`, repair schemas or call `Runner::dispatch`**.
Subscriptions collect actual STREAM_DATA until a 500 ms quiet window, then send
CANCEL. Only warming/unavailable route-open failures are retried.

A loopback OpenAI-compatible SSE provider translates the kit's `Script` without
inventing answers. A bounded catalog of 1,024 distinct model IDs associates each
kit session with its script, including across restarts. It selects the turn by
the count of assistant messages in the actual incoming history, not by request
count. Text, reasoning and tool-call parts retain their content and order.
A session whose script reports usage (`run_usage_counts_reported_steps`) runs on a
second OpenCode provider, `conformance-anthropic` (`@ai-sdk/anthropic`), served by the
same loopback over the Anthropic Messages protocol (`anthropic_events` in
`tests/support/model.rs`): the OpenAI-compatible protocol has no cache-write count
(`@ai-sdk/openai-compatible` leaves `cacheWrite` undefined), so only the Anthropic
protocol carries every scripted count to OpenCode. Usage rides as Anthropic reports
it: uncached `input_tokens`, `cache_read_input_tokens` and
`cache_creation_input_tokens` on `message_start`, `output_tokens` on `message_delta`.
The separately supervised `conformance-tools` module serves `conformance_echo`:
actual arguments select the scripted result, invocations are counted at the
provider boundary, and held calls wait for explicit release. Scripts, counters
and request observations live in the test process, outside every runner state
root. An exhausted or unknown script is an HTTP error, not a fallback answer.

Before the suite, an independent private-daemon preflight requires two actual
model requests and exactly one echo invocation; the second request must contain
the scripted echo result. This proves both external boundaries even when a
runner wire-shape defect prevents the kit from advancing beyond admission.

Scratch is under this workspace's ignored `.scratch/`, created owner-only.
Every private daemon has fresh HOME/XDG directories, a random loopback port,
and a separate empty Git project, so OpenCode cannot discover the enclosing
checkout's projects or operator configuration. The real host launcher supplies
its own isolated HOME/XDG/config and rejects port 9999, which is reserved for the
operator's OpenCode listener. No operator listener,
vault, provider account, native host database or installed OpenCode is used.
Failed runs retain private diagnostics; successful runs remove their state.
Launch credentials are never copied into the durable kit report.

## Capabilities

The kit's group capabilities are derived from `thalamus_harness_module::runner::GROUPS`,
the list the runner's `role.describe` advertises, so the rig can never declare a group
the runner does not serve. `plans` has no kit capability and declares nothing. The
rig adds one fixture capability, `hold_tool_calls`, which the tool provider
implements. The runner now hosts a compaction provider, so `compaction` and `tags`
are advertised and declared. Everything the runner does not advertise stays undeclared
and its cases skip by name: `adopt`, `model_view`, `structured_output`,
`input_token_cap`, `dispatch_attribution`, `run_cancel.at: step_boundary`.
Fixture capabilities the rig does not implement also stay undeclared:
`hold_context_ceiling`, `host_metadata_change` and `advance_retention_clock`.
`turn_system_supported` is false: OpenCode 1 has no turn-scoped system message.

## Crash cuts

The runner has named crash points, compiled only with the module's test-only
`runner-crash-hooks` feature (`crates/thalamus-harness-module/src/runner/crash_hook.rs`).
A shipped build has no hook code and ignores `THALAMUS_RUNNER_CRASH_DIR`; the module's
`runner::tests::crash_points` and `tests/runner_crash_hooks.rs` prove both. The rig
declares exactly the points with hooks:

| Point | Where the runner stops |
|---|---|
| `Admitted` | after the transaction holding the new session, its send and its run |
| `SendRecorded` | after the send's transaction, before the host receives the prompt |
| `ToolResultRecorded` | after the transaction ingesting a finished host row that closes a tool call |
| `Terminal` | after the transaction recording a run's terminal state |
| `RetentionTombstoned` | after the tombstone and content erasure, before the host copy is deleted |

`StepRecorded` and `DispatchIntent` are not declared: OpenCode runs the model step and
the tool dispatch itself, and the runner only sees them afterwards in host history.
`FoldRecorded` and `CompactionApplied` belong to compaction, which is not served.
`ToolResultRecorded` is only as fine as the runner's observation: when the host
finished quickly, the same transaction also holds the run's terminal state, and
OpenCode itself may already have asked the model for the next step.

`kill_at` arms `crash/arm` with the point name and waits for `crash/reached`. Arming
refuses symlinks, directories not owned by the user, permissions other than 0700 and
an already armed directory. When the runner reaches the armed point it consumes the
arm, stops its whole process with SIGSTOP, and only then publishes `reached`
atomically, holding exactly `{point, pid}`. The acknowledgement must name the requested
point and a positive process ID, never a process group. The rig stops the daemon (so it
cannot respawn the module), sends SIGKILL to that process, tears the private daemon
down, and reaps the orphaned OpenCode servers with the harness's own inventory sweep
(`thalamus_harness_opencode::host::sweep`). `restart` clears the crash files and the
previous daemon's connection and identity files, then starts a new daemon and module
on the same root and store. Each kill is reported as `fault_hook_then_process_kill`,
a real process kill. It never truncates SQLite or resets state in memory.

The native unknown-origin attribution fixture writes an imported user message
and text part into the private OpenCode database. Its ordinal comes from the
native insertion transaction, never from `session.read`; it creates no runner
receipt or invented run. Retention uses real time; the kit skips waits above 30
seconds by name rather than asserting deletion from an `expired` read, and the runner
promises deletion within 5 minutes, so every retention case that waits for expiry
skips (including `crash_at_RetentionTombstoned`, whose hook is therefore present but
not exercised live).

## Published source requirements

Paths below are relative to the downloaded registry package
`cortexkit-role-llm-runner-conformance-0.7.0/`, unless another package is named:

| Requirement used by this adapter | Published source |
|---|---|
| Real module and management route; no double | `README.md:3-7`, `src/subject.rs:363-368`, `src/route.rs:45-61` |
| Session-bound route under owner/stranger identities; preserve native mapping across restarts | `src/subject.rs:379-404` |
| Scripted provider translates parts without changing them | `src/subject.rs:167-184,264-295` |
| Select turns by assistant history count; scripts survive kills | `src/subject.rs:546-555` |
| Scripted tool's arguments/result/hold, external invocation count and release | `src/subject.rs:276-295,675-704` |
| Native unknown-origin fixture; construction-derived ordinal/marker, no synthetic replies | `src/subject.rs:588-600`, `README.md:33-50` |
| Host-start adoption hook must apply plan outside role sends (unused: adoption is not advertised) | `src/subject.rs:448-475` |
| Delivery-order cases need a plan-named sender module and its plan members | `src/subject.rs:483-504`, `src/delivery_order.rs:68-110` |
| Retention inspection must use durable completion and stores, not expired replies | `src/subject.rs:706-735` |
| Real-time retention waits above 30 seconds skip without a clock hook | `README.md:74-82` |
| Declare supported groups; omitted requirements are skipped, never passed | `src/subject.rs:372-377`, `src/runner.rs:219-250` |
| Arm before polling trigger; dropping a handle stops its module; restart on same root | `cortexkit-role-harness-0.1.0/src/lib.rs:194-238` |
| Durable state ends exactly at named point; at least one real process kill | `cortexkit-role-harness-0.1.0/src/lib.rs:17-47,84-106`; kit `src/runner.rs:165-190` |
| Kill points are derived from `declared_points`, never from capabilities | `src/runner.rs:59-72`, `src/subject.rs:78-82` |
| What each crash point means | `cortexkit-role-llm-runner-0.3.0/src/points.rs:10-66` |
| Crash scenario: second session read before the kill, trigger is the cut session's first send, same-`send_id` retry after restart | `src/crash.rs:87-317` |
| Per-case outcome, including skips/inapplicable rules, and full suite verdict | `src/report.rs:481-623`, `README.md:84-94` |

`probes/opencode/mock_provider.py:5-18` delegates to the hard-coded probe model;
`probes/opencode/probe.py:79-123` answers fixed probe markers rather than accepting
the kit's scripts. This workspace therefore implements a script-driven codec
instead of silently substituting that model.

## Exact Mac command

From the Thalamus repository root, install the stock native OpenCode package and
build the pinned daemon privately. These are the commands used for the results
below; Cargo artifact discovery avoids assuming a target directory. Requires Git,
Python 3, npm and the repository Rust toolchain.

```sh
umask 077
PROBE="$PWD/probes/harness-llm-runner-conformance"
mkdir -p "$PROBE/.scratch"
chmod 700 "$PROBE/.scratch"
npm install --prefix "$PROBE/.scratch/opencode" --ignore-scripts \
  --no-audit --no-fund opencode-darwin-arm64@1.18.35
git clone https://github.com/cortexkit/subconscious.git "$PROBE/.scratch/subconscious"
# The daemon commit the workspace pins in [workspace.metadata.subc-test-daemon].
PIN="$(cargo metadata --format-version 1 --no-deps | python3 -c 'import json,sys; print(json.load(sys.stdin)["metadata"]["subc-test-daemon"]["rev"])')"
git -C "$PROBE/.scratch/subconscious" checkout --detach "$PIN"
cargo build --locked --manifest-path "$PROBE/.scratch/subconscious/Cargo.toml" \
  --bin ck-subc -j 4 --message-format=json-render-diagnostics \
  > "$PROBE/.scratch/daemon-build.jsonl"
export CK_SUBC_BIN="$(python3 -c 'import json,sys; print(next(m["executable"] for m in map(json.loads,open(sys.argv[1])) if m.get("reason")=="compiler-artifact" and m.get("target",{}).get("name")=="ck-subc" and m.get("executable")))' "$PROBE/.scratch/daemon-build.jsonl")"
export THALAMUS_SUBCONSCIOUS_ROOT="$PROBE/.scratch/subconscious"
export THALAMUS_OPENCODE_BIN="$PROBE/.scratch/opencode/node_modules/opencode-darwin-arm64/bin/opencode"
# Use an absolute durable evidence path, outside target/ or other build caches.
export CONFORMANCE_REPORT="$PWD/.cortexkit/internal-docs/investigations/llm-runner-conformance-030.txt"
mkdir -p "$(dirname "$CONFORMANCE_REPORT")"
cargo test --locked --manifest-path "$PROBE/Cargo.toml" --test live \
  real_runner_conformance -- --ignored --exact --nocapture
```

To run another OpenCode build, point `THALAMUS_OPENCODE_BIN` at it; the rig refuses any
binary whose `--version` is not `1.18.35`. Use `opencode-darwin-x64@1.18.35` and its
native binary on Intel Macs. Missing prerequisites fail; they never produce an
early-return pass. The live test fails when any kit case fails or no named real kill
occurred. A failed run keeps its private scratch root (daemon, module and OpenCode
logs, stores) under `.scratch/run-*` and prints its path.

## Scripted compaction and model-input capture

For the kit's compaction cases the rig runs a scripted compaction provider: the
`conformance-compaction` module (`src/provider.rs`) answers `role.describe`, and
answers `compaction.setup` from the case's `install_compaction_setup` script, held in
the test process (`tests/support/model.rs`); `Unavailable` fails the call without an
answer. Every Setup call's `request_id` is recorded there, outside the runner. A
session with a scripted provider has its plan name it, and its model answers are held
until `release_compaction_model`.

`compaction_observation.model_inputs` comes from the runner itself: with the
test-only `runner-crash-hooks` feature, each compacted model step records the
model-view entries it rendered (`src/compaction/model_capture.rs` in the module),
each with the ordinal and message id, or the Setup CompactionMessage and range, it
was rendered from, into `crash/runner-model-inputs.jsonl`. It is what the runner sent
to OpenCode, not the bytes the provider received; a step under an applied view is not
recorded, since a 0.3.1 view's replacements name no CompactionMessage. A build
without the feature contains none of this code (`tests/runner_crash_hooks.rs`).

Capture lookup follows the instance used to open each session's route. The kit
keeps its main instance alive while restart cases launch separate instances, so
the most recently launched instance is not necessarily the one serving a session.
Each observation appends `compaction-observations.jsonl` beside that session's
instance state, recording its session reference, Setup request IDs, Setup-call
count and model-input count separately. The kit uses one failure message for
either incorrect count; these records distinguish a missing Setup retry from a
capture lookup failure.

Run on 2026-10-20 with daemon 481b9d4a and stock OpenCode 1.18.35, kit 0.8.3 and
runner contract 0.3.4 (118 cases): **62 PASS, 4 FAIL, 46 SKIP, 6 N/A**. All seven tags
cases, the four run-limit cases, the three `run_tool_calls` cases,
`run_usage_counts_reported_steps` and `delivery_order_first_possible_mode` pass: a send
naming `tool_result` first goes out appended to the next tool result OpenCode sends
(`crates/thalamus-harness-module/src/runner/tool_result.rs`). The four failures:
`crash_at_Admitted` and `crash_at_SendRecorded`, for the cause in the table under
Status and checks below; `delivery_order_steer_receipt_durable_across_restart`, where a
steer sent while a run waits on a held tool call answers `active` instead of `pending`;
and `compaction_unavailable_distinct_from_refuse`, where the adapter read model-input
captures from a restart case's instance instead of the session's main instance.
The latter was an observation bug: Setup was retried, but the wrong capture file
and project-root-derived session reference made the adapter report no model input.

## Live compaction run (Magic Context)

`live_compaction_with_magic_context` (`tests/compaction_live.rs`, opt-in, Mac only) runs
Magic Context's asynchronous compaction against the runner end to end: a private NATS
bus and ck-bus from `cortexkit-bus-testkit`, a private daemon, Magic Context's staged
test build, the harness module from this workspace and real OpenCode 1.18.35. The model
is a loopback fake (`tests/support/mc_model.rs`) that reports about four bytes of request
per input token and refuses a request above its window as a provider would. Everything
runs under `.scratch/mc-live-*` with its own HOME and XDG homes; the daemon runs in its
own process group, every module process the daemon records is stopped on every exit
path, and the harness's OpenCode servers are swept with its own inventory. Port 9999 and
the operator's OpenCode data are never touched.

It drives Setup, several tagged turns with advance notices, a fold by Magic Context's
historian, one provider overflow, a view applied at a step boundary, a ceiling wait
pushed past the window, and, in a second session, a harness restart with notices
recorded while the bus was stopped, then reports each point of the live attach checklist
as passed, failed or not exercised into `MC_LIVE_EVIDENCE` (subjects, headers, sizes and
the probe's own text only). Set `MC_LIVE_FOLD_ONLY=1` to stop after the fold.

The fold: the rig writes Magic Context's user config with the historian model
`fake/historian` (a second model of the fake provider, served by the same loopback) and
`execute_threshold_percentage: 20`, then sends turns until the historian fires. The fake
model answers ck-mc's historian prompt with the scripted historian
(`tests/support/mc_historian.rs`, a port of the responder Magic Context supplied with its
build at revision 67e09b9a, checked against its recorded pairs in `tests/support/historian_pairs/`). After
the historian's answer the run follows the view to its step boundary, the native marker
after it, and OpenCode's next provider request (no dropped prompt or tag in it, retained
tags unchanged on re-read).

Inputs (each is checked: Magic Context's build and fixture by SHA-256, the daemon by the
revision of the checkout it was built in, OpenCode by `--version`):

```sh
S=~/Work/Projects/CortexKit-scratch
export CK_SUBC_BIN=$S/subconscious-481b9d4a/target/debug/ck-subc
export CK_BUS_BIN=$S/subconscious-481b9d4a/target/debug/ck-bus
export CK_MC_BIN=$S/mc-async-c8fa8ebf/ckdev-mc
export CK_MC_CONTEXT_FIXTURE=$S/mc-async-c8fa8ebf/context-v102.db   # the test copies it; Magic Context writes only to the copy
export THALAMUS_OPENCODE_BINS=$S/opencode-stock-1.18.35/opencode:$HOME/.opencode/bin/opencode
export MC_LIVE_EVIDENCE=<durable folder outside target/>
export TMPDIR=<private folder>   # the test's own temporary files
export PATH=/opt/homebrew/bin:$PATH   # nats-server >= 2.10
cargo test --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml \
  --test compaction_live -j 4 -- --ignored --nocapture
```

Known limits of the run: the fake model returns no signed reasoning blocks (Anthropic's
`thinking` blocks, which a provider rejects if history before them changes) and sets no
prompt-cache lifetime, so the rules that depend on either aren't exercised. The
historian model gets its own 200,000-token window (Magic Context sends its whole ~63 KB
historian system prompt with every firing). Magic Context at revision c8fa8ebf reads the
runner's `role.describe` and sends only the run limits declared there; its historian
needs `no_tools` and `max_steps`, which the runner declares while it enforces them. A
harness restart cannot continue the session, because the manager refuses to reopen a
native session in a new host (`resume_unsupported`).

## Status and checks

Last run on 2026-10-19 on macOS (arm64), runner contract 0.3.0, stock OpenCode
1.18.35, daemon at the pinned revision; about 520 s. The independent model/echo
preflight passes (two model requests, one echo invocation, scripted result in the
second request). Of 109 cases: **46 PASS, 5 FAIL, 50 SKIP, 8 N/A**. Four named real
kills were recorded (`Admitted`, `SendRecorded`, `ToolResultRecorded`, `Terminal`, each
`fault_hook_then_process_kill`), each followed by a same-root restart. The suite
**fails** on the cases below (the table lists the two that still fail as of the
kit 0.8.1 run above); every one is a runner or host behaviour, not a rig
defect:

| Case | Kit output | Cause |
|---|---|---|
| `crash_at_Admitted`, `crash_at_SendRecorded` | the run did not end within 400 polls | After the restart the module refuses to reopen the OpenCode session (`harness_launch` refused with `resume_unsupported`), so the accepted-but-never-delivered send is never handed over and its run stays `pending` |

The 50 skips name what is missing: groups the runner does not advertise (adopt,
structured_output, input_token_cap, tags, dispatch_attribution and compaction-related
kill points), `run_cancel.at: step_boundary`, unimplemented fixture capabilities
(`hold_context_ceiling`, `host_metadata_change`), and `advance_retention_clock` for
retention waits of 303–605 s. The 8 N/A lines are three compaction cases, three rules
with nothing to refuse because the group is declared
(`delivery_order_list_refused_without_group`, `undeclared_delivery_refused`,
`retention_without_group_refused`), `guaranteed_steer_never_pending_or_unknown` (steer
receipts are `confirm`), and `send_id_retry_settled_same_answer`, whose queued send's
reply names no run.

```sh
cargo metadata --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --format-version 1
cargo test --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml
cargo clippy --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-llm-runner-conformance/Cargo.toml -- --check
python3 probes/ignored_unit_tests.py
python3 probes/latch_audit.py
python3 probes/pin_reachability.py
ckdev-mutate check
```

The ignored-test catalogue explicitly lists this workspace's `live` target,
following `probes/harness-session-events-bus`. The main workspace `Cargo.lock`
and daemon pin are unchanged by this workspace.
