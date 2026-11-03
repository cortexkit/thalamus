# Harness llm-runner private-daemon conformance

`real_runner_conformance` is an opt-in Unix integration test of the published
`cortexkit-role-llm-runner-conformance = 0.15.7` kit against the real
`ck-thalamus-harness` process and stock OpenCode **1.18.35**. It is not a CI job.
The kit is a dev-dependency of this separate workspace, with its own lockfile;
the kit, probes and production all resolve one SUBC 0.33 wire crate. The runner
contract matches the production workspace's 0.7.6 pin. Results recorded below
under older kits are historical, not results for 0.15.7; rerun the kit before
quoting a verdict. The dependency move does not declare the new history, display,
live-event or client-message-id groups. Their cases remain gated on support.
The module is consumed by path with its opt-in `test-support` and
`runner-crash-hooks` features. The binary uses the module's actual `src/main.rs`,
not a replacement wire server. The kit and runner contract are pinned exactly
(`=0.15.7`, `=0.7.6`; the kit requires a matching llm-runner 0.7.x).
The shared compaction-provider contract is pinned to `=0.7.1`, matching the kit. The adapter declares
`runner_id` as the module's own id, `thalamus-harness`. This probe remains
outside the root workspace so its fixture dependencies do not enter production.

## Tool-result numbering shapes (kit 0.15.5)

The new numbering fixture uses stock OpenCode's output string and attachments;
it does not add a block-list field to the host schema. The live case must be
reported as **passed for N of 9 shapes**, not as an unqualified PASS. A kit PASS
with an inapplicable-rule note is not proof of the unchecked shapes.

The adapter offers 8 of the 9 shapes, but **0 of 9 have been checked live** in
this upgrade: the 16-vCPU Linux kit job was refused before execution. These are
not passes or observed OpenCode failures. In particular, no PDF result was
stored by a running OpenCode instance, so PDF pass-through remains unobserved.

Kit 0.15.5's default `tool_result_part` locator applies without an adapter override:
our existing `read_parts` returns OpenCode's position-keyed parts, whose `callID`
matches the listed `RunToolCall.tool_call_id`. The default locates a unique matching
call/result part, including a media-only part with no marker. Fixtures still keep
markers in metadata or structured content, never in extra text blocks. This upgrade
does not change transcript readers to omit reasoning content removed by compaction,
or change the model identifier recorded and returned for each OpenCode row. Those
reader and row-attribution changes are separate from tool-result numbering.

| Shape | Live coverage |
|---|---|
| `text_image_text` | Unchecked: the 16c Linux job was refused before execution. |
| `image_text` | Unchecked: the 16c Linux job was refused before execution. |
| `empty_text_then_text` | Unchecked: OpenCode joins text blocks into one output string, so the empty block cannot be preserved. |
| `image_empty_text` | Unchecked: the 16c Linux job was refused before execution. |
| `pdf` | Unchecked: PDF attachment pass-through was not run; no stored result was observed. |
| `image_pdf` | Unchecked: image/PDF attachment pass-through was not run; no stored result was observed. |
| `empty_text` | Unchecked: the 16c Linux job was refused before execution. |
| `structured_only` | Unchecked: the 16c Linux job was refused before execution. |
| `json_text` | Unchecked: the 16c Linux job was refused before execution. |

Every shape is covered by the published `tags.json` vectors in shared-core test
`computed::vectors::every_tool_result_vector_runs_through_computed_tag_edits`.
The gateway test `async_compaction::admission::tests::gateway_runs_every_published_tool_result_vector`
also runs all nine vectors through native Claude Code block lists (mapping the
contract's PDF file blocks to Claude Code's document blocks). Focused gateway tests
cover each rule directly:
`gateway_tool_result_numbers_first_non_empty_text`,
`gateway_tool_result_ignores_empty_text_blocks` (including the exact
`empty_text_then_text` shape), `gateway_tool_result_images_only_label`,
`gateway_tool_result_other_media_label`, and
`gateway_tool_result_without_text_or_media_is_uncounted`, all under
`async_compaction::admission::tests`. Those tests receive native Claude Code
block lists; they do not rely on OpenCode preserving an empty text block.

The `inventory` example prints all published cases with their requirements,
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
principal and scope. `RunnerRoute` returns the actual ERROR body, and the answer
inside a RESPONSE body, which must be exactly `{"result": <answer>}`: any other
shape fails the call by name. It **does not repair schemas or call
`Runner::dispatch`**.
Subscriptions collect actual STREAM_DATA until a 500 ms quiet window, then send
CANCEL. Only warming/unavailable route-open failures are retried.

A loopback OpenAI-compatible SSE provider translates the kit's `Script` without
inventing answers. A bounded catalog of 1,024 distinct model IDs associates each
kit session with its script, including across restarts. It selects the turn by
the count of assistant messages in the actual incoming history, not by request
count. Compaction scripts instead advance by emitted answers, retaining that
cursor across held calls and restarts, because a view can hide assistant messages.
Text, reasoning and tool-call parts retain their content and order.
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

The kit's media fixtures (`media_tool_result`, `multipart_tool_result`) are scripted
results wrapped in `conformance_mcp_result`, which the provider answers verbatim as
the MCP tool result instead of echoing it as text. They reach OpenCode the real way,
through the Thalamus plugin's `renderResult`: an MCP image block becomes a data-URL
entry in the tool part's `state.attachments`, and a `structuredContent` with no text
blocks becomes `state.metadata.aft`, one string per text payload, since OpenCode keeps
a tool's text as one `state.output` string. The adapter keys `read_parts` by position
in `parts`, as the runner's tags and digest rows do. The provider fetches each
scripted result from the test process over HTTP/1.1 and joins a chunked body (the
test server chunks every body of 32 KiB or more) before parsing it.

Tool calls cross the daemon twice: arguments from the module to the provider, the
result back. The daemon delivers a provider's reply only if it fits 4,194,304 bytes
including the 21-byte frame header (a larger one ends the call `frame_too_large`), and
the harness bridge reads a native tool call of at most that frame less a 64 KiB
envelope reserve (4,128,768 bytes) from the plugin. A kit fixture whose result or
arguments exceed those sizes cannot be stored by any runner whose tools cross the
daemon; kit 0.9.1 sizes `media_descriptors_frame_budget` and
`media_descriptors_stable_across_pages` to fit.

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

The native unknown-origin attribution fixture posts a user message and one text
part to the private OpenCode host's prompt API with `noReply: true`. OpenCode
writes the message and emits its normal events without starting a model step.
Its ordinal comes from the native history's append position, never from
`session.read`; it creates no runner receipt or invented run. Retention uses real time; the kit skips waits above 30
seconds by name rather than asserting deletion from an `expired` read, and the runner
promises deletion within 5 minutes, so every retention case that waits for expiry
skips (including `crash_at_RetentionTombstoned`, whose hook is therefore present but
not exercised live).

## Published source requirements

The source-line map below was recorded against older published versions. Treat
its versioned links as historical; consult the currently pinned kit and runner
versions for current API signatures and requirements.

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

## Run on the Linux runner

The official kit and the runner's real-OpenCode correctness tests use stock Linux
x64 OpenCode 1.18.35 (glibc, AVX2). No Mac build or security scan is needed. Keep Mac
runs for checks against a private macOS OpenCode build.

Before starting the Linux job, attach the full subconscious Git repository to the worker's
`allow_paths` with `{path: <projects folder>/subconscious, mode: read, sibling: true}`.
For the current checkout that entry is:

```json
{"path":"/Users/sampleuser/Work/Projects/CortexKit/subconscious","mode":"read","sibling":true}
```

From the Thalamus checkout, run it through the agent `bash` tool, which can send a command
to the build server. Set its `runon` option to `"linux,16c,net"` (the remote target) and `wait` to
`true` (wait for completion), with `timeout: 5400000` for the full suite. Supply
this shell command in its `command` field (the fetch needs network; the tests use
fake models):

```sh
set -euo pipefail
export CARGO_TARGET_DIR="$PWD/target/linux-kit"
probes/opencode-linux/fetch.sh "$CARGO_TARGET_DIR/opencode-linux-1.18.35"
probes/harness-llm-runner-conformance/linux-kit.sh \
  /Users/sampleuser/Work/Projects/CortexKit/subconscious \
  "$CARGO_TARGET_DIR/opencode-linux-1.18.35/opencode"
```

The wrapper reads `[workspace.metadata.subc-test-daemon].rev` from `Cargo.toml`,
archives that commit into writable job storage, and builds `ck-subc` there. The
attachment is never modified. An optional third argument asserts the expected pin;
a mismatch fails before building. Cached daemon artifacts live in
`$CARGO_TARGET_DIR/daemon-<pin>`. Rust wrappers are cleared so nested Cargo calls do
not pick up a host-only compiler cache. The wrapper sets
`THALAMUS_CONFORMANCE_SCRATCH` to private job storage: remote checkout ancestors can
belong to another uid, which the daemon correctly refuses for connection files.

The wrapper runs the whole kit, prints PASS/FAIL/SKIP/N/A counts, then runs all
seven real-OpenCode correctness tests in `thalamus-harness-module`, serially. It
excludes the separately driven scaling benchmark. Any failed case, missing report,
or failed Cargo command returns nonzero, even if the other suite passes.
Reports, build/test logs and retained failing scratch go under
`.cortexkit/internal-docs/investigations/linux-kit-<timestamp>-<pid>/`, outside build
caches. Set `LINUX_KIT_EVIDENCE` to choose another absolute durable directory. Copy
the evidence out before an ephemeral remote checkout is removed; remote writes
are not copied into the Mac worktree automatically.

The pinned kit 0.14.0 supplies per-case progress callbacks. The driver uses
`run_suite_with` to emit `KIT_CASE_START` and `KIT_CASE_END`. At each case end the
adapter requests planned shutdown of every still-live instance's daemon, allowing
30 seconds for the daemon's 25-second module-shutdown budget. Closing the module
connection runs the runner's shutdown hook and each owned host's stop ladder.
Directly signalling the harness would bypass that hook and is not normal cleanup.
The kit retains its main handle across cases, so `rig.rs` lazily relaunches its
stopped daemon on the same durable root when the next case opens a route.
`Drop` remains a fallback for failed assertions.

Crash cuts still deliberately kill the harness rather than run planned shutdown.
The existing dead-owner inventory sweep remains as an adapter fallback, but it
is not a production crash-cleanup guarantee: recovery can report orphaned hosts
without stopping them. Such hosts can remain until the production supervisor
watching each host's owner socket stops its child when the harness module dies.
The watchdog below is the backstop in the meantime. Zero survivors across crash
cases must be proven by a full conformance-kit run after both the adapter and
production host-exit changes land, not inferred from ordinary-case shutdown tests.

Both Linux wrappers run their whole script under
`probes/linux_resource_watchdog.py`; this includes builds and every subsequent
suite, not a separate unchecked phase. `resource.log` contains `KIT_SERVER_COUNT`
lines every five seconds and at case boundaries, with the current case, server
count, summed descendant RSS, available machine memory and five largest owned
processes. `KIT_CASE_SERVER_PEAK` records the sampled peak for each kit case.
The watchdog walks `/proc/<pid>/stat` parent links from its own PID before reading
any process names. It is a Linux child subreaper, so a crashed harness's orphaned
servers stay in the run's tree even if they start their own sessions/groups.
No global name search or environment-path ownership heuristic is used.

The fixed caps are named once each in `probes/linux_resource_watchdog.py`:

| Constant | Cap decision |
| --- | --- |
| `MAX_OPENCODE_SERVERS = 24` | Stop above 24 live owned OpenCode processes; clients count conservatively too. |
| `MAX_DESCENDANT_RSS_BYTES = 16 * 1024**3` | Stop above 16 GiB summed RSS for **all** live descendants, including daemon/build children. |
| `MIN_AVAILABLE_MEMORY_BYTES = 16 * 1024**3` | Stop below 16 GiB machine `MemAvailable`. |

Exactly 24 servers or 16 GiB RSS is allowed; exactly 16 GiB available is allowed.
`POLL_INTERVAL_SECONDS = 5` controls the sampling interval. A breach prints
`KIT_RESOURCE_CAP` with the offending metric(s), case, counts and largest
processes, terminates only the unreaped direct child, and exits **86**.
If that child ignores TERM, only that same child receives KILL after five seconds.
The watchdog never signals discovered server PIDs or process groups: its child
must be a kit/probe driver, not a server or a wrapper that execs a server. It stops
immediately on monitor failure too; a broken monitor cannot authorize an uncapped
suite. Remaining descendants belong to the runner's job teardown, not a host sweep
by the watchdog. Job-level PID-namespace teardown is external to the watchdog;
the Linux kernel kills the namespace's remaining processes when its init exits
([pid_namespaces(7)](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html)).

Timestamped suite heartbeats and adapter session/spawn events remain. Live logs
are snapshotted under `inflight/` every 15 seconds and recent daemon/module logs
are printed every three minutes. These are diagnostic snapshots, not consistent
database backups. Run only one heavy suite at a time.

**Other live OpenCode launchers.**

The following additional Linux-capable command entrypoints bootstrap the same
watchdog (it is a no-op on macOS). Some remain local/interactive probes requiring
`lsof`, PTY access or an explicitly supplied Linux binary; adding the cap does not
remove those prerequisites:

- `probes/opencode/probe.py`
- `probes/opencode2/probe.py`
- `probes/opencode-agent-data/probe.py run`
- `probes/opencode2/question_surface.py`
- `probes/opencode/question_surface_probe.mjs`
- `probes/opencode-scaling/drive.py` (otherwise documented as a Mac benchmark)
- `probes/opencode-scaling/seed.py` (a one-shot real-OpenCode import)
- `opencode-plugin/thalamus/test/live.py`
- `opencode-plugin/thalamus/test/live-v2.py`
- `opencode-plugin/thalamus/test/mc-ui-live.py`

`probes/real-daemon-linux.sh` is guarded too, although its default real-daemon
integration selection does not itself require OpenCode. The Python probes'
`process_guard.py`/`host.py` helpers and the scaling rig's `owner-watch.sh` are
launch helpers inside these runs, not additional job entrypoints. The Linux fetch
script only stages the binary; the v2 installer checks its version. Production host code and ignored
Rust live tests are reached through the guarded suite drivers above. For an
alternative raw Cargo or `python -m unittest` live invocation, wrap the **driver**
explicitly, never the OpenCode executable itself:

```sh
python3 probes/linux_resource_watchdog.py --log /durable/evidence/resource.log \
  --case selected-live-test -- cargo test <the selected live-test arguments>
```

The resource regression gate needs no OpenCode, private daemon or full kit. Run
`python3 -m unittest discover -s probes -p test_linux_resource_watchdog.py -v`
with `runon: "linux,4c"`. It includes fake-proc boundary/walk tests and one real
25-server stand-in tree, including orphan adoption and an unaffected sibling.
Cold test workers can have less than 16 GiB total memory, so that stand-in fixture
isolates **only** its available-memory input to reach the real server-count cap;
low-memory decisions are independently covered by fake-proc tests. Its processes
start no servers or network listeners. Kit 0.14.0 has no case-selection API, so do
not mistake Cargo's single outer-test filter for a bounded subset of kit cases.

To run a named subset of kit cases on Linux, use `filtered-kit.sh`:

```
KIT_CASES=attachments_restart_gone,crash_at_Terminal \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

It runs under the same resource watchdog. It extracts the kit crate the lockfile pins,
checks that crate's checksum, and filters only the loop over the kit's cases, so case
bodies and assertions stay unchanged. It needs network access to fetch the pinned
daemon and OpenCode. The kit's whole-suite verdict passes only when a crash case
killed a real process. So a selection with no crash case is judged by its selected
cases' own outcomes, and any `FAIL` still fails the run.

For future offline jobs, run `probes/opencode-linux/fetch.sh` once on the Mac. It
only downloads and verifies, never executes, the Linux binary, staging it at
`~/Work/Projects/CortexKit-scratch/opencode-linux-1.18.35/opencode`. Once the runner
admits scratch-folder siblings, attach that directory with
`{path: <scratch folder>/opencode-linux-1.18.35, mode: read, sibling: true}` and pass
its `opencode` path instead of fetching in the job; use `runon: "linux,16c"` then.

Heavy suites (this kit, the real-daemon suite, or builds of every test target)
must request 16 vCPUs. They stay on the build server with its warm cache and memory.
Jobs requesting at most 8 vCPUs without `net` can spill after 45 seconds to a cold
8-vCPU, 12.5-GiB sandbox, which cannot see an earlier job's files. Network-enabled
jobs never spill. Fetch and use OpenCode in the same job, or use a 16-vCPU job with
the staged binary attached. A 4-vCPU kit run reached its 16-GiB memory limit during
the suite; that is an infrastructure limit, not a kit verdict.

The fetch script pins the official npm package selected by `opencode-ai@1.18.35`:

- URL: `https://registry.npmjs.org/opencode-linux-x64/-/opencode-linux-x64-1.18.35.tgz`
- Archive SHA-256: `e5c8997d5d0024d9686a849f20d462766d83646e74d9751dfb172715f2216133`
- Binary SHA-256: `77b2cfe4b97df6f15c3673b22100b9f79c711f25ecb9bf513bb82526b15d24fa`

Both hashes must match before an existing staged binary is replaced. This is the
Linux executable, not the npm JavaScript launcher or a locally patched build.

Verified on `e94350bc5` with kit 0.10.2 and stock OpenCode 1.18.35: Linux reported
**102 PASS, 3 FAIL, 78 SKIP, 42 N/A**, matching all 225 Mac case outcomes and details.
The three existing failures are `media_descriptors_frame_budget`,
`media_descriptors_stable_across_pages`, and `delivery_order_template_part_gone_refused`.

The seven real-OpenCode correctness tests passed. An earlier run exhausted the
shared inotify limit and differed on 38 cases; all 38 differences disappeared with
`fs.inotify.max_user_instances=8192`. Idle-host residency still needs a runner fix:
the successful comparison run peaked at 113 simultaneously resident private hosts.

Verified on Linux with kit 0.14.0 and stock OpenCode 1.18.35, on the commit that moved
the workspace to llm-runner 0.7.0: **120 PASS, 4 FAIL, 102 SKIP, 57 N/A**. The failures
are the same three plus `session_ref_uses_runner_identity`, which is new in 0.14.0. That
case checks the `session_ref` on each advance notice the subject observed, but this
adapter's compaction observation reports no notices at all (`notices: Vec::new()` in
the adapter's compaction capture at the time), so the case fails before it compares anything.
The runner's own reference is covered by its unit tests.

### Real-daemon integration tests

With the same read-only subconscious attachment, use `functions.bash` with
`runon: "linux,16c"`, `wait: true`, `timeout: 5400000`, and:

```sh
probes/real-daemon-linux.sh \
  /Users/sampleuser/Work/Projects/CortexKit/subconscious \
  thalamus-module thalamus-harness-module
```

These are the two crates containing `tests/real_daemon_e2e.rs`. The script takes
the crate list explicitly, extracts and prebuilds the same pinned daemon without
writing to the attachment, and runs the integration gate's nextest selection:
`-E 'kind(test)' --run-ignored=all --no-fail-fast`. It prints nextest's summary and
preserves its exit status. Logs go under
`.cortexkit/internal-docs/investigations/real-daemon-linux-<timestamp>-<pid>/` (or
`LINUX_DAEMON_EVIDENCE`); copy them out before the job is removed. This gate needs
no OpenCode download or network access.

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

## Person-only module commands

The adapter implements the kit's `prepare_user_commands` and
`user_command_observation` hooks. `conformance-tools`, using the existing
`conformance-provider` executable, declares `ctx-status` and `ctx-wrapup` only
for plans carrying the command fixture. Collision cases add a declaration of
`ctx-status` from `conformance-compaction`. Non-person cases freeze
`interactive: false`. All invocation and status requests still travel over the
real daemon-stamped owner management route; relayed `user_command.invoke`
requests are recorded at the supervised tool provider's ingress, outside the
runner process. `ctx-wrapup`
returns a job immediately, followed by two ordered progress entries and a final
result through `late_results`.

User-command model observations use the complete HTTP requests received by the
scripted model, including tool definitions. They do not require the legacy
renderer to write a separate canonical-input capture: the rebuilt step path's
requests reach the same loopback provider directly. Host-menu observations are
real, not an assumed empty list: after a fresh `session.head`, the adapter queries
the private OpenCode server's authenticated `GET /command` endpoint directly.
That endpoint returns the whole menu, including OpenCode's own `init` and
`review` commands and its bundled `customize-opencode` skill, which no runner
registered. The kit's observation is the commands the runner listed, so the
adapter reports a menu name only when it is a command frozen in the session's
`session.baseline`, or ends in `-<name>` for one (§9.10's `<module>-<name>`
alias, under any module prefix). The endpoint is pinned in OpenCode v1.18.35's
`packages/opencode/src/server/routes/instance/httpapi/groups/instance.ts`;
its response is an array of `Command.Info` objects. Observations contain names
only, never server credentials. Missing, malformed, or failed API observations
fail explicitly rather than reusing the legacy runner trace file.

The runner registers **no host menus**. The unsafe-menu case nevertheless runs
against the actual command list and would see a bare `ctx-*` name or a
provider-qualified alias if one were registered. No menu case is rewritten into
a pass or skip. The runner forwards each owner's invocation to its declaring
provider once and refuses duplicate command names across providers, as specified
by llm-runner CONTRACT §9.10; built-in/user-registered name qualification is left to
the later host-menu adapter, not treated as a relay collision.

The runner durably reserves before forwarding and releases the conversation lock
for module I/O. Concurrent retries share the live first answer, bounded by each
request's deadline; they do not report an unknown outcome while that call is
still in flight. Late-result pulls run separately from the sweep with at most
four active tasks, and unchanged replies do not rewrite their records.

Contract 0.3.10 §9.10 pins a durable reservation before forwarding. If the runner
loses the reply after dispatch, invocation retries and status reads return the
terminal `outcome_unknown` state and warn that the command may have run; the
runner never forwards the call_key again. Consumers preserve unrecognized state strings. The new
`UserCommandForwarded` crash cut stops after the provider request but before the
reply is stored. A reply already stored before a crash replays unchanged.

§9.10 also pins the one-hour pull cutoff, counted here from the first accepted
reply. Its outcome and tool-provider §7's late-entry mappings remain unpinned:
after forwarding, the cutoff and an `expired` late result yield terminal
`outcome_unknown`; definitive `not_started` yields `failed`. A reservation known
not to have reached dispatch, including route-open failure, yields `failed`.
All terminal states share the contract's 24-hour retention, bounded by session
expiry/deletion. There is no separate outcome_unknown ERROR-frame extension.

Linux tests cover the fixture plans, verbatim provider observations, pull cursor
ordering, and actual HTTP menu parsing; they do not replace the opt-in Mac live
test above.

## Status and checks

Last run on 2026-10-21 on macOS (arm64): runner contract 0.3.8, kit 0.8.7, stock
OpenCode 1.18.35, daemon at the pinned revision. Every case the kit ran passed: **80
PASS, 0 FAIL**, including the named real kills, each followed by a same-root restart
that relaunches the session's OpenCode on its existing data. The kit prints each skip
and N/A line with its reason: groups the runner does not declare, fixture capabilities
the rig doesn't implement, and rules with nothing to refuse because the group is
declared.

```sh
cargo metadata --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --format-version 1
cargo test --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml
cargo clippy --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-llm-runner-conformance/Cargo.toml -- --check
python3 probes/ignored_unit_tests.py
python3 probes/pin_reachability.py
```

The ignored-test catalogue explicitly lists this workspace's `live` target,
following `probes/harness-session-events-bus`. The main workspace `Cargo.lock`
and daemon pin are unchanged by this workspace.

## Compaction under llm-runner 0.8

Conformance kit 0.17 carries no compaction cases: llm-runner 0.8 moved compaction to
the separate runner and compaction-provider contract (`cortexkit-role-compaction`). The
adapter's scripted compaction provider, its private bus, and the live compaction run
against Magic Context were written for compaction-provider/v1 and are removed with it.
