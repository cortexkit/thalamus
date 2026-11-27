# Harness llm-runner private-daemon conformance

`real_runner_conformance` (`tests/live.rs`) runs the
`cortexkit-role-llm-runner-conformance = 0.18.2` kit against the real
`ck-thalamus-harness`, running as the `thalamus-harness` module and hosting its sessions
on a stock OpenCode **2.4.2** server, or, with `KIT_HOST=claude-code`, on real Claude
Code **2.1.332** (see [Claude Code](#claude-code)), or, with `KIT_HOST=pi`, on real
Pi **1.7.0** for [send-created sessions](#pi). It is an opt-in, Linux-only test
(`#[ignore]`d, and compiled only on Linux), not a CI job. `real_runner_preflight_spawn` only checks
that the module and its private daemon start.

This is a separate workspace with its own lockfile, so the kit and its fixtures never
enter the production dependency graph. It pins the same runner contract as the
production workspace (`cortexkit-role-llm-runner = 0.10.2`) and consumes
`thalamus-harness-module` by path with its test-only `test-support` and
`runner-crash-hooks` features. The `ck-thalamus-harness` it runs is built from the
module's own `src/main.rs`, not a stand-in wire server.

The `inventory` example prints every case the kit publishes, with its requirements:

```sh
cargo run --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --example inventory
```

## What is real

The test starts a private daemon (`ck-subc`, named by `CK_SUBC_BIN`) built at the
revision in the root `Cargo.toml`'s `[workspace.metadata.subc-test-daemon]`, and refuses
a daemon checkout at any other commit. The daemon supervises the harness; the private
modules whose daemon-attested identities open the routes: `conformance-owner` (owns the
sessions), `conformance-stranger` (a caller the runner must refuse) and
`conformance-sender` and `conformance-sender-b` (modules a plan names as senders); and
the tool providers `conformance-tools` (`conformance_echo`) and `conformance-compaction`. Every supervised executable passes
through `cortexkit_test_support::ckdev_binary`.

The module's configuration names the OpenCode binary (`THALAMUS_OPENCODE2_BIN`,
whose `--version` must be `opencode v2.4.2`, `opencode v2.4.1`, or `opencode v2.3.2`) and the repository's
`opencode2-plugin/thalamus`. The server's providers point at a loopback model in the
test process that answers the kit's scripts over both the OpenAI-compatible and the
Anthropic Messages protocols, so no provider account or network is used. Routes are
opened on the `thalamus-harness` management surface, bound to harness `opencode2`, and
the daemon stamps their principal and scope. Where a case needs what a person or
OpenCode itself would do to a session (type a turn, undo history, list the command
menu), the adapter calls the shared server directly, with the address and password
from the module's owner-only `opencode2-attach.json` (`tests/support/native.rs`).

### Pi

Use a clean build and `KIT_HOST=pi` with the filtered kit. It installs the extension's
pinned Pi via `npm ci`. The fixture stages this build's extension alongside the
private daemon's scratch store and points Pi at the kit's loopback scripted model.
It does not add a listed head: the first `session.send` creates the worker and
subsequent calls use the same Pi session. The preflight checks that a tool from the
worker plan runs and that the model sees its result.

```sh
KIT_HOST=pi \
KIT_CASES=baseline_owner_only,baseline_matches_admission_reply,scoped_session_start_owner_only,send_id_retry_written_once,send_id_reuse_writes_nothing,read_from_ordinal_zero,adopt_host_turn_is_a_run,read_below_host_marker \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

The first six cases cover sends, their admission baseline, and the resulting history.
Two cases in this selection are expected to report N/A: `adopt_host_turn_is_a_run`
needs a fixture that can start a turn as a person in Pi; `read_below_host_marker` needs
a fixture that can put a native compaction marker in Pi's journal. The Pi fixture does
not start a core-managed session with `harness.host_start`, observe native command menus,
edit native history, or simulate crashes at selected points. The filtered run makes no
claim about cases outside the named selection.

`conformance-tools` keeps one late-results feed for the harness module, its one
custodian, as tool-provider CONTRACT §7 has it: person commands' progress and results
(and held calls' answers) go into it in publication order, and a read through any
session's route reads it from the cursor it names. For the system-text default cases
the provider declares, through a `catalog.update`, exactly the module capabilities the
case names. It answers the `system_text` item of the case's plan, an item that names the
provider but no preset, so the module must forward it unchanged or refuse it when the
provider doesn't declare a system-text default, and it reports each catalog request; the case's durable-state observation is the session's rows in the module's
store.

For the call-yield and notice-yield cases `conformance-tools` is a provider that can hand
a held call back. Their sessions' plans tag `conformance_echo` `call.yield/v1` and name
the provider as a sender, so the runner may send its notices. The provider declares
`call-yield/v1` through a `catalog.update`, keeps every `tool.yield` and `tool.withdraw`
it receives, and answers a yield `accepted`. The held call then ends on a held reply
marked `yielded`. A blocked fixture withholds both until the case releases it. Stored
sends and notices are read from the module's store and OpenCode 2's messages
(`tests/support/call_yield.rs`). Each yield answer and each send first seen in the store
gets a position in one observation log.

The owner's scope also admits `conformance-sender` as a carrier to the harness, so a case
can open a non-owner's route under the owner's plain scope. The output-reference plans
name `conformance-compaction` as their compaction provider. It answers Setup `ready`,
acknowledges notices and brings no view, so those sessions' requests show part
numbers. The kit's three compaction plan-change cases (`compaction_add_takes_effect_next_run`,
`compaction_remove_is_refused`, `compaction_switch_accept_or_refuse`) take their plans
from the adapter's `compaction_change_plan` and `compaction_switch_plan`: the default
plan with the same provider under preset `conformance`, and, for the switch, under preset
`conformance-switched`, which the provider serves alike. The runner accepts adding the
item to an uncompacted session from its next run and refuses removing or switching it
(`invalid_params` at `plan.compaction_item`). No other case's plan names an item. A part's number is read from the captured model requests (the plugin's `§N§ `
prefix, `tests/support/shown.rs`). A part no request has shown yet, such as a run's
final reply, takes its number from `session.entries`, read over a route the daemon
attests as `conformance-compaction`, as the session's compaction provider would read it.

## Output bounds and cut tool arguments

For llm-runner 0.10.1 §§9.3.1 and 14.7, run the selected host with:

```sh
KIT_CASES=cut_call_not_run,three_cut_steps_end_run,runner_enforced_cap,finish_reason_output_cap,finish_reason_provider_limit,max_output_tokens_caps_response \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

The cut cases stream an unfinished JSON prefix and set a raw finish reason. The
adapter classifies each host's native error text when it observes what the model
received; it does not rewrite the request. `runner_enforced_cap` is N/A: the
adapter has no route to a provider that does not accept a cap. The two finish
cases use the normal provider-enforced cap and raw finish fixtures.
`max_output_tokens_caps_response` also checks the cap on the wire and reported usage.
The existing step-count cases are `max_steps_seals_pending_calls`,
`max_steps_final_step_completes`, and `max_steps_submit_result_completes`.

The complete-sibling assertion in `cut_call_not_run` has two host-forced gaps:
Pi fails the entire batch after a length stop, and OpenCode's Chat Completions
driver does not get a separate end marker for complete tool arguments. The
ordinary OpenCode kit uses Anthropic Messages for these cases, not Chat
Completions. Neither gap applies to `three_cut_steps_end_run`, which scripts no
complete sibling.

## Step events and stop all

The `step_events_*` fixtures enable session events and start a private NATS server,
the real `ckbus` module, and the bus testkit's private signer alongside the daemon.
A normal subscriber flushes its subscription before the first session route is
returned, so it observes the module's actual `step.finished.v1` subjects and bodies.
The count and position cases compare those publications with the module's counted-step
index joined to its immutable transcript positions, read directly from SQLite.
No publication is reconstructed from retained event bodies or runner read replies.

`step_events_after_durability` remains a named adapter gap: a subscriber sees a
publication only after it has left the module, not the store's state at that instant.
The adapter refuses that observation rather than claiming the record was durable.

For `stop_all*`, the session plan includes both `conformance-tools` and
`conformance-compaction` as tool providers. Both declare `stop-session/v1` and handle
real session-bound `tool.stop_session` requests; the failure case makes the second
provider refuse. A third stop-capable provider, `conformance-stop-outsider`, is absent
from the plan. The observer captures the applied plan while the model request is held,
reads it independently again after Stop, and reads the terminal run row at provider
request intake before assigning the request its observation sequence. The first
reply comes from `harness_runner_stop_all`, not the route's response. With
`KIT_KEEP_LOGS=1`, `step-event-observation.log` and `stop-all-observation.log` retain
the evidence under `filtered-kit.sh`'s log folder.

## Cleared-ride cases

The module declares `turn_system_cleared` for OpenCode 2 sessions as it ships
(`TURN_SYSTEM_CLEARED` is on). The kit's seven `cleared_ride_*` cases also need a route
confirmed to clear a note at the next user message. In production the Anthropic auth
plugin confirms it; in the rig only a stand-in does, and an ordinary run doesn't load
it, so the cases report N/A there. A run whose environment sets `KIT_CLEARED_RIDES=1`
opts in: the rig loads a stand-in for the Anthropic auth plugin's turn-note pass
(`tests/support/cleared-auth`) into the server. The opt-in passes nothing to the module.
The stand-in reports each scripted model's route as the kit configured it, and places
each note the module lists after its call's result as a system message carrying
`clear_at: "next_user_message"`, which the loopback model observes as cleared system text.
A route switch moves the session to its model's text-only twin through a
`session.refresh` that names the new model and applies at once.

```sh
KIT_CLEARED_RIDES=1 KIT_CASES=cleared_ride_confirmed_route,cleared_ride_route_switch_omits \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

## Host-part cases

The module ships with its host-parts switch off (`runner::HOST_PARTS`), so it serves no
host facts and the kit's `host_parts_agree_with_display_rows` case reports N/A. A run
whose environment sets `KIT_HOST_PARTS=1` turns the switch on in this test build: the rig
passes `THALAMUS_TEST_HOST_PARTS=1` to the module, which only a build with the
`test-support` feature reads. On OpenCode 2 the switch adds no part facts (its user
messages carry no per-part host flag, and a native `synthetic` message's role already
says it is host text), so the case stays N/A there too.

```sh
KIT_HOST_PARTS=1 KIT_CASES=host_parts_agree_with_display_rows,read_display_facts_opt_in_envelope \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

## Fork-tools cases

On Linux, with the prerequisites for `filtered-kit.sh` below, run the six
supported `fork_tools` cases on OpenCode 2 using the pinned kit:

```sh
KIT_HOST=opencode2 KIT_FORK_TOOLS=1 \
  KIT_CASES=fork_tools_allowed_call,fork_tools_denied_calls,fork_tools_step_limit,fork_tools_framing,fork_tools_identity,fork_tools_invalid \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

`KIT_FORK_TOOLS=1` sets `fork_tools: true` in the selected host's generated module
configuration. Without it, the runner keeps the host default. Run the negative
control separately:

```sh
env -u KIT_FORK_TOOLS KIT_HOST=opencode2 KIT_CASES=fork_tools_undeclared \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

Expect `FILTERED_KIT_RESULT passed` and `FILTERED_KIT_CASES_EXECUTED 6` (enabled)
or `1` (unset). Check that every `FILTERED_KIT_CASE_RESULT` names a selected case
and has outcome `PASS`: the executed counter also includes N/A outcomes. The
separate `fork_tools_routed_call_refused` case is N/A, not a pass, because this
runner does not declare `tool_routes` or admit routed tool items.

## Claude Code

`KIT_HOST=claude-code` (unset or `opencode2` keeps OpenCode 2) runs the same cases on
the module's Claude Code host, which starts one headless `claude` per session. The
module's configuration gets a `claude_code` section naming the binary in
`THALAMUS_CLAUDE_CODE_BIN`, whose `--version` must be `2.1.332 (Claude Code)`
(`probes/claude-code-linux/fetch.sh` stages it), and the repository's
`claude-code-plugin/thalamus` plugin. The rig's runner routes and its reads of the
module's store name the session's harness as `claude-code`, where the OpenCode 2 runs
name `opencode2`.

Every model request Claude Code makes goes through the module's gateway. The rig names
the loopback model in the module's environment as `THALAMUS_TEST_CLAUDE_CODE_UPSTREAM`.
A module built with `test-support` (the probe builds it so) then sends the gateway's
requests there over plain HTTP, signed with one fixed test account, in place of
Anthropic and the vault, the daemon's account store the module reads subscription
logins from (`claude_code::gateway::stand_in`). The loopback model answers
them over the Anthropic Messages protocol, each answer under a message id of its own
and the model the request named, as Anthropic answers. Plan tools reach Claude Code
through the module's MCP server, which hands each call to the tool provider that serves
it, as for the other hosts, so `conformance-tools`
serves them as it does for OpenCode 2. Every session runs on a full Claude model id
(`claude-opus-5-script-<n>`) under provider `anthropic`, the only ids the host takes.

The module holds every model request of a Claude Code session whose plan has no system
text (`plan_text_missing`), so its turns end `error`. Every plan the adapter builds
without a system text of its own therefore carries one fixed system text
(`conformance-tools` answers it verbatim), so the cases test everything else.
`KIT_CLAUDE_CODE_PLAIN_PLAN=1` leaves it out, so the cases run on the plans OpenCode 2
sessions get and the defect shows.

What OpenCode 2 sessions get from the shared server, Claude Code sessions get from
their own files (`tests/support/claude_code.rs`): a notice's carrying tool result is
read from Claude Code's session file, by the module's journal reader, and the command
menu from the Markdown command files Claude Code reads. A headless Claude Code session
takes no turn a person types and has no undo, so the cases that need either report
N/A.

```sh
KIT_HOST=claude-code KIT_CASES=run_result_completed_final_text,notices_stored_output_unchanged \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

## Capabilities and crash cuts

The kit's capabilities are derived from the groups in the module's `role.describe`
for the selected host,
so the rig never declares a group the runner does not serve. The rig adds the fixture capabilities it implements (`HoldToolCalls`,
`RenderedModelInput`) and the run-limit groups, which each case also checks in the
live `role.describe` before it sends a limit.

The runner's crash points are compiled only with the `runner-crash-hooks` feature
(`crates/thalamus-harness-module/src/runner/crash_hook.rs`); a shipped build has none.
The rig declares the points that have hooks: `Admitted`, `SendRecorded`,
`ToolResultRecorded`, `Terminal`, `RetentionTombstoned` and `UserCommandForwarded`. At
each, the runner stops itself and the rig kills the process, then restarts a daemon and
module on the same root and store.

## Run on Linux

From the development machine, run `probes/harness-llm-runner-conformance/kit-shards.sh <full commit sha> [shards]`
to check the complete pinned catalogue against OpenCode 2 and a real daemon before
a build of that commit is placed. The default is six parallel build-server jobs of 8
processors and 10 GiB each (`KIT_SHARD_MEMORY_GIB` changes the memory), about half an hour,
after one short job builds the `inventory` example to list all cases. The kit's rule that
a run must kill a real process at least once is applied to the jobs together: a job whose
crash cases are all skipped passes on its other cases, and the launcher requires a crash
case to have passed in some job.
It keeps detached checkouts under `target/kit-worktrees/` (override with `KIT_SHARD_ROOT`).
The daemon source defaults to a checkout of subconscious beside this one (override
with `KIT_SUBCONSCIOUS_CHECKOUT`). It prints a fresh local log directory and per-shard results;
only a passing run ends with `KIT_SHARDS_OK <sha>`. `known-adapter-gaps.txt` records
the only allowed failures, with reasons; a passing gap must be removed before the
gate can pass. The pure checks need no build server:
`python3 -m unittest discover -s probes/harness-llm-runner-conformance -p test_kit_shards.py -v`.

From the Thalamus checkout, on a 16-vCPU Linux job with network access:

```sh
set -euo pipefail
export CARGO_TARGET_DIR="$PWD/target/linux-kit"
probes/opencode-linux/fetch.sh "$CARGO_TARGET_DIR/opencode-linux-2.4.2"
probes/harness-llm-runner-conformance/linux-kit.sh \
  <subconscious repository> \
  "$CARGO_TARGET_DIR/opencode-linux-2.4.2/opencode"
```

To test Claude Code instead of OpenCode, stage Claude Code 2.1.332 and pass its `claude` binary:

```sh
probes/claude-code-linux/fetch.sh "$CARGO_TARGET_DIR/claude-code-linux-2.1.332"
KIT_HOST=claude-code probes/harness-llm-runner-conformance/linux-kit.sh \
  <subconscious repository> \
  "$CARGO_TARGET_DIR/claude-code-linux-2.1.332/claude"
```

`probes/opencode-linux/fetch.sh` downloads OpenCode 2.4.2's Linux x64 package by default and
checks the archive's and the binary's SHA-256 before staging it. `linux-kit.sh` takes
the subconscious repository, the OpenCode binary and, optionally, the daemon commit it
expects. It extracts the pinned daemon commit into job storage without touching the
repository, builds `ck-subc` and `ck-bus`, runs the whole kit, prints its PASS, FAIL,
SKIP and N/A counts, and then runs the module's real tests for the same host
(`runner::tests_opencode2_real`, or `runner::tests_claude_code_real` with
`KIT_HOST=claude-code`) serially. Any failed case, missing report or failed
Cargo command makes it exit nonzero. Reports and logs go under
`target/evidence/linux-kit-<timestamp>-<pid>/`, or
`LINUX_KIT_EVIDENCE`; copy them out before an ephemeral job is removed. Do not
commit captures or logs containing conversation data.

To run a named subset of cases, use `filtered-kit.sh`:

```sh
KIT_CASES=attachments_restart_gone,crash_at_Terminal \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

The kit has no case-selection API, so the script extracts the kit crate the lockfile
pins, checks its checksum and filters only the loop over its cases; case bodies and
assertions are unchanged. It fetches OpenCode 2.4.2 itself, or Claude Code 2.1.332 with
`KIT_HOST=claude-code`. The daemon source defaults to a checkout of subconscious beside
this one (override with `KIT_SUBCONSCIOUS_SOURCE`). `KIT_KEEP_LOGS=1` keeps the cases'
logs and each Claude Code session's launch prompt and session files under the evidence folder.

## Resource watchdog

Both scripts run under `probes/linux_resource_watchdog.py`, builds included. It logs the
number of live OpenCode processes, the summed resident memory (RSS) of the run's
descendant processes and the machine's available memory every five seconds and at case
boundaries to `resource.log`, and stops the run when a cap is crossed:

| Constant | Cap |
| --- | --- |
| `MAX_OPENCODE_SERVERS = 24` | Stop above 24 live owned OpenCode processes. |
| `MAX_DESCENDANT_RSS_BYTES = 16 * 1024**3` | Stop above 16 GiB summed RSS of all live descendants. |
| `MIN_AVAILABLE_MEMORY_BYTES = 16 * 1024**3` | Stop below 16 GiB of available machine memory. |

On a breach it prints `KIT_RESOURCE_CAP`, signals only its own direct child, and exits
86. It never signals discovered server PIDs or process groups. It counts OpenCode
processes only: on Claude Code (`KIT_HOST=claude-code`) the server count stays 0, and the
memory caps still apply. Its own tests need no
OpenCode or daemon:
`python3 -m unittest discover -s probes -p test_linux_resource_watchdog.py -v`.

## Status

No full-suite result against OpenCode 2.2.3 and kit 0.17.55 is recorded here; run the
kit before quoting a verdict.

The workspace's own checks:

```sh
cargo test --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml
cargo clippy --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-llm-runner-conformance/Cargo.toml -- --check
```
