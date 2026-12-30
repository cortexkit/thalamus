# Harness llm-runner private-daemon conformance

`real_runner_conformance` (`tests/live.rs`) runs the pinned conformance kit against the real
`ck-thalamus-harness`, running as the `thalamus-harness` module and hosting its sessions
on a stock OpenCode **2.5.1** server, or, with `KIT_HOST=claude-code`, on real Claude
Code **2.1.358** (see [Claude Code](#claude-code)), or, with `KIT_HOST=pi`, on real
Pi **1.12.0** for [send-created sessions](#pi). It is an opt-in, Linux-only test
(`#[ignore]`d, and compiled only on Linux), not a CI job. `real_runner_preflight_spawn` only checks
that the module and its private daemon start.

This is a separate workspace with its own lockfile, so the kit and its fixtures never
enter the production dependency graph. It pins the same runner contract as the
production workspace and consumes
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
whose `--version` must be `opencode v2.6.7`, `opencode v2.6.6`, `opencode v2.6.5`, `opencode v2.6.4`, `opencode v2.6.3`, `opencode v2.6.2`, `opencode v2.6.1`, `opencode v2.6.0`, `opencode v2.5.1`,
`opencode v2.5.0`, `opencode v2.4.6`,
`opencode v2.4.5`, `opencode v2.4.4`, `opencode v2.4.3`, `opencode v2.4.2`,
`opencode v2.4.1`, or `opencode v2.3.2`) and the repository's
`opencode2-plugin/thalamus`. The server's providers point at a loopback model in the
test process that answers the kit's scripts over both the OpenAI-compatible and the
Anthropic Messages protocols, so no provider account or network is used. Routes are
opened on the `thalamus-harness` management surface, bound to harness `opencode2`, and
the daemon stamps their principal and scope. Where a case needs what a person or
OpenCode itself would do to a session (type a turn, undo history, list the command
menu), the adapter makes native calls through the shared server's holder (the module's
own process that keeps the server running), with a read-only grant for reads and a
private test grant for writes (`tests/support/native.rs`).

For `mid_run_model_restart_keeps_the_durable_choice`, the OpenCode 2 adapter stops the
runner after it saves the new model and its account admission, but before OpenCode sends
the first request to that model. The same daemon starts the replacement runner. The kit
checks the requests received by the model and the admission IDs received by the router.
The Pi and Claude Code adapters do not stage this stop.

### Pi

Use a clean build and `KIT_HOST=pi` with the filtered kit. It installs the extension's
pinned Pi via `npm ci`. The fixture stages this build's extension alongside the
private daemon's scratch store and points Pi at the kit's loopback scripted model.
Most cases create a worker on the first `session.send` and reuse that Pi session.
The adoption cases instead list private native journals; when a case needs a
person's turn before adoption, Pi starts it without a runner send. The preflight
checks that a tool from the worker plan runs and that the model sees its result.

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

The temperature cases run with a stand-in for the model catalog (module `fusiform`), which
says that the scripted model takes 0 to 2; without that the runner sends at most 1. Every
other case runs without a catalog. In the `tool_result_cut_program_data_*` cases a scripted
object is the provider's whole reply, in the form used before `tool-result/v1`.

For the call-yield and notice-yield cases `conformance-tools` is a provider that can hand
a held call back. Their sessions' plans tag `conformance_echo` `call.yield/v1` and name
the provider as a sender, so the runner may send its notices. The provider declares
`call-yield/v1` through a `catalog.update`, keeps every `tool.yield` and `tool.withdraw`
it receives, and answers a yield `accepted`. The held call then ends on a held reply
marked `yielded`. A blocked fixture withholds the yield answer and the held reply until
the case releases it. The adapter reads sends from the module's store and looks up a
notice's text in the selected host's native history after the module clears the stored
prompt (`tests/support/native.rs`). Each yield answer and each send first seen in the
store gets a position in one observation log.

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

## Hooks that a person allows and takes back

The `pre_user_replace_`, `post_tool_replace_`, `hooks_at_acceptance_` and `hook_structured_`
cases put scripted step-transform providers into a session's plan. The kit makes their module
ids up while a case runs, so each provider connects to the daemon by itself, as a module that
the daemon doesn't start (`tests/support/step_hooks.rs`). `pre_user_replace_picture` is N/A:
the adapter has no way to bring in a message with a picture between two texts, because
`session.send` can't carry one. `pre_user_replace_restart` is N/A, too, because the adapter
has no way to kill the module while a hook is out. Run the cases with:

```sh
KIT_CASES_MAX=25 KIT_CASES=pre_user_replace_everywhere,pre_user_replace_queued,pre_user_replace_steer,pre_user_replace_restart,pre_user_replace_reduction_owner,pre_user_replace_ungranted_plan,pre_user_replace_ungranted_answer,pre_user_replace_picture,post_tool_replace_asked_last,hooks_at_acceptance_removed,hooks_at_acceptance_added,hooks_at_acceptance_run_removed,hooks_at_acceptance_run_added,hooks_at_acceptance_run_grant_removed,hooks_at_acceptance_run_ops_narrowed,hooks_at_acceptance_run_tools_narrowed,hook_structured_replaced,hook_structured_not_asked_for,hook_structured_array_refused,hook_structured_null_refused \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

## The whole text of cut tool results

The `saved_output_` cases look into the module's folder below `data/cortexkit/tool-outputs` of
the run's own root. The scripted provider's catalog has a second tool with the tag
`output.read/v1` only in the sessions of these cases, so every other case gets the short note.
`saved_output_text_after_hooks`, `saved_output_same_call_replaces` and
`saved_output_none_after_hook_bound` are N/A, because the adapter installs no `post_tool` hook
for the kit; the runner's own tests check the same rules.
Run them with:

```sh
KIT_CASES=saved_output_whole_text,saved_output_text_after_hooks,saved_output_same_call_replaces,saved_output_none_when_uncut,saved_output_none_without_reader,saved_output_none_for_unkept_session,saved_output_none_after_hook_bound \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

## Output bounds and cut tool arguments

In `tool_result_cut_program_data_empty`, OpenCode 2's native control starts the same
executable without the Thalamus plugin. A fixture tool returns the requested content
unchanged, and the adapter reads the text from the model's next request. In managed
trials the fixture records the real tool result before the host renders it; this lets
the kit run a second control when the handoff represents an empty list as empty text.

To check that cut tool arguments never run and output caps end the step
(llm-runner §§9.3.1 and 14.7), run the selected host with:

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

For `step_events_after_durability`, the test build reads the counted step and outbox
rows through a separate read-only SQLite connection immediately before handing the
notice to the bus. The adapter joins that verdict to the captured live body by event
key. A published event without a verdict is an error.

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

The module serves host facts by default; run these cases on a host that emits the
relevant facts.

```sh
KIT_CASES=host_parts_agree_with_display_rows,read_display_facts_opt_in_envelope \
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

`KIT_FORK_TOOLS=1` sets `fork_tools: true` in the selected host's generated user
settings. OpenCode 2 already enables it by default; set `KIT_FORK_TOOLS=0` for
the negative control:

```sh
KIT_FORK_TOOLS=0 KIT_HOST=opencode2 KIT_CASES=fork_tools_undeclared \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

Expect `FILTERED_KIT_RESULT passed` and `FILTERED_KIT_CASES_EXECUTED 6` (enabled)
or `1` (disabled). Check that every `FILTERED_KIT_CASE_RESULT` names a selected case
and has outcome `PASS`: the executed counter also includes N/A outcomes. The
separate `fork_tools_routed_call_refused` case is N/A, not a pass: the fork
adapter does not install a routed tool item on the parent of a fork.

## Tool routes

The route fixture marks `conformance_echo` as remotely runnable, supplies its
unaugmented schema and pin, and registers a second provider in the session's
scope. The kit reads the augmented schema at the model boundary and the
provider id and raw arguments at the dispatch boundary.

```sh
KIT_CASES=tool_routes_admission_refusals,tool_routes_offered_definition,tool_routes_strips_argument,tool_routes_call_step \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

## Claude Code

`KIT_HOST=claude-code` (unset or `opencode2` keeps OpenCode 2) runs the same cases on
the module's Claude Code host, which starts one headless `claude` per session. The
module's configuration gets a `claude_code` section naming the binary in
`THALAMUS_CLAUDE_CODE_BIN`, whose `--version` must be `2.1.358 (Claude Code)`,
`2.1.357 (Claude Code)`, `2.1.356 (Claude Code)`, `2.1.355 (Claude Code)`, `2.1.354 (Claude Code)`,
`2.1.353 (Claude Code)`, `2.1.352 (Claude Code)`, `2.1.351 (Claude Code)`, `2.1.350 (Claude Code)`,
`2.1.349 (Claude Code)`, `2.1.348 (Claude Code)`, `2.1.347 (Claude Code)`, `2.1.346 (Claude Code)`,
`2.1.341 (Claude Code)`, `2.1.337 (Claude Code)`, `2.1.336 (Claude Code)`, `2.1.335 (Claude Code)`,
or `2.1.332 (Claude Code)`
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

The adapter supplies fixed system text for Claude Code plans that have none of
their own (`conformance-tools` answers it verbatim).
`KIT_CLAUDE_CODE_PLAIN_PLAN=1` leaves that text out, exercising the gateway's
empty-plan path. The gateway accepts a request with only Claude Code's billing
header and SDK line in its system prompt; unexpected system text is still refused
as `plan_text_missing`.

What OpenCode 2 sessions get from the shared server, Claude Code sessions get from
their own files (`tests/support/claude_code.rs`): a notice's carrying tool result is
read from Claude Code's session file, by the module's journal reader, and the command
menu from the Markdown command files Claude Code reads. A headless Claude Code session
takes no turn a person types and has no undo, so the cases that need either report
N/A.

Some cases need a certain model id. A session whose plan names a compaction provider
(the output-reference, tag-read and compaction plan-change cases) runs on one of the
real ids for which the module knows a window and an output limit (`MODEL_LIMITS`), since
the module refuses such a session's model steps on any other; when all of them are taken,
the oldest is reused. The temperature cases run on a Claude 3.5 id, because Claude Code
lets later models think in every request, and Anthropic takes no temperature with thinking.

`output_refs_compaction` hands the runner a view that cuts the first turn, as the
session's compaction provider would, and waits until Claude Code has written its own
compaction boundary. `output_refs_held_placeholder` has the tools provider hand a call back
while a person's message waits (`tests/support/output_ref_fixtures.rs`). Claude Code puts
words of its own in place of an empty tool answer, so `tool_result_cut_program_data_empty`
first takes that text from a Claude Code started without the module, and compares the
content the module's tool server handed over (`tests/support/native_empty.rs`). It does the
same with Pi, whose own words for an empty answer are "(no tool output)".

```sh
KIT_HOST=claude-code KIT_CASES=run_result_completed_final_text,notices_stored_output_unchanged \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

## Capabilities and crash cuts

For `card_withdrawal_*`, the private budget peer records the runner's actual
verdict, withdrawal and release calls. A blocked answer does not block the
other calls. The restart case stops the runner after the terminal write and
before it asks to withdraw the card. The peer stays up across the restart.
The kit runs these cases only when the runner declares `card_withdrawal`.
The shipping runner does not declare it pending verification on every host.
Pi's sign-in stand-in refuses inside its provider stream before it delegates to
the SDK. An error in `before_provider_request` would not stop a request. To trace
`card_withdrawal_routing` case on OpenCode 2, set `KIT_TRACE_WITHDRAWAL_AUTH=1`.
The loopback peer logs the
request kind and body digest, not the prompt or the body.

The routed withdrawal case needs a sign-in method in `role.describe` before
the kit will exercise `route.account_release`. Only for that case, the adapter
adds its loopback method to the answer it gives the kit. The module's answer
is unchanged. This tests taking back a routed card, not the `routed_accounts`
group.

```sh
KIT_CASES=card_withdrawal_budget,card_withdrawal_routing,card_withdrawal_retry,card_withdrawal_restart,card_withdrawal_late_yes,card_withdrawal_next_run,card_withdrawal_interrupt \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

The kit's capabilities are derived from the groups in the module's `role.describe`
for the selected host,
so the rig never declares a group the runner does not serve. The rig adds the fixture capabilities it implements (`HoldToolCalls`,
`RenderedModelInput`) and the run-limit groups, which each case also checks in the
live `role.describe` before it sends a limit.

The spending-wait cases share the scripted router and budget owner. The loopback
records actual verdict requests and the credential and model on model requests.
The folder cases publish scope changes through the daemon-attested owner and
read the folder from the native host. When the daemon drains the old route, the
direct move and refusal cases open a new route to the same session. For cases
requiring a silent scope service, a usable old stamp, or a controlled clock the
module process does not expose, see `known-adapter-gaps.txt`.
`follows_folder_known_folderless_runs` is not applicable: all three hosts require
a folder on first admission, and the runner contract preserves existing rules
for non-head scopes that never named a folder. The three missing-folder refusal cases still
run; the kit compares the whole detail, including the `causes` member the
contract requires us to send.

`ToolResultCut` follows the activation constant in the source tree that builds the
probe's harness executable; it is not an environment option. With the cut compiled
in, only Claude Code also declares `ToolResultHostLimit`. It reports the published
Claude Code text limit and measures refusals as their actual JSON envelope, with
code `scripted_tool_error` and `detail: null`. The scripted legacy failure's session
omits `tool-result/v1` from its tool catalog and receives a normal provider reply
with `isError: true`, not a refusal.

The cut cases read native text and error state from `session.read` and counts from
the private runner store, never from the note. OpenCode 2's embedded result joins by
its assistant message and call id; the separate Pi and Claude Code results join by
the stored result message and part. The adapter only reports a separate Claude Code
note part if the transcript preserves that part boundary. The kit checks the display
`cut` member independently. `tool_result_cut_error_keeps_code` is inapplicable: the
scripted provider cannot set up a negotiated `tool-result/v1` error result. The runner test
`validated_tool_result_cuts_before_rendering_but_never_measures_its_own_note`
checks that the cut preserves `isError` and `errorCode` on that intake path.

The runner's crash points are compiled only with the `runner-crash-hooks` feature
(`crates/thalamus-harness-module/src/runner/crash_hook.rs`); a shipped build has none.
The rig declares the points that have hooks: `Admitted`, `SendRecorded`,
`ToolResultRecorded`, `Terminal`, `RetentionTombstoned` and `UserCommandForwarded`. At
each, the runner stops itself and the rig kills only that runner: it stops the daemon
(`SIGSTOP`), sends `SIGKILL` to the runner the crash hook named (checked against the
start time, group and user the hook recorded), and keeps the daemon and store. The kit's
restart on the same root clears the hook's files, resumes the daemon (`SIGCONT`) and
waits until the daemon has started a new runner over the same store: a new direct child
of that daemon with the killed runner's executable. The rig looks only at the held
daemon's own direct children (start time, parent, user and executable, read from
`/proc`; never a process environment). The daemon belongs to the root's instance and
works in the root. The daemon stays stopped
only between the kill and that restart. A held daemon is always resumed before it is
shut down, whether the restart fails or is cancelled, the case ends, or the rig is
dropped. Killing the daemon with the runner would be a different event: a new daemon
refuses to start a module whose process group still holds processes it cannot verify
(`module_warming`), such as the hosts the killed runner left.

That daemon-loss event has its own control, `daemon_loss_survivor_control` in
`tests/live.rs` (Linux; OpenCode 2 with `KIT_RESTART_SURVIVAL=1`, the setting the crash
cases run under). The test's own short-lived child joins the harness module's process
group, after the rig checks that the group belongs to its module (the only direct child
of the rig's daemon with the harness executable, in the test's session). Then the test kills
only the rig's own daemon child. The next daemon on the root must answer
`module_warming` naming that survivor. Once the test closes the survivor's pipe and the
survivor exits normally, the daemon must start a new module that answers. Neither the
module nor the survivor is signalled. Run it with the environment `filtered-kit.sh`
prepares (`THALAMUS_SUBCONSCIOUS_ROOT`, `CK_SUBC_BIN`, `THALAMUS_OPENCODE2_BIN`,
`THALAMUS_CONFORMANCE_SCRATCH`):

```sh
KIT_RESTART_SURVIVAL=1 cargo test --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml \
    --test live daemon_loss_survivor_control -- --ignored --exact --nocapture
```

## Run on Linux

From the Thalamus checkout on a networked Linux machine, set `SUBC_REPO` to the
path to a subconscious checkout containing the daemon revision pinned in `Cargo.toml`.
Install Python 3.11 or later and `cargo-nextest` for the full run. The restart-survival
tests need the pinned Pi executable even in OpenCode or Claude Code mode. Prepare it
before running either mode:

```sh
set -euo pipefail
export CARGO_TARGET_DIR="$PWD/target/linux-kit"
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
export PI_BIN="$PWD/pi-extension/thalamus/node_modules/.bin/pi"
```

To run with OpenCode:

```sh
probes/opencode-linux/fetch.sh "$CARGO_TARGET_DIR/opencode-linux-2.5.1"
probes/harness-llm-runner-conformance/linux-kit.sh \
  "$SUBC_REPO" \
  "$CARGO_TARGET_DIR/opencode-linux-2.5.1/opencode"
```

To test Claude Code instead of OpenCode, stage Claude Code 2.1.358 and pass its `claude` binary:

```sh
probes/claude-code-linux/fetch.sh "$CARGO_TARGET_DIR/claude-code-linux-2.1.358"
KIT_HOST=claude-code probes/harness-llm-runner-conformance/linux-kit.sh \
  "$SUBC_REPO" \
  "$CARGO_TARGET_DIR/claude-code-linux-2.1.358/claude"
```

`probes/opencode-linux/fetch.sh` downloads OpenCode 2.5.1's Linux x64 package by default and
checks the archive's and the binary's SHA-256 before staging it. `linux-kit.sh` takes
the subconscious repository, the selected host executable and, optionally, the daemon
commit it expects. It extracts the pinned daemon commit into job storage without touching the
repository, builds `ck-subc` and `ck-bus`, runs the whole kit, prints its PASS, FAIL,
SKIP and N/A counts, builds `ck-thalamus-harness` with `test-support` for the
helper process that keeps the OpenCode server alive across module restarts, and
runs the module's loopback correctness tests with that build and feature. It runs
the selected host's tests (`runner::tests_opencode2_real`, or
`runner::tests_claude_code_real` with `KIT_HOST=claude-code`) serially, followed by
the restart-survival tests. The OpenCode cost and capacity measurements and the
separately opt-in Claude Code live-model proof
(`real_claude_code_renders_a_view_mid_tool_loop_on_a_live_model`)
are excluded. This step does not use a real model provider or an installed login.
Any failed case, missing report or failed Cargo command makes it exit nonzero.
Both scripts default to `/tmp` for scratch if `TMPDIR` is unset or empty.
Reports and logs for the full run go under
`target/evidence/linux-kit-<timestamp>-<pid>/`, or
`LINUX_KIT_EVIDENCE`; copy them out before an ephemeral job is removed. Do not
commit captures or logs containing conversation data.

`known-adapter-gaps.txt` records the only allowed failures, with reasons; a passing
gap must be removed before the sharded check can pass. A name written
`<host>:<case>`, such as `opencode2:some_case`, counts for that host (`KIT_HOST`) alone.
The standalone shard tests need no build server:
`python3 -m unittest discover -s probes/harness-llm-runner-conformance -p test_kit_shards.py -v`.

To run a named subset of cases, use `filtered-kit.sh`:

```sh
KIT_CASES=attachments_restart_gone,crash_at_Terminal \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

The kit has no case-selection API, so the script extracts the kit crate the lockfile
pins, checks its checksum and filters only the loop over its cases; case bodies and
assertions are unchanged. It fetches OpenCode 2.5.1 by default, or Claude Code 2.1.358 with
`KIT_HOST=claude-code`. For OpenCode, `KIT_OPENCODE_VERSION` can select 2.3.2, 2.4.1,
2.4.2, 2.4.3, 2.4.4, 2.4.5, 2.4.6, 2.5.0, 2.6.0, 2.6.1, 2.6.2, 2.6.3, 2.6.4, 2.6.5, 2.6.6 or 2.6.7 instead.
The full Linux kit stages 2.5.1 for the 2.6.x request-byte comparisons, and
2.5.0 for the 2.5.1 ones. For older
versions, it stages 2.4.6 for 2.5.0 or 2.4.5, and 2.4.5 for 2.4.4 or 2.4.6. Set
`THALAMUS_OPENCODE2_COMPARE_BIN` to reuse an already staged executable.
The daemon source defaults to a checkout of subconscious beside
this one (override with `KIT_SUBCONSCIOUS_SOURCE`). `KIT_KEEP_LOGS=1` keeps the cases'
logs and each Claude Code session's launch prompt and session files under the evidence folder.

### Private selected-turn trial (OpenCode 2.6.7)

On networked Linux, place the pinned daemon's source archive and commit proof
at `kit-inputs/sub.tar.gz` and `kit-inputs/sub.commit`, then run:

```sh
cargo fmt --all -- --check
cargo check --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --tests
LINUX_FILTERED_EVIDENCE="$PWD/target/selected-turn-evidence" \
  bash probes/harness-llm-runner-conformance/selected-turn-kit.sh
```

The trial runs only the 21 `selected_turn_` cases from the kit pinned in
`Cargo.lock`. The launcher adds the writer opt-in to a disposable copy of the
module and removes the copy at exit. The adapter only lists the capability if
the private OpenCode 2.6.7 build actually declares it in `role.describe`. Do
not enable this writer in an installed runner: the previous public version
must be able to read a queued retry without sending it first.

The fixture adopts real sessions, uses `session.refresh` to change the durable
choice, and refuses an expired routing decision to establish a genuine old
`not_delivered` receipt. The two legacy variants alter only the stopped private
store, then reopen the same attested route before the first case request. A
real queue send in a separate adopted session supplies the ledger record
shape for the synthetic legacy refusal. Test-only SQL
triggers remember committed send, run, ledger and history writes even if a
later transaction removes the row. The cases still make real runner calls,
and the model requests and held responses come from the loopback server.

Read `kit-report.txt` and the individual `FILTERED_KIT_CASE_RESULT` lines for
passes, failures, skips and inapplicable cases. The kit's full-suite verdict
can say no process was killed: this selection contains no crash case and does
not establish whole-suite conformance.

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

This probe uses conformance kit 0.19.121, pinned in `Cargo.toml`. Run the kit against
the specific host being reported before quoting a result.

The probe leaves `ZeroDrainStop` undeclared on all three hosts. A zero-budget
`supervisor.restart` gives the module no time to record that in-flight steps were cut
before it is killed. A daemon shutdown uses its own fixed route-drain budget.
The ordinary planned-stop case, `restart_resumes_drained_call`, still applies.

The workspace's own checks:

```sh
cargo test --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml
cargo clippy --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-llm-runner-conformance/Cargo.toml -- --check
```
