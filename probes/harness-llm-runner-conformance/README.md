# Harness llm-runner private-daemon conformance

`real_runner_conformance` (`tests/live.rs`) runs the
`cortexkit-role-llm-runner-conformance = 0.17.41` kit against the real
`ck-thalamus-harness`, running as the `thalamus-harness` module and hosting its sessions
on a stock OpenCode **2.2.3** server. It is an opt-in, Linux-only test (`#[ignore]`d,
and compiled only on Linux), not a CI job. `real_runner_preflight_spawn` only checks
that the module and its private daemon start.

This is a separate workspace with its own lockfile, so the kit and its fixtures never
enter the production dependency graph. It pins the same runner contract as the
production workspace (`cortexkit-role-llm-runner = 0.8.33`) and consumes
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

The module's configuration names the OpenCode 2.2.3 binary (`THALAMUS_OPENCODE2_BIN`,
whose `--version` must be exactly `opencode v2.2.3`) and the repository's
`opencode2-plugin/thalamus`. The server's providers point at a loopback model in the
test process that answers the kit's scripts over both the OpenAI-compatible and the
Anthropic Messages protocols, so no provider account or network is used. Routes are
opened on the `thalamus-harness` management surface, bound to harness `opencode2`, and
the daemon stamps their principal and scope. Where a case needs what a person or
OpenCode itself would do to a session (type a turn, undo history, list the command
menu), the adapter calls the shared server directly, with the address and password
from the module's owner-only `opencode2-attach.json` (`tests/support/native.rs`).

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

## Capabilities and crash cuts

The kit's capabilities are derived from `GROUPS_OPENCODE2`, the groups the module's
OpenCode 2 `role.describe` declares, so the rig never declares a group the runner does
not serve. The rig adds the fixture capabilities it implements (`HoldToolCalls`,
`RenderedModelInput`) and the run-limit groups, which each case also checks in the
live `role.describe` before it sends a limit.

The runner's crash points are compiled only with the `runner-crash-hooks` feature
(`crates/thalamus-harness-module/src/runner/crash_hook.rs`); a shipped build has none.
The rig declares the points that have hooks: `Admitted`, `SendRecorded`,
`ToolResultRecorded`, `Terminal`, `RetentionTombstoned` and `UserCommandForwarded`. At
each, the runner stops itself and the rig kills the process, then restarts a daemon and
module on the same root and store.

## Run on Linux

From the Thalamus checkout, on a 16-vCPU Linux job with network access:

```sh
set -euo pipefail
export CARGO_TARGET_DIR="$PWD/target/linux-kit"
probes/opencode-linux/fetch.sh "$CARGO_TARGET_DIR/opencode-linux-2.2.3"
probes/harness-llm-runner-conformance/linux-kit.sh \
  <subconscious repository> \
  "$CARGO_TARGET_DIR/opencode-linux-2.2.3/opencode"
```

`probes/opencode-linux/fetch.sh` downloads OpenCode 2.2.3's Linux x64 package and
checks the archive's and the binary's SHA-256 before staging it. `linux-kit.sh` takes
the subconscious repository, the OpenCode binary and, optionally, the daemon commit it
expects. It extracts the pinned daemon commit into job storage without touching the
repository, builds `ck-subc` and `ck-bus`, runs the whole kit, prints its PASS, FAIL,
SKIP and N/A counts, and then runs the module's real OpenCode 2 tests
(`runner::tests_opencode2_real`) serially. Any failed case, missing report or failed
Cargo command makes it exit nonzero. Reports and logs go under
`.cortexkit/internal-docs/investigations/linux-kit-<timestamp>-<pid>/`, or
`LINUX_KIT_EVIDENCE`; copy them out before an ephemeral job is removed.

To run a named subset of cases, use `filtered-kit.sh`:

```sh
KIT_CASES=attachments_restart_gone,crash_at_Terminal \
  probes/harness-llm-runner-conformance/filtered-kit.sh
```

The kit has no case-selection API, so the script extracts the kit crate the lockfile
pins, checks its checksum and filters only the loop over its cases; case bodies and
assertions are unchanged. It fetches OpenCode 2.2.3 itself; set
`KIT_SUBCONSCIOUS_SOURCE` to the subconscious repository it extracts the daemon from.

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
86. It never signals discovered server PIDs or process groups. Its own tests need no
OpenCode or daemon:
`python3 -m unittest discover -s probes -p test_linux_resource_watchdog.py -v`.

## Status

No full-suite result against OpenCode 2.2.3 and kit 0.17.41 is recorded here; run the
kit before quoting a verdict.

The workspace's own checks:

```sh
cargo test --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml
cargo clippy --locked --manifest-path probes/harness-llm-runner-conformance/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/harness-llm-runner-conformance/Cargo.toml -- --check
```
