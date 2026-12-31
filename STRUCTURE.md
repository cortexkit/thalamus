# Structure

A map of the repository, where new code belongs, and the checks a change must pass.
[The architecture](ARCHITECTURE.md) explains how the parts work together.

## Top level

| Path | What it holds |
|---|---|
| `crates/` | The Rust workspace (below). |
| `opencode2-plugin/thalamus/` | The plugin the module loads into each OpenCode 2 server. TypeScript that OpenCode 2 runs as it is, with no build step; `npm run typecheck` checks it against the published plugin types (`@opencode/plugin`, pinned in its lockfile). `vendor/compaction-view/` contains the compaction view library built to WebAssembly and its JavaScript loader. |
| `pi-extension/thalamus/` | The extension Pi heads load. TypeScript that Pi loads as it is, with no build step; `npm run typecheck` checks it against Pi 1.12.0's own declarations. `head/` is the head path: attach, step rendering, tools, markers, live events. `shim/` holds the live-event batcher and the deadline helper. `package-lock.json` pins the dependencies for tests that use Pi itself. |
| `claude-code-plugin/thalamus/` | The plugin each Claude Code session loads: hooks that strip Claude Code's injected text, handle compaction markers, and apply the run's selected model and effort. |
| `probes/` | Repository guards, operator checks and opt-in measurement rigs (below). |
| `scripts/` | Serial and parallel landing checks (`gate.sh`, `gate-parallel.sh`, `gate_parallel.py`), `check-cortexkit-layout.sh`, placement and pinned-tree helpers (`stage-compatibility.sh`, `extract-pinned-tree.sh`), `test-only-markers.txt` (strings only test code leaves in the binary; staging, the landing gate and the release build refuse them), and `release/` (release build, Linux glibc floor check, Linux and Windows packaging, and release ZIP verification). CI checks the release assets and the glibc gate with `tests/release_assets.py` in this directory. |
| `tests/support/` | Test helpers shared across crates. |
| `docs/` | Public contracts and operator guides, one topic per file. |
| `.github/workflows/ci.yml` | The CI job. |
| `.github/workflows/release.yml` | The GitHub release workflow (builds, uses the shared `macos-module-app` action to package and check the signed and notarized `Agent Foundational Toolkit.app`, and publishes release assets; see [deploy and roll back](docs/deploy-and-rollback.md#github-releases)). |

## Crates

| Crate | What it holds |
|---|---|
| `thalamus-harness-module` | The `ck-thalamus-harness` binary: the `thalamus-harness` module and its [operator commands](docs/module-surface.md#1-command-line). |
| `thalamus-holder` | One holder process per OpenCode 2 server and hosted Pi head, with a control protocol, host-call and plugin listeners, and the module's attachment to it (`attached.rs`). The module binary re-executes itself to run the holder. |
| `thalamus-harness` | Host-independent parts: shared harness types, the delivery ledger and the runner's base chain (`ledger.rs`, `schema.sql`), process identity, session-event v1 types and vectors, and compatibility with stored agent-data records. |
| `thalamus-harness-runner` | The host-neutral part of the module: the llm-runner role, its store, compaction, the tool lane, routing, session events, agent streams and moves. It names no concrete host. |
| `thalamus-harness-support` | Shared module support: management types, principal normalization, absence handling, private-file helpers, SQLite integer conversions, module identity, module ID, common error and clock. |
| `thalamus-harness-opencode` | Prepares private OpenCode 2 servers for their holders and checks readiness (`host`); provides the OpenCode 2 API client (`v2`, over the loopback client in `http`). |
| `thalamus-harness-pi` | Prepares Pi launches for holders and provides the read-only session journal reader (`content`). The module owns the hosted Pi RPC client. |
| `thalamus-high-water` | `store.high-water`: detects an older store put back in place and keeps never-reused numbers unused; also the shared `restore` and `restore-install` commands. |
| `thalamus-host-supervisor` | The supervisor the module re-executes itself as to launch and own a host process, and the executable pin that keeps host launches working after a deploy replaces the binary. |

Inside `crates/thalamus-harness-runner/src/` (host-neutral code) and
`crates/thalamus-harness-module/src/` (hosts, wiring, and the host-specific side of a
shared area, under the same folder name):

| Path | What it holds |
|---|---|
| `main.rs`, `cli.rs`, `config.rs`, `settings.rs`, `settings/` | Command-line dispatch, deployment configuration, and the person's settings, which the daemon's config gate shows for approval before the module uses them. |
| `wire.rs`, `wire/`, `health.rs`, `logging.rs` | Daemon handshake and manifest, the control connection's reconnect across an in-place daemon upgrade (`wire/upgrade.rs`), the config gate's settings operations, stream-service wiring, frame loop, health and logs. |
| `runner.rs`, `runner/` | The llm-runner role: admission, sends, runs, reads, subscriptions, plan changes, retention, forks (`runner/fork*`), session exports (`runner/export.rs`) and stop everything (`runner/stop_all.rs`); `runner/store/` holds its records and the message index. |
| `runner_assembly.rs` | Constructs the runner and installs the host-backed readers and journal checks it needs even when the live host is unavailable. |
| `neutral/`, `runner/compaction.rs`, `compaction/` | The compaction contract: per-host entry mapping, Setup, notices, rides, views, render plans. |
| `opencode2.rs`, `opencode2/` | The OpenCode 2 host: the default server and an optional separate server for worker sessions, their message intake drivers, plugin endpoints, native content reader (`content.rs`), the run that converts an OpenCode 1 chat for an import (`converting.rs`), and fork adapter (`fork.rs`). |
| `holder_launch.rs`, `holder_launch/` | The module's holder launch wiring, supported host and plugin combinations, and launch digests. |
| `pi_program.rs`, `pi_program/` | The person's own Pi: from its `pi` to the npm package and the Node that runs it (`find.rs`), CortexKit's copy (`own_copy.rs`), the set-up on first need, and which files running Pis still use (`files.rs`). |
| `pi_head.rs`, `pi_head/`, `pi_hosted.rs`, `pi_hosted/` | Pi's host and attach endpoint, journal intake (`pi_head/open/intake.rs`), and core's plan at listed-head attach. Pi uses the shared holder on Unix and Windows; on Windows the keeper runs the npm CLI via `node.exe` in a Job Object. `pi_hosted/on_demand.rs` supervises Pi processes started by a send; `pi_hosted/sessions.rs` chooses their journal paths and prepares the shared agent folder; `pi_hosted/billing.rs` maintains their folder declarations. |
| `head_tools.rs`, `native_tools.rs`, `native_tools/` | Plan tool catalogs and on-demand calls through tool providers, with the late-results feed and handed-back call notices. Tool-route pushes are drained and dropped. Every provider's answer passes `native_tools/result_intake.rs`, which asks the plan's `post_tool` hooks and then cuts the result; `native_tools/saved_outputs.rs` keeps the whole text of a cut result in a file; `native_tools/unstored.rs` keeps late results whose hooks haven't seen them. |
| `routing.rs`, `routing/` | The routing relay for account choices, its observation outbox and its record of open admissions. |
| `session_events.rs`, `session_events/` | Session-event publication and `events_get`. |
| `agent_streams.rs`, `agent_streams/` | Per-agent chat history streams to Engram's session-door: the frame format, the OpenCode 2 record and Pi/Claude Code file producers, the durable cursor, pacing, and the `agent_streams.restore` operation. |
| `agent_data.rs`, `agent_data/`, `runner/agent_data.rs`, `wire/agent_data.rs` | The agent-data move participant (`agent-data/v1`, archives included), served to Entorhinal only. It freezes source writes, exports a runner snapshot with the native stream, and verifies and stages incoming cuts for OpenCode 2, hosted Pi and Claude Code. |
| `runner_snapshot.rs`, `runner_snapshot/` | Portable snapshots of runner rows: history indexes, numbering and display state, and staging those rows for receiver admission. Separate from native conversation history. |
| `high_water.rs`, `removals.rs`, `restore_install.rs`, `engram_catalog.rs` | Restore detection, the removals journal, `restore`, `restore-install` and the backup catalog. |
| `moved_view.rs`, `moved_rows.rs`, `session_rows.rs`, `move_sessions.rs` | Offline commands that help move a session onto the runner; `install-moved-rows` places a moved session's rows file, which the OpenCode 2 driver takes in instead of listing the session (`opencode2/driver/moved.rs`); `move-sessions` copies sessions another runner hosted into this module's store. |
| `claude_code.rs`, `claude_code/` | The Claude Code host: one process per session, including native Windows launches; the session-file reader (`content.rs`), fork adapter (`fork.rs`), loopback gateway, Model Context Protocol server for plan tools, and billing roots. |
| `antigravity/` | The Antigravity host: one agent process per session over the Agent Client Protocol, the loopback gateway that renders and forwards its model requests, plan tools over MCP, and the reader of its step journal, with the saved copy of steps the agent empties (`history/kept.rs`). |
| `vault_relay.rs`, `vault_relay/` | The vault relay for auth plugins inside a host. |
| `bridge/` | The window transport hosts report their stored messages over (`shim_v4.rs`: the routes the Pi extension calls and the batch types every host's intake hands the runner), and `shim.rs`: the edit types a view applies to stored messages and deletion of earlier step-protocol journal rows. The current runner adds no journal rows; the `thalamus` schema keeps the tables for retention and rollback, and `move-sessions` recognizes their old rows. |
| `runner/stand_in.rs` | The in-memory OpenCode 2 host the shared runner's unit tests run on. |

`test-vectors/` holds pinned sample sets and the store schema baseline; `tests/`
holds the integration tests, including `real_daemon_e2e.rs` against a real daemon.

## Where to add code

- **A runner op or capability group**: the op in `runner/`, its name in the host's list
  in `runner.rs` (`OPS_*` and `GROUPS_*` for `OPENCODE2`, `PI`, `CLAUDE_CODE` and
  `ANTIGRAVITY`) only once
  the host serves it end to end, and [docs/harness-llm-runner.md](docs/harness-llm-runner.md).
  The `role.describe` tests pin the exact OpenCode 2 and Pi lists and check selected
  Claude Code operations and capability groups.
- **Host behaviour**: the host's module (`opencode2*`, `pi_head*`, `claude_code*`, `antigravity/`) behind
  `runner::host::Host`, with the matching change in its plugin or extension. Keep the
  runner host-neutral. A host's `fork.rs` implements the shared fork contract; the
  runner keeps the fork records, admission and retention. `runner_assembly.rs` supplies
  the offline content adapters without requiring a live host. `runner_host_boundary.py`
  checks the runner crate's non-test modules for references to concrete host modules.
- **Compaction**: contract rules in `neutral/`, their wiring in `runner/compaction.rs`,
  and the host's entry mapping in `neutral/<host>.rs`.
- **Stored state**: add the next migration to the owning crate's chain; never edit a
  shipped migration. The schema baseline test compares the migrated schema with a fresh
  one. See the [data model](docs/data-model.md#adding-a-migration).
- **Host-independent harness ledger and types**: `thalamus-harness`. **Shared module
  support** (management, principal normalization, absence handling, private files,
  SQLite integer conversions, module identity, module ID, common error and clock):
  `thalamus-harness-support`. Shared OpenCode 2 and Pi launch/client helpers: their
  host-support crates; the Claude Code gateway remains in
  `thalamus-harness-module`.
- **A public contract change**: its document in `docs/` and its pinned test together,
  for example `tests/llm_runner_vectors.rs`.
- Public documentation must be understandable without access to internal notes.

## Gates

For the serial checks, run `scripts/gate.sh` as shown below. For conformance, use the
standalone instructions in the [probe README](probes/harness-llm-runner-conformance/README.md).

`scripts/gate.sh <full commit sha> <path to a subconscious checkout> [part]` runs the following
checks serially on a 16-core Linux machine (or one named part) from a clean checkout:
`cargo fmt`, `cargo tree --locked` on `probes/*/Cargo.lock`, Clippy (`--all-targets` and
`thalamus-harness-module` with `--features restart-survival-real`), Windows check on
`thalamus-high-water`, workspace tests, the `keeper-test-seams` `host_supervisor`
start-gap test, a release build of `ck-thalamus-harness` refused if it holds test-only code
(the staging check in `scripts/stage-compatibility.sh`), `cargo nextest` on `real_daemon_e2e` with `THALAMUS_SUBCONSCIOUS_ROOT`,
npm typechecks and `node --test` suites, repository probes (`ckdev_test_names.py`,
`ignored_unit_tests.py`, `file_sizes.py`, `path_lengths.py`, `no_duplicate_subc.py`,
`no_external_path_deps.py`, `runner_host_boundary.py`), the `.cortexkit/` layout check, and the Python unit
suites in `ci.yml` except the pin-reachability suite. The subconscious checkout must contain the
daemon commit pinned in `Cargo.toml`'s `[workspace.metadata.subc-test-daemon]`.
Pin reachability fetches from GitHub, so run `python3 probes/pin_reachability.py` on a
networked machine or leave it to CI. CI also runs the release-script ShellCheck step,
which is not in the landing gate.

### CI

`.github/workflows/ci.yml` runs on pushes to `main` and `train/**`, pull requests,
`workflow_dispatch` and `workflow_call`. Its step names are the list of checks; read them
there. Building `ck-subc` first in the pinned subconscious checkout makes the real-daemon
tests cache hits, and the data home and its parents must not be group- or world-writable.

### Tests that need a real host

Tests marked `#[ignore]` that name `THALAMUS_OPENCODE2_BIN`, `PI_BIN` or
`THALAMUS_CLAUDE_CODE_BIN` drive a real OpenCode 2, Pi or Claude Code with a loopback
stand-in model. Each needs its pinned version:

- **Personal apps on Windows x64:** in native Git Bash with Node 24 and nextest, run
  `bash probes/opencode-windows/run-personal.sh <scratch-directory>`. This stages and
  verifies OpenCode 2.6.7 and 2.7.0, installs the lockfile's Pi 1.12.0, and tests plugin
  placement, Setup with and without the plugin, and personal turns against their stores.
  A Windows host without registry access can take a second argument containing the two
  verified packages under `2.6.7/` and `2.7.0/`, and `pi-npm-cache.tar.gz` holding the
  npm cache's `_cacache` directory. Stage the packages with `probes/opencode-windows/fetch.sh`
  and fill the cache on a networked machine with `npm ci --os=win32 --cpu=x64 --ignore-scripts`
  against the Pi extension's package and lockfile.
- **OpenCode 2.5.1:** `probes/opencode-linux/fetch.sh <folder>` fetches the default
  Linux build and checks its digests; set `THALAMUS_OPENCODE2_BIN=<folder>/opencode`.
  Pass another version the script lists to validate or roll back to it.
  The two-version request tests also need
  `THALAMUS_OPENCODE2_COMPARE_BIN` pointing to the other version's executable.
  The tests of an OpenCode without a deployment file (`cargo nextest` filter
  `test(/opencode2.*::installed::real_/)`) need 2.6.7 and the four published sign-in
  packages, each installed on its own, outside the checkout:

  ```sh
  auth_dir=$(mktemp -d)
  for package in anthropic-auth@2.29.0 openai-auth@1.32.0 claustrum-auth@0.6.6 \
    antigravity-auth@3.2.14; do
    npm install --ignore-scripts --no-audit --no-fund --legacy-peer-deps \
      --prefix "$auth_dir/${package%@*}" "@cortexkit/opencode-$package"
  done
  export THALAMUS_TEST_OPENCODE_AUTH_PACKAGES="$auth_dir"
  ```

  The one with a person's own OpenCode also needs an older version as npm installs it:

  ```sh
  export THALAMUS_TEST_OPENCODE_NPM_PREFIX="$auth_dir/own"
  npm install -g --prefix "$THALAMUS_TEST_OPENCODE_NPM_PREFIX" @opencode/cli@2.6.6
  ```

- **Pi 1.12.0:** `npm ci` in `pi-extension/thalamus`, then
  `PI_BIN=$PWD/pi-extension/thalamus/node_modules/.bin/pi`. For the two-release
  tests, set `PI_ROLLBACK_BIN` to a separate Pi 1.11.0 executable.
  The all-sign-in test (`real_hosted_pi_loads_sealed_sign_in_plugins_and_relays_credentials`)
  also needs the four published sign-in packages, staged outside the checkout:

  ```sh
  auth_dir=$(mktemp -d)
  npm install --ignore-scripts --no-audit --no-fund --prefix "$auth_dir" \
    @earendil-works/pi-coding-agent@1.12.0 @cortexkit/pi-anthropic-auth@2.31.1 \
    @cortexkit/pi-openai-auth@1.34.1 @cortexkit/pi-claustrum-auth@0.7.1 \
    @cortexkit/pi-antigravity-auth@3.2.14
  export THALAMUS_TEST_PI_AUTH_PACKAGES="$auth_dir/node_modules/@cortexkit"
  ```

- **Opus effort on an API key and a subscription** (`cargo nextest` filter
  `test(/real_opencode2_applies_opus_effort/)`): use OpenCode 2.6.7. Set
  `THALAMUS_TEST_HOLDER_IMAGE` to the debug `ck-thalamus-harness` that starts
  the test server, built with `--features test-support`. Stage the OpenCode sign-in packages as above, with
  `@cortexkit/opencode-anthropic-auth@2.32.0` and `@cortexkit/opencode-claustrum-auth@0.7.2`.
  The vault and provider are local test doubles.

- **An existing Claude model's output limit changes** (`cargo nextest` filter
  `test(/applies_a_changed_claude_limit/)`): use OpenCode 2.6.7 and Pi 1.12.0 with
  `THALAMUS_TEST_HOLDER_IMAGE`. Stage the sign-in packages as above, but use
  `@cortexkit/opencode-anthropic-auth@2.32.0` and
  `@cortexkit/pi-anthropic-auth@2.32.0`. These two tests only need the Anthropic
  packages. With `THALAMUS_MODEL_FACTS_EVIDENCE_DIR` set, each test records both
  facts snapshots, the reported limits, the PID and observation times in a JSON
  file. A relative directory is resolved from the checkout root.

- **A person's own Pi** (`cargo nextest` filter `test(persons_pi::)`, Linux x86-64): npm's
  global install of Pi, and a set of its sign-in plugins as the signed version list names
  them. It also needs Node, `python3` and `THALAMUS_TEST_HOLDER_IMAGE`:

  ```sh
  own_pi=$(mktemp -d)
  npm install -g --prefix "$own_pi/npm" @earendil-works/pi-coding-agent@1.11.0
  node probes/pi-sign-ins/set.mjs 1 "$own_pi/set" anthropic-auth@2.29.0 \
    openai-auth@1.32.1 claustrum-auth@0.6.6 antigravity-auth@3.2.14
  export THALAMUS_TEST_PERSONS_PI="$own_pi/npm" THALAMUS_TEST_PI_SIGN_INS="$own_pi/set"
  ```

- **A ChatGPT turn that waits for a saved reset** (`cargo nextest` filter
  `test(/chatgpt_turn/)`, OpenCode 2 and Pi): the real ChatGPT sign-in plugin meets the
  account's usage limit in the middle of a turn. Use OpenCode 2.6.7. For Pi, stage the
  packages as above with `@cortexkit/pi-openai-auth@1.32.1`; the two Pi tests over a
  WebSocket fail with 1.32.0 and older. For OpenCode 2, stage its package too:

  ```sh
  oc_auth_dir=$(mktemp -d)
  npm install --ignore-scripts --no-audit --no-fund --prefix "$oc_auth_dir/openai-auth" \
    @cortexkit/opencode-openai-auth@1.32.1
  export THALAMUS_TEST_OPENCODE_AUTH_PACKAGES="$oc_auth_dir"
  ```

  With `THALAMUS_SAVED_RESET_EVIDENCE_DIR` naming a folder, relative to the repository
  root, each test writes there the plugin's log, the account questions and answers, and
  the requests that ChatGPT's stand-in received.

- **A ChatGPT turn whose model or speed is changed on the way** (`cargo nextest` filter
  `test(/chatgpt_(asks|priority)/)`, OpenCode 2 and Pi): stage the packages as above, but
  `@cortexkit/opencode-openai-auth@1.36.0` and `@cortexkit/pi-openai-auth@1.36.0`. Older
  versions don't ask for an account again after the change.

- **Claude Code 2.1.358:** `probes/claude-code-linux/fetch.sh <folder>`; set
  `THALAMUS_CLAUDE_CODE_BIN=<folder>/claude`. To run the two-binary resume tests,
  also run `probes/claude-code-linux/fetch.sh <rollback-folder> 2.1.357` and set
  `THALAMUS_CC_MID_TURN_RESUME_BIN=<rollback-folder>/claude`. Tests that start on an
  earlier release resume on the release before it.
  For Windows x64, run `probes/claude-code-windows/fetch.sh download <bundle>`
  on a networked machine, then `probes/claude-code-windows/fetch.sh stage <bundle> <folder>`
  in Git Bash on Windows and set `THALAMUS_CLAUDE_CODE_BIN` to the absolute path of
  `<folder>/claude.exe`. Pass `2.1.357` to both steps for rollback. Both steps verify
  the archive's checksum; do not commit it.

- **AI Model Routing v0.1.1 with Claude Code** (Linux x64): stage `ck-striatum`
  with `bash probes/routing-linux/fetch.sh <routing-folder>` and set
  `THALAMUS_ROUTING_BIN=<routing-folder>/ck-striatum`. Stage Claude Code as
  above and name the pinned daemon checkout in `THALAMUS_SUBCONSCIOUS_ROOT`
  (`THALAMUS_SUBCONSCIOUS_BIN` can name its prebuilt `ck-subc`). Run only the
  routing cases:

  ```sh
  cargo nextest run --locked -p thalamus-harness-module --features test-support,real-routing \
    --test restart_survival_real --run-ignored only --no-fail-fast -E 'test(real_routing::)'
  ```

  The vault contains only synthetic keys, the budget and catalog replies are
  scripted, and Claude Code sends to a loopback model. The cases print the
  routing requests and answers and the fixture calls; no installed account or
  daemon is used. Setting up these cases does not require OpenCode 2 or Pi.

- **Spending Tracker approval trial** (Linux x64): stage the same Routing,
  Claude Code, and daemon as above. Verify the Tracker bundle against its supplied
  SHA-256 list. Set `THALAMUS_TRACKER_BIN` to `ck-astrocyte` from 0.1.3, with
  `release-manifest.json`, `astrocyte.jsonc`, `approval-inspect.sql`, and
  `reservations.sql` beside it. The private `ckdev-approval` bundle still works
  with its original `approval-manifest.json` in place of `release-manifest.json`.
  Do not commit either bundle.
  Build `harness-native-fixture` with `--features test-support,real-routing` and
  set `THALAMUS_APPROVALS_BIN` to that binary. This controlled Approvals fixture waits
  for the test to answer its card, unlike the stand-in that answers yes on the first read.

  ```sh
  cargo nextest run --locked -p thalamus-harness-module --features test-support,real-routing \
    --test restart_survival_real --run-ignored only --no-fail-fast --no-capture \
    -E 'test(=real_approval::one_verified_yes_covers_two_priced_steps_of_the_turn)'
  ```

  The run-approval cases reserve $0.84 in an unrelated job, leaving $0.16 for
  Routing's placement. The placement admits the loopback warm-up; its usage prices
  the next step. A separate case starts with a full $1 hold and the original catalog
  facts to observe the placement card and subsequent cards. The tests count sends
  before and after pauses and read the Tracker's rows without writing its database.

  For the public Routing 0.1.5 outage and open-card trials, use the staged,
  checksummed 0.1.5 `ck-striatum` and the public Tracker bundle:

  ```sh
  cargo nextest run --locked -p thalamus-harness-module --features test-support,real-routing \
    --test restart_survival_real --run-ignored only --no-fail-fast --no-capture --test-threads 1 \
    -E '(test(real_outage::) and not test(real_outage::day_change::)) or test(real_approval::restarting_routing_)'
  ```

  The loopback relay observes the account-route capability words without saving
  account credentials or opaque retry choices. The lost-grant case also holds
  the Tracker's first placement answer off Routing's connection until Routing
  has stopped; the Tracker itself and its database are not modified by the relay.

  For the public Tracker's midnight rollover, use the approval trial command above with
  `--test-threads 1` and `-E 'test(real_outage::day_change::)'`, using the supplied Routing
  0.1.2 build without the continuation-billing capability. Set `THALAMUS_TRACKER_FAKETIME`
  to the path to `libfaketime.so.1` to move only the Tracker's wall clock for both cases,
  or select the locked case alone 50–120 seconds before a full UTC hour.

- **Antigravity 1.6.1:** `probes/antigravity-linux/fetch.sh <folder>` or
  `probes/antigravity-windows/fetch.sh <folder>`, then unpack the archive in that folder.
  Set `THALAMUS_ANTIGRAVITY_BIN` to the unpacked program and `THALAMUS_TEST_HOLDER_IMAGE`
  as described below. The tests need `python3`, on Windows `python`.

Run the ones covering a change to a host, its plugin or its extension. For example,
set `OPENCODE_BIN` to the staged OpenCode 2.5.1 executable and run:

```sh
THALAMUS_OPENCODE2_BIN="$OPENCODE_BIN" cargo test --locked -p thalamus-harness-module \
  --features test-support --lib real_opencode2_session_runs_a_turn_and_stores_it -- --ignored
```

Tests that inject holder failures also require `THALAMUS_TEST_HOLDER_IMAGE` to name a debug
`ck-thalamus-harness` built with `--features test-support`.

The two `real_sealed_carry_` cases use OpenCode 2, the module image and either Claude Code
or Antigravity. With the pinned executables and the module image named as above, run:

```sh
cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(real_sealed_carry_)'
```

Each case uses separate data roots and a loopback model. It switches harnesses on the first
root, then uses the `agent_data` transfer service to export the session and its sealed history.
The second root must refuse the import without the storage key before accepting the same cut
with the key in place.

The production module wires the archive on every start. The runner's `closed/seal.rs` owns
the background queue, and `agent_data/parts/` carries sealed parts between computers.

### What the probes guard

| Probe | Refuses |
|---|---|
| `scripts/check-cortexkit-layout.sh` | A tracked file under `.cortexkit/` other than `release-notes/`, `rules/`, `WORKER.md` and top-level project settings files (`.cortexkit/<module>.jsonc`); a failed ignore-rule control or `git ls-files`. |
| `probes/pin_reachability.py` | A pinned git revision a fresh clone would not receive, a CI daemon checkout that disagrees with `[workspace.metadata.subc-test-daemon]`, or a test daemon older than a linked subc crate. |
| `probes/no_external_path_deps.py` | A Cargo path dependency outside this repository. |
| `probes/ignored_unit_tests.py` | An `#[ignore]`d unit test that is not in its register, or a registered one that is gone, in the build with the module's test feature or without it: neither `cargo test` nor the nextest slice would run it. |
| `probes/file_sizes.py` | A tracked Rust, TypeScript, MJS or Python source file at 5,000 lines or more, or a baselined oversized file that grows. Exemptions use specific test names and test, fixture, vendor or generated paths, or a recognized generated-file header. |
| `probes/path_lengths.py` | A tracked path over 160 UTF-16 code units, reserving room for Windows checkouts. |
| `probes/ckdev_test_names.py` | An integration test that launches a production-named binary instead of a `ckdev-` copy. |
| `probes/rollback_floor_check.py` | A build whose migration chains the rollback build could not follow (run at deploy; its tests run in CI). |

The repository scans are also run against planted violations
(`probes/test_scan_controls.py`), so a scan that stops refusing fails first.
The other folders in `probes/` include opt-in rigs with their own READMEs: the
llm-runner conformance kit, the Pi step-cost helper, and host measurements.
`probes/codex/` measures the external Codex CLI directly; it
does not use a Thalamus host adapter.
