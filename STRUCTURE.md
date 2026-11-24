# Structure

A map of the repository, where new code belongs, and the checks a change must pass.
[The architecture](ARCHITECTURE.md) explains how the parts work together.

## Top level

| Path | What it holds |
|---|---|
| `crates/` | The Rust workspace (below). |
| `opencode2-plugin/thalamus/` | The plugin the module loads into its shared OpenCode 2 server. TypeScript that OpenCode 2 runs as it is, with no build step; `npm run typecheck` checks it against OpenCode 2.3.0's published plugin types (`@opencode/plugin`, pinned in its lockfile). `vendor/compaction-view/` is the compaction view library built to WebAssembly, which stays JavaScript. |
| `pi-extension/thalamus/` | The extension Pi heads load. TypeScript that Pi loads as it is, with no build step; `npm run typecheck` checks it against Pi 1.6.0's own declarations. `head/` is the head path: attach, step rendering, tools, markers, live events. `shim/` holds the live-event batcher and the deadline helper. The extension has a lockfile because its tests import Pi itself. |
| `claude-code-plugin/thalamus/` | The plugin each Claude Code session loads: hooks that strip the text Claude Code adds to each request. |
| `probes/` | Repository guards, operator checks and opt-in measurement rigs (below). |
| `scripts/` | `gate.sh` (the landing gate) and `check-cortexkit-layout.sh`. |
| `tests/support/` | Test helpers shared across crates. |
| `docs/` | Public contracts and operator guides, one topic per file. |
| `.github/workflows/ci.yml` | The CI job. |

## Crates

| Crate | What it holds |
|---|---|
| `thalamus-harness-module` | The `ck-thalamus-harness` binary: the `thalamus-harness` module and its offline commands. |
| `thalamus-harness` | Host-independent parts: the adapter contract, the delivery ledger and the runner's base chain (`ledger/`), process identity, session-event v1 types and vectors, and the agent-data store. |
| `thalamus-harness-opencode` | Launches private OpenCode 2 servers and checks their versions (`host`), and the client for the OpenCode 2 server's API (`v2`, over the loopback client in `http`). |
| `thalamus-harness-pi` | Pi launch and stop ladder, the RPC client, and read-only readers of Pi's session journal (`content`, `history`). |
| `thalamus-harness-claude` | Standalone Claude Code adapter: headless launch, stream-json protocol, session-file reader. No module depends on it. |
| `thalamus-high-water` | `store.high-water`: detects an older store put back in place and keeps never-reused numbers unused; also the shared `restore-install` command. |
| `thalamus-host-supervisor` | The supervisor the module re-executes itself as to launch and own a host process, and the executable pin that keeps host launches working after a deploy replaces the binary. |
| `thalamus-harness-codex` | Codex app-server protocol and host transport. No module depends on it. |
| `thalamus-harness-omp` | Oh My Pi launch and RPC transport. No module depends on it. |
| `thalamus-test-procinfo` | Test helper that reads process owners on macOS. Nothing in the workspace depends on it now. |

Inside `crates/thalamus-harness-module/src/`:

| Path | What it holds |
|---|---|
| `main.rs`, `cli.rs`, `config.rs` | Command line, offline commands and the module's configuration, its `pi` section included. |
| `wire.rs`, `health.rs`, `logging.rs` | Daemon handshake and manifest, frame loop, health and logs. |
| `runner.rs`, `runner/` | The llm-runner role: admission, sends, runs, reads, subscriptions, plan changes, retention, forks (`runner/fork*`), session exports (`runner/export.rs`) and stop everything (`runner/stop_all.rs`); `runner/store/` holds its records and the message index. |
| `neutral/`, `runner/compaction.rs`, `compaction/` | The compaction contract: per-host entry mapping, Setup, notices, rides, views, render plans. |
| `opencode2.rs`, `opencode2/` | The OpenCode 2 host: the shared server, the driver that ingests its messages, and the endpoint its plugin calls. |
| `holder.rs`, `holder/` | Holders: the process that keeps a host (the OpenCode 2 server, each hosted Pi head) across module restarts, its control protocol, its host-call listener and plugin listener, and the module's attachment to it (`holder/attached.rs`). |
| `pi_head.rs`, `pi_head/`, `pi_hosted.rs`, `pi_hosted/` | Pi's host and attach endpoint, journal intake (`pi_head/open/intake.rs`), and core's plan at listed-head attach. `pi_hosted/on_demand.rs` supervises Pi processes started by a send; `pi_hosted/sessions.rs` chooses their journal paths and prepares the shared agent folder; `pi_hosted/billing.rs` maintains their folder declarations. |
| `head_tools.rs`, `native_tools.rs`, `native_tools/` | Plan tool catalogs and on-demand calls through tool providers, with the late-results feed and handed-back call notices. Tool-route pushes are drained and dropped. |
| `routing.rs`, `routing/` | The routing relay for account choices. |
| `session_events.rs`, `session_events/` | Session-event publication and `events_get`. |
| `agent_streams.rs`, `agent_streams/` | Per-agent chat history streams to Engram's session-door: the frame format, the OpenCode 2 record and Pi/Claude Code file producers, the durable cursor, pacing, and the `agent_streams.restore` operation. |
| `high_water.rs`, `removals.rs`, `restore_install.rs`, `engram_catalog.rs` | Restore detection, the removals journal, `restore-install` and the backup catalog. |
| `moved_view.rs`, `moved_rows.rs`, `session_rows.rs`, `move_sessions.rs` | Offline commands that help move a session onto the runner; `install-moved-rows` places a moved session's rows file, which the OpenCode 2 driver takes in instead of listing the session (`opencode2/driver/moved.rs`); `move-sessions` copies sessions another runner hosted into this module's store. |
| `claude_code.rs`, `claude_code/` | The Claude Code host: one process per session, the session-file reader, the loopback gateway, the MCP tool server, tool names, and the roots file Astrocyte reads. |
| `vault_relay.rs`, `vault_relay/` | The vault relay for auth plugins inside a host. |
| `bridge/` | The window transport hosts report their stored messages over (`shim_v4.rs`: the routes the Pi extension calls, and the batch types every host's intake hands the runner), and `shim.rs`, which only declares the `harness_shim` migration chain: no code uses its table any more, but a store made by an earlier build records the chain, and a build that didn't declare it would refuse that store as newer than itself. |
| `runner/stand_in.rs` | The in-memory OpenCode 2 host the shared runner's unit tests run on. |

`test-vectors/` holds pinned sample sets and the store schema baseline; `tests/`
holds the integration tests, including `real_daemon_e2e.rs` against a real daemon.

## Where to add code

- **A runner op or capability group**: the op in `runner/`, its name in the host's list
  in `runner.rs` (`OPS_OPENCODE2`, `GROUPS_OPENCODE2`, `OPS_PI`, `GROUPS_PI`,
  `OPS_CLAUDE_CODE`, `GROUPS_CLAUDE_CODE`) only once
  the host serves it end to end, and [docs/harness-llm-runner.md](docs/harness-llm-runner.md).
  The `role.describe` tests pin each list.
- **Host behaviour**: the host's module (`opencode2*`, `pi_head*`, `claude_code*`) behind
  `runner::host::Host`, with the matching change in its plugin or extension. Keep the
  runner host-neutral.
- **Compaction**: contract rules in `neutral/`, their wiring in `runner/compaction.rs`,
  and the host's entry mapping in `neutral/<host>.rs`.
- **Stored state**: a new migration, never an edit to a shipped one, preferably in a
  namespace of its own; add it to `cli::chain_versions` and read
  [data model](docs/data-model.md). The schema baseline test refuses an edited migration.
- **Code that needs no daemon or host**: `thalamus-harness`. Launch and protocol code
  for a host: that host's crate.
- **A public contract change**: its document in `docs/` and its pinned test together,
  for example `tests/llm_runner_vectors.rs`.
- **Internal design notes**: `.cortexkit/internal-docs/`, which git ignores. Public
  docs never link there.

## Gates

### The landing gate

From the development machine (the launcher compiles nothing locally):

```sh
scripts/gate-parallel.sh <full commit sha> [path to a subconscious checkout]
```

The sibling defaults to `~/Work/Projects/CortexKit/subconscious`. Five Linux jobs
reuse detached worktrees at
`${GATE_PART_ROOT:-$HOME/Work/Projects/CortexKit-scratch}/thalamus-gatepart-<part>`.
Keep these folder names stable: the server retains each folder's build output
between commits. The launcher preflights **every** destination and the sibling root
before changing any checkout; it refuses foreign, attached, dirty or symlinked
destinations and untracked files that the checkout would overwrite.

| Part | Checks | vCPUs | Memory (GiB) | Network |
| --- | --- | ---: | ---: | --- |
| `lint` | Formatting, probe lockfiles, both Clippy modes, Windows | 8 | 9 | no |
| `tests` | Workspace unit/integration tests and all three repository scans | 8 | 9 | no |
| `start-gap` | Keeper start-acknowledgement gap, with its test-only feature | 4 | 6 | no |
| `daemon` | Complete real-daemon suite against the pinned sibling | 8 | 9 | yes |
| `plugins` | npm installs, typechecks, all CI Node and Python unit suites | 2 | 3 | yes |

Only `daemon` sends the sibling. The repository scan that lists tests through Cargo
stays with the workspace tests so it reuses their executables. With the five folders
warm the gate takes about 7 minutes; from new folders or on busy servers about 20. The
serial gate takes about 25.

The launcher submits every part in parallel, waits for all jobs even after a
failure, and reports each result, elapsed time and log path. Logs are retained in
the lint worktree's `.cortexkit/gate-logs/`. Success requires exit zero **and**
exactly one `GATE_PART_OK <part> <full sha>` in each job's own log. Missing,
duplicate, malformed, foreign-part or foreign-commit markers, submission failures
and nonzero exits all name the failed part and prevent the whole-gate marker.
`LINUX_GATE_OK <sha>` is the launcher's last line only after every part passed.

The original serial invocation is still available on the Linux build server:

```sh
scripts/gate.sh <full commit sha> <path to a subconscious checkout>
```

Run it on a 16-core Linux machine from a clean checkout of exactly that commit. The
subconscious checkout must hold the daemon commit pinned in `Cargo.toml`'s
`[workspace.metadata.subc-test-daemon]`. In order, it runs:

1. `cargo fmt --all -- --check`;
2. `cargo tree --locked --depth 0` for every `probes/*/Cargo.lock`;
3. `cargo clippy --locked --workspace --all-targets -- -D warnings`;
   also `cargo clippy --locked -p thalamus-harness-module --tests --features restart-survival-real -- -D warnings`;
4. `cargo check --locked --all-targets --target x86_64-pc-windows-gnu -p thalamus-high-water`;
5. `cargo test --locked --workspace --lib --bins --tests`, then one holder case whose
   module image is built with a test-only hold point in the keeper (it holds the keeper
   between letting its host run and acknowledging the start, so the test can end it there):
   `cargo test --locked -p thalamus-harness-module --features keeper-test-seams --test host_supervisor -- holders::a_keeper_lost_before_its_start_acknowledgement_leaves_no_host_running`;
6. `cargo nextest run --locked -p <crate> -E 'kind(test)' --run-ignored=all` for each
   crate with `tests/real_daemon_e2e.rs`, with `THALAMUS_SUBCONSCIOUS_ROOT` set to the
   pinned daemon tree;
7. `npm ci` and `npm run typecheck` in `pi-extension/thalamus` and
   `opencode2-plugin/thalamus`, then every `node --test` line in `ci.yml`;
8. `python3 probes/ckdev_test_names.py`, `python3 probes/ignored_unit_tests.py`,
   `python3 probes/file_sizes.py` and `python3 probes/no_duplicate_subc.py`;
9. every `python3 -m unittest` line in `ci.yml` except the pin-reachability one.

Its last line, `LINUX_GATE_OK <sha>`, is printed only when every step passed.
An optional third argument selects one of the five parts instead; it checks the
same commit/cleanliness preconditions and prints only its part's pass marker.
Without that argument, the command order and serial output are unchanged.
`probes/pin_reachability.py` fetches from GitHub, so the gate leaves it out; run it
where the network is reachable.

### The conformance kit

A build is placed only after `probes/harness-llm-runner-conformance/kit-shards.sh <full commit sha>`
printed `KIT_SHARDS_OK <sha>` for its commit. It runs every case of the pinned
llm-runner conformance kit against a real OpenCode 2 under a real daemon, split over
parallel build-server jobs, and passes only when every case ran once, each failure is
listed in `known-adapter-gaps.txt` and the module never exited abnormally. Run it on
the development machine; it submits the jobs itself. Its six jobs take about half an hour.

### CI

`.github/workflows/ci.yml` runs on pushes to `master` and `train/**`, on pull requests,
on manual dispatch and when another workflow calls it. From the lint step on, each
check step runs even when an earlier one failed:

```sh
cargo fmt --all -- --check
python3 -m unittest discover -s probes -p test_linux_resource_watchdog.py -v
scripts/check-cortexkit-layout.sh
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --lib --bins --locked
cargo test --locked -p thalamus-harness-module --features keeper-test-seams --test host_supervisor -- \
  holders::a_keeper_lost_before_its_start_acknowledgement_leaves_no_host_running

npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
npm run --prefix pi-extension/thalamus typecheck
node --test pi-extension/thalamus/test/*.test.ts probes/pi-step-cost/*.test.mjs
npm ci --ignore-scripts --no-audit --no-fund --prefix opencode2-plugin/thalamus
npm run --prefix opencode2-plugin/thalamus typecheck
node --test opencode2-plugin/thalamus/test/*.test.ts
node --test claude-code-plugin/thalamus/test/*.test.mjs

THALAMUS_SUBCONSCIOUS_ROOT=<subconscious checkout> \
  cargo nextest run --workspace -E 'kind(test)' --run-ignored=all --locked

python3 probes/pin_reachability.py
python3 -m unittest probes/test_pin_reachability.py
python3 probes/no_external_path_deps.py
python3 probes/ignored_unit_tests.py
python3 probes/file_sizes.py
python3 probes/ckdev_test_names.py
python3 -m unittest probes/test_rollback_floor_check.py
python3 -m unittest probes/test_process_signal_refusals.py
python3 -m unittest discover -s probes/opencode -p 'test_*.py'
python3 -m unittest probes/test_scan_controls.py probes/test_ckdev_test_names.py probes/test_file_sizes.py
python3 -m unittest discover -s probes/harness-llm-runner-conformance -p 'test_kit_shards.py'
```

The Node suites use Node 24. The real-daemon tests build `ck-subc` in the subconscious
checkout with `cargo build --locked --bin ck-subc`; building it once first turns those
builds into cache hits. The daemon refuses to publish its connection file under a
directory another user can write to, so the data home and its parents must not be
group- or world-writable.

### Tests that need a real host

Tests marked `#[ignore]` that name `THALAMUS_OPENCODE2_BIN`, `PI_BIN` or
`THALAMUS_CLAUDE_CODE_BIN` drive a real OpenCode 2, Pi or Claude Code with a loopback
stand-in model. Each needs its pinned version:

- **OpenCode 2.3.2:** `probes/opencode-linux/fetch.sh <folder>` fetches the Linux build
  and checks its digests; set `THALAMUS_OPENCODE2_BIN=<folder>/opencode`.
- **Pi 1.6.0:** `npm ci` in `pi-extension/thalamus`, then
  `PI_BIN=$PWD/pi-extension/thalamus/node_modules/.bin/pi`.
- **Claude Code 2.1.331:** `probes/claude-code-linux/fetch.sh <folder>`; set
  `THALAMUS_CLAUDE_CODE_BIN=<folder>/claude`.

Run the ones covering a change to a host, its plugin or its extension, for example:

```sh
THALAMUS_OPENCODE2_BIN=<opencode> cargo test --locked -p thalamus-harness-module --lib \
  runner::tests_opencode2_real -- --ignored
```

The module's feature-gated tests need `--features test-support`.

The OpenCode 2 server and hosted Pi heads run under a holder, which is the module's own
image in its holder mode, and a test binary can't run as one. A unit test that launches a
held host builds `ck-thalamus-harness` into the same target folder once per test process;
to skip that build, build it first and name it in `THALAMUS_TEST_HOLDER_IMAGE`:

```sh
cargo build --locked -p thalamus-harness-module --bin ck-thalamus-harness
THALAMUS_TEST_HOLDER_IMAGE=$PWD/target/debug/ck-thalamus-harness cargo test ...
```

### What the probes guard

| Probe | Refuses |
|---|---|
| `scripts/check-cortexkit-layout.sh` | A tracked file under `.cortexkit/` other than `release-notes/`, `skills/`, `rules/` and `WORKER.md`. |
| `probes/pin_reachability.py` | A pinned git revision a fresh clone would not receive, a CI daemon checkout that disagrees with `[workspace.metadata.subc-test-daemon]`, or a test daemon older than a linked subc crate. |
| `probes/no_external_path_deps.py` | A Cargo path dependency outside this repository. |
| `probes/ignored_unit_tests.py` | An `#[ignore]`d unit test that is not in its register: neither `cargo test` nor the nextest slice would run it. |
| `probes/file_sizes.py` | A tracked hand-written Rust, TypeScript, MJS or Python source file at 5,000 lines or more, or a baselined oversized file that grows; tests, generated files and vendor code are exempt. |
| `probes/ckdev_test_names.py` | An integration test that launches a production-named binary instead of a `ckdev-` copy. |
| `probes/rollback_floor_check.py` | A build whose migration chains the rollback build could not follow (run at deploy; its tests run in CI). |

The repository scans are also run against planted violations
(`probes/test_scan_controls.py`), so a scan that stops refusing fails first.
The other folders in `probes/` are opt-in rigs with their own READMEs: the llm-runner
conformance kit, the session-events bus smoke test, the Pi step-cost gate, and
measurements of OpenCode, Pi, Claude Code and Codex.
