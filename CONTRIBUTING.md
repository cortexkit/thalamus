# Contributing

## Discuss the issue before writing a pull request

Every pull request needs a preceding issue and an explicit maintainer go-ahead.
This applies to both project maintainers and outside contributors.

1. Open an issue describing the problem and proposed scope. Use `bug` for a
   defect or `design discussion` for a feature or design change. A maintainer
   can apply the label if you cannot.
2. Discuss the approach and wait for explicit approval before implementing the
   contribution. An open issue alone is not approval.
3. Open a pull request within the approved scope. Link both the issue and the
   approval comment, and describe the verification you performed.

If the scope changes materially, return to the issue for approval. A pull
request without an approved issue will be redirected to this process before
its implementation is reviewed.

For bug reports, include a minimal reproduction and observed behavior. Do not
upload credentials or private conversation captures: a capture folder holds
whole conversations (see [captures and diagnostics](docs/captures-and-diagnostics.md)).

## The gate

CI runs [`.github/workflows/ci.yml`](.github/workflows/ci.yml) on pushes to
`master` and `train/**`, on pull requests, nightly and on manual dispatch. Every
check step runs even when an earlier one failed, so one red run reports each
failure. Run the same checks locally before asking for review:

```sh
cargo fmt --all -- --check
scripts/check-cortexkit-layout.sh
cargo clippy --workspace --all-targets --locked -- -D warnings
cargo test --workspace --lib --bins --locked

node pi-extension/thalamus/check.mjs
node --test pi-extension/thalamus/test/unit.test.mjs pi-extension/thalamus/test/mc-ui.test.mjs \
  pi-extension/mc-ui/grammar.test.mjs
node opencode-plugin/thalamus/check.mjs
node --test opencode-plugin/thalamus/test/unit.test.mjs \
  opencode-plugin/thalamus/test/native-tools.test.mjs \
  opencode-plugin/thalamus/test/transport.test.mjs \
  opencode-plugin/thalamus/test/bridge-v2.test.mjs \
  opencode-plugin/thalamus/test/native-tools-v2.test.mjs \
  opencode-plugin/thalamus/test/mc-ui.test.mjs \
  opencode-plugin/thalamus/mc-ui/grammar.test.mjs \
  opencode-plugin/thalamus/test/shim.test.mjs \
  opencode-plugin/thalamus/test/tool-gate.test.mjs \
  opencode-plugin/thalamus/test/tags.test.mjs \
  opencode-plugin/thalamus/test/cost.test.mjs

THALAMUS_SUBCONSCIOUS_ROOT=<subconscious checkout> \
  cargo nextest run --workspace -E 'kind(test)' --run-ignored=all --locked

python3 probes/pin_reachability.py
python3 -m unittest probes/test_pin_reachability.py
python3 probes/no_external_path_deps.py
python3 probes/latch_audit.py
python3 probes/ignored_unit_tests.py
python3 probes/ckdev_test_names.py
python3 -m unittest discover -s probes -p 'test_cache*.py'
python3 -m unittest probes/test_rollback_floor_check.py
python3 -m unittest probes/test_hardened_signing_check.py
python3 -m unittest -v e2e/test_native_compaction_calibration.py
```

The bridge tests use Node 22. The nextest step is the pinned-daemon integration
slice. `<subconscious checkout>` must be a clean checkout of
`cortexkit/subconscious` at the revision in `Cargo.toml`'s
`[workspace.metadata.subc-test-daemon]` table; each real-daemon test builds
`ck-subc` there with `cargo build --locked --bin ck-subc`. Building it once
before the run turns those in-test builds into cache hits.

What the probes guard:

| Probe | Refuses |
|---|---|
| `scripts/check-cortexkit-layout.sh` | A tracked file under `.cortexkit/` other than `release-notes/`, `skills/`, `rules/` and `WORKER.md`. |
| `probes/pin_reachability.py` | A pinned git revision a fresh clone would not receive, a CI subconscious checkout that disagrees with `[workspace.metadata.subc-test-daemon]`, or a test daemon that lacks a linked subc crate or is older than it. |
| `probes/no_external_path_deps.py` | A Cargo path dependency that resolves outside this repository. |
| `probes/latch_audit.py` | A write-once slot in shipped code that it cannot classify as a verdict, a diagnostic or a publication. |
| `probes/ignored_unit_tests.py` | An `#[ignore]`d unit test that is not on its list: such a test runs in neither `cargo test` nor the nextest slice. |
| `probes/ckdev_test_names.py` | An integration test that launches a production-named binary instead of a `ckdev-` copy. |

The layout check, `no_external_path_deps.py`, `latch_audit.py` and
`ckdev_test_names.py` first prove they refuse a planted violation. Those four,
`pin_reachability.py` and `ignored_unit_tests.py` exit 2, not 0, when they cannot
run their check.

### Mutation catalogue

[`mutations.d/`](mutations.d/) lists planted breaks, each marked
`NON-VACUITY BREAK`, together with the exact tests that must fail for each one.
Each crate with rows has a fragment named without the `thalamus-` prefix.
Plugins, the Pi extension, probes, tests and documentation have their own
fragments. Assign a row by the source file its break edits, not its test package,
and preserve order within a fragment. Shared `prebuild` settings, if needed,
belong only in `00-settings.toml`; none are currently needed. The runner discovers
the directory from the repository root without flags. Do not create the legacy
root catalogue alongside the directory: the tool refuses that ambiguous layout.
The runner is `ckdev-mutate` from the `cortexkit-mutate` crate in
cortexkit/commons, pinned by `CK_MUTATE_REV` in `ci.yml`. Install that exact
commit:

```sh
rev=$(sed -n 's/^  CK_MUTATE_REV: //p' .github/workflows/ci.yml)
cargo install --locked --git https://github.com/cortexkit/commons --rev "$rev" cortexkit-mutate
ckdev-mutate check
mkdir -p target/mutations
ckdev-mutate run --only harness-receipt-forward-only --report target/mutations/one.json
```

`ckdev-mutate check` validates every anchor and expected test name; CI runs it on
every push together with
`python3 -m unittest -v probes.test_mutation_scan_controls`. It needs
cargo-nextest installed, because some rows name nextest tests. CI replays touched
rows on `train/**` pushes (`--diff origin/master`), the whole catalogue on
`master` (`--all`), and a package-wide breadth audit nightly
(`--all --broad`). Rows that start a real daemon need `THALAMUS_SUBCONSCIOUS_ROOT`.
Run replays from a clean checkout and never edit files while one runs; reports
belong under the ignored `target/mutations/`.

A new test that guards a silent failure gets a row in its `mutations.d/` fragment: copy the `old`
anchor from production code, make the smallest real break, and name the full
test path in `expect_red` (`cargo test --locked -p <package> --lib -- --list`
prints it). Keep the row only when a replay of it alone turns that test red.

To verify a split against a single-file revision, run
`python3 probes/mutation_catalogue_split.py --baseline <revision>` (Python 3.11+).
It compares all row fields, rejects duplicate ids and checks source-area order.
The baseline is explicit so later rows are not tested against an obsolete master.

## Ground rules

- **Fail closed, by name.** A managed turn that cannot be served as managed is
  refused before dispatch, never forwarded with the harness's own array. A new
  refusal names its subject. See the [refusal contract](docs/refusal-contract.md).
- **Never suppress a check.** No `#[allow]` to quiet a lint, no deleted or
  `#[ignore]`d test to make a suite green.
- **A new store schema version is a new rollback floor.** Once a build migrates a
  chain to a new version, the previous build can no longer open the store and so
  cannot serve as a rollback. Read [data model](docs/data-model.md) before adding a
  migration.
- **Comments explain the reason for a reader with no context.** Never reference a
  task, a chat or a review round a future reader cannot see.
- **Pass `--locked` to every Cargo command.** CI does, so an unlocked local run
  can pass on a dependency graph CI never builds.

## How to commit

One coherent change per commit, with the code and the tests that prove it
together. The subject line is an imperative sentence that says what changes in
behaviour, for example "Read a request's upload before refusing it". The body
says why, in plain prose: what failed or was missing, what now holds, and what
proves it, including any new catalogue rows. A commit that changes what an
existing test asserts says so and explains why. Never commit captures, `target/`,
`.cortexkit/` internal files or anything holding credentials.

## Where code goes

- `crates/thalamus-core`: gateway logic that does not need the daemon: request
  handling, identity, stores, validation and the endpoints the plugin calls.
  Unit-test it here.
- `crates/thalamus-module`: anything that speaks the subconscious daemon's wire
  protocol (the `subc-*` crates) for the gateway:
  the handshake, `proxy.status`, the Magic Context client and the credential
  clients.
- `crates/thalamus-harness`: harness rules with no host or wire dependency: the
  adapter contract, the receipt ledger and process identity.
- `crates/thalamus-harness-{opencode,pi,claude}`: one host per crate. Process
  launch, the host's protocol and its runner stay in that host's crate.
- `crates/thalamus-harness-module`: the harness module's wire surface, bridges,
  native tools and `agent-data/v1`.
- `opencode-plugin/`, `pi-extension/`, `claude-plugin/`: code that runs inside
  the host. Plain ESM (TypeScript for the Claude Code plugin) with no build step.
- `probes/`: repository guards and operator checks, in Python with their own
  `test_*.py` unit tests. `e2e/`: the live end-to-end rig.
- `docs/`: public contracts and guides, one topic per file. Internal design notes
  live under the ignored `.cortexkit/internal-docs/`.
- A wire contract change updates its document and its pinned test together, for
  example [`docs/harness-llm-runner.md`](docs/harness-llm-runner.md)
  and `crates/thalamus-harness-module/tests/llm_runner_vectors.rs`.
