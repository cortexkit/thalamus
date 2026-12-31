# Working in thalamus

Standing rules for every worker in this repository. A brief can tighten them but never loosens them.

## Build and test remotely

- Run builds and tests on the Linux build server. Set `runon: "linux,4c,12gb"` in the `bash` tool call and start the command with `export CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 CARGO_BUILD_JOBS=2;`: without debug information the runner's and the module's tests compile in that memory, and a smaller job starts sooner. With debug information, or with more build jobs, the same compile waits for memory and takes many times as long. Use `linux,8c,22gb` only for a whole crate's tests. State `timeout: 3600000` or less on every job: with that, no `net` and at most 12 GiB, a job may also run on an overflow machine, which often starts it within minutes. A job that ends with `transfer_interrupted` never ran, so submit it again. The queue goes by age only, so leave a submitted job in place, even if you edit the code while it waits. The checkout on the server is read-only: to plant breaks there (deliberate faults that show a test fails when it should), copy it into a `mktemp -d` folder with its own `CARGO_TARGET_DIR`, and run all of them in one job. Run one cargo job at a time. Run code that needs macOS (including `thalamus-host-supervisor`'s macOS path and the macOS restart-survival target) on the macOS build server (`runon: "macos"`) at `nice -n 10`.
- Keep the normal build directory. A separate `CARGO_TARGET_DIR` per run forces a cold build every time.
- The harness module's tests need its test seams: `cargo test -p thalamus-harness-module --features test-support`.
- Real host tests are `#[ignore]`d and name the binary they drive. Run the ones covering what you changed whenever you touch a host, its plugin or extension, the bridge or the runner's host path. Use the versions pinned in your checkout. For jobs that also fetch the hosts, use `runon: "linux,8c,16gb,net"`. If the brief requires offline tests, stage the verified inputs separately.
  - OpenCode 2: `bash probes/opencode-linux/fetch.sh /tmp/oc2`, then `THALAMUS_OPENCODE2_BIN=/tmp/oc2/opencode`.
  - Pi: `npm ci --prefix pi-extension/thalamus`, then `PI_BIN=$PWD/pi-extension/thalamus/node_modules/.bin/pi`.
  - Claude Code: `bash probes/claude-code-linux/fetch.sh /tmp/cc`, then `THALAMUS_CLAUDE_CODE_BIN=/tmp/cc/claude`.
  Set `THALAMUS_PI_LOADER` to any value to run the real hosted-Pi suite through `pi-extension/thalamus/loader`; leave it unset to load the build's extension directly.
  Use `cargo nextest run ... --run-ignored only` with a per-test `slow-timeout` so a stuck test is named, not a whole job timed out.
  The holder process (which keeps the OpenCode 2 server and hosted Pi) is the module's own image. Build it with the test seams, `cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness`, and name it in `THALAMUS_TEST_HOLDER_IMAGE=$PWD/target/debug/ck-thalamus-harness`; without the seams the "not delivered" holder tests fail with "the holder didn't answer in time".
  When a brief asks for the WHOLE real-host suite (every host at once), first fetch the pinned hosts and build the holder image with test seams, then run the suite with them named (without them every real-host test fails in under a second): `T=${TMPDIR:-/tmp}; bash probes/opencode-linux/fetch.sh $T/oc2; bash probes/claude-code-linux/fetch.sh $T/cc; npm ci --ignore-scripts --no-audit --no-fund --cache "$T/npm-cache" --prefix pi-extension/thalamus` (and the same for `opencode2-plugin/thalamus`); `cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness`; `export THALAMUS_TEST_HOLDER_IMAGE=$PWD/target/debug/ck-thalamus-harness THALAMUS_OPENCODE2_BIN=$T/oc2/opencode PI_BIN=$PWD/pi-extension/thalamus/node_modules/.bin/pi THALAMUS_CLAUDE_CODE_BIN=$T/cc/claude`. The suite command is `cargo nextest run --locked -p thalamus-harness-module --features test-support --lib --run-ignored only --test-threads 8 --no-fail-fast -E 'not test(/long_session_cost|step_cost_at_1k|turn_cost_at_1k|turn_cost_by_turns/)'` on `runon: "linux,16c,16gb,net"`. The excluded cost measurements run alone in release. Four tests refuse without an opt-in variable and are not defects: `PI_MOVE_IN`, `THALAMUS_CC_LIVE`, `THALAMUS_VAULT_RELAY`, and `THALAMUS_TOOL_VERSION_DOWNGRADE_DIR` (set by `tests/tool_version_downgrade/run.sh`).

## Test what you changed, then deliver

Run only the checks that cover your change. Maintainers run the full suite and `scripts/gate-parallel.sh <full sha> [subconscious checkout]` on the combined changes (the serial `scripts/gate.sh` remains available). Run a whole crate's suite, the workspace suite or the gate only when the task calls for it. Run, on Linux:

- `cargo fmt --all -- --check`, and `cargo clippy --locked -p <crate> --all-targets -- -D warnings` for each crate you touched;
- the tests for the files and behaviour you changed, filtered by name;
- `cargo tree --locked` in each `probes/*/` whose lockfile you changed;
- the Node test files covering what you changed in `opencode2-plugin/`, `pi-extension/` or `claude-code-plugin/`.

Once the module's test binary is built, a filtered run that takes more than about 15 minutes means the filter is too broad: narrow it. A first (cold) compile of the module's tests may take up to 25 minutes on 8 cores. Don't wait on a remote job with repeated 30-minute `bash_watch` calls.

Every fix comes with a test that fails without it. Show that: run the test once with your fix removed and quote the failure. Put each command, its pass/fail counts and every failing test name in your report. If a failure looks unrelated to your change, rerun that one test by name on your base commit, never the suite.

### How to run a test with the fix removed

The build server makes every file of a job's snapshot read-only, and it never copies git-ignored folders such as `target/`. So the fix can't be removed inside a job, and a scratch copy under `target/` is not there in the job. This route works, and overrides any general rule about where scratch files go:

1. Locally, copy the tree to an untracked folder at your worktree's root: `rsync -a --exclude .git --exclude target --exclude .cortexkit --exclude node_modules ./ red-scratch/`.
2. Remove the fix in the copy, here, with an edit or `git show <base>:<path> > red-scratch/<path>`. Your own sources stay as they are.
3. Submit the job with `workdir` set to `red-scratch` and `CARGO_TARGET_DIR=$PWD/target-red`. The copy needs a build directory of its own: the shared one would hand its artifacts, built with the copy's paths, to every later job. This is the one case for a separate build directory.
4. Delete `red-scratch/` afterwards and check that `git status --porcelain` shows nothing of it. Never `git add` it, and never run `git init` in it.

Ignore rules apply to the copy's untracked files, also a `.gitignore` inside the copy. A file that is tracked in the real tree but matches an ignore rule (a `package-lock.json`, say) is missing in the job: add a negation for it to the copy's own `.gitignore`. In a job, give `npm ci` a cache outside the tree: `--cache "$TMPDIR/npm-cache"`.

## Pre-approved, so don't ask

- Updating the pinned `role.describe` vectors, capability lists, migration-chain lists or docs tables when your intended change alters them. Say so in the commit message.
- Updating a test that your intended change breaks, keeping what the test checks.
- Registering a new ignored test in `probes/ignored_unit_tests.py`'s register.
- Moving a lockfile entry to a new version your change needs, and nothing else in that lockfile.

## Pi step records

Real-Pi recording rigs set `THALAMUS_PI_RECORD_SWITCH_DIR` to the private folder holding
`thalamus-step-records.json`. The switch names the output directory and expiry; recording
stays off when the variable is unset. `THALAMUS_STEP_RECORDS_DIR` still selects the test
rigs' output folder. Neither setting uses a discovery file.

## Never

- Change a published sample set (the folders under `crates/thalamus-harness-module/test-vectors/`, such as `phone-reader-run-endings-v1` and `runner-pages-opencode2-v1`) or a fixture pinned by checksum. Other teams pin them; a change in place breaks their pins. Publish a new version beside the old one instead.
- Change production code outside the paths your task lets you change (its file fence, listed in your task) without asking.
- Loosen a threshold, an assertion or a timeout to get green. Find the cause.
- Add a store migration or change a stored shape the running build can't read, without asking: every deploy must stay rollback-safe.
- Open, copy or write a running installation's stores. Use test stores or prepared snapshots.
- Force-add ignored `.cortexkit/` files.

## Ask when

A decision changes the runner contract's behaviour, what the model sees, a cache rebuild, the store's schema, or a published sample. Otherwise decide, and record the decision in your report.

## Restart survival on Linux

The `restart_survival_real` target runs on the Linux build server; card validation runs it there. Extract the daemon pinned in `[workspace.metadata.subc-test-daemon]` with `scripts/extract-pinned-tree.sh <archive> <commit object> <folder> <rev>` (the archive and the commit object are untracked job inputs your head gives you), build its `ck-subc`, and set `THALAMUS_SUBCONSCIOUS_ROOT`, `THALAMUS_SUBCONSCIOUS_BIN`, `PI_BIN`, `THALAMUS_OPENCODE2_BIN` and `THALAMUS_CLAUDE_CODE_BIN`. Then, on `runon: "linux,8c,16gb,net"`: `cargo nextest run --locked -p thalamus-harness-module --features restart-survival-real --test restart_survival_real --run-ignored all --test-threads 1 --no-fail-fast -E 'all()'`. Use the macOS target below only when a brief asks for macOS.

## macOS restart-survival target

Stage the accepted, checksummed macOS arm64 hosts with `bash probes/macos-hosts/fetch.sh download probes/macos-hosts/staging-inputs` on a networked Linux builder, and return that untracked bundle before using the offline macOS runner. Download mode never executes a macOS artifact or package lifecycle script. The bundle must not be committed.

On `runon: "macos"`, set `THALAMUS_SUBCONSCIOUS_REPOSITORY` to the absolute path of a read-only subconscious checkout registered with the build server. Run `bash probes/macos-hosts/run-restart-survival.sh macos`, with `MACOS_TEST_FILTER` selecting at most four of its named cases per job. The script archives the daemon pin from Cargo metadata into a clean scratch checkout, builds it and two signed compatible cards, and runs the `restart_survival_real` integration target with `restart-survival-real,test-support,runner-crash-hooks`. All cargo builds and tests run at `nice -n 10`. No live store or installed login is used.

Time budget: 15 minutes per filtered macOS job, including incremental preparation; each test is named slow after 90 seconds and terminated after 180 seconds. Split a larger selection rather than increasing those bounds. The real Pi/Claude test modules can be compiled separately with `nice -n 10 cargo nextest run --locked --offline -p thalamus-harness-module --features test-support,restart-survival-real --lib --no-run`. The feature-off shipping guard is `cargo nextest run --locked --offline -p thalamus-harness-module --test runner_crash_hooks -E 'test(the_control_close_trigger_is_absent_without_debug_crash_hooks)'`; the private control-EOF marker exists only in debug `runner-crash-hooks` builds, and targets an exact module identity under that rig's private state root.
