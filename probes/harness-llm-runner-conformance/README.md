# Harness llm-runner private-daemon conformance

`real_runner_conformance` is an opt-in Mac integration test of the published
`cortexkit-role-llm-runner-conformance = 0.7.0` kit against the real
`ck-thalamus-harness` process and stock OpenCode **1.18.35**. It is not a CI job.
The kit is a dev-dependency of this separate workspace, with its own lockfile;
its SUBC 0.32 / runner 0.3 contracts do not change the production workspace pins.
The module is consumed by path with the opt-in `test-support` feature. The binary
uses the module's actual `src/main.rs`, not a replacement wire server.

## What is real

The test starts a private daemon at the revision in root
`Cargo.toml`'s `[workspace.metadata.subc-test-daemon]`. It supervises the harness,
two scope owners and a tool provider. Every supervised executable passes through
`cortexkit_test_support::ckdev_binary`; the daemon never launches a guessed
`target/` path. The explicit daemon binary is a Cargo-reported build artifact,
and its source checkout must match the root revision before the test starts.

Routes are authenticated with credentials minted for the private
`conformance-owner` and `conformance-stranger` scope-owner processes. `route.open` asks the daemon for the management route bound to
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

## Crash cuts

The kill-and-restart implementation arms `crash/arm` with a named point and waits
for an atomically published `crash/reached` containing only `{point, pid}`.
Arming refuses symlinks, non-owned directories, permissions other than 0700 and
an already armed directory. The acknowledgement must name the requested point,
contain exactly those two fields and address a positive process ID, not a
process group. The rig stops supervision before SIGKILL and tears down that
private daemon before restarting on the same root. It never truncates SQLite
or treats an in-memory reset as a process kill. Unit tests exercise the actual
signal/reap/same-root restart primitive with a child process.

At contract 0.2.6 the runner has **no named hooks**: the adapter declares no
points, and the kit correctly fails its overall verdict with “no kill was made”.
The machinery is present but makes no named-cut coverage claim until runner
hooks exist. Hooks must be compiled only with test support; a normal-build test
must prove that setting `THALAMUS_RUNNER_CRASH_DIR` has no effect.

The native unknown-origin attribution fixture writes an imported user message
and text part into the private OpenCode database. Its ordinal comes from the
native insertion transaction, never from `session.read`; it creates no runner
receipt or invented run. Adoption requires a production host-start path with a
plan already applied; the adapter does not inject an applied plan into runner
storage. The base runner advertises adoption, so its cases are declared and
can fail. A runner that no longer advertises it must omit that subject capability.
Retention uses real time; the kit skips waits above 30 seconds by name rather
than asserting deletion from an `expired` read. No accelerated-clock capability
is claimed.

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
| Host-start adoption hook must apply plan outside role sends | `src/subject.rs:448-475` |
| Retention inspection must use durable completion and stores, not expired replies | `src/subject.rs:706-735` |
| Real-time retention waits above 30 seconds skip without a clock hook | `README.md:74-82` |
| Declare supported groups; omitted requirements are skipped, never passed | `src/subject.rs:372-377`, `src/runner.rs:219-250` |
| Arm before polling trigger; dropping a handle stops its module; restart on same root | `cortexkit-role-harness-0.1.0/src/lib.rs:194-238` |
| Durable state ends exactly at named point; at least one real process kill | `cortexkit-role-harness-0.1.0/src/lib.rs:17-47,84-106`; kit `src/runner.rs:165-190` |
| Per-case outcome, including skips/inapplicable rules, and full suite verdict | `src/report.rs:481-623`, `README.md:84-94` |

`probes/opencode/mock_provider.py:5-18` delegates to the hard-coded probe model;
`probes/opencode/probe.py:79-123` answers fixed probe markers rather than accepting
the kit's scripts. This workspace therefore implements a script-driven codec
instead of silently substituting that model. Unsupported compaction, structured
output, input-cap, tags and delivery-order groups are not declared.

## Exact Mac command

From the Thalamus repository root, install the stock native OpenCode package and
build the pinned daemon privately. These are the commands used for the baseline;
Cargo artifact discovery avoids assuming a target directory. Requires Git,
Python 3, npm and the repository Rust toolchain.

```sh
umask 077
PROBE="$PWD/probes/harness-llm-runner-conformance"
mkdir -p "$PROBE/.scratch"
chmod 700 "$PROBE/.scratch"
npm install --prefix "$PROBE/.scratch/opencode" --ignore-scripts \
  --no-audit --no-fund opencode-darwin-arm64@1.18.35
git clone https://github.com/cortexkit/subconscious.git "$PROBE/.scratch/subconscious"
git -C "$PROBE/.scratch/subconscious" checkout --detach \
  668dfbde461d30aa63580dd032c91cf3f1b75f5f
cargo build --locked --manifest-path "$PROBE/.scratch/subconscious/Cargo.toml" \
  --bin ck-subc -j 4 --message-format=json-render-diagnostics \
  > "$PROBE/.scratch/daemon-build.jsonl"
export CK_SUBC_BIN="$(python3 -c 'import json,sys; print(next(m["executable"] for m in map(json.loads,open(sys.argv[1])) if m.get("reason")=="compiler-artifact" and m.get("target",{}).get("name")=="ck-subc" and m.get("executable")))' "$PROBE/.scratch/daemon-build.jsonl")"
export THALAMUS_SUBCONSCIOUS_ROOT="$PROBE/.scratch/subconscious"
export THALAMUS_OPENCODE_BIN="$PROBE/.scratch/opencode/node_modules/opencode-darwin-arm64/bin/opencode"
# Use an absolute durable evidence path, outside target/ or other build caches.
export CONFORMANCE_REPORT="$PWD/.cortexkit/internal-docs/investigations/llm-runner-conformance.txt"
mkdir -p "$(dirname "$CONFORMANCE_REPORT")"
cargo test --locked --manifest-path "$PROBE/Cargo.toml" --test live \
  real_runner_conformance -- --ignored --exact --nocapture
```

Use `opencode-darwin-x64@1.18.35` and its corresponding native binary on Intel
Macs. Missing prerequisites fail; they never produce an early-return pass.
The live test fails when any kit case fails or no named real kill occurred.

## Status and checks

The 0.2.6 baseline reaches the real runner and records every kit case. The
independent model/echo preflight passes. Across 109 kit cases, the baseline reports
3 PASS, 53 FAIL, 48 SKIP and 5 N/A lines. Three N/A lines are missing-compaction
skips; two are inapplicable because the runner declares every relevant mode or
group. The suite is
**not conforming**: bare
role replies are wrapped in `result`, so shape/admission-dependent cases fail,
and no named kill is possible. The full rendered kit output, with exact replies,
is saved at `CONFORMANCE_REPORT`; skips retain their precise missing requirements.
Do not interpret an expected baseline failure as a passing conformance gate.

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
and daemon pin remain unchanged.
