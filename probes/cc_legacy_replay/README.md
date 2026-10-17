# Claude Code legacy full-array replay

Replays captured Claude Code requests through a **private** copy of the production
gateway stack and reports counts, fixed labels and checksums. It never reports
request or response content. Use it to check that a new `ck-mc` still serves the
production gateway's full-array transform route. That gateway is `ck-thalamus` from
`thalamus` at `564b907`.

Each run (an "arm") builds its own stack in a fresh `$TMPDIR/cc-legacy-replay-*`
directory:

| Process | What it is |
|---|---|
| `ckdev-subc` | `ck-subc` from the production line's pinned subconscious rev (`[workspace.metadata.subc-test-daemon]`, `887e6f63`) |
| `ckdev-mc` | the Magic Context binary under test, with a throwaway copy of the context fixture (or a fresh store) |
| `ckdev-thalamus` | the production gateway, release build of `564b907` |
| `ckdev-subc-query` | the same checkout's `subc-query` example, used to read `proxy.status` |
| fake upstream | a loopback Anthropic stand-in. It keeps each forwarded body in memory and answers with a minimal valid SSE stream. |

The wiring is copied from the production line itself: `real_daemon_e2e.rs`,
`e2e/subc.jsonc` and `e2e/run.sh` at 564b907. The run writes a `subc.jsonc`
supervising `thalamus` (reserved) and `magic-context` (reserved). It points
`XDG_CONFIG_HOME`, `XDG_RUNTIME_DIR`, `XDG_DATA_HOME` and `HOME` into the private
directory and sets `SUBC_PORT=0`. It uses `AIPROXY_LISTEN=127.0.0.1:0`,
`AIPROXY_UPSTREAM_HTTP` set to the fake upstream, and
`AIPROXY_TRANSFORM_TARGET=magic-context`. Environment variables named
`SUBC_*`, `AIPROXY_*`, `MAGIC_CONTEXT_*`, `CK_*`, `CORTEXKIT_*`, `THALAMUS_*`,
`ANTHROPIC_*`, `CLAUDE_*` and the like are removed before launch.

The probe uses no `ck-*` name and does not run anything from `target/`. Every
launched binary is copied to a `ckdev-*` name in the private directory, and the
probe checks each copy's SHA-256 against its source. `--baseline-sha256`,
`--candidate-sha256` and `--mc-sha256` refuse an MC copy that is not the expected
build. The run aborts if the private daemon, the gateway or the fake upstream
binds port 8378 or 9999. At exit the run stops the daemon's process group and
kills anything still running from the private `bin/`. It then deletes the private
directory, including after a failure. `--keep-private` skips the deletion, for
debugging only, because that directory holds replayed content.

## Captures

The input is a directory in the production capture-sink layout: `NNN-req-body`
holds the exact bytes Claude Code sent, and `NNN-req-meta.json` holds `method`,
`path`, the header pairs, `received_at_ms` and the other sidecar fields. The probe
only reads this directory. It groups turns by `x-claude-code-session-id`. Within a
session, turns go in received order. Sessions run one after another, in the order
of their first request. Skipped files are counted by reason: anything other than
a `POST /v1/messages` with a messages array, or a file with no session header.

Headers are replayed in capture order, with these exceptions:

- `host`, `content-length`, `connection` and `accept-encoding` are regenerated.
- `authorization` and `x-api-key` are replaced, because the upstream is fake.
- A redacted `x-ck-instance` (`<redacted>`, which is how the capture sink stores
  it) is replaced with one stable token per session. The gateway treats a turn
  with a valid token as a wrapper-managed conversation, and the production
  traffic carried one.

Bodies are sent byte-for-byte.

## Report

`report.json` (or `baseline.json` / `candidate.json`) holds:

- `turns`:
  - turns sent, forwarded, `rewritten`, `passed_raw` (decision `passthrough`)
    and `refused`;
  - `refused_reasons` and `degrade_reasons`, keyed `outcome: reason class`;
  - the gateway's own `observed_by_gateway` count;
  - per-outcome counts. `no_decision_row` means a turn the gateway did not plan,
    such as a title side request.
- `outbound_validator`:
  - fences from the gateway's two outbound-gate sites
    (`post-encode outbound gate`, `final outbound gate after guidance`), with
    their failure classes;
  - an independent probe-side port of the same validator, run on every forwarded
    body that differs from the source.
- `ctx_reduce`: `armed`, `unauthorized` (`tool_unauthorized`), `refused_now`,
  `intercepted` and `parse_failed`, all from `proxy.status`.
- `mc`:
  - the attach-time epoch check status at startup and at the end;
  - whether guidance smoke passed;
  - MC error codes. These come from `transform error: <code>` decision reasons.
    A peer refusal is counted as `protected_tool_results_over_limit`, the only
    code that maps to one.
- `signed_thinking`: the number of thinking and redacted_thinking blocks
  forwarded, how many are byte-identical to a source block (multiset match on
  exact wire bytes), and how many are not.
- `prefix_stability`:
  - **What is compared.** For each session and each lineage, consecutive
    forwarded turns are compared on tools, then system, then messages. Values
    keep their exact wire bytes, with `cache_control` members removed, because
    Claude Code moves its breakpoint every turn. The parent and each subagent
    are separate lineages, and unplanned side requests get their own stream.
  - **Stable or shrink.** A transition is stable when the whole previous
    forwarded prefix is kept. Otherwise it is a shrink.
  - **Explained shrinks.** A shrink is explained when the harness's own request
    changed the same way (`harness_history_changed`,
    `harness_system_or_tools_changed`). It is also explained when the transform
    removed more history than on the previous turn
    (`transform_removed_history`), or when the turn switched between rewritten
    and raw forwarding (`rewrite_raw_transition`).
  - **Unexplained shrinks.** Any other shrink is unexplained.
  - Refused turns never reached the provider, so they are skipped rather than
    counted as breaks.
- `gateway_counters`, `status_absent_fields`: further `proxy.status` counters. A
  missing counter is listed as absent, never read as zero.
- `per_turn`: each turn's index, hashed session and agent ids, outcome, reason
  class, MC code, gateway status, and short checksums of the source, the
  forwarded body and each forwarded top-level field. Each forwarded system
  block is listed with its length, checksum and origin: `source:K` (the
  harness's block K, byte-identical), `source_reencoded:K` (the same JSON value,
  spelled differently) or `added` (material from the gateway or MC, such as
  guidance).
- `health`: named problems. An empty list means nothing was seen.

Reason text never leaves the parser. A reason is cut to its leading phrase,
before the first colon, with digits folded. Before a report is written,
`assert_content_free` checks two things. Every string must match a narrow label
alphabet. And no value of 12 or more characters may appear inside the replayed
bodies, apart from checksums and labels.

`diff.json` is written by `compare`, or by `diff A B`. It holds:

- `regressions`: fields where the candidate is worse, such as more refusals,
  validator fences, unauthorized ctx_reduce, signed mismatches, unexplained
  shrinks or MC codes, or an epoch check that left `ok`;
- `new_problems`;
- `turn_outcome_changes`: which turns changed outcome;
- `turns_with_different_forwarded_bytes`, and `forwarded_fields_differing` to
  show which top-level field differed;
- `system_blocks_differing`: for each system block index that differs, each
  side's origin, length and checksum, with turn counts;
- `comparable: false` when the captures, gateway or daemon differ between arms;
- `arm_inputs_differ`.

`compare` exits 1 on a regression.

## Build (on the Mac that runs it)

Build into a directory outside both checkouts. Neither checkout is modified.

```sh
BUILD=$HOME/Work/Projects/CortexKit-scratch/cc-legacy-replay-build
SCRATCH=$HOME/Work/Projects/CortexKit-scratch
(cd "$SCRATCH/thalamus-prod-564b907" && CARGO_TARGET_DIR="$BUILD/thalamus-564b907" \
  cargo build --release --locked -p thalamus-module --bin ck-thalamus --example subc-query)
(cd "$SCRATCH/subconscious-887e6f6340edacc496eb305ae960dcf02e6550b4" && \
  CARGO_TARGET_DIR="$BUILD/subc-887e6f63" cargo build --release --locked --bin ck-subc)
# Copy the live MC; never run the live file. Check the copy's hash.
cp ~/.local/share/cortexkit/bin/ck-mc "$BUILD/ckdev-mc.live" && shasum -a 256 "$BUILD/ckdev-mc.live"
```

## Run

```sh
python3 probes/cc_legacy_replay/legacy_replay.py compare \
  --captures "$CAPTURES" \
  --daemon "$BUILD/subc-887e6f63/release/ck-subc" \
  --gateway "$BUILD/thalamus-564b907/release/ck-thalamus" \
  --query "$BUILD/thalamus-564b907/release/examples/subc-query" \
  --baseline "$BUILD/ckdev-mc.live" --baseline-sha256 "$BASELINE_SHA256" \
  --candidate "$CANDIDATE_MC" --candidate-sha256 "$CANDIDATE_SHA256" \
  --context-fixture "$CONTEXT_FIXTURE" \
  --output-dir "$OUT"
```

`--context-fixture` gives both arms their own copy of the same fixture. Use
`--baseline-context-fixture fresh` (or `--candidate-...`) to let an arm's MC
initialise an empty store instead. `run --mc X` replays through a single binary.
`--context-limit-tokens N` overrides the gateway's context limit.

## Synthetic corpus and tests

`fixtures.py OUT --project-root DIR` writes a deterministic synthetic corpus in
the capture layout. It contains:

- three-block system arrays with cache markers, and a full Claude Code tool list
  that includes the canonical ctx_reduce tool;
- a breakpoint that moves to the newest message each turn;
- signed thinking, tool arcs, escapes and non-ASCII text;
- title side requests and a subagent lineage;
- a newer-shape session whose working directory is in a `role: system` message;
- a `/clear`.

```sh
python3 -m unittest discover -s probes/cc_legacy_replay -p 'test_*.py'
```
