# Claude Code step replay

The replay runs a private daemon/gateway/MC against a **read-only capture corpus**
and a copied context-store fixture. It never sends corpus requests to Anthropic.
Original/served pairs in `fixtures/paired.json` are synthetic, including literal
JSON escapes, UTF-8, signed thinking, tool results, and request-local markers.
No private corpus is checked in.

## Build and record the profile

Run these commands in this checkout on the machine that will run the replay.
Use the repository's pinned daemon binary and the intended MC test binary.
A Cargo profile receipt is bound to the gateway's executable SHA-256; naming a
debug binary `release` does not admit it. Keep Cargo's JSON output and the receipt
outside `target/` if they are evidence you intend to retain.

```sh
mkdir -p /tmp/cc-replay-evidence
cargo build --release --locked -p thalamus-module --bin ck-thalamus \
  --message-format=json > /tmp/cc-replay-evidence/gateway-build.jsonl
python3 probes/cc_step_replay/build_receipt.py \
  --gateway "$PWD/target/release/ck-thalamus" \
  --output /tmp/cc-replay-evidence/gateway-build-receipt.json \
  < /tmp/cc-replay-evidence/gateway-build.jsonl
cargo build --release --locked --manifest-path probes/cc_step_replay/Cargo.toml
```

The receipt records Cargo features and is local build provenance, not a
cryptographic signature by a trusted builder. Regenerate it after rebuilding the
gateway. Cargo artifact profiles must have optimization enabled and debug assertions
disabled; the latency path refuses a missing, debug, stale, or `replay-harness`
receipt before starting the daemon. **Latency numbers must come from a gateway
built without `replay-harness`.**

## Run the real eight-session corpus

Set the four private asset paths below. `MC_STORE` is a provisioned `context.db`
fixture, not a live database. `BUNDLE` is the exact advertised `claude_code` JSON
value accepted by this MC binary, not a re-encoded approximation.

```sh
python3 probes/cc_step_replay/replay.py \
  --repo "$PWD" --captures "$CAPTURES" --sessions 8 \
  --daemon "$DAEMON" --mc "$MC" --mc-store "$MC_STORE" --bundle "$BUNDLE" \
  --gateway "$PWD/target/release/ck-thalamus" \
  --control "$PWD/probes/cc_step_replay/target/release/cc-step-replay-control" \
  --build-receipt /tmp/cc-replay-evidence/gateway-build-receipt.json \
  --output /tmp/cc-replay-evidence/replay.json
```

Add `--concurrent` for simultaneous sessions, or `--profile` for the existing
numeric gateway phase logs. Neither changes turn order within a session. The
existing `--discover-bundle OUT` operation does not report latency and needs no
build receipt. The scratch corpus, forwarded bodies, stores and logs are removed
at exit, including on failure; the output contains only numeric observations,
fixed labels and hashes of message/part identities, never original/served text.
Do not replace `aggregate.json` with synthetic benchmark results.

For an admission-tagging check, build a separate **debug** gateway with
`cargo build --locked -p thalamus-module --bin ck-thalamus --features replay-harness`,
then use `--gateway "$PWD/target/debug/ck-thalamus" --expect-tagging --no-latency`
in the replay command above, omitting `--build-receipt`. `--expect-tagging` requires
`--no-latency`; this functional-only mode needs no receipt and omits latency,
phase-profile, and component-cost results, recording `latency: "not_measured"` and
the reason instead. Harness attachment/refusal classification remains strict: do not add
`--replay-feature` merely to check tagging. The `replay-harness` feature is test-only
and cannot be built with debug assertions disabled.

The control helper calls the gateway's feature-only `replay.mc_session_status`
management op with `{"lineage_id":"..."}` immediately after each session's final
turn. It reuses only that lineage's cached, attested Claude Code client; it never
creates a binding. The gateway sends exactly `session.status` version 1 for the
client's provider session, which can be inherited across a retained-prefix fork
and is not the native Claude Code session ID. Its envelope contains
`provider_session` and the unchanged MC reply bytes in `mc`. The report links
hashed native session, lineage, and provider-session IDs in
`admission_tagging_conversations`; `admission_tags` and `cc_pending` are keyed by
hashed lineage. An unknown lineage is recorded as `lineage_unknown`. An unknown
management method is recorded as `gateway_without_replay_harness`, indicating a
gateway built without the feature. Both errors fail under `--expect-tagging`.

With `--expect-tagging`, the report is written first, then the run fails if
any conversation is absent or reports a disabled/non-`enabled` reason, if no tagged
parts were observed overall, or if an enabled conversation has no tagged parts
despite pre-user or post-assistant hook coverage. When timing data cannot establish
that hook coverage, the `admission_tagging_hook_coverage` entry is `unknown` and the
global zero-tag check remains the fallback. Without the flag, `admission_tags` and
`cc_pending` are informational; the report records hashed identities and an
aggregate `admission_tag_counts_by_reason`. Older MC builds that omit
`admission_tags` are recorded as `absent`, and status errors are recorded by name
rather than treated as disabled.

## Report semantics

* Each turn lists `tagged_parts` (hashed MID/part identities), exact wire `replays`,
  `served_messages_changed`, and `served_wire_mismatches`. Store bytes are compared
  by MID between turns, independently for each agent. Retained tail messages are
  mapped using the applied head size, source ordinal and latest completion's
  `carried_through`; synthetic head messages and a side request's extra message are
  not attributed to source MIDs. The control client uses the **gateway's raw codec**
  to remove transport markers before comparing wire bytes, preserving string
  escapes, thinking signatures and wrappers.
* A refused request or compacted-away message is absence, not a byte change.
  `committed_served_messages` and `forwarded_served_matches` expose coverage, so zero
  changes without any tags/replays is not evidence for admission-tag replay.
  A byte change or a forwarded/committed mismatch writes the diagnostic report
  then exits unsuccessfully. No elapsed-time assertions are used.
* `latency_breakdown` contains decision-log p50/p99 for gateway-local work, setup,
  `compaction.step` and `transform.hook`. RPC waits are summed **per decision**;
  these are not individual-call/page percentiles. Gateway-local means plan time
  minus instrumented MC waits, not client/network wall time. Existing loopback
  and baseline-subtracted header measurements remain separate.
* `gateway_local_targets` reports observed p50/p99 against 25,000 us for 1–400
  input messages and 60,000 us for 401–1,500. Empty buckets are unknown (`null`),
  never passes. Small conversations cannot prove the 1,500-message target. Check
  coverage and maximum corpus sizes before accepting these observational results.
* Build profile/hash and host load average are recorded. Per-turn store growth is
  a shared-store delta between turns; under concurrency it includes other sessions,
  and is not attributed solely to the current session. Session/global store growth
  remains in the report as well.
* `component_costs` starts a fresh release control process. It measures first-pass
  `ServedMessage::digest_for` over the paired synthetic messages, then repeated
  exact byte comparisons on warm buffers; it does **not** time the full private
  lane cache or claim those primitives equal cold/warm gateway latency. It also
  times actual `StepLedger` completion insert/terminal transactions on a temporary
  SQLite store and the real proxy detector on split identity SSE frames. Costs are
  nanosecond p50/p99 with sample counts and fixture sizes. No production timers
  are added. Run `cc-step-replay-control costs` to measure these components alone.

## Synthetic gates

```sh
python3 -m unittest discover -s probes/cc_step_replay -p 'test_*.py' -v
cargo test --locked --manifest-path probes/cc_step_replay/Cargo.toml
cargo clippy --locked --manifest-path probes/cc_step_replay/Cargo.toml --all-targets -- -D warnings
cargo fmt --manifest-path probes/cc_step_replay/Cargo.toml -- --check
ckdev-mutate check
```

The Mac real-daemon suite and private real-corpus replay are integration checks;
the synthetic tests do not claim to replace them. The live
`probes/claude-code/live_step_check.py --with-drop` check is **manual, not a gate**,
and remains **pending** until an MC admission-tagging test build and its commit
are supplied. Record that commit and the live result when the build is available.
