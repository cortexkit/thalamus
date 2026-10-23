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

## Async private bus and corpus replay

The gateway requires Magic Context's async build, advertising `anthropic-messages`
and echoing it from Setup. No synchronous bundle is configured. The same probe
workspace builds `replay-bus`, a private broker/test-signer launcher, and
`fake-async-provider`, a typed 0.3.1 provider fixture. Never point either at the
operator's daemon or bus. `replay-bus` creates fresh broker credentials and its
signer attaches only to the replay's new connection file.

In reminder mode (a `reminder-mode` file in the provider's state directory),
`fake-async-provider` answers `role.describe` with
`crates/thalamus-module/testdata/role-describe-compaction-provider.ck-mc-203fea8b.json`.
That file is Magic Context's own `role.describe` answer, copied byte for byte from
ck-mc commit `203fea8b8c742a824421bcbce885865caf69d7c2`. Its README,
`crates/thalamus-module/testdata/README.md`, gives the source path and checksum and
says how to verify and replace it.

The private-daemon proof takes prebuilt binaries, so build the gateway separately
on the machine where the proof will run:

```sh
CK_SUBC_BIN="$DAEMON" CK_BUS_BIN="$CK_BUS" CK_THALAMUS_BIN="$GATEWAY" \
  cargo test --locked --manifest-path probes/cc_step_replay/Cargo.toml \
  --test async_bus -- --ignored --nocapture
```

An explicitly run proof fails, rather than skips, if prerequisites are missing.
It drives the real HTTP proxy, observes a body-free durable advance claim check,
publishes `view_ready` on the private bus, checks `view.get`, and observes the
replacement only after a later request boundary. The gateway binds the
server-provisioned `m_thalamus`; the probe does not create that durable for it.
Build `ck-subc` and `ck-bus` from a subconscious commit whose bus provisions
`m_thalamus` (ck-bus 0.4.7 or later, for example subconscious `481b9d4a`); an older
bus has no such consumer, and the gateway can never bind it.

### Unknown-tag catch-up with Magic Context b2bc512a (Mac integration gate)

The real-provider proofs pin `ckdev-mc.b2bc512a` and its
`ckdev-mc.b2bc512a.context-v102.db` fixture by SHA-256 in `staged_magic_context`.
The existing real-view proof remains separate from the new held-notice scenario.
Run both on the Mac; the staged provider is a macOS-only executable, not a Linux binary:

```sh
cargo build --locked -p thalamus-module --bin ck-thalamus --features replay-harness
export CK_THALAMUS_BIN="$PWD/target/debug/ck-thalamus"
export CK_SUBC_BIN="$DAEMON" CK_BUS_BIN="$CK_BUS"
export CK_MC_BIN="$STAGED_MC/ckdev-mc.b2bc512a"
export CK_MC_FIXTURE="$STAGED_MC/ckdev-mc.b2bc512a.context-v102.db"
cargo test --locked --manifest-path probes/cc_step_replay/Cargo.toml \
  --test async_bus private_magic_context_ -- --ignored --nocapture
```

`private_magic_context_catches_up_drop_before_advance_notice` first waits for
Magic Context to read the initial message. It then uses the feature-only management
operation `replay.advance_notices {session_ref, action: "hold"}` before forwarding
the turn containing the new admission tag. The publisher skips that session under
its existing bus mutex; the notices remain in its durable outbox. The mutex also
serializes hold/release with in-flight publication. No turn or `session.read` is
blocked. `release` clears the hold and wakes the publisher; the proof observes the
new notice on the real bus before asking for the next view.

The initial request records more than one advance. Reading its first notice does
not drain NATS's subscriber buffer, and holding the publisher cannot retract a
notice it already published. Immediately after hold, before sending the tagged
turn, the probe snapshots the session's durable recorded sequence. The 150 ms
escape checks ignore only notices for the same session and lineage whose sequence
is at or below that snapshot **and** whose `through_ordinal` is at or below the
initial notice's `through_ordinal`. Any later sequence or newer ordinal still fails the
check; draining stale deliveries does not restart the deadline. Release uses the
same filter, then requires a notice covering the new turn. An escape failure
prints its event ID, sequence and ordinal, plus the session's durable sequence and
pending outbox notices, each with the same identifying fields.

Reader observations record successful pages' count and highest returned ordinal.
Before `ctx_reduce` the target ordinal must be unread. While publication is still
held, the tool must accept the queued drop (its "1 tag stamped" answer) or explicitly
answer "try again", never "not found". If it accepts the drop, the proof requires a new `session.read` covering the
target and prints that catch-up path. If it asks for a retry, the proof releases
the notice and retries the same real tool-provider route until the drop is accepted. It then
requires durable view application, absence of the marked message in three later
forwards, and literal byte equality of the retained signed thinking block.

The control module, publisher branch, state and read observations are all compiled
only with `replay-harness`. The no-feature test
`tests::replay_advance_notice_control_is_unknown_without_replay_feature` dispatches
hold, release and status through the real management handler and requires
`unknown_method` for each. The feature-enabled lane test
`cc_step_lane::tests::replay_advance_notice_hold_releases_durable_outbox` checks that
admission proceeds while notices are withheld and that release publishes them.

The catalogue control `cc-async-unknown-tag-drop-uses-real-tool-route` breaks the
actual `ctx_reduce` target and selects only the held-notice scenario,
`private_magic_context_catches_up_drop_before_advance_notice`, which runs only on the
Mac. For a standalone
mutation run with the same exported binaries, use
`bash probes/cc_step_replay/mutate_unknown_tag.sh`. It requires a clean scenario
file, saves it, installs an EXIT restore trap **before** mutating, and prints the
non-empty source diff while mutated and the empty diff after restoration.
A nonzero exit is evidence only if the named
scenario reached `ctx_reduce`; missing prerequisites are not a successful proof.

For the real read-only capture corpus, use Magic Context's release binary and a
copied provisioned `context.db`. The bus launcher comes from this workspace's
release build. Release latency still requires the gateway executable/hash receipt
shown above; a debug or `replay-harness` receipt is refused.

```sh
python3 probes/cc_step_replay/replay.py \
  --repo "$PWD" --captures "$CAPTURES" --sessions 8 \
  --daemon "$DAEMON" --bus "$CK_BUS" \
  --bus-launcher "$PWD/probes/cc_step_replay/target/release/replay-bus" \
  --mc "$MC" --mc-store "$MC_STORE" --gateway "$GATEWAY" \
  --control "$PWD/probes/cc_step_replay/target/release/cc-step-replay-control" \
  --build-receipt /tmp/cc-replay-evidence/gateway-build-receipt.json \
  --output /tmp/cc-replay-evidence/replay.json
```

Add `--concurrent` for simultaneous sessions, or `--profile` for numeric gateway
phase logs. Stores, corpus copies, forwarded bodies, private credentials and logs
are deleted at exit. Only numeric observations, fixed labels and identity hashes
enter the report. Preserve release receipts outside `target/`; do not replace
`aggregate.json` with synthetic results.

`--discover-describe OUT` (legacy alias `--discover-bundle`) writes the async
`role.describe` bytes, not an acceptance pin. The obsolete `--bundle` input is not
used. Functional `--expect-tagging --no-latency` uses a separate debug gateway with
`replay-harness`, calling `replay.session_status` to inspect runner-owned tag state.
It makes no Magic Context status RPC. The reader accepts older MC status envelopes
only for analysis of historical receipts.

## Report semantics

* Each turn lists `tagged_parts` (hashed MID/part identities), exact wire `replays`,
  `served_messages_changed`, and `served_wire_mismatches`. Store bytes are compared
  by MID between turns, independently for each agent. Retained tail messages are
  mapped using the applied async ranges, source ordinal and latest completion's
  `carried_through`; synthetic head messages and a side request's extra message are
  not attributed to source MIDs. Edited parts are final provider output and are not
  misclassified as stored-byte replay drift. The control client uses the **gateway's raw codec**
  to remove transport markers before comparing wire bytes, preserving string
  escapes, thinking signatures and wrappers.
* A refused request or compacted-away message is absence, not a byte change.
  `committed_served_messages` and `forwarded_served_matches` expose coverage, so zero
  changes without any tags/replays is not evidence for admission-tag replay.
  A byte change or a forwarded/committed mismatch writes the diagnostic report
  then exits unsuccessfully. No elapsed-time assertions are used.
* `latency_breakdown` contains decision-log p50/p99 for gateway-local work, setup,
  `compaction.ride`, `view.get` and view waiting. Retired step/hook buckets remain
  readable for historical receipts and are zero on the async lane. RPC waits are summed **per decision**;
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

The real-daemon suite and private real-corpus replay are integration checks;
synthetic tests do not replace them. The real-Magic-Context release replay and its
p99 receipts remain a pre-deploy gate run against the staged MC release.
