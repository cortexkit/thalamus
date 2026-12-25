# Pi step cost

This folder keeps the seeded Pi session helper, `session.mjs`, and its test. The
helper writes a fixed-width JSONL session of 1,000 or 150,000 entries (the larger
one with three compaction records whose final cut keeps 1,000 messages) and opens
it through a read-only manager whose `getEntry` is one positional read. JSON padding
is whitespace, not a custom stored format. Its test runs in CI:

```sh
node --test probes/pi-step-cost/session.test.mjs
```

The Pi step cost itself is covered by two separate checks.

The module's row counters are checked by a Rust test that compares a 1,000-entry
session with a 20,000-entry one over twelve steps that append 1–3 messages, using a
cut to keep 1,000 messages in the larger case. Every step must write exactly the
appended rows, read at most four more rows than it appends, and read no host
history; both sessions must read the same number of rows. It runs in an isolated
child process so unrelated tests cannot contaminate the process-wide recorder:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib \
  runner::tests_pi_step_cost::pi_step_counters_do_not_depend_on_session_length \
  -- --exact --nocapture
```

The extension's walks over Pi's session are measured, not checked, by an opt-in
Node test. It prints each walk's time and entry lookups at 1,000 and 150,000
entries and asserts no bound:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
THALAMUS_COST=1 node --test pi-extension/thalamus/test/head-cost.test.ts
```

`THALAMUS_COST_SIZES` (comma-separated) limits it to those sizes.
