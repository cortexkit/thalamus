# Pi step cost gate

Run on **Linux with 4 vCPUs**, from the repository root:

```sh
npm ci --ignore-scripts --no-audit --no-fund --prefix pi-extension/thalamus
node probes/pi-step-cost/drive.mjs --out .cortexkit/internal-docs/investigations/pi-step-cost
```

The driver builds the real harness module's test executable in **release** mode
with `--locked --features test-support`. Its existing row counters are compiled
only in test builds. It then runs two fresh Node processes, each with a separate
module process and store. No live Pi installation, session or credential is used.
Output includes every measured step in `1000.json` / `150000.json`, a table in
`report.md`, and `PI_STEP_COST_OK` only if all gates pass. An existing release
test executable can be supplied with `--module-bin` to avoid rebuilding.

## Fixture and boundaries

- A: 1,000 JSONL entries, all messages, no cut.
- B: 150,000 JSONL entries, including three compaction records. The final cut
  keeps 1,000 messages; Pi adds one summary message. A session header is not
  included in either entry count.
- The manager opens the seeded file **read-only** and implements constant-time
  `getEntry` with one positional read of a fixed-width JSONL record. The fake
  host appends new entries through a separate writer, not the extension or its
  read-only manager. JSON padding is whitespace, not a custom stored format.
- The fake `ExtensionAPI` registers the real `registerWindow` hooks. The rig
  invokes its `context` handler directly so an async fake event emitter cannot
  obscure whether the hook itself returns synchronously. The real renderer uses
  Pi's exact-pinned `buildSessionProjection`, `sessionEntryToContextMessages` and
  `convertToLlm` helpers.
- Admission, native cut activation and resync are not under test. The Rust
  fixture copies the admitted record shape into a separate Pi store, registers
  a real `PiHeadHost`, ingests every seeded message through `Runner::batch`, and
  installs native cuts in the store as the seed's compaction records are reached.
  The extension's initial recovery replays the already-ingested window as an
  idempotent batch, without its resync flag. Later resyncs are failures. No step
  client or module/store implementation is mocked.
- Each session runs 50 warm-up and 300 measured steps, appending 1, 2, 3 entries
  cyclically. The window grows identically during the run, with no measured cuts.

Every measured step checks `getEntry <= delta+1`, zero `getBranch`, `getEntries`
and `buildSessionProjection` calls, zero whole-entry JSON serialization and zero
module-call attempts inside the hook, a synchronous return, and module rows read
`<= delta+4`. Corresponding per-step counters must also be identical across A/B.
The module's rows written must equal delta, proving that its counters are live.
The opt-in `head/cost.mjs` adapter observes the real manager, projection and client
seams and temporarily wraps `JSON.stringify` to detect whole journal entries,
including entries nested in envelopes. Cursor digest canonicalization is not
transport serialization and is not included in the serialized-message counter.

Both the hook median and completed-step median must satisfy `B <= 2*A`.
Completed-step time includes the deferred queue drain, JSONL IPC and the module's
commit/ack, but excludes Pi's `structuredClone` of the window, which is measured
and reported separately as the host baseline. Maximum module RSS and maximum
Node heap each satisfy `B <= 1.10*A + 8 MiB`. Node heap is sampled after explicit
GC outside the timed region, on each measured step. These are process memory
measurements, not baseline-subtracted deltas. The fake manager deliberately does
not retain Pi's whole resident session index; memory retained by Pi itself is
outside this extension/module budget. This rig measures steady-state step cost,
not attach/cut performance or the memory of a complete Pi process.

## Normal-suite twins and red control

```sh
node --test pi-extension/thalamus/test/head-cost.test.mjs
cargo test --locked -p thalamus-harness-module --features test-support --lib \
  runner::tests_pi_step_cost::pi_step_counters_do_not_depend_on_session_length \
  -- --exact --nocapture
```

The Rust twin compares 1,000 with 20,000 entries over twelve delta=1–3 steps,
using a cut to retain 1,000 for the larger case. It runs in an isolated child
process so unrelated tests cannot contaminate the process-wide recorder.

The requested red control calls the manager's real `getBranch` before every
hook, through the same cost observer. It must fail the named test:

```sh
THALAMUS_PI_COST_RED_GET_BRANCH=1 node --test \
  --test-name-pattern='^pi_step_counters_do_not_depend_on_session_length$' \
  pi-extension/thalamus/test/head-cost.test.mjs
```

The same environment variable also reddens the release rig. It is opt-in probe
code, not a change to the shipped hook. Instrumentation has an independent test
that deliberately serializes a journal entry, scans the branch and entries,
builds a projection, invokes a module client and returns a promise.
