# Step records

Each `<test>.<k>.jsonl.gz` holds one recorded session: every model request the plugin
rendered for it, one record per line, in order. A record is what the plugin's own
recorder wrote (`../../record.ts`): the request as the `context` hook received it, the
module's answer, the stored rows the render read, and the request as the hook left it.

These are synthetic test conversations with normalized paths, recorded on a real
OpenCode 2.2.3 server by the module's real-host tests (`runner::tests_opencode2_real`),
which use synthetic model replies instead of a live model provider.

- `../same-bytes.test.ts` renders every recorded request again and requires the
  recorded bytes.
- `../number.test.ts` numbers every recorded request's messages from the request alone
  and requires the numbers the module's plan gave them.
- `../unasked.test.ts` replays every recorded request as one that may go out without
  asking the module, and requires the recorded bytes, no call while the hook holds the
  request, and the hook's time inside its budget.

## Recording them again

Record when a change to the module or the plugin is meant to change what a request
holds. Build the holder, the module's own executable that keeps the OpenCode 2 server for
the tests, with the same test seams (`--features test-support`) as the library, then run
the real-host tests with `THALAMUS_STEP_RECORDS_DIR` naming an empty folder and
`THALAMUS_OPENCODE2_BIN` naming the executable `probes/opencode-linux/fetch.sh` stages,
and pack the folder. Run the block from the workspace root, with `CARGO_TARGET_DIR` an
absolute path (the default is the workspace's `target`):

```sh
export CARGO_TARGET_DIR=${CARGO_TARGET_DIR:-$PWD/target}
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
export THALAMUS_TEST_HOLDER_IMAGE=$CARGO_TARGET_DIR/debug/ck-thalamus-harness
export THALAMUS_STEP_RECORDS_DIR=<folder>
THALAMUS_OPENCODE2_BIN=<opencode> \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
  --run-ignored only -E 'test(/tests_opencode2_real/) and not test(/::(long_session_cost::|opencode2_turn_cost_at_1k_and_150k_messages$|opencode2_turn_cost_by_turns_taken$|opencode2_unasked_step_cost_by_window_size$|opencode2_server_cost_by_concurrent_capped_sessions$)/) and not test(/goes_out_joined|without_asking|on_a_joined_request/)'
python3 opencode2-plugin/thalamus/test/step-records/pack.py "$THALAMUS_STEP_RECORDS_DIR" \
  opencode2-plugin/thalamus/test/step-records
```

The committed records above were made on OpenCode 2.2.3; a new recording is made on
whichever release that executable is.

The packer rewrites the recording's checkout and test scratch paths to `/repo` and
`/scratch`. If it cannot infer the original paths, pass `--repo-root` and
`--scratch-root` with the original absolute roots.

A recorded session renders every request in full (`../../record.ts`), so the run leaves
out the tests that require requests to go out joined or without asking the module. It
also leaves out the cost measurements: they need a release-built holder, some must run
alone, and their records are too large to keep.

`pack.py` leaves out a test whose records are larger than 6 MB together and names it:
the tests that measure a request's cost on sessions of a thousand messages and more
record hundreds of megabytes. One long session is kept on purpose,
`real-opencode2-thousand-messages`: a thousand short messages and three tool turns, so
`../unasked.test.ts` can hold a request that goes out without asking the module to its
time budget at that size.

## Recordings of live sessions

A recording of a live agent holds its conversation. It is never committed and never
leaves the machine it was made on. Both tests also replay a folder named by
`THALAMUS_STEP_RECORDS`.
