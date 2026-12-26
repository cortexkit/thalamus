# Payer Runs sample v1.1

`payer-turns.json` contains SQLite `payer_session` and `payer_record` rows paired
with the `turn_started` and `turn_ended` event bodies from two synthetic runs.
The head is a Pi session whose report reaches the writer after its reply, without
a budget hold. The OpenCode 2 worker has two billed sends in one matched request;
only the second has a transcript reply, but both belong to the same run and turn.
The worker's native payer session ID differs from its runner session ID.

Both completed reports include input, output, cached input and cache-write usage.
Their `main` payer rows carry the cache-write lifetime split; the host transcript,
not the payer row, is the source for the other counts. The worker's failed send has
no reply, so its payer row carries the full usage envelope.

Each turn has the bus headers of its two events beside their bodies (`headers`, new in
v1.1; everything else is as in v1). The `run_id` header is the run's own id: the same text
as `payer_record.run_id`. A module older than 0.1.1 sends no such header, and an event that
waited over a restart can lack it, so don't rely on it alone.

Join `payer_record.turn_id` to the event body's `turn_id`. Use `payer_record.run_id`
with the runner session to open the run; do not use the turn token as a run ID.
The fixture does not contain real account, session or provider IDs.

The recorder runs the production payer queue, SQLite writer and turn event builder
with synthetic input. To recapture to a separate file from the checkout root:

```sh
THALAMUS_PAYER_RUNS_SAMPLE="$PWD/target/payer-turns-recorded.json" \
  cargo test -p thalamus-harness-module --features test-support --lib \
  payer_runs_sample_records_head_and_worker_rows_with_their_turn_events
```

Without the environment variable, the test compares the recording with this fixture.
Verify the checked-in files with `sha256sum -c SHA256SUMS` from this directory.
