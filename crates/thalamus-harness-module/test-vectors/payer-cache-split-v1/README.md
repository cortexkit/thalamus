# Payer cache-write lifetime rows, version 1

Whole `payer_record` rows recorded by the intake code in commit
`47a22611843e523fb37d0f4ffd5565594caa89c7`, using only synthetic billing reports,
session ids, credential ids and account references. No live store or login was used.

- `split.json`: both lifetime parts reported (8192 five-minute tokens, 16384 one-hour tokens); `usage_json` is exactly the two-key JSON text.
- `total-only.json`: only the 24576-token cache-write total reported; `usage_json` is SQL NULL, represented as JSON `null`.
- `one-part-only.json`: the total and only the five-minute part reported; `usage_json` stays SQL NULL rather than inferring the one-hour part.

The pin test feeds these primary reports through `Report::read` and the real runner
store's billing intake, matches an OpenCode transcript step, drains the payer outbox
into a real temporary payer store, and reads every stored column back with SQL.
The rows include the store-assigned `seq` and deterministic `recorded_at_ms` values;
`usage_json` remains a string or `null`, matching the SQLite TEXT column.
The JSON files are pretty-printed without trailing newlines. `SHA256SUMS` covers
their exact bytes, not this README, and is also checked by the pin test.

Run the pin test on the Linux build server:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib \
  runner::store::payer_queue::tests::payer_cache_split_vectors_are_recorded_through_the_real_intake -- --exact
```

To record a new sample set, set `THALAMUS_WRITE_PAYER_CACHE_SPLIT_VECTORS=1` on
that command and return the three JSON files and `SHA256SUMS` from the server.
Published samples are immutable: publish an intentional change in a new versioned
folder instead of rewriting this one.
