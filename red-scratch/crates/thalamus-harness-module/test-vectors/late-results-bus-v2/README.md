# Late-result bus health, version 2

`health.json` is the `components.late_results` object returned by
`Health::report()`. Readers are the daemon's module health-check consumer and
operators or monitoring clients reading the harness module's health metrics.
This version adds the durable reader's failure count and current failure reason;
version 1 remains unchanged beside it.

The sample records two valid bus wakes from tool provider `aft` with no provider
route available. Its event counter survives recreation of the feed reader, and
its read counter remains zero. Event counts include duplicate wakes; read counts
count feed-page read attempts. The `reader.failures` counter counts unsuccessful
bus-reader operations, and `reader.reason` is cleared by the next successful
operation. All counters cover the current module process, not earlier starts.

The sample was recorded on the Linux builder from committed source
`113541e0ef6b6f7c553959d7e16f3989c7280cc7`, not assembled by hand:

```sh
THALAMUS_RECORD_DIR=$PWD/crates/thalamus-harness-module/test-vectors/late-results-bus-v2 \
  cargo test --locked -p thalamus-harness-module --features test-support --lib \
  native_tools::call_yield_tests::late_bus_tests::late_bus_health_counts_events_even_without_a_route_and_logs_first_reader_once \
  -- --exact
```

Run that command only on the build server. The test captures this component from
the actual health report, serializing pretty JSON with a trailing newline.
`SHA256SUMS` covers the recorded JSON and this README.

Production starts the SDK reader on `m_thalamus-harness_late_results`. Connection,
binding, and delivery errors are counted, logged once per outage, and retried
with bounded exponential backoff. Provider feed polling continues independently:
before the provider's first bus wake it retains its existing cadence, and after
that wake its backstop interval is 180 seconds. An event only wakes the feed
read; the feed remains the source of result bodies and durable cursors.
