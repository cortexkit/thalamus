# Late-result bus health, version 1

`health.json` is the `components.late_results` object returned by
`Health::report()`. Its readers are the daemon's module health-check consumer and
operators or monitoring clients reading the harness module's health metrics.
No provider feed entry, result body, or session notice format changes here.

The sample records two valid bus wakes from tool provider `aft` with no available
provider route.
The provider's event counter survives recreation of its feed reader, while its
read counter remains zero. Event counts include duplicate wakes; read counts
count feed-page read attempts, whether successful or not. Counters cover the
current module process, not its lifetime across restarts.

The sample was recorded on the Linux builder from source commit
`5233ae51956724bfaf5ba2c88020a61a06a9c675`, not assembled by hand:

```sh
THALAMUS_RECORD_DIR=$PWD/crates/thalamus-harness-module/test-vectors/late-results-bus-v1 \
  cargo test --locked -p thalamus-harness-module --features test-support --lib \
  native_tools::call_yield_tests::late_bus_tests::late_bus_health_counts_events_even_without_a_route_and_logs_first_reader_once \
  -- --exact
```

Run that command only on the build server. The test captures the health component
from the actual report and writes it as pretty JSON with a trailing newline.
`SHA256SUMS` covers the recorded JSON and this README.

The bus reader is deliberately not started in production. Its event decoder and
feed-intake paths are tested in memory; activation requires upgrading to the
bus-client reader transport that uses the reader-token subjects permitted by the
live broker. Existing production feed polling therefore remains the delivery
path for now.
