# Compaction Setup detected causes

These are the full request bodies handed to a recording compaction route by the
runner's first step, with a fixed transcript and clock. The recording provider
omits statement-order support to keep the body reproducible (the epoch would
otherwise be randomly minted). Each file ends with a newline for display; that
newline is not part of the request body.

- `before.json`: production serialization at `7ed8dfb2c0bfd74b86d2f752be36c4e9c1ab1d93`, exercised by the regression with no production fix.
- `after.json`: serialization with the corrected detections. The only body change is removal of `account_change`: the runner doesn't know the account that will serve a request while it is planning that request. Providers with proven cache expiry still see `cache_expired`.

Run `cargo test --locked -p thalamus-harness-module --features test-support --lib setup_only_advertises_detectable_ride_causes -- --nocapture` to compare the runner's live Setup serialization with `after.json` and print it. Check this directory with `sha256sum -c SHA256SUMS`.
