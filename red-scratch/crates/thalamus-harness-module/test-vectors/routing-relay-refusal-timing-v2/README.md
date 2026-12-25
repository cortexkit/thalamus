# Routing relay refusal timing captures, v2

These specimens record a synthetic plugin's `account_for` request with `refusals: true`, the real harness relay's request to a stand-in routing peer, the peer's scripted refusal, and the relay's reply to the plugin. The peer parses the request with routing contract 0.7.36. This exercises relay translation, not routing allocation or an upstream provider. All identities and request identifiers are synthetic.

The refusal bodies are JSON frames that routing's owner captured from routing's real handler, using synthetic accounts and an injected clock. The recorder parses those byte-for-byte source frames as JSON values; the specimens serialize them as formatted JSON, so object key ordering and whitespace differ from the source frames.

| Specimen | Routing refusal | Plugin reply |
| --- | --- | --- |
| `09-pool-reserve-limited.json` | 90-second reset case, `account_pool_reserve_limited` | `account_limit_exhausted` with `resets_at_ms` only |
| `10-selection-unavailable.json` | Before the first credential listing, `account_selection_unavailable` | `account_selection_refused` with `retry_after_secs` |

The pool frame names `reset_at_ms`, routing's time to ask again, beside a later `retry_after_s` hint (150 s), so the relay passes the reset and leaves `retry_after_secs` out. The only change from v1 is that member in `09`; `10` is byte-identical. The selection frame contains both `retry_after_ms: 3000` and `retry_after_s: 3`; the relay gives the seconds field precedence. A separate synthetic test exercises rounding a milliseconds-only wait up to whole seconds; it is not presented as a routing capture.

Verify from this folder with `sha256sum -c SHA256SUMS`. To record fresh specimens in a writable directory, set `THALAMUS_ROUTING_RELAY_VECTORS` to that directory and run `cargo test --locked -p thalamus-harness-module --features test-support --lib timing_refusals_are_recorded_for_opted_in_plugins`. Running without the variable compares relay output to these specimens. Do not point the recorder at the published `routing-relay-0.55-v1` directory.
