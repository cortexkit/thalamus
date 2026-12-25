# thalamus-chatgpt-usage-limit-routing-v1

Routing wire samples for a ChatGPT weekly usage limit. These bodies were recorded
from runner tests that drive routing's real relay through a stand-in routing peer.
The relay hands each body to routing as a `route.account_observe` or
`route.account_for` call; each file records that call as its op name and full body.
The tests do not send anything to ChatGPT or require a sign-in.

| File | Wire body |
|---|---|
| `account-observe-limit.json` | The `route.account_observe` request the relay sends when a run ends on the ChatGPT usage limit: the `account_limit_exhausted` observation with `limit_window: "seven_day"`, `resets_at_ms` from the refusal body, `resets_at_source: "body"`, and no `pool` or `retry_at_ms`. |
| `account-observe-run-finished.json` | The `route.account_observe` request that follows on the same admission: the `run_finished` observation releasing it. It carries the same `admission_id` as the limit and the run's `run_id`. |
| `account-for-continue.json` | The `route.account_for` request with `mode: "continue"` the relay sends when the host's auth plugin reports an exhausted 7-day window (`outcome: "exhausted"`, `window: "7d"`, with `resets_at` and `status: 429`) and then asks `accountFor` with `mode: "continue"` in the same run. Its `exhausted` member carries `limit_window: "seven_day"`, `resets_at_ms`, and `observed_at_ms`, and no `pool` or `retry_after_s`. |

The provider's refusal body states a weekly usage limit (`seven_day`) that
resets at `1797653100000` Unix milliseconds. The runner uses that absolute
reset, and the continuation carries it as `resets_at_ms`.

To capture another copy on Linux, from the repository root:

```sh
THALAMUS_CHATGPT_USAGE_LIMIT_ROUTING_VECTORS="$PWD/target/chatgpt-usage-limit-routing" \
  cargo nextest run --locked -p thalamus-harness-runner \
    -E 'test(chatgpt_usage_limit_reaches_readers_and_releases_the_admission) | test(chatgpt_seven_day_exhaustion_continues_with_a_typed_continue_ask)'
```

The run, session, admission and selection IDs belong to the capture, as do the
`observed_at_ms` and reset timestamps. The account IDs are the fixture's own
(`a`/`c`). Verify the published files with `sha256sum -c SHA256SUMS` from this
directory. Publish a new version instead of changing these files in place.
