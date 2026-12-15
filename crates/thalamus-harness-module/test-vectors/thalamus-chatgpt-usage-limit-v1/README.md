# thalamus-chatgpt-usage-limit-v1

Reader fixtures for Chat Views, prefrontal and apps. These bodies were recorded
from an OpenCode 2 runner test that fed a captured OpenCode 2.5.1 session error
into a stand-in host. The request used GPT-6.3 Astra on a ChatGPT sign-in. The
test does not send anything to ChatGPT or require a sign-in.

| File | Wire body |
|---|---|
| `run-status.json` | `run.status` reply. The run ended in `error`, but `error.provider_code: "account_limit_exhausted"` and `awaits.party: "caller"` tell the caller to hold or move the work, not to treat it as spent API credit. |
| `run-finished.json` | The `event` member of the `session.subscribe` frame. `run_finished` carries `awaits`, not the complete run error. |
| `session-head.json` | `session.head` reply after the run ends. There is no separate terminal account event on the head; `last_run_error` carries `provider_code`, `limit_window` and `resets_at_ms`, and `last_run_state` carries `awaits`. |

The provider's refusal body states a weekly usage limit (`seven_day`) that
resets at `1797653100000` Unix milliseconds. The runner uses that absolute
reset, not the countdown in the body or a recheck time from routing.

To capture another copy on Linux, from the repository root:

```sh
THALAMUS_CHATGPT_USAGE_LIMIT_VECTORS="$PWD/target/chatgpt-usage-limit" \
  cargo nextest run --locked -p thalamus-harness-runner \
    -E 'test(chatgpt_usage_limit_reaches_readers_and_releases_the_admission)'
```

The run, session and incarnation IDs belong to the capture. Verify the
published files with `sha256sum -c SHA256SUMS` from this directory. Publish a new
version instead of changing these files in place.
