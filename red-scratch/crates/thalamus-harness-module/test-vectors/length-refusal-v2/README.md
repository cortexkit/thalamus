# length-refusal-v2

What Thalamus tells readers after the model provider refuses a request as too
long. The run ends `error` with `provider_code: context_overflow`; the runner
asks the compaction provider to ride `over_limit` once with the provider's
count, if known. This is not a `context_ceiling` stop, which the runner decides
before it sends the request.

Version 2 adds `awaits` to the recorded `run.status`: `party: "nobody"` and
`since_ms` set to the recorded run end. The ride requests are unchanged.
Version 1 remains unchanged.

| File | Body |
| --- | --- |
| `01-ride-after-refusal-with-count.json` | `compaction.ride` params after `prompt is too long: 213456 tokens > 200000 maximum`, with 213456 request tokens. |
| `02-ride-after-refusal-without-count.json` | The ride after `Prompt is too long`, without a token count. |
| `03-context-overflow-run-status.json` | The first run's error status, preserving the provider message, host code and HTTP 400. |

The ride is sent after the run ends; the run does not wait on it. If the ride
brings no view, the next run's first request rides `over_limit` again. If the
ride brings a view, the runner checks and applies it at the next step boundary.

The recording test uses the stand-in OpenCode 2 host and a scripted compaction
provider. To record again, set `THALAMUS_RECORD_DIR` to an output directory and
run `a_length_refusal_ends_context_overflow_and_rides_once_with_the_providers_count`.
With the variable unset, the test compares these files and `SHA256SUMS`.
