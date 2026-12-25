# Antigravity call identity samples v1

These are `llm-runner/v1` reply bodies read from one Antigravity chat on the session
owner's `antigravity` binding, after Antigravity declared `call_identity`. The chat
has two turns with the same prompt. In each, the agent calls the plan tool `echo`
through the module's MCP server. The provider answers the first call and fails the
second (`isError`). The recorder calls the runner's dispatcher and its subscription
and pretty-prints the answers without changing the values.

| File | Request | What it shows |
| --- | --- | --- |
| `role-describe.json` | `role.describe {}` | The Antigravity route declares `call_identity` beside `history_display` and `read_display_facts`. |
| `session-read.json` | `session.read {"include_display_facts":true}` | Each model step's `tool_times` item carries `call_key`, `schema_pin`, `started_at` and `finished_at`. The `tool_calls` attribution names the same `call_key`. |
| `session-history.json` | `session.history {"form":"display"}` | Each display `tool_call` part carries the same `call_key`, `schema_pin` and times. |
| `live-tool-frames.json` | `session.subscribe {"from":"start"}` | The `tool_started` and `tool_finished` frames of both calls, as served to a subscription that followed both turns. The answered call finishes `ok` and the failed call finishes `error`. Each frame carries the call's `call_key` and `schema_pin`. A start carries `started_at` and a finish carries `finished_at`. |

A call's key is `<step id>/<call id>`. The step id is the agent's journal step that
made the call (`step-<n>`), and the call id is the model's id for the call. The schema
pin is the one the module's MCP lane recorded when it dispatched the call. The times
are the lane's records of that dispatch and of the provider's answer, in Unix
milliseconds. They are copied from those records and never taken from another clock.
The four surfaces serve the same values for a call. Neither the served step bodies nor
their digests carry them, and the gateway never forwards them to the model.

## Provenance

Recorded on Linux with the pinned Google Antigravity agent 1.5.29, fetched and
verified by `probes/antigravity-linux/fetch.sh`. The real agent talks only to the
loopback Cloud Code stand-in in `probes/antigravity-linux/stand-in.py`. It receives
no Google credentials. The test's fake tool provider answers `echo`. The bodies keep
the run's generated IDs, times and digests, so a new recording need not have
identical bytes.

To record again, fetch, verify and extract the agent on Linux. Export
`THALAMUS_ANTIGRAVITY_BIN` with the absolute path to the executable. From the
repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
printf '[profile.default]\nslow-timeout = { period = "90s", terminate-after = 2 }\n' > "$out/nextest.toml"
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_CALL_IDENTITY_V1="$out/bodies" \
  cargo nextest run --locked --config-file "$out/nextest.toml" -p thalamus-harness-module \
    --features test-support --lib --run-ignored only \
    -E 'test(=antigravity::host::tests_real::call_identity::real_antigravity_serves_each_calls_identity_and_times)'
```

The recorder requires a new output directory. To verify the samples, run
`sha256sum -c SHA256SUMS` from this sample directory.
