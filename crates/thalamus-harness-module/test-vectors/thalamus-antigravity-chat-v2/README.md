# Antigravity chat reader samples v2

These are `llm-runner/v1` reply bodies read from the same chat on the session
owner's `antigravity` binding. The recorder calls the runner's dispatcher and
pretty-prints its JSON answers without changing the values.

| File | Request | What it shows |
| --- | --- | --- |
| `role-describe.json` | `role.describe {}` | The Antigravity route advertises `history_display` and `read_display_facts`. |
| `session-head.json` | `session.head {}` | The chat's head after the turn completes. |
| `session-read.json` | `session.read {"include_display_facts":true}` | Stored journal steps with opt-in facts beside the bodies. |
| `session-history.json` | `session.history {"form":"display"}` | The same steps in display form, including the tool call and result. |

The display rows use `gemini-steps`, the shared runner contract's projection
for Antigravity journal steps. The v1 samples retain the default raw pages.
The `form` selector belongs to `session.history`; `session.read` still refuses it.

## Provenance

Recorded on Linux with the pinned Google Antigravity agent 1.5.29, fetched and
verified by `probes/antigravity-linux/fetch.sh`. The real agent talks only to the
loopback Cloud Code stand-in in `probes/antigravity-linux/stand-in.py`; it receives
no Google credentials. The test's fake tool provider answers `echo`. The
bodies retain the run's generated IDs, times and digests, so a new recording
need not have identical bytes.

This recording has no checkpoint: the loopback Cloud Code stand-in did not
elicit one from the agent. The runner's unit test covers checkpoint projection
separately using the contract's explicitly synthetic checkpoint example. A
recorded checkpoint appears as a system note, not as the person's or the model's
words.

To record again, fetch, verify and extract the agent on Linux. Export
`THALAMUS_ANTIGRAVITY_BIN` with the absolute path to the executable. From the
repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
printf '[profile.default]\nslow-timeout = { period = "90s", terminate-after = 2 }\n' > "$out/nextest.toml"
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_CHAT_V2="$out/bodies" \
  cargo nextest run --locked --config-file "$out/nextest.toml" -p thalamus-harness-module \
    --features test-support --lib --run-ignored only \
    -E 'test(=antigravity::host::tests_real::real_antigravity_records_chat_reader_pages)'
```

The recorder requires a new output directory. To verify the samples, run
`sha256sum -c SHA256SUMS` from this sample directory.
