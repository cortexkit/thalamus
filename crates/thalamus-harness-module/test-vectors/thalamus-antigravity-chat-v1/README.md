# Antigravity chat reader samples v1

These are `llm-runner/v1` reply bodies read on the session owner's `antigravity`
binding after one completed turn. The recorder calls the runner's dispatcher,
so these files contain the JSON answers, not the transport envelope. They are
pretty-printed without changing any JSON values.

| File | Request | What it shows |
| --- | --- | --- |
| `role-describe.json` | `role.describe {}` | The Antigravity route's operations and capabilities. |
| `session-head.json` | `session.head {}` | The same session's head after the turn completes. |
| `session-read.json` | `session.read {}` | The default transcript page. |
| `session-history.json` | `session.history {}` | The default history page for the same turn. |

The two pages contain the person's synthetic message, assistant text, a plan
tool call (`mcp_thalamus_echo`) and its result, and the final assistant reply.
`session.read` refuses `{"form":"display"}`: `form` belongs to `session.history`.
Antigravity does not advertise `history_display` or `read_display_facts`, so
there is no advertised display projection for Chat Views to use on this route.

## Provenance

Recorded on Linux with Google's Antigravity agent 1.5.29, fetched and verified
by `probes/antigravity-linux/fetch.sh`, from Thalamus base
`070ee42df6d3b65bd8a4dec2a7d6fa74bd255447` with the test-only recorder added.
`probes/antigravity-linux/stand-in.py` provides the loopback Cloud Code replies;
the agent runs the turn with no Google credentials. A fake tool provider in the
recorder's test setup supplies `echo`. The bodies retain the run's generated
IDs, times and digests, so a new recording need not have identical bytes.

To record again, fetch and verify the archive with the script above, then
extract it on Linux. Export `THALAMUS_ANTIGRAVITY_BIN` with the absolute path
to the extracted `antigravity` executable. From the repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
printf '[profile.default]\nslow-timeout = { period = "90s", terminate-after = 2 }\n' > "$out/nextest.toml"
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_CHAT="$out/bodies" \
  cargo nextest run --locked --config-file "$out/nextest.toml" -p thalamus-harness-module \
    --features test-support --lib --run-ignored only \
    -E 'test(=antigravity::host::tests_real::real_antigravity_records_chat_reader_pages)'
```

The recorder requires a new output directory. To verify the published files,
run `sha256sum -c SHA256SUMS` from this sample directory.
