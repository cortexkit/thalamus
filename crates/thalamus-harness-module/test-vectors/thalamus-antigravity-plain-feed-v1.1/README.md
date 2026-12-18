# Antigravity plain chat feed v1.1

Chat Views (Occipital) asks for ordered reply blocks only when the bound route's
`role.describe` declares `block_order`. The OpenCode 2 comparison declares it;
Antigravity does not. A request for ordering on Antigravity gets an
`invalid_params` error. The same reader can omit `block_order` to follow the
turn as a plain feed.

Each pair contains the request and response JSON bodies as served by the module's
wire loop. Unary successes retain the `result` envelope. The subscription error
is the ERROR body; the successful subscription has no acknowledgement, and its
reply file is an array of all STREAM_DATA bodies in arrival order, including
send and delivery state changes as well as display events. The subscription
stays open after the turn; recording stops once the run has finished and the
feed goes quiet. The transport headers and setup calls are not included.

| File stem | What it shows |
| --- | --- |
| `antigravity-role-describe` | The Antigravity route does not declare `block_order`. |
| `opencode2-role-describe` | The OpenCode 2 route declares `block_order`; no real OpenCode process is used. |
| `ordered-subscribe` | The refusal for `session.subscribe` with `block_order: true`. |
| `plain-subscribe` | The live turn with streamed text, tool start and finish, and run lifecycle events. |
| `session-history-display` | The stored display page after the turn, requested with `{"form":"display"}`. |

The [v1 recording](../thalamus-antigravity-plain-feed-v1/) shows the tool call
only in history. The `mid` of each live text delta matches its stored assistant
row. The `tool_started` and `tool_finished` controls carry that same assistant
`mid`, and their `tool_call_id` and `call_key` match the stored display call.
The start and the display page both use the plan name `echo`; the finish
reports `ok` and the byte length of the stored echo result. The recorder does
not fill in any missing live events.

Neither `session.read` nor `session.history` serves an in-progress assistant
step from the live turn. The host indexes a model step only when its journal
status is terminal: `DONE` (3), `INVALID` (4), `CLEARED` (5), `CANCELED` (6),
`ERROR` (7), or `INTERRUPTED` (12). A successful final reply is indexed after
the remaining ACP text updates have drained. The recorder reads both raw pages
during the turn and checks that every assistant row it sees is a completed
step (`DONE` in this successful turn).

## Re-record on Linux

The recorder uses the real Antigravity 1.5.29 agent, the loopback Cloud Code
model in `probes/antigravity-linux/stand-in.py`, and a fake `echo` provider. The
recorder's session plan names `occipital` as a reader, and a separate owner sends
the synthetic prompt. No Google account or external model is used. The module
generates the IDs and times, so re-recorded bytes need not match.

Fetch and verify the archive with `bash probes/antigravity-linux/fetch.sh <destination>`.
Extract it on an offline Linux builder and set `THALAMUS_ANTIGRAVITY_BIN` to the
absolute path to the extracted `antigravity` executable. From the repository root:

```sh
unset THALAMUS_TEST_BLOCK_ORDER
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
printf '[profile.default]\nslow-timeout = { period = "90s", terminate-after = 2 }\n' > "$out/nextest.toml"
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_PLAIN_FEED="$out/samples" \
  cargo nextest run --locked --config-file "$out/nextest.toml" -p thalamus-harness-module \
    --features test-support --lib --run-ignored only \
    -E 'test(=antigravity::host::tests_real::plain_feed::real_antigravity_records_plain_feed)'
```

The output directory must not already exist. Verify the complete set with
`sha256sum -c SHA256SUMS` from the sample directory.
