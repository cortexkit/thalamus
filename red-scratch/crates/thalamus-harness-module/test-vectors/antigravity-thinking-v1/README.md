# Antigravity: a reply with the model's thinking

One reader subscribes before the first prompt, follows two turns and then reads the chat. In the
second turn the model thinks before it speaks and calls a tool. All three ways to read that reply
show the same thinking:

- Live, as `reasoning_delta` events of the part `thought`. Put together, their `delta`s are the
  stored words.
- On `session.read` with `include_display_facts`, beside the message, as
  `display_reasoning: [{"part": "thought", "before": 0, "text": …}]`. The `message` itself has no
  thinking.
- On `session.history` with `form: "display"`, as the row's first part, of the type `reasoning`.
  The other parts keep their names, and the row's `text` is the answer alone.

A read that doesn't ask for display facts answers without the thinking.

| File stem | What it shows |
| --- | --- |
| `role-describe` | What the runner declares. The thinking has no capability group of its own. |
| `session-subscribe-two-turns` | The whole feed of both turns, from one subscription. |
| `session-read-facts` | The chat afterwards: `session.read` with `include_display_facts`. |
| `session-history-display` | The same chat as display rows. |

The subscription has no acknowledgement, so its reply file is an array of all STREAM_DATA
bodies in arrival order, until the feed went quiet after the second run. All pairs were read
over the module's wire loop as the reader `occipital`.

Pictures aren't in this set: this runner doesn't declare `media_refs` for Antigravity.

## Re-record on Linux

The recorder uses a real Antigravity agent (1.6.1 for this set), the loopback model in
`probes/antigravity-linux/stand-in.py` and a fake `echo` provider. All words are made up. No
Google account or external model is used. The module generates the ids and times, so
re-recorded bytes need not match.

Fetch the agent with `bash probes/antigravity/fetch.sh linux-x64 <folder>`, unpack it on an
offline Linux builder and set `THALAMUS_ANTIGRAVITY_BIN` to the absolute path of the
executable. From the repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_WORDS="$out/samples" \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only \
    -E 'test(=antigravity::host::tests_real::parity::words::real_antigravity_records_two_turns_for_a_reader)'
```

The output folder must not exist yet. Check the set with `sha256sum -c SHA256SUMS` from its
folder.
