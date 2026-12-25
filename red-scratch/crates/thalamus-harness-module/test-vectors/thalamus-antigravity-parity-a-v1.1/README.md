# Antigravity: two turns as a reader follows them, v1.1

One reader subscribes before the first prompt, follows two turns and then reads the chat.
The other request and reply pairs of [v1](../thalamus-antigravity-parity-a-v1/) still hold.

What the apps can read from it:

- A run's `run_started` comes before its first words and before any `message_started` of the
  run. Everything of a run comes between its `run_started` and its `run_finished`.
- Put together, the `text_delta` events of a `mid` and `part` are the text of that part in the
  stored row. A reply after a tool call starts live with two line breaks, which the agent
  leaves out when it stores the reply.
- The first turn calls a tool and answers. In the second turn the model also thinks before it
  speaks. This build doesn't serve the thinking, neither live nor in the stored pages, so the
  second turn shows only its words and its tool call. A later version of this set will show
  the thinking: live as `reasoning_delta` of part `thought`, in `display_reasoning` beside the
  message on `session-read-compact`, and as the first part of the row on
  `session-history-display`.

| File stem | What it shows |
| --- | --- |
| `session-subscribe-two-turns` | The whole feed of both turns, from one subscription. |
| `session-read-compact` | The chat afterwards: `session.read` with `include_display_facts`. |
| `session-history-display` | The same chat as display rows. |

The subscription has no acknowledgement, so its reply file is an array of all STREAM_DATA
bodies in arrival order, until the feed went quiet after the second run. All pairs were read
over the module's wire loop as the reader `occipital`.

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
