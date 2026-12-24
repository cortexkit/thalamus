# Antigravity: the blocks of a reply in the order the model wrote them

Antigravity now declares `block_order`, as the other three harnesses do. Two readers follow the
same three turns. One asked for the order (`block_order: true`), the other didn't. Recorded
against the real Antigravity agent 1.6.1 on Linux with a stand-in model and a stand-in tool. All
words are made up. Each pair holds the request and response JSON bodies as the module's wire loop
served them.

| File stem | What it shows |
| --- | --- |
| `role-describe` | `block_order` is declared. |
| `ordered-subscribe` | The feed of the reader that asked for the order. |
| `plain-subscribe` | The feed of the other one: the same words and events, without `block_started` and `order`. |
| `session-read-facts` | The chat afterwards, with `include_display_facts`: `part_orders` and `display_reasoning`. |
| `session-history-display` | The same chat as display rows. |

A subscription has no acknowledgement, so its reply file is an array of all STREAM_DATA bodies in
arrival order, until the feed went quiet after the last run.

The three turns:

1. The model speaks, calls a tool, and speaks again.
2. It thinks, speaks and calls. Then it speaks without thinking.
3. It thinks, speaks, calls, and goes on speaking in the same reply. The agent stores all words of
   a reply as one text before its calls, so the later words belong to the block that began before
   the call.

What a reader of this harness should know:

- **The thinking is a block of its own, and its place stays empty in `part_orders`.** Live it is
  announced as `block_started {order, kind: "reasoning"}`, and its deltas have the part
  `thought`. The stored message doesn't hold it, so `part_orders` starts at 1 there. That is the
  hole which the contract allows. `display_reasoning` and the display row name the same block by
  the same part, `thought`, in front of part 0. So a reader keeps the block it has drawn, and
  doesn't take the empty place for a block that was dropped.
- **`part` and `order` are two numbers here.** After thinking, the words have `part: "0"` and
  `order: 1`. On the other harnesses the two happen to be equal in many replies.
- **A call is announced when its reply is stored,** right before the reply's `message_started`,
  with its id and name. The agent runs it only after that.
- **Blocks come before `message_started`,** because the agent stores a reply when it is complete.

`SHA256SUMS` covers every other file here.

## Re-record on Linux

Fetch the agent with `bash probes/antigravity/fetch.sh linux-x64 <folder>`, unpack it on an
offline Linux builder and set `THALAMUS_ANTIGRAVITY_BIN` to the absolute path of the executable.
From the repository root:

```sh
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
out=$(mktemp -d)
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
THALAMUS_RECORD_ANTIGRAVITY_ORDERED_FEED="$out/samples" \
  cargo nextest run --locked -p thalamus-harness-module --features test-support --lib \
    --run-ignored only \
    -E 'test(=antigravity::host::tests_real::ordered_feed::real_antigravity_ordered_feed_keeps_the_models_order)'
```

The output folder must not exist yet. Check the set with `sha256sum -c SHA256SUMS` from its
folder.
