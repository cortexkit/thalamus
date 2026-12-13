# thalamus-block-order-v1.1

Reader recordings for the `llm-runner/v1` 0.10.24 `block_order` group. The
conformance probe runs stock OpenCode 2.5.1, Pi 1.10.0 and Claude Code 2.1.346
under a private daemon with a scripted loopback model and echo tool. It uses no
installed login. The test-support build advertises `block_order` when
`THALAMUS_TEST_BLOCK_ORDER=1`; the shipped declaration remains off.

This set replaces the Claude Code recordings from v1 and adds a successful
after-rewrite recording. OpenCode 2 and Pi recordings are byte-identical to v1.

## Reading the recordings

- `live` is a `session.subscribe` recording with `block_order: true`. Pi also
  requests `live_ids: true` so the reader can see the provisional message before
  storage.
- `attach` is a second subscriber's `from: "live"` snapshot while the original
  response is still in flight. Its replayed controls come before `display_reset`.
- `read` is the answer to `session.read {include_display_facts: true,
  media: "descriptors"}`. `part_orders` associates each stored part key with the
  order a reader saw announced. `part_digests` independently identifies the keys.
- `cursor_replay` starts after `cursor_from`, a durable cursor obtained from the
  stored step, and ends at the replayed `tool_started`. Its `order` is the same as
  the original call's.
- The `*-gap.json` recordings are separate sessions. A test-support fixture drops
  the live display frames as they reach the runner and marks a display gap. The real
  host still writes the reply, so the `block_started` before `message_finished` comes
  from storage. The probe records the runner's wire frames unchanged.

Pi's `read` records omit the system entry with the builder's project and package
paths. The remaining message bodies, digests, IDs and cursors are not edited.

## Block coverage

The OpenCode 2 and Pi readers both see an empty text block announced at order 0
with no delta, text at order 1, and an echo tool at order 2. Both hosts keep the
empty text in the stored reply, so neither recording has a hole. OpenCode 2 also
shows a zero-input-delta tool: the tool announcement is followed by `tool_started`
with whole arguments, without a `tool_input_delta`.

Claude Code keeps the empty text in its first stored read. `claude-code.json`
records that read and the cursor replay while the echo provider is held: the tool
replays with its original order 2. After the tool returns, Claude Code rewrites the
stored reply under the same `mid` and drops the empty block. The old subscription
ends with `subscription source changed; reattach`.

`claude-code-after-rewrite.json` contains the later `session.read` and a replay
from a fresh cursor. At `history_version: 1`, the text and call have stored keys
`"0"` and `"1"` but keep orders 1 and 2, leaving a hole at 0. The replayed
`tool_started` still carries order 2. The v1 diagnostic instead recorded identity
orders `[0, 1]` after the rewrite.

## Reset coverage

The `display_reset` in `attach` is a reader attach, not a host withdrawal. No reset
was injected. Cancelling the response after its first display words but before the
provider signalled the end of the response left the draft in storage on each of the
three pinned hosts. It therefore did not supply the
`cortexkit-role-llm-runner-conformance` 0.19.24 kit's unstored-reset observation.
Nor was a stored
reset with an in-flight reply recorded: OpenCode stores the tool reply after the
tool returns; Pi and Claude Code can store it while the tool runs, but this fixture
has no concurrent live draft to withdraw at that point. The kit requires
both reset observations as well as a live attach.

## Re-recording

On Linux, use the probe's documented setup and a clean checkout with the pinned
daemon source. Re-record the Claude Code samples with:

```sh
KIT_HOST=claude-code THALAMUS_TEST_BLOCK_ORDER=1 \
  KIT_BLOCK_ORDER_CAPTURE="$PWD/target/block-order-capture" \
  KIT_CASES=block_order_announcements,block_order_storage,block_order_reset_and_attach \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh
```

The probe writes the first Claude Code recording as `claude-code-block_order_storage.json`.
`SHA256SUMS` pins every other file in this directory.
