# thalamus-block-order-v1.2

Reader recordings for the `llm-runner/v1` `block_order` group, pinned to
`cortexkit-role-llm-runner` 0.10.25 and the 0.19.25 conformance kit. The
conformance probe runs stock OpenCode 2.5.1, Pi 1.10.0 and Claude Code 2.1.346
under a private daemon with a scripted loopback model and echo tool. It uses no
installed login. The test-support build advertises `block_order` when
`THALAMUS_TEST_BLOCK_ORDER=1`; the shipped declaration remains off.

This set re-records every host after the runner stopped falling back to identity
orders, withheld orders for Pi replies stored before their link, and stopped
ordering moved history. It adds one reply per host that cannot be given orders (`*-unrepairable.json`).
v1 and v1.1 are unchanged.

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
  from storage.
- The `*-unrepairable.json` recordings are separate sessions too. A test-support
  fixture (`THALAMUS_TEST_BLOCK_ORDER_MISLABEL_SESSION`) announces the session's
  first reply's block 0 as `reasoning`, while the host stores empty text there. The
  stored reply is [empty text, text, echo call]. The call keeps its announced
  order 2 and the empty text can only match the text block at order 1, so the
  stored text has no announced block that keeps the orders ascending. The runner
  then gives the reply no orders: its `read` entry has no `part_orders`, nothing
  more is announced at storage, and a mismatch is counted. A `tool_started` sent
  after storage carries no `order` (Pi, Claude Code); OpenCode 2 starts the call
  while the reply streams, so its `tool_started` carries the order announced live. A reader replaces that reply's live blocks with the stored
  parts in stored order. The session's second reply is announced normally.

The probe records the runner's wire frames unchanged. Pi's `read` records omit the
system entry with the builder's project and package paths. The remaining message
bodies, digests, IDs and cursors are not edited.

## Block coverage

The OpenCode 2 and Pi readers both see an empty text block announced at order 0
with no delta, text at order 1, and an echo tool at order 2. Both hosts keep the
empty text in the stored reply, so neither recording has a hole. OpenCode 2 also
shows a zero-input-delta tool: the tool announcement is followed by `tool_started`
with whole arguments, without a `tool_input_delta`.

Claude Code keeps the empty text in its first stored read. `claude-code.json`
records that read and the cursor replay while the echo provider is held: the tool
replays with its original order 2. After the tool returns, Claude Code rewrites the
stored reply under the same `mid` and drops the empty block.
`claude-code-after-rewrite.json` contains the later `session.read` and a replay from
a fresh cursor: at `history_version: 1` the text and call have stored keys `"0"`
and `"1"` but keep orders 1 and 2, leaving a hole at 0, and the replayed
`tool_started` still carries order 2. In `claude-code-unrepairable.json` the same
rewrite keeps the reply without orders.

## Reset coverage

The `display_reset` in `attach` is a reader attach, not a host withdrawal. No reset
was injected. As in v1.1, cancelling a response after its first words left the draft
in storage on all three pinned hosts, so the kit's `block_order_reset_and_attach`
case still reports "no unstored reset snapshot was recorded"; the
`block_order_announcements` and `block_order_storage` cases pass on all three.

## Re-recording

On Linux, use the probe's documented setup and a clean checkout with the pinned
daemon source, once per host (`KIT_HOST` = `opencode2`, `pi` or `claude-code`):

```sh
KIT_HOST=pi THALAMUS_TEST_BLOCK_ORDER=1 \
  KIT_BLOCK_ORDER_CAPTURE="$PWD/target/block-order-capture" \
  KIT_CASES=block_order_announcements,block_order_storage,block_order_reset_and_attach \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh
```

The probe writes `<host>-block_order_storage.json` (published here as
`<host>.json`), `<host>-gap.json`, `<host>-unrepairable.json` and, for Claude Code,
`claude-code-after-rewrite.json`. `SHA256SUMS` pins every other file in this
directory.
