# Thalamus declared block order v2.1

This extends [v2](../thalamus-block-order-declared-v2), published at
`d92830e1da4dc7cf02469ec3a082897f7f3c1f1f`. The six v2 JSON files are unchanged:
each host declares `block_order` in `role.describe` and has a `session.read` page
with one ordered assistant entry.

Each new `*-history-session.read.json` is a single `session.read` page with display
facts. The older assistant reply was taken in during adoption, before the receiving
runner started a live turn. It has no `part_orders` member. The later assistant
reply came from a live send with announced block starts and has `part_orders`.
The read starts at the older assistant reply and ends at the live reply. It includes
the intervening user prompt and, on Pi, a system row naming the fixture's temporary
Linux project directory. All prompts and replies are scripted, using no account or
outside conversation.

The captures use the same private pinned daemon, llm-runner 0.10.30 and conformance
kit 0.19.31 as v2, on OpenCode 2.5.1, Pi 1.10.0 and Claude Code 2.1.347. The recorder
generates the source reply on the real host, imports the OpenCode session into the
receiving server or copies the Pi or Claude Code journal to the receiving host, and
adopts the history without copying runner data. It checks the original message ID
and the absence of `part_orders` before sending the new turn, then checks the live
block announcements against the read. The shipping configuration already declares
`block_order`; the recorder leaves the test-only declaration override
(`THALAMUS_TEST_BLOCK_ORDER`) unset.

Use a clean tracked checkout and the [conformance probe's pinned daemon and Linux setup](../../../../probes/harness-llm-runner-conformance/README.md).
Record all three hosts:

```sh
unset THALAMUS_TEST_BLOCK_ORDER
for host in opencode2 pi claude-code; do
  TMPDIR=/tmp KIT_HOST="$host" KIT_CASES=block_order_storage \
    KIT_BLOCK_ORDER_HISTORY_CAPTURE="$PWD/target/block-order-history" \
    bash probes/harness-llm-runner-conformance/filtered-kit.sh || exit
done
```

`SHA256SUMS` covers the recordings and this README.
