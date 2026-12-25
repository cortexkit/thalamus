# Thalamus declared block order v2

Each host has a `*-role.describe.json` reply declaring `block_order` and a
`*-session.read.json` page containing one ordered assistant entry. The read
requests display facts, including the entry's `part_orders`, and limits the
page to the assistant entry. The prompt and host's system instructions are
left out. Its text and tool call are scripted; it contains no account or
conversation from outside the fixture.

These recordings were made with the runner that serves stored messages without
announced block starts as unordered. These samples cover the ordered side of
that rule: the recorded assistant entry still has its announced orders.
The recorded build was `a7a08934edcf514408714b4a107a7c72c8b710be`.

The probe uses a private pinned daemon, llm-runner 0.10.30, and conformance kit
0.19.31. The pinned hosts are OpenCode 2.5.1, Pi 1.10.0, and Claude Code 2.1.347
(the checked-in Linux fetcher's default at capture time).
It records replies from the shipping configuration, leaving
`THALAMUS_TEST_BLOCK_ORDER` unset. `SHA256SUMS` covers the recordings and this
README.

Use the [conformance probe's pinned daemon and Linux setup](../../../../probes/harness-llm-runner-conformance/README.md).
Run once for each `KIT_HOST` (`opencode2`, `pi`, `claude-code`):

```sh
unset THALAMUS_TEST_BLOCK_ORDER
KIT_HOST=pi KIT_CASES=block_order_storage \
  KIT_BLOCK_ORDER_DECLARED_CAPTURE="$PWD/target/block-order-declared" \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh
```
