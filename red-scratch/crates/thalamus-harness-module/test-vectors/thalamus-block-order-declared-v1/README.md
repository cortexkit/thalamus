# Thalamus declared block order v1

Each host has a `*-role.describe.json` reply declaring `block_order` and a
`*-session.read.json` page containing one ordered assistant entry. The read
opts in to display facts and limits the page to the assistant entry, leaving
out the prompt and the host's system instructions. Its text and tool call are
scripted; it contains no account or conversation from outside the fixture.

The probe uses a private pinned daemon, llm-runner 0.10.28, and conformance kit
0.19.29. The pinned hosts are OpenCode 2.5.1, Pi 1.10.0, and Claude Code 2.1.346.
It records replies that declare `block_order` without the test-only
declaration override. `SHA256SUMS` covers the recordings and this README.

To record a host from a clean checkout of the declaration change, use the
[conformance probe's pinned daemon and Linux setup](../../../../probes/harness-llm-runner-conformance/README.md).
Run once for each `KIT_HOST` (`opencode2`, `pi`, `claude-code`):

```sh
unset THALAMUS_TEST_BLOCK_ORDER
KIT_HOST=pi KIT_CASES=block_order_storage \
  KIT_BLOCK_ORDER_DECLARED_CAPTURE="$PWD/target/block-order-declared" \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh
```
