# thalamus-block-order-v1.4

Reader recordings for the `llm-runner/v1` `block_order` group, pinned to
`cortexkit-role-llm-runner` 0.10.28 and conformance kit 0.19.29. The hosts are
OpenCode 2.5.1, Pi 1.10.0, and Claude Code 2.1.346. The probe uses a private
daemon, a scripted loopback model, and an echo tool, with no installed login.
The build declares the group itself on all three hosts; no declaration override
is needed.

## Reading the recordings

- `<host>.json` contains the live subscription, a second reader's attach before
  the model finishes, the stored read, and a cursor replay of the call. A reply
  that reaches storage before its live display finishes has no `part_orders`
  until the display can be reconciled with the stored parts.
- `<host>-gap.json` deliberately drops the host's display frames. The runner still
  stores the answer, but it does not assign orders from the parts' stored positions
  or announce replacement `block_started` frames for what the display lost.
- `<host>-unrepairable.json` announces the first live block as reasoning while
  the host stores it as empty text. A call shown before storage can keep its live order, but the
  stored blocks cannot all be matched in ascending order, so the reply has no
  `part_orders`.
- `claude-code-after-rewrite.json` records the same tool step after Claude Code
  rewrites the history and drops the step's empty text. The surviving text and
  tool retain orders 1 and 2 under the next history version.

The probe records reader frames unchanged. As in v1.3, the published Pi read
pages omit the host's system entry that names the builder's paths.
`SHA256SUMS` pins every other file in this directory. Versions v1 through v1.3
are unchanged.

## Re-recording

Use the conformance probe's pinned daemon and Linux setup. Use a clean Thalamus
checkout for Pi so its hosted extension can be matched to the build revision.
Run the main capture once for each `KIT_HOST` (`pi`, `opencode2`,
`claude-code`) with the declaration override unset. This records `<host>.json`
and, for Claude Code, `claude-code-after-rewrite.json` using the build's own
declaration:

```sh
unset THALAMUS_TEST_BLOCK_ORDER
TMPDIR=/tmp KIT_HOST=pi \
  KIT_BLOCK_ORDER_CAPTURE="$PWD/target/block-order-capture" \
  KIT_CASES=block_order_announcements,block_order_storage \
  bash probes/harness-llm-runner-conformance/filtered-kit.sh
```

The display-gap and mislabelled-block fixtures have a separate arming gate in
the probe. To record `<host>-gap.json` and `<host>-unrepairable.json`, run the
same command with `THALAMUS_TEST_BLOCK_ORDER=1` and publish only those two
files. This does not change the declaration being sampled: the build already
declares `block_order` without the override. The override arms the fault
fixtures as well in this capture run.

The probe's `<host>-block_order_storage.json` is published as `<host>.json`.
The other capture filenames are unchanged. Before publishing a Pi file, remove
the host's system entry from its `read.messages`; that entry contains the
scratch working directory and the builder's extension paths.
