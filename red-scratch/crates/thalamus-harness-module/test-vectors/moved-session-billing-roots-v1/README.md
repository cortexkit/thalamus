# Billing roots for received sessions (v1)

Each JSON file is a version-1 roots document with one destination entry from a
successful agent-data move. The tests drive the pinned Pi 1.10.0, Claude Code
2.1.346 and OpenCode 2.5.1 hosts against loopback model fixtures, using the
ordinary receive, adoption and billing paths. The recording keeps only the
moved entry and substitutes example paths and session identifiers. It contains
no journal or message contents. The numerical cutoffs are as published.

- `pi-roots.json` and `claude-code-roots.json`: skip a journal line when its
  starting byte offset is **less than** `imported_through_bytes`. A line
  starting at the cutoff is not copied history. Pi's cutoff includes the
  destination's rewritten working-directory header.
- `opencode2-roots.json`: bill assistant rows with `seq` **greater than**
  `imported_through_seq` in the shared store.

The optional members are absent on ordinary sessions. The format version does
not change. Check these samples with Astrocyte before deploying a writer that
emits the new member.

To record a new sample set, set up the pinned hosts and the holder image with
`test-support`, set `THALAMUS_TEST_MOVE_BILLING_SAMPLES_DIR` to a new scratch
directory, then run the three ignored tests matching
`real_.*_move_with_registered_name_preserves_next_request`. Each test checks
the cutoff against the actual installed journal or OpenCode message sequence.
Check the published files from this directory with `sha256sum -c SHA256SUMS`.
