# Gateway test data

## `role-describe-compaction-provider.ck-mc-203fea8b.json`: Magic Context's served describe

The gateway's reminder tests (`src/reminders/tests.rs`, `src/runner_read/tests.rs`),
the `cc_step_replay` probe's reminder mode
(`probes/cc_step_replay/src/bin/fake-async-provider.rs`) and the Claude Code live
reminder probe (`probes/claude-code/reminder_live_probe.mjs`) need Magic Context's
`role.describe` answer with its reminder-template catalog. This file is that answer
as the ck-mc build that ships serves it (`implementation_version` `ck-mc 0.49.13`),
speaking the 0.5 contracts: 77 reminder templates with 77 declared digests, one
`ttl_ms` of 300000, tag slots that name parts by identity (`part_tag`), and
`setup_descends_from: true`.

- **Source:** `crates/mc-module/testdata/role-describe-compaction-provider.json` in
  `cortexkit/magic-context` at commit `203fea8b8c742a824421bcbce885865caf69d7c2`.
  ck-mc's mc-module describe test keeps that file byte-identical to the answer the
  module serves.
- **Copied byte for byte:** 44,221 bytes, no trailing newline, SHA-256
  `c37fe5eca467740623122707f59780d5ff384ec02d55f07aa87daee817dec951`.
- **Verify:** `shasum -a 256 role-describe-compaction-provider.ck-mc-203fea8b.json`
  here should print that SHA-256. The unit test
  `reminders::tests::reminder_fixture_is_ck_mc_203fea8b_describe_byte_for_byte`
  pins the length and SHA-256, so an edited file fails the suite.

**Never edit this file.** Magic Context sends a new path and checksum whenever its
describe changes. Replace the whole file with the new one, rename it after the new
ck-mc commit, update the loaders above and the pinned length and SHA-256, and
update the source line here. If a test fails against the new catalog, find out
whether the gateway or the describe is wrong. Do not change the file to make the
test pass.
