# Gateway test data

## `role-describe-compaction-provider.json`: a converted stand-in

The gateway's reminder tests, and the `cc_step_replay` probe's reminder mode
(`probes/cc_step_replay/src/bin/fake-async-provider.rs`), need Magic Context's
`role.describe` answer with its reminder-template catalog. The only real one we
hold is a capture from ck-mc 0.49.11, which speaks llm-runner 0.3:
`role-describe-compaction-provider.ck-mc-0.3.json`, SHA-256
`b67bc15512dffe02a7f1273b9cd01ea47469c86dae97f3c350c33681311228ac`.

llm-runner 0.4.0 no longer decodes that catalog. A template slot that named a
tag number (`{"type": "tag"}`) is now spelled `{"type": "part_tag"}` and takes a
`{mid, part}` value instead of `§N§`, and every affected template's
`template_digest` changes with the spelling.

`role-describe-compaction-provider.json` is therefore a **mechanical conversion**
of that capture, not something ck-mc produced. The conversion respells each `tag`
slot as `part_tag` and recomputes each declared digest with llm-runner 0.4.0's own
`delivery_order::template_digest`. It changes nothing else: template ids and texts,
the other slots, delivery modes and every other describe member keep their
captured values.

- The conversion is `reminder_fixture_conversion.rs`. Regenerate the file with
  `cargo run -p thalamus-module --example convert-reminder-fixture`, which prints
  both files' SHA-256.
- The unit test
  `reminders::tests::reminder_fixture_is_the_mechanical_conversion_of_the_ck_mc_capture`
  pins the capture's SHA-256 and checks that the committed file equals the
  conversion's output, so the two cannot drift apart.

**Replace it with ck-mc's real 0.4.0 describe when that build is available.** The
swap is a gate before the gateway goes live. If the tests fail against the real
catalog, that is a finding about the gateway or the catalog, not a reason to
adjust the real file.
