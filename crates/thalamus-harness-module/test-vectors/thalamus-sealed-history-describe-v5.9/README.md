# `role.describe` for OpenCode 2

New in v5.8: the group `head_backup`: `session.head` says when a chat's new messages aren't
being backed up from this computer. Everything else is unchanged from v5.7.

`role-describe.json` names the stores and formats the module reads, and the harnesses
it can move within this runner and to or from another runner.

To record the answer again on Linux:

```sh
mkdir -p "$PWD/target/describe"
THALAMUS_DESCRIBE_SAMPLE_DIR="$PWD/target/describe" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib \
  role_describe_advertises_sealed_history
```

Without the variable the test compares its answer with the recorded file.
Check the file with `sha256sum -c SHA256SUMS`.
