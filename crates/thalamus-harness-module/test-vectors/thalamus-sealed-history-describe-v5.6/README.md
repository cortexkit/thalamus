# `role.describe` for OpenCode 2

New in v5.6: the enabled answer is the only one. Every deployment keeps sealed history.
The fields and operations are unchanged from the enabled answer in v5.5.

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
