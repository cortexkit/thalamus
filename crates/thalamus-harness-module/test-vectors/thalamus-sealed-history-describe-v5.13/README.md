# `role.describe` for OpenCode 2

New in v5.13: both what v5.11 adds (`kept_parts` and its four session operations) and what v5.12
adds (the format names `record-fields/v22` to `v39`).

To record the answer again on Linux:

```sh
mkdir -p "$PWD/target/describe"
THALAMUS_DESCRIBE_SAMPLE_DIR="$PWD/target/describe" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib \
  role_describe_advertises_sealed_history
```

Without the variable the test compares its answer with the recorded file.
Check the file with `sha256sum -c SHA256SUMS`.
