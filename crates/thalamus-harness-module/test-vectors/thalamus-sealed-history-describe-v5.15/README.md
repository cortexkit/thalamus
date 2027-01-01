# `role.describe` for OpenCode 2

New in v5.15: `session_outline`, what a chat holds without its words, with its operation, and
`sealed_first`, reads that take every sealed message from its files.

To record the answer again on Linux:

```sh
mkdir -p "$PWD/target/describe"
THALAMUS_DESCRIBE_SAMPLE_DIR="$PWD/target/describe" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib \
  role_describe_advertises_sealed_history
```

Without the variable the test compares its answer with the recorded file.
Check the file with `sha256sum -c SHA256SUMS`.
