# `role.describe` for OpenCode 2

New in v5.12, against v5.10: the format names `record-fields/v22` to `v39` among those that
the module's own store and Model Runner's can be read in. Model Runner 0.4.305 writes them.
What the module writes has stayed the same.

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
