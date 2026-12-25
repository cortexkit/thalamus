# Antigravity reader surfaces v3

`routing-hello-runner.json` supersedes the file of that name in
[v2](../thalamus-antigravity-surfaces-v2): Antigravity now declares `fork_answer` too, because
its chats answer side questions. Everything else in the body is the same, and the other
v2 files stay as they are. The JSON file preserves the recorded body bytes without a trailing
newline.

Its readers are the Subconscious daemon and AI Model Routing
(`manifest.role_declarations["routing/v1"].runner` from HELLO).

## Record on Linux

Record shipping HELLO without `test-support`, which adds `one_off` to Pi's capabilities.

```sh
out=$(mktemp -d)
THALAMUS_RECORD_ROUTING_RUNNER="$out" cargo test --locked -p thalamus-harness-module --lib \
  wire::routing_tests::routing_hello_runner_entry_bytes -- --exact
mv "$out/all-harnesses.json" "$out/routing-hello-runner.json"
```

Run `sha256sum -c SHA256SUMS` from this folder to verify the published bytes.
