# Antigravity reader surfaces v2

Antigravity remains off by default. These samples supersede the three changed bodies
in [v1](../thalamus-antigravity-surfaces-v1). The settings and OpenCode-only
`role.describe` bodies are unchanged and remain in v1. The JSON files preserve the
recorded body bytes without a trailing newline.

| File | Body | Reader |
| --- | --- | --- |
| `routing-hello-runner.json` | `manifest.role_declarations["routing/v1"].runner` from shipping HELLO. Antigravity now declares `plans`, `submit_tool`, and `final_text` before settings are known. | Subconscious daemon and AI Model Routing. |
| `session-turn-started.json` | `turn_started` v1 body for a synthetic Antigravity session admitted under a worker scope. | Spending Tracker, Astrocyte and other authorized session-event readers. |
| `session-turn-ended.json` | Matching completed `turn_ended` v1 body with the same scope. | Spending Tracker, Astrocyte and other authorized session-event readers. |

The turn recorder admits the session through the runner with a test binding's
`ScopeStamp`, just as the runner reads the daemon's scoped binding. The session's
`launch.scope` supplies the owner, reference, and epoch to both event bodies. The
IDs and fixed timestamp are synthetic; no live daemon, data, or model request is
used to record these files.

## Record on Linux

Record shipping HELLO without `test-support`, which adds `one_off` to Pi's
capabilities.

```sh
out=$(mktemp -d)
THALAMUS_RECORD_ROUTING_RUNNER="$out" cargo test --locked -p thalamus-harness-module --lib \
  wire::routing_tests::routing_hello_runner_entry_bytes -- --exact
mv "$out/all-harnesses.json" "$out/routing-hello-runner.json"
THALAMUS_RECORD_ANTIGRAVITY_SURFACES_V2="$out" cargo test --locked -p thalamus-harness-runner --lib \
  antigravity_turn_notices_carry_the_bound_scope
```

Run `sha256sum -c SHA256SUMS` from this folder to verify the published bytes.
