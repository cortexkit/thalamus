# Antigravity reader surfaces v1

Antigravity is off by default. These samples distinguish what the shipping build
declares before it sees the deployment, what a configured OpenCode 2 route serves,
and what the session-event encoder can emit if Antigravity is enabled. The JSON
files retain the body bytes without a trailing newline.

| File | Body | Reader |
| --- | --- | --- |
| `settings-schema.json` | Control-channel `config.schema` reply. `antigravity.enabled` defaults to `false` and has `x-ck-level: "expert"`; the settings schema does not declare `antigravity.gateway`. | Subconscious daemon and desktop Settings via the config gate. |
| `settings-review-default.json` | Control-channel `config.review` reply for generation `0`, no layers and no context. | Subconscious daemon's config review and desktop approval UI. |
| `routing-hello-runner.json` | `manifest.role_declarations["routing/v1"].runner` from shipping HELLO. Includes Antigravity in `harnesses` and gives it `harness_limits.antigravity = {"capabilities":["plans"],"starts_sessions":true}` before settings are known. Byte-for-byte identical to `../routing-runner-serves-v2/all-harnesses.json`. | Subconscious daemon and AI Model Routing. |
| `role-describe-opencode2.json` | Reply to `role.describe` with `{"serves":true}` on the real OpenCode 2.5.1 route. Only OpenCode 2 is configured. `serves.harnesses` lists OpenCode 2's models and empty Pi and Claude Code lists. Antigravity is absent, not an empty list, and does not appear elsewhere in the reply. | AI Model Routing and other `llm-runner/v1` clients that discover the bound runner's capabilities. |
| `session-turn-started.json` | `turn_started` v1 body for a synthetic Antigravity session. | Astrocyte and other authorized session-event readers. |
| `session-turn-ended.json` | Matching completed `turn_ended` v1 body. | Astrocyte and other authorized session-event readers. |

`thalamus-harness/src/contract.rs` adds `HarnessIdentity::Antigravity`, the internal
host identity that Thalamus attaches to session handles. It does not add a separate
module message. `thalamus-harness/src/session_events.rs` adds `Harness::Antigravity`,
its `antigravity` wire spelling, and a mapping from the host identity. Both emitted
turn bodies now allow `"harness":"antigravity"`. The same enum is used by `idle` and
`host_exited` v1, but Thalamus does not publish those kinds. Readers can get the
exact stored event body through `events_get`, without a new reply shape.

The OpenCode route uses the catalog test from `../routing-runner-serves-v2`, with
OpenCode 2.5.1 and a loopback stand-in provider; it sends no model request. The config
gate test uses an in-memory control channel and the pinned Subconscious config
contract (`d9356efa43fb58bc63e8c8ccf60ae4a2094066a4`), not a live daemon. The turn
samples use the runner's notice builder with a fixed timestamp and a synthetic run
and session not bound to a scope owner, so `scope` is `null` in both bodies.
None of the samples contains personal data or live credentials.
See `../thalamus-antigravity-on-v1` for the opt-in billing and routing captures.

## Record on Linux

The config bodies were recorded from Thalamus commit
`9ed3f7c774c3b19e3695663fe6ff1e100269d78e`; the others were recorded from
`6c2f287f26d63f7cb4d91879b1f03a7d3b9e7024`. The shipping HELLO is recorded
without `test-support`, which adds `one_off` to Pi's declared capabilities.

```sh
out=$(mktemp -d)
THALAMUS_WRITE_SETTINGS_SCHEMA="$out/generated-settings.json" \
THALAMUS_RECORD_ANTIGRAVITY_SURFACES="$out" \
  cargo test --locked -p thalamus-harness-module --features test-support --lib -- \
    generated_schema_matches_the_committed_schema_and_subc_accepts_it \
    config_gate_schema_and_review_are_served_on_the_control_channel
cmp "$out/generated-settings.json" crates/thalamus-harness-module/settings/thalamus-harness.schema.json

THALAMUS_RECORD_ROUTING_RUNNER="$out" cargo test --locked -p thalamus-harness-module --lib \
  wire::routing_tests::routing_hello_runner_entry_bytes -- --exact
mv "$out/all-harnesses.json" "$out/routing-hello-runner.json"

bash probes/opencode-linux/fetch.sh "${TMPDIR:-/tmp}/oc2" 2.5.1
npm ci --ignore-scripts --no-audit --no-fund --cache "${TMPDIR:-/tmp}/npm-cache" \
  --prefix opencode2-plugin/thalamus
cargo build --locked -p thalamus-harness-module --features test-support --bin ck-thalamus-harness
printf '[profile.default]\nslow-timeout = { period = "45s", terminate-after = 2 }\n' > "$out/nextest.toml"
THALAMUS_RECORD_ROUTING_RUNNER="$out" \
THALAMUS_OPENCODE2_BIN="${TMPDIR:-/tmp}/oc2/opencode" \
THALAMUS_TEST_HOLDER_IMAGE="$PWD/target/debug/ck-thalamus-harness" \
  cargo nextest run --locked --config-file "$out/nextest.toml" -p thalamus-harness-module \
    --features test-support --lib --run-ignored only \
    -E 'test(=runner::tests_opencode2_real::serves::real_opencode2_serves_uses_the_catalog_and_excludes_an_unsupported_driver)'
mv "$out/describe-serves.json" "$out/role-describe-opencode2.json"

THALAMUS_RECORD_ANTIGRAVITY_SURFACES="$out" cargo test --locked -p thalamus-harness-runner --lib \
  antigravity_turn_notices_use_the_v1_harness_name
```

Run `sha256sum -c SHA256SUMS` from this folder to verify the published bytes.
