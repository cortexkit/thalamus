# Merging the per-step managed-system check into the real-MC Pi probe

`managed_system.py` is independent of the probe's process and harness helpers. It accepts the
**mock provider's recorded request body**, MC's prepared-prompt SHA-256 for that step, and an
optional parsed refusal diagnostic. It returns `status: managed|refused|unmanaged`, with the
actual block digest(s), expected digest or refusal evidence. For multiple provider text blocks,
exactly one block must match the prepared digest. It never treats missing traffic alone as refusal,
and a diagnostic cannot excuse a request that was actually submitted.

In `magic-context-live.py`, import `check_managed_system` from `managed_system`. In the per-turn
assertion, immediately after waiting for settlement and collecting the mock provider's requests:

1. Pair **each model step**, including both requests in a tool turn, with its preparation
   digest. Record the digest returned by the real adapter's `systemPrompt` call at
   `before_agent_start`; do not derive the expected digest from the provider request or from
   `checkSystemPrompt.expectedDigest`/`blockDigests`. Tool-loop steps reuse that run's preparation digest.
   An instrumentation wrapper may record the result but must pass the original live Pi event,
   options and renderer through unchanged and must not reimplement composition.
2. For each managed step, call
   `result = check_managed_system(recorded_request["body"], prepared_digest)` and require
   `result["status"] == "managed"`. Save `result` with the step ID in
   `THALAMUS_MC_PI_RELAY_EVIDENCE`. The full provider request is the input, not the extension's
   earlier `before_provider_request` observation.
3. For the deliberately unmanaged turn, arrange a one-space mutation **after preparation** but
   **before this extension's dispatch check**. Capture the stderr offset and provider-request
   count before that turn. After settlement require zero **new** provider requests, parse this
   turn's `THALAMUS_MODEL_SEND_REFUSED` diagnostic, then call
   `check_managed_system(None, prepared_digest, refusal=diagnostic)`. Require `status ==
   "refused"` and `evidence.reason == "system_prompt_modified"`. No request plus no diagnostic
   is `unmanaged`, not success. Restore the mutation before the next managed turn.
4. Preserve the existing relay, receipt, marker and provider-meter assertions. The helper adds
   an independent wire comparison; it does not replace any harness success criteria.

Unit gate (Linux or Mac, no Pi/MC/service needed):

```sh
python3 --version
python3 -m unittest discover -s probes/pi -p test_managed_system.py -v
```

## Mac live commands

Existing stand-in test, runnable before the real-MC probe merge:

```sh
THALAMUS_PI_BIN="$HOME/.cache/thalamus-pi-1.3.0/node_modules/.bin/pi" \
  cargo test --locked -p thalamus-harness-module --lib -- \
  --ignored --exact opencode::tests::lanes::real_pi_magic_context_lane --nocapture
```

Once `probes/pi/magic-context-live.py` and its Rust entry point described below are available,
run this on the Mac, not the Linux runner. All ten
variables must point at isolated staged fixtures/binaries; `THALAMUS_MC_PI_HOST_RUNNER` is
`<MC checkout>/packages/pi-plugin/dist/host-runner.js` built at
`41a427a7d87aa2a846863ac9bb8a802dd2e787e9`, and `THALAMUS_MC_BIN` is its staged `ckdev-mc`.
`THALAMUS_MC_SHA256` is the independently recorded executable checksum, not a digest computed
from the executable being verified. Store the evidence outside `target/` or other build caches.

```sh
: "${THALAMUS_MC_PI_HOST_RUNNER:?}" "${THALAMUS_MC_BIN:?}" "${THALAMUS_MC_SHA256:?}" \
  "${THALAMUS_MC_CONTEXT_FIXTURE:?}" "${THALAMUS_PI_BIN:?}" \
  "${THALAMUS_SUBCONSCIOUS_ROOT:?}" "${THALAMUS_SUBC_BIN:?}" \
  "${THALAMUS_HARNESS_BIN:?}" "${THALAMUS_SCOPE_FIXTURE_BIN:?}" \
  "${THALAMUS_MC_PI_RELAY_EVIDENCE:?}"
cargo test --locked -p thalamus-harness-module --lib -- \
  --ignored --exact pi::mc_tests::real_pi_module_magic_context_lane --nocapture
```

This helper does not create `magic-context-live.py` or its
`pi::mc_tests::real_pi_module_magic_context_lane` entry point in
`crates/thalamus-harness-module/src/pi_mc_tests.rs`. Check that the Python file exists and that
`cargo test --locked -p thalamus-harness-module --lib -- --list` names that exact test before
running the second command: a zero-test run would provide no evidence.
