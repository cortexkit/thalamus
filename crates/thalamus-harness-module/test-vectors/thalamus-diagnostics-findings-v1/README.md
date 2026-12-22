# Thalamus `diagnostics.findings` samples (v1)

Requests and replies of the read-only query `diagnostics.findings` as the module
`thalamus-harness` serves it. The contract is the fleet's `diagnostics-findings-v1`, kept in
the repository of CortexKit's `basal` module under `test-vectors/`; `docs/module-surface.md` describes this module's checks.

| File | What it is |
|---|---|
| `request-empty.json`, `request-window.json`, `request-max-window.json` | The contract's request samples, copied unchanged: the default, a 60,000 ms and the longest look-back. |
| `reply-healthy.json` | The contract's healthy reply, copied unchanged. This module answers the same bytes at the same clock. |
| `reply-thalamus-findings.json` | This module's reply to `request-empty.json` with two stuck chats and degraded health. |

`reply-thalamus-findings.json` is the response of the module's control loop on a flow's
route, over a private test store and a stand-in host. `demo-agent`'s chat has three turns
whose model step this module refused before sending it, 67 minutes after the first
(`error`). `other-agent`'s chat has two turns that failed at the host and the provider
(`warn`). Three refused steps in a row also degrade the module's health, so that finding is
there too. The errors stored with those runs hold text, which the reply must not contain.

The replies are written as pretty JSON with a final newline; the wire uses compact JSON.
`SHA256SUMS` pins every other file in this folder. The tests in
`src/wire/diagnostics_findings/tests.rs` compare the replies to what the control loop
answers now. To print those answers for review, run from the repository root:

```sh
THALAMUS_RECORD_DIAGNOSTICS_FINDINGS=1 cargo test --locked -p thalamus-harness-module --features test-support --lib diagnostics_findings -- --nocapture
```
