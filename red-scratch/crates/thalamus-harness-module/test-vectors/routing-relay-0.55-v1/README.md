# Auth-plugin routing relay wire captures

These specimens contain the JSON bodies the harness relay sent to a stand-in routing peer on `route.account_for` and `route.account_observe`. The peer records the requests and its observation replies in wire order. `plugin_replies` are the relay's answers to `accountFor`; `scripted_router_refusals` are the routing-side refusals the peer returned. Lifecycle-only `admission_started` observations are acknowledged by the peer but excluded from the trace. All identities are synthetic.

The first six specimens replay the host-handle calls recorded from Antigravity Auth 3.1.9 (commit `38e54db2045d18a58fbb8f058d3a208913f7f25b`, embedded common-auth 0.55.0). The recording's `SHA256SUMS` hashes to `75d3c42b5eee85fce4bca6494cf3540f53ae1c1da4ff8a29fcfeedbeadb00c7a`; see `src/runner/test-fixtures/antigravity-routing-calls-3.1.9.json` for the original call sequences. The runner fixture supplies its own session, run and transport IDs, just as a hosted session and its bridge would. The peer scripts its answers from the recording; this is not a test of routing's allocator or an upstream provider.

| Specimen | What it demonstrates |
| --- | --- |
| `01-first-placement.json` | Primary placement carries the full candidate view. |
| `02-generate-first-placement.json` | Generate and compaction placements carry the same view. |
| `03-exhausted-continue.json` | The exhausted report is sent as `account_limit_exhausted` on the original admission and answered before the next question. The follow-up is a plain `account_for`; it retains the candidates and hold cap, not the continuation evidence. |
| `04-signed-out-continue.json` | **Negative observation case.** The recorded plugin sends no sign-out report. In the companion replay an injected legacy `auth_failed` report is dropped and counted; neither trace sends a sign-out observation. The next plain ask carries only the alternate credential. |
| `05-transient-backoff.json` | With `observe_backoff`, the report reaches routing under the original admission. Without it no backoff observation is sent. |
| `06-refusals.json` | First-placement and follow-up refusals, including routing's reason and timing when supplied. |
| `07-synthetic-signed-out-no-alternate.json` | An explicit, empty candidate view from a synthetic caller reaches routing. The stand-in answers `account_unservable` / `candidates_disjoint`; the opted-in caller gets the final refusal and its reason. Common-auth 0.55.0 itself omits the view when there are no candidates, so this is not a trace of that accessor. |
| `08-synthetic-anthropic-first-placement.json` | A synthetic Anthropic placement uses the same two-account view shape as anthropic-auth 2.16.2 / common-auth 0.55.x. The peer parses the body with routing contract 0.7.36. |

Verify from this folder with `sha256sum -c SHA256SUMS`. To record fresh specimens in a writable directory, set `THALAMUS_ROUTING_RELAY_VECTORS` to that directory and run `cargo test --locked -p thalamus-harness-module --features test-support --lib relay_055:: -- --skip relay_vectors_have_checksums`. Running without the variable compares the relay output to these specimens.
