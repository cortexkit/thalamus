# MC Pi relay vectors

`relay-pi-v1.json` is Magic Context's unmodified Pi fixture from commit
`41a427a7d87aa2a846863ac9bb8a802dd2e787e9`
(`packages/plugin/src/hooks/magic-context/host-runner/conformance/vectors/relay-pi-v1.json`),
whose first seven cases are byte-identical to the previous pin. The eighth,
`system-prompt-first-turn`, prepares twice without a receipt and compares the
prepared prompt and checks ordered provider system blocks locally, including a provider-owned block
before the managed prompt;
schema `mc-relay-pi/v1`, generator 1. SHA256:
`5b7c90f938807234713dccfbe1e54347cc186a599cbdae2e7676e27938f0f6cd`, 79,122 bytes. The
Rust test checks both before parsing.

Its eight cases are one ordered session against one MC store, so `pi::mc_tests` replays
them in file order through one relay session: every action is classified, and all 25
recorded exchanges go through the module's HTTP relay endpoint and relay session to a
fake MC that answers from the recorded bytes. Each request must reach MC and each
answer must come back byte for byte. The recorded `{"oracle_error": ...}` answers
(`authority_seq_mismatch` and `provider_conversation_missing`) are MC's own errors and come back as such
(`x-thalamus-mc-source: module`), unchanged; the one `timeout` delivery fails as the
relay's `deadline` and its late answer is never awaited.

The `expected` blocks are the adapter's own results (receipts, returned-message
digests); the module is opaque transport, so it classifies them without
interpreting them. The extension's adapter path is tested in
`pi-extension/thalamus/test/magic-context.test.mjs`.
