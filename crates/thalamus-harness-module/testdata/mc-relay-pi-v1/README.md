# MC Pi relay vectors

`relay-pi-v1.json` is Magic Context's unmodified Pi fixture from commit
`f76234b8b362d3f1ee10850f754020ab991d62e9`
(`packages/plugin/src/hooks/magic-context/host-runner/conformance/vectors/relay-pi-v1.json`),
whose six existing cases are byte-identical to the previous pin;
a seventh case deletes one Pi conversation's provider state, then checks that a
subsequent step is refused with `provider_conversation_missing`;
schema `mc-relay-pi/v1`, generator 1. SHA256:
`2bb78afbf8212af012e16cfd7eb41020457e07ee4630ec00e03a59e861522c8d`, 64,895 bytes. The
Rust test checks both before parsing.

Its seven cases are one ordered session against one MC store, so `pi::mc_tests` replays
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
