# MC Pi relay vectors

`relay-pi-v1.json` is Magic Context's unmodified Pi fixture from commit
`b058b08e38099ff80c4076309d3ee5c50407be37`
(`packages/plugin/src/hooks/magic-context/host-runner/conformance/vectors/relay-pi-v1.json`),
byte-identical to the copy at the previous pin
`47d0352353a04be150981f23aa2bfdebc7d0fb7d`;
schema `mc-relay-pi/v1`, generator 1. SHA256:
`2516c1de5137a011cd1fbc71ab1995e7f09575dc47e9e4f9f762cf21000baca1`, 52,628 bytes. The
Rust test checks both before parsing.

Its six cases are one ordered session against one MC store, so `pi::mc_tests` replays
them in file order through one relay session: every action is classified, and all 17
recorded exchanges go through the module's HTTP relay endpoint and relay session to a
fake MC that answers from the recorded bytes. Each request must reach MC and each
answer must come back byte for byte. The recorded `{"oracle_error": ...}` answer
(`authority_seq_mismatch`) is MC's own error and comes back as one
(`x-thalamus-mc-source: module`), unchanged; the one `timeout` delivery fails as the
relay's `deadline` and its late answer is never awaited.

The `expected` blocks are the adapter's own results (receipts, returned-message
digests); the module is opaque transport, so it classifies them without
interpreting them. The extension's adapter path is tested in
`pi-extension/thalamus/test/magic-context.test.mjs`.
