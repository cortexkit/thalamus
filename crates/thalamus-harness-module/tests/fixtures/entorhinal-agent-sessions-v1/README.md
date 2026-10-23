# Entorhinal session lookup samples

These three files are byte-for-byte copies of Entorhinal's published
`test-vectors/agent-sessions-v1/` samples at commit
`7947b7cac9c96b6d114d669f517a4f1cfd02634e` (session lookup operations
introduced in 0.1.41; network history in 0.1.42). Success replies include the
`result` envelope; missing registrations carry `code: "not_found"`.

`resolve::tests::published_lookup_samples_decode_and_keep_their_checksums`
decodes every reply and pins the published SHA-256 hashes below. The legacy
samples use Pi/OpenCode bindings; Broca tests use the same wire shape with
Broca session identities.

| File | SHA-256 |
| --- | --- |
| `session-for-runner.json` | `b62878e6c91d98cc81ff0f993205edd4a88b5eaf49d649bab81feca02696203e` |
| `for-session.json` | `dd41914934a9b85b35670a815bef17de84752d8da7d05a1bf8833f3edbd1996b` |
| `session-for-ref.json` | `f8314b13df331e185f2c4960a314a3e8fac97af5d8e9904150ba024973fbb69a` |

The following files are byte-for-byte copies from Entorhinal commit `54c22cc`
(0.1.44). They publish held-session placement and open-session pagination.
`resolve::tests::published_placement_samples_keep_their_checksums` pins their
hashes; app-reader tests adapt the listed session bindings to the resolver's
runner and legacy reference reply envelopes.

| File | SHA-256 |
| --- | --- |
| `sessions-held-on.json` | `17df474000ecbd7c148a30c358b101cb947919073159f7f2941fff369b19e174` |
| `sessions-open.json` | `01d785e934526b457d9f958ac94d8a0829526729e0f418e114ea8faab3a86af7` |
