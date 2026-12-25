# Routing head-turn request bodies, version 1

These are exact `route.account_for` parameter bodies emitted by the shared relay
in commit `c49eb16495b1273c0aa013388d178e56618f7611`. They contain only synthetic
session, model and admission identifiers. No host request or credential was copied.

- `head-admission.json`: the first account question for a head session's run.
- `head-later-question.json`: a later account question of that same run and session,
  with a different admission identifier. It still carries `head_turn: true`.
- `non-head-admission.json`: a worker session's first question. `head_turn` is absent,
  not `false`.

The head examples assume the router's `role.describe` advertises
`account_head_turn`. Without that group, a head's question also omits the member.
Only the session's daemon-stamped scope establishes head status; a fork's account
question is never marked as a head turn.

The relay already constructs its parameter object with `serde_json`; these files
are its real serialized bytes, without a trailing newline. The guard test compares
each body against `cortexkit_role_routing::account::AccountForRequest` serialization,
then compares the bytes and `SHA256SUMS` against these committed files. The sums
cover the three JSON files, not this README.

Run the guard on the Linux build server:

```sh
cargo test --locked -p thalamus-harness-module --features test-support --lib \
  routing::tests::head_turn_account_params_are_recorded_from_the_real_serializer -- --exact
```

To regenerate the files from the relay, set
`THALAMUS_WRITE_HEAD_TURN_VECTORS=1` on that command and return the three JSON files
and `SHA256SUMS` from the build-server job. A published sample set is immutable:
publish an intentional wire change in a new versioned folder instead of rewriting
this version.
