# Routing fact event bodies, version 1

`typed-success.json` records the exact `route_fact.v1` body of a synthetic typed
served-attempt observation. The event preserves `route.account_observe` and its
params; `Nats-Msg-Id` is `admission-1:1:attempt`. The subject for account `acct1`
is `ck.acct1.event.thalamus-harness.route_fact.v1`.

The pin test `fact_events::tests::route_event_vector_and_independent_kinds` queues
the fact in SQLite, drains it through the publisher into a fake bus, and pins the
result. `SHA256SUMS` covers the exact compact wire-body bytes (no final newline)
and therefore equals the `Ck-Content-Digest` header.
No message text or live credential/store was used.

Routing must decode these bodies with its live build before a deployable module
artifact ships the new event.
The publication change alone does not certify reader compatibility. Published
samples are immutable; changes require a new versioned folder.
