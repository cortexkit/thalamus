# Payer row event bodies, version 1

`main.json` records a synthetic committed OpenCode main-request payer row with a
complete cache-write split (8192 five-minute tokens and 16384 one-hour tokens).
It includes every `payer_record` column,
including SQL NULL as JSON null, plus the payer store's synthetic `incarnation`.
`usage_json` remains the exact SQL TEXT value, not a nested JSON object.
`Nats-Msg-Id` is the row's `attempt_id`, `attempt-1`. The subject for account `acct1`
is `ck.acct1.event.thalamus-harness.payer_row.v1`.

The pin test
`fact_events::tests::payer_event_is_exact_committed_row_and_bus_failure_never_fails_insert`
uses the real payer store insertion, its assigned sequence and insertion time,
and drains the store queue into a fake bus after a publisher restart. The test
store is given a fixed synthetic incarnation before the row is inserted.
`SHA256SUMS` covers the exact compact wire-body bytes (no final newline)
and therefore equals the `Ck-Content-Digest` header.
No live store or login was used.

Astrocyte must decode this body with its live build before a deployable module
artifact ships the new event.
The publication change alone does not certify reader compatibility. Published
samples are immutable; changes require a new versioned folder.
