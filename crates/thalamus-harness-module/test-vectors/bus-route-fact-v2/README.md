# Routing fact SDK publications, version 2

These synthetic `route_fact.v1` samples were captured from the production
`FactBus` through `cortexkit-bus-client` 0.1.6's `publish_event`. An in-memory
NATS peer records the actual subject, headers and inline body, then acknowledges
each publication. A test-only daemon peer supplies synthetic bus credentials.
No live credential, store or message text was used.

- `typed-success.json` re-records the pinned version 1 served-attempt body.
  Its bytes, subject, message id and full header set are unchanged from version 1.
- `observation.json` records an observation with all four decimal Anthropic
  rate-limit values routing reads in `params.headers`.
- `report.json` exercises the existing generic fact queue with a synthetic
  `route.report` body and a `decision_id:delivery-key` message id. It does not
  introduce a report producer.

Each `*.envelope.json` records the subject and complete transport header set.
No header changed: the raw publisher already supplied `Ck-Content-Digest`, and
the SDK now supplies the same SHA-256 of the non-empty inline body beside
`Nats-Msg-Id`. The Anthropic rate-limit values remain JSON members, not transport
headers. `SHA256SUMS` pins the body and envelope files; bodies have no final
newline, and their checksums equal their `Ck-Content-Digest` values.

The test
`session_events::live::tests::sdk_fact::sdk_route_facts_preserve_observation_report_and_pinned_sample_envelopes`
queues the facts in SQLite and drains them through the SDK, checking exact body
bytes, subjects, message ids, every header and acknowledgement ordering. To
record into a new, empty folder, set `THALAMUS_ROUTE_FACT_SAMPLE_DIR` to its
absolute path when running that test with `--features test-support`.

Routing must decode these bodies with its live build before a deployable module
artifact ships the event. Publisher compatibility alone does not certify reader
compatibility. Published sample folders are immutable; future recordings belong
in a new versioned folder.
