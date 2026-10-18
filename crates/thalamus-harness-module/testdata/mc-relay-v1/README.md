# MC relay vectors: module transport slice

`relay-v1.json` is the unmodified public MC fixture from commit
`f76234b8b362d3f1ee10850f754020ab991d62e9`
(`packages/plugin/src/hooks/magic-context/host-runner/conformance/vectors/relay-v1.json`),
schema `mc-relay/v1`, generator 1, source baseline
`282d9c08bce490346583a3b8c145c402499f980f`.
SHA256: `e0e9c8b3ee8d25d58fb6d5a986275141f6ae007f13de0692d15d5e8d656e9e8c`,
470,565 bytes. The Rust replay checks the digest before parsing. It runs all 11
cases, classifies all 69 actions explicitly and replays all 82 recorded exchanges
through the real module session and raw SubC actor, with a scripted TCP MC peer.
Unknown actions, delivery modes, methods, schema versions or snapshot fields fail
the runner.

At this pin, `session-delete-idempotent-and-terminal-step` adds five steps and ten
exchanges ahead of the ten byte-identical existing cases. Both deletes answer
`deleted`; the following step answers `provider_conversation_missing` as an MC
Error frame. The runner also repeats declare/setup through the same real relay
afterwards to verify the module has not tombstoned its transport.

Earlier, compared with SHA256 `99ffa0fa…a78ee` (8 cases, 52 actions, 59
exchanges), MC commit `987b8faa` ("persist delivered bridge receipts before
native markers") changed the fixture in three ways. The header and schema are
unchanged:

* Every snapshot gained a `receipt` field: the carrying request's ID, its
  `pending`/`clean` delivery, lineage, served-through ordinal, unserved subjects,
  last applied view and coverage.
* Served ordinals are acknowledged only after a terminal clean HTTP 200 of the
  carrying request. So in the `serve` step of seven existing cases the
  `transform.hook` requests now carry `served_through_ordinal` 0 instead of 1
  or 2: 17 request byte strings changed, and no answer bytes. The
  `pi-entry-alias-never-renumbers` case is unchanged apart from `receipt`.
* Two new cases come first, `receipt-clean-stream-not-headers-or-failure` and
  `receipt-covering-applied-view-after-clean-delivery`. They add a `delivery`
  action (the host's report of how the carrying response ended: status, clean
  end, stop reason) and an optional `defer_delivery` on `serve`. A `delivery`
  action makes no module call; the runner classifies it as adapter-owned.

The module checks exact request and answer bytes, including a computed answer
whose delivery was lost, transport refusal and hard timeout/cancellation. A
timeout peer attempts the recorded late reply; that correlation is cancelled and
cannot settle a subsequent call. The vector strings are decoded once to bytes.
No expected snapshots are used to synthesize module behavior.

## Explicit plugin-slice requirements (not implemented by this runner)

The agreement makes the module an **opaque transport**. It must not parse MC
pages, maintain a parallel host record store, project Pi entries, or apply text
operations. Therefore the runner checks the transport exchanges, not the
adapter's `expected` snapshots. It validates/classifies those fields, but does
not claim that validating their presence proves their values. The injected
transport plugin slice must replay the same fixture with its real adapter and
assert **every snapshot value** below, without generating expectations from its
own output:

An entry is “frozen” when its exact selected provider-request bytes are retained
for all later sends, rather than applying new operations to the message. A
“subject” is one subscribed hook invocation for a message or message part;
“burning” subjects means recording all of them as unserved and never applying
any later answer to that already-served message.

* `applied-once-retry-restart`: declare subscriptions, set up compaction and send
  initial status; retain each successful operation's exact provider-request
  message bytes once. Ignore subsequently changed host content for known message
  IDs. Exact retry and relay restart reconstruct those bytes from original ingest
  and saved answers using the operation implementation version saved with that
  entry, not the latest version. Restarting MC cannot change these retained bytes
  or allocate another visible `§N§` message tag.
* `whole-message-raw-transport` and `whole-message-raw-timeout`: any failed subject
  freezes the entire message raw and burns all its subjects, including a
  successful sibling. Lost/late answers cannot alter it, even after retry,
  status ingestion, or either restart.
* `view-structural-coverage`, `view-late-coverage`, and
  `view-superseded-coverage`: structural admission, request deadline and request
  fence reject the proposed replacement; old served bytes/coverage survive;
  later status carries `last_not_applied` and cannot resurrect the view. The
  vector's `status admission:late` is adapter-side view admission after a
  transport answer, distinct from an exchange's `delivery:timeout`.
* `view-accept-coverage`: accept the replacement as a positive control, persist
  its particular compaction ID/version and raw `end_mid`/ordinal coverage, then
  report them on subsequent status/restart. Coverage is not a scalar watermark.
* `pi-entry-alias-never-renumbers`: project real branch/entry IDs and parents;
  alias a later real ID to the frozen identity without a second ordinal/tag or
  changing served bytes, and retain the mapping after restart. These are host
  adapter responsibilities even though MC calls its test scheduler a “relay”.

For every action the plugin asserts exact `served_bytes`, `lineage_id`,
`served_through_ordinal`, contiguous ingested `after_ordinal`, all
`unserved_subjects` including `subject_part`, `last_applied`, `last_not_applied`,
`coverage`, and `aliases`. Every entry's `mid`, `ordinal`, `ingest_bytes`,
`served_bytes`, `op_version`, and `answers_bytes` must match too. Status paging
acknowledges only answered, accepted pages and subjects actually carried.
`publish` is an MC-oracle setup operation, not a module RPC; `restart module`
does not authorize the transport to reconstruct or rewrite MC state.

These vectors do not test writing a host's native compaction marker, proving
that the replacement plus retained tail fits the model's context window, or
proving that a Pi entry still belongs to the active branch before omitting
older messages through a native compaction entry. Those remain separate plugin
integration requirements.
