# Data model

The `thalamus-harness` module keeps its durable state, for every harness it hosts, in
one SQLite store that the daemon provisions and names in the storage descriptor of its
`HELLO_ACK`. The module checks that the descriptor names its own module and a SQLite
store, then opens it through `cortexkit-store` under the daemon's single-writer lease.
Its data folder is listed in the [module surface](module-surface.md). Sessions another
runner hosted come into the store only through the offline `move-sessions` command
([module surface](module-surface.md#33-moving-sessions-in-from-another-runner)).

## 1. What the store holds, and what it doesn't

The store holds the delivery ledger and the runner's records: sessions, sends, runs,
their events, uploads, compaction state, published session events, and an index of
every message in each session's history. The index keeps each message's id, number,
parts and digests, not its body. Message bodies stay in the host's own store, the
OpenCode 2 server's database or Pi's session journal, and are read back from there
when a read needs them, checked against the digest taken when the message first
arrived. A body that no longer matches is refused, never served under the same id. The
one exception is a message Pi reports before its journal holds it: the runner keeps
that body until Pi has written the same message, then drops it.

`cortexkit-store` makes the store's folder and files owner-only.

## 2. Migration chains

A store holds many independent migration chains, one per namespace. Each chain's
applied versions are recorded in the store's `cortexkit_schema_version` table. A
binary migrates its chains forward when it opens the store; there are no down
migrations. A binary ignores a namespace it does not know, and refuses a store
recorded at a version above its own: the ledger's refusal is proven by
`ledger::tests::migration_namespace_is_independent_and_newer_schema_is_refused` and
`tests::schema_ahead_is_refused_without_opening_ledger`.

`ck-thalamus-harness --migration-chains` prints every chain a start applies, with its
highest version, as one JSON object, without opening a store. The list comes from
`cli::chain_versions`, and `tests::a_full_start_records_exactly_the_reported_chains`
fails when a fresh start records any chain or version the list lacks.

| Chains | Owner | What they hold |
|---|---|---|
| `harness_ledger`, `harness_delivery_message`, `harness_delivery_handed`, `harness_late_results` | `thalamus-harness::ledger` | Delivery receipts and their indexes; see the [delivery receipt contract](delivery-receipt-contract.md). |
| `harness_runner`, `runner_window`, `runner_entry_indexes`, `runner_event_lineage`, `runner_history_rewrite`, `runner_session_parts`, `runner_display_rules`, `runner_call_identity`, `runner_output_refs`, `runner_output_ref_index`, `runner_uploads`, `runner_media`, `runner_media_backfill`, `runner_model_digest`, `runner_session_usage`, `runner_tool_calls`, `runner_yielded_calls`, `runner_stop_all`, `runner_user_commands`, `runner_retention`, `harness_runner_cleanup` | The runner | Session, send and run records, the event log, the message index and the records hung off it. |
| `runner_compaction_session`, `runner_compaction_progress`, `runner_part_numbers`, `runner_reply_view`, `runner_history_floor` | Compaction | Views, the notice outbox and whether the provider has accepted the session's Setup, part numbers, the view each reply was produced under, the highest history version served. |
| `harness_events` | Session events | Published event bodies, kept for seven days and at most 10,000 bodies. |
| `runner_agent_streams` | Agent streams | Each streamed agent session's place in its Engram stream (`harness_runner_agent_stream`): the container, the durable end Engram acknowledged with the SHA-256 state there, the producer's position in the harness data, and every frame end admitted but not yet in the cloud, so a stream can be checked against Engram and resent from an end it holds. `harness_runner_agent_stream_id` lists the record ids an OpenCode 2 stream holds, with each payload's size and SHA-256. No message body is stored. Applied at every start; written only while `agent_streams.enabled` is on. |
| `runner_routing_outbox` | The routing relay | Account observations (`route.account_observe`) not yet sent to routing, keyed by event id and kept in the order they happened. A row is deleted once routing has it or routing itself refuses it, never on the daemon's refusal, and waits while routing is away, across a stop and across a crash. A row whose answer couldn't be read, that the daemon refuses for a reason no wait changes, or that can't be read back is kept, marked parked, and tried again at the next start. |
| `high_water` | `thalamus-high-water` | The store's restore marker (§4). |
| `harness_shim` | An earlier step protocol's journal | Nothing writes it any more; it is still applied at start so a store that holds it opens, and a rollback build still finds it. |

The `harness_ledger` chain's versions:

| Version | Contents |
|---|---|
| 1 | `harness_delivery`, `harness_outbox`, `harness_provider_target`, `harness_emulated_steer`, and the `harness_forward_only` trigger. |
| 2 | `harness_callback_refusal`. |
| 3 | `harness_adapter_checkpoint`, adapter event positions kept across restarts. |
| 4 | Replaces `harness_forward_only` to allow one more edge: `outcome_unknown` to `not_sent` with `host_exited_before_landing`. |
| 5 | The agent-data tables (`harness_agent_*`) and the triggers that refuse writes to a session's deliveries while it is frozen for a move. |

`harness_outbox` and `harness_callback_refusal` are no longer written or read. They
stay so a rollback build still opens the store.

### Adding a migration

Add a new version or, better, a new namespace; never edit a version that has shipped.
A store never reruns a version it recorded, so an edit reaches only stores created
after it. `tests::a_store_from_the_schema_baseline_starts_into_the_fresh_schema` starts
a store from the committed baseline (`test-vectors/store-schema-baseline.sql`) and a
fresh one, and requires the same schema from both. Run it with
`THALAMUS_WRITE_SCHEMA_BASELINE=1` to move the baseline on deliberately.

Prefer a new namespace to a new version of an existing chain: an older binary ignores
an unknown namespace but refuses a raised version, so a raised version is a new
rollback floor for every deployment the first time it runs. List the chain in
`cli::chain_versions`.

## 3. Removals journal

Deletions that must stay deleted when an older copy of `store.db` comes back are
journaled outside the database, in `<store folder>/removals/journal`, before they are
applied. Every open of the store replays the records the database has not applied
yet, and a record of an unknown kind refuses the open rather than serving deleted
data. Expired runner sessions are journaled this way. `restore-install` replays the
live journal onto a restored copy before placing it.

## 4. Restore detection

Engram backs up `store.db` and can install an older copy over it. Every counter in the
store then rewinds, but some numbers have already been seen outside it: tag numbers
the model read, notice and event sequence numbers consumers deduplicate on, and
history-line numbers. `store.high-water`, an owner-only file beside the store that the
backup catalog excludes, records how far each counter family has been handed out.

At start the module compares the store with that file. When the store was replaced by
an older copy, it moves every counter past what was handed out before, moves the
affected sessions onto new history lines and records a `store_restored` event, before
anything is served. [The module README](../crates/thalamus-harness-module/README.md#operator-placing-a-restored-store)
describes placing a restored store with `restore-install`.

## 5. The rollback floor

Migrations are one-way. Once a new build raises a chain the previous build also
owns, the previous build can no longer open the store, so it cannot serve as a
rollback.

**The floor is the store itself**: the highest version per namespace in
`cortexkit_schema_version`. `probes/rollback_floor_check.py` compares it with what a
staged binary reports through `--migration-chains`, for every namespace in both:

| Staged vs. store | Verdict |
|---|---|
| Equal | Safe. |
| Staged below the store | Refused: the staged build cannot open the store. |
| Staged above the store | Refused, unless `--rollback` names a binary whose own chain reaches the staged version. |
| Only the staged build has it | Safe, since older binaries ignore a new chain, and listed. One exception: a build without `runner_window` expects every message of a session from the first, so a store holding a session whose earliest messages were pruned needs both the staged build and the rollback to report `runner_window`. |
| Only the store has it | Ignored by the staged build, and listed. |

It also refuses a store that has applied removals while its removals journal is
missing, or whose journal ends before what the store has applied. A rollback binary
that cannot report its chains is treated as stopping at the store's versions. The check
opens the store read-only. Exit codes: `0` safe, `1` refused, `2` could not measure,
which must be treated as refused. Its cases are tested by
`probes/test_rollback_floor_check.py`. The procedure is in
[deploy and roll back](deploy-and-rollback.md).
