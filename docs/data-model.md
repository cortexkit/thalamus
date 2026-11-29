# Data model

The `thalamus-harness` module keeps its durable state, for every harness it hosts, in
one SQLite store that the daemon provisions and names in the storage descriptor of its
`HELLO_ACK`. The module checks that the descriptor names its own module and a SQLite
store, then opens it through `cortexkit-store` under the daemon's single-writer lease.
Its data folder is listed in the [module surface](module-surface.md). Sessions another
runner hosted come into the store only through the offline `move-sessions` command
([module surface](module-surface.md#33-moving-sessions-in-from-another-runner)). Who
paid for each model request is kept apart, in the payer store Astrocyte reads (§6).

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

### History lines

A session's stored history is kept under a history line: its entries, the records kept
for each entry (its descriptor, its parts' identities, its tag numbers, its media index
rows), the line's run summaries, a window row naming which entries the line retains,
and a catalog row with the line's count of entries. The session record names the
session's one current line. When the runner can't change a session's newest entries in
place, it writes the entries that stay to a new line and moves the session to it, in
one write. The line it left is then dead: a session's line ids never repeat, so nothing
serves that line again.

The module deletes the dead lines of live sessions in the background, once at start and
then whenever a session moves to another line: one session at a time, with a pause
between writes, leaving a session whose work is in progress for a later pass. A line
goes in this order, so that a stop at any point leaves a store this build and earlier
ones open:

1. One write deletes the line's window row. When the store opens, it compares each
   line's entries with its catalog row for every line that has a window row and every
   line whose session is gone, and refuses the store when they differ. A live
   session's line without a window row is outside that check.
2. Writes of at most 5,000 rows each delete the line's per-entry rows and run
   summaries, its entries last.
3. One write deletes the catalog row, and marks the record of the move that left the
   line completed.

Each write first reads the session record and deletes nothing unless the session is
still live and the line is still not its current line. Send and run records, the event
log, history-rewrite records, tombstones, cleanup receipts, the message index and part
numbers are kept: they are keyed by session, not by line. The lines of an expired or
retired session are retention's to erase. These deletes are not journaled (§3): a store
restored from an older copy has its dead lines back, and they are deleted again. A
large backlog is deleted offline with `reclaim-lines`
([module surface](module-surface.md#34-deleting-dead-history-lines-offline)).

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
| `harness_ledger`, `harness_delivery_message`, `harness_delivery_handed`, `harness_delivery_landed_text`, `harness_late_results` | `thalamus-harness::ledger` | Delivery receipts and their indexes; see the [delivery receipt contract](delivery-receipt-contract.md). `harness_delivery_landed_text` is an index, not a table: it lists the landed receipts whose request text is still to be converted, so checking for that older text stays cheap however many landed receipts the ledger holds. |
| `harness_runner`, `runner_window`, `runner_entry_indexes`, `runner_event_lineage`, `runner_history_rewrite`, `runner_session_parts`, `runner_display_rules`, `runner_call_identity`, `runner_output_refs`, `runner_output_ref_index`, `runner_uploads`, `runner_media`, `runner_media_backfill`, `runner_model_digest`, `runner_session_usage`, `runner_tool_calls`, `runner_yielded_calls`, `runner_deleted_calls`, `runner_stop_all`, `runner_request_answers`, `runner_restore_calls`, `runner_user_commands`, `runner_retention`, `harness_runner_cleanup`, `runner_signed_floor`, `runner_forks`, `runner_scenario_copies`, `runner_send_events`, `runner_tool_catalogs`, `runner_tool_changes` | The runner | Session, send and run records, the event log, the message index and the records hung off it. `runner_signed_floor` holds each session's signed floor (llm-runner §11.1.1) beside its record: the entry it goes through and the tools digest it was recorded under. It is a table of its own so a rollback build, which rewrites session records with only the members it knows, never drops it. `runner_deleted_calls` keeps content-free identities of a retired session's calls, so late results for them are skipped. `runner_forks` keeps fork answers' records: each fork a head's caller prepared, each question asked on it with its answer, and who may prepare forks, apart from the head's own records so a fork never writes the head's transcript. `runner_scenario_copies` keeps the billing boundary of each native scenario fork, including copies not yet adopted. `runner_send_events` keeps the positions and per-session sequence numbers of send-status notices, which go out through the fact outbox (`harness_fact_events`); the numbers live apart from that outbox so pruning acknowledged notices never reuses an id. `runner_tool_catalogs` keeps tool-discovery state apart from the plan baseline the owner sees. `runner_tool_changes` keeps `tool_changed` controls apart from the event log older builds read. |
| `harness_fact_events` | Fact events (`src/fact_events.rs`) | Bounded fact streams, each drained on its own and backed by committed source records: the outbox of fact notices (`harness_fact_outbox`), counts of facts skipped by reason (`harness_fact_skipped`), and each stream's pending and dropped counts (`harness_fact_metrics`). |
| `runner_compaction_session`, `runner_compaction_progress`, `runner_part_numbers`, `runner_reply_view`, `runner_history_floor`, `runner_statement_seq` | Compaction | Views, the notice outbox and whether the provider has accepted the session's Setup, part numbers, the view each reply was produced under, the highest history version served. `runner_statement_seq` holds the highest statement stamp (`statement_seq`, compaction contract W3.5) each session reserved, raised a block of 1,000 at a time before any stamp of the block is sent, so stamps never go down across a restart. It is a table of its own so a rollback build, which rewrites the progress row with only the members it knows, never drops it. The statement epoch beside each stamp is not stored: every Setup mints one, and a module start sets each session up again. For the same reason the stored "Setup accepted" answer counts only within the process that received it. A view a host couldn't render keeps its fallback (compaction contract W6.6a) in the views' own row (`render_fallback`), which an older build ignores; a start counts the views whose fallback skips one part (`views_with_skipped_edits` in health) with one query over this table's views. |
| `harness_events` | Session events | Published event bodies, kept for seven days and at most 10,000 bodies. |
| `runner_part_omissions` v1 | Compaction | `runner_part_omission` keeps OpenCode 2 replay decisions keyed by `(session_ref, mid, part)`. A part is kept (`0`), omitted (`1`), or was shown still running (`2`). Only the running observation can change, once the part settles; omission also requires proof that no rendered number moves. Older builds ignore this independent chain. |
| `runner_agent_streams` | Agent streams | Each streamed agent session's place in its Engram stream (`harness_runner_agent_stream`): the container, the durable end Engram acknowledged with the SHA-256 state there, the producer's position in the harness data, and every frame end admitted but not yet in the cloud, so a stream can be checked against Engram and resent from an end it holds. `harness_runner_agent_stream_id` lists the record ids an OpenCode 2 stream holds, with each payload's size and SHA-256. No message body is stored. Applied at every start; written only while `agent_streams.enabled` is on. |
| `runner_routing_outbox` | The routing relay | Account observations (`route.account_observe`) not yet sent to routing, keyed by event id and kept in the order they happened. A row is deleted once routing has it or routing itself refuses it, never on the daemon's refusal, and waits while routing is away, across a stop and across a crash. A row whose answer couldn't be read, that the daemon refuses for a reason no wait changes, or that can't be read back is kept, marked parked, and tried again at the next start. |
| `high_water` | `thalamus-high-water` | The store's restore marker (§4). |
| `runner_payer_queue` | Payer records (§6) | OpenCode 2 and Pi `billing` reports waiting for the transcript row their reply became, Pi rows waiting for their report, and payer rows decided but not yet written to the payer store. |
| `runner_provider_notice_keys` v1 | Store compatibility | `harness_runner_provider_notice_key`, keyed by `(session_ref, provider, notice_key)`. No current path reads or writes these receipts. The chain stays declared so stores recording it can open, and retention erases a session's rows with its runner content. |
| `runner_call_times` v1 | The runner | `harness_runner_call_times` keeps the module's dispatch and answer times for Pi and Claude Code plan calls, keyed by `(session_ref, call_key)`. The times outlive the lane's cached outcome and are erased with the session. An older build ignores this independent chain. |
| `runner_tool_call_routes` v1 | The runner | A nullable `tool_route` column on `harness_runner_tool_call` freezes the model's selected machine argument with the dispatch intent. The existing `provider` and `args` columns hold the resolved target and stripped arguments. The independent chain leaves the `runner_tool_calls` version unchanged, so an older binary can open the store and ignore the column. |
| `runner_step_refusals` v1 | Pending step refusals | `harness_runner_step_refusals` keeps one named run and refusal reason per session. The refusal is consumed in the same write that records the run's end; accepting a queued refusal stores it together with its report acknowledgement. Its migration chain is its own, so a build older than it ignores the table. |
| `runner_run_request_facts` v1 | Model-request guards | `harness_runner_run_request_facts` keeps one row per session for its newest run that made a model request: the run id, first-request-seen and final-step facts, and storage time. The row is replaced with a later run's kept step answer, survives the run ending, and is erased only with session retention. Keeping the response to a new prompt's `PRE_USER` hooks clears its final-step fact in that transaction; replaying an older step answer cannot re-arm it. The final-step fact also covers a run with an output cap, preventing continuation after its end. Its migration chain is its own, so a build older than it ignores the table. Legacy id-less requests keep these guards and facts only in memory, lost at restart; no current installed plugin uses that compatibility path. |
| `runner_report_acks` v1 | Report consumption | `harness_runner_report_acks` keeps `(session_ref, key)` and the restore epoch for each accepted queued report, without response-cache eviction. Each drain carries the producer's entire queue; acknowledgements absent from it are deleted. An acknowledgement under another epoch does not count. No legacy `outbox.acked` response-cache rows are imported. Its migration chain is its own, so a build older than it ignores the table. |
| `runner_message_numbers` v1 | Each message's part numbers | `harness_runner_message_numbers` keeps, per `(session_ref, ordinal)` on the session's current history line, the message's id and the lowest and highest part number its parts take (both null when none of its parts takes one). A row is written in the write that takes its message into the index, counting on from the row of the message before it; the messages after the session's compaction cut (its whole history before its first cut), which every model request maps, get the rows they lack from that mapping the first time a request maps them; the messages below the cut get theirs from the background fill (`runner_number_fill`). An undo that removes the session's newest messages in place deletes their rows, as it deletes their message index rows; a rewrite that moves the session to a new history line (`harness_runner_lineage`) deletes the rows of the messages that line no longer holds. No text and no part id is stored. A read of a session's messages before its window numbers each message from its row (a message with no row, or one the fill wrote below the window before its count passed its check, waits for the fill; a row that doesn't fit its message is deleted with the rows below it and filled again; a message in a stretch of `runner_number_unknown` is served without numbers). Each read of a session's entries also compares the rows with the numbers it maps and logs `message numbers differ` on a difference. `move-sessions` copies a session's rows with it. Its migration chain is its own, so a build older than it ignores the table. |
| `runner_number_fill` v1 | The fill of old part numbers | `harness_runner_number_fill` keeps one row per session: the history line it was taken on, `state` (`filling`, `filled` or `unfillable`), the oldest row of the run the walk down started from (`start`), the lowest ordinal it has filled (`frontier`), whether the count at the walk's end was checked, how far up a moved session's moved history is numbered by position (`forward`, `forward_high`), and, for an `unfillable` session, the number its first numbered part would take (`found`) and the one it must take (`expected`). A build that knows `runner_number_unknown` doesn't leave a session `unfillable`: a count that misses fixes that history as a stretch with unknown numbers and the fill completes (`filled`); it reads an `unfillable` row an older build wrote as such a stretch, and fixes it before any read. The fill walks down from the oldest row of the run that reaches the window, 64 messages a step, counting each message's numbered parts from its own body, and writes their `harness_runner_message_numbers` rows and its new frontier in one short write per step, so a restart resumes where it stopped. A session found on another line than its row names starts again. `move-sessions` copies the row; retention erases it with the session's content. Its migration chain is its own, so a build older than it ignores the table. |
| `runner_number_unknown` v1 | Old history whose part numbers can't be placed | `harness_runner_number_unknown` keeps at most two rows per session, one per `kind`: `down`, the history below the window's base down to the session's start (or a moved session's move cut), and `moved`, a moved session's moved history up to the move's cut. A row is written the first time the fill finds that stretch's numbers unknown (`cause` `count_missed`: counting its numbered parts down from the window doesn't land on the checkpoint below; `unreadable`: one of its messages no longer matches the body taken in), before any read serves an entry of it, and is never changed after: its first and last index ordinal and the ids of the messages there, the checkpoints bounding it (`low`, `high`: its parts were shown numbers in `low+1..=high`), and the newest of its messages holding a numbered part (`through_mid`, which every view must cut through or past). The stretch's `harness_runner_message_numbers` rows are deleted in the same write. A row holds for as long as the session's current line still has its first and last message at those ordinals, so a rewrite that leaves them in place keeps it. Reads serve the stretch's entries without part numbers, marked `numbers_unknown`, to a provider that declared `compaction-numbers-unknown/v1`, and refuse them `numbers_unknown` to any other; a read naming one of its numbers is refused `numbers_unknown` with those numbers. `move-sessions` copies the rows; retention erases them with the session's content. The independent namespace is ignored by older builds, which serve no read from the numbers table. |
| `runner_deferred_interrupts` v1 | Deferred native Stop | `harness_runner_deferred_interrupts` keeps the exact native run/process target for a Stop accepted while a holder-kept host is unreachable or not yet attached to this module instance. The intent commits with the interrupted run and is settled only after the matching native stop completes. The `move-sessions` command refuses a session with an unsettled intent; retention erases the intent with the session's content. |
| `harness_shim` | An earlier step protocol's journal | The current runner adds no rows to it. The chain is still applied at start so that retention can erase the rows an older build wrote, `move-sessions` can recognize and refuse a session that still has them, and a rollback to such a build still opens the store. |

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

`restore-install` refuses before changing the data folder if any holder record names
processes not proven gone (`hosts-may-be-alive`, exit `1`), or a record cannot be read.
Kept hosts can outlive the module and carry runs and messages newer than the restored
store. Stop the module with a terminal stop (`ck module stop thalamus-harness`), which
ends its hosts, then run the restore again; a restart-mode stop is not enough.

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

## 6. The payer store

Who paid for each model request the module's sessions send is kept in a second SQLite
store, `<data>/thalamus-harness/payer/payer.db`, apart from `store.db`. Astrocyte reads
this store; Thalamus is its only writer. See the
[version 1 schema](../crates/thalamus-harness-module/src/payer/store.rs#L22) and the
deletion rule below.

- **Schema.** The `payer` namespace of that store's own `cortexkit_schema_version`
  creates `payer_meta` (`schema_version` `1`, `incarnation`), `payer_session` and
  `payer_record`. It is not a chain of `store.db`, so `--migration-chains` doesn't list
  it; a build that predates it never opens the file.
- **Incarnation.** A random id written when the store is created. The store has its
  own `store.high-water` beside it, and a start that finds an older copy restored
  writes a new incarnation and moves `payer_record`'s `seq` past every number handed
  out, so Astrocyte reads the copy again from its lowest `seq`.
- **Sessions.** `payer_session` is written for the hosts the module configuration's
  `payer.declare` names ([module surface](module-surface.md#21-configuration);
  `claude_code`, `opencode`, and `pi` by default): in the runner write that records a
  session with its host session (created, adopted or relaunched), and at start for every session already
  recorded, so it exists before the session's first request goes out, and a host added
  to the setting has its live sessions declared at the start that adds it.
  `harness` is the step feed's host name (`claude-code`, `opencode`, `pi`), `session`
  the host's own session id, `owner_principal` the attested owner. Rows of a host the
  setting leaves out are written all the same.
- **Rows.** One `payer_record` per request that reached the provider. The Claude Code
  gateway reports each request it forwarded, with Anthropic's `request-id` as
  `step_ref`. OpenCode 2's and Pi's auth plugins send a `billing` report through the
  routing accessor; `primary` reports wait in `runner_payer_queue` for their stored row
  (OpenCode 2 by usage, Pi by the provider's response id), and every other kind goes
  out at once with its own `usage_json`.
  OpenCode 2 and Pi `main` rows carry SQL NULL in `usage_json` unless the billing
  report supplies both cache-write lifetime counts. With both present, the value is
  exactly `{"cache_write_5m_tokens": N, "cache_write_1h_tokens": M}`: two non-negative
  integers, no other members. A missing part is never filled with zero; a reported
  zero is kept. The transcript remains the source of usage: Astrocyte applies this
  split only when its sum equals the transcript call's cache-write total. Both parts
  are retained even if the report's own total disagrees, with a warning naming the
  session, attempt and counts. Claude Code `main` rows stay NULL because its session
  file already carries the split. Other kinds keep their existing full usage envelope.
  The end-of-request report may carry `cache`,
  the step's actual cache lifetime and warming (`ttl_ms`, an integer number of
  milliseconds, or `implicit: true`, never both, plus optional `warming` with boolean
  `on` and optional `stop_reason`). Its shape and consistency rules are
  llm-runner's `cache::Report`. A `cache` that doesn't decode, or that fails that
  shape's check, is left off the step's hint; the payer row and its usage are kept.
  `payer_record` does not store `cache`. Decided rows wait in the same namespace's
  outbox until a background writer copies them to `payer.db`, so a restart loses none,
  and nothing on a request's path waits for either store.
- **Deletion.** A finished session's rows are deleted once Astrocyte's `watermark.get`
  is at or past each row's `recorded_at_ms` plus 60 seconds; its `payer_session` row
  goes with its last row. A live session's rows stay.
- **Retention in `store.db`.** A retired session's queued reports go out to the outbox
  as leftovers, and its queue rows are erased with its other content tables.
