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
parts and digests, not its body. Message bodies stay in the host's own store: the
OpenCode 2 server's database, Pi's session journal, Claude Code's session file or
Antigravity's conversation database.
Reads fetch them from there and check the digest taken when the message first
arrived. A body that no longer matches is refused, never served under the same id.

A message's id is the host's own. Antigravity has only step numbers, which start at 0 in
every conversation: its message ids are `step-<N>`, or
`step-<first 8 hex digits of the conversation id>-<N>` in a chat that moved there without its
closed messages. Which form a session has follows from its conversation id and from whether
its compaction record names a border, the last closed message, so it isn't stored again.

There are two exceptions:

- A message Pi reports before its journal holds it: the runner keeps that body until Pi
  has written the same message, then drops it.
- Antigravity's older steps. Once the agent has written a checkpoint, its own summary of
  the chat, it replaces the content of steps before it with placeholders. The module
  saves every finished step before the agent starts and before a checkpoint request is
  answered. The copy is `kept-steps-<conversation id>.db` in the session's folder,
  outside the agent's home, and is erased with the session. A read of an emptied step
  gets the saved bytes and checks them like any other body. If a step can't be saved,
  the checkpoint request is refused, so the agent never empties a step without a copy.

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

Separate maintenance prunes a session's old runner events. It keeps the newest 20,000 and
the tool changes among them, which is about a day of a busy agent's chat, and the event that
began the current line, however old that is. A subscriber that comes back with an older cursor
is refused `cursor_expired` and reads the session anew. It runs at startup, after a change of
the line and once an hour. The prune is not journaled: an older snapshot can bring rows back,
and the next pass prunes them again. A snapshot taken after pruning does not bring back
deleted rows. If restore recovery moves a session to a line with no first event, pruning skips
that session and `start` replays only what the snapshot still holds. The restore epoch
invalidates earlier cursors.

## 2. Migration chains

Each main-store migration chain has a namespace and records its applied versions
in `cortexkit_schema_version`. A start applies all the listed chains,
regardless of which features are configured. There are no down migrations. A build
refuses a version ahead of a chain it knows and otherwise ignores unknown namespaces.
`ck-thalamus-harness --migration-chains` prints the chains and their highest
versions as JSON, without opening a store.

| Chain | Owning crate | Version 1 schema |
|---|---|---|
| `thalamus_ledger` | `thalamus-harness` | [Ledger, runner base, windows and agent data](../crates/thalamus-harness/src/schema.sql) |
| `thalamus_high_water` | `thalamus-high-water` | [Restore marker, counters, floors and repair records](../crates/thalamus-high-water/src/schema.sql) |
| `thalamus` | `thalamus-harness-module` | [Other runner, compaction, event and module state](../crates/thalamus-harness-module/src/store_schema.sql) |
| `thalamus_routing_admissions` | `thalamus-harness-module` | [Open routing admissions](../crates/thalamus-harness-module/src/routing/admissions.sql) |
| `thalamus_routing_paid_credits` | `thalamus-harness-runner` | Nullable paid-credits mark on an open routing admission's current choice |
| `thalamus_limits_word` | `thalamus-harness-runner` | [Last word about model-spending limits](../crates/thalamus-harness-runner/src/routing/limits_word.rs), with the last definite catalog answer about an owner that knows that word. This is local to the runner, not to any chat. |
| `thalamus_agent_data` | `thalamus-harness-module` | Agent moves: [cuts, freezes and first replies](../crates/thalamus-harness-module/src/agent_data/schema.sql), [receiver staging and import intent](../crates/thalamus-harness-module/src/agent_data/receive/schema.sql), [pending runner records with their display facts and media](../crates/thalamus-harness-module/src/runner_snapshot/pending.sql), and [session-ref stream cursors](../crates/thalamus-harness-module/src/agent_streams/session_ref.sql) |
| `thalamus_stream_discard` | `thalamus-harness-module` | [Head stream discard state](../crates/thalamus-harness-module/src/agent_streams/discard.sql) |
| `thalamus_fragment_delete` | `thalamus-harness-runner` | [Pending Engram deletions](../crates/thalamus-harness-runner/src/agent_streams/discard/fragments.sql), keyed by container and chat lifetime. Ownership confirmation and retries are stored separately from stream discard so a rollback can still discard a stream without losing the fragment deletion. |
| `thalamus_media_boundary` | `thalamus-harness-module` | [First entry ordinal whose image descriptors include dimensions](../crates/thalamus-harness-module/src/runner/store/media_boundary.sql). Independent of the typed session record so older writers do not erase it. |
| `thalamus_legacy_discard` | `thalamus-harness-module` | [Cleanup state for superseded head stream containers](../crates/thalamus-harness-module/src/agent_streams/discard/legacy.sql). |
| `thalamus_tool_call_prune` | `thalamus-harness-module` | [Tool-call tombstone expiry index](../crates/thalamus-harness-module/src/runner/store/tool_call_prune.sql). |
| `thalamus_retirement_erase` | `thalamus-harness-module` | [Pending session erasure and re-admission fence](../crates/thalamus-harness-module/src/runner/store/retirement_erase.sql). |
| `thalamus_delivery_session_index` | `thalamus-harness-module` | [Delivery lookup by host session for retirement](../crates/thalamus-harness-module/src/runner/store/delivery_session_index.sql). |
| `thalamus_import` | `thalamus-harness-module` | [Import receipts, claims, installed chats and numbered-part ranges](../crates/thalamus-harness-module/src/runner/import/store.rs) |
| `thalamus_import_prepare` | `thalamus-harness-runner` | [Import preparations](../crates/thalamus-harness-runner/src/runner/import/prepare.sql): the metadata of each sealed source snapshot (request key and digest, source, floor, state, expiry and checksums), never message bodies. Rows stay as tombstones after a discard or expiry. Local to the store; older builds ignore the namespace. |
| `thalamus_import_deletion` | `thalamus-harness-runner` | [Import deletions](../crates/thalamus-harness-runner/src/runner/import/deletion.sql): one persistent deletion count per source harness and session, with no text, title or folder. When the installed row goes, the count advances in the same transaction. The count and source determine the next session identity; request retries use that same identity. A separate local marker keeps a never-started release pending through restarts until its native copy and staging files are removed. |
| `thalamus_restored_sessions` | `thalamus-harness-runner` | [Restored sessions](../crates/thalamus-harness-runner/src/runner/store/restored_sessions.sql): the session name and last activity when the backup was restored. The runner uses these rows to settle a switch that the restored stores disagree about. Another restore replaces them; a leave, an abort that ends the hold, or retirement removes the session's row. They do not move with the chat to another computer. |
| `thalamus_budget_release` | `thalamus-harness-module` | [Pending budget releases](../crates/thalamus-harness-module/src/runner/store/budget_release.sql). A release commits with a run ending or hold replacement and survives run and session erasure. |
| `thalamus_budget_release_run` | `thalamus-harness-runner` | [The run that a release ends](../crates/thalamus-harness-runner/src/runner/store/budget_release_run.sql). Adds the nullable `ended_run_id` column to `harness_runner_budget_release`: the run whose last hold is given back once it is over for good. It is sent only to a budget owner that lists `budget-run-approval/v1`. A build without this chain gives the hold back without naming the run. |
| `thalamus_held_steps` | `thalamus-harness-module` | [Held model steps](../crates/thalamus-harness-module/src/runner/store/held_steps.sql). A held run's step facts and placement admission commit with the step and are removed by session erasure. Older builds ignore the namespace. |
| `thalamus_payer_pending_run` | `thalamus-harness-runner` | [Pending payer matches](../crates/thalamus-harness-runner/src/runner/store/payer_pending_run.sql). A reply's run ID is kept until its pending match is removed. Older builds can still open the main store. |
| `thalamus_block_order` | `thalamus-harness-runner` | [Assistant block orders](../crates/thalamus-harness-runner/src/runner/store/block_order.sql). Each ordered reply keeps its orders and a part signature (kind, call ID and text digest), so a same-ID rewrite can keep survivor orders. Rows stay on the source runner during a move. |
| `thalamus_stopped_steps` | `thalamus-harness-runner` | [Finalized stopped-step facts](../crates/thalamus-harness-runner/src/runner/store/stopped_steps.sql). Holds the counters, their sources, and whether the reply began, so projection rebuilds and late payer reports use the same facts. The records stay with the source runner and are erased with the session. Older builds ignore the namespace. |
| `thalamus_submit_call_index` | `thalamus-harness-runner` | [Submit-tool run and call-message indexes](../crates/thalamus-harness-runner/src/runner/store/submit_call_index.sql). Ordinary sessions skip the call lookup; retries in submit-tool sessions can still find the original run. Older writers maintain both indexes automatically. |
| `thalamus_call_recovery` | `thalamus-harness-runner` | [Restart indexes](../crates/thalamus-harness-runner/src/runner/store/call_recovery.sql). Shutdown and restart look up outstanding calls, recent outcomes, unsettled deliveries and the runs behind queued routing reports. Older builds maintain these indexes on writes. |
| `thalamus_late_calls` | `thalamus-harness-runner` | [Lookup of a late result's call](../crates/thalamus-harness-runner/src/runner/store/late_calls.sql). A provider publishes the result of every call it ran, and its key names no chat. Without these indexes each result was looked for in the whole call table. Older builds ignore the namespace. |
| `thalamus_fetched` | `thalamus-harness-runner` | [Chats fetched onto this computer](../crates/thalamus-harness-runner/src/runner/store/fetched.sql) (`harness_runner_fetched`). Before restoring absent data, the runner records the session reference, harness, native id, fetch time and any private path it is about to create, relative to the data folder. An empty path does not authorize moving files. The record lets an undo take unchanged fetched files with the leaving store, not files that were already here. A newly placed backup does not inherit these records. They are erased with the session or when the chat leaves this computer. Older builds ignore the namespace. |
| `thalamus_idle_checks` | `thalamus-harness-runner` | Partial indexes for [runs](../crates/thalamus-harness-runner/src/runner/store/idle_run.sql) and [sends](../crates/thalamus-harness-runner/src/runner/store/idle_send.sql) that can prevent a session from going idle. The checks include older history lines. |
| `thalamus_closed_parts` | `thalamus-harness-runner` | [Sealed parts of chats](../crates/thalamus-harness-runner/src/runner/store/closed_parts.sql): which part holds a chat's closed messages, up to which message its files were compared with the harness's own copy, when files that newer ones replaced can be deleted (a day later), and which sessions of the chat wrote which numbers. Also the harness moves that leave these parts behind: the move at its source (`harness_runner_sealed_move`), with the parts its freeze answered and whether the source was left, its package (`harness_runner_sealed_package`), and the answers kept under each `request_key` (`harness_runner_sealed_reply`). `harness_runner_moved_message` holds, for each message that such a move brought into a session, when it was written and what stands beside it: its run, its sender, the keys and times of its calls, its notices. The rows are staged with the session, become its own at its start, and go with an undo of the message or a release of the session. A chat that goes to another computer takes them along. Older builds ignore the namespace, so finish or abort an open move with sealed parts before rolling back to one; the rollback floor check refuses otherwise. |
| `thalamus_client_messages` | `thalamus-harness-runner` | [Which moved message a repeated send means](../crates/thalamus-harness-runner/src/runner/store/client_messages.sql). A caller that got no answer repeats its send, also after the chat moved. `harness_runner_client_message` holds, for the messages that came with a chat, the ids that name them: a sender with its `client_message_id`, or with its `send_id` when the chat came from another computer, where the session keeps its name. Beside each id stands the message's id and the digest of its text, which is empty when a move split the message. The rows are written in the transaction that starts the moved session, from `harness_runner_imported_display` and `harness_runner_moved_message`, so they never travel, and are erased with the session. Chats that moved before this chain have none. Also a partial index over the `client_message_id` of recorded sends and one over the locators of sealed parts, which find a message that stayed behind in the chat's earlier session. `harness_runner_live_name` keeps, for a message whose words streamed before its host named it (Pi), the `live_id` they streamed under, so that a read can give that first name after a restart too. It stays with this computer and is erased with the session. Older builds maintain both indexes on writes and ignore the namespace. |
| `thalamus_pre_tool` | `thalamus-harness-runner` | [What the plan's checks did to a tool call](../crates/thalamus-harness-runner/src/runner/store/pre_tool.sql) (`harness_runner_pre_tool`). See *Checked tool calls* below. Older builds ignore the namespace. |
| `thalamus_post_tool` | `thalamus-harness-runner` | [Which calls' results the plan's hooks see first](../crates/thalamus-harness-runner/src/runner/store/post_tool.sql) (`harness_runner_post_tool`). See *Hooked tool results* below. Older builds ignore the namespace. |
| `thalamus_step_pictures` | `thalamus-harness-runner` | [Pictures of Antigravity steps](../crates/thalamus-harness-runner/src/runner/store/step_pictures.sql). `harness_runner_step_picture` holds one row per picture of a step: whose it is (`person` or `tool`), its type, decoded size, SHA-256 and dimensions, the line of the result's text in which the agent names its own file, and the digests of the message and its part with the picture's bytes, which readers get. The bytes stay with the agent, in the step or in a file of the chat's folder. The rows are written in the transaction that stores the step and name the digest of the step they were taken from, so they never show on another step that takes the same id after an undo. A step without rows is served as it is stored. The rows are erased with the session and go along to another computer. Older builds ignore the namespace: they serve such a step as the agent stored it, without its pictures and with the agent's lines, and steps they take in have no rows. |
| `thalamus_journal_position` | `thalamus-harness-runner` | [How far a backup has read a chat's own database](../crates/thalamus-harness-runner/src/agent_streams/journal_position.sql) (`harness_runner_journal_position`), one row for each stream of an Antigravity chat. The row counts only while it names the same end as its stream, so a stream that an older build changed is compared from the start again. It stays with this computer and is erased with the session. Older builds ignore the namespace. |
| `thalamus_bring_back` | `thalamus-harness-runner` | [Chats that come back after a restore](../crates/thalamus-harness-runner/src/agent_streams/bring_back.sql). `harness_runner_bring_back` lists missing data and agent chats whose residence needs checking. The row records the state (`check`, `waiting`, `importing`, `elsewhere` or `not_backed_up`), ordering time, tries, next due time and last code and reason. A `check` row holds no callers back. `held_files` marks files left from an earlier stay whose replacement needs proof; for these and `check` rows `used_at_ms` records the restore time, not the chat's last use. `needs_folder` names the former folder in `reason`; `chosen_folder` holds the canonical path of the folder that the person picked on this computer, which clears that refusal and makes the row due at once. An OpenCode 2 import stays `importing` until the history can be read back; a replacement keeps the verified input in a private spool until then. Rows go when checking or intake finishes, or the session is erased. A session erased while `elsewhere` keeps its name held by a row that is never due, until a move brings the chat here. `harness_runner_bring_back_owed` has a row from the restore until the sessions are listed. `harness_runner_stream_version` records the last known version of the server writing a stream. None of these tables travels with a move. Older builds ignore the namespace: they serve a session that isn't back yet as one without data, and start a new chat under a held name. |
| `thalamus_bring_back_chosen_folder` | `thalamus-harness-runner` | [A folder chosen for a returning chat](../crates/thalamus-harness-runner/src/agent_streams/chosen_folder.sql). Adds the nullable `chosen_folder` column after `thalamus_bring_back`, without changing existing rows. Older builds ignore the column. |
| `thalamus_bring_back_held_files` | `thalamus-harness-runner` | [Adds `held_files`](../crates/thalamus-harness-runner/src/agent_streams/bring_back_held_files.sql) to the restore list. Existing rows default to zero, preserving their earlier meaning. |
| `thalamus_open_turn_notes` | `thalamus-harness-runner` | [Turn notes that no skip ended](../crates/thalamus-harness-runner/src/runner/store/open_turn_notes.sql), by the call each one follows. The auth plugin's report of a skipped note reads only the notes at that call. Older builds maintain the index on writes. |
| `thalamus_ride_refs` | `thalamus-harness-runner` | [Sends on a tool result whose receipt names no message yet](../crates/thalamus-harness-runner/src/runner/store/ride_refs.sql), by the reply that made the call. The transaction that stores the message holding the result finds the sends that rode it here and adds the message's id to their receipts (`$.delivered.ref`), which takes them out of the index. Receipts of older builds always have a `ref`, so none of them is in it. Older builds maintain the index on writes, but add no id to a receipt that has none. |
| `thalamus_tool_result` | `thalamus-harness-runner` | [Tool-result format proofs and cut facts](../crates/thalamus-harness-runner/src/runner/store/tool_result.sql) (`harness_runner_tool_result`, with its part index and the trigger that drops a format proof with its call record). See *Tool-result cut facts* below. Older builds ignore the namespace. |
| `thalamus_late_dispatch_epoch` | `thalamus-harness-runner` | [Route epoch proof](../crates/thalamus-harness-runner/src/runner/store/late_dispatch_epoch.sql) for matching a late result to the attempt that was sent. A trigger drops the proof with its call record. Older builds ignore the namespace. |
| `thalamus_card_withdrawal` | `thalamus-harness-runner` | [Approvals to take back](../crates/thalamus-harness-runner/src/runner/store/card_withdrawal.sql). When a run ends while the runner's own question about spending is still open, the question's id commits with the ending. The runner repeats `budget.withdraw` until it gets a readable answer, for at most 30 days, also after the session was erased. Older builds ignore the namespace and leave such an approval open until it expires. |
| `thalamus_head_backup` | `thalamus-harness-runner` | [Backup status on this computer](../crates/thalamus-harness-runner/src/agent_streams/backup.sql) (`harness_runner_head_backup`). The stream producer records the state, refusal code, start time and last change only when the head has something new to report. After recovery the row keeps only the last change time, so `session.head.updated_at` does not go backwards. The row stays behind on a move and is erased with the chat. Older builds ignore the namespace. |
| `thalamus_budget_release_unused` | `thalamus-harness-runner` | [Holds that nothing was sent under](../crates/thalamus-harness-runner/src/runner/store/budget_release_unused.sql). Adds the nullable `nothing_sent` column to `harness_runner_budget_release`: 1 when the runner knows that no request went to a provider under the hold. Older builds ignore it. |
| `thalamus_own_signs` | `thalamus-harness-runner` | [Whether replies may keep section signs of their own](../crates/thalamus-harness-runner/src/runner/store/own_signs.sql) (`harness_runner_own_signs`), such as "§ 433" in an answer. A row says yes. The chain is applied before `thalamus_head_backup`, which came with 0.1.8, so a store that 0.1.8 has opened gets the row, and so does a store without a chat. A store that comes straight from 0.1.6 or older doesn't, because an undo goes back to that version, and it refuses such a reply. Older builds ignore the namespace. |

An import also skips and counts a deleted destination that an older build left without a
count, but only if no live session, import claim or move still holds the route. The
stored replies to past installs are not used to reconstruct old deletion counts.

Replaying removals onto a backup that predates `thalamus_fragment_delete` does not recreate pending Engram deletion rows.
Replaying the deletion of unused source history from a backup taken before the explicit release cannot recreate its kept-part deletion if Engram has not already accepted it.
A chat deleted while an older runner that did not record fragment deletions was running leaves no deletion of its kept parts behind.

Version 1 of the first three chains reproduces the schema of the squash point: the 59 chains as builds `d298bf681`
through `fed625f31` record them (`fed625f31` is the placed release of that chain set). An
existing store that records any of those 59 chains must record all of them at exactly
those versions. Otherwise, startup and `restore-install` refuse with
`store_before_squash_point`: run the squash-point build first. The squash leaves
those records and the existing schema intact. A fresh install records the three
squashed chains and the independent chains above; a start interrupted while
applying them can finish on restart. The separate payer store (§6) is not part of
the squash.

### Stored data

An answer check needs no new table. The session keeps the applied plan's
optional `answer_check` member. A run that starts with an answer check keeps
`answered`, with the tool's name and the native reply IDs of its successful
calls. This is written with the tool result, before the result can be retired.
It stores no argument or result text. An undo removes the IDs of replies it
removes. An older build ignores the member and drops it when it writes the
run. A newer build does not remind if the member is missing or its tool name
differs from the ending plan's.

The observer writes the reminder send and the
run's `reminded` mark together before handing over the text. The send's
`reminder` marker lets reads identify the landed message without assigning a
sender. Older builds ignore these optional members.

| Area | What it holds |
|---|---|
| Delivery receipts | Delivery receipts and their indexes; see the [delivery receipt contract](delivery-receipt-contract.md). `harness_delivery_landed_text` is an index, not a table: it lists the landed receipts whose request text is still to be converted, so checking for that older text stays cheap however many landed receipts the ledger holds. |
| Runner state | Session, send and run records, the event log, the message index and the records hung off it. `runner_signed_floor` holds each session's signed floor (llm-runner §11.1.1) beside its record: the entry it goes through and the tools digest it was recorded under. It is a table of its own so a rollback build, which rewrites session records with only the members it knows, never drops it. `runner_deleted_calls` keeps content-free identities of a retired session's calls, so late results for them are skipped. `runner_forks` keeps fork answers' records: each fork a head's caller prepared, each question asked on it with its answer, and who may prepare forks, apart from the head's own records so a fork never writes the head's transcript. `runner_scenario_copies` keeps the billing boundary of each native scenario fork, including copies not yet adopted. `runner_send_events` keeps the positions and per-session sequence numbers of send-status notices, which go out through the fact outbox (`harness_fact_outbox`); the numbers live apart from that outbox so pruning acknowledged notices never reuses an id. `runner_tool_catalogs` keeps tool-discovery state apart from the plan baseline the owner sees. `runner_tool_changes` keeps `tool_changed` controls apart from the event log older builds read. A session record lists in `excluded_message_ids` the messages of the harness's own store that the chat leaves out, and in `stopped_message_ids` those of them that a stop left out (a run's unfinished reply, and Claude Code's own sentence about the stop); both are written in one write. On OpenCode 2 and Pi, what a stop left out has no ordinal in the window the compaction provider reads, while what a restart left behind keeps one. A build from before `stopped_message_ids` ignores it, so after a rollback it numbers a stopped reply again, and it drops the member from each record it rewrites. |
| Fact events | Bounded fact streams, each drained on its own and backed by committed source records: the outbox of fact notices (`harness_fact_outbox`), counts of facts skipped by reason (`harness_fact_skipped`), and each stream's pending and dropped counts (`harness_fact_metrics`). |
| Compaction state | Views, the notice outbox and whether the provider has accepted the session's Setup, part numbers, the view each reply was produced under, the highest history version served. `runner_statement_seq` holds the highest statement stamp (`statement_seq`, compaction contract W3.5) each session reserved, raised a block of 1,000 at a time before any stamp of the block is sent, so stamps never go down across a restart. It is a table of its own so a rollback build, which rewrites the progress row with only the members it knows, never drops it. The statement epoch beside each stamp is not stored: every Setup mints one, and a module start sets each session up again. For the same reason the stored "Setup accepted" answer counts only within the process that received it. A view a host couldn't render keeps its fallback (compaction contract W6.6a) in the views' own row (`render_fallback`), which an older build ignores; a start counts the views whose fallback skips one part (`views_with_skipped_edits` in health) with one query over this table's views. |
| Session events | Event bodies retained for retrieval and, until acknowledged, for publication retry. The [publisher's retention sweep](harness-session-events.md#module-publication-and-retrieval) prunes only acknowledged bodies. |
| Compaction replay | `runner_part_omission` keeps OpenCode 2 replay decisions keyed by `(session_ref, mid, part)`. A part is kept (`0`), omitted (`1`), or was shown still running (`2`). Only the running observation can change, once the part settles; omission also requires proof that no rendered number moves. |
| Agent streams | The cursor records the container, the durable end with its SHA-256 state, the position in the harness data, and frame ends not yet confirmed in the cloud. The record index lists the IDs, sizes and digests of OpenCode 2 messages and of the rows of Antigravity's chat databases, not their bodies. The position in such a database (the highest key of each table and the pictures already sent) is in `harness_runner_journal_position`, and the stream's own row holds an empty position in its place. A build from before that table can't read the new kind of position, and one row it can't read would make `agent_streams.restore` fail for every session. The producer starts when the runner is ready. It uses `harness_runner_move_stream` and `harness_runner_move_stream_id` and names each container by session reference. The earlier `harness_runner_agent_stream` and `harness_runner_agent_stream_id` tables remain separate for rollback; their containers used hashed names. |
| Head stream discard | `harness_runner_stream_discard` records a released head's Entorhinal check, outstanding Engram containers, and retry state. A row without an agent is for a session whose stream ends with it: it stays unconfirmed until Engram has said that the stream isn't another computer's, and is deleted if it is. After retirement is confirmed it also fences the producer across restart, so a discarded stream is never written again by that runner. It stays with the runner that owns the stream binding and is not copied by either move path. It stores no chat data and is in its own migration chain, `thalamus_stream_discard`, which older builds ignore. |
| Superseded head backup cleanup | `harness_runner_legacy_discard` records local retry and completion state for each old container. Cleanup only runs with session-reference naming, after Engram confirms the replacement is fully uploaded. Retirement uses the completion marker to skip duplicates. The separate chain lets rollback builds ignore the journal. |
| Routing relay | Account observations (`route.account_observe`) not yet sent to routing, keyed by event id and kept in the order they happened. A row is deleted once routing has it or routing itself refuses it, never on the daemon's refusal, and waits while routing is away, across a stop and across a crash. A row whose answer couldn't be read, that the daemon refuses for a reason no wait changes, or that can't be read back is kept, marked parked, and tried again at the next start. The sender recovers the run's scope from the durable run, not the current session or the queued wire body. Rows without a surviving run scope keep unscoped delivery. |
| Open routing admissions | `harness_runner_routing_admissions` keeps the session, run, admission, routing module, provider, model and account, with the optional upstream origin, whether the session is a head, and whether the relay recorded an account limit. The row commits with its `admission_started` observation and is removed in the same write that queues its `run_finished`. On restart, the relay queues remaining finishes for runs already ended and restores admissions for runs that have not ended. Session retention erases any rows left for the session. `move-sessions` leaves the admissions with the source module's routing identity and outbox. |
| Agent-data moves and runner imports | `runner_move_cut`, `runner_move_reply` and `runner_move_freeze` hold the runner's move state. `runner_move_receive` holds the receiver's staged cut metadata and native import intent and fences the moved stream until handoff. For a chat with sealed older messages, `runner_move_reply` also keeps, under names that begin with `internal.`, the references that `prepare` was told belong to the same move (one move is a cut, `runner_move_cut`), how far this computer filled the stream of a sealed part, and how a part came here: its header with the owner, and whether the session that writes it is still to come. `runner_move_receive.metadata` says when the chat went live here (`activated_at`). `harness_runner_pending_import` holds a staged runner snapshot by session reference, separately from admitted session records. `harness_runner_imported_display` and `harness_runner_imported_media` hold imported display and media data. These tables and the session-ref stream cursors are in version 1 of `thalamus_agent_data`. A staged harness switch records ownership of the moved active messages; the source retains its run records. Imported display data from older switches stays readable. |
| Tool-result cut facts | `harness_runner_tool_result` holds no payloads. Its key is `(session_ref, call_key)`. A pending dispatch records the negotiated result format, incarnation, dispatch count and provider key until the answer is known or the late notice is handled. If the runner shortens the first answer, it records how much it left out (`lines_omitted` and `bytes_omitted`) in the same transaction as the answer. The answer itself is kept in the call's record until its host has stored the result: the provider's whole reply, with only its text for the model shortened. A `tool-result/v1` answer that the older reply rules would read differently is kept with its `result_format`, which older builds ignore. Repeats and late notices never replace those counts. Display serves them as `ToolResultPart.cut`, independent of display limits and any shorter preview the host makes. OpenCode 2 uses the call key embedded in the same part. For separate results the index is `(session_ref, result_mid, result_part)`. Pi verifies the parent chain and suppresses counts if two results claim the same call. Claude Code uses the journal row that identifies the call. Antigravity reserves the exact tool step at dispatch and checks the stored response ID on read. Counts survive call record pruning and moves between computers. Removing the call removes its row, including for Pi's session-prefixed keys. Removing only its result clears the counts and binding but preserves the format for pending late replies. Reused keys start fresh. Session erasure removes all rows. The whole text of a cut result isn't in the store: it lies in a file for up to seven days ([saved tool outputs](module-surface.md#saved-tool-outputs)), which the note in the stored result names. A stored note never changes, also when its file is gone. Older builds ignore the table, so their truncations can leave rows until erasure. Upgrades do not backfill counts. |

During a harness switch, closed messages stay in sealed storage. The destination stages
the active messages and keeps the seal on its staged files until the move is consumed or
canceled. Upgrades keep reading the stored records and file identities of unfinished
switches, so an operator can still cancel them.

The portable runner snapshot remains version 1 for heads without a harness translation
seed. A translated head writes its immutable `translated_seed` member in
`runner_compaction_session.views`. It holds the original cut, the translated tail's ID
and ordinal, its source part number range (if any), and the source's numbering floor.
Snapshots carrying that member are version 2: older decoders refuse the version instead
of dropping the seed. It belongs to the destination and survives both first-view installation
and erasure of the frozen source. This snapshot version does not change the SQLite schema.
| Restore detection | The store's restore marker (§4). |
| Payer queue | OpenCode 2 and Pi `billing` reports waiting for the transcript row their reply became, Pi rows waiting for their report, and payer rows decided but not yet written to the payer store. |
| Retired provider notices | `harness_runner_provider_notice_key`, keyed by `(session_ref, provider, notice_key)`. No current path reads or writes these receipts. Retention erases a session's rows with its runner content. |
| Tool call timing | `harness_runner_call_times` keeps the module's dispatch and answer times for Pi and Claude Code plan calls, keyed by `(session_ref, call_key)`. The times outlive the lane's cached outcome and are erased with the session. |
| Checked tool calls | `harness_runner_pre_tool` holds one row, keyed by `(session_ref, call_key)`, for each call that a plan's `pre_tool` hook rewrote or refused, and none for any other call. `record` is JSON: `args`, the arguments the call was sent with if a hook changed them; `changes`, a list of `{module, hook, phase, op, note?}`; and `refused`, the reason of a call that was not sent. The row is written in the transaction that writes the call's own row, and outlives that row's end, because `run.tool_calls` needs it for as long as the call is listed. It is removed when an undo removes its message and with the session. While the call is open, the `args` column of its own row holds the final arguments too. An older build ignores the table: it takes up a rewritten call that is still open with the final arguments, answers a refused one with its stored error, and lists both as the model wrote them. |
| Hooked tool results | `harness_runner_post_tool` holds one row, keyed by `(provider, provider_key)`, for each call that was sent under a plan with a `post_tool` hook for its tool, and none for any other call. The key is the one the provider was sent, so a read-only call that is sent again has a second row. `record` is JSON: `hooks`, the hooks and user grants the call's result passes, as the plan named them when the call was sent; `changes`, a list of `{module, op, note?}`; and `unavailable`, a list of `{module, withheld}`. It never holds any text of the result. The row is written in the transaction that writes the call's own row and completed in the one that writes its outcome, and a trigger removes it with the call's own row, unless the call was handed back and its result is still owed. The reader of the providers' late results looks a call up here before it stores an entry in `harness_late_result`: a result of a call with a row is never stored there. An older build ignores the table and stores such a result as it comes. |
| Hooks in force and changed messages | No table and no migration: optional members in records that are there already, which older builds ignore. A run's record names the plan generation whose hooks it started with (`hook_generation`). The session's `change.run_hooks` keeps the step-transform items and user grants of such an earlier generation from the moment a newer plan is accepted, and drops them once no live run names it. A send's record has `changed_by`, the modules that replaced text of its message, never the text. The session's `changed_messages` says that there is such a send, so that reads of other chats look up nothing. For a moved chat, `harness_runner_imported_display` has a row of the kind `changed_by` for each changed message. After a rollback to a build without these members, a changed message keeps its new text and may be served without `changed_by`. |
| Tool call routes | A nullable `tool_route` column on `harness_runner_tool_call` freezes the model's selected machine argument with the dispatch intent. The existing `provider` and `args` columns hold the resolved target and stripped arguments. The column is already present at the squash point. |
| Step refusals | `harness_runner_step_refusals` keeps one named run and refusal reason per session. The refusal is consumed in the same write that records the run's end; accepting a queued refusal stores it together with its report acknowledgement. |
| Model-request guards | `harness_runner_run_request_facts` keeps one row per session for its newest run that made a model request: the run id, first-request-seen and final-step facts, and storage time. The row is replaced with a later run's kept step answer, survives the run ending, and is erased only with session retention. Keeping the response to a new prompt's `PRE_USER` hooks clears its final-step fact in that transaction; replaying an older step answer cannot re-arm it. The final-step fact also covers a run with an output cap, preventing continuation after its end. Legacy id-less requests keep these guards and facts only in memory, lost at restart; no current installed plugin uses that compatibility path. |
| Report acknowledgements | `harness_runner_report_acks` keeps `(session_ref, key)` and the restore epoch for each accepted queued report, without response-cache eviction. Each drain carries the producer's entire queue; acknowledgements absent from it are deleted. An acknowledgement under another epoch does not count. No legacy `outbox.acked` response-cache rows are imported. |
| Message part numbers | `harness_runner_message_numbers` keeps, per `(session_ref, ordinal)` on the session's current history line, the message's id and the lowest and highest part number its parts take (both null when none of its parts takes one). A row is written in the write that takes its message into the index, counting on from the row of the message before it; the messages after the session's compaction cut (its whole history before its first cut), which every model request maps, get the rows they lack from that mapping the first time a request maps them; the messages below the cut get theirs from the background fill (`runner_number_fill`). An undo that removes the session's newest messages in place deletes their rows, as it deletes their message index rows; a rewrite that moves the session to a new history line (`harness_runner_lineage`) deletes the rows of the messages that line no longer holds. No text and no part id is stored. A read of a session's messages before its window numbers each message from its row (a message with no row, or one the fill wrote below the window before its count passed its check, waits for the fill; a row that doesn't fit its message is deleted with the rows below it and filled again; a message in a stretch of `runner_number_unknown` is served without numbers). Within the window, the runner compares each message's mapped lowest and highest part numbers with its stored numbers, skipping comparisons it already made for the same message and mapped numbers. It logs `message numbers differ` at most once per message while it remains in the window during that module run. `move-sessions` copies a session's rows with it. |
| Part-number fill | `harness_runner_number_fill` keeps one row per session: the history line it was taken on, `state` (`filling`, `filled` or `unfillable`), the oldest row of the run the walk down started from (`start`), the lowest ordinal it has filled (`frontier`), whether the count at the walk's end was checked, how far up a moved session's moved history is numbered by position (`forward`, `forward_high`), and, for an `unfillable` session, the number its first numbered part would take (`found`) and the one it must take (`expected`). A build that knows `runner_number_unknown` doesn't leave a session `unfillable`: a count that misses fixes that history as a stretch with unknown numbers and the fill completes (`filled`); it reads an `unfillable` row an older build wrote as such a stretch, and fixes it before any read. The fill walks down from the oldest row of the run that reaches the window, 64 messages a step, counting each message's numbered parts from its own body, and writes their `harness_runner_message_numbers` rows and its new frontier in one short write per step, so a restart resumes where it stopped. A session found on another line than its row names starts again. `move-sessions` copies the row; retention erases it with the session's content. |
| Unknown numbers | `harness_runner_number_unknown` keeps at most two rows per session, one per `kind`: `down`, the history below the window's base down to the session's start (or a moved session's move cut), and `moved`, a moved session's moved history up to the move's cut. A row is written the first time the fill finds that stretch's numbers unknown (`cause` `count_missed`: counting its numbered parts down from the window doesn't land on the checkpoint below; `unreadable`: one of its messages no longer matches the body taken in), before any read serves an entry of it, and is never changed after: its first and last index ordinal and the ids of the messages there, the checkpoints bounding it (`low`, `high`: its parts were shown numbers in `low+1..=high`), and the newest of its messages holding a numbered part (`through_mid`, which every view must cut through or past). The stretch's `harness_runner_message_numbers` rows are deleted in the same write. A row holds for as long as the session's current line still has its first and last message at those ordinals, so a rewrite that leaves them in place keeps it. Reads serve the stretch's entries without part numbers, marked `numbers_unknown`, to a provider that declared `compaction-numbers-unknown/v1`, and refuse them `numbers_unknown` to any other; a read naming one of its numbers is refused `numbers_unknown` with those numbers. `move-sessions` copies the rows; retention erases them with the session's content. |
| Deferred native Stop | `harness_runner_deferred_interrupts` keeps the exact native run/process target for a Stop accepted while a holder-kept host is unreachable or not yet attached to this module instance. The intent commits with the interrupted run and is settled only after the matching native stop completes. The `move-sessions` command refuses a session with an unsettled intent; retention erases the intent with the session's content. |
| Retired step journal | The current runner adds no rows to it. The tables remain so that retention can erase the rows an older build wrote, `move-sessions` can recognize and refuse a session that still has them, and a rollback to such a build still opens the store. |

`harness_outbox` and `harness_callback_refusal` are no longer written or read. They
stay so a rollback build still opens the store.

A run waiting for a plan reset is still indexed as `active`. Its restart record
has an optional `plan` member with the first pause's error and start time, the known
reset, the most recent attempt and its backoff, and whether the run is going on.
It also keeps the most recent host error so startup can release an admission if
the previous process stopped after writing the pause. The polling schedule itself
is not stored: a recovered wait checks routing again. The restart kind is not
changed, so a build without plan waits reads it as an ordinary restart and can
continue the turn without honoring the new pause.

An in-flight fork question can record its own spending hold, the checks it sent to the
Spending Tracker and which granted steps are accounted for. Older builds ignore these optional
members; there is no new table. A native fork reply can use the existing held-step
index so its bill can still be matched to the hold after the question ends.

### Adding a migration

Add the next version of the owning crate's chain; never edit a version that shipped.
A store never reruns a recorded version. The schema-baseline test starts a copy of
`test-vectors/store-schema-baseline.sql`, one of `store-schema-0.1.0.sql` (the first
public version, never rewritten) and a fresh store, and compares their stored schema
text. Run it with `THALAMUS_WRITE_SCHEMA_BASELINE=1` only to move the first of these on
deliberately. Raising a chain version also raises the rollback floor (§5).

### Personal chats

Once a person's own OpenCode 2 or Pi has asked for it, the module
opens `<module data folder>/personal/personal.db`. This private SQLite store has its own
writer lease, namespace, delivery ledger and high-water state. It uses the same runner
migration chains as `store.db`, but neither runner can see sessions in the other's database,
even when both use the same session reference. An older build ignores the personal folder.

The separate `thalamus-personal-apps` migration chain exists only in `personal.db`.
It records a random store ID for each app and canonical store path, and a random
profile ID for each store and canonical configuration folder. Chat rows keep the
live scope record, last use, Pi journal and fork location when present, and the
latest reported undo. The scope epoch allocator outlives deleted chats so reopening
a name cannot reuse an ended epoch. The runner's session record keeps its frozen
plan and provider-specific chat identities. The store is still release format 1.

The additive `thalamus-personal-tasks` database migration adds tables only in
`personal.db`. They keep the chat's most recently admitted profile, folder and
project, the key for opaque sign-in IDs, and background task receipts. A receipt
records the question's identity, a keyed digest instead of the question text,
which app process took it, and the result. Erasure discards the result text and
leaves a short-lived record so callers can tell that the chat was deleted.
Task receipts expire after a day or when the conversation ends. This migration
does not change the managed store's release number.

The personal runner does not publish managed session events, stream histories to backup,
seal closed history or collect payer records. The personal store is not yet included in
the backup catalogue or restore commands. If it is damaged or from a newer build, the
module reports the personal store problem and continues to serve managed chats.

## 3. Removals journal

Deletions that must stay deleted when an older copy of `store.db` comes back are
journaled outside the database, in `<store folder>/removals/journal`, before they are
applied. Every open of the store replays the records the database has not applied
yet, and a record of an unknown kind refuses the open rather than serving deleted
data. Expired runner sessions are journaled this way. `restore-install` replays the
live journal onto a restored copy before placing it.

A session is retired when its tombstone and writer fence commit. Runner content is
then erased in bounded transactions, before external-copy cleanup. A restart or
journal replay finishes pending erasure before the store is served. A rollback build
can open a part-erased store and still refuses access to the retired session, but it
does not finish erasing the remaining rows; a build that knows the worklist does.

## 4. Restore detection

Engram backs up `store.db` and restores copies to a directory the operator chooses.
When the operator puts an older copy in place, the counters in the store rewind,
but some numbers have already been seen outside it: tag numbers
the model read, notice and event sequence numbers consumers deduplicate on, and
history-line numbers. `store.high-water`, an owner-only file beside the store that the
backup catalog excludes, records how far each counter family has been handed out.

At start the module compares the store with that file. When the store was replaced by
an older copy, it moves every counter past what was handed out before, moves the
affected sessions onto new history lines and records a `store_restored` event, before
anything is served. [The module README](../crates/thalamus-harness-module/README.md#operator-placing-a-restored-store)
describes placing a whole backup with `restore` and a single store with
`restore-install`. On a new computer `restore` leaves no `store.high-water` beside the
backup's store: nothing says how much was handed out since, so every counter jumps past
what it can have reached. The payer store has a file of its own for this, and gets a new
incarnation the same way. It also notes when that was (`restored_at_ms` in `payer_meta`): a
reader's watermark from before then deletes none of its rows.

A failed read of `store.high-water` holds the start and is tried again, without rewriting
the file or treating the store as restored. If the file can be read but its contents are
invalid, the module repairs the store as it does when the file is missing.

The same repair runs after the computer stopped without a clean stop of the module and
then started again, because the last numbers may not have reached the disk. In both cases
a session with an unfinished run or message is recovered at the start. The repair starts no
host for the others: each is marked, and the first operation that needs its host (a
message, a history read, a side question, a move) first takes in what the host holds beyond
the store.

`restore` and `restore-install` check holder records before taking the store lease and again after
taking it, before placing the copy. They refuse with `hosts-may-be-alive` (exit `1`) if a
record cannot be read or names processes not proven gone. A refusal on the second check
can leave the lease epoch advanced, but the store is not replaced. Kept hosts can outlive
the module and carry runs and messages newer than the restored store. Stop the module
with a terminal stop (`ck module stop thalamus-harness`), which ends its hosts, then run
the restore again; a restart-mode stop is not enough.

Sealed history is written under `closed-history/` using the session-storage key from the vault.
The session store records which parts hold a chat's earlier messages. A backup needs both the
session store and the archive, and a restore needs access to the same key. A move to another
computer carries the parts the chat needs; temporary arrivals are not backed up.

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
| Only the staged build has it | Safe, since older binaries ignore a new chain, and listed. One exception: a build without `runner_window` expects every message of a session from the first, so a store holding a session whose earliest messages were pruned needs both the staged build and the rollback to report `runner_window` or `thalamus_ledger`. |
| Only the store has it | Listed. Unknown chains are ignored; the squash build separately checks its 59 retired chains against the squash point before it opens or restores a store. |

It also refuses a store that has applied removals while its removals journal is
missing, or whose journal ends before what the store has applied. An unmeasurable
rollback binary is an error. For a rollback build known to predate `--migration-chains`,
`--rollback-predates-chains` lets the check continue with unknown rollback versions if
the binary cannot report them. It still refuses advancing shared chains and pruned
runner history. An unfinished re-import or a pending release of a never-started import
requires both builds to report `thalamus_import_deletion`. The check opens the store
read-only. Exit codes: `0` safe, `1` refused,
`2` could not measure, which must be treated as refused. Its cases are tested by
`probes/test_rollback_floor_check.py`. The procedure is in
[deploy and roll back](deploy-and-rollback.md).

## 6. The payer store

Who paid for each model request the module's sessions send is kept in a second SQLite
store, `<module data folder>/payer/payer.db`, apart from `store.db`. Astrocyte reads
this store; Thalamus is its only writer. See the
[schema migrations](../crates/thalamus-harness-runner/src/payer/store.rs) and the
deletion rule below.

- **Schema.** The `payer` namespace of that store's own `cortexkit_schema_version`
  records the migrations. Version 1 creates `payer_meta` (`schema_version` `1`,
  `incarnation`), `payer_session` and `payer_record`. Version 2 adds nullable
  `admission_id TEXT` to `payer_record`. It records version `2` in both the `payer`
  namespace and `payer_meta.schema_version`. The separate `payer_runs` namespace's
  version 1 adds nullable `run_id TEXT` and `turn_id TEXT` without changing either
  payer version marker. Builds that know payer schema 2 still open the store and
  leave the new columns NULL when they insert. Pre-existing rows also have NULL in
  both columns. Readers must check for the new columns rather than infer their
  presence from `payer_meta.schema_version`. `--migration-chains` lists only
  `store.db` chains. A build that predates the payer store never opens the file;
  a build that knows only schema 1
  refuses a schema-2 store as `payer store schema ahead`.
  The separate `payer_paid_credits` chain adds `paid_credits` (NULL or 1) and `provider_paid_credits`
  (NULL, 0 or 1). Routing's estimate goes in the first column and no provider
  supplies the second yet. NULL means unknown, not that the plan covered the
  request. This chain also leaves `payer_meta.schema_version` at `2`.
  The `payer_sign_in` chain adds nullable text
  `sign_in_provider` and `sign_in_method` without changing that version. Each
  describes the credential selected for that attempt: what the sign-in plugin's billing
  report names in `sign_in` (`provider`, `auth_method`), or else what routing named with
  the account. Neither is inferred from a credential name or the model provider. A missing fact stays NULL.
  A repeated attempt keeps its first record, even if a later report has more
  information about the sign-in.
- **Incarnation.** A random id written when the store is created. The store has its
  own `store.high-water` beside it. With the intact sidecar from a terminal stop,
  detected row loss gives the restored payer store a new incarnation. The repair also
  advances an existing `payer_record` SQLite sequence. A copy made before the first payer
  row has no sequence to advance; readers must key their cursor by incarnation and
  sequence. A copy with no loss keeps its incarnation.
- **Restore and undo.** A restore from another computer sets aside this computer's payer store
  and stages a SQLite snapshot of it, including committed WAL rows, beside the restored payer
  database. The undo record keeps the highest billing sequence in the backup; undo stages a
  snapshot with that cutoff, so only bills written after placement are taken back. A repair
  from this store's own backup leaves the payer store alone. Pending snapshots also travel
  with each exchange under `payer/carried/<number>/`, each with `payer.db` and `from.json`.
  At startup the payer writer takes them in order, preserving timestamps and assigning new
  sequences only to unseen attempt IDs. A full placement keeps declarations even for sessions
  without bills; an undo carries declarations only for the bills it takes back. It gives imported rows
  a fresh pruning grace period without changing the incarnation, and removes each snapshot
  only after its rows commit. An unreadable snapshot is left for inspection and does not stop
  the module from starting.
- **Sessions.** `payer_session` is written for the hosts the module configuration's
  `payer.declare` names ([module surface](module-surface.md#21-configuration);
  `claude_code`, `opencode`, and `pi` by default): right after the commit of the runner
  write that records a session with its host session (created, adopted or relaunched),
  before that write returns, and at start for every session already
  recorded, so it exists before the session's first request goes out, and a host added
  to the setting has its live sessions declared at the start that adds it. A runner write
  that is rolled back changes neither the declaration nor which sessions count as ended.
  `harness` is the step feed's host name (`claude-code`, `opencode`, `pi`), `session`
  the host's own session id, `owner_principal` the attested owner. Rows of a host the
  setting leaves out are written all the same.
- **Rows.** One `payer_record` per request that reached the provider. The Claude Code
  gateway reports each request it forwarded. For a stored reply, `step_ref` is the header
  `request-id`, or the provider's message ID when that header is absent; a report with no
  stored reply has no `step_ref`. OpenCode 2's and Pi's auth plugins send a `billing` report through the
  routing accessor; `primary` reports wait in `runner_payer_queue` for their stored row
  (OpenCode 2 by usage, Pi by the provider's response id), and every other
  kind goes out at once with its own `usage_json`. If a request had several physical
  sends, the one whose reply is stored takes the transcript row; other sends keep
  their own usage. An OpenCode refusal report can also match an already stored
  errored reply with agreeing usage. The runner keeps only the eight most recent
  unmatched errors with counts per session, for the same waiting window as Pi's
  response IDs. OpenCode's transcript model is the requested model; the matched
  payer row keeps the serving model from the billing report.
  OpenCode 2 and Pi `main` rows carry SQL NULL in `usage_json` unless the billing
  report supplies both cache-write lifetime counts. With both present, the value is
  exactly `{"cache_write_5m_tokens": N, "cache_write_1h_tokens": M}`: two non-negative
  integers, no other members. A missing part is never filled with zero; a reported
  zero is kept. The transcript remains the source of usage: Astrocyte applies this
  split only when its sum equals the transcript call's cache-write total. Both parts
  are retained even if the report's own total disagrees, with a warning naming the
  session, attempt and counts. Claude Code `main` rows stay NULL because its session
  file already carries the split. Other kinds keep their existing full usage envelope.
  Claude Code responses interrupted mid-stream wait in the same queue as plugin reports. A cut with a
  stored reply matches by request id or provider message id in either arrival order.
  A cut with no matching reply leaves the queue at the usual deadline as a
  `failed_before_row` charge with only the gateway's reported counts.
  A matched stopped step carries the
  full usage envelope in its `main` row, including any
  reported cache-write lifetimes and an `estimated` list when estimates were needed.
  Astrocyte must use that envelope rather than native usage. Completed steps keep
  the old format.
  The end-of-request report may carry `cache`,
  the step's actual cache lifetime and warming (`ttl_ms`, an integer number of
  milliseconds, or `implicit: true`, never both, plus optional `warming` with boolean
  `on` and optional `stop_reason`). Its shape and consistency rules are
  llm-runner's `cache::Report`. A `cache` that doesn't decode, or that fails that
  shape's check, is left off the step's hint; the payer row and its usage are kept.
  `payer_record` does not store `cache`. Decided rows wait in the same namespace's
  outbox until a background writer copies them to `payer.db`, so a restart loses none.
  Forwarding does not wait for the background write to `payer.db`. The pre-send budget
  check can read and write `store.db`.
- **Admission ids.** An `admission_id` identifies routing's authorization to use an
  account on a run. If routing's chosen answer also carries a budget hold, Thalamus
  stores the same id with the hold. A matched model step's `payer_record.admission_id` stores that id,
  not the `hold_id`. New rows without a matched held step also stay NULL. The Spending
  Tracker can use the id to match spend to the hold placed under that admission.
- **Runs and turns.** `run_id` is the runner's ID for the run that made the attempt;
  on that runner session it opens the run through `run.status` and `run.result`.
  `turn_id` is the same opaque ID as in that run's `turn_started` and `turn_ended`
  [session events](harness-session-events.md#turns). It uses the runner session
  reference, not the native `payer_record.session`. OpenCode 2 and Pi stamp every
  attempt in a group matched to a stored reply with the reply's run, independently of
  whether it had an admission. Claude Code uses the gateway's admitted run at send
  time, including failed attempts with no stored reply. With `keep_warm: tool_waits`,
  Claude Code can send a request to keep the provider cache alive while a run waits
  for tools. That request is charged to the run when the gateway knows it is still
  waiting at send time. Session-level warming, fork requests and reports without a
  known run leave both columns NULL. See the
  [head and worker capture](../crates/thalamus-harness-module/test-vectors/payer-runs-v1.1/).
- **Deletion.** A finished session's rows are deleted once Astrocyte's `watermark.get`
  is at or past each row's `recorded_at_ms` plus 60 seconds. If the daemon catalog
  confirms Astrocyte is not installed, the same 60-second row age is measured against
  the clock instead. An unreadable catalog does not authorize that fallback. The
  session's `payer_session` row goes with its last row; the run and turn IDs go with
  their payer row. A live session's rows stay.
- **Retention in `store.db`.** A retired session's queued reports go out to the outbox
  as leftovers, and its queue rows are erased with its other content tables. A pending
  reply's run link is in its own additive namespace and is deleted with the pending
  reply on match, expiry or retirement.

## 7. Which programs the sign-ins need

`<module data folder>/harness-sign-ins.json` tells the offline doctor whether a missing
program is one somebody needs. It is owner-only and replaced as a whole:

```json
{"at_ms": 1800000000000, "claude-code": true, "antigravity": false}
```

Each answer says whether the vault holds an active login that the module may read and
that the program would run on. The file has no account, credential id or address. The
module writes it from the vault listing it reads every five minutes for what Claude Code
serves; without a Claude Code program that listing is read for this file alone, and the
served list stays empty. It writes when an answer changes, and once a day while nothing
changes. A listing that fails or is refused leaves the file as it is.

The doctor ignores a file that is missing, damaged, dated ahead of the clock or older than
seven days. A start with Claude Code switched off removes the file, since nothing would
correct it. It isn't backed up.
