# Delivery receipt contract

This document defines how `ck-thalamus-harness` records a message delivered into
a hosted session, and what its receipts promise. The ledger is
`thalamus-harness::ledger`; its tests are in `crates/thalamus-harness/src/ledger/tests.rs`
and run as `cargo test --locked -p thalamus-harness --lib`.

## 1. Principle

**A delivery reaches the host at most once, and its receipt says what is known
about it, never more.** When the module cannot tell whether a delivery landed,
the receipt says `outcome_unknown` and the delivery is not sent again. Host history
can prove that it landed. Confirmed host exit and absence from the relevant history
can prove that it never landed.

## 2. The request

A delivery request is immutable once accepted:

| Field | Values |
|---|---|
| `delivery_id` | The llm-runner's delivery id (prefix `llmr:`), or the module's tracking id for a provider delivery. |
| `session` | The module's session handle. |
| `class` | `steer` (reach the running turn) or `queue` (start the next turn). |
| `origin` | `person` or `system_notice`. |
| `text` | The message text. |
| `template` | Optional id of the plan template from which the text was rendered. |
| `model` | Optional provider, model and variant to select on a host that keeps the model on the session. |
| `caller` | `core`, or `provider` with its provider id, delivery id and scope. |
| `hold_limit` | Milliseconds added to the acceptance time to record `hold_deadline`; `null` uses the module default of 60,000. The runner does not expire receipts by this deadline. |

Accepting the same `delivery_id` again with byte-identical text and metadata
returns the stored receipt unchanged. A retry does not update the original `template`
or `model`. Different text is refused as
`DeliveryIdTextMismatch`, a different session, class, origin, caller or hold limit
as `DeliveryIdMetadataMismatch`, and either refusal changes nothing. Proven by
`ledger::tests::same_id_and_exact_text_returns_the_current_stored_receipt`,
`ledger::tests::different_text_is_refused_without_changing_any_stored_state` and
`ledger::tests::retries_cannot_retarget_or_change_delivery_metadata`.

A provider may deliver only into the exact session and scope that called one of
its tools: `ledger::tests::provider_targets_require_the_exact_durable_provider_session_scope`.

## 3. States

The receipt state is a closed set:

| State | Meaning |
|---|---|
| `accepted` | Durable in the ledger; not yet given to the host. |
| `handed_to_host` | The adapter recorded the handoff before forwarding. This does not prove the host received it. |
| `landed` | Observed in the host. Carries `via` and `evidence` (§5). |
| `not_sent` | Provably never reached the model. Carries a `reason` (§6). |
| `outcome_unknown` | A handoff was recorded, but whether it landed cannot be established. |

`landed` and `not_sent` are final. `outcome_unknown` is final unless host
evidence settles it (§4).

## 4. Transitions

Only these transitions are allowed. An attempt to write any other transition,
including writing the current state again, is refused as `InvalidTransition`:

| From | To | Condition |
|---|---|---|
| `accepted` | `handed_to_host` | The adapter recorded the handoff; it can still fail before forwarding. |
| `accepted` | `not_sent` | Refused or otherwise proven not to have been handed off. |
| `handed_to_host` | `landed` | Landing evidence found. |
| `handed_to_host` | `not_sent` | The host provably did not deliver it, for example withdrawn by an interrupt. |
| `handed_to_host` | `outcome_unknown` | The outcome cannot be established, including an in-flight delivery at restart whose host did not outlive it, and one whose host's end its holder proved. |
| `outcome_unknown` | `landed` | Only with `host_history` evidence. |
| `outcome_unknown` | `not_sent` | Only with reason `host_exited_before_landing`. |

The rule is enforced twice: by the Rust check in `transition_in` and by the
`harness_forward_only` SQLite trigger, so a write that bypasses the Rust code is
still refused (`harness_invalid_transition`). Proven by
`ledger::tests::only_declared_forward_edges_are_allowed_in_api_and_sql`,
`ledger::tests::outcome_unknown_moves_to_not_sent_only_when_the_host_exited_before_landing`
and `ledger::tests::trigger_admits_only_the_host_exit_edge_out_of_outcome_unknown`.

A repeated `land_named` call for an already landed receipt with the same host
metadata returns the stored receipt. It does not attempt a transition or notify
the listener again; different host metadata is refused.

The restart sweep moves receipts without a host event. Once a start has its hosts
(the OpenCode 2 server adopted from its holder, the hosted Pi heads registered as
recovering), every `handed_to_host` delivery becomes `outcome_unknown`, except one
handed to a host that a holder kept across the restart. That one stays `handed_to_host`
and settles from its host: it lands when the host stores it, and it becomes
`outcome_unknown` when the holder proves the host's end (its `exit` notice, the holder
lost with the host proven gone, or every recorded process gone at a start). A stop that
keeps the hosts sweeps the same way; a stop that ends them sweeps every in-flight
delivery. None of the swept deliveries is queued to be sent again:
`ledger::tests::restart_sweep_marks_only_in_flight_unknown_without_resending`,
`ledger::tests::restart_sweep_except_leaves_the_kept_deliveries_in_flight` and
`runner::tests::held_hosts::a_delivery_in_flight_to_a_held_host_survives_the_restart_sweep_and_lands_from_the_host`.

When the holder proves the host ended, a pending run whose prompt already
landed ends `interrupted`, even if the runner had not yet reflected the landing in
the run's state. The receipt stays `landed`. A prompt still waiting for its first
handoff can go to the next host; it does not take the old host's end reason.

An `outcome_unknown` delivery on a host no holder keeps is given up after 120 s
(`DELIVERY_RECONCILE_WAIT_MS`): its send is delivered `unknown`, and a run it would
have started ends. A delivery on a host a holder keeps has no such deadline; only its
host settles it:
`runner::tests::held_hosts::an_unknown_delivery_on_a_held_host_outlives_the_reconcile_deadline`
and `runner::tests::held_hosts::a_held_hosts_end_settles_the_delivery_handed_to_it`.

The first start after a restore from the backup settles every delivery of a send that isn't
settled before anything is served, whatever host it had. A `handed_to_host` delivery becomes
`outcome_unknown`. So does an `accepted` one, through `handed_to_host` in the same
transaction: this copy of the store knows of no handoff, but the computer that the backup is
from may have made it since. Neither waits for host evidence, and neither is handed over
again: `runner::from_backup::tests::a_receipt_that_says_nothing_final_gets_an_unknown_outcome`.

## 5. Landing evidence

`via` is one of `native` (the host's own input path), `emulated` (the module
wrote the message into the host's history itself) or `interrupt_restart`.
`evidence` is one of:

| Evidence | Carries |
|---|---|
| `host_history` | The `message_id` of the host-history entry holding the delivery. |
| `emulated_provider_completion` | The `request_id` of the provider completion that carried an emulated steer. |

`emulated_provider_completion` is accepted only with `via: "emulated"`, on a
`steer`, for which an emulated record exists:
`ledger::tests::emulated_landing_requires_provider_completion_and_a_persisted_steer`.
A system notice may land natively; core must not assume notices are always
emulated: `ledger::tests::system_notice_lands_natively_with_host_history_evidence`.

The current hosts do not emulate steers by inserting messages directly into host
history. The ledger still checks emulated landing evidence against a stored record
for compatibility with earlier builds.

## 6. Not-sent reasons

A closed set:

| Reason | Meaning |
|---|---|
| `recheck_unavailable` | The delivery was still pending before handoff when the host was found ended. Older builds also used this when they could not check whether the delivery still applied. |
| `no_longer_current` | The delivery no longer applies, for example because its session was retired or the delivery was retracted. |
| `adapter_refused` | The adapter refused it; carries the typed `refusal`. After handoff, a receipt may also carry `not_forwarded` proof that the prompt never went to the host, with a `cause` and, if blocked by an earlier delivery, its `blocked_by` id. |
| `withdrawn_by_interrupt` | Handed to the host, then removed from the host's queue by an interrupt before reaching the model. |
| `host_exited_before_landing` | The host is confirmed dead and its history after the recorded anchor lacks the delivery. The only reason that settles `outcome_unknown` as `not_sent`. |

Proven by `ledger::tests::pre_handoff_adapter_refusal_keeps_its_typed_reason` and
`ledger::tests::handed_over_delivery_withdrawn_by_interrupt_is_not_sent`.

## 7. Following receipt changes

Each committed state change is reported to the ledger's receipt listener
(`Ledger::on_receipt_change`) after its transaction commits, in commit order, as
the state it left and the receipt it now holds. A refused or failed write commits
nothing and reports nothing:
`ledger::tests::receipt_changes_reach_the_listener_in_commit_order_and_write_no_callback_rows`
and `ledger::tests::failed_receipt_write_rolls_back_and_reports_no_change`.

- The listener first receives the change to `outcome_unknown`. When host evidence
  settles the receipt, the next change carries `outcome_unknown` as its previous state:
  `ledger::tests::unknown_resolves_to_host_history_once_and_reports_the_correction_in_order`.
- A provider delivery keeps its caller and the provider's own delivery id on every
  revision:
  `ledger::tests::provider_delivery_keeps_its_own_id_and_reports_every_revision`.
- The listener is not durable: a change committed while nobody listens is not
  replayed. A listener that must not miss one reads the receipts it follows when
  it starts. In `ck-thalamus-harness` the llm-runner is the listener: an outcome of
  one of its own deliveries notifies its watcher (`wake_on_outcome`, registered in
  `Runner::with_hosts`, `crates/thalamus-harness-module/src/runner.rs`). Between
  sweeps the watcher waits until it is notified or until one second has passed, then
  runs a sweep (`Runner::spawn_watcher`,
  `crates/thalamus-harness-runner/src/runner/events.rs`, and `Runner::sweep_beside` in
  `events/sweep_tick.rs`). A sweep in progress is not cut short by a notification: it
  visits the sessions selected for that sweep. A visit that has to wait, for its harness
  above all, goes on in a task of its own while the sweep takes the next session; at most
  four visits go on at a time, and a session is never visited twice at once. An outcome
  that arrives meanwhile starts the next sweep as soon as this one ends. The one-second
  figure bounds the idle wait, not the time between sweeps. After a start, the runner's
  recovery scans every stored session and the watcher's first sweep visits every session,
  including one whose delivery got an outcome while no runner listened. Later sweeps retry
  sessions whose recovery is pending.
- Receipts survive reopening the store:
  `ledger::tests::every_receipt_state_survives_reopening`.

Builds before this one wrote each outcome to a callback outbox (`harness_outbox`,
with refusals in `harness_callback_refusal`) for an outside receiver to drain.
Nothing receives those callbacks any more, so the ledger neither writes nor reads
them. The tables stay, so the schema is unchanged and a rollback build still opens
the store; rows an older build wrote are left as they are:
`ledger::tests::callback_rows_an_older_build_wrote_are_left_untouched`.

## 8. Schema and moves

The delivery ledger is part of the `thalamus_ledger` migration chain (see [data model](data-model.md)).
A ledger recorded at a version newer than the binary is refused before it is
opened: `tests::schema_ahead_is_refused_without_opening_ledger` in
`thalamus-harness-module`. While a session is frozen for a move to another machine,
the ledger refuses writes to its deliveries as `SessionMoving`.

## 9. What is not guaranteed

- `landed` records the evidence in §5: host history or a provider completion that
  carried an emulated steer. It does not say the model acted on the delivery.
- The ledger does not lock another program's files. A person typing into the same
  host can change its history; the runner re-reads history rather than assume it.
- How quickly a turn's end is observed differs by host.
