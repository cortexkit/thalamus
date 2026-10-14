# Delivery receipt contract

This document defines how `ck-thalamus-harness` records a message delivered into
a hosted session, and what its receipts promise. The ledger is
`thalamus-harness::ledger`; its tests are in `crates/thalamus-harness/src/ledger/tests.rs`
and run as `cargo test --locked -p thalamus-harness --lib`. The wire bytes of the
receipts sent to core are in [harness core wire vectors](harness-core-wire-vectors.md).

## 1. Principle

**A delivery reaches the host at most once, and its receipt says what is known
about it, never more.** When the module cannot tell whether a delivery landed,
the receipt says `outcome_unknown` and the delivery is not sent again. Only
evidence read from the host's own history settles that uncertainty.

## 2. The request

A delivery request is immutable once accepted:

| Field | Values |
|---|---|
| `delivery_id` | Core's effect id, or the module's tracking id for a provider delivery. |
| `session` | The module's session handle. |
| `class` | `steer` (reach the running turn) or `queue` (start the next turn). |
| `origin` | `person` or `system_notice`. |
| `text` | The message text. |
| `caller` | `core`, or `provider` with its provider id, delivery id and scope. |
| `hold_limit` | How long, in milliseconds, an accepted delivery may wait; `null` takes the module default of 60,000. |

Accepting the same `delivery_id` again with byte-identical text and metadata
returns the stored receipt unchanged. Different text is refused as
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
| `handed_to_host` | Given to the host; landing not yet observed. |
| `landed` | Observed in the host. Carries `via` and `evidence` (§5). |
| `not_sent` | Provably never reached the model. Carries a `reason` (§6). |
| `outcome_unknown` | Given to the host, and whether it landed cannot be established. |

`landed` and `not_sent` are final. `outcome_unknown` is final unless host
evidence settles it (§4).

## 4. Transitions

Only these edges exist. Every other change, including a repeat of the current
state, is refused as `InvalidTransition` and changes nothing:

| From | To | Condition |
|---|---|---|
| `accepted` | `handed_to_host` | The runner handed it to the host. |
| `accepted` | `not_sent` | Refused or expired before handoff. |
| `handed_to_host` | `landed` | Landing evidence found. |
| `handed_to_host` | `not_sent` | The host provably did not deliver it, for example withdrawn by an interrupt. |
| `handed_to_host` | `outcome_unknown` | The outcome cannot be established, including every in-flight delivery at restart. |
| `outcome_unknown` | `landed` | Only with `host_history` evidence. |
| `outcome_unknown` | `not_sent` | Only with reason `host_exited_before_landing`. |

The rule is enforced twice: by the Rust check in `transition_in` and by the
`harness_forward_only` SQLite trigger, so a write that bypasses the Rust code is
still refused (`harness_invalid_transition`). Proven by
`ledger::tests::only_declared_forward_edges_are_allowed_in_api_and_sql`,
`ledger::tests::outcome_unknown_moves_to_not_sent_only_when_the_host_exited_before_landing`
and `ledger::tests::migrated_trigger_admits_only_the_host_exit_edge_out_of_outcome_unknown`.

Two sweeps move receipts without a host event:

- **Hold expiry.** An `accepted` delivery past its hold deadline becomes
  `not_sent` with `recheck_unavailable`. A delivery already handed to the host is
  never relabelled by expiry:
  `ledger::tests::hold_limits_use_the_passed_clock_default_and_explicit_limit`.
- **Restart sweep.** When the module opens its ledger, every `handed_to_host`
  delivery becomes `outcome_unknown`. None of those deliveries is queued to be sent
  again:
  `ledger::tests::restart_sweep_marks_only_in_flight_unknown_without_resending`.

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

An emulated steer's bytes and anchor are fixed when first recorded, and its
hand-over into host history is recorded exactly once, after which it is no longer
re-inserted: `ledger::tests::hand_over_is_recorded_exactly_once_and_stops_reinsertion`.

## 6. Not-sent reasons

A closed set:

| Reason | Meaning |
|---|---|
| `recheck_unavailable` | The currentness check before handoff could not answer, or the hold limit passed. |
| `no_longer_current` | The currentness check said the delivery no longer applies. |
| `adapter_refused` | The host adapter refused it before handoff; carries the typed `refusal`. |
| `withdrawn_by_interrupt` | Handed to the host, then removed from the host's queue by an interrupt before reaching the model. |
| `host_exited_before_landing` | The host is confirmed dead and its history after the recorded anchor lacks the delivery. The only reason that settles `outcome_unknown`. |

Proven by `ledger::tests::pre_handoff_adapter_refusal_keeps_its_typed_reason` and
`ledger::tests::handed_over_delivery_withdrawn_by_interrupt_is_not_sent`.

## 7. Callbacks

A change into `landed`, `not_sent` or `outcome_unknown` writes a callback to the
outbox in the same transaction as the state change, so one never exists without
the other: `ledger::tests::callback_failure_rolls_back_the_receipt_in_the_fenced_store`.

- Core receives every revision. A provider caller also receives its own callback
  under its own delivery id:
  `ledger::tests::provider_callbacks_keep_own_id_and_core_also_sees_every_revision`.
- A callback that settles an earlier `outcome_unknown` carries `resolution: true`,
  and is queued after the `outcome_unknown` callback:
  `ledger::tests::unknown_resolves_to_host_history_once_and_queues_ordered_correction`.
- A callback stays pending until its recipient acknowledges that sequence. A
  terminal refusal from the recipient is recorded separately and never counts as
  an acknowledgement, across restarts:
  `tests::refused_callback_is_left_unacknowledged_across_restart` in
  `thalamus-harness-module`.
- Receipts, callbacks and acknowledgements survive reopening the store:
  `ledger::tests::every_receipt_state_and_outbox_ack_survives_reopening`.

## 8. Schema and moves

The ledger is the `harness_ledger` migration chain (see [data model](data-model.md)).
A ledger recorded at a version newer than the binary is refused before it is
opened: `tests::schema_ahead_is_refused_without_opening_ledger` in
`thalamus-harness-module`. While a session is being moved to another machine, its
deliveries are frozen and writes are refused as `SessionMoving`; see
[agent data](agent-data.md).

## 9. What is not guaranteed

- `landed` means the delivery is in the host's history. It does not say the model
  acted on it.
- The ledger does not lock another program's files. A person typing into the same
  host can change its history; the runners re-read history rather than assume it.
- How quickly a turn's end is observed differs by host. `harness.describe` reports
  each session's `turn_end_quality` as `weak` or `strong`.
