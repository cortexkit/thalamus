//! A retry whose predecessor and model choice have to be proved from the store.
use super::{send, store, *};
use cortexkit_role_llm_runner::{
    head_selection::PlanModel,
    selected_turn::{self as wire, RecordedSend, StartEvidence, UndeliveredProof},
    send::{states, SendReply, REASON_SELECTION_CHANGED},
};
use thalamus_harness::ledger::{NotSentReason, ReceiptState};

pub(super) const MODE: &str = groups::SELECTED_TURN;
pub(super) const REPLACES: &str = wire::REPLACES_FIELD;

pub(super) fn requested(params: &Value) -> bool {
    params.get("delivery").and_then(Value::as_str) == Some(MODE)
}

pub(super) fn tagged(send: &SendRecord) -> bool {
    send.delivery == MODE
}

/// A selected retry uses the idle-start queue but keeps its own delivery tag even
/// after a boundary has allocated its run.
pub(super) fn waits_for_boundary(send: &SendRecord) -> bool {
    send.delivery.is_empty()
        || (tagged(send)
            && send
                .ordered
                .as_ref()
                .is_some_and(|order| order.landed_as.is_none()))
}

pub(super) struct Request(Box<wire::Request>);

fn refusal(problem: wire::Refusal) -> Refusal {
    let message = match &problem {
        wire::Refusal::InvalidParams { field } => return Refusal::invalid(*field),
        wire::Refusal::Tier(tier) => tier.reason(),
        wire::Refusal::ReplacedSendUnproven { .. } => {
            "the earlier send is not known to be undelivered"
        }
        wire::Refusal::SelectionChanged => "the session's model selection changed",
        wire::Refusal::DeliveryUnsupported => {
            "this runner does not accept a retry on the selected model"
        }
        _ => "the runner refused the retry on the selected model",
    };
    Refusal::new(problem.code(), message, problem.detail())
}

impl Request {
    pub(super) fn check(
        &self,
        tx: &store::Tx<'_>,
        session: Option<&SessionRecord>,
        caller: &str,
        send_id: &str,
        fields: &BTreeMap<String, String>,
    ) -> rusqlite::Result<Result<Option<SendRecord>, Refusal>> {
        // The store keeps field digests, not a second copy of the original request.
        if let Some(first) = tx.send::<SendRecord>(send_id)? {
            return Ok(match send::reused_field(&first.fields, fields) {
                Some(field) => Err(send::id_reuse(field)),
                None => Ok(Some(first)),
            });
        }
        let proof = match session {
            Some(session) => predecessor_proof(tx, session, caller, &self.0.replaces().send_id)?,
            None => None,
        };
        let current = session.and_then(current_choice);
        Ok(wire::check(
            &self.0,
            tx.session_ref,
            caller,
            None,
            proof,
            current.as_ref(),
        )
        .map(|_| None)
        .map_err(refusal))
    }
}

fn current_choice(session: &SessionRecord) -> Option<PlanModel> {
    let choice = session.head_selection.current.as_ref()?;
    let mut model =
        PlanModel::new(&choice.provider, &choice.model).with_service_tier(choice.service_tier);
    model.variant.clone_from(&choice.variant);
    Some(model)
}

fn predecessor_proof<'a>(
    tx: &'a store::Tx<'_>,
    session: &SessionRecord,
    caller: &'a str,
    predecessor: &'a str,
) -> rusqlite::Result<Option<UndeliveredProof<'a>>> {
    let old_id = json!([caller, predecessor]).to_string();
    let Some(old) = tx
        .send::<SendRecord>(&old_id)?
        .filter(|old| old.lineage == session.lineage && old.sender.as_deref() == Some(caller))
    else {
        return Ok(None);
    };
    if old.delivered.as_ref().is_some_and(Delivered::is_delivered) {
        return Ok(None);
    }
    let run = tx
        .run::<RunRecord>(&old.run_id)?
        .filter(|run| run.send_id == old_id && run.lineage == old.lineage);
    if run
        .as_ref()
        .is_some_and(|run| run.started_at.is_some() || run.start_message.is_some())
    {
        return Ok(None);
    }
    let stem = format!(
        "{DELIVERY_PREFIX}{}:{}:{}",
        tx.session_ref,
        session.lineage_no,
        send::short(&old_id)
    );
    let receipts = tx.deliveries_under(&stem)?;
    if receipts.iter().any(|receipt| {
        matches!(
            receipt.state,
            ReceiptState::Accepted
                | ReceiptState::HandedToHost
                | ReceiptState::Landed { .. }
                | ReceiptState::OutcomeUnknown
                | ReceiptState::NotSent {
                    reason: NotSentReason::HostExitedBeforeLanding
                }
        )
    }) {
        return Ok(None);
    }
    let recorded = RecordedSend::new(tx.session_ref, caller, predecessor);
    if let Some(mark) = old.not_delivered {
        let receipt = SendReply::new(states::NOT_DELIVERED).with_reason(mark.reason);
        return Ok(UndeliveredProof::from_receipt(recorded, &receipt));
    }
    // Older queued receipts can lack the send's explicit mark. A permanent
    // refusal cannot be retried even before observation folds it into the run.
    // A retryable refusal needs a terminal run and no prompt left to offer again.
    if old.delivery != "queue" {
        return Ok(None);
    }
    let refusal = receipts.iter().find(|receipt| {
        receipt.request.delivery_id.0 == old.delivery_id
            && matches!(
                receipt.state,
                ReceiptState::NotSent {
                    reason: NotSentReason::AdapterRefused { .. }
                }
            )
    });
    if !super::host_wait::earlier_attempts_proven(&stem, &old.delivery_id, &receipts) {
        return Ok(None);
    }
    let (Some(run), Some(receipt)) = (run, refusal) else {
        return Ok(None);
    };
    let proved = (receipt.run_error.is_some() && (run.state == "pending" || run.terminal()))
        || (receipt.not_forwarded.is_some() && run.terminal() && old.prompt.is_none());
    Ok(UndeliveredProof::from_queued_refusal(
        recorded,
        true,
        Some("adapter_refused"),
        if proved {
            StartEvidence::NeverStarted
        } else {
            StartEvidence::Unknown
        },
    ))
}

impl Runner {
    /// Take `selected_turn` sends. Off, the ones already stored stay unsent. The module has it
    /// on since 0.1.8, because 0.1.5 already leaves a stored one unsent after a rollback.
    pub fn set_selected_turn(&self, on: bool) {
        self.selected_turn
            .store(on, std::sync::atomic::Ordering::Relaxed);
    }

    pub(super) fn selected_turn_on(&self, harness: &str) -> bool {
        self.selected_turn
            .load(std::sync::atomic::Ordering::Relaxed)
            && super::declares_group(harness, groups::QUEUE)
            && self.declares_head_selection(harness)
    }

    pub(super) fn check_selected_delivery(
        &self,
        harness: &str,
        params: &Value,
        provider_notice: bool,
    ) -> Result<Option<Request>, Refusal> {
        let Some(object) = params.as_object() else {
            return Ok(None);
        };
        if let Some(request) =
            wire::decode(object, !provider_notice && self.selected_turn_on(harness))
                .map_err(refusal)?
        {
            for field in ["delivery_order", "expires_at_ms", "dedupe_key"] {
                if object.contains_key(field) {
                    return Err(Refusal::invalid(field));
                }
            }
            return Ok(Some(Request(Box::new(request))));
        }
        if object.contains_key(REPLACES) {
            return Err(Refusal::invalid(REPLACES));
        }
        Ok(None)
    }

    /// Preflight may wait on the host. Call again under the session gate immediately
    /// before the offer, using the durable choice and send rather than the old view.
    pub(super) fn selected_turn_ready(
        &self,
        reference: &str,
        send: &SendRecord,
    ) -> Result<bool, Error> {
        if !tagged(send) {
            return Ok(true);
        }
        let check = self.store.snapshot(reference, |tx| {
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(None);
            };
            if !self.selected_turn_on(&session.harness) || session.lineage != send.lineage {
                return Ok(None);
            }
            let Some(current) = tx.send::<SendRecord>(&send.send_id)?.filter(|current| {
                tagged(current)
                    && current.state == SendState::Accepted
                    && current.delivery_id == send.delivery_id
                    && current.run_id == send.run_id
                    && current.delivered.is_none()
                    && current.not_delivered.is_none()
            }) else {
                return Ok(None);
            };
            let Some(run) = tx.run::<RunRecord>(&send.run_id)?.filter(|run| {
                run.send_id == send.send_id && run.state == "pending" && !run.cancel_requested
            }) else {
                return Ok(None);
            };
            if tx
                .live_runs_on::<super::read::RunMeta>(&send.lineage)?
                .iter()
                .any(|run| run.state == "active")
            {
                return Ok(None);
            }
            if tx
                .delivery_receipt(&current.delivery_id)?
                .is_some_and(|receipt| receipt.state != ReceiptState::Accepted)
            {
                return Ok(None);
            }
            Ok(Some((
                current.model == send.model
                    && current.model == run.model
                    && current.requested_tier == send.requested_tier
                    && current.requested_tier == Some(run.requested_tier)
                    && super::model_change_costs::run_selection(&run).is_some_and(|model| {
                        wire::selection_matches(&model, current_choice(&session).as_ref())
                    }),
                run.run_id,
            )))
        })?;
        if let Some((false, run)) = check.as_ref() {
            let error = cortexkit_role_llm_runner::run::RunError::new(
                cortexkit_role_llm_runner::errors::run_error_classes::HANDOVER_FAILED,
                "the session's model selection changed before hand-over",
                cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR,
            )
            .with_reason(REASON_SELECTION_CHANGED);
            self.end_run_before_delivery(reference, run, REASON_SELECTION_CHANGED, error)?;
        }
        Ok(check.is_some_and(|(ready, _)| ready))
    }
}
