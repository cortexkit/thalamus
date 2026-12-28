//! A retry whose predecessor and model choice have to be proved from the store.
use super::{send, service_tier::ServiceTier, store, *};
use thalamus_harness::ledger::{NotSentReason, ReceiptState, RunModel};

pub(super) const MODE: &str = "selected_turn";
pub(super) const REPLACES: &str = "replaces";
const REPLACED_SEND_UNPROVEN: &str = "replaced_send_unproven";
const SELECTION_CHANGED: &str = "selection_changed";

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

pub(super) struct Request {
    predecessor: String,
    model: RunModel,
    tier: ServiceTier,
}

impl Request {
    fn check_members(object: &Map<String, Value>) -> Result<(), Refusal> {
        if object
            .get("send_id")
            .and_then(Value::as_str)
            .is_none_or(str::is_empty)
        {
            return Err(Refusal::invalid("send_id"));
        }
        for field in [
            "plan",
            "template",
            "delivery_order",
            "expires_at_ms",
            "dedupe_key",
        ] {
            if object.contains_key(field) {
                return Err(Refusal::invalid(field));
            }
        }
        Ok(())
    }

    pub(super) fn decode(object: &Map<String, Value>) -> Result<Self, Refusal> {
        Self::check_members(object)?;
        let predecessor = object
            .get(REPLACES)
            .and_then(Value::as_object)
            .filter(|value| value.len() == 1)
            .and_then(|value| value.get("send_id"))
            .and_then(Value::as_str)
            .filter(|value| !value.is_empty())
            .ok_or_else(|| Refusal::invalid(REPLACES))?;
        let (model, variant) = send::parse_model(object.get("model"))?;
        let model = model.ok_or_else(|| Refusal::invalid("model"))?;
        Ok(Self {
            predecessor: predecessor.to_owned(),
            model: RunModel {
                provider: model.provider,
                model: model.id,
                variant,
            },
            tier: super::service_tier::parse(object)?.unwrap_or_default(),
        })
    }

    pub(super) fn check(
        &self,
        tx: &store::Tx<'_>,
        session: Option<&SessionRecord>,
        caller: &str,
        send_id: &str,
        fields: &BTreeMap<String, String>,
    ) -> rusqlite::Result<Result<Option<SendRecord>, Refusal>> {
        if let Some(first) = tx.send::<SendRecord>(send_id)? {
            return Ok(match send::reused_field(&first.fields, fields) {
                Some(field) => Err(send::id_reuse(field)),
                None => Ok(Some(first)),
            });
        }
        let unproven = || {
            Refusal::new(
                REPLACED_SEND_UNPROVEN,
                "the earlier send is not known to be undelivered",
                Some(json!({"send_id": self.predecessor})),
            )
        };
        let old_id = json!([caller, self.predecessor]).to_string();
        let Some(session) = session else {
            return Ok(Err(unproven()));
        };
        if old_id == send_id || !predecessor_proven(tx, session, caller, &old_id)? {
            return Ok(Err(unproven()));
        }
        if !matches_choice(session, &self.model, self.tier) {
            return Ok(Err(Refusal::new(
                SELECTION_CHANGED,
                "the session's model selection changed",
                None,
            )));
        }
        Ok(Ok(None))
    }
}

fn matches_choice(session: &SessionRecord, model: &RunModel, tier: ServiceTier) -> bool {
    session
        .head_selection
        .current
        .as_ref()
        .is_some_and(|choice| {
            choice.provider == model.provider
                && choice.model == model.model
                && choice.variant == model.variant
                && choice.service_tier == tier
        })
}

fn predecessor_proven(
    tx: &store::Tx<'_>,
    session: &SessionRecord,
    caller: &str,
    old_id: &str,
) -> rusqlite::Result<bool> {
    let Some(old) = tx
        .send::<SendRecord>(old_id)?
        .filter(|old| old.lineage == session.lineage && old.sender.as_deref() == Some(caller))
    else {
        return Ok(false);
    };
    if old.delivered.as_ref().is_some_and(Delivered::is_delivered) {
        return Ok(false);
    }
    let run = tx
        .run::<RunRecord>(&old.run_id)?
        .filter(|run| run.send_id == old_id && run.lineage == old.lineage);
    if run
        .as_ref()
        .is_some_and(|run| run.started_at.is_some() || run.start_message.is_some())
    {
        return Ok(false);
    }
    let stem = format!(
        "{DELIVERY_PREFIX}{}:{}:{}",
        tx.session_ref,
        session.lineage_no,
        send::short(old_id)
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
        return Ok(false);
    }
    if old.not_delivered.is_some() {
        return Ok(true);
    }
    // Older queued receipts can lack the send's explicit mark. A permanent
    // refusal cannot be retried even before observation folds it into the run.
    // A retryable refusal needs a terminal run and no prompt left to offer again.
    if old.delivery != "queue" {
        return Ok(false);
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
        return Ok(false);
    }
    Ok(run.is_some_and(|run| {
        refusal.is_some_and(|receipt| {
            (receipt.run_error.is_some() && (run.state == "pending" || run.terminal()))
                || (receipt.not_forwarded.is_some() && run.terminal() && old.prompt.is_none())
        })
    }))
}

impl Runner {
    /// Selected retries default to read-only. Enable writing only when the previous
    /// release knows to leave stored retries unsent.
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
        if requested(params) {
            if provider_notice || !self.selected_turn_on(harness) {
                return Err(Refusal::invalid("delivery"));
            }
            return Request::decode(object).map(Some);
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
                    && current
                        .model
                        .as_ref()
                        .zip(current.requested_tier)
                        .is_some_and(|(model, tier)| matches_choice(&session, model, tier)),
                run.run_id,
            )))
        })?;
        if let Some((false, run)) = check.as_ref() {
            let error = cortexkit_role_llm_runner::run::RunError::new(
                cortexkit_role_llm_runner::errors::run_error_classes::HANDOVER_FAILED,
                "the session's model selection changed before hand-over",
                cortexkit_role_llm_runner::errors::provider_codes::PROVIDER_ERROR,
            )
            .with_reason(SELECTION_CHANGED);
            self.end_run_before_delivery(reference, run, SELECTION_CHANGED, error)?;
        }
        Ok(check.is_some_and(|(ready, _)| ready))
    }
}
