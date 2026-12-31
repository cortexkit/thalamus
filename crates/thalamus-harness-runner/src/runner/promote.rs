//! `session.promote` (llm-runner `send_promote`, §9.24): a person's message queued behind
//! the running turn goes into that turn at its next step boundary instead, as a steer
//! would ("Send now"). The send keeps its send id and words, but the join can use a
//! different delivery id than the queued start.
//!
//! The runner promotes the queued sends it holds itself: delivery-list sends still
//! waiting for a boundary (`delivery_order`), including each host's legacy queues,
//! which use the same internal queue. Promotion makes the next observation's choice for
//! a list led by `steer`: the send joins the active run as an ordered steer, in the same write
//! that records the answer, and each host's ordered-steer handoff then gives it to the
//! model as a user message of its own. Its list itself is left as sent, so a run that
//! stops before the steer reaches the host returns it to the queue under that list
//! (`requeue_unlanded_steer`), and it starts the next turn as it would have without the
//! promotion.
//!
//! Older persisted legacy queues keep their original handoff: OpenCode 2 parks them in
//! its inbox, Claude Code reads them from stdin, and Pi's adapter waits until Pi is quiet.
//! They answer `delivered`,
//! rather than risking a second copy of words that may already be at the host.
use super::*;
use cortexkit_role_llm_runner::{
    delivery_order::{self as order, Mode},
    promote::{self as contract, PromoteReason, PromoteReply},
    send::{delivered_as, Delivery},
};

const PROMOTION_UNCONFIRMED: &str = "promotion_unconfirmed";

#[derive(Debug)]
pub enum SteerReply {
    NoAnswer,
    WithoutText,
    WithText,
}

pub enum PromotionEvidence {
    Ready,
    Triggered,
    Answered,
    Unproved,
}

/// A stored Pi user entry that will start a new turn without sending its words again.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PiResume {
    pub mid: String,
    pub trigger: String,
}

/// What a promotion found the send to be, before anything is written.
enum Found {
    /// A runner-held queued send and the active run it joins.
    Promote(Box<SendRecord>, String),
    /// Every other answer, which changes nothing.
    Answer(PromoteReply),
}

impl Runner {
    /// Authorize only the hidden command reserved for this session's pending turn.
    pub async fn pi_promotion_trigger_pending(
        &self,
        reference: &str,
        trigger: &str,
    ) -> Result<bool, Error> {
        if !trigger.starts_with("promoted-") {
            return Ok(false);
        }
        let Some((run_id, resume)) = self
            .pending_pi_promotion(reference)?
            .filter(|(_, resume)| resume.trigger == trigger)
        else {
            return Ok(false);
        };
        let Some(session) = self.session(reference).map_err(|error| error.message)? else {
            return Ok(false);
        };
        if !matches!(
            self.store
                .content
                .adapters
                .promotion_evidence(session.content.as_ref(), &resume.mid, trigger)
                .await,
            PromotionEvidence::Ready
        ) {
            return Ok(false);
        }
        self.store.snapshot(reference, |tx| {
            let Some(run) = tx
                .run_state::<RunRecord>(&run_id)?
                .filter(|run| run.state == "pending")
            else {
                return Ok(false);
            };
            if tx.pi_resume_of(&run)?.as_ref() != Some(&resume) {
                return Ok(false);
            }
            let send = tx.send::<SendRecord>(&run.send_id)?;
            Ok(send.is_some_and(|send| {
                send.reconcile_deadline_ms
                    .is_none_or(|deadline| self.now() < deadline)
            }))
        })
    }

    pub fn pending_pi_promotion(
        &self,
        reference: &str,
    ) -> Result<Option<(String, PiResume)>, Error> {
        self.pi_promotion_for(reference, false)
    }

    pub fn live_pi_promotion(&self, reference: &str) -> Result<Option<(String, PiResume)>, Error> {
        self.pi_promotion_for(reference, true)
    }

    fn pi_promotion_for(
        &self,
        reference: &str,
        include_active: bool,
    ) -> Result<Option<(String, PiResume)>, Error> {
        self.store.snapshot(reference, |tx| {
            for run in tx.live_runs::<RunRecord>()? {
                if run.state != "pending" && !(include_active && run.state == "active") {
                    continue;
                }
                if let Some(resume) = tx.pi_resume_of(&run)? {
                    return Ok(Some((run.run_id, resume)));
                }
            }
            Ok(None)
        })
    }

    /// Reserve a successor in a transaction that already holds the original run's end.
    /// Keep the delivery landed and bind its message to the successor without moving
    /// any entry already indexed under the old run.
    pub(super) fn reserve_pi_promotion_in(
        tx: &mut store::Tx<'_>,
        reference: &str,
        session: &SessionRecord,
        send: &SendRecord,
        mid: &str,
        now: u64,
    ) -> rusqlite::Result<bool> {
        let Some(mut stored) = tx.send::<SendRecord>(&send.send_id)?.filter(|stored| {
            stored.state == SendState::Accepted
                && stored.delivery_id == send.delivery_id
                && stored.run_id == send.run_id
                && stored.delivery == "steer"
                && stored
                    .delivered
                    .as_ref()
                    .is_none_or(|d| d.r#as == delivered_as::PENDING)
        }) else {
            tracing::debug!(target: "runner", session = reference, send = %send.send_id, run = %send.run_id,
                    reason = "send_no_longer_pending_on_run", "discarded a Pi promotion reservation");
            return Ok(false);
        };
        let left = stored.run_id.clone();
        let previous = tx.run_state::<RunRecord>(&left)?;
        if !previous.as_ref().is_some_and(|run| run.terminal()) {
            tracing::debug!(target: "runner", session = reference, send = %send.send_id, run = %left,
                    run_state = ?previous.as_ref().map(|run| run.state.as_str()), reason = "original_run_not_terminal",
                    "discarded a Pi promotion reservation");
            return Ok(false);
        }
        tx.leave_run(&left, &stored.send_id)?;
        super::send::start_untaken_steer(&mut stored, reference);
        stored.prompt = None;
        // The original delivery receipt stays landed, but the successor must prove
        // it started a request before the queue can go on.
        stored
            .reconcile_deadline_ms
            .get_or_insert(now.saturating_add(DELIVERY_RECONCILE_WAIT_MS));
        let order = stored
            .ordered
            .as_mut()
            .expect("a promoted send has a delivery list");
        order.pi_resume = Some(PiResume {
            mid: mid.to_owned(),
            trigger: format!(
                "promoted-{}",
                crate::runner::store::entry_codec::opencode2_protocol::message_id()
            ),
        });
        // Only Pi runs are promoted, and Pi checks the catalog for the whole program, so
        // its runs record no trust period of their own.
        let run = super::events::pending_ordered_run(session, &stored, None);
        let delivered = serde_json::to_string(&order::EntryDelivery::new(order::Mode::IdleStart))
            .expect("delivery JSON");
        tx.put_run_state(&run.run_id, &run)?;
        tx.bind_mid_owner(mid, &run.run_id, Some(&delivered))?;
        tx.put_send(&stored.send_id, &stored)?;
        tx.event(json!({"event": "send_requeued", "send_id": stored.send_id, "run_id": left}));
        Ok(true)
    }

    /// Reconcile before calling Pi, and again if Pi refuses. A trigger alone prevents
    /// another offer but doesn't tell us that a step was accepted.
    pub(super) async fn observe_pi_promotion(
        &self,
        reference: &str,
        session: &SessionRecord,
        send: &SendRecord,
        resume: &PiResume,
        state: host::HostState,
        guard: &mut Option<super::session_lock::SessionGuard>,
    ) -> Result<host::HostState, Error> {
        use host::HostState::{Busy, Ended, Idle};
        let Some(_flight) = self.claim_delivery_offer(&send.delivery_id) else {
            return Ok(Busy);
        };
        // Reservations carried over from an older image may not have a deadline.
        let deadline = match send.reconcile_deadline_ms {
            Some(deadline) => deadline,
            None if self.held(reference) => u64::MAX,
            None => {
                let deadline = self.now().saturating_add(DELIVERY_RECONCILE_WAIT_MS);
                let mut send = send.clone();
                send.reconcile_deadline_ms = Some(deadline);
                self.store
                    .write(reference, |tx| tx.put_send(&send.send_id, &send))?;
                deadline
            }
        };
        let expired = self.now() >= deadline;
        if !expired && !self.held(reference) && !matches!(state, Idle | Ended) {
            return Ok(Busy);
        }
        let proof = || {
            self.store.content.adapters.promotion_evidence(
                session.content.as_ref(),
                &resume.mid,
                &resume.trigger,
            )
        };
        let evidence = self.session_io(reference, guard, proof()).await?;
        if matches!(evidence, PromotionEvidence::Answered) {
            self.confirm_pi_promotion_in(reference, session, &send.run_id, resume)?;
            return Ok(state);
        }
        if self.held(reference) && !matches!(evidence, PromotionEvidence::Triggered) {
            // Until the host has the resume prompt, it is the hold, not a missing
            // host answer, that keeps this promotion from settling.
            if send.reconcile_deadline_ms.is_some() {
                self.store.write(reference, |tx| {
                    if let Some(mut current) =
                        tx.send::<SendRecord>(&send.send_id)?.filter(|current| {
                            current.delivery_id == send.delivery_id && current.run_id == send.run_id
                        })
                    {
                        current.reconcile_deadline_ms = None;
                        tx.put_send(&current.send_id, &current)?;
                    }
                    Ok(())
                })?;
            }
            return Ok(Busy);
        }
        if self.now() >= deadline
            || state == Ended
            || matches!(evidence, PromotionEvidence::Unproved)
        {
            self.abandon_pi_promotion(reference, &send.run_id, state)?;
            return Ok(state);
        }
        if matches!(evidence, PromotionEvidence::Triggered) {
            return Ok(Busy);
        }
        let Some(host) = session.host.as_ref() else {
            return Ok(Busy);
        };
        let answer = self
            .session_io_host(
                reference,
                guard,
                self.host_for(session)?.restart_turn(
                    &session.key,
                    &host.id,
                    &resume.trigger,
                    Some(&send.delivery_id),
                ),
            )
            .await?;
        tracing::debug!(target: "runner", session = reference, send = %send.send_id,
            run = %send.run_id, trigger = %resume.trigger, result = ?answer,
            "Pi promotion resume command returned");
        if answer.is_err() {
            if matches!(
                self.session_io(reference, guard, proof()).await?,
                PromotionEvidence::Answered
            ) {
                self.confirm_pi_promotion_in(reference, session, &send.run_id, resume)?;
            } else {
                self.abandon_pi_promotion(reference, &send.run_id, state)?;
            }
            return Ok(state);
        }
        Ok(Busy)
    }

    fn abandon_pi_promotion(
        &self,
        reference: &str,
        run_id: &str,
        state: host::HostState,
    ) -> Result<(), Error> {
        let now = self.now();
        self.store.write(reference, |tx| {
            let Some(mut run) = tx
                .run_state::<RunRecord>(run_id)?
                .filter(|run| run.state == "pending")
            else {
                return Ok(());
            };
            let Some(mut send) = tx
                .send::<SendRecord>(&run.send_id)?
                .filter(|send| send.run_id == run_id)
            else {
                return Ok(());
            };
            if send
                .ordered
                .as_mut()
                .and_then(|order| order.pi_resume.take())
                .is_none()
            {
                return Ok(());
            }
            send.delivered = Some(Delivered::new(delivered_as::UNKNOWN));
            send.reconcile_deadline_ms = None;
            run.state = "interrupted".into();
            run.reason = Some(if state == host::HostState::Ended { HOST_EXITED } else { PROMOTION_UNCONFIRMED }.into());
            run.ended_at = Some(now);
            tx.put_run_state(run_id, &run)?;
            tx.put_send(&send.send_id, &send)?;
            tx.event(json!({"event":"delivered", "send_id":send.send_id, "as":"unknown"}));
            tx.event(json!({"event":"run_ended", "run_id":run_id, "state":run.state, "reason":run.reason}));
            Ok(())
        })
    }

    /// The extension asked for the new turn's first request, and the journal holds
    /// its hidden trigger after the promoted user entry. The receipt belongs to this
    /// turn, not to the turn that originally wrote the user entry.
    pub async fn confirm_pi_promotion_step(&self, reference: &str) -> Result<(), Error> {
        let Some((run_id, resume)) = self.pending_pi_promotion(reference)? else {
            return Ok(());
        };
        let Some(session) = self.session(reference).map_err(|error| error.message)? else {
            return Ok(());
        };
        if !matches!(
            self.store
                .content
                .adapters
                .promotion_evidence(session.content.as_ref(), &resume.mid, &resume.trigger)
                .await,
            PromotionEvidence::Triggered | PromotionEvidence::Answered
        ) {
            return Ok(());
        }
        let _guard = self.lock(reference).await;
        self.confirm_pi_promotion_in(reference, &session, &run_id, &resume)
    }

    fn confirm_pi_promotion_in(
        &self,
        reference: &str,
        session: &SessionRecord,
        run_id: &str,
        resume: &PiResume,
    ) -> Result<(), Error> {
        let now = self.now();
        self.store.write(reference, |tx| {
            let Some(mut run) = tx
                .run_state::<RunRecord>(run_id)?
                .filter(|run| run.state == "pending")
            else {
                return Ok(());
            };
            let Some(mut send) = tx
                .send::<SendRecord>(&run.send_id)?
                .filter(|send| send.run_id == run_id)
            else {
                return Ok(());
            };
            if send
                .ordered
                .as_ref()
                .and_then(|order| order.pi_resume.as_ref())
                != Some(resume)
            {
                return Ok(());
            }
            run.state = "active".into();
            run.start_message = Some(resume.mid.clone());
            run.started_at = Some(now);
            run.rich_ui = super::rich_ui::for_start(session);
            run.reply_method = super::reply_method::for_start(session);
            super::answer_check::Answered::landed(&mut run.answered, session);
            run.turn_end_stamp = super::turn_end_stamp::Recorded::for_start(session);
            run.cache = super::cache_policy::of_frozen(&session.frozen);
            run.hook_generation = session.hook_generation();
            send.delivered = Some(Delivered::new(delivered_as::TURN).with_ref(run_id));
            send.reconcile_deadline_ms = None;
            tx.put_run_state(run_id, &run)?;
            tx.put_send(&send.send_id, &send)?;
            tx.event(run.started_event());
            tx.event(
                json!({"event":"delivered", "send_id":send.send_id, "as":"turn", "ref":run_id}),
            );
            Ok(())
        })
    }

    pub(super) fn promotion_delivered(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<bool, Refusal> {
        let Some(send_id) = params.get("send_id").and_then(Value::as_str) else {
            return Ok(false);
        };
        let session = self.session(&binding.session_ref()?)?;
        Ok(self
            .existing_send(binding, session.as_ref(), send_id)?
            .is_some_and(|send| {
                super::selected_turn::tagged(&send)
                    || send.delivered.as_ref().is_some_and(Delivered::is_delivered)
            }))
    }

    pub(super) async fn promote(
        &self,
        binding: &Binding,
        params: &Value,
    ) -> Result<Value, Refusal> {
        let answer = self.promote_send(binding, params).await;
        // One line per request, refused ones included: who asked, for which send, and
        // what it was answered.
        let session = binding.session_ref().unwrap_or_else(|_| "-".to_owned());
        let outcome = match &answer {
            Ok(reply) => reply.to_string(),
            Err(refusal) => format!("refused {}", refusal.code),
        };
        tracing::info!(target: "runner", session = %session, caller = ?binding.attested(),
            send_id = ?params.get("send_id"), outcome = %outcome, "session.promote");
        answer
    }

    async fn promote_send(&self, binding: &Binding, params: &Value) -> Result<Value, Refusal> {
        // Dispatch refuses the op on a harness that doesn't declare the group; checked
        // again here so no other path can reach the work below without it.
        if !declares_group(binding.harness(), groups::SEND_PROMOTE) {
            return Err(unsupported());
        }
        let request = contract::check_request(params.as_object().unwrap_or(&Map::new()))
            .map_err(Refusal::invalid)?;
        let session_ref = binding.session_ref()?;
        let caller = delivery::sender(binding)?;
        // Promotions and sends of one session are decided one at a time, so a send that
        // would supersede this one by its dedupe key is either before it or after it.
        let _gate = self.send_gate(&session_ref).await;
        let mut guard = Some(self.lock(&session_ref).await);
        let session = self
            .session(&session_ref)?
            .ok_or_else(|| Refusal::not_owner(None))?;
        // Admitted as a steer is by `session.send`: the owner, or a sender the current
        // plan grants a steer. Checked on every request, a repeated one included, so a
        // sender whose grant was taken away gets no stored answer.
        if !session.owner.admits(binding)
            && order::admit_delivery(
                delivery::sender_for_plan(&session.senders, &caller),
                Some(""),
                &session.senders,
                Delivery::Steer,
            )
            .is_err()
        {
            return Err(Refusal::not_owner(Some(&session.owner)));
        }
        if let Some(first) = self.store.read(&session_ref, |tx| {
            tx.promote_answer(&caller, &request.request_id)
        })? {
            if first["send_id"] != request.send_id.as_str() {
                return Err(Refusal::new(
                    errors::REQUEST_ID_REUSE,
                    "request_id was used to promote another send",
                    Some(json!({"field": "send_id"})),
                ));
            }
            return Ok(first["reply"].clone());
        }
        // A final delivery already decides this request. Observing the host here could
        // advance the send's run and transcript even though `delivered` must change
        // nothing. Only an unresolved send needs a fresh view of the turn boundary.
        let settled_or_guarded = self
            .existing_send(binding, Some(&session), &request.send_id)?
            .is_some_and(|send| {
                super::selected_turn::tagged(&send)
                    || send.delivered.as_ref().is_some_and(Delivered::is_delivered)
            });
        if !settled_or_guarded {
            self.observe_locked(&session_ref, &mut guard).await;
        }
        let find = || {
            let session = self
                .session(&session_ref)?
                .ok_or_else(|| Refusal::transient("session record missing"))?;
            let found = match self.existing_send(binding, Some(&session), &request.send_id)? {
                None => Found::Answer(PromoteReply::NotQueued),
                Some(send) => self.promotion_of(&session_ref, &session, send)?,
            };
            Ok::<_, Refusal>((session, found))
        };
        let (mut session, mut found) = find()?;
        if let Found::Promote(send, run_id) = &found {
            let mimes = self.store.delivery_upload_types(&send.delivery_id)?;
            if !mimes.is_empty() {
                let run_id = run_id.clone();
                let run: Option<RunRecord> =
                    self.store.read(&session_ref, |tx| tx.run_state(&run_id))?;
                let model = run.and_then(|run| run.model);
                let taken = self
                    .model_takes(&session_ref, &session, model.as_ref(), &mimes, &mut guard)
                    .await?;
                // The lock was given up to ask the host, so what is true of the send is read
                // again.
                (session, found) = find()?;
                let same = matches!(&found, Found::Promote(_, now) if *now == run_id);
                if !taken && same {
                    // It keeps its place, and starts a turn on its own model.
                    found = Found::Answer(PromoteReply::NotPromoted {
                        reason: PromoteReason::Unknown(errors::MEDIA_UNSUPPORTED.into()),
                    });
                }
            }
        }
        let now = self.now();
        let kept = |reply: &PromoteReply| {
            json!({"send_id": request.send_id,
                "reply": serde_json::to_value(reply).expect("a promote reply is JSON")})
        };
        let stored = match found {
            Found::Answer(reply) => self.store.write(&session_ref, |tx| {
                tx.keep_promote_answer(&caller, &request.request_id, &kept(&reply), now)
            })?,
            Found::Promote(mut send, run_id) => {
                let chosen_from = send.delivery_id.clone();
                join_as_steer(&mut send, &run_id);
                let stored = self.store.write(&session_ref, |tx| {
                    // Decided under the session's lock against what the store holds, so
                    // the move and its answer are written together or not at all.
                    let still_queued = tx
                        .send::<SendRecord>(&send.send_id)?
                        .is_some_and(|stored| runner_held(&stored, &session));
                    let run_active = tx
                        .run::<RunRecord>(&run_id)?
                        .is_some_and(|run| run.state == "active");
                    if !still_queued || !run_active {
                        return Ok(None);
                    }
                    tx.put_send(&send.send_id, &*send)?;
                    if send.delivery_id != chosen_from {
                        tx.copy_send_uploads(&chosen_from, &send.delivery_id)?;
                    }
                    tx.join_run(&run_id, &send.send_id)?;
                    tx.event(json!({"event": "send_promoted", "send_id": send.send_id,
                        "run_id": run_id}));
                    tx.keep_promote_answer(
                        &caller,
                        &request.request_id,
                        &kept(&PromoteReply::Promoted),
                        now,
                    )
                    .map(Some)
                })?;
                let Some(stored) = stored else {
                    // The lock is held from the read to this write, so only a store that
                    // changed under it gets here.
                    return Err(Refusal::transient(
                        "the send or its run changed while the promotion was decided",
                    ));
                };
                // Hand the steer to the host now, as the next observation would, so it
                // reaches the running turn's next step.
                self.observe_locked_at_send(&session_ref, &mut guard).await;
                stored
            }
        };
        Ok(stored["reply"].clone())
    }

    /// The answer for `send` as it stands, or the run a runner-held queued send joins.
    fn promotion_of(
        &self,
        session_ref: &str,
        session: &SessionRecord,
        send: SendRecord,
    ) -> Result<Found, Refusal> {
        if send.state != SendState::Accepted {
            // Withdrawn, superseded by a newer send under its dedupe key, or expired: it
            // ended without being delivered.
            return Ok(Found::Answer(PromoteReply::NotQueued));
        }
        match send.delivered.as_ref().map(|d| d.r#as.as_str()) {
            Some(delivered_as::STEP | delivered_as::TURN) => {
                return Ok(Found::Answer(PromoteReply::Delivered));
            }
            // `pending` is still deliverable; every other receipt (`unknown`, `not_sent`)
            // confirms nothing, and the send is no longer waiting to be sent.
            None | Some(delivered_as::PENDING) => {}
            Some(_) => return Ok(Found::Answer(PromoteReply::NotQueued)),
        }
        if super::selected_turn::tagged(&send) {
            return Ok(Found::Answer(PromoteReply::NotPromoted {
                reason: PromoteReason::SelectedTurn,
            }));
        }
        if !runner_held(&send, session) {
            // Chosen for a boundary already (it joined the running turn, or started one
            // of its own), or handed to the host when it was accepted.
            return Ok(Found::Answer(PromoteReply::Delivered));
        }
        self.check_waiting_sends(session_ref)?;
        let active = self.store.read(session_ref, |tx| {
            Ok(tx
                .live_runs::<super::read::RunMeta>()?
                .into_iter()
                .rev()
                .find(|run| run.lineage == session.lineage && run.state == "active")
                .map(|run| run.run_id))
        })?;
        Ok(match active {
            Some(run_id) => Found::Promote(Box::new(send), run_id),
            None => Found::Answer(PromoteReply::NotPromoted {
                reason: PromoteReason::NoActiveRun,
            }),
        })
    }
}

/// Whether `send` is a queued send the runner itself still holds: a delivery-list send of
/// the session's current history line, accepted, not yet chosen for any boundary, and not
/// being withdrawn.
fn runner_held(send: &SendRecord, session: &SessionRecord) -> bool {
    send.lineage == session.lineage && runner_holds(send)
}

/// [`runner_held`] on whatever history line the send was accepted.
pub(super) fn runner_holds(send: &SendRecord) -> bool {
    send.state == SendState::Accepted
        && send.delivery.is_empty()
        && send
            .ordered
            .as_ref()
            .is_some_and(|order| !order.withdraw_requested)
        && send
            .delivered
            .as_ref()
            .is_none_or(|d| d.r#as == delivered_as::PENDING)
}

/// Make `send`, a runner-held queued send, an ordered steer joining run `run_id`: the
/// choice an observation makes for a delivery list whose first mode is `steer` while a
/// run is active (`observe_inner`), under the `:join` delivery a joining send is handed
/// over with.
fn join_as_steer(send: &mut SendRecord, run_id: &str) {
    if let Some(order) = send.ordered.as_mut() {
        order.landed_as = Some(Mode::Steer);
        order.promoted = true;
    }
    send.delivery = "steer".into();
    send.run_id = run_id.to_owned();
    if let Some(base) = send.delivery_id.strip_suffix(":start") {
        send.delivery_id = format!("{base}:join");
    }
}

/// The refusal for a session whose harness doesn't declare `send_promote` (§9.24).
pub(super) fn unsupported() -> Refusal {
    Refusal::new(
        errors::UNSUPPORTED,
        "this session's harness does not declare send_promote",
        None,
    )
}

#[cfg(test)]
mod legacy_queue_tests {
    use super::*;

    #[tokio::test]
    async fn a_persisted_legacy_pi_queue_keeps_its_delivered_promote_answer() {
        persisted_legacy_queue_keeps_its_delivered_promote_answer(crate::runner::host::PI).await;
    }

    #[tokio::test]
    async fn a_persisted_legacy_opencode2_queue_keeps_its_delivered_promote_answer() {
        persisted_legacy_queue_keeps_its_delivered_promote_answer(crate::runner::host::OPENCODE2)
            .await;
    }

    #[tokio::test]
    async fn a_persisted_legacy_claude_queue_keeps_its_delivered_promote_answer() {
        persisted_legacy_queue_keeps_its_delivered_promote_answer(crate::runner::host::CLAUDE_CODE)
            .await;
    }

    async fn persisted_legacy_queue_keeps_its_delivered_promote_answer(harness: &str) {
        let f = super::super::stand_in::fixture();
        let binding = super::super::stand_in::owner();
        f.call(
            &binding,
            "session.send",
            super::super::tests::send("running", "running"),
        )
        .await
        .unwrap();
        let reference = binding.session_ref().unwrap();
        let mut session = f.runner.session(&reference).unwrap().unwrap();
        session.harness = harness.into();
        let mut old: SendRecord = f
            .runner
            .store
            .read(&reference, |tx| {
                tx.send(&json!(["prefrontal-core", "running"]).to_string())
            })
            .unwrap()
            .unwrap();
        // A persisted queue from before legacy queues used OrderedSend has no
        // ordered metadata. Its adapter may already have it, so promotion must
        // preserve the old no-resend answer.
        old.delivery = "queue".into();
        old.ordered = None;
        old.delivered = None;
        assert!(matches!(
            f.runner.promotion_of(&reference, &session, old).unwrap(),
            Found::Answer(PromoteReply::Delivered)
        ));
    }
}
