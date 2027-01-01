//! What a run has to pass before the host gets its prompt.
use super::*;

impl Runner {
    /// Only the send that starts a run asks routing before handing over. A concurrent
    /// observation must wait for that result, not offer the prompt on its own.
    pub(in crate::runner) async fn run_start_preflight(
        &self,
        session_ref: &str,
        guard: &mut Option<super::super::session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
        folder_checked: bool,
    ) -> Result<bool, Refusal> {
        let ready = self
            .run_start_ready(session_ref, guard, session, send, folder_checked)
            .await?;
        if ready {
            self.start_holds.passed(session_ref);
        }
        Ok(ready)
    }

    async fn run_start_ready(
        &self,
        session_ref: &str,
        guard: &mut Option<super::super::session_lock::SessionGuard>,
        session: &SessionRecord,
        send: &SendRecord,
        folder_checked: bool,
    ) -> Result<bool, Refusal> {
        if send.reminder {
            return Ok(true);
        }
        let held = |reason| {
            self.start_holds.held(session_ref, &send.run_id, reason);
            Ok(false)
        };
        if !self.starter_has_turn(session_ref, session, send)? {
            return held("another_message_first");
        }
        if !self.selected_turn_ready(session_ref, send)? {
            return held("selected_turn");
        }
        if self.waits_for_account(session_ref, send)? {
            return held("account");
        }
        if self.expire_account_send(session_ref, send)? {
            return Ok(false);
        }
        if !Box::pin(self.parent_allows_start(session_ref, session, guard)).await? {
            return held("parent");
        }
        if !folder_checked
            && !Box::pin(self.queued_workdir_ready(session_ref, guard, session, send)).await?
        {
            return held("folder");
        }
        if !self
            .model_at_run_start_boxed(session_ref, guard, session, send)
            .await?
        {
            return held("model");
        }
        if session.change.pending.is_some()
            && !Box::pin(self.run_start_tools_preflight(session_ref, guard, session, send)).await?
        {
            return held("tools");
        }
        if !self
            .freeze_run_effort_fact(session_ref, guard, session, send)
            .await?
        {
            return held("effort");
        }
        if !Box::pin(self.plan_lets_start(session_ref, guard, session, send)).await? {
            return held("usage_limit");
        }
        let decision = send.route_decision_id.as_deref();
        // A plugin can reuse the previous request before it asks for an account.
        // Resolve an optional speed first: routing can choose a lower level, and
        // the compaction provider needs the outgoing level, not the preference.
        let needs_priority = session.compaction.is_some()
            && !super::super::service_tier::starting(send, session).is_standard();
        if decision.is_none() && !send.refuses_limit && !needs_priority {
            return Ok(true);
        }
        let ready = |stored: &SendRecord| {
            stored.state == SendState::Accepted
                && stored.delivery_id == send.delivery_id
                && stored.delivered.is_none()
        };
        let (stored, own_run) = self.store.snapshot(session_ref, |tx| {
            Ok((
                tx.send::<SendRecord>(&send.send_id)?,
                tx.run_state::<RunRecord>(&send.run_id)?,
            ))
        })?;
        let Some(stored) = stored.filter(ready) else {
            return Ok(false);
        };
        let Some(run) = own_run else { return Ok(false) };
        if run.send_id != send.send_id {
            return Ok(true);
        }
        if run.state != "pending" {
            return Ok(false);
        }
        if stored.routing_checked.as_deref() == Some(&send.delivery_id) {
            return Ok(true);
        }
        let key = (session_ref.to_owned(), run.run_id.clone());
        let Some(_flight) = self.route_preflight(key) else {
            return Ok(false);
        };
        if self
            .route_start_refused(
                session_ref,
                guard,
                session,
                &run,
                run.model.as_ref().or(send.model.as_ref()),
                decision,
            )
            .await?
        {
            return Ok(false);
        }
        Ok(self.store.write(session_ref, |tx| {
            let Some(mut current) = tx.send::<SendRecord>(&send.send_id)?.filter(ready) else {
                return Ok(false);
            };
            if !tx
                .run_summary::<super::super::read::RunMeta>(&run.run_id)?
                .is_some_and(|current| current.state == "pending")
            {
                return Ok(false);
            }
            current.routing_checked = Some(send.delivery_id.clone());
            tx.put_send(&current.send_id, &current)?;
            Ok(true)
        })?)
    }

    /// Hold the run `key` while routing is asked about it before its start. `None` while another
    /// pass asks.
    pub(in crate::runner) fn route_preflight(
        &self,
        key: (String, String),
    ) -> Option<RoutePreflight<'_>> {
        let first = self.route_preflights.lock().unwrap().insert(key.clone());
        // Made only when it holds the run: dropping one frees it.
        first.then(|| RoutePreflight { runner: self, key })
    }

    /// Ask about a caller's routing decision or a run that won't wait at a spending limit
    /// before the host takes its prompt. That lets the runner retire the send without adding
    /// the words to the host's history. Without routing or a known model, the host's own account
    /// question checks the run later.
    ///
    /// The model asked about is `run_model`, the one the run runs under, when the
    /// harness records one. The model the session was launched with is only the fallback:
    /// a session whose plan has since changed its model no longer uses it, and the
    /// caller's decision was made for the model in use.
    async fn route_start_refused(
        &self,
        session_ref: &str,
        guard: &mut Option<super::super::session_lock::SessionGuard>,
        session: &SessionRecord,
        run: &RunRecord,
        run_model: Option<&thalamus_harness::ledger::RunModel>,
        decision: Option<&str>,
    ) -> Result<bool, Refusal> {
        let waiting = run.preflight_spend();
        let unsettled = waiting.is_some_and(|wait| wait.unsettled.is_some());
        if unsettled && waiting.is_some_and(|wait| self.now() >= wait.deadline()) {
            self.end_run_before_delivery(
                session_ref,
                &run.run_id,
                super::super::spend_wait::UNSETTLED,
                super::super::spend_wait::error(true),
            )?;
            return Ok(true);
        }
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let model = asked_model(session, run_model);
        let strict =
            decision.is_some() && super::super::routing::gateway_owns_accounts(&session.harness);
        let (Some(relay), Some((mut provider, model))) = (relay, model) else {
            if strict && !unsettled {
                self.end_run_before_delivery(
                    session_ref,
                    &run.run_id,
                    cortexkit_role_llm_runner::send::REASON_ROUTING_REFUSED,
                    decision_refused(),
                )?;
                return Ok(true);
            }
            return Ok(unsettled);
        };
        if decision.is_none() {
            super::super::provider_names::normalize_provider(&mut provider);
        }
        if waiting.is_some() && !self.claim_spend_preflight(&relay, session_ref, run, self.now())? {
            return Ok(true);
        }
        let recorded = waiting.map(|wait| match &wait.unsettled {
            Some(unsettled) => unsettled.repeat(wait.question.clone()),
            None => Some(wait.question.clone()),
        });
        if recorded.as_ref().is_some_and(Option::is_none) {
            self.end_run_before_delivery(
                session_ref,
                &run.run_id,
                super::super::spend_wait::UNSETTLED,
                super::super::spend_wait::error(true),
            )?;
            return Ok(true);
        }
        let head_turn = decision.is_none() && session.head_scope;
        // The session lock is released while routing answers (module calls never run
        // under it).
        let extras = match &recorded {
            Some(_) => None,
            None => {
                let of = (run.run_id.as_str(), run.send_id.as_str());
                let extras = Box::pin(async {
                    let size = self.request_size(session_ref, of, &provider, &model).await;
                    let deadline = tokio::time::Instant::now() + crate::routing::TIMEOUT;
                    relay
                        .extras_until(
                            head_turn,
                            run.requested_tier,
                            run.refuses_limit,
                            size,
                            deadline,
                        )
                        .await
                });
                self.session_io(session_ref, guard, extras).await?
            }
        };
        let mut selection = self
            .session_io(
                session_ref,
                guard,
                relay.select_recorded_until(
                    session_ref,
                    &run.run_id,
                    &provider,
                    &model,
                    None,
                    None,
                    None,
                    decision,
                    None,
                    head_turn,
                    run.scope.as_ref(),
                    // The spending check needs a run the host has already taken.
                    // This prompt is still pending, but its speed is already known.
                    None,
                    run.requested_tier,
                    run.refuses_limit,
                    extras,
                    recorded.as_ref().and_then(Option::as_ref),
                    true,
                    tokio::time::Instant::now()
                        + waiting.map_or(crate::routing::TIMEOUT, |wait| {
                            std::time::Duration::from_millis(
                                wait.deadline().saturating_sub(self.now()),
                            )
                            .min(crate::routing::VERDICT_WAIT)
                        }),
                    || self.now(),
                ),
            )
            .await?;
        if waiting.is_some_and(|wait| self.now() >= wait.deadline()) {
            let unsettled = waiting.is_some_and(|wait| wait.unsettled.is_some());
            self.end_run_before_delivery(
                session_ref,
                &run.run_id,
                super::super::spend_wait::code(unsettled),
                super::super::spend_wait::error(unsettled),
            )?;
            if let Some(id) = selection.admission_id.as_deref() {
                relay.unused(session_ref, id);
            }
            return Ok(true);
        }
        if let Some(answer) = selection.spend_unchecked.take() {
            if waiting.is_none() || answer.unsettled.is_some() {
                self.pause_spend_preflight(session_ref, run, answer)?;
            }
            return Ok(true);
        }
        if waiting.is_some() {
            if selection.unanswered_by_routing()
                || (waiting.is_some_and(|wait| wait.unsettled.is_some())
                    && matches!(selection.admission, crate::routing::Admission::NoRouter))
            {
                return Ok(true);
            }
            self.clear_spend_preflight(session_ref, &run.run_id)?;
        }
        let declined = super::super::spend_limit::declined(
            selection
                .spend_denial
                .as_ref()
                .map(|denial| &denial.spend_limit),
        );
        if (run.refuses_limit || declined)
            && selection.refused.as_deref() == Some(super::super::spend_limit::REASON)
        {
            self.refuse_spend_before_handover(
                session_ref,
                session,
                run,
                selection.spend_denial.as_ref(),
            )?;
            return Ok(true);
        }
        // The plugin can reuse this admission without another routing answer.
        // Record even a downgrade to Standard before making it reusable.
        if let Some(tier) = selection.tier_chosen {
            if let Err(reason) = self.freeze_applied_tier(session_ref, run, Some(tier)) {
                if let Some(id) = selection.admission_id.as_deref() {
                    relay.unused(session_ref, id);
                }
                tracing::warn!(target: "routing", session_ref, reason, "could not record the preflight service tier");
                return Ok(true);
            }
        }
        relay.remember_selection(session_ref, &run.run_id, &provider, &model, &selection);
        let mismatch = strict
            && matches!(
                selection.admission,
                crate::routing::Admission::Unavailable("decision_mismatch")
            );
        if decision.is_none()
            || (!mismatch && selection.refused.as_deref() != Some(UNKNOWN_DECISION))
        {
            return Ok(false);
        }
        let mut error = decision_refused();
        error.provider = Some(provider);
        if !selection.refusal_causes().is_empty() {
            error.detail = Some(json!({"causes": selection.refusal_causes()}));
        }
        let reason = cortexkit_role_llm_runner::send::REASON_ROUTING_REFUSED;
        self.end_run_before_delivery(session_ref, &run.run_id, reason, error)?;
        Ok(true)
    }

    /// End a run that hasn't begun with `error`. Its message never reached a host and never will:
    /// it ends `not_delivered` for `reason`, which tells its sender whether to send it again.
    pub(in crate::runner) fn end_run_before_delivery(
        &self,
        session_ref: &str,
        run_id: &str,
        reason: &str,
        error: cortexkit_role_llm_runner::run::RunError,
    ) -> Result<(), crate::Error> {
        let error = serde_json::to_value(error).expect("run error is JSON");
        let now = self.now();
        let ledger = self.ledger.lock().map_err(|_| "ledger mutex poisoned")?;
        let notice = self.store.write(session_ref, |tx| {
            let Some(mut run) = tx.run::<RunRecord>(run_id)? else {
                return Ok(None);
            };
            if run.terminal() {
                return Ok(None);
            }
            run.state = "error".into();
            run.error = Some(error.clone());
            run.ended_at = Some(now);
            if matches!(
                reason,
                super::super::spend_wait::UNAVAILABLE | super::super::spend_wait::UNSETTLED
            ) {
                run.restart = None;
                tx.set_send_awaits(&run.send_id, None)?;
            }
            tx.put_run(run_id, &run)?;
            let mut notice = None;
            if let Some(mut send) = tx.send::<SendRecord>(&run.send_id)? {
                match tx.retire_unhanded(&ledger, &send.delivery_id, now)? {
                    store::Retired::Handed => {
                        send.prompt = None;
                        send.delivered = Some(Delivered::new("not_sent"));
                    }
                    retired => {
                        super::super::events::mark_not_delivered(&mut send, reason);
                        if let store::Retired::Now(retired) = retired {
                            notice = Some(retired);
                        }
                    }
                }
                tx.put_send(&run.send_id, &send)?;
            }
            tx.event(json!({"event": "run_ended", "run_id": run_id, "state": "error"}));
            Ok(notice)
        })?;
        drop(ledger);
        if let Some(notice) = notice {
            notice.publish();
        }
        Ok(())
    }
}

pub(in crate::runner) struct RoutePreflight<'a> {
    runner: &'a Runner,
    key: (String, String),
}

impl Drop for RoutePreflight<'_> {
    fn drop(&mut self) {
        self.runner
            .route_preflights
            .lock()
            .unwrap()
            .remove(&self.key);
    }
}
