use super::*;
use cortexkit_role_budget::SpendLimitReached;
use cortexkit_role_llm_runner::{run::RunError, service_tier::ServiceTier};
use tokio::time::Instant;

const GROUP: &str = "account_for_other_key";

#[cfg(test)]
mod tests;

fn supports(names: &BTreeSet<String>) -> bool {
    names.contains(GROUP) && names.contains(crate::runner::spend_limit::ACCOUNT_FOR_CARD)
}

impl Choice {
    /// Unknown methods are checked for spending, but are not proof that another API key
    /// can serve the same request. Paid plan extras do not turn a sign-in into an API key.
    pub(crate) fn is_spending_key(&self) -> bool {
        self.method.as_deref() == Some("apikey") && !self.paid_credits
    }
}

/// A search depends on the grant that fixed the run's account, not on the
/// conversation's mutable preference for an account.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Present {
    pub(crate) choice: Choice,
    pub(crate) used: bool,
    pub(crate) hold: PlacedHold,
    module: String,
    engine: Engine,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Engine {
    provider: String,
    model: String,
    /// The caller's routing decision, when the run was started under one and its account was
    /// asked for with it. An account answer names a decision of its own in any case, and that one
    /// doesn't belong here.
    decision_id: Option<String>,
    head_turn: bool,
    tier: ServiceTier,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    initial_input_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    candidates: Option<Value>,
}

impl Engine {
    fn question(&self, session: &str, id: &str) -> Value {
        let mut question = json!({
            "admission_id": id,
            "conversation_key": session,
            "provider": self.provider,
            "model": self.model,
        });
        if let Some(decision) = &self.decision_id {
            question["decision_id"] = json!(decision);
        }
        if self.head_turn {
            question["head_turn"] = json!(true);
        }
        if !self.tier.is_standard() {
            question["service_tier"] = json!(self.tier);
        }
        if let Some(bytes) = self.initial_input_bytes {
            question["initial_input_bytes"] = json!(bytes);
        }
        if let Some(candidates) = &self.candidates {
            question["candidates"] = candidates.clone();
        }
        question
    }
}

impl Present {
    pub(crate) fn accepts_account(&self, choice: &Choice) -> bool {
        choice.is_spending_key()
            && choice
                .provider
                .as_ref()
                .is_none_or(|provider| *provider == self.engine.provider)
            && self.engine.candidates.as_ref().is_none_or(|view| {
                view["accounts"].as_array().is_some_and(|accounts| {
                    accounts.iter().any(|account| {
                        account["account_id"] == choice.account_id
                            && account["credential_id"] == choice.credential_id
                    })
                })
            })
    }

    pub(crate) fn same_route(&self, provider: &str, model: &str) -> bool {
        self.engine.provider == provider && self.engine.model == model
    }

    pub(crate) fn question(&self, session: &str, id: &str, limited: &[String]) -> Value {
        let mut question = self.engine.question(session, id);
        question["other_key"] = json!({
            "admission_id": self.hold.admission_id,
            "limited_keys": limited,
        });
        question
    }

    pub(crate) fn release_grant(
        &self,
        tx: &rusqlite::Connection,
        run: &str,
        grant: &Grant,
        now: u64,
    ) -> rusqlite::Result<usize> {
        account_release::store_after_budget_release(
            tx,
            &self.module,
            run,
            &grant.id,
            grant.hold.as_ref(),
            now,
        )
    }

    pub(crate) fn abandon_question(
        &self,
        relay: &Relay,
        tx: &rusqlite::Connection,
        session: &str,
        run: &str,
        id: &str,
    ) -> rusqlite::Result<usize> {
        relay.abandon_key_question(tx, (session, run), id, &self.module)
    }

    pub(crate) fn abandon_grant(
        &self,
        tx: &rusqlite::Connection,
        run: &str,
        grant: &Grant,
        now: u64,
        unanswered_verdict: Option<&str>,
    ) -> rusqlite::Result<usize> {
        let inserted = self.release_grant(tx, run, grant, now)?;
        account_release::bind_abandoned_key(tx, &grant.id, unanswered_verdict)?;
        if unanswered_verdict.is_some() {
            self.wait_for_provisional_hold(tx, grant, now)?;
        }
        Ok(inserted)
    }

    pub(crate) fn wait_for_provisional_hold(
        &self,
        tx: &rusqlite::Connection,
        grant: &Grant,
        now: u64,
    ) -> rusqlite::Result<()> {
        account_release::wait_for_budget_verdict(
            tx,
            &grant.id,
            now.saturating_add(super::LATE_VERDICT_WAIT.as_millis() as u64),
        )
    }

    pub(crate) fn store_retirement(
        &self,
        tx: &rusqlite::Connection,
        run: &str,
        now: u64,
    ) -> rusqlite::Result<usize> {
        use rusqlite::params;
        let id = &self.hold.admission_id;
        tx.execute(
            "DELETE FROM harness_runner_routing_admissions WHERE module=?1 AND admission_id=?2 AND run_id=?3",
            params![self.module, id, run],
        )?;
        if !self.used {
            return account_release::store_after_budget_release(
                tx,
                &self.module,
                run,
                id,
                None,
                now,
            );
        }
        let event_id = format!("{id}:end:run_finished");
        let fields = json!({"kind":"run_finished", "event_id":event_id,
            "admission_id":id, "run_id":run});
        tx.execute(
            "INSERT OR IGNORE INTO harness_runner_routing_outbox
             (event_id,module,kind,params,stored_at_ms) VALUES (?1,?2,'run_finished',?3,?4)",
            params![event_id, self.module, fields.to_string(), now as i64],
        )
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Grant {
    pub(crate) id: String,
    pub(crate) choice: Choice,
    pub(crate) hold: Option<PlacedHold>,
    /// The decision that this answer names, as every account answer does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    decision_id: Option<String>,
    decision_lease_until_ms: Option<u64>,
}

pub(crate) enum Search {
    Grant(Box<Grant>),
    NoKey { exhausted: bool },
    Wider(Box<SpendLimitReached>),
    Ended(Box<RunError>),
    Unsettled(crate::runner::spend_wait::Unsettled),
    Incompatible,
    Unanswered,
}

fn grant(body: &Value, request: &Value) -> Option<Grant> {
    let id = request["admission_id"].as_str()?;
    if !matches_account_answer(body, id, request["decision_id"].as_str())
        || body["admission"]["state"] == "expired"
    {
        return None;
    }
    if let Some(tier) = body.get("service_tier_chosen") {
        if tier != request.get("service_tier").unwrap_or(&json!("standard")) {
            return None;
        }
    }
    let account = &body["account"];
    let account_id = account["account_id"].as_str()?.to_owned();
    let credential_id = account["credential_id"].as_str()?.to_owned();
    if account_id.is_empty() || credential_id.is_empty() {
        return None;
    }
    Some(Grant {
        id: id.into(),
        choice: Choice {
            account_id,
            credential_id,
            paid_credits: body["paid_credits"] == true,
            method: account["method"].as_str().map(str::to_owned),
            provider: account["provider"].as_str().map(str::to_owned),
        },
        hold: PlacedHold::from_answer(body, id, None).ok()?,
        decision_id: body["reason"]["decision_id"].as_str().map(str::to_owned),
        decision_lease_until_ms: request["decision_id"]
            .as_str()
            .and_then(|_| body["pin"]["lease_valid_until_ms"].as_u64()),
    })
}

fn read_answer(reply: Result<Value, CallFailure>, question: &Value, module: &str) -> Search {
    use crate::runner::spend_wait;
    match reply {
        Ok(body) => grant(&body, question)
            .map(|grant| Search::Grant(Box::new(grant)))
            .unwrap_or(Search::Unanswered),
        Err(CallFailure::Refused(body)) => {
            let detail = &body["detail"];
            match body["code"].as_str() {
                Some("no_other_key") => Search::NoKey {
                    exhausted: detail["keys_exhausted"] == true,
                },
                // AI Model Routing 0.1.6 to 0.1.9 refuse every search of a run that began
                // without a decision. The person is asked about the cost then.
                Some("invalid_request")
                    if detail["field"] == "other_key.admission_id"
                        && question.get("decision_id").is_none() =>
                {
                    Search::NoKey { exhausted: false }
                }
                Some(cortexkit_role_budget::SPEND_LIMIT_REACHED) => {
                    match spend_limit_detail(detail, module) {
                        Some((mut limit, _)) => {
                            if question.get("other_key").is_some() {
                                limit.keys_exhausted = false;
                            }
                            Search::Wider(Box::new(limit))
                        }
                        None => Search::Unanswered,
                    }
                }
                Some(spend_wait::UNSETTLED) => {
                    Search::Unsettled(spend_wait::Unsettled::routing(detail))
                }
                None | Some(spend_wait::UNAVAILABLE | NOT_READY | SELECTION_UNAVAILABLE) => {
                    Search::Unanswered
                }
                Some(code) => Search::Ended(Box::new(
                    AccountEvent::Refused {
                        code: code.into(),
                        provider_code: run_error_code(code),
                        pool_reset: None,
                        retry_after_secs: None,
                        limit_window: None,
                        cause: placement_changed(code, detail["reason"].as_str()),
                        origin_causes: crate::runner::causes::origin_causes(detail, module),
                        withheld: true,
                    }
                    .run_error(),
                )),
            }
        }
        Err(_) => Search::Unanswered,
    }
}

impl Relay {
    async fn key_router_compatible(&self, present: &Present) -> Option<bool> {
        let (live, _) = self.provider.target().await.ok()?;
        if live != present.module {
            return Some(false);
        }
        let names = self.provider.card_capabilities(&live).await?;
        Some(supports(&names))
    }

    pub(crate) async fn key_router_changed(&self, present: &Present, deadline: Instant) -> bool {
        matches!(
            tokio::time::timeout_at(deadline, self.key_router_compatible(present)).await,
            Ok(Some(false))
        )
    }

    pub(crate) fn set_other_key_at_limit(&self, enabled: bool) {
        self.provider.set_other_key_at_limit(enabled);
    }

    pub(crate) fn spending_key(
        &self,
        session: &str,
        run: &crate::runner::RunRecord,
        hold: &PlacedHold,
        credential: &str,
        tier: ServiceTier,
        candidates: Option<&Value>,
    ) -> Option<Present> {
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        let current = admissions
            .get(&(session.into(), run.run_id.clone()))?
            .held
            .iter()
            .find(|a| a.id == hold.admission_id && !a.side && !a.awaiting_model_request)?;
        // An answer to a question with the run's decision repeats it.
        let decision = run.route_decision_id.as_ref();
        // The runner only sends requested_account for a side question. A pin that belongs
        // to Routing is enforced by Routing when it considers this admission as the source.
        if current.account.credential_id != credential || !current.account.is_spending_key() {
            return None;
        }
        let names = self.provider.capabilities(&current.module)?;
        supports(&names).then(|| Present {
            choice: current.account.clone(),
            used: current.used,
            hold: hold.clone(),
            module: current.module.clone(),
            engine: Engine {
                provider: current.provider.clone(),
                model: current.model.clone(),
                decision_id: decision
                    .filter(|decision| current.decision_id.as_ref() == Some(decision))
                    .cloned(),
                head_turn: current.head_turn,
                tier,
                initial_input_bytes: None,
                candidates: candidates.cloned(),
            },
        })
    }

    /// Whether the admission `id` of a run is on an API key that Routing can look for a
    /// substitute for. [`Self::spending_key`] says so once the run has a hold.
    pub(crate) fn can_switch_key(
        &self,
        session: &str,
        run: &str,
        id: &str,
        credential: &str,
    ) -> bool {
        let admissions = self.admissions.lock().unwrap_or_else(|p| p.into_inner());
        admissions
            .get(&(session.into(), run.into()))
            .and_then(|run| {
                run.held
                    .iter()
                    .find(|a| a.id == id && !a.side && !a.awaiting_model_request)
            })
            .filter(|a| a.account.credential_id == credential && a.account.is_spending_key())
            .and_then(|a| self.provider.capabilities(&a.module))
            .is_some_and(|names| supports(&names))
    }

    pub(crate) async fn ask_other_key(
        self: &Arc<Self>,
        session: &str,
        run: &str,
        scope: Option<&SessionScope>,
        present: &Present,
        question: &Value,
        deadline: Instant,
    ) -> Search {
        let module = &present.module;
        let id = question["admission_id"]
            .as_str()
            .expect("a stored admission id");
        let outcome = tokio::time::timeout_at(deadline, async {
            if !self.key_router_compatible(present).await? {
                return Some(Search::Incompatible);
            }
            let until = Instant::now() + Duration::from_secs(60);
            let watched =
                account_release::Question::for_key(self, (session, run), id, module, until);
            let (send, answer) = tokio::sync::oneshot::channel();
            let relay = self.clone();
            let pending = Pending {
                session: session.to_owned(),
                run: run.to_owned(),
                scope: scope.cloned(),
                present: present.clone(),
                question: question.clone(),
            };
            // Routing may have set money aside even after the host stops waiting. Keep
            // reading the answer so the hold can go back before the admission does.
            tokio::spawn(async move { pending.answer(relay, watched, until, send).await });
            answer.await.ok()
        })
        .await;
        outcome.ok().flatten().unwrap_or(Search::Unanswered)
    }

    pub(crate) fn commit_other_key_effect<T>(
        &self,
        commit: impl FnOnce() -> Result<(T, usize), crate::Error>,
    ) -> Result<T, crate::Error> {
        let _order = self.order();
        self.store_starts();
        self.outbox.commit_external(commit)
    }

    pub(crate) async fn return_spending_admission(
        &self,
        present: &Present,
        grant: &Grant,
        deadline: Instant,
    ) -> bool {
        let answer = tokio::time::timeout_at(
            deadline,
            self.provider.call(
                &present.module,
                "route.account_release",
                json!({"admission_id": grant.id}),
            ),
        )
        .await;
        matches!(answer, Ok(Ok(reply)) if reply["release"]["admission_id"] == grant.id
            && reply["release"]["released"].is_boolean()
            && reply["release"]["lease_ended"].is_boolean()
            && reply["release"].get("state").is_some_and(|state| state.is_null() || state.is_string()))
    }

    pub(crate) fn record_switched_key_report(
        &self,
        session: &str,
        run: &str,
        id: &str,
        choice: &Choice,
    ) {
        let mut selection = Selection::of(Admission::Chosen(choice.clone()));
        selection.admission_id = Some(id.to_owned());
        self.record_question(session, run, Some(id), &selection);
    }

    pub(crate) fn other_key_choice(
        &self,
        session: &str,
        run: &str,
        present: &Present,
        grant: &Grant,
        hold: Option<PlacedHold>,
    ) -> ReaskedChoice {
        ReaskedChoice {
            admitted: Admitted {
                id: grant.id.clone(),
                chosen_at: crate::now().0,
                used: false,
                awaiting_model_request: false,
                model_retirement: Default::default(),
                side: false,
                gateway_attempt: None,
                head_turn: present.engine.head_turn,
                account: grant.choice.clone(),
                decision_id: grant.decision_id.clone(),
                decision_lease_until_ms: grant.decision_lease_until_ms,
                run: run.into(),
                session: Some(session.into()),
                provider: present.engine.provider.clone(),
                model: present.engine.model.clone(),
                module: present.module.clone(),
                origin: (present.engine.provider == "anthropic").then(|| "upstream".into()),
            },
            question: Default::default(),
            continuation: None,
            hold,
            limits: None,
        }
    }
}

struct Pending {
    session: String,
    run: String,
    scope: Option<SessionScope>,
    present: Present,
    question: Value,
}

impl Pending {
    async fn answer(
        self,
        relay: Arc<Relay>,
        watched: account_release::Question,
        until: Instant,
        send: tokio::sync::oneshot::Sender<Search>,
    ) {
        let registered = tokio::task::spawn_blocking(move || {
            let ready = watched.remember_before_send();
            (ready, watched)
        })
        .await;
        let watched = match registered {
            Ok((Ok(true), watched)) => watched,
            Ok((_, watched)) => {
                watched.finish(false, false).await;
                return;
            }
            Err(_) => return,
        };
        let module = &self.present.module;
        let reply = tokio::time::timeout_at(
            until,
            call_account(
                relay.provider.as_ref(),
                self.scope.as_ref(),
                module,
                self.question.clone(),
                true,
            ),
        )
        .await
        .unwrap_or(Err(CallFailure::Unreachable));
        let mut parsed = read_answer(reply, &self.question, module);
        if let Search::Grant(grant) = &parsed {
            let Some(runner) = relay.runner.get().and_then(std::sync::Weak::upgrade) else {
                watched.finish(true, true).await;
                return;
            };
            let grant = grant.clone();
            let relay = relay.clone();
            let result = tokio::task::spawn_blocking(move || {
                runner.record_spending_key_grant(
                    &relay,
                    &self.session,
                    &self.run,
                    self.scope.as_ref(),
                    &self.present,
                    &grant,
                )
            })
            .await;
            if !matches!(result, Ok(Ok(true))) {
                tracing::warn!(target: "routing", ?result, "could not record a spending admission");
                parsed = Search::Unanswered;
            }
        }
        if matches!(parsed, Search::Unanswered) {
            watched.finish(true, true).await;
        } else {
            watched.expired().await;
        }
        let _ = send.send(parsed);
    }
}
