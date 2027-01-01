use super::*;
use crate::routing::{Admission, Continuation, SelectionFence};
use std::future::Future;
use thalamus_harness::ledger::ReceiptState;

#[cfg(test)]
mod card_question_tests;

pub(super) fn gateway_owns_accounts(harness: &str) -> bool {
    matches!(harness, super::host::CLAUDE_CODE | super::host::ANTIGRAVITY)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum SpendAsk<'a> {
    Legacy,
    /// A gateway's request beside the run's steps, such as a title. Its hold isn't the run's.
    GatewaySide,
    /// A gateway's question for the account that every request of the run goes out on, so its
    /// hold is the run's. The gateway checks each step against it before the step goes out.
    GatewayRun,
    Side,
    Main,
    Claude {
        run_id: &'a str,
        messages_digest: &'a str,
    },
}

fn provider_and_tier<'a>(
    run: &'a RunRecord,
    provider: &'a str,
    model: &str,
) -> (
    &'a str,
    cortexkit_role_llm_runner::service_tier::ServiceTier,
) {
    let tier = if super::service_tier::has_levels(provider)
        && run.model.as_ref().is_none_or(|route| route.model == model)
    {
        run.requested_tier
    } else {
        Default::default()
    };
    let provider = run
        .model
        .as_ref()
        .filter(|route| route.model == model && tier.is_standard())
        .map_or(provider, |route| {
            super::provider_names::fleet_provider(&route.provider)
        });
    (provider, tier)
}

#[derive(Default)]
struct ReportQuestion<'a> {
    id: Option<&'a str>,
    continuation: Option<Continuation<'a>>,
}

#[cfg(test)]
impl From<bool> for ReportQuestion<'_> {
    fn from(continues: bool) -> Self {
        Self {
            id: None,
            continuation: continues.then(Continuation::default),
        }
    }
}

/// A gateway's request that the provider refused at its account's usage limit
/// ([`Runner::admit_after_limit`]).
#[derive(Clone, Copy)]
pub struct LimitedRequest<'a> {
    /// The answer becomes the account of every request of the run.
    pub for_run: bool,
    /// The id the next attempt is reported under, never one of an earlier attempt.
    pub request_id: &'a str,
    /// The accounts that refused this request at their limit.
    pub refused: &'a [crate::routing::Choice],
    /// The run and messages digest of a Claude Code main-thread step.
    pub main: Option<(&'a str, &'a str)>,
}

pub(crate) fn stopped(stop: super::spend_check::Stop) -> crate::routing::Selection {
    let admission = if matches!(stop, super::spend_check::Stop::ModelChangeFailed) {
        Admission::Refused(super::model_change::MODEL_CHANGE_FAILED.into())
    } else {
        Admission::NoRun
    };
    let mut selection = crate::routing::Selection::of(admission);
    selection.spend_stop = Some(stop.refusal());
    selection
}

/// How often one account request asks routing: under its admission's attempt, and once
/// more under the next when routing answers that admission expired.
const ADMISSION_ASKS: u32 = 2;

/// Where an account request's admission attempt is kept, among the session's request
/// answers, by the plugin's request id.
const ADMISSION_ATTEMPT: &str = "routing.admission_attempt";

#[cfg(test)]
#[path = "tests_routing.rs"]
pub(super) mod tests_routing;

impl Runner {
    /// The active turn controls work on its behalf. Between turns the most
    /// recent turn controls reuse of the chat's model request, not the next send.
    pub(crate) fn gateway_request_run(
        &self,
        session: &str,
    ) -> Result<Option<RunRecord>, crate::Error> {
        self.store.snapshot(session, |tx| {
            if let Some(run) = self.admitted_run_in(tx)? {
                return Ok(Some(run));
            }
            let Some(session) = tx.session::<SessionRecord>()? else {
                return Ok(None);
            };
            Ok(tx
                .newest_run_summary(&session.lineage, None)?
                .map(|(_, run)| run))
        })
    }

    /// A gateway's kept main request or cache warm may only use the current
    /// run's still-live grant. No decision leaves the gateway's usual rule in force.
    pub fn may_use_gateway_account(
        &self,
        session: &str,
        run_id: Option<&str>,
        provider: &str,
        model: &str,
        account_id: &str,
        credential_id: &str,
    ) -> bool {
        let Ok(run) = self.gateway_request_run(session) else {
            return false;
        };
        let Some((run, decision)) = run.as_ref().and_then(|run| {
            run.route_decision_id
                .as_deref()
                .map(|decision| (run, decision))
        }) else {
            return true;
        };
        if run.terminal() || run.cancel_requested || run_id.is_some_and(|id| id != run.run_id) {
            return false;
        }
        let provider = run
            .model
            .as_ref()
            .filter(|route| route.model == model)
            .map_or(provider, |route| {
                super::provider_names::fleet_provider(&route.provider)
            });
        self.store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .and_then(|relay| {
                relay.decision_choice(session, &run.run_id, provider, model, decision, self.now())
            })
            .is_some_and(|(choice, _)| {
                choice.account_id == account_id && choice.credential_id == credential_id
            })
    }

    pub fn gateway_has_decision(&self, session: &str) -> bool {
        self.gateway_request_run(session).map_or(true, |run| {
            run.is_some_and(|run| run.route_decision_id.is_some())
        })
    }

    pub(super) fn stop_card_questions(&self, session: &str, run: &str) {
        if let Some(relay) = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            relay.stop_card_questions(session, run);
        }
    }

    pub fn discard_gateway_decision_grant(&self, session: &str, account: &str, credential: &str) {
        let Ok(Some(run)) = self.admitted_run(session) else {
            return;
        };
        if run.route_decision_id.is_some() {
            if let Some(relay) = self
                .store
                .routing
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone()
            {
                relay.remove_decision_leases(session, &run.run_id, account, credential);
            }
        }
    }

    pub fn routing_relay_snapshot(&self) -> Option<Value> {
        self.store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|relay| relay.snapshot())
    }

    pub fn set_routing(&self, relay: Arc<crate::routing::Relay>) {
        relay.attach_runner(self.self_ref.clone());
        let mut routing = self
            .store
            .routing
            .write()
            .unwrap_or_else(|p| p.into_inner());
        relay.set_spend_check_waits(self.takes_spend_check_waits());
        relay.set_spending_unsettled(
            self.spending_unsettled
                .load(std::sync::atomic::Ordering::Relaxed),
        );
        relay.set_other_key_at_limit(self.takes_other_key_at_limit());
        *routing = Some(relay);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_account_reuse(&self, enabled: bool) {
        self.store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .expect("install the routing relay before setting reuse")
            .set_account_reuse(enabled);
    }

    /// An auth plugin's account question or report (`op`), answered with the account
    /// routing chose alone: null when routing chose none, whatever the reason.
    pub async fn route_account(&self, session: &str, value: &Value) -> Value {
        self.route_account_reply(session, value).await["choice"].take()
    }

    /// The whole answer to an auth plugin's account question or report, as the host
    /// plugins hand it back: `choice`, the account routing chose or null, `ask`, the
    /// admission behind a choice, and, for a
    /// plugin that asked with `refusals: true`, `refused` when routing refused the
    /// request an account ([`crate::routing::Selection::refusal`]). A plugin that asks
    /// that way sends nothing on a refusal. A spend denial pauses a main step; other
    /// terminal refusals are kept as what the run ends on. Without the flag a refusal
    /// reads as null, and the plugin sends on an account
    /// of its own choosing.
    pub async fn route_account_reply(&self, session: &str, value: &Value) -> Value {
        self.try_route_account_reply(session, value)
            .await
            .unwrap_or_else(|error| json!({"error": error}))
    }

    /// Like [`Self::route_account_reply`], but a billing report that wasn't stored
    /// returns an error so the host can withhold acknowledgement.
    pub async fn try_route_account_reply(
        &self,
        session: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        if self.mode == super::RunnerMode::Personal {
            return Ok(json!({"choice":null}));
        }
        if value["op"] == "unused" {
            let relay = self
                .store
                .routing
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .clone();
            if let (Some(relay), Some(ask)) = (relay, value["ask"].as_str()) {
                relay.unused(session, ask);
            }
            return Ok(json!({}));
        }
        // The auth plugin's turn-note reports come through the same accessor, but belong
        // to the runner (`turn_notes`), whether or not routing is reachable. So do its
        // cache reports, which move the session's cache clock (`cache_policy`), and its
        // billing reports, which become payer rows (`runner::store::payer_queue`).
        if value["op"] == "report"
            && (self.take_cache_report(session, &value["report"])
                || self.take_billing_report_for_run(session, &value["report"], None)?
                || self.take_turn_note_report(session, &value["report"]).await)
        {
            return Ok(json!({"choice": null}));
        }
        let choice = match value["op"].as_str() {
            Some("account_for" | "continue_billing") => {
                let billing = value["op"] == "continue_billing";
                let id = crate::routing::request_reports::request_id;
                let account_request_id = id(&value["account_request_id"]);
                let opted_in = value["account_continue_billing"] == true
                    && value["refusals"] == true
                    && value["step"] == "main"
                    && account_request_id.is_some()
                    && value.get("warm_credential").is_none();
                if billing != (value["exhausted"]["limit_window"] == "billing_exhausted")
                    || (billing
                        && (!opted_in
                            || value["mode"] != "continue"
                            || id(&value["after"]).is_none()
                            || !value["candidates"]["accounts"].is_array()))
                {
                    return Ok(json!({"choice":null}));
                }
                // Seconds, as the auth plugin computed them. A value that isn't a
                // whole number of seconds is left out, so routing keeps its default.
                let hold_wait_max_s = match value.get("hold_wait_max_s") {
                    None | Some(Value::Null) => None,
                    Some(seconds) => {
                        let parsed = seconds.as_u64();
                        if parsed.is_none() {
                            tracing::warn!(target: "routing", session_ref = session, "account_for hold_wait_max_s is not a whole number of seconds; left out");
                        }
                        parsed
                    }
                };
                // Only a plugin that asked for refusals is told of one, and only it keeps
                // the request from being sent. Any other plugin is answered null and
                // sends on an account of its own choosing, as it does when routing
                // couldn't be asked at all.
                let refusals = value["refusals"] == json!(true);
                let waits_for_capacity = refusals && value["waits_for_capacity"] == json!(true);
                // A plugin that marks its asks `waits_for_selection: true` waits and asks
                // again when told routing didn't answer, so a run that holds no account yet
                // is never sent on the plugin's own login while routing is silent. A plugin
                // that doesn't is still answered null then, which lets it send on a login
                // of its own: until every pinned auth plugin ships the flag, refusing it
                // would fail its runs whenever routing is briefly away (see "When routing
                // doesn't answer" in docs/harness-llm-runner.md).
                let waits_for_selection = refusals && value["waits_for_selection"] == json!(true);
                // The plugin's own deadline for this ask, in milliseconds: routing is
                // waited for a little less, so the plugin hears the answer before it gives up.
                let reply_wait = crate::routing::plugin_reply_wait(value["deadline_ms"].as_u64());
                let selection = self
                    .admit_selection(
                        session,
                        value["provider"].as_str().unwrap_or(""),
                        value["model"].as_str().unwrap_or(""),
                        hold_wait_max_s,
                        value.get("warm_credential"),
                        value.get("candidates"),
                        super::answers::request_id(value),
                        ReportQuestion {
                            id: id(&value["account_request_id"])
                                .or_else(|| id(&value["request_id"])),
                            continuation: (value["mode"] == "continue").then(|| Continuation {
                                after: id(&value["after"]),
                                exhausted: value.get("exhausted"),
                                billing_request: account_request_id.filter(|_| billing),
                            }),
                        },
                        waits_for_capacity,
                        waits_for_selection,
                        if !refusals {
                            SpendAsk::Legacy
                        } else if value["step"] == "main" {
                            SpendAsk::Main
                        } else {
                            SpendAsk::Side
                        },
                        reply_wait,
                        None::<std::future::Pending<()>>,
                        |selection| refusals && selection.refusal(waits_for_capacity).is_some(),
                    )
                    .await;
                if !refusals
                    && selection.refused.as_deref()
                        == Some(cortexkit_role_budget::SPEND_LIMIT_REACHED)
                {
                    if let Some(relay) = self
                        .store
                        .routing
                        .read()
                        .unwrap_or_else(|p| p.into_inner())
                        .as_ref()
                    {
                        relay.warn_legacy_spend_denial(session);
                    }
                }
                let mut reply = json!({"choice": selection.admission.plugin_choice(value["paid_credits"] == true)});
                if let Some(tier) = selection.tier_chosen.and_then(super::service_tier::applied) {
                    reply["service_tier_chosen"] = json!(tier);
                }
                if let Some(refused) = selection
                    .spend_stop
                    .as_ref()
                    .cloned()
                    .or_else(|| selection.refusal(waits_for_capacity))
                    .filter(|_| refusals)
                {
                    reply["refused"] = refused;
                } else if let Some(ask) = selection.admission_id {
                    if opted_in && matches!(selection.admission, Admission::Chosen(_)) {
                        let confirmed = account_request_id.is_some_and(|request| {
                            self.store
                                .routing
                                .read()
                                .unwrap_or_else(|p| p.into_inner())
                                .as_ref()
                                .is_some_and(|relay| relay.offers_billing(session, request, &ask))
                        });
                        if confirmed {
                            reply["choice"]["account_continue_billing"] = json!(true);
                            reply["choice"]["admission_id"] = json!(ask);
                        }
                        if billing {
                            if !confirmed || value["exhausted"]["admission_id"] != ask {
                                return Ok(json!({"choice":null}));
                            }
                            reply["choice"]["continued_from"] = json!(ask);
                        }
                    }
                    if let (true, Admission::Chosen(account), Some(model)) = (
                        value["provider"] == crate::routing::OPENCODE_GO,
                        &selection.admission,
                        value["model"].as_str(),
                    ) {
                        if self
                            .store
                            .routing
                            .read()
                            .unwrap_or_else(|p| p.into_inner())
                            .as_ref()
                            .is_some_and(|relay| {
                                relay.offer_model_retirement(session, &ask, model, account)
                            })
                        {
                            reply["choice"]["admission_id"] = json!(ask);
                        }
                    }
                    reply["ask"] = json!(ask);
                }
                return Ok(reply);
            }
            Some("report") => {
                let relay = self
                    .store
                    .routing
                    .read()
                    .unwrap_or_else(|p| p.into_inner())
                    .clone();
                if let (Some(relay), Some(sequence)) =
                    (relay, value["sequence"].as_u64().filter(|s| *s > 0))
                {
                    relay.report_envelope(session, sequence, value);
                }
                Value::Null
            }
            _ => Value::Null,
        };
        Ok(json!({"choice": choice}))
    }

    /// The module's own gateway saw the provider refuse a request of `session`, sent on an
    /// account routing chose, with a rate limit: routing hears it for the session's latest
    /// admission (`Relay::rate_limited`). Without a relay there is no one to tell.
    pub fn rate_limited(&self, session: &str, sequence: u64, limit: &crate::routing::RateLimited) {
        self.rate_limited_for(session, sequence, limit, None, None, None);
    }

    pub fn rate_limited_for(
        &self,
        session: &str,
        sequence: u64,
        limit: &crate::routing::RateLimited,
        id: Option<&str>,
        started: Option<u64>,
        observed: Option<u64>,
    ) {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(relay) = relay {
            relay.rate_limited_for(session, sequence, limit, id, started, observed);
        }
    }

    pub fn note_gateway_attempt(&self, session: &str, attempt: crate::routing::GatewayAttempt) {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        if let Some(relay) = relay {
            relay.note_gateway_attempt(session, attempt);
        }
    }

    /// Only a module-owned gateway can attest that a provider suspended this login.
    pub fn report_gateway_signed_out(
        &self,
        session: &str,
        sequence: u64,
        account: &str,
        credential: &str,
        request_id: Option<&str>,
    ) {
        if let Some(relay) = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
        {
            relay.report_gateway_signed_out(session, sequence, account, credential, request_id);
        }
    }

    /// Forward a typed company-gateway authentication refusal to the matching admission.
    pub fn gateway_credential_refused(
        &self,
        session: &str,
        sequence: u64,
        refusal: &crate::routing::GatewayCredentialRefused,
    ) {
        if let Some(relay) = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
        {
            relay.gateway_credential_refused(session, sequence, refusal);
        }
    }

    /// Routing's answer for one model request of `session` on `provider` and `model`,
    /// for the session's active run. Only `NoRouter` (no relay, or routing chooses no
    /// accounts here) and `NoRun` (no active run) leave the account to the host. A step of
    /// the conversation itself whose plugin can wait doesn't get `NoRun`: its run can only be
    /// unknown for a moment ([`Relay::asked_without_run`](crate::routing::Relay)).
    /// `request_id` is the plugin's id for the request, which a retry repeats: routing is
    /// asked under an admission id made from it ([`crate::routing::admission_id`]).
    /// `withholds` says whether the caller sends nothing when the answer gives it no
    /// account: the relay keeps it with the answer, since only a refusal that kept the
    /// request from being sent can explain how the run ends. Tests only: the gateway,
    /// the one in-module caller, asks through [`Self::admit_account_until_capacity`].
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn admit_account(
        &self,
        session: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        request_id: Option<&str>,
        withholds: bool,
    ) -> Admission {
        self.admit_selection(
            session,
            provider,
            model,
            hold_wait_max_s,
            None,
            None,
            request_id,
            ReportQuestion {
                id: request_id,
                ..Default::default()
            },
            false,
            false,
            SpendAsk::Legacy,
            crate::routing::TIMEOUT,
            None::<std::future::Pending<()>>,
            |_| withholds,
        )
        .await
        .admission
    }

    /// A module gateway's account question for one model request. A capacity
    /// refusal holds that request on its original run until routing's reset time, then
    /// asks the same question again, unless the gateway client disconnects or the module
    /// stops first. With no reusable choice and no `request_id`, each attempt asks
    /// under a fresh id. A refused ask holds no place at routing, and the request
    /// writes no kept admission answer to the store.
    pub async fn admit_account_until_capacity(
        &self,
        session: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        request_id: Option<&str>,
        abort: impl Future<Output = ()> + Send,
    ) -> Admission {
        self.admit_gateway_request(
            session,
            provider,
            model,
            hold_wait_max_s,
            request_id,
            request_id,
            false,
            abort,
        )
        .await
    }

    /// `for_run`: the answer becomes the account of every request of the run, not of this
    /// one only.
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_gateway_request(
        &self,
        session: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        request_id: Option<&str>,
        report_request_id: Option<&str>,
        for_run: bool,
        abort: impl Future<Output = ()> + Send,
    ) -> Admission {
        self.admit_selection(
            session,
            provider,
            model,
            hold_wait_max_s,
            None,
            None,
            request_id,
            ReportQuestion {
                id: report_request_id,
                ..Default::default()
            },
            true,
            false,
            self.gateway_ask(for_run),
            crate::routing::TIMEOUT,
            Some(abort),
            |_| true,
        )
        .await
        .admission
    }

    fn gateway_ask(&self, for_run: bool) -> SpendAsk<'static> {
        match for_run {
            _ if !self.takes_spending_unsettled() => SpendAsk::Legacy,
            true => SpendAsk::GatewayRun,
            false => SpendAsk::GatewaySide,
        }
    }

    /// The account that a gateway sends a request on once more, after the provider refused
    /// it at the usage limit of its account and before the agent saw anything of a reply.
    /// The gateway has reported that limit already. Routing is asked to continue the run,
    /// and the request is held while routing says to wait, as in
    /// [`Self::admit_account_until_capacity`]. Routing may answer another account, or the
    /// run's own one when its limit was set back.
    ///
    /// None when the request can't be sent again: routing refused or didn't answer, the
    /// run ended, or routing named an account in `refused` without a wait, which can only
    /// lead to the same refusal. The run then ends on the limit the provider reported.
    pub async fn admit_after_limit(
        &self,
        session: &str,
        provider: &str,
        model: &str,
        request: LimitedRequest<'_>,
        abort: impl Future<Output = ()> + Send,
    ) -> Option<crate::routing::Choice> {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone()?;
        let current = self.admitted_run(session).ok()??;
        let decided = current.route_decision_id.is_some()
            && self.session(session).is_ok_and(|session| {
                session.is_some_and(|session| gateway_owns_accounts(&session.harness))
            });
        let run = current.run_id;
        let limit = relay
            .account_wait(session, &run)
            .filter(|event| matches!(event, crate::routing::AccountEvent::Limit { .. }));
        let selection = self
            .admit_selection(
                session,
                provider,
                model,
                // The request already waits for the answer, so a hold on the account that
                // just refused it is no use.
                Some(0),
                None,
                None,
                None,
                ReportQuestion {
                    id: Some(request.request_id),
                    continuation: Some(Continuation::default()),
                },
                true,
                false,
                match request.main {
                    Some((run_id, messages_digest)) => SpendAsk::Claude {
                        run_id,
                        messages_digest,
                    },
                    None => self.gateway_ask(request.for_run),
                },
                crate::routing::TIMEOUT,
                Some(abort),
                |_| true,
            )
            .await;
        if let Admission::Chosen(choice) = selection.admission {
            if selection.waited || !request.refused.iter().any(|own| own.same_login(&choice)) {
                return Some(choice);
            }
            // Nothing goes out on it, so routing frees a place it reserved for the answer.
            if let Some(ask) = &selection.admission_id {
                relay.unused(session, ask);
            }
        }
        if decided && selection.refused.is_some() {
            return None;
        }
        if let Some(mut limit) = limit {
            // The account's own 429 still describes the failure. Only the pool snapshot
            // comes from the latest unsuccessful request for another account.
            if let crate::routing::AccountEvent::Limit { pool_reset, .. } = &mut limit {
                *pool_reset = selection.pool_reset;
            }
            if matches!(self.admitted_run(session), Ok(Some(current)) if current.run_id == run) {
                relay.keep_limit(session, &run, limit);
            }
        }
        None
    }

    /// The run error routing's answer gives `run` after routing refused its model request
    /// an account and the caller sent nothing ([`Self::admit_gateway_request`] withholds
    /// such a request): the llm-runner contract's mapping of the refusal
    /// (`account_limit_exhausted` for an exhausted pool, say, with routing's code and
    /// wait). A gateway that ends the run's turn itself ends it with this error. `None`
    /// when routing's latest answer for the run was no such refusal.
    pub fn withheld_refusal_error(
        &self,
        session: &str,
        run: &str,
    ) -> Option<cortexkit_role_llm_runner::run::RunError> {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(relay) = relay else {
            return self
                .gateway_request_run(session)
                .ok()
                .flatten()
                .filter(|record| record.run_id == run && record.route_decision_id.is_some())
                .map(|_| super::send::decision_refused());
        };
        match relay.account_wait(session, run)? {
            crate::routing::AccountEvent::Refused { code, .. }
                if code == "unknown_decision" && self.gateway_has_decision(session) =>
            {
                Some(super::send::decision_refused())
            }
            event @ crate::routing::AccountEvent::Refused { .. } => Some(event.run_error()),
            _ => None,
        }
    }

    /// Select the account for a Claude Code main-thread step. The digest binds a
    /// resumed routing grant but is not part of the routing request. The verdict
    /// belongs to the later spend gate, which knows which lease was actually picked.
    #[allow(clippy::too_many_arguments)]
    pub async fn admit_claude_main(
        &self,
        session: &str,
        run_id: &str,
        messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        continues: bool,
        abort: impl Future<Output = ()> + Send,
    ) -> Admission {
        self.admit_claude_request(
            session,
            run_id,
            messages_digest,
            provider,
            model,
            hold_wait_max_s,
            continues,
            abort,
            None,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn admit_claude_request(
        &self,
        session: &str,
        run_id: &str,
        messages_digest: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        continues: bool,
        abort: impl Future<Output = ()> + Send,
        request_id: Option<&str>,
    ) -> Admission {
        self.admit_selection(
            session,
            provider,
            model,
            hold_wait_max_s,
            None,
            None,
            None,
            ReportQuestion {
                id: request_id,
                continuation: continues.then(Continuation::default),
            },
            true,
            false,
            SpendAsk::Claude {
                run_id,
                messages_digest,
            },
            crate::routing::TIMEOUT,
            Some(abort),
            |_| true,
        )
        .await
        .admission
    }

    /// [`Self::admit_account`] with the times and code of routing's refusal kept beside
    /// the admission, for a caller that passes them on. `withholds` decides from routing's
    /// answer whether the caller sends nothing on it. `reply_wait` bounds how long routing
    /// is waited for on one ask.
    ///
    /// `waits_for_selection` is an auth plugin's word that it waits and asks again when
    /// told routing didn't answer. Such a plugin, on a run that holds no account yet, is
    /// told so ([`crate::routing::Selection::unanswered`]) rather than given no answer,
    /// which a plugin reads as leave to send on a login of its own; the run shows the
    /// wait meanwhile. A run that already holds an account keeps using it, as the plugin
    /// does when given no answer.
    #[allow(clippy::too_many_arguments)]
    async fn admit_selection<'a>(
        &self,
        session: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        warm_credential: Option<&Value>,
        candidates: Option<&Value>,
        request_id: Option<&str>,
        report: impl Into<ReportQuestion<'a>>,
        waits_for_capacity: bool,
        waits_for_selection: bool,
        spend_ask: SpendAsk<'_>,
        reply_wait: std::time::Duration,
        abort: Option<impl Future<Output = ()> + Send>,
        withholds: impl FnOnce(&crate::routing::Selection) -> bool,
    ) -> crate::routing::Selection {
        use crate::routing::Selection;
        if self.mode == super::RunnerMode::Personal {
            return Selection::of(Admission::NoRouter);
        }
        let ReportQuestion {
            id: report_request_id,
            continuation,
        } = report.into();
        let deadline = tokio::time::Instant::now() + reply_wait;
        // The module couldn't read its own records of the session's runs: no reason for
        // the host to choose an account itself, so a plugin that waits is told to.
        let unreadable = || {
            if waits_for_selection {
                Selection::unanswered(crate::routing::SELECTION_RETRY_FIRST_MS, None)
            } else {
                Selection::of(Admission::Unavailable("store"))
            }
        };
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let mut abort = std::pin::pin!(abort);
        let mut abort = abort.as_mut().as_pin_mut();
        let run = match self.admitted_run(session) {
            Ok(Some(run)) if run.is_plan_paused() => {
                return stopped(super::plan_pause::PlanPause::stop_request())
            }
            Ok(Some(run)) => run,
            Ok(None) => {
                // Without a router or a run, an ordinary legacy host may select
                // locally. A session billed to a parent or one whose billing owner
                // changed must never take that path.
                if relay.is_none() && spend_ask == SpendAsk::Legacy {
                    return match self.session(session) {
                        Ok(Some(record))
                            if record.needs_parent() || record.billing_owner_changed =>
                        {
                            stopped(super::spend_check::Stop::RunEnded)
                        }
                        Ok(Some(record))
                            if gateway_owns_accounts(&record.harness)
                                && self.gateway_has_decision(session) =>
                        {
                            Selection::of(Admission::NoRun)
                        }
                        Ok(_) => Selection::of(Admission::NoRouter),
                        Err(_) => unreadable(),
                    };
                }
                let main = spend_ask == SpendAsk::Main && waits_for_selection;
                return match relay {
                    Some(relay) if main => relay.asked_without_run(session, crate::now().0),
                    _ => Selection::of(Admission::NoRun),
                };
            }
            Err(error) => {
                tracing::warn!(target: "routing", session_ref = session, %error, "account_for could not read the session's runs");
                return unreadable();
            }
        };
        // Check before claiming a saved grant or handing out a cached account. Neither
        // of those paths needs to open a route that would reveal a missing parent.
        let (head_scope, linked, strict) = match self.session(session).map(|s| s.map(Box::new)) {
            Ok(Some(record)) => {
                if record.needs_parent() || record.billing_owner_changed {
                    if let Some(cancelled) = abort.as_mut() {
                        let ready = tokio::select! {
                            biased;
                            () = cancelled => false,
                            ready = Box::pin(self.gateway_parent_ready(session, &record, &run.run_id)) => ready,
                        };
                        if !ready {
                            return stopped(super::spend_check::Stop::RunEnded);
                        }
                    } else if let Err(failure) = Box::pin(self.check_parent(session, &record)).await
                    {
                        if failure.code == cortexkit_role_llm_runner::errors::BILLING_OWNER_CHANGED
                        {
                            return stopped(super::spend_check::Stop::RunEnded);
                        }
                        return Selection::unanswered(
                            crate::routing::SELECTION_RETRY_FIRST_MS,
                            None,
                        );
                    }
                }
                (
                    record.head_scope,
                    record.needs_parent(),
                    gateway_owns_accounts(&record.harness),
                )
            }
            Ok(None) => return Selection::of(Admission::NoRun),
            Err(error) => {
                tracing::warn!(target: "routing", session_ref = session, code = %error.code, error = %error.message, "account_for could not read the session");
                return unreadable();
            }
        };
        if spend_ask != SpendAsk::Legacy {
            if run.cancel_requested
                || matches!(spend_ask, SpendAsk::Claude { run_id, .. } if run_id != run.run_id)
            {
                return stopped(super::spend_check::Stop::RunEnded);
            }
            if let Some(stop) = run.spend_stop() {
                return stopped(stop);
            }
        }
        let requested_provider = super::provider_names::fleet_provider(provider);
        let is_trial = |run: &RunRecord| {
            let (provider, _) = provider_and_tier(run, requested_provider, model);
            run.model_change.as_ref().is_some_and(|change| {
                self.takes_mid_run_model()
                    && spend_ask != SpendAsk::Side
                    && change.admission_for(provider, model).is_some()
            })
        };
        let (run, _card_question) = if let Some(relay) = relay
            .as_ref()
            .filter(|_| !run.refuses_limit && !is_trial(&run))
        {
            use crate::routing::CardQuestionDenied;
            let superseded = async {
                let mut changed = self.store.changes(session);
                while matches!(self.admitted_run(session), Ok(Some(current)) if current.run_id == run.run_id && !current.cancel_requested)
                {
                    if changed.changed().await.is_err() {
                        break;
                    }
                }
            };
            let acquire = Box::pin(relay.card_question(session, &run.run_id, deadline, superseded));
            let answer = if let Some(abort) = abort.as_mut() {
                tokio::select! {
                    biased;
                    () = abort => Err(CardQuestionDenied::Stopped),
                    answer = acquire => answer,
                }
            } else {
                acquire.await
            };
            let guard = match answer {
                Ok(guard) => guard,
                Err(CardQuestionDenied::Stopped) => {
                    return stopped(super::spend_check::Stop::RunEnded)
                }
                Err(CardQuestionDenied::Deadline) => {
                    return Selection::of(Admission::Unavailable("timeout"))
                }
            };
            // The previous request may have made a payment question while this one
            // waited. Re-read the run before asking routing for another admission.
            match self.admitted_run(session) {
                Ok(Some(current)) if current.run_id == run.run_id && !current.cancel_requested => {
                    if current.is_plan_paused() {
                        return stopped(super::plan_pause::PlanPause::stop_request());
                    }
                    if let Some(stop) = current.spend_stop().filter(|_| !run.is_spend_paused()) {
                        return stopped(stop);
                    }
                    (current, Some(guard))
                }
                Ok(_) => return stopped(super::spend_check::Stop::RunEnded),
                Err(_) => return unreadable(),
            }
        } else {
            (run, None)
        };
        let decision = run.route_decision_id.as_deref().filter(|_| strict);
        let grant = if let SpendAsk::Claude {
            run_id,
            messages_digest,
        } = spend_ask
        {
            match self.claim_claude_spend_resume(session, run_id, messages_digest) {
                Ok(grant) if run.run_id == run_id => grant,
                Ok(_) => return stopped(super::spend_check::Stop::RunEnded),
                Err(stop) => return stopped(stop),
            }
        } else if spend_ask != SpendAsk::Legacy {
            if run.cancel_requested {
                return stopped(super::spend_check::Stop::RunEnded);
            }
            let grant = match self.claim_spend_resume(
                session,
                &run,
                request_id,
                spend_ask == SpendAsk::Main,
                true,
            ) {
                Ok(grant) => grant,
                Err(stop) => return stopped(stop),
            };
            if spend_ask == SpendAsk::Main && run.spend_request_is_old(request_id) {
                return stopped(super::spend_check::Stop::RunEnded);
            }
            grant
        } else {
            None
        };
        let Some(relay) = relay else {
            if decision.is_some() {
                return Selection::of(Admission::Refused("unknown_decision".into()));
            }
            if linked {
                return Selection::unanswered(crate::routing::SELECTION_RETRY_FIRST_MS, None);
            }
            return Selection::of(Admission::NoRouter);
        };
        relay.run_known(session);
        if provider.is_empty() || model.is_empty() {
            return Selection::of(Admission::Refused("invalid_request".into()));
        }
        // A harness-local provider name ([`super::provider_names`]) means its fleet
        // provider to routing.
        // An auth plugin names the provider as its host registers it, which need not be
        // the name routing knows the model's route by: antigravity-auth registers
        // Google's models under a provider of its own name, and routing, asked about
        // that name, finds no credential and refuses. The run was started on the
        // route's own provider and model, so when the plugin asks about the run's model
        // the run's provider is the one sent. A question about any other model is the
        // plugin's own business and keeps the plugin's name.
        // An auth stream can ask for the run's model without identifying its request as
        // a main step for budget checks. Recognize its account question either way.
        let (provider, requested_tier) = provider_and_tier(&run, requested_provider, model);
        if run.reminded.is_some() {
            match self.store.snapshot(session, |tx| run.reminder_open(tx)) {
                Ok(true) => {
                    let allowed = decision.is_none_or(|decision| {
                        relay
                            .decision_choice(
                                session,
                                &run.run_id,
                                provider,
                                model,
                                decision,
                                self.now(),
                            )
                            .is_some()
                    });
                    let selection = (continuation.is_none() && allowed)
                        .then(|| {
                            relay.answer_check_choice(
                                session,
                                &run.run_id,
                                provider,
                                model,
                                candidates,
                            )
                        })
                        .flatten()
                        .unwrap_or_else(|| {
                            Selection::of(Admission::Unavailable("answer_check_account"))
                        });
                    // A plugin asks about the spending limits only here. The gateways ask when
                    // they send the request.
                    let credential = selection.admission.credential_id();
                    if spend_ask == SpendAsk::Main && credential.is_some() {
                        let revision = run.spend_revision();
                        let checked = self
                            .check_spend(
                                session,
                                &run.run_id,
                                revision,
                                credential,
                                request_id,
                                candidates,
                                deadline,
                                &relay,
                            )
                            .await;
                        if let Err(stop) = checked {
                            return stopped(stop);
                        }
                    }
                    return selection;
                }
                Ok(false) => {}
                Err(_) => return unreadable(),
            }
        }
        let warm_credential = warm_credential
            .filter(|_| run.model.as_ref().is_some_and(|route| route.model == model));
        let reuse_enabled = relay.account_reuse_enabled();
        // With general reuse disabled, keep the exception for a run started with an
        // explicit routing decision and no candidate view.
        let decision_choice = if continuation.is_none()
            && !reuse_enabled
            && candidates.is_none()
            && run.route_decision_id.is_some()
        {
            relay.recorded_choice(session, &run.run_id, provider, model)
        } else {
            None
        };
        let (relay, run, decision_choice, grant) = (&relay, &run, &decision_choice, &grant);
        let trial = run.model_change.as_ref().filter(|change| {
            self.takes_mid_run_model()
                && !matches!(spend_ask, SpendAsk::Side)
                && change.admission_for(provider, model).is_some()
        });
        let fence = SelectionFence {
            can_wait: spend_ask != SpendAsk::Legacy,
            revision: run.spend_revision(),
            side: matches!(spend_ask, SpendAsk::Side | SpendAsk::GatewaySide),
            held: run.budget_hold.is_some(),
            preserve_hold: false,
            model_offer: false,
            model_trial: trial.is_some(),
        };
        let protected_side = fence.side && fence.held;
        let generation;
        let mut continuation = continuation;
        if continuation.is_none()
            && spend_ask == SpendAsk::Main
            && relay.stopped_on_empty_key(session, &run.run_id)
        {
            generation = run
                .restart
                .as_ref()
                .and_then(|r| r.plan())
                .filter(|p| p.going_on)
                .map(|p| p.recheck_number().to_string())
                .unwrap_or_default();
            continuation = Some(Continuation {
                after: None,
                exhausted: None,
                billing_request: Some(&generation),
            });
        }
        let billing = continuation.is_some_and(|c| c.billing_request.is_some());
        if billing && (trial.is_some() || grant.is_some() || spend_ask != SpendAsk::Main) {
            return Selection::of(Admission::Unavailable("stale_continuation"));
        }
        if !billing && !fence.side && relay.stopped_on_empty_key(session, &run.run_id) {
            return Selection::of(Admission::Unavailable("billing_exhausted"));
        }
        let ask = |deadline| async move {
            let key = match spend_ask {
                SpendAsk::Main => request_id,
                SpendAsk::Claude {
                    messages_digest, ..
                } => Some(messages_digest),
                _ => None,
            };
            if matches!(spend_ask, SpendAsk::Main | SpendAsk::Claude { .. })
                && continuation.is_none()
                && trial.is_none()
            {
                if let Some(checks) = run.spend_checks.as_ref() {
                    let search = checks.other_key.as_deref().filter(|step| {
                        step.ordinal() == checks.ordinal && step.holds_route(provider, model, key)
                    });
                    let unheld = search.and_then(|step| step.unheld_switch(run));
                    if search.is_some() && (unheld.is_some() || run.budget_hold.is_some()) {
                        let held = run.budget_hold.as_ref().and_then(|hold| {
                            Some((hold.admission_id.as_str(), checks.credential_id.as_deref()?))
                        });
                        let selected = held.or(unheld).and_then(|(admission, credential)| {
                            relay.allowed_choice(
                                session,
                                &run.run_id,
                                admission,
                                credential,
                                candidates,
                            )
                        });
                        return selected.unwrap_or_else(|| {
                            Selection::of(Admission::Unavailable(
                                "stored spend placement unavailable",
                            ))
                        });
                    }
                }
            }
            if let Some(change) = trial {
                if let Some(answer) = self
                    .account_for_model_request(session, run, change, relay, candidates, deadline)
                    .await
                {
                    return answer;
                }
            }
            if let Some(super::spend_resume::Grant::Routing {
                choice,
                admission_id,
            }) = grant
            {
                if decision.is_none_or(|decision| {
                    relay
                        .decision_choice(
                            session,
                            &run.run_id,
                            provider,
                            model,
                            decision,
                            self.now(),
                        )
                        .is_some_and(|(proved, id)| {
                            id == *admission_id && proved.same_login(choice)
                        })
                }) {
                    let mut selection = Selection::of(Admission::Chosen(choice.clone()));
                    selection.admission_id = Some(admission_id.clone());
                    return selection;
                }
            }
            if let (
                Some(super::spend_resume::Grant::Verdict { question, .. }),
                Some(hold),
                None,
                true,
            ) = (
                grant,
                &run.budget_hold,
                continuation,
                reuse_enabled && decision.is_none(),
            ) {
                if let Some(selection) = question.credential_id().and_then(|credential| {
                    relay.allowed_choice(
                        session,
                        &run.run_id,
                        &hold.admission_id,
                        credential,
                        candidates,
                    )
                }) {
                    return selection;
                }
            }
            let verified = decision
                .filter(|_| continuation.is_none())
                .and_then(|decision| {
                    relay.decision_choice(
                        session,
                        &run.run_id,
                        provider,
                        model,
                        decision,
                        self.now(),
                    )
                });
            if let Some((choice, id)) = verified
                .as_ref()
                .or_else(|| decision_choice.as_ref().filter(|_| decision.is_none()))
            {
                let mut selection = Selection::of(Admission::Chosen(choice.clone()));
                selection.admission_id = Some(id.clone());
                return selection;
            }
            if reuse_enabled && continuation.is_none() && decision.is_none() {
                if let Some(selection) =
                    relay.reuse_choice(session, &run.run_id, requested_provider, model, candidates)
                {
                    return selection;
                }
            }
            let mut fence = fence;
            match self
                .budget_before_routing(relay, session, run, deadline)
                .await
            {
                Ok(preserve) => fence.preserve_hold = preserve,
                Err(stop) => return stopped(stop),
            }
            let continuation =
                if let Some(continuation) = continuation.filter(|_| decision.is_none()) {
                    relay
                        .continue_account(
                            session,
                            &run.run_id,
                            provider,
                            model,
                            candidates,
                            head_scope,
                            run.scope.as_ref(),
                            Some(fence),
                            continuation,
                            run.refuses_limit || trial.is_some(),
                            deadline,
                            || self.now(),
                        )
                        .await
                } else {
                    None
                };
            let mut selection = match (continuation, request_id) {
                (Some(selection), _) => selection,
                (None, _) if billing && decision.is_none() => {
                    return Selection::of(Admission::Unavailable("billing_exhausted"))
                }
                (None, Some(request_id)) => {
                    self.select_derived(
                        relay,
                        session,
                        run,
                        provider,
                        model,
                        hold_wait_max_s,
                        warm_credential,
                        candidates,
                        request_id,
                        head_scope,
                        fence,
                        requested_tier,
                        deadline,
                    )
                    .await
                }
                (None, None) => {
                    let (hint, extras) = self
                        .question_extras(
                            relay,
                            session,
                            run,
                            (provider, model),
                            warm_credential,
                            head_scope,
                            fence,
                            requested_tier,
                            deadline,
                        )
                        .await;
                    relay
                        .select_with_fence_until(
                            session,
                            &run.run_id,
                            provider,
                            model,
                            hold_wait_max_s,
                            hint.as_deref(),
                            candidates,
                            run.route_decision_id.as_deref(),
                            None,
                            head_scope,
                            run.scope.as_ref(),
                            Some(fence),
                            requested_tier,
                            run.refuses_limit || trial.is_some(),
                            extras,
                            deadline,
                            || self.now(),
                        )
                        .await
                }
            };
            if decision.is_some() {
                match selection.admission {
                    Admission::NoRouter => {
                        selection = Selection::of(Admission::Unavailable("routing_away"))
                    }
                    Admission::Unavailable("decision_mismatch") => {
                        selection = Selection::of(Admission::Refused("unknown_decision".into()));
                        selection.refused = Some("unknown_decision".into());
                    }
                    _ => {}
                }
            }
            if spend_ask == SpendAsk::Legacy
                && !run
                    .restart
                    .as_ref()
                    .and_then(|restart| restart.unchecked_spend())
                    .is_some_and(|wait| wait.unsettled.is_some())
            {
                relay.remember_selection(
                    session,
                    &run.run_id,
                    requested_provider,
                    model,
                    &selection,
                );
            }
            selection
        };
        let holds_account = || {
            decision.is_none()
                && relay
                    .recorded_choice(session, &run.run_id, provider, model)
                    .is_some()
        };
        let mut selection = if let Some(abort) = abort.filter(|_| trial.is_none()) {
            relay.wait_for_capacity(
                session,
                &run.run_id,
                || ask(tokio::time::Instant::now() + crate::routing::TIMEOUT),
                abort,
                || matches!(self.admitted_run(session), Ok(Some(current)) if current.run_id == run.run_id && !current.cancel_requested && !current.is_plan_paused()),
                holds_account,
                || self.now(),
            ).await
        } else {
            let selection = ask(deadline).await;
            if trial.is_none()
                && waits_for_selection
                && selection.unanswered_by_routing()
                && !holds_account()
            {
                let wait = relay.next_selection_wait(
                    session,
                    &run.run_id,
                    self.now(),
                    selection.not_ready_delay_ms,
                );
                Selection::unanswered(wait.delay_ms, Some(wait))
            } else {
                selection
            }
        };
        if linked && matches!(selection.admission, Admission::NoRouter) {
            return Selection::unanswered(crate::routing::SELECTION_RETRY_FIRST_MS, None);
        }
        if trial.is_some() && !matches!(selection.admission, Admission::Chosen(_)) {
            if let Some(chosen) = super::model_change_costs::run_selection(run) {
                let causes = super::model_change::selection_causes(&selection, &chosen);
                if let Some(stop) = self.reject_model_before_request(session, run, causes).await {
                    return stopped(stop);
                }
            }
        }
        if selection.refused.as_deref() == Some(cortexkit_role_budget::SPEND_LIMIT_REACHED) {
            return self
                .apply_routing_spend_denial(relay, session, run, spend_ask, request_id, selection)
                .await;
        }
        if let Some(question) = selection.spend_unchecked.take() {
            if matches!(
                spend_ask,
                SpendAsk::Side | SpendAsk::GatewaySide | SpendAsk::GatewayRun
            ) && question.unsettled.is_some()
            {
                return self
                    .repeat_side_routing(
                        relay,
                        session,
                        run,
                        provider,
                        model,
                        fence,
                        requested_tier,
                        question,
                    )
                    .await;
            }
            return self.apply_routing_spend_wait(
                session, run, spend_ask, request_id, question, selection,
            );
        }
        if spend_ask != SpendAsk::Legacy {
            let revision = selection
                .spend_revision
                .unwrap_or_else(|| run.spend_revision());
            let credential = selection.admission.credential_id();
            let valid = if spend_ask == SpendAsk::Main && credential.is_some() {
                self.check_spend(
                    session,
                    &run.run_id,
                    revision,
                    credential,
                    request_id,
                    candidates,
                    deadline,
                    relay,
                )
                .await
            } else {
                self.store
                    .snapshot(session, |tx| {
                        Ok(self.spend_current(tx, &run.run_id, revision)?.map(|_| None))
                    })
                    .unwrap_or(Err(super::spend_check::Stop::RunEnded))
            };
            if let Err(stop) = valid {
                // A terminal write can release the run before the relay records the
                // new grant. Retire that unused admission here: no later terminal
                // write is guaranteed, and the host won't be given the choice.
                if matches!(stop, super::spend_check::Stop::RunEnded) {
                    if let Some(ask) = selection.admission_id.as_deref() {
                        if self
                            .store
                            .snapshot(session, |tx| tx.run_state::<RunRecord>(&run.run_id))
                            .is_ok_and(|record| record.is_none_or(|run| run.terminal()))
                        {
                            relay.unused(session, ask);
                        }
                    }
                }
                return stopped(stop);
            }
            if let Ok(Some(changed)) = valid {
                selection.admission = Admission::Chosen(changed.choice);
                selection.admission_id = Some(changed.admission_id);
            }
            if !protected_side && !selection.side_admission {
                relay.remember_selection(
                    session,
                    &run.run_id,
                    requested_provider,
                    model,
                    &selection,
                );
            }
        }
        if !requested_tier.is_standard() && matches!(selection.admission, Admission::Chosen(_)) {
            match self.freeze_applied_tier(session, run, selection.tier_chosen) {
                Ok(tier) => selection.tier_chosen = tier,
                Err(reason) => {
                    if let Some(ask) = selection.admission_id.as_deref() {
                        relay.unused(session, ask);
                    }
                    selection = Selection::of(Admission::Refused(reason.into()));
                    selection.refused = Some(reason.into());
                }
            }
        }
        if protected_side || selection.side_admission {
            relay.record_question(session, &run.run_id, report_request_id, &selection);
            return selection;
        }
        // Noted before the run is read again below: a run that ended meanwhile is
        // released there, which drops the note with it.
        let withheld = withholds(&selection);
        if let Some(until) = selection.billing_hold_until {
            relay.keep_limit(
                session,
                &run.run_id,
                crate::routing::AccountEvent::Limit {
                    limit_window: None,
                    resets_at_ms: Some(until),
                    status: None,
                    pool_reset: selection.pool_reset.clone(),
                },
            );
        } else {
            relay.note_selection(
                session,
                &run.run_id,
                &selection,
                withheld,
                waits_for_capacity,
            );
        }
        // A run may end while the provider answers. Never leave that late admission
        // pinned, or offer it to a host whose run has ended.
        match self
            .store
            .snapshot(session, |tx| tx.run_state::<RunRecord>(&run.run_id))
        {
            Ok(Some(current)) if current.is_plan_paused() => {
                relay.run_finished(session, &run.run_id);
                stopped(super::plan_pause::PlanPause::stop_request())
            }
            Ok(Some(current)) if !current.terminal() => {
                relay.record_question(session, &run.run_id, report_request_id, &selection);
                selection
            }
            // A request routing held for capacity stays refused when its run ends: `NoRun`
            // would let the gateway send it on an account of its own choosing.
            Ok(_)
                if selection.admission
                    == Admission::Unavailable(crate::routing::CAPACITY_WAIT_ENDED) =>
            {
                relay.run_finished(session, &run.run_id);
                selection
            }
            Ok(_) => {
                relay.run_finished(session, &run.run_id);
                if spend_ask == SpendAsk::Legacy {
                    Selection::of(Admission::NoRun)
                } else {
                    stopped(super::spend_check::Stop::RunEnded)
                }
            }
            Err(error) => {
                relay.run_finished(session, &run.run_id);
                tracing::warn!(target: "routing", session_ref = session, %error, "account_for could not read the run it asked for");
                if spend_ask == SpendAsk::Legacy {
                    unreadable()
                } else {
                    stopped(super::spend_check::Stop::RunEnded)
                }
            }
        }
    }

    async fn apply_routing_spend_denial(
        &self,
        relay: &crate::routing::Relay,
        session: &str,
        run: &RunRecord,
        spend_ask: SpendAsk<'_>,
        request_id: Option<&str>,
        mut selection: crate::routing::Selection,
    ) -> crate::routing::Selection {
        use super::spend_check::{RoutingPause, SpendPause, Stop};

        if spend_ask == SpendAsk::Legacy {
            return selection;
        }
        let Some(denial) = selection.spend_denial.take() else {
            return crate::routing::Selection::of(Admission::Unavailable("malformed"));
        };
        let revision = run.spend_revision();
        let outcome = if matches!(spend_ask, SpendAsk::Main | SpendAsk::Claude { .. }) {
            let owner = if denial.spend_limit.card_id.is_some() {
                match run.budget_hold.as_ref().and_then(|hold| hold.owner.clone()) {
                    Some(owner) => Some(owner),
                    None => {
                        relay
                            .discover_budget_owner(
                                tokio::time::Instant::now() + crate::routing::VERDICT_WAIT,
                            )
                            .await
                    }
                }
            } else {
                None
            };
            self.store.write(session, |tx| {
                let mut current = match self.spend_current(tx, &run.run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => return Ok(stop),
                };
                let pause = SpendPause::Routing(RoutingPause {
                    plugin_request_id: request_id.map(str::to_owned),
                    denial,
                    owner,
                });
                self.record_spend_denial_in(tx, &mut current, pause)
            })
        } else {
            self.store.snapshot(session, |tx| {
                Ok(match self.spend_current(tx, &run.run_id, revision)? {
                    Ok(_) => Stop::Paused(denial.refusal()),
                    Err(stop) => stop,
                })
            })
        };
        let stop = outcome.unwrap_or_else(|error| {
            tracing::warn!(target: "routing", session_ref = session, %error, "could not read or record the run's spend denial");
            Stop::RunEnded
        });
        stopped(stop)
    }

    fn apply_routing_spend_wait(
        &self,
        session: &str,
        run: &RunRecord,
        spend_ask: SpendAsk<'_>,
        request_id: Option<&str>,
        wait: super::spend_wait::RoutingWait,
        selection: crate::routing::Selection,
    ) -> crate::routing::Selection {
        use super::spend_check::{SpendPause, Stop};
        use super::spend_wait::{UncheckedAsk, UncheckedPause};
        if spend_ask == SpendAsk::Legacy {
            return selection;
        }
        let pause = SpendPause::Unchecked(UncheckedPause {
            ask: UncheckedAsk::Routing {
                question: wait.question,
            },
            plugin_request_id: request_id.map(str::to_owned),
            deadline_ms: None,
            unsettled: wait.unsettled,
        });
        let revision = run.spend_revision();
        let outcome = if matches!(spend_ask, SpendAsk::Main | SpendAsk::Claude { .. }) {
            self.store.write(session, |tx| {
                let mut current = match self.spend_current(tx, &run.run_id, revision)? {
                    Ok(run) => run,
                    Err(stop) => return Ok(stop),
                };
                self.record_spend_denial_in(tx, &mut current, pause)
            })
        } else {
            self.store.snapshot(session, |tx| {
                Ok(match self.spend_current(tx, &run.run_id, revision)? {
                    Ok(_) => Stop::Paused(pause.as_ref().refusal()),
                    Err(stop) => stop,
                })
            })
        };
        stopped(outcome.unwrap_or_else(|error| {
            tracing::warn!(target: "routing", session_ref = session, %error, "could not record the run's unchecked spending limits");
            Stop::RunEnded
        }))
    }

    #[allow(clippy::too_many_arguments)]
    async fn repeat_side_routing(
        &self,
        relay: &Arc<crate::routing::Relay>,
        session: &str,
        run: &RunRecord,
        provider: &str,
        model: &str,
        fence: SelectionFence,
        requested_tier: cortexkit_role_llm_runner::service_tier::ServiceTier,
        wait: super::spend_wait::RoutingWait,
    ) -> crate::routing::Selection {
        use super::spend_wait;
        let refuse = || {
            let mut answer =
                crate::routing::Selection::of(Admission::Refused(spend_wait::UNSETTLED.into()));
            answer.refused = Some(spend_wait::UNSETTLED.into());
            answer
        };
        let Some(unsettled) = wait.unsettled else {
            return refuse();
        };
        let Some(question) = unsettled.repeat(wait.question) else {
            return refuse();
        };
        let until = spend_wait::unsettled_until(tokio::time::Instant::now() + spend_wait::BOUND);
        let mut retry = unsettled.retry_ms();
        while let Some(at) = spend_wait::after_unsettled(until, retry).await {
            let mut fence = fence;
            match self.budget_before_routing(relay, session, run, at).await {
                Ok(preserve) => fence.preserve_hold = preserve,
                Err(stop) => return stopped(stop),
            }
            let mut answer = Box::pin(relay.select_recorded_until(
                session,
                &run.run_id,
                provider,
                model,
                None,
                None,
                None,
                None,
                None,
                false,
                run.scope.as_ref(),
                Some(fence),
                requested_tier,
                run.refuses_limit || fence.model_trial,
                None,
                Some(&question),
                true,
                at,
                || self.now(),
            ))
            .await;
            if tokio::time::Instant::now() >= until {
                if let Some(id) = &answer.admission_id {
                    relay.unused(session, id);
                }
                break;
            }
            if let Some(repeated) = answer.spend_unchecked.take() {
                if repeated.invalid() {
                    break;
                }
                if let Some(wait) = repeated.unsettled {
                    retry = wait.retry_ms();
                }
            } else if !answer.unanswered_by_routing()
                && !matches!(answer.admission, Admission::NoRouter)
            {
                return answer;
            }
        }
        refuse()
    }

    /// What an account question of `run` names beside the model, as far as the router takes it:
    /// the account whose cache is warm, and the members of [`crate::routing::Extras`]. `None` for
    /// those when nobody could say whether the router leaves out an approval card.
    #[allow(clippy::too_many_arguments)]
    async fn question_extras(
        &self,
        relay: &Arc<crate::routing::Relay>,
        session: &str,
        run: &RunRecord,
        (provider, model): (&str, &str),
        warm_credential: Option<&Value>,
        head_scope: bool,
        fence: SelectionFence,
        requested_tier: super::service_tier::ServiceTier,
        deadline: tokio::time::Instant,
    ) -> (Option<String>, Option<crate::routing::Extras>) {
        let warm = crate::routing::warm_credential(session, warm_credential);
        // A side question is no step of the run.
        let first_step = if fence.side {
            None
        } else {
            let of = (run.run_id.as_str(), run.send_id.as_str());
            let size = Box::pin(self.request_size(session, of, provider, model));
            // A router that isn't told the size prices the step by itself.
            tokio::time::timeout_at(deadline, size).await.ok().flatten()
        };
        // Each may wait for the router to say what it takes, so they wait together.
        tokio::join!(
            relay.warm_hint_until(warm, deadline),
            relay.extras_until(
                head_scope,
                requested_tier,
                run.refuses_limit || fence.model_trial,
                first_step,
                deadline,
            ),
        )
    }

    /// Routing's answer for plugin request `request_id`, asked under the admission id
    /// derived from it ([`crate::routing::admission_id`]): first under the request's attempt
    /// kept so far, then, when routing answers that admission expired unstarted, once more
    /// under the next attempt, which is kept first, so a retry after a stop asks under it.
    #[allow(clippy::too_many_arguments)]
    async fn select_derived(
        &self,
        relay: &Arc<crate::routing::Relay>,
        session: &str,
        run: &RunRecord,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
        warm_credential: Option<&Value>,
        candidates: Option<&Value>,
        request_id: &str,
        head_scope: bool,
        fence: SelectionFence,
        requested_tier: super::service_tier::ServiceTier,
        deadline: tokio::time::Instant,
    ) -> crate::routing::Selection {
        // A restarted module has unknown capabilities again. Replaying an admission
        // must nevertheless repeat its original hint, including an explicit absence.
        // If the store cannot read that decision, answer Unavailable rather than ask
        // without a hint: different hints under one admission id are different questions.
        let (epoch, plan) = self.answer_scope(session);
        let kept = self.store.read(session, |tx| {
            tx.request_answer(
                ADMISSION_ATTEMPT,
                request_id,
                epoch.as_deref(),
                plan.as_deref(),
            )
        });
        let (hint, extras) = match kept {
            Ok(Some(_)) => (None, None),
            Ok(None) => {
                let (hint, extras) = self
                    .question_extras(
                        relay,
                        session,
                        run,
                        (provider, model),
                        warm_credential,
                        head_scope,
                        fence,
                        requested_tier,
                        deadline,
                    )
                    .await;
                let Some(extras) = extras else {
                    // This attempt has not been sent. Do not save a question for replay
                    // until we know whether the router can suppress approval cards.
                    return crate::routing::Selection::of(Admission::Unavailable("routing_away"));
                };
                (hint, Some(extras))
            }
            Err(_) => return crate::routing::Selection::of(Admission::Unavailable("store")),
        };
        let question = self.store.write(session, |tx| {
            if let Some(kept) = tx.request_answer(
                ADMISSION_ATTEMPT,
                request_id,
                epoch.as_deref(),
                plan.as_deref(),
            )? {
                return Ok((
                    kept["attempt"].as_u64().unwrap_or(0) as u32,
                    kept["warm_credential"].as_str().map(str::to_owned),
                    // None in a record of a build that didn't keep them.
                    serde_json::from_value(kept["extras"].clone()).ok(),
                ));
            }
            tx.keep_request_answer(
                ADMISSION_ATTEMPT,
                request_id,
                &json!({"attempt": 0, "warm_credential": hint, "extras": extras}),
                epoch.as_deref(),
                plan.as_deref(),
                crate::now().0,
            )?;
            Ok((0, hint, extras))
        });
        let Ok((mut attempt, hint, extras)) = question else {
            return crate::routing::Selection::of(Admission::Unavailable("store"));
        };
        let mut asked = 0;
        loop {
            let selection = relay
                .select_with_fence_until(
                    session,
                    &run.run_id,
                    provider,
                    model,
                    hold_wait_max_s,
                    hint.as_deref(),
                    candidates,
                    run.route_decision_id.as_deref(),
                    Some(crate::routing::admission_id(session, request_id, attempt)),
                    head_scope,
                    run.scope.as_ref(),
                    Some(fence),
                    requested_tier,
                    run.refuses_limit || fence.model_trial,
                    extras,
                    deadline,
                    || self.now(),
                )
                .await;
            asked += 1;
            // The last ask's answer stands even when it too expired: it reads as
            // `Unavailable("expired")`, which gives the plugin no account to act on.
            if !selection.expired || asked == ADMISSION_ASKS {
                return selection;
            }
            attempt += 1;
            let kept = json!({"attempt": attempt, "warm_credential": hint, "extras": extras});
            if !self.keep_admission_attempt(session, request_id, &kept) {
                return crate::routing::Selection::of(Admission::Unavailable("store"));
            }
        }
    }

    fn keep_admission_attempt(&self, session: &str, request_id: &str, question: &Value) -> bool {
        let (epoch, plan) = self.answer_scope(session);
        if let Err(error) = self.store.write(session, |tx| {
            tx.keep_request_answer(
                ADMISSION_ATTEMPT,
                request_id,
                question,
                epoch.as_deref(),
                plan.as_deref(),
                crate::now().0,
            )
        }) {
            tracing::warn!(target: "routing", session_ref = session, %error,
                "an account request's admission attempt could not be kept");
            return false;
        }
        true
    }

    /// The store's restore epoch and the session's plan identity, which a kept answer
    /// is read and kept under.
    fn answer_scope(&self, session: &str) -> (Option<String>, Option<String>) {
        let plan = self
            .session(session)
            .ok()
            .flatten()
            .and_then(|session| session.plan_identity);
        (self.store.epoch(), plan)
    }

    /// The run a model request of `session` belongs to, as checked by account admission
    /// and the Claude Code gateway: the active run, or the one pending run whose prompt
    /// the host has already taken. A host may report a prompt delivered only once a model request
    /// has carried it (Claude Code does), so that run's first request reaches routing
    /// while the run is still pending, and the request is that run's own. A pending run
    /// whose prompt the host hasn't taken can't have sent anything yet, and when two runs
    /// qualify the request's run is unknown: neither case names a run to admit for.
    pub fn admitted_run(&self, session: &str) -> Result<Option<RunRecord>, crate::Error> {
        self.store.snapshot(session, |tx| self.admitted_run_in(tx))
    }

    /// Keep the model a host bound to this run when the run didn't already name one.
    pub fn record_bound_model(
        &self,
        session: &str,
        run_id: &str,
        model: &thalamus_harness::ledger::RunModel,
    ) -> Result<(), crate::Error> {
        self.store.write(session, |tx| {
            if let Some(mut run) = tx
                .run_state::<RunRecord>(run_id)?
                .filter(|run| !run.terminal() && run.model.is_none())
            {
                // Routing reads the run's model by its fleet provider.
                let mut model = model.clone();
                super::provider_names::normalize_provider(&mut model.provider);
                run.model = Some(model);
                tx.put_run_state(run_id, &run)?;
            }
            Ok(())
        })
    }

    pub(super) fn admitted_run_in(
        &self,
        tx: &store::Tx<'_>,
    ) -> rusqlite::Result<Option<RunRecord>> {
        let mut runs = tx.live_runs::<RunRecord>()?;
        if let Some(active) = runs.iter().rposition(|r| r.state == "active") {
            return Ok(Some(runs.swap_remove(active)));
        }
        let mut taken = None;
        for run in runs {
            let Some(send) = tx.send::<SendRecord>(&run.send_id)? else {
                continue;
            };
            // Handed over, or already landed in a request the runner hasn't taken in yet:
            // either way the host holds the prompt and its run is about to start.
            let held = tx
                .delivery_receipt(&send.delivery_id)?
                .is_some_and(|receipt| {
                    matches!(
                        receipt.state,
                        ReceiptState::HandedToHost | ReceiptState::Landed { .. }
                    )
                });
            if held {
                if taken.is_some() {
                    return Ok(None);
                }
                taken = Some(run);
            }
        }
        Ok(taken)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{tests::Fake, Relay};

    fn gateway_fixture(harness: &'static str) -> (super::super::stand_in::Fixture, Binding) {
        let fixture = super::super::stand_in::fixture_for(harness);
        let mut binding = super::super::stand_in::owner();
        binding.identity = BindIdentity::new(harness, "s1");
        (fixture, binding)
    }

    #[tokio::test]
    async fn routing_decision_without_routing_ends_before_handover() {
        let (f, binding) = gateway_fixture(host::CLAUDE_CODE);
        let reply = f.call(&binding, "session.send", json!({"prompt":"must not leave the runner", "send_id":"s", "route_decision_id":"restricted", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        let run = reply["run_id"]
            .as_str()
            .expect("send names the terminal turn");
        let result = f
            .call(&binding, "run.result", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "error");
        assert_eq!(result["error"]["provider_code"], "routing_decision_refused");
        assert_eq!(result["error"]["reason"], "unknown_decision");
    }

    #[tokio::test]
    async fn routing_decision_gateway_does_not_choose_locally_without_a_relay() {
        for (harness, decision, expected) in [
            (
                host::CLAUDE_CODE,
                Some("restricted"),
                Admission::Refused("unknown_decision".into()),
            ),
            (
                host::ANTIGRAVITY,
                Some("restricted"),
                Admission::Refused("unknown_decision".into()),
            ),
            (host::CLAUDE_CODE, None, Admission::NoRouter),
            (host::OPENCODE2, Some("restricted"), Admission::NoRouter),
        ] {
            // Routing goes away after the initial decision admission.
            let (f, binding) = gateway_fixture(harness);
            let session = binding.session_ref().unwrap();
            f.runner.set_routing(Relay::new(Fake::new()));
            let mut input = json!({"prompt":"hello", "send_id":"s", "model":{"provider":"anthropic","model":"opus"}});
            if let Some(decision) = decision {
                input["route_decision_id"] = json!(decision);
            }
            f.call(&binding, "session.send", input).await.unwrap();
            f.observe(&session).await;
            *f.runner.store.routing.write().unwrap() = None;
            let actual = f
                .runner
                .admit_gateway_request(
                    &session,
                    "anthropic",
                    "opus",
                    None,
                    None,
                    Some("first"),
                    harness == host::ANTIGRAVITY,
                    std::future::pending::<()>(),
                )
                .await;
            assert_eq!(actual, expected, "{harness} / {decision:?}");
        }
    }

    #[tokio::test]
    async fn routing_decision_gateway_reuses_only_its_live_exact_grant() {
        let (f, binding) = gateway_fixture(host::ANTIGRAVITY);
        let session = binding.session_ref().unwrap();
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        f.runner.set_routing(relay.clone());
        let expires = f.runner.now() + 5_000;
        *fake.answer.lock().unwrap() = Ok(
            json!({"account":{"account_id":"granted", "credential_id":"restricted-key"},
            "pin":{"lease_valid_until_ms":expires}}),
        );
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"decision", "route_decision_id":"strict", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        let run = f.runner.admitted_run(&session).unwrap().unwrap().run_id;
        assert!(f.runner.may_use_gateway_account(
            &session,
            Some(&run),
            "anthropic",
            "opus",
            "granted",
            "restricted-key"
        ));
        assert!(!f.runner.may_use_gateway_account(
            &session,
            Some("previous-run"),
            "anthropic",
            "opus",
            "granted",
            "restricted-key"
        ));
        assert!(!f.runner.may_use_gateway_account(
            &session,
            Some(&run),
            "anthropic",
            "opus",
            "previous-account",
            "previous-key"
        ));
        assert!(!f.runner.may_use_gateway_account(
            &session,
            None,
            "anthropic",
            "sonnet",
            "granted",
            "restricted-key"
        ));
        use std::sync::atomic::Ordering::Relaxed;
        fake.unreachable.store(true, Relaxed);
        let reused = f
            .runner
            .admit_gateway_request(
                &session,
                "anthropic",
                "opus",
                None,
                None,
                Some("live-lease"),
                true,
                std::future::pending::<()>(),
            )
            .await;
        assert_eq!(reused.credential_id(), Some("restricted-key"));
        assert_eq!(fake.account_requests().len(), 1);
        fake.unreachable.store(false, Relaxed);
        f.clock.store(expires, std::sync::atomic::Ordering::Relaxed);
        assert!(!f.runner.may_use_gateway_account(
            &session,
            None,
            "anthropic",
            "opus",
            "granted",
            "restricted-key"
        ));
        *fake.answer.lock().unwrap() = Err(json!({"code":"unknown_decision"}));
        let answer = f
            .runner
            .admit_gateway_request(
                &session,
                "anthropic",
                "opus",
                None,
                None,
                Some("later"),
                true,
                std::future::pending::<()>(),
            )
            .await;
        assert_eq!(answer, Admission::Refused("unknown_decision".into()));
        let asks = fake.account_requests();
        assert_eq!(asks.len(), 2, "{asks:?}");
        assert_eq!(asks[1]["decision_id"], "strict");
        assert_ne!(asks[0]["admission_id"], asks[1]["admission_id"]);
    }

    #[tokio::test]
    async fn routing_decision_gateway_continuation_does_not_replace_the_decision() {
        let (f, binding) = gateway_fixture(host::CLAUDE_CODE);
        let session = binding.session_ref().unwrap();
        let peer = Fake::new();
        *peer.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
        let relay = Relay::new(peer.clone());
        f.runner.set_routing(relay);
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"s", "route_decision_id":"original", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        let first = f.runner.route_account_reply(&session, &json!({"op":"account_for",
            "provider":"anthropic", "model":"opus", "request_id":"envelope", "account_request_id":"first"})).await;
        assert_eq!(first["choice"]["credential_id"], "c");
        *peer.answer.lock().unwrap() = Ok(
            json!({"account":{"account_id":"replacement","credential_id":"wrong"},
            "reason":{"decision_id":"replacement-decision"}}),
        );
        let reply = f.runner.route_account_reply(&session, &json!({"op":"account_for",
            "provider":"anthropic", "model":"opus", "request_id":"continued", "account_request_id":"next",
            "mode":"continue", "after":"first", "refusals":true,
            "exhausted":{"account":"a", "credential_id":"c", "limit_window":"seven_day", "observed_at_ms":100}})).await;
        assert!(reply["choice"].is_null(), "{reply}");
        let requests = peer.account_requests();
        let last = requests.last().unwrap();
        assert_eq!(last["decision_id"], "original", "{last}");
        assert!(last.get("mode").is_none(), "{last}");
        assert_ne!(
            requests[requests.len() - 2]["admission_id"],
            last["admission_id"]
        );
        let run = f.runner.admitted_run(&session).unwrap().unwrap().run_id;
        let error = f
            .runner
            .withheld_refusal_error(&session, &run)
            .expect("decision refusal");
        assert_eq!(
            serde_json::to_value(error).unwrap()["reason"],
            "unknown_decision"
        );
    }

    #[tokio::test]
    async fn routing_decision_gateway_waits_without_reusing_the_previous_runs_login() {
        let (f, binding) = gateway_fixture(host::CLAUDE_CODE);
        let session = binding.session_ref().unwrap();
        let peer = Fake::new();
        f.runner.set_routing(Relay::new(peer.clone()));
        f.call(&binding, "session.send", json!({"prompt":"ordinary", "send_id":"prior", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        let request = json!({"op":"account_for","provider":"anthropic","model":"opus",
            "refusals":true,"waits_for_selection":true,"step":"main"});
        assert_eq!(
            f.runner.route_account_reply(&session, &request).await["choice"]["credential_id"],
            "c"
        );
        f.host.answer(&f.host.only(), "done");
        // The stand-in's native history is not the Claude Code history format.
        // Close the prior run through the same terminal write its host would use.
        let mut prior = f.runner.admitted_run(&session).unwrap().unwrap();
        f.runner
            .store
            .write(&session, |tx| {
                super::super::restart::end(tx, &mut prior, f.runner.now(), "completed", None)
            })
            .unwrap();
        assert!(f.runner.admitted_run(&session).unwrap().is_none());
        *peer.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"unreadable"}}));
        f.call(&binding, "session.send", json!({"prompt":"restricted", "send_id":"after", "route_decision_id":"original", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        assert_eq!(
            f.runner
                .admitted_run(&session)
                .unwrap()
                .unwrap()
                .route_decision_id
                .as_deref(),
            Some("original")
        );
        let reply = f.runner.route_account_reply(&session, &request).await;
        assert!(reply["choice"].is_null(), "{reply}");
        assert_eq!(
            reply["refused"]["routing_code"], "account_selection_unavailable",
            "{reply}"
        );
        let asks = peer.account_requests();
        assert!(asks[0].get("decision_id").is_none());
        assert!(asks[1..].iter().all(|ask| ask["decision_id"] == "original"));
        assert!(asks.len() >= 3, "{asks:?}");
    }

    #[tokio::test]
    async fn routing_continuation_reads_bridge_ids_and_ignores_another_runs_proof() {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let fake = Fake::new();
        *fake.capabilities.lock().unwrap() = Some(["account_continue".to_owned()].into());
        *fake.answer.lock().unwrap() = Ok(json!({"account":{"account_id":"a","credential_id":"c"},
            "reason":{"decision_id":"d"}}));
        let relay = Relay::new(fake.clone());
        f.runner.set_routing(relay.clone());
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"proof", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        let foreign = relay
            .select(
                &session,
                "other-run",
                "anthropic",
                "opus",
                None,
                None,
                None,
                || f.runner.now(),
            )
            .await;
        relay.record_question(&session, "other-run", Some("other-run-question"), &foreign);
        let first = f.runner.route_account_reply(&session, &json!({"op":"account_for",
            "provider":"anthropic", "model":"opus", "request_id":"envelope-1", "account_request_id":"first"})).await;
        assert_eq!(first["choice"]["credential_id"], "c");
        let mut next = json!({"op":"account_for", "provider":"anthropic", "model":"opus",
            "request_id":"envelope-2", "account_request_id":"next", "mode":"continue", "after":"other-run-question",
            "exhausted":{"account":"a", "credential_id":"c", "limit_window":"seven_day", "observed_at_ms":100}});
        let plain = f.runner.route_account_reply(&session, &next).await;
        assert_eq!(plain["choice"]["credential_id"], "c");
        assert!(fake
            .account_requests()
            .last()
            .unwrap()
            .get("mode")
            .is_none());
        next["after"] = json!("next");
        next["request_id"] = json!("envelope-3");
        next["account_request_id"] = json!("last");
        f.runner.route_account_reply(&session, &next).await;
        let asks = fake.account_requests();
        let typed = asks.last().unwrap();
        assert_eq!(typed["mode"], "continue");
        assert_eq!(typed["admission_id"], plain["ask"]);
        let wire = fake.observations(4).await;
        let proof = wire
            .iter()
            .find(|r| r["kind"] == "account_limit_exhausted")
            .unwrap();
        assert_eq!(proof["admission_id"], plain["ask"]);
    }

    /// A step of the conversation itself, asked for before the module knows its run, is told
    /// to ask again and not to use a sign-in of the host's own choice.
    #[tokio::test]
    async fn a_main_step_whose_run_is_not_known_asks_again_for_a_minute() {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let relay = Relay::new(Fake::new());
        f.runner.set_routing(relay.clone());
        let main = json!({"op": "account_for", "provider": "anthropic", "model": "opus",
            "refusals": true, "waits_for_selection": true, "step": "main", "request_id": "first"});
        let answer = f.runner.route_account_reply(&session, &main).await;
        assert_eq!(answer["choice"], Value::Null);
        assert_eq!(
            answer["refused"]["routing_code"], "account_selection_unavailable",
            "{answer}"
        );
        assert_eq!(answer["refused"]["retry_after_secs"], 1.0, "{answer}");
        // A side request, and a plugin that can't wait, keep their own choice.
        for (member, value) in [("step", Value::Null), ("waits_for_selection", json!(false))] {
            let mut other = main.clone();
            other[member] = value;
            let answer = f.runner.route_account_reply(&session, &other).await;
            assert_eq!(answer, json!({"choice": null}), "{member}");
        }

        let code = |selection: crate::routing::Selection| {
            selection.refusal(false).unwrap()["routing_code"].clone()
        };
        relay.run_known(&session);
        let waits = json!("account_selection_unavailable");
        assert_eq!(code(relay.asked_without_run(&session, 1_000)), waits);
        assert_eq!(code(relay.asked_without_run(&session, 60_999)), waits);
        let ended = relay.asked_without_run(&session, 61_000).spend_stop;
        assert_eq!(
            ended,
            Some(super::super::spend_check::Stop::RunEnded.refusal())
        );
        assert_eq!(code(relay.asked_without_run(&session, 62_000)), waits);
    }

    /// Only no router and no active run leave the account to the host. A refusal keeps
    /// routing's code for the host, though the plugins' relay shape still reads null.
    #[tokio::test]
    async fn only_no_router_and_no_run_leave_the_account_to_the_host() {
        use std::sync::atomic::Ordering::Relaxed;
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let admit = || {
            f.runner
                .admit_account(&session, "anthropic", "opus", Some(200), None, false)
        };
        assert_eq!(admit().await, Admission::NoRouter);
        let fake = Fake::new();
        f.runner.set_routing(Relay::new(fake.clone()));
        assert_eq!(admit().await, Admission::NoRun);
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"typed", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        *fake.answer.lock().unwrap() = Err(json!({"code":"account_pool_exhausted"}));
        assert_eq!(
            admit().await,
            Admission::Refused("account_pool_exhausted".into())
        );
        let request = json!({"op":"account_for","provider":"anthropic","model":"opus"});
        assert_eq!(
            f.runner.route_account(&session, &request).await,
            Value::Null
        );
        fake.unreachable.store(true, Relaxed);
        assert_eq!(admit().await, Admission::Unavailable("unreachable"));
        fake.unreachable.store(false, Relaxed);
        f.host.answer(&f.host.only(), "done");
        f.observe(&session).await;
        assert_eq!(admit().await, Admission::NoRun);
    }

    /// A run's earlier answer is reused only for the provider and model it was given for:
    /// a request for another model asks routing again, still under the run's decision.
    #[tokio::test]
    async fn a_decision_runs_answer_is_reused_only_for_its_provider_and_model() {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let fake = Fake::new();
        f.runner.set_routing(Relay::new(fake.clone()));
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"decided", "route_decision_id":"d1", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        *fake.answer.lock().unwrap() =
            Ok(json!({"account":{"account_id":"b","credential_id":"cb"}}));
        let request = json!({"op":"account_for","provider":"anthropic","model":"sonnet"});
        assert_eq!(
            f.runner.route_account(&session, &request).await["account_id"],
            "b",
            "the run's answer for opus was reused for sonnet"
        );
        let asked: Vec<Value> = fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, method, _)| method == "route.account_for")
            .map(|(_, _, params)| params.clone())
            .collect();
        assert_eq!(asked.len(), 2, "{asked:?}");
        assert_eq!(asked[1]["decision_id"], "d1");
        assert_eq!(asked[1]["model"], "sonnet");
    }

    /// The decision a run starts under is checked with routing for the model the run
    /// runs under, not the one its session was launched with: the caller made the
    /// decision for the model in use, and a session whose plan changed its model since
    /// its launch would have it weighed against a model it no longer runs.
    #[tokio::test]
    async fn a_runs_decision_is_checked_for_the_model_the_run_runs_under() {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        // The session's first send launches it on `opus`, and that run ends.
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"first", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        f.host.answer(&f.host.only(), "done");
        f.observe(&session).await;
        let fake = Fake::new();
        f.runner.set_routing(Relay::new(fake.clone()));
        // A later run under a decision runs on another model.
        f.call(&binding, "session.send", json!({"prompt":"again", "send_id":"decided", "route_decision_id":"d1", "model":{"provider":"anthropic","model":"another-model"}})).await.unwrap();
        let asked: Vec<Value> = fake
            .calls
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, method, _)| method == "route.account_for")
            .map(|(_, _, params)| params.clone())
            .collect();
        assert_eq!(asked.len(), 1, "{asked:?}");
        assert_eq!(asked[0]["decision_id"], "d1");
        assert_eq!(asked[0]["model"], "another-model", "{asked:?}");
    }
}
