use super::*;
use crate::runner::run_params::ModelLimits;
use crate::runner::{spend_check::Question, spend_holds::unknown_hold_end};
use cortexkit_role_budget::{
    self as wire, Kind, ReleaseReply, ReleaseRequest, ReplyDecodeError, Verdict, VerdictRequest,
    WithdrawReply, WithdrawRequest, BUDGET_RELEASE_UNUSED_CAPABILITY,
    BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_UNPRICED_CAPABILITY, BUDGET_UNPRICED_EXTEND_CAPABILITY,
};
use tokio::time::Instant;

pub(super) fn spend_limit_detail(
    detail: &Value,
    module: &str,
) -> Option<(wire::SpendLimitReached, Vec<Value>)> {
    let causes = crate::runner::causes::origin_causes(detail, module);
    let mut detail = detail.clone();
    detail.as_object_mut()?.remove("causes");
    Some((serde_json::from_value(detail).ok()?, causes))
}

pub const VERDICT_WAIT: Duration = Duration::from_millis(300);
/// How long the answer to a run's question is still taken after the run stopped waiting for it.
pub(crate) const LATE_VERDICT_WAIT: Duration = Duration::from_secs(60);
/// Nobody waits for a withdrawal.
const WITHDRAW_WAIT: Duration = Duration::from_secs(2);

// Keep the readable reply inline so a successful check needs no new allocation.
#[allow(clippy::large_enum_variant)]
pub(crate) enum BudgetAnswer {
    Verdict(Verdict, String),
    GoOn,
    Wait,
    OwnerChanged,
    Unsettled { retry_pause: Duration },
}

/// A question whose meaning must survive even a change in the owner's advertised
/// capabilities. A replay must preserve the attached run id and whether the
/// owner is allowed to open an approval card.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct BoundVerdict {
    pub(crate) owner: String,
    pub(crate) body: Value,
}

impl Relay {
    pub(crate) async fn bind_key_verdict(
        &self,
        owner: &str,
        run: &str,
        question: &Question,
        no_card: bool,
        deadline: Instant,
    ) -> BoundVerdict {
        let mut body = serde_json::to_value(question).expect("a verdict question serializes");
        if no_card {
            crate::runner::spend_limit::no_card(&mut body);
        }
        if tokio::time::timeout_at(deadline, self.approves_runs(owner))
            .await
            .unwrap_or(false)
        {
            body["run_id"] = json!(run);
        }
        BoundVerdict {
            owner: owner.to_owned(),
            body,
        }
    }

    pub(crate) async fn key_verdict(
        &self,
        scope: Option<&SessionScope>,
        (session, run): (&str, &str),
        question: &Question,
        bound: &BoundVerdict,
        deadline: Instant,
    ) -> BudgetAnswer {
        let deadline = deadline.min(Instant::now() + VERDICT_WAIT);
        let number = self
            .takes_spend_check_waits()
            .then(|| self.limits_word.ask());
        let reply = tokio::time::timeout_at(deadline, async {
            let owner = self.provider.discover_budget().await?;
            if owner != bound.owner {
                return Ok(BudgetAnswer::OwnerChanged);
            }
            if question.is_unpriced() {
                let needed = if question.hold_id().is_some() {
                    BUDGET_UNPRICED_EXTEND_CAPABILITY
                } else {
                    BUDGET_UNPRICED_CAPABILITY
                };
                if !self.provider.lists_capability(&owner, needed).await? {
                    return Ok(BudgetAnswer::GoOn);
                }
            }
            let late = LateVerdict {
                session: session.to_owned(),
                run_id: run.to_owned(),
                scope: scope.cloned(),
                owner: owner.clone(),
                request_id: question.request_id().to_owned(),
                extends_hold: question.hold_id().is_some(),
                places_key_hold: question.hold_id().is_none(),
            };
            let mut answer = ask_for_run(
                self.provider.clone(),
                self.runner.get().cloned(),
                bound.body.clone(),
                late,
            )
            .await;
            let word = answer
                .as_mut()
                .ok()
                .and_then(Value::as_object_mut)
                .and_then(|object| object.remove(super::limits_word::FIELD));
            Ok::<_, CallFailure>(
                match decode_budget_reply(answer, wire::decode_verdict_reply) {
                    Ok(Verdict::Wait { retry_after_ms, .. }) => BudgetAnswer::Unsettled {
                        retry_pause: wire::spending_unsettled_retry_pause(retry_after_ms),
                    },
                    Ok(verdict) => {
                        if let Some(number) = number {
                            let word = matches!(verdict, Verdict::Allow { .. })
                                .then(|| word.as_ref().and_then(Value::as_str))
                                .flatten();
                            self.limits_word.heard(number, word);
                        }
                        BudgetAnswer::Verdict(verdict, owner)
                    }
                    Err(_) => BudgetAnswer::Wait,
                },
            )
        })
        .await;
        match reply {
            Ok(Ok(answer)) => answer,
            _ => BudgetAnswer::Wait,
        }
    }
}

/// What the budget owner says about a hold that it placed earlier.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Placement {
    Kept(PlacedHold),
    /// It has none, or keeps none for a paused run.
    NotKept,
    NoAnswer,
    OwnerChanged,
}

enum Exchange {
    Unsupported,
    OwnerChanged,
    Reply(String, Result<Value, CallFailure>),
}

#[derive(Clone, Copy)]
enum Binding<'a> {
    Verdict(Option<&'a str>),
    Placement(&'a str),
}

impl<'a> Binding<'a> {
    fn owner(self) -> Option<&'a str> {
        match self {
            Self::Verdict(owner) => owner,
            Self::Placement(owner) => Some(owner),
        }
    }
}

/// A run's question whose answer is taken even when the run no longer waits for it: it can hold
/// money back or put an approval in front of the person after the run has ended.
pub(crate) struct LateVerdict {
    pub(crate) session: String,
    pub(crate) run_id: String,
    pub(crate) scope: Option<SessionScope>,
    pub(crate) owner: String,
    pub(crate) request_id: String,
    pub(crate) extends_hold: bool,
    places_key_hold: bool,
}

/// Ask `question` in a task of its own, so that a caller that stops waiting doesn't lose the
/// answer: `late` then goes to `runner` with it.
async fn ask_for_run(
    provider: Arc<dyn Provider>,
    runner: Option<std::sync::Weak<crate::runner::Runner>>,
    question: Value,
    late: LateVerdict,
) -> Result<Value, CallFailure> {
    let (tell, told) = tokio::sync::oneshot::channel();
    tokio::spawn(async move {
        let asked = call(
            provider.as_ref(),
            late.scope.as_ref(),
            &late.owner,
            wire::VERDICT,
            question,
        );
        let mut reply = tokio::time::timeout(LATE_VERDICT_WAIT, asked)
            .await
            .unwrap_or(Err(CallFailure::Unreachable));
        if late.places_key_hold {
            if let Some((runner, hold_id)) = runner.as_ref().and_then(std::sync::Weak::upgrade).zip(
                reply
                    .as_ref()
                    .ok()
                    .filter(|body| body["decision"] == "allow")
                    .and_then(|body| body["hold_id"].as_str())
                    .filter(|id| !id.is_empty()),
            ) {
                let session = late.session.clone();
                let run = late.run_id.clone();
                let scope = late.scope.clone();
                let request = late.request_id.clone();
                let hold = PlacedHold {
                    hold_id: hold_id.to_owned(),
                    expires_at_ms: reply
                        .as_ref()
                        .ok()
                        .and_then(|body| body["hold_expires_at_ms"].as_u64())
                        .unwrap_or_else(unknown_hold_end),
                    admission_id: request.clone(),
                    owner: Some(late.owner.clone()),
                    first_step: None,
                };
                let stored = tokio::task::spawn_blocking(move || {
                    runner.record_spending_key_hold(&session, &run, scope.as_ref(), &request, hold)
                })
                .await;
                if !matches!(stored, Ok(Ok(()))) {
                    tracing::warn!(target: "budget", ?stored, "could not record the spending key's hold");
                    reply = Err(CallFailure::Unreachable);
                }
            }
        }
        let Err(Ok(answer)) = tell.send(reply) else {
            return;
        };
        let Some(runner) = runner.and_then(|runner| runner.upgrade()) else {
            return;
        };
        let settled =
            tokio::task::spawn_blocking(move || runner.settle_late_verdict(&late, &answer)).await;
        if let Ok(Err(error)) = settled {
            tracing::warn!(target: "budget", %error, "could not record a late spending answer");
        }
    });
    told.await.unwrap_or(Err(CallFailure::Unreachable))
}

fn decode_budget_reply<T: serde::de::DeserializeOwned>(
    reply: Result<Value, CallFailure>,
    decode: impl FnOnce(&[u8]) -> Result<T, ReplyDecodeError>,
) -> Result<T, ReplyDecodeError> {
    match reply {
        // The live relay has already unwrapped a successful result.
        Ok(body) => serde_json::from_value(body).map_err(ReplyDecodeError::Unreadable),
        Err(CallFailure::Refused(body)) => decode(&serde_json::to_vec(&body).expect("JSON body")),
        Err(_) => Err(ReplyDecodeError::Unreadable(serde::de::Error::custom(
            "no budget owner reply",
        ))),
    }
}

impl Relay {
    pub(crate) fn takes_spend_check_waits(&self) -> bool {
        self.spend_check_waits.load(Ordering::Relaxed)
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) fn commit_selection(
        &self,
        session: &str,
        run: &str,
        scope: Option<&SessionScope>,
        hold: Option<&PlacedHold>,
        credential: Option<&str>,
        limits: Option<ModelLimits<'_>>,
        fence: Option<SelectionFence>,
        on_owner_change: impl FnOnce(),
    ) -> Result<Option<u64>, &'static str> {
        let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(fence.map(|fence| fence.revision));
        };
        match runner.record_selection(
            session,
            run,
            scope,
            hold,
            credential,
            limits,
            fence,
            on_owner_change,
        ) {
            Ok(Some(committed)) => {
                #[cfg(any(test, feature = "test-seams"))]
                if credential.is_some()
                    && hold.is_some()
                    && self.stop_after_hold_commit.load(Ordering::SeqCst)
                {
                    return Err("store");
                }
                Ok(Some(committed))
            }
            Ok(None) => Err(CAPACITY_WAIT_ENDED),
            Err(error) => {
                tracing::warn!(target: "routing", %error, "could not record the account selection's budget hold or limits");
                Err("store")
            }
        }
    }

    /// Ask whether the exact step can proceed. A question unsupported by this
    /// owner is not an outage.
    ///
    /// `run` is the session and the run that take the step. An owner whose approvals cover a run
    /// is told the run, so that the person is asked once per run and not at each step. It is added here and never
    /// saved with the question: a build before it refuses a saved question that has it.
    pub(crate) async fn budget_verdict(
        &self,
        scope: Option<&SessionScope>,
        run: (&str, &str),
        question: &Question,
        owner: Option<&str>,
        refuses_limit: bool,
        deadline: Instant,
    ) -> BudgetAnswer {
        let deadline = deadline.min(Instant::now() + VERDICT_WAIT);
        self.check_budget(
            scope,
            Some(run),
            question,
            Binding::Verdict(owner),
            refuses_limit,
            deadline,
        )
        .await
    }

    /// [`Self::budget_verdict`] with all the time until `deadline`, also for a request that
    /// belongs to no run.
    pub(crate) async fn ask_budget_owner(
        &self,
        scope: Option<&SessionScope>,
        run: Option<(&str, &str)>,
        question: &Question,
        refuses_limit: bool,
        deadline: Instant,
    ) -> BudgetAnswer {
        self.check_budget(
            scope,
            run,
            question,
            Binding::Verdict(None),
            refuses_limit,
            deadline,
        )
        .await
    }

    async fn check_budget(
        &self,
        scope: Option<&SessionScope>,
        run: Option<(&str, &str)>,
        question: &Question,
        binding: Binding<'_>,
        refuses_limit: bool,
        deadline: Instant,
    ) -> BudgetAnswer {
        let owner = binding
            .owner()
            .or_else(|| question.hold_id().map(|_| LEGACY_BUDGET_OWNER));
        // A legacy Routing allow can arrive without a hold while the owner is away.
        // The direct unheld check must not turn it into a wait unless Routing could too.
        let enabled = self.takes_spend_check_waits()
            && (owner.is_some() || self.provider.names_spend_check_waits());
        let away = |placement_supported| async move {
            if enabled {
                let answer = self.away().await;
                if owner.is_some() {
                    BudgetAnswer::Wait
                } else {
                    answer
                }
            } else if placement_supported {
                BudgetAnswer::Wait
            } else {
                BudgetAnswer::GoOn
            }
        };
        let deadline = if enabled {
            deadline.min(Instant::now() + VERDICT_WAIT)
        } else {
            deadline
        };
        let number = enabled.then(|| self.limits_word.ask());
        if deadline <= Instant::now() {
            return away(false).await;
        }
        let mut placement_supported = false;
        let reply = tokio::time::timeout_at(deadline, async {
            let module = self.provider.discover_budget().await?;
            let changed = owner.is_some_and(|owner| owner != module);
            if changed && enabled {
                return Ok(Exchange::OwnerChanged);
            }
            if matches!(binding, Binding::Placement(_))
                && (changed
                    || !self
                        .provider
                        .lists_capability(&module, BUDGET_RUN_APPROVAL_CAPABILITY)
                        .await?)
            {
                return Ok(Exchange::Unsupported);
            }
            placement_supported = matches!(binding, Binding::Placement(_));
            if let Question::Unpriced(question) = question {
                let needed = if !changed && question.hold_id.is_some() {
                    BUDGET_UNPRICED_EXTEND_CAPABILITY
                } else {
                    BUDGET_UNPRICED_CAPABILITY
                };
                if !self.provider.lists_capability(&module, needed).await? {
                    return Ok(Exchange::Unsupported);
                }
            }
            let asked = question;
            let mut question =
                serde_json::to_value(question).expect("a verdict question serializes");
            if changed {
                question
                    .as_object_mut()
                    .expect("a verdict question is an object")
                    .remove("hold_id");
            }
            if refuses_limit {
                crate::runner::spend_limit::no_card(&mut question);
            }
            // The contract takes a run only beside the login that pays. A question about no
            // amount is no step of the run, but asks whether a limit applies by now: with the
            // run named, the person would be asked to allow $0.00.
            let step = question.get("credential_id").is_some() && question["est_cost_nanos"] != 0;
            if let Some((_, run_id)) = run.filter(|_| step) {
                if self.approves_runs(&module).await {
                    question["run_id"] = run_id.into();
                }
            }
            let reply = if let Some((session, run_id)) = run {
                let late = LateVerdict {
                    session: session.to_owned(),
                    run_id: run_id.to_owned(),
                    scope: scope.cloned(),
                    owner: module.clone(),
                    request_id: asked.request_id().to_owned(),
                    extends_hold: question.get("hold_id").is_some(),
                    places_key_hold: false,
                };
                ask_for_run(
                    self.provider.clone(),
                    self.runner.get().cloned(),
                    question,
                    late,
                )
                .await
            } else {
                call(
                    self.provider.as_ref(),
                    scope,
                    &module,
                    wire::VERDICT,
                    question,
                )
                .await
            };
            Ok::<_, CallFailure>(Exchange::Reply(module, reply))
        })
        .await;
        let (module, mut reply) = match reply {
            // Nothing was asked, so this says nothing about whether the owner answers.
            Ok(Ok(Exchange::Unsupported)) => return BudgetAnswer::GoOn,
            Ok(Ok(Exchange::OwnerChanged)) => return BudgetAnswer::OwnerChanged,
            Ok(Ok(Exchange::Reply(module, reply))) => (module, reply),
            _ => {
                if !enabled && (placement_supported || !matches!(binding, Binding::Placement(_))) {
                    self.budget_outage.observe("budget owner", false);
                }
                return away(placement_supported).await;
            }
        };
        let word = reply
            .as_mut()
            .ok()
            .and_then(Value::as_object_mut)
            .filter(|_| enabled)
            .and_then(|object| object.remove(super::limits_word::FIELD));
        let answer = Some(decode_budget_reply(reply, wire::decode_verdict_reply)).filter(|reply| {
            !matches!(reply, Ok(Verdict::Wait { .. })) || self.takes_spending_unsettled()
        });
        if !enabled {
            self.budget_outage.observe(
                "budget owner",
                matches!(answer, Some(Ok(_) | Err(ReplyDecodeError::Refused { .. }))),
            );
        }
        if let Some(Ok(verdict)) = answer {
            if let Some(number) = number {
                let word = matches!(verdict, Verdict::Allow { .. })
                    .then(|| word.as_ref().and_then(Value::as_str))
                    .flatten();
                self.limits_word.heard(number, word);
            }
            if let Verdict::Wait { retry_after_ms, .. } = verdict {
                BudgetAnswer::Unsettled {
                    retry_pause: wire::spending_unsettled_retry_pause(retry_after_ms),
                }
            } else {
                BudgetAnswer::Verdict(verdict, module)
            }
        } else {
            away(placement_supported).await
        }
    }

    pub(crate) async fn discover_budget_owner(&self, deadline: Instant) -> Option<String> {
        tokio::time::timeout_at(
            deadline.min(Instant::now() + VERDICT_WAIT),
            self.provider.discover_budget(),
        )
        .await
        .ok()?
        .ok()
    }

    /// The hold of a paused run as the budget owner has it now, found by the id it was placed
    /// under. While a card of the run is open, the owner keeps the hold that the card names,
    /// even past its time. A step that asks without looking first gets a new hold instead, and
    /// the card is left without its target.
    ///
    /// The question names nothing but the placement: with a login, zero would propose a new hold.
    /// An owner whose approvals cover one request keeps no such hold and isn't asked.
    pub(crate) async fn placed_hold(
        &self,
        scope: Option<&SessionScope>,
        admission_id: &str,
        owner: &str,
        deadline: Instant,
    ) -> Placement {
        let question = VerdictRequest::new(admission_id, Kind::Model, 0);
        let answer = self
            .check_budget(
                scope,
                None,
                &Question::Priced(question),
                Binding::Placement(owner),
                true,
                deadline,
            )
            .await;
        match answer {
            BudgetAnswer::Verdict(
                Verdict::Allow {
                    hold_id: Some(hold_id),
                    hold_expires_at_ms,
                },
                owner,
            ) => Placement::Kept(PlacedHold {
                hold_id,
                expires_at_ms: hold_expires_at_ms.unwrap_or_else(unknown_hold_end),
                admission_id: admission_id.to_owned(),
                owner: Some(owner),
                first_step: None,
            }),
            BudgetAnswer::Verdict(..) | BudgetAnswer::GoOn => Placement::NotKept,
            BudgetAnswer::OwnerChanged => Placement::OwnerChanged,
            BudgetAnswer::Wait | BudgetAnswer::Unsettled { .. } => Placement::NoAnswer,
        }
    }

    /// Whether the budget owner takes a question that names no amount. Not knowing it counts as no.
    pub(crate) async fn takes_unpriced(&self, deadline: Instant) -> bool {
        let asked = async {
            let owner = self.provider.discover_budget().await?;
            self.provider
                .lists_capability(&owner, BUDGET_UNPRICED_CAPABILITY)
                .await
        };
        tokio::time::timeout_at(deadline.min(Instant::now() + VERDICT_WAIT), asked)
            .await
            .is_ok_and(|answer| answer.unwrap_or(false))
    }

    /// Whether the budget owner's approvals can cover a whole run. Not knowing it costs the
    /// person at most one more question, so it counts as no.
    async fn approves_runs(&self, module: &str) -> bool {
        self.provider
            .lists_capability(module, BUDGET_RUN_APPROVAL_CAPABILITY)
            .await
            .unwrap_or(false)
    }

    async fn takes_unused_releases(&self, module: &str) -> bool {
        self.provider
            .lists_capability(module, BUDGET_RELEASE_UNUSED_CAPABILITY)
            .await
            .unwrap_or(false)
    }

    /// `ended_run_id` names the run that this was the last hold of and that is over for good.
    /// An approval of that run ends with it. With `nothing_sent`, no request went to a provider
    /// under the hold; an owner that doesn't know the word would refuse the release.
    pub async fn release_budget_hold(
        &self,
        scope: Option<&SessionScope>,
        owner: &str,
        hold_id: &str,
        ended_run_id: Option<&str>,
        nothing_sent: bool,
        remaining: Duration,
    ) -> bool {
        let reply = tokio::time::timeout(remaining.min(VERDICT_WAIT), async {
            let mut release = ReleaseRequest::new(hold_id);
            if let Some(run_id) = ended_run_id {
                if self.approves_runs(owner).await {
                    release = release.with_ended_run_id(run_id);
                }
            }
            if nothing_sent && self.takes_unused_releases(owner).await {
                release = release.with_nothing_sent();
            }
            let release = serde_json::to_value(release).expect("release request serializes");
            call(self.provider.as_ref(), scope, owner, wire::RELEASE, release).await
        })
        .await;
        // `released: false` is definitive too: the owner no longer knows the hold.
        let answered = matches!(
            reply.ok().map(|reply| decode_budget_reply::<ReleaseReply>(
                reply,
                wire::decode_release_reply
            )),
            Some(Ok(_) | Err(ReplyDecodeError::Refused { .. }))
        );
        self.budget_outage.observe("budget owner", answered);
        answered
    }

    /// Take back the approval that this module's question `request_id` put in front of the
    /// person. Whether there still was one doesn't matter: either answer settles it.
    pub(crate) async fn withdraw_card(
        &self,
        scope: Option<&SessionScope>,
        owner: &str,
        request_id: &str,
    ) -> bool {
        let ask = async |scope| {
            let params = serde_json::to_value(WithdrawRequest::new(request_id))
                .expect("withdraw request serializes");
            call(self.provider.as_ref(), scope, owner, wire::WITHDRAW, params).await
        };
        let reply = tokio::time::timeout(WITHDRAW_WAIT, async {
            match ask(scope).await {
                // The scope can end together with the run. The approval belongs to this
                // module, whichever scope it was asked under.
                Err(CallFailure::ScopeUnavailable | CallFailure::ScopeEnded) => ask(None).await,
                reply => reply,
            }
        })
        .await;
        matches!(
            reply.map(|reply| decode_budget_reply::<WithdrawReply>(
                reply,
                wire::decode_withdraw_reply
            )),
            Ok(Ok(_) | Err(ReplyDecodeError::Refused { .. }))
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn spending_unsettled_replays_all_twelve_astrocyte_bodies() {
        use sha2::{Digest, Sha256};
        let recording = include_str!(concat!(env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module/test-vectors/astro-spending-unsettled-v1-pretag/routing-pair.json"));
        assert_eq!(
            format!("{:x}", Sha256::digest(recording)),
            "67f0750e8aeb1097e3c768c0d484e3ca459787602f4a11226bf9b232dbb66b23"
        );
        let pairs: Vec<Value> = serde_json::from_str(recording).unwrap();
        let provider = crate::routing::tests::Fake::new();
        let relay = Relay::new(provider.clone());
        relay.set_spend_check_waits(true);
        let expected = [
            "wait",
            "refuse",
            "wait",
            "refuse",
            "wait",
            "allow",
            "allow",
            "placement_mismatch",
            "placement_mismatch",
            "refuse",
            "refuse",
            "allow",
        ];
        assert_eq!(pairs.len(), expected.len());
        for (pair, decision) in pairs.into_iter().zip(expected) {
            let request: Value = serde_json::from_str(pair["request"].as_str().unwrap()).unwrap();
            assert_eq!(request["method"], wire::VERDICT);
            let question = serde_json::from_value::<Question>(request["params"].clone()).unwrap();
            assert_eq!(serde_json::to_value(&question).unwrap(), request["params"]);
            let body = pair["reply"].as_str().unwrap();
            let verdict = wire::decode_verdict_reply(body.as_bytes()).unwrap();
            assert_eq!(
                serde_json::to_value(&verdict).unwrap()["decision"],
                decision,
                "{}",
                pair["case"]
            );
            let envelope: Value = serde_json::from_str(body).unwrap();
            *provider.verdict_reply.lock().unwrap() = Ok(envelope["result"].clone());
            relay.set_spending_unsettled(
                pair["consumer_capabilities"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .any(|capability| capability == wire::SPENDING_UNSETTLED_CONSUMER),
            );
            match relay
                .ask_budget_owner(None, None, &question, false, Instant::now() + VERDICT_WAIT)
                .await
            {
                BudgetAnswer::Unsettled { retry_pause } => {
                    assert_eq!(decision, "wait");
                    assert_eq!(retry_pause, Duration::from_secs(1));
                }
                BudgetAnswer::Verdict(decoded, _) => {
                    assert_ne!(decision, "wait");
                    assert_eq!(decoded, verdict);
                }
                _ => panic!("lost a readable reply: {}", pair["case"]),
            }
        }
    }

    #[test]
    fn budget_check_reads_pinned_verdicts_requests_releases_and_owner_refusals() {
        use sha2::{Digest, Sha256};
        let directory = std::path::Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("test-vectors/commons-budget-v1-0.1.2");
        let manifest = std::fs::read_to_string(directory.join("SHA256SUMS")).unwrap();
        let mut count = 0;
        for line in manifest.lines() {
            let (digest, name) = line.split_once("  ").unwrap();
            let bytes = std::fs::read(directory.join(name)).unwrap();
            assert_eq!(format!("{:x}", Sha256::digest(&bytes)), digest, "{name}");
            if name == "README.md" {
                continue;
            }
            count += 1;
            let body: Value = serde_json::from_slice(&bytes).unwrap();
            match name {
                "verdict-request.json" | "verdict-extension-request.json" => {
                    serde_json::from_value::<VerdictRequest>(body)
                        .unwrap()
                        .validate()
                        .unwrap();
                }
                "verdict-allow.json" | "verdict-allow-with-hold.json" => {
                    assert!(matches!(
                        decode_budget_reply(Ok(body), wire::decode_verdict_reply),
                        Ok(Verdict::Allow { .. })
                    ));
                }
                "verdict-refuse.json" => {
                    assert!(matches!(
                        decode_budget_reply(Ok(body), wire::decode_verdict_reply),
                        Ok(Verdict::Refuse { .. })
                    ));
                }
                "verdict-pending.json" => {
                    assert!(
                        matches!(decode_budget_reply(Ok(body), wire::decode_verdict_reply), Ok(Verdict::Pending { card_id, .. }) if card_id == "example-card")
                    );
                }
                "release-request.json" => {
                    serde_json::from_value::<ReleaseRequest>(body).unwrap();
                }
                "release-released.json" | "release-unknown.json" => {
                    let release =
                        decode_budget_reply(Ok(body), wire::decode_release_reply).unwrap();
                    assert_eq!(release.released, name == "release-released.json");
                }
                "refusal-malformed.json"
                | "refusal-not-permitted.json"
                | "refusal-spend-limit-reached.json" => {
                    let code = body["code"].as_str().unwrap().to_owned();
                    assert!(
                        matches!(decode_budget_reply(Err(CallFailure::Refused(body)), wire::decode_verdict_reply),
                        Err(ReplyDecodeError::Refused { code: actual, .. }) if actual == code)
                    );
                }
                name => panic!("unverified budget vector {name}"),
            }
        }
        assert_eq!(count, 12);
        let body = json!({"decision":"refuse", "limit":{"scope":"later_scope", "period":"later_period", "limit_nanos":2,"spent_nanos":1,"resets_at_ms":3}});
        let decoded = decode_budget_reply(Ok(body.clone()), wire::decode_verdict_reply).unwrap();
        assert_eq!(serde_json::to_value(decoded).unwrap(), body);
    }

    #[tokio::test(start_paused = true)]
    async fn budget_release_bounds_the_owner_call_and_the_expiring_hold() {
        let provider = crate::routing::tests::Fake::new();
        provider
            .budget_release_stalled
            .store(true, Ordering::SeqCst);
        let relay = Relay::new(provider);
        for (remaining_ms, bound_ms) in [(5000, 300), (75, 75)] {
            let start = tokio::time::Instant::now();
            assert!(
                !relay
                    .release_budget_hold(
                        None,
                        LEGACY_BUDGET_OWNER,
                        "held",
                        None,
                        true,
                        Duration::from_millis(remaining_ms)
                    )
                    .await
            );
            assert_eq!(start.elapsed(), Duration::from_millis(bound_ms));
        }
    }
    #[tokio::test]
    async fn spend_hold_is_sent_only_to_its_owner_and_the_legacy_request_stays_identical() {
        use crate::routing::tests::Fake;
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        let question = Question::Priced(
            VerdictRequest::new("step-key", Kind::Model, 9)
                .with_credential_id("credential")
                .with_hold_id("old-reservation"),
        );
        let ask = || {
            relay.budget_verdict(
                None,
                ("session", "run"),
                &question,
                Some(LEGACY_BUDGET_OWNER),
                false,
                Instant::now() + VERDICT_WAIT,
            )
        };

        let legacy_reply = |answer| match answer {
            BudgetAnswer::Verdict(verdict, _) => serde_json::to_string(&verdict).unwrap(),
            _ => panic!("the budget owner did not allow the request"),
        };
        assert_eq!(legacy_reply(ask().await), r#"{"decision":"allow"}"#);
        *fake.budget_owner.lock().unwrap() = "new-budget".into();
        assert_eq!(legacy_reply(ask().await), r#"{"decision":"allow"}"#);
        relay.set_spend_check_waits(true);
        assert!(matches!(ask().await, BudgetAnswer::OwnerChanged));

        let calls = fake.calls.lock().unwrap();
        let calls: Vec<_> = calls
            .iter()
            .filter(|(_, method, _)| method == wire::VERDICT)
            .map(|(owner, _, body)| (owner.as_str(), serde_json::to_string(body).unwrap()))
            .collect();
        assert_eq!(calls, [
            ("astrocyte", r#"{"credential_id":"credential","est_cost_nanos":9,"hold_id":"old-reservation","kind":"model","request_id":"step-key"}"#.to_owned()),
            ("new-budget", r#"{"credential_id":"credential","est_cost_nanos":9,"kind":"model","request_id":"step-key"}"#.to_owned()),
        ]);
    }

    #[tokio::test]
    async fn spend_hold_waits_while_its_owner_is_away_even_with_no_limits_word() {
        use crate::routing::tests::Fake;
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        relay.set_spend_check_waits(true);
        // A hold still binds the work even when the catalog shows nobody to ask.
        *fake.budget_catalog.lock().unwrap() = BudgetCatalog::NotOffered;
        let question =
            Question::Priced(VerdictRequest::new("step-key", Kind::Model, 1).with_hold_id("held"));
        let ask = || {
            relay.budget_verdict(
                None,
                ("session", "run"),
                &question,
                Some(LEGACY_BUDGET_OWNER),
                false,
                Instant::now() + VERDICT_WAIT,
            )
        };
        fake.budget_missing.store(true, Ordering::SeqCst);
        assert!(matches!(ask().await, BudgetAnswer::Wait));
        assert!(fake.calls.lock().unwrap().is_empty());
        fake.budget_missing.store(false, Ordering::SeqCst);
        assert!(
            matches!(ask().await, BudgetAnswer::Verdict(Verdict::Allow { .. }, owner) if owner == "astrocyte")
        );
    }
}
