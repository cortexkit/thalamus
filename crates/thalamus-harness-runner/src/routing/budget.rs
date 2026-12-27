use super::*;
use crate::runner::run_params::ModelLimits;
use crate::runner::spend_check::Question;
use cortexkit_role_budget::{
    self as wire, Kind, ReleaseReply, ReleaseRequest, ReplyDecodeError, Verdict, VerdictRequest,
    BUDGET_RUN_APPROVAL_CAPABILITY, BUDGET_UNPRICED_CAPABILITY, BUDGET_UNPRICED_EXTEND_CAPABILITY,
};
use tokio::time::Instant;

pub const VERDICT_WAIT: Duration = Duration::from_millis(300);

// Keep the readable reply inline so a successful check needs no new allocation.
#[allow(clippy::large_enum_variant)]
pub(crate) enum BudgetAnswer {
    Verdict(Verdict),
    GoOn,
    Wait,
    Unsettled { retry_pause: Duration },
}

/// What the budget owner says about a hold that it placed earlier.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Placement {
    Kept(PlacedHold),
    /// It has none, or keeps none for a paused run.
    NotKept,
    NoAnswer,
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
    ) -> Result<Option<u64>, &'static str> {
        let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(fence.map(|fence| fence.revision));
        };
        match runner.record_selection(session, run, scope, hold, credential, limits, fence) {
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
    /// `run_id` is the run that takes the step. An owner whose approvals cover a run is told it,
    /// so that the person is asked once per run and not at each step. It is added here and never
    /// saved with the question: a build before it refuses a saved question that has it.
    pub(crate) async fn budget_verdict(
        &self,
        scope: Option<&SessionScope>,
        run_id: &str,
        question: &Question,
        refuses_limit: bool,
        deadline: Instant,
    ) -> BudgetAnswer {
        let deadline = deadline.min(Instant::now() + VERDICT_WAIT);
        self.ask_budget_owner(scope, Some(run_id), question, refuses_limit, deadline)
            .await
    }

    /// [`Self::budget_verdict`] with all the time until `deadline`, also for a request that
    /// belongs to no run.
    pub(crate) async fn ask_budget_owner(
        &self,
        scope: Option<&SessionScope>,
        run_id: Option<&str>,
        question: &Question,
        refuses_limit: bool,
        deadline: Instant,
    ) -> BudgetAnswer {
        let enabled = self.spend_check_waits.load(Ordering::Relaxed);
        let deadline = if enabled {
            deadline.min(Instant::now() + VERDICT_WAIT)
        } else {
            deadline
        };
        let number = enabled.then(|| self.limits_word.ask());
        if deadline <= Instant::now() {
            return if enabled {
                self.away().await
            } else {
                BudgetAnswer::GoOn
            };
        }
        let reply = tokio::time::timeout_at(deadline, async {
            let module = self.provider.discover_budget().await?;
            if let Question::Unpriced(question) = question {
                let needed = match question.hold_id {
                    Some(_) => BUDGET_UNPRICED_EXTEND_CAPABILITY,
                    None => BUDGET_UNPRICED_CAPABILITY,
                };
                if !self.provider.lists_capability(&module, needed).await? {
                    return Ok(None);
                }
            }
            let mut question =
                serde_json::to_value(question).expect("a verdict question serializes");
            if refuses_limit {
                crate::runner::spend_limit::no_card(&mut question);
            }
            // The contract takes a run only beside the login that pays.
            if let Some(run_id) = run_id.filter(|_| question.get("credential_id").is_some()) {
                if self.approves_runs(&module).await {
                    question["run_id"] = run_id.into();
                }
            }
            call(
                self.provider.as_ref(),
                scope,
                &module,
                wire::VERDICT,
                question,
            )
            .await
            .map(Some)
        })
        .await;
        let (answer, word) = match reply {
            // Nothing was asked, so this says nothing about whether the owner answers.
            Ok(Ok(None)) => return BudgetAnswer::GoOn,
            Ok(Ok(Some(mut body))) => {
                let word = body
                    .as_object_mut()
                    .filter(|_| enabled)
                    .and_then(|object| object.remove(super::limits_word::FIELD));
                (Some(Ok(body)), word)
            }
            Ok(Err(failure)) => (Some(Err(failure)), None),
            Err(_) => (None, None),
        };
        let answer = answer
            .map(|reply| decode_budget_reply(reply, wire::decode_verdict_reply))
            .filter(|reply| {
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
                BudgetAnswer::Verdict(verdict)
            }
        } else if enabled {
            self.away().await
        } else {
            BudgetAnswer::GoOn
        }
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
        deadline: Instant,
    ) -> Placement {
        let enabled = self.spend_check_waits.load(Ordering::Relaxed);
        let keeps = tokio::time::timeout_at(deadline, async {
            match self.provider.discover_budget().await {
                Ok(module) => self
                    .provider
                    .lists_capability(&module, BUDGET_RUN_APPROVAL_CAPABILITY)
                    .await
                    .ok(),
                Err(_) => None,
            }
        });
        match keeps.await.ok().flatten() {
            Some(true) => {}
            None if enabled && matches!(self.away().await, BudgetAnswer::Wait) => {
                return Placement::NoAnswer
            }
            _ => return Placement::NotKept,
        }
        let question = VerdictRequest::new(admission_id, Kind::Model, 0);
        let answer = self
            .ask_budget_owner(scope, None, &Question::Priced(question), true, deadline)
            .await;
        match answer {
            BudgetAnswer::Verdict(Verdict::Allow {
                hold_id: Some(hold_id),
                hold_expires_at_ms: Some(expires_at_ms),
            }) => Placement::Kept(PlacedHold {
                hold_id,
                expires_at_ms,
                admission_id: admission_id.to_owned(),
            }),
            BudgetAnswer::Verdict(_) => Placement::NotKept,
            BudgetAnswer::GoOn if enabled => Placement::NotKept,
            BudgetAnswer::GoOn | BudgetAnswer::Wait | BudgetAnswer::Unsettled { .. } => {
                Placement::NoAnswer
            }
        }
    }

    /// Whether the budget owner's approvals can cover a whole run. Not knowing it costs the
    /// person at most one more question, so it counts as no.
    async fn approves_runs(&self, module: &str) -> bool {
        self.provider
            .lists_capability(module, BUDGET_RUN_APPROVAL_CAPABILITY)
            .await
            .unwrap_or(false)
    }

    /// `ended_run_id` names the run that this was the last hold of and that is over for good.
    /// An approval of that run ends with it.
    pub async fn release_budget_hold(
        &self,
        scope: Option<&SessionScope>,
        hold_id: &str,
        ended_run_id: Option<&str>,
        remaining: Duration,
    ) -> bool {
        let reply = tokio::time::timeout(remaining.min(VERDICT_WAIT), async {
            let module = self.provider.discover_budget().await?;
            let mut release = ReleaseRequest::new(hold_id);
            if let Some(run_id) = ended_run_id {
                if self.approves_runs(&module).await {
                    release = release.with_ended_run_id(run_id);
                }
            }
            call(
                self.provider.as_ref(),
                scope,
                &module,
                wire::RELEASE,
                serde_json::to_value(release).expect("release request serializes"),
            )
            .await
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
                BudgetAnswer::Verdict(decoded) => {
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
    async fn budget_release_bounds_discovery_and_the_expiring_hold() {
        let provider = crate::routing::tests::Fake::new();
        provider
            .budget_discovery_stalled
            .store(true, Ordering::SeqCst);
        let relay = Relay::new(provider);
        for (remaining_ms, bound_ms) in [(5000, 300), (75, 75)] {
            let start = tokio::time::Instant::now();
            assert!(
                !relay
                    .release_budget_hold(None, "held", None, Duration::from_millis(remaining_ms))
                    .await
            );
            assert_eq!(start.elapsed(), Duration::from_millis(bound_ms));
        }
    }
}
