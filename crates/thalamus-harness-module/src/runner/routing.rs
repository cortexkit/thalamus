use super::*;
use crate::routing::Admission;

impl Runner {
    pub(crate) fn routing_relay_snapshot(&self) -> Option<Value> {
        self.store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .as_ref()
            .map(|relay| relay.snapshot())
    }

    pub(crate) fn set_routing(&self, relay: Arc<crate::routing::Relay>) {
        *self
            .store
            .routing
            .write()
            .unwrap_or_else(|p| p.into_inner()) = Some(relay);
    }

    pub(crate) async fn route_account(&self, session: &str, value: &Value) -> Value {
        // The auth plugin's turn-note reports come through the same accessor, but belong
        // to the runner (`turn_notes`), whether or not routing is reachable.
        if value["op"] == "report" && self.take_turn_note_report(session, &value["report"]).await {
            return Value::Null;
        }
        match value["op"].as_str() {
            Some("account_for") => {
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
                self.admit_account(
                    session,
                    value["provider"].as_str().unwrap_or(""),
                    value["model"].as_str().unwrap_or(""),
                    hold_wait_max_s,
                )
                .await
                .choice()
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
                    relay.report(session, sequence, &value["report"]);
                }
                Value::Null
            }
            _ => Value::Null,
        }
    }

    /// Routing's answer for one model request of `session` on `provider` and `model`,
    /// for the session's active run. Only `NoRouter` (no relay, or routing chooses no
    /// accounts here) and `NoRun` (no active run) leave the account to the host.
    pub(crate) async fn admit_account(
        &self,
        session: &str,
        provider: &str,
        model: &str,
        hold_wait_max_s: Option<u64>,
    ) -> Admission {
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(relay) = relay else {
            return Admission::NoRouter;
        };
        if provider.is_empty() || model.is_empty() {
            return Admission::Refused("invalid_request".into());
        }
        let run = match self.store.snapshot(session, |tx| {
            Ok(tx
                .live_runs::<RunRecord>()?
                .into_iter()
                .rev()
                .find(|r| r.state == "active"))
        }) {
            Ok(Some(run)) => run,
            Ok(None) => return Admission::NoRun,
            // The store couldn't say whether a run is active: that is no reason for the
            // host to choose an account itself.
            Err(error) => {
                tracing::warn!(target: "routing", session_ref = session, %error, "account_for could not read the session's runs");
                return Admission::Unavailable("store");
            }
        };
        // A run started under the caller's routing decision checked it with routing at
        // its start: its later requests for that same provider and model reuse that
        // answer, and any request it still makes carries the decision.
        let reused = run
            .route_decision_id
            .as_ref()
            .and_then(|_| relay.run_choice(session, &run.run_id, provider, model));
        let admission = match reused {
            Some(choice) => Admission::Chosen(choice),
            None => {
                relay
                    .select(
                        session,
                        &run.run_id,
                        provider,
                        model,
                        hold_wait_max_s,
                        run.route_decision_id.as_deref(),
                        || self.now(),
                    )
                    .await
                    .admission
            }
        };
        // A run may end while the provider answers. Never leave that late admission
        // pinned, or offer it to a host whose run has ended.
        match self
            .store
            .snapshot(session, |tx| tx.run::<RunRecord>(&run.run_id))
        {
            Ok(Some(current)) if !current.terminal() => admission,
            Ok(_) => {
                relay.run_finished(session, &run.run_id);
                Admission::NoRun
            }
            Err(error) => {
                relay.run_finished(session, &run.run_id);
                tracing::warn!(target: "routing", session_ref = session, %error, "account_for could not read the run it asked for");
                Admission::Unavailable("store")
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::routing::{tests::Fake, Relay};

    #[tokio::test]
    async fn health_reports_live_routing_relay_counters_without_changing_readiness() {
        let f = super::super::tests::fixture();
        let health = crate::health::Health::default();
        health.runner(&f.runner);
        let before = health.report();
        assert!(before.2.get("routing_relay").is_none());
        let fake = Fake::new();
        let relay = Relay::new(fake.clone());
        f.runner.set_routing(relay.clone());
        assert_eq!(
            health.report().2["routing_relay"]["account_for"]["total"],
            0
        );
        *fake.module.lock().unwrap() = None;
        relay
            .account_for("s", "r", "anthropic", "opus", None, || 100)
            .await;
        let after = health.report();
        assert_eq!(after.0, before.0);
        assert_eq!(after.1, before.1);
        assert_eq!(
            after.2["routing_relay"]["account_for"],
            json!({
                "total":1,"chosen":0,"hold":0,"no_router":1,"refused":0,"unavailable":0,"timeout":0,"malformed":0,
            })
        );
        assert_eq!(after.2["routing_relay"]["reports"]["total"], 0);
        assert_eq!(after.2["routing_relay"]["observations"]["total"], 0);
    }

    #[tokio::test]
    async fn run_end_sends_run_finished_for_every_admission_once() {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let fake = Fake::new();
        f.runner.set_routing(Relay::new(fake.clone()));
        let send = f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"routing-send", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        let request = json!({"op":"account_for","provider":"anthropic","model":"opus"});
        for _ in 0..2 {
            assert_eq!(
                f.runner.route_account(&session, &request).await["account_id"],
                "a"
            );
        }
        f.host.answer(&f.host.only(), "done", None);
        f.observe(&session).await;
        let observations = fake.observations(2).await;
        for observation in &observations {
            assert_eq!(observation["kind"], "run_finished");
            assert_eq!(observation["run_id"], send["run_id"]);
        }
        assert_ne!(
            observations[0]["admission_id"],
            observations[1]["admission_id"]
        );
        f.observe(&session).await;
        assert_eq!(fake.observations(2).await.len(), 2);
        assert_eq!(
            f.runner.route_account(&session, &request).await,
            Value::Null
        );
    }

    /// A run started under the caller's routing decision asks routing once, before its
    /// prompt reaches the host, and the run's later account requests reuse that answer.
    /// A send joining the run may not name another decision.
    #[tokio::test]
    async fn a_run_under_a_routing_decision_asks_once_and_keeps_its_decision() {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let fake = Fake::new();
        f.runner.set_routing(Relay::new(fake.clone()));
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"decided", "route_decision_id":"d1", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        let asked = |fake: &Fake| {
            fake.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, method, _)| method == "route.account_for")
                .map(|(_, _, params)| params.clone())
                .collect::<Vec<_>>()
        };
        let first = asked(&fake);
        assert_eq!(first.len(), 1, "{first:?}");
        assert_eq!(first[0]["decision_id"], "d1");
        assert_eq!(
            (first[0]["provider"].as_str(), first[0]["model"].as_str()),
            (Some("anthropic"), Some("opus"))
        );
        f.observe(&session).await;
        let request = json!({"op":"account_for","provider":"anthropic","model":"opus"});
        assert_eq!(
            f.runner.route_account(&session, &request).await["account_id"],
            "a"
        );
        assert_eq!(asked(&fake).len(), 1, "the run asked routing again");
        let refused = f.call(&binding, "session.send", json!({"prompt":"more", "send_id":"other", "delivery":"steer", "route_decision_id":"d2"})).await.unwrap_err();
        assert_eq!(
            refused.detail.as_ref().unwrap()["field"],
            "route_decision_id",
            "{refused:?}"
        );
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
                .admit_account(&session, "anthropic", "opus", Some(200))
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
        f.host.answer(&f.host.only(), "done", None);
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

    /// When routing refuses the caller's decision, the run ends before any model call
    /// and its prompt never reaches the host.
    #[tokio::test]
    async fn a_refused_routing_decision_ends_the_run_before_the_host_sees_its_prompt() {
        let f = super::super::tests::fixture();
        let binding = super::super::tests::owner();
        let session = binding.session_ref().unwrap();
        let fake = Fake::new();
        f.runner.set_routing(Relay::new(fake.clone()));
        f.call(&binding, "session.send", json!({"prompt":"hello", "send_id":"first", "model":{"provider":"anthropic","model":"opus"}})).await.unwrap();
        f.observe(&session).await;
        f.host.answer(&f.host.only(), "done", None);
        f.observe(&session).await;
        let rows = |f: &super::super::tests::Fixture| f.host.session(|host| host.rows.len());
        let before = rows(&f);
        *fake.answer.lock().unwrap() = Err(json!({"code":"unknown_decision"}));
        let reply = f
            .call(
                &binding,
                "session.send",
                json!({"prompt":"again", "send_id":"expired", "route_decision_id":"stale"}),
            )
            .await
            .unwrap();
        let run = f
            .call(&binding, "run.status", json!({"run_id": reply["run_id"]}))
            .await
            .unwrap();
        assert_eq!(run["state"], "error", "{run}");
        assert_eq!(
            run["error"]["provider_code"], "routing_decision_refused",
            "{run}"
        );
        assert_eq!(run["error"]["reason"], "unknown_decision", "{run}");
        f.observe(&session).await;
        assert_eq!(rows(&f), before, "the prompt reached the host");
    }
}
