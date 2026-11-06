use super::*;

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
        let relay = self
            .store
            .routing
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .clone();
        let Some(relay) = relay else {
            return Value::Null;
        };
        match value["op"].as_str() {
            Some("account_for") => {
                let (Some(provider), Some(model)) = (
                    value["provider"].as_str().filter(|s| !s.is_empty()),
                    value["model"].as_str().filter(|s| !s.is_empty()),
                ) else {
                    return Value::Null;
                };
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
                let run = self
                    .store
                    .snapshot(session, |tx| {
                        Ok(tx
                            .live_runs::<RunRecord>()?
                            .into_iter()
                            .rev()
                            .find(|r| r.state == "active"))
                    })
                    .ok()
                    .flatten();
                let Some(run) = run else {
                    return Value::Null;
                };
                // A run started under the caller's routing decision checked it with
                // routing at its start: its later requests reuse that answer, and any
                // request it still makes carries the decision.
                let reused = run
                    .route_decision_id
                    .as_ref()
                    .and_then(|_| relay.run_choice(session, &run.run_id));
                let choice = match reused {
                    Some(choice) => choice,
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
                            .choice
                    }
                };
                // A run may end while the provider answers. Never leave that late
                // admission pinned, or offer it to a host whose run has ended.
                let ended = self
                    .store
                    .snapshot(session, |tx| tx.run::<RunRecord>(&run.run_id))
                    .ok()
                    .flatten()
                    .is_none_or(|r| r.terminal());
                if ended {
                    relay.run_finished(session, &run.run_id);
                    Value::Null
                } else {
                    choice
                }
            }
            Some("report") => {
                if let Some(sequence) = value["sequence"].as_u64().filter(|s| *s > 0) {
                    relay.report(session, sequence, &value["report"]);
                }
                Value::Null
            }
            _ => Value::Null,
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
                "total":1,"chosen":0,"hold":0,"no_router":1,"refused":0,"timeout":0,"malformed":0,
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
