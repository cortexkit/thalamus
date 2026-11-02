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
                let choice = relay
                    .account_for(
                        session,
                        &run.run_id,
                        provider,
                        model,
                        hold_wait_max_s,
                        || self.now(),
                    )
                    .await;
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
}
