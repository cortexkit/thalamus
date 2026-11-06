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
