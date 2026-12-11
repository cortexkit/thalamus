use super::*;

impl Relay {
    pub(super) fn commit_budget_hold(
        &self,
        session: &str,
        run: &str,
        scope: Option<&SessionScope>,
        hold: Option<&PlacedHold>,
        chosen: bool,
    ) -> Result<(), &'static str> {
        let Some(runner) = self.runner.get().and_then(std::sync::Weak::upgrade) else {
            return Ok(());
        };
        match runner.record_selection_hold(session, run, scope, hold, chosen) {
            Ok(true) => {
                #[cfg(test)]
                if chosen && hold.is_some() && self.stop_after_hold_commit.load(Ordering::SeqCst) {
                    return Err("store");
                }
                Ok(())
            }
            Ok(false) => Err(CAPACITY_WAIT_ENDED),
            Err(error) => {
                tracing::warn!(target: "budget", %error, "could not commit the account selection's budget hold");
                Err("store")
            }
        }
    }

    pub(crate) async fn release_budget_hold(
        &self,
        scope: Option<&SessionScope>,
        hold_id: &str,
        remaining: Duration,
    ) -> bool {
        let reply = tokio::time::timeout(remaining.min(Duration::from_millis(300)), async {
            let module = self.provider.discover_budget().await?;
            call(
                self.provider.as_ref(),
                scope,
                &module,
                "budget.release",
                json!({"hold_id": hold_id}),
            )
            .await
        })
        .await;
        // `released: false` is definitive too: the owner no longer knows the hold.
        let answered = matches!(&reply, Ok(Ok(reply)) if reply["released"].is_boolean())
            || matches!(&reply, Ok(Err(CallFailure::Refused(body))) if body["code"].is_string());
        self.budget_outage.observe("budget owner", answered);
        answered
    }
}

#[cfg(test)]
mod tests {
    use super::*;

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
                    .release_budget_hold(None, "held", Duration::from_millis(remaining_ms))
                    .await
            );
            assert_eq!(start.elapsed(), Duration::from_millis(bound_ms));
        }
    }
}
