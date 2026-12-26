//! Whether a plan's limit keeps every path of a model closed, asked before a message is handed
//! to its program (`route.pool_block`). Routing only reads for it: no account is given out.

use super::*;

/// The group a router names when it answers this for a runner. Before it, only the module that
/// starts jobs could ask.
const RUNNERS_MAY_ASK: &str = "pool_block_runner";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum PlanBlock {
    /// Routing has no proof of a limit on every path, can't judge this model, or doesn't answer
    /// this for a runner. That is no promise of an account.
    Open,
    Blocked {
        /// When to ask again.
        retry_after_ms: Option<u64>,
        /// The next reset of a limit, as far as routing knows it.
        resets_at_ms: Option<u64>,
    },
    /// Nobody could be asked, or nothing readable came back.
    Unknown,
}

impl PlanBlock {
    fn of(answer: &Value) -> Self {
        let number = |name: &str| match &answer[name] {
            Value::Null => Some(None),
            value => value.as_u64().map(Some),
        };
        match (
            answer["blocked"].as_bool(),
            number("retry_after_secs"),
            number("resets_at_ms"),
        ) {
            (Some(false), ..) => Self::Open,
            (Some(true), Some(retry_after), Some(resets_at_ms)) => Self::Blocked {
                retry_after_ms: retry_after.map(|secs| secs.saturating_mul(1_000)),
                resets_at_ms,
            },
            _ => Self::Unknown,
        }
    }
}

const SHARE_MS: u64 = 30_000;
type Look = Arc<tokio::sync::Mutex<Option<(u64, PlanBlock)>>>;

#[derive(Default)]
pub(super) struct Cache(Mutex<BTreeMap<(String, String), Look>>);

impl Cache {
    fn for_model(&self, provider: &str, model: &str, now: u64) -> Look {
        let mut looks = self.0.lock().unwrap_or_else(|p| p.into_inner());
        looks.retain(|_, look| {
            Arc::strong_count(look) > 1
                || look
                    .try_lock()
                    .is_ok_and(|cached| cached.is_some_and(|(until, _)| now < until))
        });
        looks
            .entry((provider.to_owned(), model.to_owned()))
            .or_default()
            .clone()
    }
}

impl Relay {
    /// Waiting runs share both a reply and an in-flight read for the same model.
    pub(crate) async fn shared_plan_block(
        &self,
        provider: &str,
        model: &str,
        now: u64,
    ) -> PlanBlock {
        let look = self.plan_blocks.for_model(provider, model, now);
        let mut cached = look.lock().await;
        if let Some((until, answer)) = *cached {
            if now < until {
                return answer;
            }
        }
        let answer = self.plan_block(provider, model).await;
        *cached = Some((now.saturating_add(SHARE_MS), answer));
        answer
    }

    pub(crate) async fn plan_block(&self, provider: &str, model: &str) -> PlanBlock {
        let ask = async {
            let (module, mut groups) = match self.provider.target().await {
                Ok(target) => target,
                Err(Undiscovered::NoRouter) => return PlanBlock::Open,
                Err(Undiscovered::Unavailable) => return PlanBlock::Unknown,
            };
            if groups.is_none() {
                groups = self.provider.wait_capabilities(&module).await;
            }
            match groups {
                None => return PlanBlock::Unknown,
                Some(groups) if !groups.contains(RUNNERS_MAY_ASK) => return PlanBlock::Open,
                Some(_) => {}
            }
            let params = json!({"provider": provider, "model": model});
            match call(
                self.provider.as_ref(),
                None,
                &module,
                "route.pool_block",
                params,
            )
            .await
            {
                Ok(answer) => PlanBlock::of(&answer),
                Err(CallFailure::Refused(_)) => PlanBlock::Open,
                Err(_) => PlanBlock::Unknown,
            }
        };
        let answer = tokio::time::timeout(TIMEOUT, ask).await;
        answer.unwrap_or(PlanBlock::Unknown)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_readable_answer_says_something() {
        for (answer, says) in [
            (json!({"blocked": false}), PlanBlock::Open),
            (
                json!({"blocked": true}),
                PlanBlock::Blocked {
                    retry_after_ms: None,
                    resets_at_ms: None,
                },
            ),
            (
                json!({"blocked": true, "retry_after_secs": 900, "resets_at_ms": 5_000, "limit_window": "five_hour"}),
                PlanBlock::Blocked {
                    retry_after_ms: Some(900_000),
                    resets_at_ms: Some(5_000),
                },
            ),
            (
                json!({"blocked": true, "retry_after_secs": "soon"}),
                PlanBlock::Unknown,
            ),
            (json!({"blocked": "yes"}), PlanBlock::Unknown),
            (json!({}), PlanBlock::Unknown),
        ] {
            assert_eq!(PlanBlock::of(&answer), says, "{answer}");
        }
    }
}
