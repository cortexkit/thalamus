use super::{tool_call_body, Catalog, CatalogGetResponse, Runner, Value};
use crate::runner::store::HeldStepUsage;
use cortexkit_role_llm_runner::run::StepUsage;
use fusiform_protocol::{RateValue, UnitProvenance, NANO_EXPONENT};
use serde_json::json;
use std::{collections::BTreeMap, num::NonZeroU64, sync::Arc, time::Duration};

#[cfg(any(test, feature = "test-seams"))]
pub(crate) mod budget_pricing_tests;

const TOKEN_DENOMINATOR: u64 = 1_000_000;
const RATE_KEYS: [&str; 4] = [
    "rate.input",
    "rate.cache_read",
    "rate.cache_write",
    "rate.output",
];

#[derive(Clone, Copy)]
struct TokenRate {
    units: u64,
    exponent: u8,
    per: NonZeroU64,
}

impl TokenRate {
    fn from_fact(fact: &Value) -> Option<Self> {
        let RateValue::Priced {
            amount,
            per,
            inherited_from: None,
            ..
        } = serde_json::from_value(fact.clone()).ok()?
        else {
            return None;
        };
        if amount.currency.as_str() != "USD" || amount.unit_provenance == UnitProvenance::Unknown {
            return None;
        }
        Some(Self {
            units: u64::try_from(amount.units).ok()?,
            exponent: amount.exponent,
            per: NonZeroU64::new(per.unwrap_or(TOKEN_DENOMINATOR))?,
        })
    }

    fn nanos(self, count: u64) -> u64 {
        let numerator = u128::from(count) * u128::from(self.units);
        let per = u128::from(self.per.get());
        let nanos = if let Some(places) = NANO_EXPONENT.checked_sub(self.exponent) {
            let scale = 10u128.pow(u32::from(places));
            // Divide before scaling to retain the full input range; only the
            // whole part can overflow, which already means a saturated result.
            (numerator / per)
                .saturating_mul(scale)
                .saturating_add(((numerator % per) * scale).div_ceil(per))
        } else {
            // Two ceiling divisions equal a ceiling division by their product.
            // If the scale alone exceeds u128, a positive numerator rounds to one.
            10u128
                .checked_pow(u32::from(self.exponent - NANO_EXPONENT))
                .map_or_else(
                    || u128::from(numerator != 0),
                    |scale| numerator.div_ceil(per).div_ceil(scale),
                )
        };
        u64::try_from(nanos).unwrap_or(u64::MAX)
    }
}

#[derive(Default)]
pub(super) struct Rates {
    bare: [Option<TokenRate>; 4],
    /// The rates of a request whose prompt is longer than the key, in tokens.
    above: BTreeMap<u64, [Option<TokenRate>; 4]>,
}

impl Rates {
    fn from_facts(facts: Option<&BTreeMap<String, Value>>) -> Self {
        let Some(facts) = facts else {
            return Self::default();
        };
        let rate = |key: &str| facts.get(key).and_then(TokenRate::from_fact);
        let above = facts
            .keys()
            .filter_map(|key| {
                let (_, suffix) = key.strip_prefix("rate.")?.split_once(".above_context.")?;
                suffix.split('.').next()?.parse::<u64>().ok()
            })
            .map(|boundary| {
                let rates = RATE_KEYS.map(|key| rate(&format!("{key}.above_context.{boundary}")));
                (boundary, rates)
            })
            .collect();
        Self {
            bare: RATE_KEYS.map(rate),
            above,
        }
    }

    /// `None` when a needed rate is unknown. `Some(0)` only when every needed rate is
    /// stated as zero: each other term rounds up to at least one.
    fn price(&self, counts: [u64; 4]) -> Option<u64> {
        let prompt: u128 = counts[..3].iter().copied().map(u128::from).sum();
        // As the Spending Tracker does: the rates above the last boundary that the prompt
        // passes hold for the whole request. A role without a rate there has no known price;
        // its bare rate would be too low. Cache writes count at the base rate of the band,
        // because usage has no TTL breakdown.
        let rates = self
            .above
            .iter()
            .rev()
            .find(|(boundary, _)| prompt > u128::from(**boundary))
            .map_or(self.bare, |(_, rates)| *rates);
        let mut total = 0u64;
        for (rate, count) in rates.into_iter().zip(counts) {
            if count > 0 {
                total = total.saturating_add(rate?.nanos(count));
            }
        }
        Some(total)
    }
}

fn token_counts(usage: StepUsage) -> Option<[u64; 4]> {
    // Reasoning is already part of output; the reasoning count is not another term.
    Some([
        usage.input_tokens?,
        usage.cached_input_tokens.unwrap_or(0),
        usage.cache_write_tokens.unwrap_or(0),
        usage.output_tokens?,
    ])
}

impl Catalog {
    async fn rates(&self, provider: &str, model: &str, budget: Duration) -> Option<Arc<Rates>> {
        let provider = super::catalog_provider(provider, model);
        let revision = {
            let state = self.state();
            if let Some(rates) = state.rates.get(provider).and_then(|rows| rows.get(model)) {
                return Some(Arc::clone(rates));
            }
            state.revision
        };
        let body = tool_call_body(
            "catalog.get",
            json!({"provider_id": provider, "model_id": model, "fact_prefixes": ["rate."]}),
        );
        let reply = tokio::time::timeout(budget, self.transport.request(body, budget))
            .await
            .ok()
            .and_then(Result::ok);
        let reply: CatalogGetResponse = self.catalog_answer(reply)?;
        let rates = Arc::new(Rates::from_facts(
            reply.models.get(&format!("{provider}/{model}")),
        ));
        let mut state = self.state();
        if !self.read_under(&mut state, reply.trust_id.as_deref())
            || !state.is_current_reply(revision, reply.catalog_version)
        {
            return None;
        }
        state.invalidate(Some(reply.catalog_version));
        state
            .rates
            .entry(provider.to_owned())
            .or_default()
            .insert(model.to_owned(), Arc::clone(&rates));
        Some(rates)
    }
}

impl Runner {
    /// Price the predecessor captured by the spend-check transaction. Call only once
    /// the transaction and session lock have been released, with the time still left
    /// in the shared pre-send budget. `None` means the price is unknown, `Some(0)` that
    /// the catalog states the step cost nothing.
    pub async fn price_held_step(&self, step: &HeldStepUsage, remaining: Duration) -> Option<u64> {
        let counts = token_counts(step.usage)?;
        if counts == [0; 4]
            || remaining.is_zero()
            || step.provider.is_empty()
            || step.model.is_empty()
        {
            return None;
        }
        self.effort_catalog
            .get()?
            .rates(&step.provider, &step.model, remaining)
            .await?
            .price(counts)
    }
}
