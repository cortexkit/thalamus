//! `generation.temperature` of a send (llm-runner contract 9.3.1): how much a model varies
//! its words. It holds for the run that the send starts, and for no other.
//!
//! The run keeps what its send asked for and, from its start, what the model catalog says
//! the run's model takes. Each harness puts [`Runner::run_temperature`] in the requests of
//! that run. A model that takes no temperature is sent none, and a value outside its range
//! is moved to the nearest end; neither refuses the send.
use super::{
    provider_names::OPENAI_PLATFORM, service_tier::ServiceTier, Refusal, RunRecord, Runner,
    SendRecord,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::BTreeMap;

pub(super) const FIELD: &str = "generation.temperature";
pub(super) const SUPPORTED: &str = "capability.temperature";
/// `limit.temperature_min` and `limit.temperature_max`.
pub(super) const BOUNDS: &str = "limit.temperature_";

/// The provider of the models that a ChatGPT sign-in serves. ChatGPT refuses every request that
/// names a temperature, also for a model that takes one with an API key, which is what the
/// catalog's fact is about.
const CHATGPT: &str = "openai";

/// What the catalog says of a model. A member it leaves out isn't known.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Range {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    supported: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    min: Option<f64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    max: Option<f64>,
}

impl Range {
    pub(super) fn from_catalog(row: Option<&BTreeMap<String, Value>>) -> Self {
        let fact = |name: &str| row.and_then(|row| row.get(name));
        let bound = |name: &str| {
            fact(&format!("{BOUNDS}{name}"))
                .and_then(Value::as_f64)
                .filter(|bound| bound.is_finite())
        };
        Self {
            supported: fact(SUPPORTED).and_then(Value::as_bool),
            min: bound("min"),
            max: bound("max"),
        }
    }
}

/// The temperature of one run.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Temperature {
    /// As the send named it, from 0 to 2.
    pub asked: f64,
    /// Fixed when the run starts.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) range: Option<Range>,
}

impl Temperature {
    /// What a request to a model of `provider` carries.
    fn sent(self, provider: Option<&str>) -> Option<f64> {
        if provider == Some(CHATGPT) {
            return None;
        }
        let range = self.range.unwrap_or_default();
        let takes = match range.supported {
            Some(takes) => takes,
            // Nearly every OpenAI model reasons, and one that does fails a request that
            // names a temperature. Without the catalog's word none is sent there.
            None => provider != Some(OPENAI_PLATFORM),
        };
        let (min, max) = match (range.min, range.max) {
            (Some(min), Some(max)) if min <= max => (min, max),
            // Every provider that takes a temperature takes one from 0 to 1.
            _ => (0.0, 1.0),
        };
        takes.then(|| self.asked.clamp(min, max))
    }
}

pub(super) fn starting(send: &SendRecord) -> Option<Temperature> {
    send.temperature
        .map(|asked| Temperature { asked, range: None })
}

/// What a send names for the requests of its own run alone.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(super) struct OwnTerms {
    pub temperature: Option<f64>,
    pub persistent: bool,
    /// Fast on an Anthropic API key, which Pi's extension has to announce in a header.
    pub fast_claude: bool,
    /// The message may wait until the plan's limit is over ([`super::plan_wait`]).
    pub waits_for_plan: bool,
    pub refuses_limit: bool,
}

impl OwnTerms {
    /// What live run `run` asks of its next request, for a host that is answered before it
    /// writes the request. A run that thinks has no temperature here: Claude takes none then.
    pub(super) fn of(run: &RunRecord) -> Self {
        Self {
            temperature: of(run).filter(|_| !thinks(run)),
            persistent: run.persistent,
            fast_claude: run.requested_tier == ServiceTier::Fast
                && run.model.as_ref().is_some_and(|model| {
                    super::provider_names::fleet_provider(&model.provider)
                        == super::provider_names::ANTHROPIC_PLATFORM
                }),
            waits_for_plan: false,
            refuses_limit: false,
        }
    }

    pub(super) fn parse(object: &serde_json::Map<String, Value>) -> Result<Self, Refusal> {
        Ok(Self {
            temperature: super::run_params::parse(object)?.temperature,
            persistent: super::persistent::requested(object),
            fast_claude: false,
            waits_for_plan: super::plan_wait::requested(object)?,
            refuses_limit: super::spend_limit::requested(object)?,
        })
    }

    /// Refuse a send that would join a run which doesn't have what it names. One that names
    /// nothing joins any run.
    pub(super) fn join(self, run: &RunRecord) -> Result<(), Refusal> {
        if !agrees(self.temperature, run.temperature.as_ref()) {
            return Err(Refusal::invalid(FIELD));
        }
        if self.persistent && !run.persistent {
            return Err(Refusal::invalid(super::persistent::FIELD));
        }
        Ok(())
    }
}

fn agrees(asked: Option<f64>, running: Option<&Temperature>) -> bool {
    asked.is_none_or(|asked| running.is_some_and(|running| running.asked == asked))
}

/// What a run fixed at its start and a send that joins it may name only unchanged.
#[derive(Clone, Copy, Debug, Default)]
pub(super) struct Terms {
    tier: ServiceTier,
    temperature: Option<Temperature>,
    persistent: bool,
}

impl Terms {
    pub(super) fn of(run: &super::read::RunMeta) -> Self {
        Self {
            tier: run.requested_tier,
            temperature: run.temperature,
            persistent: run.persistent,
        }
    }

    pub(super) fn of_record(run: &RunRecord) -> Self {
        Self {
            tier: run.requested_tier,
            temperature: run.temperature,
            persistent: run.persistent,
        }
    }

    pub(super) fn admit(&self, send: &SendRecord) -> bool {
        super::service_tier::may_join(send.requested_tier, self.tier)
            && agrees(send.temperature, self.temperature.as_ref())
            && (self.persistent || !send.persistent)
    }

    /// Whether `send` names anything that a run could disagree with.
    pub(super) fn named_by(send: &SendRecord) -> bool {
        send.requested_tier.is_some() || send.temperature.is_some() || send.persistent
    }
}

impl Runner {
    /// The temperature that each model request of run `run_id` carries, if it carries one.
    /// A request in which the model thinks before it answers may still have to leave it out;
    /// only the harness that writes the request can tell.
    pub fn run_temperature(&self, session_ref: &str, run_id: &str) -> Result<Option<f64>, Refusal> {
        Ok(self.store.read(session_ref, |tx| {
            Ok(tx.run_state::<RunRecord>(run_id)?.and_then(|run| of(&run)))
        })?)
    }
}

fn of(run: &RunRecord) -> Option<f64> {
    let provider = run.model.as_ref().map(|model| model.provider.as_str());
    run.temperature.filter(|_| !run.terminal())?.sent(provider)
}

fn thinks(run: &RunRecord) -> bool {
    run.model.as_ref().is_some_and(|model| {
        model.model.contains("claude")
            && model
                .variant
                .as_deref()
                .is_some_and(|variant| !matches!(variant, "" | "none" | "off" | "default"))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn range(facts: Value) -> Range {
        Range::from_catalog(Some(&serde_json::from_value(facts).unwrap()))
    }

    #[test]
    fn a_model_gets_the_nearest_temperature_that_it_takes() {
        for (facts, provider, asked, sent) in [
            (
                json!({"capability.temperature": true}),
                "google",
                1.5,
                Some(1.0),
            ),
            (
                json!({"capability.temperature": true, "limit.temperature_min": 0.0,
                    "limit.temperature_max": 2}),
                "google",
                1.5,
                Some(1.5),
            ),
            (
                json!({"limit.temperature_min": 0.5, "limit.temperature_max": 1.0}),
                "mistral",
                0.1,
                Some(0.5),
            ),
            // A model that reasons takes none.
            (
                json!({"capability.temperature": false}),
                "anthropic",
                0.2,
                None,
            ),
            // Not known: the range that every provider takes, but none for OpenAI.
            (json!({}), "anthropic", 1.7, Some(1.0)),
            (json!({}), "openai", 0.2, None),
            (json!({}), "openai-platform", 0.2, None),
            (
                json!({"capability.temperature": true}),
                "openai-platform",
                0.2,
                Some(0.2),
            ),
            // ChatGPT takes none, whatever the catalog says of the model.
            (json!({"capability.temperature": true}), "openai", 0.2, None),
            // Bounds that can't be right count as unknown.
            (
                json!({"limit.temperature_min": 2, "limit.temperature_max": 1}),
                "google",
                1.5,
                Some(1.0),
            ),
        ] {
            let temperature = Temperature {
                asked,
                range: Some(range(facts.clone())),
            };
            assert_eq!(temperature.sent(Some(provider)), sent, "{facts} {asked}");
        }
        let unread = Temperature {
            asked: 0.3,
            range: None,
        };
        assert_eq!(unread.sent(None), Some(0.3));
    }
}
