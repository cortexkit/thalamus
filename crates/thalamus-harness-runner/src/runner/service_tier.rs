//! Admission and durable run settings for provider service levels.
use super::provider_names::{fleet_provider, ANTHROPIC_PLATFORM, OPENAI_PLATFORM};
use super::{host, Refusal, RunRecord, Runner, SessionRecord};
use crate::management::OpenModel;
use cortexkit_role_llm_runner::{
    capabilities,
    describe::RoleDescribe,
    errors,
    service_tier::{self, ProviderServiceTiers, Served, Support, TierProblem},
};
use serde_json::{Map, Value};
use thalamus_harness::ledger::RunModel;

pub(super) use service_tier::ServiceTier;

/// Declare the supported harnesses' speed levels in `role.describe`.
const DECLARE_SERVICE_TIER: bool = true;

pub(super) fn enabled() -> bool {
    #[cfg(feature = "test-support")]
    match std::env::var_os("THALAMUS_TEST_SERVICE_TIER").as_deref() {
        Some(value) if value == "0" => return false,
        Some(value) if value == "1" => return true,
        _ => {}
    }
    DECLARE_SERVICE_TIER
}

const CHATGPT_WIRE: &str = "openai.chatgpt_responses";

/// The speeds that the two harnesses' plugins can put in a request, by the account's provider
/// and its wire. AI Model Routing asks for one only where Model Catalog has a price for it. A
/// Claude subscription has none.
fn by_provider() -> ProviderServiceTiers {
    use ServiceTier::{Fast, Ultrafast};
    [
        ("openai", CHATGPT_WIRE, vec![Fast, Ultrafast]),
        (OPENAI_PLATFORM, "openai.responses", vec![Fast, Ultrafast]),
        (ANTHROPIC_PLATFORM, "anthropic.messages", vec![Fast]),
    ]
    .into_iter()
    .map(|(provider, wire, levels)| {
        let support = Support::new(levels, Served::Unknown);
        (provider.into(), [(wire.into(), support)].into())
    })
    .collect()
}

/// Whether a plugin that asks for an account of `provider` can put a speed in its request.
pub(super) fn has_levels(provider: &str) -> bool {
    ["openai", OPENAI_PLATFORM, ANTHROPIC_PLATFORM].contains(&provider)
}

/// `tier` for a run on `model` of the account provider `provider` over `wire`, when the
/// harness's description offers it there.
pub(super) fn check(
    tier: ServiceTier,
    provider: &str,
    wire: Option<&str>,
    describe: &RoleDescribe,
) -> Result<ServiceTier, Refusal> {
    let provider = fleet_provider(provider);
    let wire = wire.unwrap_or_default();
    service_tier::check_send_for_provider(Some(tier), None, provider, wire, describe)
        .map_err(refusal)
}

pub(super) fn describe(
    mut description: RoleDescribe,
    harness: &str,
    enabled: bool,
) -> RoleDescribe {
    if enabled && matches!(harness, host::OPENCODE2 | host::PI) {
        description
            .capabilities
            .push(capabilities::SERVICE_TIER.into());
        // A reader that doesn't know the list by provider knows of the ChatGPT sign-in alone.
        let by_provider = by_provider();
        description = description
            .with_service_tiers(by_provider["openai"].clone())
            .with_service_tiers_by_provider(by_provider);
    }
    description
}

fn refusal(problem: TierProblem) -> Refusal {
    Refusal::new(
        errors::INVALID_PARAMS,
        problem.reason(),
        Some(problem.detail()),
    )
}

pub(super) fn parse(object: &Map<String, Value>) -> Result<Option<ServiceTier>, Refusal> {
    service_tier::parse_request(object.get("service_tier")).map_err(refusal)
}

pub(super) fn require_declared(
    tier: Option<ServiceTier>,
    describe: &RoleDescribe,
) -> Result<(), Refusal> {
    if !service_tier::is_standard_or_absent(&tier) && !describe.declares(capabilities::SERVICE_TIER)
    {
        return Err(refusal(TierProblem::UnsupportedTier));
    }
    Ok(())
}

pub(super) fn joining(
    tier: Option<ServiceTier>,
    running: ServiceTier,
) -> Result<ServiceTier, Refusal> {
    if !may_join(tier, running) {
        return Err(refusal(TierProblem::RunTierFixed));
    }
    Ok(running)
}

pub(super) fn may_join(request: Option<ServiceTier>, running: ServiceTier) -> bool {
    request.is_none_or(|tier| tier == running)
}

pub(super) fn has_joining_mode(order: Option<&super::delivery::OrderedSend>) -> bool {
    use cortexkit_role_llm_runner::delivery_order::Mode;
    order.is_some_and(|order| order.modes.iter().any(|mode| *mode != Mode::IdleStart))
}

pub(super) fn starting(send: &super::SendRecord, session: &SessionRecord) -> ServiceTier {
    send.requested_tier
        .unwrap_or_else(|| session.head_selection.default_tier())
}

impl Runner {
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn check_launched_tier(
        &self,
        reference: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        harness: &str,
        host: &std::sync::Arc<dyn host::Host>,
        key: &str,
        launch: &host::Launch,
        launched: &host::Launched,
        tier: ServiceTier,
    ) -> Result<(), Refusal> {
        let checked = async {
            let model = launched
                .model
                .as_ref()
                .or(launch.model.as_ref())
                .ok_or_else(|| refusal(TierProblem::UnsupportedTier))?;
            let route = self
                .session_io_host(
                    reference,
                    guard,
                    host.launched_model_route(key, launched, model, &launch.project_root),
                )
                .await?
                .map_err(super::head_selection::models_unknown)?;
            let describe = self.delivery_describe(harness);
            check(tier, &model.provider, route.as_deref(), &describe)?;
            Ok(())
        }
        .await;
        if checked.is_err() {
            self.abandon_launch(reference, guard, host, key, launched)
                .await;
        }
        checked
    }
    /// Record the chosen level before giving it to the host. A cached admission has no
    /// new tier answer; it uses the one already fixed for the run.
    pub(super) fn freeze_applied_tier(
        &self,
        session: &str,
        run: &RunRecord,
        chosen: Option<ServiceTier>,
    ) -> Result<Option<ServiceTier>, &'static str> {
        let Some(chosen) = chosen else {
            return Ok(run.applied_tier);
        };
        if let Some(applied) = run.applied_tier {
            return (applied == chosen)
                .then_some(Some(applied))
                .ok_or("run_tier_fixed");
        }
        self.store
            .write(session, |tx| {
                let Some(mut current) = tx.run_state::<RunRecord>(&run.run_id)? else {
                    return Ok(Err("run_ended"));
                };
                if current.terminal() || current.cancel_requested {
                    return Ok(Err("run_ended"));
                }
                if let Some(applied) = current.applied_tier {
                    return Ok((applied == chosen)
                        .then_some(Some(applied))
                        .ok_or("run_tier_fixed"));
                }
                current.applied_tier = Some(chosen);
                tx.put_run_state(&run.run_id, &current)?;
                Ok(Ok(Some(chosen)))
            })
            .map_err(|_| "store")?
    }

    /// Resolve a non-standard level against the model that will actually serve this run.
    /// Standard needs no additional host lookup.
    pub(super) async fn check_start_tier(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        harness: &str,
        directory: &str,
        model: Option<&OpenModel>,
        tier: ServiceTier,
    ) -> Result<ServiceTier, Refusal> {
        if tier.is_standard() {
            return Ok(tier);
        }
        let host = self.host_for_harness(harness)?;
        let configured;
        let model = match model {
            Some(model) => model,
            None => {
                configured = host
                    .configured_model()
                    .ok_or_else(|| refusal(TierProblem::UnsupportedTier))?;
                &configured
            }
        };
        let wire = self
            .session_io_host(session_ref, guard, host.model_route(model, directory))
            .await?
            .map_err(super::head_selection::models_unknown)?;
        let describe = self.delivery_describe(harness);
        check(tier, &model.provider, wire.as_deref(), &describe)
    }

    pub(super) async fn check_follow_tier(
        &self,
        session_ref: &str,
        guard: &mut Option<super::session_lock::SessionGuard>,
        session: &SessionRecord,
        model: Option<&RunModel>,
        requested: Option<ServiceTier>,
    ) -> Result<ServiceTier, Refusal> {
        let tier = requested.unwrap_or_else(|| session.head_selection.default_tier());
        let model = model.map(|model| OpenModel {
            provider: model.provider.clone(),
            id: model.model.clone(),
        });
        self.check_start_tier(
            session_ref,
            guard,
            &session.harness,
            &session.launch.project_root,
            model
                .as_ref()
                .or(session.host_model.as_ref())
                .or(session.launch.model.as_ref()),
            tier,
        )
        .await
    }
}

/// Only levels the runner puts on the provider wire appear in usage records.
pub(super) fn applied(tier: ServiceTier) -> Option<&'static str> {
    (!tier.is_standard()).then(|| tier.as_str())
}

/// Compaction conditions name the actual setting of the account's `provider`, not the runner
/// level.
pub(super) fn provider_value(tier: ServiceTier, provider: &str) -> Option<&'static str> {
    match tier {
        ServiceTier::Fast if fleet_provider(provider) == ANTHROPIC_PLATFORM => Some("fast"),
        ServiceTier::Fast => Some("priority"),
        ServiceTier::Ultrafast => Some("ultrafast"),
        _ => None,
    }
}

/// The `provider_code` of a run that ended because its account may not use the chosen speed.
/// Model Runner uses the same.
const UNAVAILABLE: &str = "service_tier_unavailable";

/// Whether the provider refused the speed of a run at `tier` and not the request as such, by
/// the words of its error. An overload, a refused key and any other status say nothing of it.
fn refuses(error: &Value, tier: ServiceTier) -> bool {
    let words = error["message"].as_str().unwrap_or_default();
    let words = words.to_ascii_lowercase();
    let names = |words_of: &[&str]| words_of.iter().any(|name| words.contains(name));
    match error["status"].as_u64() {
        // Anthropic answers so when an account without credit asks for its fast mode. Its
        // ordinary limit has the same status and is worth another try.
        Some(429) => names(&["fast mode"]) && names(&["credits", "required"]),
        Some(400 | 403 | 404 | 422) => {
            names(&["service_tier", "service tier", "priority processing"])
                || names(&["fast mode", "fast-mode", "speed"])
                || tier == ServiceTier::Ultrafast
                    && names(&["ultrafast mode", "ultrafast processing"])
        }
        _ => false,
    }
}

/// Say on `run`'s error that its speed was refused, in the provider's own words. Nobody can
/// sign in again or wait for that; another speed or another account helps.
pub(super) fn name_refusal(run: &mut RunRecord) -> bool {
    let tier = run.applied_tier.unwrap_or_default();
    let Some(error) = run.error.as_mut() else {
        return false;
    };
    if tier.is_standard() || !refuses(error, tier) {
        return false;
    }
    error["class"] = "permanent".into();
    error["provider_code"] = UNAVAILABLE.into();
    true
}

pub(super) fn run_usage(
    mut usage: cortexkit_role_llm_runner::run::RunUsage,
    tier: ServiceTier,
) -> cortexkit_role_llm_runner::run::RunUsage {
    usage.service_tier_applied = applied(tier).map(str::to_owned);
    usage
}

#[cfg(test)]
mod tests;

#[cfg(test)]
pub(super) fn capture(name: &str, sample: &Value) {
    if let Some(directory) = std::env::var_os("THALAMUS_TEST_SPEED_CAPTURE") {
        let directory = std::path::Path::new(&directory);
        std::fs::create_dir_all(directory).unwrap();
        let file = directory.join(format!("{name}.json"));
        std::fs::write(
            file,
            format!("{}\n", serde_json::to_string_pretty(sample).unwrap()),
        )
        .unwrap();
    }
}
