//! Session cache policy (llm-runner `cache_policy`, contract §9.3.5) on a host whose auth
//! plugins write the provider request: OpenCode 2 and hosted Pi heads, through the routing
//! accessor their plugin or extension installs (`opencode2-plugin/thalamus/routing.ts`,
//! `pi-extension/thalamus/head/routing.ts`).
//!
//! The runner never caches or warms anything itself. It takes the caller's request, keeps
//! it fixed for each run, hands it to the auth plugin, and keeps the clock the plugin's
//! reports move:
//!
//! - **The request.** A plan carries it as `plan.cache`; a session without a plan may
//!   carry a top-level `cache` on its creating send only. Both are checked before anything
//!   is written ([`check_plan`], [`check_send`]): the contract's shape checks, then the
//!   zone of `hours.tz` against the IANA database bundled into this build. The session
//!   keeps the latest accepted request in its frozen members under [`FIELD`]: a refresh
//!   replaces it at once, and a run takes the value in effect when it starts
//!   (`RunRecord::cache`), so a refresh reaches the next run and never one in progress.
//! - **The step answer.** Each model request's answer lists, as `cache`, the request its
//!   run renders under, with `keep_warm` always stated ([`Runner::answer_cache`]); so does
//!   the answer at a run's start, which a run's first request that goes out without
//!   asking relies on ([`Runner::answer_run_cache`]). The
//!   answer is `null`, meaning "use the plugin's own settings", for a run whose plan
//!   carried no request and for a provider the configuration doesn't list. The plugin
//!   hands the answer to the auth plugin through the routing handle's `cache()`.
//! - **The reports.** The auth plugin reports through the handle's `report`:
//!   `{kind: "cache_touch", at, ttl_ms, source}` when a provider answer (`response`) or a
//!   keep-warm request (`warm`) touched the cache, with the lifetime the provider applied
//!   in milliseconds or `"implicit"`; and `{kind: "cache_warm_stopped", at, reason}`.
//!   The newest touch sets the session's expiry clock (`at + ttl_ms`), and the newest stop
//!   is kept beside it ([`Facts`]). Both live in memory only: after a module start the
//!   clock is unknown until the next touch, and a session that ends or expires drops
//!   them. A warm touch moves only that clock. It is never a step, a notice or usage, and
//!   never moves `last_prompt_tokens`, all of which come from the requests the host
//!   stores. The clock is how a step proves `cache_expired` to the session's compaction
//!   provider ([`Runner::cache_expired`], `neutral::rides`).
//! - **Declaring.** A harness declares the group only while its configuration names at
//!   least one provider whose auth plugin reads `cache()`: `opencode2.hosts.cache_policy`
//!   for OpenCode 2, `pi.hosted_heads.cache_policy` for Pi. Without it, `plan.cache` and a
//!   top-level `cache` are refused by name, as before, and every answer's `cache` is
//!   `null`. Claude Code declares it for Anthropic whenever its host runs: its gateway
//!   writes each request itself, applies the run's lifetime to the request's cache markers
//!   and reports the touches (`claude_code::gateway::render::apply_cache_ttl`).
use super::*;
use cortexkit_role_llm_runner::cache::{self, Cache, ErrorBody, KeepWarm, Report, Ttl, Warming};

/// The send member and the frozen session member holding the latest accepted request.
pub(crate) const FIELD: &str = "cache";

/// What a harness declares of the cache policy: the `cache_policy` group, and the
/// `cache_tool_waits` flag beside it, which lets a policy ask for `keep_warm: tool_waits`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Declared {
    pub group: bool,
    pub tool_waits: bool,
}

/// The lifetime the Claude Code gateway gives a request's cache markers under the run's
/// cache request `ttl`: an hour for `long`, none for `none`, and Claude Code's own
/// 5 minutes for `short`, no request, or a lifetime this build doesn't know. The step
/// hint reports it and the gateway's warming schedules by it, so both read it here.
pub fn claude_code_marker_ttl_ms(ttl: Option<Ttl>) -> Option<u64> {
    match ttl {
        Some(Ttl::Long) => Some(3_600_000),
        Some(Ttl::None) => None,
        _ => Some(300_000),
    }
}

/// The report kinds the auth plugin sends about the session's prompt cache.
pub(crate) mod kinds {
    pub const TOUCH: &str = "cache_touch";
    pub const WARM_STOPPED: &str = "cache_warm_stopped";
}

/// The longest stop reason kept, in bytes. The contract names short reasons
/// (`cost-cap`, `count-cap`, `outside-hours`, ...), and any reason is recorded as given,
/// but a report can't make the module hold an arbitrarily long string: a longer one is
/// cut.
const MAX_REASON_BYTES: usize = 256;

/// What the runner keeps in memory for cache policy: per harness, the providers whose auth
/// plugin reads the request, and each session's newest cache facts.
#[derive(Default)]
pub(crate) struct State {
    /// The providers each harness's configuration names, by harness. Any at all declares
    /// the group for that harness's sessions.
    providers: std::sync::RwLock<BTreeMap<String, Vec<String>>>,
    /// The harnesses whose warming honours `keep_warm: "tool_waits"`, among those that
    /// declare the group: they declare `cache_tool_waits` too.
    tool_waits: std::sync::RwLock<std::collections::BTreeSet<String>>,
    sessions: Mutex<BTreeMap<String, Facts>>,
}

/// A session's cache facts since this module started.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Facts {
    /// The newest touch, by its `at`.
    pub touch: Option<Touch>,
    /// The newest time warming stopped, by its `at`.
    pub stopped: Option<Stop>,
    /// The latest Claude Code request handed upstream. Warm requests do not count.
    last_real_request_at: Option<u64>,
}

impl Facts {
    fn current_stop(&self) -> Option<&Stop> {
        self.stopped
            .as_ref()
            .filter(|stop| self.last_real_request_at.is_none_or(|at| stop.at > at))
    }

    /// When the session's cache expires by the newest touch: `None` while that is unknown
    /// (no touch since this module started) or the provider caches without a stated
    /// lifetime. Which model's cache that is decides [`Runner::cache_expired`].
    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn expires_at(&self) -> Option<u64> {
        self.touch.as_ref().and_then(Touch::expires_at)
    }
}

impl State {
    /// Claude Code's gateway applies the run's policy; the touch clock is not the
    /// request's lifetime and a warm touch does not restart warming.
    pub(super) fn claude_code_step_report(
        &self,
        session_ref: &str,
        request: Option<&Cache>,
    ) -> Option<Report> {
        // A run that asks for no cache markers (`ttl: none`) reports no cache at all; a run
        // that names no lifetime gets Claude Code's own 5-minute markers.
        let mut report = Report::explicit(claude_code_marker_ttl_ms(
            request.and_then(|cache| cache.ttl),
        )?);
        // A report always says whether warming is on for the session: on while the run's
        // request asks for it and the gateway hasn't stopped, off (with no reason) when it
        // asks for none.
        report.warming = Some(
            if request.is_some_and(|cache| cache.keep_warm() != KeepWarm::Off) {
                let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
                match sessions.get(session_ref).and_then(Facts::current_stop) {
                    Some(stop) => Warming::stopped(stop.reason.clone()),
                    None => Warming::new(true),
                }
            } else {
                Warming::new(false)
            },
        );
        // Stop reports accept arbitrary reasons, but the hint contract only accepts
        // its listed reasons. Keep the known off state without an unrecognized reason.
        if report.check() == Err("cache.warming.stop_reason") {
            report.warming.as_mut()?.stop_reason = None;
        }
        report.check().ok()?;
        Some(report)
    }
}

/// One cache touch the auth plugin reported.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Touch {
    /// Epoch milliseconds: when the provider's answer arrived, or the warm was answered.
    pub at: u64,
    pub lifetime: Lifetime,
    pub source: Source,
    /// The model serving the session when the touch arrived ([`Runner::serving_model`]).
    /// A prompt cache belongs to one model, so the touch dates only that model's cache.
    pub model: Option<thalamus_harness::ledger::RunModel>,
}

impl Touch {
    pub fn expires_at(&self) -> Option<u64> {
        match self.lifetime {
            Lifetime::Ms(ms) => Some(self.at.saturating_add(ms)),
            Lifetime::Implicit => None,
        }
    }
}

/// The lifetime a provider applied to a touch.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Lifetime {
    Ms(u64),
    /// The provider caches without a stated lifetime.
    Implicit,
}

/// What touched the cache.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Source {
    /// A real model request.
    Response,
    /// A keep-warm request.
    Warm,
}

/// Warming stopped, with the auth plugin's reason truncated at a UTF-8 character
/// boundary if it exceeds [`MAX_REASON_BYTES`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Stop {
    pub at: u64,
    pub reason: String,
}

/// A request's refusal from the contract's checks, as the runner's refusal.
fn refusal(body: ErrorBody) -> Refusal {
    Refusal::new(&body.code, &body.message, Some(body.detail))
}

/// Refuses `hours.tz` when it names no zone in the IANA database bundled into this build,
/// naming `field`. The contract leaves zone recognition to the runner; the bundled copy
/// answers the same on every platform the module runs on.
fn check_zone(cache: &Cache, field: &str) -> Result<(), Refusal> {
    let Some(hours) = &cache.hours else {
        return Ok(());
    };
    if jiff::tz::db().get(&hours.tz).is_err() {
        return Err(Refusal::new(
            errors::INVALID_PARAMS,
            "hours.tz names no IANA time zone this runner knows",
            Some(json!({ "field": field })),
        ));
    }
    Ok(())
}

/// Refuses `keep_warm: tool_waits` on a harness that doesn't declare `cache_tool_waits`:
/// a runner without the flag doesn't know the mode, so the policy is refused before
/// acceptance as any undecodable `cache` is, naming `field`.
fn check_mode(cache: &Cache, tool_waits: bool, field: &str) -> Result<(), Refusal> {
    if cache.keep_warm() == KeepWarm::ToolWaits && !tool_waits {
        return Err(Refusal::new(
            errors::INVALID_PARAMS,
            "keep_warm tool_waits needs a runner declaring cache_tool_waits for this harness",
            Some(json!({ "field": field })),
        ));
    }
    Ok(())
}

/// Decodes and checks a plan's `cache` before the plan is accepted, on a runner declaring
/// the group: `Ok(None)` when the plan carries none. `tool_waits` is whether the
/// session's harness declares `cache_tool_waits`.
pub(crate) fn check_plan(
    plan: &Map<String, Value>,
    tool_waits: bool,
) -> Result<Option<Cache>, Refusal> {
    let cache = cache::check_plan(plan).map_err(refusal)?;
    if let Some(cache) = &cache {
        check_mode(cache, tool_waits, "plan.cache")?;
        check_zone(cache, "plan.cache.hours.tz")?;
    }
    Ok(cache)
}

/// Decodes and checks a send's top-level `cache` before anything is written, on a runner
/// declaring the group: `Ok(None)` when the send carries none. `creating` is whether the
/// send creates the session. Only a planless session's creating send may carry it: a
/// send beside a plan, and any later send, are refused naming `cache` even when the value
/// is unchanged. `tool_waits` is whether the session's harness declares
/// `cache_tool_waits`.
pub(crate) fn check_send(
    object: &Map<String, Value>,
    creating: bool,
    tool_waits: bool,
) -> Result<Option<Cache>, Refusal> {
    let Some(value) = object.get(FIELD) else {
        return Ok(None);
    };
    if object.get("plan").is_some_and(|plan| !plan.is_null()) {
        return Err(Refusal::new(
            errors::INVALID_PARAMS,
            "a send with a plan carries its cache policy as plan.cache",
            Some(json!({ "field": FIELD })),
        ));
    }
    if !creating {
        return Err(Refusal::new(
            errors::INVALID_PARAMS,
            "cache is fixed by the session's creating send; later sends omit it",
            Some(json!({ "field": FIELD })),
        ));
    }
    let cache = cache::check_send_value(value).map_err(refusal)?;
    check_mode(&cache, tool_waits, FIELD)?;
    check_zone(&cache, "cache.hours.tz")?;
    Ok(Some(cache))
}

/// The latest accepted request kept in a session's frozen members, if any.
pub(crate) fn of_frozen(frozen: &Map<String, Value>) -> Option<Cache> {
    serde_json::from_value(frozen.get(FIELD)?.clone()).ok()
}

/// Makes `cache` the latest accepted request in a session's frozen members, or removes
/// it: a plan without `cache` leaves the session on the runner's defaults.
pub(crate) fn accept(frozen: &mut Map<String, Value>, cache: Option<&Cache>) {
    match cache.and_then(|cache| serde_json::to_value(cache).ok()) {
        Some(value) => {
            frozen.insert(FIELD.to_owned(), value);
        }
        None => {
            frozen.remove(FIELD);
        }
    }
}

/// A touch report's members, or `None` when one is missing or malformed: `at` a whole
/// number of milliseconds, `ttl_ms` a number of milliseconds (a fraction is dropped) or
/// `"implicit"`, and `source` `response` or `warm`.
fn touch_of(report: &Value) -> Option<Touch> {
    let at = report["at"].as_u64()?;
    let lifetime = match &report["ttl_ms"] {
        Value::String(text) if text == "implicit" => Lifetime::Implicit,
        value => Lifetime::Ms(value.as_u64().or_else(|| {
            value
                .as_f64()
                .filter(|ms| ms.is_finite() && *ms >= 0.0)
                .map(|ms| ms as u64)
        })?),
    };
    let source = match report["source"].as_str()? {
        "response" => Source::Response,
        "warm" => Source::Warm,
        _ => return None,
    };
    // The serving model is the runner's to fill in when it takes the report.
    Some(Touch {
        at,
        lifetime,
        source,
        model: None,
    })
}

/// A stop report's members, or `None` when one is missing or malformed. The reason is
/// kept as given, cut to [`MAX_REASON_BYTES`].
fn stop_of(report: &Value) -> Option<Stop> {
    let at = report["at"].as_u64()?;
    let reason = report["reason"].as_str()?;
    let mut end = reason.len().min(MAX_REASON_BYTES);
    while !reason.is_char_boundary(end) {
        end -= 1;
    }
    Some(Stop {
        at,
        reason: reason[..end].to_owned(),
    })
}

impl Runner {
    /// Takes the providers `harness`'s configuration names as ones whose auth plugin reads
    /// the request.
    pub fn declare_cache_policy(&self, harness: &str, providers: &[String]) {
        self.store
            .cache_policy
            .providers
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(harness.to_owned(), providers.to_vec());
    }

    /// Whether sessions on `harness` take a cache policy: while its configuration names a
    /// provider whose auth plugin reads it.
    pub(crate) fn declares_cache_policy(&self, harness: &str) -> bool {
        self.store
            .cache_policy
            .providers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(harness)
            .is_some_and(|providers| !providers.is_empty())
    }

    /// Takes `harness` as one whose warming keeps a cache warm only while a run waits on
    /// its tool calls (`keep_warm: "tool_waits"`), declared beside `cache_policy`.
    pub fn declare_cache_tool_waits(&self, harness: &str) {
        self.store
            .cache_policy
            .tool_waits
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .insert(harness.to_owned());
    }

    /// Whether sessions on `harness` may ask for `keep_warm: "tool_waits"`: it declares
    /// `cache_policy` and its warming honours the mode.
    pub(crate) fn declares_cache_tool_waits(&self, harness: &str) -> bool {
        self.declares_cache_policy(harness)
            && self
                .store
                .cache_policy
                .tool_waits
                .read()
                .unwrap_or_else(|p| p.into_inner())
                .contains(harness)
    }

    /// What `harness` declares of the cache policy, for the checks before a plan or a
    /// send is accepted.
    pub(crate) fn cache_declared(&self, harness: &str) -> Declared {
        Declared {
            group: self.declares_cache_policy(harness),
            tool_waits: self.declares_cache_tool_waits(harness),
        }
    }

    /// Whether the configuration lists `provider` as one whose auth plugin, in a session on
    /// `harness`, reads the session's request and reports its cache touches. Only then does
    /// a model request to it get the request, and only then can the runner's clock prove
    /// its cache expired. On Claude Code the gateway does both itself.
    pub(crate) fn lists_cache_provider(&self, harness: &str, provider: &str) -> bool {
        let provider = self.served_provider(provider);
        self.store
            .cache_policy
            .providers
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .get(harness)
            .is_some_and(|providers| providers.contains(&provider))
    }

    /// Whether the session's clock proves its prompt cache expired by `now_ms` (rule RD3
    /// of the compaction contract): a touch arrived since this module started, the newest
    /// one states its lifetime, that lifetime has passed, and the model serving the
    /// session now is the one it touched. An unknown clock, an `implicit` lifetime, and a
    /// touch on another model prove nothing: after a model change the clock reads as
    /// unknown until a touch on the model now serving. Warming that stopped leaves the
    /// expiry at the last touch plus its lifetime, which is where the clock already stands.
    pub(crate) fn cache_expired(&self, session_ref: &str, now_ms: u64) -> bool {
        let Some(touch) = self.cache_facts(session_ref).and_then(|facts| facts.touch) else {
            return false;
        };
        if touch
            .expires_at()
            .is_none_or(|expires_at| now_ms <= expires_at)
        {
            return false;
        }
        let serving = self.serving_model(session_ref);
        if touch.model == serving {
            return true;
        }
        let (Some(touched), Some(serving)) = (touch.model, serving) else {
            return false;
        };
        // OpenCode 2 stores an omitted variant as `default` but reports it to the
        // runner as absent. Either spelling identifies the same selection.
        touched.provider == serving.provider
            && touched.model == serving.model
            && matches!(
                (touched.variant.as_deref(), serving.variant.as_deref()),
                (Some("default"), None) | (None, Some("default"))
            )
            && self
                .store
                .snapshot(session_ref, |tx| {
                    tx.session_projection::<(String, serde::de::IgnoredAny)>(&[
                        "$.harness",
                        "$.lineage",
                    ])
                })
                .is_ok_and(|session| session.is_some_and(|(harness, _)| harness == host::OPENCODE2))
    }

    /// The model serving the session's model requests now: its active run's, else the
    /// session's head selection, `None` when neither names one.
    fn serving_model(&self, session_ref: &str) -> Option<thalamus_harness::ledger::RunModel> {
        let runs: Vec<RunRecord> = self.store.snapshot(session_ref, |tx| tx.live_runs()).ok()?;
        if let Some(model) = runs
            .into_iter()
            .rev()
            .find(|run| run.state == "active")
            .and_then(|run| run.model)
        {
            return Some(model);
        }
        // Only the head selection, not the whole record: this is asked for every settled
        // tool call of a session whose cache was touched.
        self.store
            .snapshot(session_ref, |tx| {
                tx.session_projection::<(Option<super::head_selection::Choice>, serde::de::IgnoredAny)>(
                    &["$.head_selection.current", "$.lineage"],
                )
            })
            .ok()
            .flatten()
            .and_then(|(current, _)| current.map(|choice| choice.run_model()))
    }

    /// Drops the session's cache facts, once it ended or expired: no later request can
    /// touch its cache, and the map holds only sessions that may still run.
    pub(crate) fn forget_cache_facts(&self, session_ref: &str) {
        self.store
            .cache_policy
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(session_ref);
    }

    /// `harness`'s `role.describe`, with `cache_policy` among its capabilities while the
    /// group is declared for it, and `cache_tool_waits` beside it while that is.
    pub(crate) fn describe_cache_policy(&self, harness: &str, mut describe: Value) -> Value {
        if self.declares_cache_policy(harness) {
            if let Some(capabilities) = describe["capabilities"].as_array_mut() {
                capabilities.push(json!(cortexkit_role_llm_runner::capabilities::CACHE_POLICY));
                if self.declares_cache_tool_waits(harness) {
                    capabilities.push(json!(
                        cortexkit_role_llm_runner::capabilities::CACHE_TOOL_WAITS
                    ));
                }
            }
        }
        describe
    }

    /// The request a model request of the session renders under: its active run's, fixed
    /// when the run started. A request whose run the runner hasn't recorded yet (a turn
    /// the person typed into the host) takes the session's latest accepted request, which
    /// is what a run starting then would take.
    pub fn request_cache(&self, session_ref: &str) -> Result<Option<Cache>, Error> {
        let runs: Vec<RunRecord> = self.store.snapshot(session_ref, |tx| tx.live_runs())?;
        if let Some(run) = runs.into_iter().rev().find(|run| run.state == "active") {
            return Ok(run.cache);
        }
        Ok(self
            .session(session_ref)
            .map_err(|r| r.message)?
            .and_then(|session| of_frozen(&session.frozen)))
    }

    /// Puts the request a model request to `provider` renders under in its answer, as
    /// `cache`, with `keep_warm` stated even where the request left it out, since the
    /// contract reads an omitted mode as `off`. A run whose plan carried no cache request
    /// answers `null`, as does a provider the configuration doesn't list: the auth plugin
    /// then keeps its own settings. The runner itself still warms nothing for such a run;
    /// `null` only leaves the plugin's own choice in place, which core relies on for
    /// sessions it created before it sent cache requests, and for runners and harnesses
    /// that don't declare the group.
    pub fn answer_cache(
        &self,
        session_ref: &str,
        harness: &str,
        provider: Option<&str>,
        answer: &mut Value,
    ) -> Result<(), Error> {
        let listed = provider.is_some_and(|provider| self.lists_cache_provider(harness, provider));
        if self.held(session_ref) {
            // A null policy would let the plugin keep warming on its own settings.
            answer[FIELD] = match listed
                .then(|| self.request_cache(session_ref))
                .transpose()?
                .flatten()
            {
                Some(mut cache) => {
                    cache.keep_warm = Some(KeepWarm::Off);
                    serde_json::to_value(cache)?
                }
                None => json!({"keep_warm": "off"}),
            };
            return Ok(());
        }
        answer[FIELD] = match listed
            .then(|| self.request_cache(session_ref))
            .transpose()?
        {
            Some(Some(mut cache)) => {
                cache.keep_warm = Some(cache.keep_warm());
                serde_json::to_value(cache)?
            }
            _ => Value::Null,
        };
        Ok(())
    }

    /// [`Runner::answer_cache`] for an answer at a run's start, which names no request:
    /// the provider is the one of the model serving the session, or, before any run has
    /// named one, the model the session was launched with. A run's first request that goes
    /// out without asking renders under the policy this answer lists, so a refresh that
    /// changed only the policy reaches that run from its first request.
    pub fn answer_run_cache(
        &self,
        session_ref: &str,
        harness: &str,
        answer: &mut Value,
    ) -> Result<(), Error> {
        let provider = match self.serving_model(session_ref) {
            Some(model) => Some(model.provider),
            None => self
                .session(session_ref)
                .map_err(|r| r.message)?
                .and_then(|session| session.launch.model.map(|model| model.provider)),
        };
        self.answer_cache(session_ref, harness, provider.as_deref(), answer)
    }

    /// The session's cache facts since this module started, if any were observed.
    pub fn cache_facts(&self, session_ref: &str) -> Option<Facts> {
        self.store
            .cache_policy
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
    }

    /// A real Claude Code request restarts warming even if its answer never touches the
    /// cache. Record the handoff independently of the response and warm-touch clock.
    pub fn claude_code_request_started(&self, session_ref: &str) {
        let at = Some(self.now());
        let mut sessions = self
            .store
            .cache_policy
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let facts = sessions.entry(session_ref.to_owned()).or_default();
        facts.last_real_request_at = facts.last_real_request_at.max(at);
    }

    /// Takes a cache report from the session's auth plugin, and says whether it was one.
    /// Any other report is left to the caller. A malformed one is dropped. Only the newest
    /// touch and the newest stop are kept, so a touch the plugin's bridge sends again after
    /// a newer one arrived changes nothing.
    pub fn take_cache_report(&self, session_ref: &str, report: &Value) -> bool {
        match report["kind"].as_str() {
            Some(kinds::TOUCH) => {
                let Some(mut touch) = touch_of(report) else {
                    tracing::debug!(target: "runner", session = %session_ref,
                        "a malformed cache_touch report was dropped");
                    return true;
                };
                // A zero lifetime means the request carried no cache markers. It did
                // not touch the cache and says nothing about the previous touch.
                if touch.lifetime == Lifetime::Ms(0) {
                    return true;
                }
                touch.model = self.serving_model(session_ref);
                let mut sessions = self
                    .store
                    .cache_policy
                    .sessions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let facts = sessions.entry(session_ref.to_owned()).or_default();
                if facts
                    .touch
                    .as_ref()
                    .is_none_or(|newest| newest.at <= touch.at)
                {
                    tracing::debug!(target: "runner", session = %session_ref, at = touch.at,
                        expires_at = ?touch.expires_at(), source = ?touch.source,
                        "the session's prompt cache was touched");
                    facts.touch = Some(touch);
                }
                true
            }
            Some(kinds::WARM_STOPPED) => {
                let Some(stop) = stop_of(report) else {
                    tracing::debug!(target: "runner", session = %session_ref,
                        "a malformed cache_warm_stopped report was dropped");
                    return true;
                };
                let mut sessions = self
                    .store
                    .cache_policy
                    .sessions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let facts = sessions.entry(session_ref.to_owned()).or_default();
                if facts
                    .stopped
                    .as_ref()
                    .is_none_or(|newest| newest.at <= stop.at)
                {
                    tracing::info!(target: "runner", session = %session_ref, at = stop.at,
                        reason = %stop.reason, "the auth plugin stopped warming the session's prompt cache");
                    facts.stopped = Some(stop);
                }
                true
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests;
