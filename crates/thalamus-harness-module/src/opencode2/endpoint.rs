//! The endpoint the OpenCode 2 server's plugin calls. The plugin calls the server's holder
//! (`thalamus_holder`) at the address and with the 256-bit token the holder handed it at the
//! server's launch (the token through an inherited pipe, never the environment); the holder
//! checks the token and passes each request to the attached module instance, which answers
//! it here ([`Endpoint::exchange`]). Only sessions the module hosts on that server are
//! served; every other session is refused before any work.
//!
//! Common routes, each a POST of JSON naming `session_id` (OpenCode's session id):
//! - `/oc2/surface`: the system text and tools the session's next model request uses,
//!   with `install: true` when a due plan change is offered (see `confirm`). A model
//!   request's answer (`step: true`) also lists its turn notes, plan notes and the cache
//!   policy its run renders under (`cache`, `runner::cache_policy`).
//! - `/oc2/surface/confirm`: the plugin applied an offered change (`verified`), or not.
//! - `/oc2/tools/execute`, `/oc2/tools/wait`, `/oc2/tools/cancel`: one plan tool call,
//!   run in the module; a call still running after one slice answers `pending`, and the
//!   plugin asks again with `wait`.
//! - `/oc2/pre_user`: typed text through the session's pre-user hooks.
//! - `/oc2/routing`: the account routing chose for the session's active run, and the
//!   auth plugin's reports (turn notes and cache touches go to the runner).
//! - `/oc2/step/rendered`: how long a model request's render took, logged once per
//!   request.
mod kept_texts;

pub(crate) use self::kept_texts::rows_page;
#[cfg(test)]
use self::kept_texts::ROWS_PAGE_BYTES;
use self::kept_texts::{decodes_to, same_message, KeptTexts};
use super::Opencode2Host;
use crate::bridge::shim_v4::{self, Transport};
use crate::runner::request_rides::RidePlan;
use crate::runner::store::harness_content::Row;
use crate::runner::{ModelRequest, Runner};
use hyper::StatusCode;
use serde_json::{json, Value};
use std::sync::Arc;

#[cfg(test)]
pub(crate) mod test_steps;

/// Bump when the plugin/module exchange changes so that an older plugin can no
/// longer be served. Staging relies on this version to refuse incompatible module builds;
/// the current exchange has no independent version field on each request.
pub(crate) const PROTOCOL_VERSION: u64 = 1;

pub(crate) fn plugin_protocol() -> String {
    format!("opencode2-plugin/{PROTOCOL_VERSION}")
}

// Crate split compatibility: use these from the runner when OpenCode 2 is a crate.
pub use crate::runner::store::entry_codec::opencode2_protocol::{PRE_USER, SURFACE};
pub const REGISTRATIONS: &str = "/oc2/registrations";
pub const SURFACE_CONFIRM: &str = "/oc2/surface/confirm";
pub const TOOLS_EXECUTE: &str = "/oc2/tools/execute";
pub const TOOLS_WAIT: &str = "/oc2/tools/wait";
pub const TOOLS_CANCEL: &str = "/oc2/tools/cancel";
pub const ROUTING: &str = "/oc2/routing";
pub const MARKER: &str = "/oc2/marker";
pub const ROWS: &str = "/oc2/rows";
pub const STEP_REFUSED: &str = "/oc2/step/refused";
/// The plugin couldn't render the session's compaction view where it says: the view's
/// rendering fallback moves, and the answer says whether to plan the step again
/// ([`Runner::render_failed`]).
pub const STEP_RENDER_FAILED: &str = "/oc2/step/render_failed";
/// The plugin's report queue for a session: the step refusals and render reports it
/// couldn't send, applied once each ([`crate::runner::outbox`]).
pub const OUTBOX: &str = "/oc2/outbox";
/// The first request of a newly picked model failed before an answer
/// ([`Endpoint::failed_model_step`]).
pub const STEP_FAILED: &str = "/oc2/step/failed";
/// A model request's render, as the plugin timed it: reported after the request went
/// out, so it never holds the request up.
pub const STEP_RENDERED: &str = "/oc2/step/rendered";

pub struct Endpoint {
    pub(super) runner: Arc<Runner>,
    pub(super) host: Arc<Opencode2Host>,
    transport: Arc<Transport>,
    tools: Arc<crate::head_tools::HeadTools>,
    token: String,
    /// The run whose first model request each session last served, by session
    /// reference: a pending plan change is offered only on a run's first request.
    stepped: std::sync::Mutex<std::collections::HashMap<String, String>>,
    /// The sessions this module instance has answered a model request of, by session
    /// reference. Never restored from the store: it says what this instance has seen.
    answered: std::sync::Mutex<std::collections::HashSet<String>>,
    /// By session reference, the run whose model requests the session's run limits
    /// guard ([`Endpoint::apply_step_limits`]). A run is remembered while it is in its last
    /// allowed step, whose tool calls are not run (runner contract `max_steps`), and for
    /// every request of a run with an output limit, so a continuation of either after
    /// the run ends is refused.
    final_steps: std::sync::Mutex<std::collections::HashMap<String, LimitedRun>>,
    /// By OpenCode session id, the JSON text OpenCode wrote for each row the session
    /// keeps below its compaction marker ([`Endpoint::row_texts`]).
    row_texts: std::sync::Mutex<std::collections::HashMap<String, KeptTexts>>,
    #[cfg(test)]
    step_exchanges: std::sync::OnceLock<test_steps::StepExchanges>,
}

/// What a model request's compaction step planned: the plan the request renders from,
/// and why it asked the provider for a view first, when it did.
struct Planned {
    plan: crate::neutral::plan::HostPlan,
    rode: Vec<String>,
    /// Where the request's history first differs from the previous request's, when a new
    /// view applied at this step.
    history: Option<crate::neutral::session::HistoryChange>,
}

fn plan_of(planned: &Option<Planned>) -> Option<&crate::neutral::plan::HostPlan> {
    planned.as_ref().map(|planned| &planned.plan)
}

/// How many rows' texts the endpoint read from the server, by OpenCode session id, for
/// tests.
#[cfg(test)]
pub(crate) static ROW_TEXT_READS: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u64>>,
> = std::sync::LazyLock::new(Default::default);

/// A full window pass can cost time even when every text is cached.
#[cfg(test)]
pub(crate) static MARKER_WINDOW_PASSES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u64>>,
> = std::sync::LazyLock::new(Default::default);

/// The code a model request past its run's step limit is refused with. The module makes
/// this refusal itself, so the plugin doesn't report it back.
pub const MAX_STEPS_REACHED: &str = "max_steps_reached";
/// The code a model request is refused with when OpenCode continues a run with an output
/// limit after it ended: OpenCode asks again after an answer cut at its output limit.
/// The module makes this refusal itself, so the plugin doesn't report it back.
pub const OUTPUT_LIMIT_REACHED: &str = "output_limit_reached";
/// The reason a tool call in a run's last allowed step is not run.
// Crate split compatibility: use the runner refusal when OpenCode 2 is a crate.
pub use crate::runner::store::entry_codec::NOT_EXECUTED_AT_STEP_LIMIT;

/// A run whose model requests a session's run limits guard ([`Endpoint::apply_step_limits`]).
#[derive(Clone, Debug, PartialEq)]
struct LimitedRun {
    run_id: String,
    /// The run is in its last allowed step: the tool calls that step asks for are not
    /// run. False for a run remembered only because it has an output limit.
    final_step: bool,
}

/// The sessions whose request waited for their plugin's report queue, for a test.
#[cfg(test)]
pub(crate) static OUTBOX_GATED: std::sync::LazyLock<
    std::sync::Mutex<std::collections::BTreeSet<String>>,
> = std::sync::LazyLock::new(Default::default);

/// Per OpenCode session, for tests: how many passes model requests' steps started.
#[cfg(test)]
pub(crate) static STEP_PASSES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, u64>>,
> = std::sync::LazyLock::new(Default::default);

/// For tests, by session reference: hold each `execute` of a call the module has no record
/// of yet before the module looks at it, so a test can stop the server while the call is
/// on its way into the module, then let it go on or drop it.
#[cfg(test)]
pub(crate) static EXECUTE_GATES: std::sync::LazyLock<
    std::sync::Mutex<std::collections::HashMap<String, ExecuteGate>>,
> = std::sync::LazyLock::new(Default::default);

/// One session's hold on its calls' `execute` ([`EXECUTE_GATES`]).
#[cfg(test)]
#[derive(Clone)]
pub(crate) struct ExecuteGate {
    /// Told when an `execute` is held.
    pub arrived: Arc<tokio::sync::Notify>,
    /// What becomes of each held `execute`: `Some(true)` goes on, `Some(false)` is
    /// answered as if the module couldn't be reached, which leaves no record.
    pub release: tokio::sync::watch::Receiver<Option<bool>>,
    /// Told when a held `execute` has been answered.
    pub answered: Arc<tokio::sync::Notify>,
}

/// Tells [`ExecuteGate::answered`] however the held `execute` ends.
#[cfg(test)]
pub(crate) struct AnsweredOnDrop(Arc<tokio::sync::Notify>);

#[cfg(test)]
pub(crate) async fn pause_unrecorded_execute(
    reference: &str,
) -> Result<Option<AnsweredOnDrop>, &'static str> {
    let gate = EXECUTE_GATES.lock().unwrap().get(reference).cloned();
    let Some(mut gate) = gate else {
        return Ok(None);
    };
    let answered = AnsweredOnDrop(gate.answered);
    gate.arrived.notify_one();
    if gate
        .release
        .wait_for(Option::is_some)
        .await
        .is_ok_and(|fate| *fate == Some(true))
    {
        Ok(Some(answered))
    } else {
        Err("shim_unavailable")
    }
}

#[cfg(test)]
impl Drop for AnsweredOnDrop {
    fn drop(&mut self) {
        self.0.notify_one();
    }
}
/// The error our plugin's gate gives a call to a tool the plan doesn't offer, so the tool
/// never runs (`gate` in opencode2-plugin/thalamus/index.ts).
// Crate split compatibility: use the runner refusal when OpenCode 2 is a crate.
pub use crate::runner::store::entry_codec::TOOL_NOT_SELECTED;

/// Whether a model request of session `reference` is the first of its run `active`: no
/// request of that run has yet been answered to go out. A request whose run the runner
/// hasn't recorded yet counts as first: a turn the person typed is recorded once the host
/// reports it. Only the check; the run is recorded as stepped once one of its requests
/// really goes out (`Endpoint::stepped_out`), so a first request the plugin asks again
/// for, after a refusal it retries or a render it reported failed, is still the first.
fn runs_first_request(
    stepped: &std::collections::HashMap<String, String>,
    reference: &str,
    active: Option<&str>,
) -> bool {
    match active {
        Some(run) => stepped.get(reference).map(String::as_str) != Some(run),
        None => true,
    }
}

/// How the driver words a pass the runner refused because other work held the session's
/// lock or the store's writer past its wait (`Failure::Busy` in `driver::schedule`). The
/// failure reaches the endpoint only as that text.
const BUSY_PASS: &str = "the runner was busy with other work: ";

/// The code a failed bring-in of a session's new messages answers the plugin with. A busy
/// pass is `session_busy` or `store_busy`: nothing is wrong, and the plugin asks again
/// while its step's wait lasts. Any other failure is the module's own, never the
/// session's not being hosted.
fn bring_in_failure(error: &crate::Error) -> &'static str {
    use crate::bridge::shim_v4::{SESSION_BUSY, STORE_BUSY};
    match error.to_string().strip_prefix(BUSY_PASS) {
        Some(STORE_BUSY) => STORE_BUSY,
        // The session's lock, or another pass rewriting its history meanwhile.
        Some(_) => SESSION_BUSY,
        None => "shim_unavailable",
    }
}

/// 32 bytes from the operating system's generator, as 64 lowercase hex characters.
fn secret() -> String {
    use rand::RngCore;
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// A fixed-length comparison whose running difference the compiler can't short-circuit.
fn secret_eq(expected: &str, supplied: &str) -> bool {
    if expected.len() != supplied.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in expected.bytes().zip(supplied.bytes()) {
        difference = std::hint::black_box(difference | (a ^ b));
    }
    difference == 0
}

/// A fork's child session between its questions: a model request is refused, so nothing
/// is ever sent there unmanaged; any other call is refused too.
fn fork_idle(path: &str, value: &Value) -> Value {
    match path {
        SURFACE => json!({"managed": true, "refused": crate::runner::fork::NOT_ASKING}),
        // A report queued for a question the fork no longer asks: the question is over,
        // so the report is dropped.
        OUTBOX => {
            json!({"acks": queued(value).iter().map(|_| json!({"discarded": true})).collect::<Vec<_>>()})
        }
        _ => json!({"accepted": false, "reason": crate::runner::fork::NOT_ASKING}),
    }
}

/// The entries of a plugin's report queue sent in `value`.
fn queued(value: &Value) -> &[Value] {
    value["entries"].as_array().map_or(&[], Vec::as_slice)
}

/// Ends the fork question `flight` asks with the plugin's refusal of its model request:
/// `report` names the reason and, for the log only, what failed.
fn refuse_fork(flight: &crate::runner::fork::Flight, report: &Value) {
    let reason = report["reason"]
        .as_str()
        .filter(|reason| {
            !reason.is_empty()
                && reason.len() <= 64
                && reason.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
        })
        .unwrap_or("fork_step_refused");
    let detail: String = report["detail"]
        .as_str()
        .unwrap_or_default()
        .chars()
        .take(300)
        .collect();
    tracing::info!(target: "opencode2", fork = %flight.fork_id, %reason, %detail,
        "the plugin refused a fork's model request");
    let untrusted = crate::catalog_trust::TrustRefusal::from_reason(reason);
    flight.refuse(untrusted.map_or_else(
        || {
            crate::runner::Refusal::new(
                reason,
                &format!("the fork's model request was refused: {detail}"),
                None,
            )
        },
        |refusal| refusal.refusal(),
    ));
}

/// The routes whose effects a repeat of one request must not apply twice, so each keeps
/// its answers by request id ([`Runner::answer_once`]): the step surface and its
/// confirmations, `pre_user`, the routing and step reports and the marker. Tool calls are
/// keyed by their own call keys instead.
fn answered_once(path: &str) -> bool {
    matches!(
        path,
        SURFACE
            | SURFACE_CONFIRM
            | PRE_USER
            | ROUTING
            | MARKER
            | STEP_REFUSED
            | STEP_FAILED
            | STEP_RENDER_FAILED
    )
}

impl Endpoint {
    pub fn new(runner: Arc<Runner>, host: Arc<Opencode2Host>) -> Arc<Self> {
        let transport = Arc::new(Transport::default());
        transport.set_ingest(runner.clone());
        let tools = crate::head_tools::HeadTools::new(
            runner.clone(),
            transport.clone(),
            host.ledger(),
            Some(host.clone() as Arc<dyn crate::runner::host::Host>),
        );
        Arc::new(Self {
            runner,
            host,
            transport,
            tools,
            token: secret(),
            stepped: Default::default(),
            answered: Default::default(),
            final_steps: Default::default(),
            row_texts: Default::default(),
            #[cfg(test)]
            step_exchanges: Default::default(),
        })
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    /// Records that a model request of session `reference`'s active run went out, so its
    /// run's later requests aren't taken for the first (`runs_first_request`).
    fn stepped_out(&self, reference: &str) {
        if let Some(run) = self.runner.active_run_id(reference) {
            self.stepped
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .insert(reference.to_owned(), run);
        }
    }

    /// A restart need not coincide with a run boundary: both request guards belong
    /// to the newest run that made a model request, even after that run has ended.
    /// They are read back from the store only for a session this instance hasn't yet
    /// answered a model request of. After that the guards in memory are the truth: the
    /// store marks a run's first request as seen once it is answered, before a plan
    /// change offered with it is confirmed, and an unconfirmed offer must stay open.
    fn restore_request_guards(&self, reference: &str) -> Result<(), &'static str> {
        if self
            .answered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(reference)
        {
            return Ok(());
        }
        let needs_first = !self
            .stepped
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(reference);
        let needs_final = !self
            .final_steps
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(reference);
        if !needs_first && !needs_final {
            return Ok(());
        }
        if let Some((facts, limits)) = self
            .runner
            .opencode_request_guards(reference)
            .map_err(|_| "shim_unavailable")?
        {
            if needs_first && facts.first_request_seen {
                self.stepped
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .entry(reference.to_owned())
                    .or_insert(facts.run_id.clone());
            }
            if needs_final && (limits.final_step || limits.output_capped) {
                self.final_steps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .entry(reference.to_owned())
                    .or_insert(LimitedRun {
                        run_id: facts.run_id,
                        final_step: limits.final_step,
                    });
            }
        }
        Ok(())
    }

    /// The session's compaction for one model request on `surface`: the view the request
    /// renders under goes in `surface` (`view_version`, `render_epoch`) and the plan it
    /// renders from is answered, `None` for a session whose plan names no compaction
    /// provider; `Err(answer)` refuses the step.
    async fn step_plan(
        &self,
        reference: &str,
        session: &str,
        surface: &mut Value,
        value: &Value,
    ) -> Result<Result<Option<Planned>, Value>, &'static str> {
        let digest = crate::runner::store::transcript::digest(
            &json!({"system": surface["system_text"], "tools": surface["tools"]}),
        );
        let system = surface["system_text"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        // A run's first request offered a pending change for install renders under that
        // change: the plugin confirms the install only after rendering it.
        let offered = surface["generation"]
            .as_u64()
            .filter(|_| surface["install"] == true);
        match self
            .runner
            .compaction_step_with_thinking_mode(
                reference,
                &digest,
                Some((&system, &surface["tools"])),
                value["at_ms"].as_u64(),
                offered,
                crate::runner::compaction::RequestFacts {
                    own_signs: value["own_signs"] == true,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(Some(step)) => {
                // The plan stays typed here: the endpoint converts all of it for an
                // answer in full, and only the appended messages' items for a request
                // its plugin joins to what it holds (`short_answer`).
                surface["view_version"] = json!(step.view_version);
                // The lowering rules the plugin renders this view's requests by.
                surface["render_epoch"] = json!(step.render_epoch);
                Ok(Ok(Some(Planned {
                    plan: step.plan,
                    rode: step.rode,
                    history: step.history,
                })))
            }
            Ok(None) => Ok(Ok(None)),
            Err(refusal) if refusal.code == crate::runner::steps::RECOVERING => {
                Err(crate::runner::steps::RECOVERING)
            }
            Err(refusal) => {
                tracing::warn!(target: "opencode2", %session, code = %refusal.code,
                    refusal_message = %refusal.message, "a model step was refused");
                Ok(Err(json!({"managed": true, "refused": refusal.code})))
            }
        }
    }

    /// What a request renders first after its system text and tools: its plan's first
    /// item, or for a session without a compaction provider its history's first message.
    fn first_of(
        &self,
        reference: &str,
        plan: Option<&crate::neutral::plan::HostPlan>,
    ) -> Result<crate::runner::plan_notes::First, &'static str> {
        match plan {
            Some(plan) => Ok(crate::runner::plan_notes::First::of_plan(plan)),
            None => self
                .runner
                .transcript_first(reference)
                .map_err(|_| "shim_unavailable"),
        }
    }

    pub async fn exchange(&self, token: &str, path: &str, value: Value) -> (StatusCode, Value) {
        self.exchange_headers(token, path, &[], value).await
    }

    pub(crate) async fn exchange_headers(
        &self,
        token: &str,
        path: &str,
        headers: &[(String, String)],
        value: Value,
    ) -> (StatusCode, Value) {
        #[cfg(test)]
        let step = self.observe_step(path, &value);
        let answer = self.exchange_with_loader(token, path, headers, value).await;
        #[cfg(test)]
        if let Some(step) = step {
            step.answered(&answer);
        }
        answer
    }

    async fn exchange_with_loader(
        &self,
        token: &str,
        path: &str,
        headers: &[(String, String)],
        value: Value,
    ) -> (StatusCode, Value) {
        let _activity = if self.host.idle.is_some() && secret_eq(&self.token, token) {
            self.host.activity()
        } else {
            None
        };
        #[cfg(test)]
        if let Some((arrived, release)) = self.host.seams.plugin_exchange.get() {
            assert!(
                _activity.is_some(),
                "the test must exchange with its worker endpoint"
            );
            arrived.notify_one();
            release.notified().await;
        }
        if !self.host.loader.enabled() {
            return self.exchange_inner(token, path, value).await;
        }
        if !secret_eq(&self.token, token) {
            return (StatusCode::UNAUTHORIZED, json!({"error": "not_admitted"}));
        }
        let location = if path == REGISTRATIONS {
            value["location"].as_str().map(str::to_owned)
        } else {
            let session = value["session_id"].as_str().unwrap_or_default();
            self.host.loader_location(session).or_else(|| {
                let reference = self
                    .fork_flight(session)
                    .map(|flight| flight.session_ref.clone())
                    .or_else(|| self.live_reference(session).ok().flatten())?;
                self.runner
                    .session(&reference)
                    .ok()
                    .flatten()
                    .map(|s| s.project_root)
            })
        };
        if let Some(location) = &location {
            self.host.loader.hear(location, headers);
        }
        if path == REGISTRATIONS && self.host.loader.enabled() {
            return self
                .host
                .loader
                .answer(self.registrations(location.as_deref()).await);
        }
        let answer = self.exchange_inner(token, path, value).await;
        if matches!(path, SURFACE | TOOLS_EXECUTE | TOOLS_WAIT) {
            self.host.loader.answer(answer)
        } else {
            answer
        }
    }

    async fn exchange_inner(&self, token: &str, path: &str, value: Value) -> (StatusCode, Value) {
        // A model request's exchange is timed from here ([`crate::logging::step_exchange`]).
        let arrived = std::time::Instant::now();
        if !matches!(
            path,
            SURFACE
                | SURFACE_CONFIRM
                | TOOLS_EXECUTE
                | TOOLS_WAIT
                | TOOLS_CANCEL
                | PRE_USER
                | ROUTING
                | MARKER
                | ROWS
                | STEP_REFUSED
                | STEP_FAILED
                | STEP_RENDER_FAILED
                | STEP_RENDERED
                | OUTBOX
        ) {
            return (StatusCode::NOT_FOUND, json!({"error": "unknown_route"}));
        }
        if !secret_eq(&self.token, token) {
            return (StatusCode::UNAUTHORIZED, json!({"error": "not_admitted"}));
        }
        let session = value["session_id"].as_str().unwrap_or_default().to_owned();
        if path == ROUTING && value["op"] == "unused" {
            // These notices are idempotent and can name a session that has stopped.
            if let Some(flight) = self.fork_flight(&session) {
                self.runner.fork_routing_unused(&flight, &value);
            } else if let Some((_, reference)) = self.host.hosted(&session) {
                self.runner.route_account_reply(&reference, &value).await;
            }
            return (StatusCode::OK, json!({}));
        }
        // Billing can arrive after a fork's question ends. Keep accepting it for a
        // stored child, without opening the fork's other routing operations while idle.
        if path == ROUTING
            && value["op"] == "report"
            && matches!(
                crate::payer::report::Report::read(&value["report"]),
                crate::payer::report::Read::Billing(_)
            )
            && self.fork_child(&session)
        {
            return match self
                .runner
                .take_billing_report_for_run(&session, &value["report"], None)
            {
                Ok(_) => (StatusCode::OK, json!({})),
                Err(error) => (StatusCode::SERVICE_UNAVAILABLE, json!({"error": error})),
            };
        }
        // A fork's child session asking its question now: answered for the fork
        // (`runner::fork`), never as a hosted session.
        if let Some(flight) = self.fork_flight(&session) {
            return (
                StatusCode::OK,
                self.fork_request(&flight, path, &value).await,
            );
        }
        let Some((key, reference)) = self.host.hosted(&session) else {
            // A fork's child session between its questions: whatever asks for a model
            // request there is refused, never sent unmanaged.
            if self.fork_child(&session) {
                return (StatusCode::OK, fork_idle(path, &value));
            }
            // The plugin's report queue for a stored session this instance hasn't
            // recovered yet: its recovery waits for it.
            if path == OUTBOX {
                if let Ok(Some(reference)) = self.live_reference(&session) {
                    if self.runner.pending_native_stop(&reference).unwrap_or(true) {
                        return (
                            StatusCode::SERVICE_UNAVAILABLE,
                            json!({"error": "recovering"}),
                        );
                    }
                    self.runner.declare_outbox(&reference, value["outbox"] == 1);
                    return match self.outbox(&reference, &session, &value).await {
                        Ok(acks) => (StatusCode::OK, acks),
                        Err(reason) => {
                            (StatusCode::OK, json!({"accepted": false, "reason": reason}))
                        }
                    };
                }
            }
            // A stored session this instance hasn't recovered yet, on a server it adopted:
            // the plugin waits out `503 recovering` and asks again once recovery has
            // resumed the session here. "Not managed" would send its model requests
            // without the module. The plugin's step reports are admitted.
            if !matches!(path, STEP_REFUSED | STEP_RENDERED) {
                let recovering = self.recovering(&session).unwrap_or_else(|error| {
                    tracing::warn!(target: "opencode2", %session, %error,
                            "could not tell whether a session is still recovering; it waits");
                    true
                });
                if recovering {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        json!({"error": "recovering"}),
                    );
                }
            }
            // Not a session the module hosts: the plugin refuses its request.
            return (StatusCode::OK, json!({"managed": false}));
        };
        if self.runner.pending_native_stop(&reference).unwrap_or(true) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "recovering"}),
            );
        }
        // A plugin that keeps a report queue says so in every request; one that doesn't
        // is served as before ([`crate::runner::outbox`]).
        self.runner.declare_outbox(&reference, value["outbox"] == 1);
        // Until the plugin's report queue for the session has reached this instance, its
        // other requests are answered `503 recovering`, which it waits out by sending the
        // queue first. A send to the session isn't held for it.
        if !matches!(path, OUTBOX | STEP_REFUSED | STEP_RENDERED)
            && self.runner.awaits_outbox(&reference)
        {
            #[cfg(test)]
            OUTBOX_GATED.lock().unwrap().insert(session.clone());
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "recovering"}),
            );
        }
        // A route with effects answers a repeat of one request id (a retry after a lost
        // reply) with the answer it gave, rather than running again. The plugin's request
        // id is optional here.
        let model_step = path == SURFACE && value["step"] == true;
        #[cfg(test)]
        let routing_ask = path == ROUTING && value["op"] == "account_for";
        #[cfg(test)]
        if routing_ask {
            super::retry_observation::record(
                &session,
                || json!({"kind":"routing_ask", "body":value}),
            );
        }
        #[cfg(test)]
        if path == SURFACE {
            super::retry_observation::record(
                &session,
                || json!({"kind": "surface_request", "step": value["step"], "newest": value["newest"]}),
            );
        }
        let admitted = arrived.elapsed();
        // The microseconds the route's own handler took, set when it returns.
        let handled = std::sync::atomic::AtomicU64::new(0);
        let id = crate::runner::answers::request_id(&value)
            .filter(|_| answered_once(path))
            .map(str::to_owned);
        let handle = {
            let (key, reference, session, handled) = (&key, &reference, &session, &handled);
            move || async move {
                let started = std::time::Instant::now();
                let answer = self.request(key, reference, session, path, value).await;
                handled.store(
                    started.elapsed().as_micros() as u64,
                    std::sync::atomic::Ordering::Relaxed,
                );
                answer
            }
        };
        let result = match id {
            Some(id) => self.runner.answer_once(&reference, path, &id, handle).await,
            // Legacy id-less calls keep request facts and guards only in memory and
            // lose them at restart; no current plugin uses this compatibility branch.
            None => handle().await,
        };
        let answered = arrived.elapsed();
        let result = result.and_then(|answer| {
            if model_step {
                self.restore_request_guards(&reference)?;
            }
            Ok(answer)
        });
        if model_step {
            let handler = handled.load(std::sync::atomic::Ordering::Relaxed);
            let micros = |time: std::time::Duration| time.as_micros() as u64;
            crate::logging::step_exchange(
                &session,
                [
                    micros(admitted),
                    handler,
                    micros(answered - admitted).saturating_sub(handler),
                    micros(arrived.elapsed() - answered),
                ],
            );
        }
        // A model step or a tool call that needs a module which is only away: the plugin
        // asks again, as it does while this module is starting, and nothing was recorded
        // for the request. Other paths never answer this way.
        if (model_step || matches!(path, TOOLS_EXECUTE | TOOLS_WAIT))
            && result == Err(crate::runner::steps::RECOVERING)
        {
            #[cfg(test)]
            if path == SURFACE {
                super::retry_observation::record(
                    &session,
                    || json!({"kind": "surface_answer", "http_status": 503, "reason": "recovering"}),
                );
            }
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": "recovering"}),
            );
        }
        if let Err(reason) = &result {
            if path == ROUTING {
                // A billing report that reached neither store must not get a success reply.
                return (StatusCode::SERVICE_UNAVAILABLE, json!({"error": reason}));
            }
            tracing::warn!(target: "opencode2", %session, %path, %reason, "OpenCode 2 plugin request refused");
        }
        #[cfg(test)]
        if routing_ask {
            if let Ok(answer) = &result {
                super::retry_observation::record(
                    &session,
                    || json!({"kind":"routing_reply", "body":answer}),
                );
            }
        }
        #[cfg(test)]
        if path == SURFACE {
            super::retry_observation::record(&session, || match &result {
                Ok(answer) => json!({"kind": "surface_answer", "http_status": 200,
                    "accepted": answer.get("accepted"), "reason": answer.get("reason"),
                    "refused": answer.get("refused"), "managed": answer.get("managed"),
                    "limits": answer.get("limits"), "reported_run": answer["report"]["run_id"]}),
                Err(reason) => {
                    json!({"kind": "surface_answer", "http_status": 200, "accepted": false, "reason": reason})
                }
            });
        }
        (
            StatusCode::OK,
            result.unwrap_or_else(|reason| json!({"accepted": false, "reason": reason})),
        )
    }

    fn owns_reference(&self, reference: &str) -> bool {
        self.reads_reference(reference).unwrap_or(false)
    }

    /// [`Self::owns_reference`], telling a session of the other server from one whose record
    /// couldn't be read.
    fn reads_reference(&self, reference: &str) -> Result<bool, crate::Error> {
        if !self.host.uses_split_endpoints() {
            return Ok(true);
        }
        let session = self.runner.session(reference).map_err(|r| r.message)?;
        Ok(session.is_some_and(|s| self.host.owns_content(s.content.as_ref())))
    }

    fn live_reference(&self, native: &str) -> Result<Option<String>, crate::Error> {
        match self.runner.live_native_session(super::HARNESS, native)? {
            Some(reference) if self.reads_reference(&reference)? => Ok(Some(reference)),
            _ => Ok(None),
        }
    }

    fn recovering(&self, native: &str) -> Result<bool, crate::Error> {
        if self.host.uses_split_endpoints() && self.live_reference(native)?.is_none() {
            return Ok(false);
        }
        self.runner.recovering_native(super::HARNESS, native)
    }

    fn fork_flight(&self, native: &str) -> Option<Arc<crate::runner::fork::Flight>> {
        self.host
            .forks()
            .flight(native)
            .filter(|flight| self.owns_reference(&flight.session_ref))
    }

    fn fork_child(&self, native: &str) -> bool {
        if !self.host.uses_split_endpoints() {
            return self.runner.fork_child(native);
        }
        self.runner
            .opencode2_fork_parent(native)
            .is_some_and(|parent| self.owns_reference(&parent))
    }

    async fn registrations(&self, location: Option<&str>) -> (StatusCode, Value) {
        let Some(location) = location.filter(|s| std::path::Path::new(s).is_absolute()) else {
            return (StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
        };
        let mut sessions =
            match self
                .runner
                .loader_registrations(super::HARNESS, Some(location), None)
            {
                Ok(sessions) => sessions,
                Err(reason) => return (StatusCode::SERVICE_UNAVAILABLE, json!({"error":reason})),
            };
        if self.host.uses_split_endpoints() {
            sessions.retain(|session| {
                session["session_id"].as_str().is_some_and(|native| {
                    self.live_reference(native)
                        .is_ok_and(|reference| reference.is_some())
                })
            });
        }
        for flight in self.host.forks().flights() {
            if !self.owns_reference(&flight.session_ref) {
                continue;
            }
            if self
                .runner
                .session(&flight.session_ref)
                .ok()
                .flatten()
                .is_some_and(|s| s.project_root == location)
            {
                sessions.push(crate::plugin_swap::registration(
                    &flight.child,
                    &flight.tools,
                ));
            }
        }
        (StatusCode::OK, json!({"sessions":sessions}))
    }

    /// [`Endpoint::request`], for tests.
    #[cfg(test)]
    pub(crate) async fn test_request(
        &self,
        key: &str,
        reference: &str,
        session: &str,
        path: &str,
        value: Value,
    ) -> Result<Value, &'static str> {
        self.request(key, reference, session, path, value).await
    }

    /// The plugin's queued reports for `session`, each applied once, as its own route
    /// applies it ([`crate::runner::outbox`]).
    async fn outbox(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let entries = value["entries"].as_array().ok_or("invalid_request")?;
        Ok(self
            .runner
            .drain_outbox(reference, entries, |entry| {
                let path = match entry["kind"].as_str() {
                    Some("refused") => Some(STEP_REFUSED),
                    Some("rendered") => Some(STEP_RENDERED),
                    _ => None,
                };
                async move {
                    let path = path.ok_or("invalid_request")?;
                    // A refusal is recorded against the run it names, never the session's
                    // newest run as a live report is.
                    if path == STEP_REFUSED {
                        return self.runner.refuse_queued_step(reference, &entry);
                    }
                    let mut report = entry;
                    report["session_id"] = json!(session);
                    // The report routes don't use the host's key.
                    Box::pin(self.request("", reference, session, path, report))
                        .await
                        .map(|_| ())
                }
            })
            .await)
    }

    async fn request(
        &self,
        key: &str,
        reference: &str,
        session: &str,
        path: &str,
        value: Value,
    ) -> Result<Value, &'static str> {
        match path {
            SURFACE => {
                let step = value["step"] == true;
                // Each phase of a model request's answer is timed and logged once, however
                // the answer returns, so a slow step shows which phase it waited on.
                let mut phases = crate::logging::StepPhases::new(session, step);
                // OpenCode stores a turn's prompt before it asks for the model request, so
                // the session's new messages are brought in first: the runner then knows
                // the request's run, and reads made while the request is in flight serve
                // the prompt it carries. When the runner already stores the newest message
                // the request carries, there is nothing to bring in and the OpenCode server
                // is not asked. The pass reads until it reaches what the runner stores, and
                // OpenCode writes nothing to the session while this request waits for its
                // answer, so the run's limits below count from what this pass stored.
                // For a test that counts which model requests asked the module: each names
                // the newest stored message it carries, and one asked again while the
                // module is busy names the same.
                #[cfg(test)]
                if step {
                    super::retry_observation::record(
                        session,
                        || json!({"kind": "step_surface", "newest": value["newest"]}),
                    );
                }
                if step {
                    let newest = value["newest"].as_str().filter(|mid| !mid.is_empty());
                    if self.bring_in_needed(session, newest) {
                        self.bring_in(session).await?;
                    }
                    phases.mark("bring_in");
                }
                if value.get("ask").is_some() {
                    if !step {
                        return Ok(
                            json!({"media_outcome":"refused", "refused":"invalid_media_ask"}),
                        );
                    }
                    return Ok(self.runner.answer_media_step_wire(reference, &value).await);
                }
                // A plan change applies only at a run boundary: a model request is offered
                // a pending change only when it is its run's first (or its run isn't
                // recorded yet); later requests of the run get the surface in effect.
                if step {
                    self.restore_request_guards(reference)?;
                }
                if step {
                    self.answered
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(reference.to_owned());
                }
                // Before anything is planned for the request: with another model come its
                // limits, its cache and what it can read of the history.
                let mut trial = false;
                if step {
                    match self.model_of_request(reference, &value).await? {
                        ModelRequest::Superseded => {
                            return Ok(json!({"managed": true, "superseded": true}));
                        }
                        request => trial = request == ModelRequest::Provisional,
                    }
                    phases.mark("model");
                }
                // A request that follows a tool result is never its run's first, and
                // neither is one whose run already holds a reply, whatever the module has
                // seen of the run: the run's first request may have gone out without
                // asking (`runner::step_asks`).
                let resuming = step
                    && self
                        .runner
                        .restart_needs_full_step(reference)
                        .map_err(|_| "shim_unavailable")?;
                let first = !step
                    || !resuming && {
                        let unseen = runs_first_request(
                            &self.stepped.lock().unwrap_or_else(|p| p.into_inner()),
                            reference,
                            self.runner.active_run_id(reference).as_deref(),
                        );
                        unseen
                            && value["after_tool"] != true
                            && !self
                                .runner
                                .run_has_a_reply(reference)
                                .map_err(|_| "shim_unavailable")?
                    };
                #[cfg(test)]
                super::retry_observation::record(
                    session,
                    || json!({"kind": "surface_decision", "first": first, "active_run_after_decision": self.runner.active_run_id(reference)}),
                );
                // The provider and model the request goes to, and the plan-note form that
                // route carries (`runner::plan_notes`).
                let provider = value["provider"].as_str().filter(|p| !p.is_empty());
                let model = value["model"].as_str().filter(|model| !model.is_empty());
                let route = provider.zip(model).map(|(p, m)| format!("{p}/{m}"));
                let form = provider.zip(model).and_then(|(provider, model)| {
                    crate::runner::plan_notes::note_form(self.host.note_protocol(provider), model)
                });
                // Who places the route's prompt cache markers: on a Claude route
                // anthropic-auth does, where the module can't see them.
                let markers = match provider.map(|provider| self.host.note_protocol(provider)) {
                    Some(crate::runner::plan_notes::Protocol::AnthropicMessages) => {
                        crate::runner::plan_notes::Markers::Unseen
                    }
                    _ => crate::runner::plan_notes::Markers::Lookback,
                };
                // At a run's first request, a pending change whose reconcile point a route
                // change (or a route without a note form) reaches is offered with the
                // surface below.
                let discover_at_start = if step && first {
                    self.runner
                        .run_start_reconcile(
                            reference,
                            route.as_deref(),
                            form,
                            crate::runner::plan_notes::RunStart::Runner,
                        )
                        .await
                        .map_err(|_| "shim_unavailable")?
                } else {
                    false
                };
                let surface = if first {
                    let discovered = if discover_at_start {
                        self.runner
                            .discover_run_start_surface(reference)
                            .await
                            .map_err(|_| "shim_unavailable")?
                    } else {
                        None
                    };
                    match discovered {
                        Some(surface) => Ok(surface),
                        None => self.runner.run_start_surface(reference).await,
                    }
                } else {
                    self.runner.surface_in_effect(reference).await
                };
                let mut surface = surface.map_err(|_| "shim_unavailable")?;
                surface["managed"] = json!(true);
                // The cache policy of the session's run, for a prompt's admission and for a
                // run's first request that goes out without asking. A model request's own
                // answer replaces it below with the policy for the provider it names.
                self.runner
                    .answer_run_cache(reference, super::HARNESS, &mut surface)
                    .map_err(|_| "shim_unavailable")?;
                phases.mark("surface");
                // Before a model request (`step: true`), the session's compaction runs
                // first: the request renders from the plan it answers, or is refused.
                if step {
                    // Sends waiting to ride the tool results this request sends for the
                    // first time land first (`Runner::land_request_rides`), so the plan
                    // built next lists them; so do sends going out with them as turn
                    // notes, on a model the auth plugin said takes them. A landing that
                    // can't be recorded refuses the request, which never goes out without
                    // it.
                    let model = value["model"].as_str().filter(|model| !model.is_empty());
                    // A plugin that holds the session's last request says whether this
                    // one appends a tool result (`fresh_results`). When it appends none,
                    // every result it carries went out in the kept request (a request
                    // sent again, or one that only adds a message that joined the run),
                    // so nothing lands: the text would follow a result the model was
                    // already sent without it, and the plugin would not even render it,
                    // since it sends its kept messages as they were. The send waits for
                    // the next result. A plugin that says nothing renders every result
                    // anew, and a send lands as before.
                    let landed = if value["fresh_results"] == false {
                        self.runner
                            .land_request_rides_on(reference, model, None)
                            .await
                    } else {
                        self.runner.land_request_rides(reference, model).await
                    };
                    if let Err(error) = landed {
                        tracing::warn!(target: "opencode2", %session, %error,
                            "a model step was refused: its tool-result sends could not be recorded");
                        return Ok(json!({"managed": true, "refused": "tool_result_unrecorded"}));
                    }
                    phases.mark("rides");
                    // Whether this step sent the session's provider a Setup.
                    let mut set_up = false;
                    let planned = self
                        .step_plan(reference, session, &mut surface, &value)
                        .await;
                    let waits = self.runner.take_step_waits(reference);
                    set_up |= waits.setup_ms.is_some();
                    phases.provider(waits);
                    let mut planned = match planned? {
                        Ok(planned) => planned,
                        Err(refused) => return Ok(refused),
                    };
                    // A run's first request that already rewrites from the history's first
                    // message, or that a new view changes far enough back that its route
                    // keeps no cached history, is the pending change's reconcile point: it
                    // is offered with this request, and the compaction step runs again on
                    // the new surface, which rides with `surface_change` before the request
                    // goes out.
                    let history_rewritten = if first && surface["install"] != true {
                        let rendered = self.first_of(reference, plan_of(&planned))?;
                        let rides = planned
                            .as_ref()
                            .and_then(|planned| planned.history.as_ref())
                            .is_some_and(|history| {
                                crate::runner::plan_notes::rides(history, markers)
                            });
                        self.runner
                            .reconcile_on_first_render(
                                reference,
                                &rendered,
                                crate::runner::plan_notes::RunStart::Runner,
                                rides,
                                surface["view_version"].as_u64(),
                            )
                            .await
                            .map_err(|_| "shim_unavailable")?
                    } else {
                        false
                    };
                    // A later request of a run on a session that declares `mid_run_apply`:
                    // where it keeps no cached history from the run's earlier requests (a new
                    // view rewrote far enough back, or the provider's cache is proven expired),
                    // a pending change that is eligible applies now (llm-runner §10.2). The
                    // runner makes it durable first; the compaction step then runs again on
                    // the new surface, riding `surface_change`, before the request goes out.
                    let mut applied_mid_run = false;
                    if !first && surface["install"] != true {
                        let riding = planned.as_ref().and_then(|planned| {
                            if planned.history.as_ref().is_some_and(|history| {
                                crate::runner::plan_notes::rides(history, markers)
                            }) {
                                Some(crate::runner::Riding::History)
                            } else if planned.rode.iter().any(|cause| {
                                *cause
                                    == format!(
                                        "{:?}",
                                        cortexkit_role_compaction::ride::RideCause::CacheExpired
                                    )
                            }) {
                                Some(crate::runner::Riding::CacheExpired)
                            } else {
                                None
                            }
                        });
                        // The first request on another model is where a change that came
                        // with the model applies.
                        let riding =
                            riding.or_else(|| trial.then_some(crate::runner::Riding::History));
                        let riding = riding.filter(|_| !resuming).or_else(|| {
                            surface["view_version"]
                                .as_u64()
                                .filter(|&version| {
                                    self.runner
                                        .pending_new_view(reference, version)
                                        .unwrap_or(true)
                                })
                                .map(crate::runner::Riding::View)
                        });
                        let run = self.runner.active_run_id(reference);
                        let step = value["newest"].as_str().filter(|mid| !mid.is_empty());
                        if let (Some(riding), Some(run), Some(step)) = (riding, run, step) {
                            let applied = self
                                .runner
                                .apply_mid_run(reference, &run, step, riding)
                                .await
                                .map_err(|_| "shim_unavailable")?;
                            if let Some(applied) = applied {
                                applied_mid_run = true;
                                surface = applied.surface;
                                surface["managed"] = json!(true);
                                self.runner
                                    .answer_run_cache(reference, super::HARNESS, &mut surface)
                                    .map_err(|_| "shim_unavailable")?;
                                let again = self
                                    .step_plan(reference, session, &mut surface, &value)
                                    .await;
                                let waits = self.runner.take_step_waits(reference);
                                set_up |= waits.setup_ms.is_some();
                                phases.provider(waits);
                                planned = match again? {
                                    Ok(planned) => planned,
                                    Err(refused) => return Ok(refused),
                                };
                            }
                        }
                    }
                    if history_rewritten {
                        let offered = if discover_at_start {
                            None
                        } else {
                            self.runner
                                .discover_run_start_surface(reference)
                                .await
                                .map_err(|_| "shim_unavailable")?
                        };
                        let next = match offered {
                            Some(surface) => surface,
                            None => self
                                .runner
                                .run_start_surface(reference)
                                .await
                                .map_err(|_| "shim_unavailable")?,
                        };
                        if next["install"] == true || next["generation"] != surface["generation"] {
                            surface = next;
                            surface["managed"] = json!(true);
                            let again = self
                                .step_plan(reference, session, &mut surface, &value)
                                .await;
                            let waits = self.runner.take_step_waits(reference);
                            set_up |= waits.setup_ms.is_some();
                            phases.provider(waits);
                            planned = match again? {
                                Ok(planned) => planned,
                                Err(refused) => return Ok(refused),
                            };
                        }
                    }
                    phases.mark("compaction");
                    // A run's first request that keeps the surface tells of a change waiting
                    // under `notes_until_rebuild` (`runner::plan_notes`). Then what this
                    // request renders first is kept for the next run's comparison. A note
                    // the request owes before its run's starting message is recorded (the
                    // intake that stored the prompt is still settling its run) is answered
                    // `session_busy`, which the plugin asks again, so the run's first
                    // request carries the note like every later one.
                    if first && surface["install"] != true {
                        self.runner
                            .deliver_plan_note(reference, route.as_deref(), form)
                            .await
                            .map_err(|refusal| {
                                if refusal.code == crate::runner::plan_notes::NOTE_PLACE_UNKNOWN {
                                    crate::bridge::shim_v4::SESSION_BUSY
                                } else {
                                    "shim_unavailable"
                                }
                            })?;
                    }
                    let rendered = self.first_of(reference, plan_of(&planned))?;
                    self.runner
                        .record_request_first(reference, rendered)
                        .await
                        .map_err(|_| "shim_unavailable")?;
                    let limits = self
                        .runner
                        .step_limits(reference)
                        .map_err(|_| "shim_unavailable")?;
                    if let Some(refused) =
                        self.apply_step_limits(reference, &limits, &mut surface)?
                    {
                        return Ok(json!({"managed": true, "refused": refused}));
                    }
                    phases.mark("limits");
                    // A session with no plan still carries every send its history put on
                    // a tool result: the plugin renders them from a rides-only plan.
                    if planned.is_none() {
                        let rides = match self.runner.request_ride_plan(reference) {
                            Ok(rides) => rides,
                            Err(error) => {
                                tracing::warn!(target: "opencode2", %session, %error,
                                    "a model step was refused: its tool-result sends could not be read");
                                return Ok(
                                    json!({"managed": true, "refused": "tool_result_unrecorded"}),
                                );
                            }
                        };
                        // The signed reasoning the session's signed floor leaves out goes in
                        // the same plan, which the plugin takes out of OpenCode's messages.
                        // A run's first request offered a change renders under its floor.
                        let offered = surface["generation"]
                            .as_u64()
                            .filter(|_| surface["install"] == true);
                        let drops = match self.runner.floor_drops(reference, offered).await {
                            Ok(drops) => drops,
                            Err(refusal) => {
                                tracing::warn!(target: "opencode2", %session, error = %refusal.message,
                                    "a model step was refused: what its signed floor leaves out could not be read");
                                return Ok(json!({"managed": true,
                                    "refused": crate::runner::signed_floor::SIGNED_FLOOR_UNAVAILABLE}));
                            }
                        };
                        if let Some(plan) = RidePlan::with_drops(rides, &drops) {
                            surface["ride_plan"] =
                                serde_json::to_value(&plan).map_err(|_| "shim_unavailable")?;
                        }
                    }
                    // The session's live turn notes, which the plugin hands to the auth
                    // plugin (their rides leave the plan, so none is appended to its
                    // result), and as much of the plan as the plugin lacks: a plugin that
                    // still holds what is in force gets only the appended messages' items.
                    let held_answer = match super::short_answer::plan_and_notes(
                        &self.runner,
                        reference,
                        &mut surface,
                        (!(discover_at_start || history_rewritten || resuming || applied_mid_run)
                            && value["held"].is_object())
                        .then_some(&value["held"]),
                        plan_of(&planned),
                        model,
                        true,
                    ) {
                        Ok(held) => held,
                        Err(
                            super::short_answer::Unanswered::Convert
                            | super::short_answer::Unanswered::LeftOut,
                        ) => return Err("shim_unavailable"),
                        Err(super::short_answer::Unanswered::TurnNotes(error)) => {
                            tracing::warn!(target: "opencode2", %session, %error,
                                "a model step was refused: its turn notes could not be read");
                            return Ok(
                                json!({"managed": true, "refused": "tool_result_unrecorded"}),
                            );
                        }
                        Err(super::short_answer::Unanswered::Rides(error)) => {
                            tracing::warn!(target: "opencode2", %session, %error,
                                "a model step was refused: the sends riding its new tool results could not be read");
                            return Ok(
                                json!({"managed": true, "refused": "tool_result_unrecorded"}),
                            );
                        }
                    };
                    // The plan notes the plugin places after their runs' starting messages.
                    if let Err(error) = self.runner.answer_plan_notes(reference, &mut surface) {
                        tracing::warn!(target: "opencode2", %session, %error,
                            "a model step was refused: its plan notes could not be read");
                        return Ok(json!({"managed": true, "refused": "plan_notes_unavailable"}));
                    }
                    // The cache policy the request's run renders under, which the plugin
                    // hands to the auth plugin through the routing handle's `cache()`.
                    self.runner
                        .answer_cache(reference, super::HARNESS, provider, &mut surface)
                        .map_err(|_| "shim_unavailable")?;
                    // What the plugin keys a report about this request with, should it have
                    // to queue one: the run the request belongs to and the store it was
                    // answered from.
                    surface["store_epoch"] = json!(self.runner.store_epoch_token());
                    if let Some(run_id) = self.runner.media_request_run_id(reference) {
                        surface["report"] = json!({"run_id": run_id});
                    }
                    // The request goes out under the plan generation this surface carries
                    // (a run's first request offered a pending change carries that change's).
                    if let Some(generation) = surface["generation"].as_u64() {
                        self.runner.request_handed(reference, generation);
                    }
                    // The tools' digest, which the plugin keeps with the request it sends and
                    // names back when it next holds it (`held.tools`), so a run whose tools
                    // differ under the same plan generation is answered in full.
                    if surface["tools"].is_array() {
                        surface["tools_digest"] =
                            json!(super::short_answer::tools_digest(&surface["tools"]));
                    }
                    // What the plugin is told of the request it holds. Last, so everything
                    // above works on the whole surface.
                    if let Some(held) = held_answer {
                        super::short_answer::answer(&mut surface, held);
                    }
                    // What the plugin can check by itself until the next answered step.
                    let asks = crate::runner::step_asks::Asks::of(
                        planned.map(|planned| planned.rode).unwrap_or_default(),
                        limits["every_step"] == true,
                    )
                    .set_up(set_up)
                    .act(true);
                    surface["asks"] = serde_json::to_value(asks).map_err(|_| "shim_unavailable")?;
                    // The request goes out as answered, unless it was offered a plan change:
                    // the plugin renders under it first and confirms it, and a request whose
                    // render fails is asked for again as its run's first.
                    if surface["install"] != true {
                        self.stepped_out(reference);
                    }
                } else {
                    // A prompt is being admitted: whether the first request of the run it
                    // starts has anything to ask for (`Runner::run_start_asks`).
                    let asks = self.runner.run_start_asks(reference);
                    if let Some(cap) = self
                        .runner
                        .surface_output_limit(reference)
                        .map_err(|_| "shim_unavailable")?
                    {
                        surface["limits"] = json!({"max_output_tokens": cap, "output_exact": true});
                    }
                    surface["run_start"] = json!({"asks": asks});
                    if let Some(tools) = self
                        .runner
                        .pending_tools_to_register(reference, &surface)
                        .map_err(|_| "shim_unavailable")?
                    {
                        surface["register_tools"] = tools;
                    }
                }
                self.runner
                    .answer_media_limits_if_full(reference, &mut surface)
                    .await;
                self.runner
                    .answer_media_notes_if_full(reference, &mut surface)
                    .await;
                self.runner
                    .answer_message_exclusions(reference, &mut surface)
                    .map_err(|_| "shim_unavailable")?;
                if let Some(triggers) = value["restart_triggers"].as_array().filter(|_| {
                    resuming && surface["managed"] == true && surface.get("refused").is_none()
                }) {
                    let triggers: Vec<_> = triggers.iter().filter_map(Value::as_str).collect();
                    self.runner
                        .confirm_restart_step(reference, &triggers)
                        .await
                        .map_err(|_| "shim_unavailable")?;
                }
                if let Some(version) = surface["view_version"].as_u64() {
                    surface["ack_view"] = json!(self
                        .runner
                        .needs_view_ack(reference, version)
                        .unwrap_or(true));
                }
                self.runner
                    .record_answered_output(reference, &surface["limits"]);
                if trial {
                    surface["model_trial"] = json!(true);
                }
                if step {
                    let choice = self
                        .runner
                        .account_choice(reference)
                        .map_err(|_| "shim_unavailable")?;
                    if let Some(choice) = choice {
                        surface["account_choice"] = json!(choice);
                    }
                }
                // After everything above that reads the tools as the plan offers them.
                crate::runner::pre_tool::serve_waits(&mut surface);
                Ok(surface)
            }
            OUTBOX => self.outbox(reference, session, &value).await,
            SURFACE_CONFIRM => {
                let generation = value["generation"].as_u64().ok_or("invalid_request")?;
                let verified = value["verified"].as_bool().ok_or("invalid_request")?;
                let reason = value["reason"]
                    .as_str()
                    .filter(|reason| reason.len() <= 256 && !reason.chars().any(char::is_control))
                    .unwrap_or("install_not_verified");
                let mut answer = self
                    .runner
                    .confirm_surface(reference, generation, verified, reason)
                    .await
                    .map_err(|_| "shim_unavailable")?;
                if verified {
                    self.tools.forget(session);
                }
                // A confirmation, verified or not, comes once the offered request has been
                // rendered to go out.
                self.stepped_out(reference);
                crate::runner::pre_tool::serve_waits(&mut answer);
                Ok(answer)
            }
            TOOLS_EXECUTE | TOOLS_WAIT | TOOLS_CANCEL => {
                // The last allowed step does not dispatch new calls. `submit_result`
                // is a runner answer, not dispatch: it can complete the run on this
                // step, and calls after it get the submit refusal, not the limit refusal.
                // A tool already sent is still answered from its record.
                let mut structured = None;
                #[cfg(test)]
                let _answered = if path == TOOLS_EXECUTE && !self.tools.recorded(reference, &value)
                {
                    pause_unrecorded_execute(reference).await?
                } else {
                    None
                };
                if path == TOOLS_EXECUTE && !self.tools.recorded(reference, &value) {
                    self.restore_request_guards(reference)?;
                    // Only a run in its last allowed step refuses calls. A run remembered
                    // only for its output limit runs its tools like any other.
                    let last = self
                        .final_steps
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .get(reference)
                        .filter(|run| run.final_step)
                        .map(|run| run.run_id.clone());
                    if last.is_some() && last == self.runner.active_run_id(reference) {
                        structured = self
                            .tools
                            .structured_at_step_limit(reference, &value)
                            .await?;
                        if structured.is_none() {
                            let answer =
                                json!({"accepted": false, "reason": NOT_EXECUTED_AT_STEP_LIMIT});
                            self.publish_tool_finish(reference, &value, &answer);
                            return Ok(answer);
                        }
                    }
                }
                let mut answer = if let Some(reply) = structured {
                    reply
                } else {
                    let host: Arc<dyn crate::runner::host::Host> = self.host.clone();
                    self.tools
                        .call(
                            crate::native_tools::NoticeTarget::Host(host, key.to_owned()),
                            reference,
                            session,
                            match path {
                                TOOLS_EXECUTE => crate::head_tools::ToolOp::Execute,
                                TOOLS_WAIT => crate::head_tools::ToolOp::Wait,
                                _ => crate::head_tools::ToolOp::Cancel,
                            },
                            &value,
                        )
                        .await?
                };
                // A call that has settled is followed by a model request: its answer says
                // when that request has something to ask the module for
                // (`runner::step_asks`). Read now, not kept with the call's record.
                if path != TOOLS_CANCEL && answer.is_object() && answer["pending"] != true {
                    // The request that follows may go out without asking, so a send that
                    // waits for a tool result lands on this call now, and the answer
                    // carries what rides this call's result.
                    let rides_unread = self
                        .answer_rides(reference, session, &value, &mut answer)
                        .await;
                    // `fresh`: this module instance has answered no model request of the
                    // session yet (it started while the session's run was under way). The
                    // next request is then the first it sees, where it sends the provider
                    // its Setup and takes the request's size. A run whose requests so far
                    // all went out without asking is not that: the instance knows the
                    // session from the run before.
                    let fresh = (!self
                        .answered
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .contains(reference))
                    .then_some("fresh");
                    if answer["step_asks"].is_null() {
                        if let Some(why) = rides_unread
                            .then_some("unknown")
                            .or(fresh)
                            .or_else(|| self.runner.step_asks(reference))
                        {
                            answer["step_asks"] = json!(why);
                        }
                    }
                    self.publish_tool_finish(reference, &value, &answer);
                }
                Ok(answer)
            }
            PRE_USER => {
                // The runner's own prompt that resumes a cut step carries no delivery, so
                // the plugin hands it here like typed text. It is not the person's words
                // and passes no hook: a hook that rewrote it (a memory hint appended, say)
                // would hide it from the plugin, and the run would wait for its restart
                // step until the wait expired, refusing every tool call meanwhile.
                if value["blocks"]
                    .as_array()
                    .is_some_and(|blocks| *blocks == [json!(super::RESTART_PROMPT)])
                    && self
                        .runner
                        .waits_for_restart(reference)
                        .map_err(|_| "shim_unavailable")?
                {
                    return Ok(json!({"blocks": [super::RESTART_PROMPT]}));
                }
                // A turn the person typed starts afresh: the last run's step limit is over.
                self.final_steps
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(reference);
                self.transport
                    .request(reference, shim_v4::PRE_USER, value)
                    .await
            }
            ROUTING => self.runner.try_route_account_reply(reference, &value).await,
            // The host is writing a compaction marker: its text and checkpoint, when the
            // runner asked for one; otherwise an empty answer, and the plugin refuses it.
            // The marker the runner's record says it asked for is noted first: a refusal
            // forgets it there, and the failure OpenCode then records after the finished
            // turn must still read as that marker's (`Opencode2Host::asked_markers`).
            MARKER => {
                let asked = self
                    .runner
                    .compaction()
                    .and_then(|compaction| compaction.sessions.awaited_marker(reference).ok())
                    .flatten();
                if let Some(marker) = asked {
                    self.host.marker_asked(session, &marker.id);
                }
                Ok(self
                    .runner
                    .compaction_marker(reference)
                    .map_err(|_| "shim_unavailable")?
                    .unwrap_or_else(|| json!({})))
            }
            // The plugin refused a model request: the run ends with its reason.
            STEP_REFUSED => {
                let reason = value["reason"].as_str().ok_or("invalid_request")?;
                if reason.is_empty()
                    || reason.len() > 64
                    || !reason.bytes().all(|b| b.is_ascii_lowercase() || b == b'_')
                {
                    return Err("invalid_request");
                }
                // Most detail is diagnostic text. A media refusal names a specific
                // limit instead, which belongs on the run error.
                let detail: String = value["detail"]
                    .as_str()
                    .unwrap_or_default()
                    .chars()
                    .take(300)
                    .collect();
                // `unasked`: by what the module had told the plugin, this request had
                // nothing to ask for (`runner::step_asks`), and it was refused all the same.
                let unasked = value["unasked"] == true;
                tracing::warn!(target: "opencode2", session = %reference, %reason, %detail, unasked,
                    "the plugin refused a model request; its run ends with the reason");
                if reason == crate::runner::media_limits::TOO_LARGE {
                    self.runner.refuse_media_step_wire(reference, &value)?;
                } else {
                    self.runner
                        .refuse_step_because(reference, reason, Some(&detail));
                }
                Ok(json!({}))
            }
            STEP_FAILED => self.failed_model_step(reference, &value["error"]).await,
            // The plugin couldn't render the session's compaction view: answered at once
            // with whether to plan the step again.
            STEP_RENDER_FAILED => self.runner.render_failed_answer(reference, &value).await,
            STEP_RENDERED => {
                if value["ack_view"] == true {
                    let version = value["view_version"].as_u64().ok_or("invalid_request")?;
                    self.runner
                        .record_request_render(reference, None, Some(version))
                        .await
                        .map_err(|_| "shim_unavailable")?;
                    return Ok(json!({"view_recorded": true}));
                }
                crate::logging::step_render(session, &value)?;
                self.runner.note_hook_time(super::HARNESS, &value);
                crate::logging::step_render_parts(session, &value);
                crate::logging::step_numbers(session, &value);
                crate::logging::step_joined(session, &value);
                crate::logging::step_asked(session, &value);
                #[cfg(test)]
                super::retry_observation::record(
                    session,
                    || json!({"kind": "step_report", "joined": value["joined"], "asked": value["asked"]}),
                );
                // A request that went out without asking says when it was rendered, and
                // under which plan generation. The generation is kept as an asked step
                // keeps its own: `session.plan_view` tells a reader which generation the
                // session's newest request went out under, and when (`newest_step`).
                if let Some(at_ms) = value["asked"]["unasked_at_ms"].as_u64() {
                    self.runner.request_unasked(reference, at_ms);
                    if let Some(generation) = value["asked"]["generation"].as_u64() {
                        self.runner.request_handed(reference, generation);
                    }
                }
                // The plan notes whose anchor message the request no longer rendered.
                let missing: Vec<String> = value["plan_notes_missing"]
                    .as_array()
                    .into_iter()
                    .flatten()
                    .filter_map(|after| after.as_str().map(str::to_owned))
                    .take(64)
                    .collect();
                self.runner.plan_notes_lost(reference, &missing).await;
                Ok(json!({}))
            }
            ROWS => {
                let marker = value["marker"].as_str().ok_or("invalid_request")?;
                if value["page"]["from"].as_u64().is_some_and(|from| from > 0) {
                    if let Some(rows) = self.runner.continued_marker_rows(reference, marker).await {
                        if let Some(answer) = self
                            .row_texts
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .get(session)
                            .and_then(|kept| kept.continuation(marker, &rows, &value["page"]))
                        {
                            return Ok(answer);
                        }
                    }
                }
                #[cfg(test)]
                {
                    *MARKER_WINDOW_PASSES
                        .lock()
                        .unwrap()
                        .entry(session.to_owned())
                        .or_default() += 1;
                }
                let rows = self
                    .runner
                    .compaction_rows_below(reference, marker)
                    .await
                    .map_err(|refusal| {
                        tracing::info!(target: "opencode2", session = reference, code = %refusal.code,
                            reason = %refusal.message, "the rows below a compaction marker couldn't be read now; the plugin asks again");
                        "shim_unavailable"
                    })?;
                let texts = self.row_texts(session, marker, &rows).await?;
                match value.get("page") {
                    // A plugin that reads the rows in one answer.
                    None => Ok(json!({"row_texts": texts})),
                    Some(page) => Ok(rows_page(&rows, &texts, page)),
                }
            }
            _ => Err("unknown_route"),
        }
    }

    /// The plugin's call `path` for a fork's child session while `flight` is the fork's
    /// question (`runner::fork`). A model request is answered with what the plugin
    /// rebuilds the head's request from, after the fork's own account admission; the
    /// prompt's surface registers the head's tools. Tool-aware asks bind callbacks to
    /// the run that prompted them; only the shared fork gate can dispatch a call.
    async fn fork_request(
        &self,
        flight: &Arc<crate::runner::fork::Flight>,
        path: &str,
        value: &Value,
    ) -> Value {
        use crate::runner::fork::{tools, NOT_ASKING, TOOL_CALL_REFUSED};
        let harness = crate::opencode2::HARNESS;
        let matched = value["run_id"] == flight.run_id;
        if flight.tool_run.get().is_none() && value.get("run_id").is_some() {
            return fork_idle(path, value);
        }
        let tool_refusal = || json!({"accepted": true, "result": {"outcome": "completed", "result": tools::TOOL_REFUSAL}});
        if let Some(run) = flight.tool_run.get() {
            match path {
                SURFACE if value["step"] == true => {
                    if !matched {
                        return json!({"managed": true, "refused": NOT_ASKING});
                    }
                    if let Err(refusal) = self.host.report_fork_steps(&self.runner, flight).await {
                        let code = refusal.code.clone();
                        flight.refuse(refusal);
                        return json!({"managed": true, "refused": code});
                    }
                    let mut answer = self
                        .runner
                        .fork_step_for(harness, &flight.fork_id, &flight.run_id)
                        .await;
                    answer["fork_tools"] = json!(run.policy.allowed_tools.is_some());
                    if let Some(framing) = &run.policy.framing {
                        answer["framing"] = json!(framing);
                    }
                    return answer;
                }
                SURFACE if value["fork_catalog"] == true || value["fork_base"] == true => {
                    if !matched {
                        return json!({"managed": true, "refused": NOT_ASKING});
                    }
                    if value["fork_catalog"] == true {
                        self.runner.fork_tool_base(
                            harness,
                            &flight.fork_id,
                            &flight.run_id,
                            value["generation"].as_u64(),
                        );
                        return json!({"managed": true});
                    }
                }
                TOOLS_EXECUTE if run.policy.allowed_tools.is_some() => {
                    let (Some(step), Some(mid), Some(tool), Some(call_id)) = (
                        value["step"].as_u64(),
                        value["message_id"].as_str(),
                        value["tool"].as_str(),
                        value["call_id"].as_str(),
                    ) else {
                        return tool_refusal();
                    };
                    if !matched || step == 0 || flight.steps() != step {
                        return tool_refusal();
                    }
                    let Some(reply) = self.host.fork_tool_reply(flight, step, mid).await else {
                        return tool_refusal();
                    };
                    let position = super::tool_step::stored_position(mid, call_id, &reply);
                    let outcome = self
                        .runner
                        .fork_tool_execute(
                            harness,
                            &flight.fork_id,
                            &flight.run_id,
                            step,
                            tool,
                            call_id,
                            value["args"].clone(),
                            position,
                        )
                        .await;
                    return json!({"accepted": true, "result": outcome});
                }
                STEP_REFUSED if !matched || value["reason"] == crate::runner::fork::STEP_LIMIT => {
                    return json!({});
                }
                OUTBOX => {
                    let acks: Vec<Value> = queued(value)
                        .iter()
                        .map(|entry| {
                            if entry["kind"] == "refused"
                                && entry["run_id"] == flight.run_id
                                && entry["reason"] != crate::runner::fork::STEP_LIMIT
                            {
                                refuse_fork(flight, entry);
                            }
                            json!({"acked": true})
                        })
                        .collect();
                    return json!({"acks": acks});
                }
                _ => {}
            }
        }
        match path {
            // Asked before a fork's first model request, by a plugin that kept none of
            // the head's requests: what to rebuild the head's last request from.
            SURFACE if value["fork_base"] == true => {
                let model = value["model"].as_str().filter(|model| !model.is_empty());
                self.runner.fork_base(flight, model).await
            }
            SURFACE if value["step"] == true => self.runner.fork_step(flight).await,
            SURFACE => flight.tools.clone(),
            STEP_REFUSED => {
                refuse_fork(flight, value);
                json!({})
            }
            // A plugin that keeps a report queue sends a fork's step refusal through it:
            // each refusal is applied to the question being asked, as on its own route.
            OUTBOX => {
                let acks: Vec<Value> = queued(value)
                    .iter()
                    .map(|entry| {
                        if entry["kind"] == "refused" && entry.get("run_id").is_none() {
                            refuse_fork(flight, entry);
                        }
                        json!({"acked": true})
                    })
                    .collect();
                json!({"acks": acks})
            }
            ROUTING if value["op"] == "account_for" => {
                flight.routing_reply(value["paid_credits"] == true)
            }
            ROUTING if value["op"] == "report" && value["report"]["outcome"] == "served" => {
                flight.mark_admission_used();
                json!({})
            }
            TOOLS_EXECUTE | TOOLS_WAIT | TOOLS_CANCEL => {
                json!({"accepted": false, "reason": TOOL_CALL_REFUSED})
            }
            _ => json!({}),
        }
    }

    /// Whether a model request of session `native` whose newest stored message is `newest`
    /// needs the session's new messages brought in before it is answered. It doesn't only
    /// when the runner already stores that message and the driver (which follows the
    /// OpenCode server's event stream and runs the passes that bring messages in) holds
    /// no in-place rewrite of a stored message waiting for a pass, since a pass would then
    /// bring nothing the step reads. A request that names no message always needs one.
    fn bring_in_needed(&self, native: &str, newest: Option<&str>) -> bool {
        newest.is_none_or(|mid| self.host.bring_in_needed(native, mid))
    }

    /// Bring session `native`'s new messages in before a model request is answered.
    async fn bring_in(&self, native: &str) -> Result<(), &'static str> {
        #[cfg(test)]
        {
            *STEP_PASSES
                .lock()
                .unwrap()
                .entry(native.to_owned())
                .or_default() += 1;
        }
        self.host
            .bring_in(native)
            .await
            .map(|_| ())
            .map_err(|error| bring_in_failure(&error))
    }

    /// Each of `rows`, the runner's rows below compaction marker `marker` of OpenCode
    /// session `native`, as the JSON text OpenCode wrote for it. The runner holds its rows
    /// decoded, and a decoded object keeps no key order, while the plugin must rebuild
    /// each message with exactly the bytes OpenCode built it with before the marker, or the
    /// request after the marker rewrites the model provider's prompt cache. A text read
    /// before is used again while it still decodes to the runner's row, so a request
    /// asks the server nothing once the texts are kept; a row not read yet, or one
    /// OpenCode rewrote since, is read again. Only the current marker's rows are kept, and
    /// only for sessions the module still hosts.
    async fn row_texts(
        &self,
        native: &str,
        marker: &str,
        rows: &[Row],
    ) -> Result<Vec<String>, &'static str> {
        use futures_util::StreamExt as _;
        let lock = || self.row_texts.lock().unwrap_or_else(|p| p.into_inner());
        let hosted: std::collections::HashSet<String> = self
            .host
            .hosted_sessions()
            .into_iter()
            .map(|(_, _, native)| native)
            .collect();
        let mut kept = {
            let mut all = lock();
            all.retain(|session, _| hosted.contains(session));
            all.remove(native)
                .filter(|kept| kept.marker == marker)
                .unwrap_or_default()
        };
        let mut texts = kept.reuse(rows);
        let mut matched = true;
        let mut missing: Vec<usize> = (0..rows.len()).filter(|&at| texts[at].is_none()).collect();
        if !missing.is_empty() {
            // OpenCode answers between the turns of all its chats, one message at a time, and a
            // model request waits here. So its database is read first.
            let (server, session) = (self.host.server_key(), native.to_owned());
            let wanted: Vec<(usize, Row)> =
                missing.iter().map(|&at| (at, rows[at].clone())).collect();
            let read = tokio::task::spawn_blocking(move || {
                let mids: Vec<&str> = wanted
                    .iter()
                    .filter_map(|(_, row)| row["id"].as_str())
                    .collect();
                let mut found = super::content::texts_on_disk(&server, &session, &mids);
                let of_row = |(at, row): &(usize, Row)| {
                    let text = found.remove(row["id"].as_str()?)?;
                    // One that was rewritten since the runner read it is asked for below.
                    decodes_to(&text, row).then_some((*at, text))
                };
                wanted.iter().filter_map(of_row).collect::<Vec<_>>()
            });
            for (at, text) in read.await.unwrap_or_default() {
                texts[at] = Some(text);
            }
            missing.retain(|&at| texts[at].is_none());
        }
        if !missing.is_empty() {
            let client = self.host.client().await.map_err(|_| "shim_unavailable")?;
            let mids: Vec<String> = missing
                .iter()
                .map(|&at| rows[at]["id"].as_str().unwrap_or_default().to_owned())
                .collect();
            let reads = mids.into_iter().map(|mid| {
                let client = client.clone();
                async move { client.message_text(native, &mid).await }
            });
            let read: Vec<_> = futures_util::stream::iter(reads)
                .buffered(8)
                .collect()
                .await;
            #[cfg(test)]
            {
                *ROW_TEXT_READS
                    .lock()
                    .unwrap()
                    .entry(native.to_owned())
                    .or_default() += read.len() as u64;
            }
            for (at, text) in missing.into_iter().zip(read) {
                let text = text
                    .map_err(|_| "shim_unavailable")?
                    .ok_or("shim_unavailable")?;
                let decoded: Value = serde_json::from_str(&text).map_err(|_| "shim_unavailable")?;
                if decoded["id"] != rows[at]["id"] {
                    return Err("shim_unavailable");
                }
                // OpenCode rewrote the row since the runner last read it: what it serves
                // now is what it would build the request from without the marker, and the
                // runner reads the rewrite at its next pass.
                if !same_message(&decoded, &rows[at]) {
                    matched = false;
                    tracing::warn!(target: "opencode2", session = %native, message_id = %rows[at]["id"],
                        "a row below the compaction marker differs from the runner's copy");
                }
                texts[at] = Some(text);
            }
        }
        let texts: Vec<String> = texts.into_iter().map(Option::unwrap_or_default).collect();
        kept.marker = marker.to_owned();
        kept.texts = rows
            .iter()
            .zip(&texts)
            .filter_map(|(row, text)| Some((row["id"].as_str()?.to_owned(), text.clone())))
            .collect();
        kept.remember(rows, matched);
        lock().insert(native.to_owned(), kept);
        Ok(texts)
    }

    /// Apply the run limits to a request's surface, or refuse a step past the limit or
    /// continuing an ended run. Guard a final step so its tools do not run, and remember
    /// final steps and output-limited runs so a continuation can be refused.
    fn apply_step_limits(
        &self,
        reference: &str,
        limits: &Value,
        surface: &mut Value,
    ) -> Result<Option<&'static str>, &'static str> {
        if limits.as_object().is_none_or(|limits| limits.is_empty()) {
            return Ok(None);
        }
        if limits["tool_loop"] == true {
            return Ok(Some(
                cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP,
            ));
        }
        if limits["three_cuts"] == true {
            self.runner
                .end_guarded_run(
                    reference,
                    limits["run_id"].as_str().ok_or("shim_unavailable")?,
                    cortexkit_role_llm_runner::errors::provider_codes::OUTPUT_LIMIT,
                )
                .map_err(|_| "shim_unavailable")?;
            return Ok(Some(OUTPUT_LIMIT_REACHED));
        }
        self.restore_request_guards(reference)?;
        if limits["cut"] == true {
            let refusal = if limits["reached"] == true {
                MAX_STEPS_REACHED
            } else {
                OUTPUT_LIMIT_REACHED
            };
            self.runner
                .complete_cut_answer(
                    reference,
                    limits["run_id"].as_str().ok_or("shim_unavailable")?,
                    refusal,
                )
                .map_err(|_| "shim_unavailable")?;
            return Ok(Some(refusal));
        }
        if limits["reached"] == true {
            return Ok(Some(MAX_STEPS_REACHED));
        }
        let mut finals = self.final_steps.lock().unwrap_or_else(|p| p.into_inner());
        // A request after the remembered run has ended, with no new run since: OpenCode
        // is continuing that turn past its limit. A run ends `max_steps` as soon as its
        // last step is stored with a tool call, and OpenCode then asks again with the
        // call's failed result; an answer cut at its output limit ends its run, and
        // OpenCode asks again to continue it. A turn the person types clears this first
        // (`PRE_USER`).
        if limits["run_id"].is_null() && finals.contains_key(reference) {
            return Ok(Some(if limits["max_steps"].is_u64() {
                MAX_STEPS_REACHED
            } else {
                OUTPUT_LIMIT_REACHED
            }));
        }
        match limits["run_id"].as_str() {
            Some(run) if limits["final_step"] == true || limits["max_output_tokens"].is_u64() => {
                finals.insert(
                    reference.to_owned(),
                    LimitedRun {
                        run_id: run.to_owned(),
                        final_step: limits["final_step"] == true,
                    },
                );
            }
            _ => {
                finals.remove(reference);
            }
        }
        surface["limits"] = json!({
            "max_output_tokens": limits["max_output_tokens"],
            "final_step": limits["final_step"] == true,
        });
        if limits["output_exact"] == true {
            surface["limits"]["output_exact"] = json!(true);
        }
        if limits["temperature"].is_number() {
            surface["limits"]["temperature"] = limits["temperature"].clone();
        }
        if limits["reasoning_mode"].is_string() {
            surface["limits"]["reasoning_mode"] = limits["reasoning_mode"].clone();
        }
        Ok(None)
    }
}

/// Bytes in the text the OpenCode adapter stores from a provider result. A successful
/// result keeps its text blocks separately. A result the adapter rejects as a tool error
/// becomes one error message whose text blocks are joined with newlines.
fn opencode2_result_bytes(result: &Value, error: bool) -> usize {
    if let Some(text) = result.as_str().or_else(|| result["output"].as_str()) {
        return text.len();
    }
    if let Some(blocks) = result["content"].as_array() {
        let mut texts = blocks
            .iter()
            .filter(|block| block["type"] == "text")
            .filter_map(|block| block["text"].as_str())
            .peekable();
        let mut bytes = 0;
        while let Some(text) = texts.next() {
            bytes += text.len();
            if error && texts.peek().is_some() {
                bytes += 1;
            }
        }
        bytes
    } else {
        // The adapter uses JSON.stringify for a result without text or content.
        result.to_string().len()
    }
}

/// Reproduce the text selection in the OpenCode plugin's tool adapter without changing
/// the answer it receives. In particular, an ordinary provider failure is thrown as the
/// outcome's JSON, while these three outcomes have their own adapter error messages.
fn opencode2_answer_output_bytes(answer: &Value, ok: bool) -> usize {
    let outcome = &answer["result"];
    if ok {
        return outcome
            .get("result")
            .map_or(0, |result| opencode2_result_bytes(result, false));
    }
    if answer["accepted"] == false {
        return answer["reason"].as_str().unwrap_or("tool_refused").len();
    }
    match outcome["outcome"].as_str() {
        Some("completed") => opencode2_result_bytes(&outcome["result"], true),
        Some("provider_error") if outcome["code"] == "call_not_run" => outcome["message"]
            .as_str()
            .map_or_else(|| outcome.to_string().len(), str::len),
        Some("cancelled") => "The call was cancelled before it finished, so it may have run partly or fully. Check its effects before repeating it.".len(),
        Some("outcome_unknown") if outcome["code"] == "provider_route_closed" => "The connection to the tool provider closed during the call. Its outcome is unknown; check its effects before repeating it.".len(),
        Some(_) => outcome.to_string().len(),
        None => json!({"outcome":"invalid_reply"}).to_string().len(),
    }
}

impl Endpoint {
    fn publish_tool_finish(&self, reference: &str, request: &Value, answer: &Value) {
        let Some(key) = request["call_key"].as_str() else {
            return;
        };
        let Some((mid, call)) = key.split_once('/') else {
            return;
        };
        if mid.is_empty() || call.is_empty() || request["call_id"] != call {
            return;
        }
        // A delivered provider answer can fail as a tool result. The bridge can publish
        // this finish before OpenCode records the plugin's rejection in its transcript.
        let result = &answer["result"]["result"];
        let ok = answer["accepted"] != false
            && answer["result"]["outcome"] == "completed"
            && result["isError"] != true
            && !result["error"].is_object();
        let output_bytes = opencode2_answer_output_bytes(answer, ok);
        let event = json!({"type":"tool_finished","mid":mid,"tool_call_id":call,"call_key":key,
            "outcome":if ok { "ok" } else { "error" },"output_bytes":output_bytes,
            "finished_at":crate::now().0,"unless_stored":true});
        let runner = Arc::downgrade(&self.runner);
        let reference = reference.to_owned();
        // The plugin's answer doesn't wait on the host's event stream or a store write.
        tokio::spawn(async move {
            let Some(runner) = runner.upgrade() else {
                return;
            };
            if let Err(error) = runner.ingest_opencode2_tool_finish(&reference, event).await {
                tracing::debug!(target: "opencode2", session_ref = %reference, error,
                    "the tool finish was not taken live; the stored reply can still finish it");
            }
        });
    }

    /// Puts in a settled tool call's `answer` the sends that ride that call's result
    /// (`rides`, as a render plan lists them on the tool part), after landing on it the
    /// sends that wait for a tool result (`Runner::answered_rides`). `call` is the
    /// plugin's request, which names the call by its key. Nothing here fails the call:
    /// it answers `true` when the rides can't be read, and the caller then tells the
    /// plugin that the next request must ask, whose plan lists them.
    async fn answer_rides(
        &self,
        reference: &str,
        session: &str,
        call: &Value,
        answer: &mut Value,
    ) -> bool {
        let Some(call_key) = call["call_key"].as_str() else {
            return false;
        };
        let completed = answer["accepted"] != false && answer["result"]["outcome"] == "completed";
        match self
            .runner
            .answered_rides(reference, call_key, completed)
            .await
        {
            Ok(rides) => {
                if !rides.is_empty() {
                    answer["rides"] = Value::Array(rides);
                }
                false
            }
            Err(error) => {
                tracing::warn!(target: "opencode2", %session, %call_key, %error,
                    "the sends riding a tool call's result could not be read");
                true
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod continuation_bridge_test;

#[cfg(test)]
mod tests {
    mod pre_tool;

    use super::*;
    use super::{bring_in_failure, runs_first_request, BUSY_PASS};
    use crate::runner::stand_in::{fixture, owner, Fixture};
    use crate::RunnerAssembly;

    include!("compaction_away_tests.rs");
    include!("loader_tests.rs");
    include!("rows_below_tests.rs");

    /// A rows answer in pages: each page holds rows up to the byte budget (a larger row
    /// goes alone), `next` names where the following page starts, and a page naming
    /// another set of rows, or none past the first page, is refused `rows_changed`.
    #[test]
    fn rows_are_answered_in_pages_of_a_bounded_size() {
        let rows: Vec<Row> = (0..4)
            .map(|at| Row::new(json!({"id": format!("msg_{at}")})))
            .collect();
        let big = "x".repeat(ROWS_PAGE_BYTES);
        let texts = vec!["a".to_owned(), big.clone(), "b".to_owned(), "c".to_owned()];
        let first = rows_page(&rows, &texts, &json!({"from": 0}));
        assert_eq!(first["row_texts"], json!(["a"]));
        assert_eq!(first["next"], 1);
        let set = first["set"].as_str().unwrap().to_owned();
        let second = rows_page(&rows, &texts, &json!({"from": 1, "set": set}));
        assert_eq!(
            second["row_texts"],
            json!([big]),
            "a row past the budget goes alone"
        );
        assert_eq!(second["next"], 2);
        let last = rows_page(&rows, &texts, &json!({"from": 2, "set": set}));
        assert_eq!(last["row_texts"], json!(["b", "c"]));
        assert!(last.get("next").is_none());
        let moved: Vec<Row> = rows.iter().skip(1).cloned().collect();
        assert_eq!(
            rows_page(&moved, &texts[1..], &json!({"from": 1, "set": set}))["refused"],
            "rows_changed"
        );
        assert_eq!(
            rows_page(&rows, &texts, &json!({"from": 1}))["refused"],
            "rows_changed"
        );
        assert_eq!(
            rows_page(&rows, &texts, &json!({"from": 9, "set": set}))["refused"],
            "rows_changed"
        );
    }

    /// The endpoint of `f`'s session.
    fn endpoint_for(f: &Fixture) -> Arc<Endpoint> {
        let reference = owner().session_ref().unwrap();
        let record = f.runner.session(&reference).unwrap().unwrap();
        let host = Arc::new(Opencode2Host::new(
            f.ledger.clone(),
            crate::opencode2::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: "/not-executed/opencode".into(),
                plugin: "/not-loaded/plugin".into(),
                loader: None,
                providers: json!({}),
                hosts: Default::default(),
            },
            f._dir.path(),
        ));
        host.attached.lock().unwrap().insert(
            record.key.clone(),
            crate::opencode2::Attached {
                session: thalamus_harness::contract::SessionId(
                    record.host.as_ref().unwrap().id.0.clone(),
                ),
                reference,
                directory: "/project".into(),
            },
        );
        Endpoint::new(f.runner.clone(), host)
    }

    #[tokio::test]
    async fn a_tool_answer_finishes_live_before_the_steps_other_call() {
        let mut f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        let mut live = f
            .runner
            .subscribe(&owner, &json!({"from":"live"}))
            .await
            .unwrap();
        let call = |id: &str| {
            json!({"session_id":f.host.only(), "call_id":id,
            "call_key":format!("reply/{id}"), "tool":"bash", "args":{"command":"true"}})
        };
        let fast = call("fast");
        let slow = call("slow");
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        f.provider
            .tool_gates_by_call
            .lock()
            .unwrap()
            .insert("slow".into(), gate.clone());
        let control = |event: Value| json!({"kind":"control","role":"assistant","event":event});
        let start = |id: &str| {
            control(json!({"type":"tool_started","mid":"reply",
            "tool_call_id":id,"name":"bash","arguments":{"command":"true"},"started_at":999_999}))
        };
        let batch = vec![
            control(json!({"type":"message_started","mid":"reply"})),
            start("slow"),
        ];
        f.runner
            .ingest_events(
                &reference,
                crate::bridge::shim_v4::EventBatch { batch, gap: false },
            )
            .await
            .unwrap();

        tokio::select! {
            answer = endpoint.exchange(endpoint.token(), TOOLS_EXECUTE, slow.clone()) => {
                panic!("the slow call answered before its gate opened: {answer:?}");
            }
            observed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
                while !f.provider.requests.lock().unwrap().iter()
                    .any(|(_, body)| body["tool_call_id"] == "slow") {
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
            }) => observed.expect("the slow call was not sent to its provider"),
        }
        let (_, answer) = tokio::time::timeout(
            std::time::Duration::from_secs(2),
            endpoint.exchange(endpoint.token(), TOOLS_EXECUTE, fast.clone()),
        )
        .await
        .expect("the tool answer must not wait for the host's start event");
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        // The plugin can get its answer before the independent native start stream catches up.
        f.runner
            .ingest_events(
                &reference,
                crate::bridge::shim_v4::EventBatch {
                    batch: vec![start("fast")],
                    gap: false,
                },
            )
            .await
            .unwrap();
        let mut events = Vec::new();
        collect_tool_finishes(&f, &mut live, &mut events, 1).await;
        let early = events
            .iter()
            .find(|e| e["type"] == "tool_finished")
            .unwrap();
        assert_eq!(early["tool_call_id"], "fast", "{early}");
        assert_eq!(early["call_key"], "reply/fast", "{early}");
        assert_eq!(early["outcome"], "ok", "{early}");
        assert_eq!(early["output_bytes"], 3, "{early}");
        assert!(early["finished_at"].is_u64(), "{early}");
        assert!(!events.iter().any(|e| e["type"] == "message_finished"));

        f.provider
            .tool_errors
            .lock()
            .unwrap()
            .entry(("aft".into(), "bash".into()))
            .or_default()
            .push_back(crate::native_tools::Outcome::ProviderError {
                code: "probe_failure".into(),
                message: "The slow call failed.".into(),
                detail: Value::Null,
            });
        gate.add_permits(1);
        let (_, answer) = endpoint.exchange(endpoint.token(), TOOLS_WAIT, slow).await;
        assert_eq!(answer["result"]["outcome"], "provider_error", "{answer}");
        collect_tool_finishes(&f, &mut live, &mut events, 2).await;
        let failed = events
            .iter()
            .find(|e| e["type"] == "tool_finished" && e["tool_call_id"] == "slow")
            .unwrap();
        assert_eq!(failed["outcome"], "error", "{failed}");
        // OpenCode stores this outcome's JSON as the plugin error's message.
        let slow_error = serde_json::to_string(&answer["result"]).unwrap();
        assert_eq!(failed["output_bytes"], slow_error.len(), "{failed}");
        assert!(failed["finished_at"].is_u64(), "{failed}");

        // A new runner must not finish either call again, even if the plugin retries its answer.
        let cursor = live.after.take().unwrap();
        drop(live);
        drop(endpoint);
        f.restart();
        let mut live = f
            .runner
            .subscribe(&owner, &json!({"from":cursor}))
            .await
            .unwrap();
        let endpoint = endpoint_for(&f);
        let (_, repeated) = endpoint.exchange(endpoint.token(), TOOLS_WAIT, fast).await;
        assert_eq!(repeated["result"]["outcome"], "completed", "{repeated}");
        let content = [
            json!({"type":"tool","id":"fast","name":"bash","time":{"ran":999_999,"completed":1_000_000},
                "state":{"status":"completed","input":{"command":"true"},"content":[{"type":"text","text":"RAN"}]}}),
            json!({"type":"tool","id":"slow","name":"bash","time":{"ran":999_999,"completed":1_000_000},
                "state":{"status":"error","input":{"command":"true"},"error":slow_error}}),
        ];
        f.host.push(
            json!({"id":"reply","type":"assistant","time":{"created":999_999,"completed":1_000_001},
            "finish":"tool-calls","content":content}),
        );
        f.observe(&reference).await;
        events.extend(
            f.runner
                .poll(&mut live)
                .unwrap()
                .into_iter()
                .map(|frame| frame["event"].clone()),
        );
        let kinds: Vec<_> = events
            .iter()
            .filter(|e| e["mid"] == "reply")
            .map(|e| (e["type"].as_str().unwrap(), e["tool_call_id"].as_str()))
            .collect();
        assert_eq!(
            kinds,
            [
                ("message_started", None),
                ("tool_started", Some("slow")),
                ("tool_started", Some("fast")),
                ("tool_finished", Some("fast")),
                ("tool_finished", Some("slow")),
                ("message_finished", None)
            ]
        );
    }

    #[test]
    fn tool_result_bytes_exclude_success_separators_but_include_error_separators() {
        let result = json!({"content":[
            {"type":"text","text":"first"},
            {"type":"image","mimeType":"image/png","data":"AA=="},
            {"type":"text","text":"second"}
        ]});
        let completed = json!({"result":{"outcome":"completed","result":result.clone()}});
        let mut failed_result = result;
        failed_result["isError"] = json!(true);
        let failed = json!({"result":{"outcome":"completed","result":failed_result}});
        assert_eq!(opencode2_answer_output_bytes(&completed, true), 11);
        assert_eq!(opencode2_answer_output_bytes(&failed, false), 12);
    }

    /// The text OpenCode 2 keeps of a cut answer: a success's text parts as they are, a
    /// failure's joined with `\n` into its error message (`completedToolResult`). Either
    /// way the runner's note starts its own line, and `output_bytes` counts that text.
    #[test]
    fn a_cut_answer_starts_its_note_on_its_own_line_in_what_opencode_keeps() {
        use cortexkit_role_llm_runner::tool_result_limit::cut_note;
        // One line with no line end: only the note part's own `\n` can start its line.
        let kept = "x".repeat(51_200);
        for failed in [false, true] {
            let mut reply = json!({"content":[{"type":"text","text":format!("{kept}y")}]});
            if failed {
                reply["isError"] = json!(true);
                reply["errorCode"] = json!("tool_failed");
            }
            let (outcome, cut) = crate::native_tools::cut_reply_for_test(reply, None, None);
            let note = cut_note(&cut.expect("the answer is over the shared limit"));
            let answer = json!({"accepted":true,"result":outcome});
            let texts: Vec<&str> = answer["result"]["result"]["content"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|part| part["text"].as_str())
                .collect();
            let (kept_text, expected) = if failed {
                (texts.join("\n"), format!("{kept}\n\n{note}"))
            } else {
                (texts.concat(), format!("{kept}\n{note}"))
            };
            assert_eq!(kept_text, expected, "failed: {failed}");
            assert_eq!(
                opencode2_answer_output_bytes(&answer, !failed),
                expected.len(),
                "failed: {failed}"
            );
        }
    }

    #[tokio::test]
    async fn a_failed_tool_answer_counts_the_saved_error_and_cut_note() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        let mut live = f
            .runner
            .subscribe(&owner, &json!({"from":"live"}))
            .await
            .unwrap();
        let control = |event: Value| json!({"kind":"control","role":"assistant","event":event});
        f.runner
            .ingest_events(
                &reference,
                crate::bridge::shim_v4::EventBatch {
                    batch: vec![
                        control(json!({"type":"message_started","mid":"reply"})),
                        control(json!({"type":"tool_started","mid":"reply",
                            "tool_call_id":"failed","name":"bash","arguments":{"command":"true"},
                            "started_at":999_999})),
                    ],
                    gap: false,
                },
            )
            .await
            .unwrap();
        let kept = "x".repeat(51_200);
        // The cut's note part starts with its own line break (llm-runner §11.3.1).
        let note = "\n[The runner cut this result: 0 more lines (10001 bytes) were left out.]";
        let saved_error = format!("{kept}\n{note}");
        let request = json!({"call_id":"failed","call_key":"reply/failed"});
        let answer = json!({"accepted":true,"result":{"outcome":"completed","result":{
            "content":[{"type":"text","text":kept},{"type":"text","text":note}],
            "isError":true
        }}});

        endpoint.publish_tool_finish(&reference, &request, &answer);

        let mut events = Vec::new();
        collect_tool_finishes(&f, &mut live, &mut events, 1).await;
        let failed = events
            .iter()
            .find(|event| event["type"] == "tool_finished")
            .unwrap();
        assert_eq!(failed["outcome"], "error", "{failed}");
        assert_eq!(failed["output_bytes"], saved_error.len(), "{failed}");
    }

    async fn collect_tool_finishes(
        f: &Fixture,
        live: &mut crate::runner::subscribe::Subscription,
        events: &mut Vec<Value>,
        count: usize,
    ) {
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            loop {
                events.extend(
                    f.runner
                        .poll(live)
                        .unwrap()
                        .into_iter()
                        .map(|frame| frame["event"].clone()),
                );
                if events
                    .iter()
                    .filter(|e| e["type"] == "tool_finished")
                    .count()
                    >= count
                {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("expected {count} tool finishes before the host stored the reply: {events:?}")
        });
    }

    #[tokio::test]
    async fn an_interim_hand_back_answer_does_not_finish_the_call_live() {
        use crate::runner::tests_call_yield::{bash_call_key, waiting_bash, yielding};

        let plan = yielding(crate::pi_head::open::tests::head_plan(false, false, false));
        let f = request_fixture(json!({"plan":plan})).await;
        let _gate = waiting_bash(&f.provider);
        let endpoint = endpoint_for(&f);
        let owner = owner();
        let reference = owner.session_ref().unwrap();
        let mut live = f
            .runner
            .subscribe(&owner, &json!({"from":"live"}))
            .await
            .unwrap();
        let batch = vec![
            json!({"kind":"control","role":"assistant","event":{"type":"message_started","mid":"reply"}}),
            json!({"kind":"control","role":"assistant","event":{"type":"tool_started","mid":"reply",
                "tool_call_id":"bash-wait","name":"bash","arguments":{"command":"true"}}}),
        ];
        f.runner
            .ingest_events(
                &reference,
                crate::bridge::shim_v4::EventBatch { batch, gap: false },
            )
            .await
            .unwrap();
        let native = f.host.only();
        let call = json!({"session_id":native,"call_id":"bash-wait","call_key":"reply/bash-wait",
            "tool":"bash","args":{"command":"true"}});
        let (_, (status, answer)) =
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                tokio::join!(
                    async {
                        assert_eq!(bash_call_key(&f.provider).await, "reply/bash-wait");
                        let provider = f.runner.plan_provider().unwrap();
                        crate::native_tools::hand_back(&provider, &native, "person_message")
                            .await
                            .unwrap();
                    },
                    endpoint.exchange(endpoint.token(), TOOLS_EXECUTE, call)
                )
            })
            .await
            .expect("the provider did not hand the waiting call back");
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(
            answer["result"]["result"]["content"][0]["text"], "HANDED_BACK_INTERIM",
            "{answer}"
        );

        // Let the answer's background task run before simulating the host storing the reply.
        tokio::task::yield_now().await;
        let frames = f.runner.poll(&mut live).unwrap();
        assert!(
            frames.iter().any(|f| f["event"]["type"] == "tool_started"),
            "{frames:?}"
        );
        assert!(
            !frames.iter().any(|f| f["event"]["type"] == "tool_finished"),
            "{frames:?}"
        );
    }

    #[tokio::test]
    async fn an_unknown_tool_position_dispatches_without_step_metadata() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        // The call has a key, but the stand-in host has no assistant message named `msg_missing`.
        let call = json!({"session_id": f.host.only(), "call_id": "call_1",
            "call_key": "msg_missing/call_1", "tool": "bash", "args": {"command": "echo hi"}});
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call.clone())
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        let answer = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let mut answer = answer;
            while answer["pending"] == true {
                let (status, next) = endpoint
                    .exchange(endpoint.token(), TOOLS_WAIT, call.clone())
                    .await;
                assert_eq!(status, StatusCode::OK, "{next}");
                answer = next;
            }
            answer
        })
        .await
        .expect("the provider answered the tool call");
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        let requests = f.provider.requests.lock().unwrap();
        let [(_, body)] = requests
            .iter()
            .filter(|(provider, body)| provider == "aft" && body["name"] == "bash")
            .collect::<Vec<_>>()[..]
        else {
            panic!("the provider must receive exactly one bash call: {requests:?}");
        };
        assert_eq!(body["tool_call_id"], "call_1");
        assert!(body.get("step").is_none(), "{body}");
    }

    #[tokio::test]
    async fn opencode2_media_step_refusal_ends_with_the_named_limit() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        let mut subscription = f.runner.subscribe(&binding, &json!({})).await.unwrap();
        let (status, reply) = endpoint
            .exchange(
                endpoint.token(),
                STEP_REFUSED,
                json!({
                    "session_id":f.host.only(), "reason":"media_too_large", "run_id":run, "detail":"count",
                }),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        let ended = f
            .call(&binding, "run.status", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(ended["state"], "error", "{ended}");
        assert_eq!(
            ended["error"]["provider_code"], "media_limit_exceeded",
            "{ended}"
        );
        assert_eq!(
            ended["error"]["detail"],
            json!({"limit":"count","causes":[
                {"code":"too_much_attached","group":"limit","module":"llm-runner","started":"unknown"}
            ]})
        );
        crate::runner::media_limits::samples::check(
            &f.runner,
            &binding,
            &mut subscription,
            &run,
            ended,
            &[f._dir.path()],
        )
        .await;
    }

    #[tokio::test]
    async fn routing_unused_releases_the_choice_on_the_plugin_route() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let fake = crate::routing::tests::Fake::new();
        f.runner
            .set_routing(crate::routing::Relay::new(fake.clone()));
        let native = f.host.only();
        let (status, choice) = endpoint.exchange(endpoint.token(), ROUTING, json!({
            "session_id": native, "op": "account_for", "provider": "anthropic", "model": "claude-opus-5",
        })).await;
        assert_eq!(status, StatusCode::OK, "{choice}");
        let started = fake.observations(1).await;
        let (status, reply) = endpoint
            .exchange(
                endpoint.token(),
                ROUTING,
                json!({
                    "session_id": native, "op": "unused", "ask": started[0]["admission_id"],
                }),
            )
            .await;
        assert_eq!((status, reply), (StatusCode::OK, json!({})));
        let observed = fake.observations(2).await;
        assert_eq!(choice["ask"], started[0]["admission_id"], "{choice}");
        assert_eq!(observed[1]["admission_id"], choice["ask"]);
        assert_eq!(observed[1]["kind"], "run_finished");
        assert_eq!(observed[1]["terminal_reason"], "not_sent");
    }

    /// The plugin's own waiting flag reaches a continuation, and a person's stop during the
    /// wait leaves the next question without an account.
    #[tokio::test]
    async fn a_continuation_through_the_plugin_endpoint_waits_for_a_saved_reset() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let fake = continuation_bridge_test::saved_reset_router();
        f.runner
            .set_routing(crate::routing::Relay::new(fake.clone()));
        let exchange = async |body: Value| {
            let (status, reply) = endpoint.exchange(endpoint.token(), ROUTING, body).await;
            assert_eq!(status, StatusCode::OK, "{reply}");
            reply
        };
        let ask = continuation_bridge_test::waits_for_a_saved_reset(
            &fake,
            json!({"session_id": f.host.only(), "op": "account_for",
                "provider": "anthropic", "model": "claude-opus-5"}),
            &exchange,
        )
        .await;
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        f.call(&binding, "run.cancel", json!({"run_id": run}))
            .await
            .unwrap();
        f.host.stop_turn(&f.host.only());
        f.runner.host_reported(&reference).await;
        let status = f
            .call(&binding, "run.status", json!({"run_id": run}))
            .await
            .unwrap();
        assert_eq!(status["state"], "cancelled", "{status}");
        let asked = fake.account_requests().len();
        assert_eq!(exchange(ask).await["choice"], Value::Null);
        assert_eq!(fake.account_requests().len(), asked);
    }

    #[tokio::test]
    #[ignore = "needs Node with TypeScript support to run the OpenCode bridge"]
    async fn routing_bridge_proof_reaches_the_opencode_continuation() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let (fake, [first, next], expected) = continuation_bridge_test::proof_calls(
            "opencode",
            &f.host.only(),
            "anthropic",
            "claude-opus-5",
            "five_hour",
        );
        f.runner
            .set_routing(crate::routing::Relay::new(fake.clone()));
        let (status, first) = endpoint.exchange(endpoint.token(), ROUTING, first).await;
        assert_eq!(status, StatusCode::OK, "{first}");
        assert_eq!(first["choice"]["credential_id"], "c");
        let (status, result) = endpoint.exchange(endpoint.token(), ROUTING, next).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        continuation_bridge_test::check_proof(&fake, &first, expected).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_keeps_reading_a_delayed_held_result() {
        check_tools_wait_after_restart(RestartReply::Held).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_keeps_reading_a_delayed_unanswered_result() {
        check_tools_wait_after_restart(RestartReply::Unanswered).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_does_not_ask_for_a_withdrawal_that_would_answer_unknown() {
        check_tools_wait_after_restart(RestartReply::UnknownIfWithdrawn).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_expires_then_reports_a_late_result_as_a_notice() {
        check_tools_wait_after_restart(RestartReply::Overdue).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_preserves_withdrawal_without_late_results() {
        check_tools_wait_after_restart(RestartReply::NoLateResults).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_recovers_when_the_old_instance_observes_route_close() {
        check_tools_wait_after_restart(RestartReply::RouteClosed).await;
    }

    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_does_not_defer_a_scope_end() {
        check_tools_wait_after_restart(RestartReply::ScopeEnded).await;
    }

    /// A provider declaring `reply_custody` keeps a call whose route the restart closed
    /// running, and writes its result to its feed only because the call's route opted
    /// in. The restarted module takes it up on the one kept-host recovery path.
    #[tokio::test(start_paused = true)]
    async fn tools_wait_after_restart_takes_a_custody_call_result_from_the_provider() {
        check_tools_wait_after_restart(RestartReply::Custody).await;
    }

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum RestartReply {
        Held,
        Unanswered,
        UnknownIfWithdrawn,
        Overdue,
        NoLateResults,
        RouteClosed,
        ScopeEnded,
        Custody,
    }

    async fn check_tools_wait_after_restart(case: RestartReply) {
        use crate::runner::store::tool_call_records::CallState;
        use std::time::Duration;

        let mut plan = crate::pi_head::open::tests::head_plan(false, false, false);
        if case == RestartReply::Overdue {
            use cortexkit_role_llm_runner::delivery_order::PlanSender;
            plan["senders"] = json!([PlanSender::new("aft").with_idle_start()]);
        }
        let mut f = request_fixture(json!({"plan":plan})).await;
        f.host
            .held
            .store(true, std::sync::atomic::Ordering::Release);
        let reference = owner().session_ref().unwrap();
        let key = "message/held-wait";
        let call = json!({"session_id":f.host.only(), "call_id":"held-wait",
            "call_key":key, "tool":"bash", "args":{"command":"sleep 60"}});
        f.provider
            .result_formats
            .lock()
            .unwrap()
            .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
        f.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content": [{"type": "text", "text": "Waiting."}], "held":{"reason":"running"}}),
        );
        let unanswered = case != RestartReply::Held;
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        if unanswered {
            f.provider.execution_modes.lock().unwrap().push((
                "aft".into(),
                "bash".into(),
                subc_protocol::manifest::ExecutionMode::Mutating,
            ));
            *f.provider.tool_gate.lock().unwrap() = Some(gate.clone());
            if case != RestartReply::NoLateResults {
                f.provider.late_results.lock().unwrap().insert("aft".into());
            }
            if case == RestartReply::Custody {
                f.provider
                    .reply_custody
                    .lock()
                    .unwrap()
                    .insert("aft".into());
                f.provider.custody_results.lock().unwrap().insert(
                    ("aft".into(), "bash".into()),
                    json!({"content":[{"type":"text","text":"AFTER RESTART"}]}),
                );
            }
        }
        let withdrawal = match case {
            RestartReply::UnknownIfWithdrawn => Some("unknown_call"),
            RestartReply::NoLateResults => Some("withdrawn"),
            _ => None,
        };
        if let Some(answer) = withdrawal {
            f.provider
                .withdraw_replies
                .lock()
                .unwrap()
                .insert("aft".into(), [Ok(json!({"answer":answer}))].into());
        }
        let route_close = match case {
            RestartReply::RouteClosed | RestartReply::Custody => {
                Some(subc_client_rs::RouteCloseReason::Restart)
            }
            RestartReply::ScopeEnded => Some(subc_client_rs::RouteCloseReason::ScopeEnded),
            _ => None,
        };
        if let Some(reason) = route_close.clone() {
            f.provider.tool_errors.lock().unwrap().insert(
                ("aft".into(), "bash".into()),
                [crate::native_tools::Outcome::unknown_with_route_end(
                    "provider_route_closed",
                    json!({"cause":"route_closed"}),
                    Some(subc_client_rs::consumer::RouteEndReason::Daemon(reason)),
                )]
                .into(),
            );
        }
        let outstanding = if unanswered {
            CallState::Dispatched
        } else {
            CallState::Held
        };
        // Destroy the earlier runtime so no old call task can collect the result.
        std::thread::scope(|threads| {
            threads.spawn(|| {
                let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
                runtime.block_on(async {
                    let endpoint = endpoint_for(&f);
                    if case == RestartReply::Held {
                        // The plugin learns at once that the tool's own limit no longer counts.
                        let execute = endpoint.exchange(endpoint.token(), TOOLS_EXECUTE, call.clone());
                        let (status, answer) = tokio::time::timeout(Duration::from_secs(10), execute)
                            .await
                            .expect("a held call is told at once");
                        assert_eq!(status, StatusCode::OK, "{answer}");
                        assert_eq!(answer, json!({"pending": true, "held": true}));
                        assert_eq!(f.runner.tool_call_record(&reference, key).unwrap().unwrap().state, outstanding);
                        return;
                    }
                    tokio::select! {
                        answer = endpoint.exchange(endpoint.token(), TOOLS_EXECUTE, call.clone()) =>
                            panic!("the call has no answer yet: {answer:?}"),
                        waited = tokio::time::timeout(Duration::from_secs(10), async {
                            while !f.runner.tool_call_record(&reference, key).unwrap()
                                .is_some_and(|record| record.state == outstanding)
                                || !f.provider.requests.lock().unwrap().iter()
                                    .any(|(_, body)| body["name"] == "bash") {
                                tokio::time::sleep(Duration::from_millis(1)).await;
                            }
                        }) => waited.expect("the earlier instance must dispatch and hold the call")
                    }
                    assert_eq!(f.runner.tool_call_record(&reference, key).unwrap().unwrap().state, outstanding);
                    if route_close.is_some() {
                        f.runner.set_carry_containment(true);
                        let drain = crate::drain::Drain::default();
                        drain.set_runner(&f.runner);
                        assert!(drain.on_draining(crate::drain::Notice {
                            reason: subc_client_rs::RouteCloseReason::Restart,
                            deadline: std::time::SystemTime::now() + Duration::from_secs(30),
                            accepting: false,
                        }).is_none());
                        gate.add_permits(1);
                        let (status, reply) = endpoint.exchange(endpoint.token(), TOOLS_WAIT, call.clone()).await;
                        assert_eq!(status, StatusCode::OK, "{reply}");
                        let saved = f.runner.tool_call_record(&reference, key).unwrap().unwrap();
                        if case == RestartReply::ScopeEnded {
                            assert_eq!(reply["result"]["code"], "provider_route_closed", "{reply}");
                            assert_eq!(reply["result"]["detail"], json!({"cause":"route_closed"}));
                            assert!(reply["result"].get("route_end").is_none());
                            assert_eq!(saved.state, CallState::Done);
                        } else {
                            assert_eq!(reply, json!({"pending":true}));
                            assert_eq!(saved.state, CallState::Dispatched);
                            assert!(saved.outcome.is_none());
                        }
                    }
                });
            }).join().unwrap();
        });
        crate::native_tools::end_late_feeds(&f.ledger);
        if case == RestartReply::ScopeEnded {
            return;
        }
        tokio::task::yield_now().await;
        f.restart();
        let endpoint = endpoint_for(&f);
        let answer = async {
            loop {
                let (status, answer) = endpoint
                    .exchange(endpoint.token(), TOOLS_WAIT, call.clone())
                    .await;
                assert_eq!(status, StatusCode::OK, "{answer}");
                if answer["pending"] != true {
                    break answer;
                }
                if case == RestartReply::Held {
                    assert_eq!(answer, json!({"pending": true, "held": true}));
                }
            }
        };
        tokio::pin!(answer);
        let withdrawals = || {
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(module, body)| module == "aft" && body["name"] == "tool.withdraw")
                .map(|(_, body)| body["arguments"]["call_key"].clone())
                .collect::<Vec<_>>()
        };
        if case == RestartReply::NoLateResults {
            let reply = tokio::time::timeout(Duration::from_secs(5), answer)
                .await
                .unwrap();
            assert_eq!(reply["result"]["code"], "call_not_run", "{reply}");
            assert_eq!(withdrawals(), vec![json!(key)]);
            return;
        }
        let record = f.runner.tool_call_record(&reference, key).unwrap().unwrap();
        let expired = if case == RestartReply::Overdue {
            let remaining = Duration::from_millis(record.deadline_at - crate::now().0);
            let deadline = tokio::time::Instant::now() + remaining;
            let reply = tokio::time::timeout(remaining + Duration::from_secs(1), &mut answer)
                .await
                .expect("the stored reply deadline should end the wait");
            assert!(tokio::time::Instant::now() >= deadline - Duration::from_millis(100));
            assert_eq!(reply["result"]["code"], "result_lost", "{reply}");
            assert_eq!(
                f.runner
                    .tool_call_record(&reference, key)
                    .unwrap()
                    .unwrap()
                    .state,
                CallState::Unknown
            );
            Some(reply)
        } else {
            tokio::select! {
                answer = &mut answer => panic!("the provider has no result yet: {answer}"),
                _ = tokio::time::sleep(Duration::from_secs(45)) => {}
            }
            None
        };
        assert!(
            withdrawals().is_empty(),
            "restart withdrew the outstanding call"
        );
        if unanswered {
            assert!(f
                .provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(module, body)| module == "aft" && body["name"] == "late_results"));
        }
        let scope: crate::management::SessionScope = serde_json::from_str(&record.scope).unwrap();
        if case == RestartReply::Custody {
            assert_eq!(*f.provider.custody_opened.lock().unwrap(), ["aft"]);
            // The call the restart cut finishes at the provider, which writes its outcome
            // to the feed because the call's route opted into reply custody.
            f.provider.finish_custody_calls();
        } else {
            let owner = match &scope.owner {
                subc_protocol::Principal::Reserved { module_id } => {
                    format!("reserved:{module_id}")
                }
                other => panic!("unexpected owner: {other:?}"),
            };
            let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
                "result",
                owner,
                &scope.scope_ref,
                scope.epoch,
                format!("reserved:{}", crate::MODULE_ID),
                &record.provider_key,
                "held-wait-finished",
                1,
            )
            .with_result(json!({"content":[{"type":"text","text":"AFTER RESTART"}]}));
            f.provider
                .late
                .lock()
                .unwrap()
                .push(serde_json::to_value(entry).unwrap());
        }
        let answer = if let Some(expired) = expired {
            let session = f.runner.session(&reference).unwrap().unwrap().host.unwrap();
            tokio::time::timeout(Duration::from_secs(10), async {
                loop {
                    if f.ledger
                        .lock()
                        .unwrap()
                        .session_receipts(&session.id)
                        .unwrap()
                        .iter()
                        .any(|receipt| {
                            receipt.request.text.contains("[LATE TOOL RESULT]")
                                && receipt.request.text.contains("AFTER RESTART")
                        })
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("a result after the deadline should reach the session only as a notice");
            expired
        } else {
            let answer = tokio::time::timeout(Duration::from_millis(4002), answer)
                .await
                .expect("TOOLS_WAIT must keep an inherited call at the waiting pace");
            assert_eq!(
                answer["result"]["result"]["content"][0]["text"], "AFTER RESTART",
                "{answer}"
            );
            let saved = f.runner.tool_call_record(&reference, key).unwrap().unwrap();
            assert_eq!(saved.state, CallState::Done);
            assert_eq!(saved.outcome.as_ref(), Some(&answer["result"]));
            assert!(
                f.ledger
                    .lock()
                    .unwrap()
                    .late_entries("aft", &record.provider_key)
                    .unwrap()
                    .is_empty(),
                "the accepted late entry must be consumed with the outcome"
            );
            answer
        };
        assert_eq!(record.dispatches, 1);
        assert_eq!(
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(module, body)| module == "aft" && body["name"] == "bash")
                .map(|(_, body)| body["call_key"].clone())
                .collect::<Vec<_>>(),
            vec![json!(key)]
        );
        assert!(withdrawals().is_empty());
        assert_eq!(
            endpoint
                .exchange(endpoint.token(), TOOLS_WAIT, call.clone())
                .await
                .1,
            answer
        );
    }

    async fn request_fixture(fields: Value) -> Fixture {
        request_fixture_for(&owner(), fields).await
    }

    async fn request_fixture_for(caller: &crate::runner::Binding, fields: Value) -> Fixture {
        let f = fixture();
        f.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Original system".into());
        f.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content":[{"type":"text","text":"RAN"}]}),
        );
        let mut send = json!({"prompt":"hello", "send_id":"request-guards",
            "model":{"provider":"anthropic","model":"claude-opus-5"},
            "plan":crate::pi_head::open::tests::head_plan(false, false, false)});
        send.as_object_mut()
            .unwrap()
            .extend(fields.as_object().unwrap().clone());
        f.call(caller, "session.send", send).await.unwrap();
        let reference = caller.session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        f
    }

    /// A keyed call that comes while a restart keeping the host is under way is answered
    /// `503 recovering` and sent nowhere, so no provider route the daemon is closing can
    /// swallow it. Asked again once the restart is over, it runs once.
    #[tokio::test]
    async fn a_keyed_call_during_a_restart_that_keeps_the_host_waits_for_the_next_instance() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        f.host.held.store(true, std::sync::atomic::Ordering::SeqCst);
        f.runner.set_carry_containment(true);
        f.runner.set_resume_after_restart(true);
        f.runner.set_restarting_with_hosts(true);
        let call = json!({"session_id":f.host.only(), "request_id":uuid::Uuid::new_v4(),
            "call_id":"drain", "call_key":"message/drain", "tool":"bash", "args":{"command":"true"}});
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call.clone())
            .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer, json!({"error":"recovering"}));
        assert!(f
            .runner
            .tool_call_record(&reference, "message/drain")
            .unwrap()
            .is_none());
        let bash_requests = || {
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body)| body["name"] == "bash")
                .count()
        };
        assert_eq!(bash_requests(), 0);
        f.runner.set_restarting_with_hosts(false);
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call)
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        assert_eq!(bash_requests(), 1);
    }

    #[tokio::test]
    async fn a_keyed_tool_catalog_away_is_503_and_the_same_request_runs_once_afterward() {
        use crate::native_tools::open_test_support::{refusal, Opening, Opens};
        let mut f = request_fixture(json!({})).await;
        let opens = Arc::new(Opens::default());
        let clock = f.clock.clone();
        f.runner = Runner::with_hosts_and_clock(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            std::collections::BTreeMap::from([(
                crate::opencode2::HARNESS.to_owned(),
                f.host.clone() as Arc<dyn crate::runner::host::Host>,
            )]),
            Some(Arc::new(Opening(
                crate::runner::test_fakes::ProviderHandle(f.provider.clone()),
                opens.clone(),
            ))),
            Arc::new(move || clock.load(std::sync::atomic::Ordering::SeqCst)),
        )
        .unwrap();
        f.host.serve(&f.runner);
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&reference);
        *opens.catalog.lock().unwrap() =
            Some(("aft".into(), refusal("module_warming", Value::Null)));
        let call = json!({"session_id":f.host.only(), "request_id":uuid::Uuid::new_v4(),
            "call_id":"away", "call_key":"message/away", "tool":"bash", "args":{"command":"true"}});
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call.clone())
            .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer, json!({"error":"recovering"}));
        assert!(f
            .runner
            .tool_call_record(&reference, "message/away")
            .unwrap()
            .is_none());
        assert_eq!(f.runner.plan_calls_out(&reference), 0);
        assert_eq!(f.runner.active_run_id(&reference), run);
        assert!(f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, body)| body["name"] != "bash"));
        *opens.catalog.lock().unwrap() = None;
        // The lane frozen without `aft` is kept for a moment before it is frozen again.
        tokio::time::pause();
        tokio::time::advance(crate::head_tools::ABSENT_REFREEZE).await;
        tokio::time::resume();
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call.clone())
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
        assert_eq!(
            endpoint
                .exchange(endpoint.token(), TOOLS_EXECUTE, call)
                .await
                .1,
            answer
        );
        assert_eq!(
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .filter(|(_, body)| body["name"] == "bash")
                .count(),
            1
        );
    }

    async fn step(endpoint: &Endpoint, f: &Fixture) -> Value {
        let (status, answer) = endpoint
            .exchange(
                endpoint.token(),
                SURFACE,
                json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),"step":true,
                "provider":"anthropic","model":"claude-opus-5"}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        answer
    }

    /// A minimal host-side model loop: only an admitted step can issue a model
    /// request, and this model's answer asks the actual endpoint to execute bash.
    async fn continuing_model(
        endpoint: &Endpoint,
        f: &Fixture,
        model_requests: &mut usize,
    ) -> Value {
        let answer = step(endpoint, f).await;
        if answer["managed"] == true
            && answer.get("refused").is_none()
            && answer["accepted"] != false
        {
            *model_requests += 1;
            let _ = endpoint
                .exchange(
                    endpoint.token(),
                    TOOLS_EXECUTE,
                    json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                    "call_id":"continuation-tool","tool":"bash","args":{"command":"true"}}),
                )
                .await;
        }
        answer
    }

    #[tokio::test]
    async fn run_request_guards_keep_a_pending_plan_change_out_of_a_restarted_run() {
        let mut f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let first = step(&endpoint, &f).await;
        assert_eq!(first["managed"], true, "{first}");
        assert!(first.get("refused").is_none(), "{first}");
        f.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Changed system".into());
        f.call(
            &owner(),
            "session.refresh",
            json!({"generation":1,"policy":"immediately",
            "plan":crate::pi_head::open::tests::head_plan(false, false, false)}),
        )
        .await
        .unwrap();
        assert!(f
            .runner
            .session(&owner().session_ref().unwrap())
            .unwrap()
            .unwrap()
            .change
            .pending
            .is_some());
        drop(endpoint);
        f.restart();
        let answer = step(&endpoint_for(&f), &f).await;
        assert_ne!(
            answer["install"], true,
            "a pending change was offered in the middle of the run: {answer}"
        );
        assert_eq!(answer["system_text"], "Original system", "{answer}");
        assert!(f
            .runner
            .session(&owner().session_ref().unwrap())
            .unwrap()
            .unwrap()
            .change
            .pending
            .is_some());
    }

    /// A settled tool call's answer says `fresh` until this module instance has answered a
    /// model request of the session, and never after: a later run whose requests go out
    /// without asking is not new to the instance.
    #[tokio::test]
    async fn a_tool_answer_says_fresh_only_until_the_instance_answers_a_request() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let call = |id: &str| {
            json!({"session_id":f.host.only(), "request_id":uuid::Uuid::new_v4(),
                "call_id":id, "call_key":format!("message/{id}"), "tool":"bash",
                "args":{"command":"true"}})
        };
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call("before"))
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["step_asks"], "fresh", "{answer}");
        let first = step(&endpoint, &f).await;
        assert!(first.get("refused").is_none(), "{first}");
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call("after"))
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(answer.get("step_asks").is_none(), "{answer}");
        // The instance has answered a request of the session. Forgetting which run it
        // answered last, as a new run does, doesn't make the session fresh again.
        endpoint.stepped.lock().unwrap().clear();
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call("next-run"))
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(answer.get("step_asks").is_none(), "{answer}");
    }

    /// The request after a tool call may go out without asking, so a send that waits for
    /// a tool result lands on the call the module is answering, and that call's answer
    /// carries it: the plan lists it on the call's tool part, nothing waits any more, and
    /// the answer says nothing must be asked. The same call answered again (the plugin
    /// asks again when an answer is lost) carries the same send. A send that arrives after
    /// that lands on the reply's next call.
    #[tokio::test]
    async fn a_tool_answer_carries_the_send_that_rides_its_result() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        let first = step(&endpoint, &f).await;
        assert!(first.get("refused").is_none(), "{first}");
        // The reply as the host holds it while its calls run.
        f.host.push(
            json!({"id": "m0900", "type": "assistant", "time": {"created": 900},
            "content": [{"type": "text", "text": "a step"},
                {"type": "tool", "id": "call-1", "name": "bash", "state": {"status": "running"}},
                {"type": "tool", "id": "call-2", "name": "bash", "state": {"status": "running"}}]}),
        );
        let send = |id: &str, text: &str| json!({"prompt": text, "send_id": id, "delivery": ["tool_result"]});
        let accepted = f
            .call(&owner(), "session.send", send("ride-1", "FIRST RIDE"))
            .await
            .unwrap();
        assert!(accepted.get("delivered").is_none(), "{accepted}");
        let call = |id: &str| {
            json!({"session_id":f.host.only(), "request_id":uuid::Uuid::new_v4(),
                "call_id":id, "call_key":format!("m0900/{id}"), "tool":"bash",
                "args":{"command":"true"}})
        };
        let texts = |answer: &Value| -> Vec<String> {
            answer["rides"]
                .as_array()
                .into_iter()
                .flatten()
                .map(|ride| ride["text"].as_str().unwrap_or_default().to_owned())
                .collect()
        };
        let (status, answer) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call("call-1"))
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(texts(&answer), ["FIRST RIDE"], "{answer}");
        assert!(answer.get("step_asks").is_none(), "{answer}");
        assert!(!f.runner.send_waits_for_a_result(&reference).unwrap());
        let plan = serde_json::to_value(f.runner.request_ride_plan(&reference).unwrap()).unwrap();
        assert_eq!(plan["items"][0]["mid"], "m0900", "{plan}");
        assert_eq!(plan["items"][0]["parts"][0]["id"], "1", "{plan}");
        assert_eq!(
            plan["items"][0]["parts"][0]["rides"], answer["rides"],
            "{plan}"
        );
        let again = f
            .call(&owner(), "session.send", send("ride-1", "FIRST RIDE"))
            .await
            .unwrap();
        assert_eq!(again["delivered"]["as"], "step", "{again}");
        assert_eq!(again["delivered"]["call_key"], "m0900/call-1", "{again}");
        // The host hasn't finished the message that will hold the call's result.
        assert!(again["delivered"].get("ref").is_none(), "{again}");
        // The call's answer, asked for again, carries the same send.
        let (_, repeated) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call("call-1"))
            .await;
        assert_eq!(texts(&repeated), ["FIRST RIDE"], "{repeated}");
        // A send that arrives before the reply's second call is answered rides that one.
        f.call(&owner(), "session.send", send("ride-2", "SECOND RIDE"))
            .await
            .unwrap();
        let (_, second) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call("call-2"))
            .await;
        assert_eq!(texts(&second), ["SECOND RIDE"], "{second}");
        assert!(second.get("step_asks").is_none(), "{second}");
    }

    /// A request whose plugin still holds the session's last request and appends no tool
    /// result to it carries only results that already went out: a send waiting for a tool
    /// result doesn't land on them, and keeps waiting. A request that appends a result,
    /// or whose plugin doesn't say, carries the send as before.
    #[tokio::test]
    async fn a_send_does_not_land_on_a_result_the_plugin_already_sent() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        let first = step(&endpoint, &f).await;
        assert!(first.get("refused").is_none(), "{first}");
        f.host.push(json!({"id": "m0900", "type": "assistant",
            "time": {"created": 900, "completed": 900}, "finish": "tool-calls",
            "content": [{"type": "tool", "id": "call-1", "name": "bash",
                "state": {"status": "completed", "input": {}, "output": "RAN"}}]}));
        f.observe(&reference).await;
        let send = json!({"prompt": "LATE RIDE", "send_id": "late-ride",
            "delivery": ["tool_result"]});
        f.call(&owner(), "session.send", send.clone())
            .await
            .unwrap();
        assert!(f.runner.send_waits_for_a_result(&reference).unwrap());
        let request = |fresh: Option<bool>| {
            let mut body = json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                "step":true,"provider":"anthropic","model":"claude-opus-5",
                "held":{"generation":1,"view":null,"epoch":0,"through":"m0900","tail":[],"next":1}});
            if let Some(fresh) = fresh {
                body["fresh_results"] = json!(fresh);
            }
            body
        };
        // The request sent again: it appends nothing to what the plugin holds.
        let (status, answer) = endpoint
            .exchange(endpoint.token(), SURFACE, request(Some(false)))
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(answer.get("refused").is_none(), "{answer}");
        assert!(
            f.runner.send_waits_for_a_result(&reference).unwrap(),
            "the send landed on a result that had already gone out: {answer}"
        );
        assert!(f.runner.request_ride_plan(&reference).unwrap().is_none());
        // A request that appends a tool result carries it.
        let (status, answer) = endpoint
            .exchange(endpoint.token(), SURFACE, request(Some(true)))
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert!(!f.runner.send_waits_for_a_result(&reference).unwrap());
        let again = f.call(&owner(), "session.send", send).await.unwrap();
        assert_eq!(again["delivered"]["call_key"], "m0900/call-1", "{again}");
        assert_eq!(again["delivered"]["ref"], "m0900", "{again}");
    }

    /// In a session with no compaction plan, a send riding the tool result of a message the
    /// request appends leaves the request joined: the short answer lists the send by its
    /// call, which the plugin appends to that result, instead of an answer in full.
    #[tokio::test]
    async fn a_ride_on_an_appended_result_is_answered_short_by_its_call() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        let first = step(&endpoint, &f).await;
        assert!(first.get("refused").is_none(), "{first}");
        f.host.push(json!({"id": "m0900", "type": "assistant",
            "time": {"created": 900, "completed": 900}, "finish": "tool-calls",
            "content": [{"type": "tool", "id": "call-1", "name": "bash",
                "state": {"status": "completed", "input": {}, "output": "RAN"}}]}));
        f.observe(&reference).await;
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "A NUDGE", "send_id": "nudge", "delivery": ["tool_result"]}),
        )
        .await
        .unwrap();
        let request = json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
            "step":true,"provider":"anthropic","model":"claude-opus-5","fresh_results":true,
            "held":{"generation":0,"view":null,"epoch":0,"through":"m0100",
                "tail":[{"mid":"m0900","tags":[]}],"next":1}});
        let (status, answer) = endpoint.exchange(endpoint.token(), SURFACE, request).await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["held"]["same"], true, "{answer}");
        assert_eq!(answer["held"]["tail"], json!([]), "{answer}");
        assert_eq!(
            answer["held"]["rides"]["call-1"][0]["text"], "A NUDGE",
            "{answer}"
        );
        for held_by_plugin in ["system_text", "tools", "ride_plan"] {
            assert!(
                answer.get(held_by_plugin).is_none(),
                "{held_by_plugin}: {answer}"
            );
        }
        assert!(!f.runner.send_waits_for_a_result(&reference).unwrap());
    }

    /// A run's first request can go out without asking, so the first request of a run
    /// that the module answers may be a later one, and it need not follow a tool result:
    /// here it carries a message that joined the run. A plan change that arrived during
    /// the run is offered at the next run's first request, never at this one.
    #[tokio::test]
    async fn a_request_of_a_run_that_holds_a_reply_is_not_its_first() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        // The run's first request went out without asking; its reply is stored, and the
        // turn goes on.
        f.host.push(json!({"id": "m0900", "type": "assistant",
            "time": {"created": 900, "completed": 900}, "finish": "tool-calls",
            "content": [{"type": "text", "text": "a step"}]}));
        f.observe(&reference).await;
        assert!(f.runner.holds_message(&reference, "m0900").unwrap());
        assert!(f.runner.active_run_id(&reference).is_some());
        assert!(f.runner.run_has_a_reply(&reference).unwrap());
        f.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Changed system".into());
        f.call(
            &owner(),
            "session.refresh",
            json!({"generation":1,"policy":"immediately",
            "plan":crate::pi_head::open::tests::head_plan(false, false, false)}),
        )
        .await
        .unwrap();
        let answer = step(&endpoint, &f).await;
        assert_ne!(
            answer["install"], true,
            "a pending change was offered in the middle of the run: {answer}"
        );
        assert_eq!(answer["system_text"], "Original system", "{answer}");
        assert!(f
            .runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .change
            .pending
            .is_some());
    }

    #[tokio::test]
    async fn run_request_guards_refuse_a_tool_at_the_step_limit_after_restart() {
        let mut f = request_fixture(json!({"stop_when":{"max_steps":1}})).await;
        let endpoint = endpoint_for(&f);
        let answer = step(&endpoint, &f).await;
        assert_eq!(answer["limits"]["final_step"], true, "{answer}");
        drop(endpoint);
        f.restart();
        f.provider.requests.lock().unwrap().clear();
        let endpoint = endpoint_for(&f);
        let (status, answer) = endpoint
            .exchange(
                endpoint.token(),
                TOOLS_EXECUTE,
                json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                "call_id":"last-step-tool","tool":"bash","args":{"command":"true"}}),
            )
            .await;
        assert!(
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .all(|(_, body)| body["name"] != "bash"),
            "a final-step tool reached its provider after restart"
        );
        assert_eq!(status, StatusCode::OK);
        assert_eq!(answer["reason"], NOT_EXECUTED_AT_STEP_LIMIT, "{answer}");
    }

    #[tokio::test]
    async fn an_output_capped_run_runs_its_tools_before_its_last_step() {
        let f = request_fixture(json!({"generation":{"max_output_tokens":32000}})).await;
        let endpoint = endpoint_for(&f);
        let answer = step(&endpoint, &f).await;
        assert_eq!(answer["limits"]["max_output_tokens"], 32000, "{answer}");
        assert!(answer["limits"].get("output_exact").is_none(), "{answer}");
        assert_eq!(answer["limits"]["final_step"], false, "{answer}");
        assert_eq!(answer["asks"]["every_step"], true, "{answer}");
        let (status, answer) = endpoint
            .exchange(
                endpoint.token(),
                TOOLS_EXECUTE,
                json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                "call_id":"capped-tool","tool":"bash","args":{"command":"true"}}),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(answer["reason"], NOT_EXECUTED_AT_STEP_LIMIT, "{answer}");
        assert!(
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(_, body)| body["name"] == "bash"),
            "an output-capped run's first tool call never reached its provider: {answer}"
        );
    }

    #[tokio::test]
    async fn run_request_guards_allow_tools_in_an_output_capped_run_after_restart() {
        output_capped_run_dispatches_after_restart(false, true).await;
    }

    #[tokio::test]
    async fn run_request_guards_allow_tools_with_a_legacy_final_step_fact_after_restart() {
        output_capped_run_dispatches_after_restart(true, true).await;
    }

    #[tokio::test]
    async fn run_request_guards_allow_tools_with_an_unbacked_legacy_fact_after_restart() {
        output_capped_run_dispatches_after_restart(true, false).await;
    }

    async fn output_capped_run_dispatches_after_restart(legacy: bool, keep_answer: bool) {
        let mut f = request_fixture(json!({"generation":{"max_output_tokens":32000}})).await;
        let reference = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        assert_eq!(f.runner.run_limits(&reference).unwrap().max_steps, None);
        let answer = step(&endpoint_for(&f), &f).await;
        assert_eq!(answer["report"]["run_id"], run, "{answer}");
        assert_eq!(answer["limits"]["max_output_tokens"], 32000, "{answer}");
        assert_eq!(answer["limits"]["final_step"], false, "{answer}");
        if legacy {
            let updated = f
                .store
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "UPDATE harness_runner_run_request_facts SET final_step=1 WHERE session_ref=?1 AND run_id=?2",
                        [&reference, &run],
                    )
                })
                .unwrap();
            assert_eq!(updated, 1);
        }
        if !keep_answer {
            let deleted = f
                .store
                .with_conn_fenced(|tx| {
                    tx.execute(
                        "DELETE FROM harness_runner_request_answers WHERE session_ref=?1 AND route=?2",
                        [&reference, SURFACE],
                    )
                })
                .unwrap();
            assert_eq!(deleted, 1);
        }
        assert_tool_dispatch_after_restart(&mut f, &reference, &run).await;
        let facts = f.runner.run_request_facts(&reference).unwrap().unwrap();
        assert_eq!(facts.run_id, run);
        assert_eq!(
            facts.final_step, legacy,
            "restoring must not rewrite the row"
        );
    }

    #[tokio::test]
    async fn run_request_guards_use_the_answered_step_not_the_next_step_after_restart() {
        let mut f = request_fixture(json!({
            "generation":{"max_output_tokens":32000},"stop_when":{"max_steps":2}
        }))
        .await;
        let reference = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        let answer = step(&endpoint_for(&f), &f).await;
        assert_eq!(answer["limits"]["final_step"], false, "{answer}");
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "UPDATE harness_runner_run_request_facts SET final_step=1 WHERE session_ref=?1 AND run_id=?2",
                    [&reference, &run],
                )
            })
            .unwrap();
        // The runner can store the earlier response before its tool reaches the module.
        f.host.push(json!({"id":"m0900","type":"assistant",
            "time":{"created":900,"completed":900},"finish":"tool-calls",
            "content":[{"type":"text","text":"a step"}]}));
        f.observe(&reference).await;
        let next = f.runner.step_limits(&reference).unwrap();
        assert_eq!(next["final_step"], true, "{next}");
        assert_tool_dispatch_after_restart(&mut f, &reference, &run).await;
    }

    async fn assert_tool_dispatch_after_restart(f: &mut Fixture, reference: &str, run: &str) {
        f.restart();
        assert_eq!(f.runner.active_run_id(reference).as_deref(), Some(run));
        f.provider.requests.lock().unwrap().clear();
        let endpoint = endpoint_for(f);
        let (status, answer) = endpoint
            .exchange(
                endpoint.token(),
                TOOLS_EXECUTE,
                json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                    "call_id":"capped-tool-after-restart","tool":"bash","args":{"command":"true"}}),
            )
            .await;
        assert_eq!(status, StatusCode::OK);
        assert_ne!(answer["reason"], NOT_EXECUTED_AT_STEP_LIMIT, "{answer}");
        assert!(
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(_, body)| body["name"] == "bash"),
            "the tool call never reached its provider: {answer}"
        );
    }

    #[tokio::test]
    async fn routed_limits_are_exact_on_the_opencode2_surface() {
        use crate::runner::{run_params::RoutedLimits, RunRecord};
        let f = request_fixture(json!({})).await;
        let reference = owner().session_ref().unwrap();
        let run_id = f.runner.active_run_id(&reference).unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut run = tx.run_state::<RunRecord>(&run_id)?.unwrap();
                run.routed_limits = Some(RoutedLimits {
                    context_tokens: Some(200_000),
                    output_tokens: Some(90_000),
                });
                tx.put_run_state(&run_id, &run)
            })
            .unwrap();
        let endpoint = endpoint_for(&f);
        let (status, surface) = endpoint
            .exchange(
                endpoint.token(),
                SURFACE,
                json!({"session_id":f.host.only()}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{surface}");
        assert!(surface["run_start"]["asks"].is_null(), "{surface}");
        assert_eq!(f.runner.step_asks(&reference), None);
        assert_eq!(
            surface["limits"],
            json!({"max_output_tokens":90_000,"output_exact":true})
        );
        let answer = step(&endpoint, &f).await;
        assert_eq!(
            answer["limits"],
            json!({"max_output_tokens":90_000,"output_exact":true,"final_step":false})
        );
        assert_eq!(answer["asks"]["every_step"], false, "{answer}");

        f.runner.freeze_run_limits(&reference, Some(48_000), None);
        let answer = step(&endpoint, &f).await;
        assert_eq!(
            answer["limits"],
            json!({"max_output_tokens":48_000,"output_exact":true,"final_step":false})
        );
        assert_eq!(answer["asks"]["every_step"], true, "{answer}");
        assert_eq!(f.runner.step_asks(&reference), None);
    }

    #[tokio::test]
    async fn a_step_is_told_its_runs_temperature_and_reasoning_mode() {
        use crate::runner::RunRecord;
        let f = request_fixture(json!({"generation": {"temperature": 0.2}})).await;
        let reference = owner().session_ref().unwrap();
        let endpoint = endpoint_for(&f);
        let limits = step(&endpoint, &f).await["limits"].clone();
        assert_eq!(limits["temperature"], 0.2, "{limits}");
        assert!(limits.get("reasoning_mode").is_none(), "{limits}");
        let run_id = f.runner.active_run_id(&reference).unwrap();
        f.runner
            .store
            .write(&reference, |tx| {
                let mut run = tx.run_state::<RunRecord>(&run_id)?.unwrap();
                run.persistent = true;
                tx.put_run_state(&run_id, &run)
            })
            .unwrap();
        let limits = step(&endpoint, &f).await["limits"].clone();
        assert_eq!(limits["reasoning_mode"], "persistent", "{limits}");
    }

    #[tokio::test]
    async fn structured_submit_takes_precedence_over_the_step_limit_for_later_calls() {
        let f = request_fixture(json!({
            "stop_when":{"max_steps":1},
            "structured_output":{"mode":"submit_tool","schema":{"type":"object"}}
        }))
        .await;
        let endpoint = endpoint_for(&f);
        assert_eq!(step(&endpoint, &f).await["limits"]["final_step"], true);
        let execute = |id: &str, tool: &str| {
            endpoint.exchange(
                endpoint.token(),
                TOOLS_EXECUTE,
                json!({"session_id":f.host.only(),"call_id":id,"call_key":format!("m0900/{id}"),
                    "tool":tool,"args":{}}),
            )
        };
        let (_, early) = execute("early", "bash").await;
        assert_eq!(early["reason"], NOT_EXECUTED_AT_STEP_LIMIT, "{early}");
        let (_, submit) = execute("submit", "submit_result").await;
        assert_eq!(submit["run_over"], true, "{submit}");
        let shown = submit["result"]["result"]["content"][0]["text"].as_str();
        assert!(
            shown.is_some_and(|text| text.contains(r#""validation":"passed""#)),
            "{submit}"
        );
        let (_, later) = execute("later", "bash").await;
        assert_eq!(later["reason"], "skipped_after_submit", "{later}");
        assert!(f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, body)| body["name"] != "bash"));
    }

    #[tokio::test]
    async fn structured_submit_records_an_early_sibling_skipped_before_dispatch() {
        let f = request_fixture(json!({
            "structured_output":{"mode":"submit_tool","schema":{"type":"object"}}
        }))
        .await;
        let endpoint = endpoint_for(&f);
        let binding = owner();
        let reference = binding.session_ref().unwrap();
        let session = f.host.only();
        assert_ne!(step(&endpoint, &f).await["limits"]["final_step"], true);
        let run_id = f.runner.active_run_id(&reference).unwrap();
        let mid = "m0900";
        let key = |id: &str| format!("{mid}/{id}");
        let execute = |id: &str, tool: &str, args: Value| {
            endpoint.exchange(
                endpoint.token(),
                TOOLS_EXECUTE,
                json!({"session_id":session,"call_id":id,"call_key":key(id),"tool":tool,"args":args}),
            )
        };

        // The early tool was emitted first, but the submit reaches the gate first.
        let early = execute("early", "bash", json!({}));
        let first = json!({"n":3});
        let second = json!({"n":9});
        let (status, submit) = execute("submit", "submit_result", first.clone()).await;
        assert_eq!(status, StatusCode::OK, "{submit}");
        assert_eq!(submit["run_over"], true, "{submit}");
        let shown = submit["result"]["result"]["content"][0]["text"].as_str();
        assert!(
            shown.is_some_and(|text| text.contains(r#""validation":"passed""#)),
            "{submit}"
        );

        let early = early.await;
        let late = execute("late", "bash", json!({})).await;
        let second_submit = execute("second-submit", "submit_result", second.clone()).await;
        for (status, answer) in [&early, &late, &second_submit] {
            assert_eq!(*status, StatusCode::OK, "{answer}");
            assert_eq!(answer["reason"], "skipped_after_submit", "{answer}");
        }
        assert!(f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .all(|(_, body)| { !matches!(body["name"].as_str(), Some("bash" | "submit_result")) }));

        let skipped = |id, tool, args, answer: &Value| {
            json!({"type":"tool","id":id,"name":tool,"state":{
                "status":"error","input":args,"error":{"message":answer["reason"]}
            }})
        };
        f.host.reply(
            &session,
            json!([
                skipped("early", "bash", json!({}), &early.1),
                {"type":"tool","id":"submit","name":"submit_result","state":{
                    "status":"completed","input":first,"content":[{"type":"text","text":"recorded"}]
                }},
                skipped("late", "bash", json!({}), &late.1),
                skipped("second-submit", "submit_result", second, &second_submit.1)
            ]),
        );
        // Use the same assistant message ID in history and the execute keys.
        f.host
            .sessions
            .lock()
            .unwrap()
            .get_mut(&session)
            .unwrap()
            .rows
            .last_mut()
            .unwrap()["id"] = json!(mid);
        f.observe(&reference).await;

        let read = f
            .call(
                &binding,
                "session.read",
                json!({"from_ordinal":0,"limit":50}),
            )
            .await
            .unwrap();
        let reply = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == mid)
            .unwrap();
        let native = reply["message"]["content"].as_array().unwrap();
        let listed = f
            .call(&binding, "run.tool_calls", json!({"run_id":run_id}))
            .await
            .unwrap();
        for id in ["early", "late", "second-submit"] {
            let item = native.iter().find(|item| item["id"] == id).unwrap();
            assert_eq!(item["state"]["status"], "error", "{item}");
            assert_eq!(
                item["state"]["error"]["message"], "skipped_after_submit",
                "{item}"
            );
            let call_key = key(id);
            let call = listed["calls"]
                .as_array()
                .unwrap()
                .iter()
                .find(|call| call["call_key"] == call_key)
                .unwrap();
            assert_eq!(call["outcome"], "not_executed", "{call}");
            assert!(call["dispatched_to"].is_null(), "{call}");
        }

        let result = f
            .call(&binding, "run.result", json!({"run_id":run_id}))
            .await
            .unwrap();
        assert_eq!(result["state"], "completed", "{result}");
        assert_eq!(result["structured_output"]["value"], first, "{result}");
        assert_eq!(
            result["structured_output"]["skipped_siblings"],
            json!([
                {"tool_call_id":"early","tool":"bash"},
                {"tool_call_id":"late","tool":"bash"},
                {"tool_call_id":"second-submit","tool":"submit_result"}
            ])
        );
    }

    async fn ended_at_output_cap() -> Fixture {
        let f = request_fixture(json!({"generation":{"max_output_tokens":3}})).await;
        let endpoint = endpoint_for(&f);
        let answer = step(&endpoint, &f).await;
        assert_eq!(answer["limits"]["max_output_tokens"], 3, "{answer}");
        f.host.answer(&f.host.only(), "cut");
        {
            let native = f.host.only();
            let mut sessions = f.host.sessions.lock().unwrap();
            sessions.get_mut(&native).unwrap().rows.last_mut().unwrap()["finish"] = json!("length");
        }
        f.observe(&owner().session_ref().unwrap()).await;
        assert_eq!(
            f.runner.active_run_id(&owner().session_ref().unwrap()),
            None
        );
        f
    }

    #[tokio::test]
    async fn output_limit_continuation_completes_the_run_before_opencode_reports_an_error() {
        for stores_failed_attempt in [true, false] {
            let f = request_fixture(json!({})).await;
            let endpoint = endpoint_for(&f);
            let binding = owner();
            let reference = binding.session_ref().unwrap();
            let run = f.runner.active_run_id(&reference).unwrap();
            assert!(step(&endpoint, &f).await["refused"].is_null());

            // The reply is finished, but OpenCode is still busy in the same turn.
            f.host.push(json!({"id":"m0900", "type":"assistant",
                "time":{"created":900,"completed":901}, "finish":"length",
                "content":[{"type":"text","text":"cut"}]}));
            f.observe(&reference).await;
            assert_eq!(
                f.runner.active_run_id(&reference).as_deref(),
                Some(run.as_str())
            );

            let answer = step(&endpoint, &f).await;
            assert_eq!(answer["refused"], OUTPUT_LIMIT_REACHED, "{answer}");
            let active_after_refusal = f.runner.active_run_id(&reference);
            let error = json!({"type":"unknown", "message":OUTPUT_LIMIT_REACHED});
            if stores_failed_attempt {
                f.host.push(json!({"id":"m0901", "type":"assistant",
                    "time":{"created":902,"completed":903}, "content":[], "error":error}));
            }
            *f.host.failed_turn.lock().unwrap() = Some(error);
            f.host.stop_turn(&f.host.only());
            f.observe(&reference).await;

            let result = f
                .call(&binding, "run.result", json!({"run_id":run}))
                .await
                .unwrap();
            assert_eq!(result["state"], "completed", "{result}");
            assert_eq!(result["finish"], "length", "{result}");
            assert!(result["error"].is_null(), "{result}");
            assert_eq!(result["final_message"]["text"], "cut", "{result}");
            assert_eq!(active_after_refusal, None);
        }
    }

    #[tokio::test]
    async fn run_request_guards_stop_an_ended_output_capped_turn_after_restart() {
        let mut f = ended_at_output_cap().await;
        f.restart();
        f.provider.requests.lock().unwrap().clear();
        let mut model_requests = 1;
        let answer = continuing_model(&endpoint_for(&f), &f, &mut model_requests).await;
        assert_eq!(
            model_requests, 1,
            "the ended capped turn issued another model request: {answer}"
        );
        assert!(
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .all(|(_, body)| body["name"] != "bash"),
            "the ended capped turn called a tool"
        );
        assert_eq!(answer["refused"], OUTPUT_LIMIT_REACHED, "{answer}");
    }

    fn output_limit_sample(name: &str, reply: &Value) {
        let Some(dir) = std::env::var_os("THALAMUS_RECORD_OUTPUT_LIMIT") else {
            return;
        };
        let dir = std::path::PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        let mut bytes = serde_json::to_vec_pretty(&json!({"result":reply})).unwrap();
        bytes.push(b'\n');
        std::fs::write(dir.join(name), bytes).unwrap();
    }

    #[tokio::test]
    async fn output_limit_uncapped_guard_stops_only_three_consecutive_cut_steps() {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        for (i, reason) in [
            "length",
            "length",
            "tool-calls",
            "length",
            "length",
            "length",
        ]
        .into_iter()
        .enumerate()
        {
            let state = if reason == "length" {
                json!({"status":"error","input":{},"error":{"type":"tool.input-incomplete",
                    "message":"The tool call was not executed because the output token limit was reached before you could complete the arguments. Break large payloads into smaller tool calls and reissue the call with complete arguments."}})
            } else {
                json!({"status":"completed","input":{"command":"true"},"content":[{"type":"text","text":"ok"}]})
            };
            f.host
                .push(json!({"id":format!("m09{i:02}"), "type":"assistant",
                "time":{"created":900+i,"completed":901+i}, "finish":reason,
                "content":[{"type":"tool","id":format!("call-{i}"),"name":"bash","state":state}]}));
            f.observe(&reference).await;
            let answer = step(&endpoint, &f).await;
            if i < 5 {
                assert!(answer.get("refused").is_none(), "step {i}: {answer}");
            } else {
                assert_eq!(answer["refused"], OUTPUT_LIMIT_REACHED, "{answer}");
            }
        }
        let result = f
            .call(&owner(), "run.result", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "error", "{result}");
        assert_eq!(result["error"]["class"], "permanent", "{result}");
        assert_eq!(result["error"]["provider_code"], "output_limit", "{result}");
        assert_eq!(result["finish"], "length", "{result}");

        let calls = f
            .call(&owner(), "run.tool_calls", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(calls["calls"][0]["outcome"], "not_executed", "{calls}");
        assert_eq!(
            calls["calls"][0]["reason"], "arguments_incomplete",
            "{calls}"
        );
        assert!(calls["calls"][0].get("dispatched_to").is_none(), "{calls}");
        assert_eq!(calls["calls"][2]["outcome"], "succeeded", "{calls}");
        assert_eq!(calls["calls"][5]["outcome"], "not_executed", "{calls}");
        assert!(calls["calls"][5].get("reason").is_none(), "{calls}");

        let events = f.store.with_read(|db| {
            db.prepare("SELECT event FROM harness_runner_subscribe_event WHERE session_ref=?1 ORDER BY wal_seq,sub_index")?
                .query_map([&reference], |row| row.get::<_, String>(0))?.collect::<rusqlite::Result<Vec<_>>>()
        }).unwrap().into_iter().map(|row| serde_json::from_str::<Value>(&row).unwrap()).collect::<Vec<_>>();
        let finished = |id: &str| {
            events
                .iter()
                .map(|event| &event["event"])
                .find(|event| event["type"] == "tool_finished" && event["tool_call_id"] == id)
                .unwrap()
        };
        assert_eq!(finished("call-0")["outcome"], "denied");
        assert_eq!(finished("call-0")["reason"], "arguments_incomplete");
        assert_eq!(finished("call-5")["outcome"], "denied");
        assert!(finished("call-5").get("reason").is_none());

        let read = f
            .call(
                &owner(),
                "session.read",
                json!({"include_display_facts":true}),
            )
            .await
            .unwrap();
        let cut = read["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|entry| entry["mid"] == "m0900")
            .unwrap();
        assert_eq!(
            cut["tool_times"][0]["reason"], "arguments_incomplete",
            "{read}"
        );
        assert_eq!(
            cut["message"]["content"][0]["state"]["error"]["type"], "tool.input-incomplete",
            "{read}"
        );
        assert!(
            cut["message"]["content"][0]["state"]["error"]
                .get("reason")
                .is_none(),
            "{read}"
        );
        output_limit_sample("run-tool-calls.json", &calls);
        output_limit_sample("session-read.json", &read);
        output_limit_sample("run-result-output-limit.json", &result);
    }

    #[tokio::test]
    async fn tool_loop_refuses_the_twentieth_call_before_provider_dispatch() {
        let result = check_tool_loop(true).await;
        output_limit_sample("run-result-tool-loop.json", &result);
    }

    #[tokio::test]
    async fn tool_loop_unkeyed_answers_carry_guidance_until_the_twentieth_call() {
        check_tool_loop(false).await;
    }

    async fn check_tool_loop(keyed: bool) -> Value {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        for i in 1..=20 {
            let id = format!("loop-{i}");
            let key = format!("step-{i}/{id}");
            let mut request = json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                "call_id":id,"tool":"bash","args":{"command":"true"}});
            if keyed {
                request["call_key"] = json!(key);
            }
            let (status, reply) = endpoint
                .exchange(endpoint.token(), TOOLS_EXECUTE, request.clone())
                .await;
            assert_eq!(status, StatusCode::OK, "{reply}");
            if i < 20 {
                let mut expected = json!({"outcome":"completed","result":{"content":[{"type":"text","text":"RAN"}]}});
                if i >= 3 {
                    expected["result"]["content"].as_array_mut().unwrap().push(json!({"type":"text","text":
                        "\n\nTool repetition guidance: You called `bash` with the same arguments 3 times in a row. Repeating it is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have."}));
                }
                assert_eq!(reply["result"], expected, "call {i}: {reply}");
                if keyed {
                    let record = f
                        .runner
                        .tool_call_record(&reference, &key)
                        .unwrap()
                        .unwrap();
                    assert_eq!(record.outcome.as_ref(), Some(&expected));
                    if i == 3 {
                        // A new endpoint has no in-memory answer or repetition streak.
                        let replay = endpoint_for(&f);
                        let (status, reply) = replay
                            .exchange(replay.token(), TOOLS_EXECUTE, request)
                            .await;
                        assert_eq!(status, StatusCode::OK, "{reply}");
                        assert_eq!(reply["result"], expected, "replayed answer: {reply}");
                    }
                }
            } else {
                assert_eq!(reply["reason"], "not_executed", "{reply}");
                assert_eq!(reply["step_asks"], "tool_loop", "{reply}");
            }
        }
        let requests = f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "bash")
            .count();
        assert_eq!(requests, 19);
        assert!(f
            .runner
            .tool_call_record(&reference, "step-20/loop-20")
            .unwrap()
            .is_none());
        let result = f
            .call(&owner(), "run.result", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "error", "{result}");
        assert_eq!(result["error"]["class"], "permanent", "{result}");
        assert_eq!(result["error"]["provider_code"], "tool_loop", "{result}");
        assert_eq!(result["error"]["message"], "The same tool call returned the same result 19 times in a row; the next call was not run.");
        result
    }

    #[tokio::test]
    async fn tool_loop_keyed_three_call_cycle_records_guidance_and_refuses_call_58() {
        check_three_call_cycle(true).await;
    }

    #[tokio::test]
    async fn tool_loop_unkeyed_three_call_cycle_carries_guidance_and_refuses_call_58() {
        check_three_call_cycle(false).await;
    }

    async fn check_three_call_cycle(keyed: bool) {
        let f = request_fixture(json!({})).await;
        let endpoint = endpoint_for(&f);
        let reference = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        for i in 1..=58 {
            let id = format!("cycle-{i}");
            let key = format!("step-{i}/{id}");
            let command = ["true", "printf A", "printf B"][(i - 1) % 3];
            let mut request = json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                "call_id":id,"tool":"bash","args":{"command":command}});
            if keyed {
                request["call_key"] = json!(key);
            }
            let (status, reply) = endpoint
                .exchange(endpoint.token(), TOOLS_EXECUTE, request)
                .await;
            assert_eq!(status, StatusCode::OK, "{reply}");
            if i == 58 {
                assert_eq!(
                    reply,
                    json!({"accepted":false,"reason":"not_executed","step_asks":"tool_loop","run_over":true})
                );
                assert!(f
                    .runner
                    .tool_call_record(&reference, &key)
                    .unwrap()
                    .is_none());
                break;
            }
            let mut parts = vec![json!({"type":"text","text":"RAN"})];
            if i >= 9 {
                parts.push(json!({"type":"text","text":"\n\nTool repetition guidance: You made the same 3 tool calls with the same arguments in the same order 3 times in a row, and got the same results. Repeating them is unlikely to help. Change your approach: use different arguments or another tool, or answer with what you have."}));
            }
            let expected = json!({"outcome":"completed","result":{"content":parts}});
            assert_eq!(reply["result"], expected, "call {i}: {reply}");
            if keyed {
                let record = f
                    .runner
                    .tool_call_record(&reference, &key)
                    .unwrap()
                    .unwrap();
                assert_eq!(record.outcome.as_ref(), Some(&expected), "call {i}");
            }
        }
        let requests = f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .filter(|(_, body)| body["name"] == "bash")
            .count();
        assert_eq!(requests, 57);
        let result = f
            .call(&owner(), "run.result", json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(result["state"], "error", "{result}");
        assert_eq!(result["error"]["class"], "permanent", "{result}");
        assert_eq!(result["error"]["provider_code"], "tool_loop", "{result}");
        assert_eq!(result["error"]["message"], "The same 3 tool calls returned the same results 19 times in a row, in the same order; the next call was not run.");
    }

    #[tokio::test]
    async fn run_request_guards_clear_for_a_user_prompt_across_restart() {
        let mut f = ended_at_output_cap().await;
        let endpoint = endpoint_for(&f);
        let (status, answer) = endpoint
            .exchange(
                endpoint.token(),
                PRE_USER,
                json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),
                "blocks":["a new turn"],"deadline_ms":1000}),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "{answer}");
        assert_eq!(answer["blocks"], json!(["a new turn"]));
        let facts = f
            .runner
            .run_request_facts(&owner().session_ref().unwrap())
            .unwrap()
            .unwrap();
        assert!(!facts.final_step);
        drop(endpoint);
        f.restart();
        assert!(
            !f.runner
                .run_request_facts(&owner().session_ref().unwrap())
                .unwrap()
                .unwrap()
                .final_step
        );
        f.call(
            &owner(),
            "session.send",
            json!({"prompt":"a new turn","send_id":"after-cap"}),
        )
        .await
        .unwrap();
        f.observe(&owner().session_ref().unwrap()).await;
        let answer = step(&endpoint_for(&f), &f).await;
        assert!(answer.get("refused").is_none(), "{answer}");
        assert_eq!(answer["managed"], true, "{answer}");
    }

    /// The runner's own prompt that resumes a cut step passes no pre-user hook while its
    /// run waits for that step, since the plugin finds the prompt only by its exact text.
    /// Typed text still passes the hooks meanwhile.
    #[tokio::test]
    async fn the_restart_prompt_passes_no_pre_user_hook_while_its_run_waits() {
        let f = fixture();
        f.runner.set_resume_after_restart(true);
        let mc = Arc::new(crate::runner::test_providers::Mc::default());
        let subscription = json!({"hook": "pre_user", "ops": ["prepend"],
            "on_unavailable": "refuse", "budget_ms": 1500});
        *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [subscription.clone()]}));
        *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "ops", "ops": [
            {"op": "prepend", "block": 0, "text": "HOOKED: "}
        ]}));
        crate::runner::test_providers::attach_to_runner(&f.runner, &f.store, &mc);
        let mut plan = crate::pi_head::open::tests::head_plan(false, false, false);
        plan["step_transform_items"] = json!([{"provider": "magic-context", "params": {},
            "subscriptions": [subscription]}]);
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "hello", "send_id": "first", "plan": plan}),
        )
        .await
        .unwrap();
        let reference = owner().session_ref().unwrap();
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
        let endpoint = endpoint_for(&f);
        let pre_user = async |text: &str| {
            let (status, answer) = endpoint
                .exchange(
                    endpoint.token(),
                    PRE_USER,
                    json!({"session_id": f.host.only(), "request_id": uuid::Uuid::new_v4(),
                        "blocks": [text], "deadline_ms": 1000}),
                )
                .await;
            assert_eq!(status, StatusCode::OK, "{answer}");
            answer["blocks"].clone()
        };

        f.runner
            .seal_session_restart(&reference, "host_exited")
            .await
            .unwrap();
        assert!(f.runner.waits_for_restart(&reference).unwrap());
        let hooked = mc.calls_to("transform.hook").len();
        assert_eq!(
            pre_user(super::super::RESTART_PROMPT).await,
            json!([super::super::RESTART_PROMPT])
        );
        assert_eq!(mc.calls_to("transform.hook").len(), hooked);
        assert_eq!(pre_user("typed").await, json!(["HOOKED: typed"]));
    }

    #[tokio::test]
    async fn run_request_guards_are_restored_by_a_replayed_step_answer() {
        let mut f = request_fixture(json!({"stop_when":{"max_steps":1}})).await;
        let endpoint = endpoint_for(&f);
        let body = json!({"session_id":f.host.only(),"request_id":uuid::Uuid::new_v4(),"step":true,
            "provider":"anthropic","model":"claude-opus-5"});
        let (_, first) = endpoint
            .exchange(endpoint.token(), SURFACE, body.clone())
            .await;
        assert_eq!(first["limits"]["final_step"], true, "{first}");
        // A kept answer written before this namespace existed also fills its missing row.
        f.store
            .with_conn_fenced(|tx| {
                tx.execute("DELETE FROM harness_runner_run_request_facts", [])?;
                Ok(())
            })
            .unwrap();
        drop(endpoint);
        f.restart();
        let endpoint = endpoint_for(&f);
        let (_, replayed) = endpoint.exchange(endpoint.token(), SURFACE, body).await;
        assert_eq!(replayed, first);
        let reference = owner().session_ref().unwrap();
        let facts = f.runner.run_request_facts(&reference).unwrap().unwrap();
        assert_eq!(facts.run_id, first["report"]["run_id"]);
        assert!(facts.first_request_seen && facts.final_step);
        assert_eq!(
            endpoint.stepped.lock().unwrap().get(&reference),
            Some(&facts.run_id)
        );
        assert_eq!(
            endpoint.final_steps.lock().unwrap().get(&reference),
            Some(&LimitedRun {
                run_id: facts.run_id.clone(),
                final_step: true,
            })
        );
    }

    #[tokio::test]
    async fn run_request_guards_and_the_step_answer_commit_together() {
        let f = request_fixture(json!({})).await;
        let reference = owner().session_ref().unwrap();
        let run = f.runner.active_run_id(&reference).unwrap();
        let answer = json!({"report":{"run_id":run},"limits":{"final_step":true}});
        f.store.with_conn_fenced(|tx| {
            tx.execute_batch("CREATE TRIGGER fail_step_answer BEFORE INSERT ON harness_runner_request_answers BEGIN SELECT RAISE(ABORT,'step answer refused'); END;")
        }).unwrap();
        let keep = || {
            f.store.with_conn_fenced(|sql| {
                crate::runner::store::Tx::detached(sql, &reference).keep_request_answer(
                    SURFACE,
                    "atomic-step",
                    &answer,
                    None,
                    None,
                    1,
                )
            })
        };
        assert!(keep().is_err());
        assert!(
            f.runner.run_request_facts(&reference).unwrap().is_none(),
            "facts escaped a rolled-back step answer"
        );
        f.store
            .with_conn_fenced(|tx| tx.execute_batch("DROP TRIGGER fail_step_answer"))
            .unwrap();
        keep().unwrap();
        assert!(
            f.runner
                .run_request_facts(&reference)
                .unwrap()
                .unwrap()
                .final_step
        );
        let conn = rusqlite::Connection::open(f._dir.path().join("store.db")).unwrap();
        let kept: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM harness_runner_request_answers WHERE session_ref=?1 AND request_id='atomic-step')", [&reference], |r| r.get(0)).unwrap();
        assert!(kept);
    }

    #[tokio::test]
    async fn a_plugin_request_during_recovery_does_not_read_every_stored_session() {
        let mut f = request_fixture(json!({})).await;
        let reference = owner().session_ref().unwrap();
        let template = f.runner.session(&reference).unwrap().unwrap();
        let prefix = uuid::Uuid::new_v4().to_string();
        let refs: Vec<_> = (0..850).map(|n| format!("{prefix}-{n:04}")).collect();
        for (n, reference) in refs.iter().enumerate() {
            let mut record = template.clone();
            record.key = format!("native-lookup-{prefix}-{n:04}");
            record.launch.session_ref = reference.clone();
            record.host.as_mut().unwrap().id.0 = record.key.clone();
            f.store
                .with_conn_fenced(|sql| {
                    crate::runner::store::Tx::detached(sql, reference).put_session(&record, 1)
                })
                .unwrap();
        }
        f.restart();
        f.runner.expect_recovery();
        let endpoint = endpoint_for(&f);
        let counts = || {
            let counts = crate::runner::store::RECORD_DECODES.lock().unwrap();
            refs.iter()
                .map(|reference| counts.get(reference).copied().unwrap_or_default().0)
                .sum::<u64>()
        };
        let before = counts();
        let native = format!("native-lookup-{prefix}-0849");
        let (status, answer) = endpoint
            .exchange(
                endpoint.token(),
                SURFACE,
                json!({"session_id":native,"request_id":uuid::Uuid::new_v4(),"step":true}),
            )
            .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{answer}");
        assert_eq!(answer["error"], "recovering", "{answer}");
        assert_eq!(
            f.runner.live_native_session("opencode2", &native).unwrap(),
            Some(refs[849].clone())
        );
        assert_eq!(
            counts(),
            before,
            "a recovering plugin request decoded stored sessions to find its native id"
        );
    }

    /// An adopted native binding can precede its pending Stop's acknowledgement.
    /// Tool admission must consult the durable intent, not only that binding.
    #[tokio::test]
    async fn a_pending_stored_stop_fences_an_adopted_opencode_plugin_tool() {
        use super::*;
        use crate::runner::stand_in::{fixture, owner};
        let f = fixture();
        let mut send = json!({"prompt":"hello", "send_id":"stop-before-tool",
            "model":{"provider":"anthropic","model":"claude-opus-5"}});
        send["plan"] = crate::pi_head::open::tests::head_plan(false, false, false);
        let sent = f.call(&owner(), "session.send", send).await.unwrap();
        let reference = owner().session_ref().unwrap();
        f.observe(&reference).await;
        let record = f.runner.session(&reference).unwrap().unwrap();
        let native = record.host.as_ref().unwrap().id.0.clone();
        let host = Arc::new(Opencode2Host::new(
            f.ledger.clone(),
            crate::opencode2::Config {
                fork_tools: false,
                worker_server: false,
                drain_max_minutes: crate::config::default_drain_max_minutes(),
                executable: "/not-executed/opencode".into(),
                plugin: "/not-loaded/plugin".into(),
                loader: None,
                providers: json!({}),
                hosts: Default::default(),
            },
            f._dir.path(),
        ));
        host.attached.lock().unwrap().insert(
            record.key.clone(),
            crate::opencode2::Attached {
                session: thalamus_harness::contract::SessionId(native.clone()),
                reference: reference.clone(),
                directory: "/project".into(),
            },
        );
        let endpoint = Endpoint::new(f.runner.clone(), host);
        let intent = crate::runner::store::deferred_interrupts::Intent {
            run_id: sent["run_id"].as_str().unwrap().into(),
            native_session: native.clone(),
            expected_host: thalamus_harness::process_identity::read_identity(std::process::id())
                .unwrap()
                .unwrap(),
            restore_epoch: None,
            lineage: record.lineage,
        };
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO harness_runner_deferred_interrupts VALUES (?1,?2,?3)",
                    rusqlite::params![
                        reference,
                        intent.run_id,
                        serde_json::to_string(&intent).unwrap()
                    ],
                )?;
                Ok(())
            })
            .unwrap();
        f.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), "bash".into()),
            json!({"content":[{"type":"text","text":"RAN"}]}),
        );
        f.provider.requests.lock().unwrap().clear();
        let call = json!({"session_id":native,"request_id":uuid::Uuid::new_v4(),
            "call_id":"after-stop","tool":"bash","args":{"command":"echo must-wait"}});
        let (status, reply) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call.clone())
            .await;
        assert!(
            f.provider.requests.lock().unwrap().is_empty(),
            "the stopped run reached a tool provider"
        );
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{reply}");
        assert_eq!(reply, json!({"error":"recovering"}));
        // Settling the intent removes only the Stop gate; this same valid call can run.
        f.store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "DELETE FROM harness_runner_deferred_interrupts WHERE session_ref=?1",
                    [&reference],
                )?;
                Ok(())
            })
            .unwrap();
        let (status, reply) = endpoint
            .exchange(endpoint.token(), TOOLS_EXECUTE, call)
            .await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert!(reply.get("result").is_some(), "{reply}");
        assert!(
            f.provider
                .requests
                .lock()
                .unwrap()
                .iter()
                .any(|(_, body)| body["name"] == "bash"),
            "the control tool call never ran"
        );
    }

    /// The value of constant `name` as `source` declares it, from the line declaring it.
    fn declared_ms(source: &str, name: &str) -> u64 {
        let line = source
            .lines()
            .find(|line| line.contains(&format!("const {name}")))
            .unwrap_or_else(|| panic!("{name} not found"));
        line.split('=')
            .nth(1)
            .unwrap()
            .trim()
            .trim_end_matches(';')
            .replace('_', "")
            .parse()
            .unwrap()
    }

    /// Typed text goes in only as the session's pre-user hooks answered it, so the plugin
    /// gives the module at least one hook's whole allowed budget, with room for the
    /// module's own work, before a passed deadline refuses the text; and no more than the
    /// module accepts. Both sides ship as source, so this is where they meet.
    #[test]
    fn the_plugin_waits_out_a_pre_user_hooks_whole_budget() {
        let deadline = declared_ms(
            include_str!("../../../../opencode2-plugin/thalamus/index.ts"),
            "PRE_USER_DEADLINE_MS",
        );
        let cap = declared_ms(
            include_str!("../../../thalamus-harness-runner/src/runner/step_transform/pre_user.rs"),
            "ENGINE_HOOK_CAP_MS",
        );
        let room = 1_000;
        assert!(
            deadline >= cap + room,
            "the plugin's pre-user deadline {deadline} ms leaves no room past a hook's {cap} ms"
        );
        // The pre-user route refuses a deadline above 10 s (`bridge::shim_v4`).
        assert!(
            deadline <= 10_000,
            "the module refuses a {deadline} ms deadline"
        );
    }

    /// The plugin and module agree on the epoch where result field edits apply together,
    /// and on the epoch used when none was recorded for a view.
    /// Both sides ship as source, so this is where they meet.
    #[test]
    fn the_plugin_renders_by_the_modules_render_epochs() {
        use crate::neutral::views::{
            RENDER_EPOCH, RENDER_EPOCH_CUT_REPLIES, RENDER_EPOCH_EFFORT_MARKERS,
            RENDER_EPOCH_HOST_NOTES, RENDER_EPOCH_OWN_BYTES, RENDER_EPOCH_RESULT_EDITS,
            UNRECORDED_RENDER_EPOCH,
        };
        let render = include_str!("../../../../opencode2-plugin/thalamus/render.ts");
        assert_eq!(
            declared_ms(render, "UNRECORDED_RENDER_EPOCH"),
            u64::from(UNRECORDED_RENDER_EPOCH)
        );
        assert_eq!(
            declared_ms(render, "RENDER_EPOCH_RESULT_EDITS"),
            u64::from(RENDER_EPOCH_RESULT_EDITS)
        );
        assert_eq!(
            declared_ms(render, "RENDER_EPOCH_CUT_REPLIES"),
            u64::from(RENDER_EPOCH_CUT_REPLIES)
        );
        assert_eq!(
            declared_ms(render, "RENDER_EPOCH_EFFORT_MARKERS"),
            u64::from(RENDER_EPOCH_EFFORT_MARKERS)
        );
        assert_eq!(
            declared_ms(render, "RENDER_EPOCH_HOST_NOTES"),
            u64::from(RENDER_EPOCH_HOST_NOTES)
        );
        assert_eq!(
            declared_ms(render, "RENDER_EPOCH_OWN_BYTES"),
            u64::from(RENDER_EPOCH_OWN_BYTES)
        );
        // The epoch after it is only for chats that a later version of the module served.
        assert_eq!(RENDER_EPOCH, RENDER_EPOCH_OWN_BYTES);
    }

    /// A pass the runner refused as busy reaches the endpoint only as the driver's text
    /// for it, and answers the plugin a busy code, which it asks again on, never the
    /// generic failure. Any other failure is the module's own.
    #[test]
    fn a_busy_bring_in_answers_a_busy_code() {
        use crate::bridge::shim_v4::{SESSION_BUSY, STORE_BUSY};
        // The driver's own wording, read from its source, so a change there shows here.
        assert!(
            include_str!("driver/schedule.rs").contains(&format!("\"{BUSY_PASS}{{detail}}\"")),
            "the driver no longer words a busy pass as the endpoint expects"
        );
        let failed = |text: String| bring_in_failure(&crate::Error::from(text));
        assert_eq!(failed(format!("{BUSY_PASS}{SESSION_BUSY}")), SESSION_BUSY);
        assert_eq!(failed(format!("{BUSY_PASS}{STORE_BUSY}")), STORE_BUSY);
        assert_eq!(
            failed(format!("{BUSY_PASS}undo_line_changed")),
            SESSION_BUSY
        );
        assert_eq!(
            failed("reading the server failed: connection refused".into()),
            "shim_unavailable"
        );
    }

    /// A pending plan change is offered only on a run's first model request: once one of
    /// a run's requests has gone out, its later requests are not first, and a new run's
    /// first request is. Asking does not record anything.
    #[test]
    fn only_a_runs_first_request_is_first() {
        let mut stepped = std::collections::HashMap::new();
        assert!(runs_first_request(&stepped, "s1", Some("r1")));
        assert!(
            runs_first_request(&stepped, "s1", Some("r1")),
            "asked again before any request went out"
        );
        stepped.insert("s1".to_owned(), "r1".to_owned());
        assert!(!runs_first_request(&stepped, "s1", Some("r1")));
        assert!(
            runs_first_request(&stepped, "s2", Some("r1")),
            "another session"
        );
        assert!(
            runs_first_request(&stepped, "s1", Some("r2")),
            "the next run"
        );
        assert!(
            runs_first_request(&stepped, "s1", None),
            "a run not yet recorded"
        );
    }

    /// A row's text kept from an earlier read is served again, exactly as OpenCode wrote
    /// it, only while it still decodes to the runner's copy of the row: a row OpenCode
    /// rewrote since, or one never read, is read again.
    #[test]
    fn a_kept_row_text_is_reused_only_while_it_matches_the_runners_row() {
        use serde_json::json;
        // OpenCode's own key order, which a decoded `Value` doesn't keep.
        let failed = r#"{"id":"m1","type":"assistant","error":{"type":"unknown","message":"x"}}"#;
        let kept = |texts: &[(&str, &str)]| {
            let mut kept = super::KeptTexts::default();
            kept.texts.extend(
                texts
                    .iter()
                    .map(|(id, text)| (id.to_string(), text.to_string())),
            );
            kept
        };
        let rows = [
            serde_json::from_str::<serde_json::Value>(failed).unwrap(),
            json!({"id": "m2", "type": "user", "text": "now"}),
            json!({"id": "m3", "type": "user", "text": "new"}),
        ]
        .map(Row::new);
        let mut texts = kept(&[
            ("m1", failed),
            ("m2", r#"{"id":"m2","type":"user","text":"before"}"#),
            ("gone", "{}"),
        ]);
        assert_eq!(
            texts.reuse(&rows),
            vec![Some(failed.to_owned()), None, None],
            "the unchanged row's own text, then a rewritten row and an unread one"
        );
        assert!(texts.texts.is_empty(), "every kept text is taken out");
    }
}
