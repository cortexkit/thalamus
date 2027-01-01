//! Pi-only attachment endpoint and session-scoped transport credentials.
use super::*;
use crate::bridge::shim_v4::{self, Transport};
use crate::runner::{plan::HeadPlanSource, plan_notes::RunStart, ModelRequest, Runner};
use hyper::StatusCode;
use rand::RngCore;
use std::path::Path;
use thalamus_harness_runner::on_heap;

pub(crate) mod intake;
mod model_offers;
#[cfg(any(unix, windows))]
mod session;

pub(crate) const PROTOCOL_VERSION: u64 = 4;

pub(crate) fn plugin_protocol() -> String {
    format!("pi-head/{PROTOCOL_VERSION}")
}

/// The newest release tested on real Pi, which a newer one is served like. All tested ones are
/// in pi-extension/thalamus/test/pi-versions.ts; which others attach is
/// [`crate::harness_versions::pi_refusal`].
#[cfg(test)]
pub(crate) const DEFAULT_PI_VERSION: &str = "1.12.0";
/// How the module controls an attached Pi's turns, named in the attach reply. The
/// extension attaches only when the reply names it (`RUN_CONTROL` in
/// pi-extension/thalamus/head/bootstrap.ts), so an extension and a module that split
/// the work differently never run one head together.
pub(crate) const RUN_CONTROL: &str = "rpc";

/// Tell the extension, in its attach answer, that this runner declares block order: only
/// then does it announce reply blocks (pi-extension/thalamus/head/events.ts). While the
/// declaration is off the member is absent, so the answer and the extension's frames
/// stay exactly as they were before block order existed.
fn declare_block_order(runner: &Runner, reply: &mut Value) {
    if runner.block_order_on(crate::runner::host::PI) {
        reply["block_order"] = json!(true);
    }
}
/// How long after Pi's run state changed the module reads the session's journal for a
/// turn-end call the extension didn't get through ([`Endpoint::take_in`]).
const SETTLED_READ_AFTER: std::time::Duration = std::time::Duration::from_secs(1);

pub trait Liveness: Send + Sync {
    fn attached(&self, session: &str);
    fn detached(&self, session: &str);
}

pub struct HealthLiveness(pub Arc<crate::health::Health>);
impl Liveness for HealthLiveness {
    fn attached(&self, session: &str) {
        self.0.session_for(
            session,
            json!({"runner": crate::MODULE_ID, "session":session}),
        );
    }
    fn detached(&self, session: &str) {
        self.0.session_closed(session);
    }
}

/// 32 bytes from the operating system's generator, as 64 lowercase hex characters,
/// the same source as the bridge's launch tokens.
fn secret() -> String {
    let mut bytes = [0u8; 32];
    rand::rngs::OsRng.fill_bytes(&mut bytes);
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

// Lengths are public. Black-box each accumulated difference so the compiler cannot
// replace this fixed-length comparison with a short-circuiting string comparison.
pub(crate) fn secret_eq(expected: &str, supplied: &str) -> bool {
    if expected.len() != supplied.len() {
        return false;
    }
    let mut difference = 0u8;
    for (a, b) in expected.bytes().zip(supplied.bytes()) {
        difference = std::hint::black_box(difference | (a ^ b));
    }
    difference == 0
}

/// The routes whose effects a repeat of one request must not apply twice, so each keeps
/// its answers by request id ([`crate::runner::Runner::answer_once`]): the step surface and
/// its confirmations, `pre_user`, the step and routing reports, and the marker. Tool calls
/// and queued reports are keyed by their own call or report keys instead.
fn answered_once(path: &str) -> bool {
    matches!(
        path,
        shim_v4::PI_SURFACE
            | shim_v4::PI_SURFACE_CONFIRM
            | shim_v4::PI_SURFACE_DIVERGED
            | shim_v4::PI_STEP
            | shim_v4::PI_STEP_REFUSED
            | shim_v4::PI_STEP_FAILED
            | shim_v4::PI_STEP_RENDER_FAILED
            | shim_v4::PI_ROUTING
            | shim_v4::PI_MARKER
            | shim_v4::PRE_USER
    )
}

/// `time` in whole microseconds, for the exchange timings the module logs.
fn micros(time: std::time::Duration) -> u64 {
    u64::try_from(time.as_micros()).unwrap_or(u64::MAX)
}

pub struct Endpoint {
    loader: std::sync::OnceLock<Arc<crate::plugin_swap::Reports>>,
    runner: Arc<Runner>,
    host: Arc<PiHeadHost>,
    source: Arc<dyn HeadPlanSource>,
    transport: Arc<Transport>,
    boot: String,
    sessions: Mutex<BTreeMap<String, String>>,
    /// Each attached session's plan tools, which Pi calls through `/pi/tools/execute`.
    tools: Arc<crate::head_tools::HeadTools>,
    liveness: Arc<dyn Liveness>,
    /// Set by [`Endpoint::close`] when the module stops: every route is refused from then on.
    closed: std::sync::atomic::AtomicBool,
    /// Each attached session's place in its Pi's journal ([`intake`]).
    intake: Arc<intake::Intake>,
    /// The sessions this module instance has answered a model request for. A tool call's
    /// answer says `fresh` for any other: the next request is the first this instance
    /// sees of the session (`runner::step_asks`).
    answered: Mutex<std::collections::BTreeSet<String>>,
    #[cfg(test)]
    pub(crate) first_step_plans: Mutex<BTreeMap<String, Option<Value>>>,
    /// This endpoint, for the reads of a journal that run on their own task.
    this: std::sync::Weak<Self>,
}

/// Use the same wire limits on the run's surface and its model requests. A run without
/// any has no limits member, which tells the extension to clear what it holds of them.
fn answer_limits(answer: &mut Value, limits: &Value) {
    let temperature = &limits["temperature"];
    if !limits["max_steps"].is_u64()
        && !limits["max_output_tokens"].is_u64()
        && !temperature.is_number()
        && !limits["service_tier"].is_string()
    {
        return;
    }
    answer["limits"] = json!({
        "max_output_tokens": limits["max_output_tokens"],
        "final_step": limits["final_step"] == true,
    });
    if limits["output_exact"] == true {
        answer["limits"]["output_exact"] = json!(true);
    }
    if temperature.is_number() {
        answer["limits"]["temperature"] = temperature.clone();
    }
    if limits["service_tier"].is_string() {
        answer["limits"]["service_tier"] = limits["service_tier"].clone();
    }
}

fn tool_refused_at_step_limit() -> Value {
    json!({"accepted": false,
        "reason": crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT,
        "step_asks": "limit"})
}

impl Endpoint {
    pub(crate) fn move_host(&self) -> Option<crate::agent_data::receive::FileHost> {
        #[cfg(any(unix, windows))]
        return self.host.session_supervisor().map(|host| {
            crate::agent_data::receive::FileHost::Pi(
                host as std::sync::Arc<dyn crate::agent_data::receive::JournalHost>,
            )
        });
        #[cfg(not(any(unix, windows)))]
        None
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) fn configure_loader(
        &self,
        loader: &std::path::Path,
        version: &std::path::Path,
        health: &crate::health::Health,
    ) {
        let reports = crate::plugin_swap::Reports::configured(Some(loader), version);
        health.loader_reports(&reports);
        let _ = self.loader.set(reports);
    }

    fn loader_answer(&self, path: &str, answer: (StatusCode, Value)) -> (StatusCode, Value) {
        if matches!(
            path,
            shim_v4::PI_OPEN
                | shim_v4::PI_STEP
                | shim_v4::PI_TOOLS_EXECUTE
                | shim_v4::PI_TOOLS_WAIT
        ) {
            if let Some(loader) = self.loader.get() {
                return loader.answer(answer);
            }
        }
        answer
    }

    async fn registrations(&self, hash: &str) -> (StatusCode, Value) {
        let Some(session) = self.host.held_session(hash) else {
            return (StatusCode::OK, json!({"sessions":[]}));
        };
        match self
            .runner
            .loader_registrations(crate::pi_head::HARNESS, None, Some(&session))
        {
            Ok(sessions) => (StatusCode::OK, json!({"sessions":sessions})),
            Err(reason) => (StatusCode::SERVICE_UNAVAILABLE, json!({"error":reason})),
        }
    }
    pub fn new(
        runner: Arc<Runner>,
        host: Arc<PiHeadHost>,
        source: Arc<dyn HeadPlanSource>,
        liveness: Arc<dyn Liveness>,
    ) -> Arc<Self> {
        let transport = Arc::new(Transport::default());
        transport.set_ingest(runner.clone());
        host.set_liveness(liveness.clone());
        // A change of Pi's run state makes the runner look again, as a stored entry does:
        // runs start, end and are cancelled from what it sees.
        let weak = Arc::downgrade(&runner);
        *host.retry_runner.write().unwrap() = weak.clone();
        let tools = crate::head_tools::HeadTools::new(
            runner.clone(),
            transport.clone(),
            host.ledger(),
            Some(host.clone() as Arc<dyn crate::runner::host::Host>),
        );
        tools.fence_interrupts(crate::pi_head::HARNESS);
        Arc::new_cyclic(|this: &std::sync::Weak<Self>| {
            let endpoint = this.clone();
            let weak_host = Arc::downgrade(&host);
            host.set_state_listener(Arc::new(move |reference: &str| {
                let (Some(runner), Some(host)) = (weak.upgrade(), weak_host.upgrade()) else {
                    return;
                };
                let endpoint = endpoint.upgrade();
                let reference = reference.to_owned();
                tokio::spawn(async move {
                    // The last failed attempt is not the turn's ending. Read Pi's journal
                    // after it says the retried turn settled, before folding the outcome.
                    if let Some(endpoint) = endpoint
                        .as_ref()
                        .filter(|_| host.settled_retry(&reference).is_some())
                    {
                        let read = endpoint.take_in(&reference, false);
                        #[cfg(test)]
                        let read = crate::runner::store::harness_content::catching_up(read);
                        let _ = read.await;
                        return;
                    }
                    if let Err(error) = runner.recover_pi_handoffs(&host, &reference).await {
                        tracing::warn!(target: "pi_head", session = %reference, %error,
                            "the adopted Pi's handoffs are still awaiting journal evidence");
                    }
                    runner.host_reported(&reference).await;
                    // Pi wrote entries before its run state changed (a run's prompt
                    // before it started, its last reply before it settled). The
                    // extension says so itself at each turn's end, after the turn's live
                    // text went out; this read is for a call of its that was lost.
                    if let Some(endpoint) = endpoint {
                        tokio::time::sleep(SETTLED_READ_AFTER).await;
                        let read = endpoint.take_in(&reference, false);
                        #[cfg(test)]
                        let read = crate::runner::store::harness_content::catching_up(read);
                        let _ = read.await;
                    }
                });
            }));
            Self {
                loader: std::sync::OnceLock::new(),
                runner,
                intake: host.intake.clone(),
                host,
                source,
                transport,
                boot: secret(),
                sessions: Mutex::new(BTreeMap::new()),
                tools,
                liveness,
                closed: std::sync::atomic::AtomicBool::new(false),
                answered: Mutex::new(std::collections::BTreeSet::new()),
                #[cfg(test)]
                first_step_plans: Mutex::default(),
                this: this.clone(),
            }
        })
    }

    /// Refuse every later request, at a stop, before the runner seals its runs. A head
    /// then can't attach, start a run, take a pushed delivery, render a model request or
    /// dispatch a tool call while the runner records which runs were cut. The host
    /// stops after the runner has had a chance to write those records. A request
    /// already inside the endpoint finishes as it would have.
    pub fn close(&self) {
        self.host.close_steer_replays();
        self.closed.store(true, std::sync::atomic::Ordering::SeqCst);
    }

    /// Take in the session's journal on a task of its own ([`Self::take_in`]): after an
    /// attach, so a module that was down catches up without holding the attach, which Pi
    /// waits on. Then the runner looks at the session's runs with the attached Pi's state,
    /// even when the read stored nothing new: a run whose last reply was stored while no
    /// Pi was attached (Pi stopped right after it) can only end from what the Pi attached
    /// now reports, since a run on a Pi that may outlive the module is never ended by an
    /// idle timer.
    fn take_in_later(&self, reference: &str) {
        let Some(this) = self.this.upgrade() else {
            return;
        };
        let reference = reference.to_owned();
        tokio::spawn(async move {
            // A failure is logged where it happens; the next read tries again.
            let read = this.take_in(&reference, false);
            #[cfg(test)]
            let read = crate::runner::store::harness_content::catching_up(read);
            let _ = read.await;
            this.stored_by_pi(&reference, false).await;
        });
    }

    /// Read the session's journal on a task of its own, off whatever route asked for it,
    /// so the compaction provider hears of what Pi wrote while no model request reads it
    /// ([`Self::take_in`]). A failure is logged where it happens; the next read tries
    /// again.
    fn read_later(&self, reference: &str) {
        let Some(this) = self.this.upgrade() else {
            return;
        };
        let reference = reference.to_owned();
        tokio::spawn(async move {
            let _ = this.take_in(&reference, false).await;
        });
    }

    /// Take in what Pi wrote before a reply whose first words are in `events`. Readers then get
    /// a message that joined the turn before the words that follow it. Words don't wait longer
    /// than [`crate::bridge::shim_v4::WORDS_WAIT`] for it.
    async fn before_words(&self, reference: &str, events: &Value) {
        if self.intake.starts_words(reference, events) {
            // Boxed: the read's future is too large to move through a worker thread's stack.
            let taken = Box::pin(self.take_in_before_words(reference));
            let _ = tokio::time::timeout(crate::bridge::shim_v4::WORDS_WAIT, taken).await;
        }
    }

    /// The extension's report on installing an offered plan change. A verified install
    /// puts the change in effect, and the session's tool lane is frozen again from it on
    /// its next call, so new tools run and dropped ones don't.
    async fn confirm_surface(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        let generation = value["generation"].as_u64().ok_or("invalid_request")?;
        let verified = value["verified"].as_bool().ok_or("invalid_request")?;
        let reason = value["reason"]
            .as_str()
            .filter(|reason| reason.len() <= 256 && !reason.chars().any(char::is_control))
            .unwrap_or("install_not_verified");
        let mut answer = self
            .runner
            .confirm_surface_with_order(
                reference,
                generation,
                verified,
                reason,
                serde_json::from_value(value["tool_names"].clone()).ok(),
            )
            .await
            .map_err(|_| "shim_unavailable")?;
        if verified {
            self.tools.forget(session);
        }
        crate::runner::pre_tool::serve_waits(&mut answer);
        Ok(answer)
    }

    pub async fn exchange(&self, token: &str, path: &str, value: Value) -> (StatusCode, Value) {
        self.exchange_headers(token, path, &[], value).await
    }

    async fn exchange_headers(
        &self,
        token: &str,
        path: &str,
        headers: &[(String, String)],
        value: Value,
    ) -> (StatusCode, Value) {
        if !shim_v4::pi_route(path) {
            return (StatusCode::NOT_FOUND, json!({"error":"unknown_route"}));
        }
        let session = value["session_id"].as_str().unwrap_or_default();
        let authorized = if path == shim_v4::PI_OPEN {
            secret_eq(&self.boot, token)
        } else {
            self.sessions
                .lock()
                .unwrap()
                .get(session)
                .is_some_and(|expected| secret_eq(expected, token))
        };
        if !authorized {
            return (StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        if let Some(loader) = self.loader.get() {
            loader.hear(session, headers);
        }
        self.loader_answer(path, self.admitted(path, value, None).await)
    }

    #[cfg(test)]
    pub async fn exchange_held(&self, hash: &str, path: &str, value: Value) -> (StatusCode, Value) {
        self.exchange_held_protocol(hash, hash, path, &[], value)
            .await
    }

    /// A request from a held Pi's extension, which reached the module through the Pi's
    /// holder (`thalamus_holder`): the holder checked its own token, so the request speaks for
    /// that Pi, whose launch token hashes to `hash`. An attach is checked against the Pi's
    /// launch as any attach is; any other request must name a session bound to that Pi. A
    /// long poll comes as a `GET` whose question is its query, with a null body.
    pub(crate) async fn exchange_held_headers(
        &self,
        hash: &str,
        head: &str,
        path: &str,
        headers: &[(String, String)],
        value: Value,
    ) -> (StatusCode, Value) {
        #[cfg(not(any(unix, windows)))]
        if cfg!(not(unix)) {
            return (
                StatusCode::NOT_IMPLEMENTED,
                json!({
                    "error": "host_platform_unsupported",
                    "message": crate::pi_hosted::UNSUPPORTED,
                }),
            );
        }
        self.exchange_held_protocol(hash, head, path, headers, value)
            .await
    }

    async fn exchange_held_protocol(
        &self,
        hash: &str,
        head: &str,
        path: &str,
        headers: &[(String, String)],
        value: Value,
    ) -> (StatusCode, Value) {
        let waits = || {
            (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": crate::pi_head::RECOVERING}),
            )
        };
        if self.host.left_to_next(hash) {
            return waits();
        }
        let answer = self.exchange_loaded(hash, head, path, headers, value).await;
        // One that was under way when the Pi was let go fails for that reason alone.
        let refused = !answer.0.is_success() || answer.1["accepted"] == false;
        if refused && self.host.left_to_next(hash) {
            return waits();
        }
        answer
    }

    async fn exchange_loaded(
        &self,
        hash: &str,
        head: &str,
        path: &str,
        headers: &[(String, String)],
        value: Value,
    ) -> (StatusCode, Value) {
        if let Some(loader) = self.loader.get() {
            loader.hear(&format!("pi:{head}"), headers);
        }
        if path == "/pi/registrations" && self.loader.get().is_some() {
            return self
                .loader
                .get()
                .unwrap()
                .answer(self.registrations(hash).await);
        }
        self.loader_answer(path, self.exchange_held_inner(hash, path, value).await)
    }

    async fn exchange_held_inner(
        &self,
        hash: &str,
        path: &str,
        value: Value,
    ) -> (StatusCode, Value) {
        let (path, value) = match path.split_once('?') {
            Some((route, query)) if value.is_null() && route == shim_v4::WATCH => {
                (route.to_owned(), shim_v4::watch_query(query))
            }
            _ => (path.to_owned(), value),
        };
        if !shim_v4::pi_route(&path) {
            return (StatusCode::NOT_FOUND, json!({"error":"unknown_route"}));
        }
        let session = value["session_id"].as_str().unwrap_or_default();
        #[cfg(any(unix, windows))]
        if self.host.session_generation(hash).is_some() {
            if path == shim_v4::PI_OPEN
                && !value["launch"]
                    .as_str()
                    .is_some_and(|token| crate::pi_head::launch_hash(token) == hash)
            {
                return (
                    StatusCode::UNAUTHORIZED,
                    json!({"error":"pi_head_not_hosted"}),
                );
            }
            return self.admitted(&path, value, Some(hash)).await;
        }
        // A held Pi's report queue for its own session comes before that session is
        // bound again: the session's recovery may be waiting for it, and the extension
        // sends it before anything else, its attach included.
        if path == shim_v4::PI_OUTBOX && self.host.holds_session(hash, session) {
            return self.admitted(&path, value, None).await;
        }
        if path != shim_v4::PI_OPEN && !self.host.bound_to(session, hash) {
            // Between a holder's `hello` and the end of its Pi's adoption, or of the
            // session's recovery here, the request waits: `503 recovering`, which the
            // extension waits through on the same link, rather than a refusal it would
            // answer by opening again too early. Its step reports aren't held back, so its
            // report traffic keeps going. Once both are done, an unbound session is refused
            // `not_admitted`, and the extension opens it again.
            if !matches!(
                path.as_str(),
                shim_v4::PI_STEP_REFUSED | shim_v4::PI_STEP_RENDERED
            ) && self.recovering(session, hash)
            {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": crate::pi_head::RECOVERING}),
                );
            }
            return (StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        self.admitted(&path, value, None).await
    }

    /// Whether a request from the held Pi whose launch token hashes to `hash`, for Pi
    /// session `session`, comes before this instance is ready for it: the Pi isn't adopted
    /// yet, or the stored live session still waits for this instance's recovery.
    fn recovering(&self, session: &str, hash: &str) -> bool {
        self.host.held_unadopted(hash)
            || self
                .runner
                .recovering_native(crate::pi_head::HARNESS, session)
                .unwrap_or_else(|error| {
                    tracing::warn!(target: "pi_head", %session, %error,
                        "could not tell whether a session is still recovering; it waits");
                    true
                })
    }

    /// A request already admitted by its credential.
    async fn admitted(&self, path: &str, value: Value, hash: Option<&str>) -> (StatusCode, Value) {
        #[cfg(any(unix, windows))]
        let generation = if let Some(hash) = hash {
            self.host.session_generation(hash)
        } else if path == shim_v4::PI_OPEN {
            value["launch"].as_str().and_then(|token| {
                self.host
                    .session_generation(&crate::pi_head::launch_hash(token))
            })
        } else {
            None
        };
        #[cfg(not(any(unix, windows)))]
        let _ = hash;
        // A holder may exit between the first lookup and admission. An old route
        // must not fall through to a different session once its generation is gone.
        #[cfg(any(unix, windows))]
        if hash.is_some() && generation.is_none() {
            return (StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
        }
        // A step can take in Pi's journal and observe its run before answering. Box
        // the route future so the enclosing request layers don't each reserve space
        // for it on the runtime worker's stack.
        let reply = Box::pin(self.admitted_request(
            path,
            value,
            #[cfg(any(unix, windows))]
            generation.as_deref(),
        ))
        .await;
        #[cfg(any(unix, windows))]
        if let Some(generation) = generation.filter(|_| path == shim_v4::PI_OPEN) {
            let (status, body) = &reply;
            if !status.is_success() || body["accepted"] == false {
                generation.refuse(
                    body["reason"]
                        .as_str()
                        .or_else(|| body["error"].as_str())
                        .unwrap_or("refused"),
                );
            }
        }
        reply
    }

    async fn admitted_request(
        &self,
        path: &str,
        value: Value,
        #[cfg(any(unix, windows))] generation: Option<&crate::pi_hosted::on_demand::Generation>,
    ) -> (StatusCode, Value) {
        let arrived = std::time::Instant::now();
        let session = value["session_id"].as_str().unwrap_or_default();
        // Refused before any handler runs, as "module unavailable" rather than as a route's
        // own refusal, so the request reaches nothing in the runner.
        if self.closed.load(std::sync::atomic::Ordering::SeqCst) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error":"module_stopping"}),
            );
        }
        if value["protocol_version"] != PROTOCOL_VERSION
            || value["request_id"]
                .as_str()
                .and_then(|s| uuid::Uuid::parse_str(s).ok())
                .is_none()
            || session.is_empty()
            || session.len() > 1024
            || session.chars().any(char::is_control)
        {
            return (StatusCode::BAD_REQUEST, json!({"error":"invalid_request"}));
        }
        let reference =
            cortexkit_role_llm_runner::session_ref(&cortexkit_role_llm_runner::SessionIdentity {
                runner: crate::MODULE_ID,
                harness: crate::pi_head::HARNESS,
                session,
            });
        #[cfg(any(unix, windows))]
        let reference = if let Some(generation) = generation {
            if path != shim_v4::PI_OPEN {
                if generation.native_id().as_deref() != Some(session) {
                    return (StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
                }
                if !generation.is_active() {
                    if generation.reopen.is_none() {
                        return self.before_session_commit(generation, path, &value);
                    }
                    // The plugin drains its report queue before it opens.
                    // Other routes must ask it to reopen, not wait for a new launch.
                    if path != shim_v4::PI_OUTBOX {
                        return (StatusCode::UNAUTHORIZED, json!({"error":"not_admitted"}));
                    }
                }
            }
            generation.request.launch.session_ref.clone()
        } else {
            reference
        };
        if path == shim_v4::PI_ROUTING && value["op"] == "unused" {
            // No reply needs to be kept for a notice that can release an admission only once.
            if let Some(fork_session) = value["fork_session"].as_str() {
                self.runner
                    .pi_fork_routing(&reference, fork_session, &value)
                    .await;
            } else {
                self.runner.route_account_reply(&reference, &value).await;
            }
            return (StatusCode::OK, json!({}));
        }
        #[cfg(any(unix, windows))]
        let provisional_open =
            path == shim_v4::PI_OPEN && generation.is_some_and(|g| !g.is_active());
        #[cfg(not(any(unix, windows)))]
        let provisional_open = false;
        if !provisional_open && self.runner.pending_native_stop(&reference).unwrap_or(true) {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": crate::pi_head::RECOVERING}),
            );
        }
        let result = if path == shim_v4::PI_OPEN {
            #[cfg(any(unix, windows))]
            let result = match generation {
                Some(generation) => self.open_session(generation, &value).await,
                None => self.open(value.clone()).await,
            };
            #[cfg(not(any(unix, windows)))]
            let result = self.open(value.clone()).await;
            result
        } else {
            // An extension that keeps a report queue sends it to this instance before
            // anything else of the session: until then it is answered `503 recovering`,
            // which it waits out by sending the queue first.
            if !matches!(
                path,
                shim_v4::PI_OUTBOX | shim_v4::PI_STEP_REFUSED | shim_v4::PI_STEP_RENDERED
            ) && self.runner.awaits_outbox(&reference)
            {
                return (
                    StatusCode::SERVICE_UNAVAILABLE,
                    json!({"error": crate::pi_head::RECOVERING}),
                );
            }
            // A route with effects answers a repeat of one request id (a retry after a
            // lost reply) with the answer it gave, rather than running again.
            let admitted = arrived.elapsed();
            // The microseconds the route's own handler took, set when it returns.
            let handled = std::sync::atomic::AtomicU64::new(0);
            let handle = || async {
                let started = std::time::Instant::now();
                #[cfg(any(unix, windows))]
                if let Some(generation) = generation.filter(|_| path == shim_v4::WATCH) {
                    if value["after_seq"].as_u64().is_some() && generation.take_first_watch() {
                        return self.committed_session_watch(&reference, &value).await;
                    }
                }
                let answer = self.request(&reference, session, path, value.clone()).await;
                handled.store(
                    micros(started.elapsed()),
                    std::sync::atomic::Ordering::Relaxed,
                );
                answer
            };
            let result =
                match crate::runner::answers::request_id(&value).filter(|_| answered_once(path)) {
                    Some(id) => self.runner.answer_once(&reference, path, id, handle).await,
                    None => handle().await,
                };
            // A model request's exchange is logged part by part, as OpenCode 2's is: the
            // `step answer` line times only the handler, and keeping the answer for a
            // retry happens around it.
            if path == shim_v4::PI_STEP {
                let handler = handled.load(std::sync::atomic::Ordering::Relaxed);
                let answered = arrived.elapsed();
                crate::logging::step_exchange(
                    session,
                    [
                        micros(admitted),
                        handler,
                        micros(answered.saturating_sub(admitted)).saturating_sub(handler),
                        0,
                    ],
                );
            }
            result
        };
        if result == Err(crate::pi_head::RECOVERING) && path == shim_v4::PI_TOOLS_EXECUTE {
            // Nothing of the call is stored yet, so the extension asks for it again
            // (`crate::head_tools`). Not an outage: nothing is logged.
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": crate::pi_head::RECOVERING}),
            );
        }
        if result == Err(crate::pi_head::RECOVERING) {
            // A held Pi this module instance hasn't adopted yet: not a refusal, its
            // extension waits and attaches again.
            tracing::info!(target: "pi_head", %session, %path, "a held Pi head's attach came before its adoption");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                json!({"error": crate::pi_head::RECOVERING}),
            );
        }
        if let Err(reason) = &result {
            if path == shim_v4::PI_ROUTING {
                // A billing report that reached neither store must not get a success reply.
                return (StatusCode::SERVICE_UNAVAILABLE, json!({"error":reason}));
            }
            // The extension retries some refusals silently, so the module names each one.
            tracing::warn!(target: "pi_head", %session, %path, %reason, "Pi head request refused");
        }
        let mut reply = result.unwrap_or_else(|reason| json!({"accepted":false,"reason":reason}));
        reply["protocol_version"] = json!(PROTOCOL_VERSION);
        reply["request_id"] = value["request_id"].clone();
        #[cfg(test)]
        if matches!(path, shim_v4::PI_SURFACE | shim_v4::PI_STEP) {
            crate::opencode2::retry_observation::record(
                session,
                || json!({"path": path, "reply": reply}),
            );
        }
        (StatusCode::OK, reply)
    }

    async fn request(
        &self,
        reference: &str,
        session: &str,
        path: &str,
        value: Value,
    ) -> Result<Value, &'static str> {
        // A step goes deepest of all routes, so it doesn't run inside the dispatcher.
        if path == shim_v4::PI_STEP {
            // Each model request the module was asked about, for the tests that count
            // the requests that went out without asking.
            #[cfg(test)]
            crate::opencode2::retry_observation::record(session, || json!({"kind": "step_asked"}));
            return Box::pin(self.step(reference, session, &value)).await;
        }
        // The dispatcher holds the state for journal intake and plan reconciliation
        // even on routes that do neither. Box it below the replay gate so direct and
        // replayed requests both keep that state off their callers' stacks.
        Box::pin(self.dispatch_request(reference, session, path, value)).await
    }

    async fn dispatch_request(
        &self,
        reference: &str,
        session: &str,
        path: &str,
        mut value: Value,
    ) -> Result<Value, &'static str> {
        match path {
            shim_v4::PI_RESTART => {
                let trigger = value["trigger"].as_str().ok_or("invalid_request")?;
                let accepted = self
                    .runner
                    .restart_trigger_pending(reference, trigger)
                    .map_err(|_| "shim_unavailable")?
                    || self
                        .runner
                        .pi_promotion_trigger_pending(reference, trigger)
                        .await
                        .map_err(|_| "shim_unavailable")?;
                return Ok(json!({"accepted": accepted}));
            }
            // The same relay the OpenCode bridge serves: the account routing chose for
            // the session's active run, or null for the plugin's own choice, and routing's
            // refusal for a plugin that asked to be told of one.
            shim_v4::PI_ROUTING => {
                // A question or report for a fork of the session, made on the session's
                // own route: answered from the fork's admission (`runner::fork::pi`).
                if let Some(fork_session) = value["fork_session"].as_str() {
                    return Ok(self
                        .runner
                        .pi_fork_routing(reference, fork_session, &value)
                        .await);
                }
                return on_heap(|| self.runner.try_route_account_reply(reference, &value)).await;
            }
            shim_v4::PI_FORK_TAKE => return Ok(self.runner.pi_fork_take(reference, &value).await),
            shim_v4::PI_FORK_ANSWER => return Ok(self.runner.pi_fork_answer(reference, &value)),
            shim_v4::PI_FORK_STEP => return Ok(self.runner.pi_fork_step(reference, &value).await),
            shim_v4::PI_FORK_REPORT => return Ok(self.runner.pi_fork_report(reference, &value)),
            shim_v4::PI_FORK_TOOL => return Ok(self.runner.pi_fork_tool(reference, &value).await),
            shim_v4::PI_SURFACE => {
                // A pending change reaches its reconcile point at this run's start when the
                // run goes to another provider or model than the previous request, or when
                // the run's first request will already differ from the previous one at or
                // before its first history message. Pi settles a run's surface here, before
                // its first request is planned, so that request is predicted from the
                // view it renders unless a ride answers a new one (`runner::plan_notes`).
                // The extension asks from Pi's `before_agent_start`, which Pi emits once per
                // run, before the run's first request, so this is a run's start whatever run
                // the runner still holds active ([`RunStart::Host`]).
                let route = value["provider"]
                    .as_str()
                    .zip(value["model"].as_str())
                    .filter(|(provider, model)| !provider.is_empty() && !model.is_empty())
                    .map(|(provider, model)| format!("{provider}/{model}"));
                // The plan-note form of the run's model: only the auth plugin can place a
                // note where it belongs on Pi, so there is one only for a model it said it
                // places them for (`turn_notes::Support::plan_note_form`).
                let form = self
                    .runner
                    .reported_plan_note_form(reference, value["model"].as_str());
                let route = route.as_deref();
                let mut discover = on_heap(|| {
                    let start = RunStart::Host;
                    self.runner
                        .run_start_reconcile(reference, route, form, start)
                })
                .await
                .map_err(|_| "shim_unavailable")?;
                match on_heap(|| self.runner.predicted_first(reference)).await {
                    Ok(first) => {
                        discover |= on_heap(|| {
                            let start = RunStart::Host;
                            self.runner
                                .reconcile_on_first_change(reference, &first, start, false)
                        })
                        .await
                        .map_err(|_| "shim_unavailable")?;
                        // Kept for the next run even when no model request asks the module
                        // first (a session that needn't): a request that does replaces it
                        // with what it actually rendered. Not while the run owes a plan
                        // note: keeping a request for the run ends its owing, and the note
                        // goes out with the run's first request, which asks for it.
                        if !self.runner.owes_plan_note(reference, form) {
                            on_heap(|| self.runner.record_request_first(reference, first))
                                .await
                                .map_err(|_| "shim_unavailable")?;
                        }
                    }
                    // Without a prediction the change keeps waiting for another point.
                    Err(refusal) => {
                        tracing::debug!(target: "pi_head", session = %reference, code = %refusal.code,
                            "a run's first request couldn't be predicted for the reconcile point");
                    }
                }
                let offered = if discover {
                    on_heap(|| self.runner.discover_run_start_surface(reference))
                        .await
                        .map_err(|_| "shim_unavailable")?
                } else {
                    None
                };
                let mut surface = match offered {
                    Some(surface) => Ok(surface),
                    None => on_heap(|| self.runner.run_start_surface(reference)).await,
                }
                .map_err(|_| "shim_unavailable")
                .and_then(|mut surface| {
                    // Whether the run's first request has anything to ask the module
                    // for (`Runner::run_start_asks`); the extension reports what it
                    // would have done, and still asks.
                    let asks = if self
                        .runner
                        .pending_pi_promotion(reference)
                        .map_err(|_| "shim_unavailable")?
                        .is_some()
                    {
                        Some("promoted_resume")
                    } else {
                        self.runner.run_start_asks(reference)
                    };
                    surface["run_start"] = json!({"asks": asks});
                    Ok(surface)
                })
                .and_then(|mut surface| {
                    let mut limits = self
                        .runner
                        .step_limits(reference)
                        .map_err(|_| "shim_unavailable")?;
                    if limits["max_steps"].is_u64() {
                        limits["final_step"] = json!(limits["max_steps"] == 1);
                    }
                    answer_limits(&mut surface, &limits);
                    if limits["every_step"] == true {
                        surface["run_start"]["asks"] = json!("limit");
                    }
                    // The run's cache policy, which a first request that goes out
                    // without asking renders under.
                    self.runner
                        .answer_cache(
                            reference,
                            crate::pi_head::HARNESS,
                            value["provider"].as_str(),
                            &mut surface,
                        )
                        .map_err(|_| "shim_unavailable")?;
                    Ok(surface)
                })?;
                if let Some(media) = self.runner.request_media_limits(reference).await {
                    surface["media_limits"] = media;
                }
                self.runner
                    .record_answered_output(reference, &surface["limits"]);
                crate::runner::pre_tool::serve_waits(&mut surface);
                return Ok(surface);
            }
            shim_v4::PI_SURFACE_CONFIRM => {
                return on_heap(|| self.confirm_surface(reference, session, &value)).await
            }
            shim_v4::PI_SURFACE_DIVERGED => {
                self.runner
                    .surface_diverged(reference)
                    .await
                    .map_err(|_| "shim_unavailable")?;
                return Ok(json!({"accepted": true}));
            }
            shim_v4::PI_TOOLS_EXECUTE | shim_v4::PI_TOOLS_WAIT | shim_v4::PI_TOOLS_CANCEL => {
                #[cfg(test)]
                let _answered = if path == shim_v4::PI_TOOLS_EXECUTE
                    && !self.tools.recorded(reference, &value)
                {
                    crate::opencode2::endpoint::pause_unrecorded_execute(reference).await?
                } else {
                    None
                };
                // Pi stored the reply that holds this call before it ran the call, with
                // the reply's usage. A request that goes out without asking reads nothing,
                // so the journal is read here, beside the call: the compaction provider
                // hears of the reply while the call runs, and a view it hands over is in
                // place for the request after the call.
                let record = self
                    .runner
                    .session(reference)
                    .map_err(|_| "shim_unavailable")?
                    .ok_or("session_missing")?;
                if path == shim_v4::PI_TOOLS_EXECUTE {
                    if record.launch.private_host_paths.is_some() {
                        let gate = on_heap(|| self.gate_submit_execute(reference, session, &value));
                        if let Some(answer) = gate.await? {
                            return Ok(answer);
                        }
                    }
                    if let Some(max) = crate::runner::run_params::of_session(&record.frozen)
                        .max_steps
                        .filter(|_| !self.tools.recorded(reference, &value))
                    {
                        let (_, mid) =
                            super::structured::key(session, &value).ok_or("unmatched_call_key")?;
                        // Pi writes the response before calling tools, so the gate
                        // counts the reply that actually made this call.
                        on_heap(|| self.take_in(reference, false)).await?;
                        if self.runner.pi_tool_at_step_limit(reference, mid, max)? {
                            return Ok(tool_refused_at_step_limit());
                        }
                    }
                    self.read_later(reference);
                }
                let host: Arc<dyn crate::runner::host::Host> = self.host.clone();
                let op = match path {
                    shim_v4::PI_TOOLS_EXECUTE => crate::head_tools::ToolOp::Execute,
                    shim_v4::PI_TOOLS_WAIT => crate::head_tools::ToolOp::Wait,
                    _ => crate::head_tools::ToolOp::Cancel,
                };
                let target = crate::native_tools::NoticeTarget::Host(host, record.key);
                let mut answer = on_heap(|| {
                    self.tools
                        .call_after_structured_gate(target, reference, session, op, &value, None)
                })
                .await?;
                // A call that has settled is followed by a model request: its answer says
                // when that request has something to ask the module for, as OpenCode 2's
                // does (`runner::step_asks`). `fresh`: this module instance has answered no
                // model request of the session yet.
                if path != shim_v4::PI_TOOLS_CANCEL
                    && answer.is_object()
                    && answer["pending"] != true
                    && answer["step_asks"].is_null()
                {
                    let fresh = (!self
                        .answered
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .contains(reference))
                    .then_some("fresh");
                    let interrupt = self
                        .runner
                        .pending_interrupt(reference, crate::pi_head::HARNESS)
                        .map(|intent| intent.map(|_| "interrupt"))
                        .unwrap_or(Some("unknown"));
                    if let Some(why) = interrupt
                        .or(fresh)
                        .or_else(|| self.runner.step_asks(reference))
                    {
                        answer["step_asks"] = json!(why);
                    }
                }
                return Ok(answer);
            }
            // The extension's queued reports, sent before anything else once it attaches:
            // each is applied as its route applies it, once.
            shim_v4::PI_OUTBOX => {
                let entries = value["entries"].as_array().ok_or("invalid_request")?;
                return Ok(self
                    .runner
                    .drain_outbox(reference, entries, |entry| {
                        let path = match entry["kind"].as_str() {
                            Some("refused") => Some(shim_v4::PI_STEP_REFUSED),
                            Some("rendered") => Some(shim_v4::PI_STEP_RENDERED),
                            _ => None,
                        };
                        async move {
                            let path = path.ok_or("invalid_request")?;
                            // A refusal is recorded against the run it names, never the
                            // session's newest run as a live report is.
                            if path == shim_v4::PI_STEP_REFUSED {
                                return self.runner.refuse_queued_step(reference, &entry);
                            }
                            let mut report = entry;
                            report["session_id"] = json!(session);
                            self.request(reference, session, path, report)
                                .await
                                .map(|_| ())
                        }
                    })
                    .await);
            }
            // The extension refused a model request: the run ends with its reason.
            shim_v4::PI_STEP_REFUSED => {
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
                tracing::warn!(target: "pi_head", %session, %reason, %detail,
                    "the extension refused a model request; its run ends with the reason");
                if reason == crate::runner::media_limits::TOO_LARGE {
                    self.runner.refuse_media_step_wire(reference, &value)?;
                } else {
                    self.runner
                        .refuse_step_because(reference, reason, Some(&detail));
                }
                return Ok(json!({}));
            }
            shim_v4::PI_STEP_FAILED => {
                let message = value["error"].as_str().ok_or("invalid_request")?;
                return on_heap(|| self.failed_model_step(reference, message)).await;
            }
            // The extension couldn't render the session's compaction view: answered at
            // once with whether to plan the step again. The report applies to the session
            // the request's session token authorizes.
            shim_v4::PI_STEP_RENDER_FAILED => {
                return self.runner.render_failed_answer(reference, &value).await;
            }
            // How long a model request's render took, logged once per request, where
            // that time went when the extension says, and how the request compares with
            // one joined from the session's last request when the extension compared them.
            shim_v4::PI_STEP_RENDERED => {
                if value["ack_view"] == true {
                    let version = value["view_version"].as_u64().ok_or("invalid_request")?;
                    self.runner
                        .record_request_render(reference, None, Some(version))
                        .await
                        .map_err(|_| "shim_unavailable")?;
                    return Ok(json!({"view_recorded": true}));
                }
                crate::logging::step_render(session, &value)?;
                self.runner.note_hook_time(crate::pi_head::HARNESS, &value);
                crate::logging::step_render_parts(session, &value);
                crate::logging::step_joined(session, &value);
                crate::logging::step_asked(session, &value);
                #[cfg(test)]
                crate::opencode2::retry_observation::record(
                    session,
                    || json!({"kind": "step_report", "joined": value["joined"], "asked": value["asked"]}),
                );
                // A request that went out without asking says when it was rendered, and
                // under which plan generation, kept as an asked step keeps its own (as on
                // OpenCode 2). The module read nothing for it, so the entries Pi wrote
                // before it are read now, off the request: the compaction provider hears
                // of them as it would have at the step.
                if let Some(at_ms) = value["asked"]["unasked_at_ms"].as_u64() {
                    self.runner.request_unasked(reference, at_ms);
                    if let Some(generation) = value["asked"]["generation"].as_u64() {
                        self.runner.request_handed(reference, generation);
                    }
                    self.read_later(reference);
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
                return Ok(json!({}));
            }
            // Pi is writing a compaction marker: its text and checkpoint, when the runner
            // asked for one; otherwise an empty answer, and the extension writes none.
            shim_v4::PI_MARKER => {
                // The marker's cut is checked against the entries the runner holds, so
                // what Pi wrote this turn is taken in first.
                on_heap(|| self.take_in(reference, false)).await?;
                return Ok(self
                    .runner
                    .compaction_marker(reference)
                    .map_err(|_| "shim_unavailable")?
                    .unwrap_or_else(|| json!({})));
            }
            shim_v4::WATCH => {
                if let Some(report) = value
                    .as_object_mut()
                    .and_then(|body| body.remove("tool_order"))
                {
                    self.runner
                        .report_pi_tool_order(reference, &report, None)
                        .await
                        .map_err(|_| "shim_unavailable")?;
                }
            }
            // A turn ended: Pi wrote its entries to the journal, and the module reads them
            // there ([`intake`]). Pi's run state comes from Pi's own RPC events, but a
            // stored entry can start or end a run too: a prompt's entry starts its run, a
            // final answer's entry ends it.
            shim_v4::PI_WROTE => {
                on_heap(|| self.take_in(reference, false)).await?;
                return Ok(json!({}));
            }
            shim_v4::EVENTS => {
                on_heap(|| self.before_words(reference, &value)).await;
                return on_heap(|| self.transport.request(reference, path, value)).await;
            }
            _ => return on_heap(|| self.transport.request(reference, path, value)).await,
        }
        let record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        // Subscribe before reading the shared durable row. Host controls and runner
        // views use one sequence, but notify separate channels after committing.
        // Either notification makes the watch read the durable row again.
        let mut changes = self
            .host
            .watch_changes(&record.key, &SessionId(session.into()))
            .map_err(|_| "not_admitted")?;
        loop {
            tokio::select! {
                result = on_heap(|| self.transport.request(reference, path, value.clone())) => return result,
                changed = changes.changed() => { changed.map_err(|_| "not_admitted")?; }
            }
        }
    }

    /// Before a model request: the session's compaction runs (Setup when its provider
    /// doesn't manage it yet; asking the provider for a fresh view first, a "ride", when
    /// the request would rewrite the prompt cache anyway or wouldn't fit) and the
    /// request renders from the plan it answers. The extension has
    /// handed the session's finished entries over first. `at_ms` is when Pi renders the
    /// request, by Pi's clock: its reply is attributed to the view it answers. A session
    /// whose plan names no compaction provider answers no plan.
    ///
    /// Sends waiting to go out with the tool results this request sends for the first
    /// time land first (`tool_result` delivery), so the plan lists each one on the tool
    /// part it rides, and the extension appends its text to that call's result on this
    /// and every later request. A session with no plan gets a rides-only plan
    /// (`ride_plan`) instead, when its history carries any. `per_request` says whether
    /// the extension must ask before each later request of the run: while the session
    /// compacts, carries rides, or names senders that may send with a tool result. Every
    /// run asks before its first request, so a plan change applied at a run's start that
    /// adds a compaction provider or senders reaches that run's requests.
    async fn step(
        &self,
        reference: &str,
        session: &str,
        value: &Value,
    ) -> Result<Value, &'static str> {
        // Each phase of the answer is timed and logged once, however it returns, under
        // Pi's own session id as the render line is.
        let mut phases = crate::logging::StepPhases::new(session, true);
        if let Some(op_id) = self
            .runner
            .pending_interrupt(reference, crate::pi_head::HARNESS)
            .map_err(|_| "shim_unavailable")?
        {
            self.host.wait_for_interrupt_abort(reference, &op_id).await;
            return Ok(json!({"refused": "run_cancelled"}));
        }
        // Pi wrote the request's entries to its journal before it asked: they are taken
        // in first, so the request renders from a history that holds them. A journal
        // that can't be taken in refuses the request, which never goes out without it.
        // While an adopted Pi's handoffs are still being settled the request waits instead
        // (`503 recovering`), as every other request of that Pi does.
        let request_id = value["request_id"].as_str();
        match on_heap(|| self.take_in_for(reference, false, request_id)).await {
            Ok(()) => {}
            Err(crate::pi_head::RECOVERING) => return Err(crate::pi_head::RECOVERING),
            Err(reason) => return Ok(json!({"refused": reason})),
        }
        phases.mark("bring_in");
        if value.get("ask").is_some() {
            return Ok(on_heap(|| self.runner.answer_media_step_wire(reference, value)).await);
        }
        // Before anything is planned for the request: with another model come its limits,
        // its cache and what it can read of the history.
        let trial = match on_heap(|| self.model_of_request(reference, value)).await? {
            ModelRequest::Superseded => return Ok(json!({"superseded": true})),
            request => request == ModelRequest::Provisional,
        };
        phases.mark("model");
        let limits = self
            .runner
            .pi_step_limits(reference)
            .map_err(|_| "shim_unavailable")?;
        let three_cuts = limits["three_cuts"] == true;
        let tool_loop = limits["tool_loop"] == true;
        let refused = if tool_loop {
            Some(cortexkit_role_llm_runner::errors::provider_codes::TOOL_LOOP)
        } else if three_cuts || limits["cut"] == true {
            Some(crate::runner::run_params::OUTPUT_LIMIT_REACHED)
        } else if limits["reached"] == true {
            Some(crate::runner::run_params::MAX_STEPS_REACHED)
        } else {
            None
        };
        if let Some(refused) = refused {
            // The journal already holds the reply and its refused tool results. End
            // the host turn, not the runner run: its outcome comes from that reply.
            let record = self
                .runner
                .session(reference)
                .map_err(|_| "shim_unavailable")?
                .ok_or("session_missing")?;
            if let Some(run) = limits["run_id"].as_str() {
                if tool_loop {
                    self.host
                        .stop_past_limit(&record.key, &SessionId(session.into()));
                } else if three_cuts {
                    if self
                        .runner
                        .end_guarded_run(
                            reference,
                            run,
                            cortexkit_role_llm_runner::errors::provider_codes::OUTPUT_LIMIT,
                        )
                        .map_err(|_| "shim_unavailable")?
                    {
                        self.host
                            .stop_past_limit(&record.key, &SessionId(session.into()));
                    }
                } else if self.runner.keep_pi_limit_stop(reference, run, refused)? {
                    self.host
                        .stop_past_limit(&record.key, &SessionId(session.into()));
                }
            }
            return Ok(json!({"refused": refused}));
        }
        {
            // A refused continuation did not send a request or any of its steers.
            match on_heap(|| self.take_in_for(reference, true, request_id)).await {
                Ok(()) => {}
                Err(crate::pi_head::RECOVERING) => return Err(crate::pi_head::RECOVERING),
                Err(reason) => return Ok(json!({"refused": reason})),
            }
        }
        // A landing that can't be recorded refuses the request, which never goes out
        // without it. Sends going out as turn notes land here too, on a model the auth
        // plugin said takes them.
        let model = value["model"].as_str().filter(|model| !model.is_empty());
        if let Err(error) = self.runner.land_request_rides(reference, model).await {
            tracing::warn!(target: "pi_head", session = %reference, %error,
                "a model step was refused: its tool-result sends could not be recorded");
            return Ok(json!({"refused": "tool_result_unrecorded"}));
        }
        phases.mark("rides");
        // A run's first request that owes a plan note carries it: placed after the run's
        // starting message, which the journal read above holds, and listed by every later
        // request. Its run asked for this request (`run_start_asks`), and no request of the
        // run is kept yet. Delivered before the compaction step keeps this one.
        let form = self.runner.reported_plan_note_form(reference, model);
        if form.is_some() && self.runner.run_first_request(reference).unwrap_or(false) {
            let route = value["provider"]
                .as_str()
                .filter(|provider| !provider.is_empty())
                .zip(model)
                .map(|(provider, model)| format!("{provider}/{model}"));
            if let Err(refusal) = self
                .runner
                .deliver_plan_note(reference, route.as_deref(), form)
                .await
            {
                // Pi doesn't ask again: the run goes out without the note, and the change
                // keeps waiting for the next run's start to tell of it.
                tracing::warn!(target: "pi_head", session = %reference, code = %refusal.code,
                    "a run's first request went out without the plan note it owed");
            }
        }
        // This instance now answers the session's model requests: a tool call's answer no
        // longer says `fresh` for it.
        self.answered
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(reference.to_owned());
        let planned = on_heap(|| self.compaction_step(reference, value)).await;
        let waits = self.runner.take_step_waits(reference);
        let set_up = waits.setup_ms.is_some();
        phases.provider(waits);
        let (mut answer, plan, rode) = match planned? {
            Ok(answer) => answer,
            Err(refused) => return Ok(refused),
        };
        phases.mark("compaction");
        if plan.is_none() {
            let rides = match self.runner.request_ride_plan(reference) {
                Ok(rides) => rides,
                Err(error) => {
                    tracing::warn!(target: "pi_head", session = %reference, %error,
                        "a model step was refused: its tool-result sends could not be read");
                    return Ok(json!({"refused": "tool_result_unrecorded"}));
                }
            };
            // The signed reasoning the session's signed floor leaves out goes in the same
            // plan, which the extension takes out of Pi's messages. Pi confirms a change
            // at its run's start, before any request, so the record already holds it.
            let drops = match self.runner.floor_drops(reference, None).await {
                Ok(drops) => drops,
                Err(refusal) => {
                    tracing::warn!(target: "pi_head", session = %reference, error = %refusal.message,
                        "a model step was refused: what its signed floor leaves out could not be read");
                    return Ok(
                        json!({"refused": crate::runner::signed_floor::SIGNED_FLOOR_UNAVAILABLE}),
                    );
                }
            };
            if let Some(plan) = crate::runner::request_rides::RidePlan::with_drops(rides, &drops) {
                answer["ride_plan"] =
                    serde_json::to_value(&plan).map_err(|_| "shim_unavailable")?;
            }
        }
        let session_record = self
            .runner
            .session(reference)
            .map_err(|_| "shim_unavailable")?;
        // The plan generation the request goes out under, which the extension names back
        // when it keeps this request (`held`).
        if let Some(session) = &session_record {
            answer["generation"] = json!(session.baseline.applied_generation);
        }
        let senders = session_record
            .as_ref()
            .is_some_and(|session| !session.senders.is_empty());
        answer["per_request"] =
            json!(plan.is_some() || answer.get("ride_plan").is_some() || senders);
        // The session's live turn notes, which the extension hands to the auth plugin
        // (their rides leave the plan, so none is appended to its result), and as much of
        // the plan as the extension lacks. An extension that still holds the session's last
        // request names it (`held`); when that request still stands, the answer carries
        // only the plan items of the entries appended since, and the extension sends what
        // it holds and renders only those entries. The rule is OpenCode 2's
        // (`opencode2::short_answer`): the same view, render epoch and generation; the last
        // entry the held request's plan listed is still listed, and the plan reaches the
        // newest entry the extension read; the entries appended since are not edited by
        // the plan; and their numbers are the ones the extension counted.
        let held_answer = match crate::opencode2::short_answer::plan_and_notes(
            &self.runner,
            reference,
            &mut answer,
            (value["held"].is_object() && !trial).then_some(&value["held"]),
            plan.as_ref(),
            model,
            // The extension takes no rides by call: a send riding an appended entry's
            // result comes with an answer in full.
            false,
        ) {
            Ok(held) => held,
            Err(
                crate::opencode2::short_answer::Unanswered::Convert
                | crate::opencode2::short_answer::Unanswered::LeftOut,
            ) => return Err("shim_unavailable"),
            Err(
                crate::opencode2::short_answer::Unanswered::TurnNotes(error)
                | crate::opencode2::short_answer::Unanswered::Rides(error),
            ) => {
                tracing::warn!(target: "pi_head", session = %reference, %error,
                    "a model step was refused: its turn notes could not be read");
                return Ok(json!({"refused": "tool_result_unrecorded"}));
            }
        };
        // The cache policy the request's run renders under, which the extension hands to
        // the auth plugin through the routing handle's `cache()`.
        self.runner
            .answer_run_cache(reference, crate::pi_head::HARNESS, &mut answer)
            .map_err(|_| "shim_unavailable")?;
        // The plan notes the auth plugin places after their runs' starting messages.
        if let Err(error) = self.runner.answer_plan_notes(reference, &mut answer) {
            tracing::warn!(target: "pi_head", session = %reference, %error,
                "a model step was refused: its plan notes could not be read");
            return Ok(json!({"refused": "plan_notes_unavailable"}));
        }
        if let Some(held) = held_answer {
            crate::opencode2::short_answer::answer(&mut answer, held);
        }
        // What the extension keys a report about this request with, should it have to
        // queue one: the run the request belongs to and the store it was answered from.
        self.runner
            .confirm_pi_promotion_step(reference)
            .await
            .map_err(|_| "shim_unavailable")?;
        if let Some(trigger) = value["restart_trigger"].as_str() {
            self.runner
                .confirm_restart_step(reference, &[trigger])
                .await
                .map_err(|_| "shim_unavailable")?;
            // A cut execute could have named its unrun reply while the step was
            // being planned. Include every exclusion recorded before the fence opened.
            self.runner
                .answer_message_exclusions(reference, &mut answer)
                .map_err(|_| "shim_unavailable")?;
        }
        answer["store_epoch"] = json!(self.runner.store_epoch_token());
        if let Some(run_id) = self.runner.media_request_run_id(reference) {
            answer["report"] = json!({"run_id": run_id});
        }
        // Pi confirms a change at its run's start, before any request, so the request goes
        // out under the generation in force.
        if let Some(session) = &session_record {
            self.runner
                .request_handed(reference, session.baseline.applied_generation);
        }
        // What the extension can check by itself until the next answered step, as OpenCode
        // 2's plugin is told (`runner::step_asks`). The extension reuses a routed cap
        // until it changes; a caller's limit still needs the runner at every request.
        answer_limits(&mut answer, &limits);
        let asks = crate::runner::step_asks::Asks::of(
            rode.unwrap_or_default(),
            limits["every_step"] == true,
        )
        .set_up(set_up)
        .act(true);
        answer["asks"] = serde_json::to_value(asks).map_err(|_| "shim_unavailable")?;
        self.runner
            .answer_media_limits_if_full(reference, &mut answer)
            .await;
        self.runner
            .answer_media_notes_if_full(reference, &mut answer)
            .await;
        #[cfg(test)]
        if let Some(slot @ None) = self.first_step_plans.lock().unwrap().get_mut(reference) {
            *slot = Some(answer["plan"].clone());
        }
        self.runner
            .record_answered_output(reference, &answer["limits"]);
        if let Some(version) = answer["view_version"].as_u64() {
            answer["ack_view"] = json!(self
                .runner
                .needs_view_ack(reference, version)
                .unwrap_or(true));
        }
        if trial {
            answer["model_trial"] = json!(true);
        }
        Ok(answer)
    }

    /// The session's compaction for one model request: `Ok((answer, plan, rode))`, the
    /// answer holding the request's render plan (also given as `plan`), or nothing to
    /// render, and for a plan, why the step asked the provider for a view; `Err(refusal answer)`
    /// when the step is refused.
    #[allow(clippy::type_complexity)]
    async fn compaction_step(
        &self,
        reference: &str,
        value: &Value,
    ) -> Result<
        Result<
            (
                Value,
                Option<crate::neutral::plan::HostPlan>,
                Option<Vec<String>>,
            ),
            Value,
        >,
        &'static str,
    > {
        let surface = self
            .runner
            .surface_in_effect(reference)
            .await
            .map_err(|_| "shim_unavailable")?;
        let digest = crate::runner::store::transcript::digest(
            &json!({"system": surface["system_text"], "tools": surface["tools"]}),
        );
        let system = surface["system_text"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        match self
            .runner
            .compaction_step_with_thinking_mode(
                reference,
                &digest,
                Some((&system, &surface["tools"])),
                value["at_ms"].as_u64(),
                // The extension confirms an install at the run's start, before any request.
                None,
                crate::runner::compaction::RequestFacts {
                    own_signs: value["own_signs"] == true,
                    ..Default::default()
                },
            )
            .await
        {
            Ok(Some(step)) => {
                // What this request renders first, for the next run's reconcile point.
                if let Err(refusal) = self
                    .runner
                    .record_request_first(
                        reference,
                        crate::runner::plan_notes::First::of_plan(&step.plan),
                    )
                    .await
                {
                    tracing::warn!(target: "pi_head", session = %reference, code = %refusal.code,
                        "a request's first history item could not be kept");
                }
                Ok(Ok((
                    // The plan stays typed: the step converts all of it for an answer in
                    // full, and only the appended entries' items for a request its extension
                    // joins to what it holds (`opencode2::short_answer::plan_and_notes`).
                    json!({
                        "view_version": step.view_version,
                        "render_epoch": step.render_epoch,
                    }),
                    Some(step.plan),
                    Some(step.rode),
                )))
            }
            Ok(None) => {
                // A session without a compaction provider sends its history from its first
                // stored message: that is what the next run compares with.
                if let Ok(first) = self.runner.transcript_first(reference) {
                    let _ = self.runner.record_request_first(reference, first).await;
                }
                Ok(Ok((json!({}), None, None)))
            }
            Err(refusal) if refusal.code == crate::runner::steps::RECOVERING => {
                Err(crate::pi_head::RECOVERING)
            }
            Err(refusal) => {
                tracing::warn!(target: "pi_head", session = %reference, code = %refusal.code,
                    refusal_message = %refusal.message, "a model step was refused");
                Ok(Err(json!({"refused": refusal.code})))
            }
        }
    }

    /// The deliveries among `fresh`, a batch's user messages the runner doesn't hold yet,
    /// land ([`PiHeadHost::land_stored`]). Answers whether any did. A landing the ledger
    /// couldn't record refuses the batch as the store being busy: nothing of it is stored,
    /// so intake reads the entry again and lands it then.
    pub(crate) fn land(
        &self,
        reference: &str,
        session: &str,
        mut fresh: Vec<Value>,
    ) -> Result<bool, &'static str> {
        if fresh.is_empty() {
            return Ok(false);
        }
        let key = self
            .runner
            .journal_delivery_key(reference, &mut fresh)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        self.host
            .land_stored(&key, &SessionId(session.into()), &fresh)
            .map_err(|why| match why.as_str() {
                crate::pi_head::RECOVERING => crate::pi_head::RECOVERING,
                _ => crate::bridge::shim_v4::STORE_BUSY,
            })
    }

    /// After the runner stored a batch of Pi's entries, it looks at the session's runs
    /// again: a prompt's entry starts its run, a final answer's entry ends it.
    pub(crate) async fn stored_by_pi(&self, reference: &str, landed: bool) {
        if let Err(error) = self.runner.recover_pi_handoffs(&self.host, reference).await {
            tracing::warn!(target: "pi_head", session = %reference, %error,
                "the adopted Pi's handoffs are still recovering after intake");
        }
        self.runner.host_reported(reference).await;
        if landed {
            // A delivery is now bound to its message, so a start held for its sender can
            // go out, after the run it started.
            self.runner.settle_held_starts(reference);
        }
    }

    /// An attach is taken only from a Pi the module started and controls over RPC: it
    /// names the launch token that Pi was given, on the session file it was started on,
    /// compared by the token's hash. The listed-head supervisor logs its attach
    /// refusals. On-demand attaches never ask core for a head's plan; `admitted`
    /// routes their open and reopen refusals back to the matching generation.
    async fn open(&self, value: Value) -> Result<Value, &'static str> {
        let session_file = value["session_file"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let Some(launch) = value["launch"].as_str().map(str::to_owned) else {
            // An extension that predates launch tokens can't be controlled here.
            self.host
                .refuse_unnamed_launch(&session_file, "pi_head_not_hosted");
            return Err("pi_head_not_hosted");
        };
        if let Err(reason) = self.host.check_launch(&launch, &session_file) {
            if reason != crate::pi_head::RECOVERING {
                self.host.refuse_launch(&launch, reason);
            }
            return Err(reason);
        }
        let opened = self.open_launched(&launch, value).await;
        let refusal = match &opened {
            Ok(reply) if reply["accepted"] == false => {
                Some(reply["reason"].as_str().unwrap_or("refused").to_owned())
            }
            Ok(_) => None,
            Err(reason) => Some((*reason).to_owned()),
        };
        if let Some(reason) = refusal {
            self.host.refuse_launch(&launch, &reason);
        }
        opened
    }

    async fn open_launched(&self, launch: &str, mut value: Value) -> Result<Value, &'static str> {
        known_limits(&value["model"])?;
        // An extension that keeps a report queue says so in its open
        // ([`crate::runner::outbox`]); one that doesn't is served as before.
        let outbox = value["outbox"] == 1;
        // An extension that answers a fork's question says so too; only its Pi is sent
        // the fork command ([`crate::runner::fork::pi`]).
        let forks = value["forks"] == 1;
        let tool_order = value["tool_order"].take();
        let request: OpenRequest = serde_json::from_value(value).map_err(|_| "invalid_request")?;
        if crate::harness_versions::pi_refusal(&request.pi_version).is_some()
            || request.cwd.is_empty()
            || !Path::new(&request.cwd).is_absolute()
            || request.model.context_window == 0
            || request.model.model.provider.is_empty()
            || request.model.model.id.is_empty()
        {
            return Err("invalid_request");
        }
        let (reference, mut surface) = match self
            .runner
            .open_pi_head(&self.host, self.source.as_ref(), &request)
            .await
        {
            Ok(admitted) => admitted,
            Err(error) => {
                // The extension reports only the code; the detail (for a plan refusal,
                // which provider failed and why) is logged here.
                tracing::warn!(target: "pi_head", session = %request.session_id, code = %error.code,
                    refusal_message = %error.message, detail = ?error.detail,
                    "a Pi head's attach was refused");
                return Ok(json!({"accepted":false,"reason":error.code,"detail":error.detail}));
            }
        };
        let record = self
            .runner
            .session(&reference)
            .map_err(|_| "shim_unavailable")?
            .ok_or("session_missing")?;
        self.host.bind_launch(
            launch,
            &record.key,
            &SessionId(request.session_id.clone()),
            &request.cwd,
        )?;
        self.host.set_answers_forks(&record.key, forks);
        self.runner
            .recover_pi_handoffs(&self.host, &reference)
            .await
            .map_err(|error| {
                tracing::warn!(target: "pi_head", session = %reference, %error,
                    "the adopted Pi's handoffs could not be reconciled at attach");
                "recovering"
            })?;
        let mut reply = self
            .transport
            .request(&reference, shim_v4::OPEN, json!({}))
            .await?;
        crate::runner::pre_tool::serve_waits(&mut surface);
        reply["system_text"] = surface["system_text"].clone();
        reply["tools"] = surface["tools"].clone();
        reply["surface_generation"] = surface["generation"].clone();
        self.runner
            .report_pi_tool_order(&reference, &tool_order, surface["generation"].as_u64())
            .await
            .map_err(|_| "shim_unavailable")?;
        // The module controls this Pi's turns over RPC; an extension that doesn't find
        // this would report and stop turns itself, so it refuses to attach instead.
        reply["run_control"] = json!(RUN_CONTROL);
        declare_block_order(&self.runner, &mut reply);
        let credential = self
            .sessions
            .lock()
            .unwrap()
            .entry(request.session_id.clone())
            .or_insert_with(secret)
            .clone();
        reply["session_token"] = json!(credential);
        // The token the extension keeps with each report it queues.
        reply["store_epoch"] = json!(self.runner.store_epoch_token());
        self.runner.declare_outbox(&reference, outbox);
        self.liveness.attached(&request.session_id);
        // This Pi's journal is read from the line's newest entries on, whatever a reader
        // for an earlier attach had reached.
        self.intake.forget(&reference);
        self.runner
            .note_pi_move_version(&reference, &request.session_id, &request.pi_version);
        self.take_in_later(&reference);
        Ok(reply)
    }
}

/// A model is taken only with both of Pi's limits, so the runner never guesses a
/// window or an output cap.
fn known_limits(model: &Value) -> Result<(), &'static str> {
    if ["context_window", "max_output_tokens"]
        .iter()
        .all(|field| model[*field].as_u64().is_some_and(|limit| limit > 0))
    {
        Ok(())
    } else {
        Err("model_limits_unknown")
    }
}

#[cfg(test)]
pub(crate) mod tests;
