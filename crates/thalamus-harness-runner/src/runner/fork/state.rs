//! What the module keeps in memory for fork answers: each question a fork is asking now,
//! and the retries of child sessions the server didn't delete. A fork's base is not here:
//! it is the head's request as the plugin kept it (`runner::fork`).
use serde_json::{json, Value};
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

/// The `base` member of a stored fork record, which builds before the base moved into
/// the plugin read the head's request from (its digest, the module's answer to it, its
/// model). Nothing reads it now. It is still written, empty, so that a build rolled back
/// to can read a record this one wrote: it then finds no base that matches, and refuses
/// the fork's questions `fork_base_unavailable`.
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FormerBase {
    #[serde(default)]
    pub surface: Value,
    #[serde(default)]
    pub digest: String,
    #[serde(default)]
    pub model: Value,
}

#[derive(Default)]
struct FlightAdmission {
    held: Option<crate::routing::ForkAdmitted>,
    used: bool,
}

/// One question a fork is asking now: one attempt of one ask.
pub struct Flight {
    pub fork_id: String,
    pub ask_id: String,
    pub attempt: u64,
    /// The attempt's own run identity, under which its spend is recorded.
    pub run_id: String,
    /// The head's runner reference.
    pub session_ref: String,
    /// The host's identifier for the fork's child session.
    pub child: String,
    /// What the fork's model request is built from (`ForkStep` in opencode2-plugin/thalamus/wire.ts).
    pub step: Value,
    /// The head's account the fork must be served on, when the head's was routed.
    pub account: Option<super::FrozenAccount>,
    pub(super) route_decision_id: Option<String>,
    /// The provider and model that the fork's request goes to, as routing names them.
    route: Option<(String, String)>,
    /// The head's system text and tools, which the child's sessions offer.
    pub tools: Value,
    pub effort_change: Option<super::effort::Change>,
    effort_sent: std::sync::atomic::AtomicBool,
    effort_prompt_sent: std::sync::atomic::AtomicBool,
    /// How many model requests the attempt asked to make.
    steps: AtomicU64,
    /// Why the attempt's model request was refused, if it was.
    refusal: Mutex<Option<crate::runner::Refusal>>,
    /// The account routing admitted for the attempt.
    admission: Mutex<FlightAdmission>,
    /// Response ids the sign-in plugin actually billed as paid. The fork reply's
    /// response id joins it to that bill, not to the most recent routing choice.
    pub(super) paid_billing_responses: Mutex<std::collections::BTreeSet<String>>,
    /// What the attempt's model request came to, when a host hands it in rather than the
    /// module reading it (a Pi head's extension).
    reply: Mutex<Option<super::ForkReply>>,
    /// The checks a Pi head's attempt passes once, when the extension first takes its
    /// question or asks for its account: its base still stands and routing admitted the
    /// head's account. Every later call reads the same outcome.
    pub gate: tokio::sync::OnceCell<Result<(), crate::runner::Refusal>>,
    /// Only opted-in runs have a tool gate or a shared request budget.
    pub tool_run: std::sync::OnceLock<Arc<super::tools::ToolRun>>,
    /// Remembers a stop even before a host begins waiting for it.
    pub stop: tokio::sync::watch::Sender<bool>,
    pub(super) spend_deadline: std::sync::OnceLock<tokio::time::Instant>,
}

impl Flight {
    /// The attempt `record` of the ask `ask_id` on `fork`, as every host makes it.
    pub fn of(
        fork: &super::ForkRecord,
        ask_id: &str,
        record: &super::FlightRecord,
        step: Value,
        tools: Value,
    ) -> Self {
        let fleet = crate::runner::provider_names::fleet_provider;
        // A fork that an earlier build prepared can name the account's provider as Pi does.
        let account = fork.account.clone().map(|mut account| {
            account.provider = fleet(&account.provider).to_owned();
            account
        });
        let mut flight = Self::new(
            fork.fork_id.clone(),
            ask_id.to_owned(),
            record.attempt,
            record.run_id.clone(),
            fork.session_ref.clone(),
            fork.child.clone(),
            step,
            account,
            tools,
        );
        // The head's account names its provider and model itself, when the module knows it.
        flight.route = flight.route.or_else(|| {
            let provider = fork.model["providerID"].as_str()?;
            let model = fork.model["id"].as_str()?;
            Some((fleet(provider).to_owned(), model.to_owned()))
        });
        flight.steps.store(record.steps, Ordering::SeqCst);
        flight.route_decision_id.clone_from(&fork.route_decision_id);
        flight
    }

    /// An attempt without a stored fork, as tests need it. Hosts use [`Self::of`], which also
    /// says what to ask routing for.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        fork_id: String,
        ask_id: String,
        attempt: u64,
        run_id: String,
        session_ref: String,
        child: String,
        step: Value,
        account: Option<super::FrozenAccount>,
        tools: Value,
    ) -> Self {
        Self {
            fork_id,
            ask_id,
            attempt,
            run_id,
            session_ref,
            child,
            step,
            route: account
                .as_ref()
                .map(|account| (account.provider.clone(), account.model.clone())),
            account,
            route_decision_id: None,
            tools,
            effort_change: None,
            effort_sent: std::sync::atomic::AtomicBool::new(false),
            effort_prompt_sent: std::sync::atomic::AtomicBool::new(false),
            steps: AtomicU64::new(0),
            refusal: Mutex::new(None),
            admission: Mutex::default(),
            paid_billing_responses: Mutex::default(),
            reply: Mutex::new(None),
            gate: tokio::sync::OnceCell::new(),
            tool_run: std::sync::OnceLock::new(),
            stop: tokio::sync::watch::Sender::new(false),
            spend_deadline: Default::default(),
        }
    }

    pub fn with_effort(mut self, change: Option<super::effort::Change>) -> Self {
        self.effort_change = change;
        self
    }

    /// The provider and model to ask routing for.
    pub fn route(&self) -> Option<(String, String)> {
        self.route.clone()
    }

    pub fn effort_sent(&self) {
        self.effort_sent.store(true, Ordering::SeqCst);
    }

    pub fn effort_prompt_sent(&self) {
        self.effort_prompt_sent.store(true, Ordering::SeqCst);
    }

    pub fn effort_applied(&self) -> Option<super::ForkEffort> {
        (self.effort_sent.load(Ordering::SeqCst) && self.effort_prompt_sent.load(Ordering::SeqCst))
            .then(|| self.effort_change.as_ref().map(|change| change.effort))
            .flatten()
    }

    /// The attempt's model request came to `reply`. Only the first reply counts.
    pub(crate) fn answer(&self, reply: super::ForkReply) -> bool {
        let mut held = self.reply.lock().unwrap_or_else(|p| p.into_inner());
        if held.is_some() {
            return false;
        }
        self.mark_admission_used();
        *held = Some(reply);
        true
    }

    /// What the attempt's model request came to, taken out once it is in.
    pub fn take_reply(&self) -> Option<super::ForkReply> {
        self.reply.lock().unwrap_or_else(|p| p.into_inner()).take()
    }

    /// The account routing admitted for the attempt, if it admitted one.
    pub fn admitted(&self) -> Option<crate::routing::ForkAdmitted> {
        self.admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .held
            .clone()
    }

    /// Count a model request and return the new total. Legacy asks allow one model
    /// request; asks that supply a tool allowlist or framing use the count to enforce
    /// their request budget.
    pub(crate) fn step(&self) -> u64 {
        self.steps.fetch_add(1, Ordering::SeqCst) + 1
    }

    /// How many model requests the attempt asked to make.
    pub fn steps(&self) -> u64 {
        self.steps.load(Ordering::SeqCst)
    }

    /// Preserve the first refusal of the initial request. A later spending limit
    /// or a spend that could not be checked also ends the question.
    pub fn refuse(&self, refusal: crate::runner::Refusal) {
        if refusal.code == cortexkit_role_budget::SPEND_LIMIT_REACHED {
            // A host can echo the code, but only the budget check knows the limit.
            if super::spending::is_budget_refusal(&refusal) {
                *self.refusal.lock().unwrap_or_else(|p| p.into_inner()) = Some(refusal);
            }
            return;
        }
        // A question one of whose requests went out has an answer, if a failed one.
        let sent = refusal.code == cortexkit_role_llm_runner::errors::CATALOG_WITHDRAWN
            && self
                .admission
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .used;
        if (self.steps() <= 1 && !sent) || crate::runner::spend_wait::is_wait_error(&refusal.code) {
            self.refusal
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .get_or_insert(refusal);
        }
    }

    pub fn refusal(&self) -> Option<crate::runner::Refusal> {
        self.refusal
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    pub(crate) fn admit(&self, admitted: crate::routing::ForkAdmitted) {
        self.admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .held = Some(admitted);
    }

    /// The admission the attempt holds, taken out so it is released once.
    pub(crate) fn take_admission(&self) -> Option<crate::routing::ForkAdmitted> {
        self.admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .held
            .take()
    }

    pub fn mark_admission_used(&self) {
        self.admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .used = true;
    }

    /// Only a matching, unused admission can be taken by an abandoned account ask.
    pub(crate) fn take_unused_admission(&self, ask: &str) -> Option<crate::routing::ForkAdmitted> {
        let mut admission = self.admission.lock().unwrap_or_else(|p| p.into_inner());
        if !admission.used
            && admission
                .held
                .as_ref()
                .is_some_and(|a| a.admission_id == ask)
        {
            admission.held.take()
        } else {
            None
        }
    }

    /// The account choice and its admission id, or a null choice when none is held.
    pub fn routing_reply(&self, repeats_paid_credits: bool) -> Value {
        match &self
            .admission
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .held
        {
            Some(admitted) => json!({
                "choice": admitted.account.plugin_choice(repeats_paid_credits),
                "ask": admitted.admission_id,
            }),
            None => json!({"choice": null}),
        }
    }
}

/// The in-memory fork state for one host implementation.
#[derive(Default)]
pub struct Forks {
    pub(super) tools_on: std::sync::atomic::AtomicBool,
    pub(super) tool_catalogs: Mutex<HashMap<String, super::tools::BaseCatalog>>,
    #[cfg(any(test, feature = "test-seams"))]
    test_effort_models: Mutex<Option<Vec<super::effort::RecordedModel>>>,
    #[cfg(any(test, feature = "test-seams"))]
    test_effort_handoffs: Mutex<Vec<Value>>,
    /// Per fork: the question it is asking now. A fork asks one at a time.
    busy: Mutex<HashMap<String, Option<Arc<Flight>>>>,
    /// Per child session: the question its fork is asking now.
    children: Mutex<HashMap<String, Arc<Flight>>>,
    /// Per fork: its child session's failed deletes ([`Forks::delete_failed`]).
    delete_retries: Mutex<HashMap<String, DeleteRetry>>,
    /// Per fork: its carried-on questions' failed recoveries ([`Forks::recover_failed`]).
    recover_retries: Mutex<HashMap<String, RecoverRetry>>,
    /// For an in-process test: how many recoveries the watcher started.
    #[cfg(any(test, feature = "test-seams"))]
    test_recover_starts: AtomicU64,
    /// The forks whose answers were found to have no payer row to bill them by, so that
    /// is logged once per fork.
    unbilled: Mutex<std::collections::HashSet<String>>,
    /// How long a Pi head's attempt waits for the extension's answer, set by an
    /// in-process test; [`super::ASK_LIMIT`] otherwise.
    #[cfg(any(test, feature = "test-seams"))]
    test_ask_limit: Mutex<Option<std::time::Duration>>,
    /// The forks' clock as an in-process test set it, in Unix milliseconds; 0 when unset.
    #[cfg(any(test, feature = "test-seams"))]
    test_now_ms: AtomicU64,
    /// For an in-process test: the reason every child delete fails with, while set, and
    /// how many deletes were tried.
    #[cfg(any(test, feature = "test-seams"))]
    test_delete_failure: Mutex<Option<String>>,
    #[cfg(any(test, feature = "test-seams"))]
    test_delete_attempts: AtomicU64,
}

/// A fork child session the server didn't delete: when it may be tried again, the wait
/// before that, how many attempts failed, and the reason the last one gave.
struct DeleteRetry {
    next_at_ms: u64,
    wait_ms: u64,
    failures: u32,
    reason: String,
}

/// The wait after a child's first failed delete. Each later failure doubles it, up to
/// [`DELETE_RETRY_MAX_MS`].
const DELETE_RETRY_FIRST_MS: u64 = 2_000;
const DELETE_RETRY_MAX_MS: u64 = 300_000;

/// A fork's question carried on from before a restart, whose recovery the watcher started
/// or saw fail: started, it isn't started again until it ends; failed, it waits as a failed
/// child delete does, so a host that keeps failing isn't asked once every pass.
enum RecoverRetry {
    /// Started; the wait after the failure before it, if one failed.
    Running {
        last_wait_ms: Option<u64>,
    },
    Waiting {
        next_at_ms: u64,
        wait_ms: u64,
    },
}

impl Forks {
    pub fn effort_models(&self, host: &str) -> Vec<super::effort::RecordedModel> {
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(models) = self.test_effort_models.lock().unwrap().as_ref() {
            return models
                .iter()
                .copied()
                .filter(|entry| entry.host == host)
                .collect();
        }
        super::effort::RECORDED_MODELS
            .iter()
            .copied()
            .filter(|entry| entry.host == host)
            .collect()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_effort_models(&self, models: Vec<super::effort::RecordedModel>) {
        *self.test_effort_models.lock().unwrap() = Some(models);
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub(crate) fn observe_effort_handoff(&self, value: &Value) {
        if value.get("effort").is_some() {
            self.test_effort_handoffs
                .lock()
                .unwrap()
                .push(value.clone());
        }
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn take_effort_handoffs(&self) -> Vec<Value> {
        std::mem::take(&mut *self.test_effort_handoffs.lock().unwrap())
    }

    /// Mark fork `fork_id` busy, unless it already is. The returned claim keeps it busy
    /// until it is dropped.
    pub fn claim(self: &Arc<Self>, fork_id: &str) -> Option<Claim> {
        let mut busy = self.busy.lock().unwrap_or_else(|p| p.into_inner());
        if busy.contains_key(fork_id) {
            return None;
        }
        busy.insert(fork_id.to_owned(), None);
        Some(Claim {
            forks: self.clone(),
            fork_id: fork_id.to_owned(),
            child: None,
        })
    }

    /// Whether fork `fork_id` is asking a question now.
    pub fn busy(&self, fork_id: &str) -> bool {
        self.busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains_key(fork_id)
    }

    /// Whether any fork is asking a question now.
    pub fn any_busy(&self) -> bool {
        !self
            .busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .is_empty()
    }

    /// The question fork `fork_id` is asking now.
    pub fn flying(&self, fork_id: &str) -> Option<Arc<Flight>> {
        self.busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(fork_id)
            .cloned()
            .flatten()
    }

    /// At least one fork ask still needs this head's host, even between its own turns.
    pub(crate) fn has_flight_on(&self, reference: &str) -> bool {
        self.busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .flatten()
            .any(|flight| flight.session_ref == reference)
    }

    /// Whether fork `fork_id`'s answers are found unbilled for the first time.
    pub(crate) fn first_unbilled(&self, fork_id: &str) -> bool {
        self.unbilled
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(fork_id.to_owned())
    }

    /// How long an attempt waits for an answer handed in by its host.
    pub fn ask_limit(&self) -> std::time::Duration {
        #[cfg(any(test, feature = "test-seams"))]
        if let Some(limit) = *self
            .test_ask_limit
            .lock()
            .unwrap_or_else(|p| p.into_inner())
        {
            return limit;
        }
        super::ASK_LIMIT
    }

    /// Make an attempt wait `limit` for an answer handed in, for an in-process test.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_test_ask_limit(&self, limit: std::time::Duration) {
        *self
            .test_ask_limit
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = Some(limit);
    }

    /// The question the fork served by child session `child` is asking now.
    pub fn flight(&self, child: &str) -> Option<Arc<Flight>> {
        self.children
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(child)
            .cloned()
    }

    pub fn flights(&self) -> Vec<Arc<Flight>> {
        self.children
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .cloned()
            .collect()
    }

    /// The forks' clock, in Unix milliseconds: the wall clock, or the time a test set
    /// ([`test_clock_ms`]).
    pub fn now_ms(&self) -> u64 {
        #[cfg(any(test, feature = "test-seams"))]
        {
            let set = self.test_now_ms.load(Ordering::SeqCst);
            if set != 0 {
                return set;
            }
        }
        clock_ms()
    }

    /// Whether the watcher may start recovering fork `fork_id`'s questions carried on
    /// from before a restart at `now`: none is running, and the wait after the last
    /// failed one is over. Answers `true` once, marking it started until
    /// [`Self::recover_ended`].
    pub(crate) fn recover_start(&self, fork_id: &str, now: u64) -> bool {
        let mut retries = self
            .recover_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let last_wait_ms = match retries.get(fork_id) {
            Some(RecoverRetry::Running { .. }) => return false,
            Some(RecoverRetry::Waiting { next_at_ms, .. }) if now < *next_at_ms => return false,
            Some(RecoverRetry::Waiting { wait_ms, .. }) => Some(*wait_ms),
            None => None,
        };
        retries.insert(fork_id.to_owned(), RecoverRetry::Running { last_wait_ms });
        #[cfg(any(test, feature = "test-seams"))]
        self.test_recover_starts.fetch_add(1, Ordering::SeqCst);
        true
    }

    /// The recovery [`Self::recover_start`] started for fork `fork_id` ended at `now`,
    /// `failed` or not. A failed one waits two seconds before the next, twice as long
    /// after each later failure, never more than five minutes.
    pub(crate) fn recover_ended(&self, fork_id: &str, now: u64, failed: bool) {
        let mut retries = self
            .recover_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if !failed {
            retries.remove(fork_id);
            return;
        }
        let wait_ms = match retries.get(fork_id) {
            Some(RecoverRetry::Running {
                last_wait_ms: Some(last),
            }) => last.saturating_mul(2).min(DELETE_RETRY_MAX_MS),
            _ => DELETE_RETRY_FIRST_MS,
        };
        retries.insert(
            fork_id.to_owned(),
            RecoverRetry::Waiting {
                next_at_ms: now.saturating_add(wait_ms),
                wait_ms,
            },
        );
    }

    /// For an in-process test: how many recoveries the watcher started.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn test_recover_starts(&self) -> u64 {
        self.test_recover_starts.load(Ordering::SeqCst)
    }

    /// For an in-process test: whether a recovery the watcher started for fork `fork_id`
    /// is still running.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn test_recovering(&self, fork_id: &str) -> bool {
        matches!(
            self.recover_retries.lock().unwrap().get(fork_id),
            Some(RecoverRetry::Running { .. })
        )
    }

    /// Whether fork `fork_id`'s child session may be tried for deletion at `now`: it never
    /// failed, or its wait since the last failure is over.
    pub fn delete_due(&self, fork_id: &str, now: u64) -> bool {
        self.delete_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(fork_id)
            .is_none_or(|retry| now >= retry.next_at_ms)
    }

    /// Fork `fork_id`'s child session failed to delete at `now`, for `reason`. The next
    /// attempt waits twice as long as the last one did, two seconds at first and never
    /// more than five minutes. Answers whether to log it: on the first failure, and when
    /// the reason changes.
    pub fn delete_failed(&self, fork_id: &str, now: u64, reason: &str) -> bool {
        let mut retries = self
            .delete_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        match retries.get_mut(fork_id) {
            None => {
                retries.insert(
                    fork_id.to_owned(),
                    DeleteRetry {
                        next_at_ms: now.saturating_add(DELETE_RETRY_FIRST_MS),
                        wait_ms: DELETE_RETRY_FIRST_MS,
                        failures: 1,
                        reason: reason.to_owned(),
                    },
                );
                true
            }
            Some(retry) => {
                retry.wait_ms = retry.wait_ms.saturating_mul(2).min(DELETE_RETRY_MAX_MS);
                retry.next_at_ms = now.saturating_add(retry.wait_ms);
                retry.failures += 1;
                let changed = retry.reason != reason;
                if changed {
                    reason.clone_into(&mut retry.reason);
                }
                changed
            }
        }
    }

    /// Fork `fork_id`'s child session is gone: forget its failed deletes. Answers how many
    /// attempts failed before, if any did.
    pub fn delete_done(&self, fork_id: &str) -> Option<u32> {
        self.delete_retries
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(fork_id)
            .map(|retry| retry.failures)
    }

    /// For an in-process test: make every child delete fail with `reason`, or stop that.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_test_delete_failure(&self, reason: Option<&str>) {
        *self
            .test_delete_failure
            .lock()
            .unwrap_or_else(|p| p.into_inner()) = reason.map(str::to_owned);
    }

    /// For an in-process test: count a child delete, and answer the reason it fails with,
    /// if the test made deletes fail.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn test_delete_attempt(&self) -> Option<String> {
        self.test_delete_attempts.fetch_add(1, Ordering::SeqCst);
        self.test_delete_failure
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
    }

    /// For an in-process test: how many child deletes were tried.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn test_delete_attempts(&self) -> u64 {
        self.test_delete_attempts.load(Ordering::SeqCst)
    }

    /// Stop the forks' clock at `ms` (Unix milliseconds), for an in-process test that
    /// moves a fork past its lifetime without waiting it out.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn set_test_now_ms(&self, ms: u64) {
        self.test_now_ms.store(ms, Ordering::SeqCst);
    }
}

/// The environment variable naming the file a test build reads the forks' clock from.
/// The file holds the time in Unix milliseconds, and the clock stands still until the
/// test writes a later one, so a conformance case can put a fork exactly at the edge of
/// its idle lifetime without waiting it out. The module runs as its own process there,
/// so the case writes the file and the module reads it on every fork operation.
#[cfg(feature = "test-support")]
pub(crate) const TEST_CLOCK_FILE: &str = "THALAMUS_TEST_FORK_CLOCK_FILE";

/// The forks' clock, in Unix milliseconds: the wall clock, or the time a test set
/// ([`TEST_CLOCK_FILE`]). [`Forks::now_ms`] reads it unless an in-process test stopped it.
pub(crate) fn clock_ms() -> u64 {
    test_clock_ms().unwrap_or_else(|| crate::now().0)
}

/// The time a test set for the forks' clock ([`TEST_CLOCK_FILE`]); `None` outside test
/// builds, and while the file is missing or holds no number.
fn test_clock_ms() -> Option<u64> {
    #[cfg(feature = "test-support")]
    {
        if let Some(path) = std::env::var_os(TEST_CLOCK_FILE) {
            return std::fs::read_to_string(path)
                .ok()
                .and_then(|text| text.trim().parse().ok());
        }
    }
    None
}

/// A fork marked busy ([`Forks::claim`]). Dropping it frees the fork.
pub struct Claim {
    forks: Arc<Forks>,
    fork_id: String,
    child: Option<String>,
}

impl Claim {
    /// The claimed fork's question is `flight`: the plugin's calls for its child session
    /// are answered for it from now on.
    pub fn fly(&mut self, flight: Arc<Flight>) {
        self.forks
            .children
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(flight.child.clone(), flight.clone());
        self.forks
            .busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(self.fork_id.clone(), Some(flight.clone()));
        self.child = Some(flight.child.clone());
    }
}

impl Drop for Claim {
    fn drop(&mut self) {
        if let Some(flight) = self.forks.flying(&self.fork_id) {
            if let Some(run) = flight.tool_run.get() {
                run.close(super::tools::RunClose::Stopped);
            }
        }
        if let Some(child) = &self.child {
            self.forks
                .children
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .remove(child);
        }
        self.forks
            .busy
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&self.fork_id);
    }
}
