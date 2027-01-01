use crate::causes::{HarnessCause, Thing};
use cortexkit_store::SqliteStore;
use serde_json::{json, Value};
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, RwLock, Weak,
    },
    time::Duration,
};
use subc_protocol::session::{HealthReport, HealthStatus};

pub(crate) use thalamus_harness_runner::health::bus;

/// How long a health report waits for the writer-lease read before it reports the
/// lease as unknown rather than holding up the reply.
const LEASE_CHECK_DEADLINE: Duration = Duration::from_secs(1);
const HOST_NOT_READY: &str = "A harness host isn't ready";

#[derive(Clone)]
struct Readiness {
    high_water: Option<Value>,
    agent_streams: Weak<Mutex<Option<String>>>,
    stream_discard: Weak<Mutex<Option<String>>>,
    bring_back: Weak<Mutex<crate::agent_streams::bring_back::Status>>,
    store: Option<String>,
    /// Why the startup write of the backup catalog failed. Reported beside the other
    /// components but deliberately kept out of the aggregate verdict: a module that
    /// cannot write the file still serves, and a degraded report can drive a restart
    /// that would cut off live sessions.
    catalog: Option<String>,
    lease: Option<String>,
    settings: Option<String>,
    settings_cause: Option<HarnessCause>,
    settings_summary: String,
    settings_warnings: Vec<String>,
    missing_daemon_ops: Vec<&'static str>,
    vault_relay: Option<String>,
    vault_relay_recovered: bool,
    migration: Option<String>,
    host: Option<String>,
    host_cause: Option<HarnessCause>,
    host_summary: &'static str,
    observation: Option<String>,
    /// Why the start can't go on yet, while it can't: its compatibility preflight refused
    /// (`crate::preflight`), the vault is away, or a step failed (`crate::wire::start_hold`).
    preflight: Option<String>,
    preflight_cause: Option<HarnessCause>,
    /// The sentence a person reads for `preflight`, one for each kind of reason.
    preflight_summary: String,
    restore_retention: Option<String>,
    personal_store: Option<String>,
    personal_replaced_stores: [usize; 2],
    personal_runner: Weak<crate::runner::Runner>,
    personal_late_results: Weak<<crate::management::SharedLedger as std::ops::Deref>::Target>,
    /// Why the routing outbox is degraded: how many account observations it has parked
    /// because routing's answer couldn't be read, and the oldest one's event id. Cleared
    /// once none is parked.
    routing_outbox: Option<String>,
    /// The held hosts this start adopted although they run settings this build wouldn't
    /// launch them with, each with what differs (`crate::holder_launch::compat::Verdict`). Reported
    /// beside the other components but kept out of the aggregate verdict: each host is
    /// served, and a degraded report could drive a restart that cuts its turns.
    held_settings: Option<String>,
    plugin_fallbacks: std::collections::BTreeMap<&'static str, String>,
    host_errors: std::collections::BTreeMap<String, (String, HarnessCause)>,
    pi_billing_kept_folders: Option<usize>,
    released_pi_heads: Option<Vec<String>>,
    sessions: std::collections::BTreeMap<String, Value>,
    session_events: Option<Weak<crate::session_events::Publisher>>,
    fact_events: Vec<Arc<crate::fact_events::Publisher>>,
    late_results: Weak<<crate::management::SharedLedger as std::ops::Deref>::Target>,
}

pub struct Health {
    control: AtomicBool,
    pub(crate) bus: Arc<bus::Reachability>,
    readiness: RwLock<Readiness>,
    /// The store whose writer fence [`Health::check_lease`] reads. Weak, so health never
    /// keeps the store, and with it the writer lease, alive.
    lease_store: RwLock<Weak<SqliteStore>>,
    runner: RwLock<Weak<crate::runner::Runner>>,
    opencode2: RwLock<Weak<crate::opencode2::Opencode2Host>>,
    loaders: RwLock<Vec<Weak<crate::plugin_swap::Reports>>>,
}

impl Default for Health {
    fn default() -> Self {
        Self {
            control: AtomicBool::new(false),
            bus: Arc::default(),
            readiness: RwLock::new(Readiness {
                high_water: None,
                agent_streams: Weak::new(),
                stream_discard: Weak::new(),
                bring_back: Weak::new(),
                store: Some("store not opened".into()),
                catalog: None,
                lease: Some("writer lease not acquired".into()),
                settings: None,
                settings_cause: None,
                settings_summary: String::new(),
                settings_warnings: Vec::new(),
                missing_daemon_ops: Vec::new(),
                vault_relay: None,
                vault_relay_recovered: false,
                migration: Some("ledger migrations not ready".into()),
                host: None,
                host_cause: None,
                host_summary: HOST_NOT_READY,
                observation: None,
                preflight: None,
                preflight_cause: None,
                preflight_summary: String::new(),
                restore_retention: None,
                personal_store: None,
                personal_replaced_stores: [0; 2],
                personal_runner: Weak::new(),
                personal_late_results: Weak::new(),
                routing_outbox: None,
                held_settings: None,
                plugin_fallbacks: Default::default(),
                host_errors: Default::default(),
                pi_billing_kept_folders: None,
                released_pi_heads: None,
                sessions: Default::default(),
                session_events: None,
                fact_events: Vec::new(),
                late_results: Weak::new(),
            }),
            lease_store: RwLock::new(Weak::new()),
            runner: RwLock::new(Weak::new()),
            opencode2: RwLock::new(Weak::new()),
            loaders: RwLock::default(),
        }
    }
}

impl crate::session_events::Registry for Health {
    fn session_events(&self, publisher: &Arc<crate::session_events::Publisher>) {
        Health::session_events(self, publisher)
    }
}

impl Health {
    pub(crate) fn personal_runner(
        &self,
        runner: &Arc<crate::runner::Runner>,
        ledger: &crate::management::SharedLedger,
    ) {
        let mut readiness = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        readiness.personal_runner = Arc::downgrade(runner);
        readiness.personal_late_results = Arc::downgrade(ledger);
    }

    pub(crate) fn personal_store(&self, error: String) {
        let mut readiness = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        tracing::warn!(target: "personal", reason = %error, "personal chats are unavailable");
        readiness.personal_store = Some(error);
    }

    pub(crate) fn personal_replaced_stores(&self, harness: &str, count: usize) {
        let which = match harness {
            "opencode2" => 0,
            "pi" => 1,
            _ => return,
        };
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .personal_replaced_stores[which] = count;
    }

    pub(crate) fn plugin_fallbacks(&self, notes: std::collections::BTreeMap<&'static str, String>) {
        self.readiness.write().unwrap().plugin_fallbacks = notes;
    }

    pub(crate) fn daemon_features(&self, missing_ops: Vec<&'static str>) {
        self.readiness.write().unwrap().missing_daemon_ops = missing_ops;
    }

    pub(crate) fn loader_reports(&self, reports: &Arc<crate::plugin_swap::Reports>) {
        if reports.enabled() {
            self.loaders.write().unwrap().push(Arc::downgrade(reports));
        }
    }
    pub(crate) fn opencode2(&self, host: &Arc<crate::opencode2::Opencode2Host>) {
        *self.opencode2.write().unwrap_or_else(|p| p.into_inner()) = Arc::downgrade(host);
    }

    pub(crate) fn runner(&self, runner: &Arc<crate::runner::Runner>) {
        *self.runner.write().unwrap_or_else(|p| p.into_inner()) = Arc::downgrade(runner);
    }
    pub fn high_water(&self, metrics: Value) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .high_water = Some(metrics);
    }
    pub(crate) fn agent_streams(&self, producer: &crate::agent_streams::Producer) {
        let mut readiness = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        readiness.agent_streams = Arc::downgrade(&producer.stopped);
        readiness.stream_discard = producer
            .discard
            .as_ref()
            .map_or_else(Weak::new, |service| Arc::downgrade(&service.warning));
        readiness.bring_back = producer
            .bring_back
            .as_ref()
            .map_or_else(Weak::new, |service| Arc::downgrade(&service.status));
    }
    pub fn session_events(&self, publisher: &std::sync::Arc<crate::session_events::Publisher>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .session_events = Some(std::sync::Arc::downgrade(publisher));
    }
    pub(crate) fn fact_events(&self, publisher: Arc<crate::fact_events::Publisher>) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .fact_events
            .push(publisher);
    }
    pub(crate) fn late_results(&self, ledger: &crate::management::SharedLedger) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .late_results = Arc::downgrade(ledger);
    }
    pub fn session_for(&self, caller: &str, facts: Value) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        if !r.sessions.contains_key(caller) {
            tracing::info!(target: "host", reason = "host_start", "harness host session started");
        }
        r.sessions.insert(caller.into(), facts);
    }
    pub fn session_closed(&self, caller: &str) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        if r.sessions.remove(caller).is_some() {
            tracing::info!(target: "host", reason = "host_stop", "harness host session stopped");
        }
    }
    pub fn connected(&self, connected: bool) {
        let old = self.control.swap(connected, Ordering::Relaxed);
        crate::logging::transition("control", old, connected);
    }
    pub fn storage(&self, error: Option<String>) {
        let mut readiness = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("store", &readiness.store, &error);
        readiness.store = error.clone();
        readiness.lease = error.clone();
        readiness.migration = error;
    }
    pub fn lease(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("lease", &r.lease, &error);
        r.lease = error;
    }
    /// Have [`Health::check_lease`] read `store`'s writer fence.
    pub fn watch_lease(&self, store: &Arc<SqliteStore>) {
        *self.lease_store.write().unwrap_or_else(|p| p.into_inner()) = Arc::downgrade(store);
    }
    /// Bring the `lease` component up to date: whether this process still holds the
    /// store's writer fence. Called as a health report is built, so there is no timer.
    ///
    /// The fence is the epoch a writer stamps into the database on its first fenced write
    /// (`cortexkit-store`'s `cortexkit_fence` table). A newer writer that took the lease
    /// stamps a higher epoch, and every fenced write this process makes is refused from
    /// then on. The read runs on one of the store's read connections, so it waits on
    /// neither the writer nor the ledger, and it is bounded by
    /// [`LEASE_CHECK_DEADLINE`]. A write that fails for any other reason returns its
    /// error to the operation that made it.
    pub async fn check_lease(&self) {
        let Some(store) = self
            .lease_store
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
        else {
            return;
        };
        let damage = self
            .runner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .map(|runner| runner.database_damage());
        if damage.as_ref().is_some_and(|damage| damage.detected()) {
            return;
        }
        self.lease(lease_reason(store, damage).await);
    }
    /// Record why the backup catalog could not be written, or `None` when it holds the
    /// pinned bytes.
    ///
    /// Logged like any other component failure and exposed in the component detail, but
    /// never part of the aggregate verdict: the module is serving, and what a failed
    /// write costs is a backup that will not contain the store.
    pub fn engram_catalog(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("engram_catalog", &r.catalog, &error);
        r.catalog = error;
    }
    pub(crate) fn host(&self, error: Option<String>, cause: Option<HarnessCause>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("host_readiness", &r.host, &error);
        r.host_cause = error.as_ref().and(cause);
        r.host = error;
        r.host_summary = HOST_NOT_READY;
    }
    pub(crate) fn host_for(&self, caller: &str, error: Option<String>, cause: HarnessCause) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change(
            "host_readiness",
            &r.host_errors.get(caller).map(|(reason, _)| reason.clone()),
            &error,
        );
        if let Some(error) = error {
            r.host_errors.insert(caller.to_owned(), (error, cause));
        } else {
            r.host_errors.remove(caller);
        }
        (r.host, r.host_cause) = r
            .host_errors
            .values()
            .next()
            .map(|(reason, cause)| (Some(reason.clone()), Some(cause.clone())))
            .unwrap_or_default();
        r.host_summary = match r.host_errors.keys().next().map(String::as_str) {
            Some(crate::opencode2::HARNESS) => "An OpenCode server isn't ready",
            Some(caller) if caller.starts_with("pi") => "A Pi host isn't ready",
            Some(caller) if caller.starts_with("claude-code") => "Claude Code isn't ready",
            _ => HOST_NOT_READY,
        };
    }
    /// Name the listed Pi heads that aren't started because their chat was released. That is
    /// what the chat's owner asked for, so it is stated here and never degrades the module.
    /// Answers whether the heads changed.
    #[cfg(any(unix, windows))]
    pub(crate) fn released_pi_heads(&self, names: Vec<String>) -> bool {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        let names = Some(names);
        let changed = r.released_pi_heads != names;
        r.released_pi_heads = names;
        changed
    }
    #[cfg(any(unix, windows))]
    pub(crate) fn pi_billing(&self, kept: usize, error: Option<String>, cause: HarnessCause) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .pi_billing_kept_folders = Some(kept);
        self.host_for("pi_billing", error, cause);
    }
    /// What [`Self::host_for`] names wrong with host `caller` now.
    #[cfg(test)]
    pub(crate) fn host_error(&self, caller: &str) -> Option<String> {
        self.readiness
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .host_errors
            .get(caller)
            .map(|(reason, _)| reason.clone())
    }
    pub fn observation(&self, error: Option<String>) {
        // Loss is cumulative for a launch; later successful delivery cannot repair missing events.
        if error.is_some() {
            let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
            log_error_change("observation_quality", &r.observation, &error);
            r.observation = error;
        }
    }
    /// Record why the start can't go on, `reason` for operators and `summary` for a person.
    /// A held start serves nothing, so this leads the reported reasons.
    pub(crate) fn held(&self, reason: String, summary: String, cause: HarnessCause) {
        self.set_preflight(Some(reason), summary, Some(cause));
    }
    /// The start goes on: its preflight passed, or the step that failed worked.
    pub(crate) fn preflight_passed(&self) {
        self.set_preflight(None, String::new(), None);
    }
    fn set_preflight(&self, reason: Option<String>, summary: String, cause: Option<HarnessCause>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("preflight", &r.preflight, &reason);
        r.preflight = reason;
        r.preflight_cause = cause;
        r.preflight_summary = summary;
    }
    /// Hold the start's preflight until its module secrets are read. Every start passes
    /// through this for a few milliseconds, so it changes readiness without the failure
    /// warning; the secrets reader warns on its own when the wait lasts.
    pub(crate) fn preflight_waiting(&self, sentence: &str, cause: HarnessCause) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        crate::logging::transition("preflight", r.preflight.is_none(), false);
        r.preflight = Some(sentence.to_owned());
        r.preflight_cause = Some(cause);
        r.preflight_summary = sentence.to_owned();
    }
    pub fn restore_retention(&self, reason: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("restore_retention", &r.restore_retention, &reason);
        r.restore_retention = reason;
    }
    /// Record the routing outbox's parked observations (`Some` naming them) or that none
    /// is parked (`None`).
    pub(crate) fn routing_outbox(&self, error: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("routing_outbox", &r.routing_outbox, &error);
        r.routing_outbox = error;
    }
    pub(crate) fn settings(
        &self,
        error: Option<String>,
        summary: impl Into<String>,
        warnings: Vec<String>,
        cause: Option<HarnessCause>,
    ) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        log_error_change("settings", &r.settings, &error);
        r.settings = error;
        r.settings_cause = cause;
        r.settings_summary = summary.into();
        r.settings_warnings = warnings;
    }

    pub(crate) fn vault_relay_unavailable(&self, reason: String) {
        self.readiness
            .write()
            .unwrap_or_else(|p| p.into_inner())
            .vault_relay = Some(reason);
    }

    pub(crate) fn vault_relay_recovered(&self) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        r.vault_relay = None;
        r.vault_relay_recovered = true;
    }
    /// Record the held hosts adopted with settings this build wouldn't launch them with
    /// (`Some` naming each and what differs), or that there is none (`None`).
    pub(crate) fn held_settings(&self, flagged: Option<String>) {
        let mut r = self.readiness.write().unwrap_or_else(|p| p.into_inner());
        // Not a failure: the start names each flagged host in its own log line.
        r.held_settings = flagged;
    }
    pub fn report(&self) -> (HealthStatus, Option<String>, Value) {
        let report = self.health_report();
        (
            report.status,
            report.detail,
            report.metrics.unwrap_or_default(),
        )
    }

    pub(crate) fn health_report(&self) -> HealthReport {
        self.report_with_cause().0
    }

    pub(crate) fn report_with_cause(&self) -> (HealthReport, Option<HarnessCause>) {
        let loaders: Vec<_> = self
            .loaders
            .read()
            .unwrap()
            .iter()
            .filter_map(Weak::upgrade)
            .map(|loader| loader.health())
            .collect();
        let loader_failure = loaders
            .iter()
            .flat_map(|(errors, _)| errors)
            .next()
            .cloned();
        let runner = self
            .runner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade();
        // A busy SQLite reader must not hold the readiness lock open while waiting.
        let placement_live_runs = runner
            .as_ref()
            .and_then(|runner| runner.placement_live_runs());
        let archive_space = runner
            .as_ref()
            .and_then(|runner| runner.sealed_history_space_warning())
            .map(str::to_owned);
        let sealing = runner.as_ref().and_then(|runner| runner.sealing_so_far());
        let r = self.readiness.read().unwrap_or_else(|p| p.into_inner());
        let control = (!self.control.load(Ordering::Relaxed))
            .then_some("daemon control disconnected".to_string());
        let daemon_features = (!r.missing_daemon_ops.is_empty())
            .then(|| format!("missing daemon ops: {}", r.missing_daemon_ops.join(", ")));
        let (billing, billing_summary, billing_cause) = self
            .runner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .and_then(|runner| runner.billing_health_facts())
            .map(|(detail, summary, fact)| (Some(detail), summary, Some(billing_cause(fact))))
            .unwrap_or_default();
        // Runs a held host has gone quiet on: kept open for the host to end, so named here.
        let (held_runs, held_chats) = self
            .runner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .and_then(|runner| runner.held_stall_health())
            .map(|(detail, chats)| (Some(detail), chats))
            .unwrap_or_default();
        // Sessions of a restored store still gated because their held host's history
        // couldn't be read.
        let (restored, restored_chats) = self
            .runner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .and_then(|runner| runner.restore_unreadable_health())
            .map(|(detail, chats)| (Some(detail), Some(chats as u64)))
            .unwrap_or_default();
        let (sessions_refusing_steps, refusing_steps) = self
            .runner
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .map(|runner| runner.refusing_steps_health())
            .unwrap_or_default();
        let sign_in = self
            .opencode2
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .and_then(|host| host.sign_in_health_reason());
        // Moved sessions whose rows file disagrees with the server: each stays un-taken
        // until an operator replaces or removes the file.
        let (moved_rows, moved_chats) = self
            .opencode2
            .read()
            .unwrap_or_else(|p| p.into_inner())
            .upgrade()
            .and_then(|host| host.moved_rows_health())
            .map(|(detail, chats)| (Some(detail), Some(chats as u64)))
            .unwrap_or_default();
        let bus_unreachable_age_ms = self.bus.age_ms();
        let bus = bus_unreachable_age_ms
            .filter(|age| *age >= bus::UNREACHABLE_AFTER_MS)
            .map(|_| "bus_unreachable".to_owned());
        use HarnessCause as Cause;
        let store_damaged = runner
            .as_ref()
            .is_some_and(|runner| runner.database_damage().detected());
        let runtime_damage = store_damaged.then(|| crate::runner::STORE_DAMAGED.to_owned());
        let (detail, summary, cause) = [
            (
                &runtime_damage,
                crate::runner::STORE_DAMAGED,
                Some(Cause::DatabaseDamaged),
            ),
            // The store and lease stay unopened when settings are refused.
            (
                &r.settings,
                r.settings_summary.as_str(),
                r.settings_cause.clone(),
            ),
            (
                &r.preflight,
                r.preflight_summary.as_str(),
                r.preflight_cause.clone(),
            ),
            (
                &r.restore_retention,
                "The runner couldn't check what to keep after restoring its data",
                None,
            ),
            (
                &r.store,
                "The runner's session store isn't ready",
                Some(Cause::DataNotOpen),
            ),
            (
                &r.lease,
                "The runner can't write to its session store",
                Some(Cause::DataNotOpen),
            ),
            (
                &r.migration,
                "The runner's session store upgrade hasn't finished",
                Some(Cause::DataNotOpen),
            ),
            (
                &control,
                "The runner isn't connected to the daemon",
                Some(Cause::ServiceNotConnected),
            ),
            (
                &daemon_features,
                "The daemon doesn't support all the operations the runner needs",
                Some(Cause::ServiceTooOld),
            ),
            (&r.host, r.host_summary, r.host_cause.clone()),
            (
                &r.personal_store,
                r.personal_store.as_deref().unwrap_or_default(),
                None,
            ),
            (
                &r.observation,
                "Some activity from the harness wasn't recorded",
                Some(Cause::EventsNotKept),
            ),
            (&billing, billing_summary, billing_cause),
            (
                &held_runs,
                "A host stopped reporting progress on one or more runs",
                (held_chats > 0).then_some(Cause::ProgramSilent {
                    program: None,
                    chats: held_chats as u64,
                }),
            ),
            (
                &restored,
                "Some restored sessions are blocked because their history couldn't be read",
                Some(Cause::RestoredChatsUnread {
                    chats: restored_chats,
                }),
            ),
            (
                &moved_rows,
                "Some moved OpenCode sessions couldn't be opened because their histories disagree",
                Some(Cause::MovedChatsDiffer { chats: moved_chats }),
            ),
            (
                &sign_in,
                "OpenCode couldn't sign in to a provider",
                Some(Cause::LoginPartFailed {
                    program: Thing("opencode"),
                    provider: None,
                }),
            ),
            (
                &loader_failure,
                "A harness plugin couldn't be loaded",
                Some(Cause::ExtensionNotLoaded { program: None }),
            ),
            (
                &r.routing_outbox,
                "Some account updates are waiting for the routing service",
                Some(Cause::UsageReportsWait),
            ),
            (
                &bus,
                "The runner can't reach the event bus",
                Some(Cause::BusNotReachable),
            ),
            (
                &refusing_steps,
                "Some sessions have repeatedly refused new steps",
                Some(Cause::StepsRefused {
                    chats: Some(sessions_refusing_steps as u64),
                }),
            ),
            (&archive_space, "Closed messages aren't being sealed", None),
        ]
        .into_iter()
        .find_map(|(reason, summary, cause)| {
            reason
                .as_ref()
                .map(|reason| (Some(reason.clone()), Some(summary.to_owned()), cause))
        })
        .unwrap_or_default();
        // Nothing here can go on without its database, and only a person can bring it back.
        let damaged = store_damaged
            || (r.preflight.is_some() && r.preflight_cause == Some(Cause::DatabaseDamaged));
        let status = if damaged {
            HealthStatus::Failing
        } else if detail.is_some() {
            HealthStatus::Degraded
        } else {
            HealthStatus::Ok
        };
        let component = |error: &Option<String>| json!({"ready":error.is_none(), "reason":error});
        // Report the reason separately from the aggregate so operators can see
        // which independent component needs repair without expanding every metric.
        // Keep the retired scan_cache, bridge_handshake and observations fields in
        // the reply with their existing values for health readers.
        let mut metrics = json!({"reason":detail,"components":{
            "store":component(&runtime_damage.or_else(|| r.store.clone())),"lease":component(&r.lease),
            "settings":{"ready":r.settings.is_none(),"reason":r.settings,"warnings":r.settings_warnings},
            "migration":component(&r.migration),
            "preflight":component(&r.preflight),
            "restore_retention":component(&r.restore_retention),
            "engram_catalog":component(&r.catalog),
            "scan_cache":component(&None),
            "high_water":r.high_water,
            "control":component(&control),
            "daemon_features":{"ready":daemon_features.is_none(),"reason":daemon_features,"missing_ops":r.missing_daemon_ops},
            "bus":component(&bus),
            "host_readiness":component(&r.host),"bridge_handshake":component(&None),
            "observation_quality":component(&r.observation),
            "routing_outbox":component(&r.routing_outbox),
            "vault_relay":if r.vault_relay_recovered && r.vault_relay.is_none() {
                json!({"ready":true, "reason":null, "warning":"Hosts started without the vault relay need another launch for vault access."})
            } else {
                component(&r.vault_relay)
            },
            "held_settings":component(&r.held_settings),
            "opencode_billing":component(&billing),
            "held_runs":component(&held_runs),
            "refusing_steps":component(&refusing_steps),
            "opencode_sign_in":component(&sign_in),
            "moved_rows":component(&moved_rows),
            "sealed_history":component(&archive_space),
        },"sessions":r.sessions,"observations":0,
            "bus_unreachable_age_ms":bus_unreachable_age_ms});
        if let Some(sealing) = sealing {
            metrics["components"]["sealed_history"]["chats"] = json!({
                "total": sealing.chats,
                "waiting": sealing.waiting,
                "refused": sealing.refused,
            });
        }
        if r.personal_store.is_some() {
            metrics["components"]["personal_store"] = component(&r.personal_store);
        }
        if let Some(runner) = r.personal_runner.upgrade() {
            let mut store = component(&r.personal_store);
            let replaced = r.personal_replaced_stores.iter().sum::<usize>();
            if replaced > 0 {
                store["deletion_sweep"] = json!({
                    "reason": "store_may_have_been_replaced",
                    "stores": replaced,
                    "message": "Missing chats were left alone because an app store may have been replaced or restored."
                });
            }
            store["recovery"] = runner.recovery_status();
            if let Some(ledger) = r.personal_late_results.upgrade() {
                store["late_results"] = crate::native_tools::late_stream_snapshot(&ledger);
            }
            metrics["components"]["personal_store"] = store;
        }
        // A bundled fallback still works; it must not drive a restart.
        for (name, reason) in &r.plugin_fallbacks {
            metrics["components"][*name] = json!({"ready":true,"reason":reason});
        }
        if let Some(stopped) = r.agent_streams.upgrade() {
            let reason = stopped.lock().unwrap_or_else(|p| p.into_inner());
            metrics["components"]["agent_streams"] = component(&reason);
        }
        if let Some(warning) = r.stream_discard.upgrade() {
            let reason = warning.lock().unwrap_or_else(|p| p.into_inner());
            metrics["components"]["agent_stream_discard"] = component(&reason);
        }
        if let Some(status) = r.bring_back.upgrade() {
            let status = status.lock().unwrap_or_else(|p| p.into_inner());
            let mut chats = component(&status.failed);
            chats["chats"] = status.chats.clone();
            metrics["components"]["chats_from_backup"] = chats;
        }
        if !loaders.is_empty() {
            metrics["components"]["plugin_loaders"] = json!({"ready":loader_failure.is_none(),
                "reason":loader_failure, "reports":loaders.iter().flat_map(|(_, reports)| reports.as_array().into_iter().flatten()).collect::<Vec<_>>()});
        }
        metrics["sessions_refusing_steps"] = json!(sessions_refusing_steps);
        metrics["host_orphans"] = json!(thalamus_harness::process_identity::recovery_snapshot());
        // Every host named degraded, by its name: the reason above names only the first.
        metrics["host_errors"] = json!(r
            .host_errors
            .iter()
            .map(|(caller, (reason, _))| (caller, reason))
            .collect::<std::collections::BTreeMap<_, _>>());
        if let Some(kept) = r.pi_billing_kept_folders {
            metrics["pi_billing_kept_folders"] = json!(kept);
        }
        #[cfg(any(unix, windows))]
        if let Some(names) = r
            .released_pi_heads
            .as_ref()
            .filter(|names| !names.is_empty())
        {
            metrics["released_pi_heads"] = names
                .iter()
                .map(|name| (name.clone(), json!(crate::pi_hosted::released::hint(name))))
                .collect::<serde_json::Map<_, _>>()
                .into();
        }
        if let Some(runner) = runner {
            metrics["recovery"] = runner.recovery_status();
            metrics["placement_live_runs"] = serde_json::json!(placement_live_runs);
            metrics["host_drains"] = runner.host_drain_health();
            metrics["carry_containment"] = json!(runner.carry_containment());
            metrics["message_numbers_differ"] = json!(runner.message_numbers_differ());
            metrics["block_order_mismatches"] = json!(runner.block_order_mismatches());
            if runner.block_order_on(crate::runner::host::PI) {
                metrics["block_order_display_end_timeouts"] =
                    json!(runner.block_order_display_end_timeouts());
            }
            metrics["hook_times"] = runner.hook_times();
            metrics["numbers_unfillable"] = json!(runner.numbers_unfillable());
            metrics["number_fill_page_fallbacks"] = json!(runner.number_fill_page_fallbacks());
            metrics["message_numbers_refilled"] = json!(runner.message_numbers_refilled());
            metrics["read_refusals"] = runner.read_refusals();
            metrics["dropped_applied_views"] = json!(runner
                .compaction()
                .map_or(0, |c| c.sessions.dropped_applied_views()));
            // Applied views a host couldn't render whole, served without one part's
            // replaces (compaction contract W6.6a).
            metrics["views_with_skipped_edits"] = json!(runner
                .compaction()
                .map_or(0, |c| c.sessions.views_with_skipped_edits()));
            if let Some(payer) = runner.payer() {
                metrics["payer"] = payer.health_detail();
            }
            if let Some(relay) = runner.routing_relay_snapshot() {
                metrics["routing_relay"] = relay;
            }
        }
        if let Some(publisher) = r.session_events.as_ref().and_then(Weak::upgrade) {
            metrics["components"]["session_events"] = publisher.snapshot();
        }
        if let Some(ledger) = r.late_results.upgrade() {
            metrics["components"]["late_results"] =
                crate::native_tools::late_stream_snapshot(&ledger);
        }
        for publisher in &r.fact_events {
            metrics["components"][publisher.kind()] = publisher.snapshot();
        }
        let report = HealthReport {
            status,
            detail,
            metrics: Some(metrics),
            ..HealthReport::ok()
        }
        .with_summary(summary);
        (report, cause)
    }
}

fn billing_cause(fact: crate::runner::billing::BillingHealth) -> HarnessCause {
    use crate::runner::billing::BillingHealth;
    match fact {
        BillingHealth::WorkersStoreClosed => HarnessCause::UsageRecordsClosed {
            program: Some(Thing("opencode")),
        },
        BillingHealth::HostCleanup => HarnessCause::CleanupWaits { program: None },
        BillingHealth::OpenCodeCleanup => HarnessCause::CleanupWaits {
            program: Some(Thing("opencode")),
        },
    }
}

/// Why this process no longer holds `store`'s writer fence, or `None` while it does.
async fn lease_reason(
    store: Arc<SqliteStore>,
    damage: Option<crate::runner::store::DatabaseDamage>,
) -> Option<String> {
    let held = store.epoch();
    let read = tokio::task::spawn_blocking(move || {
        store.with_read(|connection| {
            // The fence table is created by the first fenced write; until then no writer,
            // this one or a newer one, has claimed the store.
            let claimed: bool = connection.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'cortexkit_fence')",
                [],
                |row| row.get(0),
            )?;
            if !claimed {
                return Ok(0);
            }
            connection.query_row(
                "SELECT COALESCE((SELECT epoch FROM cortexkit_fence WHERE id = 0), 0)",
                [],
                |row| row.get::<_, i64>(0),
            )
        }).inspect_err(|error| {
            if let Some(damage) = &damage {
                damage.observe(error);
            }
        })
    });
    match tokio::time::timeout(LEASE_CHECK_DEADLINE, read).await {
        Ok(Ok(Ok(stamped))) if u64::try_from(stamped).is_ok_and(|stamped| stamped <= held) => None,
        Ok(Ok(Ok(stamped))) => Some(format!(
            "writer lease lost: the store is fenced at epoch {stamped}, this process holds {held}"
        )),
        Ok(Ok(Err(error))) => Some(format!("writer lease unknown: {error}")),
        Ok(Err(error)) => Some(format!("writer lease unknown: {error}")),
        Err(_) => Some("writer lease unknown: the fence read timed out".into()),
    }
}

fn log_error_change(component: &'static str, old: &Option<String>, new: &Option<String>) {
    crate::logging::transition(component, old.is_none(), new.is_none());
    if old != new && new.is_some() {
        // Storage and host errors can include paths, arguments and captured child output.
        tracing::warn!(target: "health", component, reason = "component_unavailable", "harness component failed");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bus_health(started: tokio::time::Instant) -> Health {
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.bus.start(started);
        health
    }

    #[tokio::test(start_paused = true)]
    async fn bus_outage_degrades_at_sixty_seconds_from_module_start() {
        let started = tokio::time::Instant::now();
        tokio::time::advance(Duration::from_secs(20)).await;
        let health = bus_health(started);
        tokio::time::advance(Duration::from_millis(39_999)).await;
        let (status, detail, metrics) = health.report();
        assert_eq!((status, detail), (HealthStatus::Ok, None));
        assert_eq!(metrics["bus_unreachable_age_ms"], 59_999);

        tokio::time::advance(Duration::from_millis(1)).await;
        let (status, detail, metrics) = health.report();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(detail.as_deref(), Some("bus_unreachable"));
        assert_eq!(metrics["bus_unreachable_age_ms"], 60_000);
        assert_eq!(
            health.report_with_cause().1,
            Some(HarnessCause::BusNotReachable)
        );
    }

    #[tokio::test(start_paused = true)]
    async fn bus_sdk_reconnect_clears_degradation_and_age() {
        use cortexkit_bus_client::ConnectionState;
        let health = bus_health(tokio::time::Instant::now());
        let (tx, rx) = tokio::sync::watch::channel(ConnectionState::Connected);
        health.bus.connected(rx);
        assert_eq!(health.report().2["bus_unreachable_age_ms"], Value::Null);

        tx.send_replace(ConnectionState::Reconnecting {
            since_unix_ms: crate::now().0.saturating_sub(60_000),
        });
        let (status, detail, metrics) = health.report();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(detail.as_deref(), Some("bus_unreachable"));
        assert!(metrics["bus_unreachable_age_ms"].as_u64().unwrap() >= 60_000);

        tx.send_replace(ConnectionState::Connected);
        let (status, detail, metrics) = health.report();
        assert_eq!((status, detail), (HealthStatus::Ok, None));
        assert_eq!(metrics["bus_unreachable_age_ms"], Value::Null);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_outage_age_survives_rebuilding_a_client_that_lost_its_connection() {
        use cortexkit_bus_client::ConnectionState;
        let health = bus_health(tokio::time::Instant::now());
        let (tx, rx) = tokio::sync::watch::channel(ConnectionState::Connected);
        health.bus.connected(rx);
        tx.send_replace(ConnectionState::Reconnecting {
            since_unix_ms: crate::now().0,
        });
        let initial = health.report().2["bus_unreachable_age_ms"]
            .as_u64()
            .unwrap();
        tokio::time::advance(Duration::from_secs(55)).await;
        drop(tx);
        health.bus.detach_client();
        health.bus.dial_started();
        tokio::time::advance(Duration::from_secs(5)).await;
        health.bus.dial_started();
        let (status, detail, metrics) = health.report();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(detail.as_deref(), Some("bus_unreachable"));
        assert_eq!(metrics["bus_unreachable_age_ms"], 60_000 + initial);

        let (_tx, replacement) = tokio::sync::watch::channel(ConnectionState::Connected);
        health.bus.connected(replacement);
        assert_eq!(health.report().0, HealthStatus::Ok);
        assert_eq!(health.report().2["bus_unreachable_age_ms"], Value::Null);
    }

    #[tokio::test(start_paused = true)]
    async fn bus_idle_disconnect_without_an_sdk_outage_does_not_count() {
        let health = bus_health(tokio::time::Instant::now());
        let (tx, rx) =
            tokio::sync::watch::channel(cortexkit_bus_client::ConnectionState::Connected);
        health.bus.connected(rx);
        drop(tx);
        health.bus.detach_client();
        tokio::time::advance(Duration::from_secs(120)).await;
        let (status, detail, metrics) = health.report();
        assert_eq!((status, detail), (HealthStatus::Ok, None));
        assert_eq!(metrics["bus_unreachable_age_ms"], Value::Null);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_blocked_health_report_does_not_hold_up_control_frames() {
        use subc_protocol::{Flags, Frame, FrameType, Priority};
        use subc_transport::write_frame;

        let health = Arc::new(Health::default());
        let (held, locked) = tokio::sync::oneshot::channel();
        let (release, wait) = tokio::sync::oneshot::channel();
        let locker = tokio::task::spawn_blocking({
            let health = health.clone();
            move || {
                // Hold a lock taken only by report, not by check_lease.
                let _loaders = health.loaders.write().unwrap();
                held.send(()).unwrap();
                let _ = wait.blocking_recv();
            }
        });
        locked.await.unwrap();
        let (mut daemon, mut module) = tokio::io::duplex(4096);
        let (tx, mut rx) = tokio::sync::mpsc::channel(4);
        let serving =
            tokio::spawn(async move { crate::wire::serve(&mut module, &tx, health).await });
        let flags = Flags::new(false, Priority::Passive, false);
        let check = Frame::build(
            FrameType::Request,
            flags,
            0,
            0,
            1,
            br#"{"op":"health.check"}"#.to_vec(),
        )
        .unwrap();
        let ping = Frame::build(FrameType::Ping, flags, 0, 0, 2, vec![]).unwrap();
        write_frame(&mut daemon, &check).await.unwrap();
        write_frame(&mut daemon, &ping).await.unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv()).await;
        release.send(()).unwrap();
        locker.await.unwrap();
        let pong = result
            .expect("ping waited for a blocked health report")
            .unwrap();
        assert_eq!((pong.header.ty, pong.header.corr), (FrameType::Pong, 2));
        let answer = tokio::time::timeout(std::time::Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (answer.header.ty, answer.header.corr),
            (FrameType::Response, 1)
        );
        drop(daemon);
        serving.await.unwrap().unwrap();
    }

    fn carry_containment_is_informational(enabled: bool) {
        let fixture = crate::runner::stand_in::fixture();
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.runner(&fixture.runner);
        fixture.runner.set_carry_containment(enabled);
        let (status, detail, metrics) = health.report();
        assert_eq!(metrics["carry_containment"], json!(enabled));
        assert!(metrics["components"].get("carry_containment").is_none());
        assert_eq!(status, HealthStatus::Ok);
        assert_eq!(detail, None);
        println!(
            "health metrics: {}",
            json!({"carry_containment": metrics["carry_containment"]})
        );
    }

    #[tokio::test]
    async fn carry_containment_true_is_reported_without_degrading_health() {
        carry_containment_is_informational(true);
    }

    #[tokio::test]
    async fn carry_containment_false_is_reported_without_degrading_health() {
        carry_containment_is_informational(false);
    }

    #[tokio::test]
    async fn message_numbers_differ_is_reported_without_degrading_health() {
        let fixture = crate::runner::stand_in::fixture();
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.runner(&fixture.runner);
        let (status, detail, metrics) = health.report();
        assert_eq!(metrics["message_numbers_differ"], json!(0));
        assert_eq!(metrics["numbers_unfillable"], json!(0));
        assert_eq!(metrics["number_fill_page_fallbacks"], json!(0));
        assert_eq!(metrics["message_numbers_refilled"], json!(0));
        assert_eq!(metrics["dropped_applied_views"], json!(0));
        assert_eq!(metrics["views_with_skipped_edits"], json!(0));
        assert_eq!(
            metrics["read_refusals"],
            json!({"waiting": 0, "refused": {}, "index_mismatch_sessions": 0})
        );
        assert!(metrics["components"]
            .get("message_numbers_differ")
            .is_none());
        assert_eq!(status, HealthStatus::Ok);
        assert_eq!(detail, None);
    }

    #[tokio::test]
    async fn dropped_applied_views_are_reported_without_degrading_health() {
        let fixture = crate::runner::stand_in::fixture();
        let compaction = fixture.runner.compaction().unwrap();
        let stored = crate::neutral::store::Stored {
            views: std::sync::Arc::new(crate::neutral::views::Views {
                applied: Some(cortexkit_role_compaction::view::View::seal(7, vec![])),
                ..Default::default()
            }),
            ..Default::default()
        };
        compaction
            .sessions
            .store_for_test()
            .put("s1", &stored)
            .unwrap();
        compaction.sessions.drop_applied_view_for_test("s1").await;
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.runner(&fixture.runner);
        let (status, detail, metrics) = health.report();
        assert_eq!(metrics["dropped_applied_views"], json!(1));
        assert_eq!(status, HealthStatus::Ok);
        assert_eq!(detail, None);
    }

    /// An applied view a host couldn't render whole, served without one part's replaces,
    /// is counted, and a session whose skip names an older version than the one applied
    /// isn't.
    #[tokio::test]
    async fn views_with_skipped_edits_are_reported_without_degrading_health() {
        use crate::neutral::views::{RenderFallback, Views};
        let fixture = crate::runner::stand_in::fixture();
        let compaction = fixture.runner.compaction().unwrap();
        let views = |applied: u64, skipped: u64| crate::neutral::store::Stored {
            views: std::sync::Arc::new(Views {
                applied: Some(cortexkit_role_compaction::view::View::seal(applied, vec![])),
                render_fallback: Some(RenderFallback::Skip {
                    version: skipped,
                    mid: "m".into(),
                    part: "p".into(),
                }),
                ..Default::default()
            }),
            ..Default::default()
        };
        let store = compaction.sessions.store_for_test();
        store.put("s1", &views(7, 7)).unwrap();
        store.put("s2", &views(8, 7)).unwrap();
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.runner(&fixture.runner);
        let (status, detail, metrics) = health.report();
        assert_eq!(metrics["views_with_skipped_edits"], json!(1));
        assert_eq!(status, HealthStatus::Ok);
        assert_eq!(detail, None);
    }

    /// Health shows each host's hook times from the reports its requests sent, split by
    /// whether the request asked the module, and a slow hook doesn't degrade health.
    #[tokio::test]
    async fn hook_times_are_reported_per_host_without_degrading_health() {
        let fixture = crate::runner::stand_in::fixture();
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.runner(&fixture.runner);
        assert_eq!(health.report().2["hook_times"], json!({}));
        // As the OpenCode 2 plugin reports a request that asked, and one that did not.
        let asked = json!({"elapsed_ms": 900, "asked": {"must": "first", "bytes": 10}});
        let unasked = json!({"elapsed_ms": 1, "asked": {"bytes": 10, "unasked_at_ms": 5}});
        fixture
            .runner
            .note_hook_time(crate::opencode2::HARNESS, &asked);
        fixture
            .runner
            .note_hook_time(crate::opencode2::HARNESS, &unasked);
        // A Pi report has no `asked` member: every Pi request asks the module.
        fixture
            .runner
            .note_hook_time(crate::pi_head::HARNESS, &json!({"elapsed_ms": 30}));
        let (status, detail, metrics) = health.report();
        assert_eq!(
            metrics["hook_times"],
            json!({
                "opencode2": {
                    "requests": 2, "asked": 1,
                    "hook_ms": {"p50": 1, "p95": 900, "p99": 900},
                    "asked_hook_ms": {"p50": 900, "p95": 900, "p99": 900},
                    "unasked_hook_ms": {"p50": 1, "p95": 1, "p99": 1},
                },
                "pi": {
                    "requests": 1, "asked": 1,
                    "hook_ms": {"p50": 30, "p95": 30, "p99": 30},
                    "asked_hook_ms": {"p50": 30, "p95": 30, "p99": 30},
                },
            })
        );
        assert_eq!(status, HealthStatus::Ok);
        assert_eq!(detail, None);
    }

    #[test]
    fn health_separates_components_and_never_fails() {
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        assert_eq!(health.report().0, HealthStatus::Ok);
        assert_eq!(health.health_report().summary, None);
        health.host(
            Some("host 4: not ready".into()),
            Some(HarnessCause::ProgramNotReady { program: None }),
        );
        assert_eq!(health.report().0, HealthStatus::Degraded);
        assert!(health.report().1.unwrap().starts_with("host 4"));
        health.lease(Some("writer lease lost".into()));
        assert_eq!(health.report().1.as_deref(), Some("writer lease lost"));
        assert_eq!(
            health.report_with_cause().1,
            Some(HarnessCause::DataNotOpen)
        );
        assert_eq!(
            health.health_report().summary.as_deref(),
            Some("The runner can't write to its session store")
        );
        assert_eq!(health.report().2["components"]["store"]["ready"], true);
        assert_eq!(health.report().2["components"]["lease"]["ready"], false);
        health.lease(None);
        health.host(None, None);
        health.connected(false);
        assert_eq!(health.report().0, HealthStatus::Degraded);
        assert_eq!(
            health.report().1.as_deref(),
            Some("daemon control disconnected")
        );
        assert_eq!(
            health.report_with_cause().1,
            Some(HarnessCause::ServiceNotConnected)
        );
        health.storage(Some("schema ahead".into()));
        assert_eq!(health.report().1.as_deref(), Some("schema ahead"));
    }

    /// Parked routing observations degrade the module, naming how many and the oldest,
    /// and the module is healthy again once none is parked.
    #[test]
    fn parked_routing_observations_degrade_until_none_is_left() {
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        assert_eq!(
            health.report().2["components"]["routing_outbox"]["ready"],
            true
        );
        let parked = "2 routing observations parked; first a:1:attempt";
        health.routing_outbox(Some(parked.into()));
        let (status, reason, metrics) = health.report();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(reason.as_deref(), Some(parked));
        assert_eq!(
            health.report_with_cause().1,
            Some(HarnessCause::UsageReportsWait)
        );
        assert_eq!(
            metrics["components"]["routing_outbox"],
            json!({"ready":false,"reason":parked})
        );
        health.routing_outbox(None);
        assert_eq!(health.report().0, HealthStatus::Ok);
    }

    #[test]
    fn settings_warnings_and_unavailable_vault_are_visible_without_degrading() {
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.settings(
            None,
            "Settings aren't approved; the runner is using defaults",
            vec!["/pi/env/SHARED_DIR: user variable unused".into()],
            None,
        );
        health.vault_relay_unavailable("the folder's path is too long".into());
        let (status, _, metrics) = health.report();
        assert_eq!(status, HealthStatus::Ok);
        assert_eq!(
            metrics["components"]["settings"]["warnings"],
            json!(["/pi/env/SHARED_DIR: user variable unused"])
        );
        assert_eq!(
            metrics["components"]["vault_relay"],
            json!({"ready": false, "reason": "the folder's path is too long"})
        );
        assert!(metrics["components"].get("agent_streams").is_none());
    }

    /// Stamp `epoch` into the store's writer fence from a second connection, as a newer
    /// writer taking the lease would.
    fn stamp_fence(path: &std::path::Path, epoch: i64) {
        rusqlite::Connection::open(path)
            .unwrap()
            .execute(
                "UPDATE cortexkit_fence SET epoch = ?1 WHERE id = 0",
                [epoch],
            )
            .unwrap();
    }

    #[tokio::test]
    async fn health_report_reads_the_writer_fence_without_a_timer() {
        let path = crate::tests::scratch::scratch("lease-fence").join("store.db");
        // Opening the ledger runs the restart sweep, a fenced write that stamps this
        // process's epoch into the fence.
        let (store, _ledger) = crate::tests::open(&path);
        let held = i64::try_from(store.epoch()).unwrap();
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        health.watch_lease(&store);
        health.check_lease().await;
        assert_eq!(health.report().0, HealthStatus::Ok, "{:?}", health.report());
        assert_eq!(health.report().2["components"]["lease"]["ready"], true);

        // A newer writer stamps a higher epoch: the next report says the lease is gone.
        stamp_fence(&path, held + 1);
        health.check_lease().await;
        let (status, reason, metrics) = health.report();
        assert_eq!(status, HealthStatus::Degraded);
        assert_eq!(metrics["components"]["lease"]["ready"], false);
        assert!(
            reason
                .as_deref()
                .is_some_and(|r| r.starts_with("writer lease lost")),
            "{reason:?}"
        );

        // The fence back at this process's own epoch reports the lease held again.
        stamp_fence(&path, held);
        health.check_lease().await;
        assert_eq!(health.report().0, HealthStatus::Ok, "{:?}", health.report());
    }

    #[tokio::test]
    async fn a_dropped_store_leaves_the_lease_component_alone() {
        let path = crate::tests::scratch::scratch("lease-dropped").join("store.db");
        let health = Health::default();
        health.storage(None);
        health.connected(true);
        {
            let (store, _ledger) = crate::tests::open(&path);
            health.watch_lease(&store);
        }
        health.check_lease().await;
        assert_eq!(health.report().0, HealthStatus::Ok);
    }
}
