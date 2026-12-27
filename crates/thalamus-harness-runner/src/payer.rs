//! Payer records: who paid for each model request the module's sessions send, in a store
//! Astrocyte reads (`payer.db`). See the payer store section of `docs/data-model.md`
//! for the schema, admission and run attribution, and deletion rule.
//!
//! - **Sessions.** A session of a host listed in the user setting `payer.declare` is
//!   declared (`payer_session`) before its first request goes out: as soon as the runner
//!   write that records it with its host session (created, adopted or relaunched) has
//!   committed, before that write returns, and at start for every session that already
//!   exists, so a host added to the setting has its live sessions declared at the start
//!   that adds it.
//! - **Rows.** One `payer_record` per physical request that reached the provider. The
//!   Claude Code gateway reports each request it forwarded; OpenCode 2's and Pi's auth
//!   plugins report theirs through the routing accessor (`billing` reports). The runner
//!   takes both in its own store ([`crate::runner::store::payer_queue`]): OpenCode 2 and
//!   Pi `primary` reports wait there for the transcript row their reply became
//!   ([`matching`]), and every decided row waits in an outbox until [`run`] writes it here.
//!   So a restart loses nothing, and nothing here ever holds up a model request.
//! - **Deletion.** A finished session's rows go once Astrocyte's read watermark is past
//!   them by [`store::GRACE_MS`]. If the catalog confirms Astrocyte is not installed, the
//!   same grace period is measured against the clock.
use cortexkit_store::SqliteStore;
use serde_json::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};
use thalamus_high_water::HighWater;

pub mod matching;
pub mod report;
pub mod store;

/// How long a report waits in its session's queue for the transcript row its reply became
/// before it goes out as a leftover: the readers' quiet window, after which Astrocyte has
/// recorded the call without a payer anyway.
pub const WAIT_MS: u64 = 10 * 60 * 1000;

/// How often [`run`] looks for work no write woke it for: reports past [`WAIT_MS`], and
/// rows Astrocyte has read.
const TICK: Duration = Duration::from_secs(30);

/// How long one watermark answer serves.
const WATERMARK_REUSE_MS: u64 = 60_000;
const WATERMARK_BUDGET: Duration = Duration::from_secs(2);

/// Whether what was done at `last` is due again at `now`. A clock that was set back since then
/// says nothing about the time that passed, so it is due.
fn due_again(last: u64, now: u64) -> bool {
    now < last || now - last >= WATERMARK_REUSE_MS
}

/// How many outbox rows one payer-store transaction writes.
pub(crate) const BATCH: usize = 256;

/// The step feed's name for the host a runner harness name runs, the `harness` every payer
/// row carries; `None` for a harness whose requests the module doesn't see.
pub fn feed_name(harness: &str) -> Option<&'static str> {
    match harness {
        crate::runner::host::CLAUDE_CODE => Some(CLAUDE_CODE),
        crate::runner::host::ANTIGRAVITY => Some(ANTIGRAVITY),
        crate::runner::host::OPENCODE2 => Some("opencode"),
        crate::runner::host::PI => Some("pi"),
        _ => None,
    }
}

/// Claude Code's feed spelling is independent of the settings enum's spelling.
pub const CLAUDE_CODE: &str = "claude-code";
pub const ANTIGRAVITY: &str = crate::runner::host::ANTIGRAVITY;

/// The session owner a runner session record names, as the roots files spell it: the
/// attested module id, this module for a direct caller, and none for an unverified one.
pub fn owner_principal(owner: &Value) -> Option<String> {
    match serde_json::from_value::<subc_protocol::Principal>(owner["principal"].clone()).ok()? {
        subc_protocol::Principal::Reserved { module_id } => Some(module_id),
        subc_protocol::Principal::Direct => Some(crate::MODULE_ID.to_owned()),
        subc_protocol::Principal::Unverified => None,
    }
}

/// What the payer store knows of one runner session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Known {
    pub harness: &'static str,
    /// The host's own session id.
    pub session: String,
    pub owner: Option<String>,
    /// The session ended for good: its rows may go once Astrocyte has read them.
    pub done: bool,
    /// Its declaration is written with this owner.
    pub declared: bool,
}

/// What a runner session record says of its session's payer: read from the record as it is
/// written, and taken over into [`Payer::sessions`] once that write has committed.
pub(crate) struct Observed {
    harness: &'static str,
    /// The host's own session id. A host being relaunched has none until it is back.
    session: Option<String>,
    owner: Option<String>,
    done: bool,
}

impl Observed {
    /// `None` for a host whose requests the module doesn't see.
    pub(crate) fn of(record: &Value) -> Option<Self> {
        Some(Self {
            harness: record["harness"].as_str().and_then(feed_name)?,
            session: record["host"]["native_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_owned),
            owner: owner_principal(&record["owner"]),
            done: !record["expired_at"].is_null() || !record["ended_reason"].is_null(),
        })
    }

    pub(crate) fn session(&self) -> Option<&str> {
        self.session.as_deref()
    }

    /// This record, written after `earlier` in the same transaction: it keeps the host
    /// session `earlier` named when it names none itself.
    pub(crate) fn after(mut self, earlier: Option<Self>) -> Self {
        self.session = self
            .session
            .or_else(|| earlier.and_then(|earlier| earlier.session));
        self
    }

    fn apply(self, session_ref: &str, sessions: &mut HashMap<String, Known>) {
        // A session whose host is being relaunched keeps the id it had.
        let Some(session) = self
            .session
            .or_else(|| sessions.get(session_ref).map(|known| known.session.clone()))
        else {
            return;
        };
        let known = sessions.entry(session_ref.to_owned()).or_insert(Known {
            harness: self.harness,
            session: session.clone(),
            owner: self.owner.clone(),
            done: self.done,
            declared: false,
        });
        if known.session != session || known.owner != self.owner {
            known.declared = false;
        }
        known.session = session;
        known.owner = self.owner;
        known.done = self.done;
    }
}

/// A runner write's change to the known sessions, with their map locked across the write's
/// commit, so changes take effect in commit order. Dropped with a write that didn't commit,
/// it changes nothing.
pub(crate) struct Commit<'a> {
    sessions: MutexGuard<'a, HashMap<String, Known>>,
    session_ref: &'a str,
    observed: Observed,
}

impl Commit<'_> {
    /// Take the change over once the write has committed, and release the map. The caller
    /// then declares the session ([`Payer::declare_known`]).
    pub(crate) fn publish(mut self) {
        self.observed.apply(self.session_ref, &mut self.sessions);
    }
}

/// The payer store, open, with what the module knows of its sessions.
pub struct Payer {
    store: Arc<SqliteStore>,
    high_water: Arc<HighWater>,
    write_paid_credits: bool,
    pub sessions: Mutex<HashMap<String, Known>>,
    /// Held while a runner session's declaration is written, so of two writes that change
    /// its owner, the declaration of the later one is the one that stays.
    declaring: Mutex<()>,
    /// A runner write left rows in the outbox: [`run`] writes them once it commits.
    dirty: AtomicBool,
    wake: tokio::sync::Notify,
    astrocyte: Option<Arc<dyn crate::compaction::client::Transport>>,
    /// The last watermark answer: when it was asked, and what it said.
    watermark: tokio::sync::Mutex<(Option<u64>, Option<u64>)>,
    clock: Box<dyn Fn() -> u64 + Send + Sync>,
    mismatches: Mutex<(u64, Option<u64>)>,
    /// Rows left unwritten because their `attempt_id` already named another request
    /// ([`store::Reused`]): how many since the module started, and when the last one
    /// was. Kept in memory only, so a restart begins the count again at zero.
    attempt_ids_reused: Mutex<(u64, Option<u64>)>,
    /// Step events of OpenCode 2 and Pi sessions published without cache facts, by reason:
    /// no billing report matched yet, or a matched report with no usable `cache`.
    steps_without_cache: Mutex<(u64, u64)>,
    /// The hosts whose sessions are declared in the payer feed.
    declare: std::collections::BTreeSet<&'static str>,
}

/// Why a step event of a harness the payer matches went out without cache facts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MissingCache {
    /// No billing report had been matched to the row when the event was built.
    NoReportYet,
    /// A report was matched, and it carried no usable `cache`.
    ReportWithoutCache,
}

impl MissingCache {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::NoReportYet => "no_report_yet",
            Self::ReportWithoutCache => "report_without_cache",
        }
    }
}

impl Payer {
    #[cfg(any(test, feature = "test-seams"))]
    pub fn open_paid_credits_for_test(
        module_root: &std::path::Path,
        clock: Box<dyn Fn() -> u64 + Send + Sync>,
        declare: std::collections::BTreeSet<&'static str>,
    ) -> Result<Self, crate::Error> {
        let (store, high_water) = store::open_configured(&store::path(module_root), true)?;
        let mut payer = Self::with(store, high_water, None, clock, declare);
        payer.write_paid_credits = true;
        Ok(payer)
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn open(
        module_root: &std::path::Path,
        astrocyte: Option<Arc<dyn crate::compaction::client::Transport>>,
    ) -> Result<Arc<Self>, crate::Error> {
        Self::open_declaring(module_root, astrocyte, [CLAUDE_CODE].into())
    }

    /// Open the payer store and declare sessions from the listed feeds. `astrocyte`
    /// serves `watermark.get` on installations that have a Spending Tracker.
    pub fn open_declaring(
        module_root: &std::path::Path,
        astrocyte: Option<Arc<dyn crate::compaction::client::Transport>>,
        declare: std::collections::BTreeSet<&'static str>,
    ) -> Result<Arc<Self>, crate::Error> {
        let (store, high_water) = store::open(&store::path(module_root))?;
        Ok(Arc::new(Self::with(
            store,
            high_water,
            astrocyte,
            Box::new(thalamus_high_water::now_ms),
            declare,
        )))
    }

    pub fn with(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        astrocyte: Option<Arc<dyn crate::compaction::client::Transport>>,
        clock: Box<dyn Fn() -> u64 + Send + Sync>,
        declare: std::collections::BTreeSet<&'static str>,
    ) -> Self {
        Self {
            store,
            high_water,
            write_paid_credits: store::WRITE_PAID_CREDITS,
            sessions: Mutex::default(),
            declaring: Mutex::default(),
            dirty: AtomicBool::new(false),
            wake: tokio::sync::Notify::new(),
            astrocyte,
            watermark: tokio::sync::Mutex::new((None, None)),
            clock,
            mismatches: Mutex::new((0, None)),
            attempt_ids_reused: Mutex::new((0, None)),
            steps_without_cache: Mutex::new((0, 0)),
            declare,
        }
    }

    /// The wall clock the payer store's times are kept in.
    pub(crate) fn now(&self) -> u64 {
        (self.clock)()
    }

    #[cfg(any(test, feature = "test-seams"))]
    pub fn store(&self) -> &SqliteStore {
        &self.store
    }

    pub(crate) fn has_session_records(
        &self,
        harness: &str,
        native: &str,
    ) -> Result<bool, crate::Error> {
        Ok(self.store.with_read(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM payer_record WHERE harness=?1 AND session=?2)",
                rusqlite::params![harness, native],
                |row| row.get(0),
            )
        })?)
    }

    /// Record the clean stop in the restore check's sidecar.
    pub fn close(&self) -> Result<(), crate::Error> {
        Ok(self.high_water.close()?)
    }

    /// How many stored OpenCode 2 rows no queued report agreed with, since start.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn mismatches(&self) -> u64 {
        self.mismatches.lock().unwrap_or_else(|p| p.into_inner()).0
    }

    pub(crate) fn count_mismatch(&self) {
        let mut mismatches = self.mismatches.lock().unwrap_or_else(|p| p.into_inner());
        mismatches.0 += 1;
        mismatches.1 = Some(self.now());
    }

    /// Count one step event published without cache facts, by [`reason`](MissingCache).
    pub(crate) fn count_step_without_cache(&self, reason: MissingCache) {
        let mut counts = self
            .steps_without_cache
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        match reason {
            MissingCache::NoReportYet => counts.0 += 1,
            MissingCache::ReportWithoutCache => counts.1 += 1,
        }
    }

    pub fn health_detail(&self) -> Value {
        let mismatches = self.mismatches.lock().unwrap_or_else(|p| p.into_inner());
        let reused = self
            .attempt_ids_reused
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let steps = self
            .steps_without_cache
            .lock()
            .unwrap_or_else(|poison| poison.into_inner());
        serde_json::json!({
            "usage_mismatches": mismatches.0,
            "last_usage_mismatch_at_ms": mismatches.1,
            "attempt_ids_reused": reused.0,
            "last_attempt_id_reused_at_ms": reused.1,
            "steps_without_cache": {
                "no_report_yet": steps.0,
                "report_without_cache": steps.1,
            },
        })
    }

    /// A fork keeps its parent's owner, but has its own transcript identity. Only a
    /// declared parent can opt its child into Astrocyte's wait for payer rows. A Pi, Claude
    /// Code or Antigravity fork's session has no transcript at all, only the payer rows of its
    /// answers. Astrocyte learns whose work those rows are (the head's owner) only from the
    /// session's declaration, so it is declared whenever its head is known here.
    pub fn observe_fork(&self, fork: &crate::runner::fork::ForkRecord) {
        if let Err(error) = self.try_observe_fork(fork) {
            tracing::warn!(target: "payer", child = %fork.child, %error,
                "a fork's session could not be declared in the payer store");
        }
    }

    pub(crate) fn try_observe_fork(
        &self,
        fork: &crate::runner::fork::ForkRecord,
    ) -> Result<(), crate::Error> {
        let rows_only = crate::runner::fork::billed_by_rows(&fork.child);
        let harness = if crate::runner::fork::pi::is_fork_session(&fork.child) {
            "pi"
        } else if crate::runner::fork::claude_code::is_fork_session(&fork.child) {
            CLAUDE_CODE
        } else if crate::runner::fork::antigravity::is_fork_session(&fork.child) {
            ANTIGRAVITY
        } else {
            "opencode"
        };
        let Some(parent) = self
            .known(&fork.session_ref)
            .filter(|known| known.harness == harness)
        else {
            return Ok(());
        };
        let reference = fork.child.clone();
        let declare = {
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            let known = sessions.entry(reference.clone()).or_insert(Known {
                harness,
                session: fork.child.clone(),
                owner: parent.owner.clone(),
                done: false,
                declared: false,
            });
            if known.owner != parent.owner {
                known.owner = parent.owner.clone();
                known.declared = false;
            }
            known.done = fork.finished_at_ms.is_some() || fork.child_deleted;
            (parent.declared || rows_only) && !known.done && !known.declared
        };
        if !declare {
            return Ok(());
        }
        store::declare(
            &self.store,
            harness,
            &fork.child,
            parent.owner.as_deref(),
            self.now(),
        )?;
        if let Some(known) = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(&reference)
            .filter(|known| known.owner == parent.owner)
        {
            known.declared = true;
        }
        Ok(())
    }

    /// What is known of the runner session `session_ref`.
    pub fn known(&self, session_ref: &str) -> Option<Known> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
    }

    /// Whether the session `(harness, session)` is declared in the payer store.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn declared(&self, harness: &str, session: &str) -> bool {
        store::sessions(&self.store)
            .unwrap_or_default()
            .contains(&(harness.to_owned(), session.to_owned()))
    }

    /// How the newest payer row of host session `session` (`harness`) was paid, on
    /// `account` when one is named: a fork of that session bills as the session's own
    /// request would. `None` when it has no such row, or the store can't be read.
    pub(crate) fn head_billing(
        &self,
        harness: &str,
        session: &str,
        account: Option<&str>,
    ) -> Option<store::Billed> {
        match store::newest_billed(&self.store, harness, session, account) {
            Ok(billed) => billed,
            Err(error) => {
                tracing::warn!(target: "payer", %session, %error,
                    "a session's payer rows could not be read");
                None
            }
        }
    }

    /// Take in the runner's record of `session_ref` as it is stored, and declare the
    /// session when it needs it ([`Self::declare_known`]). `record` is the stored form of
    /// the session record. A write that changes the record goes through [`Self::commit`]
    /// instead, because it can still be rolled back.
    pub fn observe(&self, session_ref: &str, record: &Value) {
        if let Err(error) = self.try_observe(session_ref, record) {
            tracing::warn!(target: "payer", session = %session_ref, %error,
                "the session could not be declared in the payer store");
        }
    }

    pub(crate) fn try_observe(
        &self,
        session_ref: &str,
        record: &Value,
    ) -> Result<(), crate::Error> {
        let Some(observed) = Observed::of(record) else {
            return Ok(());
        };
        observed.apply(
            session_ref,
            &mut self.sessions.lock().unwrap_or_else(|p| p.into_inner()),
        );
        self.try_declare_known(session_ref)
    }

    /// Lock the known sessions for a runner write about to commit, which changed
    /// `session_ref` as `observed` says.
    pub(crate) fn commit<'a>(&'a self, session_ref: &'a str, observed: Observed) -> Commit<'a> {
        Commit {
            sessions: self.sessions.lock().unwrap_or_else(|p| p.into_inner()),
            session_ref,
            observed,
        }
    }

    /// Declare `session_ref` when it is live, its host is one the configuration declares,
    /// and it is not yet declared with its owner. The declaration is written before this
    /// returns, so a runner write that calls this after its commit lets no request of the
    /// session go out undeclared. A module that stops in between declares the session at
    /// its next start. A failed declaration is logged and fails nothing: the session's
    /// calls are then recorded without their payer, as they were before this store.
    pub(crate) fn declare_known(&self, session_ref: &str) {
        if let Err(error) = self.try_declare_known(session_ref) {
            tracing::warn!(target: "payer", session = %session_ref, %error,
                "the session could not be declared in the payer store");
        }
    }

    fn try_declare_known(&self, session_ref: &str) -> Result<(), crate::Error> {
        let _one = self.declaring.lock().unwrap_or_else(|p| p.into_inner());
        // Only a host the configuration declares; its rows are written all the same.
        let Some(known) = self
            .known(session_ref)
            .filter(|known| !known.declared && !known.done && self.declare.contains(known.harness))
        else {
            return Ok(());
        };
        store::declare(
            &self.store,
            known.harness,
            &known.session,
            known.owner.as_deref(),
            self.now(),
        )?;
        if let Some(now) = self
            .sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get_mut(session_ref)
            .filter(|now| now.session == known.session && now.owner == known.owner)
        {
            now.declared = true;
        }
        Ok(())
    }

    /// Note that a runner write being made left rows for [`run`] to write.
    pub(crate) fn mark_dirty(&self) {
        self.dirty.store(true, Ordering::SeqCst);
    }

    /// A runner write committed: wake [`run`] if it left rows to write.
    pub(crate) fn committed(&self) {
        if self.dirty.swap(false, Ordering::SeqCst) {
            self.wake.notify_one();
        }
    }

    /// Write `rows` to the payer store, stamped now, and answer how many were new. A
    /// row whose `attempt_id` already names another request is not written: it is
    /// logged and counted in health, because that request now has no payer row and
    /// nothing else would show it.
    pub fn insert(&self, rows: &[report::Row]) -> Result<usize, crate::Error> {
        let now = self.now();
        let inserted = store::insert_configured(
            &self.store,
            &self.high_water,
            rows,
            now,
            self.write_paid_credits,
        )?;
        if !inserted.reused.is_empty() {
            let mut reused = self
                .attempt_ids_reused
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            reused.0 += inserted.reused.len() as u64;
            reused.1 = Some(now);
        }
        for reused in &inserted.reused {
            tracing::warn!(target: "payer", reason = "attempt_id_reused",
                attempt_id = %reused.attempt_id, harness = %reused.harness,
                session = %reused.session, stored_session = %reused.stored_session,
                "a billing row was not written: its attempt id already names another request");
        }
        Ok(inserted.new)
    }

    /// How many rows were left unwritten for a reused `attempt_id` since the module
    /// started.
    #[cfg(any(test, feature = "test-seams"))]
    pub fn attempt_ids_reused(&self) -> u64 {
        self.attempt_ids_reused
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .0
    }

    /// One snapshot of the live sessions. A host session is finished only if every
    /// runner reference to it ended, or the runner has no reference to it.
    fn live_sessions(&self) -> HashMap<&'static str, HashSet<String>> {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        let mut live = HashMap::<_, HashSet<_>>::new();
        for known in sessions.values().filter(|known| !known.done) {
            live.entry(known.harness)
                .or_default()
                .insert(known.session.clone());
        }
        live
    }

    /// Astrocyte's read watermark, asked at most once per [`WATERMARK_REUSE_MS`].
    async fn watermark(&self) -> Option<u64> {
        let now = self.now();
        let mut cached = self.watermark.lock().await;
        if cached.0.is_some_and(|last| !due_again(last, now)) {
            return cached.1;
        }
        cached.0 = Some(now);
        let Some(transport) = &self.astrocyte else {
            cached.1 = None;
            return None;
        };
        let request =
            serde_json::to_vec(&serde_json::json!({"method":"watermark.get","params":{}}))
                .expect("JSON request");
        let response = tokio::time::timeout(
            WATERMARK_BUDGET,
            transport.request(request, WATERMARK_BUDGET),
        )
        .await;
        // Astrocyte's management surface wraps every answer in `result`.
        cached.1 = match response {
            Ok(Ok(bytes)) => serde_json::from_slice::<Value>(&bytes)
                .ok()
                .and_then(|v| v["result"]["watermark_ms"].as_u64()),
            _ => None,
        };
        cached.1
    }

    /// Forget the last watermark answer, so the next sweep asks again.
    #[cfg(any(test, feature = "test-seams"))]
    pub async fn forget_watermark(&self) {
        *self.watermark.lock().await = (None, None);
    }

    /// Prune finished sessions behind the reader's watermark.
    pub async fn sweep(self: &Arc<Self>) -> Result<usize, crate::Error> {
        self.sweep_with_catalog(None).await
    }

    /// Prune finished sessions behind the reader's watermark, or behind the clock if
    /// the daemon confirms there is no reader. Both cutoffs use the same row age gate.
    pub async fn sweep_for_runner(
        self: &Arc<Self>,
        runner: &Arc<crate::runner::Runner>,
    ) -> Result<usize, crate::Error> {
        self.sweep_with_catalog(Some(runner)).await
    }

    async fn sweep_with_catalog(
        self: &Arc<Self>,
        runner: Option<&Arc<crate::runner::Runner>>,
    ) -> Result<usize, crate::Error> {
        let watermark = if runner.is_some_and(|runner| runner.tracker_absent()) {
            None
        } else {
            self.watermark().await
        };
        if watermark.is_none() && !runner.is_some_and(|runner| runner.tracker_absent()) {
            return Ok(0);
        }
        let payer = self.clone();
        let runner = runner.cloned();
        tokio::task::spawn_blocking(move || {
            let cutoff = if runner.is_some_and(|runner| runner.tracker_absent()) {
                payer.now()
            } else if let Some(watermark) = watermark {
                watermark
            } else {
                return Ok(0);
            };
            let live = payer.live_sessions();
            store::delete_read(&payer.store, cutoff, |harness, session| {
                !live.get(harness).is_some_and(|ids| ids.contains(session))
            })
        })
        .await?
    }
}

/// Write the runner's decided rows to the payer store, and keep the queue and the store
/// tidy, until the runner is gone: woken by each runner write that leaves rows, and every
/// [`TICK`] for reports past [`WAIT_MS`] and payer rows due for deletion. Every failure is
/// logged and tried again on the next round; rows wait in the runner's outbox meanwhile.
pub(crate) async fn run(runner: std::sync::Weak<crate::runner::Runner>, payer: Arc<Payer>) {
    let mut swept_at = 0;
    loop {
        {
            let Some(runner) = runner.upgrade() else {
                return;
            };
            let (pump, pumping) = (runner.clone(), payer.clone());
            let drained = tokio::task::spawn_blocking(move || pump.payer_round(&pumping)).await;
            match drained {
                Ok(Ok(_)) => {}
                Ok(Err(error)) => {
                    tracing::warn!(target: "payer", %error, "payer rows could not be written yet");
                }
                Err(error) => {
                    tracing::warn!(target: "payer", %error, "the payer round stopped");
                }
            }
            let now = payer.now();
            if due_again(swept_at, now) {
                swept_at = now;
                if let Err(error) = payer.sweep_for_runner(&runner).await {
                    tracing::warn!(target: "payer", %error, "finished sessions' payer rows could not be pruned yet");
                }
            }
        }
        tokio::select! {
            _ = payer.wake.notified() => {}
            _ = tokio::time::sleep(TICK) => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_clock_that_was_set_back_puts_no_sweep_off() {
        let swept_at = 10 * WATERMARK_REUSE_MS;
        assert!(!due_again(swept_at, swept_at + WATERMARK_REUSE_MS - 1));
        assert!(due_again(swept_at, swept_at + WATERMARK_REUSE_MS));
        assert!(due_again(swept_at, swept_at - 1));
    }
}
