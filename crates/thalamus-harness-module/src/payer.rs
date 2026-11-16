//! Payer records: who paid for each model request the module's sessions send, in a store
//! Astrocyte reads (`payer.db`, contract `docs/thalamus-payer-records-contract.md` in
//! astrocyte, version 1).
//!
//! - **Sessions.** A session of a host the configuration declares ([`Settings`]) is
//!   declared (`payer_session`) before its first request goes out: in the runner write
//!   that records it with its host session (created, adopted or relaunched), and at start
//!   for every session that already exists, so a host added to the setting has its live
//!   sessions declared at the start that adds it.
//! - **Rows.** One `payer_record` per physical request that reached the provider. The
//!   Claude Code gateway reports each request it forwarded; OpenCode 2's and Pi's auth
//!   plugins report theirs through the routing accessor (`billing` reports). The runner
//!   takes both in its own store ([`crate::runner::store::payer_queue`]): OpenCode 2 and
//!   Pi `primary` reports wait there for the transcript row their reply became
//!   ([`matching`]), and every decided row waits in an outbox until [`run`] writes it here.
//!   So a restart loses nothing, and nothing here ever holds up a model request.
//! - **Deletion.** A finished session's rows go once Astrocyte's read watermark is past
//!   them by [`store::GRACE_MS`].
use cortexkit_store::SqliteStore;
use serde_json::Value;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::Duration,
};
use thalamus_high_water::HighWater;

pub(crate) mod matching;
pub(crate) mod report;
pub(crate) mod store;
#[cfg(test)]
mod tests;

/// How long a report waits in its session's queue for the transcript row its reply became
/// before it goes out as a leftover: the readers' quiet window, after which Astrocyte has
/// recorded the call without a payer anyway.
pub(crate) const WAIT_MS: u64 = 10 * 60 * 1000;

/// How often [`run`] looks for work no write woke it for: reports past [`WAIT_MS`], and
/// rows Astrocyte has read.
const TICK: Duration = Duration::from_secs(30);

/// How long one watermark answer serves.
const WATERMARK_REUSE_MS: u64 = 60_000;
const WATERMARK_BUDGET: Duration = Duration::from_secs(2);

/// How many outbox rows one payer-store transaction writes.
pub(crate) const BATCH: usize = 256;

/// The step feed's name for the host a runner harness name runs, the `harness` every payer
/// row carries; `None` for a harness whose requests the module doesn't see.
pub(crate) fn feed_name(harness: &str) -> Option<&'static str> {
    match harness {
        crate::claude_code::HARNESS => Some(CLAUDE_CODE),
        crate::opencode2::HARNESS => Some("opencode"),
        crate::pi_head::HARNESS => Some("pi"),
        _ => None,
    }
}

/// The feed name of Claude Code, whose sessions are declared unless the configuration
/// says otherwise: its gateway writes a payer row for every request itself.
const CLAUDE_CODE: &str = "claude-code";

/// Every feed name a payer row may carry.
const FEED_NAMES: &[&str] = &[CLAUDE_CODE, "opencode", "pi"];

/// The `payer` section of the module's configuration file.
///
/// `declare` lists, by feed name, the hosts whose sessions are declared in `payer_session`.
/// A declared session makes Astrocyte hold each of its transcript calls for up to ten
/// minutes waiting for its payer row, and while it holds a call of the shared OpenCode 2
/// store it holds back its read position in that store too. So a host is declared only
/// once payer rows come for its calls: Claude Code's gateway writes them itself, while
/// OpenCode 2 and Pi depend on their auth plugins sending `billing` reports. Rows that do
/// come are written whether or not their host is declared.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Settings {
    pub declare: std::collections::BTreeSet<&'static str>,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            declare: [CLAUDE_CODE].into(),
        }
    }
}

impl Settings {
    /// The section in the module's configuration file under `root`, found the way
    /// `crate::config` finds it for the other sections. A missing file or section takes the
    /// defaults.
    pub(crate) fn read(root: &std::path::Path) -> Result<Self, crate::Error> {
        Self::read_file(&crate::config::config_path(root))
    }

    /// Read the section from `path`, refusing a field this build doesn't know and a host
    /// name that isn't a feed name, each by name.
    pub(crate) fn read_file(path: &std::path::Path) -> Result<Self, crate::Error> {
        #[derive(serde::Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Section {
            #[serde(default)]
            declare: Option<Vec<String>>,
        }
        let bytes = match std::fs::read(path) {
            Ok(bytes) => bytes,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                return Ok(Self::default())
            }
            Err(error) => return Err(format!("module config {}: {error}", path.display()).into()),
        };
        let file: Value = serde_json::from_slice(&bytes)
            .map_err(|error| format!("module config {}: {error}", path.display()))?;
        let section: Section = match file.get("payer") {
            None | Some(Value::Null) => return Ok(Self::default()),
            Some(section) => serde_json::from_value(section.clone())
                .map_err(|error| format!("module config {}: payer: {error}", path.display()))?,
        };
        let Some(names) = section.declare else {
            return Ok(Self::default());
        };
        let declare = names
            .iter()
            .map(|name| {
                FEED_NAMES
                    .iter()
                    .find(|known| *known == name)
                    .copied()
                    .ok_or_else(|| {
                        format!(
                            "module config {}: payer.declare names {name:?}, which is not one of {FEED_NAMES:?}",
                            path.display()
                        )
                    })
            })
            .collect::<Result<_, _>>()?;
        Ok(Self { declare })
    }
}

/// The session owner a runner session record names, as the roots files spell it: the
/// attested module id, this module for a direct caller, and none for an unverified one.
pub(crate) fn owner_principal(owner: &Value) -> Option<String> {
    match serde_json::from_value::<subc_protocol::Principal>(owner["principal"].clone()).ok()? {
        subc_protocol::Principal::Reserved { module_id } => Some(module_id),
        subc_protocol::Principal::Direct => Some(crate::MODULE_ID.to_owned()),
        subc_protocol::Principal::Unverified => None,
    }
}

/// What the payer store knows of one runner session.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Known {
    pub harness: &'static str,
    /// The host's own session id.
    pub session: String,
    pub owner: Option<String>,
    /// The session ended for good: its rows may go once Astrocyte has read them.
    pub done: bool,
    /// Its declaration is written with this owner.
    declared: bool,
}

/// The payer store, open, with what the module knows of its sessions.
pub(crate) struct Payer {
    store: Arc<SqliteStore>,
    high_water: Arc<HighWater>,
    sessions: Mutex<HashMap<String, Known>>,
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
    /// The hosts whose sessions are declared ([`Settings::declare`]).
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
    /// Open the payer store under `module_root`, declaring the hosts the module's
    /// configuration names ([`Settings`]). `astrocyte` serves `watermark.get`; without it
    /// nothing is ever deleted.
    pub(crate) fn open(
        module_root: &std::path::Path,
        astrocyte: Option<Arc<dyn crate::compaction::client::Transport>>,
    ) -> Result<Arc<Self>, crate::Error> {
        let settings = Settings::read(module_root)?;
        Self::open_declaring(module_root, astrocyte, settings.declare)
    }

    /// [`Payer::open`], declaring the hosts `declare` names.
    pub(crate) fn open_declaring(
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

    pub(crate) fn with(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        astrocyte: Option<Arc<dyn crate::compaction::client::Transport>>,
        clock: Box<dyn Fn() -> u64 + Send + Sync>,
        declare: std::collections::BTreeSet<&'static str>,
    ) -> Self {
        Self {
            store,
            high_water,
            sessions: Mutex::default(),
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

    #[cfg(test)]
    pub(crate) fn store(&self) -> &SqliteStore {
        &self.store
    }

    /// Record the clean stop in the restore check's sidecar.
    pub(crate) fn close(&self) -> Result<(), crate::Error> {
        Ok(self.high_water.close()?)
    }

    /// How many stored OpenCode 2 rows no queued report agreed with, since start.
    #[cfg(test)]
    pub(crate) fn mismatches(&self) -> u64 {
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

    pub(crate) fn health_detail(&self) -> Value {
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
    /// declared parent can opt its child into Astrocyte's wait for payer rows. A Pi or
    /// Claude Code fork's session has no transcript at all, only the payer rows of its
    /// answers. Astrocyte learns whose work those rows are (the head's owner) only from the
    /// session's declaration, so it is declared whenever its head is known here.
    pub(crate) fn observe_fork(&self, fork: &crate::runner::fork::ForkRecord) {
        let rows_only = crate::runner::fork::billed_by_rows(&fork.child);
        let harness = if crate::runner::fork::pi::is_fork_session(&fork.child) {
            "pi"
        } else if crate::runner::fork::claude_code::is_fork_session(&fork.child) {
            CLAUDE_CODE
        } else {
            "opencode"
        };
        let Some(parent) = self
            .known(&fork.session_ref)
            .filter(|known| known.harness == harness)
        else {
            return;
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
            return;
        }
        match store::declare(
            &self.store,
            harness,
            &fork.child,
            parent.owner.as_deref(),
            self.now(),
        ) {
            Ok(()) => {
                if let Some(known) = self
                    .sessions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(&reference)
                    .filter(|known| known.owner == parent.owner)
                {
                    known.declared = true;
                }
            }
            Err(error) => tracing::warn!(target: "payer", child = %fork.child, %error,
                "a fork's session could not be declared in the payer store"),
        }
    }

    /// What is known of the runner session `session_ref`.
    pub(crate) fn known(&self, session_ref: &str) -> Option<Known> {
        self.sessions
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(session_ref)
            .cloned()
    }

    /// Whether the session `(harness, session)` is declared in the payer store.
    #[cfg(test)]
    pub(crate) fn declared(&self, harness: &str, session: &str) -> bool {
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

    /// Take in the runner's record of `session_ref` as it is being written, and declare
    /// the session when it is live, its host is one the configuration declares, and it is
    /// not yet declared with this owner. `record` is the
    /// stored form of the session record. The declaration is written before this returns,
    /// so before the write that records the session lets any request of it go out. A
    /// failed declaration is logged and never fails the runner's write: the session's
    /// calls are then recorded without their payer, as they were before this store.
    pub(crate) fn observe(&self, session_ref: &str, record: &Value) {
        let Some(harness) = record["harness"].as_str().and_then(feed_name) else {
            return;
        };
        let done = !record["expired_at"].is_null() || !record["ended_reason"].is_null();
        let owner = owner_principal(&record["owner"]);
        let declare = {
            let mut sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
            // A host being relaunched has no handle until it is back; its session keeps
            // the id it had.
            let session = record["host"]["native_id"]
                .as_str()
                .filter(|id| !id.is_empty())
                .map(str::to_owned)
                .or_else(|| sessions.get(session_ref).map(|known| known.session.clone()));
            let Some(session) = session else {
                return;
            };
            let known = sessions.entry(session_ref.to_owned()).or_insert(Known {
                harness,
                session: session.clone(),
                owner: owner.clone(),
                done,
                declared: false,
            });
            if known.session != session || known.owner != owner {
                known.declared = false;
            }
            known.session = session;
            known.owner = owner;
            known.done = done;
            // Only a host the configuration declares ([`Settings`]); its rows are written
            // all the same.
            let declared_host = self.declare.contains(harness);
            (!known.declared && !done && declared_host)
                .then(|| (known.session.clone(), known.owner.clone()))
        };
        let Some((session, owner)) = declare else {
            return;
        };
        match store::declare(&self.store, harness, &session, owner.as_deref(), self.now()) {
            Ok(()) => {
                if let Some(known) = self
                    .sessions
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .get_mut(session_ref)
                    .filter(|known| known.session == session && known.owner == owner)
                {
                    known.declared = true;
                }
            }
            Err(error) => {
                tracing::warn!(target: "payer", session = %session_ref, %error,
                    "the session could not be declared in the payer store");
            }
        }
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
    pub(crate) fn insert(&self, rows: &[report::Row]) -> Result<usize, crate::Error> {
        let now = self.now();
        let inserted = store::insert(&self.store, &self.high_water, rows, now)?;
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
    #[cfg(test)]
    pub(crate) fn attempt_ids_reused(&self) -> u64 {
        self.attempt_ids_reused
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .0
    }

    /// Whether the session `(harness, session)` the payer store holds is finished: the
    /// runner's record of it ended, or the runner no longer holds a record of it.
    fn done(&self, harness: &str, session: &str) -> bool {
        let sessions = self.sessions.lock().unwrap_or_else(|p| p.into_inner());
        let mut found = sessions
            .values()
            .filter(|known| known.harness == harness && known.session == session)
            .peekable();
        found.peek().is_none() || found.all(|known| known.done)
    }

    /// Astrocyte's read watermark, asked at most once per [`WATERMARK_REUSE_MS`].
    async fn watermark(&self) -> Option<u64> {
        let now = self.now();
        let mut cached = self.watermark.lock().await;
        if cached
            .0
            .is_some_and(|last| now >= last && now - last < WATERMARK_REUSE_MS)
        {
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
    #[cfg(test)]
    pub(crate) async fn forget_watermark(&self) {
        *self.watermark.lock().await = (None, None);
    }

    /// Delete what Astrocyte has read of finished sessions ([`store::delete_read`]).
    pub(crate) async fn sweep(&self) -> Result<usize, crate::Error> {
        let done: Vec<(String, String)> = store::sessions(&self.store)?
            .into_iter()
            .filter(|(harness, session)| self.done(harness, session))
            .collect();
        if done.is_empty() {
            return Ok(0);
        }
        let Some(watermark) = self.watermark().await else {
            return Ok(0);
        };
        store::delete_read(&self.store, &done, watermark)
    }
}

/// Write the runner's decided rows to the payer store, and keep the queue and the store
/// tidy, until the runner is gone: woken by each runner write that leaves rows, and every
/// [`TICK`] for reports past [`WAIT_MS`] and rows Astrocyte has read. Every failure is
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
            if now.saturating_sub(swept_at) >= WATERMARK_REUSE_MS {
                swept_at = now;
                if let Err(error) = payer.sweep().await {
                    tracing::warn!(target: "payer", %error, "read payer rows could not be deleted yet");
                }
            }
        }
        tokio::select! {
            _ = payer.wake.notified() => {}
            _ = tokio::time::sleep(TICK) => {}
        }
    }
}
