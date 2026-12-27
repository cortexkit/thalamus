//! Private-install staging and storage, independent of host launch.

mod archive;
mod disk;
mod download;
mod job;
mod platform;
mod probe;
mod sign_in_set;

use std::{
    collections::BTreeMap,
    fmt, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard, TryLockError},
};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;
use unicode_normalization::UnicodeNormalization;

use crate::{
    causes::{HarnessCause, Thing},
    harness_discovery::{DiscoverableHarness, PrivateCandidate, SelectionMode},
    harness_versions::{Artifact, ListClient},
    runner::connection::Fault,
};

use disk::{DirectoryId, Layout, State, Verified};
pub use download::DownloadProgress;
use job::Background;
pub(crate) use job::Ended;
pub use job::InstallTarget;
#[cfg(test)]
use job::{InstallJob, OutgoingSelection};
pub use platform::ArtifactPlatform;
#[cfg(unix)]
pub(crate) use probe::end_group;
pub(crate) use probe::{copy_reported, node_version, status_reported as reported};
pub(crate) use sign_in_set::SignInSet;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ErrorCode {
    UnsafePath,
    InstallStateDamaged,
    Busy,
    Conflict,
    InstallFailed,
}

/// Why an install or a copy failed, for an app that shows its own text for each. The code
/// that meets the failure names it, because the English reason isn't a contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum FailureCause {
    DownloadFailed,
    /// The downloaded bytes aren't the ones the signed list names.
    ChecksumMismatch,
    DiskFull,
    /// The program is there but can't be used: it doesn't report a version, say. An app says
    /// of this that a downloaded program doesn't start.
    DoesntStart,
    /// The program was started and didn't answer in time, which a busy computer can cause, or
    /// it was being replaced meanwhile.
    TookTooLong,
    UnsafePath,
    Internal,
    /// Nothing was downloaded: the person's own program can't be used, or changed meanwhile.
    /// Only its reason says what is wrong, so a row names no cause ([`Self::named`]).
    PersonsOwn,
}

impl FailureCause {
    pub(crate) fn program_cause(self, program: Thing) -> Option<HarnessCause> {
        use HarnessCause as Cause;
        Some(match self {
            Self::DownloadFailed => Cause::DownloadFailed { program },
            Self::ChecksumMismatch => Cause::DownloadDamaged { program },
            Self::DoesntStart => Cause::ProgramDoesNotStart { program },
            Self::TookTooLong => Cause::InstallTookTooLong { program },
            Self::DiskFull | Self::UnsafePath | Self::Internal | Self::PersonsOwn => return None,
        })
    }

    /// The cause as a row of `harness.status` names it.
    pub(crate) fn named(self) -> Option<Self> {
        (self != Self::PersonsOwn).then_some(self)
    }

    /// `otherwise`, unless the operating system says that the disk is full.
    pub(crate) fn of_io(error: &io::Error, otherwise: Self) -> Self {
        // The standard library maps ENOSPC and the Windows codes 112 and 39 to this kind.
        if error.kind() == io::ErrorKind::StorageFull {
            Self::DiskFull
        } else {
            otherwise
        }
    }
}

#[derive(Debug)]
pub struct InstallError {
    pub kind: ErrorCode,
    pub cause: FailureCause,
    pub reason: String,
    /// Why a download found no connection, when it was the server's certificate or the proxy.
    pub connection: Option<Fault>,
    pub(crate) fact: Option<HarnessCause>,
}

impl InstallError {
    pub fn code(&self) -> &'static str {
        match self.kind {
            ErrorCode::UnsafePath => "unsafe_path",
            ErrorCode::InstallStateDamaged => "install_state_damaged",
            ErrorCode::Busy => "busy",
            ErrorCode::Conflict => "conflict",
            ErrorCode::InstallFailed => "install_failed",
        }
    }

    /// A failure outside this module's own folders, of an install that it runs.
    pub(crate) fn failed(cause: FailureCause, reason: impl Into<String>) -> Self {
        Self::new(ErrorCode::InstallFailed, reason).because(cause)
    }

    fn new(kind: ErrorCode, reason: impl Into<String>) -> Self {
        Self {
            kind,
            cause: match kind {
                ErrorCode::UnsafePath => FailureCause::UnsafePath,
                _ => FailureCause::Internal,
            },
            reason: reason.into(),
            connection: None,
            fact: (kind == ErrorCode::InstallStateDamaged)
                .then_some(HarnessCause::InstallRecordsDamaged),
        }
    }

    fn because(mut self, cause: FailureCause) -> Self {
        self.cause = cause;
        self
    }

    /// A failed read or write of `path`.
    fn io(kind: ErrorCode, path: &Path, error: io::Error) -> Self {
        let failed = Self::at(kind, path, &error);
        let cause = FailureCause::of_io(&error, failed.cause);
        failed.because(cause)
    }

    fn at(kind: ErrorCode, path: &Path, reason: impl fmt::Display) -> Self {
        Self::new(kind, format!("{}: {reason}", path.display()))
    }

    pub(crate) fn with_fact(mut self, fact: HarnessCause) -> Self {
        self.fact = Some(fact);
        self
    }

    pub(crate) fn in_use(harness: Harness) -> Self {
        Self::busy().with_fact(HarnessCause::ProgramInUse {
            program: program(harness),
        })
    }

    fn installing(harness: Harness) -> Self {
        Self::busy().with_fact(HarnessCause::InstallAlreadyRunning {
            program: program(harness),
        })
    }

    pub(crate) fn copied(&self) -> Self {
        Self {
            kind: self.kind,
            cause: self.cause,
            reason: self.reason.clone(),
            connection: self.connection,
            fact: self.fact.clone(),
        }
    }

    pub(crate) fn busy() -> Self {
        Self::busy_because("private install state is in use")
    }

    pub(crate) fn busy_because(reason: &str) -> Self {
        Self::new(ErrorCode::Busy, reason)
    }
}

impl fmt::Display for InstallError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.reason)
    }
}

impl std::error::Error for InstallError {}

#[derive(Debug, PartialEq, Eq, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ArtifactId {
    sha256: String,
    kind: String,
    entry: String,
}

impl From<&Artifact> for ArtifactId {
    fn from(artifact: &Artifact) -> Self {
        Self {
            sha256: artifact.sha256.clone(),
            kind: artifact.kind.clone(),
            entry: artifact.entry.clone(),
        }
    }
}

/// The version of a harness that new processes run, as its install recorded it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Installed {
    pub version: String,
    pub executable: PathBuf,
    pub sign_ins: Vec<SignInPlugin>,
}

/// Read [`Installed`] from the record in data folder `root`, without checking its files.
pub(crate) fn recorded(root: &Path, harness: Harness) -> Option<Installed> {
    recorded_as(root, harness, None)
}

/// [`recorded`] of the version in the folder `version`, which running processes can still use.
pub(crate) fn recorded_version(root: &Path, harness: Harness, version: &str) -> Option<Installed> {
    recorded_as(root, harness, Some(version))
}

fn recorded_as(root: &Path, harness: Harness, version: Option<&str>) -> Option<Installed> {
    let verified = Verified::default();
    let layout = Layout::new(root, &verified, harness);
    let mut state = match layout.read() {
        Ok(state) => state,
        Err(error) => {
            tracing::warn!(%error, "an install record can't be read");
            return None;
        }
    };
    let (version, record) = match version {
        Some(version) => state.versions.remove_entry(version)?,
        None => state.into_selected()?,
    };
    let folder = layout.child(&version);
    Some(Installed {
        executable: folder.join(&record.artifact.entry),
        sign_ins: record.sign_ins_in(&folder),
        version,
    })
}

/// A sign-in plugin installed with OpenCode, which OpenCode loads from `folder`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignInPlugin {
    /// Its name in the signed version list, such as `anthropic-auth`.
    pub plugin: String,
    pub folder: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum Phase {
    Placed,
    Committed,
    Retired,
}

/// How long a removal waits for the end of a job that nobody asked for.
const STOP_WITHIN: std::time::Duration = std::time::Duration::from_secs(30);

type Result<T> = std::result::Result<T, InstallError>;
type Harness = DiscoverableHarness;

// Use one stricter key than any single filesystem so installs cannot collide after a move.
fn name_key(name: &str) -> String {
    let normalized: String = name.nfkc().collect();
    let folded = caseless::default_case_fold_str(&normalized);
    let folded: String = folded.nfkc().collect();
    folded.trim_end_matches(['.', ' ']).to_owned()
}

fn slot(harness: Harness) -> usize {
    match harness {
        Harness::ClaudeCode => 0,
        Harness::Antigravity => 1,
        Harness::OpenCode => 2,
        Harness::Pi => 3,
        Harness::OpenCodeSignIns => 4,
    }
}

#[derive(Default)]
struct Activity {
    pins: BTreeMap<String, usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum JobState {
    Running(DownloadProgress),
    Failed {
        reason: String,
        cause: FailureCause,
        connection: Option<Fault>,
        fact: Option<HarnessCause>,
        progress: DownloadProgress,
    },
}

impl JobState {
    fn failed(error: InstallError, progress: DownloadProgress) -> Self {
        Self::Failed {
            reason: error.reason,
            cause: error.cause,
            connection: error.connection,
            fact: error.fact,
            progress,
        }
    }
}

/// Share one store per data root between jobs, removals and launchers. No filesystem
/// lock is held across a download or a probe.
#[derive(Clone)]
pub struct InstallStore(Arc<Inner>);

struct Inner {
    root: PathBuf,
    activity: [Mutex<Activity>; 5],
    jobs: [Mutex<Option<JobState>>; 5],
    /// Always taken before a job's state.
    background: Mutex<Option<Background>>,
    selection: watch::Sender<()>,
    verified: Verified,
    /// How many of the next publications find a file in use, as with a virus scanner on
    /// Windows.
    #[cfg(test)]
    held: std::sync::atomic::AtomicUsize,
}

impl InstallStore {
    pub fn new(data_root: PathBuf) -> Self {
        Self(Arc::new(Inner {
            root: data_root,
            activity: Default::default(),
            jobs: Default::default(),
            background: Default::default(),
            selection: watch::Sender::new(()),
            verified: Verified::default(),
            #[cfg(test)]
            held: Default::default(),
        }))
    }

    /// Wakes when an install selected a version or a removal deleted the versions.
    pub(crate) fn selection_changed(&self) -> watch::Receiver<()> {
        self.0.selection.subscribe()
    }

    /// Wake those who follow the selection, for a change outside this store.
    pub(crate) fn announce(&self) {
        self.0.selection.send_replace(());
    }

    fn layout(&self, harness: Harness) -> Layout<'_> {
        Layout::new(&self.0.root, &self.0.verified, harness)
    }

    fn lock(&self, harness: Harness) -> Result<MutexGuard<'_, Activity>> {
        self.0.activity[slot(harness)]
            .lock()
            .map_err(|_| lock_damaged())
    }

    fn try_lock(&self, harness: Harness) -> Result<MutexGuard<'_, Activity>> {
        self.0.activity[slot(harness)]
            .try_lock()
            .map_err(|error| match error {
                TryLockError::WouldBlock => InstallError::busy(),
                TryLockError::Poisoned(_) => lock_damaged(),
            })
    }

    fn jobs(&self, harness: Harness) -> Result<MutexGuard<'_, Option<JobState>>> {
        self.0.jobs[slot(harness)]
            .lock()
            .map_err(|_| lock_damaged())
    }

    fn background(&self) -> MutexGuard<'_, Option<Background>> {
        self.0
            .background
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn any_job(&self) -> Result<bool> {
        for jobs in &self.0.jobs {
            let state = jobs.lock().map_err(|_| lock_damaged())?;
            if matches!(*state, Some(JobState::Running(_))) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// A person asks for a job of `harness`. The one that runs without having been asked for
    /// becomes theirs when it is for the same program, and stops otherwise. No other such job
    /// starts while the answer is held.
    fn make_room(&self, harness: Harness) -> MutexGuard<'_, Option<Background>> {
        let mut background = self.background();
        if let Some(job) = background.as_mut() {
            if job.harness == harness {
                job.asked = true;
            } else if !job.asked {
                job.stop.notify_one();
            }
        }
        background
    }

    /// Install `target` without anybody having asked for it. `None` while any job runs. What a
    /// person asks goes first ([`Ended::MadeRoom`]), and the status doesn't tell its failure.
    pub(crate) fn start_in_background(
        &self,
        harness: Harness,
        target: InstallTarget,
        list: Arc<ListClient>,
    ) -> Result<Option<tokio::sync::oneshot::Receiver<Ended>>> {
        job::start_in_background(self, harness, target, list)
    }

    /// A person asked for `harness` and gets the job that runs for it.
    pub(crate) fn asked_for(&self, harness: Harness) {
        drop(self.make_room(harness));
    }

    /// Stop the job of `harness` that nobody asked for, for a removal, and wait until it is
    /// gone. Unpacking a program can't be interrupted, so this can take a few seconds.
    pub(crate) async fn stop_background(&self, harness: Harness) {
        let deadline = tokio::time::Instant::now() + STOP_WITHIN;
        while self.only_background(harness) && tokio::time::Instant::now() < deadline {
            if let Some(job) = &*self.background() {
                job.stop.notify_one();
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }

    /// Whether the job that runs for `harness` is one that nobody asked for.
    fn only_background(&self, harness: Harness) -> bool {
        self.background()
            .as_ref()
            .is_some_and(|job| job.harness == harness && !job.asked)
    }

    /// Validate install state for an install that has reached managed storage. This never
    /// consults or modifies an explicit path or a personal copy.
    pub fn check_paths(&self, harness: Harness) -> Result<()> {
        let layout = self.layout(harness);
        layout.check_owned(&layout.read()?)
    }

    /// Supply the selected version to discovery. Status never reconciles state. A launch
    /// takes its pin before inspecting the folder and never falls back to the rollback.
    pub fn selected(
        &self,
        harness: Harness,
        mode: SelectionMode,
    ) -> Result<Option<PrivateCandidate<VersionPin>>> {
        let layout = self.layout(harness);
        let (version, record, guard) = if mode == SelectionMode::Launch {
            let mut active = self.lock(harness)?;
            let Some((version, record)) = layout.read()?.into_selected() else {
                return Ok(None);
            };
            *active.pins.entry(version.clone()).or_default() += 1;
            let guard = VersionPin {
                store: self.clone(),
                harness,
                version: version.clone(),
                directory: record.directory,
            };
            (version, record, Some(guard))
        } else {
            let Some((version, record)) = layout.read()?.into_selected() else {
                return Ok(None);
            };
            (version, record, None)
        };
        layout.agree(&version, &record).map_err(|why| {
            if why.kind == ErrorCode::Conflict {
                why.with_fact(HarnessCause::ProgramIncomplete {
                    program: program(harness),
                })
            } else {
                why
            }
        })?;
        let sign_ins = record.sign_ins_in(&layout.child(&version));
        Ok(Some(PrivateCandidate {
            version,
            entry: record.artifact.entry.into(),
            sign_ins,
            guard,
        }))
    }

    pub(crate) fn job_state(&self, harness: Harness) -> Result<Option<JobState>> {
        Ok(self.jobs(harness)?.clone())
    }

    pub fn clear_failure(&self, harness: Harness) -> Result<()> {
        let mut state = self.jobs(harness)?;
        if matches!(*state, Some(JobState::Failed { .. })) {
            *state = None;
        }
        Ok(())
    }

    /// Return the current counts for an active job, or reserve the slot and start a task.
    /// The caller has already checked the install decision and obtained confirmation.
    pub fn start_or_join(
        &self,
        harness: Harness,
        target: InstallTarget,
        list: Arc<ListClient>,
    ) -> Result<DownloadProgress> {
        job::start_or_join(
            self,
            harness,
            target,
            list,
            #[cfg(test)]
            None,
        )
    }

    /// Run `work` as `harness`'s one job, whose state `harness.status` tells.
    pub(crate) async fn as_job<T>(
        &self,
        harness: Harness,
        progress: DownloadProgress,
        work: impl std::future::Future<Output = Result<T>>,
    ) -> Result<T> {
        job::as_job(self, harness, progress, work).await
    }

    /// Tell `why` as the outcome of `harness`'s last job, for one that failed before it began:
    /// the person's own program can't be used, and nothing was downloaded.
    pub(crate) fn fail(&self, harness: Harness, why: &str) {
        if let Ok(mut state) = self.jobs(harness) {
            state.get_or_insert_with(|| {
                let error = InstallError::failed(FailureCause::PersonsOwn, why);
                JobState::failed(error, DownloadProgress::default())
            });
        }
    }

    /// The counts of the job that runs for `harness`, which only that job reports.
    pub(crate) fn report(&self, harness: Harness, progress: DownloadProgress) {
        if let Ok(mut state) = self.jobs(harness) {
            if matches!(*state, Some(JobState::Running(_))) {
                *state = Some(JobState::Running(progress));
            }
        }
    }

    /// Leave `error` as the last job's outcome, for a failure a test can't cause in a job.
    #[cfg(test)]
    pub(crate) fn fail_job(&self, harness: Harness, error: InstallError) {
        *self.jobs(harness).unwrap() = Some(JobState::failed(error, DownloadProgress::default()));
    }

    #[cfg(test)]
    fn begin(&self, harness: Harness, target: InstallTarget) -> Result<InstallJob> {
        job::begin(self, harness, target)
    }

    /// Fast check before operator confirmation. `remove` must check again after it.
    pub fn check_remove_busy(&self, harness: Harness) -> Result<()> {
        self.check_no_job(harness)?;
        not_busy(&*self.try_lock(harness)?, harness)
    }

    /// Refuse a removal while an install runs, unless it stops for the removal.
    pub(crate) fn check_no_job(&self, harness: Harness) -> Result<()> {
        if self.only_background(harness) {
            return Ok(());
        }
        self.idle(harness).map(drop)
    }

    /// Delete the copy of `target`'s version when its files aren't the recorded ones any more,
    /// so that an install downloads it again. Refused as busy while a program runs from it.
    pub(crate) fn clear_damaged(&self, harness: Harness, target: &InstallTarget) -> Result<()> {
        // An install that runs already is joined, and works on this version itself.
        let Ok(_jobs) = self.idle(harness) else {
            return Ok(());
        };
        let active = self.lock(harness)?;
        let layout = self.layout(harness);
        let mut state = layout.read()?;
        let version = target.folder();
        let Some(record) = state.versions.get(version) else {
            return Ok(());
        };
        let Some(current) = layout.damaged(version, record)? else {
            return Ok(());
        };
        if active.pins.contains_key(version) {
            return Err(InstallError::in_use(harness));
        }
        tracing::warn!(
            ?harness,
            version,
            "an installed version isn't what was installed; it is downloaded again"
        );
        layout.delete_owned_tree(version, current)?;
        if let Some(record) = state.forget(version) {
            if let Some(name) = &record.staging_name {
                layout.delete_owned_tree(name, record.directory)?;
            }
        }
        layout.write(&state)?;
        self.0.selection.send_replace(());
        Ok(())
    }

    pub fn remove(&self, harness: Harness) -> Result<()> {
        let mut jobs = self.idle(harness)?;
        let active = self.try_lock(harness)?;
        not_busy(&active, harness)?;
        let layout = self.layout(harness);
        let mut state = layout.read()?;
        // Check all siblings before deleting any: an unsafe path is a refusal, not
        // permission to remove a safe subset.
        layout.check_owned(&state)?;
        if state.versions.is_empty() {
            *jobs = None;
            return Ok(());
        }
        for (version, record) in &state.versions {
            // The files go before the record does, so the first deletion already changes
            // what can run, also when a later one fails.
            layout.delete_version(version, record, &active)?;
            self.0.selection.send_replace(());
        }
        state = State::default();
        layout.write(&state)?;
        *jobs = None;
        self.0.selection.send_replace(());
        Ok(())
    }

    /// Recover abandoned placements, prune unpinned extras and delete the staging and work
    /// folders that stopped installs left. For carried hosts, recover only after the owner
    /// has restored their pins.
    pub fn recover(&self, harness: Harness) -> Result<()> {
        let _jobs = self.idle(harness)?;
        let active = self.try_lock(harness)?;
        let layout = self.layout(harness);
        let state = layout.read()?;
        prune(&layout, state, &active)?;
        layout.delete_leftovers()
    }

    /// [`Self::recover`] for every harness, once, after this process took over the data
    /// folder from an earlier instance. An install that already runs keeps its files.
    ///
    /// OpenCode's servers outlive the instance that started them, so its versions are cleaned
    /// up only when `opencode` says that each running server's version has its pin again.
    pub(crate) fn recover_at_start(&self, opencode: bool) {
        for harness in [Harness::ClaudeCode, Harness::Antigravity]
            .into_iter()
            .chain(
                [Harness::OpenCode, Harness::OpenCodeSignIns]
                    .into_iter()
                    .filter(|_| opencode),
            )
        {
            match self.recover(harness) {
                Err(error) if error.kind != ErrorCode::Busy => {
                    tracing::warn!(?harness, %error,
                        "could not clean up after an interrupted program install");
                }
                _ => (),
            }
        }
    }

    fn idle(&self, harness: Harness) -> Result<MutexGuard<'_, Option<JobState>>> {
        let jobs = self.0.jobs[slot(harness)]
            .try_lock()
            .map_err(|error| match error {
                TryLockError::WouldBlock => InstallError::busy(),
                TryLockError::Poisoned(_) => lock_damaged(),
            })?;
        if matches!(*jobs, Some(JobState::Running(_))) {
            return Err(InstallError::installing(harness));
        }
        Ok(jobs)
    }

    /// Reacquire a carried host's pin by the exact version and directory identity from
    /// its earlier launch. A retired or rollback version can still have a live host.
    pub fn pin_carried(
        &self,
        harness: Harness,
        version: &str,
        expected: DirectoryId,
    ) -> Result<VersionPin> {
        let mut active = self.lock(harness)?;
        let layout = self.layout(harness);
        let state = layout.read()?;
        state
            .versions
            .get(version)
            .filter(|record| record.directory == expected)
            .ok_or_else(|| {
                InstallError::new(
                    ErrorCode::Conflict,
                    "carried version identity is not recorded",
                )
            })?;
        *active.pins.entry(version.to_owned()).or_default() += 1;
        Ok(VersionPin {
            store: self.clone(),
            harness,
            version: version.to_owned(),
            directory: expected,
        })
    }
}

pub use disk::DirectoryId as VersionDirectoryId;

fn lock_damaged() -> InstallError {
    InstallError::new(
        ErrorCode::InstallStateDamaged,
        "install-state lock was poisoned",
    )
}

fn not_busy(active: &Activity, harness: Harness) -> Result<()> {
    if !active.pins.is_empty() {
        Err(InstallError::in_use(harness))
    } else {
        Ok(())
    }
}

pub(crate) fn program(harness: Harness) -> Thing {
    Thing(crate::harness_versions::Harness::from(harness).as_str())
}

fn prune(layout: &Layout<'_>, mut state: State, active: &Activity) -> Result<()> {
    layout.check_owned(&state)?;
    let mut changed = false;
    let versions: Vec<_> = state.versions.keys().cloned().collect();
    for version in versions {
        if state.selected.as_ref() == Some(&version)
            || state.rollback.as_ref() == Some(&version)
            || active.pins.contains_key(&version)
        {
            continue;
        }
        let record = &state.versions[&version];
        // Keep all actually published placements for a later explicit install or remove.
        if record.phase == Phase::Placed && layout.owned(&version, record)?.is_some() {
            continue;
        }
        layout.delete_version(&version, record, active)?;
        state.versions.remove(&version);
        changed = true;
    }
    if changed {
        layout.write(&state)?;
    }
    Ok(())
}

/// Keep in the launch/host owner, not in a waiter that can be cancelled after spawn.
/// Drop only on pre-spawn refusal/failure or after the host's exit is proven.
#[must_use]
pub struct VersionPin {
    store: InstallStore,
    harness: Harness,
    version: String,
    directory: DirectoryId,
}

impl VersionPin {
    pub fn version(&self) -> &str {
        &self.version
    }

    pub fn directory_id(&self) -> VersionDirectoryId {
        self.directory
    }
}

impl Drop for VersionPin {
    fn drop(&mut self) {
        if let Ok(mut active) = self.store.lock(self.harness) {
            if let Some(count) = active.pins.get_mut(&self.version) {
                *count -= 1;
                if *count == 0 {
                    active.pins.remove(&self.version);
                }
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod by_hand;
#[cfg(all(test, target_os = "linux"))]
pub(crate) mod download_tests;
#[cfg(test)]
mod tests;
