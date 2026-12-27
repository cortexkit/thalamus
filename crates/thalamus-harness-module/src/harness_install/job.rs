use std::{
    collections::BTreeMap,
    fs::File,
    io::{self, Seek},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
};

#[cfg(test)]
use std::sync::atomic::Ordering::SeqCst;

use tokio::sync::{oneshot, Notify};

use thalamus_harness::files::Retry;
use thalamus_harness_support::private_fs;

use crate::harness_versions::{EligibleDefault, Label, ListClient, ListedSignIns, SignIns};
use crate::publish_new::publish_new;

use super::{
    archive,
    disk::{self, DirectoryId, Layout, Record, SignInFolder, State},
    download, name_key, probe, program, prune, ArtifactId, ArtifactPlatform, DownloadProgress,
    ErrorCode, FailureCause, Harness, InstallError, InstallStore, JobState, Phase, Result,
};

/// Identity of a job's initial default or of a freshly revalidated eligible default.
/// Construct from a current, authorized list; the URL does not enter the identity.
#[derive(Debug, Clone)]
pub struct InstallTarget {
    /// What the program calls itself.
    version: String,
    /// The version's folder. OpenCode's also names the set of its sign-in plugins.
    folder: String,
    artifact: ArtifactId,
    url: String,
    bytes: Option<u64>,
    sign_ins: Vec<SignInFolder>,
    /// The packages of `sign_ins`. Plugins share some, and each is downloaded once.
    packages: Vec<PackageDownload>,
}

#[derive(Debug, Clone)]
pub(super) struct PackageDownload {
    name: String,
    url: String,
    sha256: String,
    pub bytes: u64,
}

impl From<&EligibleDefault<'_>> for InstallTarget {
    fn from(default: &EligibleDefault<'_>) -> Self {
        let mut sign_ins = SignInPackages::default();
        if let Some(set) = default.sign_ins {
            sign_ins.add(set, "sign-ins/");
        }
        Self {
            version: default.version.into(),
            folder: default.folder(),
            artifact: default.artifact.into(),
            url: default.artifact.url.clone(),
            bytes: default.artifact.bytes,
            sign_ins: sign_ins.folders,
            packages: sign_ins.packages,
        }
    }
}

impl From<&ListedSignIns<'_>> for InstallTarget {
    /// The sign-in plugins alone, for [`Harness::OpenCodeSignIns`].
    fn from(listed: &ListedSignIns<'_>) -> Self {
        let mut sign_ins = SignInPackages::default();
        sign_ins.add(listed.sign_ins, "sign-ins/");
        // An install's record names one download and one of its files. Here it's the first
        // plugin's own package.
        let first = sign_ins.folders.first();
        let artifact = ArtifactId {
            sha256: first
                .and_then(|first| first.packages.get(&first.folder))
                .cloned()
                .unwrap_or_default(),
            kind: "packages".into(),
            entry: first
                .map(|first| format!("{}/package.json", first.folder))
                .unwrap_or_default(),
        };
        Self {
            version: listed.version.into(),
            folder: listed.folder(),
            artifact,
            url: String::new(),
            bytes: Some(0),
            sign_ins: sign_ins.folders,
            packages: sign_ins.packages,
        }
    }
}

/// A set of sign-in plugins as an install needs it: OpenCode's with or without its program,
/// and Pi's ([`super::SignInSet`]).
#[derive(Default)]
pub(super) struct SignInPackages {
    pub folders: Vec<SignInFolder>,
    /// Plugins share some packages, and each is downloaded once.
    pub packages: Vec<PackageDownload>,
}

impl SignInPackages {
    /// The plugins of `set`, each in a folder of its own below `at`.
    pub fn add(&mut self, set: &SignIns, at: &str) {
        for plugin in set.plugins() {
            // One folder per plugin, by the id from which the vault relay tells whose
            // logins the plugin may see.
            let root = format!("{at}{}", plugin.plugin);
            let mut packages = BTreeMap::new();
            for package in &plugin.packages {
                packages.insert(format!("{root}/{}", package.path), package.sha256.clone());
                // By the name too: each name has to be one this build knows.
                let name = package.name().unwrap_or_default();
                if !self
                    .packages
                    .iter()
                    .any(|known| known.sha256 == package.sha256 && known.name == name)
                {
                    self.packages.push(PackageDownload {
                        name: name.into(),
                        url: package.url.clone(),
                        sha256: package.sha256.clone(),
                        bytes: package.bytes,
                    });
                }
            }
            self.folders.push(SignInFolder {
                plugin: plugin.plugin.clone(),
                folder: format!("{root}/{}", plugin.folder),
                packages,
            });
        }
    }
}

impl InstallTarget {
    pub(crate) fn folder(&self) -> &str {
        &self.folder
    }

    /// How much an install downloads, when the list says it.
    pub fn download_bytes(&self) -> Option<u64> {
        Some(self.bytes? + self.package_bytes())
    }

    fn package_bytes(&self) -> u64 {
        self.packages.iter().map(|package| package.bytes).sum()
    }

    /// The counts of a job that has just started. A single program's size is told by the
    /// reply to its download; of several downloads only the list knows the sum.
    fn progress(&self) -> DownloadProgress {
        DownloadProgress {
            received_bytes: 0,
            total_bytes: self.download_bytes().filter(|_| !self.packages.is_empty()),
        }
    }

    fn same_files(&self, record: &Record) -> bool {
        record.artifact == self.artifact && record.sign_ins == self.sign_ins
    }
}

/// The caller probes the outgoing selection outside the install-state lock, and reports
/// whether it remains usable under the same list as the commit check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OutgoingSelection<'a> {
    None,
    Usable(&'a str),
    /// Its files aren't the recorded ones.
    Unusable(&'a str),
    /// Its files are right, but its program didn't say its version this time, which a busy
    /// computer can cause. It isn't kept as the way back, and it isn't deleted either.
    Unanswered(&'a str),
}

/// What the version that is selected before an install said.
enum Asked {
    Answered(String),
    /// Its program couldn't be started, or gave no version.
    Silent,
    /// Its files aren't the recorded ones, or there is nothing to ask.
    Skipped,
}

struct Stage {
    name: String,
    path: PathBuf,
    directory: DirectoryId,
}

/// Exclusive install job for one harness. Hold through download, publication and
/// selection. Dropping an uncommitted job attempts only identity-checked cleanup.
#[must_use]
pub(super) struct InstallJob {
    store: InstallStore,
    harness: Harness,
    target: InstallTarget,
    stage: Option<Stage>,
    scratch: Option<Stage>,
    pending: Option<DirectoryId>,
    prepared: Option<Record>,
    lease: Arc<Lease>,
}

fn validate_target(target: &InstallTarget) -> Result<()> {
    disk::check_version(&target.folder)?;
    disk::check_relative(&target.artifact.entry)?;
    if !disk::is_digest(&target.artifact.sha256) {
        return Err(InstallError::new(
            ErrorCode::InstallFailed,
            "listed artifact has an invalid SHA-256",
        ));
    }
    for package in &target.packages {
        if !disk::is_digest(&package.sha256) {
            return Err(InstallError::new(
                ErrorCode::InstallFailed,
                format!("listed package {:?} has an invalid SHA-256", package.name),
            ));
        }
    }
    Ok(())
}

/// The job that runs without anybody having asked for it. There is one at most, and it runs
/// alone: it makes room for whatever a person asks.
pub(super) struct Background {
    pub harness: Harness,
    pub stop: Arc<Notify>,
    /// A person asked for the same program meanwhile, and watches the job. It ends like one
    /// they started.
    pub asked: bool,
    /// What the last job left to be told, which this one's failure doesn't replace.
    before: Option<JobState>,
}

/// How a job ended that nobody asked for.
#[derive(Debug)]
pub(crate) enum Ended {
    Done(Result<()>),
    /// It stopped for something that a person asked.
    MadeRoom,
}

struct Lease {
    store: InstallStore,
    harness: Harness,
    /// Whether this is the lease of [`Background`].
    background: bool,
    outcome: Mutex<Option<Result<()>>>,
}

impl Lease {
    fn report(&self, progress: DownloadProgress) {
        if let Ok(mut state) = self.store.jobs(self.harness) {
            *state = Some(JobState::Running(progress));
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        // Taken before the state, as everywhere.
        let mut background = self.store.background();
        let unasked = self
            .background
            .then(|| background.take())
            .flatten()
            .filter(|job| !job.asked);
        let Ok(mut state) = self.store.jobs(self.harness) else {
            return;
        };
        let Some(JobState::Running(progress)) = *state else {
            return;
        };
        *state = match self.outcome.get_mut().ok().and_then(Option::take) {
            Some(Ok(())) => None,
            _ if unasked.is_some() => unasked.and_then(|job| job.before),
            outcome => {
                let error = match outcome {
                    Some(Err(error)) => error,
                    _ => InstallError::failed(
                        FailureCause::Internal,
                        "private install job stopped before completion",
                    ),
                };
                Some(JobState::failed(error, progress))
            }
        };
    }
}

/// Run `work`, which sets up something else than a listed program, as the one job of
/// `harness`, with its counts and its outcome where every job's are. Unless a job runs
/// already.
pub(super) async fn as_job<T>(
    store: &InstallStore,
    harness: Harness,
    progress: DownloadProgress,
    work: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    let lease = Lease {
        store: store.clone(),
        harness,
        background: false,
        outcome: Mutex::new(None),
    };
    {
        let _alone = store.make_room(harness);
        let mut state = store.idle(harness)?;
        *state = Some(JobState::Running(progress));
    }
    let result = work.await;
    let outcome = result.as_ref().map(drop).map_err(InstallError::copied);
    *lease.outcome.lock().expect("job outcome lock poisoned") = Some(outcome);
    result
}

pub(super) fn start_or_join(
    store: &InstallStore,
    harness: Harness,
    target: InstallTarget,
    list: Arc<ListClient>,
    #[cfg(test)] hook: Option<Hook>,
) -> Result<DownloadProgress> {
    let _alone = store.make_room(harness);
    let state = store.jobs(harness)?;
    if let Some(JobState::Running(progress)) = *state {
        return Ok(progress);
    }
    let progress = target.progress();
    let (job, runtime) = reserve(store, harness, target, state, false)?;
    runtime.spawn(async move {
        // The worker and any blocking extractor share ownership of the job slot.
        // A cancelled waiter cannot free it while the extractor is still writing.
        let lease = job.lease.clone();
        let result = job
            .run(
                &list,
                #[cfg(test)]
                hook,
            )
            .await;
        *lease.outcome.lock().expect("job outcome lock poisoned") = Some(result);
    });
    Ok(progress)
}

/// Take the free job slot of `harness`, whose `state` is held.
fn reserve(
    store: &InstallStore,
    harness: Harness,
    target: InstallTarget,
    mut state: MutexGuard<'_, Option<JobState>>,
    background: bool,
) -> Result<(InstallJob, tokio::runtime::Handle)> {
    validate_target(&target)?;
    let runtime = tokio::runtime::Handle::try_current().map_err(|error| {
        InstallError::new(
            ErrorCode::InstallFailed,
            format!("install job requires Tokio: {error}"),
        )
    })?;
    *state = Some(JobState::Running(target.progress()));
    drop(state);
    Ok((InstallJob::new(store, harness, target, background), runtime))
}

/// Install `target` without anybody having asked for it. `None` while any job runs.
pub(super) fn start_in_background(
    store: &InstallStore,
    harness: Harness,
    target: InstallTarget,
    list: Arc<ListClient>,
) -> Result<Option<oneshot::Receiver<Ended>>> {
    // Held until the slot is taken, so that no other job starts in between.
    let mut background = store.background();
    if background.is_some() || store.any_job()? {
        return Ok(None);
    }
    let state = store.jobs(harness)?;
    let before = state.clone();
    let (job, runtime) = reserve(store, harness, target, state, true)?;
    let stop = Arc::new(Notify::new());
    *background = Some(Background {
        harness,
        stop: stop.clone(),
        asked: false,
        before,
    });
    drop(background);
    let (tell, ended) = oneshot::channel();
    runtime.spawn(async move {
        let lease = job.lease.clone();
        let result = tokio::select! {
            biased;
            () = stop.notified() => None,
            result = job.run(&list, #[cfg(test)] None) => Some(result),
        };
        let ended = match result {
            None => Ended::MadeRoom,
            Some(result) => {
                let told = result.as_ref().map(drop).map_err(InstallError::copied);
                *lease.outcome.lock().expect("job outcome lock poisoned") = Some(told);
                Ended::Done(result)
            }
        };
        // Whoever waits for the end finds the slot free.
        drop(lease);
        let _ = tell.send(ended);
    });
    Ok(Some(ended))
}

#[cfg(test)]
pub(super) fn begin(
    store: &InstallStore,
    harness: Harness,
    target: InstallTarget,
) -> Result<InstallJob> {
    validate_target(&target)?;
    let mut state = store.idle(harness)?;
    store.check_paths(harness)?;
    *state = Some(JobState::Running(DownloadProgress::default()));
    Ok(InstallJob::new(store, harness, target, false))
}

#[cfg(test)]
pub(super) type Hook = Box<
    dyn FnOnce(Boundary) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> + Send,
>;

#[cfg(test)]
#[derive(Debug, PartialEq, Eq)]
pub(super) enum Boundary {
    Published,
    Reselection,
}

enum Authorization<'a> {
    List(&'a ListClient),
    #[cfg(test)]
    Fixture(Box<dyn FnOnce() -> Result<InstallTarget> + 'a>),
}

impl Authorization<'_> {
    fn apply<T>(
        self,
        job: &InstallJob,
        previous: Option<&str>,
        write: impl FnOnce(bool) -> Result<T>,
    ) -> Result<T> {
        match self {
            Self::List(list) => {
                use crate::causes::HarnessCause as Cause;
                use crate::harness_versions::ListError;
                let harness = job.harness.into();
                let program = || program(job.harness);
                let platform = ArtifactPlatform::native().ok_or_else(|| {
                    InstallError::new(
                        ErrorCode::InstallFailed,
                        "unsupported native artifact platform",
                    )
                    .with_fact(Cause::ProgramNotForSystem { program: program() })
                })?;
                // Keep refresh from advancing the list between the check and the state
                // write. No download, probe or inventory scan runs under the list lock.
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    list.read(|state, trust, now| {
                        let failed = |why: String| InstallError::new(ErrorCode::InstallFailed, why);
                        if state
                            .revalidate(trust)
                            .map_err(|why| {
                                let error = failed(why.to_string());
                                if matches!(why, ListError::Damaged(_)) {
                                    error.with_fact(Cause::VersionListDamaged)
                                } else {
                                    error
                                }
                            })?
                            .is_none()
                        {
                            let mut error =
                                failed("no current verified harness version list".into());
                            error.fact = state
                                .offers(trust, now)
                                .err()
                                .and_then(|why| why.harness_cause(program()));
                            return Err(error);
                        }
                        if let Label::KnownBroken { reason } =
                            state.label(harness, &job.target.version, trust)
                        {
                            return Err(failed(format!(
                                "{} is known broken: {reason}",
                                job.target.version
                            ))
                            .with_fact(Cause::ProgramHasFault {
                                program: program(),
                                version: job.target.version.clone(),
                            }));
                        }
                        let current = if job.has_program() {
                            state
                                .eligible_default(harness, platform.as_str(), trust, now)
                                .map(|listed| InstallTarget::from(&listed))
                        } else {
                            state
                                .sign_ins_for(&job.target.version, trust, now)
                                .map(|listed| InstallTarget::from(&listed))
                        };
                        job.check_target(&current.map_err(|why| {
                            let mut error = failed(why.to_string());
                            error.fact = why.harness_cause(program());
                            error
                        })?)?;
                        let previous_allowed = previous.is_some_and(|version| {
                            !matches!(
                                state.label(harness, version, trust),
                                Label::KnownBroken { .. }
                            )
                        });
                        write(previous_allowed)
                    })
                }));
                result.unwrap_or_else(|_| {
                    Err(InstallError::new(
                        ErrorCode::InstallFailed,
                        "harness version list check panicked",
                    ))
                })
            }
            #[cfg(test)]
            Self::Fixture(recheck) => {
                job.check_target(&recheck()?)?;
                write(previous.is_some())
            }
        }
    }
}

impl InstallJob {
    fn new(
        store: &InstallStore,
        harness: Harness,
        target: InstallTarget,
        background: bool,
    ) -> Self {
        Self {
            store: store.clone(),
            harness,
            target,
            stage: None,
            scratch: None,
            pending: None,
            prepared: None,
            lease: Arc::new(Lease {
                store: store.clone(),
                harness,
                background,
                outcome: Mutex::new(None),
            }),
        }
    }

    /// Whether the job installs a program, whose version can be asked. Sign-in plugins alone
    /// are known by their digests only.
    fn has_program(&self) -> bool {
        self.harness != Harness::OpenCodeSignIns
    }

    async fn run(mut self, list: &ListClient, #[cfg(test)] hook: Option<Hook>) -> Result<()> {
        self.store.check_paths(self.harness)?;
        self.forget_missing()?;
        let candidate = self.existing_candidate()?;
        if let Some((entry, identity)) = candidate.as_ref().filter(|_| self.has_program()) {
            let version = &self.target.version;
            let layout = self.store.layout(self.harness);
            self.scratch = Some(new_stage(&layout, ".install-work")?);
            let scratch = self.checked_stage(self.scratch.as_ref())?;
            if !self
                .existing_candidate()?
                .is_some_and(|(path, checked)| path == *entry && checked == *identity)
            {
                return Err(InstallError::at(
                    ErrorCode::Conflict,
                    entry,
                    "candidate changed before probing",
                ));
            }
            probe::verify(self.harness, entry, &scratch, version)
                .await
                .map_err(|error| {
                    let cause = error.cause;
                    InstallError::at(ErrorCode::Conflict, entry, error).because(cause)
                })?;
            self.clear_scratch();
        } else if candidate.is_none() {
            let lease = self.lease.clone();
            self = self
                .download_and_stage(move |progress| lease.report(progress))
                .await?;
        }
        // Finish every probe before publishing. A stop between the rename and the switch
        // then leaves only the recorded folder, with no probe work directory beside it.
        let previous = self.probe_previous().await?;
        let identity = if let Some((_, identity)) = candidate.as_ref() {
            *identity
        } else {
            self.record_checked(Authorization::List(list))?;
            self.publish_patiently().await?;
            self.pending.expect("published job has a placed record")
        };
        #[cfg(test)]
        if let Some(hook) = hook {
            let boundary = if candidate.is_some() {
                Boundary::Reselection
            } else {
                Boundary::Published
            };
            hook(boundary).await;
        }
        let (outgoing, reported) = match &previous {
            Some((name, Asked::Answered(version))) => {
                (OutgoingSelection::Usable(name), Some(version.as_str()))
            }
            // The folder's name begins with the version that the program would say.
            Some((name, Asked::Silent)) => (
                OutgoingSelection::Unanswered(name),
                match self.harness {
                    Harness::OpenCode => name.split('+').next(),
                    _ => Some(name.as_str()),
                },
            ),
            Some((name, Asked::Skipped)) => (OutgoingSelection::Unusable(name), None),
            None => (OutgoingSelection::None, None),
        };
        self.commit_checked(
            Some(identity),
            outgoing,
            reported,
            Authorization::List(list),
        )
    }

    async fn probe_previous(&mut self) -> Result<Option<(String, Asked)>> {
        let layout = self.store.layout(self.harness);
        let Some((version, record)) = layout.read()?.into_selected() else {
            return Ok(None);
        };
        if version == self.target.folder || !self.has_program() {
            return Ok(Some((version, Asked::Skipped)));
        }
        match layout.agree(&version, &record) {
            Ok(_) => (),
            Err(error) if error.kind == ErrorCode::Conflict => {
                return Ok(Some((version, Asked::Skipped)))
            }
            Err(error) => return Err(error),
        }
        self.scratch = Some(new_stage(&layout, ".install-work")?);
        let scratch = self.checked_stage(self.scratch.as_ref())?;
        let entry = layout.child(&version).join(&record.artifact.entry);
        layout.agree(&version, &record)?;
        let asked = match probe::reported(self.harness, &entry, &scratch).await {
            Ok(reported) => Asked::Answered(reported),
            Err(error) => {
                tracing::warn!(%error, version, "the version before an install didn't answer");
                Asked::Silent
            }
        };
        self.clear_scratch();
        Ok(Some((version, asked)))
    }

    /// Fetch and probe a native candidate only if its destination is vacant.
    async fn download_and_stage(self, report: impl FnMut(DownloadProgress) + Send) -> Result<Self> {
        let platform = ArtifactPlatform::native().ok_or_else(|| {
            InstallError::new(
                ErrorCode::InstallFailed,
                "unsupported native artifact platform",
            )
        })?;
        let mut job = self.download_for(platform, report).await?;
        if job.has_program() {
            let entry = job.staged_entry()?;
            let folder = job.checked_stage(job.scratch.as_ref())?;
            probe::verify(job.harness, &entry, &folder, &job.target.version).await?;
        }
        job.checked_stage(job.scratch.as_ref())?;
        job.clear_scratch();
        Ok(job)
    }

    async fn download_for(
        mut self,
        platform: ArtifactPlatform,
        mut report: impl FnMut(DownloadProgress) + Send,
    ) -> Result<Self> {
        report(self.target.progress());
        let source = if self.has_program() {
            platform.check_artifact(self.harness, &self.target.artifact)?;
            Some(download::source(self.harness, &self.target.url)?)
        } else {
            None
        };
        let sources = package_sources(&self.target.packages)?;
        self.create_stage()?;
        self.scratch = Some(new_stage(
            &self.store.layout(self.harness),
            ".install-work",
        )?);
        let folder = self.checked_stage(self.scratch.as_ref())?;
        let spool = || {
            tempfile::tempfile_in(&folder)
                .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &folder, error))
        };
        let sums = Sums {
            before: 0,
            after: self.target.package_bytes(),
            listed: self.target.progress().total_bytes,
        };
        let artifact = &self.target.artifact;
        let program = match source {
            Some(source) => Some(
                download::verified(
                    source,
                    spool()?,
                    &artifact.sha256,
                    self.target.bytes,
                    |progress| report(sums.with(progress)),
                )
                .await?,
            ),
            None => None,
        };
        let sums = Sums {
            before: match &program {
                Some(program) => file_size(program, &folder)?,
                None => 0,
            },
            ..sums
        };
        let packages = &self.target.packages;
        let packages = fetch_packages(packages, sources, spool, &folder, sums, &mut report).await?;
        // The blocking task owns the job while it writes. If the waiter is dropped, the
        // staging cleanup cannot race the still-running extractor.
        tokio::task::spawn_blocking(move || self.unpack(program, packages, platform).map(|()| self))
            .await
            .map_err(|error| InstallError::new(ErrorCode::InstallFailed, error.to_string()))?
    }

    /// `packages` are the downloads of the target's packages, in its order.
    fn unpack(
        &mut self,
        program: Option<impl io::Read + io::Seek>,
        packages: Vec<File>,
        platform: ArtifactPlatform,
    ) -> Result<()> {
        let stage = self.checked_stage(self.stage.as_ref())?;
        if let Some(program) = program {
            archive::extract(program, &stage, &self.target.artifact, || {
                self.checked_stage(self.stage.as_ref()).map(|_| ())
            })?;
            platform.check_entry(&self.staged_entry()?)?;
        }
        self.unpack_packages(&stage, packages)?;
        self.prepared = Some(self.inventory_stage()?);
        Ok(())
    }

    fn unpack_packages(&self, stage: &Path, files: Vec<File>) -> Result<()> {
        let (folders, packages) = (&self.target.sign_ins, &self.target.packages);
        unpack_packages(stage, folders, packages, files, || {
            self.checked_stage(self.stage.as_ref()).map(|_| ())
        })
    }

    fn checked_stage(&self, stage: Option<&Stage>) -> Result<PathBuf> {
        let stage = stage.ok_or_else(|| {
            InstallError::new(ErrorCode::InstallFailed, "job has no staging directory")
        })?;
        inspect_stage(&self.store.layout(self.harness), stage)?;
        Ok(stage.path.clone())
    }

    /// Delete the work folder of the programs that were tried. Nothing needs it afterwards, so
    /// one that a virus scanner still holds is left to the next install
    /// ([`Layout::delete_leftovers`]) and doesn't end this one.
    fn clear_scratch(&mut self) {
        let Some(scratch) = self.scratch.take() else {
            return;
        };
        let layout = self.store.layout(self.harness);
        if let Err(error) = layout.delete_owned_tree(&scratch.name, scratch.directory) {
            tracing::warn!(target: "lifecycle", %error, folder = %scratch.name,
                "an install's work folder can't be deleted yet");
        }
    }

    /// Drop the target's record when its folder is gone, so that the version is downloaded
    /// like a new one. The folder goes missing when somebody or a virus scanner deletes it,
    /// or when the computer stops before the staged folder gets the version's name.
    fn forget_missing(&self) -> Result<()> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let mut state = layout.read()?;
        let version = &self.target.folder;
        if self.occupied(&layout)? {
            return Ok(());
        }
        let Some(record) = state.forget(version) else {
            return Ok(());
        };
        if let Some(name) = &record.staging_name {
            layout.delete_owned_tree(name, record.directory)?;
        }
        layout.write(&state)
    }

    #[cfg(test)]
    pub(super) fn existing(&self) -> Result<Option<PathBuf>> {
        Ok(self.existing_candidate()?.map(|(entry, _)| entry))
    }

    fn existing_candidate(&self) -> Result<Option<(PathBuf, DirectoryId)>> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let state = layout.read()?;
        if !self.occupied(&layout)? {
            if state.versions.contains_key(&self.target.folder) {
                return Err(InstallError::at(
                    ErrorCode::Conflict,
                    &layout.child(&self.target.folder),
                    "version has a record but its directory is missing",
                ));
            }
            return Ok(None);
        }
        let (record, identity) = self.matching(&layout, &state)?;
        Ok(Some((
            layout
                .child(&self.target.folder)
                .join(&record.artifact.entry),
            identity,
        )))
    }

    /// Check containment again after extraction, before anyone probes the staged file.
    pub fn staged_entry(&self) -> Result<PathBuf> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let stage = self.stage.as_ref().ok_or_else(|| {
            InstallError::new(ErrorCode::InstallFailed, "job has no staging directory")
        })?;
        inspect_stage(&layout, stage)?;
        let entry = disk::staged_entry(&stage.path, &self.target.artifact.entry)?;
        inspect_stage(&layout, stage)?;
        Ok(entry)
    }

    /// Create an empty, managed sibling of the final version folder for extraction.
    /// Callers must close any outputs and remove temporary download files before recording.
    pub(super) fn create_stage(&mut self) -> Result<&Path> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        if self.stage.is_some() || self.pending.is_some() {
            return Err(InstallError::new(
                ErrorCode::InstallFailed,
                "job already has a staging directory",
            ));
        }
        self.vacant(&layout, &layout.read()?)?;
        layout.create_harness()?;
        Ok(&self.stage.insert(new_stage(&layout, ".install")?).path)
    }

    fn inventory_stage(&self) -> Result<Record> {
        let layout = self.store.layout(self.harness);
        let stage = self.stage.as_ref().ok_or_else(|| {
            InstallError::new(ErrorCode::InstallFailed, "job has no staging directory")
        })?;
        inspect_stage(&layout, stage)?;
        let record = Record::from_stage(
            &stage.path,
            stage.directory,
            self.target.artifact.clone(),
            self.target.sign_ins.clone(),
            stage.name.clone(),
        )?;
        inspect_stage(&layout, stage)?;
        Ok(record)
    }

    #[cfg(test)]
    pub(super) fn record_placement(
        &mut self,
        recheck: impl FnOnce() -> Result<InstallTarget>,
    ) -> Result<()> {
        if self.prepared.is_none() {
            self.prepared = Some(self.inventory_stage()?);
        }
        self.record_checked(Authorization::Fixture(Box::new(recheck)))
    }

    fn record_checked(&mut self, authorization: Authorization<'_>) -> Result<()> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let mut state = layout.read()?;
        self.vacant(&layout, &state)?;
        let record = self.prepared.take().ok_or_else(|| {
            InstallError::new(
                ErrorCode::InstallFailed,
                "job has no verified staged inventory",
            )
        })?;
        let stage = self.stage.as_ref().expect("inventory belongs to staging");
        layout.agree(&stage.name, &record)?;
        self.pending = Some(record.directory);
        state.versions.insert(self.target.folder.clone(), record);
        authorization.apply(self, None, |_| layout.write(&state))
    }

    /// [`Self::publish_placement`], again while a virus scanner still looks at the new files.
    /// Between the tries nobody has to wait for the install state's lock.
    pub(super) async fn publish_patiently(&mut self) -> Result<()> {
        #[cfg(not(test))]
        let mut retry = Retry::default();
        #[cfg(test)]
        let mut retry = Retry::on(true);
        loop {
            let error = match self.place()? {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            match retry.after(&error) {
                Some(pause) => tokio::time::sleep(pause).await,
                None => return Err(self.not_placed(error)),
            }
        }
    }

    /// Publish without replacing even an empty directory that appears after recording.
    /// The selection stays unchanged until `commit`. If publication fails, abort or drop
    /// the job to discard its pending record and clean its staging directory.
    #[cfg(test)]
    pub(super) fn publish_placement(&mut self) -> Result<()> {
        self.place()?.map_err(|error| self.not_placed(error))
    }

    fn not_placed(&self, error: io::Error) -> InstallError {
        let code = if error.kind() == io::ErrorKind::AlreadyExists {
            ErrorCode::Conflict
        } else {
            ErrorCode::InstallFailed
        };
        let layout = self.store.layout(self.harness);
        InstallError::io(code, &layout.child(&self.target.folder), error)
    }

    /// One try to publish. The inner error is the rename's own: nothing has changed then, and
    /// another try starts from the same state.
    fn place(&mut self) -> Result<io::Result<()>> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let state = layout.read()?;
        let stage = self.stage.as_ref().ok_or_else(|| {
            InstallError::new(ErrorCode::InstallFailed, "job has no staging directory")
        })?;
        if self.pending_record(&state).is_none() {
            return Err(InstallError::new(
                ErrorCode::Conflict,
                "job's placed record is missing or changed",
            ));
        }
        let version = &self.target.folder;
        let path = layout.child(version);
        if self.occupied(&layout)? {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "version path is occupied",
            ));
        }
        layout.agree(&stage.name, &state.versions[version])?;
        // Make the record durable before the final-name directory can appear.
        layout.sync_publication()?;
        inspect_stage(&layout, stage)?;
        // Check the spelling again just before rename; the exclusive rename also
        // arbitrates a racing creation at the actual destination.
        if self.occupied(&layout)? {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "version path is occupied",
            ));
        }
        #[cfg(test)]
        if self
            .store
            .0
            .held
            .try_update(SeqCst, SeqCst, |held| held.checked_sub(1))
            .is_ok()
        {
            return Ok(Err(io::Error::from_raw_os_error(32)));
        }
        if let Err(error) = publish_new(&stage.path, &path) {
            return Ok(Err(error));
        }
        self.stage = None;
        layout.sync_publication().map(Ok)
    }

    #[cfg(test)]
    pub(super) fn commit(
        &mut self,
        probed_version: &str,
        outgoing: OutgoingSelection<'_>,
        recheck: impl FnOnce() -> Result<InstallTarget>,
    ) -> Result<()> {
        if probed_version != self.target.version {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &self.store.layout(self.harness).child(&self.target.folder),
                format!(
                    "probe reported {probed_version:?}, expected {:?}",
                    self.target.version
                ),
            ));
        }
        let reported = match outgoing {
            OutgoingSelection::Usable(version) => Some(version),
            _ => None,
        };
        self.commit_checked(
            None,
            outgoing,
            reported,
            Authorization::Fixture(Box::new(recheck)),
        )
    }

    fn commit_checked(
        &mut self,
        probed_directory: Option<DirectoryId>,
        outgoing: OutgoingSelection<'_>,
        reported_previous: Option<&str>,
        authorization: Authorization<'_>,
    ) -> Result<()> {
        let active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let mut state = layout.read()?;
        let version = &self.target.folder;
        if self.stage.is_some()
            || (self.pending.is_some() && self.pending_record(&state).is_none())
            || !self.occupied(&layout)?
        {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &layout.child(version),
                "job's candidate was not published",
            ));
        }
        let (_, identity) = self.matching(&layout, &state)?;
        if probed_directory.is_some_and(|probed| identity != probed) {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &layout.child(version),
                "verified candidate was replaced after probing",
            ));
        }
        layout.check_owned(&state)?;
        let changing = state.selected.as_ref() != Some(version);
        let mut intact = None;
        if changing {
            let expected = match outgoing {
                OutgoingSelection::None => None,
                OutgoingSelection::Usable(version)
                | OutgoingSelection::Unusable(version)
                | OutgoingSelection::Unanswered(version) => Some(version),
            };
            if expected != state.selected.as_deref() {
                return Err(InstallError::new(
                    ErrorCode::Conflict,
                    "outgoing selection changed",
                ));
            }
            if let OutgoingSelection::Usable(previous) | OutgoingSelection::Unanswered(previous) =
                outgoing
            {
                match layout.agree(previous, &state.versions[previous]) {
                    Ok(directory) => intact = Some((previous, directory)),
                    Err(error) if error.kind == ErrorCode::Conflict => (),
                    Err(error) => return Err(error),
                }
            }
        }
        authorization.apply(
            self,
            reported_previous.filter(|_| intact.is_some()),
            |previous_allowed| {
                if !self.occupied(&layout)? || layout.child_id(version)? != Some(identity) {
                    return Err(InstallError::at(
                        ErrorCode::Conflict,
                        &layout.child(version),
                        "verified candidate was replaced before commit",
                    ));
                }
                if changing {
                    let previous = intact.filter(|_| previous_allowed);
                    let answered = matches!(outgoing, OutgoingSelection::Usable(_));
                    if let Some((previous, _)) = previous.filter(|_| answered) {
                        state.rollback = Some(previous.to_owned());
                    } else if state.rollback.as_ref() == Some(version) {
                        state.rollback = None;
                    }
                    state.selected = Some(version.clone());
                    for (name, record) in &mut state.versions {
                        if name != version && record.phase == Phase::Placed {
                            record.phase = Phase::Retired;
                        }
                    }
                    if let Some((previous, directory)) = previous.filter(|_| !answered) {
                        // Like a published version that was never selected: it stays until
                        // another one is, and an install that selects it asks it first.
                        let record = state.versions.get_mut(previous);
                        let record = record.expect("the outgoing version is recorded");
                        record.phase = Phase::Placed;
                        record.directory = directory;
                    }
                }
                let record = state
                    .versions
                    .get_mut(version)
                    .expect("matching record was checked");
                record.phase = Phase::Committed;
                record.directory = identity;
                record.staging_name = None;
                layout.write(&state)
            },
        )?;
        self.pending = None;
        self.store.0.selection.send_replace(());
        if let Err(error) = prune(&layout, state, &active) {
            tracing::warn!(%error, "could not prune extra private harness versions");
        }
        Ok(())
    }

    /// Finish a failed job and report cleanup refusal to the caller. Even when cleanup
    /// refuses, releasing this permit frees the active job slot.
    #[cfg(test)]
    pub(super) fn abort(mut self) -> Result<()> {
        self.cleanup()
    }

    fn check_target(&self, current: &InstallTarget) -> Result<()> {
        let target = &self.target;
        if current.version == target.version
            && current.folder == target.folder
            && current.artifact == target.artifact
            && current.sign_ins == target.sign_ins
        {
            Ok(())
        } else {
            Err(InstallError::new(
                ErrorCode::Conflict,
                "eligible default or artifact identity changed during install",
            ))
        }
    }

    fn pending_record<'a>(&self, state: &'a State) -> Option<&'a Record> {
        state.versions.get(&self.target.folder).filter(|record| {
            record.phase == Phase::Placed
                && self.target.same_files(record)
                && Some(record.directory) == self.pending
        })
    }

    fn cleanup(&mut self) -> Result<()> {
        let active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let placed = (|| {
            if let Some(identity) = self.pending.take() {
                let mut state = layout.read()?;
                if let Some(record) = state.versions.get(&self.target.folder).filter(|record| {
                    record.directory == identity
                        && record.phase == Phase::Placed
                        && self.target.same_files(record)
                }) {
                    layout.delete_version(&self.target.folder, record, &active)?;
                    state.versions.remove(&self.target.folder);
                    layout.write(&state)?;
                }
            }
            Ok(())
        })();
        let staged = if let Some(stage) = self.stage.take() {
            layout.delete_owned_tree(&stage.name, stage.directory)
        } else {
            Ok(())
        };
        drop(active);
        self.clear_scratch();
        placed.and(staged)
    }

    #[cfg(test)]
    pub(super) fn simulate_stop(mut self) {
        self.stage = None;
        self.pending = None;
    }

    fn occupied(&self, layout: &Layout<'_>) -> Result<bool> {
        let mut exact = false;
        let version = &self.target.folder;
        let key = name_key(version);
        for name in layout.names()? {
            let Some(name) = name.to_str() else { continue };
            if name == version {
                exact = true;
            } else if name_key(name) == key {
                return Err(InstallError::at(
                    ErrorCode::Conflict,
                    &layout.child(version),
                    format!("version name collides with {name:?}"),
                ));
            }
        }
        if exact {
            layout.child_id(version)?;
        }
        Ok(exact)
    }

    fn vacant(&self, layout: &Layout<'_>, state: &State) -> Result<()> {
        if self.occupied(layout)? || state.versions.contains_key(&self.target.folder) {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &layout.child(&self.target.folder),
                "version path or its record is occupied",
            ));
        }
        Ok(())
    }

    fn matching<'a>(
        &self,
        layout: &Layout<'_>,
        state: &'a State,
    ) -> Result<(&'a Record, DirectoryId)> {
        let version = &self.target.folder;
        let record = state
            .versions
            .get(version)
            .filter(|record| self.target.same_files(record))
            .ok_or_else(|| {
                InstallError::at(
                    ErrorCode::Conflict,
                    &layout.child(version),
                    "occupied version is foreign or its recorded artifact differs",
                )
            })?;
        let directory = layout.agree(version, record)?;
        Ok((record, directory))
    }
}

pub(super) fn package_sources(packages: &[PackageDownload]) -> Result<Vec<download::Source>> {
    packages
        .iter()
        .map(|package| download::package_source(&package.name, &package.url))
        .collect()
}

/// Download `packages` from `sources`, in their order, each into a file of `spool`.
pub(super) async fn fetch_packages(
    packages: &[PackageDownload],
    sources: Vec<download::Source>,
    spool: impl Fn() -> Result<File>,
    folder: &Path,
    mut sums: Sums,
    report: &mut (impl FnMut(DownloadProgress) + Send),
) -> Result<Vec<File>> {
    let mut files = Vec::with_capacity(packages.len());
    for (source, package) in sources.into_iter().zip(packages) {
        sums.after -= package.bytes;
        let file = download::verified(
            source,
            spool()?,
            &package.sha256,
            Some(package.bytes),
            |progress| report(sums.with(progress)),
        )
        .await
        .map_err(|error| {
            let reason = format!("package {:?}: {}", package.name, error.reason);
            InstallError { reason, ..error }
        })?;
        sums.before += file_size(&file, folder)?;
        files.push(file);
    }
    Ok(files)
}

/// Unpack `files`, the downloads of `packages` in their order, into the places below `stage`
/// that `folders` name.
pub(super) fn unpack_packages(
    stage: &Path,
    folders: &[SignInFolder],
    packages: &[PackageDownload],
    mut files: Vec<File>,
    check_stage: impl Fn() -> Result<()>,
) -> Result<()> {
    let wanted = folders.iter().flat_map(|it| &it.packages);
    // In the order of their folders, so that a package is there before one inside it.
    for (place, sha256) in wanted.collect::<BTreeMap<_, _>>() {
        let index = packages
            .iter()
            .position(|package| package.sha256 == *sha256)
            .expect("every package has a download");
        let folder = stage.join(place);
        check_stage()?;
        disk::create_below(stage, place)?;
        let file = &mut files[index];
        file.rewind()
            .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &folder, error))?;
        archive::extract_package(file, &folder, &check_stage).map_err(|error| {
            let reason = format!("{place}: {}", error.reason);
            InstallError { reason, ..error }
        })?;
    }
    Ok(())
}

/// The other downloads of a job, around the one that runs.
#[derive(Clone, Copy)]
pub(super) struct Sums {
    /// Received by those that are done.
    pub before: u64,
    /// The listed sizes of those still to come.
    pub after: u64,
    /// The size of all of them, when the list says it.
    pub listed: Option<u64>,
}

impl Sums {
    /// The counts over all downloads.
    fn with(self, progress: DownloadProgress) -> DownloadProgress {
        let around = |bytes| self.before + bytes + self.after;
        DownloadProgress {
            received_bytes: self.before + progress.received_bytes,
            total_bytes: self.listed.or(progress.total_bytes.map(around)),
        }
    }
}

fn file_size(file: &File, folder: &Path) -> Result<u64> {
    let metadata = file.metadata();
    metadata
        .map(|metadata| metadata.len())
        .map_err(|error| InstallError::io(ErrorCode::InstallFailed, folder, error))
}

fn new_stage(layout: &Layout<'_>, prefix: &str) -> Result<Stage> {
    loop {
        let name = format!("{prefix}-{}", uuid::Uuid::new_v4());
        let path = layout.child(&name);
        // Check the managed parent again immediately before creating a sibling.
        layout.child_id(&name)?;
        match private_fs::create_dir(&path) {
            Ok(()) => {
                let directory = layout.child_id(&name)?.ok_or_else(|| {
                    InstallError::at(
                        ErrorCode::UnsafePath,
                        &path,
                        "staging directory disappeared",
                    )
                })?;
                return Ok(Stage {
                    name,
                    path,
                    directory,
                });
            }
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => (),
            Err(error) => return Err(InstallError::io(ErrorCode::InstallFailed, &path, error)),
        }
    }
}

fn inspect_stage(layout: &Layout<'_>, stage: &Stage) -> Result<()> {
    if layout.child_id(&stage.name)? != Some(stage.directory) {
        return Err(InstallError::at(
            ErrorCode::Conflict,
            &stage.path,
            "staging directory is missing or has a different identity",
        ));
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
#[path = "staging_tests.rs"]
mod staging_tests;

impl Drop for InstallJob {
    fn drop(&mut self) {
        if let Err(error) = self.cleanup() {
            tracing::warn!(%error, "could not clean up private harness install job");
        }
    }
}
