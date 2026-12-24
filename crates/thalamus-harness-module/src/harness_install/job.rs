use std::{
    io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};

use thalamus_harness_support::private_fs;

use crate::harness_versions::{EligibleDefault, Label, ListClient};
use crate::publish_new::publish_new;

use super::{
    archive,
    disk::{self, DirectoryId, Layout, Record, State},
    download, name_key, probe, prune, ArtifactId, ArtifactPlatform, DownloadProgress, ErrorCode,
    FailureCause, Harness, InstallError, InstallStore, JobState, Phase, Result,
};

/// Identity of a job's initial default or of a freshly revalidated eligible default.
/// Construct from a current, authorized list; the URL does not enter the identity.
#[derive(Debug, Clone)]
pub struct InstallTarget {
    version: String,
    artifact: ArtifactId,
    url: String,
    bytes: Option<u64>,
}

impl From<&EligibleDefault<'_>> for InstallTarget {
    fn from(default: &EligibleDefault<'_>) -> Self {
        Self {
            version: default.version.into(),
            artifact: default.artifact.into(),
            url: default.artifact.url.clone(),
            bytes: default.artifact.bytes,
        }
    }
}

/// The caller probes the outgoing selection outside the install-state lock, and reports
/// whether it remains usable under the same list as the commit check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum OutgoingSelection<'a> {
    None,
    Usable(&'a str),
    Unusable(&'a str),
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
    disk::check_version(&target.version)?;
    disk::check_relative(&target.artifact.entry)?;
    if !disk::is_digest(&target.artifact.sha256) {
        return Err(InstallError::new(
            ErrorCode::InstallFailed,
            "listed artifact has an invalid SHA-256",
        ));
    }
    Ok(())
}

struct Lease {
    store: InstallStore,
    harness: Harness,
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
        let Ok(mut state) = self.store.jobs(self.harness) else {
            return;
        };
        let Some(JobState::Running(progress)) = *state else {
            return;
        };
        *state = match self.outcome.get_mut().ok().and_then(Option::take) {
            Some(Ok(())) => None,
            outcome => {
                let (reason, cause) = match outcome {
                    Some(Err(error)) => (error.reason, error.cause),
                    _ => (
                        "private install job stopped before completion".into(),
                        FailureCause::Internal,
                    ),
                };
                Some(JobState::Failed {
                    reason,
                    cause,
                    progress,
                })
            }
        };
    }
}

pub(super) fn start_or_join(
    store: &InstallStore,
    harness: Harness,
    target: InstallTarget,
    list: Arc<ListClient>,
    #[cfg(test)] hook: Option<Hook>,
) -> Result<DownloadProgress> {
    let mut state = store.jobs(harness)?;
    if let Some(JobState::Running(progress)) = *state {
        return Ok(progress);
    }
    validate_target(&target)?;
    let runtime = tokio::runtime::Handle::try_current().map_err(|error| {
        InstallError::new(
            ErrorCode::InstallFailed,
            format!("install job requires Tokio: {error}"),
        )
    })?;
    let progress = DownloadProgress::default();
    let job = InstallJob::new(store, harness, target);
    *state = Some(JobState::Running(progress));
    drop(state);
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
    Ok(InstallJob::new(store, harness, target))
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
                let harness = job.harness.into();
                let platform = ArtifactPlatform::native().ok_or_else(|| {
                    InstallError::new(
                        ErrorCode::InstallFailed,
                        "unsupported native artifact platform",
                    )
                })?;
                // Keep refresh from advancing the list between the check and the state
                // write. No download, probe or inventory scan runs under the list lock.
                let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    list.read(|state, trust, now| {
                        let failed = |why: String| InstallError::new(ErrorCode::InstallFailed, why);
                        if state
                            .revalidate(trust, now)
                            .map_err(|why| failed(why.to_string()))?
                            .is_none()
                        {
                            return Err(failed("no current verified harness version list".into()));
                        }
                        if let Label::KnownBroken { reason } =
                            state.label(harness, &job.target.version, trust, now)
                        {
                            return Err(failed(format!(
                                "{} is known broken: {reason}",
                                job.target.version
                            )));
                        }
                        let current = state
                            .eligible_default(harness, platform.as_str(), trust, now)
                            .map_err(|why| failed(why.to_string()))?;
                        job.check_target(&InstallTarget::from(&current))?;
                        let previous_allowed = previous.is_some_and(|version| {
                            !matches!(
                                state.label(harness, version, trust, now),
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
    fn new(store: &InstallStore, harness: Harness, target: InstallTarget) -> Self {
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
                outcome: Mutex::new(None),
            }),
        }
    }

    async fn run(mut self, list: &ListClient, #[cfg(test)] hook: Option<Hook>) -> Result<()> {
        self.store.check_paths(self.harness)?;
        self.forget_missing()?;
        let candidate = self.existing_candidate()?;
        if let Some((entry, identity)) = candidate.as_ref() {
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
            self.clear_scratch()?;
        } else {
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
            self.publish_placement()?;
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
        let outgoing = match previous.as_ref() {
            Some((name, Some(_))) => OutgoingSelection::Usable(name),
            Some((name, None)) => OutgoingSelection::Unusable(name),
            None => OutgoingSelection::None,
        };
        let reported = previous
            .as_ref()
            .and_then(|(_, version)| version.as_deref());
        self.commit_checked(
            Some(identity),
            outgoing,
            reported,
            Authorization::List(list),
        )
    }

    async fn probe_previous(&mut self) -> Result<Option<(String, Option<String>)>> {
        let layout = self.store.layout(self.harness);
        let Some((version, record)) = layout.read()?.into_selected() else {
            return Ok(None);
        };
        if version == self.target.version {
            return Ok(Some((version, None)));
        }
        match layout.agree(&version, &record) {
            Ok(_) => (),
            Err(error) if error.kind == ErrorCode::Conflict => return Ok(Some((version, None))),
            Err(error) => return Err(error),
        }
        self.scratch = Some(new_stage(&layout, ".install-work")?);
        let scratch = self.checked_stage(self.scratch.as_ref())?;
        let entry = layout.child(&version).join(&record.artifact.entry);
        layout.agree(&version, &record)?;
        let reported = probe::reported(self.harness, &entry, &scratch).await.ok();
        self.clear_scratch()?;
        Ok(Some((version, reported)))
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
        let entry = job.staged_entry()?;
        let folder = job.checked_stage(job.scratch.as_ref())?;
        probe::verify(job.harness, &entry, &folder, &job.target.version).await?;
        job.checked_stage(job.scratch.as_ref())?;
        job.clear_scratch()?;
        Ok(job)
    }

    async fn download_for(
        mut self,
        platform: ArtifactPlatform,
        mut report: impl FnMut(DownloadProgress) + Send,
    ) -> Result<Self> {
        report(DownloadProgress::default());
        platform.check_artifact(self.harness, &self.target.artifact)?;
        let source = download::source(self.harness, &self.target.url)?;
        self.create_stage()?;
        self.scratch = Some(new_stage(
            &self.store.layout(self.harness),
            ".install-work",
        )?);
        let folder = self.checked_stage(self.scratch.as_ref())?;
        let file = tempfile::tempfile_in(&folder)
            .map_err(|error| InstallError::io(ErrorCode::InstallFailed, &folder, error))?;
        let file = download::verified(
            source,
            file,
            &self.target.artifact.sha256,
            self.target.bytes,
            report,
        )
        .await?;
        // The blocking task owns the job while it writes. If the waiter is dropped, the
        // staging cleanup cannot race the still-running extractor.
        tokio::task::spawn_blocking(move || self.unpack(file, platform).map(|()| self))
            .await
            .map_err(|error| InstallError::new(ErrorCode::InstallFailed, error.to_string()))?
    }

    fn unpack(
        &mut self,
        artifact: impl io::Read + io::Seek,
        platform: ArtifactPlatform,
    ) -> Result<()> {
        let stage = self.checked_stage(self.stage.as_ref())?;
        archive::extract(artifact, &stage, &self.target.artifact, || {
            self.checked_stage(self.stage.as_ref()).map(|_| ())
        })?;
        let entry = self.staged_entry()?;
        platform.check_entry(&entry)?;
        self.prepared = Some(self.inventory_stage()?);
        Ok(())
    }

    fn checked_stage(&self, stage: Option<&Stage>) -> Result<PathBuf> {
        let stage = stage.ok_or_else(|| {
            InstallError::new(ErrorCode::InstallFailed, "job has no staging directory")
        })?;
        inspect_stage(&self.store.layout(self.harness), stage)?;
        Ok(stage.path.clone())
    }

    fn clear_scratch(&mut self) -> Result<()> {
        if let Some(scratch) = self.scratch.take() {
            self.store
                .layout(self.harness)
                .delete_owned_tree(&scratch.name, scratch.directory)?;
        }
        Ok(())
    }

    /// Drop the target's record when its folder is gone, so that the version is downloaded
    /// like a new one. The folder goes missing when somebody or a virus scanner deletes it,
    /// or when the computer stops before the staged folder gets the version's name.
    fn forget_missing(&self) -> Result<()> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let mut state = layout.read()?;
        let version = &self.target.version;
        if self.occupied(&layout)? {
            return Ok(());
        }
        let Some(record) = state.versions.remove(version) else {
            return Ok(());
        };
        if let Some(name) = &record.staging_name {
            layout.delete_owned_tree(name, record.directory)?;
        }
        if state.selected.as_ref() == Some(version) {
            // A state without a selection can't name a rollback either.
            state.selected = None;
            state.rollback = None;
        } else if state.rollback.as_ref() == Some(version) {
            state.rollback = None;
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
            if state.versions.contains_key(&self.target.version) {
                return Err(InstallError::at(
                    ErrorCode::Conflict,
                    &layout.child(&self.target.version),
                    "version has a record but its directory is missing",
                ));
            }
            return Ok(None);
        }
        let (record, identity) = self.matching(&layout, &state)?;
        Ok(Some((
            layout
                .child(&self.target.version)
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
        state.versions.insert(self.target.version.clone(), record);
        authorization.apply(self, None, |_| layout.write(&state))
    }

    /// Publish without replacing even an empty directory that appears after recording.
    /// The selection stays unchanged until `commit`. If publication fails, abort or drop
    /// the job to discard its pending record and clean its staging directory.
    pub(super) fn publish_placement(&mut self) -> Result<()> {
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
        let version = &self.target.version;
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
        publish_new(&stage.path, &path).map_err(|error| {
            let code = if error.kind() == io::ErrorKind::AlreadyExists {
                ErrorCode::Conflict
            } else {
                ErrorCode::InstallFailed
            };
            InstallError::io(code, &path, error)
        })?;
        self.stage = None;
        layout.sync_publication()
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
                &self.store.layout(self.harness).child(&self.target.version),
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
        let version = &self.target.version;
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
        let mut usable = None;
        if changing {
            let expected = match outgoing {
                OutgoingSelection::None => None,
                OutgoingSelection::Usable(version) | OutgoingSelection::Unusable(version) => {
                    Some(version)
                }
            };
            if expected != state.selected.as_deref() {
                return Err(InstallError::new(
                    ErrorCode::Conflict,
                    "outgoing selection changed",
                ));
            }
            if let OutgoingSelection::Usable(previous) = outgoing {
                match layout.agree(previous, &state.versions[previous]) {
                    Ok(_) => usable = Some(previous),
                    Err(error) if error.kind == ErrorCode::Conflict => (),
                    Err(error) => return Err(error),
                }
            }
        }
        authorization.apply(
            self,
            reported_previous.filter(|_| usable.is_some()),
            |previous_allowed| {
                if !self.occupied(&layout)? || layout.child_id(version)? != Some(identity) {
                    return Err(InstallError::at(
                        ErrorCode::Conflict,
                        &layout.child(version),
                        "verified candidate was replaced before commit",
                    ));
                }
                if changing {
                    if let Some(previous) = usable.filter(|_| previous_allowed) {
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
        if current.version == self.target.version && current.artifact == self.target.artifact {
            Ok(())
        } else {
            Err(InstallError::new(
                ErrorCode::Conflict,
                "eligible default or artifact identity changed during install",
            ))
        }
    }

    fn pending_record<'a>(&self, state: &'a State) -> Option<&'a Record> {
        state.versions.get(&self.target.version).filter(|record| {
            record.phase == Phase::Placed
                && record.artifact == self.target.artifact
                && Some(record.directory) == self.pending
        })
    }

    fn cleanup(&mut self) -> Result<()> {
        let active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let placed = (|| {
            if let Some(identity) = self.pending.take() {
                let mut state = layout.read()?;
                if let Some(record) = state.versions.get(&self.target.version).filter(|record| {
                    record.directory == identity
                        && record.phase == Phase::Placed
                        && record.artifact == self.target.artifact
                }) {
                    layout.delete_version(&self.target.version, record, &active)?;
                    state.versions.remove(&self.target.version);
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
        let scratch = self.clear_scratch();
        placed.and(staged).and(scratch)
    }

    #[cfg(test)]
    pub(super) fn simulate_stop(mut self) {
        self.stage = None;
        self.pending = None;
    }

    fn occupied(&self, layout: &Layout<'_>) -> Result<bool> {
        let mut exact = false;
        let version = &self.target.version;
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
        if self.occupied(layout)? || state.versions.contains_key(&self.target.version) {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &layout.child(&self.target.version),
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
        let version = &self.target.version;
        let record = state
            .versions
            .get(version)
            .filter(|record| record.artifact == self.target.artifact)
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
