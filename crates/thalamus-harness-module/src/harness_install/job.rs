use std::{
    io,
    path::{Path, PathBuf},
};

use thalamus_harness_support::private_fs;

use crate::harness_versions::EligibleDefault;

use super::{
    archive,
    disk::{self, DirectoryId, Layout, Record, State},
    download, probe, prune, ArtifactId, ArtifactPlatform, DownloadProgress, ErrorCode, Harness,
    InstallError, InstallStore, Phase, Result,
};

/// Identity of a job's initial default or of a freshly revalidated eligible default.
/// Construct from a current, authorized list; the URL does not enter the identity.
#[derive(Debug, Clone)]
pub struct InstallTarget {
    version: String,
    artifact: ArtifactId,
    url: String,
}

impl From<&EligibleDefault<'_>> for InstallTarget {
    fn from(default: &EligibleDefault<'_>) -> Self {
        Self {
            version: default.version.into(),
            artifact: default.artifact.into(),
            url: default.artifact.url.clone(),
        }
    }
}

/// The caller probes the outgoing selection outside the install-state lock, and reports
/// whether it remains usable under the same list as the commit check.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OutgoingSelection<'a> {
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
pub struct InstallJob {
    store: InstallStore,
    harness: Harness,
    target: InstallTarget,
    stage: Option<Stage>,
    scratch: Option<Stage>,
    pending: Option<DirectoryId>,
}

pub(super) fn begin(
    store: &InstallStore,
    harness: Harness,
    target: InstallTarget,
) -> Result<InstallJob> {
    disk::check_version(&target.version)?;
    disk::check_relative(&target.artifact.entry)?;
    if !disk::is_digest(&target.artifact.sha256) {
        return Err(InstallError::new(
            ErrorCode::InstallFailed,
            "listed artifact has an invalid SHA-256",
        ));
    }
    let mut active = store.lock(harness)?;
    if active.job {
        return Err(InstallError::busy());
    }
    store.check_paths(harness)?;
    active.job = true;
    Ok(InstallJob {
        store: store.clone(),
        harness,
        target,
        stage: None,
        scratch: None,
        pending: None,
    })
}

impl InstallJob {
    /// Fetch, verify and probe a vacant native candidate. On success the caller still
    /// needs to record, publish and select it under the current-list checks. This job
    /// cleans its own staging on failure and keeps the previous selection unchanged.
    pub async fn download_and_stage(
        self,
        name_key: impl Fn(&str) -> String + Send + 'static,
        report: impl FnMut(DownloadProgress) + Send,
    ) -> Result<Self> {
        let platform = ArtifactPlatform::native().ok_or_else(|| {
            InstallError::new(
                ErrorCode::InstallFailed,
                "unsupported native artifact platform",
            )
        })?;
        let mut job = self.download_for(platform, name_key, report).await?;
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
        name_key: impl Fn(&str) -> String + Send + 'static,
        mut report: impl FnMut(DownloadProgress) + Send,
    ) -> Result<Self> {
        report(DownloadProgress::default());
        platform.check_artifact(self.harness, &self.target.artifact)?;
        let uri = download::loopback_uri(&self.target.url)?;
        self.create_stage(&name_key)?;
        self.scratch = Some(new_stage(
            &self.store.layout(self.harness),
            ".install-work",
        )?);
        let folder = self.checked_stage(self.scratch.as_ref())?;
        let file = tempfile::tempfile_in(&folder)
            .map_err(|error| InstallError::at(ErrorCode::InstallFailed, &folder, error))?;
        let file = download::verified(uri, file, &self.target.artifact.sha256, report).await?;
        // The blocking task owns the job while it writes. If the waiter is dropped, the
        // staging cleanup cannot race the still-running extractor.
        tokio::task::spawn_blocking(move || {
            let stage = self.checked_stage(self.stage.as_ref())?;
            archive::extract(file, &stage, &self.target.artifact, &name_key, || {
                self.checked_stage(self.stage.as_ref()).map(|_| ())
            })?;
            let entry = self.staged_entry()?;
            platform.check_entry(&entry)?;
            Ok(self)
        })
        .await
        .map_err(|error| InstallError::new(ErrorCode::InstallFailed, error.to_string()))?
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

    /// Resolve an occupied target for reselection, or return `None` for a vacant path.
    /// `name_key` applies Unicode Normalization Form KC (NFKC), Unicode case folding,
    /// and trailing-dot/space stripping.
    /// Use the same key function for every check of the target throughout the job.
    pub fn existing(&self, name_key: &impl Fn(&str) -> String) -> Result<Option<PathBuf>> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let state = layout.read()?;
        if !self.occupied(&layout, name_key)? {
            if state.versions.contains_key(&self.target.version) {
                return Err(InstallError::at(
                    ErrorCode::Conflict,
                    &layout.child(&self.target.version),
                    "version has a record but its directory is missing",
                ));
            }
            return Ok(None);
        }
        let (record, _) = self.matching(&layout, &state)?;
        Ok(Some(
            layout
                .child(&self.target.version)
                .join(&record.artifact.entry),
        ))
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
    pub fn create_stage(&mut self, name_key: &impl Fn(&str) -> String) -> Result<&Path> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        if self.stage.is_some() || self.pending.is_some() {
            return Err(InstallError::new(
                ErrorCode::InstallFailed,
                "job already has a staging directory",
            ));
        }
        self.vacant(&layout, &layout.read()?, name_key)?;
        layout.create_harness()?;
        Ok(&self.stage.insert(new_stage(&layout, ".install")?).path)
    }

    /// Write the placed record before publishing. The caller has already checked the
    /// download against the artifact, extracted it, and verified the executable.
    pub fn record_placement(
        &mut self,
        name_key: &impl Fn(&str) -> String,
        recheck: impl FnOnce() -> Result<InstallTarget>,
    ) -> Result<()> {
        let _active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let mut state = layout.read()?;
        self.vacant(&layout, &state, name_key)?;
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
        self.check_target(recheck()?)?;
        state.versions.insert(self.target.version.clone(), record);
        self.pending = Some(stage.directory);
        layout.write(&state)
    }

    /// Publish without replacing even an empty directory that appears after recording.
    /// The selection stays unchanged until `commit`. If publication fails, abort or drop
    /// the job to discard its pending record and clean its staging directory.
    pub fn publish_placement(
        &mut self,
        name_key: &impl Fn(&str) -> String,
        recheck: impl FnOnce() -> Result<InstallTarget>,
    ) -> Result<()> {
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
        if self.occupied(&layout, name_key)? {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "version path is occupied",
            ));
        }
        layout.agree(&stage.name, &state.versions[version])?;
        // Make the record durable before the final-name directory can appear.
        layout.sync_publication()?;
        self.check_target(recheck()?)?;
        inspect_stage(&layout, stage)?;
        // Check the spelling again just before rename; the exclusive rename also
        // arbitrates a racing creation at the actual destination.
        if self.occupied(&layout, name_key)? {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &path,
                "version path is occupied",
            ));
        }
        disk::publish_new(&stage.path, &path).map_err(|error| {
            let code = if error.kind() == io::ErrorKind::AlreadyExists {
                ErrorCode::Conflict
            } else {
                ErrorCode::InstallFailed
            };
            InstallError::at(code, &path, error)
        })?;
        self.stage = None;
        layout.sync_publication()
    }

    /// Verify the candidate still agrees, recheck the current list and switch selection
    /// atomically. Use `probed_version` from this job, never a declared config version.
    /// An error leaves the previous selection unchanged; call `abort` or drop the job.
    pub fn commit(
        &mut self,
        probed_version: &str,
        outgoing: OutgoingSelection<'_>,
        name_key: &impl Fn(&str) -> String,
        recheck: impl FnOnce() -> Result<InstallTarget>,
    ) -> Result<()> {
        let active = self.store.lock(self.harness)?;
        let layout = self.store.layout(self.harness);
        let mut state = layout.read()?;
        let version = &self.target.version;
        if probed_version != version {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &layout.child(version),
                format!("probe reported {probed_version:?}, expected {version:?}"),
            ));
        }
        if self.stage.is_some()
            || (self.pending.is_some() && self.pending_record(&state).is_none())
            || !self.occupied(&layout, name_key)?
        {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &layout.child(version),
                "job's candidate was not published",
            ));
        }
        let (_, identity) = self.matching(&layout, &state)?;
        layout.check_owned(&state)?;
        if state.selected.as_ref() != Some(version) {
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
                    Ok(_) => state.rollback = Some(previous.to_owned()),
                    Err(error) if error.kind == ErrorCode::Conflict => (),
                    Err(error) => return Err(error),
                }
            }
            if state.rollback.as_ref() == Some(version) {
                state.rollback = None;
            }
            state.selected = Some(version.clone());
            for (name, record) in &mut state.versions {
                if name != version && record.phase == Phase::Placed {
                    record.phase = Phase::Retired;
                }
            }
        }
        self.check_target(recheck()?)?;
        if !self.occupied(&layout, name_key)? || layout.child_id(version)? != Some(identity) {
            return Err(InstallError::at(
                ErrorCode::Conflict,
                &layout.child(version),
                "verified candidate was replaced before commit",
            ));
        }
        let record = state
            .versions
            .get_mut(version)
            .expect("matching record was checked");
        record.phase = Phase::Committed;
        record.directory = identity;
        record.staging_name = None;
        layout.write(&state)?;
        self.pending = None;
        if let Err(error) = prune(&layout, state, &active) {
            tracing::warn!(%error, "could not prune extra private harness versions");
        }
        Ok(())
    }

    /// Finish a failed job and report cleanup refusal to the caller. Even when cleanup
    /// refuses, releasing this permit frees the active job slot.
    pub fn abort(mut self) -> Result<()> {
        self.cleanup()
    }

    fn check_target(&self, current: InstallTarget) -> Result<()> {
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

    fn occupied(&self, layout: &Layout<'_>, name_key: &impl Fn(&str) -> String) -> Result<bool> {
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

    fn vacant(
        &self,
        layout: &Layout<'_>,
        state: &State,
        name_key: &impl Fn(&str) -> String,
    ) -> Result<()> {
        if self.occupied(layout, name_key)? || state.versions.contains_key(&self.target.version) {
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
            Err(error) => return Err(InstallError::at(ErrorCode::InstallFailed, &path, error)),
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
        if let Ok(mut active) = self.store.lock(self.harness) {
            active.job = false;
        }
    }
}
