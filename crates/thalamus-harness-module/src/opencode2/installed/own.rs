//! The OpenCode that the person installed themselves. The servers run a copy of its program
//! from the module's data folder, so that npm, Homebrew or OpenCode's own updater can replace
//! theirs at any time without touching a running chat. Nothing of theirs is written.
//!
//! A computer that merely has an OpenCode on it gets no copy, no sign-in plugins and no
//! server. All of that waits until somebody needs OpenCode here ([`Own::need`]).

use super::running::Kept;
use crate::{
    harness_discovery::{DiscoverableHarness, PrivateCandidate, SelectionMode},
    harness_install::{self, ErrorCode, Installed, JobState, SignInPlugin, VersionPin},
    harness_programs::{OwnProgram, Program, Programs},
    harness_versions::Harness,
    private_fs,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use thalamus_holder::record;

/// The store of the sign-in plugins that a person's own OpenCode runs with.
pub(crate) const SIGN_INS: DiscoverableHarness = DiscoverableHarness::OpenCodeSignIns;

const STATE_FILE: &str = "own.json";
const COPY: &str = "own-";
const STAGING: &str = ".copying-";
const PROGRAM: &str = if cfg!(windows) {
    "opencode.exe"
} else {
    "opencode"
};

/// How long the last copy still counts after the person's program was seen working. Whatever
/// updates it can take its file away, or leave half of it, for as long as a download takes.
const BEING_UPDATED: Duration = Duration::from_secs(5 * 60);

#[derive(Default, Serialize, Deserialize)]
struct State {
    /// `None` until somebody needed OpenCode or removed it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    needed: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    taken: Option<Taken>,
    /// The person's program, when its version can't be used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    unusable: Option<Seen>,
}

/// A program of the person's as it was when it was looked at.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Seen {
    program: PathBuf,
    size: u64,
    modified_ns: u64,
    version: String,
}

/// The copy that a server started now runs.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Taken {
    #[serde(flatten)]
    from: Seen,
    /// The SHA-256 of the program.
    sha256: String,
}

impl Seen {
    fn read(program: &Path, version: &str) -> io::Result<Self> {
        let metadata = fs::metadata(program)?;
        let modified = metadata.modified()?.duration_since(UNIX_EPOCH);
        Ok(Self {
            program: program.to_owned(),
            size: metadata.len(),
            modified_ns: modified.map_or(0, |since| {
                u64::try_from(since.as_nanos()).unwrap_or(u64::MAX)
            }),
            version: version.to_owned(),
        })
    }

    /// Whether the program is still the one that was looked at.
    fn unchanged(&self) -> bool {
        Self::read(&self.program, &self.version).is_ok_and(|now| now == *self)
    }
}

impl Taken {
    pub(crate) fn version(&self) -> &str {
        &self.from.version
    }

    /// The copy's folder, which its version and its content name.
    pub(super) fn folder(&self) -> String {
        format!("{COPY}{}-{}", self.from.version, &self.sha256[..12])
    }

    fn program(&self, root: &Path) -> PathBuf {
        home(root).join(self.folder()).join(PROGRAM)
    }
}

fn home(root: &Path) -> PathBuf {
    root.join("hosts").join("opencode")
}

/// The record in data folder `root`. An error is a record that is there and can't be read:
/// nothing may be deleted then, because it could name what is in use.
fn read_state(root: &Path) -> io::Result<State> {
    match fs::read(home(root).join(STATE_FILE)) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(State::default()),
        Err(error) => Err(error),
    }
}

/// Whether a record was read and isn't one.
fn damaged(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::InvalidData | io::ErrorKind::UnexpectedEof
    )
}

fn state(root: &Path) -> State {
    read_state(root).unwrap_or_else(|error| {
        tracing::warn!(target: "opencode2", %error, "the record of the person's own OpenCode can't be read");
        State::default()
    })
}

/// The copy recorded in data folder `root`, and its program.
pub(super) fn taken(root: &Path) -> Option<(Taken, PathBuf)> {
    let taken = state(root).taken?;
    let program = taken.program(root);
    Some((taken, program))
}

/// Why the person's own OpenCode can't be used, as the module last found it, while its file is
/// the same. For the doctor, which starts no program.
pub(crate) fn unusable(root: &Path) -> Option<String> {
    unusable_with_version(root).map(|(_, reason)| reason)
}

pub(crate) fn unusable_with_version(root: &Path) -> Option<(String, String)> {
    let seen = state(root).unusable.filter(Seen::unchanged)?;
    let reason = Harness::OpenCode.unsupported(&seen.version)?;
    Some((seen.version, reason))
}

pub(crate) struct Own {
    root: PathBuf,
    /// Held while the person's program is copied.
    taking: tokio::sync::Mutex<()>,
    memory: Mutex<Memory>,
}

#[derive(Default)]
struct Memory {
    /// By the folder of a copy, how many servers run from it.
    pins: BTreeMap<String, usize>,
    /// The copy whose content was compared with its record, and its file's time then.
    intact: Option<(String, SystemTime)>,
    /// When the search last found the person's program working.
    found: Option<Instant>,
    /// Whether the last search found one.
    present: bool,
    /// The set of sign-in plugins that was last downloaded by itself, and when.
    tried: Option<(String, Instant)>,
    /// Why the last start couldn't get the program or its plugins ready.
    trouble: Option<String>,
    /// Every running server's copy is held, so the others can go.
    all_held: bool,
}

/// Keeps a copy from being deleted. Hold it until its server is proven gone.
pub(crate) struct CopyPin {
    own: Arc<Own>,
    folder: String,
}

impl CopyPin {
    pub(super) fn folder(&self) -> &str {
        &self.folder
    }
}

impl Drop for CopyPin {
    fn drop(&mut self) {
        let mut memory = self.own.memory();
        if let Some(count) = memory.pins.get_mut(&self.folder) {
            *count -= 1;
            if *count == 0 {
                memory.pins.remove(&self.folder);
            }
        }
    }
}

/// How long the first start waits for the sign-in plugins, which are a few megabytes.
const SIGN_INS_WAIT: Duration = Duration::from_secs(60);

impl Programs {
    /// Follow a change of the person's own OpenCode, or of the listed sign-in plugins, for
    /// servers that already ran from it. `program` is theirs and reports `version`.
    pub(crate) async fn renew_own(&self, program: &Path, version: &str) {
        let own = self.own_opencode();
        if !own.needed() {
            return;
        }
        self.reader().renew_sign_ins(version);
        if taken(&own.root).is_some() && !own.is_taken(program) {
            // The running servers go on with the last copy if this one can't be made.
            if let Err(error) = self.take_own(program, version).await {
                tracing::warn!(target: "opencode2", %error, "the person's updated OpenCode can't be taken yet");
            }
        }
    }

    async fn take_own(&self, program: &Path, version: &str) -> Result<(Taken, CopyPin), String> {
        let own = self.own_opencode();
        let before = taken(&own.root).map(|(taken, _)| taken.folder());
        let (taken, pin) = own.take(program, version).await?;
        if before.as_deref() != Some(pin.folder()) {
            self.store().announce();
        }
        Ok((taken, pin))
    }

    /// Get the person's own OpenCode ready for a server: the copy of its program, and its
    /// sign-in plugins.
    pub(super) async fn set_up_own(&self, program: &Program) -> Result<(Installed, Kept), String> {
        let copy = async {
            match &program.own {
                Some(OwnProgram::Meanwhile(taken)) => {
                    let pin = self.own_opencode().hold(taken).await?;
                    Ok((taken.clone(), pin))
                }
                _ => self.take_own(&program.path, &program.version).await,
            }
        };
        let ((taken, copy), (sign_ins, pin)) =
            tokio::try_join!(copy, self.own_sign_ins(&program.version))?;
        let kept = Kept::Own {
            copy,
            sign_ins: pin,
        };
        let installed = Installed {
            version: kept.version(),
            executable: taken.program(&self.own_opencode().root),
            sign_ins,
        };
        Ok((installed, kept))
    }

    /// The sign-in plugins for the person's own `version`. The first time, this waits for
    /// their download.
    async fn own_sign_ins(&self, version: &str) -> Result<(Vec<SignInPlugin>, VersionPin), String> {
        let store = self.store();
        let failed = |why: &str| {
            let why = why.trim_end_matches('.');
            format!(
                "OpenCode's sign-in plugins couldn't be downloaded: {why}. CortexKit tries again."
            )
        };
        let deadline = tokio::time::Instant::now() + SIGN_INS_WAIT;
        let mut asked = false;
        loop {
            let present = match store.selected(SIGN_INS, SelectionMode::Launch) {
                // Damaged ones are downloaded again, like missing ones.
                Err(error) if error.kind == ErrorCode::Conflict => None,
                present => {
                    present.map_err(|error| format!("OpenCode's sign-in plugins: {error}"))?
                }
            };
            if let Some(PrivateCandidate {
                sign_ins,
                guard: Some(pin),
                ..
            }) = present
            {
                return Ok((sign_ins, pin));
            }
            if !std::mem::replace(&mut asked, true) {
                self.reader()
                    .fetch_sign_ins(version)
                    .await
                    .map_err(|refusal| failed(&refusal.message))?;
            }
            match store.job_state(SIGN_INS).map_err(|error| error.reason)? {
                Some(JobState::Failed { reason, .. }) => return Err(failed(&reason)),
                Some(JobState::Running(_)) if tokio::time::Instant::now() >= deadline => {
                    return Err("OpenCode's sign-in plugins are still being downloaded".into());
                }
                Some(JobState::Running(_)) => {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                // It has just ended, unless another one removed the plugins meanwhile.
                None if tokio::time::Instant::now() >= deadline => {
                    return Err(failed("they aren't there"));
                }
                None => tokio::time::sleep(Duration::from_millis(50)).await,
            }
        }
    }
}

impl Own {
    pub(crate) fn new(root: PathBuf) -> Arc<Self> {
        Arc::new(Self {
            root,
            taking: Default::default(),
            memory: Default::default(),
        })
    }

    fn memory(&self) -> MutexGuard<'_, Memory> {
        self.memory.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Change the record. Answers whether it changed.
    fn update(&self, change: impl FnOnce(&mut State)) -> io::Result<bool> {
        let _one = self.memory();
        let mut state = match read_state(&self.root) {
            Ok(state) => state,
            // A damaged record is written anew, and the copy it named is made anew from the
            // person's program.
            Err(error) if damaged(&error) => State::default(),
            Err(error) => return Err(error),
        };
        let before = serde_json::to_vec(&state)?;
        change(&mut state);
        let after = serde_json::to_vec(&state)?;
        if before == after {
            return Ok(false);
        }
        let home = home(&self.root);
        for folder in [home.parent().expect("a folder in the data folder"), &home] {
            record::private_dir(folder)?;
        }
        record::write_private_atomically(&home.join(STATE_FILE), &after)?;
        Ok(true)
    }

    /// Whether somebody needs OpenCode here: a chat, an import, a key that only runs there, or
    /// an install asked for it, and nobody has removed it since. Installing CortexKit's own
    /// copy says so too.
    pub(crate) fn needed(&self) -> bool {
        self.decided()
            .unwrap_or_else(|| harness_install::recorded(&self.root, super::OPENCODE).is_some())
    }

    /// Whether a person's request or removal has decided [`Self::needed`].
    fn decided(&self) -> Option<bool> {
        state(&self.root).needed
    }

    /// Record that OpenCode is needed. Answers whether that is new.
    pub(crate) fn need(&self) -> bool {
        self.update(|state| state.needed = Some(true))
            .unwrap_or_else(|error| {
                tracing::warn!(target: "opencode2", %error, "could not record that OpenCode is needed");
                false
            })
    }

    /// For a removal: OpenCode counts as not needed until somebody asks for it again, and the
    /// copies go. The person's own program stays.
    pub(crate) fn remove(&self) -> io::Result<()> {
        self.update(|state| {
            state.needed = Some(false);
            state.taken = None;
        })?;
        {
            let mut memory = self.memory();
            memory.found = None;
            memory.trouble = None;
        }
        self.sweep();
        Ok(())
    }

    /// Note that the search found the person's program working.
    pub(crate) fn found(&self) {
        {
            let mut memory = self.memory();
            memory.found = Some(Instant::now());
            memory.present = true;
        }
        self.note_unusable(None);
    }

    /// Note that it found none, or only `unusable`, a program and its version.
    pub(crate) fn not_found(&self, unusable: Option<(&Path, &str)>) {
        self.memory().present = false;
        self.note_unusable(unusable);
    }

    /// Whether the sign-in plugins `set` may be downloaded by itself: another set than the last
    /// one at once, the same again after `wait`.
    pub(crate) fn may_try(&self, set: &str, wait: Duration) -> bool {
        let mut memory = self.memory();
        let again = memory
            .tried
            .as_ref()
            .is_none_or(|(tried, at)| tried != set || at.elapsed() >= wait);
        if again {
            memory.tried = Some((set.to_owned(), Instant::now()));
        }
        again
    }

    #[cfg(test)]
    pub(super) fn forget_found(&self) {
        self.memory().found = None;
    }

    pub(super) fn note_trouble(&self, trouble: Option<&String>) {
        self.memory().trouble = trouble.cloned();
    }

    pub(crate) fn setup_trouble(&self) -> Option<String> {
        self.memory().trouble.clone()
    }

    /// Whether there is a program that nobody needs yet, so that nothing is started from it.
    pub(crate) fn waits(&self) -> bool {
        self.memory().present && !self.needed()
    }

    fn note_unusable(&self, found: Option<(&Path, &str)>) {
        let seen = found.and_then(|(program, version)| Seen::read(program, version).ok());
        if let Err(error) = self.update(|state| state.unusable = seen) {
            tracing::warn!(target: "opencode2", %error, "could not record the person's own OpenCode");
        }
    }

    /// The copy to go on with while the person's program is probably being updated. `broken`
    /// is a program that answered with a version that can't be used: that one was updated.
    pub(crate) fn meanwhile(&self, broken: Option<&Path>) -> Option<Taken> {
        let recent = self
            .memory()
            .found
            .is_some_and(|found| found.elapsed() < BEING_UPDATED);
        state(&self.root)
            .taken
            .filter(|taken| recent && broken != Some(&taken.from.program))
    }

    /// New servers run CortexKit's own copy, so none of the person's is kept. Answers whether
    /// there was one.
    pub(crate) fn leave(&self) -> bool {
        self.update(|state| state.taken = None).unwrap_or(false)
    }

    /// Whether `program` is the one the present copy was made of.
    fn is_taken(&self, program: &Path) -> bool {
        state(&self.root)
            .taken
            .is_some_and(|taken| taken.from.program == program && taken.from.unchanged())
    }

    /// The copy of the person's `program`, which reports `version`, for a server to run. It's
    /// made now unless the last one is of the same file.
    pub(super) async fn take(
        self: &Arc<Self>,
        program: &Path,
        version: &str,
    ) -> Result<(Taken, CopyPin), String> {
        let _one = self.taking.lock().await;
        let failed = |error: io::Error| format!("{}: {error}", program.display());
        let from = Seen::read(program, version).map_err(failed)?;
        let present = state(&self.root).taken.filter(|taken| taken.from == from);
        if let Some(taken) = present {
            if let Some(pin) = self.pin_intact(&taken).await? {
                return Ok((taken, pin));
            }
        }
        let own = self.clone();
        let source = program.to_owned();
        let (staged, sha256) = tokio::task::spawn_blocking(move || own.copy(&source))
            .await
            .map_err(|error| error.to_string())?
            .map_err(failed)?;
        let scratch = staged.path().join("scratch");
        private_fs::create_dir(&scratch).map_err(failed)?;
        let reported = harness_install::copy_reported(
            Harness::OpenCode,
            &staged.path().join(PROGRAM),
            &scratch,
            None,
        )
        .await
        .map_err(|error| format!("the copy of {}: {error}", program.display()))?;
        // The file may have been replaced since the search asked it, or while it was copied.
        if reported != version || !from.unchanged() {
            return Err(format!("{} changed while it was copied", program.display()));
        }
        let taken = Taken { from, sha256 };
        let own = self.clone();
        let place = taken.clone();
        let pin = tokio::task::spawn_blocking(move || own.place(staged, &scratch, &place))
            .await
            .map_err(|error| error.to_string())?
            .map_err(failed)?;
        self.update(|state| state.taken = Some(taken.clone()))
            .map_err(failed)?;
        self.sweep();
        tracing::info!(target: "opencode2", version, folder = pin.folder, "copied the person's own OpenCode");
        Ok((taken, pin))
    }

    /// Hold `taken` for a server to run.
    pub(super) async fn hold(self: &Arc<Self>, taken: &Taken) -> Result<CopyPin, String> {
        let _one = self.taking.lock().await;
        self.pin_intact(taken)
            .await?
            .ok_or_else(|| format!("the copy of {} is damaged", taken.from.program.display()))
    }

    async fn pin_intact(self: &Arc<Self>, taken: &Taken) -> Result<Option<CopyPin>, String> {
        let pin = self.pin(taken.folder());
        let own = self.clone();
        let taken = taken.clone();
        let intact = tokio::task::spawn_blocking(move || own.is_intact(&taken))
            .await
            .map_err(|error| error.to_string())?;
        Ok(intact.then_some(pin))
    }

    fn pin(self: &Arc<Self>, folder: String) -> CopyPin {
        *self.memory().pins.entry(folder.clone()).or_default() += 1;
        CopyPin {
            own: self.clone(),
            folder,
        }
    }

    /// Hold the copy in `folder`, from which a server of an earlier module instance runs.
    pub(super) fn pin_carried(self: &Arc<Self>, folder: &str) -> io::Result<CopyPin> {
        let named = folder.starts_with(COPY) && !folder.contains(['/', '\\']);
        if !named || !home(&self.root).join(folder).is_dir() {
            return Err(io::Error::other(format!("there is no copy {folder:?}")));
        }
        Ok(self.pin(folder.to_owned()))
    }

    /// Whether the copy still is what its record says. Its content is read again only when the
    /// file has changed since the last time.
    fn is_intact(&self, taken: &Taken) -> bool {
        let folder = taken.folder();
        let program = taken.program(&self.root);
        let modified = || {
            let metadata = fs::symlink_metadata(&program).ok()?;
            private_fs::regular(&metadata).then(|| metadata.modified().ok())?
        };
        let Some(before) = modified() else {
            return false;
        };
        let checked = (folder, before);
        if self.memory().intact.as_ref() == Some(&checked) {
            return true;
        }
        let same = digest(&program).is_ok_and(|sha256| sha256 == taken.sha256);
        if same {
            self.memory().intact = Some(checked);
        }
        same
    }

    /// Copy `program` into a new folder beside the copies. The system clones the file where it
    /// can, so that this takes no time and no space.
    fn copy(&self, program: &Path) -> io::Result<(tempfile::TempDir, String)> {
        let home = home(&self.root);
        for folder in [home.parent().expect("a folder in the data folder"), &home] {
            record::private_dir(folder)?;
        }
        let staged = tempfile::Builder::new().prefix(STAGING).tempdir_in(&home)?;
        let copy = staged.path().join(PROGRAM);
        fs::copy(program, &copy)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&copy, fs::Permissions::from_mode(0o700))?;
        }
        let sha256 = digest(&copy)?;
        fs::File::options().write(true).open(&copy)?.sync_all()?;
        Ok((staged, sha256))
    }

    fn place(
        self: &Arc<Self>,
        staged: tempfile::TempDir,
        scratch: &Path,
        taken: &Taken,
    ) -> io::Result<CopyPin> {
        fs::remove_dir_all(scratch)?;
        let pin = self.pin(taken.folder());
        let place = home(&self.root).join(taken.folder());
        if self.is_intact(taken) {
            return Ok(pin);
        }
        if place.exists() {
            // A copy that was damaged since. Servers that run from it keep their open file.
            fs::remove_dir_all(&place)?;
        }
        let staged = staged.keep();
        fs::rename(&staged, &place).inspect_err(|_| {
            let _ = fs::remove_dir_all(&staged);
        })?;
        thalamus_harness::files::sync_dir(&home(&self.root))?;
        Ok(pin)
    }

    /// From here on, copies that nothing holds are deleted: this instance alone can start
    /// servers now, and the ones that earlier instances left running hold theirs.
    pub(crate) fn all_held(&self) {
        self.memory().all_held = true;
        self.sweep();
    }

    /// Delete the copies that no server runs and a new one wouldn't, and what an interrupted
    /// copying left.
    pub(crate) fn sweep(&self) {
        let memory = self.memory();
        if !memory.all_held {
            return;
        }
        let kept = match read_state(&self.root) {
            Ok(state) => state.taken.map(|taken| taken.folder()),
            Err(error) => {
                tracing::warn!(target: "opencode2", %error, "kept every copy of OpenCode, because the record of the one in use can't be read");
                return;
            }
        };
        let Ok(entries) = fs::read_dir(home(&self.root)) else {
            return;
        };
        // A copy that is being made holds this lock.
        let copying = self.taking.try_lock().is_err();
        for entry in entries.flatten() {
            let name = entry.file_name().to_string_lossy().into_owned();
            let unused = name.starts_with(COPY)
                && kept.as_ref() != Some(&name)
                && !memory.pins.contains_key(&name);
            if unused || name.starts_with(STAGING) && !copying {
                if let Err(error) = fs::remove_dir_all(entry.path()) {
                    tracing::warn!(target: "opencode2", %error, name, "could not delete an old copy of OpenCode");
                }
            }
        }
    }
}

fn digest(path: &Path) -> io::Result<String> {
    let mut sha256 = Sha256::new();
    io::copy(&mut fs::File::open(path)?, &mut sha256)?;
    Ok(format!("{:x}", sha256.finalize()))
}

#[cfg(all(test, unix))]
mod tests;
