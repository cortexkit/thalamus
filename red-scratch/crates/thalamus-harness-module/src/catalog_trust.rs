//! Whether the model catalog on this computer is still trusted.
//!
//! Model Catalog writes one small file, `fusiform/catalog-trust.json`. While it says
//! `withdrawn`, no new model request may go out that was built from the catalog, and after
//! a recovery the file names another trust id, so whatever was read before the withdrawal
//! has to be read again first. Everything here that launches a program or sends a model
//! request asks one [`Checker`].
//!
//! The file can be missing (an older Model Catalog doesn't write it) or lost. Then
//! `catalog.status`, which carries the same object, decides. A withdrawal must survive all
//! of this, also while Model Catalog is down and across a restart of this module, so the
//! last object seen is kept in an owner-only marker beside the saved model facts.

use crate::runner::catalog_trust::TrustState;
pub(crate) use crate::runner::catalog_trust::{Held, TrustRefusal};
use crate::runner::effort_catalog::{Catalog, POLL};
use fusiform_protocol::{read_catalog_trust, CatalogTrust, CatalogTrustState, CatalogUse};
use serde::{Deserialize, Serialize};
use std::{
    io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, MutexGuard, OnceLock, Weak,
    },
    time::{Duration, Instant},
};

#[cfg(test)]
pub(crate) mod tests;

/// Where a launched program finds the trust file, and the id its model facts were read
/// under. A program with a path and no id holds no catalog data.
pub(crate) const FILE_ENV: &str = "CORTEXKIT_MODEL_FACTS_TRUST";
pub(crate) const ID_ENV: &str = "CORTEXKIT_MODEL_FACTS_TRUST_ID";

/// The last object seen, in the folder of the saved model facts.
const MARKER: &str = "trust.json";
/// How long one read of the file is reused.
const REUSE: Duration = Duration::from_secs(1);
/// How long a status answer stands in for a missing file: until the next poll answers.
const ANSWER_LASTS: Duration = POLL.saturating_add(Duration::from_secs(30));
/// How soon Model Catalog is asked again after it didn't answer, or while a withdrawal is
/// remembered that the file no longer shows.
const ASK_AGAIN: Duration = Duration::from_secs(15);
/// How long a missing or unreadable file is read again before Model Catalog is asked: it
/// can be in the middle of being replaced.
const SETTLE: Duration = Duration::from_millis(100);
const SETTLE_STEP: Duration = Duration::from_millis(10);

/// What is known of the trust state now.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum State {
    /// The object Model Catalog publishes. Never a withdrawn one.
    Known(CatalogTrust),
    /// Model Catalog has no trust object, and this computer never saw one: it can't have
    /// withdrawn anything.
    NoTrustObject,
    Withdrawn,
    /// The file is missing or can't be read, and Model Catalog doesn't answer.
    Unchecked,
}

impl State {
    /// Whether a request built from `held` may go out.
    pub(crate) fn check(&self, held: &Held) -> Result<(), TrustRefusal> {
        match (self, held) {
            (Self::Withdrawn, _) => Err(TrustRefusal::Withdrawn),
            (Self::Unchecked, _) => Err(TrustRefusal::Unchecked),
            // An id names a catalog that a Model Catalog without trust objects, or a
            // computer without a first release, doesn't serve.
            (Self::NoTrustObject, Held::Data(Some(_))) => Err(TrustRefusal::Changed),
            (Self::NoTrustObject, _) | (Self::Known(_), Held::NoCatalogData) => Ok(()),
            (Self::Known(trust), Held::Data(None))
                if trust.state == CatalogTrustState::FirstReleasePending =>
            {
                Ok(())
            }
            (Self::Known(trust), Held::Data(id)) => match trust.permits(id.as_deref()) {
                CatalogUse::Current => Ok(()),
                CatalogUse::Refresh => Err(TrustRefusal::Changed),
                CatalogUse::Withdrawn => Err(TrustRefusal::Withdrawn),
            },
        }
    }
}

/// What the marker file holds.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Marker {
    #[serde(flatten)]
    trust: CatalogTrust,
    /// Beside a withdrawn object: the id that was trusted before. Each change of state gets
    /// a new id, so a file that shows this one again is an old copy and releases nothing.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replaced: Option<String>,
}

#[derive(Clone, Debug, Default)]
enum Seen {
    #[default]
    Never,
    Object(Marker),
    /// The marker is there and can't be read, so an object was seen, but not which.
    Damaged,
}

#[derive(Clone, Debug)]
enum File {
    Found(CatalogTrust),
    Missing,
    Unreadable,
}

#[derive(Clone, Debug)]
enum Answer {
    Trust(CatalogTrust),
    NoTrustObject,
    None,
}

#[derive(Default)]
struct Inner {
    seen: Seen,
    /// The marker differs from `seen` and is still to be written.
    unsaved: bool,
    /// When this process noted the withdrawal in `seen`. A status answer to an earlier
    /// question can't end it.
    withdrawn_at: Option<Instant>,
    file: Option<(Instant, File)>,
    answer: Option<(Instant, Answer)>,
    /// When Model Catalog was last asked, answered or not.
    asked: Option<Instant>,
}

impl Inner {
    fn withdrawn(&self) -> Option<&Marker> {
        match &self.seen {
            Seen::Object(marker) if marker.trust.state == CatalogTrustState::Withdrawn => {
                Some(marker)
            }
            _ => None,
        }
    }

    fn note(&mut self, trust: CatalogTrust, replaced: Option<String>) {
        let marker = Marker { trust, replaced };
        if !matches!(&self.seen, Seen::Object(seen) if *seen == marker) {
            self.seen = Seen::Object(marker);
            self.unsaved = true;
        }
    }

    fn note_withdrawn(&mut self, trust: CatalogTrust) {
        let shown = match &self.file {
            Some((_, File::Found(file))) if file.state == CatalogTrustState::Verified => {
                Some(file.id.clone())
            }
            _ => None,
        };
        let replaced = match &self.seen {
            Seen::Object(seen) if seen.trust.id == trust.id => return,
            Seen::Object(seen) if seen.trust.state == CatalogTrustState::Withdrawn => {
                shown.or_else(|| seen.replaced.clone())
            }
            Seen::Object(seen) if seen.trust.state == CatalogTrustState::Verified => {
                shown.or_else(|| Some(seen.trust.id.clone()))
            }
            _ => shown,
        };
        tracing::warn!(target: "model_facts", id = %trust.id, reason = %trust.reason,
            "the model catalog was withdrawn; nothing built from it is sent any more");
        self.withdrawn_at = Some(Instant::now());
        self.note(trust, replaced);
    }

    /// Take in what the file shows.
    fn note_file(&mut self, trust: CatalogTrust) {
        match (trust.state, self.withdrawn()) {
            (CatalogTrustState::Withdrawn, _) => self.note_withdrawn(trust),
            (CatalogTrustState::Verified, Some(marker))
                if marker.replaced.as_ref() == Some(&trust.id) => {}
            (CatalogTrustState::Verified, _) => self.note(trust, None),
            // Written only on a computer that never had a catalog, so it ends nothing.
            (CatalogTrustState::FirstReleasePending, Some(_)) => {}
            (CatalogTrustState::FirstReleasePending, None) => self.note(trust, None),
        }
    }

    /// The state, and whether Model Catalog has to be asked to be sure of it.
    fn state(&self) -> (State, bool) {
        let file = self.file.as_ref().map(|(_, file)| file);
        if self.withdrawn().is_some() {
            let shown = matches!(file, Some(File::Found(file)) if file.state == CatalogTrustState::Withdrawn);
            let asked = self.asked.is_some_and(|at| at.elapsed() < ASK_AGAIN);
            return (State::Withdrawn, !shown && !asked);
        }
        match file {
            Some(File::Found(trust)) => return (State::Known(trust.clone()), false),
            Some(File::Missing | File::Unreadable) | None => {}
        }
        // Without any sign of a trust object, there is nothing to be sure of.
        let never = matches!(self.seen, Seen::Never) && !matches!(file, Some(File::Unreadable));
        let answer = self
            .answer
            .as_ref()
            .filter(|(at, answer)| {
                // Nobody answered on a computer that never saw a trust object: it may go
                // on as before, so nothing is gained by asking before every send.
                let lasts = if matches!(answer, Answer::None) && !never {
                    ASK_AGAIN
                } else {
                    ANSWER_LASTS
                };
                at.elapsed() < lasts
            })
            .map(|(_, answer)| answer);
        let state = match (answer, &self.seen) {
            (Some(Answer::Trust(trust)), _) => State::Known(trust.clone()),
            // The object seen may have been a withdrawn one.
            (_, Seen::Damaged) => State::Unchecked,
            (Some(Answer::NoTrustObject), _) => State::NoTrustObject,
            (Some(Answer::None) | None, _) if never => State::NoTrustObject,
            (Some(Answer::None) | None, _) => State::Unchecked,
        };
        (state, answer.is_none())
    }
}

/// The one reader of the trust state in this process.
pub(crate) struct Checker {
    this: Weak<Self>,
    /// Model Catalog's file. `None` when this computer's data folder can't be resolved.
    file: Option<PathBuf>,
    /// The saved facts' folder, which holds the marker. `None` keeps nothing.
    dir: Option<PathBuf>,
    /// Whether this process owns the marker. A tool that only looks at another
    /// installation's folder must not write there.
    owns_marker: AtomicBool,
    catalog: OnceLock<Weak<Catalog>>,
    asking: tokio::sync::Mutex<()>,
    inner: Mutex<Inner>,
}

impl std::fmt::Debug for Checker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Checker").field("file", &self.file).finish()
    }
}

/// The trust file of the CortexKit data folder this module's own folder `root` is in.
#[cfg(not(test))]
fn trust_file(_root: &Path) -> Option<PathBuf> {
    match cortexkit_paths::cortexkit_data_dir() {
        Ok(data) => Some(fusiform_protocol::catalog_trust_path(&data)),
        Err(error) => {
            tracing::warn!(target: "model_facts", %error, "could not resolve the CortexKit data folder");
            None
        }
    }
}

/// A test must not read the trust file of the computer it runs on.
#[cfg(test)]
fn trust_file(root: &Path) -> Option<PathBuf> {
    Some(fusiform_protocol::catalog_trust_path(root))
}

impl Checker {
    fn new(file: Option<PathBuf>, dir: Option<PathBuf>) -> Arc<Self> {
        let seen = match dir.as_ref().map(|dir| std::fs::read(dir.join(MARKER))) {
            None => Seen::Never,
            Some(Ok(bytes)) => serde_json::from_slice(&bytes).map_or(Seen::Damaged, Seen::Object),
            Some(Err(error)) if error.kind() == io::ErrorKind::NotFound => Seen::Never,
            Some(Err(_)) => Seen::Damaged,
        };
        Arc::new_cyclic(|this| Self {
            this: this.clone(),
            file,
            dir,
            owns_marker: AtomicBool::new(false),
            catalog: OnceLock::new(),
            asking: tokio::sync::Mutex::new(()),
            inner: Mutex::new(Inner {
                seen,
                ..Inner::default()
            }),
        })
    }

    /// The checker of the module data folder `root`.
    pub(crate) fn open(root: &Path) -> Arc<Self> {
        Self::new(trust_file(root), Some(crate::model_facts::folder(root)))
    }

    /// A checker that knows of no trust object, for a build with no data folder.
    pub(crate) fn untracked() -> Arc<Self> {
        Self::new(None, None)
    }

    /// Keep the marker from now on, and write what was seen so far.
    pub(crate) fn own_marker(&self) {
        self.owns_marker.store(true, Ordering::SeqCst);
        self.save(&mut self.inner());
    }

    /// Ask `catalog` for its status when the file doesn't tell.
    pub(crate) fn attach(&self, catalog: &Arc<Catalog>) {
        let _ = self.catalog.set(Arc::downgrade(catalog));
    }

    /// The file a launched program is told to check.
    pub(crate) fn file(&self) -> Option<&Path> {
        self.file.as_deref()
    }

    fn inner(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn save(&self, inner: &mut Inner) {
        if !inner.unsaved || !self.owns_marker.load(Ordering::SeqCst) {
            return;
        }
        let (Some(dir), Seen::Object(marker)) = (&self.dir, &inner.seen) else {
            return;
        };
        let written = serde_json::to_vec(marker)
            .map_err(io::Error::from)
            .and_then(|bytes| {
                crate::model_facts::prepare(dir)?;
                thalamus_holder::record::write_private_atomically(&dir.join(MARKER), &bytes)
            });
        match written {
            Ok(()) => inner.unsaved = false,
            Err(error) => {
                tracing::warn!(target: "model_facts", %error, "could not save the model catalog's trust state")
            }
        }
    }

    /// Read the file unless the last read is recent enough.
    fn read(&self, inner: &mut Inner) {
        if inner
            .file
            .as_ref()
            .is_some_and(|(at, _)| at.elapsed() <= REUSE)
        {
            return;
        }
        let file = match self.file.as_deref().map(read_catalog_trust) {
            Some(Ok(trust)) => File::Found(trust),
            Some(Err(error)) if error.kind() != io::ErrorKind::NotFound => {
                if !matches!(inner.file, Some((_, File::Unreadable))) {
                    tracing::warn!(target: "model_facts", %error, "the model catalog's trust file can't be read");
                }
                File::Unreadable
            }
            Some(Err(_)) | None => File::Missing,
        };
        let found = match &file {
            File::Found(trust) => Some(trust.clone()),
            _ => None,
        };
        // Set first: a withdrawal noted below compares the file with what was seen before.
        inner.file = Some((Instant::now(), file));
        if let Some(trust) = found {
            // An answer that says otherwise is older than the file, and must not come back
            // when the file goes missing.
            if !matches!(&inner.answer, Some((_, Answer::Trust(answer))) if answer.id == trust.id) {
                inner.answer = None;
            }
            inner.note_file(trust);
        }
        self.save(inner);
    }

    fn look(&self) -> (State, bool) {
        let mut inner = self.inner();
        self.read(&mut inner);
        inner.state()
    }

    /// The state from what this computer holds. When only Model Catalog could tell, it is
    /// asked in the background, and a later call has its answer.
    pub(crate) fn local(&self) -> State {
        let (state, ask) = self.look();
        if ask && self.catalog.get().is_some() {
            if let (Some(this), Ok(runtime)) =
                (self.this.upgrade(), tokio::runtime::Handle::try_current())
            {
                if this.asking.try_lock().is_ok() {
                    runtime.spawn(async move { this.ask().await });
                }
            }
        }
        state
    }

    /// The state now, asking Model Catalog first when nothing here tells.
    pub(crate) async fn state(&self) -> State {
        let (state, ask) = self.look();
        if !ask {
            return state;
        }
        self.ask().await;
        self.look().0
    }

    /// Read a file that is missing or can't be read again, until it can be or it clearly
    /// isn't just being replaced.
    async fn settle(&self) {
        if self.file.is_none() {
            return;
        }
        let until = Instant::now() + SETTLE;
        while !matches!(self.inner().file, Some((_, File::Found(_)))) && Instant::now() < until {
            tokio::time::sleep(SETTLE_STEP).await;
            let mut inner = self.inner();
            inner.file = None;
            self.read(&mut inner);
        }
    }

    async fn ask(&self) {
        let _one = self.asking.lock().await;
        if !self.look().1 {
            return;
        }
        self.settle().await;
        if !self.look().1 {
            return;
        }
        match self.catalog.get().and_then(Weak::upgrade) {
            // The answer, or its absence, comes in through `TrustState`.
            Some(catalog) => {
                catalog.status().await;
            }
            None => self.status_unanswered(),
        }
    }

    /// Whether a model request built from `held` may go out now.
    pub(crate) async fn check(&self, held: &Held) -> Result<(), TrustRefusal> {
        self.state().await.check(held)
    }

    /// The trust period work admitted now belongs to. `None` when there is no trust object,
    /// or none that would let it send.
    pub(crate) fn period(&self) -> Option<Held> {
        match self.local() {
            State::Known(trust) if trust.state == CatalogTrustState::Verified => {
                Some(Held::Data(Some(trust.id)))
            }
            State::Known(_) => Some(Held::NoCatalogData),
            _ => None,
        }
    }

    /// Read the file again at the next check, for a test that changed it.
    #[cfg(test)]
    pub(crate) fn expire(&self) {
        self.inner().file = None;
    }
}

impl TrustState for Checker {
    fn status_answered(&self, asked: Instant, trust: Option<&CatalogTrust>) {
        let mut inner = self.inner();
        inner.asked = Some(Instant::now());
        let Some(trust) = trust.cloned() else {
            inner.answer = Some((asked, Answer::NoTrustObject));
            return;
        };
        self.read(&mut inner);
        let file_shows =
            |state| matches!(&inner.file, Some((_, File::Found(file))) if file.state == state);
        match trust.state {
            CatalogTrustState::Withdrawn => inner.note_withdrawn(trust.clone()),
            CatalogTrustState::Verified => {
                let later = inner.withdrawn_at.is_none_or(|at| asked > at);
                // The file is newer than any answer while it can be read, except that it
                // can be an old copy: the answer to a later question tells.
                let ends_withdrawal = inner.withdrawn().is_some()
                    && later
                    && !file_shows(CatalogTrustState::Withdrawn);
                let only_source = inner.withdrawn().is_none()
                    && !matches!(&inner.file, Some((_, File::Found(_))));
                if ends_withdrawal || only_source {
                    inner.note(trust.clone(), None);
                }
            }
            CatalogTrustState::FirstReleasePending => {
                if matches!(inner.seen, Seen::Never) {
                    inner.note(trust.clone(), None);
                }
            }
        }
        inner.answer = Some((asked, Answer::Trust(trust)));
        self.save(&mut inner);
    }

    fn status_unanswered(&self) {
        let mut inner = self.inner();
        let now = Instant::now();
        inner.asked = Some(now);
        // An answer outlives a failed question until its own time is up.
        let answered = inner.answer.as_ref().is_some_and(|(at, answer)| {
            !matches!(answer, Answer::None) && now.duration_since(*at) < ANSWER_LASTS
        });
        if !answered {
            inner.answer = Some((now, Answer::None));
        }
    }

    fn refused_as_withdrawn(&self) {
        let mut inner = self.inner();
        // Model Catalog writes the file before it refuses a read.
        inner.file = None;
        self.read(&mut inner);
        if inner.withdrawn().is_none() {
            inner.note_withdrawn(CatalogTrust {
                format: fusiform_protocol::CatalogTrustFormat::V1,
                state: CatalogTrustState::Withdrawn,
                // The refusal came without its object. A withdrawn id is never compared
                // with anything, so any valid one will do.
                id: "0".repeat(32),
                since_ms: crate::now().0 as i64,
                key_list_seq: 0,
                reason: "Model Catalog refused a read".into(),
            });
            self.save(&mut inner);
        }
    }

    fn permits(&self, id: Option<&str>) -> bool {
        self.local()
            .check(&Held::Data(id.map(str::to_owned)))
            .is_ok()
    }
}

/// How a host asks the module's [`Checker`], which the module gives it as it starts. A host
/// that has none yet, as in most tests, knows of no trust object and refuses nothing.
#[derive(Default)]
pub(crate) struct Gate(
    OnceLock<Arc<Checker>>,
    /// What the host's programs are launched with, for a host that launches them with
    /// catalog data.
    OnceLock<Arc<crate::holder_launch::compat::Compat>>,
);

impl Gate {
    pub(crate) fn set(&self, checker: Arc<Checker>) {
        let _ = self.0.set(checker);
    }

    pub(crate) fn set_launches(&self, compat: Arc<crate::holder_launch::compat::Compat>) {
        self.set(compat.trust.clone());
        let _ = self.1.set(compat);
    }

    pub(crate) fn stale(&self) -> bool {
        self.1.get().is_some_and(|compat| compat.facts_stale())
    }

    /// Make sure that a program could be launched, or a turn could start, now.
    pub(crate) async fn prepare(&self) -> Result<(), TrustRefusal> {
        match (self.0.get(), self.1.get()) {
            (_, Some(compat)) => compat.launch_catalog().await.map(drop),
            (Some(checker), None) => checker.check(&Held::NoCatalogData).await,
            (None, None) => Ok(()),
        }
    }

    /// Why no turn may start on any program now, whatever it holds. Reads local state only.
    pub(crate) fn turn(&self) -> Option<TrustRefusal> {
        self.0.get()?.local().check(&Held::NoCatalogData).err()
    }

    pub(crate) fn period(&self) -> Option<Held> {
        self.0.get()?.period()
    }

    pub(crate) async fn check(&self, held: &Held) -> Result<(), TrustRefusal> {
        match self.0.get() {
            Some(checker) => checker.check(held).await,
            None => Ok(()),
        }
    }
}
