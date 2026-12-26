//! The Pi that a person installed: where it is, and what CortexKit runs of it.
//!
//! A Pi that is only found on the computer is left alone. Once something needs it (a chat on
//! Pi, an import of one, or the person's yes in an app) it is set up: CortexKit copies the
//! package ([`own_copy`]) and fetches the sign-in plugins that the signed version list names.
//! From then on each start of a Pi looks at the person's again, so an update of theirs, or a
//! newer set of plugins, counts from the next start on. A running Pi keeps the files it was
//! started from, and files that no Pi uses any more are deleted.
//!
//! Everything lies in `hosts/pi` in the module's data folder: `set-up.json`, a folder
//! `own-<version>-<digest>` for each copy and `sign-ins-<revision>-<digest>` for each set.

mod files;
pub(crate) mod find;
mod own_copy;

use std::{
    collections::BTreeMap,
    fs, io,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering::SeqCst},
        Arc, Mutex, MutexGuard,
    },
    time::Duration,
};

use serde::{Deserialize, Serialize};
use tokio::sync::watch;

use crate::{
    config::HostedHeadsConfig,
    harness_discovery::{DiscoverableHarness, Unusable},
    harness_install::{DownloadProgress, FailureCause, InstallError, SignInPlugin, SignInSet},
    harness_ops::StatusReader,
    harness_programs::NotStarted,
    harness_versions::{in_range, Harness},
    private_fs,
    runner::program_refusal::NoProgram,
    runtime_trees::RuntimeTree,
    vault_relay::share::Plugin,
};
use files::Uses;
use find::Package;
use own_copy::Plan;

pub(crate) const PI: DiscoverableHarness = DiscoverableHarness::Pi;

const FOLDER: &str = "hosts/pi";
const RECORD: &str = "set-up.json";
/// The folder of the tree of our extension that Pi loads; it loads the rest itself.
const LOADER: &str = "loader";
/// How long an install waits for Pi's models before it says it is done without them.
const MODELS_WITHIN: Duration = Duration::from_secs(90);

/// The sign-in plugins in the order Pi loads them, which is part of a launch's identity.
const PLUGINS: [Plugin; 4] = [
    Plugin::Anthropic,
    Plugin::OpenAi,
    Plugin::Claustrum,
    Plugin::Antigravity,
];

/// Where the plugins keep their own state, in the module's data folder: by default they
/// would use the files of the person's Pi.
const PROVIDER_AUTH: &str = "provider-auth";
const ANTHROPIC_STATE: &str = "pi-anthropic-auth.json";
const STATE_FILES: [(&str, &str); 3] = [
    ("PI_OPENAI_AUTH_FILE", "pi-openai-auth.json"),
    ("PI_OPENAI_AUTH_STATE_FILE", "pi-openai-auth-state.json"),
    ("PI_ANTIGRAVITY_AUTH_FILE", "pi-antigravity-auth.json"),
];
/// The person's settings of CortexKit's Claude sign-in, beside this module's.
const CLAUDE_SETTINGS: &str = "anthropic-auth.jsonc";

/// `set-up.json`.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
struct Record {
    /// Something needed Pi. `false` once the person had CortexKit's copy removed: chats that
    /// are still stored don't bring it back then, but new work does.
    needed: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    set_up: Option<SetUp>,
}

/// What a Pi started now runs from.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct SetUp {
    version: String,
    /// The copy's folder in `hosts/pi`, and Pi's script in it.
    copy: String,
    entry: PathBuf,
    /// The folder of the person's Node.
    node: PathBuf,
    /// The folder of the sign-in plugins in `hosts/pi`, and by each one's id its own in it.
    sign_ins: String,
    plugins: BTreeMap<String, PathBuf>,
}

pub(crate) fn folder(root: &Path) -> PathBuf {
    FOLDER
        .split('/')
        .fold(root.to_owned(), |at, part| at.join(part))
}

/// The record in the data folder `root`, if there is one. An error is one that can't be read
/// now or is damaged: it could name what is in use, and that the person removed Pi, so nothing
/// is deleted then and no chat has Pi set up again.
fn stored_record(root: &Path) -> io::Result<Option<Record>> {
    match fs::read(folder(root).join(RECORD)) {
        Ok(bytes) => Ok(Some(serde_json::from_slice(&bytes)?)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// Whether a record was read and isn't one.
fn damaged(error: &io::Error) -> bool {
    use io::ErrorKind::{InvalidData, UnexpectedEof};
    matches!(error.kind(), InvalidData | UnexpectedEof)
}

fn read_record(root: &Path) -> Option<Record> {
    stored_record(root).unwrap_or_else(|error| {
        tracing::warn!(target: "lifecycle", %error, "the record of Pi's set-up can't be read");
        None
    })
}

/// Whether a Pi was set up in the data folder `root`, and not removed since.
pub(crate) fn is_set_up(root: &Path) -> bool {
    read_record(root).is_some_and(|record| record.needed && record.set_up.is_some())
}

/// `base`, a Pi without a section in `config.json`, with the program, plugins and files that
/// the last set-up in the data folder `root` recorded. `None` before one.
pub(crate) fn located(root: &Path, base: &HostedHeadsConfig) -> Option<HostedHeadsConfig> {
    // As the module's own reader names it: the paths are part of a launch's identity.
    #[cfg(unix)]
    let root = &root.canonicalize().unwrap_or_else(|_| root.to_owned());
    let set_up = read_record(root)?.set_up?;
    Some(set_up.fill(root, base.clone()))
}

impl SetUp {
    fn fill(&self, root: &Path, mut hosted: HostedHeadsConfig) -> HostedHeadsConfig {
        let folder = folder(root);
        let extension = RuntimeTree::Pi.folder(root);
        let state = root.join(PROVIDER_AUTH);
        hosted.pi = folder.join(&self.copy).join(&self.entry);
        hosted.node = self.node.clone();
        hosted.loader = Some(extension.join(LOADER));
        let sign_ins = folder.join(&self.sign_ins);
        hosted.plugins = Some(
            PLUGINS
                .iter()
                .filter_map(|plugin| self.plugins.get(plugin.id()))
                .map(|plugin| sign_ins.join(plugin))
                .collect(),
        );
        for (name, file) in STATE_FILES {
            let file = state.join(file).to_string_lossy().into_owned();
            hosted.env.insert(name.into(), file);
        }
        let found = hosted.found.get_or_insert_default();
        found.extension = extension;
        found.auth_file = state.join(ANTHROPIC_STATE);
        if !found.user_folder.as_os_str().is_empty() {
            let settings = found.user_folder.join(CLAUDE_SETTINGS);
            hosted.env.insert(
                "ANTHROPIC_AUTH_SETTINGS_FILE".into(),
                settings.to_string_lossy().into_owned(),
            );
        }
        hosted
    }
}

type OnExtension = Box<dyn FnOnce(&Path) + Send>;

/// The person's Pi for the running module.
pub(crate) struct PersonsPi {
    reader: Arc<StatusReader>,
    /// Held while something is set up or deleted. The copies and sets of plugins whose files
    /// were counted since the module started: a computer that lost power can have left one
    /// incomplete.
    counted: tokio::sync::Mutex<Vec<String>>,
    /// The folders that Pis being started run from.
    starting: Arc<Mutex<BTreeMap<String, usize>>>,
    /// Woken when Pi became needed, was set up anew or was removed.
    changed: watch::Sender<()>,
    /// The copy whose models were last listed.
    listed: watch::Sender<Option<String>>,
    /// An install waits for Pi's models.
    asking: AtomicBool,
    /// Told once where this build's extension lies, before a Pi can load it.
    extension: Mutex<Option<OnExtension>>,
    /// This process holds the data folder for itself, so what nobody uses may go.
    may_delete: AtomicBool,
}

/// Keeps the files of a Pi that is being started. Let go of it once the Pi has its holder's
/// record, or didn't start.
pub(crate) struct Hold {
    starting: Arc<Mutex<BTreeMap<String, usize>>>,
    uses: Uses,
}

impl Hold {
    /// Note beside the record of `holder`, which is about to start its Pi, what that Pi
    /// runs from. The Pi can outlive this module, and the next one keeps the files by it.
    pub(crate) fn note(&self, root: &Path, holder: &str) -> io::Result<()> {
        self.uses.note(root, holder)
    }
}

impl Drop for Hold {
    fn drop(&mut self) {
        let mut starting = lock(&self.starting);
        for name in self.uses.names() {
            if let Some(count) = starting.get_mut(name) {
                *count -= 1;
                if *count == 0 {
                    starting.remove(name);
                }
            }
        }
    }
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

fn failed(what: &str, error: io::Error) -> InstallError {
    InstallError::failed(
        FailureCause::of_io(&error, FailureCause::Internal),
        format!("{what}: {error}"),
    )
}

impl PersonsPi {
    pub(crate) fn new(reader: Arc<StatusReader>) -> Arc<Self> {
        let pi = Arc::new(Self {
            reader,
            counted: Default::default(),
            starting: Default::default(),
            changed: watch::Sender::new(()),
            listed: watch::Sender::new(None),
            asking: false.into(),
            extension: Default::default(),
            may_delete: false.into(),
        });
        pi.reader.set_pi(&pi);
        pi
    }

    fn root(&self) -> &Path {
        self.reader.root()
    }

    fn folder(&self) -> PathBuf {
        folder(self.root())
    }

    /// Whether something needed Pi since CortexKit's copy was last removed.
    pub(crate) fn needed(&self) -> bool {
        read_record(self.root()).is_some_and(|record| record.needed)
    }

    pub(crate) fn is_set_up(&self) -> bool {
        is_set_up(self.root())
    }

    /// An install was asked for and still waits for Pi's models.
    pub(crate) fn asking(&self) -> bool {
        self.asking.load(SeqCst)
    }

    pub(crate) fn changes(&self) -> watch::Receiver<()> {
        self.changed.subscribe()
    }

    /// Something needs Pi. The module sets it up in the background.
    pub(crate) fn need(&self) -> io::Result<()> {
        let record = match stored_record(self.root()) {
            Ok(record) => record.unwrap_or_default(),
            // A damaged one is written anew, and what it named is made anew.
            Err(error) if damaged(&error) => Record::default(),
            Err(error) => return Err(error),
        };
        if !record.needed {
            self.write(&Record {
                needed: true,
                ..record
            })?;
            tracing::info!(target: "lifecycle", "Pi is needed now");
            self.changed.send_replace(());
        }
        Ok(())
    }

    /// Chats on Pi are stored here. They need it, unless the person had it removed.
    pub(crate) fn need_for_stored_chats(&self) -> io::Result<()> {
        match stored_record(self.root())? {
            Some(_) => Ok(()),
            None => self.need(),
        }
    }

    fn write(&self, record: &Record) -> io::Result<()> {
        let folder = self.folder();
        make_private(self.root(), &folder)?;
        thalamus_holder::record::write_private_atomically(
            &folder.join(RECORD),
            &serde_json::to_vec(record)?,
        )
    }

    /// `base` with what a Pi started now runs from, set up first where it isn't.
    pub(crate) async fn launch(
        &self,
        base: &HostedHeadsConfig,
    ) -> Result<(HostedHeadsConfig, Hold), NotStarted> {
        let mut counted = self.counted.lock().await;
        let unanswered = |error: InstallError| NotStarted::Unanswered(error.into());
        let (set_up, changed) = self.set_up(&mut counted).await?;
        let uses = Uses {
            copy: set_up.copy.clone(),
            sign_ins: set_up.sign_ins.clone(),
        };
        for name in uses.names() {
            *lock(&self.starting).entry(name.to_owned()).or_default() += 1;
        }
        let hold = Hold {
            starting: self.starting.clone(),
            uses,
        };
        let record = Record {
            needed: true,
            set_up: Some(set_up.clone()),
        };
        if changed {
            self.write(&record)
                .map_err(|error| unanswered(failed("recording Pi's set-up", error)))?;
            tracing::info!(target: "lifecycle", version = %set_up.version, copy = %set_up.copy,
                sign_ins = %set_up.sign_ins, "Pi is set up");
            self.changed.send_replace(());
            self.delete_unused();
        }
        Ok((set_up.fill(self.root(), base.clone()), hold))
    }

    /// What a Pi started now runs from, and whether that differs from the record.
    async fn set_up(&self, counted: &mut Vec<String>) -> Result<(SetUp, bool), NotStarted> {
        let broken = |why: String| NotStarted::Missing(NoProgram::Broken(why));
        let unanswered = |error: InstallError| NotStarted::Unanswered(error.into());
        let (package, node) = self.reader.persons_pi().await?;
        let plan = plan(&package).await.map_err(unanswered)?;
        let last = read_record(self.root()).and_then(|record| record.set_up);
        let copy = self.folder().join(&plan.name);
        let have_copy = copy.join(&plan.entry).is_file()
            && (counted.contains(&plan.name) || blocking(move || files::is_complete(&copy)).await);
        let sets = self.reader.pi_sign_in_sets().await;
        // Without a list, or with one that names no plugins, the last set goes on.
        let kept = match &last {
            Some(last) if sets.is_empty() => {
                let plugins = last.plugins.values().cloned().collect();
                self.have_set(counted, &last.sign_ins, plugins)
                    .await
                    .then_some(last)
            }
            _ => None,
        };
        if sets.is_empty() && kept.is_none() {
            let why = if self.reader.has_list() {
                "CortexKit's list of tested versions names no sign-ins for Pi yet, so chats can't run on it. Try again later."
            } else {
                "Pi's sign-ins can't be fetched: CortexKit has no current list of tested versions. Check the network and try again."
            };
            return Err(NotStarted::Unanswered(Unusable::new(
                FailureCause::DownloadFailed,
                why,
            )));
        }
        let missing = match sets.first() {
            Some(set) => {
                let have = self.have_set(counted, &set.name, plugin_folders(set)).await;
                (!have).then(|| set.bytes())
            }
            None => None,
        };
        let work = self.make(&package, &node, &plan, have_copy, sets, counted);
        let chosen = if have_copy && missing.is_none() {
            work.await
        } else {
            let progress = DownloadProgress {
                received_bytes: 0,
                total_bytes: missing,
            };
            self.reader.store().as_job(PI, progress, work).await
        }
        .map_err(unanswered)?;
        if !counted.contains(&plan.name) {
            counted.push(plan.name.clone());
        }
        let (sign_ins, plugins) = match (chosen, kept) {
            (Some(Ok(chosen)), _) => chosen,
            (Some(Err(why)), _) => return Err(broken(why)),
            (None, Some(last)) => (last.sign_ins.clone(), last.plugins.clone()),
            (None, None) => unreachable!("a set or the last one"),
        };
        self.prepare_extension().await.map_err(unanswered)?;
        let set_up = SetUp {
            version: package.version,
            copy: plan.name,
            entry: plan.entry,
            node: find::node_folder(&node).expect("a chosen Node has a folder"),
            sign_ins,
            plugins,
        };
        let changed = last.as_ref() != Some(&set_up) || !self.needed();
        Ok((set_up, changed))
    }

    /// Whether the set of sign-in plugins `name` is there with all its files. `plugins` are
    /// the plugins' folders in it.
    async fn have_set(&self, counted: &mut Vec<String>, name: &str, plugins: Vec<PathBuf>) -> bool {
        let folder = self.folder().join(name);
        if counted.iter().any(|counted| counted == name) {
            return folder.is_dir();
        }
        let complete = blocking(move || files::is_complete_set(&folder, &plugins)).await;
        if complete {
            counted.push(name.to_owned());
        }
        complete
    }

    /// Copy the package, unless it is there, and fetch the first of `sets` whose plugins the
    /// package's version can load. `None` without a set, and a reason when none can be
    /// loaded.
    async fn make(
        &self,
        package: &Package,
        node: &Path,
        plan: &Plan,
        have_copy: bool,
        sets: Vec<SignInSet>,
        counted: &mut Vec<String>,
    ) -> Result<Option<Result<(String, BTreeMap<String, PathBuf>), String>>, InstallError> {
        make_private(self.root(), &self.folder()).map_err(|error| failed("Pi's folder", error))?;
        if !have_copy {
            self.copy(package, node, plan).await?;
        }
        let mut refused = None;
        for set in sets {
            let folder = self.folder().join(&set.name);
            let have = self
                .have_set(counted, &set.name, plugin_folders(&set))
                .await;
            let set = if have {
                set
            } else {
                let stage = files::Stage::new(&self.folder())
                    .map_err(|error| failed("Pi's folder", error))?;
                let store = self.reader.store();
                let set = set
                    .fetch(stage.path(), |progress| store.report(PI, progress))
                    .await?;
                let fetched = stage.path().to_owned();
                in_background(move || files::count(&fetched)).await?;
                stage
                    .publish(&folder)
                    .map_err(|error| failed("Pi's sign-ins", error))?;
                set
            };
            let plugins = set.plugins_in(Path::new(""));
            match unloadable(&folder, &plugins, &package.version) {
                None => {
                    let plugins = plugins
                        .into_iter()
                        .map(|plugin| (plugin.plugin, plugin.folder))
                        .collect();
                    return Ok(Some(Ok((set.name, plugins))));
                }
                Some(why) => {
                    refused.get_or_insert(why);
                }
            }
        }
        Ok(refused.map(Err))
    }

    async fn copy(
        &self,
        package: &Package,
        node: &Path,
        wanted: &Plan,
    ) -> Result<(), InstallError> {
        let started = std::time::Instant::now();
        let stage =
            files::Stage::new(&self.folder()).map_err(|error| failed("Pi's folder", error))?;
        let to = stage.path().to_owned();
        let source = package.clone();
        let written = tokio::task::spawn_blocking(move || {
            let plan = Plan::of(&source)?;
            plan.write(&to)?;
            files::count(&to)?;
            // Whoever updates the package while it is read changes what the plan says of it.
            Ok::<_, io::Error>((Plan::of(&source)? == plan).then_some(plan))
        })
        .await
        .map_err(|error| InstallError::failed(FailureCause::Internal, error.to_string()))?
        .map_err(|error| failed("copying Pi", error))?;
        if written.as_ref() != Some(wanted) {
            return Err(InstallError::failed(
                FailureCause::DoesntStart,
                "Pi was changed while CortexKit copied it, which an update does. Try again.",
            ));
        }
        let scratch = tempfile::tempdir().map_err(|error| failed("trying Pi", error))?;
        let reported = crate::harness_install::reported(
            Harness::Pi,
            &stage.path().join(&wanted.entry),
            scratch.path(),
            Some(node),
        )
        .await?;
        if reported != package.version {
            return Err(InstallError::failed(
                FailureCause::DoesntStart,
                format!("the copy of Pi {} says it is {reported}", package.version),
            ));
        }
        stage
            .publish(&self.folder().join(&wanted.name))
            .map_err(|error| failed("copying Pi", error))?;
        tracing::info!(target: "lifecycle", copy = %wanted.name,
            ms = started.elapsed().as_millis() as u64, "copied the person's Pi");
        Ok(())
    }

    /// Call `told` with the folder of this build's extension once it is written.
    pub(crate) fn on_extension(&self, told: impl FnOnce(&Path) + Send + 'static) {
        *lock(&self.extension) = Some(Box::new(told));
    }

    /// Write this build's extension if it isn't there, and make the folder of the plugins'
    /// state, which only the owner may read.
    pub(crate) async fn prepare_extension(&self) -> Result<(), InstallError> {
        let root = self.root().to_owned();
        let tree = in_background(move || {
            let tree = RuntimeTree::Pi.prepare(&root)?;
            make_private(&root, &root.join(PROVIDER_AUTH))?;
            Ok(tree)
        })
        .await?;
        let told = lock(&self.extension).take();
        in_background(move || {
            if let Some(told) = told {
                told(&tree);
            }
            Ok(())
        })
        .await
    }

    /// The models of the Pi that was set up last were asked.
    pub(crate) fn models_listed(&self) {
        let copy = read_record(self.root())
            .and_then(|record| record.set_up)
            .map(|set_up| set_up.copy);
        self.listed.send_replace(copy);
    }

    /// Set Pi up because a person asked for it, and tell when its models are known too.
    pub(crate) fn install(self: &Arc<Self>) -> Result<(), InstallError> {
        self.need().map_err(|error| failed("Pi's folder", error))?;
        if self.asking.swap(true, SeqCst) {
            return Ok(());
        }
        let pi = self.clone();
        tokio::spawn(async move {
            let result = pi.launch(&HostedHeadsConfig::default()).await;
            let why = match &result {
                Err(NotStarted::Unanswered(why)) => Some(&why.reason),
                Err(NotStarted::Missing(NoProgram::Broken(why))) => Some(why),
                _ => None,
            };
            if let Some(why) = why {
                tracing::warn!(target: "lifecycle", %why, "Pi can't be set up");
                pi.reader.store().fail(PI, why);
            }
            if let Some(copy) = result.ok().map(|(_, hold)| hold.uses.copy.clone()) {
                let mut listed = pi.listed.subscribe();
                let _ = tokio::time::timeout(
                    MODELS_WITHIN,
                    listed.wait_for(|listed| listed.as_deref() == Some(&*copy)),
                )
                .await;
            }
            pi.asking.store(false, SeqCst);
        });
        Ok(())
    }

    /// Delete CortexKit's copies and plugins, unless a Pi runs from one. The person's own Pi
    /// stays as it is.
    pub(crate) async fn remove(&self) -> Result<(), InstallError> {
        let mut counted = self.counted.lock().await;
        let used = files::in_use(self.root(), self.starting())
            .map_err(|error| failed("the records of running Pis", error))?;
        if self.asking() || !used.is_empty() {
            return Err(InstallError::busy());
        }
        // The record goes first: what it names is about to be missing.
        self.write(&Record::default())
            .map_err(|error| failed("recording Pi's removal", error))?;
        counted.clear();
        self.changed.send_replace(());
        files::delete_others(&self.folder(), &[]).map_err(|error| failed("Pi's files", error))
    }

    /// From now on this process alone uses the data folder.
    pub(crate) async fn clean_up_from_now(&self) {
        self.may_delete.store(true, SeqCst);
        self.clean_up().await;
    }

    /// Delete the copies and plugins that no Pi uses, now or at its next start.
    pub(crate) async fn clean_up(&self) {
        let _counted = self.counted.lock().await;
        self.delete_unused();
    }

    fn starting(&self) -> Vec<String> {
        lock(&self.starting).keys().cloned().collect()
    }

    /// Only with [`Self::counted`] held: nothing is being made then.
    fn delete_unused(&self) {
        if !self.may_delete.load(SeqCst) {
            return;
        }
        let root = self.root();
        let result = (|| {
            let mut keep = files::in_use(root, self.starting())?;
            if keep.is_empty() {
                // No Pi can still be reading the extension of an earlier build.
                RuntimeTree::Pi.remove_others(root)?;
            }
            if let Some(set_up) = stored_record(root)?.and_then(|record| record.set_up) {
                keep.extend([set_up.copy, set_up.sign_ins]);
            }
            files::delete_others(&self.folder(), &keep)
        })();
        if let Err(error) = result {
            tracing::warn!(target: "lifecycle", %error, "unused copies of Pi can't be deleted yet");
        }
    }
}

/// The folders of `set`'s plugins, below the set's own.
fn plugin_folders(set: &SignInSet) -> Vec<PathBuf> {
    let plugins = set.plugins_in(Path::new(""));
    plugins.into_iter().map(|plugin| plugin.folder).collect()
}

async fn plan(package: &Package) -> Result<Plan, InstallError> {
    let package = package.clone();
    tokio::task::spawn_blocking(move || Plan::of(&package))
        .await
        .map_err(|error| InstallError::failed(FailureCause::Internal, error.to_string()))?
        .map_err(|error| {
            InstallError::failed(
                FailureCause::DoesntStart,
                format!("the Pi package is incomplete: {error}"),
            )
        })
}

/// Do `work`, which writes and reads files, away from the module's other tasks.
async fn in_background<T: Send + 'static>(
    work: impl FnOnce() -> io::Result<T> + Send + 'static,
) -> Result<T, InstallError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|error| InstallError::failed(FailureCause::Internal, error.to_string()))?
        .map_err(|error| failed("Pi's folders", error))
}

async fn blocking(check: impl FnOnce() -> bool + Send + 'static) -> bool {
    tokio::task::spawn_blocking(check).await.unwrap_or(false)
}

/// Why Pi `version` can't load the plugins in `folder`: one of them says it needs another.
fn unloadable(folder: &Path, plugins: &[SignInPlugin], version: &str) -> Option<String> {
    #[derive(Deserialize)]
    struct Manifest {
        #[serde(default, rename = "peerDependencies")]
        peers: BTreeMap<String, String>,
    }
    plugins.iter().find_map(|plugin| {
        let manifest = fs::read(folder.join(&plugin.folder).join("package.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Manifest>(&bytes).ok());
        let Some(manifest) = manifest else {
            return Some(format!("CortexKit's sign-in {} for Pi is damaged", plugin.plugin));
        };
        let range = manifest.peers.get(find::PACKAGE)?;
        (in_range(version, range) == Some(false)).then(|| {
            format!(
                "CortexKit's sign-in {} needs Pi {range}, and this computer has Pi {version}. Update Pi to use it here.",
                plugin.plugin
            )
        })
    })
}

/// Make `folder`, below `root`, readable by its owner alone, with the folders on the way.
fn make_private(root: &Path, folder: &Path) -> io::Result<()> {
    let below = folder.strip_prefix(root).map_err(io::Error::other)?;
    let mut path = root.to_owned();
    for part in below.components() {
        path.push(part);
        match private_fs::create_dir(&path) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => return Err(error),
            _ => {}
        }
        if !private_fs::directory(&fs::symlink_metadata(&path)?) {
            return Err(io::Error::other(format!(
                "{} is not a directory",
                path.display()
            )));
        }
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
mod tests;
