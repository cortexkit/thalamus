//! The Pi that a person installed: where it is, and what CortexKit runs of it.
//!
//! A Pi that is only found on the computer is left alone. Once something needs it (a chat on
//! Pi, an import of one, or the person's yes in an app) it is set up: CortexKit copies the
//! package ([`own_copy`]) and fetches the sign-in plugins that the signed version list names.
//! From then on each start of a Pi looks at the person's again, so an update of theirs, or a
//! newer set of plugins, counts from the next start on. A running Pi keeps the files it was
//! started from, and files that no Pi uses any more are deleted.
//!
//! A start waits for a download only when no set of plugins here can be used. Otherwise it
//! takes the newest one that is here, and a newer one is fetched beside it for a later start:
//! a chat has to go on when npm can't be reached.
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
        Arc, Mutex, MutexGuard, Weak,
    },
    time::Duration,
};

use serde::{Deserialize, Serialize};
use thalamus_harness::files::Retry;
use tokio::{sync::watch, task::JoinHandle, time::Instant};

use crate::{
    config::HostedHeadsConfig,
    harness_discovery::{DiscoverableHarness, Unusable},
    harness_install::{DownloadProgress, FailureCause, InstallError, SignInPlugin, SignInSet},
    harness_ops::StatusReader,
    harness_programs::NotStarted,
    harness_versions::{in_range, older_than, DefaultRefusal, Harness},
    pi_hosted::on_demand::Supervisor,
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
/// How long after a try a newer set of sign-in plugins is fetched again, while an older one
/// serves the chats.
const RENEW_AGAIN: Duration = Duration::from_secs(15 * 60);
/// How long a removal waits for the Pis that it stops, and for one that only lists its models.
const STOPPED_WITHIN: Duration = Duration::from_secs(if cfg!(test) { 2 } else { 30 });
const LOOK_AGAIN: Duration = Duration::from_millis(100);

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
    /// The listed sets that this computer's Pi can't load. They aren't fetched again for it.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    cant_load: Vec<CantLoad>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CantLoad {
    /// The version of Pi.
    pi: String,
    /// The set, by the name of its folder ([`SignInSet::name`]).
    sign_ins: String,
    why: String,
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

/// A set of sign-in plugins to load: its folder in `hosts/pi`, and by each plugin's id the
/// plugin's own folder in it.
type Chosen = (String, BTreeMap<String, PathBuf>);

/// Why a removal left everything as it was.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Kept {
    /// A chat's answer, or a message that waits for one.
    Working,
    SettingUp,
    /// Nothing works in it, but it hasn't ended in time.
    Running,
}

impl Kept {
    pub(crate) fn reason(self) -> &'static str {
        match self {
            Self::Working => "a chat is working in Pi",
            Self::SettingUp => "Pi is being set up",
            Self::Running => "a Pi is still running",
        }
    }
}

impl From<Kept> for InstallError {
    fn from(kept: Kept) -> Self {
        use crate::causes::{HarnessCause, Thing};
        let program = Thing("pi");
        let error = Self::busy_because(kept.reason());
        match kept {
            Kept::Working => error.with_fact(HarnessCause::ProgramInUse { program }),
            Kept::SettingUp => error.with_fact(HarnessCause::InstallAlreadyRunning { program }),
            Kept::Running => error,
        }
    }
}

/// The download of a newer set beside the one that serves the chats.
#[derive(Default)]
struct Renewal {
    /// The set that was tried last, and when.
    tried: Option<(String, Instant)>,
    /// The folder it is being unpacked in.
    stage: Option<String>,
    task: Option<JoinHandle<()>>,
}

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
    renewal: Mutex<Renewal>,
    /// Held while a set is downloaded, so that two starts never fetch the same one twice.
    fetching: tokio::sync::Mutex<()>,
    /// What runs the Pis of the chats: a removal has it stop the idle ones.
    sessions: Mutex<Weak<Supervisor>>,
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
            renewal: Default::default(),
            fetching: Default::default(),
            sessions: Default::default(),
        });
        pi.reader.set_pi(&pi);
        pi
    }

    pub(crate) fn set_sessions(&self, sessions: &Arc<Supervisor>) {
        *lock(&self.sessions) = Arc::downgrade(sessions);
    }

    fn sessions(&self) -> Option<Arc<Supervisor>> {
        lock(&self.sessions).upgrade()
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

    /// Whether a Pi is there that could run. It is neither copied nor started for this.
    pub(crate) async fn found(&self) -> Result<(), NotStarted> {
        self.reader.persons_pi().await.map(drop)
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
        self: &Arc<Self>,
        base: &HostedHeadsConfig,
    ) -> Result<(HostedHeadsConfig, Hold), NotStarted> {
        let mut counted = self.counted.lock().await;
        self.launch_with(&mut counted, base).await
    }

    /// [`Self::launch`] for work that nobody asked for. `None` when Pi was removed since: only
    /// a chat, an import or a person brings it back.
    pub(crate) async fn launch_if_needed(
        self: &Arc<Self>,
        base: &HostedHeadsConfig,
    ) -> Option<Result<(HostedHeadsConfig, Hold), NotStarted>> {
        let mut counted = self.counted.lock().await;
        if !self.needed() {
            return None;
        }
        Some(self.launch_with(&mut counted, base).await)
    }

    async fn launch_with(
        self: &Arc<Self>,
        counted: &mut Vec<String>,
        base: &HostedHeadsConfig,
    ) -> Result<(HostedHeadsConfig, Hold), NotStarted> {
        let unanswered = |error: InstallError| NotStarted::Unanswered(error.into());
        let (set_up, changed) = self.set_up(counted).await?;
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
        if changed {
            let record = Record {
                needed: true,
                set_up: Some(set_up.clone()),
                ..read_record(self.root()).unwrap_or_default()
            };
            self.write(&record)
                .map_err(|error| unanswered(failed("recording Pi's set-up", error)))?;
            tracing::info!(target: "lifecycle", version = %set_up.version, copy = %set_up.copy,
                sign_ins = %set_up.sign_ins, "Pi is set up");
            self.changed.send_replace(());
            // The start doesn't wait for it.
            let pi = self.clone();
            tokio::spawn(async move { pi.clean_up().await });
        }
        Ok((set_up.fill(self.root(), base.clone()), hold))
    }

    /// What a Pi started now runs from, and whether that differs from the record.
    async fn set_up(
        self: &Arc<Self>,
        counted: &mut Vec<String>,
    ) -> Result<(SetUp, bool), NotStarted> {
        let unanswered = |error: InstallError| NotStarted::Unanswered(error.into());
        let (package, node) = self.reader.persons_pi().await?;
        let plan = plan(&package).await.map_err(unanswered)?;
        let record = read_record(self.root()).unwrap_or_default();
        let last = record.set_up;
        let copy = self.folder().join(&plan.name);
        let have_copy = copy.join(&plan.entry).is_file()
            && (counted.contains(&plan.name) || blocking(move || files::is_complete(&copy)).await);
        let (sets, refused) = match self.reader.pi_sign_in_sets().await {
            Ok(sets) => (sets, None),
            Err(why) => (Vec::new(), Some(why)),
        };
        let listed: Vec<_> = sets.iter().map(|set| set.name.clone()).collect();
        let mut cant_load = record.cant_load.clone();
        if !listed.is_empty() {
            cant_load
                .retain(|known| known.pi == package.version && listed.contains(&known.sign_ins));
        }
        let (here, missing) = self
            .look_here(
                counted,
                &package.version,
                sets,
                last.as_ref(),
                &mut cant_load,
            )
            .await;
        if listed.is_empty() && here.is_none() {
            let why = match refused {
                None | Some(DefaultRefusal::NotListed) => "CortexKit's list of tested versions names no sign-ins for Pi yet, so chats can't run on it. Try again later.".to_owned(),
                Some(why @ (DefaultRefusal::ListExpired(_) | DefaultRefusal::ClockWrong(_))) => {
                    format!("Pi's sign-ins can't be fetched. {why}")
                }
                Some(_) => "Pi's sign-ins can't be fetched: CortexKit has no current list of tested versions. Check the network and try again.".into(),
            };
            return Err(NotStarted::Unanswered(Unusable::new(
                FailureCause::DownloadFailed,
                why,
            )));
        }
        let (fetch, newer) = match &here {
            Some(_) => (Vec::new(), missing.into_iter().next()),
            None => (missing, None),
        };
        let total_bytes = fetch.first().map(SignInSet::bytes);
        let at_once = have_copy && here.is_some();
        let work = async {
            make_private(self.root(), &self.folder())
                .map_err(|error| failed("Pi's folder", error))?;
            if !have_copy {
                self.copy(&package, &node, &plan).await?;
            }
            match here {
                Some(here) => Ok(Some(here)),
                None => {
                    self.fetch_first(counted, &package.version, fetch, &mut cant_load)
                        .await
                }
            }
        };
        let chosen = if at_once {
            work.await
        } else {
            let progress = DownloadProgress {
                received_bytes: 0,
                total_bytes,
            };
            self.reader.store().as_job(PI, progress, work).await
        };
        // Also when a later download failed: what is known by now spares the next start one.
        if cant_load != record.cant_load {
            let record = Record {
                cant_load: cant_load.clone(),
                ..read_record(self.root()).unwrap_or_default()
            };
            self.write(&record)
                .map_err(|error| unanswered(failed("recording Pi's sign-ins", error)))?;
        }
        let Some((sign_ins, plugins)) = chosen.map_err(unanswered)? else {
            let why = listed
                .iter()
                .find_map(|name| cant_load.iter().find(|known| known.sign_ins == *name))
                .map_or("CortexKit's sign-ins for Pi are damaged", |known| {
                    &known.why
                });
            return Err(NotStarted::Missing(NoProgram::Broken(why.into())));
        };
        if !counted.contains(&plan.name) {
            counted.push(plan.name.clone());
        }
        self.prepare_extension().await.map_err(unanswered)?;
        if let Some(newer) = newer {
            self.renew(newer);
        }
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

    /// The newest set of sign-in plugins that is here and that Pi `version` can load: one of
    /// `sets`, the listed ones, else the `last` one that worked. One whose plugins name the
    /// version goes before one that is only tried with it. With it the listed ones, in
    /// their order, that would be better and aren't here.
    async fn look_here(
        &self,
        counted: &mut Vec<String>,
        version: &str,
        sets: Vec<SignInSet>,
        last: Option<&SetUp>,
        cant_load: &mut Vec<CantLoad>,
    ) -> (Option<Chosen>, Vec<SignInSet>) {
        let listed = !sets.is_empty();
        let mut missing = Vec::new();
        let mut untested = None;
        for set in sets {
            if cant_load.iter().any(|known| known.sign_ins == set.name) {
                continue;
            }
            if !self
                .have_set(counted, &set.name, plugin_folders(&set))
                .await
            {
                missing.push(set);
                continue;
            }
            match self.loadable(&set, version, cant_load) {
                Some((chosen, Tested::Yes)) => return (Some(chosen), missing),
                Some((chosen, Tested::No)) => {
                    untested.get_or_insert(chosen);
                }
                None => {}
            }
        }
        let Some(last) = last else {
            return (untested, missing);
        };
        let folders = last.plugins.values().cloned().collect();
        let mut usable = self.have_set(counted, &last.sign_ins, folders).await;
        if usable && listed {
            let plugins: Vec<_> = last
                .plugins
                .iter()
                .map(|(plugin, folder)| SignInPlugin {
                    plugin: plugin.clone(),
                    folder: folder.clone(),
                })
                .collect();
            let folder = self.folder().join(&last.sign_ins);
            usable = match loads(&folder, &plugins, version) {
                Loads::Yes(tested) => tested == Tested::Yes || untested.is_none(),
                Loads::NeedsAnother(_) | Loads::Damaged => false,
            };
        }
        let last = usable.then(|| (last.sign_ins.clone(), last.plugins.clone()));
        (last.or(untested), missing)
    }

    /// `set`, which is here, unless Pi `version` can't load it. That is noted in `cant_load`
    /// when it is the version's fault.
    fn loadable(
        &self,
        set: &SignInSet,
        version: &str,
        cant_load: &mut Vec<CantLoad>,
    ) -> Option<(Chosen, Tested)> {
        let plugins = set.plugins_in(Path::new(""));
        match loads(&self.folder().join(&set.name), &plugins, version) {
            Loads::Yes(tested) => {
                let plugins = plugins
                    .into_iter()
                    .map(|plugin| (plugin.plugin, plugin.folder))
                    .collect();
                Some(((set.name.clone(), plugins), tested))
            }
            Loads::NeedsAnother(why) => {
                cant_load.push(CantLoad {
                    pi: version.to_owned(),
                    sign_ins: set.name.clone(),
                    why,
                });
                None
            }
            Loads::Damaged => None,
        }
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

    /// Download the first of `sets` whose plugins name Pi `version`. When none does, the first
    /// one that doesn't need a later Pi is tried. `None` when each needs one.
    async fn fetch_first(
        &self,
        counted: &mut Vec<String>,
        version: &str,
        sets: Vec<SignInSet>,
        cant_load: &mut Vec<CantLoad>,
    ) -> Result<Option<Chosen>, InstallError> {
        let _fetching = self.fetching.lock().await;
        let mut untested = None;
        for set in sets {
            // The download in the background may have brought it meanwhile.
            let have = self
                .have_set(counted, &set.name, plugin_folders(&set))
                .await;
            let set = if have {
                set
            } else {
                let stage = files::Stage::new(&self.folder())
                    .map_err(|error| failed("Pi's folder", error))?;
                let store = self.reader.store();
                let fetched = self.fetch(stage, set, |progress| store.report(PI, progress));
                match fetched.await {
                    Ok(set) => set,
                    // What is here can be tried without it.
                    Err(error) if untested.is_some() => {
                        tracing::warn!(target: "lifecycle", %error, "sign-in plugins for Pi can't be fetched; older ones are tried");
                        break;
                    }
                    Err(error) => return Err(error),
                }
            };
            match self.loadable(&set, version, cant_load) {
                Some((chosen, Tested::Yes)) => return Ok(Some(chosen)),
                Some((chosen, Tested::No)) => {
                    untested.get_or_insert(chosen);
                }
                None => {}
            }
        }
        Ok(untested)
    }

    /// Download `set` into `stage` and give it its name. Call it with [`Self::fetching`] held.
    async fn fetch(
        &self,
        stage: files::Stage,
        set: SignInSet,
        report: impl FnMut(DownloadProgress) + Send,
    ) -> Result<SignInSet, InstallError> {
        let set = set.fetch(stage.path(), report).await?;
        let to = self.folder().join(&set.name);
        in_background(move || {
            files::count(stage.path())?;
            stage.publish(&to)
        })
        .await?;
        Ok(set)
    }

    /// Fetch `set`, which is newer than the one in use, for a later start. It isn't told as an
    /// install that runs or failed, because the chats have what they need. Call it with
    /// [`Self::counted`] held, so that no clean-up takes the new folder for a forgotten one.
    fn renew(self: &Arc<Self>, set: SignInSet) {
        let mut renewal = lock(&self.renewal);
        let runs = renewal
            .task
            .as_ref()
            .is_some_and(|task| !task.is_finished());
        let tried = renewal
            .tried
            .as_ref()
            .is_some_and(|(name, at)| *name == set.name && at.elapsed() < RENEW_AGAIN);
        if runs || tried {
            return;
        }
        renewal.tried = Some((set.name.clone(), Instant::now()));
        let stage = match files::Stage::new(&self.folder()) {
            Ok(stage) => stage,
            Err(error) => {
                tracing::warn!(target: "lifecycle", %error, "newer sign-in plugins for Pi can't be fetched");
                return;
            }
        };
        renewal.stage = stage.name();
        let pi = self.clone();
        renewal.task = Some(tokio::spawn(async move {
            let name = set.name.clone();
            let fetched = {
                let _fetching = pi.fetching.lock().await;
                pi.fetch(stage, set, |_| ()).await
            };
            match fetched {
                Ok(_) => {
                    tracing::info!(target: "lifecycle", sign_ins = %name, "newer sign-in plugins for Pi are here");
                }
                Err(error) => {
                    tracing::warn!(target: "lifecycle", sign_ins = %name, %error, "newer sign-in plugins for Pi can't be fetched yet; the last ones go on");
                }
            }
            lock(&pi.renewal).stage = None;
        }));
    }

    /// End the download in the background, if one runs.
    async fn stop_renewal(&self) {
        let renewal = std::mem::take(&mut *lock(&self.renewal));
        if let Some(task) = renewal.task {
            task.abort();
            let _ = task.await;
        }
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
                FailureCause::PersonsOwn,
                "Pi was changed while CortexKit copied it, which an update does. Try again.",
            ));
        }
        let scratch = tempfile::tempdir().map_err(|error| failed("trying Pi", error))?;
        let reported = crate::harness_install::copy_reported(
            Harness::Pi,
            &stage.path().join(&wanted.entry),
            scratch.path(),
            Some(node),
        )
        .await
        .map_err(|error| match error.cause {
            FailureCause::DoesntStart => {
                InstallError::failed(FailureCause::PersonsOwn, error.reason)
            }
            _ => error,
        })?;
        if reported != package.version {
            return Err(InstallError::failed(
                FailureCause::PersonsOwn,
                format!("the copy of Pi {} says it is {reported}", package.version),
            ));
        }
        let to = self.folder().join(&wanted.name);
        in_background(move || stage.publish(&to)).await?;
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

    /// Wait until [`Self::models_listed`] was called for some copy.
    #[cfg(test)]
    pub(crate) async fn list_read(&self) {
        let mut listed = self.listed.subscribe();
        listed.wait_for(Option::is_some).await.unwrap();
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

    /// Why Pi can't be removed right now, if it is clear already.
    pub(crate) fn check_unused(&self) -> Result<(), InstallError> {
        if self.asking() || self.reader.store().check_no_job(PI).is_err() {
            return Err(Kept::SettingUp.into());
        }
        if self.sessions().is_some_and(|sessions| sessions.in_use()) {
            return Err(Kept::Working.into());
        }
        Ok(())
    }

    /// Delete CortexKit's copies and plugins, unless a chat works in Pi. The Pis that do
    /// nothing are stopped first. The person's own Pi stays as it is.
    pub(crate) async fn remove(&self) -> Result<(), InstallError> {
        let deadline = Instant::now() + STOPPED_WITHIN;
        loop {
            self.check_unused()?;
            if let Some(sessions) = self.sessions() {
                let _ = tokio::time::timeout_at(deadline, sessions.stop_idle()).await;
            }
            // Taken anew each time: a start that is under way needs it to come to its end.
            if let Ok(mut counted) = self.counted.try_lock() {
                let used = files::in_use(self.root(), self.starting())
                    .map_err(|error| failed("the records of running Pis", error))?;
                if used.is_empty() {
                    self.stop_renewal().await;
                    // The record goes first: what it names is about to be missing.
                    let known = read_record(self.root()).unwrap_or_default();
                    self.write(&Record {
                        cant_load: known.cant_load,
                        ..Default::default()
                    })
                    .map_err(|error| failed("recording Pi's removal", error))?;
                    counted.clear();
                    self.changed.send_replace(());
                    break;
                }
            }
            if Instant::now() >= deadline {
                return Err(Kept::Running.into());
            }
            tokio::time::sleep(LOOK_AGAIN).await;
        }
        self.delete_unused()
            .await
            .map_err(|error| failed("Pi's files", error))
    }

    /// From now on this process alone uses the data folder.
    pub(crate) async fn clean_up_from_now(&self) {
        self.may_delete.store(true, SeqCst);
        self.clean_up().await;
    }

    /// Delete the copies and plugins that no Pi uses, now or at its next start.
    pub(crate) async fn clean_up(&self) {
        if !self.may_delete.load(SeqCst) {
            return;
        }
        if let Err(error) = self.delete_unused().await {
            tracing::warn!(target: "lifecycle", %error, "unused copies of Pi can't be deleted yet");
        }
    }

    fn starting(&self) -> Vec<String> {
        lock(&self.starting).keys().cloned().collect()
    }

    /// Tried again while a virus scanner has one of the files open. Between the tries a start
    /// can go on.
    async fn delete_unused(&self) -> io::Result<()> {
        let mut retry = Retry::default();
        loop {
            let result = {
                let _counted = self.counted.lock().await;
                self.delete_unused_now().await
            };
            let Err(error) = result else {
                return Ok(());
            };
            match retry.after(&error) {
                Some(pause) => tokio::time::sleep(pause).await,
                None => return Err(error),
            }
        }
    }

    /// Only with [`Self::counted`] held: nothing is being made then, except the newer set that
    /// is on its way.
    async fn delete_unused_now(&self) -> io::Result<()> {
        let root = self.root().to_owned();
        let starting = self.starting();
        let others = self.may_delete.load(SeqCst);
        let mut keep: Vec<_> = lock(&self.renewal).stage.clone().into_iter().collect();
        if let Some(record) = stored_record(&root)? {
            if record.needed {
                // It can be here before the first start that uses it.
                let listed = self.reader.listed_pi_sign_ins().unwrap_or_default();
                let newest = listed.into_iter().find(|set| {
                    !record
                        .cant_load
                        .iter()
                        .any(|known| known.sign_ins == set.name)
                });
                keep.extend(newest.map(|set| set.name));
            }
            if let Some(set_up) = record.set_up {
                keep.extend([set_up.copy, set_up.sign_ins]);
            }
        }
        tokio::task::spawn_blocking(move || {
            let used = files::in_use(&root, starting)?;
            if used.is_empty() && others {
                // No Pi can still be reading the extension of an earlier build.
                RuntimeTree::Pi.remove_others(&root)?;
            }
            keep.extend(used);
            files::delete_others(&folder(&root), &keep)
        })
        .await
        .map_err(io::Error::other)?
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
                FailureCause::PersonsOwn,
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

/// Whether each plugin of a set names the version of Pi as one that it runs in. A version after
/// those is tried all the same, like every Pi that nobody has tested yet.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tested {
    Yes,
    No,
}

enum Loads {
    Yes(Tested),
    /// One of the plugins needs a later Pi.
    NeedsAnother(String),
    Damaged,
}

/// Whether Pi `version` can load the plugins in `folder`.
fn loads(folder: &Path, plugins: &[SignInPlugin], version: &str) -> Loads {
    #[derive(Deserialize)]
    struct Manifest {
        #[serde(default, rename = "peerDependencies")]
        peers: BTreeMap<String, String>,
    }
    let mut tested = Tested::Yes;
    for plugin in plugins {
        let manifest = fs::read(folder.join(&plugin.folder).join("package.json"))
            .ok()
            .and_then(|bytes| serde_json::from_slice::<Manifest>(&bytes).ok());
        let Some(manifest) = manifest else {
            tracing::warn!(target: "lifecycle", plugin = %plugin.plugin, folder = %folder.display(), "a sign-in plugin for Pi is damaged");
            return Loads::Damaged;
        };
        let Some(range) = manifest.peers.get(find::PACKAGE) else {
            continue;
        };
        if older_than(version, range) == Some(true) {
            return Loads::NeedsAnother(format!(
                "CortexKit's sign-in {} needs Pi {range}, and this computer has Pi {version}. Update Pi to use it here.",
                plugin.plugin
            ));
        }
        if in_range(version, range) == Some(false) {
            tested = Tested::No;
        }
    }
    Loads::Yes(tested)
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
