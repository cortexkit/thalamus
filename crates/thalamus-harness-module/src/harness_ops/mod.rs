//! Harness management operations, and the search for a copy that both they and session
//! launches (`crate::harness_programs`) use.

mod login_shell;
mod operations;
mod probes;
#[cfg(test)]
mod public_list_tests;
#[cfg(all(test, target_os = "linux", target_arch = "x86_64"))]
pub(crate) mod tests;
pub(crate) mod updates;
mod wire_request;
pub(crate) use probes::FileStamp;

use std::{
    cmp::Ordering,
    path::{Path, PathBuf},
    sync::Arc,
};

use jiff::Timestamp;
use login_shell::{Ask, LoginShell};
use serde::Serialize;
use tokio::sync::watch;

use crate::{
    causes::{self, HarnessCause, Thing},
    config::{self, HarnessPaths},
    harness_discovery::{
        self, DiscoverableHarness, FailureKind, PrivateCandidate, SearchPaths, SearchPlatform,
        Selection, SelectionMode, SelectionRequest, Source, Unusable, SHARED_DIRS,
    },
    harness_install::{
        ArtifactPlatform, DownloadProgress, FailureCause, InstallStore, InstallTarget, JobState,
        SignInSet, VersionPin,
    },
    harness_programs::NotStarted,
    harness_versions::{
        compare_versions, DefaultRefusal, Document, Harness, Label, ListClient, ListEndpoint,
        ListError, ListState, Trust,
    },
    opencode2::installed::own::{Own, SIGN_INS},
    pi_program::find,
    runner::{connection::Fault, program_refusal::NoProgram},
};

pub use operations::{decode_mutation, Reply};
pub(crate) use wire_request::{WireRequest, CHOOSE_FOLDER, INSTALL, REMOVE, STATUS};

/// [`StatusRow::source`] of a copy that the person installed.
const PERSON: &str = "person";

#[derive(Debug, Serialize)]
pub struct StatusRows {
    pub harnesses: [StatusRow; 4],
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum State {
    NotInstalled,
    Installing,
    Ready,
    NeedsUpdate,
    Failed,
}

#[derive(Debug, Serialize)]
pub struct StatusRow {
    pub harness: &'static str,
    /// The vault id prefixes of the sign-ins that need this harness.
    pub sign_ins: &'static [&'static str],
    /// Whether the current version list has a version for this computer that CortexKit can
    /// install.
    pub can_install: bool,
    pub state: State,
    #[serde(skip_serializing_if = "Option::is_none")]
    causes: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub source: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Why, for the app's own text. Only on a `failed` row, and not when nothing but `reason`
    /// says what is wrong with the person's own program.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason_code: Option<FailureCause>,
    /// Beside a failed download, when the server's certificate or the proxy kept it from a
    /// connection: the code that the error of a run has for the same.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub connection: Option<&'static str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub update_available: Option<bool>,
    /// The version that the list advises, when it is newer than `version`. Without it, an
    /// update that is available brings the same program with newer sign-in plugins.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub newer_version: Option<String>,
    /// `version` was installed by itself, and the OpenCode that runs goes on in the version
    /// before it until none of its chats is working.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub waits_for_idle: bool,
    /// How much an install would download, when no copy can be used and the list says it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub download_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub received_bytes: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub total_bytes: Option<u64>,
    /// The person switched this harness off in the settings, so no chat runs in it, whatever
    /// `state` says of the program.
    #[serde(skip_serializing_if = "std::ops::Not::not")]
    pub switched_off: bool,
}

impl StatusRow {
    fn new(harness: Harness) -> Self {
        Self {
            harness: harness.as_str(),
            sign_ins: harness.sign_ins(),
            can_install: false,
            state: State::NotInstalled,
            causes: None,
            source: None,
            path: None,
            version: None,
            label: None,
            reason: None,
            reason_code: None,
            connection: None,
            update_available: None,
            newer_version: None,
            waits_for_idle: false,
            download_bytes: None,
            received_bytes: None,
            total_bytes: None,
            switched_off: false,
        }
    }

    fn candidate(&mut self, source: Source, path: Option<PathBuf>) {
        self.source = Some(match source {
            Source::Config => "config",
            Source::Person => PERSON,
            Source::Thalamus => "thalamus",
        });
        self.path = path.map(|path| path.to_string_lossy().into_owned());
    }

    fn probed(&mut self, version: String, label: Label<'_>) {
        self.version = Some(version);
        self.label = Some(label.as_str());
        match label {
            Label::KnownBroken { reason } => {
                self.state = State::NeedsUpdate;
                self.reason = Some(reason.to_owned());
            }
            _ => self.state = State::Ready,
        }
    }

    fn set_cause(&mut self, cause: Option<HarnessCause>) {
        self.causes = if causes::program_enabled() {
            cause.and_then(HarnessCause::list)
        } else {
            None
        };
    }

    fn refusal_causes(&self) -> Option<serde_json::Value> {
        let switched_off = HarnessCause::ProgramSwitchedOff {
            program: Thing(self.harness),
        }
        .entry()
        .to_json_value();
        let causes: Vec<_> = self
            .causes
            .as_ref()?
            .as_array()?
            .iter()
            .filter(|cause| **cause != switched_off)
            .cloned()
            .collect();
        (!causes.is_empty()).then_some(serde_json::Value::Array(causes))
    }

    fn broken_version(&mut self, harness: Harness, version: String, reason: &str, listed: bool) {
        self.set_cause(if listed {
            Some(HarnessCause::ProgramHasFault {
                program: Thing(self.harness),
                version: version.clone(),
            })
        } else {
            harness.unsupported_cause(&version)
        });
        self.probed(version, Label::KnownBroken { reason });
    }

    fn fail(&mut self, why: Unusable) {
        self.set_cause(
            why.fact
                .map(|fact| *fact)
                .or_else(|| why.cause.program_cause(Thing(self.harness))),
        );
        self.state = State::Failed;
        self.reason = Some(why.reason);
        self.reason_code = why.cause.named();
    }

    /// Whether some copy can be used, or could once it's set up.
    fn is_found(&self) -> bool {
        matches!(self.state, State::Ready | State::Installing) || self.is_not_set_up()
    }

    /// Whether this is the person's own OpenCode, which can run but isn't set up yet.
    fn is_not_set_up(&self) -> bool {
        self.source == Some(PERSON) && self.state == State::NotInstalled
    }

    pub(crate) fn apply_job(&mut self, job: JobState) {
        self.connection = None;
        let progress = match job {
            JobState::Running(progress) => {
                self.state = State::Installing;
                self.reason = None;
                self.reason_code = None;
                self.causes = None;
                progress
            }
            JobState::Failed {
                reason,
                cause,
                connection,
                fact,
                progress,
            } => {
                self.fail(Unusable {
                    cause,
                    reason,
                    fact: fact.map(Box::new),
                });
                self.connection = connection.map(Fault::code);
                progress
            }
        };
        let DownloadProgress {
            received_bytes,
            total_bytes,
        } = progress;
        self.received_bytes = Some(received_bytes);
        self.total_bytes = total_bytes;
    }
}

/// Keep one reader per module so repeated status polls share probe results. Use the same
/// install store as the job handlers; jobs do not write their progress to disk.
pub struct StatusReader {
    root: PathBuf,
    store: InstallStore,
    list: Arc<ListClient>,
    probes: probes::Probes,
    nodes: probes::Nodes,
    login: LoginShell,
    /// The person's own OpenCode.
    own_opencode: Arc<Own>,
    looked: watch::Sender<()>,
    /// Held while the notes of [`updates`] are changed.
    notes: std::sync::Mutex<()>,
    /// The host of the OpenCode servers, which run on between turns: a removal asks it to
    /// stop them.
    opencode: std::sync::OnceLock<std::sync::Weak<crate::opencode2::Opencode2Host>>,
    /// What sets the person's Pi up; none in a reader that only looks.
    pi: std::sync::OnceLock<std::sync::Weak<crate::pi_program::PersonsPi>>,
    /// The harnesses that the settings of this start switch off. Not set in a reader that only
    /// looks, or before the settings are read.
    switched_off: std::sync::OnceLock<Vec<Harness>>,
    #[cfg(test)]
    search: Option<SearchEnvironment>,
}

#[derive(Clone)]
struct SearchEnvironment {
    platform: SearchPlatform,
    path_dirs: Vec<PathBuf>,
    home: Option<PathBuf>,
    local_app_data: Option<PathBuf>,
    app_data: Option<PathBuf>,
    program_files: Option<PathBuf>,
    data_home: Option<PathBuf>,
    shared_dirs: Vec<PathBuf>,
    login_dirs: Vec<PathBuf>,
}

impl SearchEnvironment {
    fn read() -> Self {
        let path = std::env::var_os("PATH");
        Self {
            platform: if cfg!(windows) {
                SearchPlatform::Windows
            } else {
                SearchPlatform::Unix
            },
            path_dirs: path.iter().flat_map(std::env::split_paths).collect(),
            home: std::env::var_os(if cfg!(windows) { "USERPROFILE" } else { "HOME" })
                .map(PathBuf::from),
            local_app_data: std::env::var_os("LOCALAPPDATA").map(PathBuf::from),
            app_data: std::env::var_os("APPDATA").map(PathBuf::from),
            program_files: std::env::var_os("ProgramFiles").map(PathBuf::from),
            data_home: std::env::var_os("XDG_DATA_HOME")
                .filter(|folder| !folder.is_empty())
                .map(PathBuf::from),
            shared_dirs: SHARED_DIRS.map(PathBuf::from).to_vec(),
            login_dirs: Vec::new(),
        }
    }

    fn paths(&self) -> SearchPaths<'_> {
        SearchPaths {
            platform: self.platform,
            path_dirs: &self.path_dirs,
            home: self.home.as_deref(),
            local_app_data: self.local_app_data.as_deref(),
            app_data: self.app_data.as_deref(),
            program_files: self.program_files.as_deref(),
            data_home: self.data_home.as_deref(),
            shared_dirs: &self.shared_dirs,
            login_dirs: &self.login_dirs,
        }
    }
}

impl StatusReader {
    /// A reader for `root` that uses the version list the module stored there, and fetches none.
    pub(crate) fn stored(root: PathBuf) -> Self {
        Self::with_list(root, |_| ())
    }

    /// [`Self::stored`] on a computer whose PATH is `folders`. With Windows's file names, the
    /// usual folders of the computer that runs the test aren't searched.
    #[cfg(test)]
    pub(crate) fn stored_with_path(
        root: PathBuf,
        folders: Vec<PathBuf>,
        platform: SearchPlatform,
    ) -> Self {
        let mut reader = Self::stored(root);
        reader.search = Some(SearchEnvironment {
            platform,
            path_dirs: folders,
            home: None,
            local_app_data: None,
            app_data: None,
            program_files: None,
            data_home: None,
            shared_dirs: Vec::new(),
            login_dirs: Vec::new(),
        });
        reader
    }

    /// A reader of the signed list with `harnesses`, on a Windows computer with `folders` as
    /// its PATH and `app_data` as `%APPDATA%`.
    #[cfg(all(test, windows))]
    pub(crate) fn on_windows(
        root: PathBuf,
        harnesses: serde_json::Value,
        folders: Vec<PathBuf>,
        app_data: Option<PathBuf>,
    ) -> Self {
        use crate::harness_versions::{list_tests, ListState};
        std::fs::write(root.join("config.json"), "{\"format\":2}").unwrap();
        let trust = Arc::new(list_tests::active());
        let bundle = list_tests::signed_bundle(harnesses);
        let list = ListState::open(&root, Some(&trust), list_tests::now(), Some(&bundle));
        let list = ListClient::new(list, move || (Some(trust.clone()), list_tests::now()));
        let mut reader = Self::new(root.clone(), InstallStore::new(root), Arc::new(list));
        reader.search = Some(SearchEnvironment {
            platform: SearchPlatform::Windows,
            path_dirs: folders,
            home: None,
            local_app_data: None,
            app_data,
            program_files: None,
            data_home: None,
            shared_dirs: Vec::new(),
            login_dirs: Vec::new(),
        });
        reader
    }

    /// The module's own reader, which also keeps the list fresh. Needs a Tokio runtime.
    pub(crate) fn refreshing(root: PathBuf) -> Self {
        Self::with_list(root, |list| {
            if let Err(why) = list.start(ListEndpoint::public()) {
                tracing::warn!(reason = %why, "the harness version list can't be refreshed");
            }
        })
    }

    fn with_list(root: PathBuf, start: impl FnOnce(&mut ListClient)) -> Self {
        // The way to the data folder may lead through links, such as `/home` on some Linux
        // systems. They are resolved here, once; below it the installer refuses any link.
        #[cfg(unix)]
        let root = root.canonicalize().unwrap_or(root);
        let trust = Trust::of_this_build(&root).map(Arc::new);
        let list = ListState::open(&root, trust.as_deref(), Timestamp::now(), None);
        let folder = root.clone();
        let mut list = ListClient::new(list, move || {
            let trust = Trust::of_this_build(&folder).map(Arc::new);
            (trust, Timestamp::now())
        });
        start(&mut list);
        Self::new(root.clone(), InstallStore::new(root), Arc::new(list))
    }

    pub fn new(root: PathBuf, store: InstallStore, list: Arc<ListClient>) -> Self {
        Self {
            login: LoginShell::new(root.clone()),
            own_opencode: Own::new(root.clone()),
            root,
            store,
            list,
            probes: Default::default(),
            nodes: Default::default(),
            looked: watch::Sender::new(()),
            notes: Default::default(),
            opencode: Default::default(),
            pi: Default::default(),
            switched_off: Default::default(),
            #[cfg(test)]
            search: None,
        }
    }

    pub async fn read(&self) -> Result<StatusRows, String> {
        let config = self.config_paths()?;
        let mut search = self.search_environment();
        let mut rows = self.rows(&config, &search.paths()).await;
        let found = |rows: &StatusRows| rows.harnesses.iter().all(StatusRow::is_found);
        if rows.as_ref().is_ok_and(|rows| !found(rows))
            && self.ask_shell(&mut search, Ask::Again).await
        {
            rows = self.rows(&config, &search.paths()).await;
        }
        self.looked.send_replace(());
        rows
    }

    pub(crate) fn set_opencode(&self, host: &Arc<crate::opencode2::Opencode2Host>) {
        let _ = self.opencode.set(Arc::downgrade(host));
    }

    pub(crate) fn set_pi(&self, pi: &Arc<crate::pi_program::PersonsPi>) {
        let _ = self.pi.set(Arc::downgrade(pi));
    }

    pub(crate) fn set_switched_off(&self, harnesses: Vec<Harness>) {
        let _ = self.switched_off.set(harnesses);
    }

    fn mark_switched_off(&self, row: &mut StatusRow) {
        row.switched_off = (self.switched_off.get())
            .is_some_and(|off| off.iter().any(|harness| harness.as_str() == row.harness));
        if row.switched_off && causes::program_enabled() {
            let cause = HarnessCause::ProgramSwitchedOff {
                program: Thing(row.harness),
            }
            .entry()
            .to_json_value();
            match &mut row.causes {
                Some(serde_json::Value::Array(entries)) => {
                    if entries.first() != Some(&cause) {
                        entries.insert(0, cause);
                    }
                }
                _ => row.causes = Some(serde_json::Value::Array(vec![cause])),
            }
        }
    }

    fn pi_set_up(&self) -> Option<Arc<crate::pi_program::PersonsPi>> {
        self.pi.get()?.upgrade()
    }

    /// The package behind the person's Pi and the Node that runs it, looked up now.
    pub(crate) async fn persons_pi(&self) -> Result<(find::Package, PathBuf), NotStarted> {
        let found = self
            .find(
                DiscoverableHarness::Pi,
                SelectionMode::Status,
                |selection| match selection {
                    Selection::Ready(copy) => Ok(copy.path),
                    Selection::NotInstalled => Err(NotStarted::Missing(NoProgram::NotInstalled)),
                    Selection::Broken(failure) => Err(match failure.kind {
                        FailureKind::Failed(why) => NotStarted::Unanswered(why),
                        _ => NotStarted::Missing(NoProgram::Broken(failure.reason().to_owned())),
                    }),
                },
            )
            .await?;
        let unanswered = NotStarted::Unanswered;
        let package = find::package(&found).map_err(unanswered)?;
        let search = self.search_environment();
        let node = self
            .node_for(&package, &found, &search.paths())
            .await
            .map_err(unanswered)?;
        Ok((package, node))
    }

    /// The sets of sign-in plugins that the list names for Pi, in its order, or why they can't
    /// be fetched. Without a current list one is asked for first.
    pub(crate) async fn pi_sign_in_sets(&self) -> Result<Vec<SignInSet>, DefaultRefusal> {
        if self.wants_newer_list() {
            self.list.fetch_now(operations::LIST_WAIT).await;
        }
        self.listed_pi_sign_ins()
    }

    pub(crate) fn listed_pi_sign_ins(&self) -> Result<Vec<SignInSet>, DefaultRefusal> {
        self.list.read(|state, trust, now| {
            let sign_ins = state.offers(trust, now)?.pi_sign_ins(now)?;
            Ok(sign_ins.sets().iter().map(SignInSet::new).collect())
        })
    }

    /// Whether there is no list, or only one that ran out or that this computer's clock puts
    /// into the future: before something is installed, a newer one is asked for.
    fn wants_newer_list(&self) -> bool {
        self.list.read(|state, trust, now| {
            !state
                .offers(trust, now)
                .is_ok_and(|list| !list.ran_out(now))
        })
    }

    /// Wakes after each status read, which can be the first to see that a person installed
    /// or removed their own copy.
    pub(crate) fn looked(&self) -> watch::Receiver<()> {
        self.looked.subscribe()
    }

    /// Whether a file stands where a copy of `harness` would, without starting it.
    pub(crate) fn any_copy(&self, harness: DiscoverableHarness) -> bool {
        // The computer that runs a test may have an OpenCode of its own.
        #[cfg(test)]
        let searched = harness != DiscoverableHarness::OpenCode || self.search.is_some();
        #[cfg(not(test))]
        let searched = true;
        searched && self.search_environment().paths().any_copy(harness)
            || matches!(
                self.store.selected(harness, SelectionMode::Status),
                Ok(Some(_))
            )
    }

    pub(crate) fn root(&self) -> &Path {
        &self.root
    }

    pub(crate) fn own_opencode(&self) -> &Arc<Own> {
        &self.own_opencode
    }

    pub(crate) fn store(&self) -> &InstallStore {
        &self.store
    }

    pub(crate) fn list(&self) -> &ListClient {
        &self.list
    }

    /// Look for `harness` outside `config.json`: the person's own copies, then Thalamus's.
    /// `took` gets the answer while the list that labels it is held.
    pub(crate) async fn find<T>(
        &self,
        harness: DiscoverableHarness,
        mode: SelectionMode,
        took: impl FnOnce(Selection<'_, VersionPin>) -> T,
    ) -> T {
        let mut search = self.search_environment();
        loop {
            let (document, now) = self.snapshot();
            let list = CurrentList {
                document: document.as_ref(),
                now,
            };
            let selection = self
                .select(harness, None, &search.paths(), &list, mode, || {
                    self.store.selected(harness, mode).map_err(Unusable::from)
                })
                .await;
            let ready = matches!(selection, Selection::Ready(_));
            if !ready && self.ask_shell(&mut search, Ask::Once).await {
                continue;
            }
            // The list can be replaced while a probe runs, and its labels decide.
            if self.revalidate().ok().flatten() == document.as_ref().map(Document::seq) {
                return took(selection);
            }
        }
    }

    /// The person's home folder, where the search for their own programs looks.
    pub(crate) fn home(&self) -> Option<PathBuf> {
        self.search_environment().home
    }

    fn search_environment(&self) -> SearchEnvironment {
        let environment = SearchEnvironment::read();
        #[cfg(test)]
        let environment = self.search.clone().unwrap_or(environment);
        SearchEnvironment {
            login_dirs: self.login.folders(),
            ..environment
        }
    }

    /// Whether the person's shell now names other folders than `search` has, which then has
    /// them.
    async fn ask_shell(&self, search: &mut SearchEnvironment, ask: Ask) -> bool {
        let answer = self.login.ask(&search.login_dirs, ask).await;
        answer.map(|folders| search.login_dirs = folders).is_some()
    }

    fn config_paths(&self) -> Result<HarnessPaths, String> {
        HarnessPaths::read(&config::config_path(&self.root)).map_err(|why| why.to_string())
    }

    fn snapshot(&self) -> (Option<Document>, Timestamp) {
        self.list
            .read(|state, trust, now| (state.snapshot(trust), now))
    }

    fn revalidate(&self) -> Result<Option<u64>, ListError> {
        self.list.read(|state, trust, _| state.revalidate(trust))
    }

    async fn rows(
        &self,
        config: &HarnessPaths,
        paths: &SearchPaths<'_>,
    ) -> Result<StatusRows, String> {
        loop {
            let (document, now) = self.snapshot();
            let list = CurrentList {
                document: document.as_ref(),
                now,
            };
            let (mut claude, mut antigravity, mut opencode, mut pi) = tokio::join!(
                self.discover(
                    DiscoverableHarness::ClaudeCode,
                    config.claude_code.as_deref(),
                    paths,
                    &list
                ),
                self.discover(
                    DiscoverableHarness::Antigravity,
                    config.antigravity.as_deref(),
                    paths,
                    &list
                ),
                self.discover(
                    DiscoverableHarness::OpenCode,
                    config.opencode.as_deref(),
                    paths,
                    &list
                ),
                self.pi(config, paths, &list),
            );
            // A probe may have finished after a list refresh, expiry or change in key
            // authorization. Revisit the candidates with the new list and cached probes.
            let latest = self.revalidate().ok().flatten();
            if latest != document.as_ref().map(Document::seq) {
                continue;
            }
            for (harness, row) in [
                (DiscoverableHarness::Pi, &mut pi),
                (DiscoverableHarness::ClaudeCode, &mut claude),
                (DiscoverableHarness::Antigravity, &mut antigravity),
                (DiscoverableHarness::OpenCode, &mut opencode),
            ] {
                let mut job = self.store.job_state(harness).map_err(|why| why.reason)?;
                if harness == DiscoverableHarness::OpenCode && row.is_not_set_up() {
                    job = self.store.job_state(SIGN_INS).map_err(|why| why.reason)?;
                }
                if let Some(job) = job {
                    // Copy only the progress and outcome; a job never changes selection.
                    row.apply_job(job);
                }
            }
            let mut harnesses = [claude, antigravity, opencode, pi];
            harnesses
                .iter_mut()
                .for_each(|row| self.mark_switched_off(row));
            return Ok(StatusRows { harnesses });
        }
    }

    async fn discover(
        &self,
        harness: DiscoverableHarness,
        explicit: Option<&Path>,
        paths: &SearchPaths<'_>,
        list: &CurrentList<'_>,
    ) -> StatusRow {
        self.discover_with(harness, explicit, paths, list, || {
            self.store
                .selected(harness, SelectionMode::Status)
                .map_err(Unusable::from)
        })
        .await
    }

    async fn select<'list>(
        &self,
        harness: DiscoverableHarness,
        explicit: Option<&Path>,
        paths: &SearchPaths<'_>,
        list: &'list CurrentList<'_>,
        mode: SelectionMode,
        selected_private: impl FnOnce() -> Result<Option<PrivateCandidate<VersionPin>>, Unusable>,
    ) -> Selection<'list, VersionPin> {
        let reuse = match mode {
            SelectionMode::Status => probes::Reuse::Finished,
            SelectionMode::Launch => probes::Reuse::Running,
        };
        // The computer that runs a test may have an OpenCode of its own.
        #[cfg(test)]
        let nowhere = SearchPaths {
            platform: SearchPlatform::Windows,
            path_dirs: &[],
            home: None,
            local_app_data: None,
            app_data: None,
            program_files: None,
            data_home: None,
            shared_dirs: &[],
            login_dirs: &[],
        };
        #[cfg(test)]
        let paths = match harness {
            DiscoverableHarness::OpenCode if self.search.is_none() && explicit.is_none() => {
                &nowhere
            }
            _ => paths,
        };
        harness_discovery::select(
            SelectionRequest {
                harness,
                paths: SearchPaths { ..*paths },
                data_root: &self.root,
                explicit,
                mode,
            },
            selected_private,
            |path| {
                let path = path.to_owned();
                async move {
                    if harness == DiscoverableHarness::Pi {
                        return self.pi_version(&path, paths).await;
                    }
                    self.probes.get(harness.into(), &path, None, reuse).await
                }
            },
            move |harness, version| list.label(harness, version),
        )
        .await
    }

    async fn discover_with(
        &self,
        harness: DiscoverableHarness,
        explicit: Option<&Path>,
        paths: &SearchPaths<'_>,
        list: &CurrentList<'_>,
        selected_private: impl FnOnce() -> Result<Option<PrivateCandidate<VersionPin>>, Unusable>,
    ) -> StatusRow {
        let selection = self
            .select(
                harness,
                explicit,
                paths,
                list,
                SelectionMode::Status,
                selected_private,
            )
            .await;
        let usable = matches!(selection, Selection::Ready(_));
        let mut installed = None;
        let mut row = StatusRow::new(harness.into());
        match selection {
            Selection::Ready(copy) => {
                installed = copy.installed;
                row.candidate(copy.source, Some(copy.path));
                row.probed(copy.version, copy.label);
            }
            Selection::Broken(failure) => {
                row.candidate(failure.source, failure.path);
                match failure.kind {
                    FailureKind::KnownBroken {
                        version,
                        reason,
                        listed,
                    } => {
                        row.broken_version(harness.into(), version, &reason, listed);
                    }
                    FailureKind::Failed(why) => row.fail(why),
                }
            }
            Selection::NotInstalled => (),
        }
        if let Some((document, platform)) = list.document.zip(ArtifactPlatform::native()) {
            row.update_available = document.update_available(
                harness.into(),
                platform.as_str(),
                row.version.as_deref(),
                list.now,
            );
            let advised = document.advised(harness.into(), platform.as_str(), list.now);
            row.newer_version = advised
                .zip(row.version.as_deref())
                .filter(|(advised, version)| {
                    compare_versions(advised, version) == Some(Ordering::Greater)
                })
                .map(|(advised, _)| advised.to_owned());
            let default = document.eligible_default(harness.into(), platform.as_str(), list.now);
            if let Ok(default) = default {
                row.can_install = true;
                if !usable {
                    row.download_bytes = InstallTarget::from(&default).download_bytes();
                }
                let version = row.version.as_deref();
                if version
                    .zip(installed.as_deref())
                    .is_some_and(|(version, folder)| default.renews_sign_ins(version, folder))
                {
                    row.update_available = Some(true);
                }
            }
        }
        if usable && harness == DiscoverableHarness::OpenCode && row.source == Some(PERSON) {
            self.own_row(&mut row, list);
        }
        if usable && installed.is_some() {
            let host = self.servers(harness);
            row.waits_for_idle = host.is_some_and(|host| host.waits_for_idle());
        }
        row
    }

    /// The row of a person's own OpenCode that can run. It counts as installed once somebody
    /// needed it and its sign-in plugins are here; an install then has only those to fetch.
    fn own_row(&self, row: &mut StatusRow, list: &CurrentList<'_>) {
        let plugins = self.store.selected(SIGN_INS, SelectionMode::Status);
        let plugins = matches!(plugins, Ok(Some(_)));
        if plugins && self.own_opencode.needed() {
            return;
        }
        row.state = State::NotInstalled;
        let version = row.version.as_deref().unwrap_or_default();
        let listed = list
            .document
            .and_then(|document| document.sign_ins_for(version, list.now).ok());
        row.can_install = plugins || listed.is_some();
        row.download_bytes = listed
            .filter(|_| !plugins)
            .and_then(|listed| InstallTarget::from(&listed).download_bytes());
    }

    /// The version of the person's Pi that `pi` starts. A version this build can't run is
    /// answered without asking whether it starts, or looking for a Node.
    async fn pi_version(&self, pi: &Path, paths: &SearchPaths<'_>) -> Result<String, Unusable> {
        let package = find::package(pi)?;
        if Harness::Pi.unsupported(&package.version).is_some() {
            return Ok(package.version);
        }
        let node = self.node_for(&package, pi, paths).await?;
        // A file of the package answers, not a wrapper, so an unchanged one answers the same.
        let reported = self
            .probes
            .get(
                Harness::Pi,
                &package.entry,
                Some(&node),
                probes::Reuse::Finished,
            )
            .await?;
        if reported != package.version {
            return Err(Unusable::new(
                FailureCause::DoesntStart,
                format!(
                    "{} calls itself {reported}, and its package says {}; it may be in the middle of an update",
                    pi.display(),
                    package.version
                ),
            ));
        }
        Ok(reported)
    }

    /// The first Node that is new enough for `package`.
    async fn node_for(
        &self,
        package: &find::Package,
        pi: &Path,
        paths: &SearchPaths<'_>,
    ) -> Result<PathBuf, Unusable> {
        let mut too_old = None;
        for node in package.nodes(pi, paths) {
            if !node.is_file() || find::node_folder(&node).is_none() {
                continue;
            }
            // One that doesn't answer is passed over: a version manager's stand-in, say, that
            // finds no Node in the empty home folder it is asked in.
            let Ok(version) = self.nodes.version(&node).await else {
                continue;
            };
            if package.runs_on(&version) {
                return Ok(node);
            }
            too_old.get_or_insert(version);
        }
        Err(package.without_node(too_old.as_deref()))
    }

    /// The person's Pi, or the one `config.json` names.
    async fn pi(
        &self,
        config: &HarnessPaths,
        paths: &SearchPaths<'_>,
        list: &CurrentList<'_>,
    ) -> StatusRow {
        match &config.pi {
            None => self.persons_pi_row(paths, list).await,
            Some(None) => StatusRow {
                state: State::Ready,
                source: Some("config"),
                ..StatusRow::new(Harness::Pi)
            },
            Some(Some(head)) => {
                let node = head
                    .node
                    .join(if cfg!(windows) { "node.exe" } else { "node" });
                self.config_only(Harness::Pi, Some(&head.entry), Some(&node), list)
                    .await
            }
        }
    }

    /// The person's Pi, which nothing runs before it is set up for CortexKit.
    async fn persons_pi_row(&self, paths: &SearchPaths<'_>, list: &CurrentList<'_>) -> StatusRow {
        let mut row = self
            .discover_with(DiscoverableHarness::Pi, None, paths, list, || Ok(None))
            .await;
        // The other programs name this cause for one that CortexKit downloaded. This Pi is the
        // person's own, and the reason says what is wrong with it.
        if row.reason_code == Some(FailureCause::DoesntStart) {
            row.reason_code = None;
        }
        let set_up = self.pi_set_up();
        // Installing is an app's word for it: a person's yes to a Pi they already have.
        if row.state == State::Ready {
            let ready = crate::pi_program::is_set_up(&self.root);
            let sets = self.listed_pi_sign_ins().unwrap_or_default();
            row.can_install = ready || !sets.is_empty();
            if !ready {
                row.state = State::NotInstalled;
                let fetched = |set: &SignInSet| set.is_in(&crate::pi_program::folder(&self.root));
                row.download_bytes = sets
                    .first()
                    .filter(|set| !fetched(set))
                    .map(SignInSet::bytes);
            }
            if set_up.is_some_and(|pi| pi.asking()) {
                row.state = State::Installing;
            }
        }
        row
    }

    async fn config_only(
        &self,
        harness: Harness,
        path: Option<&Path>,
        node: Option<&Path>,
        list: &CurrentList<'_>,
    ) -> StatusRow {
        let mut row = StatusRow::new(harness);
        if let Some(path) = path {
            row.candidate(Source::Config, Some(path.to_owned()));
            let checked = harness_discovery::check_explicit(&self.root, path, Some(harness))
                .and_then(|()| {
                    node.map_or(Ok(()), |node| {
                        harness_discovery::check_explicit(&self.root, node, None)
                    })
                });
            let result = match checked {
                Ok(()) => {
                    self.probes
                        .get(harness, path, node, probes::Reuse::Finished)
                        .await
                }
                Err(why) => Err(why),
            };
            match result {
                Ok(version) => match harness.unsupported(&version) {
                    Some(reason) => row.broken_version(harness, version, &reason, false),
                    None => {
                        let label = list.label(harness, &version);
                        match label {
                            Label::KnownBroken { reason } => {
                                row.broken_version(harness, version, reason, true)
                            }
                            _ => row.probed(version, label),
                        }
                    }
                },
                Err(why) => row.fail(why),
            }
        }
        row
    }
}

struct CurrentList<'a> {
    document: Option<&'a Document>,
    now: Timestamp,
}

impl<'a> CurrentList<'a> {
    fn label(&self, harness: Harness, version: &str) -> Label<'a> {
        self.document
            .map_or(Label::NotVerifiedYet, |doc| doc.label(harness, version))
    }
}
