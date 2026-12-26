//! Whether this build can serve a host an earlier module instance left under its holder.
//!
//! A holder outlives the module build that launched it, so each record says what the host
//! and its holder speak: the holder's control protocol, the keeper protocol it speaks with
//! its keeper, every plugin protocol a plugin generation of the host has spoken
//! (`protocols_in_use`), and the digests of the host's launch and plugin. A start refuses
//! before it displaces anything ([`crate::preflight`]) only when this build doesn't serve
//! one of those protocols (an older one it still supports is served). The digests never
//! refuse a start: each held host gets a [`Verdict`], which adopts it, adopts it flagged,
//! or leaves it unattached and Unknown (to be replaced, or until its plugin can be
//! measured). A holder found skewed at `hello` stays Unknown and unattached
//! ([`thalamus_holder::client::hello`]).

use crate::catalog_trust::{Checker, Held, State, TrustRefusal};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use thalamus_harness::process_identity::ProcessIdentity;
use thalamus_holder::record::HolderRecord;
use tokio::time::{Duration, Instant};

/// A persistent read failure must not hold a live server's chats forever. After this wait,
/// judge launch compatibility using the original launch digest or assuming no saved relay grant.
pub(crate) const READ_AGAIN_FOR: Duration = Duration::from_secs(120);

#[derive(Debug, Default)]
struct ReadWait(Mutex<BTreeMap<String, (ProcessIdentity, Instant)>>);

impl ReadWait {
    fn pending(&self, record: &HolderRecord, failed: bool) -> bool {
        let mut waits = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if !failed {
            waits.remove(&record.host_id);
            return false;
        }
        let identity = &record.holder.identity;
        let (held, since) = waits
            .entry(record.host_id.clone())
            .or_insert_with(|| (identity.clone(), Instant::now()));
        if held != identity {
            *held = identity.clone();
            *since = Instant::now();
        }
        since.elapsed() < READ_AGAIN_FOR
    }
}

/// The holders that didn't answer the start's preflight `describe` within its wait
/// ([`crate::preflight`]), each judged from its record instead. The start's adoption then
/// names such a holder Unknown at once rather than waiting the hello bound on it a second
/// time, and asks it again on the re-ask schedule. Each is taken once
/// ([`SilentHolders::take`]), so that re-ask sends a real `hello`. Clones share one set.
#[derive(Clone, Debug, Default)]
pub struct SilentHolders(Arc<Mutex<BTreeSet<String>>>);

impl SilentHolders {
    /// A holder as one process: a record whose holder was replaced is another holder.
    fn key(record: &HolderRecord) -> String {
        let identity = &record.holder.identity;
        format!("{}|{}|{}", record.host_id, identity.pid, identity.start)
    }

    /// `record`'s holder didn't answer the preflight.
    pub fn note(&self, record: &HolderRecord) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(Self::key(record));
    }

    /// Forget every holder noted: a preflight that runs again notes afresh.
    pub fn clear(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    /// Whether `record`'s holder didn't answer the preflight, forgetting it: only the first
    /// attach after the preflight skips its `hello`.
    pub fn take(&self, record: &HolderRecord) -> bool {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(&Self::key(record))
    }
}

/// The plugin protocols this build serves, oldest supported first. Each names a plugin
/// family and the version its requests carry: the hosted Pi head's attach (`pi-head`,
/// `protocol_version` 4 in `crate::pi_head::open`) and the OpenCode 2 plugin's routes
/// (`opencode2-plugin`, which carries no version yet, so version 1).
pub fn plugin_protocols() -> Vec<String> {
    vec![
        crate::opencode2::plugin_protocol(),
        crate::pi_head::open::plugin_protocol(),
    ]
}

/// The keeper protocols this build serves: a holder of an earlier build keeps speaking its
/// own with the keeper it already runs, so this build adopts it only if it knows that one.
pub const KEEPER_PROTOCOLS: &[&str] = &[thalamus_holder::KEEPER_PROTOCOL];

/// What this build would record for one held host: its launch and plugin digests and the
/// algorithm that computed them.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Digests {
    pub algorithm: String,
    pub launch: String,
    pub plugin: String,
}

/// What this build's configuration expects of one host it names: each digest as this
/// build computes it, or why it can't be computed now (an unreadable plugin folder, a
/// missing executable, a configuration that can't be read). The launch and plugin digests
/// are measured separately because they are judged differently ([`Verdict`]). A host the
/// configuration doesn't name has no expectation at all.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Expectation {
    pub algorithm: String,
    pub launch: Result<String, String>,
    pub plugin: Result<String, String>,
    /// Loader-enabled hosts keep only implementation updates, not changed launches.
    pub replace_changed_launch: bool,
}

impl From<Digests> for Expectation {
    fn from(digests: Digests) -> Self {
        Self {
            algorithm: digests.algorithm,
            launch: Ok(digests.launch),
            plugin: Ok(digests.plugin),
            replace_changed_launch: false,
        }
    }
}

impl Expectation {
    /// A host the configuration names whose digests can't be computed at all, for `reason`.
    pub fn unmeasurable(reason: String) -> Self {
        Self {
            algorithm: super::digest::ALGORITHM.into(),
            launch: Err(reason.clone()),
            plugin: Err(reason),
            replace_changed_launch: false,
        }
    }

    /// Both digests, when both could be computed.
    pub fn measured(&self) -> Option<Digests> {
        Some(Digests {
            algorithm: self.algorithm.clone(),
            launch: self.launch.clone().ok()?,
            plugin: self.plugin.clone().ok()?,
        })
    }
}

/// What this build does with a held host whose protocols it serves, judged from the
/// host's recorded digests against this build's [`Expectation`] of it. The plugin digest
/// decides: this build's own plugin (or Pi extension) is what serves the host, so it must
/// be the one the host loaded. A launch digest that differs only means the host runs
/// settings this build wouldn't launch it with now (a newer auth package or Node, say); the
/// host gets them at its next launch, and stopping it for that would cut every turn on it.
/// Loader-enabled hosts instead drain and replace on changed launch settings;
/// implementation-only updates keep both digests unchanged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Verdict {
    /// This build's configuration doesn't name the host: it is judged on its protocols
    /// alone, as any host was before digests were recorded.
    NotConfigured,
    /// Plugin and launch digests are the recorded ones.
    Adopt,
    /// The plugin digest is the recorded one, but the launch digest differs or can't be
    /// computed, as the reason says: adopted and served all the same.
    AdoptFlagged(String),
    /// The launch needs replacing: serve existing turns until they finish or the drain expires.
    Drain(String),
    /// The plugin digest differs, or the digests were computed another way: this build
    /// must not serve the host's plugin. The host is to be stopped and launched fresh.
    Replace(String),
    /// This build's own plugin digest can't be computed: the host is neither adopted nor
    /// replaced, and stays Unknown until a later ask can measure it.
    Leave(String),
}

/// How staging reports a planned replacement without changing its decision shape.
pub(crate) const DRAIN_PREFIX: &str = "drains, then replaced: ";

/// The verdict the start's preflight reached for each held host, by host id, so the start
/// can name the hosts it adopts flagged ([`Verdict::AdoptFlagged`]) once. Clones share one
/// map.
#[derive(Clone, Debug, Default)]
pub struct JudgedHosts(Arc<Mutex<BTreeMap<String, Verdict>>>);

impl JudgedHosts {
    /// The preflight judged host `host` `verdict`.
    pub fn note(&self, host: &str, verdict: Verdict) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .insert(host.to_owned(), verdict);
    }

    /// Forget every verdict noted: a preflight that runs again notes afresh.
    pub fn clear(&self) {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).clear();
    }

    /// Each host noted [`Verdict::AdoptFlagged`], with what differs.
    pub fn flagged(&self) -> BTreeMap<String, String> {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter_map(|(host, verdict)| match verdict {
                Verdict::AdoptFlagged(reason) => Some((host.clone(), reason.clone())),
                _ => None,
            })
            .collect()
    }
}

/// Where a host's expectation is measured from, so a host left for a plugin that couldn't
/// be measured ([`Verdict::Leave`]) is measured again when its holder is asked again: the
/// module data folder, the home folder the hosted heads run in, and this build's commit.
#[derive(Clone)]
pub struct Source {
    pub root: std::path::PathBuf,
    pub home: Option<std::path::PathBuf>,
    pub commit: Option<String>,
    pub(crate) config: std::sync::Arc<crate::config::LaunchConfig>,
}

impl std::fmt::Debug for Source {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Source")
            .field("root", &self.root)
            .finish_non_exhaustive()
    }
}

impl Source {
    fn with_model_paths(&self, paths: &crate::model_facts::Paths) -> Self {
        Self {
            config: Arc::new(self.config.with_model_paths(paths)),
            ..self.clone()
        }
    }
}

/// What this build serves, and what it expects of each host's digests.
#[derive(Clone, Debug)]
pub struct Compat {
    pub holder_protocols: BTreeSet<String>,
    pub keeper_protocols: BTreeSet<String>,
    pub plugin_protocols: BTreeSet<String>,
    /// Per host id, what this build's configuration expects of that host's digests. A host
    /// id with none (its host is no longer configured) is judged on its protocols alone.
    pub digests: BTreeMap<String, Expectation>,
    /// Where [`Self::digests`] were measured, when a host's expectation may be measured
    /// again ([`Self::measured_again`]).
    pub source: Option<Source>,
    /// The shared OpenCode server's current launch facts and module-owned sidecar folder.
    pub opencode2_launch: Option<(std::path::PathBuf, serde_json::Value)>,
    /// What a launch now gets, once the catalog's files or the installed OpenCode changed
    /// since the start.
    latest: Arc<std::sync::RwLock<Option<Arc<Latest>>>>,
    /// Held while [`Self::latest`] is measured, so an older measurement can't replace a newer.
    measuring: Arc<Mutex<()>>,
    /// Whether the model catalog is still trusted, for everything this module launches or
    /// sends itself.
    pub(crate) trust: Arc<Checker>,
    /// Reads the catalog for a launch that has no saved facts it may use.
    facts: Arc<std::sync::OnceLock<std::sync::Weak<crate::model_facts::Source>>>,
    /// Per host id, what the catalog gave the process with this identity at its launch.
    held_catalog: Arc<Mutex<BTreeMap<String, (ProcessIdentity, Held)>>>,
    /// The holders the start's preflight found silent, shared with that preflight.
    pub silent: SilentHolders,
    /// The verdicts the start's preflight reached, shared with that preflight.
    pub judged: JudgedHosts,
    /// Carried holders whose vault relay capability could not be recovered.
    relay_missing: Arc<Mutex<BTreeSet<String>>>,
    /// Set when this start's vault relay didn't open ([`Self::relay_unavailable`]).
    relay_unavailable: Arc<std::sync::atomic::AtomicBool>,
    sign_in_read: Arc<ReadWait>,
    relay_read: Arc<ReadWait>,
}

/// What a program launched now gets from the model catalog.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct LaunchCatalog {
    pub(crate) paths: Option<crate::model_facts::Paths>,
    /// The file the program checks before each model request. `None` when Model Catalog
    /// has no trust object to check.
    trust_file: Option<std::path::PathBuf>,
}

impl LaunchCatalog {
    pub(crate) fn held(&self) -> Held {
        self.paths.as_ref().map_or(Held::NoCatalogData, |paths| {
            Held::Data(paths.trust_id.clone())
        })
    }

    /// Tell the program where to check and what it holds. These variables are left out of
    /// the launch digest: a program with another id is replaced for that alone, and one
    /// that lacks them, or has them where another launch wouldn't, runs on.
    pub(crate) fn apply_trust(&self, env: &mut BTreeMap<String, String>) {
        use crate::catalog_trust::{FILE_ENV, ID_ENV};
        env.remove(FILE_ENV);
        env.remove(ID_ENV);
        let Some(file) = self.trust_file.as_deref().and_then(std::path::Path::to_str) else {
            return;
        };
        env.insert(FILE_ENV.into(), file.into());
        if let Some(id) = self.paths.as_ref().and_then(|paths| paths.trust_id.clone()) {
            env.insert(ID_ENV.into(), id);
        }
    }
}

#[derive(Clone, Debug)]
struct Latest {
    paths: Option<crate::model_facts::Paths>,
    source: Source,
    digests: BTreeMap<String, Expectation>,
    opencode2_launch: Option<(std::path::PathBuf, serde_json::Value)>,
}

impl Latest {
    fn measured(source: Source, paths: Option<crate::model_facts::Paths>) -> Self {
        let applied = match &paths {
            Some(paths) => source.with_model_paths(paths),
            None => source.clone(),
        };
        let opencode2_launch =
            crate::opencode2::auth_plugins::expectation(&applied.root, &applied.config);
        let digests = super::digest::expectations(&applied);
        Self {
            paths,
            source,
            digests,
            opencode2_launch,
        }
    }
}

impl Default for Compat {
    fn default() -> Self {
        Self::this_build()
    }
}

#[async_trait::async_trait]
impl thalamus_holder::client::AttachPolicy for Compat {
    async fn measured_again(
        &self,
        record: &HolderRecord,
    ) -> Option<Box<dyn thalamus_holder::client::AttachPolicy>> {
        self.measured_again(record)
            .await
            .map(|compat| Box::new(compat) as _)
    }

    fn admit(&self, record: &HolderRecord, replacing: bool) -> Result<(), String> {
        if replacing {
            to_replace(self, record)
                .map(drop)
                .ok_or_else(|| "not a host this build replaces".to_owned())
        } else {
            self.check(record)
        }
    }

    fn take_silent(&self, record: &HolderRecord) -> bool {
        self.silent.take(record)
    }

    fn check_relay_read(
        &self,
        record: &HolderRecord,
        restored: Result<Option<bool>, String>,
    ) -> Result<(), String> {
        self.check_relay_read(record, restored)
    }

    fn execute_routes(&self) -> &'static [&'static str] {
        &[
            crate::opencode2::endpoint::TOOLS_EXECUTE,
            crate::bridge::shim_v4::PI_TOOLS_EXECUTE,
        ]
    }
}

/// Why this build is to replace the host `record` names: it serves every protocol the
/// record names, so it can attach and stop the host, but the host's plugin isn't this
/// build's ([`Verdict::Replace`]). `None` for a host it can't serve at all, adopts, or leaves.
pub(crate) fn to_replace(compat: &Compat, record: &HolderRecord) -> Option<String> {
    if !compat.problems(record).is_empty() {
        return None;
    }
    match compat.verdict(record) {
        Verdict::Replace(reason) => Some(reason),
        _ => None,
    }
}

impl Compat {
    /// The protocols this build serves, with no digest expected for any host. The test-only
    /// holder override can name others, so a test can run a build that can't serve what its
    /// holders speak.
    pub fn this_build() -> Self {
        let [holder, keeper, plugin] = thalamus_holder::served_protocol_overrides();
        let set = |overridden: Option<&[String]>, values: &[&str]| -> BTreeSet<String> {
            match overridden {
                Some(values) => values.iter().cloned().collect(),
                None => values.iter().map(|value| (*value).to_owned()).collect(),
            }
        };
        Self {
            holder_protocols: set(holder, thalamus_holder::HOLDER_PROTOCOLS),
            keeper_protocols: set(keeper, KEEPER_PROTOCOLS),
            plugin_protocols: plugin
                .map(<[String]>::to_vec)
                .unwrap_or_else(plugin_protocols)
                .into_iter()
                .collect(),
            digests: BTreeMap::new(),
            source: None,
            opencode2_launch: None,
            latest: Arc::default(),
            measuring: Arc::default(),
            trust: Checker::untracked(),
            facts: Arc::default(),
            held_catalog: Arc::default(),
            silent: SilentHolders::default(),
            judged: JudgedHosts::default(),
            relay_missing: Arc::default(),
            relay_unavailable: Arc::default(),
            sign_in_read: Arc::default(),
            relay_read: Arc::default(),
        }
    }

    fn latest(&self) -> Option<Arc<Latest>> {
        self.latest.read().unwrap().clone()
    }

    /// The configuration a launch now gets, when this compatibility was measured from one.
    fn source_now(&self) -> Option<Source> {
        self.latest()
            .map(|latest| latest.source.clone())
            .or_else(|| self.source.clone())
    }

    pub(crate) fn model_paths(&self) -> Option<crate::model_facts::Paths> {
        self.latest()?.paths.clone()
    }

    pub(crate) fn read_facts_from(&self, source: &Arc<crate::model_facts::Source>) {
        let _ = self.facts.set(Arc::downgrade(source));
    }

    /// The facts for a program about to be launched, all read under the current trust id.
    /// Refuses rather than launch a program on facts that are no longer trusted: it could
    /// send nothing.
    pub(crate) async fn launch_catalog(&self) -> Result<LaunchCatalog, TrustRefusal> {
        let state = self.trust.state().await;
        state.check(&Held::NoCatalogData)?;
        // An older Model Catalog can't withdraw anything, so there is no file to check. A
        // program that couldn't read one it was told of would refuse every request.
        let trust_file = match &state {
            State::Known(_) => Some(self.trust.file().ok_or(TrustRefusal::Unchecked)?.to_owned()),
            _ => None,
        };
        let launch = |paths| LaunchCatalog {
            paths,
            trust_file: trust_file.clone(),
        };
        if matches!(&state, State::Known(trust)
            if trust.state == fusiform_protocol::CatalogTrustState::FirstReleasePending)
        {
            return Ok(launch(None));
        }
        let source = self.facts.get().and_then(std::sync::Weak::upgrade);
        if let Some(source) = source.as_ref().filter(|_| self.model_paths().is_some()) {
            source.finish_first_read().await;
        }
        let current = || {
            self.model_paths()
                .filter(|paths| state.check(&Held::Data(paths.trust_id.clone())).is_ok())
        };
        if let Some(paths) = current() {
            return Ok(launch(Some(paths)));
        }
        if self.model_paths().is_none() {
            // No facts were ever saved here, as on a first start.
            return Ok(launch(None));
        }
        let source = source.ok_or(TrustRefusal::RefreshFailed)?;
        if source.install_saved().await.is_none() {
            source.read_for_launch().await;
        }
        current()
            .map(|paths| launch(Some(paths)))
            .ok_or(TrustRefusal::RefreshFailed)
    }

    /// Wait up to `within` for the catalog's first facts on this computer, if none are saved.
    pub(crate) async fn first_facts(&self, within: std::time::Duration) {
        if self.model_paths().is_some() {
            return;
        }
        if let Some(source) = self.facts.get().and_then(std::sync::Weak::upgrade) {
            source.read_first(within).await;
        }
    }

    /// Whether the facts a launch would use now have to be read again first. Reads local
    /// state only.
    pub(crate) fn facts_stale(&self) -> bool {
        let Some(paths) = self.model_paths() else {
            return false;
        };
        let state = self.trust.local();
        // Before a first release a launch uses no facts, so there is nothing to read.
        !matches!(&state, State::Known(trust)
            if trust.state == fusiform_protocol::CatalogTrustState::FirstReleasePending)
            && state.check(&Held::Data(paths.trust_id)) == Err(TrustRefusal::Changed)
    }

    /// What the program `record` names got from the catalog at its launch.
    fn held_catalog(&self, record: &HolderRecord, holders: Option<&std::path::Path>) -> Held {
        let identity = &record.holder.identity;
        let mut cache = self.held_catalog.lock().unwrap_or_else(|p| p.into_inner());
        if let Some((_, held)) = cache
            .get(&record.host_id)
            .filter(|(process, _)| process == identity)
        {
            return held.clone();
        }
        let default;
        let holders = match (holders, &self.source) {
            (Some(holders), _) => holders,
            (None, Some(source)) => {
                default = thalamus_holder::holders_dir(&source.root);
                &default
            }
            (None, None) => return Held::NoCatalogData,
        };
        // No note of any files: it was launched without them.
        let Some(paths) = crate::model_facts::held::read(holders, record) else {
            return Held::NoCatalogData;
        };
        let held = Held::Data(paths.trust_id);
        cache.insert(record.host_id.clone(), (identity.clone(), held.clone()));
        held
    }

    /// Why the held program `record` names, or a program launched now when there is none,
    /// can't start a turn. Reads local state only.
    pub(crate) fn catalog_turn(&self, record: Option<&HolderRecord>) -> Option<TrustRefusal> {
        let held = record.map_or(Held::NoCatalogData, |record| {
            self.held_catalog(record, None)
        });
        self.trust.local().check(&held).err()
    }

    /// Why the running program `record` names has to be replaced for what the catalog gave
    /// it, if it has to be.
    pub(crate) fn untrusted(&self, record: &HolderRecord) -> Option<String> {
        self.untrusted_at(record, None)
    }

    /// A program whose catalog data is no longer trusted is replaced. One whose trust state
    /// can't be read stays: that is a fault of this computer, not of the program.
    fn untrusted_at(
        &self,
        record: &HolderRecord,
        holders: Option<&std::path::Path>,
    ) -> Option<String> {
        let why = match self
            .trust
            .local()
            .check(&self.held_catalog(record, holders))
        {
            Err(TrustRefusal::Withdrawn) => "the model catalog it was launched with was withdrawn",
            Err(TrustRefusal::Changed) => {
                "it was launched with a model catalog that is no longer the trusted one"
            }
            Ok(()) | Err(TrustRefusal::Unchecked | TrustRefusal::RefreshFailed) => return None,
        };
        Some(format!("{}: {why}", record.host_id))
    }

    pub(crate) fn update_model_paths(
        &self,
        root: &std::path::Path,
        config: Arc<crate::config::LaunchConfig>,
        paths: crate::model_facts::Paths,
    ) {
        let _measuring = self.measuring.lock().unwrap_or_else(|p| p.into_inner());
        self.measure(super::digest::source(root, config), Some(paths));
    }

    #[cfg(test)]
    pub(crate) fn install_model_paths(&self, source: Source, paths: crate::model_facts::Paths) {
        self.measure(source, Some(paths));
    }

    /// An OpenCode was installed, updated or removed: judge running servers by the one a
    /// launch now gets. It hashes files, so call it from a blocking thread.
    pub(crate) fn installed_changed(&self) {
        let _measuring = self.measuring.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(source) = self.source_now() {
            let source = super::digest::source(&source.root, source.config);
            self.measure(source, self.model_paths());
        }
    }

    fn measure(&self, source: Source, paths: Option<crate::model_facts::Paths>) {
        *self.latest.write().unwrap() = Some(Arc::new(Latest::measured(source, paths)));
    }

    /// The [`Self::verdict`] on `record` if `program` were the OpenCode installed now. `None`
    /// for a configuration that has none. It hashes files, so call it from a blocking thread.
    pub(crate) fn verdict_with(
        &self,
        record: &HolderRecord,
        program: crate::harness_install::Installed,
    ) -> Option<Verdict> {
        let mut source = self.source_now()?;
        let mut config = (*source.config).clone();
        config.opencode2 = Some(config.opencode2.take()?.with_program(program).ok()?);
        source.config = Arc::new(config);
        let latest = Latest::measured(source, self.model_paths());
        self.compare_with(Some(Arc::new(latest)), record, None).ok()
    }

    /// This start's vault relay didn't open, so a host launched now gets no relay
    /// capability either. Draining and replacing a carried host for a missing capability
    /// would only end its runs and launch it again without one, so every relay drain noted
    /// so far is dropped and none is noted after this. The next start whose relay opens
    /// notes them again from the holder records.
    pub(crate) fn relay_unavailable(&self) {
        // The flag is set under the set's lock, so a note racing this call either lands
        // before the clear or sees the flag.
        let mut missing = self.relay_missing.lock().unwrap_or_else(|p| p.into_inner());
        self.relay_unavailable
            .store(true, std::sync::atomic::Ordering::SeqCst);
        missing.clear();
    }

    pub(crate) fn expects_relay(&self, record: &HolderRecord) -> bool {
        let Some(source) = self.source_now() else {
            return false;
        };
        let latest = self.latest();
        let digests = latest
            .as_ref()
            .map_or(&self.digests, |latest| &latest.digests);
        if record.pi.is_none() {
            return source.config.opencode2.is_some()
                && digests.contains_key(&record.host_id)
                && matches!(record.host_id.as_str(), "opencode2" | "opencode2-workers");
        }
        #[cfg(unix)]
        return source
            .config
            .pi
            .as_ref()
            .and_then(|pi| pi.hosted_heads.as_ref())
            .is_some()
            && (digests.contains_key(&record.host_id)
                || crate::pi_hosted::sessions::is_session_holder(&record.host_id));
        #[cfg(not(unix))]
        false
    }

    pub(crate) fn note_missing_relay(&self, record: &HolderRecord) {
        if !self.expects_relay(record) {
            return;
        }
        let mut missing = self.relay_missing.lock().unwrap_or_else(|p| p.into_inner());
        if !self
            .relay_unavailable
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            missing.insert(SilentHolders::key(record));
        }
    }

    pub(crate) fn check_relay_read(
        &self,
        record: &HolderRecord,
        restored: Result<Option<bool>, String>,
    ) -> Result<(), String> {
        if crate::opencode2::held::is_server(&record.host_id)
            && self.expects_relay(record)
            && self.relay_read.pending(record, restored.is_err())
        {
            return Err(format!(
                "the saved relay grant can't be read: {}",
                restored.unwrap_err()
            ));
        }
        match restored {
            Ok(Some(false)) | Err(_) => self.note_missing_relay(record),
            Ok(Some(true)) => {
                self.relay_missing
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .remove(&SilentHolders::key(record));
            }
            Ok(None) => {}
        }
        Ok(())
    }

    fn relay_drain(&self, record: &HolderRecord) -> Option<Verdict> {
        self.relay_missing
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .contains(&SilentHolders::key(record))
            .then(|| Verdict::Drain(relay_drain_reason(record)))
    }

    /// Every protocol of `record`'s this build can't serve, each named for the operator;
    /// empty when this build serves them all. Only these refuse a start: a digest
    /// difference never does ([`Self::verdict`]). A field the record doesn't carry yet (a
    /// keeper not yet recorded) has nothing to judge.
    pub fn problems(&self, record: &HolderRecord) -> Vec<String> {
        let host = &record.host_id;
        let mut problems = Vec::new();
        if !self.holder_protocols.contains(&record.holder.protocol) {
            problems.push(format!(
                "{host}: holder protocol {} isn't served (this build serves {:?})",
                record.holder.protocol, self.holder_protocols
            ));
        }
        if let Some(keeper) = &record.keeper {
            if !self.keeper_protocols.contains(&keeper.protocol) {
                problems.push(format!(
                    "{host}: keeper protocol {} isn't served (this build serves {:?})",
                    keeper.protocol, self.keeper_protocols
                ));
            }
        }
        let unserved: Vec<&String> = record
            .plugin
            .protocols_in_use
            .iter()
            .filter(|protocol| !self.plugin_protocols.contains(*protocol))
            .collect();
        if !unserved.is_empty() {
            problems.push(format!(
                "{host}: plugin protocols {unserved:?} in use aren't served (this build serves {:?})",
                self.plugin_protocols
            ));
        }
        problems
    }

    /// What this build does with the host `record` names, judged from its digests
    /// ([`Verdict`]).
    pub fn verdict(&self, record: &HolderRecord) -> Verdict {
        self.verdict_at(record, None)
    }

    pub(crate) fn verdict_at(
        &self,
        record: &HolderRecord,
        holders: Option<&std::path::Path>,
    ) -> Verdict {
        self.compare(record, holders).unwrap_or_else(Verdict::Leave)
    }

    /// An unreadable sidecar needs another attachment attempt, even if the holder's
    /// earlier compatibility check got an answer and admitted the attachment.
    pub(crate) fn compare(
        &self,
        record: &HolderRecord,
        holders: Option<&std::path::Path>,
    ) -> Result<Verdict, String> {
        self.compare_with(self.latest(), record, holders)
    }

    fn compare_with(
        &self,
        latest: Option<Arc<Latest>>,
        record: &HolderRecord,
        holders: Option<&std::path::Path>,
    ) -> Result<Verdict, String> {
        let host = &record.host_id;
        let digests = latest
            .as_ref()
            .map_or(&self.digests, |launch| &launch.digests);
        let opencode2_launch = latest
            .as_ref()
            .map_or(&self.opencode2_launch, |launch| &launch.opencode2_launch)
            .as_ref()
            .map(|(root, facts)| {
                // Offline staging measures the candidate's launch but reads the
                // auth sidecar from the held hosts' data folder.
                (
                    self.opencode2_launch
                        .as_ref()
                        .map_or(root, |(held_root, _)| held_root),
                    facts,
                )
            });
        let Some(expected) = digests.get(host) else {
            return Ok(self
                .relay_drain(record)
                .or_else(|| self.untrusted_at(record, holders).map(Verdict::Drain))
                .unwrap_or(Verdict::NotConfigured));
        };
        let algorithm = record.digest_algorithm.clone().unwrap_or_default();
        if algorithm != expected.algorithm {
            return Ok(Verdict::Replace(format!(
                "{host}: digest algorithm {algorithm:?} differs from this build's {:?}",
                expected.algorithm
            )));
        }
        match &expected.plugin {
            Err(reason) => {
                return Ok(Verdict::Leave(format!(
                    "{host}: this build's plugin digest can't be computed ({reason})"
                )))
            }
            Ok(plugin) if *plugin != record.plugin.digest => {
                return Ok(Verdict::Replace(format!(
                    "{host}: plugin digest {} differs from this build's {plugin}",
                    record.plugin.digest
                )))
            }
            Ok(_) => {}
        }
        if let Some(drain) = self
            .relay_drain(record)
            .or_else(|| self.untrusted_at(record, holders).map(Verdict::Drain))
        {
            return Ok(drain);
        }
        let sidecar = if let Some((root, _)) =
            opencode2_launch.filter(|_| record.host_id == crate::opencode2::held::HOST_ID)
        {
            let read = crate::opencode2::auth_plugins::read(root, record);
            if self.sign_in_read.pending(record, read.is_err()) {
                return Err(format!(
                    "the OpenCode 2 sign-in record can't be read: {}",
                    read.unwrap_err()
                ));
            }
            read.ok().flatten()
        } else {
            None
        };
        let held_launch = sidecar
            .as_ref()
            .map_or(record.launch_digest.as_str(), |s| s.held_digest());
        Ok(match &expected.launch {
            Ok(launch) if launch == held_launch && sidecar.as_ref().is_none_or(|s| s.state == crate::opencode2::auth_plugins::State::Applied) => Verdict::Adopt,
            Ok(_) if sidecar.as_ref().zip(opencode2_launch).is_some_and(|(s, (_, facts))| {
                // A sign-in update does not change the running server's model paths.
                match latest.as_ref().and_then(|latest| latest.held_source(record, holders)) {
                    Some(source) => crate::opencode2::auth_plugins::expectation(
                        &source.root,
                        &source.config,
                    ).is_some_and(|(_, held_path_facts)| s.needs_update(&held_path_facts)),
                    None => s.needs_update(facts),
                }
            }) => Verdict::Adopt,
            Ok(launch) if expected.replace_changed_launch => {
                if launch != held_launch
                    && sidecar.as_ref().is_none_or(|s| s.state == crate::opencode2::auth_plugins::State::Applied)
                {
                    if let Some(flagged) = latest.as_ref().and_then(|latest| {
                        latest.flag_if_only_paths_changed(record, holders, held_launch)
                    }) {
                        return Ok(flagged);
                    }
                }
                Verdict::Drain(format!(
                    "{host}: launch digest {held_launch} differs from this build's {launch}"
                ))
            }
            Err(reason) if expected.replace_changed_launch => Verdict::Leave(format!(
                "{host}: this build's launch digest can't be computed ({reason})"
            )),
            Ok(launch) => Verdict::AdoptFlagged(format!(
                "{host}: launch digest {} differs from this build's {launch}; the host keeps its settings until its next launch",
                record.launch_digest
            )),
            Err(reason) => Verdict::AdoptFlagged(format!(
                "{host}: this build's launch digest can't be computed ({reason}); the host keeps its settings until its next launch"
            )),
        })
    }

    /// Whether this instance may attach to the host `record` names and serve it: every
    /// protocol served, and a verdict that adopts it. A host to replace or to leave is
    /// refused with its verdict named, so it stays unattached and Unknown.
    pub fn check(&self, record: &HolderRecord) -> Result<(), String> {
        let problems = self.problems(record);
        if !problems.is_empty() {
            return Err(problems.join("; "));
        }
        match self.verdict(record) {
            Verdict::NotConfigured
            | Verdict::Adopt
            | Verdict::AdoptFlagged(_)
            | Verdict::Drain(_) => Ok(()),
            Verdict::Replace(reason) => Err(format!("to be replaced: {reason}")),
            Verdict::Leave(reason) => Err(format!("left unadopted: {reason}")),
        }
    }

    /// This compatibility with the host `record` names measured again, when its verdict is
    /// [`Verdict::Leave`] and this compatibility knows where it was measured; `None`
    /// otherwise, so every host judged adopted keeps the expectation its start judged. The
    /// measurement hashes files, so it runs on the blocking pool.
    pub async fn measured_again(&self, record: &HolderRecord) -> Option<Compat> {
        let latest = self.latest();
        let source = latest
            .as_ref()
            .map(|launch| match &launch.paths {
                Some(paths) => launch.source.with_model_paths(paths),
                None => launch.source.clone(),
            })
            .or_else(|| self.source.clone())?;
        if !matches!(self.compare(record, None), Ok(Verdict::Leave(_))) {
            return None;
        }
        let host = record.host_id.clone();
        let measured = {
            let host = host.clone();
            tokio::task::spawn_blocking(move || super::digest::expectation_of(&source, &host))
                .await
                .ok()?
        };
        let mut again = self.clone();
        fn replace(
            digests: &mut BTreeMap<String, Expectation>,
            host: String,
            measured: Option<Expectation>,
        ) {
            match measured {
                Some(expectation) => {
                    digests.insert(host, expectation);
                }
                None => {
                    digests.remove(&host);
                }
            }
        }
        if let Some(latest) = latest {
            let mut launch = (*latest).clone();
            replace(&mut launch.digests, host, measured);
            again.latest = Arc::new(std::sync::RwLock::new(Some(Arc::new(launch))));
        } else {
            replace(&mut again.digests, host, measured);
        };
        Some(again)
    }
}

impl Latest {
    fn held_source(
        &self,
        record: &HolderRecord,
        holders: Option<&std::path::Path>,
    ) -> Option<Source> {
        let default;
        let holders = match holders {
            Some(holders) => holders,
            None => {
                default = thalamus_holder::holders_dir(&self.source.root);
                &default
            }
        };
        let paths = crate::model_facts::held::read(holders, record)?;
        if Some(&paths) == self.paths.as_ref() {
            return None;
        }
        // Start with the unmodified candidate config, so a held launch without a rendered
        // model list uses the configured env, not the newest catalog's rendered list.
        Some(self.source.with_model_paths(&paths))
    }

    fn flag_if_only_paths_changed(
        &self,
        record: &HolderRecord,
        holders: Option<&std::path::Path>,
        held_digest: &str,
    ) -> Option<Verdict> {
        let source = self.held_source(record, holders)?;
        let expected = super::digest::expectation_of(&source, &record.host_id)?;
        if expected.launch.ok()? != held_digest {
            return None;
        }
        let latest = self.paths.as_ref()?;
        let facts = latest.facts.display();
        let models = latest.models.as_ref().map_or_else(String::new, |path| {
            format!(" and model list {}", path.display())
        });
        Some(Verdict::AdoptFlagged(format!(
            "{}: the host keeps its model facts until its next launch, when it takes {facts}{models}",
            record.host_id
        )))
    }
}

pub(crate) fn relay_drain_reason(record: &HolderRecord) -> String {
    format!(
        "{}: its launch has no usable vault relay capability",
        record.host_id
    )
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use thalamus_holder::record::{HolderEntry, KeeperEntry, PluginEntry, RECORD_VERSION};

    pub(crate) fn record() -> HolderRecord {
        let identity = ProcessIdentity {
            pid: 4242,
            start: "boot:1".into(),
            group: 4242,
            uid: Default::default(),
        };
        HolderRecord {
            version: RECORD_VERSION,
            host_id: "opencode2".into(),
            holder: HolderEntry {
                identity: identity.clone(),
                exe_digest: String::new(),
                protocol: thalamus_holder::protocol::HOLDER_PROTOCOL.into(),
            },
            keeper: Some(KeeperEntry {
                identity,
                protocol: thalamus_holder::KEEPER_PROTOCOL.into(),
            }),
            host: None,
            control_endpoint: "127.0.0.1:1".into(),
            launch_digest: "sha256:launch".into(),
            digest_algorithm: Some("algorithm/1".into()),
            relay_provisioned: false,
            plugin: PluginEntry {
                path: None,
                digest: "sha256:plugin".into(),
                protocols_in_use: ["pi-head/4".to_owned()].into(),
            },
            highest_generation: 0,
            instance: None,
            pi: None,
            pin: "/pin".into(),
            stopped: false,
            exit_reason: None,
            exit_status: None,
        }
    }

    /// Protocols are compatible when this build serves each one in use, an older one it
    /// still supports included; equality isn't required.
    #[test]
    fn a_build_serving_every_protocol_in_use_adopts_an_older_one_too() {
        let mut compat = Compat::this_build();
        compat.plugin_protocols.insert("pi-head/5".into());
        compat.holder_protocols.insert("thalamus-holder/2".into());
        compat
            .keeper_protocols
            .insert("thalamus-host-supervisor/4".into());
        assert_eq!(compat.problems(&record()), Vec::<String>::new());
    }

    /// Each protocol the record names is checked on its own: an unserved holder, keeper or
    /// plugin protocol is named.
    #[test]
    fn each_unserved_protocol_is_named() {
        let mut holder = record();
        holder.holder.protocol = "thalamus-holder/9".into();
        assert!(Compat::this_build().problems(&holder)[0].contains("holder protocol"));
        let mut keeper = record();
        keeper.keeper.as_mut().unwrap().protocol = "thalamus-host-supervisor/9".into();
        assert!(Compat::this_build().problems(&keeper)[0].contains("keeper protocol"));
        let mut plugin = record();
        plugin.plugin.protocols_in_use.insert("pi-head/9".into());
        assert!(Compat::this_build().problems(&plugin)[0].contains("pi-head/9"));
    }

    /// One verdict per host from its digests, never a refusal: equal digests adopt; a
    /// launch digest that differs or can't be computed adopts flagged; a plugin digest or
    /// algorithm that differs replaces; a plugin digest that can't be computed leaves the
    /// host; a host not configured is judged on its protocols alone. Only the protocols
    /// are problems.
    #[test]
    fn each_host_gets_one_verdict_from_its_digests() {
        let expected = Digests {
            algorithm: "algorithm/1".into(),
            launch: "sha256:launch".into(),
            plugin: "sha256:plugin".into(),
        };
        let mut compat = Compat::this_build();
        compat
            .digests
            .insert("opencode2".into(), expected.clone().into());
        assert_eq!(compat.verdict(&record()), Verdict::Adopt);
        assert_eq!(compat.check(&record()), Ok(()));
        type Change = Box<dyn Fn(&mut HolderRecord, &mut Expectation)>;
        let cases: Vec<(&str, Change, &str)> = vec![
            (
                "launch digest",
                Box::new(|r: &mut HolderRecord, _: &mut Expectation| {
                    r.launch_digest = "sha256:other".into()
                }),
                "flagged",
            ),
            (
                "launch digest can't be computed",
                Box::new(|_: &mut HolderRecord, e: &mut Expectation| {
                    e.launch = Err("no executable".into())
                }),
                "flagged",
            ),
            (
                "plugin digest",
                Box::new(|r: &mut HolderRecord, _: &mut Expectation| {
                    r.plugin.digest = "sha256:other".into()
                }),
                "replace",
            ),
            (
                "digest algorithm",
                Box::new(|r: &mut HolderRecord, _: &mut Expectation| {
                    r.digest_algorithm = Some("algorithm/2".into())
                }),
                "replace",
            ),
            (
                "plugin digest can't be computed",
                Box::new(|_: &mut HolderRecord, e: &mut Expectation| {
                    e.plugin = Err("no plugin folder".into())
                }),
                "leave",
            ),
        ];
        for (field, change, expect) in cases {
            let mut changed = record();
            let mut expectation: Expectation = expected.clone().into();
            change(&mut changed, &mut expectation);
            let mut compat = compat.clone();
            compat.digests.insert("opencode2".into(), expectation);
            assert!(compat.problems(&changed).is_empty(), "{field}");
            let verdict = compat.verdict(&changed);
            let matches = match (&verdict, expect) {
                (Verdict::AdoptFlagged(why), "flagged") => {
                    compat.check(&changed).is_ok() && why.contains("launch digest")
                }
                (Verdict::Replace(why), "replace") => {
                    compat.check(&changed).is_err() && why.contains(field)
                }
                (Verdict::Leave(why), "leave") => {
                    compat.check(&changed).is_err() && why.contains("no plugin folder")
                }
                _ => false,
            };
            assert!(matches, "{field}: {verdict:?}");
        }
        let mut unconfigured = record();
        unconfigured.host_id = "pi-elsewhere".into();
        assert_eq!(compat.verdict(&unconfigured), Verdict::NotConfigured);
        assert_eq!(compat.check(&unconfigured), Ok(()));
    }

    #[test]
    fn plugin_loader_launch_changes_replace_while_legacy_launch_changes_only_flag() {
        let record = record();
        let mut compat = Compat::this_build();
        let expected = Digests {
            algorithm: "algorithm/1".into(),
            launch: "sha256:new-launch".into(),
            plugin: record.plugin.digest.clone(),
        };
        compat
            .digests
            .insert(record.host_id.clone(), expected.into());
        assert!(matches!(compat.verdict(&record), Verdict::AdoptFlagged(_)));
        compat
            .digests
            .get_mut(&record.host_id)
            .unwrap()
            .replace_changed_launch = true;
        assert!(
            matches!(compat.verdict(&record), Verdict::Drain(why) if why.contains("launch digest"))
        );
        compat.digests.get_mut(&record.host_id).unwrap().launch = Ok(record.launch_digest.clone());
        assert_eq!(compat.verdict(&record), Verdict::Adopt);
        compat.digests.get_mut(&record.host_id).unwrap().plugin = Ok("sha256:new-loader".into());
        assert!(
            matches!(compat.verdict(&record), Verdict::Replace(why) if why.contains("plugin digest"))
        );
    }

    struct FactsChange {
        root: tempfile::TempDir,
        config: Arc<crate::config::LaunchConfig>,
        record: HolderRecord,
        old: crate::model_facts::Paths,
        newest: crate::model_facts::Paths,
    }

    impl FactsChange {
        fn new() -> Self {
            let root = tempfile::tempdir().unwrap();
            let exe = root.path().join("opencode");
            let plugin = root.path().join("plugin");
            let auth = root.path().join("anthropic-auth-1.0.0.mjs");
            std::fs::write(&exe, "host image").unwrap();
            std::fs::create_dir(&plugin).unwrap();
            std::fs::write(plugin.join("index.ts"), "plugin content").unwrap();
            std::fs::write(&auth, "old sign-in plugin").unwrap();
            let config = Arc::new(crate::config::LaunchConfig {
                model_facts_enabled: true,
                opencode2: Some(
                    serde_json::from_value(serde_json::json!({
                        "executable": exe,
                        "plugin": plugin,
                        "hosts": {"plugins": [auth]},
                    }))
                    .unwrap(),
                ),
                ..Default::default()
            });
            let old = crate::model_facts::publish_test_version(root.path(), 42, false);
            let actual = crate::opencode2::launch_digests(
                config.with_model_paths(&old).opencode2.as_ref().unwrap(),
                true,
            )
            .unwrap();
            let mut record = record();
            record.launch_digest = actual.launch;
            record.plugin.digest = actual.plugin;
            record.digest_algorithm = Some(actual.algorithm);
            let newest = crate::model_facts::publish_test_version(root.path(), 43, true);
            Self {
                root,
                config,
                record,
                old,
                newest,
            }
        }

        fn write_sidecar(&self) {
            let dir = thalamus_holder::holders_dir(self.root.path());
            std::fs::create_dir(&dir).unwrap();
            crate::model_facts::held::write(&dir, &self.record, self.old.clone()).unwrap();
            let config = self.config.with_model_paths(&self.old);
            let facts =
                crate::opencode2::launch_facts(config.opencode2.as_ref().unwrap(), true).unwrap();
            thalamus_holder::record::write_private_atomically(
                &dir.join("opencode2.launch-facts"),
                &serde_json::to_vec(&serde_json::json!({
                    "holder": self.record.holder.identity,
                    "digest": self.record.launch_digest,
                    "facts": facts,
                    "state": "applied",
                }))
                .unwrap(),
            )
            .unwrap();
        }

        fn change_sign_in_plugin(&mut self) {
            let auth = self.root.path().join("anthropic-auth-1.0.1.mjs");
            std::fs::write(&auth, "new sign-in plugin").unwrap();
            Arc::make_mut(&mut self.config)
                .opencode2
                .as_mut()
                .unwrap()
                .hosts
                .plugins = vec![auth];
        }

        fn verdict(&self) -> Verdict {
            crate::wire::start_compat(self.root.path(), self.config.clone()).verdict(&self.record)
        }
    }

    #[test]
    fn carried_launch_with_newer_model_facts_adopts_an_in_place_sign_in_update() {
        let mut change = FactsChange::new();
        change.write_sidecar();
        change.change_sign_in_plugin();
        assert_eq!(change.verdict(), Verdict::Adopt);
    }

    #[test]
    fn carried_launch_with_only_newer_model_facts_is_adopted_flagged() {
        let change = FactsChange::new();
        change.write_sidecar();
        let verdict = change.verdict();
        assert!(
            matches!(&verdict, Verdict::AdoptFlagged(why)
            if why.contains(change.newest.facts.to_str().unwrap())
                && why.contains(change.newest.models.as_ref().unwrap().to_str().unwrap())
                && why.contains("next launch")),
            "{verdict:?}"
        );
    }

    #[test]
    fn carried_launch_with_newer_model_facts_and_other_changes_still_drains() {
        let mut change = FactsChange::new();
        change.write_sidecar();
        change.change_sign_in_plugin();
        Arc::make_mut(&mut change.config)
            .opencode2
            .as_mut()
            .unwrap()
            .hosts
            .env
            .insert("OTHER_SETTING".into(), "changed".into());
        assert!(matches!(change.verdict(), Verdict::Drain(_)));
    }

    #[test]
    fn carried_launch_with_newer_model_facts_but_no_matching_sidecar_still_drains() {
        let mut change = FactsChange::new();
        assert!(matches!(change.verdict(), Verdict::Drain(_)));
        change.write_sidecar();
        change.record.holder.identity.start = "boot:a-different-holder".into();
        assert!(matches!(change.verdict(), Verdict::Drain(_)));
    }

    use crate::catalog_trust::tests::{trust, verified, withdrawn, write_file, write_trust};

    /// A server launched before Model Catalog had a trust object holds facts without an id.
    /// The first object says `since_ms: 0`, and the server runs on: it is adopted like on
    /// any other start, and a launch now has the same digest as before.
    #[tokio::test]
    async fn a_server_launched_before_trust_ids_is_adopted_after_the_upgrade() {
        let mut change = FactsChange::new();
        change.write_sidecar();
        let before = change.verdict();
        write_trust(
            change.root.path(),
            &trust(
                fusiform_protocol::CatalogTrustState::Verified,
                &"a".repeat(32),
                0,
            ),
        );
        assert_eq!(change.verdict(), before);
        assert!(matches!(before, Verdict::AdoptFlagged(_)), "{before:?}");

        // The same server with the newest facts matches a launch made now exactly, though
        // that launch would also be told where the trust file is.
        change.old = change.newest.clone();
        let config = change.config.with_model_paths(&change.newest);
        change.record.launch_digest =
            crate::opencode2::launch_digests(config.opencode2.as_ref().unwrap(), true)
                .unwrap()
                .launch;
        std::fs::remove_dir_all(thalamus_holder::holders_dir(change.root.path())).unwrap();
        change.write_sidecar();
        let compat = crate::wire::start_compat(change.root.path(), change.config.clone());
        assert_eq!(compat.verdict(&change.record), Verdict::Adopt);
        assert_eq!(compat.catalog_turn(Some(&change.record)), None);
        let mut env = BTreeMap::new();
        compat.launch_catalog().await.unwrap().apply_trust(&mut env);
        assert_eq!(
            env.into_keys().collect::<Vec<_>>(),
            [crate::catalog_trust::FILE_ENV]
        );
    }

    /// A held program whose facts are from another trust period is replaced, whichever
    /// period that was. Newer facts of the same period only flag it, and a trust file that
    /// can't be read says nothing against the program.
    #[test]
    fn only_a_lost_trust_drains_a_held_program() {
        type Change = fn(&std::path::Path);
        let cases: [(&str, Change, Option<&str>); 6] = [
            (
                "same period",
                |root| write_trust(root, &verified(&"a".repeat(32))),
                None,
            ),
            (
                "another period",
                |root| write_trust(root, &verified(&"b".repeat(32))),
                Some("no longer the trusted one"),
            ),
            (
                "withdrawn",
                |root| write_trust(root, &withdrawn()),
                Some("was withdrawn"),
            ),
            ("damaged", |root| write_file(root, b"{"), None),
            (
                "first release pending again",
                |root| {
                    let pending = fusiform_protocol::CatalogTrustState::FirstReleasePending;
                    write_trust(root, &trust(pending, &"c".repeat(32), 1));
                },
                Some("no longer the trusted one"),
            ),
            (
                "an older model catalog",
                |_| {},
                Some("no longer the trusted one"),
            ),
        ];
        for (name, change_trust, drains) in cases {
            let mut change = FactsChange::new();
            change.old = crate::model_facts::publish_trusted_version(
                change.root.path(),
                44,
                true,
                Some(&"a".repeat(32)),
            );
            let newer = crate::model_facts::publish_trusted_version(
                change.root.path(),
                45,
                true,
                Some(&"a".repeat(32)),
            );
            assert_ne!(change.old, newer);
            let config = change.config.with_model_paths(&change.old);
            change.record.launch_digest =
                crate::opencode2::launch_digests(config.opencode2.as_ref().unwrap(), true)
                    .unwrap()
                    .launch;
            change.write_sidecar();
            change_trust(change.root.path());
            match (change.verdict(), drains) {
                (Verdict::Drain(why), Some(expected)) => {
                    assert!(why.contains(expected), "{name}: {why}")
                }
                (Verdict::AdoptFlagged(why), None) => {
                    assert!(why.contains("next launch"), "{name}: {why}")
                }
                (verdict, _) => panic!("{name}: {verdict:?}"),
            }
        }
    }

    /// A program launched without facts holds nothing that could lose its trust. Only a
    /// withdrawal stops it.
    #[test]
    fn a_program_without_catalog_data_is_drained_only_by_a_withdrawal() {
        let root = tempfile::tempdir().unwrap();
        let compat = || {
            crate::wire::start_compat(
                root.path(),
                Arc::new(crate::config::LaunchConfig::default()),
            )
        };
        let mut unconfigured = record();
        unconfigured.host_id = "pi-elsewhere".into();
        write_trust(root.path(), &verified(&"a".repeat(32)));
        assert_eq!(compat().verdict(&unconfigured), Verdict::NotConfigured);
        write_trust(root.path(), &withdrawn());
        assert!(matches!(compat().verdict(&unconfigured), Verdict::Drain(_)));
    }
}
