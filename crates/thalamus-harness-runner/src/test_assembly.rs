//! How the runner crate's own tests build a [`Runner`] and a [`Store`].
//!
//! The harness module assembles a runner with the adapters that read each host's native
//! stores (OpenCode's database, Claude Code and Pi journal files) and with the host
//! operations a harness move needs. This crate depends on no host crate, so its tests
//! use the stand-ins here instead: every adapter method that would reach a host's native
//! store panics, naming the method. A test that needs one belongs in the harness module,
//! whose tests use the real adapters.
//!
//! The traits keep the method names the module's assembly traits use, so a test reads the
//! same in either crate. They live at their own path (`test_assembly::RunnerAssembly`)
//! rather than the crate root, so the module's tests, which see this crate's
//! `test-support` items, keep resolving `crate::RunnerAssembly` to the module's own trait.

use crate::management::OpenModel;
use crate::management::SharedLedger;
use crate::native_tools::Provider;
use crate::runner::{
    host::{Host, ModelsUnknown, PrivateHostPaths},
    move_hosts::{BeforeImport, ClaudeJournalFormat, MoveHosts, OpenCodeMove, ScenarioCopy},
    promote::{PromotionEvidence, SteerReply},
    store::{
        harness_content::{
            ContentAdapters, ContentLocator, HarnessContent, NumberFillPages, PiJournalFile,
        },
        media_backfill::Page,
        Store,
    },
    Clock, Refusal, Runner,
};
use cortexkit_store::SqliteStore;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::File,
    path::{Path, PathBuf},
    sync::Arc,
};
use thalamus_high_water::HighWater;
use uuid::Uuid;

fn unavailable(what: &str) -> ! {
    panic!(
        "{what} reads a host's native store, which the runner crate's tests can't reach; \
         a test that needs it belongs in the harness module, and one there that drives a \
         stand-in runner calls use_module_assembly first"
    )
}

/// The harness module's real adapters, for its tests that build runners through this
/// module (the stand-in host's fixtures do). Before the runner had its own crate those
/// fixtures always had them; a module test that reads a host's native store through a
/// stand-in runner installs them with [`use_module_assembly`].
#[cfg(feature = "test-seams")]
pub struct ModuleAssembly {
    pub adapters: &'static dyn ContentAdapters,
    pub move_hosts: MoveHostsFor,
}

/// Builds the move hosts for a runner from the hosts it is given.
#[cfg(feature = "test-seams")]
pub type MoveHostsFor = fn(&BTreeMap<String, Arc<dyn Host>>) -> Box<dyn MoveHosts>;

#[cfg(feature = "test-seams")]
static MODULE: std::sync::OnceLock<ModuleAssembly> = std::sync::OnceLock::new();

/// Build every later runner and store of this process with the module's `assembly`. The
/// first call wins, and nothing turns it off, as when every fixture had them.
#[cfg(feature = "test-seams")]
pub fn use_module_assembly(assembly: ModuleAssembly) {
    let _ = MODULE.set(assembly);
}

/// The adapters, move hosts and fallback versions a runner built here gets: the module's
/// once installed, the stand-ins otherwise.
fn parts(
    hosts: &BTreeMap<String, Arc<dyn Host>>,
) -> (&'static dyn ContentAdapters, Box<dyn MoveHosts>) {
    #[cfg(feature = "test-seams")]
    if let Some(module) = MODULE.get() {
        return (module.adapters, (module.move_hosts)(hosts));
    }
    let _ = hosts;
    (&TEST_ADAPTERS, Box::new(TestMoveHosts))
}

/// Content adapters for the runner crate's tests: none of them reaches a host.
pub struct TestAdapters;

/// The one [`TestAdapters`] every test runner and store shares.
pub static TEST_ADAPTERS: TestAdapters = TestAdapters;

#[async_trait::async_trait]
impl ContentAdapters for TestAdapters {
    fn opencode2_reader(
        &self,
        _session: &str,
        _server: &str,
        _pages: Arc<NumberFillPages>,
    ) -> Arc<dyn HarnessContent> {
        unavailable("the OpenCode content reader")
    }

    fn claude_code_journal(&self, _file: &Path, _rules: u32) -> Arc<dyn HarnessContent> {
        unavailable("the Claude Code journal reader")
    }

    fn read_endpoint_unpublished(&self, locator: &ContentLocator) -> bool {
        match locator {
            // A journal is a file: reading it waits for no server.
            ContentLocator::Pi { .. } | ContentLocator::ClaudeCode { .. } => false,
            _ => unavailable("the OpenCode read-endpoint check"),
        }
    }

    async fn scan_media(
        &self,
        _session: String,
        _server: String,
        _after: Option<i64>,
    ) -> Result<Page, String> {
        unavailable("the OpenCode media scan")
    }

    async fn promotion_evidence(
        &self,
        _content: Option<&ContentLocator>,
        _mid: &str,
        _trigger: &str,
    ) -> PromotionEvidence {
        unavailable("the Pi promotion evidence")
    }

    async fn promoted_steer_reply(
        &self,
        _content: Option<&ContentLocator>,
        _mid: &str,
    ) -> Option<SteerReply> {
        unavailable("the Pi promoted steer reply")
    }

    fn pi_journal_file(&self, _file: &Path, _session: &str) -> Box<dyn PiJournalFile> {
        unavailable("the Pi journal reader")
    }
}

/// Move host operations for the runner crate's tests: no OpenCode server, and every
/// operation that would reach a host panics.
pub struct TestMoveHosts;

#[async_trait::async_trait]
impl MoveHosts for TestMoveHosts {
    fn has_opencode2(&self) -> bool {
        false
    }

    async fn opencode_limits(
        &self,
        _model: &OpenModel,
        _directory: &str,
    ) -> Result<Option<(u64, u64)>, ModelsUnknown> {
        unavailable("OpenCode's model limits")
    }

    async fn import_opencode(
        &self,
        _file: File,
        _target: &OpenCodeMove<'_>,
        _before_send: BeforeImport<'_>,
    ) -> Result<(), Refusal> {
        unavailable("an OpenCode import")
    }

    async fn abort_opencode(&self, _target: &OpenCodeMove<'_>) -> Result<(), Refusal> {
        unavailable("an OpenCode abort")
    }

    fn hydrate_opencode(&self, _message: &str, _parts: &[String]) -> Result<String, crate::Error> {
        unavailable("OpenCode message hydration")
    }

    async fn opencode_session(&self, _native: &str) -> Result<Option<Value>, Refusal> {
        unavailable("an OpenCode session lookup")
    }

    async fn install_opencode(&self, _body: File, _bytes: u64) -> Result<Value, Refusal> {
        unavailable("an OpenCode install")
    }

    fn verify_opencode_messages(
        &self,
        _native: &str,
        _expected: &crate::neutral::mapping::MessageRanges,
    ) -> Result<(), Refusal> {
        unavailable("OpenCode install verification")
    }

    fn import_pi_path(&self, _data: &Path, _reference: &str) -> std::io::Result<PathBuf> {
        unavailable("a Pi import path")
    }

    fn import_pi_host_paths(
        &self,
        _data: &Path,
        _reference: &str,
    ) -> std::io::Result<PrivateHostPaths> {
        unavailable("Pi's private host paths")
    }

    fn import_pi_rows(&self, _path: &Path, _native: &str) -> std::io::Result<Vec<Value>> {
        unavailable("a Pi journal's rows")
    }

    fn pi_header(&self, _path: &Path) -> std::io::Result<Option<Value>> {
        unavailable("a Pi journal's header")
    }

    async fn copy_opencode_scenario(
        &self,
        _source: Option<&ContentLocator>,
        _native: &str,
    ) -> Result<ScenarioCopy, (&'static str, String)> {
        unavailable("an OpenCode scenario copy")
    }

    fn opencode_default_agent(&self) -> &'static str {
        unavailable("OpenCode's default agent")
    }

    fn claude_limits(&self, _model: &OpenModel) -> Option<(u64, u64)> {
        unavailable("Claude Code's model limits")
    }

    fn claude_session_file(&self, _folder: &Path, _project: &Path, _session: Uuid) -> PathBuf {
        unavailable("a Claude Code session file")
    }

    fn claude_journal_format(&self) -> ClaudeJournalFormat {
        unavailable("Claude Code's journal format")
    }

    fn claude_message_hash(&self, _message: &Value) -> String {
        unavailable("a Claude Code message hash")
    }

    fn claude_transcript_message(
        &self,
        _mid: &str,
        _role: &str,
        _message: &Value,
        _created: Option<u64>,
    ) -> Value {
        unavailable("a Claude Code transcript message")
    }

    fn claude_marker_text(&self, _id: &str, _checkpoint: u64) -> String {
        unavailable("a Claude Code marker")
    }

    fn claude_boundary_rows(&self, _marker: String) -> [String; 4] {
        unavailable("Claude Code's boundary rows")
    }

    fn claude_model_tool_name<'a>(&self, _name: &'a str) -> Option<&'a str> {
        unavailable("a Claude Code model tool name")
    }

    fn claude_has_model_reply(&self, _path: &Path) -> Result<bool, String> {
        unavailable("a Claude Code reply check")
    }
}

/// [`Store::open`] for the runner crate's tests, with [`TestAdapters`].
pub trait StoreAssembly: Sized {
    fn open(store: Arc<SqliteStore>) -> Result<Self, crate::Error>;
}

impl StoreAssembly for Store {
    #[track_caller]
    fn open(store: Arc<SqliteStore>) -> Result<Self, crate::Error> {
        Self::open_with_adapters(store, parts(&BTreeMap::new()).0)
    }
}

/// The module's runner constructors for the runner crate's tests, building through
/// [`Runner::build`] with [`TestAdapters`] and [`TestMoveHosts`].
pub trait RunnerAssembly: Sized {
    fn with_hosts(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        ledger: SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn Provider>>,
    ) -> Result<Arc<Self>, crate::Error>;

    fn with_hosts_and_clock(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        ledger: SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn Provider>>,
        clock: Clock,
    ) -> Result<Arc<Self>, crate::Error>;

    fn with_upgrade(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        ledger: SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn Provider>>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Result<Arc<Self>, crate::Error>;
}

impl RunnerAssembly for Runner {
    fn with_hosts(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        ledger: SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn Provider>>,
    ) -> Result<Arc<Self>, crate::Error> {
        Self::with_hosts_and_clock(
            store,
            high_water,
            ledger,
            hosts,
            plans,
            Arc::new(|| crate::now().0),
        )
    }

    fn with_hosts_and_clock(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        ledger: SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn Provider>>,
        clock: Clock,
    ) -> Result<Arc<Self>, crate::Error> {
        build_test_runner(store, high_water, ledger, hosts, plans, clock, None)
    }

    fn with_upgrade(
        store: Arc<SqliteStore>,
        high_water: Arc<HighWater>,
        ledger: SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn Provider>>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Result<Arc<Self>, crate::Error> {
        let (adapters, move_hosts) = parts(&hosts);
        Self::build(
            store,
            high_water,
            ledger,
            hosts,
            plans,
            Arc::new(|| crate::now().0),
            upgrade,
            adapters,
            move_hosts,
            crate::runner::RunnerMode::Managed,
        )
    }
}

pub(crate) fn build_test_runner(
    store: Arc<SqliteStore>,
    high_water: Arc<HighWater>,
    ledger: SharedLedger,
    hosts: BTreeMap<String, Arc<dyn Host>>,
    plans: Option<Arc<dyn Provider>>,
    clock: Clock,
    move_hosts: Option<Box<dyn MoveHosts>>,
) -> Result<Arc<Runner>, crate::Error> {
    let (adapters, standard_moves) = parts(&hosts);
    let runner = Runner::build(
        store,
        high_water,
        ledger,
        hosts,
        plans,
        clock,
        Default::default(),
        adapters,
        move_hosts.unwrap_or(standard_moves),
        crate::runner::RunnerMode::Managed,
    )?;
    // Many of the tests' chats have a made-up folder.
    runner.look_for_folders(|_| false);
    Ok(runner)
}
