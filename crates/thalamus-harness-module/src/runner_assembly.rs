mod move_hosts;

use crate::{
    management::SharedLedger,
    pi_head::{PiHeadHost, HARNESS},
    runner::{
        host::Host,
        promote::{PromotionEvidence, SteerReply},
        store::{
            harness_content::{
                ContentAdapters, ContentLocator, HarnessContent, NumberFillPages, PiFound,
                PiJournalFile, PiReadError, PiServe, Row,
            },
            media_backfill::Page,
            Store,
        },
    },
};
use std::{
    collections::{BTreeMap, HashMap},
    sync::Arc,
};

struct Adapters;
static ADAPTERS: Adapters = Adapters;

/// The module's content adapters: how the runner opens each host's stored content.
pub(crate) fn adapters() -> &'static dyn ContentAdapters {
    &ADAPTERS
}

/// A Pi journal reader, as [`ContentAdapters::pi_journal_file`] hands it to the runner.
struct PiJournalReader(thalamus_harness_pi::content::Journal);

impl PiJournalFile for PiJournalReader {
    fn entries(&mut self, ids: &[&str]) -> Result<HashMap<String, PiFound>, String> {
        Ok(self
            .0
            .entries(ids)
            .map_err(|error| error.to_string())?
            .into_iter()
            .map(|(id, found)| {
                (
                    id,
                    PiFound {
                        entry: found.entry,
                        last_edit: found.last_edit,
                    },
                )
            })
            .collect())
    }

    fn served_after(
        &mut self,
        after: Option<&str>,
        serve: &PiServe,
    ) -> Result<Option<Vec<Row>>, PiReadError> {
        self.0
            .served_after(after, serve)
            .map_err(|error| match error {
                thalamus_harness_pi::content::Error::Served(reason) => PiReadError::Served(reason),
                error => PiReadError::Unreadable(error.to_string()),
            })
    }

    fn served_heap(&self) -> usize {
        self.0.served_heap()
    }

    fn forget_served(&mut self) {
        self.0.forget_served()
    }
}

/// Give the stand-in runners the runner crate's test fixtures build in this test process
/// the module's real adapters and move hosts, as they had before the runner had its own
/// crate. A module test that drives a stand-in runner whose sessions are read from a
/// host's native store calls this first.
#[cfg(test)]
pub(crate) fn use_for_stand_in() {
    thalamus_harness_runner::test_assembly::use_module_assembly(
        thalamus_harness_runner::test_assembly::ModuleAssembly {
            adapters: &ADAPTERS,
            move_hosts: |hosts| Box::new(move_hosts::Adapters::from_hosts(hosts)),
        },
    );
}

#[cfg(test)]
pub(crate) fn test_move_hosts() -> &'static dyn crate::runner::move_hosts::MoveHosts {
    static MOVE_HOSTS: move_hosts::Adapters = move_hosts::Adapters::without_opencode2();
    &MOVE_HOSTS
}

#[async_trait::async_trait]
impl ContentAdapters for Adapters {
    fn opencode2_reader(
        &self,
        session: &str,
        server: &str,
        pages: Arc<NumberFillPages>,
    ) -> Arc<dyn HarnessContent> {
        crate::opencode2::content::reader(session, server, pages)
    }

    fn claude_code_journal(&self, file: &std::path::Path, rules: u32) -> Arc<dyn HarnessContent> {
        crate::claude_code::content::claude_code_journal(file, rules)
    }

    fn gemini_step_journal(
        &self,
        file: &std::path::Path,
        executable: &std::path::Path,
        version: &str,
        sha256: &str,
        names: crate::neutral::antigravity::StepNames,
    ) -> Result<Arc<dyn HarnessContent>, String> {
        crate::antigravity::history::reader(file, executable, version, sha256, names)
    }

    fn read_endpoint_unpublished(&self, locator: &ContentLocator) -> bool {
        crate::opencode2::content::read_endpoint_unpublished(locator)
    }

    async fn scan_media(
        &self,
        session: String,
        server: String,
        after: Option<i64>,
    ) -> Result<Page, String> {
        crate::opencode2::stored_media::scan_page(session, server, after).await
    }

    async fn promotion_evidence(
        &self,
        content: Option<&ContentLocator>,
        mid: &str,
        trigger: &str,
    ) -> PromotionEvidence {
        crate::pi_head::promotion_evidence(content, mid, trigger).await
    }

    async fn promoted_steer_reply(
        &self,
        content: Option<&ContentLocator>,
        mid: &str,
    ) -> Option<SteerReply> {
        crate::pi_head::promoted_steer_reply(content, mid).await
    }

    fn pi_journal_file(&self, file: &std::path::Path, session: &str) -> Box<dyn PiJournalFile> {
        Box::new(PiJournalReader(thalamus_harness_pi::content::Journal::new(
            file, session,
        )))
    }
}

/// Open a runner store with the module's content adapters. The runner crate's `Store` is
/// assembled here, where the module's hosts are known.
pub trait StoreAssembly: Sized {
    fn open(store: Arc<cortexkit_store::SqliteStore>) -> Result<Self, crate::Error>;
}

impl StoreAssembly for Store {
    #[track_caller]
    fn open(store: Arc<cortexkit_store::SqliteStore>) -> Result<Self, crate::Error> {
        Self::open_with_adapters(store, &ADAPTERS)
    }
}

/// The harnesses that `settings` switch off, by the name their chats are stored under. One that
/// `config.json` switches off isn't among them: the person's settings can't bring it back.
pub(crate) fn switched_off(
    settings: &crate::settings::Settings,
) -> crate::runner::program_refusal::SwitchedOff {
    use crate::harness_versions::Harness;
    settings
        .switched_off()
        .map(|harness| {
            let id = match harness {
                Harness::ClaudeCode => crate::claude_code::HARNESS,
                Harness::Antigravity => crate::antigravity::HARNESS,
                Harness::OpenCode => crate::opencode2::HARNESS,
                Harness::Pi => crate::pi_head::HARNESS,
            };
            (id.to_owned(), harness.name().to_owned())
        })
        .collect()
}

/// Build a runner on the module's hosts: the module's content adapters and the move
/// adapters for the registered hosts. The runner crate's
/// `Runner` is assembled here, where the module's hosts are known.
pub trait RunnerAssembly: Sized {
    /// `plans` is the tool-provider route factory plan items are fetched through; without
    /// one, a plan is refused `fetch_unavailable`.
    ///
    /// The runner registers itself as `ledger`'s receipt listener, replacing any listener
    /// before it, so the outcome of each of its deliveries wakes its watcher at once. An
    /// outcome recorded while no runner listened (before a restart, say) is picked up
    /// after the next start: recovery scans every stored session and the watcher's first
    /// sweep visits every session.
    ///
    /// Register hosts by harness name. The registry stays fixed for this runner's lifetime.
    fn with_hosts(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
    ) -> Result<Arc<Self>, crate::Error>;

    fn with_hosts_and_clock(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
        clock: crate::runner::Clock,
    ) -> Result<Arc<Self>, crate::Error>;

    /// A runner hosting Pi heads alone, on a new Pi host.
    #[cfg(test)]
    fn pi_heads(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: SharedLedger,
    ) -> Result<Arc<Self>, crate::Error>;

    /// A runner hosting Pi heads alone, on `host`.
    fn pi_heads_with(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: SharedLedger,
        host: Arc<PiHeadHost>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
    ) -> Result<Arc<Self>, crate::Error>;
}

/// [`RunnerAssembly::with_hosts`] with the daemon-upgrade state `upgrade`, which only the
/// module's own start gives; crate-private like the upgrade state itself.
pub(crate) trait UpgradeAssembly: Sized {
    fn with_upgrade(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
        mode: crate::runner::RunnerMode,
    ) -> Result<Arc<Self>, crate::Error>;
}

impl UpgradeAssembly for crate::runner::Runner {
    fn with_upgrade(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
        mode: crate::runner::RunnerMode,
    ) -> Result<Arc<Self>, crate::Error> {
        let move_hosts = Box::new(move_hosts::Adapters::from_hosts(&hosts));
        Self::build(
            store,
            high_water,
            ledger,
            hosts,
            plans,
            default_clock(),
            upgrade,
            &ADAPTERS,
            move_hosts,
            mode,
        )
    }
}

fn default_clock() -> crate::runner::Clock {
    Arc::new(|| crate::now().0)
}

impl RunnerAssembly for crate::runner::Runner {
    fn with_hosts(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
    ) -> Result<Arc<Self>, crate::Error> {
        Self::with_hosts_and_clock(store, high_water, ledger, hosts, plans, default_clock())
    }

    fn with_hosts_and_clock(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
        clock: crate::runner::Clock,
    ) -> Result<Arc<Self>, crate::Error> {
        let move_hosts = Box::new(move_hosts::Adapters::from_hosts(&hosts));
        let runner = Self::build(
            store,
            high_water,
            ledger,
            hosts,
            plans,
            clock,
            Default::default(),
            &ADAPTERS,
            move_hosts,
            crate::runner::RunnerMode::Managed,
        )?;
        // The module itself starts with `with_upgrade`. Many chats of the tests, which assemble
        // their runner here, have a made-up folder.
        #[cfg(any(test, feature = "test-support"))]
        runner.look_for_folders(|_| false);
        Ok(runner)
    }

    #[cfg(test)]
    fn pi_heads(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: SharedLedger,
    ) -> Result<Arc<Self>, crate::Error> {
        let host = Arc::new(PiHeadHost::new(ledger.clone())?);
        Self::pi_heads_with(store, high_water, ledger, host, None)
    }

    fn pi_heads_with(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: SharedLedger,
        host: Arc<PiHeadHost>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
    ) -> Result<Arc<Self>, crate::Error> {
        Self::with_hosts(
            store,
            high_water,
            ledger,
            BTreeMap::from([(HARNESS.into(), host as Arc<dyn Host>)]),
            plans,
        )
    }
}
