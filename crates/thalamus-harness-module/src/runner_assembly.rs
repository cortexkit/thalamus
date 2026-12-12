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

impl Store {
    #[track_caller]
    pub fn open(store: Arc<cortexkit_store::SqliteStore>) -> Result<Self, crate::Error> {
        Self::open_with_adapters(store, &ADAPTERS)
    }
}

#[cfg(test)]
impl Default for crate::runner::store::harness_content::ContentSources {
    fn default() -> Self {
        Self::new(&ADAPTERS)
    }
}

impl crate::runner::Runner {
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
    pub fn with_hosts(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
    ) -> Result<Arc<Self>, crate::Error> {
        Self::with_hosts_and_clock(
            store,
            high_water,
            ledger,
            hosts,
            plans,
            Self::default_clock(),
        )
    }

    fn default_clock() -> crate::runner::Clock {
        Arc::new(|| crate::now().0)
    }

    pub fn with_hosts_and_clock(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
        clock: crate::runner::Clock,
    ) -> Result<Arc<Self>, crate::Error> {
        let move_hosts = Box::new(move_hosts::Adapters::from_hosts(&hosts));
        Self::build(
            store,
            high_water,
            ledger,
            hosts,
            plans,
            clock,
            Default::default(),
            &ADAPTERS,
            move_hosts,
        )
    }

    pub(crate) fn with_upgrade(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: crate::management::SharedLedger,
        hosts: BTreeMap<String, Arc<dyn Host>>,
        plans: Option<Arc<dyn crate::native_tools::Provider>>,
        upgrade: Arc<crate::runner::daemon_upgrade::Upgrade>,
    ) -> Result<Arc<Self>, crate::Error> {
        let move_hosts = Box::new(move_hosts::Adapters::from_hosts(&hosts));
        Self::build(
            store,
            high_water,
            ledger,
            hosts,
            plans,
            Self::default_clock(),
            upgrade,
            &ADAPTERS,
            move_hosts,
        )
    }

    /// A runner hosting Pi heads alone, on a new Pi host.
    #[cfg(test)]
    pub fn pi_heads(
        store: Arc<cortexkit_store::SqliteStore>,
        high_water: Arc<thalamus_high_water::HighWater>,
        ledger: SharedLedger,
    ) -> Result<Arc<Self>, crate::Error> {
        let host = Arc::new(PiHeadHost::new(ledger.clone())?);
        Self::pi_heads_with(store, high_water, ledger, host, None)
    }

    /// A runner hosting Pi heads alone, on `host`.
    pub fn pi_heads_with(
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
