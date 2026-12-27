use super::{BudgetAnswer, Provider, Relay, VERDICT_WAIT};
use cortexkit_store::{Migration, SqliteStore};
use rusqlite::OptionalExtension;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, watch};
use tokio::time::{timeout, Instant};

#[cfg(test)]
mod tests;

pub(super) use cortexkit_role_budget::LIMITS_KNOWN_CAPABILITY as KNOWN;
pub(super) const FIELD: &str = "limits";
const NONE: &str = "none";
const SET: &str = "set";

pub(crate) const MIGRATIONS: &[Migration] = &[Migration {
    version: 1,
    statements: "CREATE TABLE harness_runner_limits_word (
        kind TEXT PRIMARY KEY, word TEXT NOT NULL, owner_installed INTEGER
    );",
}];

/// What the daemon knows about an owner that reports whether model-spending limits exist.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BudgetCatalog {
    Running,
    Away,
    NotOffered,
    Unknown,
}

impl BudgetCatalog {
    fn installed(self) -> Option<bool> {
        match self {
            Self::Running | Self::Away => Some(true),
            Self::NotOffered => Some(false),
            Self::Unknown => None,
        }
    }
}

#[derive(Default)]
struct Word {
    none: bool,
    asked: u64,
    asked_at_set: u64,
    owner_installed: Option<bool>,
    dirty: bool,
}

pub(super) struct LimitsWord {
    store: Arc<SqliteStore>,
    word: Mutex<Word>,
    catalog: tokio::sync::Mutex<Option<(Instant, BudgetCatalog)>>,
    ready: watch::Sender<u64>,
    watcher: Mutex<Option<tokio::task::JoinHandle<()>>>,
    outage: crate::remote_outage::Outage,
}

impl LimitsWord {
    pub(super) fn load(store: Arc<SqliteStore>) -> Result<Self, crate::Error> {
        let word = store.with_read(|conn| {
            conn.query_row(
                "SELECT word, owner_installed FROM harness_runner_limits_word WHERE kind='model'",
                [],
                |row| {
                    Ok(Word {
                        none: row.get::<_, String>(0)? == NONE,
                        owner_installed: row.get(1)?,
                        ..Word::default()
                    })
                },
            )
            .optional()
        })?;
        Ok(Self {
            store,
            word: Mutex::new(word.unwrap_or_default()),
            catalog: Default::default(),
            ready: watch::channel(0).0,
            watcher: Default::default(),
            outage: Default::default(),
        })
    }

    pub(super) fn ask(&self) -> u64 {
        let mut word = self.word.lock().unwrap_or_else(|p| p.into_inner());
        word.asked += 1;
        word.asked
    }

    pub(super) fn heard(&self, number: u64, reply: Option<&str>) {
        self.outage.observe("budget verdict", true);
        let mut word = self.word.lock().unwrap_or_else(|p| p.into_inner());
        let none = reply == Some(NONE);
        if none && number <= word.asked_at_set {
            return;
        }
        if !none {
            // Even a question asked after this one might already be in flight.
            word.asked_at_set = word.asked;
        }
        if word.none != none || word.dirty {
            word.none = none;
            self.save(&mut word);
        }
    }

    fn save(&self, word: &mut Word) {
        let saved = self.store.with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO harness_runner_limits_word(kind, word, owner_installed)
                 VALUES ('model', ?1, ?2) ON CONFLICT(kind) DO UPDATE SET
                 word=excluded.word, owner_installed=excluded.owner_installed",
                rusqlite::params![if word.none { NONE } else { SET }, word.owner_installed],
            )
        });
        word.dirty = saved.is_err();
        if let Err(error) = saved {
            tracing::warn!(target: "budget", %error, "could not keep the last word about spending limits");
        }
    }

    pub(super) async fn catalog(&self, provider: &dyn Provider, changed: bool) -> BudgetCatalog {
        let mut cached = self.catalog.lock().await;
        let now = Instant::now();
        if let Some((at, answer)) = *cached {
            if !changed && now.duration_since(at) < Duration::from_secs(1) {
                return answer;
            }
        }
        let answer = timeout(VERDICT_WAIT, provider.budget_catalog())
            .await
            .unwrap_or(BudgetCatalog::Unknown);
        if let Some(installed) = answer.installed() {
            let mut word = self.word.lock().unwrap_or_else(|p| p.into_inner());
            if word.owner_installed != Some(installed) || word.dirty {
                word.owner_installed = Some(installed);
                self.save(&mut word);
            }
        }
        *cached = Some((now, answer));
        answer
    }

    fn unavailable(&self) -> BudgetAnswer {
        let word = self.word.lock().unwrap_or_else(|p| p.into_inner());
        match word.owner_installed {
            Some(false) => BudgetAnswer::GoOn,
            Some(true) if word.none => BudgetAnswer::GoOn,
            _ => BudgetAnswer::Wait,
        }
    }

    fn watch(self: &Arc<Self>, provider: Arc<dyn Provider>) -> watch::Receiver<u64> {
        let mut watcher = self.watcher.lock().unwrap_or_else(|p| p.into_inner());
        let ready = self.ready.subscribe();
        if watcher.as_ref().is_none_or(|task| task.is_finished()) {
            let word = self.clone();
            *watcher = Some(tokio::spawn(async move {
                loop {
                    tokio::select! {
                        _ = word.ready.closed() => {},
                        _ = word.watch_until_idle(provider.as_ref()) => {},
                    }
                    let mut watcher = word.watcher.lock().unwrap_or_else(|p| p.into_inner());
                    // A chat may have subscribed while the feed was closing.
                    if word.ready.receiver_count() == 0 {
                        *watcher = None;
                        break;
                    }
                }
            }));
        }
        ready
    }

    async fn watch_until_idle(&self, provider: &dyn Provider) {
        let mut reconnected = false;
        loop {
            let (updates, mut changes) = mpsc::channel(1);
            let feed = provider.watch_budget_catalog(&updates);
            let refresh = async {
                let mut initial = true;
                while changes.recv().await.is_some() {
                    let previous = self.catalog.lock().await.map(|(_, answer)| answer);
                    let current = self.catalog(provider, true).await;
                    // A fresh watch also sends the current generation. If the
                    // owner was already running, that alone is not a recovery.
                    if matches!(current, BudgetCatalog::Running | BudgetCatalog::NotOffered)
                        && (!initial || reconnected || previous != Some(current))
                    {
                        self.ready.send_modify(|n| *n = n.wrapping_add(1));
                    }
                    initial = false;
                }
            };
            tokio::select! { _ = feed => {}, _ = refresh => {} }
            // A reconnect closes the old feed. Opening another one gives us its
            // initial generation; old daemons that refuse it are not polled tightly.
            tokio::time::sleep(Duration::from_secs(1)).await;
            reconnected = true;
        }
    }
}

impl Relay {
    pub(crate) fn set_spend_check_waits(&self, enabled: bool) {
        self.provider.set_spend_check_waits(enabled);
        self.spend_check_waits
            .store(enabled, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn set_spending_unsettled(&self, enabled: bool) {
        use std::sync::atomic::Ordering;

        self.provider.set_spending_unsettled(enabled);
        self.spending_unsettled.store(enabled, Ordering::Relaxed);
    }

    pub(super) fn takes_spending_unsettled(&self) -> bool {
        use std::sync::atomic::Ordering;

        self.spend_check_waits.load(Ordering::Relaxed)
            && self.spending_unsettled.load(Ordering::Relaxed)
    }

    pub(super) async fn away(&self) -> BudgetAnswer {
        self.limits_word
            .catalog(self.provider.as_ref(), false)
            .await;
        let answer = self.limits_word.unavailable();
        if matches!(answer, BudgetAnswer::GoOn) {
            self.limits_word.outage.observe("budget verdict", false);
        }
        answer
    }

    pub(crate) fn watch_budget_ready(&self) -> watch::Receiver<u64> {
        self.limits_word.watch(self.provider.clone())
    }
}
