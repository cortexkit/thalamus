//! A second runner for chats whose native processes and sign-ins belong to the person.
mod admission;
mod apps;
mod commands;
mod exchange;
mod host;
mod installed;
mod intake;
mod live;
pub(crate) mod notices;
mod plan;
mod profiles;
pub(crate) mod scopes;
mod step;
mod tools;
mod views;
pub(crate) mod window;
pub(crate) use apps::{tasks, AppRequestError, AppRoute, Apps, BeforeSend, Notice};
pub(crate) use installed::refresh as refresh_installed_plugins;
mod store;
#[cfg(test)]
pub(crate) use store::open as open_store_for_test;
pub(crate) use store::NUMBER as STORE_NUMBER;

pub(crate) use host::{AWAY, AWAY_MESSAGE};

use crate::{
    health::Health,
    management::SharedLedger,
    runner::{daemon_upgrade::Upgrade, Refusal, Runner},
    runner_assembly::UpgradeAssembly,
    settings::personal::Choices,
    Error,
};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tokio::{
    sync::{oneshot, watch, Notify},
    task::{JoinHandle, JoinSet},
    time::Instant,
};

pub(crate) const SCOPE_CAPABILITY: &str = "scope-personal/v1";
pub(crate) const CONFINED_CAPABILITY: &str = "peer-confined/v1";

const STOPPING: &str = "The personal chat runner is stopping.";

#[derive(Clone, Default)]
enum State {
    Opening,
    /// Nobody has asked for personal chats on this computer yet, so there is no store.
    Unused,
    #[default]
    Off,
    Refused(String),
    Ready(Arc<Apps>),
}

#[derive(Clone, Default)]
pub(crate) struct Access(
    watch::Sender<State>,
    Option<Arc<PathBuf>>,
    /// The first question that needs the store.
    Arc<Notify>,
);

impl Access {
    pub(crate) fn opening(root: PathBuf) -> Self {
        Self(
            watch::channel(State::Opening).0,
            Some(Arc::new(root)),
            Arc::default(),
        )
    }

    pub(crate) async fn describe_apps(
        &self,
        params: serde_json::Value,
    ) -> Result<serde_json::Value, Refusal> {
        let root = self.1.as_deref().ok_or_else(scopes::unavailable)?;
        installed::apps(root, params).await
    }

    pub(crate) fn disable(&self) {
        self.0.send_replace(State::Off);
    }

    /// The personal chats, opened now if nobody has asked for them before.
    pub(crate) async fn wanted(&self) -> Result<Arc<Apps>, Refusal> {
        let mut state = self.0.subscribe();
        let unused = state
            .wait_for(|state| !matches!(state, State::Opening))
            .await
            .is_ok_and(|state| matches!(*state, State::Unused));
        if unused {
            self.2.notify_one();
        }
        self.opened().await
    }

    /// The personal chats once they are open. Waits while nobody asks for them.
    pub(crate) async fn opened(&self) -> Result<Arc<Apps>, Refusal> {
        let mut state = self.0.subscribe();
        let _ = state
            .wait_for(|state| !matches!(state, State::Unused | State::Opening))
            .await;
        drop(state);
        self.apps().await
    }

    /// The personal chats, refused as switched off while nobody has asked for them.
    pub(crate) async fn apps(&self) -> Result<Arc<Apps>, Refusal> {
        let mut state = self.0.subscribe();
        let state = state
            .wait_for(|state| !matches!(state, State::Opening))
            .await;
        match state.as_deref() {
            Ok(State::Ready(apps)) => Ok(apps.clone()),
            Ok(State::Off | State::Unused) => Err(Refusal::new(
                "personal_chats_off",
                "Personal chats are switched off.",
                None,
            )),
            Ok(State::Refused(message)) => {
                Err(Refusal::new("personal_store_unavailable", message, None))
            }
            _ => Err(Refusal::transient("the personal runner is stopping")),
        }
    }

    /// Open the personal chats and serve them. With `when_asked`, a computer where nobody has
    /// used them stays without a store until [`Self::wanted`].
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        &self,
        root: PathBuf,
        connection: PathBuf,
        upgrade: &Upgrade,
        health: Arc<Health>,
        drain: Arc<crate::drain::Drain>,
        choices: Choices,
        when_asked: bool,
    ) -> Task {
        let upgrade = Arc::new(upgrade.for_another_runner());
        let access = self.clone();
        let (stop, mut ending) = oneshot::channel();
        let task = tokio::spawn(async move {
            if when_asked && !store::exists(&root) {
                access.0.send_replace(State::Unused);
                tokio::select! {
                    () = access.2.notified() => {}
                    _ = &mut ending => {
                        access.0.send_replace(State::Refused(STOPPING.into()));
                        return;
                    }
                }
                tracing::info!(target: "personal", "a person's own app is used for the first time: opening its chats");
                access.0.send_replace(State::Opening);
            }
            let opened = tokio::task::spawn_blocking(move || {
                Opened::open(&root, connection, upgrade, choices)
            })
            .await
            .map_err(Error::from)
            .and_then(|result| result);
            let opened = match opened {
                Ok(opened) => opened,
                Err(error) => {
                    let message = format!(
                        "The personal chat store personal/personal.db couldn't be opened: {error}"
                    );
                    health.personal_store(message.clone());
                    access.0.send_replace(State::Refused(message));
                    return;
                }
            };
            opened.serve(access, ending, health, &drain).await;
        });
        Task { stop, task }
    }
}

pub(crate) struct Task {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Task {
    pub(crate) fn stop(self, deadline: Instant) -> impl std::future::Future<Output = ()> {
        let _ = self.stop.send(());
        let mut task = self.task;
        async move {
            match tokio::time::timeout_at(deadline, &mut task).await {
                Ok(Ok(())) => {}
                Ok(Err(error)) => {
                    tracing::warn!(target: "personal", %error, "the personal runner did not stop cleanly")
                }
                Err(_) => {
                    task.abort();
                    tracing::warn!(target: "personal", "the personal chat store did not stop within the shutdown budget");
                }
            }
        }
    }
}

struct Opened {
    runner: Arc<Runner>,
    apps: Arc<Apps>,
    ledger: SharedLedger,
    high_water: Arc<thalamus_high_water::HighWater>,
}

impl Opened {
    fn open(
        root: &Path,
        connection: PathBuf,
        upgrade: Arc<Upgrade>,
        choices: Choices,
    ) -> Result<Self, Error> {
        let (store, ledger, high_water) = store::open(root)?;
        crate::native_tools::share_late_results(&ledger, root);
        let catalogs =
            crate::native_tools::SubcProvider::personal(connection.clone(), upgrade.clone());
        let person = host::Person::new();
        let assembled = (|| {
            let runner = Runner::with_upgrade(
                store.clone(),
                high_water.clone(),
                ledger.clone(),
                host::hosts(&person),
                Some(catalogs.clone()),
                upgrade,
                crate::runner::RunnerMode::Personal,
            )?;
            crate::wire::open_compaction(
                &runner,
                &store,
                high_water.clone(),
                connection.clone(),
                None,
            )?;
            crate::wire::sweep_in_flight(&ledger, &Default::default())?;
            Ok(runner)
        })();
        match assembled {
            Ok(runner) => Ok(Self {
                apps: Arc::new(Apps::new(
                    runner.clone(),
                    store,
                    root.to_owned(),
                    connection,
                    catalogs,
                    person,
                    choices,
                )),
                runner,
                ledger,
                high_water,
            }),
            Err(error) => {
                if let Err(close) = high_water.close() {
                    tracing::warn!(target: "personal", %close, "the personal chat store's clean stop wasn't recorded");
                }
                Err(error)
            }
        }
    }

    /// Own: compaction, delivery ledger, steady clock, watcher, session and tool-call recovery,
    /// run sealing and store close. Shared: the module's health and drain, with a separate slot for each
    /// runner, and the daemon connection's upgrade signal. Health views each ledger's
    /// late results separately; the module's one durable late-result reader stays managed.
    /// Absent: saved-output files, model-list trust, routing, spending, payer, billing,
    /// Engram streams, moves/import work, closed-history sealing, and managed session or
    /// fact event publishers. No part of managed startup is reused here by default.
    async fn serve(
        self,
        access: Access,
        ending: oneshot::Receiver<()>,
        health: Arc<Health>,
        drain: &crate::drain::Drain,
    ) {
        crate::high_water::start_top_up(&self.high_water);
        self.runner.wait_for_steady_clock();
        health.personal_runner(&self.runner, &self.ledger);
        drain.set_personal_runner(&self.runner);
        // The app need not be connected for recovery to take up an open provider call.
        // One lane per host picks up only that host's records in this runner's store.
        self.apps.tools.start(&self.runner, &self.ledger);
        let mut jobs = JoinSet::new();
        jobs.spawn(self.runner.background_recovery());
        let runner = self.runner.clone();
        jobs.spawn(async move { runner.prune_tool_call_tombstones_after_start().await });
        jobs.spawn(self.apps.clone().sweep());
        jobs.spawn(self.apps.clone().reconcile(health.clone()));
        let watcher = self.runner.spawn_watcher();
        match self.apps.start_tasks() {
            Ok(()) => {
                jobs.spawn(self.apps.clone().serve_tasks());
                jobs.spawn(notices::serve(self.apps.clone()));
                access.0.send_replace(State::Ready(self.apps));
            }
            Err(error) => {
                health.personal_store(error.message.clone());
                access.0.send_replace(State::Refused(error.message));
            }
        }
        let _ = ending.await;
        self.runner.stop_waiting_for_providers();
        self.runner.close_steer_replays();
        access.0.send_replace(State::Refused(STOPPING.into()));
        watcher.abort();
        drop(jobs);
        // Seal run endings, not history. There are no managed hosts to stop or hand over.
        if let Err(error) = self.runner.shutdown().await {
            tracing::warn!(target: "personal", %error, "the personal runner did not close every run");
        }
        let _ = tokio::task::spawn_blocking(move || {
            if let Err(error) = crate::wire::sweep_in_flight(&self.ledger, &Default::default()) {
                tracing::warn!(target: "personal", %error, "the personal delivery ledger did not close in-flight deliveries");
            }
            if let Err(error) = self.high_water.close() {
                tracing::warn!(target: "personal", %error, "the personal chat store's clean stop wasn't recorded");
            }
        }).await;
    }
}

/// The answer of a read that ran away from the async tasks. A stop of the module cancels one
/// that hasn't begun, which is `cancelled` and no fault.
fn finished<T, E>(
    joined: Result<Result<T, E>, tokio::task::JoinError>,
    cancelled: impl FnOnce(String) -> E,
) -> Result<T, E> {
    joined.unwrap_or_else(|error| match error.try_into_panic() {
        Ok(panic) => std::panic::resume_unwind(panic),
        Err(error) => Err(cancelled(error.to_string())),
    })
}
