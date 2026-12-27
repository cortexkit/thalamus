//! A running server that is worth a fresh start (its proxy settings changed, or new models
//! can't reach it), through the real watcher, on a stand-in server that a real holder keeps.

use super::*;
use crate::{
    opencode2::unresolved::tests::standin_spec,
    proxy_change::{tests::Computer, REASON},
};
use std::time::Duration;
use thalamus_harness::process_identity::{proven_gone, ProcessIdentity};

/// The two servers, with one chat on each and one more on the server under test.
struct Changing {
    rig: Rig,
    computer: Computer,
    role: ServerRole,
    chats: Vec<(Binding, String)>,
    process: ProcessIdentity,
    /// Why the server's runs ended, which happens before the next server is handed out.
    ended: Arc<Mutex<Vec<String>>>,
    _servers: [Server; 2],
    _watcher: super::super::super::RunningServer,
}

async fn until(what: &str, mut done: impl FnMut() -> bool) {
    let waiting = async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    let waited = tokio::time::timeout(Duration::from_secs(30), waiting).await;
    waited.unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

impl Changing {
    /// A server of `role` that was started at the office, by this version or by one that kept
    /// no digest, with its chats' turns running.
    async fn new(role: ServerRole, keeps_a_digest: bool) -> Self {
        let mut rig = Rig::new(true);
        rig.runner = runner(&rig);
        let servers = [
            serve(&rig.host, MODEL).await,
            serve(rig.workers(), MODEL).await,
        ];
        let kind = match role {
            ServerRole::Heads => ScopeKind::Head,
            ServerRole::Workers => ScopeKind::Worker,
        };
        let mut chats = Vec::new();
        for id in ["chat-one", "chat-two"] {
            let chat = binding(&rig, id, kind);
            let sent = send(&rig, &chat, id, true).await.unwrap();
            chats.push((chat, sent["run_id"].as_str().unwrap().to_owned()));
        }

        let host = match role {
            ServerRole::Heads => rig.host.clone(),
            ServerRole::Workers => rig.workers().clone(),
        };
        let computer = Computer::at_the_office();
        computer.install_impatient(&host.module.proxy);
        let markers = rig.root.join("markers");
        std::fs::create_dir(&markers).unwrap();
        let variables = computer.variables();
        let mut launched = host
            .secrets()
            .unwrap()
            .launch_with_relay(
                &rig.root,
                &crate::holder_launch::image().unwrap(),
                &standin_spec(role.holder_id(), &markers),
                None,
                None,
                keeps_a_digest.then_some(&variables),
            )
            .await
            .unwrap();
        std::thread::spawn(move || {
            let _ = launched.child.wait();
        });
        let mut found = None;
        until("the holder has recorded its server", || {
            found = host.holder_record().ok().flatten();
            found.as_ref().is_some_and(|record| record.host.is_some())
        })
        .await;
        let found = found.unwrap();
        let attached = held::Held::attach(
            &host.secrets().unwrap(),
            &found,
            1,
            Duration::from_secs(10),
            host.events.0.clone(),
            None,
            &crate::holder_launch::compat::Compat::this_build(),
        )
        .await
        .unwrap();
        host.attached(&mut *host.server.lock().await, attached);

        let ended = Arc::new(Mutex::new(Vec::new()));
        let seen = ended.clone();
        let end_runs = Box::new(move |reason| {
            seen.lock().unwrap().push(reason);
            Box::pin(async { Ok(()) }) as _
        });
        assert!(host.seams.end_runs.set(end_runs).is_ok());
        host.set_watch(Watch {
            every: Duration::from_millis(20),
            ..Watch::default()
        });
        let watcher = super::super::super::start(&rig.runner, &host).await;
        let changing = Self {
            rig,
            computer,
            role,
            chats,
            process: found.host.unwrap().identity,
            ended,
            _servers: servers,
            _watcher: watcher,
        };
        for chat in 0..2 {
            changing.set_run(chat, "active", None);
        }
        changing
    }

    fn host(&self) -> &Opencode2Host {
        match self.role {
            ServerRole::Heads => &self.rig.host,
            ServerRole::Workers => self.rig.workers(),
        }
    }

    fn set_run(&self, chat: usize, state: &str, error: Option<Value>) {
        let (chat, run_id) = &self.chats[chat];
        let store = self.rig.runner.store_for_test();
        store
            .write(&chat.session_ref().unwrap(), |tx| {
                let mut run: RunRecord = tx.run(run_id)?.unwrap();
                run.state = state.into();
                run.error = error;
                tx.put_run_state(run_id, &run)
            })
            .unwrap();
    }

    /// Whether the change counts, and whether a run found no connection since.
    fn counted(&self) -> Option<bool> {
        self.host().module.proxy.counted(self.role.holder_id())
    }

    /// Wait until the settings were read some more times, each on a pass of the watcher.
    async fn some_passes(&self) {
        let enough = self.computer.readings() + 4;
        until("the settings are read", || {
            self.computer.readings() >= enough
        })
        .await;
    }

    fn drains(&self) -> bool {
        let runner = &self.rig.runner;
        runner.host_drain_deadline(self.role.holder_id()).is_some()
    }

    async fn is_replaced(&self) {
        until("the server is stopped", || proven_gone(&self.process)).await;
        if self.role == ServerRole::Heads {
            until("the next server is started", || {
                !self.ended.lock().unwrap().is_empty()
            })
            .await;
            assert_eq!(*self.ended.lock().unwrap(), ["plugin_replaced"]);
        } else {
            until("the workers' server sleeps", || {
                matches!(*self.host().adoption.lock().unwrap(), Adoption::Dormant)
            })
            .await;
            assert!(!self.drains(), "the next worker would wait");
        }
    }
}

/// While a turn runs, nothing is held back: the drain that would do it doesn't even begin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_with_an_old_proxy_is_replaced_once_no_turn_runs_on_it() {
    for role in [ServerRole::Heads, ServerRole::Workers] {
        let changing = Changing::new(role, true).await;
        changing.some_passes().await;
        assert_eq!(changing.counted(), None);
        changing.computer.set(None);
        until("the change counts", || changing.counted().is_some()).await;
        for running in [2, 1] {
            changing.some_passes().await;
            assert!(
                !changing.drains(),
                "{running} turns run on {}",
                role.holder_id()
            );
            assert!(!proven_gone(&changing.process));
            changing.set_run(running - 1, "completed", None);
        }
        changing.is_replaced().await;
    }
}

/// A run that found no connection begins the ordinary drain, though another turn still runs. A
/// drain that has begun goes on when the old settings are back.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_without_a_connection_drains_a_server_with_an_old_proxy() {
    for role in [ServerRole::Heads, ServerRole::Workers] {
        let changing = Changing::new(role, true).await;
        changing.computer.set(None);
        until("the change counts", || changing.counted().is_some()).await;
        let refused = |message: &str| json!({"class":"transient", "message":message, "provider_code":"provider.transport"});
        changing.set_run(0, "error", Some(refused("ECONNREFUSED: Unable to connect")));
        until("the drain begins", || changing.drains()).await;
        let runner = &changing.rig.runner;
        let drain = &runner.host_drain_health()[role.holder_id()];
        assert_eq!(drain["reason"], REASON);
        assert!(!proven_gone(&changing.process));

        changing
            .computer
            .set(Some(crate::proxy_change::tests::OFFICE));
        until("the change is over", || changing.counted().is_none()).await;
        changing.some_passes().await;
        assert!(changing.drains());
        assert!(!proven_gone(&changing.process));
        changing.set_run(1, "completed", None);
        changing.is_replaced().await;
    }
}

/// A run that another fault ended says nothing about the proxy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_providers_refusal_drains_no_server_with_an_old_proxy() {
    let changing = Changing::new(ServerRole::Heads, true).await;
    changing.computer.set(None);
    until("the change counts", || changing.counted().is_some()).await;
    let refused = json!({"class":"transient", "message":"busy", "provider_code":"provider.transport", "status":502});
    changing.set_run(0, "error", Some(refused));
    changing.some_passes().await;
    assert_eq!(changing.counted(), Some(false));
    assert!(!changing.drains());
}

/// It was started by a version that kept no digest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_carried_over_server_without_a_digest_isnt_replaced() {
    let changing = Changing::new(ServerRole::Heads, false).await;
    changing.computer.set(None);
    for chat in 0..2 {
        changing.set_run(chat, "completed", None);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(changing.computer.readings(), 0);
    assert!(!changing.drains());
    assert!(!proven_gone(&changing.process));
}

/// A newer OpenCode that nobody asked for is no reason to cut an answer off or to hold a
/// message back. One that a person installed is replaced within the drain's time.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_update_that_came_by_itself_waits_until_no_turn_runs() {
    let supersede = |changing: &Changing, quietly| {
        let change = crate::opencode2::installed::follow::Superseded {
            why: "a newer version".into(),
            quietly,
        };
        *changing.host().seams.superseded.lock().unwrap() = Some(change);
    };
    for role in [ServerRole::Heads, ServerRole::Workers] {
        let changing = Changing::new(role, true).await;
        supersede(&changing, true);
        for running in [2, 1] {
            changing.some_passes().await;
            assert!(
                !changing.drains(),
                "{running} turns run on {}",
                role.holder_id()
            );
            assert!(!proven_gone(&changing.process));
            changing.set_run(running - 1, "completed", None);
        }
        changing.is_replaced().await;
    }
    let changing = Changing::new(ServerRole::Heads, true).await;
    supersede(&changing, false);
    until("the drain begins", || changing.drains()).await;
}

/// A server has a model list of its own unless an earlier version launched it. Such a server
/// goes once no turn runs on it; one with a list stays.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_new_models_cant_reach_is_replaced_once_no_turn_runs_on_it() {
    for role in [ServerRole::Heads, ServerRole::Workers] {
        let changing = Changing::new(role, true).await;
        let host = changing.host();
        std::fs::create_dir_all(&host.state_dir).unwrap();
        let list = host.state_dir.join("models.json");
        std::fs::write(&list, "{}").unwrap();
        host.compat().update_model_paths(
            &changing.rig.root,
            Default::default(),
            crate::model_facts::publish_test_version(&changing.rig.root, 42, true),
        );
        for chat in 0..2 {
            changing.set_run(chat, "completed", None);
        }
        changing.some_passes().await;
        assert!(!proven_gone(&changing.process), "{}", role.holder_id());

        changing.set_run(0, "active", None);
        std::fs::remove_file(&list).unwrap();
        changing.some_passes().await;
        assert!(!changing.drains(), "a turn runs on {}", role.holder_id());
        assert!(!proven_gone(&changing.process));
        changing.set_run(0, "completed", None);
        changing.is_replaced().await;
        assert_eq!(host.keeps_an_old_list(), None, "it would be replaced again");
    }
}
