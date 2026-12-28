//! What a chat does while the daemon opens no route under its scope's epoch, from the
//! account question of a turn that is under way.
use super::*;
use crate::{
    management::SessionScope,
    routing::{CallFailure, Provider, Undiscovered},
    scope_epochs::{Describe, Described, NoAnswer, ScopeEpochs},
};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize};
use subc_protocol::scope::ScopeStamp;

/// The daemon, in front of the routing stand-in: it opens a route only under the live epoch.
struct Daemon {
    routing: Arc<Fake>,
    epochs: Arc<ScopeEpochs>,
    /// The live epoch, or none (`0`).
    live: AtomicU64,
    owner_synced: AtomicBool,
    stamp: Mutex<ScopeStamp>,
    questions: AtomicUsize,
    refusals: AtomicUsize,
    /// Read at each question, to see whether the session's lock is free then.
    session: Mutex<Option<(std::sync::Weak<Runner>, String)>>,
    asked_with_the_lock_held: AtomicBool,
}

#[async_trait::async_trait]
impl Provider for Daemon {
    async fn call_scoped(
        &self,
        scope: &SessionScope,
        module: &str,
        method: &str,
        params: Value,
    ) -> Result<Value, CallFailure> {
        if scope.epoch != self.live.load(SeqCst) {
            self.refusals.fetch_add(1, SeqCst);
            return Err(CallFailure::ScopeEnded);
        }
        self.routing
            .call_scoped(scope, module, method, params)
            .await
    }
    async fn call(&self, module: &str, method: &str, params: Value) -> Result<Value, CallFailure> {
        self.routing.call(module, method, params).await
    }
    async fn discover(&self) -> Result<String, Undiscovered> {
        self.routing.discover().await
    }
    fn scope_epochs(&self) -> Option<Arc<ScopeEpochs>> {
        Some(self.epochs.clone())
    }
}

#[async_trait::async_trait]
impl Describe for Daemon {
    async fn describe(&self, _: &Principal, scope_ref: &str) -> Result<Described, NoAnswer> {
        assert_eq!(scope_ref, self.stamp.lock().unwrap().scope_ref);
        self.questions.fetch_add(1, SeqCst);
        if let Some((runner, session)) = self.session.lock().unwrap().clone() {
            if runner.upgrade().unwrap().try_lock(&session).is_none() {
                self.asked_with_the_lock_held.store(true, SeqCst);
            }
        }
        let mut stamp = self.stamp.lock().unwrap().clone();
        stamp.scope_epoch = self.live.load(SeqCst);
        Ok(Described {
            live: (stamp.scope_epoch > 0).then_some(stamp),
            owner_synced: self.owner_synced.load(SeqCst),
            owner_configured: true,
            gone: false,
        })
    }
}

struct Chat {
    f: super::super::super::stand_in::Fixture,
    owner: Binding,
    session: String,
    daemon: Arc<Daemon>,
}

/// A chat with a turn under way under epoch 1, which is live.
async fn chat() -> Chat {
    chat_on(super::super::super::tests::owner()).await
}

async fn chat_on(owner: Binding) -> Chat {
    let f = super::super::super::tests::fixture();
    let session = owner.session_ref().unwrap();
    let epochs = f.runner.daemon_upgrade.scopes.clone();
    let daemon = Arc::new(Daemon {
        routing: Fake::new(),
        epochs: epochs.clone(),
        live: AtomicU64::new(1),
        owner_synced: AtomicBool::new(true),
        stamp: Mutex::new(owner.stamp.clone().unwrap()),
        questions: AtomicUsize::new(0),
        refusals: AtomicUsize::new(0),
        session: Mutex::new(Some((Arc::downgrade(&f.runner), session.clone()))),
        asked_with_the_lock_held: AtomicBool::new(false),
    });
    epochs.ask_through(daemon.clone());
    f.runner.set_routing(Relay::new(daemon.clone()));
    f.runner.set_account_reuse(false);
    send(&f, &owner, &session, "first").await;
    Chat {
        f,
        owner,
        session,
        daemon,
    }
}

impl Chat {
    /// The host's account question. Answers whether it got an account.
    async fn ask(&self) -> bool {
        let ask = json!({"op": "account_for", "provider": "anthropic", "model": "opus"});
        let reply = self.f.runner.route_account_reply(&self.session, &ask).await;
        reply["choice"]["account_id"] == "a"
    }

    /// Ask each second, as the hosts do while no account is chosen.
    async fn ask_for(&self, seconds: u64) {
        for _ in 0..seconds {
            self.ask().await;
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn recorded(&self) -> [u64; 2] {
        let run = self.f.runner.admitted_run(&self.session).unwrap().unwrap();
        let session = self.f.runner.session(&self.session).unwrap().unwrap();
        [run.scope, session.launch.scope].map(|scope| scope.unwrap().epoch)
    }

    /// The epochs routing was asked for an account under.
    fn asked_under(&self) -> Vec<u64> {
        let calls = self.daemon.routing.scoped_calls.lock().unwrap();
        calls
            .iter()
            .filter(|call| call.1 == "route.account_for")
            .map(|call| call.0.epoch)
            .collect()
    }

    fn run(&self) -> RunRecord {
        let runs = self
            .f
            .runner
            .store
            .read(&self.session, |tx| tx.runs::<RunRecord>());
        runs.unwrap().remove(0)
    }

    fn runs(&self) -> usize {
        let store = &self.f.runner.store;
        let runs = store.read(&self.session, |tx| tx.runs::<RunRecord>());
        runs.unwrap().len()
    }

    fn questions(&self) -> usize {
        self.daemon.questions.load(SeqCst)
    }
}

#[tokio::test]
async fn a_cached_account_cannot_pay_for_a_different_parent_after_a_scope_renewal() {
    use subc_protocol::scope::ParentState;
    let mut owner = super::super::super::tests::owner();
    let stamp = owner.stamp.as_mut().unwrap();
    stamp.billed_to_parent = true;
    stamp.parent_state = Some(ParentState::Linked);
    stamp.attributes.on_behalf_of_agent = Some("first-agent".into());
    let chat = chat_on(owner).await;
    chat.f.runner.set_account_reuse(true);
    assert!(chat.ask().await);
    let original = chat.run().run_id;
    assert_eq!(chat.asked_under(), [1]);
    let before = chat.questions();
    assert!(chat.ask().await);
    assert!(
        chat.questions() > before,
        "no fresh evidence for the cached account"
    );
    assert_eq!(
        chat.asked_under(),
        [1],
        "the second account should be cached"
    );
    chat.daemon.live.store(2, SeqCst);
    assert!(chat.ask().await);
    assert_eq!(chat.recorded(), [2, 2]);
    assert_eq!(chat.run().run_id, original);
    {
        let mut stamp = chat.daemon.stamp.lock().unwrap();
        stamp.parent_state = Some(ParentState::Pending);
        stamp.attributes.on_behalf_of_agent = None;
    }
    assert!(!chat.ask().await);
    assert!(!chat.run().terminal());
    {
        let mut stamp = chat.daemon.stamp.lock().unwrap();
        stamp.parent_state = Some(ParentState::Linked);
        stamp.attributes.on_behalf_of_agent = Some("another-agent".into());
    }
    let requests = chat.asked_under();
    assert!(!chat.ask().await);
    assert_eq!(chat.asked_under(), requests);
    let ended = chat.run();
    assert_eq!(ended.state, "error");
    assert_eq!(
        ended.error.unwrap()["provider_code"],
        "billing_owner_changed"
    );
    assert!(!chat.daemon.asked_with_the_lock_held.load(SeqCst));
}

#[tokio::test]
async fn an_ordinary_turn_asks_the_daemon_nothing() {
    let chat = chat().await;
    assert!(chat.ask().await && chat.ask().await);
    chat.f.host.answer(&chat.f.host.only(), "done");
    chat.f.observe(&chat.session).await;
    assert_eq!(chat.run().state, "completed");
    assert_eq!(
        (chat.questions(), chat.daemon.refusals.load(SeqCst)),
        (0, 0)
    );
}

#[tokio::test]
async fn a_refused_route_never_replays_an_unlinked_account_question_under_a_new_parent() {
    let chat = chat().await;
    {
        let mut stamp = chat.daemon.stamp.lock().unwrap();
        stamp.billed_to_parent = true;
        stamp.parent_state = Some(subc_protocol::scope::ParentState::Linked);
        stamp.attributes.on_behalf_of_agent = Some("new-parent".into());
    }
    chat.daemon.live.store(2, SeqCst);
    assert!(!chat.ask().await);
    assert_eq!(chat.daemon.refusals.load(SeqCst), 1);
    assert!(chat.asked_under().is_empty());
    let ended = chat.run();
    assert_eq!(ended.state, "error");
    assert_eq!(
        ended.error.unwrap()["provider_code"],
        "billing_owner_changed"
    );
    assert!(
        chat.f
            .runner
            .session(&chat.session)
            .unwrap()
            .unwrap()
            .billing_owner_changed
    );
}

#[tokio::test]
async fn a_refused_account_question_is_asked_once_more_under_the_later_epoch() {
    let chat = chat().await;
    chat.daemon.live.store(2, SeqCst);
    assert!(chat.ask().await, "the turn reached an account by itself");
    assert_eq!((chat.asked_under(), chat.recorded()), (vec![2], [2, 2]));
    assert_eq!(
        (chat.questions(), chat.daemon.refusals.load(SeqCst)),
        (1, 1)
    );
    assert!(
        chat.f.runner.rescoped(&chat.session),
        "the tool lane opens its routes under the later epoch, too"
    );

    // From here on the turn names the live epoch itself.
    assert!(chat.ask().await);
    assert_eq!(
        (chat.questions(), chat.daemon.refusals.load(SeqCst)),
        (1, 1)
    );
}

#[tokio::test(start_paused = true)]
async fn the_daemon_is_asked_without_the_sessions_lock() {
    let chat = chat().await;
    chat.daemon.live.store(2, SeqCst);
    assert!(chat.ask().await);

    // A send that brings a routing decision asks for an account itself, before its prompt goes
    // to the host.
    chat.f.host.answer(&chat.f.host.only(), "done");
    chat.f.observe(&chat.session).await;
    chat.daemon.live.store(3, SeqCst);
    // The answer from just before counts for a second.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let at = |epoch: u64| {
        let mut owner = chat.owner.clone();
        owner.stamp.as_mut().unwrap().scope_epoch = epoch;
        owner
    };
    let next = json!({"prompt": "go on", "send_id": "second", "route_decision_id": "d",
        "model": {"provider": "anthropic", "model": "opus"}});
    chat.f.call(&at(2), "session.send", next).await.unwrap();
    chat.f.handover_finished(&chat.session).await;
    assert_eq!(chat.asked_under().last(), Some(&3));
    assert_eq!(chat.questions(), 2);
    assert!(!chat.daemon.asked_with_the_lock_held.load(SeqCst));
}

#[tokio::test]
async fn an_earlier_or_the_same_epoch_isnt_followed() {
    for live in [0, 1] {
        let chat = chat().await;
        // The session is at epoch 2 already.
        let mut later = chat.owner.clone();
        later.stamp.as_mut().unwrap().scope_epoch = 2;
        chat.f
            .call(&later, "session.head", json!({}))
            .await
            .unwrap();
        chat.daemon.live.store(live, SeqCst);
        assert!(!chat.ask().await);
        assert_eq!((chat.recorded(), chat.asked_under()), ([2, 2], vec![]));
        assert_eq!(chat.questions(), 1);
    }

    // The epoch that was refused can be registered again. The next question gets through.
    let chat = chat().await;
    let refused = chat
        .f
        .runner
        .session(&chat.session)
        .unwrap()
        .unwrap()
        .launch
        .scope;
    let tries = AtomicUsize::new(0);
    let opened: Result<(), _> = chat
        .daemon
        .epochs
        .open(
            refused.as_ref(),
            |_| true,
            |_| {
                tries.fetch_add(1, SeqCst);
                async { Err("refused just before") }
            },
        )
        .await;
    assert!(opened.is_err());
    assert_eq!((tries.load(SeqCst), chat.recorded()), (1, [1, 1]));
    assert!(chat.ask().await);
}

#[tokio::test]
async fn a_later_epoch_that_stands_for_other_work_isnt_followed() {
    type Change = fn(&mut ScopeStamp);
    let others: [(&str, Change); 5] = [
        ("run", |stamp| {
            stamp.attributes.run_id = Some("run-b".into())
        }),
        ("flow", |stamp| {
            stamp.attributes.flow_id = Some("flow-b".into())
        }),
        ("agent", |stamp| {
            stamp.attributes.agent_id = Some("agent-b".into())
        }),
        ("no agent", |stamp| stamp.attributes.agent_id = None),
        ("owner", |stamp| {
            stamp.owner = Principal::Reserved {
                module_id: "another".into(),
            }
        }),
    ];
    for (what, change) in others {
        let chat = chat().await;
        chat.f
            .runner
            .store
            .write(&chat.session, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.launch.agent = Some("agent-a".into());
                tx.put_session(&session, FAILED_AT)
            })
            .unwrap();
        {
            let mut stamp = chat.daemon.stamp.lock().unwrap();
            stamp.attributes.agent_id = Some("agent-a".into());
            change(&mut stamp);
        }
        chat.daemon.live.store(2, SeqCst);
        assert!(!chat.ask().await, "{what}");
        assert_eq!(
            (chat.recorded(), chat.asked_under()),
            ([1, 1], vec![]),
            "{what}"
        );
        assert_eq!(chat.questions(), 1, "{what}");
    }
}

#[tokio::test]
async fn legacy_late_result_scope_describe_requires_one_configured_chat_owner() {
    use crate::scope_epochs::LegacyScope;

    struct Answers(Result<Described, NoAnswer>, Result<Described, NoAnswer>);
    #[async_trait::async_trait]
    impl Describe for Answers {
        async fn describe(&self, owner: &Principal, _: &str) -> Result<Described, NoAnswer> {
            match owner {
                Principal::Reserved { module_id } if module_id == "prefrontal" => self.0.clone(),
                Principal::Reserved { module_id } if module_id == "prefrontal-core" => {
                    self.1.clone()
                }
                _ => panic!("the wrong owner was asked"),
            }
        }
    }

    let chat = chat().await;
    chat.f
        .runner
        .store
        .write(&chat.session, |tx| {
            let mut session: SessionRecord = tx.session()?.unwrap();
            session.launch.agent = Some("agent-a".into());
            tx.put_session(&session, FAILED_AT)
        })
        .unwrap();
    let scope = chat
        .f
        .runner
        .session(&chat.session)
        .unwrap()
        .unwrap()
        .launch
        .scope
        .unwrap();
    let mut stamp = chat.owner.stamp.clone().unwrap();
    stamp.owner = Principal::Reserved {
        module_id: "prefrontal".into(),
    };
    stamp.scope_epoch = scope.epoch + 2;
    stamp.attributes.agent_id = Some("agent-a".into());
    let live = |stamp| {
        Ok(Described {
            live: Some(stamp),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })
    };
    let absent = |owner_configured, owner_synced, gone| {
        Ok(Described {
            live: None,
            owner_configured,
            owner_synced,
            gone,
        })
    };
    let unconfigured = absent(false, true, true);
    let ended = absent(true, true, false);
    let ended_old = absent(false, true, false);
    let unsynced = absent(true, false, false);
    let gone = absent(true, true, true);
    let epochs = &chat.daemon.epochs;
    let mut reused = stamp.clone();
    reused.attributes.agent_id = Some("different-agent".into());
    let mut flow = stamp.clone();
    flow.attributes.flow_id = Some("flow".into());
    let mut run = stamp.clone();
    run.attributes.run_id = Some("run".into());
    let mut former_name = stamp.clone();
    former_name.owner = Principal::Reserved {
        module_id: "prefrontal-core".into(),
    };
    for (answer, old_alias, expected) in [
        (
            live(stamp.clone()),
            unconfigured.clone(),
            LegacyScope::Confirmed(stamp.scope_epoch),
        ),
        (
            unconfigured.clone(),
            live(former_name),
            LegacyScope::Confirmed(stamp.scope_epoch),
        ),
        (live(stamp.clone()), ended.clone(), LegacyScope::Pending),
        (live(reused), unconfigured.clone(), LegacyScope::Rejected),
        (live(flow), unconfigured.clone(), LegacyScope::Rejected),
        (live(run), unconfigured.clone(), LegacyScope::Rejected),
        (gone.clone(), unconfigured.clone(), LegacyScope::Rejected),
        (
            unconfigured.clone(),
            unconfigured.clone(),
            LegacyScope::Rejected,
        ),
        (gone, unsynced.clone(), LegacyScope::Pending),
        (ended, unconfigured.clone(), LegacyScope::Pending),
        (unsynced, ended_old.clone(), LegacyScope::Pending),
        (Err(NoAnswer::Failed), ended_old, LegacyScope::Pending),
        (
            Err(NoAnswer::Failed),
            unconfigured.clone(),
            LegacyScope::Pending,
        ),
    ] {
        epochs.ask_through(Arc::new(Answers(answer, old_alias)));
        assert_eq!(
            epochs.legacy_late_scope(&chat.session, &scope).await,
            expected
        );
    }
    epochs.ask_through(Arc::new(Answers(live(stamp), unconfigured)));
    assert_eq!(
        epochs.legacy_late_scope("no root chat", &scope).await,
        LegacyScope::Pending
    );
}

#[tokio::test(start_paused = true)]
async fn a_run_ends_when_its_scope_has_been_gone_for_a_minute() {
    let chat = chat().await;
    let run = chat.run().run_id;
    chat.daemon.live.store(0, SeqCst);
    chat.ask_for(59).await;
    assert_eq!(chat.run().state, "active", "the owner still has time");
    assert_eq!(chat.f.host.session(|session| session.interrupts), 0);

    chat.ask_for(2).await;
    let ended = chat.run();
    assert_eq!((&ended.run_id, ended.state.as_str()), (&run, "error"));
    assert_eq!(
        ended.error.unwrap(),
        json!({"class": "permanent", "provider_code": "scope_ended",
            "detail":{"causes":[{"code":"work_ended","group":"other","module":"llm-runner","started":"unknown"}]},
            "message": "This chat's access has ended. Send a new message to go on."})
    );
    assert_eq!(chat.f.host.session(|session| session.interrupts), 1);
    let events = chat.f.runner.store.events_after(&chat.session, None, 1000);
    let ends = events
        .unwrap()
        .into_iter()
        .filter(|(_, event)| event["event"] == "run_ended" && event["run_id"] == run.as_str());
    assert_eq!(ends.count(), 1);

    // Nothing wants a route now, so nothing is asked.
    tokio::time::sleep(Duration::from_secs(60)).await;
    let asked = chat.questions();
    tokio::time::sleep(Duration::from_secs(600)).await;
    assert_eq!(chat.questions(), asked);
}

#[tokio::test(start_paused = true)]
async fn a_run_goes_on_when_its_scope_comes_back_after_half_a_minute() {
    for back in [1, 2] {
        let chat = chat().await;
        chat.daemon.live.store(0, SeqCst);
        chat.ask_for(30).await;
        chat.daemon.live.store(back, SeqCst);
        chat.ask_for(16).await;
        tokio::time::sleep(Duration::from_secs(120)).await;
        assert_eq!(chat.run().state, "active");
        assert_eq!(chat.recorded(), [back, back]);
        assert!(chat.ask().await);
        assert_eq!(chat.f.host.session(|session| session.interrupts), 0);

        // Gone again, it has the whole minute once more.
        chat.daemon.live.store(0, SeqCst);
        chat.ask_for(59).await;
        assert_eq!(chat.run().state, "active");
        chat.ask_for(20).await;
        assert_eq!(chat.run().state, "error");
    }
}

/// The scope is live again, but the turn wants no route any more that would open and show it.
/// So only the daemon's answer tells it.
#[tokio::test(start_paused = true)]
async fn a_run_goes_on_when_only_the_daemon_says_that_its_epoch_is_live_again() {
    let chat = chat().await;
    chat.daemon.live.store(0, SeqCst);
    chat.ask_for(30).await;
    chat.daemon.live.store(1, SeqCst);
    tokio::time::sleep(Duration::from_secs(120)).await;
    assert_eq!(chat.run().state, "active");
    assert_eq!(chat.f.host.session(|session| session.interrupts), 0);
}

/// The owner hasn't registered its scopes since the daemon started, so the daemon can't know
/// whether the scope has ended.
#[tokio::test(start_paused = true)]
async fn a_run_waits_for_an_owner_that_hasnt_registered_its_scopes() {
    let chat = chat().await;
    chat.daemon.live.store(0, SeqCst);
    chat.daemon.owner_synced.store(false, SeqCst);
    chat.ask_for(600).await;
    assert_eq!(chat.run().state, "active");
    assert_eq!(chat.f.host.session(|session| session.interrupts), 0);

    chat.daemon.live.store(2, SeqCst);
    chat.daemon.owner_synced.store(true, SeqCst);
    chat.ask_for(16).await;
    assert!(chat.ask().await);
    assert_eq!(chat.recorded(), [2, 2]);
}

#[tokio::test(start_paused = true)]
async fn the_minute_starts_again_when_the_owner_isnt_known_to_have_registered() {
    let chat = chat().await;
    chat.daemon.live.store(0, SeqCst);
    chat.ask_for(40).await;
    // One answer in between comes from a daemon that has just started.
    chat.daemon.owner_synced.store(false, SeqCst);
    let asked = chat.questions();
    while chat.questions() == asked {
        chat.ask_for(1).await;
    }
    chat.daemon.owner_synced.store(true, SeqCst);
    chat.ask_for(59).await;
    assert_eq!(chat.run().state, "active", "the time before counts no more");
    chat.ask_for(20).await;
    assert_eq!(chat.run().state, "error");
}

/// The prompt of a run whose tools can't be reached never gets to the host. It must not wait
/// for ever either.
#[tokio::test(start_paused = true)]
async fn a_run_that_never_reached_its_host_ends_too() {
    let chat = chat().await;
    chat.f
        .runner
        .store
        .write(&chat.session, |tx| {
            let mut run: RunRecord = tx.runs()?.remove(0);
            run.state = "pending".into();
            tx.put_run(&run.run_id, &run)?;
            let mut send: SendRecord = tx.send(&run.send_id)?.unwrap();
            send.delivery_id = String::new();
            tx.put_send(&send.send_id, &send)
        })
        .unwrap();
    chat.daemon.live.store(0, SeqCst);
    let scope = chat.run().scope;
    for _ in 0..62 {
        let refused: Result<(), _> = chat
            .daemon
            .epochs
            .open(scope.as_ref(), |_| true, |_| async { Err("ended") })
            .await;
        assert!(refused.is_err());
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    let ended = chat.run();
    assert_eq!(ended.state, "error");
    assert_eq!(ended.error.unwrap()["provider_code"], "scope_ended");
    assert_eq!(chat.f.host.session(|session| session.interrupts), 0);
}

/// The person's message, which comes from an app's module and not from the chat's owner.
fn from_an_app(chat: &Chat) -> Binding {
    let mut app = chat.owner.clone();
    app.stamp = None;
    app
}

/// As after a start of the module: nothing is known of any scope yet.
fn started_anew(chat: &Chat) {
    chat.f.host.answer(&chat.f.host.only(), "done");
    chat.f.runner.owned.forget();
}

async fn message(chat: &Chat, id: &str) -> Result<Value, Refusal> {
    let model = json!({"provider": "anthropic", "model": "opus"});
    let params = json!({"prompt": "hello", "send_id": id, "model": model});
    let app = from_an_app(chat);
    chat.f.call(&app, "session.send", params).await
}

#[tokio::test]
async fn a_message_to_a_chat_that_nobody_registered_here_is_refused_and_goes_through_later() {
    let chat = chat().await;
    started_anew(&chat);
    chat.f.observe(&chat.session).await;
    chat.daemon.live.store(0, SeqCst);
    for id in ["second", "third"] {
        let refused = message(&chat, id).await.unwrap_err();
        assert_eq!(refused.code, "session_restoring");
        assert_eq!(refused.detail, Some(json!({"reason": "needs_owner"})));
    }
    assert_eq!(chat.questions(), 2, "the refusal isn't remembered");
    assert_eq!(chat.runs(), 1, "neither message started a turn");
    let app = from_an_app(&chat);
    let read = chat.f.call(&app, "session.read", json!({})).await;
    read.expect("the chat can be read");

    // The owner's data are there by now. The scope can have any epoch.
    chat.daemon.live.store(7, SeqCst);
    message(&chat, "second").await.unwrap();
    assert_eq!((chat.questions(), chat.runs()), (3, 2));
    // It was live once, so it can only be between two epochs from now on.
    chat.f.handover_finished(&chat.session).await;
    chat.daemon.live.store(0, SeqCst);
    message(&chat, "fourth").await.unwrap();
}

#[tokio::test]
async fn a_message_is_taken_while_the_owner_or_the_daemon_cannot_say() {
    for without_a_daemon in [false, true] {
        let chat = chat().await;
        started_anew(&chat);
        chat.f.observe(&chat.session).await;
        chat.daemon.live.store(0, SeqCst);
        chat.daemon.owner_synced.store(false, SeqCst);
        if without_a_daemon {
            struct Away;
            #[async_trait::async_trait]
            impl Describe for Away {
                async fn describe(&self, _: &Principal, _: &str) -> Result<Described, NoAnswer> {
                    Err(NoAnswer::Failed)
                }
            }
            chat.f
                .runner
                .daemon_upgrade
                .scopes
                .ask_through(Arc::new(Away));
        }
        message(&chat, "second").await.unwrap();
    }
}

#[tokio::test]
async fn the_owners_own_message_and_one_into_a_running_turn_ask_nothing() {
    let chat = chat().await;
    chat.daemon.live.store(0, SeqCst);
    chat.f.runner.owned.forget();
    message(&chat, "into the turn").await.unwrap();
    started_anew(&chat);
    chat.f.observe(&chat.session).await;
    send(&chat.f, &chat.owner, &chat.session, "from the owner").await;
    assert_eq!(chat.questions(), 0);
}
