use super::*;
use crate::scope_epochs::{Describe, Described, NoAnswer};
use futures_util::FutureExt;
use subc_protocol::scope::ScopeKind;
use thalamus_harness::{
    contract::{DeliveryClass, DeliveryOrigin, SessionId},
    ledger::{DeliveryCaller, DeliveryRequest, NotSentReason, ReceiptState, Timestamp},
};

struct Daemon;

#[async_trait::async_trait]
impl Describe for Daemon {
    async fn describe(&self, owner: &Principal, scope_ref: &str) -> Result<Described, NoAnswer> {
        Ok(Described {
            live: Some(ScopeStamp::new(
                owner.clone(),
                scope_ref,
                2,
                ScopeKind::Worker,
            )),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })
    }
}

#[tokio::test]
async fn personal_and_managed_runners_have_separate_watchers_and_scope_followers() {
    let root = crate::tests::module_data_dir();
    let managed_upgrade = Arc::new(daemon_upgrade::Upgrade::default());
    let personal_upgrade = Arc::new(managed_upgrade.for_another_runner());
    managed_upgrade.scopes.ask_through(Arc::new(Daemon));
    let owner = stand_in::owner();
    let reference = owner.session_ref().unwrap();
    let scope = crate::management::SessionScope {
        owner: owner.principal.clone().unwrap(),
        scope_ref: "agent-scope".to_owned(),
        epoch: 1,
        project_id: None,
    };
    let mut pairs = Vec::new();
    std::fs::create_dir(root.path().join("personal")).unwrap();
    for (file, mode, upgrade) in [
        ("store.db", RunnerMode::Managed, &managed_upgrade),
        (
            "personal/personal.db",
            RunnerMode::Personal,
            &personal_upgrade,
        ),
    ] {
        let (db, ledger) = crate::tests::open(&root.path().join(file));
        let high_water = ledger.lock().unwrap().high_water().unwrap();
        let runner = Runner::build(
            db,
            high_water,
            ledger.clone(),
            BTreeMap::new(),
            None,
            Arc::new(|| crate::now().0),
            upgrade.clone(),
            &crate::test_assembly::TEST_ADAPTERS,
            Box::new(crate::test_assembly::TestMoveHosts),
            mode,
        )
        .unwrap();
        // The person's own app shows a reply itself: nothing waits for a display here.
        runner.set_block_order_for_test(true);
        assert_eq!(runner.block_order_on("pi"), mode == RunnerMode::Managed);
        let session: SessionRecord = serde_json::from_value(json!({
            "harness":"opencode2", "session":"s1", "lineage":"line", "lineage_no":1,
            "owner":{"principal":owner.principal}, "key":"synthetic-key", "project_root":"/synthetic",
            "launch":{"session_ref":reference,"project_root":"/synthetic","open_id":uuid::Uuid::nil(),"scope":scope},
            "baseline":Baseline::default(),"admission_send_id":"first","last_activity":1,"head":true,
        })).unwrap();
        runner
            .store
            .write(&reference, |tx| tx.put_session(&session, 1))
            .unwrap();
        // Writing a session can wake the watcher earlier than the receipt under test.
        let _ = runner.wake.notified().now_or_never();
        pairs.push((runner, ledger, upgrade));
    }

    let deliver = |ledger: &crate::management::SharedLedger| {
        let id = DeliveryId(format!("{DELIVERY_PREFIX}same-delivery"));
        let mut ledger = ledger.lock().unwrap();
        ledger
            .accept(
                DeliveryRequest {
                    delivery_id: id.clone(),
                    session: SessionId("s1".into()),
                    class: DeliveryClass::Steer,
                    origin: DeliveryOrigin::SystemNotice,
                    text: "message".into(),
                    text_sha256: None,
                    template: None,
                    caller: DeliveryCaller::Core,
                    hold_limit: None,
                    model: None,
                },
                Timestamp(1),
            )
            .unwrap();
        ledger
            .transition(
                &id,
                ReceiptState::NotSent {
                    reason: NotSentReason::NoLongerCurrent,
                },
                Timestamp(2),
            )
            .unwrap();
    };
    for i in 0..pairs.len() {
        deliver(&pairs[i].1);
        assert!(pairs[i].0.wake.notified().now_or_never().is_some());
        assert!(pairs[1 - i].0.wake.notified().now_or_never().is_none());
    }

    let generation = managed_upgrade.generation();
    managed_upgrade.raise();
    assert!(personal_upgrade.cut_off(generation));
    assert!(managed_upgrade.ready().now_or_never().is_none());
    assert!(personal_upgrade.ready().now_or_never().is_none());
    managed_upgrade.clear();
    for (runner, _, upgrade) in &pairs {
        assert!(upgrade.ready().await);
        let epoch = upgrade
            .scopes
            .open(
                Some(&scope),
                |_| true,
                |scope| async move {
                    let epoch = scope.unwrap().epoch;
                    if epoch == 1 {
                        Err("scope_ended")
                    } else {
                        Ok(epoch)
                    }
                },
            )
            .await
            .unwrap();
        assert_eq!(epoch, 2);
        assert_eq!(
            runner
                .session(&reference)
                .unwrap()
                .unwrap()
                .launch
                .scope
                .unwrap()
                .epoch,
            2
        );
    }
}

#[tokio::test]
async fn personal_lifecycle_passes_only_visit_and_seal_the_owning_runners_sessions() {
    let root = crate::tests::module_data_dir();
    let mut runners = Vec::new();
    for (name, mode) in [
        ("managed", RunnerMode::Managed),
        ("personal", RunnerMode::Personal),
    ] {
        let folder = root.path().join(name);
        std::fs::create_dir(&folder).unwrap();
        let (db, ledger) = crate::tests::open(&folder.join(format!("{name}.db")));
        let high_water = ledger.lock().unwrap().high_water().unwrap();
        let host: Arc<dyn host::Host> = stand_in::StandInHost::new(ledger.clone(), None);
        let runner = Runner::build(
            db,
            high_water,
            ledger,
            BTreeMap::from([(host::OPENCODE2.to_owned(), host)]),
            None,
            Arc::new(|| crate::now().0),
            Arc::default(),
            &crate::test_assembly::TEST_ADAPTERS,
            Box::new(crate::test_assembly::TestMoveHosts),
            mode,
        )
        .unwrap();
        let now = runner.now();
        let reference = route_session_ref("opencode2", name);
        let session: SessionRecord = serde_json::from_value(json!({
            "harness":"opencode2", "session":name, "lineage":"line", "lineage_no":1,
            "owner":{"principal":stand_in::owner().principal}, "key":"synthetic-key", "project_root":"/synthetic",
            "launch":{"session_ref":reference,"project_root":"/synthetic","open_id":uuid::Uuid::nil()},
            "baseline":Baseline::default(),"admission_send_id":"first","last_activity":now,"head":true,
        })).unwrap();
        let run: RunRecord = serde_json::from_value(
            json!({"run_id":"run", "lineage":"line", "send_id":"first", "state":"active"}),
        )
        .unwrap();
        runner
            .store
            .write(&reference, |tx| {
                tx.put_session(&session, now)?;
                tx.put_run("run", &run)
            })
            .unwrap();
        runners.push((runner, reference));
    }
    let read_runs = |runner: &Runner, reference: &str| {
        runner
            .store
            .snapshot(reference, |tx| tx.runs::<RunRecord>())
            .unwrap()
    };
    for i in 0..runners.len() {
        let (runner, own) = &runners[i];
        let (other, foreign) = &runners[1 - i];
        assert_eq!(
            runner.store.session_refs().unwrap(),
            std::slice::from_ref(own)
        );
        let before = serde_json::to_value(read_runs(other, foreign)).unwrap();
        runner.recover().await.unwrap();
        let events = |reference: &str| runner.store.events_after(reference, None, 100).unwrap();
        assert!(events(own)
            .iter()
            .any(|(_, event)| event["event"] == "resume"));
        assert!(events(foreign).is_empty());
        runner.sweep().await;
        {
            let sets = runner.sweep_sets.lock().unwrap();
            assert!(sets.visits.contains_key(own));
            assert!(!sets.visits.contains_key(foreign));
        }
        // A new send starts on the session's current lineage. Reusing the earlier run after
        // recovery could leave it on a lineage shutdown no longer considers live.
        let shutdown_run = "shutdown-run";
        runner
            .store
            .write(own, |tx| {
                let session: SessionRecord = tx.session()?.unwrap();
                assert!(session.expired_at.is_none());
                let run: RunRecord = serde_json::from_value(json!({
                    "run_id":shutdown_run,"lineage":session.lineage,"send_id":"shutdown-send","state":"active",
                })).unwrap();
                tx.put_run(shutdown_run, &run)?;
                assert!(tx.live_runs::<RunRecord>()?.iter().any(|run| run.run_id == shutdown_run),
                    "the shutdown selector must see the fixture's active run");
                Ok(())
            })
            .unwrap();
        assert_eq!(
            runner.resume_after_restart(),
            runner.mode == RunnerMode::Managed
        );
        runner.shutdown().await.unwrap();
        let ended = read_runs(runner, own)
            .into_iter()
            .find(|run| run.run_id == shutdown_run)
            .unwrap();
        if runner.mode == RunnerMode::Managed {
            assert!(ended.is_waiting_for_restart());
        } else {
            assert_eq!(ended.state, "interrupted");
        }
        assert_eq!(
            serde_json::to_value(read_runs(other, foreign)).unwrap(),
            before
        );
    }
}

/// A chat opens while other parts are asked for their tools. Meanwhile the person can close the
/// window, or the chat can change. What was read before is then not stored over it.
#[tokio::test]
async fn personal_opening_stores_nothing_once_its_window_closed_or_its_chat_changed() {
    let root = crate::tests::module_data_dir();
    let (db, ledger) = crate::tests::open(&root.path().join("personal.db"));
    let high_water = ledger.lock().unwrap().high_water().unwrap();
    let runner = Runner::build(
        db,
        high_water,
        ledger,
        BTreeMap::new(),
        None,
        Arc::new(|| crate::now().0),
        Arc::default(),
        &crate::test_assembly::TEST_ADAPTERS,
        Box::new(crate::test_assembly::TestMoveHosts),
        RunnerMode::Personal,
    )
    .unwrap();
    let session = "own-store-chat";
    let reference = route_session_ref("pi", session);
    let owner = stand_in::owner().principal.unwrap();
    let chat = |epoch| PersonalChat {
        harness: "pi",
        id: "chat",
        session,
        folder: "/synthetic",
        content: None,
        head: true,
        scope: crate::management::SessionScope {
            owner: owner.clone(),
            scope_ref: session.to_owned(),
            epoch,
            project_id: None,
        },
        plan: json!({"tool_items":[],"system_text_items":[]}),
        provider_order: &[],
        renew: false,
    };
    let stored = || {
        let record = runner.session(&reference).unwrap()?;
        Some(record.launch.scope.unwrap().epoch)
    };

    let closed = runner.admit_personal_chat_while(chat(1), || false).await;
    assert_eq!(closed.err().unwrap().code, "transient");
    assert_eq!(stored(), None);

    runner.admit_personal_chat(chat(1)).await.unwrap();
    assert_eq!(stored(), Some(1));
    let guard = runner.lock(&reference).await;
    let opening = runner.admit_personal_chat(chat(2));
    tokio::pin!(opening);
    assert!(
        opening.as_mut().now_or_never().is_none(),
        "it has read the chat and waits for its turn to store it"
    );
    let mut changed = runner.session(&reference).unwrap().unwrap();
    changed.launch.scope.as_mut().unwrap().epoch = 3;
    runner
        .store
        .write(&reference, |tx| tx.put_session(&changed, 2))
        .unwrap();
    drop(guard);
    assert_eq!(opening.await.err().unwrap().code, "transient");
    assert_eq!(stored(), Some(3));
}
