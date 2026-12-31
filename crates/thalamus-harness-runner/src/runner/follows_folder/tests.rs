use super::*;
use crate::{
    runner::stand_in::Fixture,
    runner::tests::{fixture, owner, send},
    scope_epochs::{Describe, Described, NoAnswer},
};
use serde_json::json;
use std::sync::{atomic::AtomicUsize, Arc, Mutex};
use subc_protocol::Principal;

fn record_vector(name: &str, body: &serde_json::Value, root: &std::path::Path) {
    let Some(directory) = std::env::var_os("THALAMUS_FOLLOWS_FOLDER_SAMPLES") else {
        return;
    };
    let directory = std::path::PathBuf::from(directory);
    std::fs::create_dir_all(&directory).unwrap();
    let body = serde_json::to_string_pretty(body).unwrap();
    let mut body = body.replace(root.to_str().unwrap(), "/example/follows-folder");
    if let Some(incarnation) =
        serde_json::from_str::<serde_json::Value>(&body).unwrap()["incarnation"].as_str()
    {
        body = body.replace(incarnation, "inc_00000000000000000000000000000001");
    }
    std::fs::write(directory.join(name), body + "\n").unwrap();
}

fn stored_send(f: &Fixture, reference: &str, id: &str) -> SendRecord {
    f.runner
        .store
        .snapshot(reference, |tx| {
            tx.send(&json!(["prefrontal-core", id]).to_string())
        })
        .unwrap()
        .unwrap()
}

async fn start_with_an_old_handoff(follows_folder: bool, changed: bool, queued: bool) {
    let f = fixture();
    f.runner.set_follows_folder(follows_folder);
    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(old.path());
    let reference = route.session_ref().unwrap();
    let daemon = Arc::new(Daemon {
        answer: Mutex::new(Ok(Described {
            live: route.stamp.clone(),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })),
        questions: AtomicUsize::new(0),
    });
    f.runner.daemon_upgrade.scopes.ask_through(daemon.clone());

    let first = f
        .call(&route, "session.send", send("start a turn", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let mut steer = send("join the old turn", "old-steer");
    steer["delivery"] = json!("steer");
    *f.host.hold_next_handoff.lock().unwrap() = true;
    f.call(&route, "session.send", steer).await.unwrap();
    f.handover_finished(&reference).await;
    let receipt = DeliveryId(stored_send(&f, &reference, "old-steer").delivery_id);
    let assert_old_handoff = || {
        assert_eq!(
            f.runner.receipts.record(&receipt).unwrap().unwrap().state,
            ReceiptState::HandedToHost
        );
    };
    assert_old_handoff();

    let mut next = send("start the next turn", "next");
    if queued {
        next["delivery"] = json!(["idle_start"]);
        f.call(&route, "session.send", next.clone()).await.unwrap();
        assert!(!f.runner.handed(&stored_send(&f, &reference, "next")));
    }
    if changed {
        route.set_folder(new.path());
    }
    route.stamp.as_mut().unwrap().scope_epoch += 1;
    *daemon.answer.lock().unwrap() = Ok(Described {
        live: route.stamp.clone(),
        owner_synced: true,
        owner_configured: true,
        gone: false,
    });

    f.host.answer(&f.host.only(), "old turn finished");
    f.observe(&reference).await;
    let ended = f
        .call(&route, "run.result", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(ended["state"], "completed", "{ended}");
    assert_old_handoff();

    if !queued {
        let sent = f.call(&route, "session.send", next).await;
        if changed {
            let refusal = sent.unwrap_err();
            assert_eq!(refusal.code, cortexkit_role_llm_runner::errors::TRANSIENT);
            assert_eq!(
                refusal.message,
                "the session isn't ready to start work in its folder"
            );
        } else {
            sent.unwrap();
        }
    }
    for _ in 0..3 {
        f.handover_finished(&reference).await;
        f.observe(&reference).await;
    }
    if queued || !changed {
        assert_eq!(
            f.runner.handed(&stored_send(&f, &reference, "next")),
            !changed
        );
    }
    assert_old_handoff();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.launch.project_root, old.path().to_str().unwrap());
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn follows_folder_direct_send_with_an_unchanged_folder_ignores_an_old_handoff() {
    for enabled in [false, true] {
        start_with_an_old_handoff(enabled, false, false).await;
    }
}

#[tokio::test]
async fn follows_folder_queued_start_with_an_unchanged_folder_ignores_an_old_handoff() {
    for enabled in [false, true] {
        start_with_an_old_handoff(enabled, false, true).await;
    }
}

#[tokio::test]
async fn follows_folder_direct_send_with_a_new_folder_waits_for_an_old_handoff() {
    start_with_an_old_handoff(true, true, false).await;
}

#[tokio::test]
async fn follows_folder_queued_start_with_a_new_folder_waits_for_an_old_handoff() {
    start_with_an_old_handoff(true, true, true).await;
}

struct Daemon {
    answer: Mutex<Result<Described, NoAnswer>>,
    questions: AtomicUsize,
}

fn service(f: &Fixture, route: &Binding) -> Arc<Daemon> {
    let daemon = Arc::new(Daemon {
        answer: Mutex::new(Ok(Described {
            live: route.stamp.clone(),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })),
        questions: AtomicUsize::new(0),
    });
    f.runner.daemon_upgrade.scopes.ask_through(daemon.clone());
    daemon
}

/// A chat from before the rule, or one that began in its program, has no folder on record. The
/// first one it gets is no change, and its owner reads the head while a turn starts.
#[tokio::test]
async fn follows_folder_the_first_known_folder_holds_up_no_head_read() {
    let f = fixture();
    let dir = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(dir.path());
    let reference = route.session_ref().unwrap();
    f.call(&route, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let known = || f.runner.session(&reference).unwrap().unwrap().live_folder;
    assert!(known().is_none());
    f.runner.set_follows_folder(true);
    service(&f, &route);
    let _starting = f.runner.send_gate(&reference).await;
    f.call(&route, "session.head", json!({})).await.unwrap();
    assert!(known().is_some());
    // From here on another epoch is a change.
    route.stamp.as_mut().unwrap().scope_epoch += 1;
    let busy = f.call(&route, "session.head", json!({})).await.unwrap_err();
    assert_eq!(busy.code, "transient");
}

/// The provider's plan is used up until its next reset, and the message waits for that. Its first
/// answer says so, also when the start of its turn has to look for the folder too.
#[tokio::test]
async fn follows_folder_the_first_answer_names_what_a_message_waits_for() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(dir.path());
    let reference = route.session_ref().unwrap();
    service(&f, &route);
    let router = crate::routing::tests::Fake::new();
    *router.capabilities.lock().unwrap() = Some(["pool_block_runner".to_owned()].into());
    let relay = crate::routing::Relay::new(router.clone());
    f.runner.set_routing(relay);
    f.runner.set_plan_waits(true);
    let mut first = send("hello", "first");
    first["plan"] = crate::runner::tests::worker_plan();
    first["plan"]["model"] = json!({"provider":"anthropic", "model":"model-a"});
    f.call(&route, "session.send", first).await.unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;

    *router.pool_block.lock().unwrap() =
        Ok(json!({"blocked":true, "retry_after_secs":900, "resets_at_ms":2_000_000}));
    let second = json!({"prompt":"second", "send_id":"second", "delivery":["idle_start"],
        "wait_for_account":true});
    let answer = f.call(&route, "session.send", second).await.unwrap();
    assert_eq!(answer["state"], "pending", "{answer}");
    assert_eq!(answer["send_awaits"]["reason"], "account_limit", "{answer}");
}

#[tokio::test]
async fn follows_folder_a_head_read_is_a_barrier_even_across_restart() {
    let mut f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let mut old = owner();
    old.set_folder(dir.path());
    let reference = old.session_ref().unwrap();
    let mut hold = old.clone();
    hold.stamp.as_mut().unwrap().scope_epoch += 1;
    hold.stamp.as_mut().unwrap().workdir = None;
    let daemon = service(&f, &old);
    f.call(&old, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&reference).await;
    *daemon.answer.lock().unwrap() = Err(NoAnswer::Failed);
    let gate = f.runner.send_gate(&reference).await;
    // A start on its way chose its folder at this epoch, or chooses it at a later one.
    f.call(&old, "session.head", json!({})).await.unwrap();
    let busy = f.call(&hold, "session.head", json!({})).await.unwrap_err();
    assert_eq!(busy.code, "transient");
    let earlier = f.call(&old, "session.head", json!({})).await.unwrap_err();
    assert_eq!(earlier.code, "transient");
    drop(gate);
    f.call(&hold, "session.head", json!({})).await.unwrap();
    let gate = f.runner.send_gate(&reference).await;
    f.call(&hold, "session.head", json!({})).await.unwrap();
    f.call(&old, "session.head", json!({})).await.unwrap();
    drop(gate);
    f.restart();
    f.runner.set_follows_folder(true);
    f.runner.daemon_upgrade.scopes.ask_through(daemon);
    let refused = f
        .call(&old, "session.send", send("on the old route", "second"))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "transient", "{refused:?}");
    assert_eq!(f.host.delivery_offers.load(Ordering::SeqCst), 1);
    let stored = f
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .live_folder
        .unwrap();
    assert_eq!(stored.scope.epoch, hold.stamp.unwrap().scope_epoch);
    assert!(stored.workdir.is_none() && stored.needs_folder);
}

#[tokio::test]
async fn follows_folder_queued_start_waits_for_a_folder_after_a_restart() {
    let mut f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(dir.path());
    let reference = route.session_ref().unwrap();
    let daemon = service(&f, &route);
    f.call(&route, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let mut queued = send("waits its turn", "queued");
    queued["delivery"] = json!(["idle_start"]);
    f.call(&route, "session.send", queued).await.unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "done");
    let mut hold = route.clone();
    hold.stamp.as_mut().unwrap().scope_epoch += 1;
    hold.stamp.as_mut().unwrap().workdir = None;
    *daemon.answer.lock().unwrap() = Err(NoAnswer::Failed);
    f.call(&hold, "session.head", json!({})).await.unwrap();
    f.restart();
    f.runner.set_follows_folder(true);
    f.runner.daemon_upgrade.scopes.ask_through(daemon.clone());
    for _ in 0..3 {
        f.observe(&reference).await;
    }
    let status = f
        .call(&hold, "session.send_status", json!({"send_id":"queued"}))
        .await
        .unwrap();
    assert_eq!(status["state"], "pending", "{status}");
    assert_eq!(f.host.delivery_offers.load(Ordering::SeqCst), 1);
    route.stamp.as_mut().unwrap().scope_epoch += 2;
    *daemon.answer.lock().unwrap() = Ok(Described {
        live: route.stamp.clone(),
        owner_synced: true,
        owner_configured: true,
        gone: false,
    });
    f.call(&route, "session.head", json!({})).await.unwrap();
    for _ in 0..3 {
        f.observe(&reference).await;
    }
    assert_eq!(f.host.delivery_offers.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn follows_folder_first_start_needs_live_proof_even_on_an_owner_route() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let mut old = owner();
    let dir = tempfile::tempdir().unwrap();
    old.set_folder(dir.path());
    old.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
    let mut current = old.clone();
    current.stamp.as_mut().unwrap().scope_epoch += 1;
    current.stamp.as_mut().unwrap().workdir = None;
    let daemon = service(&f, &current);
    for id in ["no-folder", "unreachable"] {
        let error = f
            .call(&old, "session.send", send("hello", id))
            .await
            .unwrap_err();
        assert_eq!(error.code, "transient", "{error:?}");
        assert!(f.host.launches.lock().unwrap().is_empty());
        *daemon.answer.lock().unwrap() = Err(NoAnswer::Failed);
    }
}

#[tokio::test]
async fn follows_folder_restore_forgets_only_the_replaced_copy() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(dir.path());
    let reference = route.session_ref().unwrap();
    let daemon = service(&f, &route);
    f.call(&route, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    *daemon.answer.lock().unwrap() = Err(NoAnswer::Failed);
    let folder = || {
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .live_folder
            .unwrap()
    };
    let first = folder();
    crate::runner::from_backup::record_restored_sessions_except(
        &f.store,
        &[reference.clone()].into(),
    )
    .unwrap();
    assert_eq!(folder(), first);
    crate::runner::from_backup::record_restored_sessions(&f.store).unwrap();
    let restored = folder();
    assert!(restored.detached && restored.needs_folder && restored.workdir.is_none());
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&first.scope), Some(&restored), None)
            .await
            .0,
        FolderRule::Unknown
    );
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&first.scope), Some(&restored), Some(&route))
            .await
            .0,
        FolderRule::Here(dir.path().to_str().unwrap().into())
    );
}

#[async_trait::async_trait]
impl Describe for Daemon {
    async fn describe(&self, _: &Principal, _: &str) -> Result<Described, NoAnswer> {
        self.questions.fetch_add(1, Ordering::Relaxed);
        self.answer.lock().unwrap().clone()
    }
}

fn scope_of(stamp: &ScopeStamp) -> SessionScope {
    SessionScope {
        owner: stamp.owner.clone(),
        scope_ref: stamp.scope_ref.clone(),
        epoch: stamp.scope_epoch,
        project_id: stamp.project_id.clone(),
    }
}

#[tokio::test]
async fn follows_folder_keeps_the_newest_epoch_and_uses_it_while_the_owner_is_silent() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(old.path());
    let older = route.stamp.clone().unwrap();
    let scope = scope_of(&older);
    let live = |stamp| {
        Ok(Described {
            live: Some(stamp),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })
    };
    let daemon = Arc::new(Daemon {
        answer: Mutex::new(live(older.clone())),
        questions: AtomicUsize::new(0),
    });
    f.runner.daemon_upgrade.scopes.ask_through(daemon.clone());
    route.set_folder(new.path());
    route.stamp.as_mut().unwrap().scope_epoch += 1;

    let (here, mut seen) = f
        .runner
        .folder_at_start(None, Some(&scope), None, Some(&route))
        .await;
    assert_eq!(here, FolderRule::Here(new.path().to_str().unwrap().into()));
    assert_eq!(daemon.questions.load(Ordering::Relaxed), 0);
    let (here, stale) = f
        .runner
        .folder_at_start(None, Some(&scope), seen.as_ref(), None)
        .await;
    assert_eq!(here, FolderRule::Here(new.path().to_str().unwrap().into()));
    stale.unwrap().remember(&mut seen);
    assert_eq!(seen.as_ref().unwrap().scope.epoch, older.scope_epoch + 1);
    *daemon.answer.lock().unwrap() = Err(NoAnswer::Failed);
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&scope), seen.as_ref(), None)
            .await
            .0,
        here
    );
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&scope), None, None)
            .await
            .0,
        FolderRule::Unknown
    );

    let mut unstamped = route.stamp.clone().unwrap();
    unstamped.scope_epoch += 1;
    unstamped.workdir = None;
    *daemon.answer.lock().unwrap() = live(unstamped.clone());
    let (rule, without_path) = f
        .runner
        .folder_at_start(None, Some(&scope), seen.as_ref(), None)
        .await;
    assert_eq!(rule, FolderRule::Unknown);
    without_path.unwrap().remember(&mut seen);
    *daemon.answer.lock().unwrap() = Err(NoAnswer::Failed);
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&scope), seen.as_ref(), None)
            .await
            .0,
        FolderRule::Unknown
    );
    // This scope is a worker. Without an earlier path it keeps its own rules.
    *daemon.answer.lock().unwrap() = live(unstamped.clone());
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&scope), None, None)
            .await
            .0,
        FolderRule::NoRule
    );
    unstamped.kind = subc_protocol::scope::ScopeKind::Head;
    *daemon.answer.lock().unwrap() = live(unstamped);
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&scope), None, None)
            .await
            .0,
        FolderRule::Unknown
    );
    *daemon.answer.lock().unwrap() = Ok(Described {
        live: None,
        owner_synced: true,
        owner_configured: true,
        gone: false,
    });
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&scope), seen.as_ref(), None)
            .await
            .0,
        FolderRule::Ended
    );
    let asked = daemon.questions.load(Ordering::Relaxed);
    f.runner.set_follows_folder(false);
    assert_eq!(
        f.runner
            .folder_at_start(None, Some(&scope), seen.as_ref(), None)
            .await
            .0,
        FolderRule::NoRule
    );
    assert_eq!(daemon.questions.load(Ordering::Relaxed), asked);
}

#[tokio::test]
async fn follows_folder_same_send_id_replays_a_direct_refusal_after_the_folder_appears() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("project");
    let mut binding = owner();
    binding.set_folder(&path);
    service(&f, &binding);
    let params = send("used only with a new send id", "refused");
    let refused = f
        .call(&binding, "session.send", params.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, INVALID_PARAMS);
    assert_eq!(
        refused.detail,
        Some(json!(WorkdirMissingDetail::new(path.to_str().unwrap())))
    );
    let told = json!(refused);
    assert_eq!(told["detail"]["causes"][0]["code"], "folder_missing");
    assert_eq!(told["detail"]["causes"][0]["started"], "no");
    record_vector("direct-refusal.error.json", &told, dir.path());
    assert!(f
        .runner
        .session(&binding.session_ref().unwrap())
        .unwrap()
        .is_none());
    std::fs::create_dir(&path).unwrap();
    let replayed = f.call(&binding, "session.send", params).await.unwrap_err();
    assert_eq!(json!(replayed), told);
    f.call(
        &binding,
        "session.send",
        send("used only with a new send id", "fresh"),
    )
    .await
    .unwrap();
}

/// A chat that has run already, and whose folder went away. A message that waited for the
/// refusal would stand in the chat as sent, and only fail a moment later.
#[tokio::test]
async fn follows_folder_a_message_that_would_start_a_turn_is_refused_at_once() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("project");
    std::fs::create_dir(&path).unwrap();
    let mut route = owner();
    route.set_folder(&path);
    let reference = route.session_ref().unwrap();
    service(&f, &route);
    f.call(&route, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    std::fs::remove_dir(&path).unwrap();

    let offers = f.host.delivery_offers.load(Ordering::SeqCst);
    for (id, delivery) in [("plain", json!("queue")), ("order", json!(["idle_start"]))] {
        let params = json!({"prompt":"second", "send_id":id, "delivery":delivery});
        let refused = f.call(&route, "session.send", params).await.unwrap_err();
        assert_eq!(refused.code, INVALID_PARAMS, "{id}: {refused:?}");
        assert_eq!(json!(refused)["detail"]["path"], json!(path), "{id}");
    }
    assert_eq!(f.host.delivery_offers.load(Ordering::SeqCst), offers);
}

/// The owner knows no folder for a chat that had one, as after a restore, until the person has
/// chosen one.
#[tokio::test]
async fn follows_folder_a_queued_message_waits_until_the_folder_is_known() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(dir.path());
    let reference = route.session_ref().unwrap();
    let daemon = service(&f, &route);
    f.call(&route, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.host.answer(&f.host.only(), "first answer");
    f.observe(&reference).await;
    let offers = || f.host.delivery_offers.load(Ordering::SeqCst);
    let before = offers();

    let named = |stamp: &Binding| {
        *daemon.answer.lock().unwrap() = Ok(Described {
            live: stamp.stamp.clone(),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        });
    };
    let mut unknown = route.clone();
    unknown.stamp.as_mut().unwrap().scope_epoch += 1;
    unknown.stamp.as_mut().unwrap().workdir = None;
    named(&unknown);
    let direct = f
        .call(&unknown, "session.send", send("second", "direct"))
        .await
        .unwrap_err();
    assert_eq!(direct.code, "transient");
    let mut queued = send("third", "queued");
    queued["delivery"] = json!(["idle_start"]);
    let waits = f.call(&unknown, "session.send", queued).await.unwrap();
    assert_eq!(waits["state"], "pending", "{waits}");
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    assert_eq!(offers(), before);

    route.stamp.as_mut().unwrap().scope_epoch += 2;
    named(&route);
    f.call(&route, "session.head", json!({})).await.unwrap();
    for _ in 0..3 {
        f.observe(&reference).await;
    }
    assert_eq!(offers(), before + 1);
}

/// "Send now" holds the send gate while its look hands the message over. The rule once made that
/// look wait for the same gate, and the running turn took its next step without the message.
#[tokio::test]
async fn follows_folder_a_message_moved_into_the_running_turn_goes_out_before_the_answer() {
    let f = fixture();
    f.host.delivered_steers.store(true, Ordering::Relaxed);
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(dir.path());
    let reference = route.session_ref().unwrap();
    f.runner.daemon_upgrade.scopes.ask_through(Arc::new(Daemon {
        answer: Mutex::new(Ok(Described {
            live: route.stamp.clone(),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })),
        questions: AtomicUsize::new(0),
    }));
    f.call(&route, "session.send", send("starts the turn", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.call(&route, "session.send", send("waits its turn", "queued"))
        .await
        .unwrap();
    let offered = f.host.delivery_offers.load(Ordering::Relaxed);
    let now = json!({"send_id": "queued", "request_id": "now"});
    let answer = f.call(&route, "session.promote", now).await.unwrap();
    assert_eq!(answer["outcome"], "promoted", "{answer}");
    assert_eq!(
        f.host.delivery_offers.load(Ordering::Relaxed),
        offered + 1,
        "the running turn has the message"
    );
}

#[tokio::test]
async fn follows_folder_checks_queued_send_at_its_own_run_boundary_not_during_the_turn() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let dir = tempfile::tempdir().unwrap();
    let absent = dir.path().join("not-a-directory");
    std::fs::write(&absent, b"this is a file").unwrap();
    let mut route = owner();
    route.set_folder(dir.path());
    let reference = route.session_ref().unwrap();
    let daemon = Arc::new(Daemon {
        answer: Mutex::new(Ok(Described {
            live: route.stamp.clone(),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        })),
        questions: AtomicUsize::new(0),
    });
    f.runner.daemon_upgrade.scopes.ask_through(daemon.clone());
    f.call(
        &route,
        "session.send",
        send("starts the first run", "first"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    let host = session.host.unwrap();
    f.call(&route, "session.send", send("waits its turn", "queued"))
        .await
        .unwrap();
    route.set_folder(&absent);
    route.stamp.as_mut().unwrap().scope_epoch += 1;
    *daemon.answer.lock().unwrap() = Ok(Described {
        live: route.stamp.clone(),
        owner_synced: true,
        owner_configured: true,
        gone: false,
    });

    f.observe(&reference).await;
    assert_eq!(f.host.launches.lock().unwrap().len(), 1);
    assert_eq!(
        daemon.questions.load(Ordering::Relaxed),
        1,
        "only the first admission asks"
    );
    f.host.answer(&host.id.0, "first answer");
    for _ in 0..3 {
        f.observe(&reference).await;
    }
    let status = f
        .call(&route, "session.send_status", json!({"send_id": "queued"}))
        .await
        .unwrap();
    assert_eq!(status["state"], "not_delivered");
    assert_eq!(status["reason"], REASON_START_REFUSED);
    assert_eq!(status["causes"][0]["code"], "folder_missing", "{status}");
    let mut plain = status.clone();
    plain.as_object_mut().unwrap().remove("causes");
    assert!(!plain.to_string().contains(absent.to_str().unwrap()));
    for method in ["run.result", "run.status"] {
        let run = f
            .call(&route, method, json!({"run_id": status["run_id"]}))
            .await
            .unwrap();
        assert_eq!(run["error"]["class"], "permanent");
        assert_eq!(run["error"]["provider_code"], INVALID_PARAMS);
        let mut detail = run["error"]["detail"].clone();
        let causes = detail.as_object_mut().unwrap().remove("causes").unwrap();
        assert_eq!(causes, status["causes"]);
        assert_eq!(
            detail,
            json!(WorkdirMissingDetail::new(absent.to_str().unwrap()))
        );
        if method == "run.result" {
            record_vector("queued.run-result.reply.json", &run, dir.path());
        }
    }
    // Only answers that somebody asks for name the folder, never what is sent around.
    let run_id = status["run_id"].as_str().unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let run: Option<RunRecord> = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.run_state(run_id))
        .unwrap();
    let ended = json!({"event": "run_ended", "run_id": run_id, "state": "error"});
    let events = crate::runner::turn_events::notices(&session, &[ended], 1, 9001, |_| run.clone());
    let mut sent: Vec<String> = events.into_iter().map(|event| event.body).collect();
    assert_eq!(sent.len(), 1);
    sent.extend(
        f.runner
            .store
            .snapshot(&reference, |tx| {
                let mut query = tx.tx.prepare("SELECT body FROM harness_fact_outbox")?;
                let rows = query.query_map([], |row| row.get::<_, String>(0))?;
                rows.collect::<rusqlite::Result<Vec<_>>>()
            })
            .unwrap(),
    );
    for body in sent {
        assert!(!body.contains(absent.to_str().unwrap()), "{body}");
        assert!(!body.contains("folder_missing"), "{body}");
    }
    let head = f.call(&route, "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_error"]["provider_code"], INVALID_PARAMS);
    assert!(head["last_run_error"].get("detail").is_none());
    record_vector("queued.send-status.reply.json", &status, dir.path());
    record_vector("queued.session-head.reply.json", &head, dir.path());
    let mut subscription = f
        .runner
        .subscribe(
            &route,
            &json!({"from":
        cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
        )
        .await
        .unwrap();
    let frames = f.runner.poll_later(&mut subscription).await.unwrap();
    let ended = frames
        .iter()
        .find(|frame| {
            frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == status["run_id"]
        })
        .expect("the queued run ended in the session stream");
    assert!(!ended.to_string().contains(absent.to_str().unwrap()));
    record_vector("queued.run-finished.frame.json", ended, dir.path());
}

#[tokio::test]
async fn follows_folder_parked_chat_does_not_retry_the_missing_folder() {
    for (delivery, from_app) in [
        (json!("queue"), false),
        (json!(["idle_start"]), false),
        (json!(["steer", "idle_start"]), false),
        (json!(["idle_start"]), true),
    ] {
        let f = fixture();
        f.runner.set_follows_folder(true);
        let root = tempfile::tempdir().unwrap();
        let old = root.path().join("old");
        let new = root.path().join("new");
        std::fs::create_dir(&old).unwrap();
        let mut route = owner();
        route.set_folder(&old);
        let reference = route.session_ref().unwrap();
        let daemon = service(&f, &route);
        let mut first = send("first input", "first");
        if from_app {
            first["plan"] = crate::runner::tests::worker_plan();
            first["plan"]["senders"] = json!([{"module":"sender","idle_start":true}]);
        }
        f.call(&route, "session.send", first).await.unwrap();
        f.handover_finished(&reference).await;
        f.host.answer(&f.host.only(), "first answer");
        f.observe(&reference).await;
        let mut chat = f.runner.session(&reference).unwrap().unwrap();
        std::fs::rename(&old, &new).unwrap();
        f.runner
            .relaunch_failed(&reference, &mut chat, "project_root_missing", None)
            .unwrap();
        if from_app {
            // While the project is moving, the owner withdraws the folder.
            // The first app message can precede the owner's next read.
            let stamp = route.stamp.as_mut().unwrap();
            stamp.scope_epoch += 1;
            stamp.workdir = None;
            f.call(&route, "session.head", json!({})).await.unwrap();
        }
        route.set_folder(&new);
        route.stamp.as_mut().unwrap().scope_epoch += 1;
        *daemon.answer.lock().unwrap() = Ok(Described {
            live: route.stamp.clone(),
            owner_synced: true,
            owner_configured: true,
            gone: false,
        });
        let mut next = send("next input", "next");
        next["delivery"] = delivery.clone();
        let mut app = crate::runner::stand_in::binding_as("sender");
        app.identity.session.clone_from(&route.identity.session);
        app.stamp = None;
        let sender = if from_app { &app } else { &route };
        let response = f.call(sender, "session.send", next).await.unwrap();
        f.handover_finished(&reference).await;
        assert_eq!(
            f.host.delivery_offers.load(Ordering::SeqCst),
            2,
            "{delivery}: {response}"
        );
        let launches = f.host.launches.lock().unwrap();
        assert_eq!(launches.len(), 2, "{delivery}: {response}");
        assert_eq!(
            launches[1].project_root,
            new.to_str().unwrap(),
            "{delivery}: {response}"
        );
    }
}

#[tokio::test]
async fn follows_folder_starts_in_the_new_folder_even_while_the_old_one_exists() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let root = tempfile::tempdir().unwrap();
    let old = root.path().join("old");
    let new = root.path().join("new");
    std::fs::create_dir(&old).unwrap();
    std::fs::create_dir(&new).unwrap();
    let mut route = owner();
    route.set_folder(&old);
    let reference = route.session_ref().unwrap();
    service(&f, &route);
    let first_send = f
        .call(&route, "session.send", send("first input", "first"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    let first = f.runner.session(&reference).unwrap().unwrap();
    f.host
        .answer(&first.host.as_ref().unwrap().id.0, "first answer");
    f.observe(&reference).await;
    let ended = f
        .call(
            &route,
            "run.result",
            json!({"run_id": first_send["run_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(ended["state"], "completed", "{ended}");
    let params = json!({"from_ordinal": 1, "limit": 2});
    let before = f.call(&route, "session.head", json!({})).await.unwrap();
    let page_before = f
        .call(&route, "session.read", params.clone())
        .await
        .unwrap();

    route.set_folder(&new);
    route.stamp.as_mut().unwrap().scope_epoch += 1;
    f.call(&route, "session.head", json!({})).await.unwrap();
    assert_eq!(
        f.host.launches.lock().unwrap().len(),
        1,
        "a read does not change folders"
    );
    {
        let (placing, started) = tokio::sync::oneshot::channel();
        let (placed, resume) = tokio::sync::oneshot::channel();
        *f.host.pause_next_folder_placement.lock().unwrap() = Some((placing, resume));
        let sent = f.call(&route, "session.send", send("next input", "next"));
        tokio::pin!(sent);
        tokio::select! {
            sent = &mut sent => panic!("the send answered before the host was moved: {sent:?}"),
            reached = tokio::time::timeout(std::time::Duration::from_secs(2), started) => {
                reached.expect("the idle send reached the host placement").unwrap();
                let _lock = f.runner.try_lock(&reference).expect("placing files holds no chat lock");
                let record = f.runner.session(&reference).unwrap().unwrap();
                assert_eq!(record.project_root, old.to_str().unwrap(), "the record changes only after the file is in place");
                placed.send(()).unwrap();
            }
        }
        sent.await.unwrap();
    }
    f.handover_finished(&reference).await;
    let moved = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(moved.project_root, new.to_str().unwrap());
    assert_eq!(moved.lineage, first.lineage);
    assert_eq!(moved.incarnation, first.incarnation);
    assert_eq!(
        f.host.launches.lock().unwrap().last().unwrap().project_root,
        new.to_str().unwrap()
    );
    f.host.answer(&moved.host.unwrap().id.0, "next answer");
    f.observe(&reference).await;
    let after = f.call(&route, "session.head", json!({})).await.unwrap();
    let page_after = f.call(&route, "session.read", params).await.unwrap();
    assert_eq!(before["history_version"], after["history_version"]);
    assert!(after["last_ordinal"].as_u64().unwrap() > before["last_ordinal"].as_u64().unwrap());
    assert_eq!(page_before["messages"], page_after["messages"]);
    record_vector("moved.before.session-head.reply.json", &before, root.path());
    record_vector(
        "moved.before.session-read.reply.json",
        &page_before,
        root.path(),
    );
    record_vector("moved.after.session-head.reply.json", &after, root.path());
    record_vector(
        "moved.after.session-read.reply.json",
        &page_after,
        root.path(),
    );

    route.set_folder(&old);
    route.stamp.as_mut().unwrap().scope_epoch += 1;
    f.call(
        &route,
        "session.send",
        send("back to the first folder", "back"),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    assert_eq!(
        f.runner.session(&reference).unwrap().unwrap().project_root,
        old.to_str().unwrap()
    );
}

/// Agent Coordination sends the canonical path, and an older record can name a link to it.
#[cfg(unix)]
#[tokio::test]
async fn follows_folder_another_spelling_of_the_same_folder_moves_nothing() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let root = tempfile::tempdir().unwrap();
    let (real, link) = (root.path().join("real"), root.path().join("link"));
    std::fs::create_dir(&real).unwrap();
    std::os::unix::fs::symlink(&real, &link).unwrap();
    let mut route = owner();
    route.set_folder(&link);
    let reference = route.session_ref().unwrap();
    service(&f, &route);
    let sent = f.call(&route, "session.send", send("first input", "first"));
    let first_send = sent.await.unwrap();
    f.handover_finished(&reference).await;
    let first = f.runner.session(&reference).unwrap().unwrap();
    let native = first.host.as_ref().unwrap().id.0.clone();
    f.host.answer(&native, "first answer");
    f.observe(&reference).await;
    let run = json!({"run_id": first_send["run_id"]});
    let ended = f.call(&route, "run.result", run).await.unwrap();
    assert_eq!(ended["state"], "completed", "{ended}");

    route.set_folder(&real);
    route.stamp.as_mut().unwrap().scope_epoch += 1;
    let sent = f.call(&route, "session.send", send("next input", "next"));
    sent.await.unwrap();
    f.handover_finished(&reference).await;
    let next = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(next.project_root, link.to_str().unwrap());
    assert_eq!(next.host.unwrap().id.0, native);
    assert_eq!(
        f.host.launches.lock().unwrap().len(),
        1,
        "the program was started again for the same folder"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn follows_folder_requires_a_directory_the_process_can_open() {
    use std::{fs, os::unix::fs::PermissionsExt};
    let f = fixture();
    f.runner.set_follows_folder(true);
    let root = tempfile::tempdir().unwrap();
    let inaccessible = root.path().join("inaccessible");
    fs::create_dir(&inaccessible).unwrap();
    fs::set_permissions(&inaccessible, fs::Permissions::from_mode(0o000)).unwrap();
    let expected = if fs::read_dir(&inaccessible).is_err() {
        FolderRule::Missing(inaccessible.to_str().unwrap().into())
    } else {
        // A privileged process can open this directory despite its mode bits.
        FolderRule::Here(inaccessible.to_str().unwrap().into())
    };
    let mut route = owner();
    route.set_folder(&inaccessible);
    let scope = scope_of(route.stamp.as_ref().unwrap());
    let (answer, _) = f
        .runner
        .folder_at_start(None, Some(&scope), None, Some(&route))
        .await;
    fs::set_permissions(&inaccessible, fs::Permissions::from_mode(0o700)).unwrap();
    assert_eq!(answer, expected);
}

#[tokio::test]
async fn follows_folder_does_not_replace_the_host_while_its_turn_is_running() {
    let f = fixture();
    f.runner.set_follows_folder(true);
    let old = tempfile::tempdir().unwrap();
    let new = tempfile::tempdir().unwrap();
    let mut route = owner();
    route.set_folder(old.path());
    let reference = route.session_ref().unwrap();
    service(&f, &route);
    let sent = f
        .call(
            &route,
            "session.send",
            send("leave this turn active", "first"),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let _gate = f.runner.send_gate(&reference).await;
    let mut guard = Some(f.runner.lock(&reference).await);
    let session = f.runner.session(&reference).unwrap().unwrap();
    let run = f
        .runner
        .store
        .snapshot(&reference, |tx| {
            tx.run_state::<RunRecord>(sent["run_id"].as_str().unwrap())
        })
        .unwrap()
        .unwrap();
    assert_eq!(run.state, "active");
    route.set_folder(new.path());
    route.stamp.as_mut().unwrap().scope_epoch += 1;
    let checked = f
        .runner
        .prepare_workdir(&reference, &mut guard, Some(&route), &session, true)
        .await
        .unwrap();
    assert!(matches!(checked, FolderStart::Waiting));
    assert_eq!(
        f.runner.session(&reference).unwrap().unwrap().project_root,
        old.path().to_str().unwrap()
    );
}
