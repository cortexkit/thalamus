use super::*;
use crate::pi_hosted::rpc::tests::FakePi;
use thalamus_harness::{
    contract::{DeliveryClass, DeliveryOrigin},
    ledger::DeliveryCaller,
};

const KEY: &str = "pi-head-host-key";
const REFERENCE: &str = "pi-runner-session-ref";
const LAUNCH: &str = "launch-token";
const SESSION_FILE: &str = "/pi/sessions/head.jsonl";

struct Fixture {
    dir: tempfile::TempDir,
    ledger: SharedLedger,
    host: Arc<PiHeadHost>,
    session: SessionId,
    /// The stand-in Pi the session is bound to.
    pi: FakePi,
}
fn model() -> Model {
    Model {
        model: OpenModel {
            provider: "test".into(),
            id: "reported".into(),
        },
        context_window: 1000,
        max_output_tokens: Some(200),
    }
}
/// A session attached from a Pi the module started, bound to a stand-in for that Pi's
/// RPC pipe, once the stand-in has answered `get_state` (idle).
async fn fixture() -> Fixture {
    fixture_with_models(Vec::new()).await
}

async fn fixture_with_models(models: Vec<Value>) -> Fixture {
    let dir = tempfile::tempdir().unwrap();
    let (_, ledger) = crate::tests::open(&dir.path().join("store.db"));
    let host = Arc::new(PiHeadHost::new(ledger.clone()).unwrap());
    let session = SessionId("hosted-pi".into());
    host.attach(KEY, REFERENCE, session.clone(), model())
        .unwrap();
    let pi = FakePi::start();
    pi.state.lock().unwrap().models.extend(models);
    let _attach = host.host_pi(LAUNCH, PathBuf::from(SESSION_FILE), pi.rpc.clone());
    host.bind_launch(LAUNCH, KEY, &session, "/project").unwrap();
    pi.until_busy(Some(false)).await;
    Fixture {
        dir,
        ledger,
        host,
        session,
        pi,
    }
}

#[tokio::test]
async fn restart_survival_requires_a_recorded_held_pi_identity_not_just_a_registered_rpc() {
    let f = fixture().await;
    let file = PathBuf::from(SESSION_FILE);
    let content = crate::runner::store::harness_content::ContentLocator::Pi {
        file: file.clone(),
        session: f.session.0.clone(),
    };
    assert!(
        !f.host.restart_survives(Some(&content)),
        "a legacy RPC registration is not an OS holder"
    );
    let identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    let hash = launch_hash(LAUNCH);
    f.host
        .host_pi_hashed_identity(&hash, file, f.pi.rpc.clone(), Some(identity.clone()));
    assert!(f.host.restart_survives(Some(&content)));
    f.host.release_pi_hashed(&hash);
    assert_eq!(
        f.host.held_identity(Some(&content)),
        Some(identity),
        "a lost pipe must not erase the pending Stop's identity fence"
    );
}
/// A held Pi that exited no longer counts: once its process is proven gone, the session
/// no longer survives a restart on it and no identity is answered for it, whether it was
/// unbound first or not.
#[tokio::test]
async fn a_held_pi_that_exited_no_longer_counts_for_its_session() {
    let f = fixture().await;
    let file = PathBuf::from(SESSION_FILE);
    let content = crate::runner::store::harness_content::ContentLocator::Pi {
        file: file.clone(),
        session: f.session.0.clone(),
    };
    let mut exited = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let identity = thalamus_harness::process_identity::read_identity(exited.id())
        .unwrap()
        .unwrap();
    let hash = launch_hash(LAUNCH);
    f.host.host_pi_hashed_identity(
        &hash,
        file.clone(),
        f.pi.rpc.clone(),
        Some(identity.clone()),
    );
    assert!(f.host.restart_survives(Some(&content)));
    exited.kill().unwrap();
    exited.wait().unwrap();
    assert!(
        !f.host.restart_survives(Some(&content)),
        "a Pi that exited still counted as held"
    );
    assert_eq!(f.host.held_identity(Some(&content)), None);
    assert!(f.host.held_identities.lock().unwrap().get(&file).is_none());

    // Unbound once it is gone: the entry goes at the unbind itself.
    let mut gone = std::process::Command::new("sleep")
        .arg("30")
        .spawn()
        .unwrap();
    let identity = thalamus_harness::process_identity::read_identity(gone.id())
        .unwrap()
        .unwrap();
    f.host
        .host_pi_hashed_identity(&hash, file.clone(), f.pi.rpc.clone(), Some(identity));
    gone.kill().unwrap();
    gone.wait().unwrap();
    f.host.release_pi_hashed(&hash);
    assert!(f.host.held_identities.lock().unwrap().get(&file).is_none());
}

/// An identity read that fails proves nothing: the held Pi's entry is kept and answered.
#[test]
fn a_failed_identity_read_keeps_a_held_pi() {
    let identity = thalamus_harness::process_identity::read_identity(std::process::id())
        .unwrap()
        .unwrap();
    let file = PathBuf::from(SESSION_FILE);
    let mut held = BTreeMap::from([(file.clone(), identity.clone())]);
    let failed = |_| {
        Err(thalamus_harness::process_identity::IdentityError::InvalidRecord("unreadable".into()))
    };
    assert_eq!(live_held_identity(&mut held, &file, failed), Some(identity));
    assert_eq!(held.len(), 1);
    assert_eq!(live_held_identity(&mut held, &file, |_| Ok(None)), None);
    assert!(held.is_empty());
}

fn request(session: &SessionId, id: &str) -> DeliveryRequest {
    DeliveryRequest {
        delivery_id: DeliveryId(id.into()),
        session: session.clone(),
        class: DeliveryClass::Steer,
        origin: DeliveryOrigin::Person,
        text: format!("exact text for {id}\0\n"),
        text_sha256: None,
        template: None,
        caller: DeliveryCaller::Core,
        hold_limit: None,
        model: None,
    }
}
/// A delivery that starts a run under `provider`/`model`, at `variant`.
fn starting(session: &SessionId, id: &str, model: &str, variant: Option<&str>) -> DeliveryRequest {
    DeliveryRequest {
        class: DeliveryClass::Queue,
        model: Some(RunModel {
            provider: "test".into(),
            model: model.into(),
            variant: variant.map(str::to_owned),
        }),
        ..request(session, id)
    }
}
fn receipt(f: &Fixture, id: &str) -> Receipt {
    f.ledger
        .lock()
        .unwrap()
        .record(&DeliveryId(id.into()))
        .unwrap()
        .unwrap()
}
/// The Pi user-message entry `id` holding `text`, as Pi writes it.
fn user_entry(id: &str, text: &str) -> Value {
    json!({"type": "message", "id": id, "parentId": null, "timestamp": "2026-11-10T00:00:00.000Z",
        "message": {"role": "user", "content": [{"type": "text", "text": text}], "timestamp": 1}})
}
/// The messages the stand-in Pi was given, as `(command, text)`, in order.
fn given(f: &Fixture) -> Vec<(String, String)> {
    f.pi.commands
        .lock()
        .unwrap()
        .iter()
        .filter(|command| command["type"] == "prompt" || command["type"] == "steer")
        .map(|command| {
            (
                command["type"].as_str().unwrap().to_owned(),
                command["message"].as_str().unwrap().to_owned(),
            )
        })
        .collect()
}
async fn until_given(f: &Fixture, count: usize) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while given(f).len() < count {
        assert!(tokio::time::Instant::now() < deadline, "{:?}", given(f));
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}
/// Wait until the task giving Pi the newest delivery let go of the session.
async fn until_handed(f: &Fixture) {
    let handing = f.host.attached.lock().unwrap()[KEY].handing.clone();
    let _ = handing.turn(None, "").await;
}

thread_local! {
    /// How many delivery receipts the adopted handoffs' recovery read on this thread
    /// ([`PiHeadHost::recover_handed`]), for the test that their cost follows the journal
    /// tail rather than the session's history.
    pub(crate) static RECEIPTS_READ: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

impl PiHeadHost {
    /// The RPC pipe of the Pi session `key` is bound to, for tests that drive Pi past
    /// the module, as the extension does when it aborts a turn.
    #[cfg(any(unix, windows))]
    pub(crate) fn rpc_of(&self, key: &str) -> Option<Arc<PiRpc>> {
        self.attached
            .lock()
            .unwrap()
            .get(key)
            .and_then(Attached::rpc)
    }
}

/// The ledger records a delivery as handed over before anything of its prompt is written
/// to Pi: held at the module just before the write, the receipt already reads
/// `handed_to_host` while Pi has been given nothing; and a delivery refused before it is
/// recorded leaves no receipt and gives Pi nothing. The runner relies on this order: a
/// hand-over refused with no receipt provably left nothing outside the module, so it
/// may hand the prompt over again.
#[tokio::test]
async fn the_ledger_records_a_delivery_before_its_prompt_is_written_to_pi() {
    let f = fixture().await;
    let refused = f
        .host
        .deliver("another-key", request(&f.session, "refused"))
        .await;
    assert!(refused.is_err(), "{refused:?}");
    assert!(f
        .ledger
        .lock()
        .unwrap()
        .record(&DeliveryId("refused".into()))
        .unwrap()
        .is_none());
    let gate = f.host.hold_handoffs_for_test();
    let queued = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "one")
    };
    let handed = f.host.deliver(KEY, queued.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    assert_eq!(receipt(&f, "one").state, ReceiptState::HandedToHost);
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert!(given(&f).is_empty(), "{:?}", given(&f));
    gate.close();
    until_given(&f, 1).await;
    assert_eq!(given(&f), [("prompt".to_owned(), queued.text.clone())]);
}

/// A message that comes while the module looks at what Pi still holds isn't given to Pi, and
/// the session is told when the look ends, so that the message goes out without the runner's
/// next pass.
#[tokio::test]
async fn a_message_that_met_a_look_at_pi_goes_out_when_the_look_ends() {
    let f = fixture().await;
    let told = Arc::new(tokio::sync::Notify::new());
    let tell = told.clone();
    f.host
        .set_state_listener(Arc::new(move |_: &str| tell.notify_one()));
    let handing = f.host.attached.lock().unwrap()[KEY].handing.clone();
    let look = handing.try_turn(f.host.state_listener(), KEY).unwrap();
    let queued = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "one")
    };
    let met = f.host.deliver(KEY, queued.clone()).await.unwrap();
    assert_eq!(met.state, ReceiptState::Accepted);
    drop(look);
    tokio::time::timeout(std::time::Duration::from_secs(5), told.notified())
        .await
        .expect("nobody was told that the look ended");
    let handed = f.host.deliver(KEY, queued.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    until_given(&f, 1).await;
    assert_eq!(given(&f), [("prompt".to_owned(), queued.text.clone())]);
}

/// A delivery that starts a run goes to an idle Pi as a `prompt` with its exact text,
/// handed before Pi is asked, and lands once Pi's journal holds it, under the entry's id.
#[tokio::test]
async fn a_delivery_goes_to_pi_over_rpc_and_lands_when_pi_stores_it() {
    let f = fixture().await;
    let queued = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "one")
    };
    let handed = f.host.deliver(KEY, queued.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    until_given(&f, 1).await;
    assert_eq!(given(&f), [("prompt".to_owned(), queued.text.clone())]);
    // An entry the runner already held, or one that isn't a user message, lands nothing.
    let reply = json!({"type": "message", "id": "r1", "parentId": null,
        "message": {"role": "assistant", "content": []}});
    assert!(!f.host.land_stored(KEY, &f.session, &[reply]).unwrap());
    assert!(f
        .host
        .land_stored(KEY, &f.session, &[user_entry("e1", &queued.text)])
        .unwrap());
    let landed = receipt(&f, "one");
    assert!(
        matches!(landed.state, ReceiptState::Landed { .. }),
        "{landed:?}"
    );
    assert_eq!(landed.host_metadata.unwrap().message_id.0, "e1");
}

/// A surviving old holder cannot supply the new zero-write marker. Its unmarked
/// answer is not upgraded to proof: losing the pipe still settles the receipt unknown.
#[tokio::test]
async fn an_old_holders_unmarked_zero_write_stays_unknown() {
    let f = fixture().await;
    f.pi.zero_write_marker
        .store(false, std::sync::atomic::Ordering::SeqCst);
    f.pi.not_written
        .store(1, std::sync::atomic::Ordering::SeqCst);
    let queued = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "old-holder")
    };
    f.host.deliver(KEY, queued.clone()).await.unwrap();
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while f.pi.not_written.load(std::sync::atomic::Ordering::SeqCst) != 0 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    assert_eq!(receipt(&f, "old-holder").state, ReceiptState::HandedToHost);
    f.pi.rpc.end_calls_for_test();
    until_handed(&f).await;
    f.host.release_pi(LAUNCH);
    assert_eq!(
        receipt(&f, "old-holder").state,
        ReceiptState::OutcomeUnknown
    );
    assert!(receipt(&f, "old-holder").not_forwarded.is_none());
    assert!(given(&f).is_empty());
}

/// Text Pi would run as one of its commands (it starts with `/`), or text that starts with
/// the mark itself, goes to Pi with one mark in front, and lands as the entry Pi stores
/// with it. Taking one mark off a stored entry gives back the text sent.
#[tokio::test]
async fn a_message_pi_would_take_for_a_command_goes_with_the_mark_and_lands() {
    let f = fixture().await;
    let sent = "/model other-model, then read the notes";
    let queued = DeliveryRequest {
        class: DeliveryClass::Queue,
        text: sent.into(),
        ..request(&f.session, "slash")
    };
    f.host.deliver(KEY, queued).await.unwrap();
    until_given(&f, 1).await;
    let marked = format!("{MARK}{sent}");
    assert_eq!(given(&f), [("prompt".to_owned(), marked.clone())]);
    let mut stored = user_entry("e1", &marked);
    assert!(f
        .host
        .land_stored(KEY, &f.session, std::slice::from_ref(&stored))
        .unwrap());
    assert!(unmark_entry(&mut stored));
    assert_eq!(stored["message"]["content"][0]["text"], sent);
    for (text, given) in [
        ("plain", "plain".to_owned()),
        ("/x", format!("{MARK}/x")),
        ("\u{E000}x", format!("{MARK}{MARK}x")),
        ("a /x", "a /x".to_owned()),
    ] {
        assert_eq!(to_pi(text), given, "{text:?}");
        let mut entry = user_entry("e", &given);
        unmark_entry(&mut entry);
        assert_eq!(entry["message"]["content"][0]["text"], text, "{text:?}");
    }
    // Only a user message's first text loses a mark.
    let mut reply = json!({"type": "message", "id": "r", "message": {"role": "assistant",
        "content": [{"type": "text", "text": format!("{MARK}/x")}]}});
    assert!(!unmark_entry(&mut reply));
}

/// A steer goes to a running turn as a `steer`. One for a Pi that runs no turn stays
/// accepted, for the runner to take back, and is never given to Pi.
#[tokio::test]
async fn a_steer_goes_to_a_running_turn_and_never_to_an_idle_pi() {
    let f = fixture().await;
    let idle = f
        .host
        .deliver(KEY, request(&f.session, "late"))
        .await
        .unwrap();
    assert_eq!(idle.state, ReceiptState::Accepted);
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let steer = request(&f.session, "joins");
    let handed = f.host.deliver(KEY, steer.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    until_given(&f, 1).await;
    assert_eq!(given(&f), [("steer".to_owned(), steer.text)]);
}

/// A steer left accepted after its run ended doesn't hold up a later run: the runner
/// takes it back, and the next run's model switch and prompt go out. (A steer the
/// extension never claimed while Pi was idle once held every later run's switch.)
#[tokio::test]
async fn a_steer_whose_run_ended_does_not_hold_a_later_run() {
    let f = fixture().await;
    f.host
        .deliver(KEY, request(&f.session, "late-steer"))
        .await
        .unwrap();
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &DeliveryId("late-steer".into()),
            ReceiptState::NotSent {
                reason: NotSentReason::RecheckUnavailable,
            },
            crate::now(),
        )
        .unwrap();
    let next = starting(&f.session, "next", "other-model", None);
    let handed = f.host.deliver(KEY, next.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    until_given(&f, 1).await;
    assert_eq!(given(&f), [("prompt".to_owned(), next.text)]);
    assert!(f.pi.kinds().contains(&"set_model".to_owned()));
}

/// Deliveries reach Pi one at a time: a second one waits, accepted, while Pi hasn't
/// stored the first, and each lands as the user message Pi stored in that order.
#[tokio::test]
async fn deliveries_go_one_at_a_time_and_land_in_the_order_given() {
    let f = fixture().await;
    let queued = |id: &str| DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, id)
    };
    f.host.deliver(KEY, queued("first")).await.unwrap();
    until_given(&f, 1).await;
    until_handed(&f).await;
    let waiting = f.host.deliver(KEY, queued("second")).await.unwrap();
    assert_eq!(waiting.state, ReceiptState::Accepted);
    assert_eq!(
        given(&f).len(),
        1,
        "a second message went to Pi before it stored the first"
    );
    // A user message that isn't the delivery given longest ago lands nothing.
    assert!(!f
        .host
        .land_stored(KEY, &f.session, &[user_entry("stray", "typed by someone")])
        .unwrap());
    assert!(f
        .host
        .land_stored(KEY, &f.session, &[user_entry("e1", &queued("first").text)])
        .unwrap());
    // Pi stored the first (the pipe counts the message Pi stored), so the second goes.
    f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": []}}));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while f.pi.rpc.stored() == 0 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    let handed = f.host.deliver(KEY, queued("second")).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    until_given(&f, 2).await;
    assert!(f
        .host
        .land_stored(KEY, &f.session, &[user_entry("e2", &queued("second").text)])
        .unwrap());
    assert_eq!(
        receipt(&f, "second").host_metadata.unwrap().message_id.0,
        "e2"
    );
}

/// A message sent with photos lands under the text Pi stores for it: Pi follows the text
/// with a note for each image it resized. And a message Pi stored that isn't the delivery
/// expected keeps no later delivery from landing.
#[tokio::test]
async fn a_photo_note_or_an_unmatched_message_holds_up_no_landing() {
    let f = fixture().await;
    let queued = |id: &str| DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, id)
    };
    // Pi stored one more user message, as its pipe counts them, so the next one may go.
    let stored = |count: u64| {
        f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": []}}));
        let pi = &f.pi;
        async move {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
            while pi.rpc.stored() < count {
                assert!(tokio::time::Instant::now() < deadline);
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
            }
        }
    };
    f.host.deliver(KEY, queued("photo")).await.unwrap();
    until_given(&f, 1).await;
    until_handed(&f).await;
    let noted = format!(
        "{}\n\n[Image: original 2052x525, displayed at 2000x512. Multiply coordinates by 1.03 to map to original image.]",
        queued("photo").text
    );
    assert!(f
        .host
        .land_stored(KEY, &f.session, &[user_entry("e1", &noted)])
        .unwrap());
    assert_eq!(
        receipt(&f, "photo").host_metadata.unwrap().message_id.0,
        "e1"
    );
    stored(1).await;

    let missed = f.host.deliver(KEY, queued("missed")).await.unwrap();
    assert_eq!(missed.state, ReceiptState::HandedToHost);
    until_given(&f, 2).await;
    assert!(!f
        .host
        .land_stored(KEY, &f.session, &[user_entry("e2", "not what was given")])
        .unwrap());
    stored(2).await;
    let after = f.host.deliver(KEY, queued("after")).await.unwrap();
    assert_eq!(after.state, ReceiptState::HandedToHost);
    until_given(&f, 3).await;
    assert!(f
        .host
        .land_stored(KEY, &f.session, &[user_entry("e3", &queued("after").text)])
        .unwrap());
    assert_eq!(
        receipt(&f, "after").host_metadata.unwrap().message_id.0,
        "e3"
    );
    assert_eq!(receipt(&f, "missed").state, ReceiptState::HandedToHost);
}

/// A landing whose receipt the ledger fails to write keeps its delivery handed, and the
/// intake that read the entry is refused, so nothing past the landing is stored. When the
/// entry is read again it lands under its own id, once.
#[tokio::test]
async fn a_landing_the_ledger_fails_to_record_lands_when_the_entry_is_read_again() {
    let f = fixture().await;
    let queued = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "first")
    };
    f.host.deliver(KEY, queued.clone()).await.unwrap();
    until_given(&f, 1).await;
    until_handed(&f).await;
    let store = rusqlite::Connection::open(f.dir.path().join("store.db")).unwrap();
    store
        .execute_batch(
            "CREATE TRIGGER refuse_landing BEFORE UPDATE ON harness_delivery
             BEGIN SELECT RAISE(ABORT, 'injected landing failure'); END;",
        )
        .unwrap();
    let entry = user_entry("e1", &queued.text);
    let refused = f
        .host
        .land_stored(KEY, &f.session, std::slice::from_ref(&entry));
    assert!(
        refused.is_err(),
        "an unrecorded landing was answered {refused:?}"
    );
    assert_eq!(receipt(&f, "first").state, ReceiptState::HandedToHost);
    store.execute_batch("DROP TRIGGER refuse_landing").unwrap();
    assert!(f
        .host
        .land_stored(KEY, &f.session, std::slice::from_ref(&entry))
        .unwrap());
    let landed = receipt(&f, "first");
    assert!(
        matches!(landed.state, ReceiptState::Landed { .. }),
        "{landed:?}"
    );
    assert_eq!(landed.host_metadata.unwrap().message_id.0, "e1");
    assert!(
        !f.host.land_stored(KEY, &f.session, &[entry]).unwrap(),
        "the same entry landed a delivery again"
    );
}

/// A delivery the runner withdrew before it was given to Pi never reaches Pi.
#[tokio::test]
async fn a_withdrawn_delivery_never_reaches_pi() {
    let f = fixture().await;
    let gone = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "gone")
    };
    f.host.prepare_ids(KEY, gone.clone()).await.unwrap();
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &gone.delivery_id,
            ReceiptState::NotSent {
                reason: NotSentReason::NoLongerCurrent,
            },
            crate::now(),
        )
        .unwrap();
    let answer = f.host.deliver(KEY, gone).await.unwrap();
    assert!(matches!(answer.state, ReceiptState::NotSent { .. }));
    tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    assert!(given(&f).is_empty());
}

/// A runner launch never starts a Pi here: a relaunch resumes the session's attached Pi, and
/// without one it is refused for good, so restart recovery parks the session instead of
/// retrying a launch that can't happen while every operation on it waits. This fixture
/// hosts no on-demand Pi sessions, so the refusal names that.
#[tokio::test]
async fn launch_resumes_an_attached_pi_and_refuses_a_detached_one() {
    let f = fixture().await;
    let launch = Launch {
        session_ref: KEY.into(),
        project_root: f.dir.path().to_string_lossy().into_owned(),
        model: None,
        variant: None,
        bootstrap: Default::default(),
        selections: Default::default(),
        scope: None,
        native_id: None,
        open_id: uuid::Uuid::new_v4(),
        no_tools: false,
        submit: None,
        agent: None,
        host_text_rules: None,
        private_host_paths: None,
        open_surface: None,
        server: None,
        owner_session: None,
        owner_principal: None,
    };
    let resumed = f.host.launch(KEY, &launch, None).await.unwrap();
    assert_eq!(resumed.session.id, f.session);
    assert!(resumed.registrations.is_empty());
    let refusal = f
        .host
        .launch("runner:detached:1", &launch, None)
        .await
        .unwrap_err();
    assert_eq!(refusal["ok"], false);
    assert_eq!(refusal["error"], "pi_sessions_not_configured");
    assert!(crate::runner::recovery_refusal_is_permanent(&refusal));
}

#[tokio::test]
async fn stop_and_delete_detach_without_writing_the_pi_session_file() {
    let f = fixture().await;
    let file = f.dir.path().join("pi-session.jsonl");
    let original = b"{\"type\":\"session\",\"id\":\"person-started-pi\"}\nunfinished\0";
    std::fs::write(&file, original).unwrap();
    f.host
        .deliver(KEY, request(&f.session, "retained"))
        .await
        .unwrap();
    f.host.stop(KEY, &f.session).await.unwrap();
    assert_eq!(std::fs::read(&file).unwrap(), original);
    assert_eq!(
        f.host.state(KEY, &f.session).await,
        Err(ReadError::SessionGone)
    );
    assert_eq!(
        f.host.deliver(KEY, request(&f.session, "detached")).await,
        Err(DeliverError::SessionGone)
    );
    f.host
        .attach(KEY, REFERENCE, f.session.clone(), model())
        .unwrap();
    assert_eq!(receipt(&f, "retained").state, ReceiptState::Accepted);
    assert!(f.host.delete(KEY, &f.session).await);
    assert_eq!(std::fs::read(&file).unwrap(), original);
    assert_eq!(
        f.host.interrupt(KEY, &f.session).await,
        Err(InterruptError::SessionGone)
    );
    f.host.stop(KEY, &f.session).await.unwrap();
    assert!(f.host.delete(KEY, &f.session).await);
}

#[tokio::test]
async fn state_comes_from_pis_rpc_pipe_and_limits_from_the_attach_or_pi() {
    let f = fixture().await;
    let heard = Arc::new(Mutex::new(Vec::<String>::new()));
    let log = heard.clone();
    f.host.set_state_listener(Arc::new(move |reference: &str| {
        log.lock().unwrap().push(reference.to_owned());
    }));
    // Bound again, so the pipe tells the new listener.
    f.host
        .bind_launch(LAUNCH, KEY, &f.session, "/project")
        .unwrap();
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap(),
        (HostState::Idle, None)
    );
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Busy
    );
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Idle
    );
    assert_eq!(*heard.lock().unwrap(), [REFERENCE, REFERENCE]);
    // Another session's state is never read through this one.
    assert_eq!(
        f.host.state(KEY, &SessionId("other".into())).await,
        Err(ReadError::SessionGone)
    );

    // The attach's model's limits are the extension's; another model's are Pi's.
    assert_eq!(
        f.host
            .model_limits(KEY, &f.session, &model().model)
            .await
            .unwrap(),
        Some((1000, Some(200)))
    );
    let listed = OpenModel {
        provider: "test".into(),
        id: "other-model".into(),
    };
    assert_eq!(
        f.host.model_limits(KEY, &f.session, &listed).await.unwrap(),
        Some((4000, Some(300)))
    );
    let unlisted = OpenModel {
        provider: "test".into(),
        id: "not-listed".into(),
    };
    assert_eq!(
        f.host
            .model_limits(KEY, &f.session, &unlisted)
            .await
            .unwrap(),
        None
    );

    // Once its Pi is gone, the session's state is unknown until a Pi attaches again.
    f.host.release_pi(LAUNCH);
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Unknown
    );
    assert_eq!(heard.lock().unwrap().len(), 3);
    assert_eq!(
        f.host.interrupt(KEY, &f.session).await,
        Err(InterruptError::TransportUnavailable)
    );
}

/// Stop aborts the turn but preserves untaken steers for the runner's successor run.
#[tokio::test]
async fn a_stop_preserves_what_pi_never_took_into_the_cancelled_turn() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let stored = request(&f.session, "stored");
    f.host.deliver(KEY, stored.clone()).await.unwrap();
    until_handed(&f).await;
    // Pi takes it into the turn and stores it.
    f.pi.state.lock().unwrap().queued.clear();
    f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": "stored"}}));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while f.pi.rpc.stored() != 1 {
        assert!(tokio::time::Instant::now() < deadline);
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    f.host
        .deliver(KEY, request(&f.session, "queued"))
        .await
        .unwrap();
    until_handed(&f).await;
    f.host.interrupt(KEY, &f.session).await.unwrap();
    assert_eq!(f.pi.kinds(), ["get_state", "steer", "steer", "abort"]);
    assert_eq!(
        f.host.state(KEY, &f.session).await.unwrap().0,
        HostState::Idle
    );
    assert_eq!(receipt(&f, "stored").state, ReceiptState::HandedToHost);
    assert_eq!(receipt(&f, "queued").state, ReceiptState::HandedToHost);
    // The stored one lands as usual; a second stop still preserves the untaken steer.
    assert!(f
        .host
        .land_stored(KEY, &f.session, &[user_entry("entry-1", &stored.text)])
        .unwrap());
    f.host.interrupt(KEY, &f.session).await.unwrap();
    assert!(matches!(
        receipt(&f, "stored").state,
        ReceiptState::Landed { .. }
    ));
}

/// Pi answers `abort` only once the turn it stops has settled, and that answer can come
/// well after Pi is idle again. A run-starting delivery offered in between waits while a
/// steer handed before the stop may still be in Pi's queue. Once the stop is recorded,
/// the steer remains reserved for its successor run, ahead of ordinary prompts.
#[tokio::test]
async fn a_late_abort_answer_holds_the_next_run_until_the_stop_is_recorded() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "queued"))
        .await
        .unwrap();
    until_handed(&f).await;
    let next = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "next")
    };
    f.pi.state.lock().unwrap().hold = Some("abort");
    let stop = f.host.interrupt(KEY, &f.session);
    let meanwhile = async {
        // Pi settles at once, but its answer to `abort` is held back.
        f.pi.until_busy(Some(false)).await;
        let waiting = f.host.deliver(KEY, next.clone()).await.unwrap();
        assert_eq!(waiting.state, ReceiptState::Accepted);
        f.pi.release_held().await;
    };
    let (stopped, ()) = tokio::join!(stop, meanwhile);
    stopped.unwrap();
    assert_eq!(f.pi.kinds(), ["get_state", "steer", "abort"]);
    assert_eq!(receipt(&f, "queued").state, ReceiptState::HandedToHost);
    // Another prompt must wait for the runner to give the held steer its own run.
    let handed = f.host.deliver(KEY, next.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::Accepted);
}

/// Waits until `id`'s receipt is `state`.
async fn until_receipt(f: &Fixture, id: &str, state: ReceiptState) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while receipt(f, id).state != state {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{id} is {:?}, not {state:?}",
            receipt(f, id).state
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

const WITHDRAWN: ReceiptState = ReceiptState::NotSent {
    reason: NotSentReason::WithdrawnByInterrupt,
};

/// Pi keeps a queued steer through an abort it didn't get from the module, such as the
/// extension aborting a turn whose model step it refused: the steer would run only with
/// some later run, and no run starts while it waits to be stored. Once Pi settles
/// aborted, its queue is cleared and the steer recorded as not delivered.
#[tokio::test]
async fn an_aborted_turn_clears_a_steer_pi_kept_queued() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "steer"))
        .await
        .unwrap();
    until_handed(&f).await;
    f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
    until_receipt(&f, "steer", WITHDRAWN).await;
    assert_eq!(f.pi.kinds(), ["get_state", "steer", "clear_queue"]);
    assert!(f.pi.state.lock().unwrap().queued.is_empty());
    // A turn that ends as usual leaves Pi's queue alone.
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(f.pi.kinds(), ["get_state", "steer", "clear_queue"]);
}

/// After an aborted turn a steer is cleared only when Pi lists it among the messages the
/// clear removed: one Pi doesn't list was no longer in its queue, and stays handed.
#[tokio::test]
async fn an_aborted_turn_clears_only_a_steer_pi_lists() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "unlisted"))
        .await
        .unwrap();
    until_handed(&f).await;
    // Pi took it out of its queue on its own.
    f.pi.state.lock().unwrap().queued.clear();
    f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
    while !f.pi.kinds().iter().any(|kind| kind == "clear_queue") {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no clear followed the abort"
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    assert_eq!(receipt(&f, "unlisted").state, ReceiptState::HandedToHost);
}

/// A steer given to Pi while Stop is aborting the turn stays in Pi's queue for a
/// successor run, just like a steer already queued before Stop.
#[tokio::test]
async fn a_steer_queued_while_a_stop_aborts_the_turn_is_preserved_after_it() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let steer = request(&f.session, "late");
    {
        let mut state = f.pi.state.lock().unwrap();
        // Pi takes its time to end the turn: it settles only when the test says so.
        state.streaming = false;
        state.hold = Some("abort");
    }
    let stop = f.host.interrupt(KEY, &f.session);
    let meanwhile = async {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while !f.pi.kinds().iter().any(|kind| kind == "abort") {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
        let handed = f.host.deliver(KEY, steer.clone()).await.unwrap();
        assert_eq!(handed.state, ReceiptState::HandedToHost);
        until_handed(&f).await;
        f.pi.emit(json!({"type": "agent_settled", "aborted": true}));
        f.pi.release_held().await;
    };
    let (stopped, ()) = tokio::join!(stop, meanwhile);
    stopped.unwrap();
    assert_eq!(receipt(&f, "late").state, ReceiptState::HandedToHost);
    assert_eq!(f.pi.kinds(), ["get_state", "abort", "steer"]);
}

/// A delivery handed to a Pi that exits or is stopped before it lands can't be judged
/// by the Pi started next, which never heard of it, and no landing for it can come: its
/// outcome is unknown, so it no longer holds back the session's message starts.
#[tokio::test]
async fn a_delivery_handed_to_a_pi_that_goes_away_has_an_unknown_outcome() {
    let f = fixture().await;
    let queued = |id: &str| DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, id)
    };
    f.host.deliver(KEY, queued("gone")).await.unwrap();
    until_handed(&f).await;
    f.host.release_pi(LAUNCH);
    assert_eq!(receipt(&f, "gone").state, ReceiptState::OutcomeUnknown);
}

#[tokio::test]
async fn a_second_launch_cannot_replace_a_live_pis_binding() {
    let f = fixture().await;
    f.host.release_pi(LAUNCH);
    let _first = f
        .host
        .host_pi("first", PathBuf::from(SESSION_FILE), f.pi.rpc.clone());
    f.host
        .bind_launch("first", KEY, &f.session, "/project")
        .unwrap();
    f.host
        .deliver(
            KEY,
            DeliveryRequest {
                class: DeliveryClass::Queue,
                ..request(&f.session, "in-flight")
            },
        )
        .await
        .unwrap();
    until_handed(&f).await;
    let second = FakePi::start();
    let _second = f
        .host
        .host_pi("second", PathBuf::from(SESSION_FILE), second.rpc.clone());
    assert_eq!(
        f.host.bind_launch("second", KEY, &f.session, "/project"),
        Err(SESSION_BOUND)
    );
    assert!(f.host.bound_to(&f.session.0, &launch_hash("first")));
    assert_eq!(receipt(&f, "in-flight").state, ReceiptState::HandedToHost);
    f.host.release_pi("first");
    f.host
        .bind_launch("second", KEY, &f.session, "/project")
        .unwrap();
    assert_eq!(receipt(&f, "in-flight").state, ReceiptState::OutcomeUnknown);
}

/// At a stop that keeps the hosts, this module instance lets its Pi go: the Pi keeps
/// running under its holder, and the next module instance adopts it. A delivery already
/// handed to that Pi stays handed, since Pi may still store it and the next instance can
/// land it when its journal entries arrive.
#[tokio::test]
async fn a_delivery_handed_to_a_pi_let_go_for_the_next_instance_stays_handed() {
    let f = fixture().await;
    f.host
        .deliver(
            KEY,
            DeliveryRequest {
                class: DeliveryClass::Queue,
                ..request(&f.session, "kept")
            },
        )
        .await
        .unwrap();
    until_handed(&f).await;
    f.host.let_go_pi_hashed(&launch_hash(LAUNCH));
    assert_eq!(receipt(&f, "kept").state, ReceiptState::HandedToHost);
}

/// A run-starting delivery has Pi run its run's model before it goes out: `set_model`
/// for another model, `set_thinking_level` for a variant (then `get_state`, which says
/// the level Pi runs), and for a run with no variant the level a fresh session would
/// start the model at (`set_thinking_level` to Pi's own default, then `set_model`, which
/// applies the level Pi's settings give the model; a switch to another model comes
/// first, so the level is clamped to that model) unless Pi is known to run it already;
/// nothing when Pi runs all of it already.
#[tokio::test]
async fn a_runs_model_is_switched_to_before_its_delivery_goes_out() {
    let f = fixture().await;
    let commands = |from: usize| -> Vec<Value> {
        f.pi.commands.lock().unwrap()[from..]
            .iter()
            .filter(|command| command["type"] != "get_available_models")
            .map(|command| {
                let mut command = command.clone();
                command.as_object_mut().unwrap().remove("id");
                command
            })
            .collect()
    };
    let set_model = |id: &str| json!({"type": "set_model", "provider": "test", "modelId": id});
    let level = |level: &str| json!({"type": "set_thinking_level", "level": level});
    let steps = [
        (
            "other",
            "other-model",
            None,
            vec![
                set_model("other-model"),
                level("medium"),
                set_model("other-model"),
            ],
        ),
        ("again", "other-model", None, vec![]),
        (
            "high",
            "pi-model",
            Some("high"),
            vec![
                set_model("pi-model"),
                level("high"),
                json!({"type": "get_state"}),
            ],
        ),
        ("same", "pi-model", Some("high"), vec![]),
        // The model lists call it `none`.
        (
            "without",
            "pi-model",
            Some("none"),
            vec![level("off"), json!({"type": "get_state"})],
        ),
        ("still without", "pi-model", Some("none"), vec![]),
        (
            "default",
            "pi-model",
            None,
            vec![level("medium"), set_model("pi-model")],
        ),
    ];
    for (stored, (id, model, variant, expected)) in steps.into_iter().enumerate() {
        let from = f.pi.commands.lock().unwrap().len();
        let delivered = f
            .host
            .deliver(KEY, starting(&f.session, id, model, variant))
            .await
            .unwrap();
        assert_eq!(
            delivered.state,
            ReceiptState::HandedToHost,
            "{id} didn't go out"
        );
        until_handed(&f).await;
        let mut switched = commands(from);
        assert_eq!(
            switched.pop().map(|command| command["type"].clone()),
            Some(json!("prompt")),
            "{id}"
        );
        assert_eq!(switched, expected, "{id}");
        assert_eq!(
            f.pi.state.lock().unwrap().level,
            match variant {
                None => "medium",
                Some("none") => "off",
                Some(level) => level,
            },
            "{id}"
        );
        // Pi stores it before the next one may switch.
        f.pi.emit(json!({"type": "message_end", "message": {"role": "user", "content": id}}));
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(5);
        while f.pi.rpc.stored() <= stored as u64 {
            assert!(tokio::time::Instant::now() < deadline);
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    }
}

/// Pi starts again at the thinking level its session last ran at, which may be an
/// earlier run's variant, and `set_model` keeps the level Pi runs unless Pi's settings
/// name one. So after each start the first run with no variant brings back the level a
/// fresh session would start the model at: the settings' level when they name one, else
/// Pi's own default.
#[tokio::test]
async fn after_pi_starts_a_run_with_no_variant_runs_at_the_level_a_fresh_session_would() {
    for (settings, expected) in [(None, "medium"), (Some("low"), "low")] {
        let f = fixture().await;
        {
            let mut state = f.pi.state.lock().unwrap();
            state.level = "high".into();
            state.settings_level = settings.map(str::to_owned);
        }
        let handed = f
            .host
            .deliver(KEY, starting(&f.session, "plain", "pi-model", None))
            .await
            .unwrap();
        assert_eq!(handed.state, ReceiptState::HandedToHost);
        assert_eq!(f.pi.state.lock().unwrap().level, expected, "{settings:?}");
    }
}

/// Pi takes any of its thinking levels and quietly runs the nearest one the model
/// supports (`off` on a model without reasoning). A run whose variant Pi would not run
/// is refused before its delivery reaches Pi, naming both levels, as a level Pi doesn't
/// know is.
#[tokio::test]
async fn a_variant_pi_would_run_at_another_level_is_refused() {
    let f = fixture().await;
    let mut plain = crate::pi_hosted::rpc::tests::model("test", "plain-model");
    plain["reasoning"] = json!(false);
    f.pi.state.lock().unwrap().models.push(plain);
    let refused = f
        .host
        .deliver(
            KEY,
            starting(&f.session, "clamped", "plain-model", Some("high")),
        )
        .await
        .unwrap();
    assert_eq!(refused.state, ReceiptState::HandedToHost);
    let metadata = refused.host_metadata.unwrap();
    assert_eq!(metadata.encoding, PI_REFUSED_ENCODING);
    assert!(given(&f).is_empty());
    let error = f
        .host
        .refused_delivery(KEY, &f.session, &metadata.message_id.0, 0)
        .await
        .unwrap();
    let message = error["data"]["message"].as_str().unwrap();
    assert!(
        message.contains("high") && message.contains("off"),
        "{error}"
    );
    // The run after it, with no variant, goes out.
    f.host
        .deliver(KEY, starting(&f.session, "next", "plain-model", None))
        .await
        .unwrap();
    until_given(&f, 1).await;
}

/// While Pi runs a turn, a delivery whose run needs another model waits in the ledger
/// (the runner offers it again once Pi is idle), and the delivery after it waits behind
/// it, so runs start in the order they were sent.
#[tokio::test]
async fn a_switch_waits_for_an_idle_pi_and_later_runs_wait_behind_it() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let first = starting(&f.session, "first", "other-model", None);
    let second = starting(&f.session, "second", "pi-model", None);
    assert_eq!(
        f.host.deliver(KEY, first.clone()).await.unwrap().state,
        ReceiptState::Accepted
    );
    f.host.deliver(KEY, second.clone()).await.unwrap();
    assert!(given(&f).is_empty());
    assert_eq!(f.pi.kinds(), ["get_state"]);
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    // Offered again in send order, as the runner does once the host is idle.
    f.host.deliver(KEY, second.clone()).await.unwrap();
    assert!(given(&f).is_empty());
    f.host.deliver(KEY, first.clone()).await.unwrap();
    until_handed(&f).await;
    f.host.deliver(KEY, second.clone()).await.unwrap();
    assert_eq!(
        given(&f),
        [("prompt".to_owned(), first.text)],
        "the second switched while Pi hadn't stored the first"
    );
    assert_eq!(
        f.pi.kinds(),
        [
            "get_state",
            "set_model",
            "set_thinking_level",
            "set_model",
            "prompt"
        ]
    );
}

/// A steer given to a running turn and then taken back by the runner once its run ended
/// (its receipt no longer handed) doesn't hold up a later run's model switch, though Pi
/// never stored it. Counting every delivery ever handed held every later run for good.
#[tokio::test]
async fn a_steer_taken_back_after_its_run_ended_does_not_hold_a_later_switch() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "late-steer"))
        .await
        .unwrap();
    until_handed(&f).await;
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    // The run the steer was for ended, so the runner took it back.
    f.ledger
        .lock()
        .unwrap()
        .transition(
            &DeliveryId("late-steer".into()),
            ReceiptState::NotSent {
                reason: NotSentReason::RecheckUnavailable,
            },
            crate::now(),
        )
        .unwrap();
    let next = starting(&f.session, "next", "other-model", None);
    let handed = f.host.deliver(KEY, next.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    until_given(&f, 2).await;
    assert_eq!(given(&f)[1], ("prompt".to_owned(), next.text));
    assert!(
        f.pi.kinds().contains(&"set_model".to_owned()),
        "{:?}",
        f.pi.kinds()
    );
}

/// Pi refusing a run's model ends that run with Pi's error before any model call: the
/// delivery never reaches Pi, and its receipt names the refusal the runner asks for.
/// A variant that isn't one of Pi's thinking levels is refused before Pi is asked.
#[tokio::test]
async fn a_model_pi_refuses_ends_the_run_with_pis_error() {
    let f = fixture().await;
    let refused = f
        .host
        .deliver(KEY, starting(&f.session, "missing", "no-such-model", None))
        .await
        .unwrap();
    assert_eq!(refused.state, ReceiptState::HandedToHost);
    let metadata = refused.host_metadata.unwrap();
    assert_eq!(metadata.encoding, PI_REFUSED_ENCODING);
    assert!(given(&f).is_empty());
    let error = f
        .host
        .refused_delivery(KEY, &f.session, &metadata.message_id.0, 0)
        .await
        .unwrap();
    assert_eq!(
        error,
        json!({"name": "set_model_failed", "data": {"message": "Model not found: test/no-such-model"}})
    );
    assert_eq!(
        f.host
            .refused_delivery(KEY, &f.session, "pi-model-refused:other", 0)
            .await,
        None
    );

    let loud = f
        .host
        .deliver(KEY, starting(&f.session, "loud", "pi-model", Some("loud")))
        .await
        .unwrap();
    assert_eq!(loud.state, ReceiptState::HandedToHost);
    let error = f
        .host
        .refused_delivery(
            KEY,
            &f.session,
            &loud.host_metadata.unwrap().message_id.0,
            0,
        )
        .await
        .unwrap();
    assert!(
        error["data"]["message"]
            .as_str()
            .unwrap()
            .starts_with("loud isn't one of Pi's thinking levels"),
        "{error}"
    );
    assert_eq!(f.pi.kinds(), ["get_state", "set_model"]);
    // The refused ones hold nothing up.
    f.host
        .deliver(KEY, starting(&f.session, "next", "pi-model", None))
        .await
        .unwrap();
    until_given(&f, 1).await;
}

/// A model can be chosen for a session in a folder where an attached head's Pi lists it.
/// A folder where no Pi has attached since the module started has no list, so a check
/// there can't be answered yet: it is never "unsupported".
#[tokio::test]
async fn a_model_route_comes_from_the_models_pi_lists_in_the_sessions_folder() {
    let f = fixture_with_models(vec![json!({
        "provider": "test", "id": "chatgpt-model", "api": "openai-codex-responses",
        "contextWindow": 1000, "maxTokens": 200
    })])
    .await;
    let named = |id: &str| OpenModel {
        provider: "test".into(),
        id: id.into(),
    };
    assert_eq!(
        f.host.model_route(&named("other-model"), "/project").await,
        Ok(Some("openai-completions".into()))
    );
    assert_eq!(
        f.host
            .model_route(&named("chatgpt-model"), "/project")
            .await,
        Ok(Some("openai.chatgpt_responses".into()))
    );
    assert_eq!(
        f.host
            .model_route(&named("no-such-model"), "/project")
            .await,
        Ok(None)
    );
    assert_eq!(
        f.host
            .model_route(&named("other-model"), "/elsewhere")
            .await,
        Err(crate::runner::host::ModelsUnknown::Unavailable)
    );
    // While the head's Pi starts again, its last list answers.
    f.host.release_pi(LAUNCH);
    assert_eq!(
        f.host.model_route(&named("other-model"), "/project").await,
        Ok(Some("openai-completions".into()))
    );
    assert_eq!(
        f.host
            .model_route(&named("no-such-model"), "/project")
            .await,
        Ok(None)
    );
}

/// A quick chat's Pi stops when nobody writes, and after a restart of the module no Pi has
/// listed anything in the chat's folder. The person can still change the chat's model.
#[tokio::test]
async fn a_folder_without_a_pi_takes_a_model_that_the_module_publishes_for_pi() {
    let f = fixture().await;
    let named = |id: &str| OpenModel {
        provider: "test".into(),
        id: id.into(),
    };
    let unavailable = Err(crate::runner::host::ModelsUnknown::Unavailable);
    let elsewhere = |id: &str| {
        let (host, model) = (f.host.clone(), named(id));
        async move { host.model_route(&model, "/elsewhere").await }
    };
    assert_eq!(elsewhere("published").await, unavailable);
    f.host.note_catalog(&[json!({
        "provider": "test", "id": "published", "api": "openai-codex-responses",
        "contextWindow": 1000, "maxTokens": 200
    })]);
    assert_eq!(
        elsewhere("published").await,
        Ok(Some("openai.chatgpt_responses".into()))
    );
    // Its own Pi may know a model that the published list doesn't have.
    assert_eq!(elsewhere("no-such-model").await, unavailable);
    // Where a Pi answers for itself, the published list says nothing.
    assert_eq!(
        f.host.model_route(&named("published"), "/project").await,
        Ok(None)
    );
}

#[tokio::test(start_paused = true)]
async fn pi_model_inventory_route_does_not_restore_removed_models_after_a_failed_refresh() {
    let f = fixture().await;
    let old = OpenModel {
        provider: "test".into(),
        id: "other-model".into(),
    };
    assert_eq!(
        f.host.model_route(&old, "/project").await,
        Ok(Some("openai-completions".into()))
    );
    {
        let mut pi = f.pi.state.lock().unwrap();
        pi.models.retain(|row| row["id"] != old.id);
        pi.hold = Some("get_available_models");
    }
    f.pi.emit(
        json!({"type": "extension_ui_request", "method": "notify", "notifyType": "info",
        "message": "cortexkit:claustrum-auth:models-ready:v1"}),
    );
    f.pi.rpc.get_state().await.unwrap();
    let unavailable = Err(crate::runner::host::ModelsUnknown::Unavailable);
    assert_eq!(f.host.model_route(&old, "/project").await, unavailable);

    f.host.release_pi(LAUNCH);
    assert_eq!(
        f.host.model_route(&old, "/project").await,
        unavailable,
        "detaching must not revive the invalidated roster"
    );
    f.pi.release_held().await;
    f.host
        .host_pi(LAUNCH, SESSION_FILE.into(), f.pi.rpc.clone());
    f.host
        .bind_launch(LAUNCH, KEY, &f.session, "/project")
        .unwrap();
    assert_eq!(f.host.model_route(&old, "/project").await, Ok(None));
}

/// A chat keeps its folder as it was first named, and its Pi may name the same folder
/// otherwise.
#[cfg(unix)]
#[tokio::test]
async fn a_model_route_is_found_for_another_spelling_of_the_sessions_folder() {
    let f = fixture().await;
    let root = tempfile::tempdir().unwrap();
    let (folder, alias) = (root.path().join("work"), root.path().join("alias"));
    std::fs::create_dir(&folder).unwrap();
    std::os::unix::fs::symlink(&folder, &alias).unwrap();
    f.host
        .bind_launch(LAUNCH, KEY, &f.session, folder.to_str().unwrap())
        .unwrap();
    let model = OpenModel {
        provider: "test".into(),
        id: "other-model".into(),
    };
    let route = |folder: &std::path::Path| {
        let folder = folder.to_str().unwrap().to_owned();
        let (host, model) = (f.host.clone(), model.clone());
        async move { host.model_route(&model, &folder).await }
    };
    assert_eq!(route(&alias).await, Ok(Some("openai-completions".into())));
    assert_eq!(
        route(root.path()).await,
        Err(crate::runner::host::ModelsUnknown::Unavailable)
    );
}

#[tokio::test(start_paused = true)]
async fn pi_model_inventory_route_does_not_use_a_detached_roster_for_a_different_pi() {
    let f = fixture().await;
    let old = OpenModel {
        provider: "test".into(),
        id: "other-model".into(),
    };
    assert_eq!(
        f.host.model_route(&old, "/project").await,
        Ok(Some("openai-completions".into()))
    );
    f.host.release_pi(LAUNCH);

    let other = FakePi::start();
    other.state.lock().unwrap().hold = Some("get_available_models");
    f.host
        .host_pi(LAUNCH, SESSION_FILE.into(), other.rpc.clone());
    f.host
        .bind_launch(LAUNCH, KEY, &f.session, "/project")
        .unwrap();
    assert_eq!(
        f.host.model_route(&old, "/project").await,
        Err(crate::runner::host::ModelsUnknown::Unavailable)
    );
}

/// An attach must name the launch token of a Pi the module started, on that Pi's own
/// session file. A refusal reaches the Pi's supervisor, as does a bind.
#[tokio::test]
async fn an_attach_is_tied_to_the_pi_started_with_its_launch_token() {
    let f = fixture().await;
    let pi = FakePi::start();
    let mut attach = f.host.host_pi(
        "second",
        PathBuf::from("/pi/sessions/second.jsonl"),
        pi.rpc.clone(),
    );
    assert_eq!(*attach.borrow(), AttachState::Waiting);
    assert_eq!(
        f.host.check_launch("unknown", "/pi/sessions/second.jsonl"),
        Err("pi_head_not_hosted")
    );
    assert_eq!(
        f.host.check_launch("second", SESSION_FILE),
        Err("pi_head_session_mismatch")
    );
    assert_eq!(
        f.host.check_launch("second", "/pi/sessions/second.jsonl"),
        Ok(())
    );
    f.host.refuse_launch("second", "fetch_unavailable");
    assert!(attach.has_changed().unwrap());
    assert_eq!(
        *attach.borrow_and_update(),
        AttachState::Refused("fetch_unavailable".into())
    );
    // An extension that names no token is refused by its session file.
    let mut first = f.host.host_pi(
        "third",
        PathBuf::from("/pi/sessions/third.jsonl"),
        pi.rpc.clone(),
    );
    f.host
        .refuse_unnamed_launch("/pi/sessions/third.jsonl", "pi_head_not_hosted");
    assert_eq!(
        *first.borrow_and_update(),
        AttachState::Refused("pi_head_not_hosted".into())
    );
    let second = SessionId("second".into());
    f.host
        .attach("second-key", "second-reference", second.clone(), model())
        .unwrap();
    f.host
        .bind_launch("second", "second-key", &second, "/project")
        .unwrap();
    assert_eq!(*attach.borrow_and_update(), AttachState::Attached);
    pi.until_busy(Some(false)).await;
    assert_eq!(pi.kinds(), ["get_state"]);
    assert!(f
        .host
        .bind_launch("gone", "second-key", &second, "/project")
        .is_err());
}

#[tokio::test]
async fn opencode_watch_bytes_are_unchanged_by_a_pi_host() {
    let f = fixture().await;
    let db = f.ledger.lock().unwrap().agent_data_store().clone();
    let key = "opencode-session";
    let original = json!({"render_tags":true,"limits":{"max_steps":7},"pending_steers":[]});
    f.host
        .store
        .write(key, |tx| {
            tx.put_transport(&original)?;
            Ok(())
        })
        .unwrap();
    db.with_conn_fenced(|tx| {
        tx.execute(
            "INSERT INTO harness_runner_session(session_ref,record,updated_at) VALUES (?1,?2,0)",
            rusqlite::params![key, json!({"harness":"opencode"}).to_string()],
        )?;
        Ok(())
    })
    .unwrap();
    let before: String = db
        .with_conn(|conn| {
            conn.query_row(
                "SELECT record FROM harness_runner_window_transport WHERE session_ref=?1",
                [key],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert!(f.host.attach(key, key, f.session.clone(), model()).is_err());
    assert_eq!(
        f.host.deliver(key, request(&f.session, "not-pi")).await,
        Err(DeliverError::SessionGone)
    );
    assert_eq!(
        f.host.interrupt(key, &f.session).await,
        Err(InterruptError::SessionGone)
    );
    let after: String = db
        .with_conn(|conn| {
            conn.query_row(
                "SELECT record FROM harness_runner_window_transport WHERE session_ref=?1",
                [key],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(after, before);
    assert_eq!(serde_json::from_str::<Value>(&after).unwrap(), original);
}

/// The value of the constant `name` as `source` writes it (`const NAME = 10_000;`, or a
/// Rust constant with its type).
fn source_constant(source: &str, name: &str) -> u64 {
    let line = source
        .lines()
        .find(|line| line.contains(&format!("const {name}")))
        .unwrap_or_else(|| panic!("{name} not found"));
    line.split('=')
        .nth(1)
        .unwrap()
        .trim()
        .trim_end_matches(';')
        .replace('_', "")
        .parse()
        .unwrap()
}

/// A typed message waits on the session's `pre_user` hooks, and the module lets one hook
/// take up to its per-hook cap. An extension that gave up sooner would refuse text a hook
/// was still allowed to transform, so its deadline must exceed that cap with room for the
/// module's own work.
#[test]
fn the_extension_waits_longer_for_pre_user_hooks_than_one_hook_may_take() {
    let cap = source_constant(
        include_str!("../../../thalamus-harness-runner/src/runner/step_transform/pre_user.rs"),
        "ENGINE_HOOK_CAP_MS",
    );
    let deadline = source_constant(
        include_str!("../../../../pi-extension/thalamus/head/input.ts"),
        "PRE_USER_DEADLINE_MS",
    );
    let room = 5_000;
    assert!(
        deadline >= cap + room,
        "Pi's pre-user deadline {deadline} ms leaves no room past the module's {cap} ms hook cap"
    );
}

/// Pi's own queue evidence releases the steer to a successor run, not to a later
/// ordinary prompt which would otherwise overtake it.
#[tokio::test]
async fn a_held_steer_reserves_its_successor_before_a_later_prompt() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    let steer = request(&f.session, "steer");
    f.host.deliver(KEY, steer.clone()).await.unwrap();
    until_handed(&f).await;
    // The turn ends without taking the steer: Pi still holds it queued.
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    assert_eq!(f.pi.state.lock().unwrap().queued.len(), 1);
    let next = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "next")
    };
    let handed = f.host.deliver(KEY, next.clone()).await.unwrap();
    assert_eq!(
        handed.state,
        ReceiptState::Accepted,
        "a later prompt overtook the held steer's successor"
    );
    assert_eq!(given(&f).len(), 1);
    assert_eq!(
        f.host
            .held_steer_group(KEY, &f.session, std::slice::from_ref(&steer.delivery_id))[0]
            .steers,
        vec![steer.delivery_id]
    );
}

/// A steer an idle Pi neither stored nor holds queued can't be shown to have reached Pi:
/// its receipt goes to `outcome_unknown`, never back to the queue, and the next run's
/// delivery goes out.
#[tokio::test]
async fn a_steer_an_idle_pi_doesnt_hold_is_unknown_and_holds_no_run_up() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "steer"))
        .await
        .unwrap();
    until_handed(&f).await;
    f.pi.state.lock().unwrap().queued.clear();
    f.pi.emit(json!({"type": "agent_settled", "aborted": false}));
    f.pi.until_busy(Some(false)).await;
    let next = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "next")
    };
    let handed = f.host.deliver(KEY, next.clone()).await.unwrap();
    assert_eq!(handed.state, ReceiptState::HandedToHost);
    assert_eq!(receipt(&f, "steer").state, ReceiptState::OutcomeUnknown);
    until_given(&f, 2).await;
    assert_eq!(given(&f)[1], ("prompt".to_owned(), next.text));
}

/// While Pi runs a turn, a steer it holds may still be taken into that turn, so nothing
/// is settled and the next run waits, as before.
#[tokio::test]
async fn a_steer_waiting_in_a_running_turn_still_holds_the_next_run() {
    let f = fixture().await;
    f.pi.emit(json!({"type": "agent_start"}));
    f.pi.until_busy(Some(true)).await;
    f.host
        .deliver(KEY, request(&f.session, "steer"))
        .await
        .unwrap();
    until_handed(&f).await;
    let next = DeliveryRequest {
        class: DeliveryClass::Queue,
        ..request(&f.session, "next")
    };
    let waiting = f.host.deliver(KEY, next).await.unwrap();
    assert_eq!(waiting.state, ReceiptState::Accepted);
    assert_eq!(receipt(&f, "steer").state, ReceiptState::HandedToHost);
    assert_eq!(f.pi.kinds(), ["get_state", "steer"]);
}
#[test]
fn paid_platform_pi_model_route_requires_the_exact_provider_with_the_shared_id() {
    let pairs = [
        ("openai-platform", "openai-responses", "openai.responses"),
        (
            "anthropic-platform",
            "anthropic-messages",
            "anthropic.messages",
        ),
        (
            "openai-codex",
            "openai-codex-responses",
            "openai.chatgpt_responses",
        ),
        ("anthropic", "anthropic-messages", "anthropic-messages"),
    ];
    for (has_paid, has_subscriptions) in
        [(true, false), (true, true), (false, false), (false, true)]
    {
        let included = |index| {
            if index < 2 {
                has_paid
            } else {
                has_subscriptions
            }
        };
        let rows: Vec<_> = pairs
            .iter()
            .enumerate()
            .filter(|(index, _)| included(*index))
            .map(|(_, (provider, api, _))| serde_json::json!({"provider": provider, "id": "shared", "api": api}))
            .collect();
        for (index, (provider, _, wire)) in pairs.iter().enumerate() {
            let model = crate::management::OpenModel {
                provider: if *provider == "openai-codex" {
                    "openai"
                } else {
                    provider
                }
                .into(),
                id: "shared".into(),
            };
            assert_eq!(
                super::pi_model_route(&rows, &model).as_deref(),
                included(index).then_some(*wire),
                "{rows:?} {model:?}"
            );
        }
    }
    // Pi's legacy API provider keeps its native API string, even with the same API.
    let legacy = crate::management::OpenModel {
        provider: "openai".into(),
        id: "shared".into(),
    };
    let rows = [serde_json::json!({"provider":"openai", "id":"shared", "api":"openai-responses"})];
    assert_eq!(
        super::pi_model_route(&rows, &legacy).as_deref(),
        Some("openai-responses")
    );
}
