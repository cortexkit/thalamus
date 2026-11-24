//! When a deferred plan change applies (llm-runner `plan_notes`' reconcile point), on a
//! session at a run boundary: a run's first request that rewrites from the history's
//! first message, a route change, a change pending six hours, or a flush; never a
//! history rewrite by itself. And a runner that doesn't declare `plan_notes` refuses its
//! policy and note.
use super::*;
use crate::runner::plan_notes::{First, RunStart, PENDING_CEILING_MS};
use std::sync::atomic::Ordering;

/// A session admitted with the worker plan whose first run has ended.
async fn idle_session() -> (Fixture, String) {
    let f = fixture();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a mason.".into());
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    // The fake provider doesn't vary text by the persona params. Give the next fetch
    // different bytes so deferred-policy tests exercise a real system-text change.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a reviewer.".into());
    (f, reference)
}

/// The worker plan asking its persona for another role: a change to the system text.
fn persona_plan() -> Value {
    let mut plan = worker_plan();
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    plan
}

/// A deferred change, accepted and waiting, sent by `binding` to `runner`.
async fn deferred_on(runner: &Runner, binding: &Binding, generation: u64) {
    let body = json!({"method": "session.refresh", "params":
        {"plan": persona_plan(), "policy": "on_prefix_rebuild", "generation": generation}});
    let reply: Value = serde_json::from_str(
        &runner
            .dispatch(binding, body.to_string().as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
}

async fn deferred(f: &Fixture, generation: u64) {
    deferred_on(&f.runner, &owner(), generation).await;
}

async fn applied_generation(f: &Fixture) -> u64 {
    f.call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap()["baseline"]["applied_generation"]
        .as_u64()
        .unwrap()
}

async fn boundary(f: &Fixture, reference: &str) -> bool {
    let mut guard = Some(f.runner.lock(reference).await);
    f.runner.apply_change(reference, &mut guard).await.unwrap()
}

fn edit_session(f: &Fixture, reference: &str, edit: impl FnOnce(&mut SessionRecord)) {
    let mut session = f.runner.session(reference).unwrap().unwrap();
    edit(&mut session);
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&session, 1))
        .unwrap();
}

/// An undo or restore moves the session to a new history line, which keeps the first
/// message as it was. The model provider's prompt cache covers the request up to that
/// message and stays valid, so a rewrite gains nothing from applying the change, which
/// keeps waiting.
#[tokio::test]
async fn a_history_rewrite_alone_is_no_reconcile_point() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    edit_session(&f, &reference, |session| {
        session.lineage = format!("{}-rewritten", session.lineage)
    });
    assert!(!boundary(&f, &reference).await, "the change applied");
    assert_eq!(applied_generation(&f).await, 0);
}

/// A change pending six hours applies at the next boundary, and a refresh replacing it
/// meanwhile doesn't start the six hours again.
#[tokio::test]
async fn a_change_pending_six_hours_applies_and_a_replacement_keeps_its_age() {
    let (f, reference) = idle_session().await;
    let accepted = f.clock.load(Ordering::SeqCst);
    deferred(&f, 1).await;
    f.clock
        .fetch_add(PENDING_CEILING_MS - 60_000, Ordering::SeqCst);
    deferred(&f, 2).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.pending_since_ms, Some(accepted));
    assert!(!boundary(&f, &reference).await, "applied before six hours");
    f.clock.fetch_add(60_000, Ordering::SeqCst);
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 2);
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.pending_since_ms, None);
}

#[tokio::test]
async fn a_six_hour_plan_change_logs_pending_age_without_changing_the_stored_event() {
    struct Logs(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    f.clock.fetch_add(PENDING_CEILING_MS, Ordering::SeqCst);
    let bytes = Arc::new(std::sync::Mutex::new(Vec::new()));
    let writer = bytes.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_writer(move || Logs(writer.clone()))
        .with_ansi(false)
        .finish();
    {
        let _logging = tracing::subscriber::set_default(subscriber);
        assert!(boundary(&f, &reference).await);
    }
    assert_eq!(applied_generation(&f).await, 1);
    let logged = String::from_utf8(bytes.lock().unwrap().clone()).unwrap();
    assert!(
        logged
            .lines()
            .any(|line| line.contains("applied a mid-session plan change")
                && line.contains("reason=pending_age")),
        "{logged}"
    );
    let events = f.runner.event_log(&reference);
    let applied = events
        .iter()
        .find(|event| event["event"] == "plan_applied")
        .unwrap();
    assert_eq!(
        applied["reason"], "relaunch",
        "the stored event is unchanged"
    );
}

/// A run whose first request already differs from the last one at its first history
/// message applies the change there; one that keeps it doesn't.
#[tokio::test]
async fn a_first_request_rewriting_the_first_message_applies_the_change() {
    let (f, reference) = idle_session().await;
    let first = |mid: &str| First::Transcript {
        mid: Some(mid.into()),
    };
    f.runner
        .record_request_first(&reference, first("m1"))
        .await
        .unwrap();
    deferred(&f, 1).await;
    assert!(!f
        .runner
        .reconcile_on_first_change(&reference, &first("m1"), RunStart::Runner)
        .await
        .unwrap());
    assert!(
        !boundary(&f, &reference).await,
        "applied with the same first message"
    );
    assert!(f
        .runner
        .reconcile_on_first_change(&reference, &first("m9"), RunStart::Runner)
        .await
        .unwrap());
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 1);
}

/// A change waiting under another policy doesn't refuse the tools it drops: the plan in
/// effect stays whole until it applies.
#[tokio::test]
async fn only_a_notes_change_refuses_its_removals_before_it_applies() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    edit_session(&f, &reference, |session| {
        session.change.pending.as_mut().unwrap().removed = vec!["bash".into()];
    });
    let lifetime = f
        .runner
        .store
        .read(&reference, |tx| tx.lifetime())
        .unwrap()
        .unwrap();
    assert!(lifetime.removed.is_empty(), "{:?}", lifetime.removed);
}

/// A refresh whose `system_note` comes with unchanged system text is accepted, and the
/// note is ignored, as the llm-runner contract's `session_change` rules say: the joined
/// system text is the runner's own, so
/// the owner can't always tell whether its change altered it. The waiting change carries
/// no note for the model, and an identical repeat is still answered as a repeat.
#[tokio::test]
async fn a_note_on_unchanged_system_text_is_accepted_and_ignored() {
    let (f, reference) = idle_session().await;
    // The fake provider doesn't vary text by the persona params: give the fetch back
    // the applied bytes, so this plan changes no system text.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a mason.".into());
    let body = json!({"plan": persona_plan(), "policy": "notes_until_rebuild",
        "generation": 1, "system_note": "You review now."});
    let reply = f
        .call(&owner(), "session.refresh", body.clone())
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let pending = session.change.pending.as_ref().expect("the change waits");
    assert!(!pending.system_changed);
    assert_eq!(pending.system_note, None, "the note reached the change");
    let repeat = f.call(&owner(), "session.refresh", body).await.unwrap();
    assert_eq!(repeat, reply, "an identical repeat was not answered as one");
}

/// A runner without `plan_notes` takes neither the policy nor the `system_note` member.
/// Pi heads don't declare the group in shipping builds: the stand-in's session, moved onto
/// a Pi head under the Pi heads module's runner, is refused both. The real-host test build
/// declares plan notes on Pi, so the test runs only without `test-support`; once Pi ships
/// the group, it needs a host that lacks it.
#[cfg(not(feature = "test-support"))]
#[tokio::test]
async fn a_runner_without_plan_notes_refuses_the_policy_and_the_note() {
    let (f, reference) = idle_session().await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    let mut binding = owner();
    binding.identity.harness = "pi".into();
    let reference = binding.session_ref().unwrap();
    session.harness = "pi".into();
    session.head = true;
    session.key = "pi-plan-notes-host".into();
    session.lineage_generation = 1;
    session.lineage = crate::runner::lineage::lineage_id(&reference, 1);
    session.launch.session_ref = reference.clone();
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let pi = Arc::new(crate::pi_head::PiHeadHost::new(f.ledger.clone()).unwrap());
    let tick = f.clock.clone();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([("pi".into(), pi.clone() as Arc<dyn host::Host>)]),
        Some(Arc::new(fakes::ProviderHandle(f.provider.clone()))),
        Arc::new(move || tick.load(Ordering::SeqCst)),
    )
    .unwrap();
    pi.attach(
        &session.key,
        &reference,
        session.host.as_ref().unwrap().id.clone(),
        crate::pi_head::Model {
            model: session.host_model.clone().unwrap(),
            context_window: 200_000,
            max_output_tokens: Some(4096),
        },
    )
    .unwrap();
    let call = |method: &str, params: Value| {
        let body = json!({"method": method, "params": params}).to_string();
        let runner = runner.clone();
        let binding = binding.clone();
        async move { runner.dispatch(&binding, body.as_bytes()).await }
    };
    for (request, field) in [
        (
            json!({"plan": persona_plan(), "policy": "notes_until_rebuild", "generation": 1}),
            "policy",
        ),
        (
            json!({"plan": persona_plan(), "policy": "notes_until_rebuild", "generation": 1,
                "system_note": "Review now."}),
            "system_note",
        ),
        (
            json!({"plan": persona_plan(), "policy": "immediately", "generation": 1,
                "system_note": "Review now."}),
            "system_note",
        ),
    ] {
        let error = call("session.refresh", request.clone()).await.unwrap_err();
        assert_eq!(error.code, "invalid_params", "{request}");
        assert_eq!(error.detail.unwrap()["field"], field, "{request}");
    }
    deferred_on(&runner, &binding, 1).await;
    let error = call(
        "session.refresh_policy",
        json!({"generation": 1, "policy": "notes_until_rebuild", "send_id": "p1"}),
    )
    .await
    .unwrap_err();
    assert_eq!(error.detail.unwrap()["field"], "policy");
}

/// A run's first model request can be asked for after the host's intake has stored the
/// run's prompt but before it has recorded the run. The intake stores the message, then
/// releases the session's lock to read the host's state, and records the run as started
/// at its prompt only after that read. The OpenCode 2 plugin names the prompt as the
/// request's newest message; finding it stored, the step waits on no intake and asks
/// for the run's plan in that gap. The session owes the request a plan note, which has no
/// place before the run's starting message is recorded: the step is refused, to be asked
/// again, rather than answered without the note. Asked again once the run is recorded,
/// it carries the note after the run's prompt.
#[tokio::test]
async fn a_first_request_asked_before_its_run_is_recorded_waits_for_its_plan_note() {
    use super::plan_notes::{forms, ListedNote, NOTE_PLACE_UNKNOWN};
    use std::time::Duration;
    use tokio::sync::oneshot;
    let (f, reference) = idle_session().await;
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a reviewer.".into());
    let note = "You review now; you no longer build.";
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": persona_plan(), "policy": "notes_until_rebuild",
                "generation": 1, "system_note": note}),
        )
        .await
        .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let sent = f
        .call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let run_id = sent["run_id"].as_str().expect("the send's run").to_owned();
    f.handover_finished(&reference).await;
    let prompt = f.host.session(|session| {
        session.rows.last().unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });

    // The intake stores the prompt and stops at its read of the host's state.
    let (started, entered) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *f.host.pause_next_state.lock().unwrap() = Some((started, resumed));
    let runner = f.runner.clone();
    let intake_reference = reference.clone();
    let intake = tokio::spawn(async move { runner.catch_up(&intake_reference).await });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("the intake didn't read the host's state")
        .unwrap();
    assert!(
        f.runner.message_stored(&reference, &prompt).unwrap(),
        "the intake hasn't stored the prompt"
    );
    assert_eq!(
        f.runner.active_run_id(&reference),
        None,
        "the run was recorded before the intake's read of the host"
    );

    // The run's first request asks for its plan, as the OpenCode 2 endpoint answers it.
    let route = Some("anthropic/claude-opus-5");
    let ask = || async {
        f.runner
            .run_start_reconcile(&reference, route, Some(forms::SYSTEM), RunStart::Runner)
            .await
            .unwrap();
        f.runner
            .deliver_plan_note(&reference, route, Some(forms::SYSTEM))
            .await
    };
    let early = ask().await;
    assert!(
        early.is_err(),
        "the run's first request was answered without the plan note the session owes it: \
         listed {:?}",
        f.runner.listed_plan_notes(&reference).unwrap()
    );
    assert_eq!(early.unwrap_err().code, NOTE_PLACE_UNKNOWN);
    assert!(f.runner.listed_plan_notes(&reference).unwrap().is_empty());

    resume.send(()).unwrap();
    intake.await.unwrap();
    assert_eq!(
        f.runner.active_run_id(&reference).as_deref(),
        Some(run_id.as_str())
    );
    ask().await.expect("the request asked again was refused");
    assert_eq!(
        f.runner.listed_plan_notes(&reference).unwrap(),
        [ListedNote {
            after: prompt,
            texts: vec![note.to_owned()],
        }],
        "the note doesn't follow the run's prompt"
    );
}
