//! A run's `run_started` comes before anything a reader takes for that run.
use super::*;
use crate::bridge::shim_v4::EventBatch;

const SHOWN: [&str; 3] = ["text_delta", "reasoning_delta", "message_started"];

async fn pending() -> (stand_in::Fixture, Binding, String) {
    let harness = crate::runner::host::ANTIGRAVITY;
    let f = stand_in::fixture_for(harness);
    let mut owner = stand_in::owner();
    owner.identity = subc_protocol::BindIdentity::new(harness, "s1");
    let sent = f
        .call(
            &owner,
            "session.send",
            json!({"prompt": "Say a word.", "send_id": "first",
                "model": {"provider": "google", "model": "sample-model"}}),
        )
        .await
        .unwrap();
    f.handover_finished(&owner.session_ref().unwrap()).await;
    let run = sent["run_id"].as_str().unwrap().to_owned();
    (f, owner, run)
}

/// Put the pending run into `state`, with its `run_started` when that is `active`. The
/// stand-in's stored rows aren't Antigravity steps, so no observation starts it here.
fn set_state(tx: &mut store::Tx<'_>, run: &str, state: &str) -> rusqlite::Result<()> {
    let mut record = tx.run_state::<RunRecord>(run)?.unwrap();
    record.state = state.into();
    tx.put_run_state(run, &record)?;
    if state == "active" {
        tx.event(record.started_event());
    }
    Ok(())
}

/// A subscriber has read its page of stored events when the run starts and its first words
/// come. It gets the words with its next page, after `run_started`.
#[tokio::test]
async fn words_wait_for_the_page_with_their_runs_start() {
    let (f, owner, run) = pending().await;
    let reference = owner.session_ref().unwrap();
    assert_eq!(
        f.runner.run_start(&reference, &run).unwrap(),
        RunStart::Pending
    );
    assert_eq!(
        f.runner.run_start(&reference, "run_unknown").unwrap(),
        RunStart::Never
    );
    let last = f.runner.store.last_cursor(&reference).unwrap().unwrap();
    let mut sub = f
        .runner
        .subscribe(&owner, &json!({"from": last.to_head()}))
        .await
        .unwrap();
    let stale = f
        .runner
        .poll_across_write_for_test(&mut sub, async {
            f.runner
                .store
                .write(&reference, |tx| set_state(tx, &run, "active"))
                .unwrap();
            assert_eq!(
                f.runner.run_start(&reference, &run).unwrap(),
                RunStart::Started
            );
            f.runner
                .ingest_events(
                    &reference,
                    EventBatch {
                        gap: false,
                        batch: vec![json!({"kind": "display", "event": {"type": "text_delta",
                            "mid": "step-1", "part": "0", "delta": "word"}})],
                    },
                )
                .await
                .unwrap();
        })
        .await;
    assert!(stale.is_empty(), "words before the run's start: {stale:?}");
    let frames = f.runner.poll(&mut sub).unwrap();
    let at = |kind: &str| frames.iter().position(|f| f["event"]["type"] == kind);
    assert!(at("text_delta").is_some(), "{frames:#?}");
    assert!(at("run_started") < at("text_delta"), "{frames:#?}");
}

/// The same on every host, and for each event: a reader learns where an answer belongs from
/// the stored events before it.
#[tokio::test]
async fn words_wait_for_every_event_that_was_stored_before_them() {
    let (f, owner, run) = pending().await;
    let reference = owner.session_ref().unwrap();
    let last = f.runner.store.last_cursor(&reference).unwrap().unwrap();
    let mut sub = f
        .runner
        .subscribe(&owner, &json!({"from": last.to_head()}))
        .await
        .unwrap();
    let words = async || {
        f.runner
            .ingest_events(
                &reference,
                EventBatch {
                    gap: false,
                    batch: vec![json!({"kind": "display", "event": {"type": "text_delta",
                        "mid": "step-1", "part": "0", "delta": "word"}})],
                },
            )
            .await
            .unwrap();
    };
    let stale = f
        .runner
        .poll_across_write_for_test(&mut sub, async {
            f.runner
                .store
                .write(&reference, |tx| set_state(tx, &run, "active"))
                .unwrap();
            words().await;
        })
        .await;
    assert!(
        stale.is_empty(),
        "words before an event stored earlier: {stale:?}"
    );
    let frames = f.runner.poll(&mut sub).unwrap();
    let kinds: Vec<_> = frames.iter().map(|f| &f["event"]["type"]).collect();
    assert_eq!(kinds, ["run_started", "text_delta"]);

    // A write that stored no event holds nothing back.
    let live = f
        .runner
        .poll_across_write_for_test(&mut sub, async {
            f.runner.store.window_changed(&reference);
            words().await;
        })
        .await;
    assert_eq!(live.len(), 1, "{live:?}");
    assert_eq!(live[0]["event"]["type"], "text_delta");
}

/// A reader ties a run's words to the message that began it by the send that `run_started`
/// names. A turn that a person began in the program itself has none.
#[tokio::test]
async fn a_runs_start_names_the_send_that_began_it() {
    let (f, owner, run) = pending().await;
    let reference = owner.session_ref().unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            set_state(tx, &run, "active")?;
            let mut typed = tx.run_state::<RunRecord>(&run)?.unwrap();
            typed.run_id = "run_typed".into();
            typed.send_id = String::new();
            tx.put_run_state(&typed.run_id, &typed)?;
            tx.event(typed.started_event());
            Ok(())
        })
        .unwrap();
    // The first look and a later replay say the same.
    for _ in 0..2 {
        let mut sub = f
            .runner
            .subscribe(&owner, &json!({"from": "start"}))
            .await
            .unwrap();
        let frames = f.runner.poll(&mut sub).unwrap();
        let sends: Vec<_> = frames
            .iter()
            .filter(|frame| frame["event"]["type"] == "run_started")
            .map(|frame| (&frame["event"]["run_id"], frame["event"].get("send_id")))
            .collect();
        let expected = [
            (&json!(run), Some(&json!("first"))),
            (&json!("run_typed"), None),
        ];
        assert_eq!(sends, expected, "{frames:#?}");
    }
}

/// The prompt's step is stored before its run starts. Its announcement waits for the start,
/// and is forgotten when the run ends without one.
#[tokio::test]
async fn a_message_is_announced_after_its_runs_start() {
    for starts in [true, false] {
        let (f, owner, run) = pending().await;
        let reference = owner.session_ref().unwrap();
        let store = &f.runner.store;
        let mut sub = f
            .runner
            .subscribe(&owner, &json!({"from": "start"}))
            .await
            .unwrap();
        let step = json!({"id": "step-1", "kind": "model"});
        store
            .write(&reference, |tx| {
                record_stored_step(tx, &step, Some(&run), 1)
            })
            .unwrap();
        let shown = |frames: &[Value]| {
            frames
                .iter()
                .any(|f| SHOWN.iter().any(|kind| f["event"]["type"] == *kind))
        };
        assert!(!shown(&f.runner.poll(&mut sub).unwrap()));
        let held = |tx: &store::Tx<'_>| {
            Ok(tx.transport()?.1["canonical_controls"]["step-1"]["held"].is_object())
        };
        assert!(store.read(&reference, held).unwrap());
        store
            .write(&reference, |tx| {
                set_state(tx, &run, if starts { "active" } else { "interrupted" })?;
                release_held_starts(tx).map(|_| ())
            })
            .unwrap();
        // Released only once its step is stored too, which this one never is here.
        assert_eq!(store.read(&reference, held).unwrap(), starts);
    }
}

/// More events are stored than one page holds, and the last of them starts the run.
#[tokio::test]
async fn words_wait_for_a_start_that_the_full_page_before_them_has_no_room_for() {
    let (f, owner, run) = pending().await;
    let reference = owner.session_ref().unwrap();
    let last = f.runner.store.last_cursor(&reference).unwrap().unwrap();
    let from = json!({"from": last.to_head()});
    let mut subscription = f.runner.subscribe(&owner, &from).await.unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            for _ in 0..SUBSCRIBE_BATCH {
                tx.event(json!({"event": "resume"}));
            }
            set_state(tx, &run, "active")
        })
        .unwrap();
    let word = json!({"type": "text_delta", "mid": "step-1", "part": "0", "delta": "word"});
    let batch = EventBatch {
        gap: false,
        batch: vec![json!({"kind": "display", "event": word})],
    };
    f.runner.ingest_events(&reference, batch).await.unwrap();
    let mut kinds = Vec::new();
    for page in 0..2 {
        for frame in f.runner.poll(&mut subscription).unwrap() {
            let kind = frame["event"]["type"].as_str().unwrap_or_default();
            if ["text_delta", "run_started"].contains(&kind) {
                kinds.push((page, kind.to_owned()));
            }
        }
    }
    assert_eq!(
        kinds,
        [(1, "run_started".to_owned()), (1, "text_delta".to_owned())]
    );
}
