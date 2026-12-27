//! Recorded reply bodies for readers of `not_delivered`: a send the runner proved never
//! reached its host, and the run it would have started, which ends `error` of class
//! `handover_failed`. See the README beside the samples.
use super::{fixture, owner, send, Fixture};
use crate::runner::SendRecord;
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::{path::Path, sync::atomic::Ordering};

const VECTORS: &str = concat!(
    concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
    "/test-vectors/send-not-delivered-v5"
);

/// What each recorded file is, so the check decodes it with the reader's own type.
enum Body {
    Send,
    RunStatus,
    RunResult,
    Event,
}

async fn dispatch(f: &Fixture, method: &str, params: Value) -> String {
    let request = json!({"method": method, "params": params}).to_string();
    f.runner
        .dispatch(&owner(), request.as_bytes())
        .await
        .unwrap()
}

fn body(text: &str) -> Value {
    serde_json::from_str(text).unwrap()
}

fn pin_recordings(recordings: &[(&str, Body, String)]) {
    let published = Path::new(VECTORS);
    // THALAMUS_RECORD_DIR opts into recording, relative to the repository root.
    let record_dir = std::env::var_os("THALAMUS_RECORD_DIR").map(|dir| {
        Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../thalamus-harness-module"
        ))
        .join("../..")
        .join(dir)
    });
    if let Some(dir) = &record_dir {
        std::fs::create_dir_all(dir).unwrap();
    }
    let mut sums = String::new();
    for (name, kind, text) in recordings {
        // Each body decodes with the type its readers use; the text itself is saved as
        // dispatch answered it, never re-serialized.
        match kind {
            Body::Send => {
                let _: cortexkit_role_llm_runner::send::SendReply =
                    serde_json::from_str(text).unwrap();
            }
            Body::RunStatus => {
                let _: cortexkit_role_llm_runner::run::RunStatus =
                    serde_json::from_str(text).unwrap();
            }
            Body::RunResult => {
                let _: cortexkit_role_llm_runner::run::RunResult =
                    serde_json::from_str(text).unwrap();
            }
            Body::Event => {
                let _: cortexkit_role_llm_runner::subscribe::SubscribeEvent =
                    serde_json::from_str(text).unwrap();
            }
        }
        if let Some(dir) = &record_dir {
            std::fs::write(dir.join(name), text).unwrap();
        } else {
            assert_eq!(
                std::fs::read(published.join(name)).unwrap(),
                text.as_bytes(),
                "{name} differs from dispatch; publish a new sample version"
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())));
    }
    let readme = std::fs::read(published.join("README.md")).unwrap();
    sums.push_str(&format!("{:x}  README.md\n", Sha256::digest(&readme)));
    if let Some(dir) = record_dir {
        if dir != published {
            std::fs::write(dir.join("README.md"), readme).unwrap();
        }
        std::fs::write(dir.join("SHA256SUMS"), sums).unwrap();
    } else {
        assert_eq!(
            std::fs::read_to_string(published.join("SHA256SUMS")).unwrap(),
            sums
        );
    }
}

/// The session event that tells a subscriber run `run_id` ended, as `session.subscribe`
/// serves it from the start of the session's stream.
async fn run_ended_event(f: &Fixture, run_id: &str) -> String {
    let mut subscription = f
        .runner
        .subscribe(
            &owner(),
            &json!({"from": cortexkit_role_llm_runner::subscribe::SubscribeFrom::Start}),
        )
        .await
        .unwrap();
    let mut frames = Vec::new();
    for _ in 0..4 {
        frames.extend(f.runner.poll_later(&mut subscription).await.unwrap());
    }
    let frame = frames
        .into_iter()
        .find(|frame| {
            frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == run_id
        })
        .expect("the run's end in the session's stream");
    serde_json::to_string(&frame).unwrap()
}

#[tokio::test]
async fn send_not_delivered_bodies_are_pinned() {
    crate::runner::causes::without_causes_for_test(record_send_not_delivered()).await;
}

async fn record_send_not_delivered() {
    let f = fixture();
    let params = send("Synthetic prompt never handed over", "never-handed");
    // Every hand-over is refused before the ledger records it, as by an adapter that can't
    // take the session's prompt: the runner tries once more, then ends the send.
    f.host.refuse_deliveries.store(true, Ordering::SeqCst);
    let first_reply = dispatch(&f, "session.send", params.clone()).await;
    assert_eq!(body(&first_reply)["state"], "pending");
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.host.refuse_deliveries.store(false, Ordering::SeqCst);
    let status = dispatch(
        &f,
        "session.send_status",
        json!({"send_id": "never-handed"}),
    )
    .await;
    assert_eq!(body(&status)["state"], "not_delivered");
    assert_eq!(body(&status)["reason"], "handover_failed");
    let run_id = body(&status)["run_id"].as_str().unwrap().to_owned();
    let resend = dispatch(&f, "session.send", params).await;
    assert_eq!(resend, status);
    let run_status = dispatch(&f, "run.status", json!({"run_id": run_id})).await;
    assert_eq!(body(&run_status)["state"], "error");
    let run_result = dispatch(&f, "run.result", json!({"run_id": run_id})).await;
    assert_eq!(body(&run_result)["error"]["class"], "handover_failed");
    assert_eq!(body(&run_result)["error"]["cause"], "nothing_written");
    let ended = run_ended_event(&f, &run_id).await;

    // No code path ends a send `withdrawn` yet; this body is the same send with that
    // reason in its stored mark, so readers can check the reason's shape before it is
    // emitted.
    let reference = owner().session_ref().unwrap();
    let stored_id = json!(["prefrontal-core", "never-handed"]).to_string();
    f.runner
        .store
        .write(&reference, |tx| {
            let mut send: SendRecord = tx.send(&stored_id)?.unwrap();
            send.not_delivered.as_mut().unwrap().reason =
                cortexkit_role_llm_runner::send::REASON_WITHDRAWN.into();
            tx.put_send(&stored_id, &send)
        })
        .unwrap();
    let withdrawn = dispatch(
        &f,
        "session.send_status",
        json!({"send_id": "never-handed"}),
    )
    .await;
    assert_eq!(body(&withdrawn)["reason"], "withdrawn");

    pin_recordings(&[
        ("01-send-reply-pending.json", Body::Send, first_reply),
        (
            "02-send-status-not-delivered-handover-failed.json",
            Body::Send,
            status,
        ),
        (
            "03-send-resend-same-id-not-delivered.json",
            Body::Send,
            resend,
        ),
        (
            "04-run-status-handover-failed.json",
            Body::RunStatus,
            run_status,
        ),
        (
            "05-run-result-handover-failed.json",
            Body::RunResult,
            run_result,
        ),
        (
            "06-run-ended-event-handover-failed.json",
            Body::Event,
            ended,
        ),
        (
            "07-send-status-not-delivered-withdrawn.json",
            Body::Send,
            withdrawn,
        ),
    ]);
}
