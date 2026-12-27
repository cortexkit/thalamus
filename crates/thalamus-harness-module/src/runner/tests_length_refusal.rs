//! A model provider's length refusal through the runner, on the stand-in OpenCode 2 host
//! with a scripted compaction provider: the run ends `error` / `context_overflow`, the
//! refusal is kept in the session's compaction state, and the provider is asked for a
//! smaller view with the provider's own count (compaction contract RD4, llm-runner §6,
//! §12.2). A ride that brings no view makes the next run's first request ride once more;
//! a view that applies clears the refusal.
use crate::neutral::store::KeptRefusal;
use crate::runner::stand_in::{self, Fixture};
use crate::runner::test_providers::{attach_to_runner, Mc};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::path::Path;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::Duration;

const VECTORS: &str = concat!(
    concat!(env!("CARGO_MANIFEST_DIR"), "/../thalamus-harness-module"),
    "/test-vectors/length-refusal-v2"
);

/// The Anthropic Messages refusal body the real-host observations sent, and its message.
const ANTHROPIC_BODY: &str = r#"{"type":"error","error":{"type":"invalid_request_error","message":"prompt is too long: 213456 tokens > 200000 maximum"}}"#;
const ANTHROPIC_MESSAGE: &str = "prompt is too long: 213456 tokens > 200000 maximum";

const SYSTEM: &str = "Original system";

/// A session on the stand-in OpenCode 2 host whose plan names the scripted compaction
/// provider, with one run active.
async fn session() -> (Fixture, Arc<Mc>, String) {
    let f = stand_in::fixture();
    f.host.compaction.store(true, Ordering::SeqCst);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), SYSTEM.into());
    let owner = stand_in::owner();
    let key = owner.session_ref().unwrap();
    send(&f, "first").await;
    f.handover_finished(&key).await;
    f.observe(&key).await;
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.compaction = Some(crate::neutral::session::Item {
        provider: "magic-context".into(),
        preset: "head".into(),
        params: Default::default(),
        composition: Default::default(),
    });
    f.runner
        .store
        .write(&key, |tx| tx.put_session(&session, 1_000_000))
        .unwrap();
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.runner, &f.store, &mc);
    (f, mc, key)
}

/// Send a prompt as a new run, and let the host take it.
async fn send(f: &Fixture, send_id: &str) -> String {
    let owner = stand_in::owner();
    let sent = f
        .call(
            &owner,
            "session.send",
            json!({"prompt": format!("prompt {send_id}"), "send_id": send_id,
                "model": {"provider": "anthropic", "model": "claude-opus-5"},
                "plan": crate::pi_head::open::tests::head_plan(false, false, false)}),
        )
        .await
        .unwrap();
    f.observe(&owner.session_ref().unwrap()).await;
    sent["run_id"].as_str().unwrap().to_owned()
}

/// One model request of the session's active run, rendered at `at_ms`.
async fn step(f: &Fixture, key: &str, at_ms: u64) -> crate::neutral::session::StepPlan {
    let tools = json!([]);
    let surface =
        crate::runner::store::transcript::digest(&json!({"system": SYSTEM, "tools": tools}));
    f.runner
        .compaction_step(key, &surface, Some((SYSTEM, &tools)), Some(at_ms), None)
        .await
        .unwrap_or_else(|refusal| panic!("the step was refused: {refusal:?}"))
        .expect("the session's plan names a compaction provider")
}

/// The host fails the active run's turn with OpenCode 2's stored error for a provider's
/// 400, and the runner observes it.
async fn refuse(f: &Fixture, key: &str, message: &str, body: Option<&str>) {
    let mut error = json!({"type": "provider.invalid-request", "message": message, "status": 400});
    if let Some(body) = body {
        error["response"] = json!({"body": body});
    }
    *f.host.failed_turn.lock().unwrap() = Some(error);
    f.host.stop_turn(&f.host.only());
    f.observe(key).await;
    *f.host.failed_turn.lock().unwrap() = None;
}

async fn until(what: &str, done: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !done() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting for {what}"));
}

fn kept(f: &Fixture, key: &str) -> Option<KeptRefusal> {
    f.runner
        .compaction()
        .unwrap()
        .sessions
        .store_for_test()
        .load(key)
        .unwrap()
        .setup
        .length_refusal
}

async fn run_status(f: &Fixture, run_id: &str) -> Value {
    f.call(&stand_in::owner(), "run.status", json!({"run_id": run_id}))
        .await
        .unwrap()
}

#[tokio::test(start_paused = true)]
async fn recorded_provider_media_refusal_ends_the_run_and_rides_only_media() {
    let (f, mc, key) = session().await;
    mc.provides
        .lock()
        .unwrap()
        .push(cortexkit_role_compaction::COMPACTION_MEDIA_LIMITS_PROVIDES.into());
    let run = f.runner.active_run_id(&key).unwrap();
    step(&f, &key, 100).await;
    let body =
        include_str!("../../../thalamus-harness-module/test-vectors/provider-media-refusals-v2/anthropic-count-400.json");
    refuse(&f, &key, "provider rejected the request", Some(body)).await;
    let status = run_status(&f, &run).await;
    assert_eq!(status["state"], "error");
    assert_eq!(
        status["error"]["provider_code"], "media_limit_exceeded",
        "{status}"
    );
    assert_eq!(status["error"]["detail"], provider_media_limit());
    until("the media ride", || {
        !mc.calls_to("compaction.ride").is_empty()
    })
    .await;
    let rides = mc.calls_to("compaction.ride");
    assert_eq!(rides.len(), 1);
    assert_eq!(rides[0]["params"]["causes"], json!(["media_over_limit"]));
    assert_eq!(
        rides[0]["params"]["media_over"],
        json!([{"limit":"count","value":600,"actual":601}])
    );
    assert!(kept(&f, &key).is_none());
}

#[tokio::test(start_paused = true)]
async fn provider_media_refusal_keeps_private_upstream_text_out_of_run_status() {
    let (f, _, key) = session().await;
    let run = f.runner.active_run_id(&key).unwrap();
    step(&f, &key, 100).await;
    let marker = "PRIVATE-ATTACHMENT-URL-FROM-PROVIDER";
    let body = json!({"error":{"code":"max_images_per_request","message":marker}});
    refuse(
        &f,
        &key,
        "provider rejected the request",
        Some(&body.to_string()),
    )
    .await;
    let status = run_status(&f, &run).await;
    assert_eq!(status["state"], "error");
    assert_eq!(status["error"]["provider_code"], "media_limit_exceeded");
    assert_eq!(status["error"]["detail"], provider_media_limit());
    assert!(status["error"]["message"]
        .as_str()
        .unwrap()
        .contains("too many images"));
    assert!(!status.to_string().contains(marker));
}

fn provider_media_limit() -> Value {
    json!({"limit":"count","causes":[{
        "code":"too_much_attached","group":"limit","module":"llm-runner","started":"yes"
    }]})
}

/// A provider's length refusal ends the run `error` / `context_overflow` with the
/// provider's message as it is, and the session's compaction provider is asked once, at
/// once, for a smaller view: `over_limit` with the provider's count, and with no count
/// when the provider stated none. The refusal is kept in the session's stored
/// compaction state. The calls are recorded as samples.
#[tokio::test(start_paused = true)]
async fn a_length_refusal_ends_context_overflow_and_rides_once_with_the_providers_count() {
    let mut recordings = Vec::new();
    for (message, body, count) in [
        (ANTHROPIC_MESSAGE, Some(ANTHROPIC_BODY), Some(213_456)),
        ("Prompt is too long", None, None),
    ] {
        let (f, mc, key) = session().await;
        let run_id = f.runner.active_run_id(&key).unwrap();
        step(&f, &key, 100).await;
        refuse(&f, &key, message, body).await;

        let status = run_status(&f, &run_id).await;
        assert_eq!(status["state"], "error", "{status}");
        assert_eq!(status["error"]["class"], "permanent", "{status}");
        assert_eq!(
            status["error"]["provider_code"], "context_overflow",
            "{status}"
        );
        assert_eq!(status["error"]["message"], message, "{status}");
        assert_eq!(
            status["error"]["provider_detail_code"], "provider.invalid-request",
            "{status}"
        );
        assert_eq!(status["error"]["status"], 400, "{status}");
        assert_eq!(
            status["error"]["detail"],
            json!({"causes":[{
                "code":"chat_too_long","group":"limit","module":"llm-runner","started":"yes",
                "values":{"model":{"id":"claude-opus-5"}}
            }]})
        );
        assert!(status.get("reason").is_none(), "{status}");
        assert!(status.get("context_ceiling").is_none(), "{status}");

        until("the ride after the refusal", || {
            !mc.calls_to("compaction.ride").is_empty()
        })
        .await;
        let rides = mc.calls_to("compaction.ride");
        assert_eq!(rides.len(), 1, "{rides:?}");
        let ride = &rides[0]["params"];
        assert_eq!(ride["causes"], json!(["over_limit"]), "{ride}");
        assert_eq!(ride["deadline_ms"], 30_000, "{ride}");
        assert_eq!(
            ride.get("request_tokens").and_then(Value::as_u64),
            count,
            "{ride}"
        );
        assert_eq!(
            kept(&f, &key),
            Some(KeptRefusal {
                request_tokens: count,
                applied_version: None,
                ride_owed: true,
            })
        );
        // Nothing more rides until the session's next request.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(mc.calls_to("compaction.ride").len(), 1);
        assert_eq!(f.runner.run_start_asks(&key), Some("refused"));

        let name = match count {
            Some(_) => "01-ride-after-refusal-with-count.json",
            None => "02-ride-after-refusal-without-count.json",
        };
        recordings.push((name, pretty(ride)));
        if count.is_some() {
            let legacy =
                crate::runner::causes::without_causes_for_test(run_status(&f, &run_id)).await;
            recordings.push(("03-context-overflow-run-status.json", pretty(&legacy)));
        }
    }
    recordings.sort();
    pin_recordings(&recordings);
}

/// The ride after a refusal answered `nothing`: the session's next run's first request
/// asks the module and rides `over_limit` again with the same count, also after a
/// restart of the module, which reads the refusal back from the store. Once that request
/// has ridden, no later one rides on it.
#[tokio::test]
async fn a_ride_answered_nothing_makes_the_next_runs_first_request_ride_again() {
    let (mut f, mc, key) = session().await;
    step(&f, &key, 100).await;
    refuse(&f, &key, ANTHROPIC_MESSAGE, Some(ANTHROPIC_BODY)).await;
    until("the ride after the refusal", || {
        !mc.calls_to("compaction.ride").is_empty()
    })
    .await;
    tokio::time::sleep(Duration::from_millis(200)).await;

    assert_eq!(f.runner.run_start_asks(&key), Some("refused"));
    f.restart();
    attach_to_runner(&f.runner, &f.store, &mc);
    // The restarted module reads the refusal back; its first request asks for Setup too.
    assert!(f
        .runner
        .compaction()
        .unwrap()
        .sessions
        .refusal_rides(&key)
        .unwrap());
    assert_eq!(f.runner.run_start_asks(&key), Some("setup"));
    send(&f, "second").await;
    let plan = step(&f, &key, 200).await;
    assert_eq!(plan.rode, ["OverLimit"]);
    let rides = mc.calls_to("compaction.ride");
    assert_eq!(rides.len(), 2, "{rides:?}");
    assert_eq!(rides[1]["params"]["causes"], json!(["over_limit"]));
    assert_eq!(rides[1]["params"]["request_tokens"], 213_456);
    assert_eq!(
        kept(&f, &key).map(|kept| kept.ride_owed),
        Some(false),
        "the refusal stays kept until a view applies, owing no more rides"
    );
    assert_eq!(f.runner.run_start_asks(&key), None);

    let plan = step(&f, &key, 300).await;
    assert!(plan.rode.is_empty(), "{:?}", plan.rode);
    assert_eq!(mc.calls_to("compaction.ride").len(), 2);
}

/// A view the ride after a refusal brings is kept as one handed over with
/// `session.apply_view` is: no request rides on the refusal again, the next step applies
/// the view and renders from it, and the refusal is no longer kept.
#[tokio::test]
async fn a_view_the_refusal_ride_brings_applies_at_the_next_step_and_clears_the_refusal() {
    let (f, mc, key) = session().await;
    step(&f, &key, 100).await;
    let view = cortexkit_role_compaction::view::View::seal(1, Vec::new());
    *mc.ride_view.lock().unwrap() = Some(serde_json::to_value(view).unwrap());
    refuse(&f, &key, ANTHROPIC_MESSAGE, Some(ANTHROPIC_BODY)).await;
    let sessions = &f.runner.compaction().unwrap().sessions;
    until("the ride's view kept", || {
        sessions
            .views(&key)
            .unwrap()
            .pending
            .as_ref()
            .is_some_and(|view| view.version == 1)
            && !sessions.refusal_rides(&key).unwrap()
    })
    .await;
    *mc.ride_view.lock().unwrap() = None;
    assert!(kept(&f, &key).is_some());
    assert_eq!(f.runner.run_start_asks(&key), Some("view"));

    send(&f, "second").await;
    let plan = step(&f, &key, 200).await;
    assert_eq!(plan.view_version, Some(1));
    assert!(plan.rode.is_empty(), "{:?}", plan.rode);
    assert_eq!(mc.calls_to("compaction.ride").len(), 1);
    assert_eq!(kept(&f, &key), None);
}

fn pretty(value: &Value) -> String {
    format!("{}\n", serde_json::to_string_pretty(value).unwrap())
}

/// Compare `recordings` with the published samples, or write them when
/// `THALAMUS_RECORD_DIR` names a folder (relative to the repository root), with the
/// README and SHA256SUMS.
fn pin_recordings(recordings: &[(&str, String)]) {
    let published = Path::new(VECTORS);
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
    for (name, text) in recordings {
        if let Some(dir) = &record_dir {
            std::fs::write(dir.join(name), text).unwrap();
        } else {
            assert_eq!(
                std::fs::read_to_string(published.join(name)).unwrap(),
                *text,
                "{name} differs from what the runner sends; publish a new sample version"
            );
        }
        sums.push_str(&format!("{:x}  {name}\n", Sha256::digest(text.as_bytes())));
    }
    let readme = std::fs::read(published.join("README.md")).unwrap();
    sums.push_str(&format!("{:x}  README.md\n", Sha256::digest(&readme)));
    if let Some(dir) = record_dir {
        // The README is written by hand; it is copied only into another folder.
        if std::fs::read(dir.join("README.md")).ok().as_ref() != Some(&readme) {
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
