//! Exact provider refusals through a real Pi head and its loaded Thalamus extension.

use super::*;
use crate::runner::length_refusal_support::{self as evidence, Logs, Model};
use crate::runner::test_providers::{attach_to_runner, Mc};

async fn observe(api: &str, refusal: &'static str, logs: &Logs) {
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let selected = if api == "anthropic" {
        ("claude", "claude-opus-5-5")
    } else {
        ("probe", "probe")
    };
    let mut pi = start_real_pi_on(&f, &[], None, selected).await;
    let model = Model::replace(
        &mut pi.children.mock,
        pi.port,
        &evidence::repo().join("probes/pi/mock_provider.py"),
        refusal,
    );
    let core = head_binding(&pi.session, "prefrontal-core");
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({
            "send_id": format!("adopt:{identity}"), "plan": plan,
        }),
    )
    .await
    .unwrap();
    let turn = async {
        let send = went_out(
            &f.endpoint.runner,
            &core,
            &json!({
                "send_id": "length-refusal", "prompt": "Observe one plain answer.",
            }),
        )
        .await;
        run_end(&f.endpoint.runner, &core, &send["run_id"]).await
    };
    let (status, before) = tokio::join!(turn, model.release_after_snapshot(&mc));
    pi.events.extend(pi.rx.try_iter());
    let read = call_as(
        &f.endpoint.runner,
        &core,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50}),
    )
    .await
    .unwrap();
    let journal = std::fs::read_to_string(session_file(pi.root.path())).unwrap();
    evidence::emit(
        &format!("length-refusal-pi-{api}-{refusal}"), &pi.session,
        &model, logs, &mc, before,
        json!({"api": api, "run": status, "session_read": read, "log_aliases": [core.session_ref().unwrap()],
            "pi_events": pi.events, "pi_journal": journal,
            "settings": std::fs::read_to_string(pi.root.path().join("agent/settings.json")).unwrap()}),
    ).await;
    if refusal == "none" {
        assert_eq!(status["state"], "completed", "{status}");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN and python3; loopback stand-in model"]
async fn real_pi_length_refusal_anthropic() {
    observe("anthropic", "anthropic", &Logs::start()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN and python3; loopback stand-in model"]
async fn real_pi_length_refusal_openai() {
    observe("openai", "openai", &Logs::start()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN and python3; loopback stand-in model"]
async fn real_pi_length_refusal_control() {
    let logs = Logs::start();
    observe("anthropic", "none", &logs).await;
    observe("openai", "none", &logs).await;
}

/// End to end on Pi: the stand-in model refuses the first request with the provider's
/// exact body; the run ends `error` / `context_overflow` with Pi's `errorMessage`; the
/// compaction provider gets one ride, `over_limit` with the provider's count, and
/// answers it with a smaller view; the next send's first request is rendered from that
/// view and is answered.
async fn refused_then_rendered_from_the_ride_view(api: &str, message: &str, count: u64) {
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let selected = if api == "anthropic" {
        ("claude", "claude-opus-5-5")
    } else {
        ("probe", "probe")
    };
    let mut pi = start_real_pi_on(&f, &[], None, selected).await;
    let model = Model::replace(
        &mut pi.children.mock,
        pi.port,
        &evidence::repo().join("probes/pi/mock_provider.py"),
        if api == "anthropic" {
            "anthropic"
        } else {
            "openai"
        },
    );
    let core = head_binding(&pi.session, "prefrontal-core");
    let reference = core.session_ref().unwrap();
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id": format!("adopt:{identity}"), "plan": plan}),
    )
    .await
    .unwrap();
    let turn = |send_id: &'static str, prompt: &'static str| {
        let runner = f.endpoint.runner.clone();
        let core = core.clone();
        async move {
            let send = went_out(
                &runner,
                &core,
                &json!({"send_id": send_id, "prompt": prompt}),
            )
            .await;
            run_end(&runner, &core, &send["run_id"]).await
        }
    };
    let (status, ()) = tokio::join!(
        turn("length-refusal", evidence::FIRST_PROMPT),
        model.release_with_ride_view(&mc, evidence::SUMMARY)
    );
    evidence::assert_context_overflow(&status, message, "ProviderError");
    let ride = evidence::ride_after_refusal(&mc, || {
        evidence::ride_view_kept(&f.endpoint.runner, &reference)
    })
    .await;
    assert_eq!(ride["causes"], json!(["over_limit"]), "{ride}");
    assert_eq!(ride["request_tokens"], count, "{ride}");

    let second = turn("after-refusal", evidence::SECOND_PROMPT).await;
    assert_eq!(second["state"], "completed", "{second}");
    evidence::assert_rendered_from_the_view(&model, true);
    assert_eq!(mc.calls_to("compaction.ride").len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN and python3; loopback stand-in model"]
async fn real_pi_length_refusal_rides_and_the_next_send_renders_its_view_anthropic() {
    refused_then_rendered_from_the_ride_view(
        "anthropic",
        "prompt is too long: 213456 tokens > 200000 maximum",
        213_456,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned Pi in PI_BIN and python3; loopback stand-in model"]
async fn real_pi_length_refusal_rides_and_the_next_send_renders_its_view_openai() {
    refused_then_rendered_from_the_ride_view(
        "openai",
        "However, your messages resulted in 140123 tokens.",
        140_123,
    )
    .await;
}
