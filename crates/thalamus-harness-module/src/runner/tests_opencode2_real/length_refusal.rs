//! Provider refusals through the real host, plugin, and runner, with a compaction test provider.

use super::*;
use crate::runner::length_refusal_support::{self as evidence, Logs, Model};
use crate::runner::test_providers::Mc;

async fn observe(api: &str, refusal: &'static str, logs: &Logs) {
    let label = format!("length-refusal-opencode2-{api}-{refusal}");
    let mc = Arc::new(Mc::default());
    let mut rig = Rig::start_full(&label, Some(mc.clone()), Default::default(), true, None).await;
    let standin = Model::replace(
        &mut rig._model.0,
        rig.port,
        &evidence::repo().join("probes/opencode/mock_provider.py"),
        refusal,
    );
    let session = format!("ses_length_{api}_{refusal}");
    let binding = rig.binding(&session);
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let selected = if api == "anthropic" {
        json!({"provider": "claude", "model": "claude-opus-5-5"})
    } else {
        model()
    };
    let send = json!({"prompt": "Observe one plain answer.", "send_id": "length-refusal",
        "model": selected, "plan": managed});
    let (status, before) = tokio::join!(
        rig.turn(&binding, send),
        standin.release_after_snapshot(&mc)
    );
    let read = rig
        .call(
            &binding,
            "session.read",
            json!({"from_ordinal": 1, "limit": 50}),
        )
        .await;
    let native = native_of(&rig, &binding);
    let rows = server_api(
        &rig,
        "GET",
        &format!("/api/session/{native}/message?limit=50&order=asc"),
        None,
    );
    evidence::emit(
        &label, &session, &standin, logs, &mc, before,
        json!({"run": status, "session_read": read, "api": api,
            "native_session": native, "log_aliases": [binding.session_ref().unwrap(), native], "host_rows": rows}),
    ).await;
    if refusal == "none" {
        assert_eq!(status["state"], "completed", "{status}");
    }
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
async fn real_opencode2_length_refusal_anthropic() {
    observe("anthropic", "anthropic", &Logs::start()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
async fn real_opencode2_length_refusal_openai() {
    observe("openai", "openai", &Logs::start()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
async fn real_opencode2_length_refusal_control() {
    let logs = Logs::start();
    observe("anthropic", "none", &logs).await;
    observe("openai", "none", &logs).await;
}

/// End to end on OpenCode 2: the stand-in model refuses the first request with the
/// provider's exact body; the run ends `error` / `context_overflow` with the provider's
/// message; the compaction provider gets one ride, `over_limit` with the provider's
/// count, and answers it with a smaller view; the next send's first request is rendered
/// from that view and is answered.
async fn refused_then_rendered_from_the_ride_view(api: &str, message: &str, count: u64) {
    let label = format!("length-refusal-e2e-opencode2-{api}");
    let mc = Arc::new(Mc::default());
    let mut rig = Rig::start_full(&label, Some(mc.clone()), Default::default(), true, None).await;
    let standin = Model::replace(
        &mut rig._model.0,
        rig.port,
        &evidence::repo().join("probes/opencode/mock_provider.py"),
        if api == "anthropic" {
            "anthropic"
        } else {
            "openai"
        },
    );
    let session = format!("ses_length_e2e_{api}");
    let binding = rig.binding(&session);
    let reference = binding.session_ref().unwrap();
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let selected = if api == "anthropic" {
        json!({"provider": "claude", "model": "claude-opus-5-5"})
    } else {
        model()
    };
    let send = json!({"prompt": evidence::FIRST_PROMPT, "send_id": "length-refusal",
        "model": selected, "plan": managed});
    let (status, ()) = tokio::join!(
        rig.turn(&binding, send),
        standin.release_with_ride_view(&mc, evidence::SUMMARY)
    );
    evidence::assert_context_overflow(&status, message, "provider.invalid-request");
    let ride =
        evidence::ride_after_refusal(&mc, || evidence::ride_view_kept(&rig.runner, &reference))
            .await;
    assert_eq!(ride["causes"], json!(["over_limit"]), "{ride}");
    assert_eq!(ride["request_tokens"], count, "{ride}");

    let second = rig
        .turn(
            &binding,
            json!({"prompt": evidence::SECOND_PROMPT, "send_id": "after-refusal"}),
        )
        .await;
    assert_eq!(second["state"], "completed", "{second}");
    evidence::assert_rendered_from_the_view(&standin, true);
    assert_eq!(mc.calls_to("compaction.ride").len(), 1);
    rig.running.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
async fn real_opencode2_length_refusal_rides_and_the_next_send_renders_its_view_anthropic() {
    refused_then_rendered_from_the_ride_view(
        "anthropic",
        "prompt is too long: 213456 tokens > 200000 maximum",
        213_456,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.2 in THALAMUS_OPENCODE2_BIN and python3; loopback stand-in model"]
async fn real_opencode2_length_refusal_rides_and_the_next_send_renders_its_view_openai() {
    refused_then_rendered_from_the_ride_view(
        "openai",
        "However, your messages resulted in 140123 tokens.",
        140_123,
    )
    .await;
}
