//! `reasoning_mode: "persistent"` (llm-runner 9.3.7) on a harness whose program can ask for it.
use super::effort_catalog::{tests::Fusiform, Catalog};
use super::stand_in::{fixture, owner, Fixture};
use super::*;
use std::sync::atomic::Ordering::SeqCst;

const RECORD_DIR: &str = "THALAMUS_RECORD_PERSISTENT_REASONING_DIR";

fn send(id: &str, provider: &str) -> Value {
    json!({"prompt": id, "send_id": id, "model": {"provider": provider, "model": "gpt-6.3-astra"}})
}

fn persistent(id: &str) -> Value {
    let mut send = send(id, "openai-platform");
    send["reasoning_mode"] = json!("persistent");
    send
}

fn serving(takes: bool) -> Fixture {
    let f = fixture();
    f.host.persistent_reasoning.store(true, SeqCst);
    let catalog = Arc::new(Fusiform::default());
    catalog
        .media
        .lock()
        .unwrap()
        .insert("capability.persistent_reasoning".into(), json!(takes));
    f.runner.set_effort_catalog(Catalog::new(catalog));
    f
}

/// Compare `value` with the published sample `name`, or write it when asked to.
fn sample(name: &str, value: &Value) {
    if let Some(folder) = std::env::var_os(RECORD_DIR) {
        let mut text = serde_json::to_string_pretty(value).unwrap();
        text.push('\n');
        std::fs::write(std::path::Path::new(&folder).join(name), text).unwrap();
        return;
    }
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors/persistent-reasoning-v1")
        .join(name);
    let stored: Value = serde_json::from_slice(&std::fs::read(path).unwrap()).unwrap();
    assert_eq!(*value, stored, "{name}");
}

async fn started(f: &Fixture, send: Value) -> String {
    let session = owner().session_ref().unwrap();
    f.call(&owner(), "session.send", send).await.unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    f.runner.active_run_id(&session).unwrap()
}

#[tokio::test]
async fn the_group_is_declared_only_where_the_program_can_ask_for_it() {
    let f = serving(true);
    for on in [true, false] {
        f.host.persistent_reasoning.store(on, SeqCst);
        let described = f.call(&owner(), "role.describe", json!({})).await.unwrap();
        let contract = cortexkit_role_llm_runner::describe::check_describe(&described).unwrap();
        let group = cortexkit_role_llm_runner::capabilities::PERSISTENT_REASONING;
        assert_eq!(contract.declares(group), on);
    }
}

#[tokio::test]
async fn a_send_that_no_model_can_serve_is_refused_and_writes_nothing() {
    let mut effort = persistent("refused");
    effort["model"]["variant"] = json!("high");
    let mut no_tools = persistent("refused");
    no_tools["tools"] = json!([]);
    let mut unknown = persistent("refused");
    unknown["reasoning_mode"] = json!("later");
    let mut sign_in = send("refused", "openai");
    sign_in["reasoning_mode"] = json!("persistent");
    let mut refusals = serde_json::Map::new();
    for (name, takes, request) in [
        ("with-effort", true, effort),
        ("without-tools", true, no_tools),
        ("unknown-mode", true, unknown),
        ("chatgpt-sign-in", true, sign_in),
        ("model-without-the-mode", false, persistent("refused")),
    ] {
        let f = serving(takes);
        let before = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        let sent = f.call(&owner(), "session.send", request.clone()).await;
        let refusal = sent.unwrap_err();
        let after = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        assert_eq!(after, before, "{name} wrote something");
        assert!(f.host.launches.lock().unwrap().is_empty(), "{name}");
        refusals.insert(
            name.into(),
            json!({"send": request, "error": {"code": refusal.code, "detail": refusal.detail}}),
        );
    }
    sample("refusals.json", &Value::Object(refusals));
}

#[tokio::test]
async fn the_mode_holds_for_one_run() {
    let f = serving(true);
    let session = owner().session_ref().unwrap();
    let first = started(&f, persistent("first")).await;
    let limits = f.runner.step_limits(&session).unwrap();
    assert_eq!(limits["reasoning_mode"], "persistent", "{limits}");
    assert_eq!(limits["every_step"], true, "{limits}");
    assert_eq!(f.runner.run_start_asks(&session), Some("limit"));
    let mut joining = persistent("joining");
    joining["delivery"] = json!("steer");
    f.call(&owner(), "session.send", joining).await.unwrap();
    assert_eq!(f.runner.active_run_id(&session).unwrap(), first);

    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let second = started(&f, send("second", "openai-platform")).await;
    assert_ne!(second, first);
    assert_eq!(f.runner.step_limits(&session).unwrap(), json!({}));
    // An ordinary run can't become persistent halfway.
    let mut late = persistent("late");
    late["delivery"] = json!("steer");
    let refusal = f.call(&owner(), "session.send", late).await.unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.detail, Some(json!({"field": "reasoning_mode"})));
}

#[tokio::test]
async fn a_session_without_tools_takes_no_persistent_run_later() {
    let f = serving(true);
    let session = owner().session_ref().unwrap();
    let mut first = send("first", "openai-platform");
    first["tools"] = json!([]);
    started(&f, first).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let sent = f.call(&owner(), "session.send", persistent("second")).await;
    let refusal = sent.unwrap_err();
    assert_eq!(refusal.code, "invalid_params");
    assert_eq!(refusal.detail, Some(json!({"field": "reasoning_mode"})));
}

/// OpenAI cuts a reply at the deadline. OpenCode stores it as a reply that stopped by itself,
/// with OpenAI's reason for the end beside it, and reports that the turn completed.
#[tokio::test]
async fn a_reply_cut_at_the_deadline_ends_its_run_with_an_error() {
    let f = serving(true);
    f.host.retries_failed.store(true, SeqCst);
    let session = owner().session_ref().unwrap();
    let run = started(&f, persistent("first")).await;
    f.host.answer(&f.host.only(), "As far as I got");
    f.host.completes_turns.store(true, SeqCst);
    {
        let mut sessions = f.host.sessions.lock().unwrap();
        let rows = &mut sessions.values_mut().next().unwrap().rows;
        rows.last_mut().unwrap()["rawFinish"] = json!("reasoning_deadline_exceeded");
    }
    f.observe(&session).await;
    let status = f
        .call(&owner(), "run.status", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(status["state"], "error", "{status}");
    let legacy = crate::runner::causes::without_causes_for_test(f.call(
        &owner(),
        "run.status",
        json!({"run_id": run}),
    ))
    .await
    .unwrap();
    sample("deadline-run-error.json", &legacy["error"]);
    let read = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert!(read.to_string().contains("As far as I got"), "{read}");
}

/// OpenCode can ask for a run's first request before the runner knows that it has the prompt,
/// also right after a run without the mode.
#[tokio::test]
async fn the_first_request_has_the_mode_before_the_hand_over_is_known() {
    let f = serving(true);
    let session = owner().session_ref().unwrap();
    started(&f, send("first", "openai-platform")).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    let (entered, arrived) = tokio::sync::oneshot::channel();
    let (go_on, paused) = tokio::sync::oneshot::channel();
    *f.host.pause_next_delivery.lock().unwrap() = Some((entered, paused));
    let sent = persistent("second");
    f.call(&owner(), "session.send", sent).await.unwrap();
    arrived.await.unwrap();
    assert_eq!(f.runner.run_start_asks(&session), Some("limit"));
    let limits = f.runner.step_limits(&session).unwrap();
    assert_eq!(limits["reasoning_mode"], "persistent", "{limits}");
    go_on.send(()).unwrap();
    f.handover_finished(&session).await;
}
