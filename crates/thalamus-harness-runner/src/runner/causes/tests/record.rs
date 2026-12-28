use super::*;
use crate::runner::{
    restart,
    stand_in::{fixture, owner},
    turn_events, RunRecord,
};
use std::{path::PathBuf, sync::atomic::Ordering::SeqCst};

#[tokio::test]
async fn effort_rejection_names_only_the_confirmed_selection() {
    let binding = owner();
    let session = binding.session_ref().unwrap();
    let list: cortexkit_causes::CauseList = serde_json::from_str(include_str!(
        "../../../../../thalamus-harness-module/causes/thalamus-harness.json"
    ))
    .unwrap();
    list.check().unwrap();
    let model =
        json!({"provider":"anthropic-platform","model":"claude-opus-5-6","variant":"xhigh"});
    let message = "Variant unavailable for anthropic-platform/claude-opus-5-6: xhigh";
    let error =
        json!({"provider_code":"provider.no-route", "class":"permanent", "message":message});
    let confirmed = classify::effort_refusal(&error, &model, Some("opencode2")).unwrap();
    list.allows(&confirmed).unwrap();
    for field in ["provider", "model", "variant"] {
        for value in [Value::Null, json!("other")] {
            let mut altered = model.clone();
            altered[field] = value;
            assert!(classify::effort_refusal(&error, &altered, Some("opencode2")).is_none());
        }
    }
    for harness in [None, Some("pi")] {
        assert!(classify::effort_refusal(&error, &model, harness).is_none());
    }
    for (field, value) in [
        ("status", json!(400)),
        ("provider_code", json!("provider.invalid-request")),
        ("message", json!(format!("{message} extra"))),
    ] {
        let mut altered = error.clone();
        altered[field] = value;
        assert!(classify::effort_refusal(&altered, &model, Some("opencode2")).is_none());
    }
    let mut samples = json!({});
    for (case, text) in [("confirmed", message), ("missing", "Variant unavailable")] {
        let f = fixture();
        let sent = f
            .call(
                &binding,
                "session.send",
                json!({"send_id":"fixture-send","prompt":"Synthetic message","model":model}),
            )
            .await
            .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let id = sent["run_id"].as_str().unwrap();
        let native = f.host.only();
        f.host.push(json!({"id":"m_fixture_error","type":"assistant","time":{"created":9000,"completed":9001},"finish":"error","content":[],"error":{"type":"provider.no-route","message":text}}));
        f.host.stop_turn(&native);
        f.observe(&session).await;
        let record = f
            .runner
            .store
            .read(&session, |tx| tx.run::<RunRecord>(id))
            .unwrap()
            .unwrap();
        let status = f
            .call(&binding, "run.status", json!({"run_id":id}))
            .await
            .unwrap();
        let result = f
            .call(&binding, "run.result", json!({"run_id":id}))
            .await
            .unwrap();
        let head = f.call(&binding, "session.head", json!({})).await.unwrap();
        let mut notices = turn_events::notices(
            &f.runner.session(&session).unwrap().unwrap(),
            &[json!({"event":"run_ended","run_id":id,"state":"error"})],
            1,
            9001,
            |_| Some(record.clone()),
        );
        let event: Value = serde_json::from_str(&notices.pop().unwrap().body).unwrap();
        assert_eq!(status["error"]["provider_code"], "provider.no-route");
        let causes = &status["error"]["detail"]["causes"];
        assert_eq!(causes, &result["error"]["detail"]["causes"]);
        assert_eq!(causes, &head["last_run_causes"]);
        assert_eq!(causes, &event["causes"]);
        if case == "confirmed" {
            assert_eq!(
                causes[0],
                confirmed
                    .clone()
                    .with_started(cortexkit_causes::Started::UNKNOWN)
                    .to_json_value(),
                "{status}"
            );
        } else {
            assert!(causes.is_null());
        }
        samples[case] =
            json!({"session.head":head,"run.status":status,"run.result":result,"turn_ended":event});
    }
    if let Some(path) = std::env::var_os("THALAMUS_RECORD_EFFORT") {
        std::fs::write(path, serde_json::to_string_pretty(&samples).unwrap() + "\n").unwrap();
    }
}

async fn refused(
    f: &crate::runner::stand_in::Fixture,
    params: Value,
    code: &str,
    started: &str,
) -> Value {
    let first = f.call(&owner(), "session.send", params.clone()).await;
    let first = serde_json::to_value(first.expect_err(code)).unwrap();
    assert_eq!(first["detail"]["causes"][0]["code"], code, "{first}");
    assert_eq!(first["detail"]["causes"][0]["started"], started, "{first}");
    let again =
        serde_json::to_value(f.call(&owner(), "session.send", params).await.unwrap_err()).unwrap();
    assert_eq!(first, again);
    first
}

#[tokio::test]
async fn runner_causes_public_samples() {
    let binding = owner();
    let session = binding.session_ref().unwrap();
    let send = json!({"send_id":"fixture-send", "prompt":"Synthetic message", "model":{"provider":"anthropic","model":"claude-opus-5"}});
    let mut recording = serde_json::Map::new();
    for (code, unavailable) in [
        (
            "model_missing",
            crate::runner::host::ModelUnavailable::Unknown,
        ),
        (
            "no_sign_in",
            crate::runner::host::ModelUnavailable::NotSignedIn,
        ),
    ] {
        let f = fixture();
        f.host
            .unavailable_models
            .lock()
            .unwrap()
            .insert(("anthropic".into(), "claude-opus-5".into()), unavailable);
        recording.insert(
            code.into(),
            json!({"session.send":refused(&f, send.clone(), code, "no").await}),
        );
        assert!(f.runner.session(&session).unwrap().is_none());
    }
    let f = fixture();
    f.host.not_installed.store(true, SeqCst);
    recording.insert(
        "program_not_there".into(),
        json!({"session.send":refused(&f, send.clone(), "program_not_there", "no").await}),
    );

    let f = fixture();
    f.call(
        &binding,
        "session.send",
        crate::runner::tests::send("First message", "first"),
    )
    .await
    .unwrap();
    f.handover_finished(&session).await;
    f.runner.begin_returning(&session);
    f.runner.set_returning(
        &session,
        crate::agent_data::freeze::Returning::Elsewhere(None),
    );
    recording.insert(
        "chat_elsewhere".into(),
        json!({"session.send":refused(&f, send.clone(), "chat_elsewhere", "unknown").await}),
    );

    for (code, started, error) in [
        (
            "plan_used_up",
            "yes",
            Some(json!({"type":"provider.go-limit", "message":"Synthetic limit", "status":429})),
        ),
        (
            "provider_busy",
            "yes",
            Some(json!({"type":"provider.internal", "message":"Synthetic overload", "status":529})),
        ),
        (
            "provider_unreachable",
            "unknown",
            Some(json!({"type":"provider.transport", "message":"Synthetic transport failure"})),
        ),
        (
            "no_account_fits",
            "unknown",
            Some(json!({"type":"unknown", "message":"Synthetic account refusal"})),
        ),
        (
            "too_much_attached",
            "yes",
            Some(
                json!({"type":"provider.invalid-request", "message":"Synthetic attachment count", "status":400,
            "response":{"body":"{\"error\":{\"code\":\"max_images_per_request\",\"message\":\"Too many images\"}}"}}),
            ),
        ),
        ("cut_by_restart", "unknown", None),
    ] {
        let f = fixture();
        let sent = f
            .call(&binding, "session.send", send.clone())
            .await
            .unwrap();
        f.handover_finished(&session).await;
        f.observe(&session).await;
        let id = sent["run_id"].as_str().unwrap();
        if code == "no_account_fits" {
            let router = crate::routing::tests::Fake::new();
            *router.answer.lock().unwrap() =
                Err(json!({"code":"account_unservable", "detail":{"causes":[
                    {"code":"fixture_account_refused","group":"sign_in","future":{"kept":true}}
                ]}}));
            let relay = crate::routing::Relay::new(router);
            let selection = relay
                .select(
                    &session,
                    id,
                    "anthropic",
                    "claude-opus-5",
                    None,
                    None,
                    None,
                    || 500,
                )
                .await;
            relay.note_selection(&session, id, &selection, true, false);
            f.runner.set_routing(relay);
        }
        let native = f.host.only();
        let state = if let Some(error) = error {
            f.host.push(json!({"id":"m_fixture_error","type":"assistant","time":{"created":9000,"completed":9001},"finish":"error","content":[],"error":error}));
            f.host.stop_turn(&native);
            f.observe(&session).await;
            "error"
        } else {
            f.runner
                .store
                .write(&session, |tx| {
                    let mut run: RunRecord = tx.run_state(id)?.unwrap();
                    restart::end(tx, &mut run, 9_001, "interrupted", Some(restart::LOOP))
                })
                .unwrap();
            "interrupted"
        };
        let record = f
            .runner
            .store
            .read(&session, |tx| tx.run::<RunRecord>(id))
            .unwrap()
            .unwrap();
        let status = f
            .call(&binding, "run.status", json!({"run_id":id}))
            .await
            .unwrap();
        let result = f
            .call(&binding, "run.result", json!({"run_id":id}))
            .await
            .unwrap();
        let head = f.call(&binding, "session.head", json!({})).await.unwrap();
        let path = if state == "error" {
            "/error/detail/causes"
        } else {
            "/causes"
        };
        let list = status
            .pointer(path)
            .unwrap_or_else(|| panic!("{code}: {status}; stored {record:?}"));
        assert_eq!(list[0]["code"], code, "{status}");
        assert_eq!(list[0]["started"], started, "{status}");
        if code == "no_account_fits" {
            assert_eq!(
                list[1],
                json!({"code":"fixture_account_refused","group":"sign_in","module":"router","future":{"kept":true}})
            );
        }
        assert_eq!(result.pointer(path), Some(list));
        assert_eq!(head.get("last_run_causes"), Some(list));
        let mut notices = turn_events::notices(
            &f.runner.session(&session).unwrap().unwrap(),
            &[json!({"event":"run_ended","run_id":id,"state":state})],
            1,
            9001,
            |_| Some(record.clone()),
        );
        let notice = notices.pop().unwrap();
        assert_eq!(notice.event_name, "turn_ended");
        let event: Value = serde_json::from_str(&notice.body).unwrap();
        assert_eq!(event.get("causes"), Some(list));
        recording.insert(code.into(), json!({"run.status":status,"turn_ended":event}));
    }
    let bytes = serde_json::to_string_pretty(&recording).unwrap() + "\n";
    let filename = "cases.json";
    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_CAUSES") {
        let path = PathBuf::from(dir);
        std::fs::create_dir_all(&path).unwrap();
        std::fs::write(path.join(filename), bytes).unwrap();
    } else {
        let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
            .join("../thalamus-harness-module/test-vectors/thalamus-causes-v1");
        assert_eq!(std::fs::read_to_string(dir.join(filename)).unwrap(), bytes);
    }
}

#[tokio::test]
async fn runner_causes_prove_a_stored_run_never_reached_the_model() {
    use cortexkit_role_llm_runner::run::RunError;
    let binding = owner();
    let session = binding.session_ref().unwrap();
    let f = fixture();
    f.runner.hold_host_handover_for_test(&session);
    let sent = f
        .call(
            &binding,
            "session.send",
            crate::runner::tests::send("Synthetic message", "fixture-send"),
        )
        .await
        .unwrap();
    let id = sent["run_id"].as_str().unwrap();
    let mut error = RunError::new("permanent", "the model was not found", "model_unknown")
        .with_provider("fixture-provider");
    error.detail = Some(json!({"model":"fixture-model"}));
    f.runner
        .end_run_before_delivery(&session, id, "start_refused", error)
        .unwrap();
    let status = f
        .call(&binding, "run.status", json!({"run_id":id}))
        .await
        .unwrap();
    assert_eq!(
        status["error"]["detail"]["causes"][0],
        json!({"code":"model_missing","group":"not_found","module":"llm-runner","started":"no",
        "values":{"model":{"id":"fixture-model"},"provider":{"id":"fixture-provider"}}})
    );
}

#[tokio::test]
async fn runner_causes_spending_facts_stay_on_the_stored_run_only() {
    use cortexkit_role_llm_runner::run::RunError;
    let binding = owner();
    let session = binding.session_ref().unwrap();
    let f = fixture();
    f.runner.hold_host_handover_for_test(&session);
    let params = crate::runner::tests::send("Synthetic message", "fixture-spending");
    let sent = f
        .call(&binding, "session.send", params.clone())
        .await
        .unwrap();
    let id = sent["run_id"].as_str().unwrap();
    let mut error = RunError::new(
        "permanent",
        "the spending limit was reached",
        "spend_limit_reached",
    );
    let origin = json!({"code":"spending_limit","group":"limit","module":"router","values":{"until":2000000},"future":"keep"});
    error.detail = Some(json!({"limit":{"resets_at_ms":2000000},"causes":[origin]}));
    f.runner
        .end_run_before_delivery(&session, id, "spend_limit_reached", error)
        .unwrap();
    let record = f
        .runner
        .store
        .read(&session, |tx| tx.run::<RunRecord>(id))
        .unwrap()
        .unwrap();
    let stored = &record.error.as_ref().unwrap()["detail"]["causes"];
    assert_eq!(
        stored[0],
        json!({"code":"spending_limit","group":"limit","module":"llm-runner","started":"no","values":{"until":2000000}})
    );
    assert_eq!(stored[1], origin);
    for method in ["run.status", "run.result"] {
        let reply = f
            .call(&binding, method, json!({"run_id":id}))
            .await
            .unwrap();
        assert_eq!(
            reply["error"]["detail"]["limit"],
            json!({"resets_at_ms":2000000})
        );
        assert!(reply.pointer("/error/detail/causes").is_none());
        assert!(reply.get("causes").is_none());
    }
    let head = f.call(&binding, "session.head", json!({})).await.unwrap();
    assert!(head.get("last_run_causes").is_none());
    let repeated = f.call(&binding, "session.send", params).await.unwrap();
    assert!(repeated.get("causes").is_none());
    assert!(run_event_causes(&record).is_none());
}
