//! `generation.temperature` (llm-runner 9.3.1) holds for the run of the send that names it.
use super::stand_in::{fixture_for, owner, Fixture};
use super::*;

fn send(harness: &str, id: &str, temperature: Option<Value>) -> Value {
    let model = if harness == host::ANTIGRAVITY {
        json!({"provider": "google", "model": "antigravity-gemini-4-neon"})
    } else {
        json!({"provider": "anthropic", "model": "claude-opus-5"})
    };
    let mut send = json!({"prompt": id, "send_id": id, "model": model});
    if let Some(temperature) = temperature {
        send["generation"] = json!({ "temperature": temperature });
    }
    send
}

fn binding(harness: &str) -> Binding {
    let mut binding = owner();
    binding.identity = BindIdentity::new(harness, "s1");
    binding
}

/// The running run and the temperature it keeps.
fn running(f: &Fixture, session: &str) -> (String, Option<f64>) {
    let run = f.runner.active_run_id(session).unwrap();
    let record = f.runner.store.read(session, |tx| tx.run::<RunRecord>(&run));
    let asked = record.unwrap().unwrap().temperature.map(|kept| kept.asked);
    (run, asked)
}

#[tokio::test]
async fn each_harness_keeps_a_sends_temperature_with_its_run_and_refuses_a_wrong_one() {
    let mut refusals = serde_json::Map::new();
    for harness in [
        host::OPENCODE2,
        host::PI,
        host::CLAUDE_CODE,
        host::ANTIGRAVITY,
    ] {
        let f = fixture_for(harness);
        let binding = binding(harness);
        let session = binding.session_ref().unwrap();
        let before = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        for (name, value) in [
            ("above-two", json!(2.01)),
            ("negative", json!(-0.5)),
            ("text", json!("0.5")),
            ("null", Value::Null),
        ] {
            let request = send(harness, "refused", Some(value));
            let refusal = f
                .call(&binding, "session.send", request.clone())
                .await
                .unwrap_err();
            assert_eq!(refusal.code, "invalid_params", "{harness} {name}");
            let field = json!({"field": "generation.temperature"});
            assert_eq!(refusal.detail, Some(field), "{harness} {name}");
            refusals.insert(
                name.into(),
                json!({"generation": request["generation"],
                    "error": {"code": refusal.code, "detail": refusal.detail}}),
            );
        }
        let after = f.store.with_conn(|conn| Ok(conn.total_changes())).unwrap();
        assert_eq!(after, before, "a refused send wrote something");

        f.call(
            &binding,
            "session.send",
            send(harness, "first", Some(json!(0.3))),
        )
        .await
        .unwrap();
        f.handover_finished(&session).await;
        let runs: Vec<RunRecord> = f.runner.store.read(&session, |tx| tx.live_runs()).unwrap();
        assert_eq!(runs[0].temperature.unwrap().asked, 0.3, "{harness}");
    }
    let sample = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../thalamus-harness-module/test-vectors/temperature-v1/refusals.json");
    let sample: Value = serde_json::from_slice(&std::fs::read(sample).unwrap()).unwrap();
    assert_eq!(Value::Object(refusals), sample);
}

#[tokio::test]
async fn a_temperature_holds_for_one_run_and_a_joining_send_may_not_change_it() {
    let f = fixture_for(host::OPENCODE2);
    let binding = binding(host::OPENCODE2);
    let session = binding.session_ref().unwrap();
    let call = async |params: Value| f.call(&binding, "session.send", params).await;
    call(send(host::OPENCODE2, "first", Some(json!(0.3))))
        .await
        .unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    let first = running(&f, &session);
    assert_eq!(first.1, Some(0.3));
    let limits = f.runner.step_limits(&session).unwrap();
    assert_eq!(limits["temperature"], 0.3, "{limits}");
    assert_eq!(limits["every_step"], true, "{limits}");
    assert!(limits["max_output_tokens"].is_null(), "{limits}");
    assert_eq!(f.runner.run_start_asks(&session), Some("limit"));

    let steer = |id: &str, temperature: Option<Value>| {
        let mut steer = send(host::OPENCODE2, id, temperature);
        steer["delivery"] = json!("steer");
        steer
    };
    let refusal = call(steer("other", Some(json!(0.4)))).await.unwrap_err();
    assert_eq!(
        refusal.detail,
        Some(json!({"field": "generation.temperature"}))
    );
    for joining in [steer("same", Some(json!(0.3))), steer("none", None)] {
        call(joining).await.unwrap();
        assert_eq!(running(&f, &session), first);
    }

    // A send that waits for the run's end brings its own temperature, or none.
    call(send(host::OPENCODE2, "second", Some(json!(1.0))))
        .await
        .unwrap();
    assert_eq!(running(&f, &session), first);
    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    f.handover_finished(&session).await;
    f.observe(&session).await;
    let second = running(&f, &session);
    assert_ne!(second.0, first.0);
    assert_eq!(second.1, Some(1.0));
    assert_eq!(f.runner.step_limits(&session).unwrap()["temperature"], 1.0);

    f.host.answer(&f.host.only(), "done");
    f.observe(&session).await;
    assert_eq!(f.runner.step_limits(&session).unwrap(), json!({}));
    call(send(host::OPENCODE2, "third", None)).await.unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    assert_eq!(running(&f, &session).1, None);
    assert_eq!(f.runner.step_limits(&session).unwrap(), json!({}));
}

/// Claude takes no temperature while it thinks, which a run's variant turns on.
#[tokio::test]
async fn a_run_that_thinks_is_answered_no_temperature() {
    let f = fixture_for(host::OPENCODE2);
    let binding = binding(host::OPENCODE2);
    let session = binding.session_ref().unwrap();
    let mut first = send(host::OPENCODE2, "first", Some(json!(0.3)));
    first["model"]["variant"] = json!("high");
    f.call(&binding, "session.send", first).await.unwrap();
    f.handover_finished(&session).await;
    f.observe(&session).await;
    assert_eq!(f.runner.step_limits(&session).unwrap(), json!({}));
}
