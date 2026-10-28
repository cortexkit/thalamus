use super::*;

async fn start(f: &Fixture, directives: Option<Value>) -> String {
    let mut params = send("hello", "first");
    if let Some(names) = directives {
        params["directives"] = names;
    }
    f.call(&owner(), "session.send", params).await.unwrap()["run_id"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn answer(f: &Fixture, parts: Value, finish: &str) {
    let parent = f.host.session(|s| {
        s.rows
            .iter()
            .rev()
            .map(|row| serde_json::from_str::<Value>(row).unwrap())
            .find(|row| row["info"]["role"] == "user")
            .unwrap()["info"]["id"]
            .clone()
    });
    f.host.push_raw(
        &json!({"info": {"id":"answer", "role":"assistant", "parentID":parent, "finish":finish,
        "time":{"created":5,"completed":6}}, "parts":parts})
        .to_string(),
    );
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().busy = false;
}

async fn surfaces(f: &Fixture, run: &str, state: &str, reason: &str) {
    for method in ["run.result", "run.status"] {
        let value = f
            .call(&owner(), method, json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(value["state"], state, "{method}: {value}");
        assert_eq!(value["reason"], reason, "{method}: {value}");
    }
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["run_id"], run);
    assert_eq!(head["last_run_state"]["reason"], reason);
}

#[tokio::test]
async fn wake_uses_stored_final_text_parts_on_both_surfaces() {
    for (tail, expected) in [
        ("90s\"/>", json!([{"name":"wake","in_ms":90000}])),
        (
            "3m\"> note </wake>",
            json!([{"name":"wake","in_ms":180000,"note":"note"}]),
        ),
        ("0s\"/>", json!([{"name":"wake","error":"bad_duration"}])),
    ] {
        let mut f = fixture();
        let run = start(&f, Some(json!(["wake"]))).await;
        answer(
            &f,
            json!([
                {"id":"a","type":"text","text":"answer <wake in=\""},
                {"id":"r","type":"reasoning","text":"<wake off/>"},
                {"id":"b","type":"text","text":tail}
            ]),
            "stop",
        );
        for restart in [false, true] {
            if restart {
                f.restart();
                f.runner.recover().await.unwrap();
            }
            for method in ["run.result", "run.status"] {
                let result = f
                    .call(&owner(), method, json!({"run_id":run}))
                    .await
                    .unwrap();
                assert_eq!(result["directives"], expected, "{method}: {result}");
                if method == "run.result" {
                    assert_eq!(
                        result["final_message"]["text"],
                        format!("answer <wake in=\"{tail}")
                    );
                }
            }
        }
    }
    let f = fixture();
    let run = start(&f, Some(json!(["wake"]))).await;
    answer(&f, json!([{"type":"text","text":"<wake off/>"}]), "stop");
    let result = f
        .call(&owner(), "run.result", json!({"run_id":run}))
        .await
        .unwrap();
    assert_eq!(result["directives"], json!([{"name":"wake","off":true}]));
}

#[tokio::test]
async fn wake_is_absent_without_opt_in_or_normal_completion() {
    for (requested, finish, expected_state) in [
        (None, "stop", "completed"),
        (Some(json!([])), "stop", "completed"),
        (Some(json!(["wake"])), "tool-calls", "active"),
    ] {
        let f = fixture();
        let run = start(&f, requested).await;
        answer(&f, json!([{"type":"text","text":"<wake off/>"}]), finish);
        for method in ["run.result", "run.status"] {
            let result = f
                .call(&owner(), method, json!({"run_id":run}))
                .await
                .unwrap();
            assert_eq!(result["state"], expected_state);
            assert!(result.get("directives").is_none(), "{method}: {result}");
        }
    }
    for cancel in [false, true] {
        let f = fixture();
        let run = start(&f, Some(json!(["wake"]))).await;
        if cancel {
            f.call(&owner(), "run.cancel", json!({"run_id":run}))
                .await
                .unwrap();
        } else {
            f.runner.shutdown().await.unwrap();
        }
        for method in ["run.result", "run.status"] {
            let result = f
                .call(&owner(), method, json!({"run_id":run}))
                .await
                .unwrap();
            assert!(result.get("directives").is_none(), "{method}: {result}");
        }
    }
}

#[tokio::test]
async fn invalid_directives_refuse_before_writing_and_joining_steers_inherit() {
    for invalid in [
        json!(null),
        json!("wake"),
        json!(["unknown"]),
        json!([1]),
        json!(["wake", "wake"]),
    ] {
        let f = fixture();
        let mut params = send("bad", "bad");
        params["directives"] = invalid;
        let refusal = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.detail.unwrap()["field"], "directives");
        assert_eq!(f.sessions_written(), 0);
    }
    let f = fixture();
    let run = start(&f, Some(json!(["wake"]))).await;
    let before = f.sessions_written();
    let bad = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt":"bad", "send_id":"bad", "delivery":"steer", "directives":[]}),
        )
        .await
        .unwrap_err();
    assert_eq!(bad.detail.unwrap()["field"], "directives");
    assert_eq!(f.sessions_written(), before);
    let reply = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt":"join", "send_id":"join", "delivery":"steer"}),
        )
        .await
        .unwrap();
    assert_eq!(reply["run_id"], run);
    answer(&f, json!([{"type":"text","text":"<wake off/>"}]), "stop");
    assert_eq!(
        f.call(&owner(), "run.result", json!({"run_id":run}))
            .await
            .unwrap()["directives"],
        json!([{"name":"wake","off":true}])
    );
    let next = f
        .call(
            &owner(),
            "session.send",
            json!({"prompt":"next", "send_id":"next"}),
        )
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "<wake off/>", None);
    assert!(f
        .call(&owner(), "run.result", json!({"run_id":next["run_id"]}))
        .await
        .unwrap()
        .get("directives")
        .is_none());
}

#[tokio::test]
async fn tool_positions_count_calls_and_results_locate_the_embedded_part() {
    let f = fixture();
    let run = start(&f, None).await;
    let mut row = json!({"info":{"id":"calls","role":"assistant","time":{"created":5}},
    "parts":[
        {"type":"reasoning","text":"thinking"},
        {"type":"tool","callID":"z","tool":"read","state":{"status":"running","input":{"n":1}}},
        {"type":"text","text":"between"},
        {"type":"tool","callID":"a","tool":"read","state":{"status":"running","input":{"n":2}}}
    ]});
    f.host.push_raw(&row.to_string());
    let during = f
        .call(&owner(), "run.tool_calls", json!({"run_id":run}))
        .await
        .unwrap();
    for (position, call) in during["calls"].as_array().unwrap().iter().enumerate() {
        assert_eq!(call["ordinal"], 1);
        assert_eq!(call["position"], position);
        assert!(call.get("result_ordinal").is_none());
    }
    assert_eq!(during["calls"].as_array().unwrap().len(), 2);
    row["info"]["time"]["completed"] = json!(6);
    row["info"]["finish"] = json!("stop");
    for part in [1, 3] {
        row["parts"][part]["state"]["status"] = json!("completed");
        row["parts"][part]["state"]["output"] = json!(format!("result-{part}"));
    }
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().rows[1] = row.to_string();
    let after = f
        .call(&owner(), "run.tool_calls", json!({"run_id":run}))
        .await
        .unwrap();
    let transcript = f.call(&owner(), "session.read", json!({})).await.unwrap();
    for (position, call) in after["calls"].as_array().unwrap().iter().enumerate() {
        assert_eq!(call["position"], position);
        assert_eq!(call["ordinal"], 1);
        assert_eq!(call["result_ordinal"], 1);
        let entry = &transcript["messages"][call["result_ordinal"].as_u64().unwrap() as usize];
        assert_eq!(
            entry["message"]["parts"][position * 2 + 1]["state"]["output"],
            format!("result-{}", position * 2 + 1)
        );
    }
}

#[tokio::test]
async fn planned_shutdown_reason_survives_restart_on_all_surfaces() {
    let mut f = fixture();
    let run = start(&f, None).await;
    f.runner.shutdown().await.unwrap();
    surfaces(&f, &run, "interrupted", "runner_shutdown").await;
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    surfaces(&f, &run, "interrupted", "runner_shutdown").await;
}

/// A run whose prompt the host hasn't stored yet isn't cut by a planned shutdown: the
/// prompt stays queued for the host across the restart, and the run starts when it
/// lands. Sealing it would report a run interrupted that then runs anyway.
#[tokio::test]
async fn a_queued_run_is_not_sealed_by_a_planned_shutdown() {
    let f = fixture();
    let first = start(&f, None).await;
    // A second send queues behind the running turn: its run waits for its prompt.
    let queued = f
        .call(&owner(), "session.send", send("then", "queued"))
        .await
        .unwrap();
    assert_eq!(queued["state"], "pending", "{queued}");
    f.runner.shutdown().await.unwrap();
    // The running turn is sealed; the queued send still waits for its prompt (a
    // pending send names no run, so its own retry reports it).
    let sealed = f
        .call(&owner(), "run.status", json!({"run_id": first}))
        .await
        .unwrap();
    assert_eq!(sealed["state"], "interrupted", "{sealed}");
    let after = f
        .call(&owner(), "session.send", send("then", "queued"))
        .await
        .unwrap();
    assert_eq!(after, queued, "the queued send was ended by the shutdown");
}

#[tokio::test]
async fn module_death_is_sealed_as_crash_at_next_start() {
    let mut f = fixture();
    let run = start(&f, None).await;
    forget_hosts(&f.host);
    f.restart();
    f.runner.recover().await.unwrap();
    surfaces(&f, &run, "interrupted", "runner_crash").await;
    f.restart();
    f.runner.recover().await.unwrap();
    surfaces(&f, &run, "interrupted", "runner_crash").await;
}

#[tokio::test]
async fn host_exit_while_module_lives_has_its_own_durable_reason() {
    let mut f = fixture();
    let run = start(&f, None).await;
    let id = f.host.only();
    f.host.sessions.lock().unwrap().get_mut(&id).unwrap().ended = true;
    surfaces(&f, &run, "interrupted", "host_exited").await;
    f.restart();
    f.runner.recover().await.unwrap();
    surfaces(&f, &run, "interrupted", "host_exited").await;
}

#[tokio::test]
async fn send_status_never_pauses_and_does_not_resume_a_run() {
    let f = fixture();
    let run = start(&f, None).await;
    for terminal in [false, true] {
        if terminal {
            f.runner.shutdown().await.unwrap();
        }
        let status = f
            .call(&owner(), "send.status", json!({"send_id":"first"}))
            .await
            .unwrap();
        assert_eq!(
            status["state"],
            if terminal { "finished" } else { "active" }
        );
        assert!(status.get("pause_reason").is_none());
        assert_eq!(status["run_id"], run);
    }
}

#[tokio::test]
async fn rendered_tag_prefixes_never_enter_the_wake_parser() {
    use crate::compaction::service::StepOutcome;
    let h = compaction_tests::hosted();
    let mut params = send("hello", "first");
    let mut plan = worker_plan();
    plan["render_tags"] = json!(true);
    params["plan"] = plan;
    params["directives"] = json!(["wake"]);
    let run = h.f.call(&owner(), "session.send", params).await.unwrap()["run_id"].clone();
    answer(
        &h.f,
        json!([
            {"id":"a","type":"text","text":"<wake in=\""},
            {"id":"b","type":"text","text":"90s\"/>"}
        ]),
        "stop",
    );
    let StepOutcome::Send(_) = h.step().await else {
        panic!("no rendered step")
    };
    let page = h.read().await;
    let tags = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["mid"] == "answer")
        .unwrap()["tags"]
        .as_array()
        .unwrap();
    assert_eq!(tags.len(), 2, "both assistant text parts must be numbered");
    for (part, tag) in tags.iter().enumerate() {
        assert_eq!(tag["part"], part.to_string());
        assert!(tag["tag"].as_str().unwrap().starts_with('§'));
    }
    for method in ["run.result", "run.status"] {
        let value =
            h.f.call(&owner(), method, json!({"run_id":run}))
                .await
                .unwrap();
        assert_eq!(value["directives"], json!([{"name":"wake","in_ms":90000}]));
    }
}

#[tokio::test]
async fn max_steps_with_trailing_wake_reports_no_directive() {
    let f = fixture();
    let mut params = send("hello", "first");
    params["directives"] = json!(["wake"]);
    params["stop_when"] = json!({"max_steps":1});
    let run = f.call(&owner(), "session.send", params).await.unwrap()["run_id"].clone();
    answer(
        &f,
        json!([
            {"type":"text","text":"<wake off/>"},
            {"type":"tool","callID":"blocked","tool":"read","state":{"status":"error","input":{},"error":"THALAMUS_TOOL_NOT_EXECUTED: max_steps"}}
        ]),
        "tool-calls",
    );
    for method in ["run.result", "run.status"] {
        let value = f
            .call(&owner(), method, json!({"run_id":run}))
            .await
            .unwrap();
        assert_eq!(value["state"], "max_steps");
        assert!(value.get("directives").is_none());
    }
}

#[tokio::test(start_paused = true)]
async fn blocked_shutdown_sealing_still_tears_down_hosts_and_recovers_as_crash() {
    let mut f = fixture();
    let run = start(&f, None).await;
    let session_ref = owner().session_ref().unwrap();
    let session = f.runner.session(&session_ref).unwrap().unwrap();
    let host = session.host.as_ref().unwrap().id.clone();
    let runner = f.runner.clone();
    let held = runner.lock(&session_ref).await;

    // This independent deadline must fail if the production sealing budget is
    // removed; the host teardown future must run while the session is still locked.
    tokio::time::timeout(
        std::time::Duration::from_secs(6),
        crate::wire::shutdown_with_hosts(Some(&runner), async {
            crate::runner::host::Host::stop(f.host.as_ref(), &session.key, &host)
                .await
                .unwrap();
        }),
    )
    .await
    .expect("blocked sealing prevented timely host teardown");
    assert!(f.host.sessions.lock().unwrap().get(&host.0).unwrap().ended);
    let unsealed: RunRecord = runner
        .store
        .read(&session_ref, |tx| tx.run(&run))
        .unwrap()
        .unwrap();
    assert_eq!(unsealed.state, "active");
    assert!(unsealed.reason.is_none());
    drop(held);

    f.restart();
    f.runner.recover().await.unwrap();
    surfaces(&f, &run, "interrupted", "runner_crash").await;
}

/// Rewrites the run's stored terminal record, as a run ending in that state would leave it.
fn end_run(f: &Fixture, run: &str, state: &str, reason: Option<&str>, error: Option<Value>) {
    let session_ref = owner().session_ref().unwrap();
    f.runner
        .store
        .write(&session_ref, |tx| {
            let mut record: RunRecord = tx.run(run)?.unwrap();
            record.state = state.into();
            record.reason = reason.map(Into::into);
            record.error = error.clone();
            tx.put_run(run, &record)
        })
        .unwrap();
}

#[tokio::test]
async fn head_reports_the_failed_runs_own_error_class_and_timing_without_its_message() {
    let f = fixture();
    let run = start(&f, None).await;
    let error = json!({"class":"transient", "message":"provider said: secret detail",
        "provider_code":"rate_limited", "status":429, "retry_after_secs":1.5,
        "resets_at_ms":1_700_000_000_123u64, "account_ref":"acct-1", "provider":"anthropic",
        "provider_detail_code":"overloaded_error"});
    end_run(&f, &run, "error", None, Some(error));
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["state"], "error", "{head}");
    assert_eq!(
        head["last_run_error"],
        json!({"class":"transient", "retry_after_secs":1.5, "resets_at_ms":1_700_000_000_123u64}),
        "{head}"
    );
    // Same values as `run.status` serves for that run.
    let status = f
        .call(&owner(), "run.status", json!({"run_id":run}))
        .await
        .unwrap();
    for field in ["class", "retry_after_secs", "resets_at_ms"] {
        assert_eq!(
            head["last_run_error"][field], status["error"][field],
            "{field}"
        );
    }
    // The head's own model and spend name the provider by design; the error must not.
    let mut public = head.clone();
    for member in ["model", "usage"] {
        public.as_object_mut().unwrap().remove(member);
    }
    let wire = public.to_string();
    for private in [
        "secret detail",
        "rate_limited",
        "acct-1",
        "overloaded_error",
        "anthropic",
    ] {
        assert!(!wire.contains(private), "{private} leaked: {wire}");
    }

    // An unknown class is kept as written; a delay that is negative is left out, not clamped.
    end_run(
        &f,
        &run,
        "error",
        None,
        Some(
            json!({"class":"brand_new", "message":"m", "provider_code":"p", "retry_after_secs":-1.0}),
        ),
    );
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(
        head["last_run_error"],
        json!({"class":"brand_new"}),
        "{head}"
    );

    // An error state with no stored error reports nothing rather than an invented class.
    end_run(&f, &run, "error", None, None);
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["state"], "error", "{head}");
    assert!(head.get("last_run_error").is_none(), "{head}");

    // Paused, interrupted and completed runs carry none, even beside a stored error.
    for (state, reason) in [
        ("paused", Some("account_changed")),
        ("interrupted", Some("runner_crash")),
        ("completed", None),
    ] {
        end_run(
            &f,
            &run,
            state,
            reason,
            Some(json!({"class":"transient", "message":"m", "provider_code":"p"})),
        );
        let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
        assert_eq!(head["last_run_state"]["state"], state, "{head}");
        assert!(head.get("last_run_error").is_none(), "{state}: {head}");
    }
}
