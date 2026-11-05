use super::*;
use std::time::Duration;

fn accepted(f: &Fixture) {
    install(f);
    f.provider.command_replies.lock().unwrap().insert(
        "ctx-status".into(),
        json!({"state":"accepted","text":"working","job":"job"}),
    );
}

fn count(f: &Fixture, module: &str, name: &str) -> usize {
    f.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(m, body)| m == module && body["name"] == name)
        .count()
}

async fn received(f: &Fixture, module: &str, name: &str, target: usize) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while count(f, module, name) < target {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

fn invoke_task(f: &Fixture, id: &str) -> tokio::task::JoinHandle<Result<Value, Refusal>> {
    let runner = f.runner.clone();
    let body = json!({"method":ops::SESSION_USER_COMMAND,"params":invoke(id)}).to_string();
    tokio::spawn(async move {
        runner
            .dispatch(&owner(), body.as_bytes())
            .await
            .map(|wire| serde_json::from_str(&wire).unwrap())
    })
}

#[tokio::test(start_paused = true)]
async fn user_command_invoke_releases_model_step_lock_and_duplicates_wait() {
    let h = super::super::compaction_tests::hosted();
    let f = &h.f;
    install(f);
    admit(f, plan(&["magic-context"], None)).await.unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.command_gate.lock().unwrap() = Some(gate.clone());
    let first = invoke_task(f, "blocked");
    received(f, "magic-context", "user_command.invoke", 1).await;
    let duplicate = invoke_task(f, "blocked");
    let body = json!({"method":ops::SESSION_USER_COMMAND,"params":invoke("blocked")}).to_string();
    let refusal = tokio::time::timeout(
        Duration::from_millis(500),
        f.runner.dispatch_with_deadline(
            &owner(),
            body.as_bytes(),
            tokio::time::Instant::now() + Duration::from_millis(100),
        ),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        refusal.code, "transient",
        "a live invocation must not be called outcome_unknown"
    );
    let step = tokio::time::timeout(Duration::from_secs(1), h.step())
        .await
        .expect("user command held the model-step lock");
    assert!(matches!(
        step,
        super::compaction_tests::StepOutcome::Send(_)
    ));
    assert!(!first.is_finished() && !duplicate.is_finished());
    gate.add_permits(1);
    assert_eq!(
        first.await.unwrap().unwrap(),
        duplicate.await.unwrap().unwrap()
    );
    assert_eq!(invocations(f).len(), 1);
}

#[tokio::test]
async fn user_command_pull_releases_model_step_lock_and_sweep_other_sessions() {
    let h = super::super::compaction_tests::hosted();
    let f = &h.f;
    accepted(f);
    admit(f, plan(&["magic-context"], None)).await.unwrap();
    let first = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("slow"))
        .await
        .unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    f.provider
        .pull_gates
        .lock()
        .unwrap()
        .insert("magic-context".into(), gate.clone());
    f.clock.fetch_add(5000, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(30), f.runner.sweep())
        .await
        .expect("module pull stalled the sweep");
    received(f, "magic-context", "late_results", 1).await;
    let step = tokio::time::timeout(Duration::from_secs(30), h.step())
        .await
        .expect("module pull held the model-step lock");
    assert!(matches!(
        step,
        super::compaction_tests::StepOutcome::Send(_)
    ));
    let latest = tokio::time::timeout(
        Duration::from_secs(30),
        f.call(
            &owner(),
            ops::SESSION_USER_COMMAND_STATUS,
            status(&first["call_key"]),
        ),
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(latest["state"], "accepted");
    let mut other = owner();
    other.identity.session = "s2".into();
    f.provider
        .commands
        .lock()
        .unwrap()
        .insert("aft".into(), json!([command()]));
    let mut request = send("other session", "other");
    request["plan"] = plan(&["aft"], None);
    f.call(&other, ops::SESSION_SEND, request).await.unwrap();
    let mut request = invoke("fast");
    request["session_ref"] = json!(other.session_ref().unwrap());
    let fast = f
        .call(&other, ops::SESSION_USER_COMMAND, request)
        .await
        .unwrap();
    f.provider.late.lock().unwrap().push(json!({"kind":"result","event_id":"fast","call_key":fast["call_key"],"result":{"state":"done","text":"fast result"}}));
    f.clock.fetch_add(5000, Ordering::SeqCst);
    tokio::time::timeout(Duration::from_secs(30), f.runner.sweep())
        .await
        .expect("slow provider stalled another session");
    received(f, "aft", "late_results", 1).await;
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let answer = f
                .call(
                    &other,
                    ops::SESSION_USER_COMMAND_STATUS,
                    json!({"session_ref":other.session_ref().unwrap(),"call_key":fast["call_key"]}),
                )
                .await
                .unwrap();
            if answer["state"] == "done" {
                assert_eq!(answer["text"], "fast result");
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
    gate.add_permits(1);
    drain_pulls(f).await;
}

/// At most four commands pull at once, and a sweep starts no more while they do. Their
/// reads of one provider's late-results feed take turns, since the module reads each
/// feed through one poller: one request reaches the provider at a time. A pull asks that
/// poller for a read that starts after it asks, and pulls asking before that read starts
/// share it, so the provider sees three reads: the module's own first read of the feed
/// at the first sweep, one shared by the first four pulls, and one shared by the last
/// two. Every command is still pulled: each takes the progress entry the feed holds for
/// it.
#[tokio::test]
async fn user_command_pulls_have_a_global_non_queuing_concurrency_bound() {
    let f = fixture();
    accepted(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let mut keys = Vec::new();
    for id in 0..6 {
        let answer = f
            .call(
                &owner(),
                ops::SESSION_USER_COMMAND,
                invoke(&format!("job-{id}")),
            )
            .await
            .unwrap();
        f.provider
            .late
            .lock()
            .unwrap()
            .push(json!({"kind":"progress",
            "event_id":format!("progress-{id}"),"call_key":answer["call_key"],
            "text":format!("progress {id}")}));
        keys.push(answer["call_key"].clone());
    }
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    f.provider
        .pull_gates
        .lock()
        .unwrap()
        .insert("magic-context".into(), gate.clone());
    f.clock.fetch_add(5000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_eq!(f.runner.command_tasks.active_pulls(), 4);
    received(&f, "magic-context", "late_results", 1).await;
    f.runner.sweep().await;
    for _ in 0..50 {
        tokio::task::yield_now().await;
    }
    assert_eq!(f.runner.command_tasks.active_pulls(), 4);
    assert_eq!(count(&f, "magic-context", "late_results"), 1);
    gate.add_permits(1);
    drain_pulls(&f).await;
    f.runner.sweep().await;
    assert_eq!(
        f.runner.command_tasks.active_pulls(),
        2,
        "a later sweep pulls the two commands the bound left out"
    );
    drain_pulls(&f).await;
    assert_eq!(count(&f, "magic-context", "late_results"), 3);
    for (id, key) in keys.iter().enumerate() {
        let status = f
            .call(&owner(), ops::SESSION_USER_COMMAND_STATUS, status(key))
            .await
            .unwrap();
        assert_eq!(
            status["progress"],
            json!([format!("progress {id}")]),
            "command {id} wasn't pulled"
        );
    }
}

#[tokio::test]
async fn user_command_idle_sweeps_and_unchanged_pulls_make_no_write_transactions() {
    for ended in [false, true] {
        let f = fixture();
        admit(&f, plan(&["magic-context"], None)).await.unwrap();
        f.host.answer(&f.host.only(), "done", None);
        f.call(&owner(), ops::SESSION_HEAD, json!({}))
            .await
            .unwrap();
        if ended {
            f.runner.erase(&owner()).await.unwrap();
        }
        f.runner.sweep().await;
        let before = f.runner.store.write_transactions();
        for _ in 0..5 {
            f.runner.sweep().await;
        }
        assert_eq!(
            f.runner.store.write_transactions(),
            before,
            "an idle sweep opened a write transaction (ended={ended})"
        );
    }
    let f = fixture();
    accepted(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), ops::SESSION_HEAD, json!({}))
        .await
        .unwrap();
    f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("open"))
        .await
        .unwrap();
    f.clock.fetch_add(5000, Ordering::SeqCst);
    f.runner.sweep().await;
    drain_pulls(&f).await;
    let before = f.runner.store.write_transactions();
    for _ in 0..3 {
        f.clock.fetch_add(5000, Ordering::SeqCst);
        f.runner.sweep().await;
        drain_pulls(&f).await;
    }
    assert_eq!(
        f.runner.store.write_transactions(),
        before,
        "an unchanged empty pull rewrote its record"
    );
}

#[tokio::test]
async fn user_command_hour_cutoff_is_unknown_from_first_accepted_reply() {
    let f = fixture();
    accepted(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.command_gate.lock().unwrap() = Some(gate.clone());
    let task = invoke_task(&f, "hour");
    received(&f, "magic-context", "user_command.invoke", 1).await;
    f.clock.fetch_add(20 * 60 * 1000, Ordering::SeqCst);
    gate.add_permits(1);
    let first = task.await.unwrap().unwrap();
    f.clock.fetch_add(60 * 60 * 1000 - 1, Ordering::SeqCst);
    assert_eq!(
        ready_status(&f, &first["call_key"]).await.unwrap()["state"],
        "accepted"
    );
    f.clock.fetch_add(1, Ordering::SeqCst);
    let unknown = ready_status(&f, &first["call_key"]).await.unwrap();
    let unknown: cortexkit_role_llm_runner::user_commands::UserCommandStatus =
        serde_json::from_value(unknown).unwrap();
    assert!(unknown.is_outcome_unknown());
    assert_eq!(
        f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("hour"))
            .await
            .unwrap()["reply"]["state"],
        cortexkit_role_llm_runner::user_commands::OUTCOME_UNKNOWN
    );
    assert!(
        unknown.text.contains("No result arrived within one hour")
            && unknown.text.contains("may still be running")
    );
}

#[tokio::test]
async fn user_command_not_started_is_definitive_failure() {
    let f = fixture();
    accepted(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let first = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("not-started"))
        .await
        .unwrap();
    f.provider
        .late
        .lock()
        .unwrap()
        .push(json!({"kind":"not_started","event_id":"not-started","call_key":first["call_key"]}));
    f.clock.fetch_add(5000, Ordering::SeqCst);
    let answer = ready_status(&f, &first["call_key"]).await.unwrap();
    assert_eq!(answer["state"], "failed");
    assert_eq!(
        answer["text"],
        "The provider reports this command never started."
    );
}

#[tokio::test]
async fn user_command_expired_result_is_unknown_not_failure() {
    let f = fixture();
    accepted(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let first = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("expired"))
        .await
        .unwrap();
    f.provider
        .late
        .lock()
        .unwrap()
        .push(json!({"kind":"expired","event_id":"expired","call_key":first["call_key"]}));
    f.clock.fetch_add(5000, Ordering::SeqCst);
    let unknown = ready_status(&f, &first["call_key"]).await.unwrap();
    assert_eq!(
        unknown["state"],
        cortexkit_role_llm_runner::user_commands::OUTCOME_UNKNOWN
    );
    assert!(unknown["text"].as_str().unwrap().contains("result expired"));
    f.clock.fetch_add(24 * 60 * 60 * 1000 - 1, Ordering::SeqCst);
    assert_eq!(ready_status(&f, &first["call_key"]).await.unwrap(), unknown);
    f.clock.fetch_add(1, Ordering::SeqCst);
    assert_eq!(
        ready_status(&f, &first["call_key"]).await.unwrap_err().code,
        errors::UNKNOWN_INVOCATION
    );
    // The module's own first read of the feed, at the first status call's sweep of the
    // session, and the command's one pull: a finished command is not pulled again.
    assert_eq!(count(&f, "magic-context", "late_results"), 2);
}

#[tokio::test(start_paused = true)]
async fn user_command_before_forward_timeout_or_restart_is_failed() {
    for restart in [false, true] {
        let mut f = fixture();
        install(&f);
        admit(&f, plan(&["magic-context"], None)).await.unwrap();
        *f.provider.command_open_gate.lock().unwrap() =
            Some(Arc::new(tokio::sync::Semaphore::new(0)));
        let task = invoke_task(&f, "not-forwarded");
        tokio::time::timeout(Duration::from_secs(1), async {
            while !f
                .provider
                .opened
                .lock()
                .unwrap()
                .iter()
                .any(|(_, session, _)| session.is_some())
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        if restart {
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
            f.runner.command_tasks.abort_invocations();
            f.restart();
        } else {
            assert_eq!(task.await.unwrap().unwrap()["reply"]["state"], "failed");
        }
        let first = f
            .call(&owner(), ops::SESSION_USER_COMMAND, invoke("not-forwarded"))
            .await
            .unwrap();
        assert_eq!(first["reply"]["state"], "failed");
        assert_eq!(
            f.call(
                &owner(),
                ops::SESSION_USER_COMMAND_STATUS,
                status(&first["call_key"])
            )
            .await
            .unwrap()["state"],
            "failed"
        );
        assert!(invocations(&f).is_empty());
    }
}

#[tokio::test]
async fn user_command_missing_stored_reply_refuses_without_panicking() {
    let f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let first = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("malformed"))
        .await
        .unwrap();
    f.store.with_conn(|conn|conn.execute("UPDATE harness_runner_user_command SET record=json_remove(record,'$.latest') WHERE call_key=?1",[first["call_key"].as_str().unwrap()])).unwrap();
    let refusal = f
        .call(
            &owner(),
            ops::SESSION_USER_COMMAND_STATUS,
            status(&first["call_key"]),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "transient");
    assert!(refusal.message.contains("Stored user-command reply"));
}

#[tokio::test]
async fn user_command_event_dedupe_is_bounded_even_for_large_ids() {
    let f = fixture();
    accepted(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let first = f
        .call(&owner(), ops::SESSION_USER_COMMAND, invoke("bounded"))
        .await
        .unwrap();
    for i in 0..400 {
        f.provider.late.lock().unwrap().push(json!({"kind":"progress","event_id":format!("{}-{i}","x".repeat(1000)),"call_key":first["call_key"],"text":format!("progress-{i}")}));
    }
    for _ in 0..4 {
        f.clock.fetch_add(5000, Ordering::SeqCst);
        ready_status(&f, &first["call_key"]).await.unwrap();
    }
    let rows: Vec<Value> = f
        .runner
        .store
        .snapshot(&owner().session_ref().unwrap(), |tx| tx.user_commands())
        .unwrap();
    let seen = rows[0]["seen"].as_array().unwrap();
    assert_eq!(seen.len(), 256);
    assert!(seen.iter().all(|id| id.as_str().unwrap().len() == 64));
    assert_eq!(
        rows[0]["progress"],
        json!((380..400)
            .map(|i| format!("progress-{i}"))
            .collect::<Vec<_>>())
    );
    let duplicate = f.provider.late.lock().unwrap().last().unwrap().clone();
    f.provider.late.lock().unwrap().push(duplicate);
    f.clock.fetch_add(5000, Ordering::SeqCst);
    assert_eq!(
        ready_status(&f, &first["call_key"]).await.unwrap()["progress"],
        rows[0]["progress"]
    );
}

#[tokio::test]
async fn user_command_abandoned_caller_does_not_lose_the_live_answer() {
    let f = fixture();
    install(&f);
    admit(&f, plan(&["magic-context"], None)).await.unwrap();
    let gate = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.command_gate.lock().unwrap() = Some(gate.clone());
    let caller = invoke_task(&f, "abandoned");
    received(&f, "magic-context", "user_command.invoke", 1).await;
    caller.abort();
    assert!(caller.await.unwrap_err().is_cancelled());
    let duplicate = invoke_task(&f, "abandoned");
    gate.add_permits(1);
    assert_eq!(duplicate.await.unwrap().unwrap()["reply"]["state"], "done");
    assert_eq!(invocations(&f).len(), 1);
}

#[tokio::test]
async fn user_command_io_completion_never_resurrects_deleted_rows() {
    for pull in [false, true] {
        let f = fixture();
        accepted(&f);
        admit(&f, plan(&["magic-context"], None)).await.unwrap();
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let task = if pull {
            f.call(&owner(), ops::SESSION_USER_COMMAND, invoke("deleted"))
                .await
                .unwrap();
            f.provider
                .pull_gates
                .lock()
                .unwrap()
                .insert("magic-context".into(), gate.clone());
            f.clock.fetch_add(5000, Ordering::SeqCst);
            f.runner.sweep().await;
            received(&f, "magic-context", "late_results", 1).await;
            None
        } else {
            *f.provider.command_gate.lock().unwrap() = Some(gate.clone());
            let task = invoke_task(&f, "deleted");
            received(&f, "magic-context", "user_command.invoke", 1).await;
            Some(task)
        };
        tokio::time::timeout(Duration::from_secs(30), f.runner.erase(&owner()))
            .await
            .unwrap()
            .unwrap();
        gate.add_permits(1);
        if let Some(task) = task {
            assert_eq!(
                task.await.unwrap().unwrap_err().code,
                errors::UNKNOWN_INVOCATION
            );
        }
        drain_pulls(&f).await;
        let remaining: i64 = f
            .store
            .with_conn(|conn| {
                conn.query_row(
                    "SELECT count(*) FROM harness_runner_user_command",
                    [],
                    |row| row.get(0),
                )
            })
            .unwrap();
        assert_eq!(
            remaining, 0,
            "completed module I/O recreated erased user text"
        );
    }
}
