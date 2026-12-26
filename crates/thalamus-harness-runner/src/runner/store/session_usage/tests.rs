use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::{send, worker_plan};
use crate::runner::{RunRecord, SessionRecord, StepCauseFacts};
use crate::session_events::{Notice, Publisher};
use cortexkit_role_llm_runner::step_events::{decode_step_finished, StepFinished};
use serde_json::{json, Value};
use std::sync::atomic::Ordering;
use std::sync::Arc;

async fn started() -> (Fixture, Arc<Publisher>, String, String) {
    let f = fixture();
    f.host
        .in_place
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let publisher = Publisher::open(f.store.clone(), &crate::session_events::Unreported).unwrap();
    f.runner.set_step_publisher(publisher.clone());
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    let sent = f.call(&owner(), "session.send", params).await.unwrap();
    let key = owner().session_ref().unwrap();
    assert_eq!(sent["state"], "pending", "{sent}");
    // Request facts are recorded only for active runs, after the accepted send is handed over.
    f.handover_finished(&key).await;
    f.observe(&key).await;
    assert_eq!(
        f.runner.active_run_id(&key).as_deref(),
        sent["run_id"].as_str()
    );
    (f, publisher, key, sent["run_id"].as_str().unwrap().into())
}

fn surface(f: &Fixture, key: &str, harness: &str, system: &str, tools: Value) -> SessionRecord {
    let mut session = f.runner.session(key).unwrap().unwrap();
    session.harness = harness.into();
    session.launch.bootstrap.make_mut().system = Some(system.into());
    session
        .frozen
        .make_mut()
        .insert(crate::runner::session_change::HOST_TOOLS.into(), tools);
    f.runner
        .store
        .write(key, |tx| tx.put_session(&session, 1))
        .unwrap();
    session
}

fn floor(f: &Fixture, key: &str, mid: &str) {
    f.runner
        .store
        .write(key, |tx| {
            tx.put_signed_floor(&crate::runner::signed_floor::Floor {
                through_mid: mid.into(),
                through_ordinal: 0,
                tools_digest: "synthetic-tools".into(),
                signed_parts: None,
            })
        })
        .unwrap();
}

fn views(f: &Fixture, key: &str, applied: u64, pending: u64) {
    let store = crate::neutral::store::CompactionStore::open(f.store.clone()).unwrap();
    let mut stored = store.load(key).unwrap();
    Arc::make_mut(&mut stored.views).applied =
        Some(cortexkit_role_compaction::view::View::seal(applied, vec![]));
    Arc::make_mut(&mut stored.views).pending =
        Some(cortexkit_role_compaction::view::View::seal(pending, vec![]));
    store.put(key, &stored).unwrap();
}

async fn step(
    f: &Fixture,
    publisher: &Publisher,
    key: &str,
    run: &str,
    mid: &str,
    ordinal: u64,
) -> (Notice, StepFinished) {
    let session = f.runner.session(key).unwrap().unwrap();
    let row = match session.harness.as_str() {
        "opencode2" => {
            json!({"id": mid, "type": "assistant", "time": {"created": 10, "completed": 20},
            "finish": "stop", "model": {"providerID": "anthropic", "id": "claude-opus-4-5"},
            "tokens": {"input": 11, "output": 7}, "content": [{"type": "text", "text": "step"}]})
        }
        "pi" => json!({"type": "message", "id": mid, "timestamp": "2026-11-04T10:15:41.765Z",
            "message": {"role": "assistant", "provider": "anthropic", "model": "claude-opus-4-5",
                "api": "anthropic-messages",
                "timestamp": 1_793_787_339_000u64, "stopReason": "stop", "content": [],
                "usage": {"input": 11, "output": 7, "cacheRead": 900, "cacheWrite": 0, "totalTokens": 918}}}),
        "claude-code" => {
            json!({"role": "assistant", "content": [{"type": "text", "text": "step"}]})
        }
        _ => unreachable!(),
    };
    let mut facts = crate::runner::store::entry_codec::for_harness(&session.harness)
        .unwrap()
        .decode(&row)
        .run_facts;
    if session.harness == "claude-code" {
        crate::runner::window_ingest::fill_step_facts(
            &mut facts,
            &crate::bridge::shim_v4::StepFacts {
                mid: mid.into(),
                provider: "anthropic".into(),
                model: "claude-opus-4-5".into(),
                input_tokens: Some(11),
                output_tokens: Some(7),
                host_message_id: Some(mid.into()),
                step_timing: Some(crate::bridge::shim_v4::StepTiming {
                    started_at_ms: 10,
                    finished_at_ms: 20,
                    ending: crate::bridge::shim_v4::StepEnding::Completed,
                }),
                ..Default::default()
            },
        );
    }
    let before = publisher.pending_for_test(0).await.len();
    f.runner
        .store
        .write(key, |tx| {
            tx.count_step_facts(&RecordedStep {
                lineage: &session.lineage,
                ordinal,
                mid,
                run_id: run,
                row: &row,
                facts: &facts,
            })
        })
        .unwrap();
    let queued = publisher.pending_for_test(0).await;
    assert_eq!(queued.len(), before + 1);
    let notice = queued.last().unwrap().clone();
    let subject = notice.subject_for("acme", crate::MODULE_ID).unwrap();
    let hint = decode_step_finished(&subject, notice.body.as_bytes()).unwrap();
    (notice, hint)
}

fn rewrite_facts(hint: &StepFinished) -> StepCauseFacts {
    StepCauseFacts {
        view_version: hint.view_version,
        tools_digest: hint.tools_digest.clone(),
        system_digest: hint.system_digest.clone(),
        signed_floor: hint.signed_floor.clone(),
        ..Default::default()
    }
}

fn set_run_cache(f: &Fixture, key: &str, run: &str, request: Value) {
    f.runner
        .store
        .write(key, |tx| {
            let mut record: RunRecord = tx.run_state(run)?.unwrap();
            record.cache = serde_json::from_value(request).unwrap();
            tx.put_run_state(run, &record)
        })
        .unwrap();
}

fn assert_cache(notice: &Notice, hint: &StepFinished, expected: Value) {
    let body: Value = serde_json::from_str(&notice.body).unwrap();
    assert_eq!(
        body.get("cache"),
        (!expected.is_null()).then_some(&expected)
    );
    if let Some(cache) = &hint.cache {
        assert_eq!(cache.check(), Ok(()));
    }
}

#[tokio::test]
async fn claude_code_step_cache_ttl_comes_from_the_runs_frozen_request() {
    for (case, request, expected) in [
        (
            "ttl-long",
            json!({"ttl": "long"}),
            json!({"ttl_ms": 3_600_000, "warming": {"on": false}}),
        ),
        (
            "ttl-default",
            Value::Null,
            json!({"ttl_ms": 300_000, "warming": {"on": false}}),
        ),
        ("ttl-none", json!({"ttl": "none"}), Value::Null),
    ] {
        let (f, publisher, key, run) = started().await;
        let mut session = surface(&f, &key, "claude-code", "system", json!([]));
        // A later session policy does not change the lifetime for this run.
        session
            .frozen
            .make_mut()
            .insert("cache".into(), json!({"ttl": "short"}));
        f.runner
            .store
            .write(&key, |tx| tx.put_session(&session, 1))
            .unwrap();
        set_run_cache(&f, &key, &run, request);
        let (notice, hint) = step(&f, &publisher, &key, &run, case, 100).await;
        assert_cache(&notice, &hint, expected);
        println!("CLAUDE_CODE_CACHE_SAMPLE {case} {}", notice.body);
    }
}

#[tokio::test]
async fn claude_code_step_cache_warming_restarts_only_after_a_real_request() {
    let (f, publisher, key, run) = started().await;
    surface(&f, &key, "claude-code", "system", json!([]));
    set_run_cache(
        &f,
        &key,
        &run,
        json!({"ttl": "long", "keep_warm": "always"}),
    );
    let at = f.clock.load(Ordering::SeqCst);
    f.runner.claude_code_request_started(&key);
    let on = json!({"ttl_ms": 3_600_000, "warming": {"on": true}});
    let (notice, hint) = step(&f, &publisher, &key, &run, "warming-on", 100).await;
    assert_cache(&notice, &hint, on.clone());
    println!("CLAUDE_CODE_CACHE_SAMPLE warming-on {}", notice.body);

    for (time, reason) in [(at + 2, "count-cap"), (at + 1, "cost-cap")] {
        assert!(f.runner.take_cache_report(
            &key,
            &json!({
                "kind": "cache_warm_stopped", "at": time, "reason": reason
            })
        ));
    }
    assert!(f.runner.take_cache_report(
        &key,
        &json!({
            "kind": "cache_touch", "at": at + 3, "ttl_ms": 300_000, "source": "warm"
        })
    ));
    let (notice, hint) = step(&f, &publisher, &key, &run, "warming-stopped", 101).await;
    assert_cache(
        &notice,
        &hint,
        json!({
            "ttl_ms": 3_600_000, "warming": {"on": false, "stop_reason": "count-cap"}
        }),
    );
    println!("CLAUDE_CODE_CACHE_SAMPLE warming-stopped {}", notice.body);

    f.clock.store(at + 4, Ordering::SeqCst);
    f.runner.claude_code_request_started(&key);
    let (notice, hint) = step(&f, &publisher, &key, &run, "warming-resumed", 102).await;
    assert_cache(&notice, &hint, on);
    println!("CLAUDE_CODE_CACHE_SAMPLE warming-resumed {}", notice.body);

    // Unknown report reasons cannot be sent on the contract's closed hint field.
    assert!(f.runner.take_cache_report(
        &key,
        &json!({
            "kind": "cache_warm_stopped", "at": at + 5, "reason": "unknown-reason"
        })
    ));
    let (notice, hint) = step(&f, &publisher, &key, &run, "unknown-reason", 103).await;
    assert_cache(
        &notice,
        &hint,
        json!({"ttl_ms": 3_600_000, "warming": {"on": false}}),
    );
}

#[tokio::test]
async fn unasked_only_runs_keep_the_sessions_asked_rewrite_facts_on_opencode2_and_pi() {
    for harness in ["opencode2", "pi"] {
        let (f, publisher, key, run) = started().await;
        let tools = json!([{"name": "read", "description": "Read a synthetic entry", "input_schema": {"type": "object"}}]);
        let session = surface(&f, &key, harness, "Synthetic system", tools.clone());
        views(&f, &key, 7, 8);
        floor(&f, &key, "previous-reply");
        f.runner.remember_step_causes(
            &key,
            &session,
            Some(("Synthetic system", &tools)),
            Some(7),
            Some("previous-reply".into()),
        );
        let (_, asked) = step(&f, &publisher, &key, &run, "asked", 100).await;
        assert!(asked.tools_digest.is_some());
        assert!(asked.system_digest.is_some());
        assert_eq!(asked.view_version, Some(7));
        assert_eq!(asked.signed_floor.as_deref(), Some("previous-reply"));

        surface(&f, &key, "opencode2", "Synthetic system", tools.clone());
        f.host.answer(&f.host.only(), "answer");
        f.observe(&key).await;
        let sent = f
            .call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap();
        let next_run = sent["run_id"].as_str().unwrap();
        assert_ne!(next_run, run);
        surface(&f, &key, harness, "Synthetic system", tools);
        for (mid, ordinal) in [("unasked-1", 101), ("unasked-2", 102)] {
            let (notice, hint) = step(&f, &publisher, &key, next_run, mid, ordinal).await;
            assert_eq!(rewrite_facts(&hint), rewrite_facts(&asked), "{harness}");
            assert_eq!(hint.input_tokens, Some(11));
            assert_eq!(hint.output_tokens, Some(7));
            if mid == "unasked-1" {
                println!("UNASKED_STEP_FINISHED_BODY {harness} {}", notice.body);
            }
        }
    }
}

#[tokio::test]
async fn unasked_claude_code_steps_keep_only_the_admitted_account() {
    let (f, publisher, key, run) = started().await;
    let fake = crate::routing::tests::Fake::new();
    *fake.answer.lock().unwrap() = Ok(json!({"account": {"provider": "anthropic",
        "account_id": "synthetic-account", "credential_id": "synthetic-credential"}}));
    f.runner.set_routing(crate::routing::Relay::new(fake));
    assert!(matches!(
        f.runner
            .admit_account(&key, "anthropic", "claude-opus-4-5", None, None, false)
            .await,
        crate::routing::Admission::Chosen(_)
    ));
    surface(
        &f,
        &key,
        "claude-code",
        "Do not infer this system",
        json!([]),
    );
    views(&f, &key, 7, 8);
    floor(&f, &key, "do-not-infer-this-floor");
    let (_, hint) = step(&f, &publisher, &key, &run, "claude-reply", 100).await;
    assert_eq!(
        hint.account_ref,
        Some(cortexkit_role_llm_runner::step_events::account_ref(
            "synthetic-account",
            "synthetic-credential"
        ))
    );
    assert_eq!(rewrite_facts(&hint), StepCauseFacts::default());
}

#[tokio::test]
async fn asked_request_rewrite_facts_precede_newer_session_state() {
    for harness in ["opencode2", "pi"] {
        let (f, publisher, key, run) = started().await;
        let session = surface(&f, &key, harness, "Older system", json!([]));
        f.runner.remember_step_causes(
            &key,
            &session,
            Some(("Older system", &json!([]))),
            Some(4),
            None,
        );
        surface(
            &f,
            &key,
            harness,
            "Newer system",
            json!([{"name": "new", "description": "New tool", "input_schema": {}}]),
        );
        views(&f, &key, 7, 8);
        floor(&f, &key, "newer-floor");
        let (_, hint) = step(&f, &publisher, &key, &run, "asked-reply", 100).await;
        let (tools_digest, system_digest) =
            crate::runner::step_events::causes::digests("Older system", &json!([]));
        assert_eq!(
            rewrite_facts(&hint),
            StepCauseFacts {
                view_version: Some(4),
                tools_digest: Some(tools_digest),
                system_digest: Some(system_digest),
                ..Default::default()
            },
            "{harness}: the recorded absence of a floor also takes precedence"
        );
    }
}

#[tokio::test]
async fn unasked_steps_use_new_digests_after_a_plan_change_applies() {
    for harness in ["opencode2", "pi"] {
        let (f, publisher, key, first_run) = started().await;
        let initial = f.runner.session(&key).unwrap().unwrap();
        let before = crate::runner::session_change::surface(&initial);
        let original = crate::runner::step_events::causes::digests(
            before["system_text"].as_str().unwrap_or_default(),
            &before["tools"],
        );
        floor(&f, &key, "previous-reply");
        f.runner.remember_step_causes(
            &key,
            &initial,
            Some((
                before["system_text"].as_str().unwrap_or_default(),
                &before["tools"],
            )),
            None,
            Some("previous-reply".into()),
        );
        f.host.answer(&f.host.only(), "answer");
        f.observe(&key).await;
        f.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), "Updated persona".into());
        f.provider.tool_descriptions.lock().unwrap().insert(
            ("aft".into(), "read".into()),
            "Updated read description".into(),
        );
        f.call(
            &owner(),
            "session.refresh",
            json!({"plan": worker_plan(), "generation": 1, "policy": "immediately"}),
        )
        .await
        .unwrap();
        let offer = f.runner.run_start_surface(&key).await.unwrap();
        assert_eq!(offer["generation"], 1);
        f.runner.confirm_surface(&key, 1, true, "").await.unwrap();
        let applied = f.runner.session(&key).unwrap().unwrap();
        assert_eq!(applied.baseline.applied_generation, 1);
        assert!(applied.change.pending.is_none());
        let after = crate::runner::session_change::surface(&applied);
        let changed = crate::runner::step_events::causes::digests(
            after["system_text"].as_str().unwrap_or_default(),
            &after["tools"],
        );
        assert_ne!(original.0, changed.0, "the plan changed the tools");
        assert_ne!(original.1, changed.1, "the plan changed the system text");
        let sent = f
            .call(&owner(), "session.send", send("again", "second"))
            .await
            .unwrap();
        let run = sent["run_id"].as_str().unwrap();
        assert_ne!(run, first_run);
        surface(
            &f,
            &key,
            harness,
            after["system_text"].as_str().unwrap_or_default(),
            after["tools"].clone(),
        );
        let (_, hint) = step(&f, &publisher, &key, run, "unasked-after-change", 100).await;
        assert_eq!(hint.tools_digest, Some(changed.0), "{harness}");
        assert_eq!(hint.system_digest, Some(changed.1), "{harness}");
        assert_eq!(hint.view_version, Some(0));
        assert_eq!(
            hint.signed_floor,
            Some(f.runner.stored_floor(&key).unwrap().through_mid)
        );
    }
}

/// One write can store several steps and change the session between them: each step's notice
/// names the surface the session had when that step was stored.
#[tokio::test]
async fn a_session_changed_between_two_steps_of_one_write_changes_the_second_steps_digests() {
    let (f, publisher, key, run) = started().await;
    let tools = |name: &str| json!([{"name": name, "description": "A tool", "input_schema": {}}]);
    let changed = surface(&f, &key, "opencode2", "Newer system", tools("new"));
    let session = surface(&f, &key, "opencode2", "Older system", tools("old"));
    let rows = ["before", "unchanged", "after"].map(|mid| {
        json!({"id": mid, "type": "assistant", "time": {"created": 10, "completed": 20},
            "finish": "stop", "model": {"providerID": "anthropic", "id": "claude-opus-4-5"},
            "tokens": {"input": 11, "output": 7}, "content": [{"type": "text", "text": "step"}]})
    });
    let codec = crate::runner::store::entry_codec::for_harness("opencode2").unwrap();
    f.runner
        .store
        .write(&key, |tx| {
            for (ordinal, row) in (100..).zip(&rows) {
                let mid = row["id"].as_str().unwrap();
                if mid == "after" {
                    tx.put_session(&changed, 1)?;
                }
                tx.count_step_facts(&RecordedStep {
                    lineage: &session.lineage,
                    ordinal,
                    mid,
                    run_id: &run,
                    row,
                    facts: &codec.decode(row).run_facts,
                })?;
            }
            Ok(())
        })
        .unwrap();
    let digests = |system: &str, tool: &str| {
        let (tools, system) = crate::runner::step_events::causes::digests(system, &tools(tool));
        (Some(tools), Some(system))
    };
    let named: Vec<_> = publisher
        .pending_for_test(0)
        .await
        .iter()
        .filter(|notice| notice.event_name == crate::session_events::STEP_FINISHED)
        .map(|notice| {
            let subject = notice.subject_for("acme", crate::MODULE_ID).unwrap();
            let hint = decode_step_finished(&subject, notice.body.as_bytes()).unwrap();
            (hint.tools_digest, hint.system_digest)
        })
        .collect();
    let older = digests("Older system", "old");
    assert_eq!(
        named,
        [older.clone(), older, digests("Newer system", "new")]
    );
}
