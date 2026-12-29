//! When a deferred plan change applies (llm-runner `plan_notes`' reconcile point), on a
//! session at a run boundary: a run's first request that rewrites from the history's
//! first message, a route change, or a flush; never a history rewrite by itself, and
//! never a change's age. And a runner that doesn't declare `plan_notes` refuses its
//! policy and note.
use super::*;
use crate::runner::plan_notes::{First, RunStart};
use std::sync::atomic::Ordering;

/// A session admitted with the worker plan whose first run has ended.
async fn idle_session() -> (Fixture, String) {
    let f = fixture();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a worker.".into());
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    f.observe(&owner().session_ref().unwrap()).await;
    f.host.answer(&f.host.only(), "answer");
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    // The fake provider doesn't vary text by the persona params. Give the next fetch
    // different bytes so deferred-policy tests exercise a real system-text change.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a reviewer.".into());
    (f, reference)
}

/// The worker plan asking its persona for another role: a change to the system text.
fn persona_plan() -> Value {
    let mut plan = worker_plan();
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    plan
}

#[tokio::test]
async fn the_creating_send_replays_its_receipt_after_another_plan_takes_effect() {
    let (f, _) = idle_session().await;
    let mut first = send("hello", "first");
    first["plan"] = worker_plan();
    let receipt = f
        .call(&owner(), "session.send", first.clone())
        .await
        .unwrap();
    assert!(receipt["run_id"].is_string(), "{receipt}");
    assert_eq!(receipt["baseline"]["applied_generation"], 0);
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": persona_plan(), "generation": 1, "policy": "immediately"}),
    )
    .await
    .unwrap();
    assert_eq!(applied_generation(&f).await, 1);

    let replay = f
        .call(&owner(), "session.send", first.clone())
        .await
        .unwrap();
    // The receipt belongs to the send, but the baseline describes the session now.
    let current = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    let mut expected = receipt;
    expected["baseline"] = current["baseline"].clone();
    assert_eq!(replay, expected);
    let mut other_model = worker_plan();
    other_model["model"] = json!({"provider":"anthropic", "model":"claude-opus-5-5"});
    for changed_plan in [other_model, program_plan(false, true), persona_plan()] {
        let mut changed = first.clone();
        changed["plan"] = changed_plan;
        let refusal = f.call(&owner(), "session.send", changed).await.unwrap_err();
        assert_eq!(refusal.code, errors::SEND_ID_REUSE);
        assert_eq!(refusal.detail.unwrap()["field"], "plan");
    }

    first["send_id"] = json!("second");
    let refusal = f.call(&owner(), "session.send", first).await.unwrap_err();
    assert_eq!(refusal.code, errors::PLAN_DRIFT);
}

/// A deferred change, accepted and waiting, sent by `binding` to `runner`.
async fn deferred_on(runner: &Runner, binding: &Binding, generation: u64) {
    let body = json!({"method": "session.refresh", "params":
        {"plan": persona_plan(), "policy": "on_prefix_rebuild", "generation": generation}});
    let reply: Value = serde_json::from_str(
        &runner
            .dispatch(binding, body.to_string().as_bytes())
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
}

async fn deferred(f: &Fixture, generation: u64) {
    deferred_on(&f.runner, &owner(), generation).await;
}

async fn applied_generation(f: &Fixture) -> u64 {
    f.call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap()["baseline"]["applied_generation"]
        .as_u64()
        .unwrap()
}

async fn boundary(f: &Fixture, reference: &str) -> bool {
    let mut guard = Some(f.runner.lock(reference).await);
    f.runner.apply_change(reference, &mut guard).await.unwrap()
}

fn edit_session(f: &Fixture, reference: &str, edit: impl FnOnce(&mut SessionRecord)) {
    let mut session = f.runner.session(reference).unwrap().unwrap();
    edit(&mut session);
    f.runner
        .store
        .write(reference, |tx| tx.put_session(&session, 1))
        .unwrap();
}

/// An undo or restore moves the session to a new history line, which keeps the first
/// message as it was. The model provider's prompt cache covers the request up to that
/// message and stays valid, so a rewrite gains nothing from applying the change, which
/// keeps waiting.
#[tokio::test]
async fn a_history_rewrite_alone_is_no_reconcile_point() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    edit_session(&f, &reference, |session| {
        session.lineage = format!("{}-rewritten", session.lineage)
    });
    assert!(!boundary(&f, &reference).await, "the change applied");
    assert_eq!(applied_generation(&f).await, 0);
}

/// No age makes a change apply: one pending a week still waits for a reconcile point,
/// and a refresh replacing it meanwhile keeps the time it was first accepted.
#[tokio::test]
async fn a_change_pending_any_time_waits_for_a_reconcile_point() {
    let (f, reference) = idle_session().await;
    let accepted = f.clock.load(Ordering::SeqCst);
    deferred(&f, 1).await;
    f.clock.fetch_add(6 * 60 * 60 * 1000, Ordering::SeqCst);
    deferred(&f, 2).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.pending_since_ms, Some(accepted));
    f.clock.fetch_add(7 * 24 * 60 * 60 * 1000, Ordering::SeqCst);
    assert!(
        !boundary(&f, &reference).await,
        "the change applied on its age"
    );
    assert_eq!(applied_generation(&f).await, 0);
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.pending_since_ms, Some(accepted));
}

/// A run whose first request finds the session's cache lapsed applies the change there:
/// no cached history survives anyway. A cache still within its reported lifetime keeps
/// the change waiting.
#[tokio::test]
async fn a_lapsed_cache_at_a_runs_start_applies_the_change() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    let now = f.clock.load(Ordering::SeqCst);
    assert!(f.runner.take_cache_report(
        &reference,
        &json!({"kind": "cache_touch", "at": now, "ttl_ms": 300_000, "source": "response"})
    ));
    let start = || {
        f.runner
            .run_start_reconcile(&reference, None, None, RunStart::Runner)
    };
    f.clock.fetch_add(299_000, Ordering::SeqCst);
    start().await.unwrap();
    assert!(
        !boundary(&f, &reference).await,
        "applied within the cache's lifetime"
    );
    f.clock.fetch_add(2_000, Ordering::SeqCst);
    start().await.unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.change.reconcile.as_ref().map(|r| r.reason.as_str()),
        Some("cache_lapsed")
    );
    assert!(
        boundary(&f, &reference).await,
        "the lapsed cache didn't apply it"
    );
    assert_eq!(applied_generation(&f).await, 1);
}

#[tokio::test]
async fn a_lapsed_opencode_cache_is_proven_across_equivalent_default_variants() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    let now = f.runner.now();
    edit_session(&f, &reference, |session| {
        session.head_selection.current = Some(crate::runner::head_selection::Choice {
            provider: "anthropic".into(),
            model: "claude-opus-5-5".into(),
            variant: Some("default".into()),
            service_tier: Default::default(),
            at_ms: now,
        });
    });
    assert_eq!(
        f.runner
            .route_account_reply(
                &reference,
                &json!({"op": "report", "report": {"kind": "cache_touch",
                    "at": now, "ttl_ms": 300_000, "source": "response"}}),
            )
            .await,
        json!({"choice": null})
    );
    let touch = f.runner.cache_facts(&reference).unwrap().touch.unwrap();
    assert_eq!(touch.model.unwrap().variant.as_deref(), Some("default"));

    // OpenCode treats an omitted variant as the same selection as explicit `default`.
    edit_session(&f, &reference, |session| {
        session.head_selection.current.as_mut().unwrap().variant = None;
    });
    f.clock.fetch_add(301_000, Ordering::SeqCst);
    f.runner
        .run_start_reconcile(&reference, Some(ROUTE), Some("system"), RunStart::Runner)
        .await
        .unwrap();

    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.change.reconcile.as_ref().map(|r| r.reason.as_str()),
        Some("cache_lapsed")
    );
    assert!(boundary(&f, &reference).await);
    assert_eq!(applied_generation(&f).await, 1);
}

#[tokio::test]
async fn a_warm_touch_delays_plan_reconcile_until_its_lifetime_passes_after_warming_stops() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    let now = f.runner.now();
    let start = || {
        f.runner
            .run_start_reconcile(&reference, Some(ROUTE), Some("system"), RunStart::Runner)
    };
    let touch = |at, source| {
        assert!(f.runner.take_cache_report(
            &reference,
            &json!({"kind": "cache_touch", "at": at, "ttl_ms": 300_000, "source": source})
        ));
    };
    touch(now, "response");
    f.clock.store(now + 240_000, Ordering::SeqCst);
    touch(now + 240_000, "warm");

    f.clock.store(now + 301_000, Ordering::SeqCst);
    start().await.unwrap();
    assert!(!boundary(&f, &reference).await, "the warm extended the TTL");

    let stopped = now + 420_000;
    f.clock.store(stopped, Ordering::SeqCst);
    assert!(f.runner.take_cache_report(
        &reference,
        &json!({"kind": "cache_warm_stopped", "at": stopped, "reason": "count-cap"})
    ));
    start().await.unwrap();
    assert!(
        !boundary(&f, &reference).await,
        "stopping warming did not expire the last warm touch"
    );

    f.clock.store(now + 541_000, Ordering::SeqCst);
    start().await.unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.change.reconcile.as_ref().map(|r| r.reason.as_str()),
        Some("cache_lapsed")
    );
    assert!(boundary(&f, &reference).await);
    assert_eq!(applied_generation(&f).await, 1);
}

/// A run whose first request already differs from the last one at its first history
/// message applies the change there; one that keeps it doesn't.
#[tokio::test]
async fn a_first_request_rewriting_the_first_message_applies_the_change() {
    let (f, reference) = idle_session().await;
    let first = |mid: &str| First::Transcript {
        mid: Some(mid.into()),
    };
    f.runner
        .record_request_first(&reference, first("m1"))
        .await
        .unwrap();
    deferred(&f, 1).await;
    assert!(!f
        .runner
        .reconcile_on_first_change(&reference, &first("m1"), RunStart::Runner, false)
        .await
        .unwrap());
    assert!(
        !boundary(&f, &reference).await,
        "applied with the same first message"
    );
    assert!(f
        .runner
        .reconcile_on_first_change(&reference, &first("m9"), RunStart::Runner, false)
        .await
        .unwrap());
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 1);
}

/// A first request whose history a new view changes far enough back that its route keeps
/// no cached history is a riding point: it applies an `on_history_rebuild` change, but
/// not an `on_prefix_rebuild` one, whose rung needs the whole prefix rebuilt.
#[tokio::test]
async fn a_riding_first_request_applies_only_a_history_rung_change() {
    let (f, reference) = idle_session().await;
    let first = First::Transcript {
        mid: Some("m1".into()),
    };
    f.runner
        .record_request_first(&reference, first.clone())
        .await
        .unwrap();
    deferred(&f, 1).await;
    f.runner
        .reconcile_on_first_change(&reference, &first, RunStart::Runner, true)
        .await
        .unwrap();
    assert!(
        !boundary(&f, &reference).await,
        "a riding point applied an on_prefix_rebuild change"
    );
    edit_session(&f, &reference, |session| {
        session.change.pending.as_mut().unwrap().policy =
            cortexkit_role_llm_runner::rungs::ON_HISTORY_REBUILD.into();
    });
    f.runner
        .reconcile_on_first_change(&reference, &first, RunStart::Runner, true)
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        session.change.reconcile.as_ref().map(|r| r.reason.as_str()),
        Some("history_rides")
    );
    assert!(boundary(&f, &reference).await, "the change didn't apply");
    assert_eq!(applied_generation(&f).await, 1);
}

/// A change waiting under another policy doesn't refuse the tools it drops: the plan in
/// effect stays whole until it applies.
#[tokio::test]
async fn only_a_notes_change_refuses_its_removals_before_it_applies() {
    let (f, reference) = idle_session().await;
    deferred(&f, 1).await;
    edit_session(&f, &reference, |session| {
        session.change.pending.as_mut().unwrap().removed = vec!["bash".into()];
    });
    let lifetime = f
        .runner
        .store
        .read(&reference, |tx| tx.lifetime())
        .unwrap()
        .unwrap();
    assert!(lifetime.removed.is_empty(), "{:?}", lifetime.removed);
}

/// A refresh whose `system_note` comes with unchanged system text is accepted, and the
/// note is ignored, as the llm-runner contract's `session_change` rules say: the joined
/// system text is the runner's own, so
/// the owner can't always tell whether its change altered it. The waiting change carries
/// no note for the model, and an identical repeat is still answered as a repeat.
#[tokio::test]
async fn a_note_on_unchanged_system_text_is_accepted_and_ignored() {
    let (f, reference) = idle_session().await;
    // The fake provider doesn't vary text by the persona params: give the fetch back
    // the applied bytes, so this plan changes no system text.
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a worker.".into());
    let body = json!({"plan": persona_plan(), "policy": "notes_until_rebuild",
        "generation": 1, "system_note": "You review now."});
    let reply = f
        .call(&owner(), "session.refresh", body.clone())
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let pending = session.change.pending.as_ref().expect("the change waits");
    assert!(!pending.system_changed);
    assert_eq!(pending.system_note, None, "the note reached the change");
    let repeat = f.call(&owner(), "session.refresh", body).await.unwrap();
    assert_eq!(repeat, reply, "an identical repeat was not answered as one");
}

const ORIGINAL: &str = "You are a worker.";
const REMOVAL: &str = "Display tags no longer applies.";
const RESTORATION: &str = "Display tags applies again.";
const ROUTE: &str = "anthropic/claude-opus-5-5";

async fn refresh_note(f: &Fixture, plan: Value, generation: u64, note: Option<&str>) -> Value {
    let mut body = json!({"plan": plan, "generation": generation, "policy": "notes_until_rebuild"});
    if let Some(note) = note {
        body["system_note"] = json!(note);
    }
    f.call(&owner(), "session.refresh", body).await.unwrap()
}

fn restore_system(f: &Fixture) {
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), ORIGINAL.into());
}

async fn note_run(f: &Fixture, reference: &str, marker: &str) -> String {
    f.call(&owner(), "session.send", send(marker, marker))
        .await
        .unwrap();
    f.handover_finished(reference).await;
    f.observe(reference).await;
    let start = f.runner.active_run_start(reference).unwrap();
    f.runner
        .run_start_reconcile(reference, Some(ROUTE), Some("system"), RunStart::Runner)
        .await
        .unwrap();
    f.runner
        .deliver_plan_note(reference, Some(ROUTE), Some("system"))
        .await
        .unwrap();
    start
}

async fn finish_note_run(f: &Fixture, reference: &str) {
    let first = f.runner.transcript_first(reference).unwrap();
    f.runner
        .record_request_first(reference, first)
        .await
        .unwrap();
    f.host.answer(&f.host.only(), "answer");
    f.observe(reference).await;
}

#[tokio::test]
async fn opencode2_lists_a_pending_plan_removal_as_refused() {
    check_pending_tool_removal(false).await;
}

#[tokio::test]
async fn program_move_survives_replay_and_corrects_when_reach_ends_or_direct_returns() {
    check_pending_tool_removal(true).await;
}

async fn check_pending_tool_removal(programs: bool) {
    use crate::bridge::shim_v4::Transport;
    use crate::head_tools::{HeadTools, ToolOp};
    use crate::native_tools::NoticeTarget;

    let f = fixture();
    let binding = owner();
    let reference = binding.session_ref().unwrap();
    let plan = if programs {
        program_plan(true, true)
    } else {
        worker_plan()
    };
    let mut params = send("before the removal", "first");
    params["plan"] = plan.clone();
    let first = f.call(&binding, "session.send", params).await.unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let handle = f.runner.session(&reference).unwrap().unwrap().host.unwrap();
    let native = handle.native_id.0;
    let host_key = f.runner.session(&reference).unwrap().unwrap().key;
    let transport = Arc::new(Transport::default());
    transport.set_ingest(f.runner.clone());
    let tools = HeadTools::new(f.runner.clone(), transport, f.ledger.clone(), None);
    let execute = |value: Value| {
        let (tools, reference, native) = (tools.clone(), reference.clone(), native.clone());
        let host = f.host.clone();
        let host_key = host_key.clone();
        async move {
            let target = || NoticeTarget::Host(host.clone(), host_key.clone());
            let mut answer = tools
                .call(target(), &reference, &native, ToolOp::Execute, &value)
                .await
                .unwrap();
            while answer["pending"] == true {
                answer = tools
                    .call(target(), &reference, &native, ToolOp::Wait, &value)
                    .await
                    .unwrap();
            }
            answer
        }
    };
    let before = json!({"call_id": "before", "call_key": "first-reply/before",
        "tool": "bash", "args": {"command": "first"}});
    let completed = execute(before.clone()).await;
    assert_eq!(completed["result"]["outcome"], "completed", "{completed}");
    let stored = |id: &str, name: &str, state: Value| json!({"type": "tool", "id": id, "name": name, "state": state});
    let finish = |id: &str, calls: Value| {
        let at = f.clock.load(Ordering::SeqCst);
        f.host
            .push(json!({"id": id, "type": "assistant", "finish": "stop",
            "time": {"created": at, "completed": at}, "content": calls}));
        f.host.stop_turn(&f.host.only());
    };
    finish(
        "first-reply",
        json!([stored(
            "before",
            "bash",
            json!({
                "status": "completed", "input": before["args"], "content": completed["result"]["result"]
            })
        )]),
    );
    f.observe(&reference).await;

    let mut changed = if programs {
        program_plan(false, true)
    } else {
        plan
    };
    changed["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] != "bash");
    changed["composition_digest"] = json!(
        cortexkit_role_tool_provider::catalog::composition_digest(&changed["composition"]).unwrap()
    );
    assert_eq!(
        refresh_note(&f, changed, 1, None).await["applies_from_next_run"],
        false
    );

    let second = f
        .call(
            &binding,
            "session.send",
            send("after the removal", "second"),
        )
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.runner
        .deliver_plan_note(&reference, Some(ROUTE), Some("system"))
        .await
        .unwrap();
    let plain = "Tool \"bash\" is no longer available. Do not call it.";
    let removal = if programs {
        "Tool \"bash\" is now available only inside code programs. Call it as tools.bash from codemode, not directly."
    } else {
        plain
    };
    assert_eq!(
        f.runner.listed_plan_notes(&reference).unwrap()[0].texts,
        [removal]
    );
    assert_eq!(applied_generation(&f).await, 0);

    let blocked = json!({"call_id": "removed", "call_key": "second-reply/removed",
        "tool": "bash", "args": {"command": "second"}});
    let refusal = execute(blocked.clone()).await;
    assert_eq!(refusal, json!({"accepted": false, "reason": removal}));
    let kept = json!({"call_id": "kept", "call_key": "second-reply/kept",
        "tool": "read", "args": {"filePath": "/fixture"}});
    let kept_answer = execute(kept.clone()).await;
    assert_eq!(
        kept_answer["result"]["outcome"], "completed",
        "{kept_answer}"
    );
    f.runner
        .store
        .read(&reference, |tx| {
            assert!(tx.call_dispatch("first-reply/before")?.is_some());
            assert!(tx.call_dispatch("second-reply/removed")?.is_none());
            assert!(tx.call_dispatch("second-reply/kept")?.is_some());
            Ok(())
        })
        .unwrap();
    finish(
        "second-reply",
        json!([
            stored(
                "removed",
                "bash",
                json!({"status": "error", "input": blocked["args"],
            "error": {"message": refusal["reason"]}})
            ),
            stored(
                "kept",
                "read",
                json!({"status": "completed", "input": kept["args"],
            "content": kept_answer["result"]["result"]})
            )
        ]),
    );
    f.observe(&reference).await;

    let calls = f
        .call(
            &binding,
            "run.tool_calls",
            json!({"run_id": first["run_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(calls["calls"][0]["outcome"], "succeeded", "{calls}");
    let calls = f
        .call(
            &binding,
            "run.tool_calls",
            json!({"run_id": second["run_id"]}),
        )
        .await
        .unwrap();
    let refused = &calls["calls"][0];
    assert_eq!(refused["outcome"], "refused", "{calls}");
    assert!(refused.get("dispatched_to").is_none(), "{refused}");
    assert!(refused["result_ordinal"].is_u64(), "{refused}");
    assert_eq!(refused["args"], blocked["args"]);
    assert_eq!(calls["calls"][1]["outcome"], "succeeded", "{calls}");
    assert_eq!(calls["calls"][1]["dispatched_to"], "aft", "{calls}");

    if programs {
        let before = f.runner.listed_plan_notes(&reference).unwrap();
        refresh_note(&f, program_plan(false, false), 2, None).await;
        note_run(&f, &reference, "reach ended").await;
        let notes = f.runner.listed_plan_notes(&reference).unwrap();
        assert_eq!(
            serde_json::to_vec(&notes[0]).unwrap(),
            serde_json::to_vec(&before[0]).unwrap()
        );
        assert_eq!(notes[1].texts[0], plain);
        finish_note_run(&f, &reference).await;

        refresh_note(&f, program_plan(true, false), 3, None).await;
        note_run(&f, &reference, "direct again").await;
        let notes = f.runner.listed_plan_notes(&reference).unwrap();
        assert_eq!(notes[2].texts, ["Tool \"bash\" is now available."]);
    }
}

#[tokio::test]
async fn plan_note_undo_restores_after_delivery_and_waits_for_reconcile() {
    let (f, reference) = idle_session().await;
    refresh_note(&f, persona_plan(), 310, Some(REMOVAL)).await;
    let drop_start = note_run(&f, &reference, "drop").await;
    let before = f.runner.listed_plan_notes(&reference).unwrap();
    assert_eq!(before.len(), 1);
    assert_eq!(before[0].after, drop_start);
    assert_eq!(before[0].texts, [REMOVAL]);
    restore_system(&f);
    assert_eq!(
        refresh_note(&f, worker_plan(), 311, Some(RESTORATION)).await["applies_from_next_run"],
        false
    );

    // Acceptance during the removal run cannot insert the correction into that run.
    let first = f.runner.transcript_first(&reference).unwrap();
    f.runner
        .record_request_first(&reference, first.clone())
        .await
        .unwrap();
    f.runner
        .deliver_plan_note(&reference, Some(ROUTE), Some("system"))
        .await
        .unwrap();
    assert_eq!(f.runner.listed_plan_notes(&reference).unwrap(), before);
    finish_note_run(&f, &reference).await;
    assert_eq!(applied_generation(&f).await, 0);

    let correction_start = note_run(&f, &reference, "restore").await;
    assert_eq!(applied_generation(&f).await, 0);
    let after = f.runner.listed_plan_notes(&reference).unwrap();
    assert_eq!(after.len(), 2);
    assert_eq!(after[0], before[0]);
    assert_eq!(after[1].after, correction_start);
    assert_eq!(after[1].texts, [RESTORATION]);
    finish_note_run(&f, &reference).await;

    // A first-message view cut can apply even though the effective surface is unchanged.
    let cut = First::Transcript {
        mid: Some("a-new-first-message".into()),
    };
    assert!(!f
        .runner
        .reconcile_on_first_change(&reference, &first, RunStart::Host, false)
        .await
        .unwrap());
    assert!(f
        .runner
        .reconcile_on_first_change(&reference, &cut, RunStart::Host, false)
        .await
        .unwrap());
    assert_eq!(
        f.runner.run_start_surface(&reference).await.unwrap()["generation"],
        311
    );
    assert!(f.runner.listed_plan_notes(&reference).unwrap().is_empty());
    assert_eq!(applied_generation(&f).await, 311);
}

#[tokio::test]
async fn plan_note_undo_requires_note_against_last_sent_even_before_delivery() {
    for delivered in [false, true] {
        let (f, reference) = idle_session().await;
        refresh_note(&f, persona_plan(), 310, Some(REMOVAL)).await;
        if delivered {
            note_run(&f, &reference, "drop").await;
            finish_note_run(&f, &reference).await;
        }
        restore_system(&f);
        let refusal = f
            .call(
                &owner(),
                "session.refresh",
                json!({"plan": worker_plan(),
            "generation": 311, "policy": "notes_until_rebuild"}),
            )
            .await
            .unwrap_err();
        assert_eq!(refusal.code, "invalid_params");
        assert_eq!(refusal.detail.unwrap()["field"], "system_note");
        assert_eq!(
            f.runner
                .session(&reference)
                .unwrap()
                .unwrap()
                .baseline
                .accepted_generation,
            310
        );
        if !delivered {
            assert_eq!(
                refresh_note(&f, worker_plan(), 311, Some(RESTORATION)).await
                    ["applies_from_next_run"],
                true
            );
            note_run(&f, &reference, "restore").await;
            assert!(f.runner.listed_plan_notes(&reference).unwrap().is_empty());
            assert_eq!(applied_generation(&f).await, 311);
        }
    }
}

#[tokio::test]
async fn plan_note_undo_refresh_matching_noted_system_adds_no_note() {
    let (f, reference) = idle_session().await;
    refresh_note(&f, persona_plan(), 310, Some(REMOVAL)).await;
    // Repeating the last sent system text before delivery needs no new note, but the
    // note originally accepted for those bytes must still reach the model.
    refresh_note(&f, persona_plan(), 311, None).await;
    note_run(&f, &reference, "drop").await;
    let before = f.runner.listed_plan_notes(&reference).unwrap();
    assert_eq!(before[0].texts, [REMOVAL]);
    finish_note_run(&f, &reference).await;

    refresh_note(&f, persona_plan(), 312, Some("An unneeded second note.")).await;
    note_run(&f, &reference, "unchanged").await;
    assert_eq!(f.runner.listed_plan_notes(&reference).unwrap(), before);
    assert_eq!(applied_generation(&f).await, 0);
}

#[tokio::test]
async fn plan_note_undo_a_missing_form_does_not_reconcile_delivered_notes() {
    let (f, reference) = idle_session().await;
    refresh_note(&f, persona_plan(), 310, Some(REMOVAL)).await;
    note_run(&f, &reference, "drop").await;
    finish_note_run(&f, &reference).await;
    restore_system(&f);
    refresh_note(&f, worker_plan(), 311, Some(RESTORATION)).await;

    f.runner
        .run_start_reconcile(&reference, Some(ROUTE), None, RunStart::Host)
        .await
        .unwrap();
    assert_eq!(
        f.runner.run_start_surface(&reference).await.unwrap()["generation"],
        0
    );
    assert_eq!(
        f.runner.listed_plan_notes(&reference).unwrap()[0].texts,
        [REMOVAL]
    );

    // The route actually changes: there is now an independent reason to reconcile.
    f.runner
        .run_start_reconcile(&reference, Some("other/model"), None, RunStart::Host)
        .await
        .unwrap();
    assert_eq!(
        f.runner.run_start_surface(&reference).await.unwrap()["generation"],
        311
    );
    assert!(f.runner.listed_plan_notes(&reference).unwrap().is_empty());
}

#[tokio::test]
async fn plan_note_undo_replays_suffix_next_run_if_a_view_cannot_reconcile() {
    let (f, reference) = idle_session().await;
    refresh_note(&f, persona_plan(), 310, Some(REMOVAL)).await;
    let removed = note_run(&f, &reference, "drop").await;
    finish_note_run(&f, &reference).await;
    restore_system(&f);
    refresh_note(&f, worker_plan(), 311, Some(RESTORATION)).await;
    note_run(&f, &reference, "restore").await;
    let first = f.runner.transcript_first(&reference).unwrap();
    f.runner
        .record_request_first(&reference, first.clone())
        .await
        .unwrap();
    let original_correction = f.runner.listed_plan_notes(&reference).unwrap()[1].clone();
    // A mid-run view can lose a note even while it keeps the first history message.
    f.runner.plan_notes_lost(&reference, &[removed]).await;
    f.runner
        .deliver_plan_note(&reference, Some(ROUTE), Some("system"))
        .await
        .unwrap();
    assert_eq!(
        f.runner.listed_plan_notes(&reference).unwrap().as_slice(),
        std::slice::from_ref(&original_correction)
    );
    finish_note_run(&f, &reference).await;

    assert!(!f
        .runner
        .reconcile_on_first_change(&reference, &first, RunStart::Host, false)
        .await
        .unwrap());
    let replay_start = note_run(&f, &reference, "replay").await;
    let replayed = f.runner.listed_plan_notes(&reference).unwrap();
    assert_eq!(replayed.len(), 2);
    assert_eq!(replayed[0], original_correction);
    assert_eq!(replayed[1].after, replay_start);
    assert_eq!(replayed[1].texts, [REMOVAL, RESTORATION]);
    assert_eq!(applied_generation(&f).await, 0);
    finish_note_run(&f, &reference).await;
    note_run(&f, &reference, "already-replayed").await;
    assert_eq!(f.runner.listed_plan_notes(&reference).unwrap(), replayed);
}

/// A run's first model request can be asked for after the host's intake has stored the
/// run's prompt but before it has recorded the run. The intake stores the message, then
/// releases the session's lock to read the host's state, and records the run as started
/// at its prompt only after that read. The OpenCode 2 plugin names the prompt as the
/// request's newest message; finding it stored, the step waits on no intake and asks
/// for the run's plan in that gap. The session owes the request a plan note, which has no
/// place before the run's starting message is recorded: the step is refused, to be asked
/// again, rather than answered without the note. Asked again once the run is recorded,
/// it carries the note after the run's prompt.
#[tokio::test]
async fn a_first_request_asked_before_its_run_is_recorded_waits_for_its_plan_note() {
    use super::plan_notes::{forms, ListedNote, NOTE_PLACE_UNKNOWN};
    use std::time::Duration;
    use tokio::sync::oneshot;
    let (f, reference) = idle_session().await;
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a reviewer.".into());
    let note = "You review now; you no longer build.";
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": persona_plan(), "policy": "notes_until_rebuild",
                "generation": 1, "system_note": note}),
        )
        .await
        .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let sent = f
        .call(&owner(), "session.send", send("again", "second"))
        .await
        .unwrap();
    let run_id = sent["run_id"].as_str().expect("the send's run").to_owned();
    f.handover_finished(&reference).await;
    let prompt = f.host.session(|session| {
        session.rows.last().unwrap()["id"]
            .as_str()
            .unwrap()
            .to_owned()
    });

    // The intake stores the prompt and stops at its read of the host's state.
    let (started, entered) = oneshot::channel();
    let (resume, resumed) = oneshot::channel();
    *f.host.pause_next_state.lock().unwrap() = Some((started, resumed));
    let runner = f.runner.clone();
    let intake_reference = reference.clone();
    let intake = tokio::spawn(async move { runner.catch_up(&intake_reference).await });
    tokio::time::timeout(Duration::from_secs(5), entered)
        .await
        .expect("the intake didn't read the host's state")
        .unwrap();
    assert!(
        f.runner.message_stored(&reference, &prompt).unwrap(),
        "the intake hasn't stored the prompt"
    );
    assert_eq!(
        f.runner.active_run_id(&reference),
        None,
        "the run was recorded before the intake's read of the host"
    );

    // The run's first request asks for its plan, as the OpenCode 2 endpoint answers it.
    let route = Some("anthropic/claude-opus-5");
    let ask = || async {
        f.runner
            .run_start_reconcile(&reference, route, Some(forms::SYSTEM), RunStart::Runner)
            .await
            .unwrap();
        f.runner
            .deliver_plan_note(&reference, route, Some(forms::SYSTEM))
            .await
    };
    let early = ask().await;
    assert!(
        early.is_err(),
        "the run's first request was answered without the plan note the session owes it: \
         listed {:?}",
        f.runner.listed_plan_notes(&reference).unwrap()
    );
    assert_eq!(early.unwrap_err().code, NOTE_PLACE_UNKNOWN);
    assert!(f.runner.listed_plan_notes(&reference).unwrap().is_empty());

    resume.send(()).unwrap();
    intake.await.unwrap();
    assert_eq!(
        f.runner.active_run_id(&reference).as_deref(),
        Some(run_id.as_str())
    );
    ask().await.expect("the request asked again was refused");
    assert_eq!(
        f.runner.listed_plan_notes(&reference).unwrap(),
        [ListedNote {
            after: prompt,
            texts: vec![note.to_owned()],
        }],
        "the note doesn't follow the run's prompt"
    );
}
