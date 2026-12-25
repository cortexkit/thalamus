use super::*;
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::{send, worker_plan};
use std::sync::atomic::Ordering;

const STEP: &str = "first-model-reply";

struct Active {
    reference: String,
    run: String,
}

impl Active {
    async fn apply(&self, f: &Fixture, riding: Riding) -> Option<MidRunApplied> {
        self.try_apply(f, riding).await.unwrap()
    }

    async fn try_apply(
        &self,
        f: &Fixture,
        riding: Riding,
    ) -> Result<Option<MidRunApplied>, Refusal> {
        f.runner
            .apply_mid_run(&self.reference, &self.run, STEP, riding)
            .await
    }

    fn session(&self, f: &Fixture) -> SessionRecord {
        f.runner.session(&self.reference).unwrap().unwrap()
    }

    fn edit(&self, f: &Fixture, edit: impl FnOnce(&mut SessionRecord)) {
        let mut session = self.session(f);
        edit(&mut session);
        f.runner
            .store
            .write(&self.reference, |tx| {
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();
    }

    fn applied_events(&self, f: &Fixture) -> Vec<Value> {
        f.runner
            .store
            .events_after(&self.reference, None, 100)
            .unwrap()
            .into_iter()
            .map(|(_, event)| event)
            .filter(|event| event["event"] == "plan_applied")
            .collect()
    }

    async fn waits(&self, f: &Fixture) {
        assert!(self.apply(f, Riding::History).await.is_none());
        let session = self.session(f);
        assert_eq!(session.baseline.applied_generation, 0);
        assert_eq!(session.change.pending.as_ref().unwrap().generation, 1);
        assert!(self.applied_events(f).is_empty());
    }
}

async fn start(f: &Fixture, plan: Value, declares: bool) -> Active {
    f.host.in_place.store(true, Ordering::SeqCst);
    f.host.mid_run_apply.store(declares, Ordering::SeqCst);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Old system".into());
    let reference = owner().session_ref().unwrap();
    let mut params = send("first prompt", "first");
    params["model"]["model"] = json!("claude-opus-5-5");
    params["plan"] = plan;
    let reply = f.call(&owner(), "session.send", params).await.unwrap();
    let expected = if declares { json!(true) } else { Value::Null };
    assert_eq!(
        reply["baseline"]["session_capabilities"][MID_RUN_APPLY], expected,
        "{reply}"
    );
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let baseline = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(
        baseline["baseline"]["session_capabilities"][MID_RUN_APPLY],
        expected
    );
    Active {
        reference,
        run: reply["run_id"].as_str().unwrap().into(),
    }
}

async fn first_request(f: &Fixture, run: &Active) {
    let first = f.runner.transcript_first(&run.reference).unwrap();
    f.runner
        .record_request_first(&run.reference, first)
        .await
        .unwrap();
    let at = f.clock.load(Ordering::SeqCst);
    f.host.push(json!({"id": STEP, "type": "assistant", "finish": "tool-calls",
        "time": {"created": at, "completed": at}, "content": [{"type": "tool",
        "id": "prior", "name": "bash", "state": {"status": "running", "input": {"command": "first"}}}]}));
    f.observe(&run.reference).await;
    assert_eq!(
        f.runner.active_run_id(&run.reference).as_deref(),
        Some(run.run.as_str())
    );
    assert!(!f.runner.run_first_request(&run.reference).unwrap());
}

async fn active(f: &Fixture, plan: Value) -> Active {
    let run = start(f, plan, true).await;
    first_request(f, &run).await;
    run
}

fn without_bash() -> Value {
    let mut plan = worker_plan();
    plan["composition"]["providers"][0]["tools"]
        .as_array_mut()
        .unwrap()
        .retain(|tool| tool["name"] != "bash");
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

async fn refresh(f: &Fixture, plan: Value, policy: &str) {
    let accepted = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": policy, "generation": 1}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["accepted_generation"], 1, "{accepted}");
    assert_eq!(accepted["run_in_progress"], true, "{accepted}");
}

#[tokio::test]
async fn mid_run_applies_a_removal_at_a_history_riding_point() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    let applied = run
        .apply(&f, Riding::History)
        .await
        .expect("tool removal applies mid-run");
    assert_eq!(applied.generation, 1);
    assert_eq!(applied.surface["generation"], 1);
    assert_eq!(applied.surface["mid_run_removed_tools"], json!(["bash"]));
    assert!(!applied.surface["tools"]
        .as_array()
        .unwrap()
        .iter()
        .any(|tool| tool["name"] == "bash"));
    assert!(applied.surface.get("install").is_none());
    let session = run.session(&f);
    assert!(session.change.pending.is_none());
    assert!(session.change.ride_due);
    let effective = session.baseline.effective.unwrap();
    assert_eq!(effective.generation, 1);
    assert_eq!(effective.applied_by, applied_by::FOLD);
    let record = session.change.mid_run.unwrap();
    assert_eq!(
        (
            record.generation,
            record.run_id.as_str(),
            record.step.as_str()
        ),
        (1, run.run.as_str(), STEP)
    );
    let events = run.applied_events(&f);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["run_id"], run.run);
    assert_eq!(events[0]["step"], STEP);
    assert_eq!(events[0]["reason"], "mid_run_history");
}

#[tokio::test]
async fn mid_run_applies_the_plans_turn_end_word_with_the_rest_of_it() {
    let f = fixture();
    let mut first = worker_plan();
    first["turn_end_word"] = json!("sent");
    let run = active(&f, first).await;
    let mut changed = without_bash();
    changed["turn_end_word"] = json!("done");
    refresh(&f, changed, rungs::ON_HISTORY_REBUILD).await;
    // Accepted, the new word waits with its change; the word in force stays.
    let session = run.session(&f);
    assert_eq!(session.turn_end_word.as_deref(), Some("sent"));
    assert_eq!(
        session
            .change
            .pending
            .as_ref()
            .unwrap()
            .turn_end_word
            .as_deref(),
        Some("done")
    );
    run.apply(&f, Riding::History)
        .await
        .expect("tool removal applies mid-run");
    let session = run.session(&f);
    assert!(session.change.pending.is_none());
    assert_eq!(session.turn_end_word.as_deref(), Some("done"));
}

/// A change that touches neither the tools nor the system text (here one that adds only
/// the plan's `turn_end_word`) applies at the next run's start under every rung, never at
/// a riding point inside the run that was active when it was accepted: no riding point
/// is recorded, no surface-change ride is asked for, and no plan note is written.
#[tokio::test]
async fn a_word_only_change_accepted_mid_run_waits_for_the_next_run_start() {
    for policy in [
        rungs::IMMEDIATELY,
        rungs::ON_PREFIX_REBUILD,
        rungs::ON_SYSTEM_REBUILD,
        rungs::ON_HISTORY_REBUILD,
        ON_NEXT_VIEW,
        cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD,
    ] {
        let f = fixture();
        let run = active(&f, worker_plan()).await;
        let before = crate::runner::session_change::surface(&run.session(&f));
        f.runner
            .record_request_render(&run.reference, None, Some(7))
            .await
            .unwrap();
        let mut plan = worker_plan();
        plan["turn_end_word"] = json!("sent");
        refresh(&f, plan, policy).await;
        let pending = run.session(&f).change.pending.unwrap();
        assert!(pending.surfaces().is_empty(), "{policy}");
        assert!(!pending.tools_changed, "{policy}");

        // No riding point inside the run applies it.
        for riding in [Riding::History, Riding::CacheExpired, Riding::View(8)] {
            assert!(
                run.apply(&f, riding).await.is_none(),
                "{policy}: applied mid-run at {riding:?}"
            );
        }
        let waiting = run.session(&f);
        assert_eq!(waiting.baseline.applied_generation, 0, "{policy}");
        assert_eq!(waiting.change.pending.as_ref().unwrap().generation, 1);
        assert!(waiting.turn_end_word.is_none(), "{policy}");
        assert!(waiting.change.mid_run.is_none(), "{policy}");
        assert!(!waiting.change.ride_due, "{policy}");
        assert!(waiting.change.notes.is_empty(), "{policy}");
        assert!(run.applied_events(&f).is_empty(), "{policy}");

        // The run ends; the next run's start applies it.
        f.host.answer(&f.host.only(), "done");
        f.observe(&run.reference).await;
        assert_eq!(run.session(&f).baseline.applied_generation, 0, "{policy}");
        f.call(
            &owner(),
            "session.send",
            json!({"prompt": "next", "send_id": "second"}),
        )
        .await
        .unwrap();
        f.handover_finished(&run.reference).await;
        f.observe(&run.reference).await;
        f.runner
            .run_start_reconcile(
                &run.reference,
                Some("anthropic/claude-opus-5-5"),
                None,
                crate::runner::plan_notes::RunStart::Runner,
            )
            .await
            .unwrap();
        let applied = run.session(&f);
        assert_eq!(applied.baseline.applied_generation, 1, "{policy}");
        assert!(applied.change.pending.is_none(), "{policy}");
        assert_eq!(applied.turn_end_word.as_deref(), Some("sent"), "{policy}");
        assert!(applied.change.mid_run.is_none(), "{policy}");
        assert!(!applied.change.ride_due, "{policy}");
        assert!(applied.change.notes.is_empty(), "{policy}");
        assert!(applied.change.noted.is_none(), "{policy}");
        assert!(f.runner.stored_floor(&run.reference).is_none(), "{policy}");
        let reasons: Vec<Value> = run
            .applied_events(&f)
            .iter()
            .map(|event| event["reason"].clone())
            .collect();
        assert_eq!(reasons, [json!("no_surface")], "{policy}");
        let after = crate::runner::session_change::surface(&applied);
        assert_eq!(after["system_text"], before["system_text"], "{policy}");
        assert_eq!(after["tools"], before["tools"], "{policy}");
    }
}

#[tokio::test]
async fn next_view_retries_the_render_with_one_durable_plan_apply() {
    let mut f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    let run = active(&f, worker_plan()).await;
    f.runner
        .record_request_render(&run.reference, None, Some(7))
        .await
        .unwrap();
    refresh(&f, without_bash(), ON_NEXT_VIEW).await;
    assert!(run.apply(&f, Riding::View(7)).await.is_none());
    assert_eq!(
        run.session(&f)
            .change
            .pending
            .unwrap()
            .accepted_view_version,
        Some(7)
    );

    // The host can render the same newer view after a restart. No in-memory
    // notification is required to decide that request's reconcile point.
    f.restart();
    f.runner.background_recovery().await;
    assert!(run.apply(&f, Riding::View(7)).await.is_none());
    let applied = run.apply(&f, Riding::View(8)).await.unwrap();
    assert_eq!(applied.generation, 1);
    assert!(run.session(&f).change.ride_due);

    // The host's local render failed after the runner answered. A retry uses
    // the already-applied surface and the same view, and reports only its success.
    assert_eq!(run.session(&f).change.rendered_view_version(), Some(7));
    assert!(run.apply(&f, Riding::View(8)).await.is_none());
    let retry = f.runner.surface_in_effect(&run.reference).await.unwrap();
    assert_eq!(retry, applied.surface);
    f.runner
        .record_request_render(&run.reference, None, Some(8))
        .await
        .unwrap();
    assert_eq!(run.session(&f).change.rendered_view_version(), Some(8));
    let events = run.applied_events(&f);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["reason"], "mid_run_next_view");
    super::tests::write_sample("plan_applied.json", &events[0]);
}

#[tokio::test]
async fn mid_run_applies_system_text_on_proven_cache_expiry_without_moving_the_floor() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    let before = f.runner.surface_in_effect(&run.reference).await.unwrap();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "New system".into());
    let mut plan = worker_plan();
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    let accepted = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": "notes_until_rebuild",
        "generation": 1, "system_note": "The system text changed."}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["accepted_generation"], 1);
    let applied = run
        .apply(&f, Riding::CacheExpired)
        .await
        .expect("system text applies mid-run");
    assert!(applied.surface["system_text"]
        .as_str()
        .unwrap()
        .contains("New system"));
    assert_eq!(applied.surface["tools"], before["tools"]);
    assert!(f.runner.stored_floor(&run.reference).is_none());
    assert_eq!(run.applied_events(&f)[0]["reason"], "mid_run_cache_expired");
}

#[tokio::test]
async fn mid_run_applies_a_definition_change_without_adding_a_name() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    f.provider.tool_descriptions.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        "Refreshed definition.".into(),
    );
    refresh(&f, worker_plan(), rungs::ON_HISTORY_REBUILD).await;
    let applied = run
        .apply(&f, Riding::History)
        .await
        .expect("definitions apply without adding a name");
    let tools = applied.surface["tools"].as_array().unwrap();
    assert_eq!(
        tools.iter().find(|tool| tool["name"] == "bash").unwrap()["description"],
        "Refreshed definition."
    );
    assert!(applied.surface.get("mid_run_removed_tools").is_none());
    // A changed definition is a changed surface: the host is asked to ride.
    assert!(run.session(&f).change.ride_due);
}

#[tokio::test]
async fn mid_run_removing_a_sent_system_note_records_the_floor() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    let first = f.runner.active_run_start(&run.reference).unwrap();
    refresh(&f, worker_plan(), rungs::ON_HISTORY_REBUILD).await;
    run.edit(&f, |session| {
        session
            .change
            .notes
            .push(super::super::plan_notes::PlanNote {
                generation: 1,
                run_id: run.run.clone(),
                after: first,
                texts: vec!["A sent system message.".into()],
                form: super::super::plan_notes::forms::SYSTEM.into(),
                route: "anthropic/claude-opus-5-5".into(),
                at_ms: f.runner.now(),
                lost_at_ms: None,
            })
    });
    assert!(run.apply(&f, Riding::History).await.is_some());
    assert!(run.session(&f).change.notes.is_empty());
    // The tools and system text stay as they were, so no surface-change ride is due.
    assert!(!run.session(&f).change.ride_due);
    assert_eq!(
        f.runner.stored_floor(&run.reference).unwrap().through_mid,
        STEP
    );
}

#[tokio::test]
async fn mid_run_waits_on_a_session_that_does_not_declare_it() {
    let f = fixture();
    let run = start(&f, worker_plan(), false).await;
    first_request(&f, &run).await;
    f.host.mid_run_apply.store(true, Ordering::SeqCst);
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    run.waits(&f).await;
}

#[tokio::test]
async fn mid_run_waits_when_the_run_has_not_sent_its_first_request_or_is_stale() {
    let f = fixture();
    let run = start(&f, worker_plan(), true).await;
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    assert!(f.runner.run_first_request(&run.reference).unwrap());
    let first = f.runner.active_run_start(&run.reference).unwrap();
    assert!(f
        .runner
        .apply_mid_run(&run.reference, &run.run, &first, Riding::History)
        .await
        .unwrap()
        .is_none());
    assert!(run.applied_events(&f).is_empty());
    first_request(&f, &run).await;
    assert!(f
        .runner
        .apply_mid_run(&run.reference, "earlier-run", STEP, Riding::History)
        .await
        .unwrap()
        .is_none());
    assert!(run.applied_events(&f).is_empty());
    assert!(run.apply(&f, Riding::History).await.is_some());
}

/// An OpenCode 2 request with nothing to ask for goes out without asking the runner, so
/// a run's first request may leave no request mark. A later request is still inside the
/// run once it carries a reply the run stored after its starting message.
#[tokio::test]
async fn mid_run_applies_after_a_first_request_that_never_asked() {
    let f = fixture();
    let run = start(&f, worker_plan(), true).await;
    let at = f.clock.load(Ordering::SeqCst);
    f.host.push(json!({"id": STEP, "type": "assistant", "finish": "tool-calls",
        "time": {"created": at, "completed": at}, "content": [{"type": "tool",
        "id": "prior", "name": "bash", "state": {"status": "running", "input": {"command": "first"}}}]}));
    f.observe(&run.reference).await;
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    let applied = run
        .apply(&f, Riding::History)
        .await
        .expect("a later request applies though the first never asked");
    assert_eq!(applied.generation, 1);
    assert_eq!(run.applied_events(&f).len(), 1);
}

#[tokio::test]
async fn mid_run_waits_for_an_added_tool() {
    let f = fixture();
    let run = active(&f, without_bash()).await;
    refresh(&f, worker_plan(), rungs::ON_HISTORY_REBUILD).await;
    run.waits(&f).await;
}

#[tokio::test]
async fn mid_run_does_not_meet_run_boundary_or_wider_rebuild_policies() {
    for policy in [
        rungs::IMMEDIATELY,
        rungs::ON_SYSTEM_REBUILD,
        rungs::ON_PREFIX_REBUILD,
    ] {
        let f = fixture();
        let run = active(&f, worker_plan()).await;
        refresh(&f, without_bash(), policy).await;
        run.waits(&f).await;
    }
}

mod rich_ui;

#[tokio::test]
async fn mid_run_waits_for_a_required_relaunch() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    f.host.required_relaunch.store(true, Ordering::SeqCst);
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            json!({"plan": without_bash(), "policy": rungs::ON_HISTORY_REBUILD,
        "generation": 1, "required": true}),
        )
        .await
        .unwrap();
    assert_eq!(reply["accepted_generation"], 1);
    run.waits(&f).await;
    f.host.required_relaunch.store(false, Ordering::SeqCst);
    assert!(
        run.apply(&f, Riding::History).await.is_some(),
        "required alone does not force a relaunch"
    );
}

#[tokio::test]
async fn mid_run_waits_for_a_fork_child() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    let native = run.session(&f).host.unwrap().native_id.0;
    f.runner
        .store
        .write("parent", |tx| tx.put_fork("fork", &native, &json!({})))
        .unwrap();
    run.waits(&f).await;
}

#[tokio::test]
async fn mid_run_waits_for_an_added_compaction_provider() {
    let f = fixture();
    f.host.compaction.store(true, Ordering::SeqCst);
    let run = active(&f, worker_plan()).await;
    let mut plan = without_bash();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    refresh(&f, plan, rungs::ON_HISTORY_REBUILD).await;
    assert!(run
        .session(&f)
        .change
        .pending
        .unwrap()
        .compaction_added
        .is_some());
    run.waits(&f).await;
}

#[tokio::test]
async fn mid_run_waits_for_changed_step_items() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    run.edit(&f, |session| {
        session.change.pending.as_mut().unwrap().step_items.push(
            super::super::step_transform::StepItem {
                provider: "step-provider".into(),
                preset: None,
                params: Map::new(),
                subscriptions: vec![],
            },
        )
    });
    run.waits(&f).await;
}

#[tokio::test]
async fn mid_run_does_not_install_a_catalog_only_offer() {
    let f = fixture();
    let run = active(&f, worker_plan()).await;
    let before = f.runner.surface_in_effect(&run.reference).await.unwrap();
    let candidate = serde_json::from_value(json!({
        "key": {"incarnation": run.session(&f).incarnation(), "applied_generation": 0,
            "generation": 0, "owner_install": false, "frozen_digest": "digest"},
        "tools": [], "tools_digest": "new-digest", "digests": []
    }))
    .unwrap();
    f.runner
        .store
        .write(&run.reference, |tx| {
            tx.stage_tool_catalog_candidate(&candidate)
        })
        .unwrap();
    assert!(run.apply(&f, Riding::History).await.is_none());
    assert_eq!(
        f.runner.surface_in_effect(&run.reference).await.unwrap(),
        before
    );
    assert!(run.applied_events(&f).is_empty());
    assert!(f
        .runner
        .store
        .read(&run.reference, |tx| tx.has_tool_catalog_candidate())
        .unwrap());
}

#[tokio::test]
async fn mid_run_applied_program_move_refuses_with_program_instructions() {
    use crate::runner::tests::program_plan;

    let f = fixture();
    let run = active(&f, program_plan(true, true)).await;
    refresh(&f, program_plan(false, true), rungs::ON_HISTORY_REBUILD).await;
    assert!(run.apply(&f, Riding::History).await.is_some());
    assert_eq!(
        f.runner.mid_run_removal_reason(&run.reference, "bash").unwrap().as_deref(),
        Some("Tool \"bash\" is now available only inside code programs. Call it as tools.bash from codemode, not directly.")
    );
    assert_eq!(
        f.runner
            .mid_run_removal_reason(&run.reference, "codemode")
            .unwrap(),
        None
    );
}

#[test]
fn program_move_uses_the_offered_aliases_only_for_the_same_arrived_item() {
    let mut selection: Selection = serde_json::from_value(json!({
        "module_id": "provider-a", "preset": "selected",
        "params": {"tools": ["lookup"], "direct": []}
    }))
    .unwrap();
    let preset = Some("selected".into());
    let reason = |item: &Selection, arrived, codemode| {
        removal_text(
            "lookup",
            "mcp_lookup",
            codemode,
            Some(("provider-a", &preset)),
            std::slice::from_ref(item),
            arrived,
        )
    };
    assert_eq!(reason(&selection, true, Some("mcp_codemode")),
        "Tool \"mcp_lookup\" is now available only inside code programs. Call it as tools.lookup from mcp_codemode, not directly.");

    let plain = "Tool \"mcp_lookup\" is no longer available. Do not call it.";
    assert_eq!(reason(&selection, true, None), plain);
    assert_eq!(reason(&selection, false, Some("mcp_codemode")), plain);
    selection.preset = None;
    assert_eq!(reason(&selection, true, Some("mcp_codemode")), plain);
    selection.preset = preset.clone();
    selection.module_id = "provider-b".into();
    assert_eq!(reason(&selection, true, Some("mcp_codemode")), plain);
    selection.module_id = "provider-a".into();
    selection
        .params
        .as_mut()
        .unwrap()
        .insert("direct".into(), json!(["lookup"]));
    assert_eq!(reason(&selection, true, Some("mcp_codemode")), plain);
    selection
        .params
        .as_mut()
        .unwrap()
        .insert("tools".into(), json!([]));
    selection
        .params
        .as_mut()
        .unwrap()
        .insert("direct".into(), json!([]));
    assert_eq!(reason(&selection, true, Some("mcp_codemode")), plain);
}

#[tokio::test]
async fn mid_run_removal_refuses_new_calls_but_an_in_flight_call_finishes() {
    use crate::bridge::shim_v4::Transport;
    use crate::head_tools::{HeadTools, ToolOp};
    use crate::native_tools::NoticeTarget;
    use std::{sync::Arc, time::Duration};

    let f = fixture();
    let run = active(&f, worker_plan()).await;
    let session = run.session(&f);
    let native = session.host.unwrap().native_id.0;
    let transport = Arc::new(Transport::default());
    transport.set_ingest(f.runner.clone());
    let tools = HeadTools::new(f.runner.clone(), transport, f.ledger.clone(), None);
    let call = |op, key: &str| {
        let (tools, reference, native) = (tools.clone(), run.reference.clone(), native.clone());
        let target = NoticeTarget::Host(f.host.clone(), session.key.clone());
        let value = json!({"call_id": "call", "call_key": key, "tool": "bash", "args": {"command": "first"}});
        async move {
            tools
                .call(target, &reference, &native, op, &value)
                .await
                .unwrap()
        }
    };
    let blocked = Arc::new(tokio::sync::Semaphore::new(0));
    *f.provider.tool_gate.lock().unwrap() = Some(blocked.clone());
    f.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "original call completed"}]}),
    );
    let old = tokio::spawn(call(ToolOp::Execute, "before/call"));
    tokio::time::timeout(Duration::from_secs(3), async {
        while !f
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .any(|(_, body)| body["name"] == "bash")
        {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("the first call reached its provider");
    assert_eq!(
        f.runner
            .tool_call_record(&run.reference, "before/call")
            .unwrap()
            .unwrap()
            .state,
        super::super::store::tool_call_records::CallState::Dispatched
    );

    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    assert!(run.apply(&f, Riding::History).await.is_some());
    let refused = tokio::time::timeout(Duration::from_secs(3), call(ToolOp::Execute, "after/call"))
        .await
        .unwrap();
    assert_eq!(
        refused,
        json!({"accepted": false, "code": "tool_not_selected",
        "reason": "Tool \"bash\" is no longer available. Do not call it."})
    );
    blocked.add_permits(1);
    let mut answer = old.await.unwrap();
    if answer["pending"] == true {
        answer = tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let answer = call(ToolOp::Wait, "before/call").await;
                if answer["pending"] != true {
                    break answer;
                }
            }
        })
        .await
        .unwrap();
    }
    assert_eq!(answer["result"]["outcome"], "completed", "{answer}");
    assert_eq!(
        answer["result"]["result"]["content"][0]["text"],
        "original call completed"
    );
    f.runner
        .store
        .read(&run.reference, |tx| {
            assert!(tx.call_dispatch("before/call")?.is_some());
            assert!(tx.call_dispatch("after/call")?.is_none());
            Ok(())
        })
        .unwrap();
    f.host.answer(&f.host.only(), "done");
    f.observe(&run.reference).await;
    assert!(f
        .runner
        .mid_run_removed_tools(&run.reference)
        .unwrap()
        .is_empty());
    assert!(f
        .runner
        .surface_in_effect(&run.reference)
        .await
        .unwrap()
        .get("mid_run_removed_tools")
        .is_none());
}

#[tokio::test]
async fn mid_run_restart_before_the_write_leaves_the_same_change_to_apply() {
    let mut f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    let run = active(&f, worker_plan()).await;
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    let before = f.runner.surface_in_effect(&run.reference).await.unwrap();
    f.runner.stop_at(&run.reference, BEFORE_MID_RUN_WRITE);
    assert!(run.try_apply(&f, Riding::History).await.is_err());
    f.restart();
    f.runner.background_recovery().await;
    let session = run.session(&f);
    assert_eq!(session.baseline.applied_generation, 0);
    assert!(session.change.pending.is_some());
    assert!(!session.change.ride_due);
    assert!(f.runner.stored_floor(&run.reference).is_none());
    assert!(run.applied_events(&f).is_empty());
    assert_eq!(
        f.runner.active_run_id(&run.reference).as_deref(),
        Some(run.run.as_str())
    );
    assert_eq!(
        f.runner.surface_in_effect(&run.reference).await.unwrap(),
        before
    );
    let applied = run
        .apply(&f, Riding::History)
        .await
        .expect("retry applies at the same step");
    assert_eq!(applied.generation, 1);
    assert_eq!(run.applied_events(&f)[0]["step"], STEP);
    assert_eq!(
        f.runner.stored_floor(&run.reference).unwrap().through_mid,
        STEP
    );
}

#[tokio::test]
async fn mid_run_restart_after_the_write_keeps_the_surface_event_and_signed_floor() {
    let mut f = fixture();
    f.host.held.store(true, Ordering::SeqCst);
    let run = active(&f, worker_plan()).await;
    refresh(&f, without_bash(), rungs::ON_HISTORY_REBUILD).await;
    f.runner.stop_at(&run.reference, AFTER_MID_RUN_WRITE);
    assert!(run.try_apply(&f, Riding::History).await.is_err());
    let committed = run.session(&f);
    let surface = f.runner.surface_in_effect(&run.reference).await.unwrap();
    let floor = f.runner.stored_floor(&run.reference).unwrap();
    assert_eq!(committed.baseline.applied_generation, 1);
    assert_eq!(floor.through_mid, STEP);
    f.restart();
    f.runner.background_recovery().await;
    assert_eq!(
        f.runner.active_run_id(&run.reference).as_deref(),
        Some(run.run.as_str())
    );
    assert!(run.apply(&f, Riding::CacheExpired).await.is_none());
    let resumed = run.session(&f);
    assert_eq!(resumed.baseline, committed.baseline);
    assert_eq!(resumed.change.mid_run, committed.change.mid_run);
    assert!(resumed.change.ride_due);
    assert_eq!(
        f.runner.surface_in_effect(&run.reference).await.unwrap(),
        surface
    );
    assert_eq!(f.runner.stored_floor(&run.reference).unwrap(), floor);
    let events = run.applied_events(&f);
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["reason"], "mid_run_history");
}
