use super::*;
use crate::runner::plan_notes::{self, RunStart};
use std::sync::atomic::Ordering;

const EFFORT_ROUTE: &str = "anthropic/claude-opus-5-5";

fn effort_plan(effort: &str) -> Value {
    let mut plan = worker_plan();
    plan["model"] = json!({"provider":"anthropic", "model":"claude-opus-5-5", "variant": effort});
    plan
}

async fn effort_session(fact: bool) -> (Fixture, String) {
    use super::effort_catalog::{tests::Fusiform, Catalog};
    let f = fixture();
    let fusiform = std::sync::Arc::new(Fusiform::default());
    *fusiform.fact.lock().unwrap() = Some(fact);
    f.runner.set_effort_catalog(Catalog::new(fusiform));
    f.host.in_place.store(true, Ordering::SeqCst);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Frozen system text.".into());
    let reference = owner().session_ref().unwrap();
    f.call(
        &owner(),
        "session.send",
        json!({"prompt":"hello", "send_id":"first", "plan":effort_plan("low")}),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    let mut session = record(&f, &reference);
    let mut model = cortexkit_role_compaction::setup::ModelRef::new("anthropic", "claude-opus-5-5");
    model.variant = Some("low".into());
    session.change.last_request = Some(plan_notes::RequestMark {
        route: Some(EFFORT_ROUTE.into()),
        selection: Some(plan_notes::RequestSelection::new(
            &session.harness,
            model,
            None,
        )),
        ..Default::default()
    });
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    (f, reference)
}

#[tokio::test]
async fn effort_change_refresh_never_fetches_and_keeps_the_frozen_surface() {
    let (f, reference) = effort_session(true).await;
    let before = crate::runner::session_change::surface(&record(&f, &reference));
    assert_eq!(before["system_text"], "Frozen system text.");
    let calls = f.provider.requests.lock().unwrap().len();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Unrequested Persona edit.".into());
    let reply = refresh(&f, effort_plan("high"), "on_prefix_rebuild", 39).await;
    assert_eq!(reply["applies_from_next_run"], true);
    assert_eq!(
        f.provider.requests.lock().unwrap().len(),
        calls,
        "effort must not refetch the plan"
    );
    start(&f, &reference, "second").await;
    let session = record(&f, &reference);
    let after = crate::runner::session_change::surface(&session);
    assert_eq!(session.baseline.applied_generation, 39);
    assert_eq!(before["system_text"], after["system_text"]);
    assert_eq!(before["tools"], after["tools"]);
    assert_eq!(
        f.runner
            .request_model(&reference, &session)
            .unwrap()
            .unwrap()
            .variant
            .as_deref(),
        Some("high")
    );
}

async fn effort_change_with_waiting_text(fact: bool) -> (Fixture, String, Value) {
    let (f, reference) = effort_session(fact).await;
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "A waiting system edit.".into());
    refresh(&f, effort_plan("low"), "on_prefix_rebuild", 38).await;
    let before = record(&f, &reference);
    let calls = f.provider.requests.lock().unwrap().len();
    let reply = refresh(&f, effort_plan("high"), "immediately", 39).await;
    assert_eq!(
        reply["pending"],
        json!({"generation":39, "policy":"on_prefix_rebuild"})
    );
    assert_eq!(f.provider.requests.lock().unwrap().len(), calls);
    let accepted = record(&f, &reference);
    assert_eq!(accepted.baseline.accepted_generation, 39);
    assert_eq!(
        accepted.change.pending_since_ms,
        before.change.pending_since_ms
    );
    assert_eq!(
        accepted.change.pending.unwrap().system,
        before.change.pending.unwrap().system
    );
    assert_eq!(
        refresh(&f, effort_plan("high"), "immediately", 39).await,
        reply
    );
    start(&f, &reference, "second").await;
    let started = record(&f, &reference);
    assert_eq!(
        f.runner
            .request_model(&reference, &started)
            .unwrap()
            .unwrap()
            .variant
            .as_deref(),
        Some("high")
    );
    f.runner
        .run_start_reconcile(
            &reference,
            Some(EFFORT_ROUTE),
            Some("system"),
            RunStart::Runner,
        )
        .await
        .unwrap();
    let offered = f.runner.run_start_surface(&reference).await.unwrap();
    (f, reference, offered)
}

#[tokio::test]
async fn effort_change_without_a_ride_keeps_the_older_text_edit_waiting() {
    let (f, reference, offered) = effort_change_with_waiting_text(true).await;
    assert_ne!(offered["install"], true);
    assert_eq!(offered["system_text"], "Frozen system text.");
    let session = record(&f, &reference);
    assert_eq!(session.baseline.applied_generation, 0);
    assert_eq!(session.change.pending.unwrap().generation, 39);
    assert!(session.change.reconcile.is_none());
}

#[tokio::test]
async fn effort_change_that_rides_rebuilds_with_the_waiting_text() {
    let (f, reference, offered) = effort_change_with_waiting_text(false).await;
    assert_eq!(offered["install"], true);
    assert_eq!(offered["system_text"], "A waiting system edit.");
    assert_eq!(
        record(&f, &reference).change.reconcile.unwrap().reason,
        "effort_change"
    );
    f.runner
        .confirm_surface(&reference, 39, true, "installed")
        .await
        .unwrap();
    assert_eq!(record(&f, &reference).baseline.applied_generation, 39);
}

#[tokio::test]
async fn effort_change_without_a_stored_identity_fetches_as_before() {
    let (f, reference) = effort_session(true).await;
    let mut session = record(&f, &reference);
    session.change.plan_without_effort = None;
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    let calls = f.provider.requests.lock().unwrap().len();
    refresh(&f, effort_plan("high"), "on_prefix_rebuild", 39).await;
    assert!(f.provider.requests.lock().unwrap().len() > calls);
}

#[tokio::test]
async fn effort_change_with_explicit_refetch_reads_the_plan() {
    let (f, _) = effort_session(true).await;
    let calls = f.provider.requests.lock().unwrap().len();
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan":effort_plan("high"),
        "generation":39, "policy":"on_prefix_rebuild", "refetch":["prefrontal-core"]}),
    )
    .await
    .unwrap();
    assert!(f.provider.requests.lock().unwrap().len() > calls);
}

#[tokio::test]
async fn effort_change_on_a_different_model_reads_the_plan() {
    let (f, _) = effort_session(true).await;
    let calls = f.provider.requests.lock().unwrap().len();
    let mut plan = effort_plan("high");
    plan["model"]["model"] = json!("claude-sonnet-5-5");
    refresh(&f, plan, "on_prefix_rebuild", 39).await;
    assert!(f.provider.requests.lock().unwrap().len() > calls);
}

async fn idle() -> (Fixture, String) {
    let f = fixture();
    f.host.in_place.store(true, Ordering::SeqCst);
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "Keep these bytes.".into());
    let reference = owner().session_ref().unwrap();
    f.call(
        &owner(),
        "session.send",
        json!({
            "prompt": "hello", "send_id": "first", "plan": worker_plan(),
            "model": {"provider": "anthropic", "model": "claude-opus-5-5"}
        }),
    )
    .await
    .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    (f, reference)
}

async fn refresh(f: &Fixture, plan: Value, policy: &str, generation: u64) -> Value {
    f.call(
        &owner(),
        "session.refresh",
        json!({
            "plan": plan, "policy": policy, "generation": generation
        }),
    )
    .await
    .unwrap()
}

async fn start(f: &Fixture, reference: &str, id: &str) {
    f.call(
        &owner(),
        "session.send",
        json!({"prompt": "next", "send_id": id}),
    )
    .await
    .unwrap();
    f.handover_finished(reference).await;
    f.observe(reference).await;
}

fn record(f: &Fixture, reference: &str) -> SessionRecord {
    f.runner.session(reference).unwrap().unwrap()
}

async fn legacy_tool_session(keep_definitions: bool) -> (Fixture, String, Value) {
    let (f, reference) = idle().await;
    let surface = f.runner.run_start_surface(&reference).await.unwrap();
    let mut session = record(&f, &reference);
    assert!(session.change.tools_digest.take().is_some());
    let frozen = session.frozen.get(HOST_TOOLS).unwrap();
    assert!(!frozen.as_array().unwrap().is_empty());
    assert_eq!(frozen, &surface["tools"]);
    if !keep_definitions {
        session.frozen.make_mut().remove(HOST_TOOLS);
    }
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    (f, reference, surface["tools"].clone())
}

fn aft_catalog_digest(baseline: &Baseline) -> &str {
    &baseline
        .items
        .iter()
        .find(|item| item.provider == "aft" && item.item.as_deref() == Some("tools"))
        .unwrap()
        .item_digest
}

async fn refetch_legacy_tools(f: &Fixture) -> Value {
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": worker_plan(), "generation": 1, "policy": "immediately", "refetch": ["aft"]}),
    )
    .await
    .unwrap()
}

fn move_catalog_digest(f: &Fixture) {
    f.provider
        .catalog_salt
        .lock()
        .unwrap()
        .insert("aft".into(), "-new-capabilities".into());
}

#[tokio::test]
async fn legacy_refresh_with_identical_tools_keeps_the_frozen_prefix_without_install() {
    let (f, reference, tools) = legacy_tool_session(true).await;
    f.store
        .with_conn_fenced(|db| {
            db.execute(
                "INSERT INTO harness_runner_system(session_ref,lineage,model,host) VALUES (?1,'lineage','model','host')",
                [&reference],
            )
        })
        .unwrap();
    move_catalog_digest(&f);
    let reply = refetch_legacy_tools(&f).await;
    let accepted = record(&f, &reference);
    let pending = accepted.change.pending.as_ref().unwrap();
    assert_ne!(
        aft_catalog_digest(&accepted.baseline),
        aft_catalog_digest(&pending.baseline)
    );
    assert_eq!(pending.tool_definitions.as_deref(), Some(&tools));
    assert!(
        !pending.tools_changed,
        "identical frozen definitions must not count as a tool change"
    );
    assert!(
        accepted.change.tools_digest.is_none(),
        "comparison must not backfill the applied record"
    );
    assert_eq!(reply["applies_from_next_run"], true);

    start(&f, &reference, "second").await;
    let surface = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(surface["generation"], 1);
    assert!(surface.get("install").is_none());
    assert_eq!(surface["tools"], tools);
    assert!(!record(&f, &reference).change.ride_due);
    let lineage = f
        .store
        .with_read(|db| {
            db.query_row(
                "SELECT lineage FROM harness_runner_system WHERE session_ref=?1",
                [&reference],
                |row| row.get::<_, String>(0),
            )
        })
        .unwrap();
    assert_eq!(lineage, "lineage");
}

#[tokio::test]
async fn legacy_refresh_offers_changed_tool_definitions_under_the_same_names() {
    let (f, reference, tools) = legacy_tool_session(true).await;
    f.provider.tool_descriptions.lock().unwrap().insert(
        ("aft".into(), "read".into()),
        "Read text from a path in the workspace.".into(),
    );
    refetch_legacy_tools(&f).await;
    let accepted = record(&f, &reference);
    let pending = accepted.change.pending.as_ref().unwrap();
    assert_eq!(accepted.baseline.tool_names, pending.baseline.tool_names);
    assert_eq!(
        aft_catalog_digest(&accepted.baseline),
        aft_catalog_digest(&pending.baseline)
    );
    assert!(pending.tools_changed);
    let offer = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(offer["install"], true);
    assert_ne!(offer["tools"], tools);
}

#[tokio::test]
async fn legacy_refresh_without_frozen_tools_still_compares_catalog_digests() {
    let (f, reference, tools) = legacy_tool_session(false).await;
    move_catalog_digest(&f);
    refetch_legacy_tools(&f).await;
    let accepted = record(&f, &reference);
    assert!(!accepted.frozen.contains_key(HOST_TOOLS));
    let pending = accepted.change.pending.as_ref().unwrap();
    assert_ne!(
        aft_catalog_digest(&accepted.baseline),
        aft_catalog_digest(&pending.baseline)
    );
    assert_eq!(pending.tool_definitions.as_deref(), Some(&tools));
    assert!(pending.tools_changed);
    let offer = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(offer["install"], true);
}

/// The stand-in's model input, excluding bookkeeping such as the plan generation.
fn request_bytes(f: &Fixture, reference: &str) -> Vec<u8> {
    let session = record(f, reference);
    let surface = crate::runner::session_change::surface(&session);
    let messages = f.host.session(|host| host.rows.clone());
    serde_json::to_vec(
        &json!({"system": surface["system_text"], "tools": surface["tools"],
        "messages": messages, "plan_notes": plan_notes::listed(&session.change)}),
    )
    .unwrap()
}

#[tokio::test]
async fn no_surface_applies_at_next_run_without_note_floor_or_request_changes() {
    let (control, control_ref) = idle().await;
    start(&control, &control_ref, "second").await;
    let expected = request_bytes(&control, &control_ref);
    for policy in cortexkit_role_llm_runner::rungs::ALL
        .iter()
        .copied()
        .chain([cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD])
    {
        let (f, reference) = idle().await;
        let reply = refresh(&f, worker_plan(), policy, 1).await;
        assert_eq!(reply["applies_from_next_run"], true, "{reply}");
        let pending = record(&f, &reference);
        assert!(pending
            .change
            .pending
            .as_ref()
            .unwrap()
            .surfaces()
            .is_empty());
        assert_eq!(
            pending.baseline.applied_generation, 0,
            "applied at acceptance: {policy}"
        );
        f.clock.fetch_add(7 * 24 * 60 * 60 * 1000, Ordering::SeqCst);
        let sweep = f.runner.sweep_session(&reference).unwrap().unwrap();
        assert!(sweep.pending_no_surface());
        assert!(!sweep.change_due());
        let mut guard = Some(f.runner.lock(&reference).await);
        assert!(!f.runner.apply_change(&reference, &mut guard).await.unwrap());
        drop(guard);
        assert_eq!(record(&f, &reference).baseline.applied_generation, 0);
        start(&f, &reference, "second").await;
        let applied = record(&f, &reference);
        assert_eq!(applied.baseline.applied_generation, 1, "{policy}");
        assert!(applied.change.pending.is_none());
        assert!(applied.change.notes.is_empty());
        assert!(!applied.change.ride_due);
        assert!(applied.change.reconcile.is_none());
        assert!(f.runner.stored_floor(&reference).is_none());
        assert_eq!(request_bytes(&f, &reference), expected, "{policy}");
    }
}

/// The run that brings a plan change into effect is marked with the new plan's reply method, so
/// its plain text is no answer. It has to get the new plan's reminder, too: nobody would see that
/// the person got no answer.
#[tokio::test]
async fn no_surface_a_run_that_brings_the_change_into_effect_is_checked_for_its_answer() {
    use cortexkit_role_llm_runner::answer_check::{AnswerCheck, PLAN_ANSWER_CHECK};

    let (f, reference) = idle().await;
    f.runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            session.registrations = serde_json::from_value(json!([
                {"module_id": "aft", "preset": null, "names": ["bash"], "dropped": []}
            ]))
            .unwrap();
            tx.put_session(&session, 0)
        })
        .unwrap();
    let mut plan = worker_plan();
    plan["reply_method"] = json!("say");
    plan[PLAN_ANSWER_CHECK] = json!(AnswerCheck::new("bash", "Please answer.").unwrap());
    let policy = cortexkit_role_llm_runner::rungs::ON_HISTORY_REBUILD;
    let reply = refresh(&f, plan, policy, 1).await;
    assert_eq!(reply["applies_from_next_run"], true, "{reply}");
    // The start itself takes the check, because a short run can be over before the change is
    // applied. A longer one is looked at again then.
    let waiting = f.runner.session(&reference).unwrap().unwrap();
    let check = answer_check::at_start(&waiting).map(|check| check.tool.as_str());
    assert_eq!(check, Some("bash"));
    start(&f, &reference, "second").await;
    let started = f
        .runner
        .store
        .snapshot(&reference, |tx| tx.live_runs::<RunRecord>())
        .unwrap()
        .pop()
        .unwrap();
    let started = json!(started);
    assert_eq!(started["reply_method"], "say", "{started}");
    assert_eq!(started["answered"]["tool"], "bash", "{started}");
}

fn without_bash() -> Value {
    let mut plan = worker_plan();
    for provider in plan["composition"]["providers"].as_array_mut().unwrap() {
        provider["tools"]
            .as_array_mut()
            .unwrap()
            .retain(|tool| tool["name"] != "bash");
    }
    plan["composition_digest"] = json!(cortexkit_role_tool_provider::catalog::composition_digest(
        &plan["composition"]
    )
    .unwrap());
    plan
}

#[tokio::test]
async fn no_surface_only_advances_for_a_new_start_and_matching_generation() {
    let (f, reference) = idle().await;
    start(&f, &reference, "second").await;
    f.runner
        .record_request_first(
            &reference,
            plan_notes::First::Transcript {
                mid: Some("first-message".into()),
            },
        )
        .await
        .unwrap();
    refresh(&f, worker_plan(), "on_prefix_rebuild", 1).await;
    f.runner
        .run_start_reconcile(&reference, None, None, RunStart::Runner)
        .await
        .unwrap();
    assert_eq!(
        record(&f, &reference).baseline.applied_generation,
        0,
        "a later request is not a run start"
    );
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    assert_eq!(
        record(&f, &reference).baseline.applied_generation,
        0,
        "ending a run is not starting one"
    );
    refresh(&f, worker_plan(), "on_prefix_rebuild", 2).await;
    let guard = f.runner.lock(&reference).await;
    f.runner
        .apply_no_surface_at_start(&reference, Some(1), None)
        .await
        .unwrap();
    drop(guard);
    assert_eq!(
        record(&f, &reference).baseline.applied_generation,
        0,
        "a superseded start applied a later generation"
    );
    // Pi can start its next run before the preceding run's final report lands.
    // Its before-agent-start signal, not the runner's previous request mark, is final.
    f.runner
        .run_start_reconcile(&reference, None, None, RunStart::Host)
        .await
        .unwrap();
    assert_eq!(record(&f, &reference).baseline.applied_generation, 2);
    let surface = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(surface["generation"], 2);
    assert_ne!(
        surface["install"], true,
        "identical tools need no install handshake"
    );
}

#[tokio::test]
async fn no_surface_is_not_a_rebuild_for_the_next_tools_change() {
    let (f, reference) = idle().await;
    refresh(&f, worker_plan(), "on_prefix_rebuild", 1).await;
    start(&f, &reference, "second").await;
    assert_eq!(record(&f, &reference).baseline.applied_generation, 1);
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    let tools = crate::runner::session_change::surface(&record(&f, &reference))["tools"].clone();
    let reply = refresh(&f, without_bash(), "on_prefix_rebuild", 2).await;
    assert_eq!(reply["applies_from_next_run"], false);
    assert_eq!(
        record(&f, &reference)
            .change
            .pending
            .as_ref()
            .unwrap()
            .surfaces(),
        vec![cortexkit_role_llm_runner::session_change::surfaces::TOOLS]
    );
    start(&f, &reference, "third").await;
    f.runner
        .run_start_reconcile(
            &reference,
            Some("anthropic/claude-opus-5-5"),
            Some("system"),
            RunStart::Runner,
        )
        .await
        .unwrap();
    let surface = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(surface["tools"], tools);
    assert_ne!(surface["install"], true);
    let session = record(&f, &reference);
    assert_eq!(session.baseline.applied_generation, 1);
    assert_eq!(session.change.pending.unwrap().generation, 2);
    assert!(session.change.reconcile.is_none());
    assert!(!session.change.ride_due);
    assert!(f.runner.stored_floor(&reference).is_none());
}
