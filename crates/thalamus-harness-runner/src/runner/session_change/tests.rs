//! `session.refresh` and a session's compaction item (compaction contract W2.5). A
//! change may add an item to a session that has none: it is accepted, waits for the next
//! run boundary like the rest of the change, and from then on the session is compacted
//! by that provider, whose first Setup covers the history already there. Any other
//! change to the item is refused naming `plan.compaction_item`. A change to whether the
//! session is interactive keeps a refusal of its own.
use super::*;
use crate::runner::stand_in::{binding_as, fixture, owner, Fixture};
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::tests::{send, worker_plan};
use std::sync::atomic::Ordering;
use std::sync::Arc;

pub(super) fn write_sample(name: &str, value: &Value) {
    if let Some(dir) = std::env::var_os("THALAMUS_NEXT_VIEW_SAMPLES_DIR") {
        let path = std::path::PathBuf::from(dir).join(name);
        std::fs::write(
            path,
            format!("{}\n", serde_json::to_string_pretty(value).unwrap()),
        )
        .unwrap();
    }
}

fn owner_on(harness: &str) -> Binding {
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
    binding.set_folder("/tmp/project");
    binding
}

async fn admit_on(f: &Fixture, binding: &Binding, plan: Value) -> String {
    let mut params = send("first prompt", "first");
    params["plan"] = plan;
    f.call(binding, "session.send", params).await.unwrap();
    let reference = binding.session_ref().unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    reference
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

#[tokio::test]
async fn next_view_describe_and_baseline_samples_on_supported_hosts() {
    for (name, harness, mid_run) in [
        ("opencode2", host::OPENCODE2, true),
        ("pi", host::PI, false),
        ("claude-code", host::CLAUDE_CODE, true),
        ("antigravity", host::ANTIGRAVITY, false),
    ] {
        let f = crate::runner::stand_in::fixture_for(harness);
        let binding = owner_on(harness);
        f.host.mid_run_apply.store(mid_run, Ordering::SeqCst);
        admit_on(&f, &binding, worker_plan()).await;
        let describe = f.call(&binding, "role.describe", json!({})).await.unwrap();
        let baseline = f
            .call(&binding, "session.baseline", json!({}))
            .await
            .unwrap();
        let ordered = json!([
            "on_prefix_rebuild",
            "on_system_rebuild",
            "on_history_rebuild",
            "on_next_view",
            "immediately"
        ]);
        assert_eq!(baseline["baseline"]["rungs"]["tools"], ordered);
        assert_eq!(baseline["baseline"]["rungs"]["system_text"], ordered);
        assert_eq!(
            baseline["baseline"]["session_capabilities"][MID_RUN_APPLY] == true,
            mid_run
        );
        assert!(describe.get("rungs").is_none());
        write_sample(&format!("{name}-role.describe.json"), &describe);
        write_sample(&format!("{name}-session.baseline.json"), &baseline);
    }
}

/// An Antigravity session lists every rung and takes a change under a deferred one, which
/// then waits. A session that an older build admitted has only `immediately` on record: it
/// lists the standard rungs too, and `on_next_view` once a rendered view is recorded.
#[tokio::test]
async fn antigravity_takes_a_change_that_waits_also_on_an_older_session() {
    let f = crate::runner::stand_in::fixture_for(host::ANTIGRAVITY);
    let binding = owner_on(host::ANTIGRAVITY);
    let reference = admit_on(&f, &binding, worker_plan()).await;
    let accepted = f
        .call(
            &binding,
            "session.refresh",
            json!({"plan": without_bash(), "policy": "on_prefix_rebuild", "generation": 1}),
        )
        .await
        .unwrap();
    assert_eq!(accepted["applies_from_next_run"], false, "{accepted}");
    let listed = async || {
        let reply = f
            .call(&binding, "session.baseline", json!({}))
            .await
            .unwrap();
        let rungs = reply["baseline"]["rungs"].clone();
        assert_eq!(rungs["tools"], rungs["system_text"], "{rungs}");
        rungs["tools"].clone()
    };
    assert_eq!(
        listed().await,
        json!(supported_rungs(host::ANTIGRAVITY).tools)
    );

    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.baseline.rungs = Some(Rungs {
        tools: vec![rungs::IMMEDIATELY.into()],
        system_text: vec![rungs::IMMEDIATELY.into()],
    });
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    assert_eq!(listed().await, json!(standard_rungs()));
    f.runner
        .record_request_render(&reference, None, Some(1))
        .await
        .unwrap();
    assert_eq!(listed().await[3], ON_NEXT_VIEW);
}

/// A host that asks before its run's first request exists gets the answer that request would
/// give: the view waiting for it decides, by what it changes in the history. Asking applies
/// no view.
#[tokio::test]
async fn a_foretold_request_reaches_the_points_its_waiting_view_gives() {
    use super::super::plan_notes::{reasons, First, Markers, RunStart};
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    enum Waiting {
        None,
        /// Leaves out a reply, with this many entries from it to the chat's end.
        Drops(usize),
        /// Cuts through the first reply.
        Cuts,
    }
    const FAR: usize = 24;
    const NEAR: usize = 4;
    let notes = cortexkit_role_llm_runner::plan_notes::NOTES_UNTIL_REBUILD;
    for (policy, waiting, reached) in [
        (rungs::ON_PREFIX_REBUILD, Waiting::None, None),
        (ON_NEXT_VIEW, Waiting::None, None),
        (notes, Waiting::Drops(FAR), Some(reasons::HISTORY_RIDES)),
        (
            rungs::ON_HISTORY_REBUILD,
            Waiting::Drops(FAR),
            Some(reasons::HISTORY_RIDES),
        ),
        (rungs::ON_PREFIX_REBUILD, Waiting::Drops(FAR), None),
        (notes, Waiting::Drops(NEAR), None),
        (ON_NEXT_VIEW, Waiting::Drops(NEAR), Some(reasons::NEXT_VIEW)),
        (
            rungs::ON_PREFIX_REBUILD,
            Waiting::Cuts,
            Some(reasons::HISTORY_REWRITTEN),
        ),
    ] {
        let (f, _) = compacting();
        f.host.in_place.store(true, Ordering::SeqCst);
        let reference = idle(&f, compacted_plan()).await;
        for n in 0..FAR / 2 {
            let id = format!("more-{n}");
            f.call(&owner(), "session.send", send(&id, &id))
                .await
                .unwrap();
            f.handover_finished(&reference).await;
            f.observe(&reference).await;
            f.host.answer(&f.host.only(), "answer");
            f.observe(&reference).await;
        }
        let step = || {
            f.runner
                .compaction_step(&reference, "unchanged", None, None, None)
        };
        let set_view = async |view: View| {
            let answer = f
                .call(&provider(), "session.apply_view", json!({"view": view}))
                .await
                .unwrap();
            assert_eq!(answer["answer"], "accepted", "{answer}");
        };
        step().await.unwrap().unwrap();
        set_view(View::seal(1, Vec::new())).await;
        let sent = step().await.unwrap().unwrap();
        f.runner
            .record_request_render(
                &reference,
                Some(First::of_plan(&sent.plan)),
                sent.view_version,
            )
            .await
            .unwrap();
        let mut plan = without_bash();
        plan["compaction_item"] = compacted_plan()["compaction_item"].clone();
        f.call(
            &owner(),
            "session.refresh",
            json!({"plan": plan, "policy": policy, "generation": 1}),
        )
        .await
        .unwrap();

        let entries = f.runner.stored_entry_index(&reference).unwrap();
        let replies: Vec<&str> = entries
            .iter()
            .filter(|entry| entry.role == "assistant")
            .map(|entry| entry.mid.as_str())
            .collect();
        let edit = match waiting {
            Waiting::None => None,
            Waiting::Drops(back) => Some(EditOp::Drop {
                mid: replies[replies.len() - back / 2].into(),
                part: None,
            }),
            Waiting::Cuts => Some(EditOp::Cut {
                through: replies[0].into(),
            }),
        };
        let version = if edit.is_some() { 2 } else { 1 };
        if let Some(edit) = edit {
            set_view(View::seal(2, vec![Edit::new(2, edit)])).await;
        }
        f.runner
            .reconcile_on_predicted_render(&reference, RunStart::Host, Markers::Lookback)
            .await
            .unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        assert_eq!(
            session.change.reconcile.as_ref().map(|r| r.reason.as_str()),
            reached,
            "{policy} with view {version}"
        );
        assert_eq!(session.change.rendered_view_version(), Some(1));
        assert_eq!(step().await.unwrap().unwrap().view_version, Some(version));
    }
}

/// What the provider counted for the last request says something about the chat as it is only
/// when that request was rendered under the view that applies, and no other one waits.
#[tokio::test]
async fn the_last_request_counts_only_under_the_view_that_applies() {
    use cortexkit_role_compaction::view::View;
    let (f, _) = compacting();
    let reference = idle(&f, compacted_plan()).await;
    let counts = || {
        let compaction = f.runner.compaction().unwrap();
        compaction
            .sessions
            .last_request_under_applied(&reference)
            .unwrap()
    };
    // Plans a request and says that it went out, and which view it went out under.
    let request = async || {
        let plan = f
            .runner
            .compaction_step(&reference, "unchanged", None, None, None)
            .await
            .unwrap()
            .unwrap();
        let compaction = f.runner.compaction().unwrap();
        let sent = compaction.sessions.rendered(&reference, 1, None, None);
        sent.await.unwrap();
        plan.view_version
    };
    let set_view = async |version: u64| {
        let view = View::seal(version, Vec::new());
        let answer = f
            .call(&provider(), "session.apply_view", json!({"view": view}))
            .await
            .unwrap();
        assert_eq!(answer["answer"], "accepted", "{answer}");
    };
    assert!(!counts(), "no request went out yet");
    request().await;
    assert!(counts(), "no view applies, and the last request had none");
    set_view(1).await;
    assert!(!counts(), "the first view waits");
    assert_eq!(request().await, Some(1));
    assert!(counts());
    set_view(2).await;
    assert!(!counts(), "the second view waits");

    // As a freeze applies it, without a request.
    let store = crate::neutral::store::CompactionStore::open(f.store.clone()).unwrap();
    let mut stored = store.load(&reference).unwrap();
    let views = std::sync::Arc::make_mut(&mut stored.views);
    views.applied = views.pending.take();
    store.put(&reference, &stored).unwrap();
    assert!(!counts(), "the last request had the first view");
    assert_eq!(request().await, Some(2));
    assert!(counts());
}

#[tokio::test]
async fn next_view_legacy_requires_a_render_and_uses_the_same_lists_for_acceptance() {
    let f = fixture();
    let reference = admit_on(&f, &owner(), worker_plan()).await;
    let mut session = f.runner.session(&reference).unwrap().unwrap();
    session.baseline.rungs = Some(supported_rungs("fallback"));
    f.runner
        .store
        .write(&reference, |tx| tx.put_session(&session, f.runner.now()))
        .unwrap();
    let refresh = json!({"plan": without_bash(), "policy": ON_NEXT_VIEW, "generation": 1});
    let listed = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(
        listed["baseline"]["rungs"]["tools"],
        json!(super::standard_rungs())
    );
    let refusal = f
        .call(&owner(), "session.refresh", refresh.clone())
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "rung_unsupported");
    assert_eq!(
        refusal.detail,
        Some(json!({"surface": "tools", "rung": "on_next_view"}))
    );
    assert_eq!(
        serde_json::to_value(f.runner.session(&reference).unwrap().unwrap()).unwrap(),
        serde_json::to_value(session).unwrap()
    );

    assert!(f.runner.needs_view_ack(&reference, 5).unwrap());
    f.runner
        .record_request_render(&reference, None, Some(5))
        .await
        .unwrap();
    assert!(!f.runner.needs_view_ack(&reference, 5).unwrap());
    let listed = f
        .call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap();
    assert_eq!(listed["baseline"]["rungs"]["tools"][3], "on_next_view");
    let accepted = f.call(&owner(), "session.refresh", refresh).await.unwrap();
    assert_eq!(accepted["accepted_generation"], 1);
    assert!(!f.runner.pending_new_view(&reference, 5).unwrap());
    assert!(f.runner.pending_new_view(&reference, 6).unwrap());
    let stored = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        stored
            .change
            .pending
            .as_ref()
            .unwrap()
            .accepted_view_version,
        Some(5)
    );
    write_sample(
        "rollback-session-record.json",
        &serde_json::to_value(stored).unwrap(),
    );
}

#[tokio::test]
async fn next_view_pi_waits_for_a_render_then_offers_the_change_at_run_start() {
    use super::super::plan_notes::{First, RunStart};
    let mut f = crate::runner::stand_in::fixture_for(host::PI);
    f.host.in_place.store(true, Ordering::SeqCst);
    let binding = owner_on(host::PI);
    let reference = admit_on(&f, &binding, worker_plan()).await;
    let first = First::Transcript {
        mid: Some("first".into()),
    };
    f.runner
        .record_request_render(&reference, Some(first.clone()), Some(1))
        .await
        .unwrap();
    f.call(
        &binding,
        "session.refresh",
        json!({
            "plan": without_bash(), "policy": rungs::ON_HISTORY_REBUILD, "generation": 1,
        }),
    )
    .await
    .unwrap();
    f.call(
        &binding,
        "session.refresh_policy",
        json!({
            "send_id": "escalate", "policy": ON_NEXT_VIEW, "generation": 1,
        }),
    )
    .await
    .unwrap();

    // Neither a refused/held view nor the view already in the last request
    // supplies a newer version to the request's reconcile check.
    assert!(!f
        .runner
        .reconcile_on_first_render(&reference, &first, RunStart::Host, false, Some(1))
        .await
        .unwrap());
    assert!(!f
        .runner
        .reconcile_on_first_render(&reference, &first, RunStart::Host, false, None)
        .await
        .unwrap());
    let current = f.runner.surface_in_effect(&reference).await.unwrap();
    assert_eq!(current["generation"], 0);

    // Pi renders the view after settling this run's surface. It cannot change
    // the surface of an active run, and the next boundary can use the durable mark.
    f.runner
        .record_request_render(&reference, Some(first), Some(2))
        .await
        .unwrap();
    assert_eq!(
        f.runner.surface_in_effect(&reference).await.unwrap()["generation"],
        0
    );
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    f.restart();
    f.runner
        .run_start_reconcile(&reference, None, None, RunStart::Host)
        .await
        .unwrap();
    let offered = f.runner.run_start_surface(&reference).await.unwrap();
    assert_eq!(offered["generation"], 1, "{offered}");
    assert_eq!(offered["install"], true);
    f.runner
        .confirm_surface(&reference, 1, true, "")
        .await
        .unwrap();
    let event = f
        .runner
        .store
        .events_after(&reference, None, 100)
        .unwrap()
        .into_iter()
        .map(|(_, event)| event)
        .find(|event| event["event"] == "plan_applied")
        .unwrap();
    assert_eq!(event["reason"], "next_view");
}

#[tokio::test]
async fn next_view_only_reconciles_a_view_the_compaction_step_can_render() {
    use super::super::plan_notes::{First, RunStart};
    use cortexkit_role_compaction::view::{Edit, EditOp, View};
    let (f, _) = compacting();
    f.host.in_place.store(true, Ordering::SeqCst);
    let reference = idle(&f, compacted_plan()).await;
    let step = || {
        f.runner
            .compaction_step(&reference, "unchanged", None, None, None)
    };
    step().await.unwrap().unwrap();
    let fixture = &f;
    let set_view = |view| async move {
        fixture
            .call(&provider(), "session.apply_view", json!({"view": view}))
            .await
            .unwrap()
    };
    assert_eq!(
        set_view(View::seal(1, Vec::new())).await["answer"],
        "accepted"
    );
    let first = step().await.unwrap().unwrap();
    let rendered = First::of_plan(&first.plan);
    f.runner
        .record_request_render(&reference, Some(rendered.clone()), first.view_version)
        .await
        .unwrap();
    let mut plan = without_bash();
    plan["compaction_item"] = compacted_plan()["compaction_item"].clone();
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": plan, "policy": ON_NEXT_VIEW, "generation": 1}),
    )
    .await
    .unwrap();

    let bad = View::seal(
        2,
        vec![Edit::new(
            2,
            EditOp::Drop {
                mid: "missing-entry".into(),
                part: None,
            },
        )],
    );
    assert_eq!(set_view(bad).await["answer"], "refused");
    let prior = step().await.unwrap().unwrap();
    assert_eq!(prior.view_version, Some(1));
    assert!(!f
        .runner
        .reconcile_on_first_render(
            &reference,
            &rendered,
            RunStart::Host,
            false,
            prior.view_version
        )
        .await
        .unwrap());

    assert_eq!(
        set_view(View::seal(3, Vec::new())).await["answer"],
        "accepted"
    );
    let next = step().await.unwrap().unwrap();
    assert_eq!(next.view_version, Some(3));
    assert!(!First::of_plan(&next.plan).rewrites_from(&rendered));
    assert!(f
        .runner
        .reconcile_on_first_render(
            &reference,
            &rendered,
            RunStart::Host,
            false,
            next.view_version
        )
        .await
        .unwrap());
    assert_eq!(
        f.runner.run_start_surface(&reference).await.unwrap()["generation"],
        1
    );
}

/// The worker plan, naming Magic Context as the session's compaction provider.
fn compacted_plan() -> Value {
    let mut plan = worker_plan();
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    plan
}

/// A runner whose host renders compaction, with `Mc` answering the provider's calls.
fn compacting() -> (Fixture, Arc<Mc>) {
    let f = fixture();
    f.host.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(Mc::default());
    attach_to_runner(&f.runner, &f.store, &mc);
    (f, mc)
}

/// Start a session on `plan`. Its first turn runs until the test answers it.
async fn started(f: &Fixture, plan: Value) -> String {
    let mut params = send("hello", "first");
    params["plan"] = plan;
    f.call(&owner(), "session.send", params).await.unwrap();
    f.handover_finished(&owner().session_ref().unwrap()).await;
    owner().session_ref().unwrap()
}

/// [`started`], with the first turn answered and its end observed.
async fn idle(f: &Fixture, plan: Value) -> String {
    let reference = started(f, plan).await;
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    reference
}

async fn refresh(f: &Fixture, plan: Value, generation: u64) -> Result<Value, Refusal> {
    f.call(
        &owner(),
        "session.refresh",
        json!({"plan": plan, "policy": "immediately", "generation": generation}),
    )
    .await
}

#[tokio::test]
async fn applied_answer_check_survives_an_older_record_rewrite_but_not_a_plan_change() {
    use cortexkit_role_llm_runner::answer_check::{AnswerCheck, PLAN_ANSWER_CHECK};

    let f = fixture();
    let mut checked = worker_plan();
    checked[PLAN_ANSWER_CHECK] =
        serde_json::to_value(AnswerCheck::new("bash", "Please answer.").unwrap()).unwrap();
    let reference = started(&f, checked).await;
    let (original, generation) = f
        .runner
        .store
        .write(&reference, |tx| {
            let mut session = tx.session::<SessionRecord>()?.unwrap();
            // The check runs only when the host exposes the tool under the name in the plan.
            session.registrations = serde_json::from_value(json!([
                {"module_id": "aft", "preset": null, "names": ["bash"], "dropped": []}
            ]))
            .unwrap();
            tx.put_session(&session, 0)?;
            Ok((
                session.plan_identity.unwrap(),
                session.baseline.applied_generation,
            ))
        })
        .unwrap();
    let check_applies = || {
        let session = f.runner.session(&reference).unwrap().unwrap();
        super::super::answer_check::applicable(&session).map(|check| check.tool.clone())
    };
    assert_eq!(check_applies().as_deref(), Some("bash"));

    // Saving the older build's session record drops fields it doesn't know about.
    f.runner
        .store
        .write(&reference, |tx| {
            tx.tx.execute(
                "UPDATE harness_runner_session SET record=json_remove(record,'$.answer_check')
                 WHERE session_ref=?1",
                [&reference],
            )
        })
        .unwrap();
    assert_eq!(
        check_applies().as_deref(),
        Some("bash"),
        "the applied check was lost"
    );

    // An older build can also apply another plan without touching the kept row.
    let no_check = worker_plan();
    let other = plan::identity(no_check.as_object().unwrap()).unwrap();
    f.runner
        .store
        .write(&reference, |tx| {
            tx.tx.execute(
                "UPDATE harness_runner_session SET record=json_set(record,'$.plan_identity',?2)
                 WHERE session_ref=?1",
                rusqlite::params![reference, other],
            )
        })
        .unwrap();
    assert_eq!(
        check_applies(),
        None,
        "a different plan inherited the check"
    );

    f.runner
        .store
        .write(&reference, |tx| {
            tx.tx.execute(
                "UPDATE harness_runner_session SET record=json_set(record,'$.plan_identity',?2,
                  '$.baseline.applied_generation',?3) WHERE session_ref=?1",
                rusqlite::params![reference, original, i64::try_from(generation + 2).unwrap()],
            )
        })
        .unwrap();
    assert_eq!(
        check_applies(),
        None,
        "a later generation revived the check"
    );
}

/// Magic Context calling the runner on its own `compaction-runner/v1` route.
fn provider() -> Binding {
    let mut binding = binding_as("magic-context");
    binding.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    binding
}

/// Apply the pending change if the session is at a run boundary.
async fn boundary(f: &Fixture, reference: &str) {
    let mut guard = Some(f.runner.lock(reference).await);
    f.runner.apply_change(reference, &mut guard).await.unwrap();
}

#[tokio::test]
async fn an_added_compaction_item_is_accepted_and_applies_at_the_next_run_boundary() {
    let (f, mc) = compacting();
    let reference = started(&f, worker_plan()).await;
    // The change arrives while the first turn still runs.
    let reply = refresh(&f, compacted_plan(), 1)
        .await
        .unwrap_or_else(|refusal| panic!("the added item was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(reply["run_in_progress"], true, "{reply}");
    let session = f.runner.session(&reference).unwrap().unwrap();
    let added = session
        .change
        .pending
        .as_ref()
        .and_then(|pending| pending.compaction_added.as_ref())
        .expect("the added item waits with the change");
    assert_eq!(
        (added.provider.as_str(), added.preset.as_str()),
        ("magic-context", "head")
    );
    // Not inside the running run.
    boundary(&f, &reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.compaction, None, "the item applied inside a run");
    // Until it applies, the provider is not the applied plan's, so it may not call.
    let refused = f
        .call(&provider(), "session.applied_view", json!({}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "compaction_not_permitted", "{refused:?}");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "no_compaction_item"}))
    );

    // The change leaves tools and system text unchanged, so ending the turn is not
    // enough: its metadata advances only when the next run starts.
    f.host.answer(&f.host.only(), "answer");
    f.observe(&reference).await;
    boundary(&f, &reference).await;
    assert_eq!(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .baseline
            .applied_generation,
        0
    );
    f.call(&owner(), "session.send", send("next", "second"))
        .await
        .unwrap();
    f.handover_finished(&reference).await;
    f.observe(&reference).await;
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(
        session.change.pending.is_none(),
        "{:?}",
        session.change.pending
    );
    assert_eq!(session.baseline.applied_generation, 1);
    let applied = session.compaction.as_ref().expect("the added item applied");
    assert_eq!(
        (applied.provider.as_str(), applied.preset.as_str()),
        ("magic-context", "head")
    );
    // Its requests render tag numbers from now on: its replies are served cleaned, and
    // the replies stored before are moved to their cleaned form's digest.
    assert!(session.replies().is_cleaned());
    assert!(
        !f.runner
            .store
            .read(&reference, |tx| tx.replies_resealed())
            .unwrap(),
        "the replies stored before the item applied are never resealed"
    );
    // The provider is the applied plan's now.
    let answer = f
        .call(&provider(), "session.applied_view", json!({}))
        .await
        .unwrap_or_else(|refusal| panic!("the added provider was refused: {refusal:?}"));
    assert!(answer.get("view").is_none(), "{answer}");
    // The session's next step sends Setup to the provider for the history already
    // there, and renders that history unreduced until the provider applies a view.
    assert!(mc.calls_to("compaction.setup").is_empty());
    let step = f
        .runner
        .compaction_step(
            &reference,
            "surface",
            Some(("system", &serde_json::json!([]))),
            Some(f.clock.load(Ordering::SeqCst)),
            None,
        )
        .await
        .unwrap_or_else(|refusal| panic!("the step was refused: {refusal:?}"))
        .expect("the session is compacted");
    assert!(step.managed);
    assert_eq!(step.view_version, None);
    let setups = mc.calls_to("compaction.setup");
    assert_eq!(setups.len(), 1, "{setups:?}");
    assert_eq!(setups[0]["params"]["preset"], "head", "{setups:?}");
    assert!(
        setups[0]["params"]["newest"].is_object(),
        "Setup doesn't name the history already there: {setups:?}"
    );
}

#[tokio::test]
async fn any_other_change_to_the_compaction_item_is_refused_naming_the_item() {
    let (f, _mc) = compacting();
    let reference = idle(&f, compacted_plan()).await;
    let changed = |member: &str, value: Value| {
        let mut plan = compacted_plan();
        plan["compaction_item"][member] = value;
        plan
    };
    for (what, plan) in [
        (
            "another provider",
            changed("provider", json!("other-compactor")),
        ),
        ("another preset", changed("preset", json!("worker"))),
        ("other params", changed("params", json!({"budget": 1}))),
        ("no item", worker_plan()),
    ] {
        let refusal = refresh(&f, plan, 1)
            .await
            .expect_err(&format!("{what} was accepted"));
        assert_eq!(refusal.code, "invalid_params", "{what}: {refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"field": "plan.compaction_item"})),
            "{what}: {refusal:?}"
        );
    }
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.baseline.accepted_generation, 0);
    assert!(session.change.pending.is_none());
    // The same item again changes nothing about it.
    let reply = refresh(&f, compacted_plan(), 1)
        .await
        .unwrap_or_else(|refusal| panic!("the kept item was refused: {refusal:?}"));
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
}

/// On a host that confirms an install only once it has rendered the run's first request
/// (OpenCode 2's plugin), that request is offered the pending change and renders under
/// it: the added provider gets Setup and manages the request. Once the change applies,
/// the provider gets Setup again at the next step: its own calls were refused until then,
/// and a refused provider waits for a later Setup.
#[tokio::test]
async fn a_request_offered_an_added_item_for_install_renders_under_it() {
    let (f, mc) = compacting();
    let reference = started(&f, worker_plan()).await;
    // Accepted while the first turn runs, so it waits for a run boundary.
    refresh(&f, compacted_plan(), 1).await.unwrap();
    let at = f.clock.load(Ordering::SeqCst);
    let tools = serde_json::json!([]);
    let step = |offered: Option<u64>| {
        f.runner.compaction_step(
            &reference,
            "surface",
            Some(("system", &tools)),
            Some(at),
            offered,
        )
    };
    // A request offered no change, or another generation, renders as the plan in effect
    // does: without a provider.
    assert!(step(None).await.unwrap().is_none());
    assert!(step(Some(2)).await.unwrap().is_none());
    assert!(mc.calls_to("compaction.setup").is_empty());
    let offered = step(Some(1))
        .await
        .unwrap_or_else(|refusal| panic!("the offered step was refused: {refusal:?}"))
        .expect("the request renders under the offered change");
    assert!(offered.managed);
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
    // The host confirms the install it rendered.
    f.runner
        .confirm_surface(&reference, 1, true, "")
        .await
        .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
    assert!(session.compaction.is_some());
    step(None).await.unwrap().expect("the session is compacted");
    assert_eq!(
        mc.calls_to("compaction.setup").len(),
        2,
        "the provider wasn't set up again once the change applied"
    );
}

/// The module may stop between recording the added provider's next Setup and applying the
/// change it was offered with. The plugin then repeats its install report under the same
/// request id, and the provider is still set up again once the change applies.
#[tokio::test]
async fn an_install_report_repeated_after_a_stop_still_sets_the_added_provider_up_again() {
    use crate::runner::answers::AFTER_SETUP_AGAIN;
    let (f, mc) = compacting();
    let reference = started(&f, worker_plan()).await;
    refresh(&f, compacted_plan(), 1).await.unwrap();
    let at = f.clock.load(Ordering::SeqCst);
    let no_tools = json!([]);
    let step = |offered: Option<u64>| {
        f.runner.compaction_step(
            &reference,
            "surface",
            Some(("system", &no_tools)),
            Some(at),
            offered,
        )
    };
    step(Some(1))
        .await
        .unwrap()
        .expect("rendered under the offer");
    assert_eq!(mc.calls_to("compaction.setup").len(), 1);
    let confirm = || {
        f.runner
            .answer_once(&reference, "/test/confirm", "confirm-1", || {
                f.runner.confirm_surface(&reference, 1, true, "")
            })
    };
    f.runner.stop_at(&reference, AFTER_SETUP_AGAIN);
    confirm().await.expect_err("the module stopped mid-report");
    let answer = confirm().await.unwrap();
    assert_eq!(answer["generation"], 1, "{answer}");
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
    step(None).await.unwrap().expect("the session is compacted");
    assert_eq!(
        mc.calls_to("compaction.setup").len(),
        2,
        "the added provider wasn't set up again after the repeated report"
    );
}

/// An install report's answer is kept in the write that applies the change, or records its
/// failure, so a module that stops before the write after the route keeps the answer
/// anyway. A repeat of the report then gets that answer: a failure is recorded once, and a
/// change applied is answered under the plan it put in effect.
#[tokio::test]
async fn an_install_reports_answer_is_kept_with_what_it_recorded() {
    for verified in [true, false] {
        let (f, _mc) = compacting();
        let reference = started(&f, worker_plan()).await;
        refresh(&f, compacted_plan(), 1).await.unwrap();
        let at = f.clock.load(Ordering::SeqCst);
        f.runner
            .compaction_step(
                &reference,
                "surface",
                Some(("system", &json!([]))),
                Some(at),
                Some(1),
            )
            .await
            .unwrap();
        let confirm = || {
            f.runner
                .answer_once(&reference, "/test/confirm", "confirm-1", || {
                    f.runner
                        .confirm_surface(&reference, 1, verified, "install_not_verified")
                })
        };
        f.runner.stop_before_keeping(&reference);
        let first = confirm().await.unwrap();
        let session = f.runner.session(&reference).unwrap().unwrap();
        let epoch = f.runner.store.epoch();
        let kept = f
            .runner
            .store
            .read(&reference, |tx| {
                tx.request_answer(
                    "/test/confirm",
                    "confirm-1",
                    epoch.as_deref(),
                    session.plan_identity.as_deref(),
                )
            })
            .unwrap();
        assert_eq!(
            kept.as_ref(),
            Some(&first),
            "verified {verified}: answer not kept"
        );
        assert_eq!(confirm().await.unwrap(), first, "verified {verified}");
        if !verified {
            let session = f.runner.session(&reference).unwrap().unwrap();
            let failure = session.change.pending.and_then(|pending| pending.failure);
            assert_eq!(
                failure.map(|failure| failure.attempts),
                Some(1),
                "a repeated report recorded its failure again"
            );
        }
    }
}

/// A host that renders no view refuses an added item as admission refuses one.
#[tokio::test]
async fn a_host_that_renders_no_compaction_refuses_an_added_item() {
    let f = fixture();
    let reference = idle(&f, worker_plan()).await;
    let refusal = refresh(&f, compacted_plan(), 1).await.unwrap_err();
    assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
    assert_eq!(
        refusal.detail,
        Some(json!({"field": "plan.compaction_item"}))
    );
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
}

#[tokio::test]
async fn a_change_of_interactivity_keeps_its_own_refusal() {
    let (f, _mc) = compacting();
    let reference = idle(&f, worker_plan()).await;
    // The session was admitted not interactive; the plans below are, as a plan without
    // an `interactive` member is.
    f.runner
        .store
        .write(&reference, |tx| tx.reset_user_commands(false))
        .unwrap();
    for plan in [worker_plan(), compacted_plan()] {
        let refusal = refresh(&f, plan, 1).await.unwrap_err();
        assert_eq!(refusal.code, "invalid_params", "{refusal:?}");
        assert_eq!(
            refusal.detail,
            Some(json!({"field": "plan", "problem": "fixed_member_changed"})),
            "{refusal:?}"
        );
        assert!(refusal.message.contains("interactive"), "{refusal:?}");
    }
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(session.change.pending.is_none());
}
