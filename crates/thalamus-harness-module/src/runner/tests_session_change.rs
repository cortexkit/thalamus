//! The owner's mid-session plan changes (llm-runner §10.2): refresh, its policy and the
//! prefix flush, applied only at a run boundary.
use super::*;

/// A session admitted with the worker plan whose first run has ended, so it sits at a
/// run boundary.
async fn idle_session() -> (Fixture, String) {
    let f = fixture();
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a mason.".into());
    let mut params = send("hello", "first");
    params["plan"] = worker_plan();
    f.call(&owner(), "session.send", params).await.unwrap();
    f.host.answer(&f.host.only(), "answer", None);
    let reference = owner().session_ref().unwrap();
    f.observe(&reference).await;
    (f, reference)
}

/// The worker plan with its persona item asking for another role: a change to the
/// system text alone.
fn persona_plan() -> Value {
    let mut plan = worker_plan();
    plan["system_text_items"][0]["params"]["role"] = json!("reviewer");
    plan
}

/// The worker plan with a different tool selection: a change to the tools.
fn tools_plan() -> Value {
    let mut plan = worker_plan();
    plan["tool_items"][0]["params"]["scope"] = json!("read");
    plan
}

fn refresh(plan: Value, policy: &str, generation: u64) -> Value {
    json!({"plan": plan, "policy": policy, "generation": generation})
}

async fn baseline(f: &Fixture) -> Value {
    f.call(&owner(), "session.baseline", json!({}))
        .await
        .unwrap()["baseline"]
        .clone()
}

/// A change to the system text applies at once on an idle session, without restarting
/// its host, and the next request's system text is the new plan's.
#[tokio::test]
async fn an_immediate_persona_change_applies_at_the_boundary_without_a_restart() {
    let (f, reference) = idle_session().await;
    f.provider
        .texts
        .lock()
        .unwrap()
        .insert("prefrontal-core".into(), "You are a reviewer.".into());
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            refresh(persona_plan(), "immediately", 1),
        )
        .await
        .unwrap();
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    assert_eq!(reply["applies_from_next_run"], true, "{reply}");
    assert_eq!(reply["run_in_progress"], false, "{reply}");
    let baseline = baseline(&f).await;
    assert_eq!(baseline["applied_generation"], 1, "{baseline}");
    assert_eq!(baseline["effective"]["generation"], 1, "{baseline}");
    assert!(baseline.get("pending").is_none(), "{baseline}");
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert!(
        session
            .launch
            .bootstrap
            .system
            .as_deref()
            .is_some_and(|text| text.contains("You are a reviewer.")),
        "{:?}",
        session.launch.bootstrap.system
    );
    assert_eq!(f.host.launches.lock().unwrap().len(), 1, "no restart");
    // The new plan is current; the original no longer is.
    let mut next = send("more", "second");
    next["plan"] = persona_plan();
    f.call(&owner(), "session.send", next).await.unwrap();
}

/// A change that leaves every tool definition and the system text as they were
/// applies without restarting the host and sends no ride, though the providers' catalog
/// digests moved: a provider may fold the plan's composition into its digest.
#[tokio::test]
async fn a_change_with_the_same_definitions_neither_restarts_nor_rides() {
    let (f, reference) = idle_session().await;
    for module in ["aft", "prefrontal-core"] {
        (f.provider.catalog_salt.lock().unwrap()).insert(module.into(), "-moved".into());
    }
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module": "magic-context"}]);
    let reply = f
        .call(&owner(), "session.refresh", refresh(plan, "immediately", 1))
        .await
        .unwrap();
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.baseline.applied_generation, 1);
    assert_eq!(f.host.launches.lock().unwrap().len(), 1, "no restart");
    assert!(!after.change.ride_due, "no ride for an unchanged surface");
}

/// A deferred change waits for its rung, while both plans count as current; a flush
/// applies it at the next boundary.
#[tokio::test]
async fn a_deferred_change_waits_for_a_flush() {
    let (f, _) = idle_session().await;
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            refresh(persona_plan(), "on_prefix_rebuild", 1),
        )
        .await
        .unwrap();
    assert_eq!(reply["applies_from_next_run"], false, "{reply}");
    let pending = baseline(&f).await;
    assert_eq!(
        pending["pending"],
        json!({"generation": 1, "policy": "on_prefix_rebuild"})
    );
    assert_eq!(pending["applied_generation"], 0);
    let flush = f
        .call(
            &owner(),
            "session.flush_prefix",
            json!({"send_id": "flush-1"}),
        )
        .await
        .unwrap();
    assert_eq!(flush["pending_generation"], 1, "{flush}");
    let applied = baseline(&f).await;
    assert_eq!(applied["applied_generation"], 1, "{applied}");
    // A repeated flush gets the same answer.
    let again = f
        .call(
            &owner(),
            "session.flush_prefix",
            json!({"send_id": "flush-1"}),
        )
        .await
        .unwrap();
    assert_eq!(again, flush);
}

/// While a change is pending, a send under the plan in effect or the accepted one is
/// not drift; any other plan is, naming the accepted plan.
#[tokio::test]
async fn while_pending_both_plans_are_current() {
    let (f, _) = idle_session().await;
    f.call(
        &owner(),
        "session.refresh",
        refresh(persona_plan(), "on_prefix_rebuild", 1),
    )
    .await
    .unwrap();
    let mut other = worker_plan();
    other["system_text_items"][0]["params"]["role"] = json!("auditor");
    let mut drifted = send("more", "drift");
    drifted["plan"] = other;
    let error = f.call(&owner(), "session.send", drifted).await.unwrap_err();
    assert_eq!(error.code, "plan_drift");
    assert_eq!(
        error.detail.unwrap()["frozen"],
        json!(super::super::plan::identity(persona_plan().as_object().unwrap()).unwrap())
    );
    for (plan, send_id) in [(worker_plan(), "effective"), (persona_plan(), "accepted")] {
        let mut params = send("more", send_id);
        params["plan"] = plan;
        f.call(&owner(), "session.send", params)
            .await
            .unwrap_or_else(|error| panic!("{send_id}: {error:?}"));
        f.host.answer(&f.host.only(), "answer", None);
        f.observe(&owner().session_ref().unwrap()).await;
    }
}

/// An identical repeat gets the first answer and changes nothing; another request at
/// or below the accepted generation is stale.
#[tokio::test]
async fn refresh_generations_are_ordered() {
    let (f, _) = idle_session().await;
    let request = refresh(persona_plan(), "on_prefix_rebuild", 4);
    let first = f
        .call(&owner(), "session.refresh", request.clone())
        .await
        .unwrap();
    assert_eq!(
        f.call(&owner(), "session.refresh", request).await.unwrap(),
        first
    );
    for stale in [
        refresh(worker_plan(), "on_prefix_rebuild", 4),
        refresh(persona_plan(), "immediately", 4),
        refresh(persona_plan(), "on_prefix_rebuild", 3),
    ] {
        let error = f
            .call(&owner(), "session.refresh", stale)
            .await
            .unwrap_err();
        assert_eq!(error.code, "generation_stale", "{error:?}");
        assert_eq!(error.detail.unwrap()["accepted"], 4);
    }
    let error = f
        .call(
            &owner(),
            "session.refresh",
            refresh(persona_plan(), "eventually", 5),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_params");
    assert_eq!(error.detail.unwrap()["field"], "policy");
}

/// `session.refresh_policy` moves the pending change's rung, idempotently on its
/// `send_id`, and names a superseded or applied generation.
#[tokio::test]
async fn refresh_policy_escalates_the_pending_change() {
    let (f, _) = idle_session().await;
    f.call(
        &owner(),
        "session.refresh",
        refresh(persona_plan(), "on_prefix_rebuild", 1),
    )
    .await
    .unwrap();
    let mut later = persona_plan();
    later["system_text_items"][0]["params"]["role"] = json!("auditor");
    f.call(
        &owner(),
        "session.refresh",
        refresh(later, "on_prefix_rebuild", 2),
    )
    .await
    .unwrap();
    let superseded = f
        .call(
            &owner(),
            "session.refresh_policy",
            json!({"generation": 1, "policy": "immediately", "send_id": "p1"}),
        )
        .await
        .unwrap_err();
    assert_eq!(superseded.code, "pending_superseded");
    assert_eq!(
        superseded.detail.unwrap(),
        json!({"generation": 1, "pending": 2})
    );
    let escalated = f
        .call(
            &owner(),
            "session.refresh_policy",
            json!({"generation": 2, "policy": "immediately", "send_id": "p2"}),
        )
        .await
        .unwrap();
    assert_eq!(
        escalated["pending"],
        json!({"generation": 2, "policy": "immediately"})
    );
    // Escalated on an idle session, it applied.
    assert_eq!(baseline(&f).await["applied_generation"], 2);
    let reused = f
        .call(
            &owner(),
            "session.refresh_policy",
            json!({"generation": 2, "policy": "on_prefix_rebuild", "send_id": "p2"}),
        )
        .await
        .unwrap_err();
    assert_eq!(reused.code, "send_id_reuse");
    let applied = f
        .call(
            &owner(),
            "session.refresh_policy",
            json!({"generation": 2, "policy": "immediately", "send_id": "p3"}),
        )
        .await
        .unwrap_err();
    assert_eq!(applied.code, "already_applied", "{applied:?}");
}

/// A change never applies inside a run: during one it stays pending, and it applies at
/// the boundary after the run ends.
#[tokio::test]
async fn a_change_waits_for_the_running_run() {
    let (f, reference) = idle_session().await;
    let mut running = send("more", "running");
    running["plan"] = worker_plan();
    f.call(&owner(), "session.send", running).await.unwrap();
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            refresh(persona_plan(), "immediately", 1),
        )
        .await
        .unwrap();
    assert_eq!(reply["run_in_progress"], true, "{reply}");
    assert_eq!(baseline(&f).await["applied_generation"], 0);
    f.host.answer(&f.host.only(), "answer", None);
    f.observe(&reference).await;
    let mut guard = Some(f.runner.lock(&reference).await);
    assert!(f.runner.apply_change(&reference, &mut guard).await.unwrap());
    drop(guard);
    assert_eq!(baseline(&f).await["applied_generation"], 1);
}

/// A change to the tools restarts the session's host on the new plan, keeping its
/// native session.
#[tokio::test]
async fn a_tool_change_restarts_the_host_on_the_new_plan() {
    let (f, reference) = idle_session().await;
    let before = f.runner.session(&reference).unwrap().unwrap();
    f.call(
        &owner(),
        "session.refresh",
        refresh(tools_plan(), "immediately", 1),
    )
    .await
    .unwrap();
    let launches = f.host.launches.lock().unwrap().clone();
    assert_eq!(launches.len(), 2, "one restart");
    assert_eq!(
        launches[1].selections[0].params.as_ref().unwrap()["scope"],
        "read"
    );
    assert_eq!(
        launches[1].native_id, before.launch.native_id,
        "same native session"
    );
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.baseline.applied_generation, 1);
    assert_eq!(
        after.lineage, before.lineage,
        "the restart keeps the lineage"
    );
    // The restarted host's plugin is told to ride before its first request, and the
    // ride clears that.
    assert!(after.change.ride_due);
    surface_ride(&f, &reference).await;
    assert!(
        !f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .change
            .ride_due
    );
}

async fn surface_ride(f: &Fixture, reference: &str) {
    let ride = crate::bridge::shim_v4::RewriteRide {
        cause: crate::bridge::shim_v4::HostRideCause::SurfaceChange,
        model: "p/m".into(),
        surface_digest: None,
        sent_ttl_ms: None,
        deadline_ms: 10_000,
    };
    crate::bridge::shim_v4::WindowIngest::ride(f.runner.as_ref(), reference, ride)
        .await
        .unwrap();
}

/// A restart that fails brings the host back on the plan in effect, keeps the change
/// pending with its failure recorded, and retries at the next boundary.
#[tokio::test]
async fn a_failed_restart_falls_back_and_keeps_the_change_pending() {
    let (f, reference) = idle_session().await;
    *f.host.refuse.lock().unwrap() = Some(json!({"error": "startup_timeout"}));
    f.call(
        &owner(),
        "session.refresh",
        refresh(tools_plan(), "immediately", 1),
    )
    .await
    .unwrap();
    let session = f.runner.session(&reference).unwrap().unwrap();
    let pending = session.change.pending.as_ref().expect("still pending");
    let failure = pending.failure.as_ref().expect("failure recorded");
    assert_eq!(failure.attempts, 1);
    assert!(failure.reason.contains("startup_timeout"), "{failure:?}");
    assert_eq!(session.baseline.applied_generation, 0);
    assert!(
        session.host.is_some(),
        "the host came back on the plan in effect"
    );
    let launches = f.host.launches.lock().unwrap().clone();
    assert!(
        launches.last().unwrap().selections[0]
            .params
            .as_ref()
            .unwrap()["scope"]
            == "readwrite",
        "the fallback runs the plan in effect"
    );
    // The provider still sees the old tools, so no ride is asked for.
    assert!(!session.change.ride_due);
    let failed = baseline(&f).await;
    assert_eq!(failed["pending_failure"]["generation"], 1, "{failed}");
    assert_eq!(failed["pending_failure"]["attempts"], 1, "{failed}");
    assert!(failed["pending_failure"]["reason"]
        .as_str()
        .is_some_and(|reason| reason.contains("startup_timeout")));
    // The next boundary retries, and this time the restart succeeds.
    let mut guard = Some(f.runner.lock(&reference).await);
    assert!(f.runner.apply_change(&reference, &mut guard).await.unwrap());
    drop(guard);
    let applied = baseline(&f).await;
    assert_eq!(applied["applied_generation"], 1);
    assert!(applied.get("pending_failure").is_none(), "{applied}");
    assert!(
        f.runner
            .session(&reference)
            .unwrap()
            .unwrap()
            .change
            .ride_due
    );
}

/// A `required` change whose restart fails never runs on the old definitions: while it
/// is due, a send's run ends `error` with `host_relaunch_failed`, and each failure puts a
/// `session_refresh_failed` notice on the owner's control lane. Repeating the refresh
/// with a different `required` marker at the accepted generation is stale.
#[tokio::test]
async fn a_required_change_whose_restart_fails_ends_the_run() {
    let (f, reference) = idle_session().await;
    let mut live = f.runner.subscribe(&owner(), &json!({})).await.unwrap();
    *f.host.refuse.lock().unwrap() = Some(json!({"error": "startup_timeout"}));
    let mut required = refresh(tools_plan(), "immediately", 1);
    required["required"] = json!(true);
    let answer = f
        .call(&owner(), "session.refresh", required.clone())
        .await
        .unwrap();
    assert_eq!(
        f.call(&owner(), "session.refresh", required.clone())
            .await
            .unwrap(),
        answer,
        "an identical repeat gets the same answer"
    );
    let mut unmarked = required.clone();
    unmarked.as_object_mut().unwrap().remove("required");
    let stale = f
        .call(&owner(), "session.refresh", unmarked)
        .await
        .unwrap_err();
    assert_eq!(stale.code, "generation_stale");

    let notices: Vec<Value> = f
        .runner
        .poll(&mut live)
        .unwrap()
        .into_iter()
        .filter(|frame| frame["event"]["type"] == "session_refresh_failed")
        .collect();
    assert_eq!(notices.len(), 1, "{notices:?}");
    assert_eq!(notices[0]["event"]["generation"], 1);
    assert!(notices[0]["event"]["reason"]
        .as_str()
        .is_some_and(|reason| reason.contains("startup_timeout")));

    // The next boundary's restart fails too: the send's run ends, nothing reaches the
    // host, and the change stays pending.
    *f.host.refuse.lock().unwrap() = Some(json!({"error": "startup_timeout"}));
    // A delivered prompt would be written to the host's rows; a fallback relaunch copies
    // the earlier rows, so the check is that no row carries this turn's text.
    let reached = |f: &Fixture| -> bool {
        f.host.sessions.lock().unwrap().values().any(|session| {
            session
                .rows
                .iter()
                .chain(&session.pending_user_rows)
                .any(|row| row.contains("REQUIRED_TURN"))
        })
    };
    let sent = f
        .call(&owner(), "session.send", send("REQUIRED_TURN", "second"))
        .await
        .unwrap();
    let result = f
        .call(&owner(), "run.result", json!({"run_id": sent["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "error", "{result}");
    assert_eq!(result["error"]["class"], "host_relaunch_failed", "{result}");
    assert!(!reached(&f), "the turn reached the host");
    let session = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.change.pending.as_ref().unwrap().generation, 1);
    assert_eq!(
        session
            .change
            .pending
            .as_ref()
            .unwrap()
            .failure
            .as_ref()
            .unwrap()
            .attempts,
        2
    );
}

/// A plan that changes whether the session is interactive is refused by name: that is
/// fixed for the session's life, like its compaction provider and tag rendering.
#[tokio::test]
async fn a_change_may_not_alter_interactivity() {
    let (f, _) = idle_session().await;
    let mut plan = persona_plan();
    let current = plan
        .get("interactive")
        .and_then(Value::as_bool)
        .unwrap_or(true);
    plan["interactive"] = json!(!current);
    let error = f
        .call(&owner(), "session.refresh", refresh(plan, "immediately", 1))
        .await
        .unwrap_err();
    assert_eq!(error.code, "invalid_params", "{error:?}");
    assert_eq!(error.detail.unwrap()["problem"], "fixed_member_changed");
    assert_eq!(baseline(&f).await["accepted_generation"], 0);
}

/// The baseline states the rungs every session supports, for tools and system text.
#[tokio::test]
async fn the_baseline_states_its_rungs() {
    let (f, _) = idle_session().await;
    let baseline = baseline(&f).await;
    for surface in ["tools", "system_text"] {
        assert_eq!(
            baseline["rungs"][surface],
            json!([
                "on_prefix_rebuild",
                "on_system_rebuild",
                "on_history_rebuild",
                "immediately"
            ]),
            "{baseline}"
        );
    }
}

/// A host observation pass releases the session lock for host I/O and writes the record
/// back after. A change accepted while it waited stays accepted: the pass's write
/// doesn't put back the record it read before.
#[tokio::test]
async fn a_change_accepted_during_an_observation_pass_survives_its_write() {
    let (f, reference) = idle_session().await;
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (resume, released) = tokio::sync::oneshot::channel();
    *f.host.pause_next_ceiling.lock().unwrap() = Some((entered, released));
    let runner = f.runner.clone();
    let pass_ref = reference.clone();
    let pass = tokio::spawn(async move { runner.observe(&pass_ref).await });
    tokio::time::timeout(std::time::Duration::from_secs(5), waiting)
        .await
        .expect("the pass never reached its host read")
        .unwrap();
    let reply = f
        .call(
            &owner(),
            "session.refresh",
            refresh(persona_plan(), "on_prefix_rebuild", 1),
        )
        .await
        .unwrap();
    assert_eq!(reply["accepted_generation"], 1, "{reply}");
    resume.send(()).unwrap();
    pass.await.unwrap();
    let after = f.runner.session(&reference).unwrap().unwrap();
    assert_eq!(
        after.baseline.accepted_generation, 1,
        "the pass wrote back the record from before the change"
    );
    assert_eq!(
        after
            .change
            .pending
            .as_ref()
            .map(|pending| pending.generation),
        Some(1),
        "the pending change was lost"
    );
}

/// The same for the session's model selection. An observation pass writes back the
/// record it read before releasing the session lock, carrying forward the members others
/// changed meanwhile (`carry_concurrent_writes`). A plan change that selected a new model
/// while the pass waited keeps that model, and the pass keeps its own change.
#[tokio::test]
async fn a_model_selected_during_an_observation_pass_survives_its_write() {
    let (f, reference) = idle_session().await;
    let original = f.runner.session(&reference).unwrap().unwrap();
    // What an accepted refresh naming a new `plan.model` stored meanwhile.
    let mut stored = original.clone();
    let model =
        serde_json::from_value(json!({"provider": "anthropic", "model": "claude-new"})).unwrap();
    assert!(stored.head_selection.plan_accepted(Some(model), 1));
    // The pass's own copy, with a change of its own.
    let mut pass = original.clone();
    pass.last_activity += 1;
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(
        pass.head_selection, stored.head_selection,
        "the observation pass wrote back the selection from before the change"
    );
    assert_eq!(pass.last_activity, original.last_activity + 1);
}

/// The same for the session's last activity, which a send landing while an observation
/// pass waits on the host sets. The pass's write keeps the later time, so the session's
/// retention still counts from that send and the session doesn't expire early.
#[tokio::test]
async fn a_send_during_an_observation_pass_keeps_its_activity_time() {
    let (f, reference) = idle_session().await;
    let original = f.runner.session(&reference).unwrap().unwrap();
    // A send stored meanwhile.
    let mut stored = original.clone();
    stored.last_activity = original.last_activity + 60_000;
    // The pass ended nothing, so its copy still holds the time it read.
    let mut pass = original.clone();
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(
        pass.last_activity, stored.last_activity,
        "the observation pass wrote back the activity time from before the send"
    );
    // A pass that set a later time itself (a run it ended) keeps that.
    let mut pass = original.clone();
    pass.last_activity = original.last_activity + 90_000;
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(pass.last_activity, original.last_activity + 90_000);
}

/// The same for a head's adoption. `session.adopt` records the head's owner while an
/// observation pass waits on the host (one starts as soon as the head's Pi reports its
/// state at attach); the pass's write must not put back the owner from before, which
/// would refuse the adopter's every send as not the owner's.
#[tokio::test]
async fn an_adoption_during_an_observation_pass_survives_its_write() {
    let (f, reference) = idle_session().await;
    let mut original = f.runner.session(&reference).unwrap().unwrap();
    // A head waiting for its adoption, as the pass read it.
    original.awaiting_adopt = true;
    let mut stored = original.clone();
    stored.awaiting_adopt = false;
    stored.owner = Owner {
        principal: subc_protocol::Principal::Reserved {
            module_id: "prefrontal-core".into(),
        },
        scope_owner: None,
    };
    let mut pass = original.clone();
    pass.last_activity += 1;
    super::events::carry_concurrent_writes(&original, &stored, &mut pass);
    assert_eq!(
        pass.owner, stored.owner,
        "the observation pass wrote back the owner from before the adoption"
    );
    assert!(
        !pass.awaiting_adopt,
        "the adopted head waits for adoption again"
    );
    assert_eq!(pass.last_activity, original.last_activity + 1);
}
