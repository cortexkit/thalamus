//! Private OpenCode fixtures for the selected-turn cases in the published kit.

use super::{daemon_loss, error, native, route, routing_fixture, Host, Instance, Subject};
use cortexkit_role_harness::{HarnessError, RouteStamp};
use cortexkit_role_llm_runner::{
    capabilities, delivery_order::PlanSender, head_selection::PlanModel,
};
use cortexkit_role_llm_runner_conformance::{
    LlmRunnerSubject, MidRunModelFixture, Reply, RunnerRoute, Script, ScriptedPart, ScriptedTurn,
    SelectedTurnFixture, SelectedTurnOldSend as Old, SelectedTurnStage as Stage,
};
use serde_json::{json, Value};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::{
        atomic::{AtomicBool, Ordering},
        Mutex,
    },
    time::Duration,
};

#[path = "selected_turn_store.rs"]
mod store;
pub(super) use store::{audit_installed, install_audit};

const OWNER: &str = "conformance-owner";
const OTHER: &str = "conformance-sender";
const PROVIDER: &str = "conformance";
const LIMIT: Duration = Duration::from_secs(60);

#[derive(Default)]
pub(super) struct Fixtures {
    enabled: AtomicBool,
    routes: Mutex<BTreeMap<String, (RouteStamp, route::Rebind)>>,
}

impl Fixtures {
    pub(super) fn enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub(super) fn attach(&self, session: &str, stamp: &RouteStamp, route: &mut route::Route) {
        if ![
            "cf-selected_turn_finished_error_is_not_proof-",
            "cf-selected_turn_accepts_proven_queued_refusal-",
        ]
        .iter()
        .any(|case| session.starts_with(case))
        {
            return;
        }
        self.routes
            .lock()
            .unwrap()
            .insert(session.into(), (stamp.clone(), route.rebind_handle()));
    }
}

pub(in super::super) fn case_enabled(case: &str) -> bool {
    case.starts_with("selected_turn_")
}

pub(super) fn session_enabled(session: &str) -> bool {
    session.starts_with("cf-selected_turn_")
}

pub(super) async fn check_opt_in(
    subject: &Subject,
    route: &route::Route,
) -> Result<(), HarnessError> {
    if std::env::var_os("KIT_SELECTED_TURN_WRITER").is_none() {
        return Ok(());
    }
    if subject.host != Host::OpenCode2
        || super::version_of(&subject.executable) != "opencode v2.6.7"
    {
        return Err(error(
            "the private selected-turn trial needs OpenCode 2.6.7",
        ));
    }
    let response = call(route, "role.describe", json!({})).await?;
    let describe = cortexkit_role_llm_runner::describe::check_describe(&response)
        .map_err(|problems| error(format!("invalid live role.describe: {problems:?}")))?;
    if !describe.declares(capabilities::SELECTED_TURN) {
        return Err(error("the private runner does not declare selected_turn"));
    }
    subject.selected_turn.enabled.store(true, Ordering::Relaxed);
    Ok(())
}

fn root(subject: &Subject, session: &str) -> Result<PathBuf, HarnessError> {
    subject.captures.lock().unwrap().root_for(session)
}

async fn call(route: &route::Route, method: &str, params: Value) -> Result<Value, HarnessError> {
    match route.request(method, params).await {
        Ok(Reply::Response(answer)) => Ok(answer),
        other => Err(error(format!("{method}: {other:?}"))),
    }
}

fn instance(subject: &Subject, root: &Path) -> Result<Instance, HarnessError> {
    let state = subject
        .instances
        .lock()
        .unwrap()
        .iter()
        .filter_map(std::sync::Weak::upgrade)
        .find(|state| state.data == root.join("data") && state.daemon.lock().unwrap().is_some())
        .ok_or_else(|| error("no private selected-turn daemon for this instance"))?;
    Ok(Instance {
        root: root.into(),
        state,
    })
}

fn selection(subject: &Subject, session: &str) -> PlanModel {
    PlanModel::new(PROVIDER, subject.model(session))
}

fn alternate_model(selected: &PlanModel) -> PlanModel {
    PlanModel::new(PROVIDER, format!("{}-text", selected.model))
}

fn plan(subject: &Subject, selected: &PlanModel) -> Value {
    let mut plan = subject.plan();
    plan["model"] = json!(selected);
    plan["senders"] = json!([PlanSender::new(OTHER).with_idle_start()]);
    plan
}

async fn refresh(
    subject: &Subject,
    route: &route::Route,
    selected: &PlanModel,
) -> Result<(), HarnessError> {
    let baseline = call(route, "session.baseline", json!({})).await?;
    let generation = baseline["baseline"]["accepted_generation"]
        .as_u64()
        .ok_or_else(|| error(format!("no baseline generation before refresh: {baseline}")))?
        + 1;
    let reply = call(
        route,
        "session.refresh",
        json!({
            "plan": plan(subject, selected), "policy": "immediately", "generation": generation
        }),
    )
    .await?;
    if reply["accepted_generation"] != generation {
        return Err(error(format!(
            "selected-turn refresh did not accept generation {generation}: {reply}"
        )));
    }
    Ok(())
}

fn verify_selection(root: &Path, session: &str, selected: &PlanModel) -> Result<(), HarnessError> {
    let record = native::session(root, session)?;
    let current = &record["head_selection"]["current"];
    if current["provider"] != selected.provider
        || current["model"] != selected.model
        || !current["variant"].is_null()
        || !matches!(current["service_tier"].as_str(), None | Some("standard"))
    {
        return Err(error(format!(
            "expected durable choice {selected:?}, got {current}"
        )));
    }
    Ok(())
}

async fn adopt(route: &route::Route, plan: &Value) -> Result<(), HarnessError> {
    call(
        route,
        "session.adopt",
        json!({"send_id":"fixture-adopt", "plan": plan}),
    )
    .await?;
    Ok(())
}

async fn status(route: &route::Route, id: &str) -> Result<Value, HarnessError> {
    call(route, "session.send_status", json!({"send_id":id})).await
}

async fn refuse_old(
    route: &route::Route,
    id: &str,
    selected: &PlanModel,
) -> Result<(), HarnessError> {
    call(route, "session.send", json!({
        "send_id": id, "prompt": "The original fixture message", "model": selected,
        "delivery": "queue", "route_decision_id": routing_fixture::EXPIRED_SELECTED_TURN_DECISION,
    })).await?;
    let reply = wait_status(route, id).await?;
    if reply["state"] != "not_delivered"
        || reply["reason"] != "routing_refused"
        || !reply["delivered"].is_null()
    {
        return Err(error(format!(
            "old send: expected not_delivered/routing_refused without delivery, got {reply}"
        )));
    }
    Ok(())
}

async fn wait_status(route: &route::Route, id: &str) -> Result<Value, HarnessError> {
    tokio::time::timeout(LIMIT, async {
        loop {
            let reply = status(route, id).await?;
            if !matches!(reply["state"].as_str(), Some("active" | "pending")) {
                return Ok(reply);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .map_err(|_| error(format!("send {id} did not settle")))?
}

async fn disposable(
    subject: &Subject,
    instance: &Instance,
    session: &str,
) -> Result<(route::Route, PlanModel, String), HarnessError> {
    let name = format!("cf-adopt-{session}-disposable");
    subject
        .install_script(
            &name,
            Script {
                turns: vec![ScriptedTurn::new(vec![ScriptedPart::Text(
                    "template answer".into(),
                )])],
            },
        )
        .await?;
    let selected = selection(subject, &name);
    let plan = plan(subject, &selected);
    subject
        .start_host_session(instance, &name, plan.as_object().unwrap(), None)
        .await?;
    let route = subject
        .bound(instance, &name, &subject.owner_stamp())
        .await?;
    adopt(&route, &plan).await?;
    Ok((route, selected, name))
}

pub(super) async fn fixture(
    subject: &Subject,
    session: &str,
    old_id: &str,
    old: Old,
) -> Result<Option<SelectedTurnFixture>, HarnessError> {
    if !subject.selected_turn.enabled() || !session_enabled(session) {
        return Ok(None);
    }
    let root = root(subject, session)?;
    let instance = instance(subject, &root)?;
    let owner = subject.owner_stamp();
    let route = subject.bound_root(&root, session, &owner).await?;
    let selected = selection(subject, session);
    let alternate = alternate_model(&selected);
    subject
        .model
        .shared
        .0
        .lock()
        .unwrap()
        .mid_run_models
        .register(
            session,
            MidRunModelFixture::new(selected.clone(), alternate.clone(), alternate),
        );
    let mut initial = plan(subject, &selected);
    initial.as_object_mut().unwrap().remove("model");
    subject
        .start_host_session(&instance, session, initial.as_object().unwrap(), None)
        .await?;
    adopt(&route, &initial).await?;
    refresh(subject, &route, &selected).await?;
    verify_selection(&root, session, &selected)?;
    match old {
        Old::Missing => {}
        Old::NotDelivered => refuse_old(&route, old_id, &selected).await?,
        Old::OtherSession => {
            let (other, model, _) = disposable(subject, &instance, session).await?;
            refuse_old(&other, old_id, &model).await?;
        }
        Old::OtherSender => {
            let caller = cortexkit_role_harness::RouteStamp {
                scope: owner.scope.clone(),
                ..super::stamp(OTHER)
            };
            let other = subject.bound_root(&root, session, &caller).await?;
            refuse_old(&other, old_id, &selected).await?;
        }
        Old::FinishedError | Old::QueuedRefusal => {
            refuse_old(&route, old_id, &selected).await?;
            let template = if old == Old::QueuedRefusal {
                let (disposable, model, name) = disposable(subject, &instance, session).await?;
                let id = "fixture-template";
                call(&disposable, "session.send", json!({
                    "send_id": id, "prompt":"Produce a real queue receipt", "delivery":"queue", "model":model,
                })).await?;
                let end = wait_status(&disposable, id).await?;
                if end["state"] != "finished" || end["delivered"].is_null() {
                    return Err(error(format!(
                        "disposable send did not produce a delivered receipt: {end}"
                    )));
                }
                Some(store::template(&root, &name, id)?)
            } else {
                None
            };
            drop(route);
            seed(subject, &instance, session, old_id, template).await?;
        }
        _ => return Err(error(format!("unknown selected-turn old send: {old:?}"))),
    }
    Ok(Some(SelectedTurnFixture::new(selected)))
}

async fn seed(
    subject: &Subject,
    instance: &Instance,
    session: &str,
    id: &str,
    template: Option<Value>,
) -> Result<(), HarnessError> {
    let root = &instance.root;
    let old_record = native::session(root, session)?;
    let (stamp, rebind) = subject
        .selected_turn
        .routes
        .lock()
        .unwrap()
        .remove(session)
        .ok_or_else(|| error("no quiescent kit route for the selected-turn session"))?;
    rebind.detach().await?;
    stop_writer(subject, instance).await?;
    let queued = template.is_some();
    store::seed(root, session, id, template)?;
    let replacement = subject
        .bound(instance, session, &stamp)
        .await?;
    let new_record = native::session(root, session)?;
    for field in ["session", "lineage", "owner", "head_selection"] {
        if old_record[field] != new_record[field] {
            return Err(error(format!("the restarted fixture changed {field}")));
        }
    }
    store::verify_seed(root, session, id, queued)?;
    let reply = status(&replacement, id).await?;
    if reply["state"] != "finished" || !reply["delivered"].is_null() {
        return Err(error(format!(
            "seeded send did not read as finished without delivery: {reply}"
        )));
    }
    rebind.replace(replacement).await
}

pub(super) async fn stop_writer(
    subject: &Subject,
    instance: &Instance,
) -> Result<(), HarnessError> {
    let daemon = daemon_loss::daemon_identity(instance)?;
    let writer = daemon_loss::module_of(subject, &instance.root, &daemon)?;
    let failures = subject.shutdown_failures.lock().unwrap().len();
    instance.state.stop(true);
    if subject.shutdown_failures.lock().unwrap().len() != failures {
        return Err(error(
            "the fixture daemon did not complete planned shutdown",
        ));
    }
    tokio::time::timeout(LIMIT, async {
        loop {
            let still_running =
                thalamus_harness_module::process_identity::read_identity(writer.pid)
                    .map_err(error)?
                    .as_ref()
                    == Some(&writer);
            if !still_running {
                return Ok(());
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .map_err(|_| error("the original store writer survived the planned shutdown"))?
}

pub(super) async fn stage(
    subject: &Subject,
    session: &str,
    stage: Stage,
) -> Result<(), HarnessError> {
    let root = root(subject, session)?;
    let route = subject
        .bound_root(&root, session, &subject.owner_stamp())
        .await?;
    let selected = selection(subject, session);
    match stage {
        Stage::ChangeChoice => {
            let alternate = alternate_model(&selected);
            refresh(subject, &route, &alternate).await?;
            verify_selection(&root, session, &alternate)
        }
        Stage::RefuseSelectedModel => {
            subject
                .model
                .shared
                .0
                .lock()
                .unwrap()
                .routing
                .final_refusals
                .insert((selected.provider, selected.model), false);
            Ok(())
        }
        Stage::Settle => tokio::time::timeout(LIMIT, async {
            loop {
                let _ = call(&route, "session.head", json!({})).await?;
                if !store::runnable(&root, session)? {
                    if subject
                        .model
                        .shared
                        .0
                        .lock()
                        .unwrap()
                        .routing
                        .final_refusals
                        .get(&(selected.provider.clone(), selected.model.clone()))
                        == Some(&false)
                    {
                        return Err(error(
                            "the selected model never reached the final account refusal",
                        ));
                    }
                    return Ok(());
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .map_err(|_| error(format!("{session}: queued or active work did not settle")))?,
        _ => Err(error(format!("unknown selected-turn stage: {stage:?}"))),
    }
}

pub(super) fn wrote_send(subject: &Subject, session: &str, id: &str) -> Result<bool, HarnessError> {
    store::wrote_send(&root(subject, session)?, session, id)
}
