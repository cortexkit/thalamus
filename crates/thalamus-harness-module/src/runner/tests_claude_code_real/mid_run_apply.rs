//! Claude Code renders a tool-loop step on a pending plan when a view cuts settled history.

use super::compaction::{provider, raw_bodies};
use super::rendering::{changed_plan, CHANGED_TEXT};
use super::tools::result_texts;
use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::Binding;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::value::RawValue;
use std::time::Duration;
use tokio::sync::Semaphore;

const RUN_PROMPT: &str = "[[script:mid-run-plan]] Work through the tool steps.";
const OLD_PROMPT: &str = "Establish the settled history.";
const FIRST_CALL_TEXT: &str = "The first tool step.";
const ECHO_UPDATED: &str = "Echo using the refreshed plan's definition.";

fn script() -> Value {
    let call = |tool: &str| json!({"tools":[{"name":format!("mcp__thalamus__{tool}"), "input":{"text":"hi"}}]});
    let mut first = call("echo");
    first["text"] = json!(FIRST_CALL_TEXT);
    let mut second = call("echo");
    second["hold"] = json!(60);
    second["hold_file"] = json!("{out}/release-second-call");
    let mut stale = call("shout");
    stale["hold"] = json!(60);
    stale["hold_file"] = json!("{out}/release-stale-call");
    json!({"mid-run-plan": [first, second, stale, {"text":"Tool loop complete."}]})
}

fn managed(mut plan: Value, method: &str) -> Value {
    plan["reply_method"] = json!(method);
    plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    plan
}

fn provider_calls(rig: &Rig, tool: &str) -> usize {
    rig.provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(_, req)| req["name"] == tool)
        .count()
}

async fn until(mut reached: impl FnMut() -> bool, expected: &str) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !reached() {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never saw {expected}"));
}

async fn full_entries(rig: &Rig, binding: &Binding) -> Vec<Value> {
    let page = rig
        .call(
            binding,
            "session.entries",
            json!({"select":{"by":"after"},"detail":"full"}),
        )
        .await;
    page["entries"].as_array().expect("full entry list").clone()
}

fn tool_entry<'a>(body: &'a str, name: &str) -> Option<&'a str> {
    #[derive(serde::Deserialize)]
    struct WireTools<'a> {
        #[serde(borrow)]
        tools: Vec<&'a RawValue>,
    }
    let body: WireTools<'_> = serde_json::from_str(body).unwrap();
    body.tools
        .iter()
        .map(|tool| tool.get())
        .find(|tool| serde_json::from_str::<Value>(tool).unwrap()["name"] == name)
}

#[derive(Debug, PartialEq, Eq)]
struct Surface {
    new_system: bool,
    old_system: bool,
    new_echo: bool,
    shout: Shout,
}

#[derive(Debug, PartialEq, Eq)]
enum Shout {
    Absent,
    Unchanged,
    Changed,
}

impl Surface {
    fn read(body: &str, before: &str) -> Self {
        let body_value: Value = serde_json::from_str(body).unwrap();
        let system = body_value["system"].to_string();
        let echo: Value =
            serde_json::from_str(tool_entry(body, "echo").expect("echo is offered")).unwrap();
        Self {
            new_system: system.contains(CHANGED_TEXT),
            old_system: system.contains(SYSTEM),
            new_echo: echo["description"] == ECHO_UPDATED,
            shout: match tool_entry(body, "shout") {
                None => Shout::Absent,
                Some(tool) if Some(tool) == tool_entry(before, "shout") => Shout::Unchanged,
                Some(_) => Shout::Changed,
            },
        }
    }

    fn expected(applied: bool) -> Self {
        Self {
            new_system: applied,
            old_system: !applied,
            new_echo: applied,
            // Claude Code keeps its saved listing, but the model sees the applied plan.
            shout: if applied {
                Shout::Absent
            } else {
                Shout::Unchanged
            },
        }
    }
}

/// A suffix edit leaves the settled prefix in place, so the active run keeps its
/// generation. A prefix flush between runs gives the pending plan a reconcile point.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_leaves_a_plan_pending_after_an_inside_run_edit() {
    let step = prepare(
        "cc-mid-run-plan-suffix",
        FirstChange::InsideRun,
        PlanChange::Refresh,
        false,
    )
    .await;
    let ReadyStep {
        rig,
        owner,
        run,
        before,
        next,
        ..
    } = &step;
    step.release_echo();
    let raw = step.request_under_view(*next).await;
    let request: Value = serde_json::from_str(&raw).unwrap();
    let messages = request["messages"].to_string();
    assert!(messages.contains(OLD_PROMPT), "the settled prefix survived");
    assert!(
        !messages.contains(FIRST_CALL_TEXT),
        "the view took effect within the run"
    );
    assert_eq!(Surface::read(&raw, before), Surface::expected(false));
    assert_eq!(generation(rig, owner).await, 0);
    rig.release("release-stale-call");
    let ended = settle(&rig.runner, owner, run, 30).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    assert_eq!(generation(rig, owner).await, 0);

    rig.call(owner, "session.flush_prefix", json!({"send_id":"flush"}))
        .await;
    let next_at = raw_bodies(rig).len();
    let status = rig
        .turn(
            owner,
            json!({"prompt":"Continue after the loop.","send_id":"next"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let next = Surface::read(&raw_bodies(rig)[next_at], before);
    assert_eq!(next, Surface::expected(true), "next run's first surface");
    assert_eq!(generation(rig, owner).await, 1);
}

fn maybe_record_baseline(reply: &Value) {
    let Some(path) = std::env::var_os("THALAMUS_CC_MID_RUN_BASELINE_OUT") else {
        return;
    };
    // Record the baseline, not the model request: Claude Code may put account details
    // in the request's reminder text. The rig uses a synthetic owner and session.
    let text = serde_json::to_string_pretty(reply).unwrap() + "\n";
    assert!(sample_has_private_data(&text).is_none(), "private baseline");
    std::fs::write(path, text).unwrap();
}

#[derive(Clone, Copy)]
enum FirstChange {
    SettledHistory,
    InsideRun,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum PlanChange {
    Refresh,
    Keep,
}

struct ReadyStep {
    rig: Rig,
    _gateway: crate::claude_code::gateway::Gateway,
    mc: Arc<Mc>,
    owner: Binding,
    run: Value,
    before: String,
    next: usize,
    second_echo: Arc<Semaphore>,
}

async fn generation(rig: &Rig, owner: &Binding) -> u64 {
    rig.call(owner, "session.baseline", json!({})).await["baseline"]["applied_generation"]
        .as_u64()
        .unwrap()
}

async fn prepare(
    label: &str,
    first_change: FirstChange,
    plan_change: PlanChange,
    record: bool,
) -> ReadyStep {
    let rig = Rig::start_with(label, None, &script()).await;
    let mc = Arc::new(Mc::default());
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let gateway = rig.through_gateway().await;
    let owner = rig.binding(label);
    let reference = owner.session_ref().unwrap();
    let provider = provider(&owner);
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "shout".into()),
        json!({"content":[{"type":"text","text":"The stale call reached the provider."}]}),
    );

    let opening = rig
        .turn(
            &owner,
            json!({"prompt":OLD_PROMPT,"send_id":"older","model":model(),
                "plan":managed(plan_with(&["echo", "shout"]), "say")}),
        )
        .await;
    assert_eq!(opening["state"], "completed", "{opening}");
    let baseline = rig.call(&owner, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 0);
    if record {
        maybe_record_baseline(&baseline);
    }
    let older = full_entries(&rig, &provider).await;
    let older_answer = older.last().unwrap();
    assert_eq!(older_answer["role"], "assistant");

    // Let the first tool call finish. Hold the model's second response until the tool
    // gate is ready to hold its call, so the owner can refresh while that call runs.
    let from = raw_bodies(&rig).len();
    let run = rig
        .start_run(&owner, json!({"prompt":RUN_PROMPT,"send_id":"loop"}))
        .await;
    until(
        || raw_bodies(&rig).len() == from + 2,
        "the second model request",
    )
    .await;
    assert_eq!(provider_calls(&rig, "echo"), 1);
    let second_echo = Arc::new(Semaphore::new(0));
    *rig.provider.tool_gate.lock().unwrap() = Some(second_echo.clone());
    rig.release("release-second-call");
    until(|| provider_calls(&rig, "echo") == 2, "the second echo call").await;
    let starts = rig.host.process_starts(&reference);
    assert_eq!(starts, 1);
    assert_eq!(
        raw_bodies(&rig).len(),
        from + 2,
        "two requests before the refresh"
    );
    let before = raw_bodies(&rig).pop().unwrap();
    assert_eq!(Surface::read(&before, &before), Surface::expected(false));

    if plan_change == PlanChange::Refresh {
        rig.provider
            .texts
            .lock()
            .unwrap()
            .insert("prefrontal-core".into(), CHANGED_TEXT.into());
        rig.provider.tool_descriptions.lock().unwrap().insert(
            ("prefrontal-core".into(), "echo".into()),
            ECHO_UPDATED.into(),
        );
        let refresh = rig
            .call(
                &owner,
                "session.refresh",
                json!({"plan":managed(changed_plan(&["echo"]), "text"),"generation":1,
                "policy":"notes_until_rebuild","system_note":"The system text changed."}),
            )
            .await;
        assert_eq!(refresh["accepted_generation"], 1, "{refresh}");
    }
    assert_eq!(generation(&rig, &owner).await, 0);

    let current = full_entries(&rig, &provider).await;
    let prompt = current
        .iter()
        .find(|entry| entry["role"] == "user" && entry["parts"].to_string().contains(RUN_PROMPT))
        .expect("the active run's prompt is in the provider's entries");
    let start = prompt["ordinal"].as_u64().unwrap();
    let edit = match first_change {
        FirstChange::SettledHistory => {
            assert!(older_answer["ordinal"].as_u64().unwrap() < start);
            EditOp::Cut {
                through: older_answer["mid"].as_str().unwrap().to_owned(),
            }
        }
        FirstChange::InsideRun => {
            let (entry, part) = current
                .iter()
                .find_map(|entry| {
                    (entry["role"] == "assistant").then_some(())?;
                    let part = entry["parts"].as_array()?.iter().find(|part| {
                        part["kind"] == "text"
                            && part["text"]
                                .as_str()
                                .is_some_and(|text| text.contains(FIRST_CALL_TEXT))
                    })?;
                    Some((entry, part))
                })
                .expect("the first tool step has an assistant text part");
            assert!(entry["ordinal"].as_u64().unwrap() > start);
            EditOp::Drop {
                mid: entry["mid"].as_str().unwrap().into(),
                part: Some(part["id"].as_str().unwrap().into()),
            }
        }
    };
    let view = View::seal(1, vec![Edit::new(1, edit)]);
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view":view}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    ReadyStep {
        rig,
        _gateway: gateway,
        mc,
        owner,
        run,
        before,
        next: from + 2,
        second_echo,
    }
}

impl ReadyStep {
    fn release_echo(&self) {
        *self.rig.provider.tool_gate.lock().unwrap() = None;
        self.second_echo.add_permits(1);
    }

    async fn request_under_view(&self, index: usize) -> String {
        let rig = &self.rig;
        until(
            || raw_bodies(rig).len() > index,
            "the first request under the view",
        )
        .await;
        let applied = rig
            .call(&provider(&self.owner), "session.applied_view", json!({}))
            .await;
        assert_eq!(applied["view"]["version"], 1, "{applied}");
        raw_bodies(rig).swap_remove(index)
    }
}

/// Stop the apply at its durable write, then shut down the rig before the stand-in
/// answers the step. Recovery must render exactly the bytes due before shutdown.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_resumes_the_same_request_after_a_mid_run_plan_write() {
    restart_during_held_answer("cc-mid-run-plan-restart", PlanChange::Refresh).await;
}

/// Hold and restart the same compacted step without a pending plan, to isolate what
/// resuming the compaction view itself does to the request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_resumes_the_same_compacted_request_without_a_plan_change() {
    restart_during_held_answer("cc-mid-run-plan-restart-control", PlanChange::Keep).await;
}

async fn restart_during_held_answer(label: &str, plan_change: PlanChange) {
    const AFTER_MID_RUN_WRITE: &str = "after_mid_run_write";
    let mut step = prepare(label, FirstChange::SettledHistory, plan_change, false).await;
    let refresh = plan_change == PlanChange::Refresh;
    let expected_generation = u64::from(refresh);
    let reference = step.owner.session_ref().unwrap();
    step.rig.runner.set_resume_after_restart(true);
    if refresh {
        step.rig.runner.stop_at(&reference, AFTER_MID_RUN_WRITE);
    }
    step.release_echo();
    let due = step.request_under_view(step.next).await;
    if refresh {
        assert!(
            !step.rig.runner.stops_at(&reference, AFTER_MID_RUN_WRITE),
            "the stop seam was not reached"
        );
    }
    assert_eq!(
        generation(&step.rig, &step.owner).await,
        expected_generation
    );
    assert_eq!(
        Surface::read(&due, &step.before),
        Surface::expected(refresh)
    );

    let refused = &crate::claude_code::gateway::REFUSED;
    let refused_before = refused.lock().unwrap().len();
    step.rig.watcher.abort();
    step.rig.runner.shutdown().await.unwrap();
    step.rig.reopen().await;
    attach_to_runner(&step.rig.runner, &step.rig.store, &step.mc);
    step._gateway = step.rig.through_gateway().await;
    step.rig.runner.set_resume_after_restart(true);
    step.rig.runner.background_recovery().await;

    let refusal = || {
        refused
            .lock()
            .unwrap()
            .iter()
            .skip(refused_before)
            .find(|(session, _, why)| {
                session == &reference && why.contains("compaction_unavailable")
            })
            .map(|(_, code, why)| (*code, why.clone()))
    };
    until(
        || raw_bodies(&step.rig).len() > step.next + 1 || refusal().is_some(),
        "the resumed request or a gateway compaction refusal",
    )
    .await;
    if let Some((code, why)) = refusal() {
        panic!("the gateway refused the resumed request ({code}): {why}");
    }
    let resumed = step.request_under_view(step.next + 1).await;
    let common = due
        .bytes()
        .zip(resumed.bytes())
        .take_while(|(a, b)| a == b)
        .count();
    assert_eq!(
        (common, resumed.len()),
        (due.len(), due.len()),
        "the resumed request must match byte for byte (first difference at byte {common})"
    );
    assert_eq!(
        generation(&step.rig, &step.owner).await,
        expected_generation
    );
    step.rig.release("release-stale-call");
    let ended = settle(&step.rig.runner, &step.owner, &step.run, 30).await;
    assert_eq!(ended["state"], "completed", "{ended}");
    let applied = step
        .rig
        .runner
        .event_log(&reference)
        .into_iter()
        .filter(|event| {
            event["event"] == "plan_applied"
                && event["generation"] == 1
                && event["run_id"] == step.run
        })
        .count();
    assert_eq!(
        applied,
        usize::from(refresh),
        "plan applications in this run"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs the pinned Claude Code in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_applies_a_plan_mid_run_at_a_history_cut() {
    let step = prepare(
        "cc-mid-run-plan-cut",
        FirstChange::SettledHistory,
        PlanChange::Refresh,
        true,
    )
    .await;
    let ReadyStep {
        rig,
        owner,
        run,
        before,
        next: riding_at,
        ..
    } = &step;
    let reference = owner.session_ref().unwrap();
    let head = rig.call(owner, "session.head", json!({})).await;
    assert_eq!(head["last_run_reply_method"], "say");
    step.release_echo();
    let raw = step.request_under_view(*riding_at).await;
    let head = rig.call(owner, "session.head", json!({})).await;
    assert_eq!(head["last_run_reply_method"], "text");
    let request: Value = serde_json::from_str(&raw).unwrap();
    assert!(!request["messages"].to_string().contains(OLD_PROMPT));
    let during = rig.call(owner, "session.baseline", json!({})).await;
    let status = rig.call(owner, "run.status", json!({"run_id":run})).await;
    assert_eq!(status["state"], "active", "{status}");
    rig.release("release-stale-call");

    let ended = settle(&rig.runner, owner, run, 30).await;
    let requests = rig.requests();
    let removed = cortexkit_role_llm_runner::plan_notes::tool_removal("shout");
    // The stand-in issues the stale call in its answer to the riding request. The
    // immediately following request delivers that call's refusal back to the model.
    let removal_at_gate = requests.get(riding_at + 1).is_some_and(|body| {
        result_texts(body)
            .iter()
            .any(|text| text.contains(&removed))
    });
    assert_eq!(
        rig.host.process_starts(&reference),
        1,
        "the tool loop did not relaunch Claude Code"
    );
    assert_eq!(ended["state"], "completed", "{ended}");
    let page = rig
        .call(
            owner,
            "session.read",
            json!({"include_reply_method":true,"limit":100}),
        )
        .await;
    for (marker, method) in [(FIRST_CALL_TEXT, "say"), ("Tool loop complete.", "text")] {
        let reply = page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["role"] == "assistant" && row["message"].to_string().contains(marker))
            .unwrap_or_else(|| panic!("missing reply {marker}: {page}"));
        assert_eq!(reply["reply_method"], method, "{reply}");
    }
    let events = rig.runner.event_log(&reference);
    let loop_endings: Vec<_> = events
        .iter()
        .filter(|event| event["event"] == "run_ended" && &event["run_id"] == run)
        .map(|event| event["state"].clone())
        .collect();
    assert_eq!(
        loop_endings,
        ["completed"],
        "the original run ended exactly once"
    );

    let next_at = requests.len();
    let next = rig
        .turn(
            owner,
            json!({"prompt":"Continue after the loop.","send_id":"next"}),
        )
        .await;
    assert_eq!(next["state"], "completed", "{next}");
    let next_request = &raw_bodies(rig)[next_at];

    // Report the wire and the durable state together, without dumping model bodies.
    let observed = (
        Surface::read(&raw, before),
        &during["baseline"]["session_capabilities"]["mid_run_apply"],
        &during["baseline"]["applied_generation"],
        events
            .iter()
            .filter(|event| {
                event["event"] == "plan_applied"
                    && &event["run_id"] == run
                    && event["generation"] == 1
                    && event["reason"] == "mid_run_history"
                    && event["step"].as_str().is_some()
            })
            .count(),
        removal_at_gate,
        provider_calls(rig, "shout"),
        Surface::read(next_request, before),
    );
    assert_eq!(observed, (Surface::expected(true), &json!(true), &json!(1), 1, true, 0, Surface::expected(true)),
        "(first surface under the view, session capability, generation during the run, applications on a step of this run, removal sentence at MCP, shout calls reaching the provider, next run's surface)");
}
