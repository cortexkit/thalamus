//! A Claude Code session's run limits through the module's host, with the test playing
//! Claude Code and the parts of the gateway that number a run's steps: the step limit
//! (`stop_when.max_steps`) holds the request after the run's last allowed step and ends
//! the run `max_steps`, a text answer within the limit ends it `completed`, and a send
//! joining a running run can't name another routing decision, service tier or account
//! route.
use super::live::{at, follow, played};
use super::*;
use crate::claude_code::gateway::{
    GatewaySessions, MainRequest, RenderPlan, MAX_STEPS_REACHED, OUTPUT_CAP_CONTINUATION,
    OUTPUT_LIMIT_REACHED,
};
use serde_json::json;

/// Wait until `run` is no longer `state`, reading the session file and observing the
/// session meanwhile, and return its status.
async fn until_not(rig: &Rig, run: &Value, state: &str) -> Value {
    let reference = rig.reference();
    let mut status = Value::Null;
    for _ in 0..200 {
        rig.catch_up().await;
        rig.runner.observe(&reference).await;
        status = rig.call("run.status", json!({"run_id": run})).await;
        if status["state"] != state {
            return status;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    panic!("run {run} stayed {state}: {status}");
}

/// Send `prompt` as `send_id`, have the played process take it as the model request
/// `send_id` names, and wait until its run is active; return the run's id.
async fn started(rig: &Rig, prompt: &Value, text: &str, send_id: &str) -> Value {
    let uuid = rig.send(text, send_id).await;
    rig.took(&uuid, prompt, send_id);
    let run = rig
        .call("session.send_status", json!({"send_id": send_id}))
        .await["run_id"]
        .clone();
    let status = until_not(rig, &run, "pending").await;
    assert_eq!(status["state"], "active", "{status}");
    run
}

/// Whether the gateway holds a main-thread request sending `messages` at the run's step
/// limit, rather than rendering it (or refusing it for any other reason).
async fn held_at_limit(rig: &Rig, messages: &[&Value]) -> bool {
    let sent = json!({"model": "claude-haiku-5-5", "messages": messages});
    let body = serde_json::to_vec(&sent).unwrap();
    let plan = GatewaySessions::render_plan(
        rig.host.as_ref(),
        &rig.reference(),
        &MainRequest {
            model: "claude-haiku-5-5",
            body: &body,
            sent: &sent,
        },
    )
    .await;
    matches!(plan, RenderPlan::HeldAtStepLimit(_))
}

/// Claude Code's `result` line for a turn it stopped on the module's interrupt.
fn stopped() -> Value {
    json!({"type": "result", "subtype": "error_during_execution", "is_error": true,
        "terminal_reason": "aborted_streaming", "stop_reason": null})
}

/// With a step limit of one, the run's first request goes out; once its response came
/// whole, the request after it, which carries the gate's refusal of that response's call,
/// is held and the turn stopped. The run ends `max_steps`, though Claude Code reports the
/// stopped turn as interrupted. The next run counts its own steps: its first request goes
/// out.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_request_past_the_runs_step_limit_is_held_and_its_run_ends_max_steps() {
    use crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT;
    let rig = played("cc-limits-held").await;
    let reference = rig.reference();
    rig.runner.freeze_run_limits(&reference, None, Some(1));
    let prompt = says("user", "one step please");
    let run = started(&rig, &prompt, "one step please", "limit-1").await;
    assert!(!held_at_limit(&rig, &[&prompt]).await, "the first request");

    // The gateway sees the run's first response make a call, then come whole.
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, "msg_limit_call", "toolu_limit");
    assert!(
        !held_at_limit(&rig, &[&prompt]).await,
        "a response still streaming is no step taken"
    );
    gateway.response_complete(&reference, "msg_limit_call", 1);
    // Claude Code stores the step and the gate's refusal of its call, and asks again.
    let call = json!({"type": "tool_use", "id": "toolu_limit", "name": "mcp__thalamus__echo",
        "input": {"text": "hi"}});
    let answer = json!({"role": "assistant", "content": [call]});
    let result = json!({"role": "user", "content": [{"type": "tool_result",
        "tool_use_id": "toolu_limit", "is_error": true,
        "content": [{"type": "text", "text": NOT_EXECUTED_AT_STEP_LIMIT}]}]});
    rig.append(&[
        facts_row("msg_limit_call", json!([call]), 1, "tool_use", 10, 2),
        json!({"type": "user", "timestamp": "2026-01-01T00:00:02.000Z", "message": result})
            .to_string(),
        request("limit-1b", Some("limit-1"), 1, &[&answer, &result]),
    ]);
    assert!(
        held_at_limit(&rig, &[&prompt, &answer, &result]).await,
        "the request after the last allowed step went out"
    );
    gateway.held(&reference, MAX_STEPS_REACHED).await;
    rig.stdout(stopped());
    let status = until_not(&rig, &run, "active").await;
    assert_eq!(status["state"], "max_steps", "{status}");

    // The next run's first request goes out.
    let next = says("user", "and again");
    started(&rig, &next, "and again", "limit-2").await;
    assert!(
        !held_at_limit(&rig, &[&prompt, &answer, &result, &next]).await,
        "the next run's first request was held"
    );
}

/// Start a run of a session whose step limit is one, have the gateway see its only allowed
/// response make call `toolu_<name>` and come whole, and have Claude Code write that
/// answer (`msg_<name>`) and nothing more: the module takes the answer in, and so starts
/// its call, before Claude Code writes the row holding the gate's refusal of the call.
/// Return the rig, a subscription from the session's start, the run, and the call.
async fn answered_alone(name: &str) -> (Rig, Subscription, Value, Value) {
    let rig = played(&format!("cc-limits-{name}")).await;
    let reference = rig.reference();
    rig.runner.freeze_run_limits(&reference, None, Some(1));
    let subscription = rig
        .runner
        .subscribe(&rig.binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let prompt = says("user", "one step please");
    let run = started(&rig, &prompt, "one step please", &format!("{name}-1")).await;
    let (mid, tool_use) = (format!("msg_{name}"), format!("toolu_{name}"));
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.tool_use(&reference, &mid, &tool_use);
    gateway.response_complete(&reference, &mid, 1);
    let call = json!({"type": "tool_use", "id": tool_use, "name": "mcp__thalamus__echo",
        "input": {"text": "hi"}});
    let mut row: Value =
        serde_json::from_str(&facts_row(&mid, json!([call]), 1, "tool_use", 10, 2)).unwrap();
    row["requestRef"] = json!(format!("{name}-1"));
    rig.append(&[row.to_string()]);
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(10);
    while !rig.runner.holds_message(&reference, &mid).unwrap() {
        assert!(
            tokio::time::Instant::now() < deadline,
            "{mid} wasn't taken in"
        );
        rig.catch_up().await;
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    (rig, subscription, run, call)
}

/// Whether `run` stays active over several passes of the session's file and observations
/// of the session.
async fn stays_active(rig: &Rig, run: &Value) -> bool {
    let reference = rig.reference();
    for _ in 0..10 {
        rig.catch_up().await;
        rig.runner.observe(&reference).await;
        if rig.call("run.status", json!({"run_id": run})).await["state"] != "active" {
            return false;
        }
        tokio::time::sleep(std::time::Duration::from_millis(25)).await;
    }
    true
}

/// The live events of call `tool_use` and of `run`'s end, as `seen` holds them: the call
/// started once and finished once, `denied`, under its key, after its start and before the
/// run's end, which is `max_steps` and last. Return the call's finish.
fn finished_before_the_end(seen: &[Value], mid: &str, tool_use: &str) -> Value {
    let of_call = |kind: &str| {
        seen.iter()
            .filter(|event| event["type"] == kind && event["tool_call_id"] == tool_use)
            .count()
    };
    assert_eq!(of_call("tool_started"), 1, "{seen:#?}");
    assert_eq!(of_call("tool_finished"), 1, "{seen:#?}");
    let started = at(seen, "tool_started", Some(mid), Some(tool_use));
    let finished = at(seen, "tool_finished", Some(mid), Some(tool_use));
    assert_eq!(seen[finished]["outcome"], "denied", "{}", seen[finished]);
    assert_eq!(
        seen[finished]["call_key"],
        format!("{mid}/{tool_use}"),
        "{}",
        seen[finished]
    );
    let ended = at(seen, "run_finished", None, None);
    assert_eq!(seen[ended]["reason"], "max_steps", "{}", seen[ended]);
    assert!(started < finished && finished < ended, "{seen:#?}");
    let last = seen
        .iter()
        .rposition(|event| event["type"].is_string() && event["type"] != "display_reset")
        .unwrap();
    assert_eq!(last, ended, "an event followed the run's end: {seen:#?}");
    seen[finished].clone()
}

/// A pass of the session file can take in the answer of a run's last allowed step before
/// Claude Code writes the row holding the gate's refusal of the call the answer made. The
/// run's end at its step limit waits for that row: once it is stored, the call finishes
/// `denied` from it, with the size of the refusal the model read but no answer time, and then
/// the run ends `max_steps`, last. The call starts once and finishes once, and reads
/// `not_executed`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_at_its_step_limit_ends_after_its_refused_calls_row_comes() {
    use crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT;
    let (rig, mut subscription, run, call) = answered_alone("late").await;
    let reference = rig.reference();
    // The session is observed while the refusal's row isn't written yet.
    let waited = stays_active(&rig, &run).await;

    // Claude Code writes the refusal's row and asks again: the request is held, and the
    // turn stopped.
    let answer = json!({"role": "assistant", "content": [call]});
    let content = json!([{"type": "text", "text": NOT_EXECUTED_AT_STEP_LIMIT}]);
    let result = json!({"role": "user", "content": [{"type": "tool_result",
        "tool_use_id": "toolu_late", "is_error": true, "content": content}]});
    rig.append(&[
        json!({"type": "user", "timestamp": "2026-01-01T00:00:02.000Z", "message": result})
            .to_string(),
        request("late-2", Some("late-1"), 1, &[&answer, &result]),
    ]);
    let status = until_not(&rig, &run, "active").await;
    assert_eq!(status["state"], "max_steps", "{status}");
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.held(&reference, MAX_STEPS_REACHED).await;
    rig.stdout(stopped());
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    rig.catch_up().await;
    let mut seen = Vec::new();
    follow(&rig, &mut subscription, &mut seen).await;

    let finished = finished_before_the_end(&seen, "msg_late", "toolu_late");
    assert_eq!(
        finished["output_bytes"],
        NOT_EXECUTED_AT_STEP_LIMIT.len(),
        "{finished}"
    );
    assert!(finished.get("finished_at").is_none(), "{finished}");
    assert!(waited, "the run ended before its refused call's row came");
    let page = rig.call("run.tool_calls", json!({"run_id": run})).await;
    assert_eq!(page["calls"][0]["outcome"], "not_executed", "{page}");
}

/// A run at its step limit whose refused call's row never comes ends once Claude Code's
/// turn is over, the session file read once more: the call finishes `denied` with it,
/// ahead of its end, at the time the gate refused it and with the size of the refusal the
/// gate answered.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_run_at_its_step_limit_ends_with_its_turn_when_its_refused_calls_row_never_comes() {
    use crate::claude_code::mcp::CallKey;
    let (rig, mut subscription, run, _) = answered_alone("never").await;
    let reference = rig.reference();
    // The gate refuses the call, which the run's last allowed step made, when the call is
    // about to start: the same step may still submit a structured answer.
    let refused_at = 1_767_225_605_000;
    rig.host.set_clock(Some(refused_at));
    let lane = crate::claude_code::mcp::ModuleLane::new(rig.runner.clone(), rig._f.ledger.clone())
        .session(
            &reference,
            "claude-session",
            rig.host.clone(),
            "plan",
            rig.host.call_keys(&reference),
        );
    let keyed: CallKey = lane.key("toolu_never").await.expect("the call has a key");
    assert!(!keyed.recorded);
    assert_eq!(
        lane.check_new_dispatch(keyed.key.as_deref().unwrap()).err(),
        Some(crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT)
    );
    rig.host.set_clock(None);
    assert!(
        stays_active(&rig, &run).await,
        "the run ended before its turn was over"
    );

    // The request after the step is held and the turn stopped, and Claude Code never
    // writes the refusal's row.
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.held(&reference, MAX_STEPS_REACHED).await;
    rig.stdout(stopped());
    let status = until_not(&rig, &run, "active").await;
    assert_eq!(status["state"], "max_steps", "{status}");
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    rig.catch_up().await;
    let mut seen = Vec::new();
    follow(&rig, &mut subscription, &mut seen).await;

    let finished = finished_before_the_end(&seen, "msg_never", "toolu_never");
    assert_eq!(
        finished["output_bytes"],
        crate::opencode2::endpoint::NOT_EXECUTED_AT_STEP_LIMIT.len(),
        "{finished}"
    );
    assert_eq!(finished["finished_at"], refused_at, "{finished}");
}

/// Whether the gateway holds a main-thread request sending `messages` at the run's output
/// cap, rather than rendering it (or refusing it for any other reason).
async fn held_at_cap(rig: &Rig, messages: &[&Value]) -> bool {
    let sent = json!({"model": "claude-haiku-5-5", "messages": messages});
    let body = serde_json::to_vec(&sent).unwrap();
    let plan = GatewaySessions::render_plan(
        rig.host.as_ref(),
        &rig.reference(),
        &MainRequest {
            model: "claude-haiku-5-5",
            body: &body,
            sent: &sent,
        },
    )
    .await;
    matches!(plan, RenderPlan::HeldAtOutputCap(_))
}

/// Under an output cap, the run's answer stops at `max_tokens`, and Claude Code asks the
/// model to go on with a user message of its own holding only
/// [`OUTPUT_CAP_CONTINUATION`]. That request is held and the turn stopped; the run ends
/// `completed` at the cap, its finish `length`, though Claude Code reports the stopped turn
/// as interrupted. A request ending otherwise goes out: a person's prompt of the same
/// words (Claude Code's per-turn system message follows a prompt), or the continuation
/// text with more beside it. With no cap, the continuation goes out too.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn going_on_with_an_answer_the_output_cap_cut_is_held_and_its_run_completes() {
    use crate::claude_code::host::PAUSED_PASSES;

    let continuation = json!({"role": "user", "content": [{"type": "text",
        "text": OUTPUT_CAP_CONTINUATION, "cache_control": {"type": "ephemeral"}}]});
    let uncapped = played("cc-limits-uncapped").await;
    let prompt = says("user", "no cap here");
    started(&uncapped, &prompt, "no cap here", "uncapped-1").await;
    assert!(
        !held_at_cap(&uncapped, &[&prompt, &continuation]).await,
        "a session with no cap"
    );

    let rig = played("cc-limits-capped").await;
    let reference = rig.reference();
    rig.runner.freeze_run_limits(&reference, Some(3), None);
    let prompt = says("user", "bounded response");
    let run = started(&rig, &prompt, "bounded response", "cap-1").await;
    assert!(!held_at_cap(&rig, &[&prompt]).await, "the first request");
    let answer =
        json!({"role": "assistant", "content": [{"type": "text", "text": "one two three"}]});
    let control = json!({"role": "system", "content": [], "output_config": {"effort": "medium"}});
    let typed = says("user", OUTPUT_CAP_CONTINUATION);
    let more = json!({"role": "user", "content": [
        {"type": "text", "text": OUTPUT_CAP_CONTINUATION}, {"type": "text", "text": "and more"}]});
    for (messages, why) in [
        (
            vec![&prompt, &answer, &typed, &control],
            "a person's prompt of the same words",
        ),
        (
            vec![&prompt, &answer, &more],
            "the continuation's words with more",
        ),
    ] {
        assert!(!held_at_cap(&rig, &messages).await, "{why}");
    }

    // Claude Code asks to go on after writing the answer, before the runner takes it in.
    PAUSED_PASSES.lock().unwrap().insert(reference.clone());
    rig.catch_up().await;
    let gateway = rig.host.as_ref() as &dyn GatewaySessions;
    gateway.response_complete(&reference, "msg_cut", 1);
    let mut cut: Value = serde_json::from_str(&facts_row(
        "msg_cut",
        json!([{"type": "text", "text": "one two three"}]),
        1,
        "max_tokens",
        10,
        3,
    ))
    .unwrap();
    cut["requestRef"] = json!("cap-1");
    rig.append(&[cut.to_string()]);
    let held = held_at_cap(&rig, &[&prompt, &answer, &continuation]).await;
    gateway.held(&reference, OUTPUT_LIMIT_REACHED).await;
    rig.stdout(stopped());
    let active_at_stop = rig.runner.active_run_id(&reference);
    PAUSED_PASSES.lock().unwrap().remove(&reference);
    assert!(held, "the continuation went out");
    assert_eq!(active_at_stop.as_deref(), run.as_str());
    let status = until_not(&rig, &run, "active").await;
    assert_eq!(status["state"], "completed", "{status}");
    let result = rig.call("run.result", json!({"run_id": run})).await;
    assert_eq!(result["finish"], "length", "{result}");
    assert!(result["error"].is_null(), "{result}");
    assert_eq!(result["final_message"]["text"], "one two three", "{result}");
}

/// A text answer ends its run `completed`, at the step limit or before it: no request
/// after it is held, and the turn isn't stopped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_text_answer_within_the_step_limit_ends_its_run_completed() {
    for (name, max) in [("cc-limits-text-at", 1), ("cc-limits-text-before", 3)] {
        let rig = played(name).await;
        let reference = rig.reference();
        rig.runner.freeze_run_limits(&reference, None, Some(max));
        let prompt = says("user", "answer in words");
        let run = started(&rig, &prompt, "answer in words", "text-1").await;
        let gateway = rig.host.as_ref() as &dyn GatewaySessions;
        gateway.response_complete(&reference, "msg_words", 1);
        let mut last: Value = serde_json::from_str(&facts_row(
            "msg_words",
            json!([{"type": "text", "text": "In words."}]),
            1,
            "end_turn",
            10,
            2,
        ))
        .unwrap();
        last["requestRef"] = json!("text-1");
        rig.append(&[last.to_string()]);
        rig.stdout(json!({"type": "result", "subtype": "success", "is_error": false}));
        let status = until_not(&rig, &run, "active").await;
        assert_eq!(status["state"], "completed", "max_steps {max}: {status}");
    }
}

/// A send joining a running run may not name another routing decision than the run
/// started under, nor a service tier or an account route, which this runner doesn't
/// declare: each is refused naming the member, and the run goes on.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_joining_send_naming_another_decision_tier_or_route_is_refused() {
    let rig = played("cc-limits-joining").await;
    let prompt = says("user", "keep going");
    let run = started(&rig, &prompt, "keep going", "join-1").await;
    let steer = |send_id: &str, extra: Value| {
        let mut send = json!({"prompt": "a steer", "send_id": send_id, "delivery": "steer"});
        send.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        send
    };
    for (send_id, extra, field) in [
        (
            "join-decision",
            json!({"route_decision_id": "another-decision"}),
            "route_decision_id",
        ),
        (
            "join-tier",
            json!({"model": {"provider": "anthropic", "model": "claude-haiku-5-5",
                "service_tier": "priority"}}),
            "model.service_tier",
        ),
        (
            "join-route",
            json!({"account_route": {"provider": "anthropic", "model": "claude-haiku-5-5"}}),
            "account_route",
        ),
    ] {
        let body = serde_json::to_vec(&json!({"method": "session.send",
            "params": steer(send_id, extra)}))
        .unwrap();
        let refusal = rig
            .runner
            .dispatch(&rig.binding, &body)
            .await
            .expect_err(send_id);
        assert_eq!(refusal.code, "invalid_params", "{send_id}: {refusal:?}");
        assert_eq!(
            refusal.detail.as_ref().map(|detail| &detail["field"]),
            Some(&json!(field)),
            "{send_id}: {refusal:?}"
        );
    }
    let status = rig.call("run.status", json!({"run_id": run})).await;
    assert_eq!(status["state"], "active", "{status}");
}
