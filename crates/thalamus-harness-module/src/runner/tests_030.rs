use super::*;
use cortexkit_role_llm_runner::{
    delivery_order::{template_digest, Template},
    errors::ContextCeilingDetail,
};

fn ordered(id: &str, modes: Value) -> Value {
    json!({"send_id": id, "prompt": "reminder", "delivery": modes})
}

#[tokio::test]
async fn ordered_delivery_uses_the_first_supported_boundary_and_never_starts_from_steer() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let steer = ordered(
        "steer",
        json!(["tool_result", "turn_system", "steer", "idle_start"]),
    );
    let reply = f
        .call(&owner(), "session.send", steer.clone())
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    f.confirm_step().await;
    let reply = f.call(&owner(), "session.send", steer).await.unwrap();
    assert_eq!(reply["run_id"], first["run_id"]);
    assert_eq!(reply["delivered"]["as"], "step");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(
        page["messages"][1]["delivered_as"],
        json!({"mode": "steer"})
    );
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "run.status", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    let held = ordered("held", json!(["steer"]));
    let reply = f
        .call(&owner(), "session.send", held.clone())
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    let before = f.host.session(|s| s.rows.len());
    f.restart();
    assert_eq!(
        f.call(&owner(), "session.send", held.clone())
            .await
            .unwrap()["state"],
        "pending"
    );
    assert_eq!(f.host.session(|s| s.rows.len()), before);
    f.call(&owner(), "session.send", send("next turn", "next"))
        .await
        .unwrap();
    f.confirm_step().await;
    let delivered = f.call(&owner(), "session.send", held).await.unwrap();
    assert_eq!(delivered["delivered"]["as"], "step");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let messages = page["messages"].as_array().unwrap();
    let reminder = messages
        .iter()
        .find(|entry| entry["mid"] == delivered["delivered"]["ref"])
        .unwrap();
    let input = messages
        .iter()
        .find(|entry| entry["message"]["parts"][0]["text"] == "next turn")
        .unwrap();
    assert_eq!(reminder["delivered_as"]["mode"], "steer");
    assert!(
        reminder["ordinal"].as_u64().unwrap() < input["ordinal"].as_u64().unwrap(),
        "the next owner input overtook its queued reminder: {page}"
    );
}

#[tokio::test]
async fn malformed_delivery_lists_are_refused_without_writes() {
    let f = fixture();
    for modes in [json!([]), json!(["steer", "steer"]), json!(["unknown"])] {
        let error = f
            .call(&owner(), "session.send", ordered("x", modes))
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.unwrap()["field"], "delivery");
        assert_eq!(f.sessions_written(), 0);
    }
    // A send stays pending until a supported mode is possible. Unsupported
    // turn_system is skipped when a later listed mode is declared.
    for (id, modes) in [
        ("tool", json!(["tool_result"])),
        ("tool-after-system", json!(["turn_system", "tool_result"])),
    ] {
        let reply = f
            .call(&owner(), "session.send", ordered(id, modes))
            .await
            .unwrap();
        assert_eq!(reply["state"], "pending", "{reply}");
    }
}

#[tokio::test]
async fn idle_start_waits_for_idle_and_mixed_lists_land_at_user_authority() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let pending = ordered("idle", json!(["turn_system", "tool_result", "idle_start"]));
    assert_eq!(
        f.call(&owner(), "session.send", pending.clone())
            .await
            .unwrap()["state"],
        "pending"
    );
    assert_eq!(f.host.session(|s| s.rows.len()), 1);
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "run.status", json!({"run_id": first["run_id"]}))
        .await
        .unwrap();
    let reply = f.call(&owner(), "session.send", pending).await.unwrap();
    assert_ne!(reply["run_id"], first["run_id"]);
    assert_eq!(reply["delivered"]["as"], "turn");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"][2]["role"], "user");
    assert_eq!(
        page["messages"][2]["delivered_as"],
        json!({"mode": "idle_start"})
    );
}

#[tokio::test]
async fn ordered_members_require_a_list() {
    let f = fixture();
    for (field, value) in [
        ("dedupe_key", json!("d")),
        ("expires_at_ms", json!(100)),
        ("template", json!({"id":"x", "digest":"x"})),
    ] {
        let mut params = send("hello", "first");
        params[field] = value;
        let error = f.call(&owner(), "session.send", params).await.unwrap_err();
        assert_eq!(error.detail.unwrap()["field"], field);
        assert_eq!(f.sessions_written(), 0);
    }
}

fn template_plan() -> (Value, Value) {
    let template = json!({"id":"reminder", "text":"{n} items, {pct}% {kind}", "slots": {
        "n":{"type":"integer", "min":1,"max":9}, "pct":{"type":"percentage"}, "kind":{"type":"enum","values":["ready","waiting"]}
    }});
    let typed: Template = serde_json::from_value(template.clone()).unwrap();
    let mut plan = worker_plan();
    plan["senders"] =
        json!([{"module":"magic-context", "idle_start":true, "templates":[template]}]);
    (
        plan,
        json!({"id":"reminder", "digest":template_digest(&typed), "slots":{"n":3,"pct":50,"kind":"ready"}}),
    )
}

async fn interrupt_sender_fixture(granted: bool) -> (Fixture, Value) {
    use cortexkit_role_llm_runner::delivery_order::PlanSender;
    let f = fixture();
    let sender = if granted {
        PlanSender::new("magic-context").with_interrupt()
    } else {
        PlanSender::new("magic-context").with_idle_start()
    };
    let mut first = send("owner is running", "first");
    first["plan"] = worker_plan();
    first["plan"]["senders"] = json!([sender]);
    let reply = f.call(&owner(), "session.send", first).await.unwrap();
    (f, reply)
}

fn interrupt_snapshot(f: &Fixture) -> Value {
    let reference = owner().session_ref().unwrap();
    let stored = f.runner.store.read(&reference, |tx| {
        Ok(json!({"session": tx.session::<Value>()?, "sends": tx.sends::<Value>()?, "runs": tx.runs::<Value>()?}))
    }).unwrap();
    json!({
        "stored": stored,
        "records": f.sessions_written(),
        "host": f.host.session(|s| json!({"rows": s.rows, "pending": s.pending_user_rows, "busy": s.busy, "interrupts": s.interrupts}))
    })
}

#[tokio::test]
async fn named_sender_without_interrupt_grant_is_refused_before_any_work() {
    let (f, _) = interrupt_sender_fixture(false).await;
    let before = interrupt_snapshot(&f);
    let refusal = f
        .call(
            &binding_as("magic-context"),
            "session.send",
            json!({"send_id":"interrupt", "prompt":"stop", "delivery":"interrupt"}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::INVALID_PARAMS);
    assert_eq!(refusal.detail.unwrap()["field"], "delivery");
    assert_eq!(interrupt_snapshot(&f), before);
}

#[tokio::test]
async fn unnamed_sender_interrupt_is_refused_before_any_work() {
    let (f, _) = interrupt_sender_fixture(true).await;
    let before = interrupt_snapshot(&f);
    let refusal = f
        .call(
            &binding_as("aft"),
            "session.send",
            json!({"send_id":"interrupt", "prompt":"stop", "delivery":"interrupt"}),
        )
        .await
        .unwrap_err();
    assert_eq!(refusal.code, errors::SCOPE_OWNER_MISMATCH);
    assert_eq!(interrupt_snapshot(&f), before);
}

#[tokio::test]
async fn granted_sender_interrupts_once_without_queueing_or_changing_owner() {
    let (f, first) = interrupt_sender_fixture(true).await;
    let owner_before = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap()
        .owner;
    let params = json!({"send_id":"interrupt", "prompt":"stop", "delivery":"interrupt"});
    let reply = f
        .call(&binding_as("magic-context"), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(reply["state"], "active");
    assert_ne!(reply["run_id"], first["run_id"]);
    let result = f
        .call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(result["state"], "cancelled");
    assert_eq!(f.host.session(|s| s.interrupts), 1);
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::to_value(session.owner).unwrap(),
        serde_json::to_value(owner_before).unwrap()
    );
    assert!(f.host.session(|s| s.pending_user_rows.is_empty()));
    let runs = f
        .runner
        .store
        .read(&owner().session_ref().unwrap(), |tx| tx.runs::<RunRecord>())
        .unwrap();
    assert_eq!(runs.len(), 2);
    assert!(runs.iter().all(|run| run.state != "pending"));
    let before_retry = interrupt_snapshot(&f);
    f.call(&binding_as("magic-context"), "session.send", params)
        .await
        .unwrap();
    assert_eq!(interrupt_snapshot(&f), before_retry);
}

#[tokio::test]
async fn template_slots_are_validated_before_fallthrough_and_render_once_at_user_authority() {
    let f = fixture();
    let (plan, use_) = template_plan();
    let mut first = send("hello", "first");
    first["plan"] = plan;
    f.call(&owner(), "session.send", first).await.unwrap();
    let params =
        json!({"send_id":"templated", "delivery":["turn_system", "steer"], "template":use_});
    let reply = f
        .call(&binding_as("magic-context"), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    f.confirm_step().await;
    let reply = f
        .call(&binding_as("magic-context"), "session.send", params.clone())
        .await
        .unwrap();
    assert_eq!(reply["delivered"]["as"], "step");
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(
        page["messages"][1]["message"]["parts"][0]["text"],
        "3 items, 50% ready"
    );
    assert_eq!(page["messages"][1]["role"], "user");
    f.call(&binding_as("magic-context"), "session.send", params)
        .await
        .unwrap();
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
}

#[tokio::test]
async fn invalid_templates_refuse_by_name_and_write_nothing() {
    let f = fixture();
    let (plan, use_) = template_plan();
    let mut first = send("hello", "first");
    first["plan"] = plan;
    f.call(&owner(), "session.send", first).await.unwrap();
    let base = json!({"send_id":"bad", "delivery":["turn_system", "steer"], "template":use_});
    let mut bad = Vec::new();
    for (field, value) in [
        ("id", json!("unknown")),
        ("digest", json!("bad")),
        ("slots", json!({})),
    ] {
        let mut p = base.clone();
        p["template"][field] = value;
        bad.push(p);
    }
    for (slot, value) in [
        ("n", json!(10)),
        ("n", json!("3")),
        ("pct", json!(101)),
        ("pct", json!(1.5)),
        ("kind", json!("injected")),
        ("extra", json!(3)),
    ] {
        let mut p = base.clone();
        p["template"]["slots"][slot] = value;
        bad.push(p);
    }
    for prompt in [json!(""), json!("override")] {
        let mut p = base.clone();
        p["prompt"] = prompt;
        bad.push(p);
    }
    bad.push(json!({"send_id":"bad", "delivery":["steer"]}));
    bad.push(json!({"send_id":"bad", "prompt":"", "delivery":["steer"]}));
    let before = f.sessions_written();
    for params in bad {
        let error = f
            .call(&binding_as("magic-context"), "session.send", params)
            .await
            .unwrap_err();
        assert_eq!(error.code, "invalid_params");
        assert_eq!(error.detail.unwrap()["field"], "template");
        assert_eq!(f.sessions_written(), before);
    }
}

#[tokio::test]
async fn sender_grants_and_namespaces_are_enforced() {
    let f = fixture();
    let mut first = send("hello", "shared");
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module":"magic-context"}]);
    first["plan"] = plan;
    f.call(&owner(), "session.send", first).await.unwrap();
    let before = f.sessions_written();
    let refused = f
        .call(
            &binding_as("aft"),
            "session.send",
            ordered("x", json!(["steer"])),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "scope_owner_mismatch");
    assert_eq!(f.sessions_written(), before);
    let refused = f
        .call(
            &binding_as("magic-context"),
            "session.send",
            ordered("x", json!(["idle_start"])),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.detail.unwrap()["field"], "delivery");
    assert_eq!(f.sessions_written(), before);
    let reply = f
        .call(
            &binding_as("magic-context"),
            "session.send",
            ordered("shared", json!(["steer"])),
        )
        .await
        .unwrap();
    assert_eq!(reply["state"], "pending");
    f.confirm_step().await;
    let reply = f
        .call(
            &binding_as("magic-context"),
            "session.send",
            ordered("shared", json!(["steer"])),
        )
        .await
        .unwrap();
    assert_eq!(reply["delivered"]["as"], "step");
}

#[tokio::test]
async fn ordered_dedupe_and_expiry_survive_restart() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let mut old = ordered("old", json!(["idle_start"]));
    old["dedupe_key"] = json!("reminder");
    let mut new = old.clone();
    new["send_id"] = json!("new");
    new["expires_at_ms"] = json!(1_000_010);
    f.call(&owner(), "session.send", old.clone()).await.unwrap();
    f.call(&owner(), "session.send", new.clone()).await.unwrap();
    f.restart();
    assert_eq!(
        f.call(&owner(), "session.send", old).await.unwrap()["state"],
        "superseded"
    );
    f.clock.store(1_000_010, Ordering::SeqCst);
    assert_eq!(
        f.call(&owner(), "session.send", new).await.unwrap()["state"],
        "expired"
    );
    f.host.answer(&f.host.only(), "done", None);
    f.call(&owner(), "run.status", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
}

#[tokio::test]
async fn ceiling_outcome_is_terminal_non_error_and_refuses_new_sends() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    *f.host.ceiling.lock().unwrap() = Some(ContextCeilingDetail::new(100, 100, "over_window"));
    let before = f.sessions_written();
    let refused = f
        .call(&owner(), "session.send", send("next", "next"))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "context_ceiling");
    assert_eq!(
        refused.detail,
        Some(json!({"window":100,"size":100,"cause":"over_window"}))
    );
    assert_eq!(f.sessions_written(), before);
    let status = f
        .call(&owner(), "run.status", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    let result = f
        .call(&owner(), "run.result", json!({"run_id":first["run_id"]}))
        .await
        .unwrap();
    assert_eq!(status["state"], "context_ceiling");
    assert_eq!(result["state"], "context_ceiling");
    assert_eq!(status["context_ceiling"], result["context_ceiling"]);
    assert!(status.get("error").is_none());
    assert!(result.get("error").is_none());
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert_eq!(head["last_run_state"]["state"], "context_ceiling");
}

#[tokio::test]
async fn tool_calls_preserve_host_args_outcomes_sizes_and_opaque_paging() {
    let mut f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let args =
        json!({"nested":{"text":"§9§ untouched","items":[1,true,null]},"long":"x".repeat(1024)});
    let row = json!({"info":{"id":"tools", "role":"assistant", "parentID":parent,"finish":"stop","time":{"created":7,"completed":8}},"parts":[
        {"id":"p1","type":"tool","callID":"same","tool":"read","state":{"status":"completed","input":args,"output":"é"}},
        {"id":"p2","type":"tool","callID":"same","tool":"write","state":{"status":"error","input":{"x":2},"error":"failed"}}
    ]});
    f.host.push_raw(&row.to_string());
    let params = json!({"run_id":first["run_id"],"limit":1});
    let page = f
        .call(&owner(), "run.tool_calls", params.clone())
        .await
        .unwrap();
    assert_eq!(page["calls"].as_array().unwrap().len(), 1);
    assert_eq!(page["calls"][0]["args"], args);
    assert_eq!(page["calls"][0]["name"], "read");
    assert_eq!(page["calls"][0]["outcome"], "succeeded");
    assert_eq!(page["calls"][0]["result_bytes"], 4);
    assert_eq!(page["calls"][0]["ordinal"], 2);
    f.restart();
    let next = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"], "after":page["next"]}),
        )
        .await
        .unwrap();
    assert_eq!(next["calls"][0]["tool_call_id"], "same");
    assert_eq!(next["calls"][0]["name"], "write");
    assert_eq!(next["calls"][0]["outcome"], "failed");
    assert_eq!(next["calls"][0]["result_bytes"], 8);
    assert!(next.get("next").is_none());
    for (member, value) in [
        ("after", json!("invented")),
        ("limit", json!(0)),
        ("unknown", json!(1)),
    ] {
        let mut p = json!({"run_id":first["run_id"]});
        p[member] = value;
        let error = f.call(&owner(), "run.tool_calls", p).await.unwrap_err();
        assert_eq!(error.detail.unwrap()["field"], member);
    }
    assert_eq!(
        f.call(&owner(), "run.tool_calls", json!({"run_id":"unknown"}))
            .await
            .unwrap_err()
            .code,
        "unknown_run"
    );
}

#[tokio::test]
async fn tool_call_frame_overflow_is_refused_without_truncating_args() {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let row = json!({"info":{"id":"huge", "role":"assistant","parentID":parent,"time":{"completed":1}},"parts":[{"type":"tool","callID":"big","tool":"read","state":{"status":"completed","input":{"large":"x".repeat(4_194_304)},"output":"ok"}}]});
    f.host.push_raw(&row.to_string());
    let error = f
        .call(
            &owner(),
            "run.tool_calls",
            json!({"run_id":first["run_id"]}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "reply_too_large");
    assert_eq!(error.detail.unwrap()["subject"]["kind"], "tool_call");
}

#[tokio::test]
async fn reads_freeze_finished_entries_and_change_lineage_on_host_edits() {
    let mut f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.host.push_raw(&json!({"info":{"id":"streaming","role":"assistant","time":{"created":9}},"parts":[{"type":"text","text":"partial"}]}).to_string());
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(page["messages"].as_array().unwrap().len(), 1);
    assert!(page["messages"][0]["written_at"].is_u64());
    assert!(page["messages"][0].get("origin").is_none());
    let id = f.host.only();
    {
        let mut hosts = f.host.sessions.lock().unwrap();
        let s = hosts.get_mut(&id).unwrap();
        let mut row: Value = serde_json::from_str(&s.rows[1]).unwrap();
        row["info"]["time"]["completed"] = json!(10);
        row["parts"][0]["text"] = json!("finished");
        s.rows[1] = row.to_string();
    }
    let finished = f.call(&owner(), "session.read", json!({})).await.unwrap();
    assert_eq!(
        finished["messages"][1]["message"]["parts"][0]["text"],
        "finished"
    );
    f.restart();
    assert_eq!(
        f.call(&owner(), "session.read", json!({})).await.unwrap()["messages"],
        finished["messages"]
    );
    {
        let mut hosts = f.host.sessions.lock().unwrap();
        let s = hosts.get_mut(&id).unwrap();
        let mut row: Value = serde_json::from_str(&s.rows[1]).unwrap();
        row["parts"][0]["text"] = json!("edited");
        s.rows[1] = row.to_string();
    }
    let error = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal": 0, "history_version": finished["history_version"]}),
        )
        .await
        .unwrap_err();
    assert_eq!(error.code, "history_changed");
}

#[tokio::test]
async fn malformed_tag_rendering_and_senders_are_refused() {
    // `render_tags: true` is accepted on any session now that the runner declares
    // `tags`; only a non-boolean is refused.
    let f = fixture();
    for (member, value, field) in [
        ("render_tags", json!("yes"), "plan.render_tags"),
        (
            "senders",
            json!([{"module":"x"},{"module":"x"}]),
            "plan.senders",
        ),
    ] {
        let mut plan = worker_plan();
        plan[member] = value;
        let mut p = send("hello", "first");
        p["plan"] = plan;
        let error = f.call(&owner(), "session.send", p).await.unwrap_err();
        assert_eq!(error.detail.unwrap()["field"], field);
        assert_eq!(f.sessions_written(), 0);
    }
}

#[tokio::test]
async fn template_tag_slots_on_a_session_without_tags_are_part_gone() {
    // A session whose plan does not render tags shows no part a number, so a part_tag
    // slot names a part its next request does not show: `template_part_gone`.
    let f = fixture();
    let template = json!({"id":"tag", "text":"See {tag}", "slots":{"tag":{"type":"part_tag"}}});
    let typed: Template = serde_json::from_value(template.clone()).unwrap();
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module":"magic-context","templates":[template]}]);
    let mut first = send("hello", "first");
    first["plan"] = plan;
    f.call(&owner(), "session.send", first).await.unwrap();
    let before = f.sessions_written();
    let error = f.call(&binding_as("magic-context"), "session.send", json!({"send_id":"tag", "delivery":["steer"], "template":{"id":"tag","digest":template_digest(&typed),"slots":{"tag":{"mid":"msg_1","part":"0"}}}})).await.unwrap_err();
    assert_eq!(error.code, errors::TEMPLATE_PART_GONE);
    assert_eq!(error.detail.unwrap(), json!({"slot": "tag"}));
    assert_eq!(f.sessions_written(), before);
}

/// A head is started with its plan by `harness.host_start`, and `session.adopt` then
/// confirms exactly that plan: host start writes no message and starts no run, an exact
/// repeat replays, and adopt refuses any other plan.
#[tokio::test]
async fn host_start_applies_the_plan_and_adopt_confirms_only_that_plan() {
    let f = fixture();
    let description = describe();
    assert!(description["capabilities"]
        .as_array()
        .unwrap()
        .contains(&json!("adopt")));
    let adopt = |plan: Value| json!({"send_id":"adopt", "plan":plan});
    // Before host start there is no applied plan to confirm.
    let error = f
        .call(&owner(), "session.adopt", adopt(worker_plan()))
        .await
        .unwrap_err();
    assert_eq!(error.code, "plan_drift");
    let start = json!({"send_id":"start", "plan":worker_plan(),
        "model":{"provider":"anthropic","model":"claude-opus-5-5"}});
    let started = f
        .call(&owner(), HOST_START_EXTENSION, start.clone())
        .await
        .unwrap();
    assert_eq!(started["started"], true);
    let written = f.sessions_written();
    assert_eq!(
        f.call(&owner(), HOST_START_EXTENSION, start.clone())
            .await
            .unwrap(),
        started
    );
    assert_eq!(f.sessions_written(), written);
    let mut changed = start.clone();
    changed["model"]["model"] = json!("claude-sonnet-5-5");
    let reused = f
        .call(&owner(), HOST_START_EXTENSION, changed)
        .await
        .unwrap_err();
    assert_eq!(reused.code, "send_id_reuse");
    let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
    assert!(
        head.get("last_ordinal").is_none(),
        "host start wrote a message"
    );
    let adopted = f
        .call(&owner(), "session.adopt", adopt(worker_plan()))
        .await
        .unwrap();
    assert_eq!(adopted["owner_bound"], true);
    assert_eq!(
        adopted["applied_plan_digest"],
        started["applied_plan_digest"]
    );
    let mut other = worker_plan();
    other["render_tags"] = json!(!other["render_tags"].as_bool().unwrap_or(false));
    let drift = f
        .call(
            &owner(),
            "session.adopt",
            json!({"send_id":"adopt-other", "plan":other}),
        )
        .await
        .unwrap_err();
    assert_eq!(drift.code, "plan_drift");
}

/// Host start runs outside the role, so a host-started head has no recorded owner for
/// adopt: another caller's adopt with a plan other than the applied one
/// is refused `plan_drift` and binds nothing, the first adoption with the applied plan
/// records its caller as the owner, and from then on any other caller is refused
/// `scope_owner_mismatch`.
#[tokio::test]
async fn a_host_started_head_is_owned_by_its_first_adoption() {
    let f = fixture();
    let start = json!({"send_id":"start", "plan":worker_plan(),
        "model":{"provider":"anthropic","model":"claude-opus-5-5"}});
    f.call(&owner(), HOST_START_EXTENSION, start).await.unwrap();
    let mut other = worker_plan();
    other["render_tags"] = json!(!other["render_tags"].as_bool().unwrap_or(false));
    let drift = f
        .call(
            &binding_as("aft"),
            "session.adopt",
            json!({"send_id":"stranger-drift", "plan":other}),
        )
        .await
        .unwrap_err();
    assert_eq!(drift.code, "plan_drift", "{drift:?}");
    // The refused caller was not bound: the owner's adoption goes through.
    let adopted = f
        .call(
            &owner(),
            "session.adopt",
            json!({"send_id":"adopt", "plan":worker_plan()}),
        )
        .await
        .unwrap();
    assert_eq!(adopted["owner_bound"], true);
    let refused = f
        .call(
            &binding_as("aft"),
            "session.adopt",
            json!({"send_id":"stranger-same", "plan":worker_plan()}),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, errors::SCOPE_OWNER_MISMATCH, "{refused:?}");
    let session = f
        .runner
        .session(&owner().session_ref().unwrap())
        .unwrap()
        .unwrap();
    assert!(!session.awaiting_adopt);
}

/// A turn the person types in their own app on a head is a run (llm-runner, `adopt`):
/// it gets a run id but no send, starts on `session.subscribe` and ends when OpenCode's
/// loop stops, with the person's message and the reply both attributed to it.
#[tokio::test]
async fn a_turn_typed_on_a_head_is_a_run_without_a_send() {
    let f = fixture();
    let start = json!({"send_id":"start", "plan":worker_plan(),
        "model":{"provider":"anthropic","model":"claude-opus-5-5"}});
    f.call(&owner(), HOST_START_EXTENSION, start).await.unwrap();
    f.call(
        &owner(),
        "session.adopt",
        json!({"send_id":"adopt", "plan":worker_plan()}),
    )
    .await
    .unwrap();
    // Typed after the head started: the fixture's clock reads 1,000,000 ms.
    f.host.push_raw(
        &json!({"info":{"id":"msg_typed","role":"user","time":{"created":1_000_010}},
        "parts":[{"id":"prt_typed","type":"text","text":"typed by the person"}]})
        .to_string(),
    );
    f.host.push_raw(
        &json!({"info":{"id":"msg_reply","role":"assistant","parentID":"msg_typed",
        "finish":"stop","time":{"created":1_000_011,"completed":1_000_012}},
        "parts":[{"id":"prt_reply","type":"text","text":"answer"}]})
        .to_string(),
    );
    f.observe(&owner().session_ref().unwrap()).await;
    let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
    let messages = page["messages"].as_array().unwrap();
    let typed = messages.iter().find(|m| m["mid"] == "msg_typed").unwrap();
    let reply = messages.iter().find(|m| m["mid"] == "msg_reply").unwrap();
    let run = typed["run"]["run_id"]
        .as_str()
        .expect("the typed turn is a run");
    assert_eq!(reply["run"]["run_id"], run, "{page}");
    let mut stream = f
        .runner
        .subscribe(&owner(), &json!({"from": "start"}))
        .await
        .unwrap();
    let events = f.runner.poll(&mut stream).unwrap();
    let started = events
        .iter()
        .find(|e| e["runner_event"] == "run_started" && e["run_id"] == run)
        .unwrap_or_else(|| panic!("no run_started for {run} in {events:?}"));
    assert!(started.get("send_id").is_none(), "{started}");
    f.observe(&owner().session_ref().unwrap()).await;
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(result["state"], "completed", "{result}");
}

/// Typed turns that reach the runner together are runs as OpenCode's loop ran them: a
/// turn typed after the previous answer completed starts its own run, and a turn typed
/// while that answer was still running joins it.
#[tokio::test]
async fn typed_turns_in_one_batch_split_where_the_loop_ended() {
    for (second_typed_at, separate) in [(20, true), (12, false)] {
        let f = fixture();
        let start = json!({"send_id":"start", "plan":worker_plan(),
            "model":{"provider":"anthropic","model":"claude-opus-5-5"}});
        f.call(&owner(), HOST_START_EXTENSION, start).await.unwrap();
        f.call(
            &owner(),
            "session.adopt",
            json!({"send_id":"adopt", "plan":worker_plan()}),
        )
        .await
        .unwrap();
        // Times count from the head's start: the fixture's clock reads 1,000,000 ms, and
        // a message the host made before then is history, no person's turn.
        let started = 1_000_000;
        let user = |id: &str, at: i64| {
            json!({"info":{"id":id,"role":"user","time":{"created":started + at}},
                "parts":[{"id":format!("prt_{id}"),"type":"text","text":id}]})
            .to_string()
        };
        // Each answer takes 5 ms, so the first completes at 16: a turn typed at 12 was
        // typed while it ran, one typed at 20 after it completed.
        let answer = |id: &str, parent: &str, at: i64| {
            json!({"info":{"id":id,"role":"assistant","parentID":parent,"finish":"stop",
                "time":{"created":started + at,"completed":started + at + 5}},
                "parts":[{"id":format!("prt_{id}"),"type":"text","text":"answer"}]})
            .to_string()
        };
        f.host.push_raw(&user("msg_first", 10));
        f.host.push_raw(&answer("msg_first_reply", "msg_first", 11));
        f.host.push_raw(&user("msg_second", second_typed_at));
        f.host.push_raw(&answer(
            "msg_second_reply",
            "msg_second",
            second_typed_at + 2,
        ));
        f.observe(&owner().session_ref().unwrap()).await;
        let page = f.call(&owner(), "session.read", json!({})).await.unwrap();
        let run = |mid: &str| {
            page["messages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|m| m["mid"] == mid)
                .unwrap_or_else(|| panic!("no {mid}: {page}"))["run"]["run_id"]
                .clone()
        };
        assert_eq!(run("msg_first_reply"), run("msg_first"), "{page}");
        assert_eq!(run("msg_second_reply"), run("msg_second"), "{page}");
        assert_eq!(
            run("msg_second") != run("msg_first"),
            separate,
            "second typed at {second_typed_at}: {page}"
        );
    }
}

#[tokio::test]
async fn undeclared_role_methods_get_named_role_refusals() {
    let f = fixture();
    for method in UNSERVED_OPS {
        assert!(serves(method, Some(&json!({}))), "{method}");
        let error = f.call(&owner(), method, json!({})).await.unwrap_err();
        assert_eq!(error.code, "invalid_params", "{method}");
        assert_eq!(error.detail.unwrap()["field"], "method", "{method}");
        assert_eq!(f.sessions_written(), 0);
    }
}

/// An OpenCode assistant row answering `parent` whose tool call carries `1e15` `count`
/// times. A read serves the row's bytes as stored, while the reply envelope encodes the
/// answer again and spells each number out in full (`1000000000000000.0`), so the
/// wrapped reply is almost four times the size of the answer it wraps.
fn spelled_out_row(id: &str, parent: &Value, count: usize) -> String {
    format!(
        r#"{{"info":{{"id":"{id}","role":"assistant","parentID":{parent},"time":{{"created":2,"completed":3}}}},"parts":[{{"type":"tool","callID":"{id}_call","tool":"read","state":{{"status":"completed","input":{{"n":[{}]}},"output":"ok"}}}}]}}"#,
        vec!["1e15"; count].join(",")
    )
}

/// One `session.read` answer as the runner encodes it, before the reply envelope.
async fn read_text(f: &Fixture, params: Value) -> String {
    f.observe(&owner().session_ref().unwrap()).await;
    let body = json!({"method": "session.read", "params": params}).to_string();
    f.runner.dispatch(&owner(), body.as_bytes()).await.unwrap()
}

/// A read page is sized by the reply the frame carries, not by the answer before it is
/// wrapped: two entries whose answers fit one frame together, but whose wrapped reply
/// does not, are served one page each instead of as one over-frame reply.
#[tokio::test]
async fn a_read_page_that_fits_only_unwrapped_drops_its_last_entry() {
    use super::super::read::{FRAME_HEADER, FRAME_LIMIT};
    let f = fixture();
    f.call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    f.host.push_raw(&spelled_out_row("big_a", &parent, 40_000));
    f.host.push_raw(&spelled_out_row("big_b", &parent, 200_000));
    f.observe(&owner().session_ref().unwrap()).await;
    // This frame-budget fixture needs a valid, non-canonical persisted number
    // spelling. Normal v4 JSON ingestion canonicalizes numbers before storage.
    for (mid, count) in [("big_a", 40_000), ("big_b", 200_000)] {
        let raw = spelled_out_row(mid, &parent, count);
        f.store
            .with_conn(|conn| {
                conn.execute(
                    "UPDATE harness_runner_entry SET raw=?2,raw_bytes=?3 WHERE mid=?1",
                    rusqlite::params![mid, raw, raw.len()],
                )
            })
            .unwrap();
    }
    let framed =
        |answer: &str| crate::wire::runner_reply_body(answer).unwrap().len() as u64 + FRAME_HEADER;
    let max = 3 * 1024 * 1024;
    let a = read_text(&f, json!({"from_ordinal": 2, "limit": 1, "max_bytes": max})).await;
    let b = read_text(&f, json!({"from_ordinal": 3, "limit": 1, "max_bytes": max})).await;
    let mid =
        |text: &str| serde_json::from_str::<Value>(text).unwrap()["messages"][0]["mid"].clone();
    assert_eq!((mid(&a), mid(&b)), (json!("big_a"), json!("big_b")));
    // Both answers together fit the frame as the runner encodes them, so a budget
    // measured before wrapping would serve them on one page; wrapped, they do not fit.
    assert!((a.len() + b.len()) as u64 + FRAME_HEADER < FRAME_LIMIT);
    assert!(framed(&a) + framed(&b) > FRAME_LIMIT + 1024);
    let both = read_text(&f, json!({"from_ordinal": 2, "limit": 2, "max_bytes": max})).await;
    assert!(framed(&both) <= FRAME_LIMIT);
    let page: Value = serde_json::from_str(&both).unwrap();
    assert_eq!(
        page["messages"].as_array().unwrap().len(),
        1,
        "the page did not shrink"
    );
    assert_eq!(page["messages"][0]["mid"], "big_a");
    assert_eq!(page["next_from_ordinal"], 3);
    // The dropped entry is served on the next page, alone, within the frame.
    assert!(framed(&b) <= FRAME_LIMIT);
}

/// `run.tool_calls` for a run whose only call carries an argument of `len` bytes: the
/// answer as the runner encodes it, before the reply envelope, or the refusal.
async fn tool_page(len: usize) -> Result<String, Refusal> {
    let f = fixture();
    let first = f
        .call(&owner(), "session.send", send("hello", "first"))
        .await
        .unwrap();
    let parent = f
        .host
        .session(|s| serde_json::from_str::<Value>(&s.rows[0]).unwrap()["info"]["id"].clone());
    let row = json!({"info":{"id":"huge", "role":"assistant","parentID":parent,"time":{"completed":1}},"parts":[{"type":"tool","callID":"big","tool":"read","state":{"status":"completed","input":{"large":"x".repeat(len)},"output":"ok"}}]});
    f.host.push_raw(&row.to_string());
    f.observe(&owner().session_ref().unwrap()).await;
    let body = json!({"method": "run.tool_calls", "params": {"run_id": first["run_id"]}});
    f.runner
        .dispatch(&owner(), body.to_string().as_bytes())
        .await
}

/// A tool-call page is sized by the reply the frame carries. A call whose page is a few
/// bytes under the frame as the runner encodes it, but over once the reply envelope
/// wraps it, is refused by name, never sent.
#[tokio::test]
async fn a_tool_call_page_that_fits_only_unwrapped_is_refused_by_name() {
    use super::super::read::{FRAME_HEADER, FRAME_LIMIT};
    // Measured here, independently of the runner's own sizing: a small page served,
    // as the runner encodes it and as the frame carries it. Each byte of the argument
    // is one byte of either, so the length that puts the framed reply 5 bytes over the
    // frame follows from it.
    let small = 1000;
    let answer = tool_page(small).await.unwrap();
    let wrapped = crate::wire::runner_reply_body(&answer).unwrap().len() as u64;
    let envelope = wrapped - answer.len() as u64;
    let len = small + (FRAME_LIMIT + 5 - FRAME_HEADER - wrapped) as usize;
    // Framed, 5 bytes over the frame; as the runner encodes it, `envelope` bytes fewer,
    // which is under the frame.
    assert!(FRAME_LIMIT + 5 - envelope <= FRAME_LIMIT, "{envelope}");
    let refusal = tool_page(len)
        .await
        .expect_err("an over-frame tool-call page was served");
    assert_eq!(refusal.code, "reply_too_large");
    let detail = refusal.detail.unwrap();
    assert_eq!(detail["subject"]["kind"], "tool_call");
    assert_eq!(detail["bytes"], FRAME_LIMIT + 5);
    // One byte shorter leaves the framed reply 4 bytes over, still refused; five bytes
    // shorter puts it exactly at the frame, and it is served.
    assert!(tool_page(len - 1).await.is_err());
    assert!(
        tool_page(len - 5).await.is_ok(),
        "a page exactly at the frame was refused"
    );
}

/// A sender the plan names with `interrupt` may cancel the session's running run, now
/// only. A sender without it, a stranger, and any other cancellation point from that
/// sender are refused `scope_owner_mismatch` (`run_cancel_by_interrupt`).
#[tokio::test]
async fn an_interrupt_granted_sender_may_cancel_the_run_now_only() {
    let f = fixture();
    let mut first = send("hello", "first");
    let mut plan = worker_plan();
    plan["senders"] = json!([{"module":"magic-context","interrupt":true}, {"module":"aft"}]);
    first["plan"] = plan;
    let run = f.call(&owner(), "session.send", first).await.unwrap()["run_id"].clone();
    for (who, at) in [
        ("aft", None),
        ("ck-stranger", None),
        ("magic-context", Some("step_boundary")),
    ] {
        let mut params = json!({"run_id": run});
        if let Some(at) = at {
            params["at"] = json!(at);
        }
        let refused = f
            .call(&binding_as(who), "run.cancel", params)
            .await
            .unwrap_err();
        assert_eq!(refused.code, "scope_owner_mismatch", "{who} {at:?}");
    }
    assert_eq!(
        f.call(
            &binding_as("magic-context"),
            "run.cancel",
            json!({"run_id": run, "at": "now"})
        )
        .await
        .unwrap(),
        "ack"
    );
    let result = f
        .call(&owner(), "run.result", json!({"run_id": run}))
        .await
        .unwrap();
    assert_eq!(result["state"], "cancelled");
}
