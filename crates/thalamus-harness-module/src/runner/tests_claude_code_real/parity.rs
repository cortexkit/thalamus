use super::*;
use crate::runner::test_providers::{attach_to_runner, Mc};
use crate::runner::tests_call_yield::{
    asked_to_hand_back, bash_call_key, finish, waiting_bash, with_urgent_owner, yielding,
};
use crate::runner::tests_held_calls::{self, Ends};

/// Record the actual reply or event body parsed by the referring module.
pub(super) fn sample(name: &str, body: &Value) {
    if let Some(dir) = std::env::var_os("THALAMUS_CLAUDE_GROUPS_RECORD_DIR") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join(format!("{name}.json")),
            format!("{}\n", serde_json::to_string_pretty(body).unwrap()),
        )
        .unwrap();
    }
}

fn require_test_support() {
    #[cfg(not(feature = "test-support"))]
    panic!("rerun with --features test-support");
}

pub(super) async fn next_event(
    rig: &Rig,
    subscription: &mut super::super::Subscription,
    kind: &str,
) -> Value {
    tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let frames = rig.runner.poll_later(subscription).await.unwrap();
            if let Some(frame) = frames
                .into_iter()
                .find(|frame| frame["event"]["type"] == kind)
            {
                return frame["event"].clone();
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("the subscription did not deliver {kind}"))
}

async fn display_read(rig: &Rig, binding: &super::super::Binding, with_facts: bool) -> Value {
    rig.call(
        binding,
        "session.read",
        json!({"from_ordinal": 1, "limit": 50, "include_display_facts": with_facts}),
    )
    .await
}

async fn raw_history(rig: &Rig, binding: &super::super::Binding) -> Value {
    rig.call(binding, "session.history", json!({"limit": 50}))
        .await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs --features test-support, Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_pre_user_runs_on_first_and_later_sends() {
    require_test_support();
    let rig = Rig::start("cc-pre-user").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-pre-user");
    let mc = Arc::new(Mc::default());
    let subscription = json!({"hook": "pre_user", "ops": ["prepend"],
        "on_unavailable": "refuse", "budget_ms": 1500});
    *mc.declaration.lock().unwrap() = Some(json!({"subscriptions": [subscription.clone()]}));
    *mc.hook_answer.lock().unwrap() = Some(json!({"answer": "ops", "ops": [
        {"op": "prepend", "block": 0, "text": "HOOKED: "}
    ]}));
    attach_to_runner(&rig.runner, &rig.store, &mc);
    let mut plan = plan();
    plan["step_transform_items"] = json!([{"provider": "magic-context", "params": {},
        "subscriptions": [subscription]}]);
    let first =
        json!({"prompt": "first prompt", "send_id": "first", "model": model(), "plan": plan});
    let second = json!({"prompt": "later prompt", "send_id": "second"});
    for send in [&first, &second] {
        let status = rig.turn(&binding, send.clone()).await;
        assert_eq!(status["state"], "completed", "{status}");
        rig.call(&binding, "session.send", send.clone()).await;
    }
    let hooks = mc.calls_to("transform.hook");
    assert_eq!(hooks.len(), 2, "{hooks:?}");
    for (hook, prompt) in hooks.iter().zip(["first prompt", "later prompt"]) {
        assert_eq!(hook["harness"], crate::runner::host::CLAUDE_CODE, "{hook}");
        assert_eq!(hook["session"], "cc-pre-user", "{hook}");
        assert_eq!(hook["params"]["blocks"], json!([prompt]), "{hook}");
        rig.wait_for_request(&format!("HOOKED: {prompt}")).await;
    }
    let read = display_read(&rig, &binding, true).await;
    for prompt in ["HOOKED: first prompt", "HOOKED: later prompt"] {
        assert!(read["messages"].to_string().contains(prompt), "{read}");
    }
    sample("pre-user-read", &read);
    let description = rig.call(&binding, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&description).unwrap();
    assert!(checked.serves_step_hooks(["pre_user", "pre_tool", "post_tool"]));
    for group in ["send_ids", "call_yield", "notice_yield"] {
        assert!(checked.declares(group), "{description}");
    }
    assert!(checked.declares("tool_versions"), "{description}");
    assert!(!checked.declares("refresh_relaunch"), "{description}");
    sample("role-describe", &description);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs --features test-support, Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_send_ids_name_the_sender_key_on_opted_in_reads_and_raw_history() {
    require_test_support();
    let rig = Rig::start("cc-send-ids").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-send-ids");
    let mut plan = plan();
    plan["senders"] = json!([{"module": "aft", "idle_start": true}]);
    let owner = rig
        .turn(
            &binding,
            json!({"prompt": "core keyed send", "send_id": "shared-key",
        "model": model(), "plan": plan}),
        )
        .await;
    assert_eq!(owner["state"], "completed", "{owner}");
    let send =
        json!({"prompt": "aft keyed send", "send_id": "shared-key", "delivery": ["idle_start"]});
    let sender = as_module(&binding, "aft");
    let run = rig.start_run(&sender, send).await;
    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    let facts = display_read(&rig, &binding, true).await;
    let plain = display_read(&rig, &binding, false).await;
    let raw = raw_history(&rig, &binding).await;
    for (prompt, sender) in [
        ("core keyed send", "prefrontal-core"),
        ("aft keyed send", "aft"),
    ] {
        let row = |page: &Value| {
            entries(page)
                .into_iter()
                .find(|row| row["role"] == "user" && row["message"].to_string().contains(prompt))
                .unwrap_or_else(|| panic!("no entry holds {prompt}: {page}"))
        };
        let plain = row(&plain);
        assert!(
            plain.get("send_id").is_none() && plain.get("sender").is_none(),
            "{plain}"
        );
        for page in [&facts, &raw] {
            let served = row(page);
            assert_eq!(served["sender"], sender, "{served}");
            assert_eq!(served["send_id"], "shared-key", "{served}");
            assert_eq!(served["message"], plain["message"], "{served}");
        }
    }
    for page in [&facts, &raw] {
        assert!(
            entries(page)
                .iter()
                .filter(|row| row["role"] != "user")
                .all(|row| row.get("send_id").is_none()),
            "{page}"
        );
    }
    sample("send-ids-read", &facts);
    sample("send-ids-raw-history", &raw);
}

async fn yield_waiting_call(urgent: bool) {
    require_test_support();
    let (label, reason, prompt) = if urgent {
        (
            "cc-notice-yield",
            "urgent_notice",
            "URGENT: use the new checkpoint",
        )
    } else {
        (
            "cc-call-yield",
            "person_message",
            "PERSON: use the new checkpoint",
        )
    };
    let rig = Rig::start_with(label, None, &json!({"cc-waiting-tool": [
        {"text": "Waiting for the tool.", "tools": [{"name": "mcp__thalamus__bash", "input": {"command": "true"}}]},
        {"text": "The tool handed its work back."}
    ]})).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding(label);
    rig.provider
        .modules
        .lock()
        .unwrap()
        .insert("aft".to_owned());
    let gate = waiting_bash(&rig.provider);
    let mut plan = yielding(crate::runner::tests_opencode2_real::plan(&[
        "aft",
        "prefrontal-core",
    ]));
    if urgent {
        plan = with_urgent_owner(plan, "prefrontal-core");
    }
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-waiting-tool]] hand back this call",
        "send_id": "tool-turn", "model": model(), "plan": plan}),
        )
        .await;
    let key = bash_call_key(&rig.provider).await;
    let mut subscription = rig.runner.subscribe(&binding, &json!({})).await.unwrap();
    let sender = if urgent {
        binding.clone()
    } else {
        as_module(&binding, "app")
    };
    let mut send = json!({"prompt": prompt, "send_id": "steer", "delivery": ["steer"]});
    if urgent {
        send["yield"] = json!(true);
        send["notice"] = json!(true);
    }
    let reply = rig.call(&sender, "session.send", send).await;
    sample(&format!("{label}-send"), &reply);
    asked_to_hand_back(&rig.provider, &key, reason, 5).await;
    {
        let requests = rig.provider.requests.lock().unwrap();
        let asks: Vec<_> = requests
            .iter()
            .filter(|(provider, body)| {
                provider == "aft"
                    && body["name"] == "tool.yield"
                    && body["arguments"]["call_key"] == key
            })
            .collect();
        assert_eq!(asks.len(), 1, "{asks:?}");
        sample(&format!("{label}-tool-yield-request"), &asks[0].1);
    }

    let status = settle(&rig.runner, &binding, &run, 120).await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(
        status["held_calls"].as_array().is_none_or(Vec::is_empty),
        "{status}"
    );
    let first_after_tool = rig.wait_for_request("HANDED_BACK_INTERIM").await;
    assert!(
        first_after_tool["messages"].to_string().contains(prompt),
        "{first_after_tool}"
    );
    assert!(
        !first_after_tool["messages"]
            .to_string()
            .contains("BASH_FINISHED"),
        "{first_after_tool}"
    );
    let receipt = rig
        .call(&sender, "session.send_status", json!({"send_id": "steer"}))
        .await;
    assert_eq!(receipt["delivered"]["as"], "step", "{receipt}");
    sample(&format!("{label}-send-status"), &receipt);
    sample(&format!("{label}-run-status"), &status);
    let tool_end = next_event(&rig, &mut subscription, "tool_finished").await;
    assert_eq!(tool_end["call_key"], key, "{tool_end}");
    assert_eq!(tool_end["outcome"], "ok", "{tool_end}");
    sample(&format!("{label}-tool-finished"), &tool_end);

    finish(&rig.provider, &key, "LATE_WORK_DONE");
    let with_notice = rig.wait_for_request("LATE_WORK_DONE").await;
    assert!(
        with_notice["messages"].to_string().contains(&key),
        "{with_notice}"
    );
    let late_key = format!("call_yield:{key}");
    let receipt = tokio::time::timeout(std::time::Duration::from_secs(15), async {
        loop {
            let receipt = rig
                .call(
                    &as_module(&binding, "aft"),
                    "session.send_status",
                    json!({"send_id": late_key}),
                )
                .await;
            if !receipt["delivered"].is_null() {
                break receipt;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await
    .expect("the late notice did not land");
    sample(&format!("{label}-late-send-status"), &receipt);
    let page = display_read(&rig, &binding, true).await;
    let notice = entries(&page)
        .into_iter()
        .find(|row| row["send_id"] == late_key)
        .unwrap_or_else(|| panic!("missing provider notice: {page}"));
    assert_eq!(notice["sender"], "aft", "{notice}");
    assert_eq!(notice["notice"], true, "{notice}");
    sample(&format!("{label}-late-read"), &page);
    gate.add_permits(1);
}

async fn held_call(ends: Ends) {
    require_test_support();
    let label = "cc-held-call";
    let rig = Rig::start_with(label, None, &json!({"cc-held-tool": [
        {"text": "Asking for the tool.", "tools": [{"name": "mcp__thalamus__bash", "input": {"command": "true"}}]},
        {"text": "The tool answered."}
    ]})).await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding(label);
    tests_held_calls::hold_bash(&rig.provider);
    let plan = crate::runner::tests_opencode2_real::plan(&["aft", "prefrontal-core"]);
    let run = rig
        .start_run(
            &binding,
            json!({"prompt": "[[script:cc-held-tool]] use the tool", "send_id": "start",
                "model": model(), "plan": ends.plan(plan, "prefrontal-core")}),
        )
        .await;
    let key =
        tests_held_calls::until_held(&rig.provider, run.as_str().unwrap(), |method, params| {
            rig.call(&binding, method, params)
        })
        .await;
    if let Some((module, send)) = ends.message("prefrontal-core") {
        rig.call(&as_module(&binding, module), "session.send", send)
            .await;
    }
    tests_held_calls::answer(&rig.provider, &key, ends);
    let status = settle(&rig.runner, &binding, &run, 120).await;
    let requests: Vec<String> = rig
        .requests()
        .iter()
        .map(|request| request["messages"].to_string())
        .collect();
    tests_held_calls::check_continued(&rig.provider, &key, &status, &requests, ends);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs --features test-support, Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_a_held_call_waits_for_its_late_answer() {
    held_call(Ends::Answer).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs --features test-support, Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_a_message_lets_a_held_call_go() {
    held_call(Ends::Person).await;
    held_call(Ends::Urgent).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs --features test-support, Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_call_yield_hands_back_a_waiting_mcp_call_for_a_persons_steer() {
    yield_waiting_call(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs --features test-support, Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3"]
async fn real_claude_code_notice_yield_hands_back_a_waiting_mcp_call_for_an_urgent_notice() {
    yield_waiting_call(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.330 in THALAMUS_CLAUDE_CODE_BIN and python3; also run with --features test-support"]
async fn real_claude_code_required_refresh_relaunches_only_its_session_without_rewriting_history() {
    use crate::claude_code::host::{DeliverPause, RELAUNCH_PAUSES};

    let rig = Rig::start("cc-required-refresh").await;
    let _gateway = rig.through_gateway().await;
    let binding = rig.binding("cc-relaunch-changed");
    let other = rig.binding("cc-relaunch-other");
    for session in [&binding, &other] {
        let status = rig
            .turn(
                session,
                json!({"prompt": "keep this turn", "send_id": "first",
            "model": model(), "plan": plan()}),
            )
            .await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let reference = binding.session_ref().unwrap();
    let other_ref = other.session_ref().unwrap();
    let starts = rig.host.process_starts(&reference);
    let other_starts = rig.host.process_starts(&other_ref);
    let history_before = raw_history(&rig, &binding).await;
    let other_before = raw_history(&rig, &other).await;
    let refresh = rig
        .call(
            &binding,
            "session.refresh",
            json!({"policy": "immediately",
        "generation": 1, "required": true, "plan": rendering::changed_plan(&["echo", "shout"])}),
        )
        .await;
    assert_eq!(refresh["accepted_generation"], 1, "{refresh}");
    assert_eq!(
        rig.host.process_starts(&reference),
        starts,
        "refresh restarted before the next run"
    );
    assert_eq!(raw_history(&rig, &binding).await, history_before);
    let pause = Arc::new(DeliverPause {
        reached: tokio::sync::Semaphore::new(0),
        go: tokio::sync::Semaphore::new(0),
    });
    RELAUNCH_PAUSES
        .lock()
        .unwrap()
        .insert(reference.clone(), pause.clone());
    let next = rig.turn(
        &binding,
        json!({"prompt": "use the new tools", "send_id": "second"}),
    );
    tokio::pin!(next);
    tokio::select! {
        status = &mut next => panic!("the next run ended without relaunching: {status}"),
        reached = tokio::time::timeout(std::time::Duration::from_secs(15), pause.reached.acquire()) => {
            reached.expect("the relaunch did not start").unwrap().forget();
        }
    }
    let competing = rig.turn(
        &binding,
        json!({"prompt": "competing send uses new tools", "send_id": "third"}),
    );
    tokio::pin!(competing);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(250), &mut competing)
            .await
            .is_err(),
        "the competing send got past the relaunch"
    );
    let mid = tokio::time::timeout(
        std::time::Duration::from_secs(5),
        raw_history(&rig, &binding),
    )
    .await
    .expect("a read waited for the host to relaunch");
    assert_eq!(entries(&mid), entries(&history_before));
    pause.go.add_permits(1);
    let (status, competing_status) = tokio::join!(next, competing);
    assert_eq!(status["state"], "completed", "{status}");
    assert_eq!(competing_status["state"], "completed", "{competing_status}");
    assert_eq!(
        rig.host.process_starts(&reference),
        starts + 1,
        "required refresh did not relaunch the session's process exactly once"
    );
    assert_eq!(
        rig.host.process_starts(&other_ref),
        other_starts,
        "the other session was relaunched"
    );
    assert_eq!(raw_history(&rig, &other).await, other_before);
    let history_after = raw_history(&rig, &binding).await;
    assert_eq!(
        history_after["history_version"],
        history_before["history_version"]
    );
    let before = entries(&history_before);
    let after = entries(&history_after);
    assert!(after.len() > before.len());
    assert_eq!(
        &after[..before.len()],
        before.as_slice(),
        "the old history bytes or ordinals changed"
    );
    let request = rig.wait_for_request("use the new tools").await;
    assert!(
        rendering::tool_names(&request).contains(&"shout".to_owned()),
        "{request}"
    );
    let request = rig.wait_for_request("competing send uses new tools").await;
    assert!(
        rendering::tool_names(&request).contains(&"shout".to_owned()),
        "{request}"
    );
    let baseline = rig.call(&binding, "session.baseline", json!({})).await;
    assert_eq!(baseline["baseline"]["applied_generation"], 1, "{baseline}");
    assert!(baseline["baseline"].get("pending").is_none(), "{baseline}");
    sample("refresh-reply", &refresh);
    sample("refresh-baseline-applied", &baseline);
    sample("refresh-history-before", &history_before);
    sample("refresh-history-after", &history_after);
}

/// Messages that wait in line start one after the other, each as soon as the turn before it
/// is over. Every run ends as completed with its own answer: the start of the next one is
/// never taken for the end of a run whose answer the runner hasn't read yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs Claude Code 2.1.332 in THALAMUS_CLAUDE_CODE_BIN and python3; loopback stand-in model"]
async fn real_claude_code_a_waiting_message_never_cuts_the_run_before_it() {
    const MESSAGES: usize = 12;
    let rig = Rig::start("real-claude-code-waiting-messages").await;
    let routed = rig.route_through_gateway().await;
    routed.answer((0..MESSAGES).map(|n| {
        let mut reply = text_reply(&format!("Answer {n}."));
        reply.body = String::from_utf8(reply.body)
            .unwrap()
            .replace("msg_routed", &format!("msg_waiting_{n}"))
            .into_bytes();
        reply
    }));
    let binding = rig.binding("cc-waiting-messages");
    for n in 0..MESSAGES {
        let mut send = json!({"prompt": format!("question {n}"), "send_id": format!("wait-{n}"),
            "model": model(), "delivery": ["idle_start"]});
        if n == 0 {
            send["plan"] = plan();
        }
        rig.call(&binding, "session.send", send).await;
    }
    let mut ended = Vec::new();
    for n in 0..MESSAGES {
        let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(120);
        let run = loop {
            let send = rig
                .call(
                    &binding,
                    "send.status",
                    json!({"send_id": format!("wait-{n}")}),
                )
                .await;
            if send["run_id"].is_string() {
                break send["run_id"].clone();
            }
            assert!(tokio::time::Instant::now() < deadline, "{send}");
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        };
        let status = settle(&rig.runner, &binding, &run, 120).await;
        let result = rig
            .call(&binding, "run.result", json!({"run_id": run}))
            .await;
        ended.push(json!([
            n,
            status["state"],
            status["reason"],
            result["final_message"]["text"]
        ]));
    }
    let wanted: Vec<Value> = (0..MESSAGES)
        .map(|n| json!([n, "completed", null, format!("Answer {n}.")]))
        .collect();
    assert_eq!(ended, wanted);
}
