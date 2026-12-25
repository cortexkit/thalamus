//! Antigravity declares `call_identity` (llm-runner §9.16): each plan call is served with
//! its conversation-scoped key, the exact version of the tool definition used for the
//! call, and the times the module's MCP lane recorded when it dispatched the call and when the
//! provider answered it, on every surface a reader takes a call from: `session.read`'s
//! opt-in tool times, the display rows of `session.history`, and the live `tool_started`
//! and `tool_finished` events. None of these facts enters a stored step, a served body,
//! a digest or a request the gateway forwards.
use super::*;

const PROMPT: &str = "ANTIGRAVITY_READER_SAMPLE: Please echo the sample text.";

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_two_conversations_with_the_same_model_call_id() {
    let rig = Rig::new();
    let module = rig.start().await;
    let mut keys = std::collections::BTreeSet::new();
    let mut before = Vec::new();
    for (n, fixed) in [false, false, true, true].into_iter().enumerate() {
        let mut b = rig.binding();
        b.identity = BindIdentity::new(HARNESS, format!("independent-{n}"));
        let prompt = if fixed {
            format!("{PROMPT} FIXED_ID")
        } else {
            PROMPT.to_string()
        };
        let run = module.start_run(&b, "first", &prompt).await;
        let state = settle(&module.runner, &b, &run, 45).await;
        assert_eq!(state["state"], "completed", "{state}");
        let all = module
            .call(&b, "session.read", json!({"include_display_facts":true}))
            .await;
        let calls: Vec<_> = all["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|m| m["tool_times"].as_array().into_iter().flatten())
            .collect();
        assert_eq!(calls.len(), 1);
        let c = calls[0];
        assert!(c["schema_pin"].is_string());
        let raw = c["tool_call_id"].as_str().unwrap();
        let key = c["call_key"].as_str().unwrap();
        assert!(key.ends_with(&format!("/{raw}")));
        if fixed {
            assert_eq!(raw, "call_1234567890123456789");
        }
        assert!(
            keys.insert(key.to_owned()),
            "one producer minted a repeated identity"
        );
        before.push((b, c.clone()));
    }
    module.stop().await;
    assert_eq!(keys.len(), 4, "one producer minted a repeated identity");
    let restarted = rig.start().await;
    restarted.runner.background_recovery().await;
    for (binding, expected) in before {
        let all = restarted
            .call(
                &binding,
                "session.read",
                json!({"include_display_facts":true}),
            )
            .await;
        let times: Vec<_> = all["messages"]
            .as_array()
            .unwrap()
            .iter()
            .flat_map(|m| m["tool_times"].as_array().into_iter().flatten())
            .collect();
        assert_eq!(times, [&expected]);
    }
    restarted.stop().await;
}

fn now_ms() -> u64 {
    u64::try_from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_millis(),
    )
    .unwrap()
}

/// Follow `subscription` until run `run` has finished, adding each frame to `frames`.
async fn follow_until_finished(
    module: &Module,
    subscription: &mut crate::runner::Subscription,
    frames: &mut Vec<Value>,
    run: &Value,
) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(45);
    while !frames
        .iter()
        .any(|frame| frame["event"]["type"] == "run_finished" && frame["event"]["run_id"] == *run)
    {
        let polled = module
            .runner
            .poll_later(subscription)
            .await
            .unwrap_or_else(|error| panic!("the subscription ended: {error:?}: {frames:#?}"));
        frames.extend(polled);
        assert!(
            !frames
                .iter()
                .any(|frame| frame["event"]["type"] == "display_gap"),
            "the subscription lost its place: {frames:#?}"
        );
        assert!(
            tokio::time::Instant::now() < deadline,
            "{run} never ended: {frames:#?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The tool control frames in `frames`, in the order they were served.
fn tool_frames(frames: &[Value]) -> Vec<Value> {
    frames
        .iter()
        .filter(|frame| {
            matches!(
                frame["event"]["type"].as_str(),
                Some("tool_started" | "tool_finished")
            )
        })
        .cloned()
        .collect()
}

/// One turn calls the plan's `echo`, which the provider answers; the next turn calls it
/// again, and the provider fails it. Both calls are read back through `session.read`
/// with display facts, display history and the live events of a subscription that
/// followed both turns, then through a replay from the start.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, a pinned Antigravity in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_serves_each_calls_identity_and_times() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    let began = now_ms();

    let first = module.start_run(&binding, "completed", PROMPT).await;
    let mut subscription = module
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames = Vec::new();
    follow_until_finished(&module, &mut subscription, &mut frames, &first).await;
    let status = settle(&module.runner, &binding, &first, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    let first_turn_requests = rig.requests().len();
    rig.provider.tool_replies.lock().unwrap().insert(
        ("prefrontal-core".into(), "echo".into()),
        json!({"content": [{"type": "text", "text": "ECHO_FAILED"}], "isError": true}),
    );
    let second = module.start_run(&binding, "failed", PROMPT).await;
    follow_until_finished(&module, &mut subscription, &mut frames, &second).await;
    let status = settle(&module.runner, &binding, &second, 45).await;
    assert_eq!(status["state"], "completed", "{status}");
    let ended = now_ms();
    drop(subscription);

    let reference = binding.session_ref().unwrap();
    let before = module.runner.session(&reference).unwrap().unwrap();
    let describe = module.call(&binding, "role.describe", json!({})).await;
    let checked = cortexkit_role_llm_runner::describe::check_describe(&describe).unwrap();
    assert!(checked.declares("call_identity"), "{describe}");
    let read = module.call(&binding, "session.read", json!({})).await;
    let facts = module
        .call(
            &binding,
            "session.read",
            json!({"include_display_facts": true}),
        )
        .await;
    let display = module
        .call(&binding, "session.history", json!({"form": "display"}))
        .await;
    let after = module.runner.session(&reference).unwrap().unwrap();
    assert_eq!(after.history_version, before.history_version);

    // Every served body is the agent's own journal row, stored under the digest of that
    // row; the facts served beside a body leave it as it is.
    let session = module
        .host
        .session(&after.key, &after.host.clone().unwrap().id)
        .unwrap();
    let journal: std::collections::BTreeMap<String, Value> = session
        .journal
        .page(-1)
        .unwrap()
        .into_iter()
        .map(|(idx, row)| (history::mid(idx), row))
        .collect();
    drop(session);
    let rows = read["messages"].as_array().unwrap();
    let fact_rows = facts["messages"].as_array().unwrap();
    assert_eq!(rows.len(), journal.len(), "{read}");
    assert_eq!(fact_rows.len(), rows.len(), "{facts}");
    for (row, fact) in rows.iter().zip(fact_rows) {
        let mid = row["mid"].as_str().unwrap();
        assert_eq!(row["message"], journal[mid], "{mid}");
        assert_eq!(fact["mid"], row["mid"]);
        assert_eq!(
            serde_json::to_string(&fact["message"]).unwrap(),
            serde_json::to_string(&row["message"]).unwrap(),
            "{mid}"
        );
        let stored = module
            .runner
            .stored_entry_by_mid(&reference, mid)
            .unwrap()
            .unwrap();
        assert_eq!(
            stored.entry_digest,
            super::turns::digest(&journal[mid]),
            "{mid}"
        );
        assert!(row.get("tool_times").is_none(), "{row}");
    }

    // The two calls, each in the model step that made it, with the step holding its
    // result: the provider's answer, then its failure.
    let calls: Vec<(String, String)> = rows
        .iter()
        .flat_map(|row| {
            row["message"]["parts"]
                .as_array()
                .into_iter()
                .flatten()
                .filter_map(|part| part["functionCall"]["id"].as_str())
                .map(|id| (row["mid"].as_str().unwrap().to_owned(), id.to_owned()))
        })
        .collect();
    let [completed, failed] = calls.as_slice() else {
        panic!("expected one call in each turn: {read}");
    };
    let result_of = |id: &str| {
        rows.iter()
            .flat_map(|row| row["message"]["parts"].as_array().into_iter().flatten())
            .find(|part| part["functionResponse"]["id"] == id)
            .unwrap_or_else(|| panic!("no result for {id}: {read}"))["functionResponse"]["response"]
            .clone()
    };
    assert_eq!(result_of(&completed.1), json!({"output": "ECHO_RECOVERED"}));
    assert!(
        result_of(&failed.1)["error"]
            .as_str()
            .is_some_and(|error| error.contains("ECHO_FAILED")),
        "{read}"
    );

    let live = tool_frames(&frames);
    let mut pins = Vec::new();
    let mut keys = Vec::new();
    for ((mid, id), outcome) in [(completed, "ok"), (failed, "error")] {
        let key = format!("g:{}/{mid}/{id}", after.host.as_ref().unwrap().id.0);
        // session.read with display facts: the call's key, pin and both times.
        let fact = fact_rows.iter().find(|row| row["mid"] == *mid).unwrap();
        let [time] = fact["tool_times"].as_array().unwrap().as_slice() else {
            panic!("expected one tool time: {fact}");
        };
        assert_eq!(time["tool_call_id"], json!(id), "{time}");
        assert_eq!(time["call_key"], json!(key), "{time}");
        // The plan's name, as live frames and display rows name the call.
        assert_eq!(time["name"], "echo", "{time}");
        assert!(time.get("call_carrier").is_none(), "{time}");
        let pin = time["schema_pin"]
            .as_str()
            .filter(|pin| !pin.is_empty())
            .unwrap_or_else(|| panic!("no schema pin: {time}"));
        let started = time["started_at"].as_u64().expect("a start time");
        let finished = time["finished_at"].as_u64().expect("a finish time");
        // The times are the lane's own records of this test's calls, never another clock.
        assert!(
            began <= started && started <= finished && finished <= ended,
            "{began} {time} {ended}"
        );
        // The attribution beside the step names the same key.
        let row = rows.iter().find(|row| row["mid"] == *mid).unwrap();
        assert_eq!(row["tool_calls"][0]["call_key"], json!(key), "{row}");

        // The display row's call carries the same facts.
        let shown = display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["mid"] == *mid)
            .unwrap();
        let shown_call = shown["row"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["type"] == "tool_call")
            .unwrap();
        for field in [
            "tool_call_id",
            "call_key",
            "schema_pin",
            "started_at",
            "finished_at",
        ] {
            assert_eq!(shown_call[field], time[field], "{field}: {shown}");
        }

        // So do the live events: the start once the lane dispatched the call, the finish
        // once the step holding its result was stored.
        let event = |kind: &str| {
            let found: Vec<_> = live
                .iter()
                .map(|frame| &frame["event"])
                .filter(|event| event["type"] == kind && event["tool_call_id"] == *id)
                .collect();
            let [event] = found.as_slice() else {
                panic!("expected one {kind} for {id}: {live:#?}");
            };
            (*event).clone()
        };
        let start = event("tool_started");
        assert_eq!(start["mid"], json!(mid), "{start}");
        assert_eq!(start["call_key"], json!(key), "{start}");
        assert_eq!(start["schema_pin"], json!(pin), "{start}");
        assert_eq!(start["started_at"], json!(started), "{start}");
        assert_eq!(start["name"], "echo", "{start}");
        // A running call and its landed row read by the same name.
        assert_eq!(shown_call["name"], start["name"], "{shown}");
        let finish = event("tool_finished");
        assert_eq!(finish["mid"], json!(mid), "{finish}");
        assert_eq!(finish["call_key"], json!(key), "{finish}");
        assert_eq!(finish["schema_pin"], json!(pin), "{finish}");
        assert_eq!(finish["finished_at"], json!(finished), "{finish}");
        assert_eq!(finish["outcome"], outcome, "{finish}");
        pins.push(pin.to_owned());
        keys.push(key);
    }
    // Both calls ran against the same `echo` definition.
    assert_eq!(pins[0], pins[1]);

    // A replay from the start serves the same tool events.
    let mut replay = module
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut replayed = Vec::new();
    follow_until_finished(&module, &mut replay, &mut replayed, &second).await;
    let events = |frames: &[Value]| -> Vec<Value> {
        tool_frames(frames)
            .into_iter()
            .map(|frame| frame["event"].clone())
            .collect()
    };
    assert_eq!(events(&replayed), events(&frames));

    // No call fact reaches the agent's model: the gateway forwards each planner request
    // without them, and the next turn replays the first turn's call and result exactly
    // as the agent stored them for the model.
    for request in rig.requests() {
        let text = request.to_string();
        for fact in keys.iter().chain(&pins) {
            assert!(
                !text.contains(fact.as_str()),
                "{fact} reached the model: {text}"
            );
        }
        assert!(!text.contains("plan_tool"), "{text}");
    }
    let replay_parts: Vec<_> = planners_from(&rig, first_turn_requests)
        .first()
        .expect("the second turn's first planner request")["contents"]
        .as_array()
        .unwrap()
        .iter()
        .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
        .filter(|part| part.get("functionCall").is_some() || part.get("functionResponse").is_some())
        .cloned()
        .collect();
    assert_eq!(
        replay_parts,
        [
            json!({"functionCall":{"name":"mcp_thalamus_echo",
                "args":{"text":"sample text","toolSummary":"Echo text"}},
                "thoughtSignature":"YWd5U2lnRWNobw=="}),
            json!({"functionResponse":{"name":"mcp_thalamus_echo",
                "response":{"output":"ECHO_RECOVERED"}}}),
        ]
    );

    if let Some(dir) = std::env::var_os("THALAMUS_RECORD_ANTIGRAVITY_CALL_IDENTITY_V1") {
        let dir = PathBuf::from(dir);
        std::fs::create_dir(&dir).unwrap();
        for (name, body) in [
            ("role-describe.json", describe),
            ("session-read.json", facts),
            ("session-history.json", display),
            ("live-tool-frames.json", Value::Array(live)),
        ] {
            let text = serde_json::to_string_pretty(&body).unwrap();
            assert!(
                crate::runner::tests::private(&text).is_none(),
                "personal data in {name}"
            );
            std::fs::write(dir.join(name), text + "\n").unwrap();
        }
    }
    module.stop().await;
}

/// A reader sees each call by one name, whether it reads the running call's live start or
/// the stored step's display row: the plan's name for a plan tool, as every other host
/// names it, and the agent's own name for one of the agent's tools. Only those reader
/// projections are renamed: the served `gemini-steps` bodies, their digests and the
/// planner requests the gateway forwards keep the name the agent's model used.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs offline Linux, Antigravity 1.5.29 in THALAMUS_ANTIGRAVITY_BIN, module image and python3"]
async fn real_antigravity_names_each_call_alike_live_and_on_display() {
    let rig = Rig::new();
    let module = rig.start().await;
    let binding = rig.binding();
    // The agent first calls its own `manage_task`, which the hook denies, then the plan's
    // `echo`.
    let run = module
        .start_run(&binding, "tool-case", "ANTIGRAVITY_TOOL_CASE")
        .await;
    let mut subscription = module
        .runner
        .subscribe(&binding, &json!({"from": "start"}))
        .await
        .unwrap();
    let mut frames = Vec::new();
    follow_until_finished(&module, &mut subscription, &mut frames, &run).await;
    drop(subscription);
    let status = settle(&module.runner, &binding, &run, 45).await;
    assert_eq!(status["state"], "completed", "{status}");

    let reference = binding.session_ref().unwrap();
    let read = module.call(&binding, "session.read", json!({})).await;
    let display = module
        .call(&binding, "session.history", json!({"form": "display"}))
        .await;
    let stored = module.runner.session(&reference).unwrap().unwrap();
    let session = module
        .host
        .session(&stored.key, &stored.host.unwrap().id)
        .unwrap();
    let journal: std::collections::BTreeMap<String, Value> = session
        .journal
        .page(-1)
        .unwrap()
        .into_iter()
        .map(|(idx, row)| (history::mid(idx), row))
        .collect();
    drop(session);

    // Each served body is the agent's own step under its stored digest, naming each call
    // as the agent did.
    let rows = read["messages"].as_array().unwrap();
    let mut calls = Vec::new();
    for row in rows {
        let mid = row["mid"].as_str().unwrap();
        assert_eq!(row["message"], journal[mid], "{mid}");
        let entry = module
            .runner
            .stored_entry_by_mid(&reference, mid)
            .unwrap()
            .unwrap();
        assert_eq!(
            entry.entry_digest,
            super::turns::digest(&journal[mid]),
            "{mid}"
        );
        for part in row["message"]["parts"].as_array().into_iter().flatten() {
            if let Some(call) = part.get("functionCall") {
                calls.push((
                    mid.to_owned(),
                    call["id"].as_str().unwrap().to_owned(),
                    call["name"].as_str().unwrap().to_owned(),
                ));
            }
        }
    }
    let native: Vec<_> = calls.iter().map(|(_, _, name)| name.as_str()).collect();
    assert_eq!(native, ["manage_task", "mcp_thalamus_echo"], "{read}");

    let live = tool_frames(&frames);
    for ((mid, id, _), reader_name) in calls.iter().zip(["manage_task", "echo"]) {
        let starts: Vec<_> = live
            .iter()
            .map(|frame| &frame["event"])
            .filter(|event| event["type"] == "tool_started" && event["tool_call_id"] == *id)
            .collect();
        let [start] = starts.as_slice() else {
            panic!("expected one tool_started for {id}: {live:#?}");
        };
        assert_eq!(start["mid"], json!(mid), "{start}");
        let shown = display["messages"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["mid"] == *mid)
            .unwrap_or_else(|| panic!("no display row for {mid}: {display}"));
        let shown_call = shown["row"]["parts"]
            .as_array()
            .unwrap()
            .iter()
            .find(|part| part["type"] == "tool_call" && part["tool_call_id"] == *id)
            .unwrap_or_else(|| panic!("no display call {id}: {shown}"));
        assert_eq!(start["name"], reader_name, "{start}");
        assert_eq!(shown_call["name"], start["name"], "{shown}");
    }

    // The gateway forwarded every call and result to the model under the agent's name.
    let mut forwarded = std::collections::BTreeSet::new();
    for request in planners_from(&rig, 0) {
        for part in request["contents"]
            .as_array()
            .into_iter()
            .flatten()
            .flat_map(|entry| entry["parts"].as_array().into_iter().flatten())
        {
            for key in ["functionCall", "functionResponse"] {
                if let Some(name) = part[key]["name"].as_str() {
                    forwarded.insert(name.to_owned());
                }
            }
        }
    }
    assert_eq!(
        forwarded,
        ["manage_task".to_owned(), "mcp_thalamus_echo".to_owned()].into()
    );
    module.stop().await;
}
