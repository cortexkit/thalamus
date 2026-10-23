use super::*;
use crate::bridge::tests::post;

const SESSION: &str = "ses_shim";

fn admit(session: &str) -> Value {
    json!({"protocol_version":2,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":session,
        "plugin_version":"0.1.0","opencode_version":"1.18.35","capabilities":{"model_send_gate":true,"tool_gate":true,"observe_hooks":["event","chat.message","tool.execute.after"],"native_tools":false}})
}

fn envelope(session: &str) -> Value {
    json!({"protocol_version":3,"request_id":uuid::Uuid::new_v4().to_string(),"session_id":session})
}

fn message(id: &str) -> Value {
    json!({"id":id,"digest":format!("{:064x}", id.len() as u64 * 7919 + id.bytes().map(u64::from).sum::<u64>()),
        "message":{"info":{"id":id,"sessionID":SESSION,"role":"user"},"parts":[{"type":"text","text":format!("text of {id}")}]}})
}

fn step(base: Value, reset: bool, messages: Vec<Value>, view_version: Value) -> Value {
    let mut body = envelope(SESSION);
    body["base"] = base;
    body["reset"] = json!(reset);
    body["messages"] = json!(messages);
    body["pending"] = json!([]);
    body["final"] = json!(true);
    body["view_version"] = view_version;
    body
}

fn none() -> Value {
    json!({"last_mid":null,"last_digest":null})
}

fn after(cursor: &Value) -> Value {
    json!({"last_mid":cursor["last_mid"],"last_digest":cursor["last_digest"]})
}

/// A bridge with a fresh journal and one admitted runner-managed session.
async fn managed(name: &str) -> (Bridge, Launch, Arc<SqliteStore>) {
    managed_with_clock(name, false).await
}

async fn managed_with_clock(name: &str, local_clock: bool) -> (Bridge, Launch, Arc<SqliteStore>) {
    let path = crate::tests::scratch::scratch(name).join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let bridge = if local_clock {
        Bridge::on_test_runtime(Arc::new(Health::default()), Some(store.clone()))
    } else {
        Bridge::with_shim_store_for_tests(Arc::new(Health::default()), store.clone())
    }
    .unwrap();
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    let (status, reply) = post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        admit(SESSION),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply["decision"], "allow");
    assert_eq!(
        reply["runner_managed"], true,
        "admission did not report runner management"
    );
    (bridge, launch, store)
}

#[tokio::test]
async fn admission_reports_runner_management_only_when_set() {
    let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
    let launch = bridge.launch().unwrap();
    let (_, reply) = post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        admit(SESSION),
    )
    .await;
    assert_eq!(reply["decision"], "allow");
    assert!(
        reply.get("runner_managed").is_none(),
        "unmanaged admission carried the flag"
    );
}

#[tokio::test]
async fn shim_routes_are_fenced_to_the_bound_runner_managed_session() {
    let path = crate::tests::scratch::scratch("shim-fence").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let bridge = Bridge::with_shim_store_for_tests(Arc::new(Health::default()), store).unwrap();
    let launch = bridge.launch().unwrap();
    // Admitted, but not runner-managed.
    post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        admit(SESSION),
    )
    .await;
    for route in [HANDSHAKE, STEP, SYSTEM] {
        let body = if route == HANDSHAKE {
            envelope(SESSION)
        } else {
            step(none(), true, vec![message("m1")], Value::Null)
        };
        assert_eq!(
            post(&bridge.url, &launch.token, route, body).await.0,
            StatusCode::UNAUTHORIZED,
            "unmanaged session reached {route}"
        );
    }
    launch.set_runner_managed(true);
    assert_eq!(
        post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        post(&bridge.url, &launch.token, HANDSHAKE, envelope("ses_other"))
            .await
            .0,
        StatusCode::UNAUTHORIZED,
        "another session used the credential"
    );
    assert_eq!(
        post(&bridge.url, "wrong-token", HANDSHAKE, envelope(SESSION))
            .await
            .0,
        StatusCode::UNAUTHORIZED,
        "wrong credential accepted"
    );
    bridge.revoke(&launch);
    assert_eq!(
        post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION))
            .await
            .0,
        StatusCode::UNAUTHORIZED,
        "revoked launch accepted"
    );
}

#[tokio::test]
async fn a_refused_large_upload_still_gets_its_reply() {
    // The refusal is decided before the body is read; the bridge drains the upload
    // so the client sees the 401 instead of a reset connection.
    let path = crate::tests::scratch::scratch("shim-drain").join("store.sqlite");
    let (store, _) = crate::tests::open(&path);
    let bridge = Bridge::with_shim_store_for_tests(Arc::new(Health::default()), store).unwrap();
    let mut body = step(none(), true, vec![message("m1")], Value::Null);
    body["pending"] = json!([{"padding":"x".repeat(900_000)}]);
    assert_eq!(
        post(&bridge.url, "wrong-token", STEP, body).await.0,
        StatusCode::UNAUTHORIZED
    );
}

#[tokio::test]
async fn step_appends_after_the_cursor_and_handshake_reports_it() {
    let (bridge, launch, store) = managed("shim-append").await;
    let (status, reply) = post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        reply["cursor"],
        json!({"last_mid":null,"last_digest":null,"view_version":0})
    );
    assert_eq!(reply["max_body_bytes"], MAX_BODY_BYTES);

    let (status, first) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(
            none(),
            true,
            vec![message("m1"), message("m2")],
            Value::Null,
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{first}");
    assert_eq!(first["accepted"], true);
    assert_eq!(first["cursor"]["last_mid"], "m2");
    assert_eq!(first["cursor"]["last_digest"], message("m2")["digest"]);
    assert_eq!(first["view"], json!({"view_version":0,"edits":[]}));

    let (_, second) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(
            after(&first["cursor"]),
            false,
            vec![message("m3")],
            json!(0),
        ),
    )
    .await;
    assert_eq!(second["accepted"], true);
    assert_eq!(second["cursor"]["last_mid"], "m3");
    // The plugin already holds version 0, so its edits are not resent.
    assert_eq!(second["view"], json!({"view_version":0}));

    let (_, shake) = post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION)).await;
    assert_eq!(shake["cursor"], second["cursor"]);
    let journal = Journal::open(store).unwrap();
    let mids: Vec<_> = journal
        .history(SESSION)
        .unwrap()
        .into_iter()
        .map(|(mid, _)| mid)
        .collect();
    assert_eq!(mids, ["m1", "m2", "m3"]);

    // A reset discards the stored history before the new first page.
    let (_, reset) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(none(), true, vec![message("n1")], json!(0)),
    )
    .await;
    assert_eq!(reset["cursor"]["last_mid"], "n1");
    let mids: Vec<_> = journal
        .history(SESSION)
        .unwrap()
        .into_iter()
        .map(|(mid, _)| mid)
        .collect();
    assert_eq!(mids, ["n1"]);
}

#[tokio::test]
async fn a_stale_base_is_refused_without_writing() {
    let (bridge, launch, store) = managed("shim-stale").await;
    let (_, first) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(
            none(),
            true,
            vec![message("m1"), message("m2")],
            Value::Null,
        ),
    )
    .await;
    let stale = json!({"last_mid":"m1","last_digest":message("m1")["digest"]});
    let (status, reply) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(stale, false, vec![message("m3")], Value::Null),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply["accepted"], false);
    assert_eq!(reply["reason"], "cursor_mismatch");
    assert_eq!(reply["cursor"], first["cursor"]);
    assert!(
        reply.get("view").is_none(),
        "a refused step returned a view"
    );
    assert_eq!(
        Journal::open(store)
            .unwrap()
            .history(SESSION)
            .unwrap()
            .len(),
        2
    );
}

#[tokio::test]
async fn failed_ingest_does_not_advance_cursor() {
    let (bridge, launch, store) = managed("shim-durable").await;
    let (_, first) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(none(), true, vec![message("m1")], Value::Null),
    )
    .await;
    // A repeated message id violates the journal's uniqueness, so this page cannot commit.
    let (status, _) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(
            after(&first["cursor"]),
            false,
            vec![message("m2"), message("m2")],
            Value::Null,
        ),
    )
    .await;
    let (_, shake) = post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION)).await;
    assert_eq!(
        shake["cursor"], first["cursor"],
        "cursor advanced past an ingest that did not commit"
    );
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    let journal = Journal::open(store).unwrap();
    assert_eq!(
        journal.cursor(SESSION).unwrap().mid.as_deref(),
        Some("m1"),
        "cursor advanced past an ingest that did not commit"
    );
    assert_eq!(journal.history(SESSION).unwrap().len(), 1);
}

#[tokio::test]
async fn the_cursor_survives_a_module_restart() {
    let (bridge, launch, store) = managed("shim-restart").await;
    let (_, first) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(
            none(),
            true,
            vec![message("m1"), message("m2")],
            Value::Null,
        ),
    )
    .await;
    drop(bridge);
    let bridge = Bridge::with_shim_store_for_tests(Arc::new(Health::default()), store).unwrap();
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        admit(SESSION),
    )
    .await;
    let (_, shake) = post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION)).await;
    assert_eq!(shake["cursor"], first["cursor"]);
}

#[tokio::test]
async fn step_returns_the_view_source_edits_until_the_plugin_holds_that_version() {
    let (bridge, launch, _) = managed("shim-view").await;
    let views = Arc::new(FixedViews::default());
    bridge.set_view_source(views.clone());
    let edits = vec![
        Edit::Drop {
            from_mid: "m1".into(),
            through_mid: "m2".into(),
        },
        Edit::Prepend {
            mid: "m3".into(),
            part: 0,
            text: "§1§ ".into(),
            field: Field::Text,
        },
        Edit::RemovePart {
            mid: "m3".into(),
            part: 1,
        },
    ];
    views.set(SESSION, 4, edits.clone());
    let (_, reply) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(none(), true, vec![message("m1")], json!(3)),
    )
    .await;
    assert_eq!(reply["view"]["view_version"], 4);
    assert_eq!(
        reply["view"]["edits"],
        serde_json::to_value(&edits).unwrap()
    );
    assert_eq!(reply["cursor"]["view_version"], 4);
    assert_eq!(
        reply["view"]["edits"][1],
        json!({"op":"prepend","mid":"m3","part":0,"text":"§1§ ","field":"text"})
    );
    let (_, again) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(after(&reply["cursor"]), false, vec![], json!(4)),
    )
    .await;
    assert_eq!(again["view"], json!({"view_version":4}));
    let mut paged = step(after(&reply["cursor"]), false, vec![], json!(3));
    paged["final"] = json!(false);
    let (_, page) = post(&bridge.url, &launch.token, STEP, paged).await;
    assert!(
        page.get("view").is_none(),
        "a non-final page carried a view"
    );
}

#[tokio::test]
async fn malformed_steps_are_refused() {
    let (bridge, launch, _) = managed("shim-invalid").await;
    let mut bad_digest = message("m1");
    bad_digest["digest"] = json!("ABC");
    let mut wrong_id = message("m1");
    wrong_id["message"]["info"]["id"] = json!("m9");
    let based = json!({"last_mid":"m1","last_digest":message("m1")["digest"]});
    let mut no_final = step(none(), true, vec![], Value::Null);
    no_final.as_object_mut().unwrap().remove("final");
    let mut v2 = envelope(SESSION);
    v2["protocol_version"] = json!(2);
    for (name, route, body) in [
        (
            "bad digest",
            STEP,
            step(none(), true, vec![bad_digest], Value::Null),
        ),
        (
            "id mismatch",
            STEP,
            step(none(), true, vec![wrong_id], Value::Null),
        ),
        (
            "reset with a base",
            STEP,
            step(based, true, vec![message("m2")], Value::Null),
        ),
        (
            "half a base",
            STEP,
            step(
                json!({"last_mid":"m1","last_digest":null}),
                false,
                vec![],
                Value::Null,
            ),
        ),
        ("missing final", STEP, no_final),
        ("v2 envelope", HANDSHAKE, v2),
    ] {
        assert_eq!(
            post(&bridge.url, &launch.token, route, body).await.0,
            StatusCode::BAD_REQUEST,
            "{name} accepted"
        );
    }
}

#[tokio::test]
async fn a_bridge_without_a_store_refuses_the_shim() {
    let bridge = Bridge::start(Arc::new(Health::default())).unwrap();
    let launch = bridge.launch().unwrap();
    launch.set_runner_managed(true);
    post(
        &bridge.url,
        &launch.token,
        "/bridge/v2/admit",
        admit(SESSION),
    )
    .await;
    let (status, reply) = post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION)).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply["error"], "shim_unavailable");
}

#[test]
fn arbitrary_part_and_insertion_edits_round_trip() {
    for value in [
        json!({"op":"replace_part","mid":"m1","part":2,"value":{"type":"tool","callID":"c1","state":{"output":"short"}}}),
        json!({"op":"insert","anchor_mid":"m1","position":"before","messages":[]}),
        json!({"op":"insert","anchor_mid":"m1","position":"after","messages":[]}),
    ] {
        let edit: Edit = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(serde_json::to_value(edit).unwrap(), value);
    }
    assert!(serde_json::from_value::<Edit>(
        json!({"op":"insert","anchor_mid":"m1","position":"around","messages":[]})
    )
    .is_err());
}

/// One model-limits report: the session reference, window and output limit.
type Limits = (String, Option<u64>, Option<u64>);

/// A runner step boundary that answers from a script and records what it was asked.
#[derive(Default)]
struct ScriptedSteps {
    answer: Mutex<Option<Result<View, &'static str>>>,
    /// How long each step waits before answering, as a ride or ceiling hold would.
    delay: Mutex<Option<std::time::Duration>>,
    calls: Mutex<Vec<String>>,
    message_ids: Mutex<Vec<Vec<String>>>,
    refusals: Mutex<Vec<&'static str>>,
    limits: Mutex<Vec<Limits>>,
    /// What `run_limits` returns for every model step this fake is asked about: the
    /// output-token cap and whether the step is the run's last allowed one. Unset means
    /// no limits.
    run_limits: Mutex<Option<Result<StepLimits, &'static str>>>,
}
#[async_trait::async_trait]
impl StepHook for ScriptedSteps {
    async fn run_limits(&self, _: &str) -> Result<StepLimits, &'static str> {
        self.run_limits
            .lock()
            .unwrap()
            .unwrap_or(Ok(StepLimits::default()))
    }
    async fn step(&self, session_ref: &str, message_ids: &[String]) -> Result<View, &'static str> {
        self.calls.lock().unwrap().push(session_ref.to_owned());
        self.message_ids.lock().unwrap().push(message_ids.to_vec());
        let delay = *self.delay.lock().unwrap();
        if let Some(delay) = delay {
            tokio::time::sleep(delay).await;
        }
        self.answer.lock().unwrap().clone().unwrap()
    }
    async fn refuse_step(&self, _: &str, reason: &'static str) -> Result<(), &'static str> {
        self.refusals.lock().unwrap().push(reason);
        Ok(())
    }
    fn limits(&self, session_ref: &str, window: Option<u64>, output: Option<u64>) {
        self.limits
            .lock()
            .unwrap()
            .push((session_ref.to_owned(), window, output));
    }
    fn budget_ms(&self, _: &str) -> u64 {
        340_000
    }
}

#[tokio::test]
async fn runner_step_hook_renders_the_final_page_and_its_refusal_blocks_the_send() {
    let (bridge, launch, _) = managed("shim-step-hook").await;
    launch.set_runner_session(Some("runner-ref"));
    let steps = Arc::new(ScriptedSteps::default());
    bridge.set_step_hook(steps.clone());
    let edits = vec![Edit::Prepend {
        mid: "m1".into(),
        part: 0,
        text: "§1§ ".into(),
        field: Field::Text,
    }];
    *steps.answer.lock().unwrap() = Some(Ok((7, Arc::new(edits.clone()))));
    let (_, shake) = post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION)).await;
    assert_eq!(shake["step_budget_ms"], 340_000);
    let (status, reply) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(none(), true, vec![message("m1")], Value::Null),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply["view"]["view_version"], 7);
    assert_eq!(
        reply["view"]["edits"],
        serde_json::to_value(&edits).unwrap()
    );
    assert_eq!(steps.calls.lock().unwrap().as_slice(), ["runner-ref"]);
    *steps.answer.lock().unwrap() = Some(Err("context_ceiling"));
    let (status, reply) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(after(&reply["cursor"]), false, vec![], json!(7)),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(reply["reason"], "context_ceiling");
    let mut system = envelope(SESSION);
    system["model"] = json!("anthropic/claude");
    system["host_system"] = json!("Host");
    system["limits"] = json!({"context": 200000});
    post(&bridge.url, &launch.token, SYSTEM, system).await;
    assert_eq!(
        steps.limits.lock().unwrap().as_slice(),
        [("runner-ref".to_owned(), Some(200_000), None)]
    );
}

#[tokio::test]
async fn runner_step_refusal_reaches_the_module_without_ingesting_messages() {
    let (bridge, launch, store) = managed("shim-host-compaction-refusal").await;
    launch.set_runner_session(Some("runner-ref"));
    let steps = Arc::new(ScriptedSteps::default());
    bridge.set_step_hook(steps.clone());
    let mut request = step(none(), false, vec![], Value::Null);
    request["refusal"] = json!({
        "reason":"runner_view_unavailable",
        "detail":"host_compaction_enabled"
    });

    let (status, reply) = post(&bridge.url, &launch.token, STEP, request).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(reply["accepted"], true);
    assert_eq!(reply["refusal"]["reason"], "runner_view_unavailable");
    assert_eq!(reply["refusal"]["detail"], "host_compaction_enabled");
    assert_eq!(
        steps.refusals.lock().unwrap().as_slice(),
        ["host_compaction_enabled"]
    );
    assert!(Journal::open(store)
        .unwrap()
        .history(SESSION)
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn a_step_reply_carries_the_run_limits_and_a_step_past_the_limit_is_refused_unsent() {
    let (bridge, launch, _) = managed("shim-run-limits").await;
    launch.set_runner_session(Some("runner-ref"));
    let steps = Arc::new(ScriptedSteps::default());
    bridge.set_step_hook(steps.clone());
    *steps.answer.lock().unwrap() = Some(Ok((0, Arc::new(vec![]))));
    post(&bridge.url, &launch.token, HANDSHAKE, envelope(SESSION)).await;
    // No limits: the reply names none.
    let (_, reply) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(none(), true, vec![message("m1")], Value::Null),
    )
    .await;
    assert!(reply.get("limits").is_none(), "{reply}");
    *steps.run_limits.lock().unwrap() = Some(Ok(StepLimits {
        max_output_tokens: Some(300),
        final_step: true,
    }));
    let (status, reply) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(
            after(&reply["cursor"]),
            false,
            vec![message("m2")],
            json!(0),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        reply["limits"],
        json!({"max_output_tokens": 300, "final_step": true})
    );
    // A cap no JavaScript number holds exactly goes out as the largest safe integer.
    assert_eq!(
        StepLimits {
            max_output_tokens: Some(u64::MAX),
            final_step: false,
        }
        .to_json(),
        Some(json!({"max_output_tokens": 9_007_199_254_740_991u64}))
    );
    // A step past the run's limit is refused before the view is built, by reason.
    *steps.run_limits.lock().unwrap() = Some(Err("max_steps"));
    let before = steps.calls.lock().unwrap().len();
    let (status, refused) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(
            after(&reply["cursor"]),
            false,
            vec![message("m3")],
            json!(0),
        ),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(refused["reason"], "max_steps");
    assert_eq!(
        steps.calls.lock().unwrap().len(),
        before,
        "the view was built"
    );
}

#[tokio::test]
async fn a_runner_step_held_past_two_seconds_still_gets_its_reply() {
    // A step may wait for a compaction ride or a ceiling hold; the bridge must not cut
    // the plugin's connection while it waits.
    // Keep real time: paused Tokio time can expire the header deadline while the
    // loopback socket is waiting for the OS, before the step hook is even reached.
    let (bridge, launch, _) = managed_with_clock("shim-step-held", true).await;
    launch.set_runner_session(Some("runner-ref"));
    let steps = Arc::new(ScriptedSteps::default());
    *steps.delay.lock().unwrap() = Some(std::time::Duration::from_millis(2_500));
    *steps.answer.lock().unwrap() = Some(Ok((1, Arc::new(vec![]))));
    bridge.set_step_hook(steps.clone());
    let (status, reply) = post(
        &bridge.url,
        &launch.token,
        STEP,
        step(none(), true, vec![message("m1")], Value::Null),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{reply}");
    assert_eq!(reply["view"]["view_version"], 1);
}

#[tokio::test]
async fn runner_step_input_ids_span_uploaded_pages_and_pending_messages_but_not_reset_history() {
    let (bridge, launch, _) = managed("shim-step-input-ids").await;
    launch.set_runner_session(Some("runner-ref"));
    let steps = Arc::new(ScriptedSteps::default());
    *steps.answer.lock().unwrap() = Some(Ok((0, Arc::new(vec![]))));
    bridge.set_step_hook(steps.clone());
    let mut first = step(none(), true, vec![message("m1")], Value::Null);
    first["final"] = json!(false);
    let (status, uploaded) = post(&bridge.url, &launch.token, STEP, first).await;
    assert_eq!(status, StatusCode::OK);
    assert!(steps.message_ids.lock().unwrap().is_empty());
    let mut final_page = step(
        after(&uploaded["cursor"]),
        false,
        vec![message("m2")],
        Value::Null,
    );
    final_page["pending"] = json!([{"info":{"id":"pending-native"}, "parts":[]}]);
    let (status, _) = post(&bridge.url, &launch.token, STEP, final_page).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        steps.message_ids.lock().unwrap().as_slice(),
        [vec![
            "m1".to_owned(),
            "m2".to_owned(),
            "pending-native".to_owned()
        ]]
    );
    let mut reset = step(none(), true, vec![message("replacement")], Value::Null);
    reset["pending"] = json!([{"info":{"id":"pending-after-reset"}, "parts":[]}]);
    let (status, _) = post(&bridge.url, &launch.token, STEP, reset).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        steps.message_ids.lock().unwrap()[1],
        vec!["replacement".to_owned(), "pending-after-reset".to_owned()]
    );
}
