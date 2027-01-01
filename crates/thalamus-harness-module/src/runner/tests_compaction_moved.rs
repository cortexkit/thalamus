//! Real OpenCode 2 sessions whose compaction provider has no view for the request a
//! step would send: a head moved in from another host whose applied view was dropped, and
//! a request over the model's window that the provider's ride brought no view for. Neither
//! request reaches the stand-in model, and each turn ends `compaction_unavailable`.
use super::*;
use cortexkit_role_compaction::read::Role;
use cortexkit_role_compaction::view::{Edit, EditOp, InsertAt, InsertedMessage, View};

/// The binding Magic Context calls session `binding`'s compaction route with.
fn provider_of(binding: &super::super::Binding) -> super::super::Binding {
    let mut provider = binding.clone();
    provider.role_versions = Some(std::collections::BTreeMap::from([(
        "compaction-runner".to_owned(),
        "v1".to_owned(),
    )]));
    provider.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    });
    provider
}

/// A plan of core's whose compaction provider is Magic Context.
fn managed() -> Value {
    let mut managed = plan(&["prefrontal-core"]);
    managed["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    managed
}

/// Whether any request the stand-in model received carries `text`.
fn reached_the_model(rig: &Rig, text: &str) -> bool {
    rig.captures()
        .iter()
        .any(|request| request["body"].to_string().contains(text))
}

/// Wait until a notice to `mc` reports that a view was dropped (`view_refused`).
async fn view_refused_reaches(mc: &super::super::test_providers::Mc) {
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(20);
    while !mc.calls_to("compaction.notice").iter().any(|call| {
        call["params"]["events"]
            .to_string()
            .contains("view_refused")
    }) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "no notice told the provider its view was dropped: {:?}",
            mc.calls_to("compaction.notice")
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
}

/// A head (a long-lived session) moved in from another host: two turns on a session of
/// its own, imported under `moved_id` as the old host's history, started and adopted with
/// [`managed`]. Its provider's first view, a summary and a cut through the newest moved
/// reply with checkpoint 100, waits in the moved-views folder and installs at the head's
/// first turn here, which renders from it.
struct MovedHead {
    binding: super::super::Binding,
    /// The first view's edits: the summary, and the cut.
    summary: Edit,
    cut: Edit,
    /// The moved history's messages, oldest first, under the ids the head holds them by.
    rows: Vec<Value>,
}

async fn moved_head(
    rig: &Rig,
    mc: &Arc<super::super::test_providers::Mc>,
    source_id: &str,
    moved_id: &str,
) -> MovedHead {
    let source = rig.binding(source_id);
    for (n, prompt) in ["OLD_HISTORY first turn.", "OLD_HISTORY second turn."]
        .iter()
        .enumerate()
    {
        let mut send = json!({"prompt": prompt, "send_id": format!("source-{n}")});
        if n == 0 {
            send["model"] = model();
            send["plan"] = plan(&["prefrontal-core"]);
        }
        let status = rig.turn(&source, send).await;
        assert_eq!(status["state"], "completed", "{status}");
    }
    let native = native_of(rig, &source);
    let listed = server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=100"),
        None,
    );
    let rows = listed["data"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("{listed}"));
    let mut copied = Value::Array(rows.clone());
    replace_strings(&mut copied, &native, moved_id);
    // Message ids are unique across the server: the copies get their own, of the same
    // length.
    for row in &rows {
        let old = row["id"].as_str().unwrap();
        replace_strings(&mut copied, old, &format!("{}MV", &old[..old.len() - 2]));
    }
    let mut info = server_api(
        rig,
        "POST",
        "/api/session",
        Some(&json!({"location": {"directory": rig.root.join(format!("project-{moved_id}"))}})),
    )["data"]
        .clone();
    info["id"] = json!(moved_id);
    let imported = server_api(
        rig,
        "POST",
        "/api/experimental/session/import",
        Some(&json!({"info": info, "messages": copied})),
    );
    // OpenCode can store the messages and still answer that the session is busy. The repeat then
    // finds them there.
    let imported = match imported["_tag"] == "ConflictError" {
        true => server_api(rig, "GET", &format!("/api/session/{moved_id}"), None),
        false => imported,
    };
    assert_eq!(imported["data"]["id"], json!(moved_id), "{imported}");
    let moved = rig.binding(moved_id);
    let started = rig
        .call(
            &moved,
            "harness.host_start",
            json!({"send_id": "moved-start", "plan": managed(), "model": model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    rig.call(
        &moved,
        "session.adopt",
        json!({"send_id": "moved-adopt", "plan": managed()}),
    )
    .await;

    let rows = copied.as_array().cloned().unwrap();
    let newest = rows
        .iter()
        .rev()
        .find(|row| row["type"] == "assistant")
        .and_then(|row| row["id"].as_str())
        .unwrap()
        .to_owned();
    let summary = Edit::new(
        1,
        EditOp::Insert {
            at: InsertAt::Start,
            message: InsertedMessage::new(
                "head",
                Role::User,
                vec!["MOVED_SUMMARY of the moved history.".into()],
            ),
        },
    );
    let cut = Edit::new(1, EditOp::Cut { through: newest });
    let moved_view = View::seal(1, vec![summary.clone(), cut.clone()]);
    let folder = rig.root.join("moved-views");
    std::fs::create_dir_all(&folder).unwrap();
    std::fs::write(
        folder.join(format!("{moved_id}.json")),
        serde_json::to_vec(&json!({"view": moved_view, "tag_checkpoint": 100})).unwrap(),
    )
    .unwrap();
    super::super::test_providers::attach_with_moved_views(
        &rig.runner,
        &rig.store,
        mc,
        Some(folder),
    );
    let status = rig
        .turn(
            &moved,
            json!({"prompt": "First moved turn.", "send_id": "moved-1"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(reached_the_model(rig, "MOVED_SUMMARY"));
    MovedHead {
        binding: moved,
        summary,
        cut,
        rows,
    }
}

/// A head moved in from another host has the old host's whole session as its history.
/// Its provider's view applies, then stops fitting: an undo removed a message it names.
/// With no view to render, the next turn's step sends nothing: the turn ends
/// `compaction_unavailable`, the stand-in model receives no request, and the provider is
/// told its view was dropped.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_moved_head_whose_view_was_dropped_sends_the_model_nothing() {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-moved-dropped", Some(mc.clone())).await;
    let MovedHead {
        binding: moved,
        summary,
        cut,
        ..
    } = moved_head(&rig, &mc, "ses_droppedsource", "ses_droppedmoved").await;
    // The provider's next view drops the first turn's prompt, and the second turn renders
    // from it.
    let provider = provider_of(&moved);
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "compact"}),
        )
        .await;
    let entries = page["entries"]
        .as_array()
        .cloned()
        .unwrap_or_else(|| panic!("{page}"));
    let new: Vec<&Value> = entries
        .iter()
        .filter(|entry| !entry["mid"].as_str().unwrap().ends_with("MV"))
        .collect();
    let prompt = new
        .iter()
        .find(|entry| entry["role"] == "user")
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no prompt after the move: {page}"))
        .to_owned();
    let second = View::seal(
        2,
        vec![
            summary,
            cut,
            Edit::new(
                2,
                EditOp::Drop {
                    mid: prompt.clone(),
                    part: None,
                },
            ),
        ],
    );
    let accepted = rig
        .call(&provider, "session.apply_view", json!({"view": second}))
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let status = rig
        .turn(
            &moved,
            json!({"prompt": "Second moved turn.", "send_id": "moved-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let reference = moved.session_ref().unwrap();
    let compaction = rig.runner.compaction().unwrap();
    let applied = || {
        compaction
            .sessions
            .window_state(&reference)
            .unwrap()
            .view
            .map(|view| view.version)
    };
    assert_eq!(applied(), Some(2));

    // The person undoes both turns: the prompt the view drops is gone.
    let session = || rig.runner.session(&reference).unwrap().unwrap();
    let before = session().history_version;
    let native = native_of(&rig, &moved);
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/stage"),
        Some(&json!({"messageID": prompt})),
    );
    server_api(
        &rig,
        "POST",
        &format!("/api/session/{native}/revert/commit"),
        None,
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    while session().history_version == before {
        assert!(
            std::time::Instant::now() < deadline,
            "the undo never reached the runner"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    let status = rig
        .turn(
            &moved,
            json!({"prompt": "THIRD_MOVED_TURN after the undo.", "send_id": "moved-3"}),
        )
        .await;
    assert!(
        !reached_the_model(&rig, "THIRD_MOVED_TURN"),
        "the moved history reached the model without a view"
    );
    assert_eq!(status["state"], "error", "{status}");
    assert_eq!(
        status["error"]["provider_code"], "compaction_unavailable",
        "{status}"
    );
    assert_eq!(applied(), None, "the dropped view is still applied");
    view_refused_reaches(&mc).await;
    rig.running.shutdown().await;
}

/// A request the runner estimates over the model's usable window still goes out: only the
/// model provider's own length refusal says a request is too long (compaction RD4), so no
/// estimate refuses the turn or rides to the provider. The stand-in model takes the
/// request, and the provider is never asked for a view on the estimate's account.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_request_estimated_over_the_window_goes_out() {
    // The provider answers every ride `nothing`.
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-over-no-view", Some(mc.clone())).await;
    let binding = rig.binding("ses_overnoview");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "FITTING_TURN first.", "send_id": "over-1",
                "model": model(), "plan": managed()}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    assert!(reached_the_model(&rig, "FITTING_TURN"));
    assert!(mc.calls_to("compaction.ride").is_empty());

    // 160,000 bytes, about 40,000 tokens at four bytes a token: over the 31,744 the
    // stand-in's 32,768-token window leaves after its 1,024-token output reserve.
    let prompt = format!("OVER_WINDOW_TURN {}", "lorem ipsum ".repeat(13_334));
    let status = rig
        .turn(&binding, json!({"prompt": prompt, "send_id": "over-2"}))
        .await;
    assert!(
        reached_the_model(&rig, "OVER_WINDOW_TURN"),
        "an estimate kept the request from the model"
    );
    assert_eq!(status["state"], "completed", "{status}");
    let rides = mc.calls_to("compaction.ride");
    assert!(
        rides
            .iter()
            .all(|ride| !ride["params"]["causes"].to_string().contains("over_limit")),
        "an estimate rode to the provider: {rides:?}"
    );
    rig.running.shutdown().await;
}

/// Rule MV7 on a real head moved in from another host: its provider hands over a view
/// with no cut, then one cutting through a reply before the move's cut. Both are refused,
/// as `cut_before_move` naming the move's cut, and the move's own view stays in
/// force: the next turn renders from it, and no moved message before its cut reaches the
/// model.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_moved_head_refuses_views_that_cut_before_its_move() {
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-moved-mv7", Some(mc.clone())).await;
    let head = moved_head(&rig, &mc, "ses_mv7source", "ses_mv7moved").await;
    let reference = head.binding.session_ref().unwrap();
    let compaction = rig.runner.compaction().unwrap();
    let moved = compaction
        .sessions
        .moved(&reference)
        .unwrap()
        .expect("the move's view is installed");
    let earlier = head
        .rows
        .iter()
        .find(|row| row["type"] == "assistant")
        .and_then(|row| row["id"].as_str())
        .unwrap()
        .to_owned();
    assert_ne!(
        earlier, moved.through,
        "the moved history has an earlier reply"
    );
    let provider = provider_of(&head.binding);
    let no_cut = View::seal(2, vec![head.summary.clone()]);
    let cut_earlier = View::seal(
        2,
        vec![
            head.summary.clone(),
            Edit::new(2, EditOp::Cut { through: earlier }),
        ],
    );
    for view in [no_cut, cut_earlier] {
        let answer = rig
            .call(&provider, "session.apply_view", json!({"view": view}))
            .await;
        assert_eq!(
            answer,
            json!({"answer": "refused", "refusal":
                {"code": "cut_before_move", "moved_through": moved.through}}),
            "{view:?}"
        );
    }

    let status = rig
        .turn(
            &head.binding,
            json!({"prompt": "SECOND_MOVED_TURN after the refusals.", "send_id": "mv7-2"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let request = rig
        .captures()
        .into_iter()
        .rfind(|request| request["body"].to_string().contains("SECOND_MOVED_TURN"))
        .expect("the turn's request");
    let messages = request["body"]["messages"].to_string();
    assert!(messages.contains("MOVED_SUMMARY"), "{messages}");
    assert!(
        !messages.contains("OLD_HISTORY"),
        "moved history before the move's cut reached the model: {messages}"
    );
    assert_eq!(
        compaction
            .sessions
            .window_state(&reference)
            .unwrap()
            .view
            .map(|view| view.version),
        Some(1),
        "a refused view replaced the move's own"
    );
    rig.running.shutdown().await;
}

/// The compaction rows of OpenCode session `native`, oldest first.
fn compaction_rows(rig: &Rig, native: &str) -> Vec<Value> {
    let listed = server_api(
        rig,
        "GET",
        &format!("/api/session/{native}/message?order=asc&limit=200"),
        None,
    );
    listed["data"]
        .as_array()
        .unwrap_or_else(|| panic!("{listed}"))
        .iter()
        .filter(|row| row["type"] == "compaction")
        .cloned()
        .collect()
}

/// The runner asks OpenCode for its compaction marker at a view's cut, but OpenCode runs
/// its compaction only once the session's turn is over. When the view is dropped in
/// between, the module refuses that compaction, so no marker stands at a cut no view
/// keeps; the runner forgets the marker, and when the provider's next view cuts, asks
/// for one there under a new id, which OpenCode writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_marker_whose_view_was_dropped_before_opencode_wrote_it_is_not_written() {
    crate::head_tools::set_wait_slice_for_test(std::time::Duration::from_millis(500));
    let mc = Arc::new(super::super::test_providers::Mc::default());
    let rig = Rig::start_with("real-opencode2-marker-dropped", Some(mc.clone())).await;
    let binding = rig.binding("ses_markerdropped");
    let mut tools = plan(&["aft", "prefrontal-core"]);
    tools["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "First turn.", "send_id": "dropped-1", "model": model(),
                "plan": tools}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Second turn.", "send_id": "dropped-1b"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");

    // The provider cuts the first turn.
    let provider = provider_of(&binding);
    let page = rig
        .call(
            &provider,
            "session.entries",
            json!({"select": {"by": "after"}, "detail": "compact"}),
        )
        .await;
    let through = page["entries"]
        .as_array()
        .unwrap_or_else(|| panic!("{page}"))
        .iter()
        .find(|entry| entry["role"] == "assistant")
        .and_then(|entry| entry["mid"].as_str())
        .unwrap_or_else(|| panic!("no reply: {page}"))
        .to_owned();
    let edits = vec![
        Edit::new(
            1,
            EditOp::Insert {
                at: InsertAt::Start,
                message: InsertedMessage::new(
                    "head",
                    Role::User,
                    vec!["SUMMARY of the first turn.".into()],
                ),
            },
        ),
        Edit::new(
            1,
            EditOp::Cut {
                through: through.clone(),
            },
        ),
    ];
    let accepted = rig
        .call(
            &provider,
            "session.apply_view",
            json!({"view": View::seal(1, edits.clone())}),
        )
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");

    // The second turn applies the view, and its tool call is held, so the turn stays in
    // progress. Only a tool answering in `tool-result/v1` can hold a call.
    rig.provider
        .result_formats
        .lock()
        .unwrap()
        .insert(("aft".into(), "bash".into()), "tool-result/v1".into());
    rig.provider.tool_replies.lock().unwrap().insert(
        ("aft".into(), "bash".into()),
        json!({"content": [{"type": "text", "text": "Waiting."}], "held": {"reason": "awaiting_consent"}}),
    );
    let sent = rig
        .call(
            &binding,
            "session.send",
            json!({"prompt": "TOOL_TURN held while the marker waits.", "send_id": "dropped-2"}),
        )
        .await;
    let run_id = sent["run_id"].clone();
    assert!(!run_id.is_null(), "{sent}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let call_key = loop {
        let found = rig
            .provider
            .requests
            .lock()
            .unwrap()
            .iter()
            .find(|(module, body)| module == "aft" && body["name"] == "bash")
            .map(|(_, body)| body.clone());
        if let Some(body) = found {
            break body["call_key"]
                .as_str()
                .or_else(|| body["arguments"]["call_key"].as_str())
                .unwrap_or_else(|| panic!("the call carries no key: {body}"))
                .to_owned();
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the tool call never started"
        );
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    };

    // The notice after a write asks OpenCode for the marker at the view's cut; OpenCode
    // keeps it for when the turn is over.
    let reference = binding.session_ref().unwrap();
    let compaction = rig.runner.compaction().unwrap();
    rig.runner.compaction_notify(&reference).await.unwrap();
    let asked = compaction
        .sessions
        .awaited_marker(&reference)
        .unwrap()
        .expect("a marker was asked for at the view's cut");
    assert_eq!(asked.through, through);
    let native = native_of(&rig, &binding);
    tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    assert!(
        compaction_rows(&rig, &native)
            .iter()
            .all(|row| row["status"] != "completed"),
        "OpenCode wrote the marker while the turn was in progress: {:?}",
        compaction_rows(&rig, &native)
    );

    // The view is dropped before the turn ends, then the provider settles the call.
    compaction
        .sessions
        .drop_applied_view_for_test(&reference)
        .await;
    let scope = rig
        .provider
        .opened
        .lock()
        .unwrap()
        .iter()
        .find(|(module, _, _)| module == "aft")
        .map(|(_, _, scope)| scope.clone())
        .expect("a route to aft was opened");
    let owner = match &scope.owner {
        subc_protocol::Principal::Reserved { module_id } => format!("reserved:{module_id}"),
        other => panic!("{other:?}"),
    };
    let entry = cortexkit_role_tool_provider::late_results::LateEntry::new(
        "result",
        &owner,
        &scope.scope_ref,
        scope.epoch,
        format!("reserved:{}", crate::MODULE_ID),
        &call_key,
        "consented",
        1_780_000_000_000,
    )
    .with_result(json!({"content": [{"type": "text", "text": "CONSENTED"}]}));
    rig.provider
        .late
        .lock()
        .unwrap()
        .push(serde_json::to_value(entry).unwrap());
    let status = settle(&rig.runner, &binding, &run_id, 120).await;
    assert_eq!(status["state"], "completed", "{status}");

    // OpenCode runs its compaction now, and the module refuses it: the marker is
    // forgotten, never written.
    let written = |rows: &[Value]| -> Vec<Value> {
        rows.iter()
            .filter(|row| row["status"] == "completed")
            .cloned()
            .collect()
    };
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    loop {
        let rows = compaction_rows(&rig, &native);
        assert_eq!(
            written(&rows),
            Vec::<Value>::new(),
            "a marker was written at a cut no view keeps"
        );
        let forgotten = compaction
            .sessions
            .awaited_marker(&reference)
            .unwrap()
            .is_none_or(|marker| marker.id != asked.id);
        if forgotten {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "OpenCode's compaction never asked for the marker: {rows:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    // A moment more, for a compaction still being written to show.
    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
    assert_eq!(
        written(&compaction_rows(&rig, &native)),
        Vec::<Value>::new(),
        "a marker was written at a cut no view keeps"
    );

    // The provider's next view cuts there again: a marker is asked for under a new id,
    // and OpenCode writes it.
    let accepted = rig
        .call(
            &provider,
            "session.apply_view",
            json!({"view": View::seal(2, edits)}),
        )
        .await;
    assert_eq!(accepted["answer"], "accepted", "{accepted}");
    let status = rig
        .turn(
            &binding,
            json!({"prompt": "Third turn.", "send_id": "dropped-3"}),
        )
        .await;
    assert_eq!(status["state"], "completed", "{status}");
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(30);
    let marker = loop {
        if let Some(row) = written(&compaction_rows(&rig, &native)).pop() {
            break row;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "no marker was written at the next view's cut: {:?}",
            compaction_rows(&rig, &native)
        );
        tokio::time::sleep(std::time::Duration::from_millis(250)).await;
    };
    assert_ne!(marker["id"], json!(asked.id), "{marker}");
    assert_eq!(
        marker["metadata"]["cortexkit_checkpoint"]["through"],
        json!(through),
        "{marker}"
    );
    rig.running.shutdown().await;
}
