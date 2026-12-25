//! Releasing a chat the module started: who may, when it waits, and what is left of it.
use super::*;

async fn call(
    rig: &SessionRig,
    runner: &Runner,
    method: &str,
    params: Value,
) -> Result<Value, Refusal> {
    open_tests::call_as(runner, &rig.binding, method, params).await
}

fn roots(rig: &SessionRig) -> Value {
    serde_json::from_slice(&std::fs::read(rig.layout.data.join("pi/roots.json")).unwrap()).unwrap()
}

/// What a head a caller read says a conditional release must still find.
fn seen(head: &Value) -> Value {
    let mut seen = json!({"incarnation": head["incarnation"],
        "history_version": head["history_version"]});
    if head["last_ordinal"].is_u64() {
        seen["last_ordinal"] = head["last_ordinal"].clone();
    }
    seen
}

/// A release waits for the running turn and then for Astrocyte, which bills from Pi's own
/// journal. Pi is stopped in between, and the chat is read as before. Once Astrocyte is
/// done, nothing of the chat is left in the store or on disk.
#[tokio::test]
async fn pi_session_release_waits_for_the_turn_and_the_reader_and_leaves_nothing() {
    let rig = SessionRig::new();
    let (generation, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&generation, false).await;
    let head = call(&rig, &rig.runner, "session.head", json!({}))
        .await
        .unwrap();
    assert_eq!(head["retention_state"], json!({"source":"runner"}));

    let mut stranger = rig.binding.clone();
    stranger.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "aft".into(),
    });
    let refused = open_tests::call_as(&rig.runner, &stranger, "session.release", json!({}))
        .await
        .unwrap_err();
    assert_eq!(refused.code, "scope_owner_mismatch", "{refused:?}");

    // An unmet condition records nothing: the turn goes on, and so could the next one.
    let before = json!(rig.runner.session(&rig.reference).unwrap().unwrap());
    let mut stale = seen(&head);
    stale["history_version"] = json!(head["history_version"].as_u64().unwrap() + 1);
    let changed = call(
        &rig,
        &rig.runner,
        "session.release",
        json!({"expect":stale}),
    )
    .await
    .unwrap_err();
    assert_eq!(changed.code, "revision_changed", "{changed:?}");
    assert_eq!(
        changed.detail.as_ref().unwrap()["head"]["incarnation"],
        head["incarnation"]
    );
    let active = call(
        &rig,
        &rig.runner,
        "session.release",
        json!({"expect":seen(&head)}),
    )
    .await
    .unwrap_err();
    assert_eq!(active.code, "run_active", "{active:?}");
    assert_eq!(active.detail, Some(json!({"state":"active"})));
    assert_eq!(
        json!(rig.runner.session(&rig.reference).unwrap().unwrap()),
        before
    );

    let pending = json!({"state":"pending"});
    assert_eq!(
        call(&rig, &rig.runner, "session.release", json!({}))
            .await
            .unwrap(),
        pending
    );
    rig.runner.sweep().await;
    assert!(alive(pid), "a release must not cut the running turn");
    let send = json!({"send_id":"late", "prompt":"too late"});
    let late = call(&rig, &rig.runner, "session.send", send).await;
    assert_eq!(late.unwrap_err().code, "session_released");

    rig.journal_prompt(&generation, true).await;
    rig.runner.sweep().await;
    assert!(!alive(pid), "an ended chat keeps no Pi");
    assert_eq!(roots(&rig)["roots"][0]["state"], "done");
    let read = call(&rig, &rig.runner, "session.read", json!({}))
        .await
        .unwrap();
    assert!(read.to_string().contains("first prompt"), "{read}");
    let waiting = call(&rig, &rig.runner, "session.head", json!({}))
        .await
        .unwrap();
    assert!(waiting["released"]["at_ms"].is_u64(), "{waiting}");
    // Its Pi was stopped on purpose, so the chat is idle and nobody waits for a lost host.
    let status = call(&rig, &rig.runner, "run.status", json!({})).await;
    assert_eq!(status.unwrap(), json!({"state":"idle"}));
    // The grace time and Astrocyte's read are both still to come, however often it is asked.
    rig.supervisor.maintain_billing();
    assert_eq!(
        call(&rig, &rig.runner, "session.release", json!({}))
            .await
            .unwrap(),
        pending
    );
    let paths = &generation.request.paths;
    assert!(paths.session_file.exists());

    assert_eq!(rig.supervisor.readers_done_for_test(), 1);
    // The billing sweep alone must leave a journal the chat is still read from.
    rig.supervisor.maintain_billing();
    assert!(paths.session_file.exists());
    assert_eq!(
        call(&rig, &rig.runner, "session.release", json!({}))
            .await
            .unwrap(),
        json!({"state":"deleted"})
    );
    assert_eq!(
        call(&rig, &rig.runner, "session.release", json!({}))
            .await
            .unwrap(),
        json!({"state":"absent"})
    );
    let gone = call(&rig, &rig.runner, "session.head", json!({})).await;
    assert_eq!(gone.unwrap_err().code, "unknown_session");
    assert!(!paths.session_file.parent().unwrap().exists());
    assert!(!paths.launch_dir.exists());
    assert_eq!(roots(&rig)["roots"], json!([]));
    assert_eq!(
        open_tests::tables_holding(&rig.fixture, "first prompt"),
        Vec::<String>::new()
    );
    rig.close().await;
}

/// A module that goes away between stopping the Pi and erasing the chat leaves the rest to
/// the next one, which needs no other call for it.
#[tokio::test]
async fn pi_session_release_is_finished_after_a_module_restart() {
    let mut rig = SessionRig::new();
    let (generation, pid, _) = rig.first_prompt().await;
    rig.journal_prompt(&generation, true).await;
    assert_eq!(
        call(&rig, &rig.runner, "session.release", json!({}))
            .await
            .unwrap(),
        json!({"state":"pending"})
    );
    assert!(!alive(pid));
    let folder = generation.request.paths.session_file.parent().unwrap();
    assert!(folder.is_dir());

    let next = restart::Restarted::new(&rig).await;
    let hosted = crate::pi_hosted::supervise::start_with(next.settings(&rig));
    rig.supervisor = next.host.session_supervisor().unwrap();
    rig.supervisor.await_startup().await.unwrap();
    let read = call(&rig, &next.runner, "session.read", json!({}))
        .await
        .unwrap();
    assert!(read.to_string().contains("first prompt"), "{read}");
    assert!(
        rig.supervisor.room.lock().unwrap().slots.is_empty(),
        "reading a released chat started a Pi"
    );
    let status = call(&rig, &next.runner, "run.status", json!({})).await;
    assert_eq!(status.unwrap(), json!({"state":"idle"}));
    assert_eq!(rig.supervisor.readers_done_for_test(), 1);
    next.runner.sweep().await;
    assert!(!folder.exists());
    let session = next.runner.session(&rig.reference).unwrap().unwrap();
    assert!(next
        .runner
        .cleanup_complete(&rig.reference, &session.lineage)
        .unwrap());
    assert_eq!(
        open_tests::tables_holding(&rig.fixture, "first prompt"),
        Vec::<String>::new()
    );
    hosted.shutdown().await;
}
