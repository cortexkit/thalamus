use super::*;

fn name(binding: &Binding, hashed: &Ref) -> Ref {
    Ref::new(&hashed.ref_kind, &binding.identity.session)
}

fn name_the_existing_cut(f: &Fixture, name: &Ref) {
    // Set up the earlier steps using hashes so each test exercises its own name lookup.
    // A name-based cut has the same freeze and export proof rows but records the name
    // in the wire ref set against which the next step is checked.
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE runner_move_cut SET refs=?1 WHERE cut_id=?2",
                rusqlite::params![json!([name]).to_string(), CUT],
            )
        })
        .unwrap();
}

#[tokio::test]
async fn busy_resolves_the_registered_name_and_echoes_an_unknown_one() {
    let (f, binding, hashed, receipt) = start_with_receipt().await;
    let name = name(&binding, &hashed);
    assert_eq!(
        cut(&f.runner, "busy", &name).await.unwrap()["refs"][0]["detail"],
        json!({"run_id": receipt["run_id"]})
    );
    let unknown = Ref::new(&name.ref_kind, "unknown-session-name");
    let error = cut(&f.runner, "busy", &unknown).await.unwrap_err();
    let hashed_unknown = Ref::new(
        &name.ref_kind,
        crate::runner::route_session_ref("opencode2", &unknown.r#ref),
    );
    let expected = cut(&f.runner, "busy", &hashed_unknown).await.unwrap_err();
    assert_eq!(error.code, RefusalCode::UnknownRef);
    assert_eq!(error.code, expected.code);
    assert_eq!(error.message, expected.message);
    assert_eq!(error.detail.unwrap()["ref"], unknown.r#ref);
}

#[tokio::test]
async fn prepare_echoes_the_registered_name_and_freezes_the_hashed_key() {
    let (f, binding, hashed) = idle_export().await;
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &hashed).await;
    let name = name(&binding, &hashed);
    let prepared = cut(&f.runner, "prepare", &name).await.unwrap();
    let item = &prepared["items"][0];
    assert_eq!(item["ref"], name.r#ref);
    assert_eq!(item["ref_kind"], name.ref_kind);
    assert_eq!(item["sessionRef"], hashed.r#ref);
    assert_eq!(item["stream"], format!("reserved:{MODULE_ID}"));
    assert_send_refused(&f, &binding).await;
}

#[tokio::test]
async fn export_with_the_registered_name_confirms_the_hashed_stream() {
    let (f, binding, hashed) = idle_export().await;
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &hashed).await;
    let name = name(&binding, &hashed);
    let prepared = cut(&f.runner, "prepare", &hashed).await.unwrap();
    name_the_existing_cut(&f, &name);
    let mismatch = cut(&f.runner, "export", &hashed).await.unwrap_err();
    assert_eq!(mismatch.code, RefusalCode::InvalidState);
    assert_eq!(
        cut(&f.runner, "export", &name).await.unwrap(),
        json!({"items":[{"sessionRef":hashed.r#ref,"endOffset":prepared["items"][0]["endOffset"]}]}),
    );
}

#[tokio::test]
async fn abort_with_the_registered_name_thaws_the_hashed_key() {
    let (f, binding, hashed) = idle_export().await;
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &hashed).await;
    let name = name(&binding, &hashed);
    cut(&f.runner, "prepare", &hashed).await.unwrap();
    name_the_existing_cut(&f, &name);
    assert_send_refused(&f, &binding).await;
    assert_eq!(cut(&f.runner, "abort", &name).await.unwrap(), json!({}));
    assert_eq!(
        cut(&f.runner, "busy", &hashed).await.unwrap(),
        json!({"refs":[{"state":"idle"}]})
    );
}

#[tokio::test]
async fn release_with_the_registered_name_closes_the_hashed_key() {
    let (f, binding, hashed) = idle_export().await;
    let _producer = stream(&f, &Arc::new(StandInDoor::new()), &hashed).await;
    let name = name(&binding, &hashed);
    cut(&f.runner, "prepare", &hashed).await.unwrap();
    cut(&f.runner, "export", &hashed).await.unwrap();
    name_the_existing_cut(&f, &name);
    let release = Request::decode(
        "agent_data.release",
        &json!({"cutId":CUT,"refs":[name],"holder":"receiver-author"}),
    )
    .unwrap();
    assert_eq!(
        f.runner.agent_data(release).await.unwrap(),
        json!({"enforced":true})
    );
    let refusal = Box::pin(f.call(&binding, ops::SESSION_SEND, send("Not here", "closed")))
        .await
        .unwrap_err();
    assert_eq!(
        refusal.code,
        cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE
    );
}

#[tokio::test]
async fn diverged_with_the_registered_name_distinguishes_a_held_session_from_absence() {
    let (f, binding, hashed) = idle_export().await;
    let name = name(&binding, &hashed);
    for (reference, state) in [
        (&name, "unknown"),
        (&hashed, "unknown"),
        (&Ref::new(&name.ref_kind, "not-held"), "at_cut"),
    ] {
        assert_eq!(
            cut(&f.runner, "diverged", reference).await.unwrap(),
            json!({"refs":[{"state":state}]})
        );
    }
}
