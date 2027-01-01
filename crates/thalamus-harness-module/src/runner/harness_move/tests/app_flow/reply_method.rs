use super::*;
use crate::runner::{
    self,
    store::{
        entries::{EntryInput, SourceCheckpoint},
        harness_content::{entry_digest, served_message, ContentLocator},
    },
};

async fn parked_reply_method_source(
    capture_runner: Option<&runner::Runner>,
) -> (Fixture, Binding, MoveFixture, [String; 4]) {
    let direction = Direction::ToOpenCode;
    let f =
        runner::stand_in::fixture_for_harness_move(direction.source().unwrap(), direction.target());
    let (f, mut owner, mut request) = source_with_fixture(direction, false, f, true).await;
    let mut session = f.runner.session(&request.session_ref).unwrap().unwrap();
    let reader = capture_runner.unwrap_or(&f.runner);
    reader.set_harness_move_root(f._dir.path().to_path_buf());
    let name = Uuid::nil().to_string();
    owner.identity = subc_protocol::BindIdentity::new(CLAUDE_CODE, &name);
    request.session_ref = owner.session_ref().unwrap();
    let reference = &request.session_ref;
    let file = f._dir.path().join("source-reply-method.jsonl");
    let (_, journal) = map(&[
        user("Please check."),
        assistant(
            "anthropic",
            json!([{"type":"text","text":"Checking."}, tool()]),
        ),
        assistant("anthropic", json!([{"type":"text","text":"Done."}])),
    ]);
    std::fs::write(&file, journal).unwrap();
    let mut journal = Journal::new(&file);
    journal.refresh().unwrap();
    let mids: Vec<_> = journal
        .entries(true)
        .unwrap()
        .into_iter()
        .map(|row| row.mid)
        .collect();
    let [user, stamped, result, unstamped] = mids.as_slice() else {
        panic!("expected a user, an assistant, its result and a final assistant: {mids:?}");
    };
    let rows = journal
        .transcript_rows(true, &[user, stamped, result, unstamped])
        .unwrap();
    session.session.clone_from(&name);
    session.key.clone_from(reference);
    session.host = None;
    session.parked = true;
    session.content = Some(ContentLocator::ClaudeCode {
        file,
        session: name,
    });
    reader
        .store
        .write(reference, |tx| {
            tx.put_session(&session, reader.now())?;
            let run = "historical-run";
            tx.put_run(
                run,
                &json!({"run_id":run,"lineage":session.lineage,"send_id":"historical",
            "state":"completed","reply_method":"say"}),
            )?;
            let profile = crate::compaction::ANTHROPIC_SERIALIZER_PROFILE;
            for (mid, role) in [
                (user, "user"),
                (stamped, "assistant"),
                (result, "user"),
                (unstamped, "assistant"),
            ] {
                let message = &rows[mid]["message"];
                let body = served_message(profile, session.replies().newest(), message).unwrap();
                let digest = entry_digest(&body);
                tx.append_entries_as(
                    profile,
                    &session.lineage,
                    &[EntryInput {
                        mid,
                        raw: &body.to_string(),
                        written_at: 1,
                        role,
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: &digest,
                        entry_digest: &digest,
                        run_id: (mid != unstamped).then_some(run),
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
            }
            Ok(())
        })
        .unwrap();
    request.session_name = None;
    request.through_mid = Some(unstamped.clone());
    (f, owner, request, mids.try_into().unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; synthetic parked Claude Code journal"]
async fn real_reply_method_move_to_opencode() {
    use crate::runner::tests_opencode2_real::{model, Rig};

    // The move asks for the chat's summaries, which a module without Magic Context can't answer.
    let rig = Rig::start_with("reply-method-move", Some(Default::default())).await;
    let (_source, owner, mut request, mids) = parked_reply_method_source(Some(&rig.runner)).await;
    let [user, stamped, result, unstamped] = mids.each_ref().map(String::as_str);
    request.model = serde_json::from_value(model()).unwrap();
    rig.runner.test_hold_move_source(&owner).await.unwrap();
    let transfer = stage_sealed(&rig.runner, Direction::ToOpenCode, &request)
        .await
        .unwrap();
    let list = std::fs::read(transfer["move_list"].as_str().unwrap()).unwrap();
    assert_eq!(transfer["list"]["bytes"], list.len());
    assert!(!String::from_utf8_lossy(&list).contains("reply_method"));
    let parsed: cortexkit_role_compaction::move_list::MoveList =
        serde_json::from_slice(&list).unwrap();
    let moved_mid = |mid: &str| {
        parsed
            .messages
            .iter()
            .find(|row| row.source.iter().flatten().any(|source| source.mid == mid))
            .unwrap()
            .entry
            .mid
            .as_str()
    };
    assert_eq!(moved_mid(result), moved_mid(stamped));
    let destination = transfer["session_ref_new"].as_str().unwrap();
    let pending = rig
        .runner
        .store
        .snapshot(destination, |tx| {
            tx.tx.query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [destination],
                |row| row.get::<_, Vec<u8>>(0),
            )
        })
        .unwrap();
    let pending: Value = serde_json::from_slice(&pending).unwrap();
    let table = &pending["tables"]["harness_runner_moved_message"];
    let columns = table["columns"].as_array().unwrap();
    let mid = columns.iter().position(|name| name == "mid").unwrap();
    let beside = columns.iter().position(|name| name == "beside").unwrap();
    let reply_method = |source| {
        let row = table["rows"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row[mid] == moved_mid(source))
            .unwrap();
        let beside: Value = serde_json::from_str(row[beside].as_str().unwrap()).unwrap();
        beside["facts"]["reply_method"].clone()
    };
    let facts = json!({"stamped":reply_method(stamped), "unstamped":reply_method(unstamped), "user":reply_method(user)});
    let enabled = runner::declared_host_groups(CLAUDE_CODE).contains(&"reply_method");
    assert_eq!(
        facts,
        json!({"stamped":enabled.then_some("say"),"unstamped":null,"user":null})
    );
    rig.runner
        .abort_translation(Abort {
            session_ref: request.session_ref,
        })
        .await
        .unwrap();
    rig.shutdown().await;
}
