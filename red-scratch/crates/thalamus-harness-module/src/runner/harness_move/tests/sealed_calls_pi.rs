//! The move calls into Pi: the journal that a move publishes for the new session, what an
//! abort does with it, and who may write it.
use super::*;

/// Freeze, export and import `rig`'s chat into Pi, and where its new journal is.
async fn staged_in_pi(rig: &Rig, world: &World) -> (Binding, Value, PathBuf) {
    let owner = owner_of(rig);
    let frozen = freeze(&rig.runner, &owner, "one", PI).await.unwrap();
    let package = call(
        &rig.runner,
        &owner,
        "harness_move.export",
        export_request("one", &frozen),
    )
    .await
    .unwrap();
    let route = destination_route(&owner, PI, "chat-one");
    let import = import_request("one", PI, &frozen, &package);
    call(&rig.runner, &route, "harness_move.import", import)
        .await
        .unwrap();
    let journal = hosts()
        .import_pi_path(&world.root(), &route.session_ref().unwrap())
        .unwrap();
    (route, frozen, journal)
}

async fn abort(rig: &Rig, binding: &Binding, key: &str) -> Result<Value, Refusal> {
    let request = json!({"move_id": "one", "request_key": key});
    call(&rig.runner, binding, ABORT, request).await
}

/// The files under `root` that belong to a move or to Pi.
fn left_over(world: &World) -> Vec<PathBuf> {
    fn walk(folder: &Path, found: &mut Vec<PathBuf>) {
        for entry in std::fs::read_dir(folder).into_iter().flatten() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                walk(&path, found);
            } else {
                found.push(path);
            }
        }
    }
    let mut found = Vec::new();
    let journal = hosts().import_pi_path(&world.root(), "any").unwrap();
    walk(journal.parent().unwrap().parent().unwrap(), &mut found);
    walk(&world.root().join("harness-moves"), &mut found);
    found.retain(|path| !path.ends_with("package/package.jsonl"));
    found
}

#[tokio::test]
async fn a_chat_moves_to_pi_and_reads_its_old_messages_there() {
    let (system, tools) = surface();
    for from in [Shape::Opencode2, Shape::ClaudeCode] {
        let (mut world, mut first) = usual(from).await;
        let ids = mids(&first);
        let moved = move_chat(&mut world, &mut first, "one", PI).await;
        assert_left(&first).await;
        let border = border_of(&moved.frozen);
        let mut second = chat_at(&world, &first, Shape::Pi, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        let read = closed_messages(&second.runner, &owner_of(&second), border).await;
        let read_ids: Vec<String> = read.iter().map(|row| row.1.clone()).collect();
        assert_eq!(read_ids, ids[..border as usize], "{from:?}");

        // The chat goes on in Pi's own file, closes more messages, and still reads the old ones.
        let before = mids(&second).len();
        take_turns(&mut second, 3).await;
        second.hand_over(4).await;
        second.step(&system, &tools).await;
        let index = second.runner.stored_entry_index(&second.key).unwrap();
        let numbered: Vec<(u64, String)> = index
            .iter()
            .map(|entry| (entry.ordinal, entry.mid.clone()))
            .collect();
        let expected: Vec<(u64, String)> = (border + 1..).zip(mids(&second)).collect();
        assert_eq!(numbered, expected, "{from:?}");
        assert!(numbered.len() > before);
        second.runner = world.runner();
        let again = closed_messages(&second.runner, &owner_of(&second), border).await;
        assert_eq!(again, read, "{from:?}");

        // It switches on from there, from the file that the move and Pi wrote together.
        let ids: Vec<String> = numbered.into_iter().map(|(_, mid)| mid).collect();
        let on = move_chat(&mut world, &mut second, "two", from.harness()).await;
        let last = border_of(&on.frozen);
        assert!(last > border, "{from:?}");
        let mut third = chat_at(&world, &second, from, &on.intent, &on.view);
        third.step(&system, &tools).await;
        let all = closed_messages(&third.runner, &owner_of(&third), last).await;
        assert_eq!(all[..border as usize], read, "{from:?}");
        let closed_on_pi: Vec<&String> = all[border as usize..].iter().map(|row| &row.1).collect();
        let expected: Vec<&String> = ids[..(last - border) as usize].iter().collect();
        assert_eq!(closed_on_pi, expected, "{from:?}");
    }
}

/// An abort before the start takes the new session's journal away, whichever side asks, and
/// only once no Pi can write it any more.
#[tokio::test]
async fn an_abort_leaves_no_journal_behind() {
    for (at_source, touched) in [(true, false), (false, false), (true, true)] {
        let case = format!("asked at the source: {at_source}, opened before: {touched}");
        let (world, mut rig) = usual(Shape::ClaudeCode).await;
        let owner = owner_of(&rig);
        let (route, _, journal) = staged_in_pi(&rig, &world).await;
        assert!(journal.exists(), "{case}");
        if touched {
            // A start that failed after Pi had opened the file: Pi notes its model there.
            let mut file = std::fs::File::options()
                .append(true)
                .open(&journal)
                .unwrap();
            writeln!(
                file,
                "{}",
                json!({"type":"model_change","id":"0a1b2c3d","provider":"anthropic"})
            )
            .unwrap();
        }
        world.moves.pi_runs.store(true, Ordering::SeqCst);
        let asker = if at_source { &owner } else { &route };
        abort(&rig, asker, "early").await.unwrap_err();
        assert!(journal.exists(), "{case}: a Pi may still write it");
        world.moves.pi_runs.store(false, Ordering::SeqCst);

        rig.runner = world.runner();
        abort(&rig, asker, "abort").await.unwrap();
        assert_eq!(
            *world.moves.pi.lock().unwrap(),
            std::slice::from_ref(&journal)
        );
        assert!(!journal.exists(), "{case}");
        assert!(!journal.parent().unwrap().exists(), "{case}");
        assert_eq!(left_over(&world), Vec::<PathBuf>::new(), "{case}");
        // The source goes on, or takes another try.
        if at_source {
            rig.runner.check_move_intake(&rig.key).unwrap();
        }
        let (_, _, again) = staged_in_pi_again(&rig, &world, at_source).await;
        assert!(again.exists(), "{case}");
    }
}

/// Another try after an abort. One that kept the freeze imports the same package again.
async fn staged_in_pi_again(rig: &Rig, world: &World, thawed: bool) -> (Binding, Value, PathBuf) {
    if thawed {
        let owner = owner_of(rig);
        let frozen = freeze(&rig.runner, &owner, "two", PI).await.unwrap();
        let request = export_request("two", &frozen);
        let package = call(&rig.runner, &owner, "harness_move.export", request)
            .await
            .unwrap();
        let route = destination_route(&owner, PI, "chat-two");
        let import = import_request("two", PI, &frozen, &package);
        call(&rig.runner, &route, "harness_move.import", import)
            .await
            .unwrap();
        let journal = hosts()
            .import_pi_path(&world.root(), &route.session_ref().unwrap())
            .unwrap();
        return (route, frozen, journal);
    }
    let owner = owner_of(rig);
    let frozen = freeze(&rig.runner, &owner, "one", PI).await.unwrap();
    let package = call(
        &rig.runner,
        &owner,
        "harness_move.export",
        export_request("one", &frozen),
    )
    .await
    .unwrap();
    let route = destination_route(&owner, PI, "chat-one");
    let mut import = import_request("one", PI, &frozen, &package);
    import["request_key"] = json!("one/import again");
    call(&rig.runner, &route, "harness_move.import", import)
        .await
        .unwrap();
    let journal = hosts()
        .import_pi_path(&world.root(), &route.session_ref().unwrap())
        .unwrap();
    (route, frozen, journal)
}

/// The module stopped after it gave the journal its final name and before it recorded that.
#[tokio::test]
async fn an_abort_after_a_stop_between_publish_and_commit_takes_the_journal_away() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    let (route, _, journal) = staged_in_pi(&rig, &world).await;
    let (intent, ready) = staged(&rig);
    let destination = route.session_ref().unwrap();
    world
        .store
        .with_conn_fenced(|tx| {
            for table in [
                "harness_runner_pending_import",
                "harness_runner_closed_session",
            ] {
                tx.execute(
                    &format!("DELETE FROM {table} WHERE session_ref=?1"),
                    [&destination],
                )?;
            }
            state::stage(tx, &intent, Phase::Ready, Some(ready))
        })
        .unwrap();
    rig.runner = world.runner();
    assert!(journal.exists());
    abort(&rig, &owner_of(&rig), "abort").await.unwrap();
    assert!(!journal.exists());
    // The chat's name is an ordinary one again, and no owner starts a Pi of its own.
    let start = json!({"plan": {}, "send_id": "late", "model": model(PI)});
    let refused = dispatch(&rig.runner, &route, "harness.host_start", start)
        .await
        .unwrap_err();
    assert_eq!(refused.detail, Some(json!({"field": "method"})));
    assert_eq!(left_over(&world), Vec::<PathBuf>::new());
    rig.runner.check_move_intake(&rig.key).unwrap();
}

/// A file somebody else put in the journal's place is neither taken for it nor deleted.
#[tokio::test]
async fn an_abort_never_deletes_a_file_the_move_did_not_write() {
    let (world, rig) = usual(Shape::Opencode2).await;
    let (_, _, journal) = staged_in_pi(&rig, &world).await;
    let written = std::fs::read(&journal).unwrap();
    let mut changed = written.clone();
    changed.truncate(written.len() - 2);
    std::fs::write(&journal, &changed).unwrap();
    let refused = abort(&rig, &owner_of(&rig), "abort").await.unwrap_err();
    assert_eq!(refused.code, "unavailable", "{refused:?}");
    assert_eq!(std::fs::read(&journal).unwrap(), changed);
}

/// Exactly one start writes the journal: another one of the same session, with its own key or
/// plan, launches nothing, and one whose Pi opened another file is refused.
#[tokio::test]
async fn a_second_start_never_writes_into_the_same_journal() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    let (mut route, _, journal) = staged_in_pi(&rig, &world).await;
    let (intent, ready) = staged(&rig);
    let stamp = route.stamp.as_mut().unwrap();
    stamp.kind = subc_protocol::scope::ScopeKind::Head;
    stamp.owner_authorized = true;
    stamp.attributes.agent_id = Some(intent.agent.clone());
    stamp.project_id.clone_from(&intent.project);
    route.set_folder(&intent.folder);
    let view = json!({"view": first_view(1, &ready.cut)});
    call(&rig.runner, &route, INSTALL_FIRST_VIEW, view)
        .await
        .unwrap();

    let harness = world.harnesses[PI].clone();
    harness.launches.store(true, Ordering::SeqCst);
    let mut plan = crate::runner::tests_opencode2_real::plan(&["prefrontal-core"]);
    plan["compaction_item"] = json!({"provider": "magic-context", "preset": "head"});
    let start = |key: &str| json!({"plan": plan, "send_id": key, "model": model(PI)});
    let content = |file: PathBuf| ContentLocator::Pi {
        file,
        session: intent.native(),
    };
    let written = std::fs::read(&journal).unwrap();

    let other = world.root().join("other.jsonl");
    std::fs::write(&other, &written).unwrap();
    *harness.content.lock().unwrap() = Some(content(other));
    let refused = dispatch(&rig.runner, &route, "harness.host_start", start("wrong")).await;
    assert_eq!(refused.unwrap_err().code, "unavailable");

    *harness.content.lock().unwrap() = Some(content(journal.clone()));
    let (one, two) = tokio::join!(
        dispatch(&rig.runner, &route, "harness.host_start", start("one")),
        dispatch(&rig.runner, &route, "harness.host_start", start("two")),
    );
    assert_eq!(one.unwrap()["started"], true);
    assert_eq!(two.unwrap()["started"], true);
    rig.runner = world.runner();
    let again = dispatch(&rig.runner, &route, "harness.host_start", start("three")).await;
    assert_eq!(again.unwrap()["started"], true);
    // The refused start and the one that counts.
    assert_eq!(harness.launched.lock().unwrap().len(), 2);
    assert_eq!(std::fs::read(&journal).unwrap(), written);
    // From here on there is no way back, and the journal stays.
    let late = abort(&rig, &route, "late").await.unwrap_err();
    assert_eq!(late.code, "harness_move_started");
    assert!(journal.exists());
}
