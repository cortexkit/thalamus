use super::*;
use cortexkit_role_llm_runner::{errors, ops};
use thalamus_harness_archive::MODEL_RUNNER as FOREIGN;
use thalamus_high_water::restore_install::{FileId, RESTORE_FROM_BACKUP};

const EXPORT: &str = "harness_move.export";
const LEAVE: &str = ops::SEALED_HISTORY_LEAVE;
const OLD_MOVE: &str = "old-move";
const RESTORE_MOVE: &str = "restore:run:agent";

fn marker(world: &World) -> (PathBuf, PathBuf, Vec<u8>) {
    let path: String = world
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT file FROM pragma_database_list WHERE name='main'",
                [],
                |row| row.get(0),
            )
        })
        .unwrap();
    let path = PathBuf::from(path);
    let marker = path.with_file_name(RESTORE_FROM_BACKUP);
    let contents = serde_json::to_vec(&json!({"placement": uuid::Uuid::new_v4(),
        "file": FileId::of(&path).unwrap(), "sessions": []}))
    .unwrap();
    (path, marker, contents)
}

fn restore(world: &World) -> Arc<Runner> {
    let (path, marker, contents) = marker(world);
    std::fs::write(&marker, contents).unwrap();
    crate::restore_install::finish_backup_restore(&world.store, &path, |_| {}).unwrap();
    assert!(!marker.exists());
    world.runner()
}

fn rows(world: &World) -> Vec<(String, i64)> {
    world.store.with_read(|conn| {
        conn.prepare("SELECT session_ref,last_activity FROM harness_runner_restored_session ORDER BY session_ref")?
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?.collect()
    }).unwrap()
}

fn request(move_id: &str, key: &str) -> Value {
    json!({"move_id": move_id, "request_key": key})
}

/// Whether a turn is at work in the chat `reference`.
fn set_running(world: &World, reference: &str, running: bool) {
    let sql = if running {
        "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
         VALUES (?1,'running',1000,'{}','{\"state\":\"active\"}')"
    } else {
        "DELETE FROM harness_runner_run WHERE session_ref=?1 AND run_id='running'"
    };
    let changed = world
        .store
        .with_conn_fenced(|tx| tx.execute(sql, [reference]));
    assert_eq!(changed.unwrap(), 1);
}

/// A finished turn. The test harness indexes scripted turns without admitting a send, so the
/// recorded activity is advanced separately, as send admission does for a new message.
async fn write_message(world: &World, rig: &mut Rig) {
    take_turns(rig, 1).await;
    world
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "UPDATE harness_runner_session SET record=json_set(record,'$.last_activity',
         json_extract(record,'$.last_activity')+1) WHERE session_ref=?1",
                [&rig.key],
            )
        })
        .unwrap();
    end_turn(&rig.runner, &rig.key);
}

async fn exported(rig: &Rig, move_id: &str) -> Value {
    let owner = owner_of(rig);
    let frozen = freeze(&rig.runner, &owner, move_id, FOREIGN).await.unwrap();
    let mut export = export_request(move_id, &frozen);
    export["reader"] = json!(FOREIGN);
    call(&rig.runner, &owner, EXPORT, export).await.unwrap();
    frozen
}

async fn left_foreign(rig: &Rig) -> Value {
    let frozen = exported(rig, OLD_MOVE).await;
    assert_eq!(
        call(
            &rig.runner,
            &owner_of(rig),
            LEAVE,
            request(OLD_MOVE, "leave")
        )
        .await
        .unwrap(),
        json!({})
    );
    frozen
}

#[tokio::test]
async fn restored_move_foreign_source_reopens_after_restart_and_seals_again() {
    for (id, restart) in [(OLD_MOVE, true), (RESTORE_MOVE, false)] {
        let (world, mut rig) = usual(Shape::Opencode2).await;
        let older = sealed_parts(&left_foreign(&rig).await);
        let owner = owner_of(&rig);
        let abort = request(id, "after-restore");
        rig.runner = restore(&world);
        let recovers = |runner: &Runner| {
            let status = runner.recovery_status();
            let mut pending = status["pending"].as_array().unwrap().iter();
            pending.any(|entry| entry["session_ref"] == rig.key)
        };
        // A start leaves a chat that left alone.
        rig.runner.recover().await.unwrap();
        assert!(!recovers(&rig.runner));
        assert_eq!(
            call(&rig.runner, &owner, ABORT, abort.clone())
                .await
                .unwrap(),
            json!({"lifted": "left"})
        );
        // Its host doesn't have the chat either, until a recovery hands it over.
        assert!(recovers(&rig.runner));
        assert!(rows(&world).is_empty());
        assert!(find(&world.root(), "package.jsonl").is_empty());
        if restart {
            rig.runner = world.runner();
        }
        assert_eq!(
            call(&rig.runner, &owner, ABORT, abort).await.unwrap(),
            json!({"lifted": "left"})
        );
        assert!(!rig.runner.is_held(&rig.key));
        assert!(!rig.runner.has_left(&rig.key));
        take_turns(&mut rig, 4).await;
        rig.hand_over(4).await;
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        let newer = sealed_parts(&exported(&rig, "next-move").await);
        check_successor(&older, &newer).unwrap();
        assert!(newer.last().unwrap().through.ordinal > older.last().unwrap().through.ordinal);
    }
}

#[tokio::test]
async fn restored_move_foreign_source_stays_left_without_restore_or_after_confirmation() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    left_foreign(&rig).await;
    let owner = owner_of(&rig);
    let abort = request(OLD_MOVE, "abort");
    let before = call(&rig.runner, &owner, ABORT, abort.clone())
        .await
        .unwrap_err();
    assert_eq!(before.code, errors::HARNESS_MOVE_STARTED);
    let remiss = call(
        &rig.runner,
        &owner,
        ABORT,
        request(RESTORE_MOVE, "not-restored"),
    )
    .await
    .unwrap();
    assert_eq!(remiss, json!({}));
    rig.runner = restore(&world);
    assert_eq!(rows(&world).len(), 1);
    // The original leave reply came back with the database, too.
    assert_eq!(
        call(&rig.runner, &owner, LEAVE, request(OLD_MOVE, "leave"))
            .await
            .unwrap(),
        json!({})
    );
    assert!(rows(&world).is_empty());
    rig.runner = world.runner();
    assert_eq!(
        call(&rig.runner, &owner, ABORT, abort)
            .await
            .unwrap_err()
            .code,
        before.code
    );
    assert_eq!(
        call(
            &rig.runner,
            &owner,
            ABORT,
            request(RESTORE_MOVE, "confirmed")
        )
        .await
        .unwrap(),
        json!({})
    );
    assert_left(&rig).await;
}

#[tokio::test]
async fn restored_move_unfrozen_source_can_be_left_once_and_replays() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    end_turn(&rig.runner, &rig.key);
    let owner = owner_of(&rig);
    rig.runner = restore(&world);
    // Nothing to undo on the restored chat, and a read doesn't use up its restore row.
    assert_eq!(
        call(
            &rig.runner,
            &owner,
            ABORT,
            request(RESTORE_MOVE, "not-held")
        )
        .await
        .unwrap(),
        json!({})
    );
    dispatch(&rig.runner, &owner, "session.head", json!({}))
        .await
        .unwrap();
    let leave = request("unseen", "leave");
    assert_eq!(
        call(&rig.runner, &owner, LEAVE, leave.clone())
            .await
            .unwrap(),
        json!({})
    );
    assert_only_answers_what_was(&rig).await;
    rig.runner = world.runner();
    assert_only_answers_what_was(&rig).await;
    assert_eq!(
        call(&rig.runner, &owner, LEAVE, leave).await.unwrap(),
        json!({})
    );
    assert_eq!(
        call(
            &rig.runner,
            &owner,
            ABORT,
            request(RESTORE_MOVE, "too-late")
        )
        .await
        .unwrap(),
        json!({})
    );
    assert!(rows(&world).is_empty());
}

#[tokio::test]
async fn restored_move_leave_requires_owner_idle_unchanged_source_and_no_other_hold() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    end_turn(&rig.runner, &rig.key);
    let owner = owner_of(&rig);
    rig.runner = restore(&world);
    let restored = rows(&world);
    let leave = request("unseen", "leave");
    let mut stranger = owner.clone();
    stranger.principal = Some(Principal::Reserved {
        module_id: "stranger".into(),
    });
    assert_eq!(
        call(&rig.runner, &stranger, LEAVE, leave.clone())
            .await
            .unwrap_err()
            .code,
        errors::HARNESS_MOVE_NOT_PERMITTED
    );

    set_running(&world, &rig.key, true);
    assert_eq!(
        call(&rig.runner, &owner, LEAVE, leave.clone())
            .await
            .unwrap_err()
            .code,
        "session_not_frozen"
    );
    assert!(!rig.runner.is_held(&rig.key));
    set_running(&world, &rig.key, false);

    write_message(&world, &mut rig).await;
    assert_ne!(
        rig.runner.session(&rig.key).unwrap().unwrap().last_activity,
        restored[0].1 as u64
    );
    assert_eq!(
        call(&rig.runner, &owner, LEAVE, leave.clone())
            .await
            .unwrap_err()
            .code,
        "session_not_frozen"
    );
    assert!(!rig.runner.is_held(&rig.key));
    assert_eq!(rows(&world), restored);

    // The next restore makes it eligible again, but can't replace another move's freeze.
    rig.runner = restore(&world);
    freeze(&rig.runner, &owner, "another", CLAUDE_CODE)
        .await
        .unwrap();
    assert_eq!(
        call(&rig.runner, &owner, LEAVE, leave)
            .await
            .unwrap_err()
            .code,
        "session_not_frozen"
    );
    assert!(!rig.runner.has_left(&rig.key));
    assert_eq!(rows(&world).len(), 1);
}

#[tokio::test]
async fn restored_move_frozen_source_and_restore_prefix_misses() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    freeze(&rig.runner, &owner, OLD_MOVE, CLAUDE_CODE)
        .await
        .unwrap();
    rig.runner = restore(&world);
    let mut stranger = owner.clone();
    stranger.stamp.as_mut().unwrap().attributes.run_id = Some("not-the-owner".into());
    let abort = request(RESTORE_MOVE, "restored");
    assert_eq!(
        call(&rig.runner, &stranger, ABORT, abort.clone())
            .await
            .unwrap_err()
            .code,
        errors::HARNESS_MOVE_NOT_PERMITTED
    );
    assert_eq!(
        call(
            &rig.runner,
            &owner,
            ABORT,
            request("unknown", "not-restore")
        )
        .await
        .unwrap(),
        json!({})
    );
    assert!(rig.runner.check_move_intake(&rig.key).is_err());
    assert_eq!(rows(&world).len(), 1);
    assert_eq!(
        call(&rig.runner, &owner, ABORT, abort.clone())
            .await
            .unwrap(),
        json!({"lifted": "frozen"})
    );
    rig.runner = world.runner();
    assert_eq!(
        call(&rig.runner, &owner, ABORT, abort).await.unwrap(),
        json!({"lifted": "frozen"})
    );
    assert_eq!(
        call(&rig.runner, &owner, ABORT, request(RESTORE_MOVE, "again"))
            .await
            .unwrap(),
        json!({})
    );
    assert!(rows(&world).is_empty());
    rig.runner.check_move_intake(&rig.key).unwrap();
}

/// Somebody used the chat after the restore and then began another switch. An undo of the
/// restored one that comes only now leaves the new switch alone.
#[tokio::test]
async fn restored_move_undo_leaves_a_switch_begun_after_new_messages() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    end_turn(&rig.runner, &rig.key);
    let owner = owner_of(&rig);
    rig.runner = restore(&world);
    write_message(&world, &mut rig).await;
    freeze(&rig.runner, &owner, "newer", CLAUDE_CODE)
        .await
        .unwrap();
    let late = request(RESTORE_MOVE, "late");
    assert_eq!(
        call(&rig.runner, &owner, ABORT, late).await.unwrap(),
        json!({})
    );
    assert!(rig.runner.check_move_intake(&rig.key).is_err());
}

/// The chat went on in its new harness, and something is at work there. The undo of the
/// restored switch would close that chat, so it does nothing until the work is over.
#[tokio::test]
async fn restored_move_undo_waits_for_the_work_of_the_chat_that_went_on() {
    let (mut world, mut first) = usual(Shape::Opencode2).await;
    let moved = move_chat(&mut world, &mut first, OLD_MOVE, CLAUDE_CODE).await;
    let second = chat_at(
        &world,
        &first,
        Shape::ClaudeCode,
        &moved.intent,
        &moved.view,
    );
    first.runner = restore(&world);
    let owner = owner_of(&first);
    set_running(&world, &second.key, true);
    let undo = |key| call(&first.runner, &owner, ABORT, request(RESTORE_MOVE, key));
    assert_eq!(undo("busy").await.unwrap(), json!({}));
    assert!(first.runner.has_left(&first.key) && !first.runner.has_left(&second.key));
    set_running(&world, &second.key, false);
    assert_eq!(undo("quiet").await.unwrap(), json!({"lifted": "left"}));
    assert!(first.runner.has_left(&second.key));
}

#[tokio::test]
async fn restored_move_local_source_uses_a_new_part_and_the_successor_stays_left() {
    let (mut world, mut first) = usual(Shape::Opencode2).await;
    let moved = move_chat(&mut world, &mut first, OLD_MOVE, CLAUDE_CODE).await;
    let mut second = chat_at(
        &world,
        &first,
        Shape::ClaudeCode,
        &moved.intent,
        &moved.view,
    );
    let (system, tools) = surface();
    second.step(&system, &tools).await;
    let border = border_of(&moved.frozen);
    let earlier = sealed_parts(&moved.frozen);
    take_turns(&mut second, 4).await;
    second.hand_over(4).await;
    second.step(&system, &tools).await;
    let grown = freeze(&second.runner, &owner_of(&second), "grew", OPENCODE2)
        .await
        .unwrap();
    assert!(border_of(&grown) > border);
    assert_eq!(sealed_parts(&grown)[0].locator, earlier[0].locator);
    call(
        &second.runner,
        &owner_of(&second),
        ABORT,
        request("grew", "unfreeze"),
    )
    .await
    .unwrap();
    first.runner = restore(&world);
    assert_eq!(
        call(
            &first.runner,
            &owner_of(&first),
            ABORT,
            request(OLD_MOVE, "regular-abort")
        )
        .await
        .unwrap_err()
        .code,
        errors::HARNESS_MOVE_STARTED
    );
    assert!(!first.runner.has_left(&second.key));
    let back = request(RESTORE_MOVE, "restore-local");
    assert_eq!(
        call(&first.runner, &owner_of(&first), ABORT, back.clone())
            .await
            .unwrap(),
        json!({"lifted": "left"})
    );
    assert!(first.runner.has_left(&second.key));
    first.runner = world.runner();
    second.runner = first.runner.clone();
    assert_left(&second).await;
    assert_eq!(
        call(&first.runner, &owner_of(&first), ABORT, back)
            .await
            .unwrap(),
        json!({"lifted": "left"})
    );

    let part = &earlier[0];
    let release = json!({"part": {"store": part.store, "locator": part.locator,
        "incarnation": part.incarnation}, "request_key": "release-shared"});
    let refused = call(
        &first.runner,
        &owner_of(&first),
        ops::SEALED_HISTORY_RELEASE_PART,
        release.clone(),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "sealed_part_in_use");
    take_turns(&mut first, 5).await;
    first.hand_over(4).await;
    first.step(&system, &tools).await;
    let fresh = exported(&first, "new-branch").await;
    let parts = sealed_parts(&fresh);
    check_successor(&earlier, &parts).unwrap();
    assert_eq!(parts.len(), earlier.len() + 1);
    assert_eq!(&parts[..earlier.len()], earlier.as_slice());
    assert_ne!(parts.last().unwrap().locator, part.locator);
    assert_eq!(parts.last().unwrap().first, border + 1);

    // Drop the freeze so the reopened source can read its own whole history.
    call(
        &first.runner,
        &owner_of(&first),
        ABORT,
        request("new-branch", "unfreeze-source"),
    )
    .await
    .unwrap();
    let last = border_of(&fresh);
    // The source still has its native rows from ordinal 1. Unlike a newly adopted
    // destination, it doesn't have to read those rows from the sealed files.
    let mut read = Vec::new();
    let mut from = Some(1);
    while let Some(at) = from {
        let page = dispatch(
            &first.runner,
            &owner_of(&first),
            "session.read",
            json!({"from_ordinal": at, "limit": 7, "include_sealed": true}),
        )
        .await
        .unwrap();
        for row in page["messages"].as_array().unwrap() {
            assert_eq!(row["ordinal"], read.len() + 1, "{row}");
            read.push(row["mid"].as_str().unwrap().to_owned());
        }
        from = page["next_from_ordinal"].as_u64();
        if let Some(next) = from {
            assert!(next > at, "{page}");
        }
    }
    let expected = mids(&first);
    assert!(read.len() as u64 >= last);
    assert_eq!(read, expected,);
    dispatch(
        &first.runner,
        &owner_of(&first),
        "session.release",
        json!({}),
    )
    .await
    .unwrap();
    assert_eq!(
        call(
            &first.runner,
            &owner_of(&first),
            ops::SEALED_HISTORY_RELEASE_PART,
            release
        )
        .await
        .unwrap(),
        json!({"released": true})
    );
    assert!(first
        .runner
        .session(&second.key)
        .unwrap()
        .unwrap()
        .expired_at
        .is_some());
}

#[tokio::test]
async fn restored_move_prefix_ignores_an_unadopted_import_and_an_agent_data_cut() {
    let (world, mut rig) = usual(Shape::Opencode2).await;
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, OLD_MOVE, CLAUDE_CODE)
        .await
        .unwrap();
    let package = call(
        &rig.runner,
        &owner,
        EXPORT,
        export_request(OLD_MOVE, &frozen),
    )
    .await
    .unwrap();
    let destination = destination_route(&owner, CLAUDE_CODE, "chat-old-move");
    let import = import_request(OLD_MOVE, CLAUDE_CODE, &frozen, &package);
    let staged = call(
        &rig.runner,
        &destination,
        "harness_move.import",
        import.clone(),
    )
    .await
    .unwrap();
    rig.runner = restore(&world);
    let before = rows_left(&world);
    assert_eq!(
        call(
            &rig.runner,
            &destination,
            ABORT,
            request(RESTORE_MOVE, "unadopted")
        )
        .await
        .unwrap(),
        json!({})
    );
    assert_eq!(before, rows_left(&world));
    assert_eq!(
        call(&rig.runner, &destination, "harness_move.import", import)
            .await
            .unwrap(),
        staged
    );
    call(&rig.runner, &owner, ABORT, request(OLD_MOVE, "ordinary"))
        .await
        .unwrap();

    drop(restore(&world));
    // A cut made after the restore is still active. The old harness-move name
    // must not be able to abort this separate move.
    world.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO runner_move_cut VALUES ('0123456789abcdef0123456789abcdef','[]','prepared')", [])?;
        tx.execute("INSERT INTO runner_move_freeze(cut_id,session_ref,runner_session,native_session)
                    VALUES ('0123456789abcdef0123456789abcdef',?1,'s','n')", [&rig.key])
    }).unwrap();
    rig.runner = world.runner();
    assert_eq!(
        call(
            &rig.runner,
            &owner,
            ABORT,
            request(RESTORE_MOVE, "inter-computer")
        )
        .await
        .unwrap(),
        json!({})
    );
    assert!(rig.runner.is_held(&rig.key));
    assert_eq!(rows(&world).len(), 1);
}

#[tokio::test]
async fn restored_move_second_restore_replaces_rows_and_marker_retry_is_idempotent() {
    let (world, rig) = usual(Shape::Opencode2).await;
    end_turn(&rig.runner, &rig.key);
    let (path, pending, contents) = marker(&world);
    let first = restore(&world);
    let old = rows(&world);
    assert_eq!(old.len(), 1);
    world.store.with_conn_fenced(|tx| {
        tx.execute("INSERT INTO harness_runner_restored_session VALUES ('from-older-restore',1)", [])?;
        tx.execute("UPDATE harness_runner_session SET record=json_set(record,'$.last_activity',8675309) WHERE session_ref=?1", [&rig.key])
    }).unwrap();
    drop(first);
    restore(&world);
    let fresh = rows(&world);
    assert_eq!(fresh, vec![(rig.key.clone(), 8675309)]);
    assert_ne!(fresh, old);

    // Fail the next cleanup step after the rows commit, leaving the marker in place.
    let warming = path.with_file_name("claude-code").join("sessions");
    std::fs::create_dir_all(warming.parent().unwrap()).unwrap();
    std::fs::write(&warming, "not a directory").unwrap();
    std::fs::write(&pending, contents).unwrap();
    assert!(crate::restore_install::finish_backup_restore(&world.store, &path, |_| {}).is_err());
    assert!(pending.is_file());
    assert_eq!(rows(&world), fresh);
    std::fs::remove_file(warming).unwrap();
    crate::restore_install::finish_backup_restore(&world.store, &path, |_| {}).unwrap();
    assert!(!pending.exists());
    assert_eq!(rows(&world), fresh);
}
