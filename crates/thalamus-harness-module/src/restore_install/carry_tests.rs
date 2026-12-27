use super::*;

#[path = "carry_table_tests.rs"]
mod table_tests;

fn computer() -> tempfile::TempDir {
    tempfile::tempdir_in(std::env::temp_dir().canonicalize().unwrap()).unwrap()
}

fn runner(dir: tempfile::TempDir) -> Fixture {
    crate::runner_assembly::use_for_stand_in();
    let (store, ledger, _) = crate::wire::open_ledger(&retention_ack(dir.path())).unwrap();
    let f = stand_in::fixture_over(dir, OPENCODE2, &[OPENCODE2], store, ledger);
    f.clock.store(crate::now().0, Ordering::SeqCst);
    f
}

fn close(f: Fixture) -> tempfile::TempDir {
    f.ledger
        .lock()
        .unwrap()
        .high_water()
        .unwrap()
        .close()
        .unwrap();
    f._dir
}

fn handoff(dir: &Path) -> PathBuf {
    payer(dir);
    let folder = dir.join("handoff");
    back_up(dir, &folder);
    folder
}

fn place(folder: &Path, live: &Path) {
    assert_eq!(restore(&[folder.as_ref(), "--json".as_ref()], live), 0);
}

#[tokio::test]
async fn carry_reads_both_chats_and_keeps_the_waiting_send_run_and_history_version() {
    let old = runner(computer());
    *old.host.next.lock().unwrap() = 1000;
    send(
        &old,
        "backup-chat",
        "First message in the backup.",
        "old-first",
    )
    .await;
    answer(&old, "backup-chat").await;
    let old_host = old.host.clone();
    let old = close(old);
    let backup = handoff(old.path());

    let here = runner(computer());
    *here.host.next.lock().unwrap() = 2000;
    send(
        &here,
        "local-chat",
        "First message made here.",
        "here-first",
    )
    .await;
    send(&here, "local-chat", WAITING, "here-waiting").await;
    assert_eq!(handed(&here, WAITING), 0);
    let reference = reference("local-chat");
    let version = here
        .runner
        .session(&reference)
        .unwrap()
        .unwrap()
        .history_version;
    let open = runs(&here, "local-chat");
    assert!(open.iter().any(|run| run.state == "active"), "{open:?}");
    let here_host = here.host.clone();
    let native = |host: &stand_in::StandInHost| {
        (
            std::mem::take(&mut *host.sessions.lock().unwrap()),
            std::mem::take(&mut *host.keys.lock().unwrap()),
            std::mem::take(&mut *host.references.lock().unwrap()),
        )
    };
    let records = [native(&old_host), native(&here_host)];
    drop(old_host);
    drop(here_host);
    let here = close(here);

    place(&backup, here.path());
    let restored = runner(here);
    *restored.host.next.lock().unwrap() = 3000;
    for (sessions, keys, references) in records {
        restored.host.sessions.lock().unwrap().extend(sessions);
        restored.host.keys.lock().unwrap().extend(keys);
        restored.host.references.lock().unwrap().extend(references);
    }
    let session = restored.runner.session(&reference).unwrap().unwrap();
    assert_eq!(session.history_version, version);
    assert_eq!(runs(&restored, "local-chat")[0].state, open[0].state);
    let waiting = restored
        .call(
            &chat("local-chat"),
            "session.send_status",
            json!({"send_id":"here-waiting"}),
        )
        .await
        .unwrap();
    assert_ne!(waiting["delivered"]["as"], "unknown", "{waiting}");
    for (name, first) in [
        ("local-chat", "First message made here."),
        ("backup-chat", "First message in the backup."),
    ] {
        let history = restored
            .call(
                &chat(name),
                "session.read",
                json!({"from_ordinal": 1, "limit": 1}),
            )
            .await
            .unwrap();
        assert!(history.to_string().contains(first), "{name}: {history}");
    }
    answer(&restored, "local-chat").await;
    restored.handover_finished(&reference).await;
    restored.observe(&reference).await;
    assert_eq!(handed(&restored, WAITING), 1);
}

fn insert_chat(path: &Path, name: &str, value: &str, moved: bool) {
    let db = rusqlite::Connection::open(path.join("store.db")).unwrap();
    let record = json!({"session":name,"harness":"opencode2","lineage":name,"last_activity":1,"marker":value});
    db.execute(
        "INSERT INTO harness_runner_session VALUES (?1,?2,1)",
        [name, &record.to_string()],
    )
    .unwrap();
    if moved {
        db.execute(
            "INSERT INTO runner_move_cut VALUES ('a-cut','{}','released')",
            [],
        )
        .unwrap();
        db.execute(
            "INSERT INTO runner_move_freeze VALUES (?1,'a-cut',?1,?1)",
            [name],
        )
        .unwrap();
    }
}

fn marker(dir: &Path, key: &str) -> String {
    rusqlite::Connection::open(dir.join("store.db")).unwrap().query_row(
        "SELECT json_extract(record,'$.marker') FROM harness_runner_session WHERE session_ref=?1", [key], |r| r.get(0),
    ).unwrap()
}

#[tokio::test]
async fn carry_copies_readable_sealed_history_and_counts_its_files() {
    use cortexkit_role_compaction::{
        part::{Part, PartBody},
        read::{Entry, Role},
    };
    use thalamus_harness_archive::{DeploymentKey, NeutralMessage, PartName, Store};
    let old = close(runner(computer()));
    let live = close(runner(computer()));
    insert_chat(live.path(), "local", "here", false);
    let archive =
        |dir: &Path| Store::open(dir.join("closed-history"), DeploymentKey::new(1, &[19; 32]));
    let part = {
        let archive = archive(live.path());
        let name = PartName {
            project_root: "closed-history".into(),
            harness: "thalamus-harness".into(),
            session: "part-here".into(),
        };
        let mut writer = archive.open_writer(name, 1, 0).await.unwrap();
        let body = Part::new(
            "words",
            PartBody::Text {
                text: "The sealed message made here.".into(),
            },
        )
        .with_tag(1);
        let entry = Entry::new(1, "first".to_owned(), Role::User, 1, vec![body]);
        writer.begin_step(vec!["first".into()]).unwrap();
        writer
            .append_page(vec![NeutralMessage {
                entry,
                tag_base: Some(0),
                left_out: Default::default(),
                facts: Default::default(),
                results: Vec::new(),
                results_inline: false,
                result_forms: Vec::new(),
                media: Vec::new(),
                signatures: Vec::new(),
                listed: true,
            }])
            .await
            .unwrap();
        writer.seal(1).await.unwrap()
    };
    let db = rusqlite::Connection::open(live.path().join("store.db")).unwrap();
    db.execute(
        "INSERT INTO harness_runner_closed_part VALUES ('part-here',1,0,?1,NULL,1,NULL)",
        [serde_json::to_string(&part).unwrap()],
    )
    .unwrap();
    db.execute(
        "INSERT INTO harness_runner_closed_session VALUES ('local','part-here',1,NULL,0,'[]',NULL)",
        [],
    )
    .unwrap();
    drop(db);
    let backup = handoff(old.path());
    let request = thalamus_high_water::restore_install::Request {
        scratch: backup.join("0/thalamus-harness/store.db"),
        into: live.path().to_owned(),
    };
    let files = thalamus_high_water::restore_install::Backup {
        closed_history: Some(backup.join("3")),
        ..Default::default()
    };
    let mut seen = thalamus_high_water::restore_install::Seen::default();
    thalamus_high_water::restore_install::restore(
        &super::super::module(live.path().to_owned()),
        &request,
        &files,
        &mut seen,
        thalamus_high_water::restore_install::Fault::None,
        &thalamus_high_water::restore_install::progress::silent(),
        |_| Ok(None),
    )
    .unwrap();
    let draft = archive(live.path());
    let sealed_bytes = draft
        .contents(&part)
        .unwrap()
        .files
        .iter()
        .map(|file| file.len)
        .sum::<u64>();
    assert!(
        seen.needs_bytes.unwrap()
            >= std::fs::metadata(request.scratch).unwrap().len() + sealed_bytes
    );
    let reader = draft.open_reader(&part).await.unwrap();
    let page = reader.page(1, 1).await.unwrap();
    assert_eq!(page[0].entry.mid, "first");
    assert!(serde_json::to_string(&page[0].entry)
        .unwrap()
        .contains("The sealed message made here."));
}

#[tokio::test]
async fn carry_renumbers_both_outboxes_and_keeps_each_callback_with_its_receipt() {
    let old = close(runner(computer()));
    let here = close(runner(computer()));
    for (dir, name) in [(&old, "backup"), (&here, "local")] {
        insert_chat(dir.path(), name, name, false);
        let db = rusqlite::Connection::open(dir.path().join("store.db")).unwrap();
        db.execute(
            "INSERT INTO harness_outbox(sequence,recipient,receipt,resolution) VALUES (10,?1,?2,0)",
            [name, &json!({"request":{"session":name}}).to_string()],
        )
        .unwrap();
        db.execute(
            "INSERT INTO harness_callback_refusal VALUES (10,?1,0)",
            [name],
        )
        .unwrap();
        db.execute("INSERT INTO harness_fact_outbox(seq,event_name,event_id,body) VALUES (10,'fact',?1,?2)", [name, &json!({"session_ref":name}).to_string()]).unwrap();
    }
    place(&handoff(old.path()), here.path());
    let (started, _, _) = crate::wire::open_ledger(&retention_ack(here.path())).unwrap();
    started.with_conn_fenced(|db| {
        db.execute("INSERT INTO harness_outbox(recipient,receipt,resolution) VALUES ('next','{}',0)", [])?;
        db.execute("INSERT INTO harness_fact_outbox(event_name,event_id,body) VALUES ('fact','next','{}')", [])?;
        let rows: Vec<(i64, String, Option<String>)> = db.prepare(
            "SELECT sequence,recipient,code FROM harness_outbox LEFT JOIN harness_callback_refusal USING(sequence) ORDER BY sequence"
        )?.query_map([], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?)))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(rows.iter().map(|(_, who, code)| (who.as_str(),code.as_deref())).collect::<Vec<_>>(), vec![("backup",Some("backup")),("local",Some("local")),("next",None)]);
        assert_eq!(rows[0].0, 10);
        assert!(rows[1].0 > rows[0].0 && rows[2].0 > rows[1].0);
        let facts: Vec<(i64,String)> = db.prepare("SELECT seq,event_id FROM harness_fact_outbox ORDER BY seq")?.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))?.collect::<rusqlite::Result<_>>()?;
        assert_eq!(facts, vec![(10,"backup".into()),(11,"local".into()),(12,"next".into())]);
        Ok::<(), rusqlite::Error>(())
    }).unwrap();
}

#[tokio::test]
async fn carry_prefers_the_copy_that_was_not_left_behind_in_both_directions() {
    for (backup_moved, here_moved, winner) in [
        (true, false, "here"),
        (false, true, "backup"),
        (false, false, "here"),
        (true, true, "here"),
    ] {
        let old = close(runner(computer()));
        let here = close(runner(computer()));
        insert_chat(old.path(), "same", "backup", backup_moved);
        insert_chat(here.path(), "same", "here", here_moved);
        place(&handoff(old.path()), here.path());
        assert_eq!(
            marker(here.path(), "same"),
            winner,
            "{backup_moved}/{here_moved}"
        );
    }
}

#[tokio::test]
async fn carry_keeps_the_backups_copy_when_the_store_id_is_the_same() {
    let live = close(runner(computer()));
    insert_chat(live.path(), "same", "backup", false);
    let backup = handoff(live.path());
    let db = rusqlite::Connection::open(live.path().join("store.db")).unwrap();
    db.execute(
        "UPDATE harness_runner_session SET record=json_set(record,'$.marker','local')",
        [],
    )
    .unwrap();
    drop(db);
    insert_chat(live.path(), "new-chat", "created later", false);
    place(&backup, live.path());
    assert_eq!(marker(live.path(), "same"), "backup");
    assert_eq!(marker(live.path(), "new-chat"), "created later");
}

#[tokio::test]
async fn carry_migrates_a_live_store_from_0_1_0_before_copying_its_chat() {
    let old = close(runner(computer()));
    insert_chat(old.path(), "backup", "backup", false);
    let live = computer();
    let schema = include_str!("../../test-vectors/store-schema-0.1.0.sql");
    let db = rusqlite::Connection::open(live.path().join("store.db")).unwrap();
    db.execute_batch(schema).unwrap();
    drop(db);
    insert_chat(live.path(), "old-schema", "here", false);
    place(&handoff(old.path()), live.path());
    assert_eq!(marker(live.path(), "old-schema"), "here");
    assert_eq!(marker(live.path(), "backup"), "backup");
}

#[tokio::test]
async fn carry_check_and_undo_preserve_every_other_file_byte_for_byte() {
    let old = close(runner(computer()));
    let live = close(runner(computer()));
    insert_chat(old.path(), "backup", "old", false);
    insert_chat(live.path(), "local", "here", false);
    std::fs::write(live.path().join("host-file"), b"content outside SQLite").unwrap();
    let before = snapshot(live.path());
    let backup = handoff(old.path());
    assert_eq!(
        restore(&[backup.as_ref(), "--check".as_ref()], live.path()),
        0
    );
    assert_eq!(snapshot(live.path()), before);
    place(&backup, live.path());
    let undo = live
        .path()
        .join(thalamus_high_water::restore_install::UNDO_DIR)
        .read_dir()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    assert_eq!(restore(&["--undo".as_ref(), undo.as_ref()], live.path()), 0);
    let mut after = snapshot(live.path());
    after.retain(|name, _| !name.starts_with(thalamus_high_water::restore_install::UNDO_DIR));
    assert_eq!(after, before);
}
