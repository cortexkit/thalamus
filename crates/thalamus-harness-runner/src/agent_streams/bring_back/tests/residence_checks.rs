use super::*;
use crate::agent_streams::frame::{encode, Kind};

const LEFT: &str = "00000000000000000000000000000051";

#[tokio::test]
async fn the_released_restore_list_upgrades_with_its_waiting_row_intact() {
    let mut rig = Rig::streaming(&["chat"]).await;
    rig.an_agent("chat");
    let key = reference("chat");
    std::fs::remove_file(rig.file("chat")).unwrap();
    rig.f.store.with_conn_fenced(|tx| {
        tx.execute_batch("DROP TABLE harness_runner_bring_back;
            DELETE FROM cortexkit_schema_version WHERE namespace IN
                ('thalamus_bring_back_chosen_folder', 'thalamus_bring_back_held_files');")?;
        tx.execute_batch(include_str!("../../bring_back.sql"))?;
        tx.execute("INSERT INTO harness_runner_bring_back(session_ref,state,used_at_ms) VALUES (?1,'waiting',17)", [&key])?;
        Ok(())
    }).unwrap();
    crate::store_schema::migrate(&rig.f.store).unwrap();
    assert!(rig.start(false));
    let row = rig.row("chat").unwrap();
    assert_eq!(row.state, WAITING);
    assert_eq!(row.used, 17);
    assert!(!row.held_files);
    assert_eq!(row.chosen_folder, None);
    rig.residence(
        "chat",
        Ok(json!({"state":"elsewhere", "holder_name":"Example"})),
    );
    assert_eq!(rig.work(&rig.worker()).await, Some(REST));
    assert_eq!(rig.row("chat").unwrap().state, ELSEWHERE);
    assert_eq!(rig.agents.asked.lock().unwrap().as_slice(), ["chat"]);
}

impl Rig {
    pub(super) fn an_agent(&self, name: &str) {
        self.change(name, |record| record.launch.agent = Some(AGENT.into()));
        assert!(crate::agent_streams::is_agent_head(
            &self.f.runner.session(&reference(name)).unwrap().unwrap()
        ));
    }

    pub(super) fn closed(&self, name: &str, digest: &crate::agent_streams::door::Digest) {
        let session = reference(name);
        let release = json!({"cutId":LEFT,"refs":[{"ref_kind":"pi-session","ref":session}],"holder":"Example"});
        self.f
            .store
            .with_conn_fenced(|tx| {
                tx.execute(
                    "INSERT INTO runner_move_cut VALUES (?1,'[]','released')",
                    [LEFT],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_freeze VALUES (?1,?2,?3,?4)",
                    params![session, LEFT, name, format!("native-{name}")],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_reply VALUES (?1,'agent_data.release',?2,'{}')",
                    params![LEFT, release.to_string()],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_reply VALUES (?1,'internal.export_digests','null',?2)",
                    params![LEFT, json!([[session, digest]]).to_string()],
                )?;
                Ok(())
            })
            .unwrap();
    }
}

#[tokio::test]
async fn closed_agent_chat_reopens_only_after_intake_with_or_without_files() {
    for keep_files in [true, false] {
        let mut rig = Rig::streaming(&["chat"]).await;
        rig.an_agent("chat");
        let key = reference("chat");
        let door = Door::new(rig.door.clone());
        let digest = door.digest(&key, None).await.unwrap();
        rig.closed("chat", &digest);
        let history = [
            places::user("late-1", "after the backup"),
            places::user("late-2", "and then"),
        ];
        let newer = format!("{{\"chat\":\"chat\"}}\n{}\n{}\n", history[0], history[1]);
        door.admit(
            &key,
            digest.end,
            &encode(Kind::FileSnapshot, newer.as_bytes()),
        )
        .await
        .unwrap();
        if keep_files {
            std::fs::write(rig.file("chat"), &newer).unwrap();
        } else {
            std::fs::remove_file(rig.file("chat")).unwrap();
        }
        assert!(rig.start(true));
        assert_eq!(rig.row("chat").unwrap().state, CHECK);
        assert_eq!(
            rig.send("chat").await.unwrap_err().code,
            "session_held_elsewhere"
        );
        rig.f.host.fail_stored_history.store(true, SeqCst);
        rig.f
            .host
            .stored_history
            .lock()
            .unwrap()
            .insert(key.clone(), history.into());
        let worker = rig.worker();
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (resume, reading) = tokio::sync::oneshot::channel();
        *rig.f.host.pause_stored_history.lock().unwrap() = Some((entered, reading));
        let mut visit = std::pin::pin!(worker.step());
        tokio::select! {
            result = &mut visit => panic!("the visit finished before intake: {result:?}"),
            found = waiting => found.unwrap(),
        }
        assert_eq!(
            rig.send("chat").await.unwrap_err().code,
            "session_restoring"
        );
        resume.send(()).unwrap();
        assert_eq!(visit.await.unwrap(), Some(0));
        assert!(rig.row("chat").unwrap().waits());
        assert_eq!(
            rig.send("chat").await.unwrap_err().code,
            "session_restoring"
        );
        assert_eq!(std::fs::read_to_string(rig.file("chat")).unwrap(), newer);
        rig.f.host.fail_stored_history.store(false, SeqCst);
        rig.f.clock.fetch_add(FIRST_PAUSE, SeqCst);
        assert_eq!(rig.work(&rig.worker()).await, None);
        let stored = rig.f.runner.stored_mids(&key).unwrap();
        assert_eq!(
            stored
                .iter()
                .filter(|id| id.starts_with("late-"))
                .map(String::as_str)
                .collect::<Vec<_>>(),
            ["late-1", "late-2"]
        );
        assert_eq!(*rig.f.host.declared.lock().unwrap(), [key]);
    }
}

#[tokio::test]
async fn a_checked_closed_copy_that_still_lives_elsewhere_stays_closed() {
    let mut rig = Rig::streaming(&["chat"]).await;
    rig.an_agent("chat");
    let digest = Door::new(rig.door.clone())
        .digest(&reference("chat"), None)
        .await
        .unwrap();
    rig.closed("chat", &digest);
    rig.residence(
        "chat",
        Ok(json!({"state":"elsewhere", "holder_name":"Example"})),
    );
    assert!(rig.start(true));
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.row("chat").is_none());
    assert_eq!(
        rig.send("chat").await.unwrap_err().code,
        "session_held_elsewhere"
    );
}

#[tokio::test]
async fn an_open_chat_takes_sends_while_residence_is_checked() {
    let mut rig = Rig::streaming(&["pattern"]).await;
    rig.an_agent("pattern");
    assert!(rig.start(true));
    let mut worker = rig.worker();
    let runner = rig.f.runner.clone();
    worker.residence = Arc::new(arrival::Slow(move || {
        let runner = runner.clone();
        async move {
            assert!(!runner.is_returning(&reference("pattern")));
            let send = json!({"method":"session.send", "params":{"prompt":"go on", "send_id":"during-check"}});
            runner
                .dispatch(&binding("pattern"), send.to_string().as_bytes())
                .await
                .unwrap();
            json!({"state":"here"})
        }
    }));
    assert_eq!(worker.step().await.unwrap(), Some(0));
    assert!(rig.row("pattern").is_none());
}

#[tokio::test]
async fn unavailable_residence_backs_off_and_a_move_notice_wakes_the_check() {
    let mut rig = Rig::streaming(&["chat"]).await;
    rig.an_agent("chat");
    assert!(rig.start(true));
    let worker = rig.worker();
    rig.residence(
        "chat",
        Err(DoorError::new("unavailable", "agents are away")),
    );
    for pause in [FIRST_PAUSE, FIRST_PAUSE * 2, FIRST_PAUSE * 4] {
        assert_eq!(rig.work(&worker).await, Some(pause));
        assert_eq!(rig.row("chat").unwrap().state, CHECK);
        assert_eq!(rig.health(&worker).chats["checking"], 1);
        assert_eq!(rig.health(&worker).chats["waiting"], 0);
        assert!(!rig.f.runner.is_returning(&reference("chat")));
        if pause != FIRST_PAUSE * 4 {
            rig.f.clock.fetch_add(pause, SeqCst);
        }
        rig.residence("chat", Ok(json!({"state":"here"})));
        rig.door.set_status(
            &reference("chat"),
            json!({"place":"unavailable", "inUse":false}),
        );
    }
    rig.residence(
        "chat",
        Ok(json!({"state":"elsewhere", "holder_name":"Example"})),
    );
    worker.moved.store(true, Ordering::Relaxed);
    assert_eq!(rig.work(&worker).await, Some(REST));
    assert_eq!(
        rig.send("chat").await.unwrap_err().code,
        "session_held_elsewhere"
    );
}

#[tokio::test]
async fn a_held_journal_is_only_replaced_by_a_backup_containing_its_history() {
    let mut rig = Rig::streaming(&["chat"]).await;
    rig.an_agent("chat");
    let key = reference("chat");
    let older = b"{\"chat\":\"chat\"}\n{\"local\":\"still needed\"}\n";
    std::fs::write(rig.file("chat"), older).unwrap();
    rig.residence(
        "chat",
        Ok(json!({"state":"elsewhere", "holder_name":"Example"})),
    );
    assert!(rig.start(true));
    rig.f
        .runner
        .set_harness_move_root(rig.f._dir.path().to_owned());
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(REST));
    rig.residence("chat", Ok(json!({"state":"here"})));
    rig.door
        .set_status(&key, json!({"place":"this_computer", "inUse":true}));
    let file = rig.file("chat");
    let saved = file.with_extension("saved");
    std::fs::rename(&file, &saved).unwrap();
    std::fs::create_dir(&file).unwrap();
    worker.moved.store(true, Ordering::Relaxed);
    assert!(rig.work(&worker).await.is_some());
    assert!(rig.health(&worker).failed.unwrap().contains(&format!(
        "{key} (held_journal_unreadable: the local journal could not be read for comparison)"
    )));
    assert!(file.is_dir());
    std::fs::remove_dir(&file).unwrap();
    std::fs::rename(&saved, &file).unwrap();
    worker.moved.store(true, Ordering::Relaxed);
    assert!(rig.work(&worker).await.is_some());
    assert!(rig.health(&worker).failed.unwrap().contains(&format!(
        "{key} (held_stream_incomplete: the backup does not contain a verified copy of the local history)"
    )));
    assert_eq!(
        rig.send("chat").await.unwrap_err().code,
        "session_held_elsewhere"
    );
    assert_eq!(std::fs::read(rig.file("chat")).unwrap(), older);
    let newer = [older.as_slice(), b"{\"new\":\"from the other computer\"}\n"].concat();
    let door = Door::new(rig.door.clone());
    let end = door.digest(&key, None).await.unwrap().end;
    door.admit(&key, end, &encode(Kind::FileSnapshot, &newer))
        .await
        .unwrap();
    rig.door.keep_only_in_cloud(&key);
    worker.moved.store(true, Ordering::Relaxed);
    assert_eq!(rig.work(&worker).await, None);
    assert_eq!(std::fs::read(rig.file("chat")).unwrap(), newer);
}

#[tokio::test]
async fn a_send_accepted_after_restore_prevents_the_elsewhere_hold() {
    let mut rig = Rig::streaming(&["pattern"]).await;
    rig.an_agent("pattern");
    assert!(rig.start(true));
    rig.f.clock.fetch_add(SECOND, SeqCst);
    rig.send("pattern").await.unwrap();
    rig.residence(
        "pattern",
        Ok(json!({"state":"elsewhere", "holder_name":"Example"})),
    );
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(FIRST_PAUSE));
    assert_eq!(rig.row("pattern").unwrap().state, CHECK);
    assert!(rig
        .health(&worker)
        .failed
        .unwrap()
        .contains(WRITTEN_SINCE_RESTORE));
    assert!(!rig.f.runner.is_returning(&reference("pattern")));
    assert!(rig.whole("pattern"));
}

#[tokio::test]
async fn ordinary_start_does_not_list_or_ask_about_agent_chats() {
    let mut rig = Rig::streaming(&["chat"]).await;
    rig.an_agent("chat");
    assert!(!rig.start(false));
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, None);
    assert!(rig.agents.asked.lock().unwrap().is_empty());
    assert_eq!(rig.door.calls("session.status"), 0);
}

/// The store was restored into another account of the computer: the old home is there, but this
/// user can't look into it.
#[cfg(unix)]
#[tokio::test]
async fn a_chat_in_a_home_that_is_closed_to_this_user_comes_back_as_a_missing_one() {
    use std::os::unix::fs::PermissionsExt;
    let mut rig = Rig::streaming(&["chat"]).await;
    rig.an_agent("chat");
    let home = PathBuf::from(rig.folder("home-of-the-other-user"));
    let old = home.join("chat.jsonl");
    std::fs::rename(rig.file("chat"), &old).unwrap();
    rig.change("chat", |record| {
        record.content = Some(ContentLocator::Pi {
            file: old.clone(),
            session: "native-chat".into(),
        });
    });
    rig.door.keep_only_in_cloud(&reference("chat"));
    let close = |mode| {
        std::fs::set_permissions(&home, std::fs::Permissions::from_mode(mode)).unwrap();
    };
    close(0o000);
    if old.try_exists().is_ok() {
        close(0o700);
        eprintln!("skipped: this user may look into every folder");
        return;
    }
    // Only a home that isn't this user's own counts as gone, and some build servers keep their
    // temporary folder in the home.
    if std::env::home_dir().is_some_and(|own| home.starts_with(own)) {
        close(0o700);
        eprintln!("skipped: the temporary folder is in this user's home");
        return;
    }
    let listed = rig.start(true);
    let state = rig.row("chat").map(|row| row.state);
    let refused = rig.send("chat").await;
    *rig.f.host.chat_files.lock().unwrap() = Some(PathBuf::from(rig.folder("chats")));
    let rest = rig.work(&rig.worker()).await;
    close(0o700);
    assert!(listed);
    assert_eq!(state.as_deref(), Some(WAITING));
    assert_eq!(refused.unwrap_err().code, "session_restoring");
    assert_eq!(rest, None);
    let back = std::fs::read(PathBuf::from(rig.folder("chats")).join("native-chat.jsonl"));
    assert_eq!(back.unwrap(), b"{\"chat\":\"chat\"}\n");
}

/// Whether the files are there is looked at again when it is known that the chat belongs here:
/// a chat that was crossed off without them would never come back.
#[tokio::test]
async fn a_checked_chat_whose_files_are_gone_by_then_is_brought_back() {
    let mut rig = Rig::streaming(&["chat"]).await;
    rig.an_agent("chat");
    assert!(rig.start(true));
    assert_eq!(rig.row("chat").unwrap().state, CHECK);
    std::fs::remove_file(rig.file("chat")).unwrap();
    rig.door.keep_only_in_cloud(&reference("chat"));
    assert_eq!(rig.work(&rig.worker()).await, None);
    assert!(rig.whole("chat"));
    assert!(rig.row("chat").is_none());
    rig.send("chat").await.unwrap();
}

/// A path that nobody can look at says nothing about the chat, so it stays on the list and
/// health names it. A quick chat waits closed, an agent's chat as it was.
#[tokio::test]
async fn a_chat_whose_files_nobody_can_look_at_stays_listed() {
    let mut rig = Rig::streaming(&["agent", "quick"]).await;
    rig.an_agent("agent");
    for name in ["agent", "quick"] {
        rig.change(name, |record| {
            // No system accepts this name, and the error isn't "not found".
            record.content = Some(ContentLocator::Pi {
                file: PathBuf::from(format!("/{name}\0.jsonl")),
                session: format!("native-{name}"),
            });
        });
    }
    assert!(rig.start(true));
    assert_eq!(rig.row("agent").unwrap().state, CHECK);
    assert_eq!(rig.row("quick").unwrap().state, WAITING);
    let worker = rig.worker();
    assert_eq!(rig.work(&worker).await, Some(FIRST_PAUSE));
    for (name, state) in [("agent", CHECK), ("quick", WAITING)] {
        let row = rig.row(name).unwrap();
        assert_eq!(row.state, state);
        assert_eq!(row.code.as_deref(), Some(FILES_UNREADABLE), "{name}");
        let failed = rig.health(&worker).failed.unwrap();
        assert!(failed.contains(&reference(name)), "{failed}");
    }
}
