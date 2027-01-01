use super::*;
use cortexkit_role_compaction::{
    read::Role,
    view::{Edit, EditOp, InsertAt, InsertedMessage, View},
};
use rusqlite::params;
use sha2::{Digest, Sha256};
use std::{fs, time::Instant};

#[derive(Clone, Copy, Debug)]
enum OldStage {
    Held,
    Building,
    Ready,
    OneLink,
    Pending,
    Aborting,
    Committed,
    ViewInstalled,
}

const NAME: &str = "old-copy-target";

fn old_first_view() -> View {
    View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new("head", Role::User, vec!["Old summary".into()]),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: "old-cut".into(),
                },
            ),
        ],
    )
}

/// Store the old copy's intent and output as its own rows, not as a sealed import. The SQL
/// operation keys and JSON members are literal so the fixture still checks old decoding if
/// the writer changes. The seals must use the identities of the fixture's files.
fn legacy_copy(f: &Fixture, reference: &str, stage: OldStage) -> (String, Files) {
    let session = f.runner.session(reference).unwrap().unwrap();
    let native = &session.launch.native_id.as_ref().unwrap().0;
    let id = Uuid::from_u128(42);
    let cut = id.simple().to_string();
    let name = NAME;
    let folder = session.project_root;
    let model = json!({"provider":"anthropic","model":"claude-haiku-5-5"});
    let intent = json!({
        "id": id, "destination": route_session_ref(HARNESS, name), "session_name": name,
        "folder": folder, "claude_project": fs::canonicalize(&folder).unwrap(),
        "project": session.launch.scope.as_ref().and_then(|scope| scope.project_id.as_deref()),
        "agent": "synthetic-agent",
        "setup": {"preset":"head","model":model},
    });
    let decoded: Intent = serde_json::from_value(intent.clone()).unwrap();
    let files = Files::new(f._dir.path(), &decoded, hosts());
    let newest = "old-tail";
    let phase = match stage {
        OldStage::Held | OldStage::Building => "Building",
        OldStage::Ready | OldStage::OneLink => "Ready",
        OldStage::Pending | OldStage::ViewInstalled => "Pending",
        OldStage::Aborting => "Aborting",
        OldStage::Committed => "Committed",
    };
    let ready = if matches!(stage, OldStage::Held) {
        Value::Null
    } else {
        files.prepare().unwrap();
        let spool = spool::Spool::create(&files.spool, Instant::now() + STAGING_BUDGET).unwrap();
        if matches!(stage, OldStage::Building) {
            // Staging had opened the spool but had not sealed its output or recorded Ready.
            Value::Null
        } else {
            let tail = transcript::Position {
                mid: newest.into(),
                ordinal: 2,
                digest: None,
            };
            spool.finish(0, &Some(tail)).unwrap();
            drop(spool);
            fs::write(
                &files.staged_file,
                b"{\"type\":\"user\"}\n{\"type\":\"assistant\"}\n",
            )
            .unwrap();
            fs::write(
                &files.staged_list,
                br#"{"tag_floor":0,"messages":[],"newest":{"mid":"old-tail","ordinal":2}}"#,
            )
            .unwrap();
            let end = Instant::now() + STAGING_BUDGET;
            let journal = files::Seal::record(&files.staged_file, end).unwrap();
            let list = files::Seal::record(&files.staged_list, end).unwrap();
            let spool = format!("{:x}", Sha256::digest(fs::read(&files.spool).unwrap()));
            let bytes = fs::metadata(&files.staged_list).unwrap().len();
            match stage {
                OldStage::OneLink => {
                    fs::hard_link(&files.staged_file, files.file.as_ref().unwrap()).unwrap()
                }
                OldStage::Pending
                | OldStage::Aborting
                | OldStage::Committed
                | OldStage::ViewInstalled => {
                    files.publish(&journal, &list).unwrap();
                    files.clear_staging().unwrap();
                    if matches!(stage, OldStage::Aborting) {
                        fs::remove_file(files.file.as_ref().unwrap()).unwrap();
                    }
                }
                _ => {}
            }
            json!({"journal":journal,"list":list,"spool":spool,"cut":"old-cut",
                "tail":{"mid":newest,"ordinal":2},"numbers":null,"tag_floor":0,
                "checkpoint":0,"import_may_have_reached_host":false,
                "list_info":{"messages":2,"bytes":bytes}})
        }
    };
    let refs: cortexkit_role_agent_data::refs::Refs =
        vec![Ref::new("opencode2-session", reference)]
            .try_into()
            .unwrap();
    let refs = serde_json::to_string(&refs).unwrap();
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO runner_move_cut VALUES (?1,?2,'none')",
                params![cut, refs],
            )?;
            tx.execute(
                "INSERT INTO runner_move_reply VALUES (?1,'harness_move.freeze',?2,'{}')",
                params![cut, json!(reference).to_string()],
            )?;
            if !matches!(stage, OldStage::Held) {
                tx.execute(
                    "INSERT INTO runner_move_freeze VALUES (?1,?2,?3,?4)",
                    params![reference, cut, session.session, native],
                )?;
                tx.execute(
                    "INSERT INTO runner_move_reply VALUES (?1,'harness_move.translate',?2,?3)",
                    params![
                        cut,
                        json!({"session_ref":reference,"to":"claude-code","model":model,
                    "session_name":name,"through_mid":newest})
                        .to_string(),
                        json!({"intent":intent,"phase":phase,"ready":ready}).to_string()
                    ],
                )?;
            }
            if matches!(
                stage,
                OldStage::Pending | OldStage::Aborting | OldStage::ViewInstalled
            ) {
                runner_snapshot::stage_translation(
                    tx,
                    runner_snapshot::Translation {
                        destination: &decoded.destination,
                        harness: HARNESS,
                        session: name,
                        lineage: "lin_move_0000000000000000000000000000002a",
                        last_activity: 1,
                        moved: Moved {
                            through: "old-cut".into(),
                            checkpoint: 0,
                        },
                        move_in_tag_floor: Some(0),
                        newest,
                        ordinal: 2,
                        numbers: None,
                        border: None,
                        messages: &[],
                        runs: &[],
                    },
                )
                .unwrap();
            }
            if matches!(stage, OldStage::ViewInstalled) {
                let view = old_first_view();
                tx.execute(
                    "INSERT INTO runner_move_reply VALUES (?1,'harness_move.install_view',?2,'{}')",
                    params![cut, json!({"view":view,"tag_checkpoint":0}).to_string()],
                )?;
                runner_snapshot::stage_moved_view(
                    tx,
                    &decoded.destination,
                    crate::moved_view::Waiting {
                        view,
                        tag_checkpoint: 0,
                    },
                )
                .unwrap();
            }
            Ok(())
        })
        .unwrap();
    (cut, files)
}

#[tokio::test]
async fn abort_recovers_each_unfinished_legacy_copy_and_allows_new_messages() {
    for stage in [
        OldStage::Held,
        OldStage::Building,
        OldStage::Ready,
        OldStage::OneLink,
        OldStage::Pending,
        OldStage::Aborting,
        OldStage::Committed,
        OldStage::ViewInstalled,
    ] {
        let (mut f, owner, request) = source(false).await;
        let reference = &request.session_ref;
        let (cut, files) = legacy_copy(&f, reference, stage);
        f.restart();
        f.runner.set_harness_move_root(f._dir.path().to_owned());
        assert!(f.runner.check_move_intake(reference).is_err(), "{stage:?}");
        let abort = json!({"method":ABORT,"params":{"session_ref":reference}});
        let raw = serde_json::to_vec(&abort).unwrap();
        let outcome = serve(&f.runner, &raw).await;
        match stage {
            OldStage::Committed | OldStage::ViewInstalled => {
                let expected = if matches!(stage, OldStage::Committed) {
                    "harness_move_committed"
                } else {
                    "harness_move_past_no_return"
                };
                assert_eq!(outcome.unwrap_err().code, expected);
                assert!(f.runner.check_move_intake(reference).is_err());
                assert!(files.file.unwrap().exists() && files.list.exists());
                continue;
            }
            _ => assert_eq!(outcome.unwrap(), json!({"aborted":true}), "{stage:?}"),
        }
        assert_eq!(
            serve(&f.runner, &raw).await.unwrap(),
            json!({"aborted":false})
        );
        f.runner.check_move_intake(reference).unwrap();
        assert!(!f.store.with_read(|tx| state::owns_cut(tx, &cut)).unwrap());
        assert!(f
            .store
            .with_read(|tx| state::at_source(tx, reference))
            .unwrap()
            .is_none());
        for path in [
            files.staged_file,
            files.staged_list,
            files.spool,
            files.file.unwrap(),
            files.list,
        ] {
            assert!(!path.exists(), "{stage:?}: {}", path.display());
        }
        assert!(
            f.store
                .with_read(|tx| {
                    tx.query_row(
            "SELECT NOT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
            [route_session_ref(HARNESS, NAME)], |row| row.get::<_, bool>(0),
        )
                })
                .unwrap(),
            "{stage:?}"
        );
        Box::pin(f.call(
            &owner,
            "session.send",
            send("After cancellation", "after-copy"),
        ))
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn a_legacy_copy_already_pending_can_install_its_first_view_after_restart() {
    let (mut f, owner, request) = source(false).await;
    let (cut, _files) = legacy_copy(&f, &request.session_ref, OldStage::Pending);
    f.restart();
    f.runner.set_harness_move_root(f._dir.path().to_owned());
    let view = old_first_view();
    let frame = json!({"method": INSTALL_VIEW, "params": {
        "session_id_new": NAME, "view": view, "tag_checkpoint": 0,
    }})
    .to_string();
    for _ in 0..2 {
        let route = admit(
            INSTALL_VIEW,
            owner.principal.as_ref(),
            owner.stamp.is_some(),
            Some(&owner),
        )
        .unwrap();
        assert_eq!(
            serve_route(&f.runner, route, frame.as_bytes())
                .await
                .unwrap(),
            json!({"installed":true})
        );
    }
    let receipt: String = f
        .store
        .with_read(|tx| {
            tx.query_row(
        "SELECT request FROM runner_move_reply WHERE cut_id=?1 AND op='harness_move.install_view'",
        [&cut], |row| row.get(0),
    )
        })
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&receipt).unwrap(),
        json!({"view":view,"tag_checkpoint":0})
    );
    let pending: Vec<u8> = f
        .store
        .with_read(|tx| {
            tx.query_row(
                "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                [route_session_ref(HARNESS, NAME)],
                |row| row.get(0),
            )
        })
        .unwrap();
    let pending: Value = serde_json::from_slice(&pending).unwrap();
    let table = &pending["tables"]["runner_compaction_session"];
    let views = table["columns"]
        .as_array()
        .unwrap()
        .iter()
        .position(|column| column == "views")
        .unwrap();
    let views: Value = serde_json::from_str(table["rows"][0][views].as_str().unwrap()).unwrap();
    assert_eq!(
        views["waiting_moved_view"],
        json!({"view":view,"tag_checkpoint":0})
    );
    let refusal = f
        .runner
        .abort_translation(Abort {
            session_ref: request.session_ref,
        })
        .await
        .unwrap_err();
    assert_eq!(refusal.code, "harness_move_past_no_return");
}

#[tokio::test]
async fn abort_removes_only_the_interrupted_model_runner_exports_of_its_cut() {
    let (mut f, owner, request) = source(false).await;
    let reference = &request.session_ref;
    let (cut, _files) = legacy_copy(&f, reference, OldStage::Held);
    let folder = f._dir.path().join("outgoing");
    fs::create_dir(&folder).unwrap();
    let own = folder.join(format!(
        ".harness-move-{cut}.{}.tmp",
        Uuid::from_u128(77).simple()
    ));
    let other = folder.join(format!(
        ".harness-move-{}.{}.tmp",
        Uuid::from_u128(80).simple(),
        Uuid::from_u128(77).simple()
    ));
    let bad_suffix = folder.join(format!(".harness-move-{cut}.x.tmp"));
    for path in [&own, &other, &bad_suffix] {
        fs::write(path, b"unpublished export").unwrap();
    }
    #[cfg(unix)]
    let link = {
        let link = folder.join(format!(
            ".harness-move-{cut}.{}.tmp",
            Uuid::from_u128(81).simple()
        ));
        std::os::unix::fs::symlink(&other, &link).unwrap();
        link
    };
    f.store
        .with_conn_fenced(|tx| {
            tx.execute(
                "INSERT INTO runner_move_reply VALUES (?1,'harness_move.translate.broca',?2,?3)",
                params![
                    cut,
                    json!({"session_ref":reference,"to":"broca"}).to_string(),
                    json!({"cut":cut,"folder":folder,"phase":"Preparing"}).to_string()
                ],
            )
        })
        .unwrap();
    f.restart();
    let raw = json!({"method":ABORT,"params":{"session_ref":reference}}).to_string();
    assert_eq!(
        serve(&f.runner, raw.as_bytes()).await.unwrap(),
        json!({"aborted":true})
    );
    assert!(!own.exists());
    assert_eq!(fs::read(other).unwrap(), b"unpublished export");
    assert_eq!(fs::read(bad_suffix).unwrap(), b"unpublished export");
    #[cfg(unix)]
    assert!(fs::symlink_metadata(link).unwrap().is_symlink());
    Box::pin(f.call(
        &owner,
        "session.send",
        send("After cancellation", "after-export"),
    ))
    .await
    .unwrap();
}
