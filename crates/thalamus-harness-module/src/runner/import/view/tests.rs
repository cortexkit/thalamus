use super::*;
use crate::runner::{
    host::{OPENCODE2, PI},
    stand_in::{fixture_for, owner, Fixture},
    Binding,
};
use cortexkit_role_compaction::view::Edit;
use sha2::{Digest, Sha256};
use std::sync::atomic::Ordering;

pub(in crate::runner) struct InstalledChat {
    pub f: Fixture,
    pub binding: Binding,
    pub reference: String,
    pub entries_path: std::path::PathBuf,
    list: Vec<u8>,
}

impl InstalledChat {
    pub(in crate::runner) fn new(harness: &'static str) -> Self {
        let f = fixture_for(harness);
        f.runner.set_harness_move_root(f._dir.path().to_owned());
        f.host.compaction.store(true, Ordering::SeqCst);
        *f.host.limits.lock().unwrap() = Some((100_000, Some(10_000)));
        let mut binding = owner();
        binding.identity.harness = harness.into();
        binding.identity.session = "ses_existing".into();
        binding.stamp.as_mut().unwrap().kind = subc_protocol::scope::ScopeKind::Head;
        let reference = binding.session_ref().unwrap();
        let entries_path = f._dir.path().join("imp_test.entries.json");
        let list_path = f._dir.path().join("imp_test.json");
        let rows = [
            json!({"id":"first","type":"user","time":{"created":1},"text":"first"}),
            json!({"id":"control","type":"model-switched","time":{"created":2}}),
            json!({"id":"reply","type":"assistant","time":{"created":3},"content":[
                {"type":"reasoning","text":"thinking","native":{"signature":"sig"}},
                {"type":"text","text":"answer"}
            ]}),
        ];
        let mut known_rows = rows.clone();
        let known = crate::neutral::mapping::import_known(OPENCODE2, &mut known_rows).unwrap();
        let (mut entries, ranges) =
            crate::neutral::mapping::map_numbered_rows(OPENCODE2, &rows, &known, 1, 40).unwrap();
        assert_eq!(
            ranges,
            vec![
                ("first".into(), Some((41, 41))),
                ("control".into(), None),
                ("reply".into(), Some((42, 42)))
            ]
        );
        let messages: Vec<_> = entries.iter_mut().map(|entry| {
            let numbers: Vec<_> = entry.parts.iter_mut().enumerate().filter_map(|(part, body)| body.tag.take().map(|number| json!({"part":part,"number":number}))).collect();
            json!({"entry":entry.ordinal,"mid":entry.mid,"source_mid":entry.mid,"numbers":numbers})
        }).collect();
        let list = serde_json::to_vec(&json!({"source_runner_entries":false,"tag_floor":40,"messages":messages,"newest":{"entry":3,"mid":"reply"}})).unwrap();
        std::fs::write(&entries_path, serde_json::to_vec(&entries).unwrap()).unwrap();
        std::fs::write(&list_path, &list).unwrap();
        f.store.with_conn_fenced(|tx| {
            crate::runner_snapshot::stage_import(tx, &reference, harness, &binding.identity.session, 1000).map_err(sql_error)?;
            tx.execute("INSERT INTO thalamus_import_installed
                (session_ref_new,harness,session,native_session,folder,list_id,list_path,entries_path,bytes,sha256,tag_floor,tag_highest,installed_at_ms)
                VALUES (?1,?2,?3,?3,'/tmp/project','imp_test',?4,?5,?6,?7,40,42,1000)",
                params![reference,harness,native_for(harness),list_path.to_str(),entries_path.to_str(),list.len() as i64,format!("{:x}", Sha256::digest(&list))])?;
            tx.execute("INSERT INTO thalamus_import_range VALUES (?1,'first',41,41),(?1,'control',NULL,NULL),(?1,'reply',42,42)", [&reference])?;
            Ok(())
        }).unwrap();
        f.runner.store.note_installed_import(&reference);
        Self {
            f,
            binding,
            reference,
            entries_path,
            list,
        }
    }

    async fn stage(&self, key: &str, view: Value, checkpoint: u64) -> Reply {
        super::serve(
            &self.f.runner,
            InstallView {
                request_key: key.into(),
                session_id_new: self.binding.identity.session.clone(),
                view,
                tag_checkpoint: checkpoint,
            },
        )
        .await
    }

    pub(in crate::runner) fn pending(&self) -> bool {
        self.f
            .store
            .with_read(|conn| {
                conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM harness_runner_pending_import WHERE session_ref=?1)",
            [&self.reference], |row| row.get(0),
        )
            })
            .unwrap()
    }
}

fn native_for(harness: &str) -> &str {
    if harness == PI {
        "c27ce72e-bd43-47aa-aae8-5906fb7bf6b9"
    } else {
        "ses_existing"
    }
}

fn view(edits: Vec<Edit>) -> Value {
    serde_json::to_value(View::seal(1, edits)).unwrap()
}

fn start(model: &str, with_compaction: bool) -> Value {
    let mut plan = crate::runner::tests::worker_plan();
    if with_compaction {
        plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
    }
    json!({"send_id":"start","plan":plan,"model":{"provider":"anthropic","model":model}})
}

#[tokio::test]
async fn import_view_start_seeds_omitted_parts_once() {
    use cortexkit_role_compaction::part::{Part, PartBody, ToolPart, ToolStatus};
    let chat = InstalledChat::new(OPENCODE2);
    let mut entries: Vec<cortexkit_role_compaction::read::Entry> =
        serde_json::from_slice(&std::fs::read(&chat.entries_path).unwrap()).unwrap();
    let mut unrun = Part::new(
        "2",
        PartBody::Tool(ToolPart::new(
            "unrun",
            "read",
            json!({}),
            ToolStatus::Running,
        )),
    );
    unrun.omitted = true;
    entries[2].parts.push(unrun);
    std::fs::write(&chat.entries_path, serde_json::to_vec(&entries).unwrap()).unwrap();
    chat.stage("view", view(vec![]), 42).await.unwrap();
    let spec = start("claude-sonnet-5", true);
    let first = chat
        .f
        .call(&chat.binding, "harness.host_start", spec.clone())
        .await
        .unwrap();
    let compaction = chat.f.runner.compaction().unwrap();
    assert_eq!(
        compaction
            .sessions
            .recorded_omissions(&chat.reference, &["first", "control", "reply"])
            .unwrap(),
        std::collections::HashMap::from([(
            "reply".into(),
            std::collections::HashSet::from(["2".into()])
        )])
    );

    chat.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute_batch(
                "CREATE TRIGGER forbid_reseeding BEFORE INSERT ON runner_part_omission BEGIN
            SELECT RAISE(ABORT, 'host_start tried to seed omissions twice');
        END;",
            )
        })
        .unwrap();
    assert_eq!(
        chat.f
            .call(&chat.binding, "harness.host_start", spec)
            .await
            .unwrap(),
        first
    );
}

#[tokio::test]
async fn import_view_start_rejection_keeps_the_waiting_view_and_cached_views() {
    let chat = InstalledChat::new(OPENCODE2);
    chat.f
        .host
        .forbid_history_reads
        .store(true, Ordering::SeqCst);
    let compaction = chat.f.runner.compaction().unwrap();
    let before = compaction.sessions.store.load(&chat.reference).unwrap();
    let signed = view(vec![Edit::new(
        1,
        EditOp::Drop {
            mid: "first".into(),
            part: Some("text".into()),
        },
    )]);
    chat.stage("view", signed.clone(), 42).await.unwrap();
    let rejected = chat
        .f
        .call(
            &chat.binding,
            "harness.host_start",
            start("claude-opus-5-5", true),
        )
        .await
        .unwrap_err();
    assert_eq!(rejected.detail, Some(json!({"reason":"rejected_at_start"})));
    assert!(chat.f.runner.session(&chat.reference).unwrap().is_none());
    assert!(chat.pending());
    assert!(chat
        .f
        .host
        .sessions
        .lock()
        .unwrap()
        .values()
        .all(|session| session.deleted));
    let after = compaction.sessions.store.load(&chat.reference).unwrap();
    assert!(std::sync::Arc::ptr_eq(&before.views, &after.views));
    assert!(chat.stage("same", signed.clone(), 42).await.is_ok());
    chat.f
        .call(
            &chat.binding,
            "harness.host_start",
            start("claude-sonnet-5", true),
        )
        .await
        .unwrap();
    assert!(!chat.pending());
    let installed = compaction.sessions.store.load(&chat.reference).unwrap();
    assert_eq!(
        serde_json::to_value(&installed.views.applied).unwrap(),
        signed
    );
    assert_eq!(installed.views.import_tag_floor, Some(40));
    assert!(installed.views.moved.is_none());
    assert_eq!(chat.f.host.history_ids_listed.load(Ordering::SeqCst), 0);
    assert_eq!(chat.f.host.point_reads.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn import_view_pi_start_gates_sends_and_applies_the_cut_before_adoption() {
    let chat = InstalledChat::new(PI);
    chat.f
        .host
        .forbid_history_reads
        .store(true, Ordering::SeqCst);
    let mc = std::sync::Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&chat.f.runner, &chat.f.store, &mc);
    let spec = start("claude-sonnet-5", true);
    let adoption = json!({"send_id":"adopt","plan":spec["plan"]});
    let send = json!({"send_id":"early","prompt":"not yet"});
    let mut other = chat.binding.clone();
    other.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "aft".into(),
    });
    for (binding, method, params, code) in [
        (&chat.binding, "session.send", &send, "session_moving"),
        (
            &chat.binding,
            "harness.host_start",
            &spec,
            "view_not_installed",
        ),
        (
            &chat.binding,
            "session.adopt",
            &adoption,
            "view_not_installed",
        ),
        (&other, "harness.host_start", &spec, "not_owner"),
        (&other, "session.adopt", &adoption, "not_owner"),
    ] {
        assert_eq!(
            chat.f
                .call(binding, method, params.clone())
                .await
                .unwrap_err()
                .code,
            code,
            "{method}"
        );
    }

    let cut = view(vec![Edit::new(
        1,
        EditOp::Cut {
            through: "reply".into(),
        },
    )]);
    chat.stage("view", cut.clone(), 42).await.unwrap();
    assert_eq!(
        chat.f
            .call(&chat.binding, "session.send", send.clone())
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    let mut wrong_folder = chat.binding.clone();
    wrong_folder.set_folder("/tmp/other");
    assert_eq!(
        chat.f
            .call(&wrong_folder, "harness.host_start", spec.clone())
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    assert_eq!(
        chat.f
            .call(
                &chat.binding,
                "harness.host_start",
                start("claude-sonnet-5", false)
            )
            .await
            .unwrap_err()
            .code,
        "compaction_unavailable"
    );
    let mut wrong_provider = spec.clone();
    wrong_provider["plan"]["compaction_item"]["provider"] = json!("aft");
    assert_eq!(
        chat.f
            .call(&chat.binding, "harness.host_start", wrong_provider)
            .await
            .unwrap_err()
            .code,
        "compaction_unavailable"
    );
    assert!(chat.f.host.launches.lock().unwrap().is_empty());

    let journal = chat
        .f
        .runner
        .move_hosts
        .import_pi_path(chat.f._dir.path(), &chat.reference)
        .unwrap();
    std::fs::create_dir_all(journal.parent().unwrap()).unwrap();
    std::fs::write(&journal, b"installed journal").unwrap();
    chat.f
        .call(&chat.binding, "harness.host_start", spec)
        .await
        .unwrap();
    {
        let launches = chat.f.host.launches.lock().unwrap();
        assert_eq!(launches[0].native_id.as_ref().unwrap().0, native_for(PI));
        assert_eq!(
            launches[0]
                .private_host_paths
                .as_ref()
                .unwrap()
                .session_dir
                .join("session.jsonl"),
            journal
        );
    }
    let compaction = chat.f.runner.compaction().unwrap();
    let stored = compaction.sessions.store.load(&chat.reference).unwrap();
    assert_eq!(stored.views.base.as_ref().unwrap().checkpoint, 42);
    assert_eq!(stored.views.base.as_ref().unwrap().ordinal, 3);
    assert_eq!(serde_json::to_value(&stored.views.applied).unwrap(), cut);
    assert!(stored.views.waiting_moved_view.is_none());
    assert_eq!(
        chat.f
            .call(&chat.binding, "session.send", send)
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    assert_eq!(
        chat.f
            .runner
            .compaction_step(&chat.reference, "test", None, None, None)
            .await
            .unwrap_err()
            .code,
        "session_moving"
    );
    chat.f
        .runner
        .compaction_notify(&chat.reference)
        .await
        .unwrap();
    for method in ["compaction.setup", "compaction.ride", "compaction.notice"] {
        assert!(mc.calls_to(method).is_empty());
    }
    assert_eq!(
        chat.f
            .call(&other, "session.adopt", adoption.clone())
            .await
            .unwrap_err()
            .code,
        "not_owner"
    );
    chat.f
        .host
        .forbid_history_reads
        .store(false, Ordering::SeqCst);
    chat.f
        .call(&chat.binding, "session.adopt", adoption)
        .await
        .unwrap();
}

#[tokio::test]
async fn import_view_receipts_follow_the_staging_precedence() {
    let mut chat = InstalledChat::new(OPENCODE2);
    let empty = view(vec![]);
    let wrong = chat
        .stage("bad-checkpoint", json!({}), 40)
        .await
        .unwrap_err();
    assert_eq!(wrong.code, "checkpoint_mismatch");
    assert_eq!(wrong.detail, Some(json!({"expected":42})));
    let bad_checksum = chat
        .stage(
            "bad-checksum",
            json!({"version":1,"checksum":"0","edits":[]}),
            42,
        )
        .await
        .unwrap_err();
    assert_eq!(bad_checksum.code, "view_invalid");
    let unknown = [
        EditOp::Cut {
            through: "absent".into(),
        },
        EditOp::Drop {
            mid: "absent".into(),
            part: None,
        },
    ];
    for (index, edit) in unknown.into_iter().enumerate() {
        let reason = chat
            .stage(
                &format!("unknown-{index}"),
                view(vec![Edit::new(1, edit)]),
                42,
            )
            .await
            .unwrap_err();
        assert_eq!(reason.detail, Some(json!({"reason":"invalid_view"})));
    }
    assert_eq!(
        chat.stage("ok", empty.clone(), 42).await.unwrap(),
        json!({"installed":true})
    );
    assert!(chat.stage("same", empty.clone(), 42).await.is_ok());
    assert_eq!(
        chat.stage("same-wrong-floor", empty.clone(), 41)
            .await
            .unwrap_err()
            .code,
        "checkpoint_mismatch"
    );
    assert_eq!(
        chat.stage("different", json!({}), 41)
            .await
            .unwrap_err()
            .detail,
        Some(json!({"reason":"different_view_installed"}))
    );

    chat.f.restart();
    assert_eq!(
        chat.stage("bad-checkpoint", json!({}), 40)
            .await
            .unwrap_err(),
        wrong
    );
    assert_eq!(
        chat.stage("ok", empty.clone(), 41).await.unwrap_err().code,
        "request_key_conflict"
    );
    chat.f
        .store
        .with_conn_fenced(|tx| {
            tx.execute(
                "DELETE FROM harness_runner_pending_import WHERE session_ref=?1",
                [&chat.reference],
            )
        })
        .unwrap();
    assert_eq!(
        chat.stage("adopted", json!({}), 41).await.unwrap_err().code,
        "already_adopted"
    );
    assert!(chat.stage("ok", empty, 42).await.is_ok());
}

#[tokio::test]
async fn import_page_reads_install_bytes_with_no_session_route() {
    use crate::runner::harness_move::{admit, serve_route, LIST_PAGE};
    use base64::{engine::general_purpose::STANDARD, Engine};
    let chat = InstalledChat::new(OPENCODE2);
    let mc = subc_protocol::Principal::Reserved {
        module_id: "magic-context".into(),
    };
    let request = |list, offset| {
        json!({"method":LIST_PAGE,"params":{"list_id":list,"offset":offset,"limit":37}}).to_string()
    };
    let mut data = Vec::new();
    loop {
        let route = admit(LIST_PAGE, Some(&mc), false, None).unwrap();
        let result = serve_route(
            &chat.f.runner,
            route,
            request("imp_test", data.len()).as_bytes(),
        )
        .await
        .unwrap();
        data.extend(
            STANDARD
                .decode(result["data_base64"].as_str().unwrap())
                .unwrap(),
        );
        if result["next_offset"].is_null() {
            break;
        }
        assert_eq!(result["next_offset"], data.len());
    }
    assert_eq!(data, chat.list);
    for id in ["imp_unknown", "a_move_id"] {
        let route = admit(LIST_PAGE, Some(&mc), false, None).unwrap();
        assert_eq!(
            serve_route(&chat.f.runner, route, request(id, 0).as_bytes())
                .await
                .unwrap_err()
                .code,
            "transient"
        );
    }
    let route = admit(LIST_PAGE, Some(&mc), true, Some(&chat.binding)).unwrap();
    assert_eq!(
        serve_route(&chat.f.runner, route, request("imp_test", 0).as_bytes())
            .await
            .unwrap_err()
            .code,
        "list_gone"
    );
}

#[tokio::test]
async fn import_view_a_corrupt_entries_file_neither_stages_nor_admits_a_view() {
    let chat = InstalledChat::new(OPENCODE2);
    let original = std::fs::read(&chat.entries_path).unwrap();
    std::fs::write(&chat.entries_path, b"[]").unwrap();
    assert_eq!(
        chat.stage("view", view(vec![]), 42).await.unwrap_err().code,
        "unavailable"
    );
    std::fs::write(&chat.entries_path, original).unwrap();
    chat.stage("view", view(vec![]), 42).await.unwrap();
    std::fs::write(&chat.entries_path, b"[]").unwrap();
    let start = chat
        .f
        .call(
            &chat.binding,
            "harness.host_start",
            start("claude-sonnet-5", true),
        )
        .await
        .unwrap_err();
    assert_eq!(start.code, "transient");
    assert!(start
        .message
        .contains("differ from the installed list ranges"));
    assert!(chat.f.runner.session(&chat.reference).unwrap().is_none());
    assert!(chat.pending());
}

#[tokio::test]
async fn import_view_floor_restore_and_number_writers_survive_reopening_before_intake() {
    use crate::runner::store::entries::{EntryInput, SourceCheckpoint};
    let mut chat = InstalledChat::new(OPENCODE2);
    chat.stage("view", view(vec![]), 42).await.unwrap();
    chat.f
        .call(
            &chat.binding,
            "harness.host_start",
            start("claude-sonnet-5", true),
        )
        .await
        .unwrap();
    chat.f.store.with_conn_fenced(|tx| tx.execute(
        "UPDATE runner_compaction_session SET views=json_remove(views,'$.import_tag_floor') WHERE session_ref=?1",
        [&chat.reference],
    )).unwrap();
    chat.f.restart();
    let restored = crate::neutral::store::CompactionStore::open_with_number_floor(
        chat.f.store.clone(),
        store::admitted_refs,
        store::tag_floor,
    )
    .unwrap();
    assert_eq!(
        restored
            .load(&chat.reference)
            .unwrap()
            .views
            .import_tag_floor,
        Some(40)
    );
    let record = chat.f.runner.session(&chat.reference).unwrap().unwrap();
    chat.f
        .runner
        .store
        .write(&chat.reference, |tx| {
            // Deliberately give the unranged list mid visible text. The installed range,
            // not an intake count or a later window's mapped range, is authoritative.
            for mid in ["first", "control", "reply", "new"] {
                let raw = json!({"id":mid,"type":"user","time":{"created":1},"text":"live count"})
                    .to_string();
                tx.append_entries(
                    &record.lineage,
                    &[EntryInput {
                        mid,
                        raw: &raw,
                        written_at: 1,
                        role: "user",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "",
                        entry_digest: "",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
            }
            tx.alter_message_numbers(Some((1, Some((1, 1)))))?;
            tx.seed_message_numbers(
                &record.lineage,
                &[
                    ("first".into(), Some((1, 1))),
                    ("control".into(), Some((2, 2))),
                    ("reply".into(), Some((3, 3))),
                    ("new".into(), Some((4, 4))),
                ],
                false,
            )?;
            assert_eq!(
                tx.message_number_rows()?,
                vec![
                    (1, "first".into(), Some((41, 41))),
                    (2, "control".into(), None),
                    (3, "reply".into(), Some((42, 42))),
                    (4, "new".into(), Some((43, 43))),
                ]
            );
            tx.tx.execute(
                "DELETE FROM harness_runner_message_numbers WHERE session_ref=?1 AND ordinal<=2",
                [&chat.reference],
            )?;
            Ok(())
        })
        .unwrap();
    // Counting the control row's body would walk below floor 40 and mark the stretch
    // unknown. With the installed counts the fill reaches the floor exactly.
    chat.f.runner.number_fills().gate.allow(None);
    chat.f.runner.fill_numbers_now(&chat.reference).await;
    chat.f
        .runner
        .store
        .read(&chat.reference, |tx| {
            assert!(tx.numbers_unknown(&record.lineage)?.is_empty());
            assert_eq!(
                &tx.message_number_rows()?[..2],
                &[
                    (1, "first".into(), Some((41, 41))),
                    (2, "control".into(), None),
                ]
            );
            Ok(())
        })
        .unwrap();
}

#[test]
fn import_range_schema_rejects_mixed_null_pairs() {
    let chat = InstalledChat::new(OPENCODE2);
    chat.f
        .store
        .with_conn_fenced(|tx| {
            for pair in [(None, Some(44)), (Some(44), None)] {
                let error = tx
                    .execute(
                        "INSERT INTO thalamus_import_range VALUES (?1,'mixed',?2,?3)",
                        params![chat.reference, pair.0, pair.1],
                    )
                    .unwrap_err();
                assert_eq!(
                    error.sqlite_error().unwrap().extended_code,
                    rusqlite::ffi::SQLITE_CONSTRAINT_CHECK
                );
            }
            assert_eq!(store::range(tx, &chat.reference, "control")?, Some(None));
            Ok(())
        })
        .unwrap();
}
