use super::*;
use crate::runner::host::OPENCODE2;
use crate::runner::store::message_numbers::Stored;
use crate::runner::Refusal;
use crate::runner::Runner;
use crate::runner::{host, stand_in::ProviderHandle, test_providers, RunRecord};
use crate::RunnerAssembly;
use cortexkit_role_compaction::{
    read::Role,
    view::{Edit, EditOp, InsertAt, InsertedMessage, View},
};
use serde_json::json;
use serde_json::Value;
use std::path::PathBuf;
use std::sync::Arc;
use std::{fs, path::Path};
use uuid::Uuid;

struct ResetRig {
    f: Fixture,
    destination: Binding,
    reference: String,
    request: MoveFixture,
    plan: Value,
}

impl ResetRig {
    async fn new() -> Self {
        let (mut f, mut destination, mut request) = source(false).await;
        let name = Uuid::new_v4().to_string();
        request.session_name = Some(name.clone());
        destination.identity = subc_protocol::BindIdentity::new(HARNESS, &name);
        let stamp = destination.stamp.as_mut().unwrap();
        stamp.kind = subc_protocol::scope::ScopeKind::Head;
        stamp.owner_authorized = true;
        stamp.attributes.agent_id = Some("synthetic-agent".into());
        let reference = destination.session_ref().unwrap();
        let root = f._dir.path();
        let claude = claude_code::host::ClaudeCodeHost::new(
            f.ledger.clone(),
            claude_code::Config {
                executable: "/nonexistent/claude".into(),
                version: claude_code::process::PINNED_VERSION.into(),
                plugin: Some(
                    PathBuf::from(concat!(
                        env!("CARGO_MANIFEST_DIR"),
                        "/../thalamus-harness-module"
                    ))
                    .join("../../claude-code-plugin/thalamus"),
                ),
                fork_tools: false,
            },
            root,
        );
        f.runner = Runner::with_hosts(
            f.store.clone(),
            crate::high_water::test_handle(&f.store),
            f.ledger.clone(),
            BTreeMap::from([
                (HARNESS.into(), claude.clone() as Arc<dyn host::Host>),
                (OPENCODE2.into(), f.host.clone() as Arc<dyn host::Host>),
            ]),
            Some(Arc::new(ProviderHandle(f.provider.clone()))),
        )
        .unwrap();
        f.host.serve(&f.runner);
        claude.attach_runner(&f.runner);
        f.runner.set_harness_move_root(root.to_owned());
        test_providers::attach_with_moved_views(
            &f.runner,
            &f.store,
            &Arc::new(test_providers::Mc::default()),
            Some(moved_view_dir(root)),
        );
        let mut plan = crate::runner::tests_opencode2_real::plan(&["prefrontal-core"]);
        plan["compaction_item"] = json!({"provider":"magic-context","preset":"head"});
        Self {
            f,
            reference,
            destination,
            request,
            plan,
        }
    }

    async fn move_call(&self, method: &str, params: Value) -> Result<Value, Refusal> {
        let body = json!({"method":method,"params":params});
        Box::pin(serve(&self.f.runner, &serde_json::to_vec(&body).unwrap())).await
    }

    async fn translate(&self) -> Result<Value, Refusal> {
        stage_sealed(&self.f.runner, Direction::ToClaude, &self.request).await
    }

    async fn reset(&self) -> Result<Value, Refusal> {
        self.move_call(
            RESET_DESTINATION,
            json!({"session_ref":self.reference, "source_ref":self.request.session_ref}),
        )
        .await
    }

    async fn adopt(&self) {
        if self.f.runner.test_staged_at(&self.reference).is_some() {
            let path = moved_view_dir(self.f._dir.path())
                .join(format!("{}.json", self.destination.identity.session));
            let receipt: Value = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
            let method = "session.install_view";
            let request = json!({"method":method, "params":{"view":receipt["view"]}}).to_string();
            Box::pin(calls::serve(
                &self.f.runner,
                method,
                self.destination.principal.as_ref(),
                Some(&self.destination),
                request.as_bytes(),
            ))
            .await
            .unwrap();
        }
        self.f
            .call(
                &self.destination,
                "harness.host_start",
                json!({
                    "plan":self.plan, "send_id":"dest-start", "model":target_model(),
                }),
            )
            .await
            .unwrap();
        self.f
            .call(
                &self.destination,
                "session.adopt",
                json!({
                    "plan":self.plan, "send_id":"dest-adopt",
                }),
            )
            .await
            .unwrap();
        // The chat's first model request goes out only after its history is in.
        let reference = self.destination.session_ref().unwrap();
        self.f.runner.intake_ended_for_test(&reference).await;
    }

    async fn stage_abort_adopt(&self) -> (Value, PathBuf, PathBuf) {
        let translated = self.translate().await.unwrap();
        let list: Value =
            serde_json::from_slice(&fs::read(translated["move_list"].as_str().unwrap()).unwrap())
                .unwrap();
        let view = write_waiting_view(
            self.f._dir.path(),
            &self.destination.identity.session,
            &list,
        );
        assert_eq!(
            self.move_call(ABORT, json!({"session_ref":self.request.session_ref}))
                .await
                .unwrap(),
            json!({"aborted":true})
        );
        let old_folder = self
            .f
            ._dir
            .path()
            .join("claude-code/sessions")
            .join(&self.destination.identity.session);
        fs::create_dir(&old_folder).unwrap();
        fs::write(old_folder.join("keep"), b"not deleted").unwrap();
        self.adopt().await;
        (list, view, old_folder)
    }
}

fn moved_view_dir(root: &Path) -> PathBuf {
    crate::moved_view::folder(root)
}

fn write_waiting_view(root: &Path, name: &str, list: &Value) -> PathBuf {
    let through = list["newest"]["ordinal"].as_u64().unwrap() - 1;
    let cut = list["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["entry"]["ordinal"] == through)
        .unwrap();
    write_waiting_view_through(
        root,
        name,
        cut["entry"]["mid"].as_str().unwrap(),
        list["tag_floor"].as_u64().unwrap(),
    )
}

fn write_waiting_view_through(
    root: &Path,
    name: &str,
    through: &str,
    tag_checkpoint: u64,
) -> PathBuf {
    let view = View::seal(
        1,
        vec![
            Edit::new(
                1,
                EditOp::Insert {
                    at: InsertAt::Start,
                    message: InsertedMessage::new(
                        "head",
                        Role::User,
                        vec!["translated summary".into()],
                    ),
                },
            ),
            Edit::new(
                1,
                EditOp::Cut {
                    through: through.into(),
                },
            ),
        ],
    );
    let dir = moved_view_dir(root);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{name}.json"));
    fs::write(
        &path,
        serde_json::to_vec(&json!({"view":view, "tag_checkpoint":tag_checkpoint})).unwrap(),
    )
    .unwrap();
    path
}

#[tokio::test]
async fn harness_move_numbers_continue_after_the_kept_message_even_after_undo() {
    let rig = ResetRig::new().await;
    let runner = &rig.f.runner;
    let source = &rig.request.session_ref;
    let newest = rig.request.through_mid.as_deref().unwrap();
    let kept = runner
        .store
        .read(source, |tx| tx.highest_given())
        .unwrap()
        .unwrap();
    // An undo removes the message from the active line, not the record of tags seen.
    let shown = kept + 10;
    runner
        .compaction()
        .unwrap()
        .sessions
        .store_for_test()
        .record_numbers(
            source,
            runner.now(),
            &[(shown, "undone".into(), "p".into())],
        )
        .unwrap();
    assert_move_window(&rig, newest, Some(kept), shown, shown, kept - 1).await;
}

#[tokio::test]
async fn harness_move_unnumbered_tail_keeps_the_source_floor_not_the_reply_floor() {
    let mut rig = ResetRig::new().await;
    let source = &rig.request.session_ref;
    let floor = rig
        .f
        .runner
        .store
        .read(source, |tx| tx.highest_given())
        .unwrap()
        .unwrap();
    let newest = "only-thinking";
    let mut row = assistant(
        "anthropic",
        json!([{"type":"reasoning", "text":"thought", "native":{"signature":"signed"}}]),
    );
    row["id"] = json!(newest);
    rig.f.host.push(row);
    rig.f.observe(source).await;
    rig.request.through_mid = Some(newest.into());
    assert_move_window(&rig, newest, None, floor, floor + 10, floor).await;
}

async fn assert_move_window(
    rig: &ResetRig,
    source_mid: &str,
    kept_tag: Option<u64>,
    source_floor: u64,
    reply_floor: u64,
    checkpoint: u64,
) {
    let runner = &rig.f.runner;
    let stored = runner
        .store
        .read(&rig.request.session_ref, |tx| {
            tx.message_numbers(&[source_mid])
        })
        .unwrap();
    assert!(
        matches!(stored.as_slice(), [Stored::Row(numbers)] if *numbers == kept_tag.map(|tag| (tag, tag)))
    );

    let moved = rig.translate().await.unwrap();
    let list: Value =
        serde_json::from_slice(&fs::read(moved["move_list"].as_str().unwrap()).unwrap()).unwrap();
    assert_eq!(list["tag_floor"], source_floor);
    let tail = list["newest"]["mid"].as_str().unwrap();
    let name = &rig.destination.identity.session;
    if kept_tag.is_some() {
        let mut receipt_list = list.clone();
        receipt_list["tag_floor"] = json!(reply_floor);
        write_waiting_view(rig.f._dir.path(), name, &receipt_list);
    } else {
        // A sealed move cannot remove the last turn. Leave the unnumbered tail in use.
        let dir = moved_view_dir(rig.f._dir.path());
        fs::create_dir_all(&dir).unwrap();
        fs::write(
            dir.join(format!("{name}.json")),
            json!({
                "view": View::seal(1, Vec::new()), "tag_checkpoint": reply_floor,
            })
            .to_string(),
        )
        .unwrap();
    }
    rig.adopt().await;
    let step = runner
        .compaction_step(&rig.reference, "", None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(step.view_version, Some(1));

    let views = runner
        .compaction()
        .unwrap()
        .sessions
        .views(&rig.reference)
        .unwrap();
    let base = views.base.as_ref();
    let session = runner.session(&rig.reference).unwrap().unwrap();
    let mut rows = runner
        .host_rows(
            &rig.reference,
            &session,
            base.map(|base| base.through.as_str()),
        )
        .await
        .unwrap()
        .unwrap();
    rows.push(Arc::new(hosts().claude_transcript_message(
        "first-after-move",
        "user",
        &json!({"role":"user","content":"Next turn"}),
        Some(3000),
    )));
    let entries = runner
        .map_rows(&rig.reference, &session, &rows, base)
        .await
        .unwrap();
    if let Some(tag) = kept_tag {
        let kept = entries.iter().find(|entry| entry.mid == tail).unwrap();
        assert_eq!(json!(kept.digest), list["newest"]["digest"]);
        assert_eq!(kept.parts.iter().find_map(|part| part.tag), Some(tag));
    }
    let next = entries.last().unwrap();
    assert_eq!(next.mid, "first-after-move");
    assert_eq!(
        next.parts[0].tag,
        Some(source_floor + 1),
        "sealed moves never reuse a number"
    );
    assert_eq!(views.move_in_tag_floor, Some(source_floor));
    if kept_tag.is_some() {
        assert_eq!(base.unwrap().checkpoint, checkpoint);
    } else {
        assert!(base.is_none());
    }
}

#[tokio::test]
async fn harness_move_reset_reopens_an_aborted_destination_and_installs_its_first_view() {
    let rig = ResetRig::new().await;
    let (list, view, old_folder) = rig.stage_abort_adopt().await;
    let runner = &rig.f.runner;
    let old = runner.session(&rig.reference).unwrap().unwrap();
    assert!(!old.lineage.starts_with("lin_move_"));
    let mut run = runner
        .store
        .read(&rig.request.session_ref, |tx| tx.runs::<RunRecord>())
        .unwrap()
        .pop()
        .unwrap();
    run.lineage = old.lineage.clone();
    run.state = "active".into();
    run.ended_at = None;
    runner
        .store
        .write(&rig.reference, |tx| tx.put_run(&run.run_id, &run))
        .unwrap();
    let refusal = runner
        .compaction_step(&rig.reference, "", None, None, None)
        .await
        .unwrap_err();
    assert!(refusal.message.contains("UnknownMessage"), "{refusal:?}");
    assert_eq!(
        runner
            .store
            .read(&rig.reference, |tx| tx.step_refusal())
            .unwrap()
            .unwrap()
            .reason,
        "compaction_unavailable"
    );
    assert_eq!(
        rig.translate().await.unwrap_err().code,
        "harness_move_destination_not_fresh"
    );

    let route = admit(
        RESET_DESTINATION,
        rig.destination.principal.as_ref(),
        true,
        Some(&rig.destination),
    )
    .unwrap();
    let reset_request = json!({
        "method": RESET_DESTINATION,
        "params": {"session_ref": rig.reference, "source_ref": rig.request.session_ref},
    });
    let refusal = Box::pin(serve_route(
        runner,
        route,
        reset_request.to_string().as_bytes(),
    ))
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "invalid_request");
    assert_eq!(refusal.message, "unknown harness_move method");

    // A live store admits a session at the store's lowest unused history-line
    // generation, not at 0.
    let mut admitted = runner.session(&rig.reference).unwrap().unwrap();
    admitted.lineage_generation = 3133;
    runner
        .store
        .write(&rig.reference, |tx| tx.put_session(&admitted, runner.now()))
        .unwrap();
    // Claude Code's own API-error reply to a refused step is indexed and counted as a
    // step under its content hash. It never reached the provider.
    let synthetic = "c2e0dbb278ccc27eaea7103b163f275bd38aca90ec931d8b77db942b00d0bb11";
    runner
        .store
        .write(&rig.reference, |tx| {
            tx.tx.execute(
                "INSERT INTO harness_runner_usage_step VALUES (?1, ?2)",
                rusqlite::params![rig.reference, synthetic],
            )?;
            tx.tx.execute(
                "INSERT INTO harness_runner_entry (session_ref, lineage, ordinal, mid, written_at, role,
                    origin, host_semantic_digest, entry_digest, tag_rendered, raw_bytes)
                 VALUES (?1, ?2, 9000, ?3, 1, 'assistant', 'host', 'd', 'd', 0, 1)",
                rusqlite::params![rig.reference, admitted.lineage, synthetic],
            )
        })
        .unwrap();

    let waiting = fs::read(&view).unwrap();
    let reset = rig.reset().await.unwrap();
    assert_eq!(reset["reset"], true);
    let archived = Path::new(reset["set_aside"].as_str().unwrap());
    assert_eq!(
        fs::read(
            archived
                .join(&rig.destination.identity.session)
                .join("keep")
        )
        .unwrap(),
        b"not deleted"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        assert_eq!(
            fs::metadata(archived).unwrap().permissions().mode() & 0o777,
            0o700
        );
    }
    assert!(!old_folder.exists());
    assert_eq!(fs::read(&view).unwrap(), waiting);
    assert!(runner.session(&rig.reference).unwrap().is_none());
    assert!(runner
        .store
        .read(&rig.reference, |tx| tx.runs::<RunRecord>())
        .unwrap()
        .is_empty());
    assert_eq!(rig.reset().await.unwrap()["status"], "already reset");

    let translated = rig.translate().await.unwrap();
    let after: Value =
        serde_json::from_slice(&fs::read(translated["move_list"].as_str().unwrap()).unwrap())
            .unwrap();
    assert_eq!(after["messages"], list["messages"]);
    rig.adopt().await;
    let admitted = runner.session(&rig.reference).unwrap().unwrap();
    assert_ne!(admitted.incarnation, old.incarnation);
    assert!(admitted.lineage.starts_with("lin_move_"));
    assert!(runner
        .translated_marker_cut(&rig.reference)
        .unwrap()
        .is_some());
    let step = runner
        .compaction_step(&rig.reference, "", None, None, None)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(step.view_version, Some(1));
    assert!(step.managed);
    assert!(json!(step.plan).to_string().contains("translated summary"));
    // The sealed import uses its own installed receipt; the old waiting file was not consumed.
    assert_eq!(fs::read(view).unwrap(), waiting);
    assert_eq!(
        rig.reset().await.unwrap_err().detail.unwrap()["condition"],
        "translation_not_consumed"
    );
}

#[tokio::test]
async fn harness_move_reset_preserves_head_backup_cursor_and_index() {
    use crate::agent_streams::{
        cursor::{Cursors, IdChanges, Put},
        door::Door,
        producer::{Driver, Head, Heads, Parts},
        sources::Source,
        stand_in::StandInDoor,
        ContainerNaming, Pacing,
    };
    use std::{sync::Mutex, time::Duration};

    struct Destination(Mutex<Head>);
    #[async_trait::async_trait]
    impl Heads for Destination {
        async fn heads(&self) -> Result<Vec<Head>, crate::Error> {
            Ok(vec![self.0.lock().unwrap().clone()])
        }
    }

    let rig = ResetRig::new().await;
    let (_, _, old_folder) = rig.stage_abort_adopt().await;
    let old = old_folder.join("keep");
    fs::write(&old, b"{\"user\":\"before reset\"}\n").unwrap();
    let heads = Arc::new(Destination(Mutex::new(Head {
        session_ref: rig.reference.clone(),
        harness: HARNESS.into(),
        native: rig.destination.identity.session.clone(),
        source: Source::File { path: old.clone() },
        project_root: rig.f._dir.path().display().to_string(),
        last_activity: 1,
    })));
    let door = Arc::new(StandInDoor::uploading());
    let mut driver = Driver::new(Parts {
        store: rig.f.store.clone(),
        door: door.clone(),
        heads: heads.clone(),
        hosts: Arc::new(crate::opencode2::runner_hosts::LiveHosts {
            opencode2: None,
            claude_code_version: None,
            journals: None,
        }),
        pacing: Pacing {
            sweep: Duration::ZERO,
            ..Pacing::default()
        },
        restored: false,
        naming: ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    driver.settle().await;
    let before = driver.cursors().load(&rig.reference).unwrap().unwrap();
    assert!(before.end > 0);
    let id = "backup-index-entry";
    for naming in [ContainerNaming::SessionRef, ContainerNaming::Legacy] {
        let cursors = Cursors::for_naming(rig.f.store.clone(), naming).unwrap();
        let mut cursor = before.clone();
        if naming == ContainerNaming::Legacy {
            cursor.container = crate::agent_streams::container_ref(&rig.reference);
            cursors.create(&cursor).unwrap();
        }
        cursors
            .admitted(
                before.end,
                &cursor,
                &IdChanges {
                    put: vec![Put {
                        id: id.into(),
                        bytes: 1,
                        digest: "indexed-digest".into(),
                    }],
                    ..Default::default()
                },
            )
            .unwrap();
    }

    assert_eq!(rig.reset().await.unwrap()["reset"], true);
    assert!(!old.exists());
    for naming in [ContainerNaming::SessionRef, ContainerNaming::Legacy] {
        let cursors = Cursors::for_naming(rig.f.store.clone(), naming).unwrap();
        let saved = cursors
            .load(&rig.reference)
            .unwrap()
            .expect("reset removed the backup cursor");
        assert_eq!(saved.end, before.end);
        assert_eq!(saved.hash, before.hash);
        assert!(cursors.ids(&rig.reference).unwrap().contains(id));
    }

    rig.translate().await.unwrap();
    rig.adopt().await;
    let native = Uuid::new_v4().to_string();
    let new = rig.f._dir.path().join(format!("{native}.jsonl"));
    let replacement = b"{\"user\":\"after reset!\"}\n";
    assert_eq!(replacement.len(), b"{\"user\":\"before reset\"}\n".len());
    fs::write(&new, replacement).unwrap();
    {
        let mut head = heads.0.lock().unwrap();
        head.native = native;
        head.source = Source::File { path: new };
    }
    driver.settle().await;
    assert_eq!(driver.stopped(&rig.reference), None);
    let (floor, _) = door.stream(&rig.reference);
    assert_eq!(floor, before.end);
    let mut replay = crate::agent_streams::restore::Replay::default();
    crate::agent_streams::restore::read_stream(&Door::new(door), &rig.reference, |frame| {
        replay.apply(frame)
    })
    .await
    .unwrap();
    assert_eq!(replay.file, replacement);
}

#[tokio::test]
async fn harness_move_reset_refuses_unproven_or_used_destinations() {
    let rig = ResetRig::new().await;
    let runner = &rig.f.runner;
    async fn assert_condition(reply: Result<Value, Refusal>, name: &str) {
        let refused = reply.unwrap_err();
        assert_eq!(refused.code, "harness_move_reset_refused", "{refused:?}");
        assert_eq!(refused.detail.unwrap()["condition"], name);
    }
    assert_condition(rig.reset().await, "waiting_moved_view").await;
    assert_condition(rig.move_call(RESET_DESTINATION, json!({"session_ref":rig.request.session_ref, "source_ref":"0123456789abcdef0123456789abcdef"})).await, "claude_code_destination").await;
    rig.translate().await.unwrap();
    assert_condition(rig.reset().await, "translation_not_consumed").await;
    rig.move_call(ABORT, json!({"session_ref":rig.request.session_ref}))
        .await
        .unwrap();
    let (_, view, folder) = rig.stage_abort_adopt().await;
    assert_condition(
        rig.move_call(
            RESET_DESTINATION,
            json!({"session_ref":rig.reference, "source_ref":"0123456789abcdef0123456789abcdef"}),
        )
        .await,
        "source",
    )
    .await;
    let moved = fs::read(&view).unwrap();
    fs::remove_file(&view).unwrap();
    assert_condition(rig.reset().await, "waiting_moved_view").await;
    fs::write(&view, moved).unwrap();

    // A second history line means the destination's history was replaced.
    runner
        .store
        .write(&rig.reference, |tx| {
            tx.tx.execute(
                "INSERT INTO harness_runner_lineage (session_ref, lineage) VALUES (?1, 'lin_replaced')",
                [&rig.reference],
            )
        })
        .unwrap();
    assert_condition(rig.reset().await, "translation_not_consumed").await;
    runner
        .store
        .write(&rig.reference, |tx| {
            tx.tx.execute(
                "DELETE FROM harness_runner_lineage WHERE session_ref=?1 AND lineage='lin_replaced'",
                [&rig.reference],
            )
        })
        .unwrap();

    let mut earlier = runner
        .store
        .read(&rig.request.session_ref, |tx| tx.sends::<SendRecord>())
        .unwrap()
        .pop()
        .unwrap();
    earlier.accepted_at = 1;
    runner
        .store
        .write(&rig.reference, |tx| tx.put_send(&earlier.send_id, &earlier))
        .unwrap();
    assert_condition(rig.reset().await, "no_forwarded_request").await;
    runner
        .store
        .write(&rig.reference, |tx| {
            tx.tx.execute(
                "DELETE FROM harness_runner_send WHERE session_ref=?1",
                [&rig.reference],
            )?;
            tx.tx.execute(
                "INSERT INTO harness_runner_usage_step VALUES (?1,'msg_fake_billed_step')",
                [&rig.reference],
            )?;
            Ok(())
        })
        .unwrap();
    assert_condition(rig.reset().await, "no_billing_report").await;
    runner
        .store
        .write(&rig.reference, |tx| {
            tx.tx.execute(
                "DELETE FROM harness_runner_usage_step WHERE session_ref=?1",
                [&rig.reference],
            )
        })
        .unwrap();

    let native = Uuid::parse_str(&rig.destination.identity.session).unwrap();
    // Claude Code names the journal's folder after the project's resolved path. On Windows
    // the temporary folder can be named by its short form instead (`RUNNER~1`).
    let project = rig.f._dir.path().canonicalize().unwrap();
    let file = claude_code::process::session_file(&folder, &project, native);
    fs::create_dir_all(file.parent().unwrap()).unwrap();
    fs::write(
        &file,
        format!(
            "{}\n",
            json!({"type":"assistant", "uuid":Uuid::new_v4(),
        "message":{"id":"msg_already_answered", "role":"assistant", "model":"claude-haiku-5-5",
                   "content":[{"type":"text","text":"already answered"}]}})
        ),
    )
    .unwrap();
    assert_condition(rig.reset().await, "no_model_reply").await;
    fs::remove_file(file).unwrap();
    let compaction = runner.compaction().unwrap();
    let store = compaction.sessions.store_for_test();
    let mut stored = store.load(&rig.reference).unwrap();
    Arc::make_mut(&mut stored.views).applied = Some(View::seal(1, Vec::new()));
    store.put(&rig.reference, &stored).unwrap();
    assert_condition(rig.reset().await, "no_installed_view").await;
    Arc::make_mut(&mut stored.views).applied = None;
    store.put(&rig.reference, &stored).unwrap();
    runner.request_handed(&rig.reference, 1);
    assert_condition(rig.reset().await, "no_forwarded_request").await;
    assert!(folder.join("keep").exists());
    assert!(runner.session(&rig.reference).unwrap().is_some());
    assert_eq!(
        rig.translate().await.unwrap_err().code,
        "harness_move_destination_not_fresh"
    );
}
