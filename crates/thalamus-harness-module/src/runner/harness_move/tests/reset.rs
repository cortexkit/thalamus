use super::*;
use crate::runner::{host, stand_in::ProviderHandle, test_providers, RunRecord};
use cortexkit_role_compaction::{
    read::Role,
    view::{Edit, EditOp, InsertAt, InsertedMessage, View},
};
use std::{fs, path::Path};

struct ResetRig {
    f: Fixture,
    destination: Binding,
    reference: String,
    request: Translate,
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
                    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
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
        serve(&self.f.runner, &serde_json::to_vec(&body).unwrap()).await
    }

    async fn translate(&self) -> Result<Value, Refusal> {
        self.move_call(TRANSLATE, json!(self.request)).await
    }

    async fn reset(&self) -> Result<Value, Refusal> {
        self.move_call(
            RESET_DESTINATION,
            json!({"session_ref":self.reference, "source_ref":self.request.session_ref}),
        )
        .await
    }

    async fn adopt(&self) {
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
        .find(|row| row["entry"] == through)
        .unwrap();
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
                    through: cut["mid"].as_str().unwrap().into(),
                },
            ),
        ],
    );
    let dir = moved_view_dir(root);
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{name}.json"));
    fs::write(
        &path,
        serde_json::to_vec(&json!({"view":view, "tag_checkpoint":list["tag_floor"]})).unwrap(),
    )
    .unwrap();
    path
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
    assert_eq!(rig.translate().await.unwrap_err().code, "held");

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
    assert!(!view.exists());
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
        producer::{Driver, Head, Heads, LiveHosts, Parts},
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
        hosts: Arc::new(LiveHosts {
            opencode2: None,
            claude_code_version: None,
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
    let file = claude_code::process::session_file(&folder, rig.f._dir.path(), native);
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
    assert_eq!(rig.translate().await.unwrap_err().code, "held");
}
