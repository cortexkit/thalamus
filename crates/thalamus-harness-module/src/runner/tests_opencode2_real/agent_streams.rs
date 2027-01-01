//! Agent streams on a real OpenCode 2 server: a head streamed to a stand-in session
//! door while it runs turns with a shell call and an edit, deleted from the server, and
//! rebuilt from its stream through OpenCode's import; and a turn that completes while the
//! door answers nothing.
use super::{model, plan, Rig};
use crate::agent_data::receive::{Connected, Host, Server};
use crate::agent_streams::restore::ImportHost;
use crate::agent_streams::round_trip::{Listed, Streaming};
use crate::agent_streams::stand_in::StandInDoor;
use crate::agent_streams::{Change, Pacing};
use crate::opencode2::runner_hosts::LiveHosts;
use crate::runner::store::harness_content::ContentLocator;
use cortexkit_role_agent_data::errors::ErrorBody;
use serde_json::value::RawValue;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[derive(Clone, Copy)]
enum RebuildReader {
    Acknowledged,
    Absent,
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_agent_data_freeze_blocks_send_until_abort() {
    let rig = Rig::start("move-freeze-opencode2").await;
    let binding = rig.binding("ses_move_freeze");
    let first = rig
        .turn(
            &binding,
            json!({"prompt":"First turn", "send_id":"first", "model":model(),
        "plan":plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    crate::agent_streams::round_trip::check_move_cut(
        &rig.runner,
        &binding,
        "opencode2-session",
        Arc::new(LiveHosts {
            opencode2: Some(rig.running.host().clone()),
            claude_code_version: None,
            journals: None,
        }),
    )
    .await;
    let after = rig
        .turn(&binding, json!({"prompt":"After abort", "send_id":"after"}))
        .await;
    assert_eq!(after["state"], "completed", "{after}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_moves_between_servers_and_renders_the_same_next_request() {
    opencode_move_and_return(None, false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_move_with_registered_name_preserves_next_request() {
    opencode_move_and_return(None, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_rebuilds_after_return_and_renders_the_same_next_request() {
    opencode_move_and_return(Some(RebuildReader::Acknowledged), false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_rebuilds_after_return_without_a_spending_tracker() {
    opencode_move_and_return(Some(RebuildReader::Absent), false).await;
}

struct ReturnBilling {
    roots: PathBuf,
    reference: String,
    expected: AtomicU64,
}

impl ReturnBilling {
    fn check(&self) {
        crate::agent_streams::round_trip::check_move_billing_root(
            &self.roots,
            "opencode2",
            &self.reference,
            self.expected.load(Ordering::Relaxed),
            false,
        );
    }
}

struct WatchedReturnHost(Arc<crate::opencode2::Opencode2Host>, Arc<ReturnBilling>);
struct WatchedReturnServer(Arc<dyn Server>, Arc<ReturnBilling>);

#[async_trait::async_trait]
impl Host for WatchedReturnHost {
    async fn connect(&self) -> Result<Connected, ErrorBody> {
        let Connected::OpenCode(server) = self.0.connect().await? else {
            unreachable!()
        };
        Ok(Connected::OpenCode(Arc::new(WatchedReturnServer(
            server,
            self.1.clone(),
        ))))
    }

    fn stream_database(&self) -> Option<PathBuf> {
        self.0.stream_database()
    }
}

#[async_trait::async_trait]
impl Server for WatchedReturnServer {
    async fn version(&self) -> Result<String, ErrorBody> {
        self.0.version().await
    }

    async fn session_info(&self, native: &str) -> Result<Option<Value>, ErrorBody> {
        self.0.session_info(native).await
    }

    async fn import(&self, body: std::fs::File, len: u64) -> Result<Value, ErrorBody> {
        self.1.check();
        self.0.import(body, len).await
    }

    async fn remove(&self, native: &str) -> Result<(), ErrorBody> {
        self.1.check();
        assert!(
            self.0.session_info(native).await?.is_some(),
            "the closed native copy is still present"
        );
        self.0.remove(native).await
    }

    async fn messages(
        &self,
        native: &str,
        cursor: Option<&str>,
    ) -> Result<(Vec<Box<RawValue>>, Option<String>), ErrorBody> {
        self.0.messages(native, cursor).await
    }
}

async fn opencode_move_and_return(rebuild_reader: Option<RebuildReader>, named: bool) {
    // Keep the two-server scenario out of the wrapper's stack frame.
    Box::pin(opencode_move_with_backup(
        rebuild_reader,
        named,
        None,
        false,
    ))
    .await;
}

use crate::agent_streams::round_trip::RestoreStory;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_restored_open_copy_allows_the_move_back() {
    Box::pin(opencode_move_with_backup(
        Some(RebuildReader::Absent),
        false,
        Some(RestoreStory::WasOpen),
        false,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_restored_closed_copy_opens_with_its_new_history() {
    Box::pin(opencode_move_with_backup(
        Some(RebuildReader::Absent),
        false,
        Some(RestoreStory::WasClosed),
        false,
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_follows_folder_then_moves_to_another_computer() {
    Box::pin(opencode_move_with_backup(None, false, None, true)).await;
}

async fn opencode_move_with_backup(
    rebuild_reader: Option<RebuildReader>,
    named: bool,
    story: Option<RestoreStory>,
    follows_folder: bool,
) {
    use crate::agent_data::receive::{test_root, Receiver, TestInventory};
    use crate::agent_streams::{
        cursor::Cursors,
        door::Door,
        hash,
        round_trip::{check_move_ride, check_running_move, queue_move_ride, StreamMove, MOVE_RIDE},
        ContainerNaming,
    };
    use cortexkit_role_agent_data::errors::RefusalCode;

    let rebuild = rebuild_reader.is_some();
    let mut source = rig("opencode-move-source").await;
    let receiver = rig("opencode-move-receiver").await;
    use crate::runner::billing::TrackerInstallation::{Absent, Installed};
    let catalog = source.runner.watch_tracker_catalog_for_test();
    catalog.send_replace((0, Installed));
    receiver
        .runner
        .enable_billing(&receiver.root, None)
        .unwrap();
    let astrocyte = Arc::new(super::Astrocyte {
        response: std::sync::Mutex::new(Ok(json!({"watermark_ms":null}))),
    });
    if rebuild {
        source
            .runner
            .enable_billing(&source.root, Some(astrocyte.clone()))
            .unwrap();
    }
    let binding = |rig: &Rig| {
        let mut binding = rig.binding("ses_move_across_folders");
        let stamp = binding.stamp.as_mut().unwrap();
        stamp.kind = subc_protocol::scope::ScopeKind::Head;
        stamp.owner_authorized = true;
        stamp.attributes.agent_id = Some("agent-1".into());
        stamp.project_id = Some("the-project".into());
        binding
    };
    let mut from = binding(&source);
    let to = binding(&receiver);
    let reference = from.session_ref().unwrap();
    let name = named.then(|| from.identity.session.clone());
    let name = name.as_deref();
    assert_eq!(to.session_ref().unwrap(), reference);
    let folder = to.project_root().unwrap();
    assert_ne!(from.project_root().unwrap(), folder);
    let mut source_host = source.running.host().clone();
    let destination_host = receiver.running.host().clone();
    // Both servers run the executable under test, so each must report the version that
    // executable prints; the fixture runs against whichever OpenCode version is staged.
    let under_test = source_host.executable_version().await.unwrap();
    assert_eq!(
        destination_host.executable_version().await.unwrap(),
        under_test
    );
    for host in [&source_host, &destination_host] {
        let client = host.running_client().await.unwrap();
        assert_eq!(
            crate::opencode2::runner_hosts::client_version(&client)
                .await
                .unwrap(),
            under_test
        );
    }
    let with_rides = !rebuild && !named;
    const BELOW_WINDOW: &str = "Clock note below the retained runner window.";
    let mut surface = plan(&["aft", "prefrontal-core"]);
    if with_rides {
        surface["senders"] = json!([{"module":"magic-context"}]);
    }
    for (send, prompt) in [
        ("t1", "Start this chat."),
        ("t2", "EDIT_TURN Edit the notes."),
    ] {
        let mut params = json!({"prompt":prompt,"send_id":send});
        if send == "t1" {
            params["model"] = model();
            params["plan"] = surface.clone();
        } else if with_rides {
            queue_move_ride(&source.runner, &from, "below-window", BELOW_WINDOW).await;
        }
        let reply = if !rebuild && send == "t1" {
            super::model_control(&source, "hold-next");
            let run = source.start_run_within(&from, params, 30).await;
            tokio::time::timeout(Duration::from_secs(30), async {
                while !source
                    .captures()
                    .iter()
                    .any(|capture| capture["body"].to_string().contains(prompt))
                {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
            .await
            .expect("OpenCode did not ask the model for the held turn");
            check_running_move(
                &source.runner,
                "opencode2-session",
                name.unwrap_or(&reference),
                &run,
            )
            .await;
            super::model_control(&source, "release");
            super::settle(&source.runner, &from, &run, 30).await
        } else {
            source.turn(&from, params).await
        };
        assert_eq!(reply["state"], "completed", "{reply}");
    }
    if with_rides {
        check_move_ride(&source.runner, &from, "below-window").await;
        queue_move_ride(&source.runner, &from, "in-window", MOVE_RIDE).await;
        let reply = source
            .turn(
                &from,
                json!({"prompt":"EACH_TOOL Check again.", "send_id":"t3"}),
            )
            .await;
        assert_eq!(reply["state"], "completed", "{reply}");
        check_move_ride(&source.runner, &from, "in-window").await;
        if !follows_folder {
            cut_before_last_ride(&source, &reference);
        }
    }
    if follows_folder {
        let history = json!({"from_ordinal": 1, "limit": 4});
        let before = source.call(&from, "session.read", history.clone()).await;
        let prior = sent_with(&source, "Check again.");
        let folder = from
            .project_root()
            .unwrap()
            .with_file_name("renamed-project");
        std::fs::rename(from.project_root().unwrap(), &folder).unwrap();
        from.set_folder(&folder);
        from.stamp.as_mut().unwrap().scope_epoch += 1;
        source.runner.set_follows_folder(true);
        let prompt = "The project moved on this computer.";
        // The send first moves the chat to the new folder, which makes its future the widest.
        let renamed = json!({"prompt": prompt, "send_id": "renamed"});
        let done = Box::pin(source.turn(&from, renamed)).await;
        assert_eq!(done["state"], "completed", "{done}");
        let current = native(&source, &reference);
        let client = source_host.running_client().await.unwrap();
        let info = client.session(&current).await.unwrap().unwrap();
        assert_eq!(info["location"]["directory"], folder.to_str().unwrap());
        let after = source.call(&from, "session.read", history).await;
        assert_eq!(after["messages"], before["messages"]);
        let next = sent_with(&source, prompt);
        super::super::assert_request_message_prefix(&prior, &next);
        if with_rides {
            cut_before_last_ride(&source, &reference);
        }
    }
    assert!(crate::agent_streams::is_agent_head(
        &source.runner.session(&reference).unwrap().unwrap()
    ));
    let native = native(&source, &reference);
    let backup = source.root.join("store-backup");
    if story == Some(RestoreStory::WasOpen) {
        crate::agent_streams::round_trip::back_up_store(&source.root, &backup);
    }
    let mut cut = StreamMove::export_with_hosts(
        &source.runner,
        &reference,
        name,
        "opencode2-session",
        Arc::new(LiveHosts {
            opencode2: Some(source_host.clone()),
            claude_code_version: None,
            journals: None,
        }),
        rebuild,
    )
    .await;
    receiver.runner.set_move_receiver(Receiver::new(
        &receiver.root,
        cut.receiver_door(),
        Arc::new(TestInventory {
            roots: vec![test_root(folder, "bound")],
            resolves: "the-project",
        }),
        Some(destination_host.clone()),
    ));
    let described = cut.describe(&receiver.runner).await;
    assert_eq!(
        described["formats"]["writes"]["opencode2-session"],
        format!("opencode2/{under_test}/1")
    );
    let imported = cut.receive_step(&receiver.runner, "import").await;
    assert_eq!(imported["items"][0]["sessionRef"], reference);
    let client = destination_host.running_client().await.unwrap();
    assert!(
        client.session(&native).await.unwrap().is_none(),
        "staging touched OpenCode"
    );
    cut.receive_step(&receiver.runner, "activate").await;
    let database = crate::opencode2::stored_media::database(&destination_host.server_key());
    let newest_seq = || {
        rusqlite::Connection::open_with_flags(&database, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap()
            .query_row(
                "SELECT MAX(seq) FROM session_message WHERE session_id=?1",
                [&native],
                |row| crate::sqlite_integer::read_u64(row, 0),
            )
            .unwrap()
    };
    let cutoff = newest_seq();
    assert!(
        receiver.runner.session(&reference).unwrap().is_none(),
        "activation admitted a runner session"
    );
    assert_eq!(
        client.session(&native).await.unwrap().unwrap()["location"]["directory"],
        folder.to_str().unwrap()
    );
    cut.restart_receiver(&receiver.runner).await;
    let (old, _) = client.messages_text(&native, None, 64).await.unwrap();
    let old_ids = record_ids(&old);

    let started = receiver
        .call(
            &to,
            "harness.host_start",
            json!({"send_id":"start-moved","plan":surface,"model":model()}),
        )
        .await;
    assert_eq!(started["started"], true, "{started}");
    receiver
        .call(
            &to,
            "session.adopt",
            json!({"send_id":"adopt-moved","plan":surface}),
        )
        .await;
    let adopted = receiver.runner.session(&reference).unwrap().unwrap();
    let original = source.runner.session(&reference).unwrap().unwrap();
    assert_eq!(adopted.session, to.identity.session);
    assert_eq!(adopted.lineage, original.lineage);
    let render_seq = |rig: &Rig| {
        rig.store.with_read(|conn| conn.query_row(
            "SELECT json_extract(record,'$.render_seq') FROM harness_runner_session WHERE session_ref=?1",
                [&reference], |row| row.get::<_, i64>(0),
        )).unwrap()
    };
    assert_eq!(render_seq(&receiver), render_seq(&source));
    assert_eq!(adopted.project_root, folder.to_str().unwrap());
    assert_eq!(self::native(&receiver, &reference), native);
    crate::agent_streams::round_trip::check_move_billing_root(
        &receiver.root.join("opencode-sessions/roots.json"),
        "opencode2",
        &reference,
        cutoff,
        named,
    );
    if with_rides {
        let read = json!({"from_ordinal":1,"limit":30,"include_display_facts":true});
        let before = source.call(&from, "session.read", read.clone()).await;
        let after = receiver.call(&to, "session.read", read).await;
        let notices = |body: &Value| {
            body["messages"]
                .as_array()
                .unwrap()
                .iter()
                .filter_map(|row| {
                    row["notices"]
                        .as_array()
                        .filter(|notices| !notices.is_empty())
                        .map(|notices| json!([row["mid"], notices]))
                })
                .collect::<Vec<_>>()
        };
        let expected = notices(&before);
        assert!(
            json!(expected).to_string().contains(MOVE_RIDE),
            "missing notice: {before}"
        );
        assert_eq!(notices(&after), expected);
    }

    let door = cut.door().clone();
    let restored_cut = "3ca04221932c46e1bddce3c22c15ad98";
    let archive = "3ca04221932c46e1bddce3c22c15ad99";
    let return_billing = Arc::new(ReturnBilling {
        roots: source.root.join("opencode-sessions/roots.json"),
        reference: reference.clone(),
        expected: AtomicU64::new(0),
    });
    let takes_back = |source: &Rig| {
        source.runner.set_move_receiver(Receiver::new(
            &source.root,
            door.clone(),
            Arc::new(TestInventory {
                roots: vec![test_root(from.project_root().unwrap(), "bound")],
                resolves: "the-project",
            }),
            Some(Arc::new(WatchedReturnHost(
                source.running.host().clone(),
                return_billing.clone(),
            ))),
        ));
    };
    takes_back(&source);
    assert_eq!(
        cut.release(&source.runner, (!rebuild).then_some(archive))
            .await,
        json!({"enforced":true})
    );
    if story == Some(RestoreStory::WasClosed) {
        crate::agent_streams::round_trip::back_up_store(&source.root, &backup);
    }
    let body =
        json!({"method":"session.send","params":{"prompt":"must not run","send_id":"closed"}})
            .to_string();
    let refused = Box::pin(source.runner.dispatch(&from, body.as_bytes()))
        .await
        .unwrap_err();
    assert_eq!(
        refused.code,
        cortexkit_role_llm_runner::errors::SESSION_HELD_ELSEWHERE
    );
    cut.held_write(!rebuild, &refused);
    if !rebuild {
        assert_eq!(refused.detail.unwrap()["archive"], archive);
    }
    if named {
        // The module starts again while the chat is away. That start passes over the closed
        // copy, so OpenCode's host learns of the chat only when it returns.
        // Apart from the scenario, whose stack frame is large already.
        Box::pin(source.restart()).await;
        source_host = source.running.host().clone();
        takes_back(&source);
    }
    let source_client = source_host.running_client().await.unwrap();
    let before_restore = source_client.session(&native).await.unwrap().unwrap();
    let mut end = door.records(&reference).last().unwrap().1;
    if rebuild {
        let away_prompt = "A turn on the other computer.";
        let away = receiver
            .turn(&to, json!({"prompt":away_prompt, "send_id":"away"}))
            .await;
        assert_eq!(away["state"], "completed", "{away}");
        let frames = cut
            .continued_frames(
                &receiver.runner,
                Arc::new(LiveHosts {
                    opencode2: Some(destination_host.clone()),
                    claude_code_version: None,
                    journals: None,
                }),
            )
            .await;
        assert_new_records(frames, &old_ids, away_prompt);
        end = door.records(&reference).last().unwrap().1;
        let info = client.session(&native).await.unwrap().unwrap();
        let mut messages = Vec::new();
        let mut cursor = None;
        loop {
            let (page, cursors) = client
                .messages_text(&native, cursor.as_deref(), 64)
                .await
                .unwrap();
            messages.extend(page);
            let next = cursors["next"].as_str().map(str::to_owned);
            if next.is_none() {
                break;
            }
            assert_ne!(cursor, next);
            cursor = next;
        }
        return_billing
            .expected
            .store(messages.len() as u64, Ordering::Relaxed);
        #[derive(serde::Serialize)]
        struct History {
            info: Value,
            messages: Vec<Box<serde_json::value::RawValue>>,
        }
        let history = serde_json::to_vec(&History { info, messages }).unwrap();
        let state = receiver.runner.move_snapshot_with_source_for_test(
            &reference,
            Some(crate::runner_snapshot::Source {
                harness: "opencode2".into(),
                host_version: under_test.clone(),
                agent_id: "agent-1".into(),
            }),
        );
        end = crate::agent_streams::round_trip::append_return(
            &door,
            &reference,
            end,
            crate::agent_streams::frame::Kind::RecordSnapshot,
            &history,
            &state,
        )
        .await;
    }
    cut.stop_source();
    door.seal_for_move(restored_cut, &reference, end);
    if let Some(story) = story {
        use crate::agent_streams::round_trip::{check_restored_chat, whole_chat};
        let importer = |rig: &Rig| -> Option<Arc<dyn crate::agent_streams::restore::ImportHost>> {
            Some(rig.running.host().clone())
        };
        if story == RestoreStory::WasOpen {
            use_opencode_backup(&mut source, &backup).await;
            // Apart from the scenario, whose stack frame is large already.
            Box::pin(check_restored_chat(
                &source.runner,
                &from,
                &door,
                importer(&source),
                story,
            ))
            .await;
            let inventory = TestInventory {
                roots: vec![test_root(from.project_root().unwrap(), "bound")],
                resolves: "the-project",
            };
            source.runner.set_move_receiver(Receiver::new(
                &source.root,
                door.clone(),
                Arc::new(inventory),
                Some(source.running.host().clone()),
            ));
        }
        // The open copy's backup came with a new runner. A listing counts only while its sender
        // lives.
        let restored = (story == RestoreStory::WasOpen)
            .then(|| source.runner.watch_tracker_catalog_for_test());
        restored
            .as_ref()
            .unwrap_or(&catalog)
            .send_replace((0, Absent));
        for op in [
            "agent_data.diverged",
            "agent_data.import",
            "agent_data.activate",
        ] {
            let reply = source
                .runner
                .agent_data(cut.request_at(op, restored_cut))
                .await
                .unwrap();
            if op == "agent_data.diverged" {
                assert_eq!(reply["refs"][0]["state"], "at_cut");
            }
        }
        let started = source
            .call(
                &from,
                "harness.host_start",
                json!({"send_id":"start-returned", "plan":surface, "model":model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        source
            .call(
                &from,
                "session.adopt",
                json!({"send_id":"adopt-returned", "plan":surface}),
            )
            .await;
        let said = whole_chat(&source.runner, &from).await;
        assert_eq!(said, whole_chat(&receiver.runner, &to).await);
        if story == RestoreStory::WasClosed {
            use_opencode_backup(&mut source, &backup).await;
            // Apart from the scenario, whose stack frame is large already.
            Box::pin(check_restored_chat(
                &source.runner,
                &from,
                &door,
                importer(&source),
                story,
            ))
            .await;
            assert_eq!(whole_chat(&source.runner, &from).await, said);
        }
        return;
    }
    cut.abort_a_restore(&source.runner, end).await;
    let payload_reads = door.cut_payload_reads();
    let cursors = Cursors::for_naming(
        source.runner.move_store_for_test(),
        ContainerNaming::SessionRef,
    )
    .unwrap();
    let closed_cursor = cursors.load(&reference).unwrap().unwrap();
    let restore = |method| cut.request_at(method, restored_cut);
    for method in [
        "agent_data.diverged",
        "agent_data.import",
        "agent_data.activate",
    ] {
        if rebuild && method == "agent_data.activate" {
            let refused = source.runner.agent_data(restore(method)).await.unwrap_err();
            assert_eq!(refused.code, RefusalCode::Unavailable);
            assert!(refused.message.contains("Astrocyte"), "{refused:?}");
            assert_eq!(
                source_client.session(&native).await.unwrap().unwrap(),
                before_restore
            );
            if matches!(rebuild_reader, Some(RebuildReader::Absent)) {
                catalog.send_replace((0, Absent));
            } else {
                *astrocyte.response.lock().unwrap() = Ok(json!({"watermark_ms":i64::MAX}));
                source.runner.billing_watermark_forget().await;
            }
        }
        let reply = cut
            .return_step(&source.runner, method, restored_cut)
            .await
            .unwrap();
        if method == "agent_data.diverged" {
            assert_eq!(reply["refs"][0]["state"], "at_cut");
        }
        let actual = source_client.session(&native).await.unwrap().unwrap();
        if rebuild && method == "agent_data.activate" {
            assert!(source.runner.session(&reference).unwrap().is_none());
            assert_eq!(actual["id"], native);
        } else {
            assert_eq!(actual, before_restore);
        }
    }
    let returned_cursor = cursors.load(&reference).unwrap().unwrap();
    assert_eq!(returned_cursor.end, end);
    let (returned_history, _) = source_client
        .messages_text(&native, None, 64)
        .await
        .unwrap();
    let returned_ids = record_ids(&returned_history);
    if rebuild {
        let returned_database = crate::opencode2::stored_media::database(&source_host.server_key());
        let cutoff = return_billing.expected.load(Ordering::Relaxed);
        let db = rusqlite::Connection::open_with_flags(
            returned_database,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let sequence = db
            .prepare("SELECT seq FROM session_message WHERE session_id=?1 ORDER BY seq")
            .unwrap()
            .query_map([&native], |row| crate::sqlite_integer::read_u64(row, 0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        drop(db);
        assert_eq!(
            sequence,
            (1..=cutoff).collect::<Vec<_>>(),
            "OpenCode {under_test} must assign destination sequences consecutively from one"
        );
        source.runner.publish_billing(None).unwrap();
        return_billing.check();
        assert!(closed_cursor.end < end);
        assert_eq!(returned_cursor.first_fill_end, Some(end));
        let expected = Door::new(door.clone())
            .digest(&reference, Some(end))
            .await
            .unwrap();
        assert_eq!(
            hash::load(&returned_cursor.hash).unwrap().hex(),
            expected.digest
        );
        assert_eq!(cursors.ids(&reference).unwrap(), returned_ids);
    } else {
        assert_eq!(returned_cursor, closed_cursor);
    }
    if rebuild {
        let started = source
            .call(
                &from,
                "harness.host_start",
                json!({"send_id":"start-returned","plan":surface,"model":model()}),
            )
            .await;
        assert_eq!(started["started"], true, "{started}");
        source
            .call(
                &from,
                "session.adopt",
                json!({"send_id":"adopt-returned","plan":surface}),
            )
            .await;
    } else {
        assert_eq!(
            door.cut_payload_reads(),
            payload_reads,
            "an equal cut was downloaded"
        );
        // The tools of this computer changed while the chat was away. Its program is at rest, so
        // it comes back with the new plan.
        let mut changed_plan = surface.clone();
        changed_plan["senders"] = json!([]);
        let changed = super::super::plan::identity(changed_plan.as_object().unwrap()).unwrap();
        let session = source.runner.session(&reference).unwrap().unwrap();
        assert_ne!(session.plan_identity.as_ref(), Some(&changed));
        for (method, params) in [
            (
                "harness.host_start",
                json!({"send_id":"start-reopened","plan":changed_plan,"model":model()}),
            ),
            (
                "session.adopt",
                json!({"send_id":"adopt-reopened","plan":changed_plan}),
            ),
        ] {
            let reply = source.call(&from, method, params).await;
            assert_eq!(reply["applied_plan_digest"], changed, "{method}: {reply}");
        }
    }
    let next = "What comes after the move?";
    let turn = || json!({"prompt":next, "send_id":"after-move"});
    let received = receiver.turn(&to, turn()).await;
    assert_eq!(received["state"], "completed", "{received}");
    assert!(newest_seq() > cutoff);
    crate::agent_streams::round_trip::check_move_billing_root(
        &receiver.root.join("opencode-sessions/roots.json"),
        "opencode2",
        &reference,
        cutoff,
        false,
    );

    let comparison = source.turn(&from, turn()).await;
    assert_eq!(comparison["state"], "completed", "{comparison}");
    let actual = sent_with(&receiver, next);
    if with_rides {
        for text in [BELOW_WINDOW, MOVE_RIDE] {
            assert_eq!(actual.matches(text).count(), 1, "{actual}");
        }
    }
    assert_eq!(actual, sent_with(&source, next));
    let returned_cut = door.stream(&reference);
    let frames = cut.returned_frames(&returned_cut, end).await;
    assert_new_records(frames, &returned_ids, next);

    source.running.shutdown().await;
    receiver.running.shutdown().await;
}

async fn use_opencode_backup(rig: &mut Rig, backup: &std::path::Path) {
    (rig.store, rig.ledger) = crate::tests::open(&backup.join("store.db"));
    assert!(crate::agent_streams::bring_back::prepare(&rig.store, true).unwrap());
    rig.restart().await;
    rig.runner.enable_billing(&rig.root, None).unwrap();
}

fn cut_before_last_ride(source: &Rig, reference: &str) {
    use super::super::{store::window::WindowCut, tool_result, SendRecord};

    let session = source.runner.session(reference).unwrap().unwrap();
    source
        .runner
        .store
        .write(reference, |tx| {
            let sends: Vec<SendRecord> = tx.tool_result_sends()?;
            let rides = tool_result::landings(&sends, &session.lineage);
            let [(_, early), (_, late)] = rides.as_slice() else {
                panic!("expected two rides: {rides:?}")
            };
            let first = tx.entry_ordinal(&session.lineage, &late.mid)?.unwrap();
            assert!(tx.entry_ordinal(&session.lineage, &early.mid)?.unwrap() < first);
            tx.advance_window(
                &session.lineage,
                &WindowCut {
                    first_ordinal: first,
                    first_mid: late.mid.clone(),
                    mid: "marker".into(),
                    summary_mid: "summary".into(),
                    digest: "digest".into(),
                    marker_written_at: None,
                    head: None,
                },
            )
        })
        .unwrap();
}

fn record_ids(messages: &[Box<serde_json::value::RawValue>]) -> std::collections::BTreeSet<String> {
    messages
        .iter()
        .map(|message| {
            serde_json::from_str::<Value>(message.get()).unwrap()["id"]
                .as_str()
                .unwrap()
                .to_owned()
        })
        .collect()
}

fn assert_new_records(
    frames: Vec<crate::agent_streams::frame::Frame>,
    old: &std::collections::BTreeSet<String>,
    prompt: &str,
) {
    use crate::agent_streams::frame::Kind;
    let mut new = Vec::new();
    for frame in frames {
        match frame.kind {
            Kind::SessionInfo => (),
            Kind::RecordPut => {
                let record: Value = serde_json::from_slice(&frame.payload).unwrap();
                let id = record["id"].as_str().unwrap();
                assert!(!old.contains(id), "re-sent imported record {id}");
                new.push(record);
            }
            kind => panic!("unexpected frame after receiver resumed: {kind:?}"),
        }
    }
    assert!(new
        .iter()
        .any(|message| message["type"] == "user" && message.to_string().contains(prompt)));
    assert!(new.iter().any(|message| message["type"] == "assistant"));
}

/// A rig whose stand-in tool provider answers `bash` and `edit` calls.
async fn rig(label: &str) -> Rig {
    let rig = Rig::start(label).await;
    for (tool, text) in [("bash", "PROBE_TOOL"), ("edit", "EDITED notes.txt")] {
        rig.provider.tool_replies.lock().unwrap().insert(
            ("aft".into(), tool.into()),
            json!({"content": [{"type": "text", "text": text}]}),
        );
    }
    rig
}

/// The OpenCode 2 session the runner hosts `reference` on.
fn native(rig: &Rig, reference: &str) -> String {
    match rig.runner.session(reference).unwrap().unwrap().content {
        Some(ContentLocator::Opencode2 { session, .. }) => session,
        other => panic!("no OpenCode 2 locator: {other:?}"),
    }
}

/// The newest model request whose body holds `text`, as the JSON text it arrived as.
fn sent_with(rig: &Rig, text: &str) -> String {
    rig.raw_captures()
        .into_iter()
        .rev()
        .map(|(_, _, body)| body)
        .find(|body| body.contains(text))
        .unwrap_or_else(|| panic!("no request held {text:?}"))
}

/// An export with what OpenCode's import may change taken out: the session's slug,
/// project, `location`, `subpath` and update time (the import's own write time), and each
/// message's `seq` and update time.
fn comparable(export: &[u8]) -> Value {
    let mut export: Value = serde_json::from_slice(export).unwrap();
    if let Some(info) = export["info"].as_object_mut() {
        for key in ["slug", "projectID", "location", "subpath"] {
            info.remove(key);
        }
        if let Some(Value::Object(time)) = info.get_mut("time") {
            time.remove("updated");
        }
    }
    for message in export["messages"].as_array_mut().into_iter().flatten() {
        if let Some(message) = message.as_object_mut() {
            message.remove("seq");
            if let Some(Value::Object(time)) = message.get_mut("time") {
                time.remove("updated");
            }
        }
    }
    export
}

/// The session's export once its stream holds all of it. OpenCode edits a finished
/// message for its own bookkeeping shortly after the run ends, so the stream is brought up
/// to date and the session exported again until two exports either side of that agree.
async fn settled_export(
    client: &thalamus_harness_opencode::v2::Client,
    native: &str,
    reference: &str,
    runner: &crate::runner::Runner,
    streaming: &mut Streaming,
) -> bytes::Bytes {
    let mut last = client.session_export(native).await.unwrap().unwrap();
    for _ in 0..20 {
        // As the OpenCode 2 driver notes a run's end.
        runner.note_agent_stream_change(reference, Change::RunEnded);
        streaming.settle().await;
        let now = client.session_export(native).await.unwrap().unwrap();
        if now == last {
            return now;
        }
        last = now;
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    panic!("the session kept changing after its run ended");
}

/// A real OpenCode 2 head streamed while it runs four turns, one with a shell call and
/// one with an edit, then deleted from the server and rebuilt from its stream through
/// OpenCode's import. The exports of the original and the rebuilt session are equal apart
/// from what an import renumbers or re-homes, and the model request the rebuilt session
/// sends next is byte for byte the one the original sent for the same prompt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_is_rebuilt_exactly_from_its_stream() {
    let rig = rig("agent-streams-opencode2").await;
    let binding = rig.binding("ses_agentstream");
    let reference = binding.session_ref().unwrap();
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Say hello.", "send_id": "t1", "model": model(),
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let native = native(&rig, &reference);
    let host = rig.running.host().clone();
    let listed = Listed::new(&rig.runner, &[&reference]);
    let mut streaming = Streaming::start(
        listed,
        Arc::new(LiveHosts {
            opencode2: Some(host.clone()),
            claude_code_version: None,
            journals: None,
        }),
    );
    streaming.settle().await;
    for (send, prompt) in [
        ("t2", "TOOL_TURN Run the probe."),
        ("t3", "EDIT_TURN Edit the notes."),
        ("t4", "Fourth turn."),
    ] {
        let status = rig
            .turn(&binding, json!({"prompt": prompt, "send_id": send}))
            .await;
        assert_eq!(status["state"], "completed", "{status}");
        streaming.settle().await;
    }
    let ran: Vec<String> = rig
        .provider
        .requests
        .lock()
        .unwrap()
        .iter()
        .filter(|(module, _)| module == "aft")
        .filter_map(|(_, body)| body["name"].as_str().map(str::to_owned))
        .filter(|name| name == "bash" || name == "edit")
        .collect();
    assert_eq!(ran, ["bash", "edit"], "the shell call and the edit ran");
    let client = host.running_client().await.unwrap();
    let original = settled_export(&client, &native, &reference, &rig.runner, &mut streaming).await;
    // The stream stops here: what the session holds now is what it must come back as.
    streaming.stop();
    let fifth = json!({"prompt": "Fifth turn.", "send_id": "t5"});
    let before = rig.turn(&binding, fifth).await;
    assert_eq!(before["state"], "completed", "{before}");
    let sent_before = sent_with(&rig, "Fifth turn.");
    let requests = rig.raw_captures().len();

    client.remove(&native).await.unwrap();
    assert!(client.session(&native).await.unwrap().is_none());
    streaming
        .restore(&reference, Some(host.clone() as Arc<dyn ImportHost>))
        .await;
    let rebuilt = client.session_export(&native).await.unwrap().unwrap();
    assert_eq!(
        comparable(&rebuilt),
        comparable(&original),
        "original: {}\nrebuilt: {}",
        String::from_utf8_lossy(&original),
        String::from_utf8_lossy(&rebuilt)
    );
    let again = json!({"prompt": "Fifth turn.", "send_id": "t5-again"});
    let after = rig.turn(&binding, again).await;
    assert_eq!(after["state"], "completed", "{after}");
    assert!(
        rig.raw_captures().len() > requests,
        "no new request went out"
    );
    assert_eq!(sent_with(&rig, "Fifth turn."), sent_before);
    rig.running.shutdown().await;
}

/// A head's turn completes in its normal time while the producer is held inside a call to
/// a session door that never answers: the producer works on its own task with the module's
/// own store, and the host only notes a change to it. The turn's time is measured against
/// the turn before it, taken with no producer running.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_a_turn_never_waits_on_a_stalled_stream() {
    let rig = rig("agent-streams-stalled-door").await;
    let binding = rig.binding("ses_stalled");
    let reference = binding.session_ref().unwrap();
    let first = rig
        .turn(
            &binding,
            json!({"prompt": "Say hello.", "send_id": "s1", "model": model(),
                "plan": plan(&["aft", "prefrontal-core"])}),
        )
        .await;
    assert_eq!(first["state"], "completed", "{first}");
    let started = Instant::now();
    let plain = rig
        .turn(
            &binding,
            json!({"prompt": "TOOL_TURN Unstreamed.", "send_id": "s2"}),
        )
        .await;
    assert_eq!(plain["state"], "completed", "{plain}");
    let unstreamed = started.elapsed();

    let door = Arc::new(StandInDoor::uploading());
    for method in [
        "session.offsets",
        "session.digest",
        "session.read",
        "session.admit",
        "session.cover",
        "session.checkpoint",
        "session.trim",
    ] {
        door.stall(method);
    }
    let _producer = crate::agent_streams::producer::spawn(crate::agent_streams::producer::Parts {
        store: rig.store.clone(),
        door: door.clone(),
        heads: Listed::new(&rig.runner, &[&reference]),
        hosts: Arc::new(LiveHosts {
            opencode2: Some(rig.running.host().clone()),
            claude_code_version: None,
            journals: None,
        }),
        pacing: Pacing::default(),
        restored: false,
        naming: crate::agent_streams::ContainerNaming::SessionRef,
        stops: Arc::new(|_| {}),
    })
    .unwrap();
    let deadline = Instant::now() + Duration::from_secs(30);
    while door.held() == 0 {
        assert!(
            Instant::now() < deadline,
            "the producer never reached the door"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let started = Instant::now();
    let stalled = rig
        .turn(
            &binding,
            json!({"prompt": "EDIT_TURN Streamed.", "send_id": "s3"}),
        )
        .await;
    let streamed = started.elapsed();
    assert_eq!(stalled["state"], "completed", "{stalled}");
    assert!(door.held() > 0, "the door answered during the turn");
    assert!(
        streamed <= unstreamed * 3 + Duration::from_secs(5),
        "the turn took {streamed:?} with the door stalled, {unstreamed:?} without a producer"
    );
    rig.running.shutdown().await;
}

/// A quick session on a real OpenCode 2 server whose starter asked for a backup. The server
/// loses it, it comes back by itself, and its next request is byte for byte the one it would
/// have sent without the loss.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_quick_session_comes_back_by_itself() {
    use crate::agent_streams::round_trip::{backed_up, comes_back_by_itself};

    let rig = rig("comes-back-opencode2").await;
    let binding = rig.binding("ses_quick");
    let reference = binding.session_ref().unwrap();
    for (send, prompt) in [("t1", "Say hello."), ("t2", "TOOL_TURN Run the probe.")] {
        let mut params = json!({"prompt": prompt, "send_id": send});
        if send == "t1" {
            params["model"] = model();
            params["plan"] = plan(&["aft", "prefrontal-core"]);
            params["retention_policy"] = backed_up();
        }
        let done = rig.turn(&binding, params).await;
        assert_eq!(done["state"], "completed", "{done}");
    }
    let record = rig.runner.session(&reference).unwrap().unwrap();
    assert!(!crate::agent_streams::is_agent_head(&record));
    let native = native(&rig, &reference);
    let host = rig.running.host().clone();
    let mut streaming = Streaming::start(
        Listed::new(&rig.runner, &[&reference]),
        Arc::new(LiveHosts {
            opencode2: Some(host.clone()),
            claude_code_version: None,
            journals: None,
        }),
    );
    streaming.settle().await;
    let client = host.running_client().await.unwrap();
    let original = settled_export(&client, &native, &reference, &rig.runner, &mut streaming).await;
    streaming.stop();
    let third = json!({"prompt": "Third turn.", "send_id": "t3"});
    let before = rig.turn(&binding, third).await;
    assert_eq!(before["state"], "completed", "{before}");
    let sent_before = sent_with(&rig, "Third turn.");
    let requests = rig.raw_captures().len();

    client.remove(&native).await.unwrap();
    assert!(client.session(&native).await.unwrap().is_none());
    let importer = host.clone() as Arc<dyn ImportHost>;
    comes_back_by_itself(&rig.runner, &binding, &streaming.door, Some(importer)).await;
    let rebuilt = client.session_export(&native).await.unwrap().unwrap();
    assert_eq!(comparable(&rebuilt), comparable(&original));
    let again = json!({"prompt": "Third turn.", "send_id": "t3-again"});
    let after = rig.turn(&binding, again).await;
    assert_eq!(after["state"], "completed", "{after}");
    assert!(
        rig.raw_captures().len() > requests,
        "no new request went out"
    );
    assert_eq!(sent_with(&rig, "Third turn."), sent_before);
    rig.running.shutdown().await;
}

/// The computer of a quick session is lost, and its store comes back on a computer whose user
/// has another home folder. The store is older than the session's stream. The session waits for
/// its folder, comes back whole on this computer's server, and goes on there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_session_comes_back_on_another_computer() {
    comes_back_elsewhere(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs the pinned THALAMUS_OPENCODE2_BIN and THALAMUS_CLAUDE_CODE_BIN; loopback stand-in models"]
async fn real_restore_keeps_both_local_opencode_and_claude_chats() {
    use crate::runner::tests_claude_code_real::turn_in_carried_claude_chat;

    // Each host runs in its own fixture, but they share the store. Wait for the
    // previous fixture's background tasks to release it before the next open.
    async fn released(here: &std::path::Path) {
        let path = here.join("store.db");
        tokio::task::spawn_blocking(move || {
            crate::tests::await_lease(&path, std::time::Duration::from_secs(10));
        })
        .await
        .unwrap();
    }

    let root = crate::tests::scratch::scratch("restore-keeps-two-hosts");
    let here = root.join("here");
    let turn = |here: std::path::PathBuf, after_restore| async move {
        let rig = Rig::start_at(here).await;
        let binding = rig.binding("ses_carried");
        let mut send = json!({"prompt":"The first OpenCode message.", "send_id":"first",
            "model":model(),"plan":plan(&["aft", "prefrontal-core"])});
        if after_restore {
            let history = rig
                .call(&binding, "session.read", json!({"from_ordinal":1}))
                .await;
            assert!(
                history.to_string().contains("The first OpenCode message."),
                "{history}"
            );
            send = json!({"prompt":"The next OpenCode message.", "send_id":"next"});
        }
        let done = rig.turn(&binding, send).await;
        assert_eq!(done["state"], "completed", "{done}");
        rig.running.shutdown().await;
        rig._watcher.abort();
        let _ = rig._watcher.await;
        crate::native_tools::end_late_feeds(&rig.ledger);
    };
    turn(here.clone(), false).await;
    released(&here).await;
    turn_in_carried_claude_chat(&here, false).await;
    released(&here).await;
    let old = root.join("old");
    std::fs::create_dir(&old).unwrap();
    drop(crate::tests::open(&old.join("store.db")));
    let handoff = root.join("handoff");
    crate::agent_streams::round_trip::back_up_store(&old, &handoff.join("thalamus-harness_store"));
    assert_eq!(
        crate::restore_install::run_restore([
            handoff.into_os_string(),
            "--into".into(),
            here.clone().into_os_string(),
        ]),
        0
    );
    turn(here.clone(), true).await;
    released(&here).await;
    turn_in_carried_claude_chat(&here, true).await;
}

/// The same for an agent's chat that had come to the lost computer by a move. What was counted
/// where it came from stays behind the same limit, whatever numbers the server gives now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs OpenCode 2.4.3 in THALAMUS_OPENCODE2_BIN; loopback stand-in model"]
async fn real_opencode2_moved_session_comes_back_on_another_computer() {
    comes_back_elsewhere(true).await;
}

/// The messages of `session` that the billing list of `rig` says were counted elsewhere, `None`
/// without such a limit.
fn counted_elsewhere(rig: &Rig, reference: &str, session: &str) -> Option<Vec<String>> {
    let manifest = rig.root.join("opencode-sessions/roots.json");
    let entry = crate::agent_streams::round_trip::billed(&manifest, reference);
    let entry = entry.expect("the session is on the billing list");
    let limit = entry["imported_through_seq"].as_i64()?;
    let record = rig.runner.session(reference).unwrap().unwrap();
    let Some(ContentLocator::Opencode2 { server, .. }) = &record.content else {
        panic!("no OpenCode locator")
    };
    let database = crate::agent_streams::sources::opencode2_database(server);
    let reader = crate::host_db::open_readonly(&database).unwrap();
    let find = |conn: &rusqlite::Connection| -> Result<Vec<String>, crate::Error> {
        let mut query = conn.prepare(
            "SELECT id FROM session_message WHERE session_id=?1 AND seq<=?2 ORDER BY seq",
        )?;
        let ids = query.query_map(rusqlite::params![session, limit], |row| row.get(0))?;
        Ok(ids.collect::<rusqlite::Result<_>>()?)
    };
    Some(reader.read(find).unwrap())
}

async fn comes_back_elsewhere(moved: bool) {
    use crate::agent_data::receive::{test_root, Receiver, TestInventory};
    use crate::agent_streams::round_trip::{
        back_up_store, backed_up, comes_back_on_another_computer, whole_chat, NewComputer,
    };
    use crate::agent_streams::round_trip::{for_agent_move, keep_for_billing, StreamMove};
    use crate::runner::host::Host as _;

    let homes = crate::tests::scratch::scratch("oc2-other-computer");
    let old = super::Rig::start_at(homes.join("lost-user")).await;
    old.runner.enable_billing(&old.root, None).unwrap();
    let bound = |rig: &Rig| match rig.binding("ses_restored") {
        chat if moved => for_agent_move(chat),
        chat => chat,
    };
    let there = bound(&old);
    let reference = there.session_ref().unwrap();
    let surface = plan(&["aft", "prefrontal-core"]);
    let mut brought = None;
    if moved {
        let origin = super::Rig::start_at(homes.join("first-user")).await;
        let from = bound(&origin);
        let start = json!({"prompt": "EDIT_TURN On the first computer.", "send_id": "t0",
            "model": model(), "plan": surface});
        let done = origin.turn(&from, start).await;
        assert_eq!(done["state"], "completed", "{done}");
        let live = Arc::new(LiveHosts {
            opencode2: Some(origin.running.host().clone()),
            claude_code_version: None,
            journals: None,
        });
        let kind = "opencode2-session";
        let cut =
            StreamMove::export_with_hosts(&origin.runner, &reference, None, kind, live, true).await;
        let folder = there.project_root().unwrap();
        let inventory = TestInventory {
            roots: vec![test_root(folder, "bound")],
            resolves: "the-project",
        };
        old.runner.set_move_receiver(Receiver::new(
            &old.root,
            cut.receiver_door(),
            Arc::new(inventory),
            Some(old.running.host().clone()),
        ));
        cut.receive_step(&old.runner, "import").await;
        cut.receive_step(&old.runner, "activate").await;
        let start = json!({"send_id": "start-moved", "plan": surface, "model": model()});
        let started = old.call(&there, "harness.host_start", start).await;
        assert_eq!(started["started"], true, "{started}");
        let adopt = json!({"send_id": "adopt-moved", "plan": surface});
        old.call(&there, "session.adopt", adopt).await;
        origin.running.shutdown().await;
        origin._watcher.abort();
        brought = Some(cut);
    }
    let new_root = homes.join("new-user/data");
    let kept = if moved {
        "opencode2-moved"
    } else {
        "opencode2"
    };
    for (send, prompt) in [
        ("t1", "Say hello."),
        ("t2", "TOOL_TURN Run the probe."),
        ("t3", "Say goodbye."),
    ] {
        let mut params = json!({"prompt": prompt, "send_id": send});
        if send == "t1" && !moved {
            params["model"] = model();
            params["plan"] = surface.clone();
            params["retention_policy"] = backed_up();
        }
        let done = old.turn(&there, params).await;
        assert_eq!(done["state"], "completed", "{done}");
        if send == "t1" {
            back_up_store(&old.root, &new_root);
            keep_for_billing(&format!("{kept}/1-at-the-backup"), &old.root);
        }
    }
    let record = old.runner.session(&reference).unwrap().unwrap();
    let old_folder = record.project_root;
    let session = native(&old, &reference);
    let host = old.running.host().clone();
    let live = Arc::new(LiveHosts {
        opencode2: Some(host.clone()),
        claude_code_version: None,
        journals: None,
    });
    let client = host.running_client().await.unwrap();
    let door = match brought {
        Some(cut) => cut.go_on(&old.runner, live).await,
        None => {
            let mut streaming = Streaming::start(Listed::new(&old.runner, &[&reference]), live);
            streaming.settle().await;
            settled_export(&client, &session, &reference, &old.runner, &mut streaming).await;
            streaming.stop();
            streaming.door.clone()
        }
    };
    let said = whole_chat(&old.runner, &there).await;
    let counted = counted_elsewhere(&old, &reference, &session);
    assert_eq!(counted.is_some(), moved, "{counted:?}");
    old.running.shutdown().await;
    old._watcher.abort();
    let old_root = old.root.clone();
    drop((client, host, old));
    keep_for_billing(&format!("{kept}/2-when-it-was-lost"), &old_root);
    std::fs::remove_dir_all(&old_root).unwrap();

    let new = super::Rig::start_at(new_root).await;
    let here = bound(&new);
    let host = new.running.host().clone();
    new.runner.enable_billing(&new.root, None).unwrap();
    let computer = NewComputer {
        opencode2: Some(host.clone() as Arc<dyn ImportHost>),
        journals: None,
    };
    comes_back_on_another_computer(&new.runner, &here, &door, &computer, &old_folder).await;
    let record = new.runner.session(&reference).unwrap().unwrap();
    let Some(ContentLocator::Opencode2 { server, .. }) = &record.content else {
        panic!("no OpenCode locator")
    };
    let root = new.root.canonicalize().unwrap();
    assert!(std::path::Path::new(server).starts_with(root), "{server}");
    // The module that counts usage knows a reply it has counted by the reply's id, so the
    // import has to keep every id.
    let client = host.running_client().await.unwrap();
    let export = client.session_export(&session).await.unwrap().unwrap();
    let export: Value = serde_json::from_slice(&export).unwrap();
    let ids = |messages: &[Value]| -> std::collections::BTreeSet<String> {
        let id = |message: &Value| message["id"].as_str().unwrap().to_owned();
        messages.iter().map(id).collect()
    };
    let streamed = crate::agent_streams::round_trip::replay(&door, &reference);
    let streamed = streamed.records.into_iter();
    let streamed: std::collections::BTreeSet<String> = streamed.map(|(id, _)| id).collect();
    assert_eq!(ids(export["messages"].as_array().unwrap()), streamed);
    assert_eq!(whole_chat(&new.runner, &here).await, said);
    assert!(
        new.raw_captures().is_empty(),
        "nothing was sent to the model"
    );
    assert_eq!(counted_elsewhere(&new, &reference, &session), counted);
    // A chat that was over when the backup was made keeps the old computer's place, where this
    // server has nothing of it to erase.
    let mut over = new.runner.session(&reference).unwrap().unwrap();
    assert!(!host.names_nothing_here(&over));
    over.content = Some(ContentLocator::Opencode2 {
        session: session.clone(),
        server: old_root.join("opencode2-server").to_str().unwrap().into(),
    });
    assert!(host.names_nothing_here(&over));

    let next = json!({"prompt": "Fourth turn.", "send_id": "t4"});
    let done = new.turn(&here, next).await;
    assert_eq!(done["state"], "completed", "{done}");
    let request = sent_with(&new, "Fourth turn.");
    for earlier in ["Say hello.", "TOOL_TURN Run the probe.", "Say goodbye."] {
        assert!(request.contains(earlier), "{earlier}: {request}");
    }
    let info = client.session(&session).await.unwrap().unwrap();
    assert_eq!(info["location"]["directory"], record.project_root.as_str());
    assert!(!old_root.exists());
    new.running.shutdown().await;
    keep_for_billing(&format!("{kept}/3-back-and-one-more-turn"), &new.root);
}
