//! Upload admission and history authorization use the real store and runner route.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::*;
use crate::runner::*;
use crate::sqlite_integer::read_u64;
use crate::RunnerAssembly;
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::content_digest::sha256_hex;
use cortexkit_role_llm_runner::errors;
use serde_json::json;
use serde_json::Value;
use std::collections::BTreeMap;
use std::sync::Arc;
use subc_protocol::BindIdentity;

async fn admit(f: &Fixture, binding: &Binding) {
    f.call(binding, "session.send", send("hello", "first"))
        .await
        .unwrap();
    f.handover_finished(&binding.session_ref().unwrap()).await;
    f.observe(&binding.session_ref().unwrap()).await;
}
async fn begin(f: &Fixture, binding: &Binding, bytes: &[u8], hash: &str) -> String {
    f.call(
        binding,
        "session.upload_begin",
        json!({"mime":"image/png","bytes":bytes.len(),"sha256":hash}),
    )
    .await
    .unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_owned()
}
async fn append(
    f: &Fixture,
    binding: &Binding,
    id: &str,
    offset: u64,
    bytes: &[u8],
) -> Result<Value, Refusal> {
    f.call(
        binding,
        "session.upload_append",
        json!({"upload_id":id,"offset":offset,"data":STANDARD.encode(bytes)}),
    )
    .await
}
async fn commit(f: &Fixture, binding: &Binding, id: &str) -> Result<Value, Refusal> {
    f.call(binding, "session.upload_commit", json!({"upload_id":id}))
        .await
}
async fn upload(f: &Fixture, bytes: &[u8]) -> String {
    let id = begin(f, &owner(), bytes, &sha256_hex(bytes)).await;
    append(f, &owner(), &id, 0, bytes).await.unwrap();
    commit(f, &owner(), &id).await.unwrap();
    id
}

async fn model_fixture(harness: &'static str, initial: &str, idle: bool) -> (Fixture, Binding) {
    let f = crate::runner::stand_in::fixture_for(harness);
    let mut binding = owner();
    binding.identity = subc_protocol::BindIdentity::new(harness, "s1");
    f.host.model_inputs.lock().unwrap().extend([
        (
            ("test".into(), "text".into()),
            serde_json::from_value(json!({"attachments":"no", "modalities":["text"]})).unwrap(),
        ),
        (
            ("test".into(), "vision".into()),
            serde_json::from_value(json!({"attachments":"yes", "modalities":["text","image"],
                "mime_types":["image/png"]}))
            .unwrap(),
        ),
    ]);
    let key = binding.session_ref().unwrap();
    f.call(
        &binding,
        "session.send",
        json!({"send_id":"first", "prompt":"hello",
        "model":{"provider":"test", "model":initial}}),
    )
    .await
    .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    if idle {
        f.host.answer(&f.host.only(), "done");
        f.observe(&key).await;
    }
    (f, binding)
}

async fn model_photo(f: &Fixture, binding: &Binding) -> Value {
    let bytes = b"photo bytes";
    let id = begin(f, binding, bytes, &sha256_hex(bytes)).await;
    append(f, binding, &id, 0, bytes).await.unwrap();
    commit(f, binding, &id).await.unwrap();
    json!({"send_id":"photo", "prompt":"look", "content":[{"type":"upload", "upload_id":id}]})
}

async fn refuses_photo_without_writing(f: &Fixture, binding: &Binding, params: Value) {
    let writes = || {
        f.store
            .with_conn(|db| db.query_row("SELECT total_changes()", [], |r| r.get::<_, i64>(0)))
            .unwrap()
    };
    let before = writes();
    let sent = f.call(binding, "session.send", params).await;
    assert_eq!(
        json!(sent.unwrap_err()),
        json!({"code":"media_unsupported","message":"media_unsupported","detail":{"causes":[
            {"code":"file_kind_not_read","group":"input","module":"llm-runner","started":"no"}
        ]}})
    );
    assert_eq!(writes(), before, "a refused send wrote to the store");
}

const DISTINCT_INPUT_MODELS: [&str; 2] = [crate::runner::host::OPENCODE2, crate::runner::host::PI];

#[tokio::test]
async fn an_image_send_switching_to_a_text_only_model_is_refused_without_writing() {
    for harness in DISTINCT_INPUT_MODELS {
        let (f, binding) = model_fixture(harness, "vision", true).await;
        let mut photo = model_photo(&f, &binding).await;
        photo["model"] = json!({"provider":"test", "model":"text"});
        refuses_photo_without_writing(&f, &binding, photo).await;
    }
}

/// Right after a start the host doesn't know its models yet, and a model list can change later.
#[tokio::test]
async fn what_a_model_takes_is_asked_again_once_it_can_have_changed() {
    let (f, binding) = model_fixture(crate::runner::host::OPENCODE2, "text", true).await;
    let model = ("test".to_owned(), "text".to_owned());
    let set = |attachments: &str| {
        let input = cortexkit_role_llm_runner::read::HeadInput::new(attachments);
        f.host
            .model_inputs
            .lock()
            .unwrap()
            .insert(model.clone(), input);
    };
    let taken = async || {
        let head = f.call(&binding, "session.head", json!({})).await.unwrap();
        head["input"]["attachments"].as_str().unwrap().to_owned()
    };
    set("unknown");
    f.clock
        .fetch_add(300_000, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(taken().await, "unknown");
    set("no");
    assert_eq!(taken().await, "no");
    set("yes");
    assert_eq!(taken().await, "no", "a host isn't asked at every read");
    f.clock
        .fetch_add(300_000, std::sync::atomic::Ordering::SeqCst);
    assert_eq!(taken().await, "yes");
}

#[tokio::test]
async fn an_image_send_switching_from_a_text_only_model_is_accepted() {
    for harness in DISTINCT_INPUT_MODELS {
        let (f, binding) = model_fixture(harness, "text", true).await;
        let mut photo = model_photo(&f, &binding).await;
        photo["model"] = json!({"provider":"test", "model":"vision"});
        let accepted = f.call(&binding, "session.send", photo).await.unwrap();
        let key = binding.session_ref().unwrap();
        let run: RunRecord = f
            .runner
            .store
            .read(&key, |tx| tx.run(accepted["run_id"].as_str().unwrap()))
            .unwrap()
            .unwrap();
        assert_eq!(run.model.unwrap().model, "vision");
        f.handover_finished(&key).await;
    }
}

#[tokio::test]
async fn an_image_steer_checks_the_frozen_model_after_the_session_model_changes() {
    for harness in DISTINCT_INPUT_MODELS {
        let (f, binding) = model_fixture(harness, "text", false).await;
        let key = binding.session_ref().unwrap();
        f.runner
            .store
            .write(&key, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.host_model = Some(crate::management::OpenModel {
                    provider: "test".into(),
                    id: "vision".into(),
                });
                session
                    .head_selection
                    .host_switched("test", "vision", None, f.runner.now());
                tx.put_session(&session, f.runner.now())
            })
            .unwrap();
        // The stand-in journals OpenCode rows, not Pi's transcript format.
        if harness == crate::runner::host::OPENCODE2 {
            let head = f.call(&binding, "session.head", json!({})).await.unwrap();
            assert_eq!(head["input"]["attachments"], "yes", "{head}");
        }
        for delivery in [json!("steer"), json!(["steer", "idle_start"])] {
            let mut photo = model_photo(&f, &binding).await;
            photo["delivery"] = delivery;
            refuses_photo_without_writing(&f, &binding, photo).await;
        }
    }
}

/// "Send now" on a photo that waits for a turn on a model that can see. The model of the turn
/// that runs can't, so the message keeps its place in the queue.
#[tokio::test]
async fn a_queued_photo_is_not_moved_into_a_turn_whose_model_cannot_see() {
    let (f, binding) = model_fixture(crate::runner::host::OPENCODE2, "text", false).await;
    let key = binding.session_ref().unwrap();
    let mut photo = model_photo(&f, &binding).await;
    photo["delivery"] = json!(["idle_start"]);
    photo["model"] = json!({"provider":"test", "model":"vision"});
    let queued = f.call(&binding, "session.send", photo).await.unwrap();
    assert!(queued["run_id"].is_null(), "{queued}");
    let promote = |request: &str, send: &str| {
        let params = json!({"request_id": request, "send_id": send});
        f.call(&binding, "session.promote", params)
    };
    let refused = promote("now", "photo").await.unwrap();
    let kept = json!({"outcome":"not_promoted", "reason":"media_unsupported"});
    assert_eq!(refused, kept);
    let handed = f
        .host
        .session(|session| format!("{:?}{:?}", session.rows, session.inbox));
    assert!(!handed.contains("\"look\""), "{handed}");

    // Words alone still go into the turn.
    let words = json!({"send_id":"words", "prompt":"and this", "delivery":["idle_start"]});
    f.call(&binding, "session.send", words).await.unwrap();
    let moved = promote("words now", "words").await.unwrap();
    assert_eq!(moved, json!({"outcome":"promoted"}));

    f.host.answer(&f.host.only(), "done");
    f.observe(&key).await;
    f.handover_finished(&key).await;
    let sent = json!(["prefrontal-core", "photo"]).to_string();
    let send = f.runner.store.read(&key, |tx| tx.send::<SendRecord>(&sent));
    let run_id = send.unwrap().unwrap().run_id;
    let run = f.runner.store.read(&key, |tx| tx.run::<RunRecord>(&run_id));
    assert_eq!(run.unwrap().unwrap().model.unwrap().model, "vision");
}

#[tokio::test]
async fn a_refused_image_steer_does_not_observe_a_run_with_a_held_tool_call() {
    let (f, binding) = model_fixture(crate::runner::host::OPENCODE2, "text", false).await;
    let key = binding.session_ref().unwrap();
    f.runner.plan_call_dispatched(&key, "m0002/held");
    assert_eq!(f.runner.plan_calls_out(&key), 1);
    let mut photo = model_photo(&f, &binding).await;
    photo["delivery"] = json!("steer");
    let head = f.call(&binding, "session.head", json!({})).await.unwrap();
    assert_eq!(head["input"]["attachments"], "no", "{head}");
    let snapshots = || {
        crate::runner::recovery_reads::LOCAL_BODIES.scope((), async {
            let transcript = f
                .runner
                .read(&binding, &json!({"from_ordinal":0}))
                .await
                .unwrap();
            let head = f.runner.head(&binding, &json!({})).await.unwrap();
            (transcript, head)
        })
    };
    let before = snapshots().await;
    // A native state probe can reconcile host progress. Make that progress visible
    // in the stored head so the snapshots detect a probe performed by the send.
    let runner = Arc::downgrade(&f.runner);
    *f.host.during_next_state.lock().unwrap() = Some(Box::new(move || {
        let runner = runner.upgrade().unwrap();
        runner
            .store
            .write(&key, |tx| {
                let mut session: SessionRecord = tx.session()?.unwrap();
                session.last_activity += 1;
                tx.put_session(&session, runner.now())
            })
            .unwrap();
    }));
    let refusal = f.runner.send(&binding, photo).await.unwrap_err();
    assert_eq!(refusal.code, "media_unsupported", "{refusal:?}");
    assert_eq!(
        snapshots().await,
        before,
        "a refused send changed transcript or head state"
    );
}

#[tokio::test]
async fn upload_admission_reserves_bytes_and_count_for_each_session() {
    let f = fixture();
    let binding = owner();
    admit(&f, &binding).await;
    let key = binding.session_ref().unwrap();
    let existing = begin(&f, &binding, b"x", &sha256_hex(b"x")).await;
    let params = json!({"mime":"image/png","bytes":1,"sha256":sha256_hex(b"x")});
    f.store
        .with_conn(|db| {
            db.execute(
                "UPDATE harness_runner_upload SET size=?3 WHERE session_ref=?1 AND upload_id=?2",
                rusqlite::params![key, existing, 1_i64 << 30],
            )
        })
        .unwrap();
    let refused = f
        .call(&binding, "session.upload_begin", params.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "upload_quota_exceeded");
    f.store
        .with_conn(|db| {
            db.execute(
                "UPDATE harness_runner_upload SET size=1 WHERE session_ref=?1",
                [&key],
            )?;
            db.execute(
                "WITH RECURSIVE ids(n) AS (VALUES (1) UNION ALL SELECT n+1 FROM ids WHERE n<1999)
            INSERT INTO harness_runner_upload(session_ref,upload_id,mime,size,sha256)
            SELECT ?1, 'fixture-' || n, 'image/png', 1, 'fixture' FROM ids",
                [&key],
            )
        })
        .unwrap();
    let refused = f
        .call(&binding, "session.upload_begin", params.clone())
        .await
        .unwrap_err();
    assert_eq!(refused.code, "upload_quota_exceeded");
}

/// Only what the runner still holds and what came in the last 30 days counts, so a chat of
/// many weeks goes on taking photos.
#[tokio::test]
async fn uploads_stop_counting_after_30_days_or_once_only_the_harness_has_them() {
    const DAY: u64 = 24 * 60 * 60 * 1000;
    let f = fixture();
    let binding = owner();
    admit(&f, &binding).await;
    f.clock
        .store(100 * DAY, std::sync::atomic::Ordering::Relaxed);
    let key = binding.session_ref().unwrap();
    let id = upload(&f, b"x").await;
    let full = |committed_at: u64, gone: i64| {
        let at = i64::try_from(committed_at).unwrap();
        f.store
            .with_conn(|db| {
                db.execute(
                    "UPDATE harness_runner_upload SET size=?3, committed_at=?4, gone=?5
                     WHERE session_ref=?1 AND upload_id=?2",
                    rusqlite::params![key, id, 1_i64 << 30, at, gone],
                )
            })
            .unwrap();
    };
    let begin = async || {
        let params = json!({"mime":"image/png","bytes":1,"sha256":sha256_hex(b"y")});
        f.call(&binding, "session.upload_begin", params).await
    };
    full(71 * DAY, 0);
    let refused = begin().await.unwrap_err();
    assert_eq!(refused.code, "upload_quota_exceeded");
    assert!(refused.message.contains("in 30 days"), "{refused:?}");
    full(100 * DAY, 2);
    begin().await.unwrap();
    full(70 * DAY, 0);
    begin().await.unwrap();
}

#[tokio::test]
async fn selected_turn_reuses_both_refused_uploads_after_restart_and_expiry() {
    use std::sync::atomic::Ordering::SeqCst;
    let mut f = fixture();
    let binding = owner();
    let key = binding.session_ref().unwrap();
    f.clock.store(3 * 86_400_000, SeqCst);
    let mut plan = worker_plan();
    plan["model"] = json!({"provider":"sample", "model":"green"});
    f.call(
        &binding,
        "session.send",
        json!({"send_id":"open", "prompt":"hello", "plan":plan}),
    )
    .await
    .unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    f.host.answer(&f.host.only(), "done");
    f.observe(&key).await;
    let first = upload(&f, b"first").await;
    let second = upload(&f, b"second").await;
    let orphan = upload(&f, b"first").await;
    let files = json!([{"type":"upload","upload_id":first},{"type":"upload","upload_id":second}]);
    let old = json!({"send_id":"old", "client_message_id":"first", "prompt":"",
        "content":files, "delivery":["idle_start"]});
    let retry = json!({"send_id":"new", "client_message_id":"retry", "prompt":"",
        "content":files, "delivery":"selected_turn", "replaces":{"send_id":"old"},
        "model":{"provider":"sample", "model":"green"}});
    f.host.refuse_deliveries.store(true, SeqCst);
    f.call(&binding, "session.send", old.clone()).await.unwrap();
    f.handover_finished(&key).await;
    f.observe(&key).await;
    f.host.refuse_deliveries.store(false, SeqCst);
    let status = f
        .call(
            &binding,
            "session.send_status",
            json!({"send_id":old["send_id"]}),
        )
        .await
        .unwrap();
    assert_eq!(status["state"], "not_delivered", "{status}");
    f.store
        .with_conn(|db| {
            db.execute(
                "UPDATE harness_runner_upload SET committed_at=1 WHERE session_ref=?1",
                [&key],
            )
        })
        .unwrap();
    f.restart();
    f.runner.set_selected_turn(true);
    f.runner.recover().await.unwrap();
    f.runner.sweep().await;
    for (id, state) in [
        (&orphan, "gone"),
        (&first, "committed"),
        (&second, "committed"),
    ] {
        let status = f
            .call(&binding, "session.upload_status", json!({"upload_id":id}))
            .await
            .unwrap();
        assert_eq!(status["state"], state, "{status}");
    }
    let count = f.host.delivery_offers.load(SeqCst);
    for _ in 0..2 {
        f.call(&binding, "session.send", retry.clone())
            .await
            .unwrap();
        f.handover_finished(&key).await;
        f.observe(&key).await;
    }
    assert_eq!(f.host.delivery_offers.load(SeqCst), count + 1);
    let delivery: String = f
        .store
        .with_conn(|db| {
            db.query_row(
                "SELECT json_extract(record,'$.delivery_id') FROM harness_runner_send
         WHERE session_ref=?1 AND json_extract(record,'$.client_message_id')='retry'",
                [&key],
                |row| row.get(0),
            )
        })
        .unwrap();
    assert_eq!(
        f.runner.delivery_uploads(&delivery).unwrap(),
        vec![
            ("image/png".into(), b"first".to_vec()),
            ("image/png".into(), b"second".to_vec())
        ]
    );
}

#[tokio::test]
async fn upload_sweep_expires_unreferenced_uploads_but_preserves_accepted_sends() {
    let f = fixture();
    f.clock.store(
        2 * 24 * 60 * 60 * 1000,
        std::sync::atomic::Ordering::Relaxed,
    );
    let binding = owner();
    admit(&f, &binding).await;
    let key = binding.session_ref().unwrap();
    let orphan = upload(&f, b"orphan").await;
    let used = upload(&f, b"used").await;
    let recent = upload(&f, b"recent").await;
    f.call(
        &binding,
        "session.send",
        json!({"send_id":"file", "prompt":"show this",
        "content":[{"type":"upload","upload_id":used}]}),
    )
    .await
    .unwrap();
    let cutoff = i64::try_from(f.runner.now() - 24 * 60 * 60 * 1000).unwrap();
    f.store.with_conn(|db| {
        db.execute("UPDATE harness_runner_upload SET committed_at=?4 WHERE session_ref=?1 AND upload_id IN (?2,?3)",
            rusqlite::params![key, orphan, used, cutoff])
    }).unwrap();
    f.runner.sweep().await;
    for (id, status) in [
        (&orphan, "gone"),
        (&used, "committed"),
        (&recent, "committed"),
    ] {
        let result = f
            .call(&binding, "session.upload_status", json!({"upload_id": id}))
            .await
            .unwrap();
        assert_eq!(result["state"], status, "{result}");
    }
    let chunks: i64 = f.store.with_conn(|db| db.query_row(
        "SELECT count(*) FROM harness_runner_upload_chunk WHERE session_ref=?1 AND upload_id=?2", rusqlite::params![key,orphan], |row| row.get(0))).unwrap();
    assert_eq!(chunks, 0);
}
/// A send whose delivery list (`delivery: ["steer", ...]`) puts `steer` first, sent
/// while a run is going, joins that run under a new delivery id. The host reads the send's files by that delivery, so its
/// uploads must be found under it, or a photo sent mid-turn is posted as an empty message.
#[tokio::test]
async fn an_ordered_send_that_joins_the_running_run_keeps_its_uploads() {
    let f = fixture();
    admit(&f, &owner()).await;
    let bytes = b"photo bytes";
    let id = upload(&f, bytes).await;
    let params = json!({"send_id":"photo", "prompt":"look at this", "delivery":["steer", "idle_start"],
        "content":[{"type":"upload","upload_id":id}]});
    f.call(&owner(), "session.send", params).await.unwrap();
    f.runner.observe(&owner().session_ref().unwrap()).await;
    let delivery: String = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT json_extract(record,'$.delivery_id') FROM harness_runner_send WHERE send_id LIKE '%\"photo\"%'",
                [],
                |r| r.get(0),
            )
        })
        .unwrap();
    assert!(delivery.ends_with(":join"), "{delivery}");
    assert_eq!(
        f.runner.delivery_uploads(&delivery).unwrap(),
        vec![("image/png".to_owned(), bytes.to_vec())]
    );
}

#[test]
fn uploads_interleaved_tool_media_renders_in_stored_order() {
    let message = json!({"info":{"role":"assistant"},"parts":[{"type":"tool","state":{"status":"completed","output":"before\nafter","attachments":[{"type":"file","mime":"image/png","url":"data:image/png;base64,YWJj"}],"metadata":{"media_order":[{"text":"before"},{"attachment":0},{"text":"after"}]}}}]});
    let rendered = crate::runner::attachments::inline(&message, "opencode").unwrap();
    assert_eq!(rendered["parts"][0]["state"]["output"],"before\n[media not shown: kind=image mime=image/png bytes=3 sha256=ba7816bf8f01 reason=not_requested]\nafter");
    assert!(rendered["parts"][0]["state"].get("attachments").is_none());
    assert!(message["parts"][0]["state"]["attachments"].is_array());
}

/// OpenCode 2 keeps a person's attached image as a `files` entry with base64 `data`, and
/// an image a tool answered with as a `file` block of the tool's `state.content` holding
/// a base64 `data:` URL. A default read serves each as the exact marker: the attached
/// file as a text item in its place, the tool result as the one text block a text-only
/// result is stored as, its texts and markers joined in order. The full digest is never
/// served, and the served row has exactly the stored row's members: a user row has no
/// `content` and an assistant row no `files`, and neither gains one.
#[test]
fn an_opencode2_default_read_serves_markers_for_attached_and_tool_result_media() {
    let members = |row: &Value| row.as_object().unwrap().keys().cloned().collect::<Vec<_>>();
    let bytes = b"abc";
    let data = STANDARD.encode(bytes);
    let marker = "[media not shown: kind=image mime=image/png bytes=3 sha256=ba7816bf8f01 reason=not_requested]";
    let user = json!({"id":"msg_u","type":"user","text":"Look.","time":{"created":1},
        "files":[{"data":data,"mime":"image/png","source":{"type":"inline"}}]});
    let rendered =
        crate::runner::attachments::inline(&user, crate::runner::host::OPENCODE2).unwrap();
    assert_eq!(rendered["files"], json!([{"type":"text","text":marker}]));
    assert_eq!(rendered["text"], "Look.");
    assert_eq!(members(&rendered), members(&user));
    let tool = json!({"id":"msg_a","type":"assistant","time":{"created":2},"content":[
        {"type":"text","text":"looking"},
        {"type":"tool","id":"call_1","name":"shot","state":{"status":"completed","input":{},"content":[
            {"type":"text","text":"before"},
            {"type":"file","mime":"image/png","uri":format!("data:image/png;base64,{data}")},
            {"type":"text","text":"after"}]}}]});
    let rendered =
        crate::runner::attachments::inline(&tool, crate::runner::host::OPENCODE2).unwrap();
    assert_eq!(
        rendered["content"][1]["state"]["content"],
        json!([{"type":"text","text":format!("before\n{marker}\nafter")}])
    );
    assert_eq!(rendered["content"][0], tool["content"][0]);
    assert_eq!(rendered["content"][1]["id"], "call_1");
    assert_eq!(members(&rendered), members(&tool));
    let sha256 = cortexkit_role_llm_runner::content_digest::sha256_hex(bytes);
    assert!(!rendered.to_string().contains(&sha256));
    // A text-only result is served as stored.
    let plain = json!({"id":"msg_p","type":"assistant","time":{"created":3},"content":[
        {"type":"tool","id":"call_2","name":"read","state":{"status":"completed","input":{},
            "content":[{"type":"text","text":"body"}]}}]});
    assert!(crate::runner::attachments::inline(&plain, crate::runner::host::OPENCODE2).is_none());
}

/// A default read of a Claude Code message (a Messages API body) puts a marker text block in
/// the place of each image or document carrying its bytes among the message's blocks, and
/// serves a tool result holding one as the one text its parts make, markers in their
/// places; Claude Code's note after an image, a block naming its file by URL, and a
/// message with no such media are served as stored.
#[test]
fn a_claude_code_default_read_serves_markers_for_photos_files_and_tool_result_images() {
    let data = STANDARD.encode(b"abc");
    let image = |mime: &str| json!({"type":"image","source":{"type":"base64","media_type":mime,"data":data}});
    let marker = |kind: &str, mime: &str| {
        json!({"type":"text","text":format!(
            "[media not shown: kind={kind} mime={mime} bytes=3 sha256=ba7816bf8f01 reason=not_requested]")})
    };
    let by_url =
        json!({"type":"image","source":{"type":"url","url":"https://example.com/cat.png"}});
    let note = json!({"type":"text","text":"[Image: source: /tmp/images/1.png]"});
    let sent = json!({"role":"user","content":[
        {"type":"text","text":"Look."},
        image("image/png"),
        {"type":"document","source":{"type":"base64","media_type":"application/pdf","data":data}},
        by_url,
        note,
    ]});
    let rendered =
        crate::runner::attachments::inline(&sent, crate::runner::host::CLAUDE_CODE).unwrap();
    assert_eq!(
        rendered,
        json!({"role":"user","content":[
            {"type":"text","text":"Look."},
            marker("image", "image/png"),
            marker("pdf", "application/pdf"),
            by_url,
            note,
        ]})
    );
    let result = json!({"role":"user","content":[{"type":"tool_result","tool_use_id":"toolu_1",
        "content":[{"type":"text","text":"shot"}, image("image/jpeg"), {"type":"text","text":"done"}]}]});
    let rendered =
        crate::runner::attachments::inline(&result, crate::runner::host::CLAUDE_CODE).unwrap();
    // A tool result's parts become the one text a text-only result is, in order.
    let joined = format!(
        "shot\n{}\ndone",
        marker("image", "image/jpeg")["text"].as_str().unwrap()
    );
    assert_eq!(
        rendered["content"][0]["content"],
        json!([{"type":"text","text":joined}])
    );
    assert_eq!(rendered["content"][0]["tool_use_id"], "toolu_1");
    for plain in [
        json!({"role":"user","content":"hello"}),
        json!({"role":"user","content":[by_url]}),
        json!({"role":"assistant","content":[{"type":"text","text":"Seen."}]}),
    ] {
        assert!(
            crate::runner::attachments::inline(&plain, crate::runner::host::CLAUDE_CODE).is_none(),
            "{plain}"
        );
    }
}

/// An inline read of a message too large for one frame is served with markers when the
/// message holds media references (the media its stored description names); on OpenCode 2
/// that media sits in a user row's files and in tool result blocks.
#[test]
fn described_opencode2_media_is_found_for_a_marker_read() {
    let reference =
        json!({"type":"media_ref","sha256":"00","byte_size":3,"mime":"image/png","kind":"image"});
    let has = crate::runner::attachments::has_media_refs;
    assert!(has(
        &json!({"type":"user","files":[{"mime":"image/png","data":reference}]})
    ));
    assert!(has(
        &json!({"type":"assistant","content":[{"type":"tool","state":{"content":[
        {"type":"text","text":"t"},{"type":"file","mime":"image/png","uri":reference}]}}]})
    ));
    assert!(!has(
        &json!({"type":"assistant","content":[{"type":"tool","state":{"content":[
        {"type":"text","text":"t"}]}}]})
    ));
}

#[test]
fn uploads_a_data_url_range_decodes_only_its_bytes() {
    let bytes: Vec<u8> = (0..1000).map(|n| (n % 256) as u8).collect();
    let url = format!("data:image/png;base64,{}", STANDARD.encode(&bytes));
    for (start, end) in [
        (0, 0),
        (0, 1),
        (1, 2),
        (2, 7),
        (3, 6),
        (997, 1000),
        (0, 1000),
        (500, 1000),
    ] {
        assert_eq!(
            crate::runner::attachments::data_url_range(&url, start, end).unwrap(),
            bytes[start as usize..end as usize],
            "{start}..{end}"
        );
    }
}

/// A stand-in for the module's OpenCode 2 server: the messages it holds, by id, and every
/// id a read asked it for.
#[derive(Default)]
struct Opencode2Server {
    messages: std::sync::Mutex<std::collections::HashMap<String, Value>>,
    asked: std::sync::Mutex<Vec<String>>,
    /// Makes the next read say that it started, then wait until it may answer.
    pause: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
}

impl store::harness_content::HarnessContent for Opencode2Server {
    fn messages(&self, mids: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        self.asked
            .lock()
            .unwrap()
            .extend(mids.iter().map(|mid| (*mid).to_owned()));
        let pause = self.pause.lock().unwrap().take();
        if let Some((entered, released)) = pause {
            let _ = entered.send(());
            released
                .recv_timeout(std::time::Duration::from_secs(10))
                .map_err(|error| error.to_string())?;
        }
        let held = self.messages.lock().unwrap();
        Ok(mids
            .iter()
            .filter_map(|mid| Some(((*mid).to_owned(), held.get(*mid)?.clone())))
            .collect())
    }

    fn profile(&self) -> &'static str {
        crate::compaction::OPENCODE2_SERIALIZER_PROFILE
    }
}

/// A one-pixel PNG, as a tool answers with it.
const PIXEL: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

/// An OpenCode 2.2.3 reply whose tool answered with text and [`PIXEL`]: OpenCode keeps the
/// image as a file block of the tool's `state.content` holding a `data:` URL in `uri`.
fn tool_image_reply(mid: &str, created: u64) -> Value {
    json!({"id": mid, "type": "assistant", "time": {"created": created, "completed": created + 1},
        "agent": "build", "model": {"id": "probe", "providerID": "probe", "variant": "default"},
        "content": [{"type": "tool", "id": "call_shot", "name": "shot", "executed": false,
            "state": {"status": "completed", "input": {"command": "shot"}, "content": [
                {"type": "text", "text": "PROBE_TOOL"},
                {"type": "file", "uri": format!("data:image/png;base64,{PIXEL}"), "mime": "image/png"}]}}],
        "finish": "tool-calls"})
}

fn text_reply(mid: &str, created: u64, text: &str) -> Value {
    json!({"id": mid, "type": "assistant", "time": {"created": created, "completed": created + 1},
        "content": [{"type": "text", "text": text}], "finish": "stop"})
}

/// Move `binding`'s admitted session onto OpenCode 2, its messages on the stand-in
/// `server` whose state folder is `folder` (native session `native`), and store `rows`
/// after its own entries as OpenCode 2 intake does: the runner keeps an index row and
/// its descriptor record, and reads the body back from the server. The session is parked,
/// so reads don't observe a host. Returns the session's reference.
fn on_opencode2(
    f: &Fixture,
    binding: &Binding,
    folder: &std::path::Path,
    native: &str,
    server: &Arc<Opencode2Server>,
    rows: &[Value],
) -> String {
    use store::entries::{EntryInput, SourceCheckpoint};
    let key = binding.session_ref().unwrap();
    let mut session = f.runner.session(&key).unwrap().unwrap();
    session.harness = crate::runner::host::OPENCODE2.to_owned();
    session.parked = true;
    f.runner
        .store
        .write(&key, |tx| {
            tx.put_session(&session, 1_000_000)?;
            tx.put_content_locator(&store::harness_content::ContentLocator::Opencode2 {
                session: native.to_owned(),
                server: folder.to_str().unwrap().to_owned(),
            })
        })
        .unwrap();
    f.runner.store.install_test_reader(&key, server.clone());
    server.messages.lock().unwrap().extend(
        rows.iter()
            .map(|row| (row["id"].as_str().unwrap().to_owned(), row.clone())),
    );
    f.runner
        .store
        .write(&key, |tx| {
            for row in rows {
                let raw = row.to_string();
                let digest = store::transcript::digest(row);
                tx.append_entries_as(
                    crate::compaction::OPENCODE2_SERIALIZER_PROFILE,
                    &session.lineage,
                    &[EntryInput {
                        mid: row["id"].as_str().unwrap(),
                        raw: &raw,
                        written_at: row["time"]["created"].as_u64().unwrap(),
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: &digest,
                        entry_digest: &digest,
                        run_id: None,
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
    key
}

/// The OpenCode 2 server's own database in `folder`, holding `rows` of their sessions, in
/// order, as OpenCode 2.2.3 keeps them: the row's id and type in their own columns.
fn opencode2_database(folder: &std::path::Path, rows: &[(&str, &Value)]) {
    let path = crate::agent_streams::sources::opencode2_database(folder.to_str().unwrap());
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    let db = rusqlite::Connection::open(&path).unwrap();
    db.execute_batch(crate::opencode2::stored_media::TEST_SCHEMA)
        .unwrap();
    for (seq, (native, row)) in rows.iter().enumerate() {
        let mut data = (*row).clone();
        let data = data.as_object_mut().unwrap();
        let id = data.remove("id").unwrap();
        let kind = data.remove("type").unwrap();
        db.execute(
            "INSERT INTO session_message VALUES (?1,?2,?3,?4,1,1,?5)",
            rusqlite::params![
                id.as_str(),
                native,
                kind.as_str(),
                seq as i64 + 1,
                Value::Object(data.clone()).to_string()
            ],
        )
        .unwrap();
    }
}

/// Give the entry of `mid` the descriptor record OpenCode 2 intake wrote before the codec
/// read a tool result's `data:` URL as media. That intake took the URL for text: one as
/// small as [`PIXEL`]'s stays inline and needs no stored reference, so the record held no
/// payload at all where this build's holds the image's `media_ref`, with the same message
/// and part digests; and no media index row named the image.
fn as_before_the_codec_read_tool_media(f: &Fixture, key: &str, mid: &str) {
    let payloads: String = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT m.payloads FROM harness_runner_entry_media m JOIN harness_runner_entry e
                 USING(session_ref, lineage, ordinal) WHERE e.session_ref=?1 AND e.mid=?2",
                [key, mid],
                |r| r.get(0),
            )
        })
        .unwrap();
    let payloads: Value = serde_json::from_str(&payloads).unwrap();
    assert_eq!(
        payloads.as_array().map(Vec::len),
        Some(1),
        "this build's record holds only the image's reference: {payloads}"
    );
    assert_eq!(payloads[0]["pointer"], "/content/0/state/content/1/uri");
    assert_eq!(payloads[0]["reference"]["type"], "media_ref", "{payloads}");
    f.store
        .with_conn(|c| {
            c.execute(
                "UPDATE harness_runner_entry_media SET payloads='[]' WHERE session_ref=?1
                 AND ordinal=(SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2)",
                [key, mid],
            )?;
            c.execute(
                "DELETE FROM harness_runner_media WHERE session_ref=?1 AND mid=?2",
                [key, mid],
            )
        })
        .unwrap();
}

/// The `uri` a descriptors read serves for the image block of the reply `mid`. The read
/// starts at that reply, past the entries the session's admission stored.
async fn served_uri(f: &Fixture, binding: &Binding, mid: &str) -> Value {
    let ordinal: u64 = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2",
                [binding.session_ref().unwrap().as_str(), mid],
                |r| read_u64(r, 0),
            )
        })
        .unwrap();
    let page = f
        .call(
            binding,
            "session.read",
            json!({"from_ordinal": ordinal, "limit": 1, "media": "descriptors"}),
        )
        .await
        .unwrap();
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .map(|entry| entry["message"]["content"][0]["state"]["content"][1]["uri"].clone())
        .unwrap_or_else(|| panic!("{mid} not read: {page}"))
}

fn history_version(runner: &Runner, key: &str) -> u64 {
    runner.session(key).unwrap().unwrap().history_version
}

/// Run the media backfill on `runner` for `keys`, one step per session per round as the
/// sweep does, until no session has a step left or `rounds` rounds have run.
async fn backfill(runner: &Runner, keys: &[&str], rounds: usize) {
    for _ in 0..rounds {
        let mut pending = false;
        for key in keys {
            let session = runner.session(key).unwrap().unwrap();
            runner.backfill_media(key, &session).await;
            pending |= runner
                .store
                .snapshot(key, |tx| tx.media_backfill_step())
                .unwrap()
                .is_some();
        }
        if !pending {
            return;
        }
    }
}

/// A runner over `f`'s store, as a module restart opens one, reading OpenCode 2 messages
/// of `keys` from the stand-in `server`.
fn restarted(f: &Fixture, server: &Arc<Opencode2Server>, keys: &[&str]) -> Arc<Runner> {
    let tick = f.clock.clone();
    let runner = Runner::with_hosts_and_clock(
        f.store.clone(),
        crate::high_water::test_handle(&f.store),
        f.ledger.clone(),
        BTreeMap::from([(
            crate::runner::host::OPENCODE2.to_owned(),
            f.host.clone() as Arc<dyn host::Host>,
        )]),
        None,
        Arc::new(move || tick.load(std::sync::atomic::Ordering::SeqCst)),
    )
    .unwrap();
    for key in keys {
        runner.store.install_test_reader(key, server.clone());
    }
    runner
}

/// An OpenCode 2 tool result's image stored before the codec read its `data:` URL as media
/// has no media record: a descriptors read serves the URL itself and `session.media_read`
/// knows no such image. The first start of this build puts the store's OpenCode 2 sessions
/// on the media backfill's list without raising any; the backfill finds the message in
/// OpenCode 2's own database, reads back that message alone, and gives it the record and
/// media index rows intake gives it now. Its session's history version rises exactly
/// once, when the new record is put in place, through a restart midway and a later
/// start; a session with nothing to fix keeps its version.
#[tokio::test]
async fn opencode2_tool_result_images_stored_without_media_records_get_them_once() {
    let f = fixture();
    let other = Binding {
        identity: BindIdentity::new(crate::runner::host::OPENCODE2, "other"),
        ..owner()
    };
    admit(&f, &owner()).await;
    admit(&f, &other).await;
    let folder = tempfile::tempdir().unwrap();
    let server = Arc::new(Opencode2Server::default());
    let image = tool_image_reply("msg_image", 5_000);
    let after = text_reply("msg_after", 5_010, "PROBE_DONE");
    let plain = text_reply("msg_plain", 5_020, "nothing to see");
    let key = on_opencode2(
        &f,
        &owner(),
        folder.path(),
        "ses_image",
        &server,
        &[image.clone(), after.clone()],
    );
    let plain_key = on_opencode2(
        &f,
        &other,
        folder.path(),
        "ses_plain",
        &server,
        std::slice::from_ref(&plain),
    );
    opencode2_database(
        folder.path(),
        &[
            ("ses_image", &image),
            ("ses_image", &after),
            ("ses_plain", &plain),
        ],
    );
    crate::opencode2::publish_test_endpoint(
        folder.path().to_str().unwrap(),
        Some(thalamus_harness_opencode::http::ServerEndpoint {
            base_url: "http://127.0.0.1:9".into(),
            password: "stand-in".into(),
        }),
    );
    as_before_the_codec_read_tool_media(&f, &key, "msg_image");
    let png = STANDARD.decode(PIXEL).unwrap();
    let sha256 = sha256_hex(&png);
    let media_read = json!({"sha256": sha256, "offset": 0, "length": png.len()});

    let uri = served_uri(&f, &owner(), "msg_image").await;
    assert!(
        uri.as_str()
            .is_some_and(|uri| uri.starts_with("data:image/png")),
        "an old record serves the URL itself: {uri}"
    );
    assert_eq!(
        f.call(&owner(), "session.media_read", media_read.clone())
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_MEDIA
    );
    let before = (
        history_version(&f.runner, &key),
        history_version(&f.runner, &plain_key),
    );

    // The first start of this build on a store last served under display rules 3.
    f.store
        .with_conn(|c| {
            c.execute_batch(
                "UPDATE harness_runner_display_rules SET applied=3;
                 UPDATE harness_runner_media_backfill_totals SET finished=0;",
            )
        })
        .unwrap();
    let first = restarted(&f, &server, &[&key, &plain_key]);
    assert_eq!(
        (
            history_version(&first, &key),
            history_version(&first, &plain_key)
        ),
        before,
        "a start raised a session before checking it"
    );
    server.asked.lock().unwrap().clear();
    // Scan both sessions, then read back and stage the one message named; the module
    // stops before the staged record is put in place.
    backfill(&first, &[&key, &plain_key], 2).await;
    assert_eq!(
        first
            .store
            .snapshot(&key, |tx| tx.media_backfill_step())
            .unwrap(),
        Some(store::media_backfill::Step::Finish)
    );
    drop(first);
    let second = restarted(&f, &server, &[&key, &plain_key]);
    backfill(&second, &[&key, &plain_key], 10).await;
    assert_eq!(
        *server.asked.lock().unwrap(),
        ["msg_image"],
        "the backfill read back a message holding no tool media"
    );
    // A later start finds the pass done and changes nothing.
    drop(second);
    let third = restarted(&f, &server, &[&key, &plain_key]);
    backfill(&third, &[&key, &plain_key], 3).await;
    assert_eq!(
        history_version(&third, &key),
        before.0 + 1,
        "the fixed session's history version must rise exactly once"
    );
    assert_eq!(
        history_version(&third, &plain_key),
        before.1,
        "a session with nothing to fix was raised"
    );
    for key in [&key, &plain_key] {
        assert_eq!(
            third
                .store
                .snapshot(key, |tx| tx.media_backfill_step())
                .unwrap(),
            None
        );
    }
    assert_eq!(
        third.store.settle_media_backfill().unwrap(),
        store::media_backfill::Settled::Finished(store::media_backfill::Fixed {
            sessions: 1,
            messages: 1,
            media: 1,
            unread: 0,
        })
    );

    let uri = served_uri(&f, &owner(), "msg_image").await;
    assert_eq!(uri["type"], "media_ref", "{uri}");
    assert_eq!(uri["sha256"], sha256.as_str(), "{uri}");
    assert_eq!(uri["byte_size"], png.len(), "{uri}");
    assert_eq!(
        f.call(&owner(), "session.media_read", media_read)
            .await
            .unwrap(),
        json!({"size": png.len(), "mime": "image/png", "data": PIXEL})
    );
    crate::opencode2::publish_test_endpoint(folder.path().to_str().unwrap(), None);
}

/// Until the OpenCode 2 server runs, the backfill's scan still runs, and its reads wait
/// for the server without giving up a message.
#[tokio::test]
async fn the_media_backfill_waits_for_the_opencode2_server() {
    let f = fixture();
    admit(&f, &owner()).await;
    let folder = tempfile::tempdir().unwrap();
    let server = Arc::new(Opencode2Server::default());
    let image = tool_image_reply("msg_image", 5_000);
    let key = on_opencode2(
        &f,
        &owner(),
        folder.path(),
        "ses_image",
        &server,
        std::slice::from_ref(&image),
    );
    opencode2_database(folder.path(), &[("ses_image", &image)]);
    as_before_the_codec_read_tool_media(&f, &key, "msg_image");
    f.store
        .with_conn(|c| c.execute("UPDATE harness_runner_display_rules SET applied=3", []))
        .unwrap();
    let runner = restarted(&f, &server, &[&key]);
    backfill(&runner, &[&key], 5).await;
    assert_eq!(
        runner
            .store
            .snapshot(&key, |tx| tx.media_backfill_step())
            .unwrap(),
        Some(store::media_backfill::Step::Read)
    );
    assert!(server.asked.lock().unwrap().is_empty());
}

/// A descriptors read of an entry stored without a descriptor record computes one with
/// its session's own codec: on an OpenCode 2 session, a tool result's image is described
/// as media and indexed, so the read serves its `media_ref` and its bytes can be read.
#[tokio::test]
async fn a_read_describes_an_opencode2_entry_without_a_record_by_its_own_codec() {
    let f = fixture();
    admit(&f, &owner()).await;
    let folder = tempfile::tempdir().unwrap();
    let server = Arc::new(Opencode2Server::default());
    let key = on_opencode2(
        &f,
        &owner(),
        folder.path(),
        "ses_image",
        &server,
        &[tool_image_reply("msg_image", 5_000)],
    );
    f.store
        .with_conn(|c| {
            c.execute(
                "DELETE FROM harness_runner_entry_media WHERE session_ref=?1
                 AND ordinal=(SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND mid='msg_image')",
                [&key],
            )?;
            c.execute(
                "DELETE FROM harness_runner_media WHERE session_ref=?1",
                [&key],
            )
        })
        .unwrap();
    let png = STANDARD.decode(PIXEL).unwrap();
    let uri = served_uri(&f, &owner(), "msg_image").await;
    assert_eq!(uri["type"], "media_ref", "{uri}");
    assert_eq!(uri["sha256"], sha256_hex(&png), "{uri}");
    assert_eq!(
        f.call(
            &owner(),
            "session.media_read",
            json!({"sha256": sha256_hex(&png), "offset": 0, "length": png.len()})
        )
        .await
        .unwrap()["data"],
        PIXEL
    );
}

/// A `session.media_read` asks the host for the picture's message with the session's lock
/// released, so a slow host holds up nothing else in the chat. Words that a running reply
/// adds meanwhile don't disturb the read. A picture whose message was cut from the history
/// meanwhile is not served, though the host still answered with its bytes.
#[tokio::test]
async fn a_media_read_waits_for_the_host_without_the_lock_and_serves_only_media_still_there() {
    use store::truncate::{CutOutcome, LineCut};
    for cut in [false, true] {
        let f = fixture();
        admit(&f, &owner()).await;
        let folder = tempfile::tempdir().unwrap();
        let server = Arc::new(Opencode2Server::default());
        let key = on_opencode2(
            &f,
            &owner(),
            folder.path(),
            "ses_image",
            &server,
            &[tool_image_reply("msg_image", 5_000)],
        );
        server.asked.lock().unwrap().clear();
        let (entered, reading) = tokio::sync::oneshot::channel();
        let (release, released) = std::sync::mpsc::channel();
        *server.pause.lock().unwrap() = Some((entered, released));
        let png = STANDARD.decode(PIXEL).unwrap();
        let params = json!({"sha256": sha256_hex(&png), "offset": 0, "length": png.len()});
        let runner = f.runner.clone();
        let read = tokio::spawn(async move { runner.media_read(&owner(), &params).await });
        tokio::time::timeout(std::time::Duration::from_secs(5), reading)
            .await
            .expect("the read asks the host for the message")
            .unwrap();

        let guard = f.runner.try_lock(&key);
        assert!(
            guard.is_some(),
            "the session's lock was held while the host was asked"
        );
        let lineage = f.runner.session(&key).unwrap().unwrap().lineage;
        f.runner
            .store
            .write(&key, |tx| {
                if cut {
                    let end = tx.entry_catalog(&lineage)?.end;
                    let cut = LineCut {
                        lineage: lineage.clone(),
                        end,
                        keep_end: end - 1,
                    };
                    let outcome = tx.cut_current_line(&cut, 1_000_000)?;
                    assert_eq!(outcome, CutOutcome::Cut(vec!["msg_image".to_owned()]));
                } else {
                    tx.event(json!({"event": "written_elsewhere"}));
                }
                Ok(())
            })
            .unwrap();
        drop(guard);
        release.send(()).unwrap();

        let answer = tokio::time::timeout(std::time::Duration::from_secs(10), read)
            .await
            .expect("the read finishes once the host answered")
            .unwrap();
        if cut {
            assert_eq!(answer.unwrap_err().code, errors::UNKNOWN_MEDIA);
        } else {
            assert_eq!(
                answer.unwrap(),
                json!({"size": png.len(), "mime": "image/png", "data": PIXEL})
            );
        }
        assert_eq!(
            *server.asked.lock().unwrap(),
            ["msg_image"],
            "the host was asked for the message more than once"
        );
    }
}
