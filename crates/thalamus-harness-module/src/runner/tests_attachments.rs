//! Upload admission and history authorization use the real store and runner route.
use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};
use cortexkit_role_llm_runner::{
    attachments::CHUNK_MAX, content_digest::sha256_hex, read::HeadInput,
};

async fn admit(f: &Fixture, binding: &Binding) {
    f.call(binding, "session.send", send("hello", "first"))
        .await
        .unwrap();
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
fn attached(id: &str, send_id: &str) -> Value {
    let mut params = send("look", send_id);
    params["delivery"] = json!("steer");
    params["content"] = json!([{"type":"upload","upload_id":id}]);
    params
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

/// Rows in the upload, upload-send, upload-chunk, upload-digest and media-index tables.
fn upload_rows(f: &Fixture) -> u64 {
    f.store.with_conn(|c|c.query_row("SELECT (SELECT count(*) FROM harness_runner_upload) + (SELECT count(*) FROM harness_runner_upload_send) + (SELECT count(*) FROM harness_runner_upload_chunk) + (SELECT count(*) FROM harness_runner_upload_digest) + (SELECT count(*) FROM harness_runner_media)", [], |r|r.get(0))).unwrap()
}

#[tokio::test]
async fn uploads_enforce_chunk_offset_size_and_commit_checksum() {
    let f = fixture();
    admit(&f, &owner()).await;
    let bytes = vec![7; CHUNK_MAX];
    let id = begin(&f, &owner(), &bytes, &sha256_hex(&bytes)).await;
    assert_eq!(
        append(&f, &owner(), &id, 0, &vec![7; CHUNK_MAX + 1])
            .await
            .unwrap_err()
            .code,
        errors::UPLOAD_CHUNK_TOO_LARGE
    );
    assert_eq!(
        append(&f, &owner(), &id, 0, &bytes).await.unwrap()["received"],
        CHUNK_MAX
    );
    let mismatch = append(&f, &owner(), &id, 0, b"x").await.unwrap_err();
    assert_eq!(mismatch.code, errors::UPLOAD_OFFSET_MISMATCH);
    assert_eq!(mismatch.detail.unwrap()["received"], CHUNK_MAX);
    assert_eq!(
        append(&f, &owner(), &id, CHUNK_MAX as u64, b"x")
            .await
            .unwrap_err()
            .code,
        errors::UPLOAD_SIZE_MISMATCH
    );
    let committed = commit(&f, &owner(), &id).await.unwrap();
    assert_eq!(committed["sha256"], sha256_hex(&bytes));
    assert_eq!(commit(&f, &owner(), &id).await.unwrap(), committed);
    assert_eq!(
        append(&f, &owner(), &id, CHUNK_MAX as u64, b"")
            .await
            .unwrap_err()
            .detail
            .unwrap()["field"],
        "upload_id"
    );
    let short = begin(&f, &owner(), b"abc", &sha256_hex(b"abc")).await;
    append(&f, &owner(), &short, 0, b"ab").await.unwrap();
    assert_eq!(
        commit(&f, &owner(), &short).await.unwrap_err().code,
        errors::UPLOAD_SIZE_MISMATCH
    );
}

#[tokio::test]
async fn uploads_checksum_mismatch_never_makes_an_id_usable() {
    let f = fixture();
    admit(&f, &owner()).await;
    let id = begin(&f, &owner(), b"abc", &sha256_hex(b"abd")).await;
    append(&f, &owner(), &id, 0, b"abc").await.unwrap();
    assert_eq!(
        commit(&f, &owner(), &id).await.unwrap_err().code,
        errors::UPLOAD_SHA256_MISMATCH
    );
    let before = f.sessions_written();
    assert_eq!(
        f.call(&owner(), "session.send", attached(&id, "bad"))
            .await
            .unwrap_err()
            .code,
        errors::UPLOAD_NOT_COMMITTED
    );
    assert_eq!(f.sessions_written(), before);
}

#[tokio::test]
async fn uploads_from_another_session_are_exactly_unknown() {
    let f = fixture();
    admit(&f, &owner()).await;
    let id = upload(&f, b"private").await;
    let other = Binding {
        identity: BindIdentity::new("opencode", "other"),
        ..owner()
    };
    admit(&f, &other).await;
    let before = f.sessions_written();
    let rows = upload_rows(&f);
    for unknown in [&id, "unknown"] {
        assert_eq!(
            f.call(
                &other,
                "session.upload_status",
                json!({"upload_id":unknown})
            )
            .await
            .unwrap(),
            json!({"state":"gone","received":0})
        );
        assert_eq!(
            append(&f, &other, unknown, 0, b"x").await.unwrap_err().code,
            errors::UNKNOWN_UPLOAD
        );
        assert_eq!(
            commit(&f, &other, unknown).await.unwrap_err().code,
            errors::UNKNOWN_UPLOAD
        );
        assert_eq!(
            f.call(&other, "session.send", attached(unknown, "foreign"))
                .await
                .unwrap_err()
                .code,
            errors::UNKNOWN_UPLOAD
        );
    }
    assert_eq!(f.sessions_written(), before);
    assert_eq!(upload_rows(&f), rows);
    assert_eq!(
        f.call(&owner(), "session.upload_status", json!({"upload_id":id}))
            .await
            .unwrap()["state"],
        "committed"
    );
}

#[tokio::test]
async fn uploads_heads_read_a_model_s_input_facts_from_the_host_once() {
    let f = fixture();
    admit(&f, &owner()).await;
    *f.host.input.lock().unwrap() =
        HeadInput::new("yes").with_modalities(vec!["text".into(), "image".into()]);
    let before = f.host.input_reads.load(std::sync::atomic::Ordering::SeqCst);
    for _ in 0..3 {
        let head = f.call(&owner(), "session.head", json!({})).await.unwrap();
        assert_eq!(head["input"]["attachments"], "yes", "{head}");
    }
    let id = upload(&f, b"image").await;
    f.call(&owner(), "session.send", attached(&id, "picture"))
        .await
        .unwrap();
    assert_eq!(
        f.host.input_reads.load(std::sync::atomic::Ordering::SeqCst),
        before + 1
    );
}

#[tokio::test]
async fn uploads_unsupported_media_refuses_before_any_send_write() {
    let f = fixture();
    admit(&f, &owner()).await;
    let id = upload(&f, b"image").await;
    *f.host.input.lock().unwrap() =
        HeadInput::new("yes").with_modalities(vec!["text".into(), "pdf".into()]);
    let before = f.sessions_written();
    let history = f.host.session(|s| s.rows.clone());
    assert_eq!(
        f.call(&owner(), "session.send", attached(&id, "unsupported"))
            .await
            .unwrap_err()
            .code,
        errors::MEDIA_UNSUPPORTED
    );
    assert_eq!(f.sessions_written(), before);
    assert_eq!(f.host.session(|s| s.rows.clone()), history);
    // A running host's model facts never change, so the runner keeps them; the
    // fixture changes them, and the runner forgets them as a module restart would.
    *f.host.input.lock().unwrap() =
        HeadInput::new("yes").with_mime_types(vec!["image/jpeg".into()]);
    f.runner.forget_model_inputs();
    assert_eq!(
        f.call(&owner(), "session.send", attached(&id, "unsupported"))
            .await
            .unwrap_err()
            .code,
        errors::MEDIA_UNSUPPORTED
    );
    *f.host.input.lock().unwrap() = HeadInput::new("unknown");
    f.runner.forget_model_inputs();
    f.call(&owner(), "session.send", attached(&id, "unsupported"))
        .await
        .unwrap();
}

#[tokio::test]
async fn uploads_media_read_requires_a_history_reference() {
    let f = fixture();
    admit(&f, &owner()).await;
    let bytes = b"image";
    let hash = sha256_hex(bytes);
    let id = upload(&f, bytes).await;
    let request = json!({"sha256":hash,"offset":0,"length":CHUNK_MAX});
    assert_eq!(
        f.call(&owner(), "session.media_read", request.clone())
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_MEDIA
    );
    f.call(&owner(), "session.send", attached(&id, "picture"))
        .await
        .unwrap();
    assert_eq!(
        f.call(&owner(), "session.media_read", request.clone())
            .await
            .unwrap(),
        json!({"size":5,"mime":"image/png","data":STANDARD.encode(bytes)})
    );
    assert_eq!(
        f.call(
            &owner(),
            "session.media_read",
            json!({"sha256":hash,"offset":5,"length":1})
        )
        .await
        .unwrap()["data"],
        ""
    );
    assert!(f
        .call(
            &owner(),
            "session.media_read",
            json!({"sha256":hash,"offset":0,"length":0})
        )
        .await
        .unwrap()
        .get("data")
        .is_none());
    for (offset, length, field) in [(6, 1, "offset"), (0, CHUNK_MAX + 1, "length")] {
        assert_eq!(
            f.call(
                &owner(),
                "session.media_read",
                json!({"sha256":hash,"offset":offset,"length":length})
            )
            .await
            .unwrap_err()
            .detail
            .unwrap()["field"],
            field
        );
    }
    let other = Binding {
        identity: BindIdentity::new("opencode", "other"),
        ..owner()
    };
    admit(&f, &other).await;
    assert_eq!(
        f.call(&other, "session.media_read", request)
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_MEDIA
    );
}

#[tokio::test]
async fn uploads_an_image_the_host_re_encoded_stays_readable_by_both_digests() {
    let f = fixture();
    admit(&f, &owner()).await;
    *f.host.reencode_images.lock().unwrap() = true;
    let bytes = b"large image";
    let hash = sha256_hex(bytes);
    let id = upload(&f, bytes).await;
    let unsent = b"never sent";
    upload(&f, unsent).await;
    let me = owner();
    let read = |sha256: String| {
        f.call(
            &me,
            "session.media_read",
            json!({"sha256":sha256,"offset":0,"length":CHUNK_MAX}),
        )
    };
    // Until the host has written the whole message, the history does not hold it, so
    // the upload its send named is not yet readable.
    *f.host.half_write_next_user_row.lock().unwrap() = true;
    f.call(&owner(), "session.send", attached(&id, "picture"))
        .await
        .unwrap();
    assert_eq!(
        read(hash.clone()).await.unwrap_err().code,
        errors::UNKNOWN_MEDIA
    );
    f.host.finish_user_rows();
    let key = owner().session_ref().unwrap();
    f.runner.observe(&key).await;
    let session = f.runner.session(&key).unwrap().unwrap();
    assert_eq!(
        f.runner
            .store
            .snapshot(&key, |tx| tx.entry_catalog(&session.lineage))
            .unwrap()
            .end,
        3,
        "the exact receipt read did not confirm the re-encoded image"
    );
    // The message the host saved holds its re-encoding, yet the runner still takes it
    // in as this send's message.
    let blocks = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":0,"media":"blocks"}),
        )
        .await
        .unwrap();
    assert_eq!(
        blocks["messages"][1]["message"]["parts"][1]["url"],
        format!("data:image/jpeg;base64,{}", STANDARD.encode(RESIZED_IMAGE))
    );
    // The upload the send named and the image the host stored are both referenced.
    assert_eq!(
        read(hash.clone()).await.unwrap(),
        json!({"size":bytes.len(),"mime":"image/png","data":STANDARD.encode(bytes)})
    );
    assert_eq!(
        read(sha256_hex(RESIZED_IMAGE)).await.unwrap()["data"],
        STANDARD.encode(RESIZED_IMAGE)
    );
    // A committed upload no send named stays unreferenced.
    assert_eq!(
        read(sha256_hex(unsent)).await.unwrap_err().code,
        errors::UNKNOWN_MEDIA
    );
    let other = Binding {
        identity: BindIdentity::new("opencode", "other"),
        ..owner()
    };
    admit(&f, &other).await;
    assert_eq!(
        f.call(
            &other,
            "session.media_read",
            json!({"sha256":hash,"offset":0,"length":1})
        )
        .await
        .unwrap_err()
        .code,
        errors::UNKNOWN_MEDIA
    );
}

#[tokio::test]
async fn uploads_inline_markers_blocks_order_and_restart_keep_stored_bytes() {
    let mut f = fixture();
    admit(&f, &owner()).await;
    let bytes = b"image";
    let id = upload(&f, bytes).await;
    let pdf = f
        .call(
            &owner(),
            "session.upload_begin",
            json!({"mime":"application/pdf","bytes":3,"sha256":sha256_hex(b"pdf")}),
        )
        .await
        .unwrap()["upload_id"]
        .as_str()
        .unwrap()
        .to_owned();
    append(&f, &owner(), &pdf, 0, b"pdf").await.unwrap();
    commit(&f, &owner(), &pdf).await.unwrap();
    let mut params = attached(&id, "media");
    params["content"]
        .as_array_mut()
        .unwrap()
        .push(json!({"type":"upload","upload_id":pdf}));
    f.call(&owner(), "session.send", params.clone())
        .await
        .unwrap();
    let blocks = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":0,"media":"blocks"}),
        )
        .await
        .unwrap();
    let message = &blocks["messages"][1]["message"];
    assert_eq!(message["parts"][0]["text"], "look");
    assert_eq!(
        message["parts"][1]["url"],
        format!("data:image/png;base64,{}", STANDARD.encode(bytes))
    );
    assert_eq!(message["parts"][2]["mime"], "application/pdf");
    let inline = f
        .call(&owner(), "session.read", json!({"from_ordinal":0}))
        .await
        .unwrap();
    assert_eq!(inline["messages"][1]["message"]["parts"][1]["text"],"[media not shown: kind=image mime=image/png bytes=5 sha256=6105d6cc76af reason=not_requested]");
    assert_eq!(f.host.session(|s| s.rows.len()), 2);
    params["content"].as_array_mut().unwrap().reverse();
    assert_eq!(
        f.call(&owner(), "session.send", params)
            .await
            .unwrap_err()
            .code,
        errors::SEND_ID_REUSE
    );
    f.restart();
    assert_eq!(
        f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal":0,"media":"blocks"})
        )
        .await
        .unwrap(),
        blocks
    );
}

#[tokio::test]
async fn uploads_expiry_erases_content() {
    let f = fixture();
    let mut params = send("hello", "first");
    params["retention"] = json!(1);
    f.call(&owner(), "session.send", params).await.unwrap();
    upload(&f, b"private bytes").await;
    // The upload row and its one chunk.
    assert_eq!(upload_rows(&f), 2);
    f.host.answer(&f.host.only(), "done", None);
    f.observe(&owner().session_ref().unwrap()).await;
    f.clock.fetch_add(2000, Ordering::SeqCst);
    f.runner.sweep().await;
    assert_eq!(upload_rows(&f), 0);
    assert!(f.store.with_conn(|c|c.query_row("SELECT count(*) FROM cortexkit_schema_version WHERE namespace='runner_uploads' AND version=1",[],|r|r.get::<_,u64>(0))).unwrap() > 0);
    assert!(f.store.with_conn(|c|c.query_row("SELECT count(*) FROM cortexkit_schema_version WHERE namespace='runner_media' AND version=1",[],|r|r.get::<_,u64>(0))).unwrap() > 0);
}

#[tokio::test]
async fn uploads_require_existing_session_and_send_authority() {
    let f = fixture();
    let request = json!({"mime":"image/png","bytes":0,"sha256":sha256_hex(b"")});
    assert_eq!(
        f.call(&owner(), "session.upload_begin", request.clone())
            .await
            .unwrap_err()
            .code,
        errors::UNKNOWN_SESSION
    );
    admit(&f, &owner()).await;
    assert_eq!(
        f.call(&stranger(), "session.upload_begin", request)
            .await
            .unwrap_err()
            .code,
        errors::SCOPE_OWNER_MISMATCH
    );
}

#[test]
fn uploads_interleaved_tool_media_renders_in_stored_order() {
    let message = json!({"info":{"role":"assistant"},"parts":[{"type":"tool","state":{"status":"completed","output":"before\nafter","attachments":[{"type":"file","mime":"image/png","url":"data:image/png;base64,YWJj"}],"metadata":{"media_order":[{"text":"before"},{"attachment":0},{"text":"after"}]}}}]});
    let rendered = super::super::attachments::inline(&message, "opencode").unwrap();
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
    let rendered = super::super::attachments::inline(&user, crate::opencode2::HARNESS).unwrap();
    assert_eq!(rendered["files"], json!([{"type":"text","text":marker}]));
    assert_eq!(rendered["text"], "Look.");
    assert_eq!(members(&rendered), members(&user));
    let tool = json!({"id":"msg_a","type":"assistant","time":{"created":2},"content":[
        {"type":"text","text":"looking"},
        {"type":"tool","id":"call_1","name":"shot","state":{"status":"completed","input":{},"content":[
            {"type":"text","text":"before"},
            {"type":"file","mime":"image/png","uri":format!("data:image/png;base64,{data}")},
            {"type":"text","text":"after"}]}}]});
    let rendered = super::super::attachments::inline(&tool, crate::opencode2::HARNESS).unwrap();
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
    assert!(super::super::attachments::inline(&plain, crate::opencode2::HARNESS).is_none());
}

/// An inline read of a message too large for one frame is served with markers when the
/// message holds media references (the media its stored description names); on OpenCode 2
/// that media sits in a user row's files and in tool result blocks.
#[test]
fn described_opencode2_media_is_found_for_a_marker_read() {
    let reference =
        json!({"type":"media_ref","sha256":"00","byte_size":3,"mime":"image/png","kind":"image"});
    let has = super::super::attachments::has_media_refs;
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

#[tokio::test]
async fn uploads_and_held_answers_do_not_return_from_a_predeletion_copy() {
    let f = fixture();
    admit(&f, &owner()).await;
    let id = upload(&f, b"private").await;
    f.call(&owner(), "session.send", attached(&id, "picture"))
        .await
        .unwrap();
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    let host_id = &session.host.as_ref().unwrap().id;
    f.ledger
        .lock()
        .unwrap()
        .save_adapter_checkpoint(
            "native-held:aft:scope",
            host_id,
            &json!({"results":{"call":"private answer"}}),
        )
        .unwrap();
    let copy = f._dir.path().join("before.db");
    f.store
        .with_conn(|c| {
            c.execute("VACUUM INTO ?1", [copy.to_str().unwrap()])
                .map(|_| ())
        })
        .unwrap();
    let old = rusqlite::Connection::open(&copy).unwrap();
    assert_eq!(
        old.query_row("SELECT count(*) FROM harness_runner_upload", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        old.query_row("SELECT count(*) FROM harness_runner_upload_send", [], |r| r
            .get::<_, u64>(0))
            .unwrap(),
        1
    );
    drop(old);
    f.runner.expire(&key, session).await.unwrap();
    assert_eq!(upload_rows(&f), 0);
    let opened = f._dir.path().join("restored");
    std::fs::create_dir_all(opened.join("removals")).unwrap();
    std::fs::copy(&copy, opened.join("store.db")).unwrap();
    std::fs::copy(
        f._dir.path().join("removals/journal"),
        opened.join("removals/journal"),
    )
    .unwrap();
    drop(crate::tests::open(&opened.join("store.db")));
    let restored = rusqlite::Connection::open(opened.join("store.db")).unwrap();
    for table in [
        "harness_runner_upload",
        "harness_runner_upload_send",
        "harness_runner_upload_chunk",
        "harness_runner_upload_digest",
        "harness_runner_media",
        "harness_adapter_checkpoint",
    ] {
        assert_eq!(
            restored
                .query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                    .get::<_, u64>(0))
                .unwrap(),
            0,
            "restored {table} retained content"
        );
    }
}

#[tokio::test]
async fn uploads_restart_loses_open_bytes_but_keeps_commits_for_an_hour() {
    let mut f = fixture();
    admit(&f, &owner()).await;
    let open = begin(&f, &owner(), b"abc", &sha256_hex(b"abc")).await;
    append(&f, &owner(), &open, 0, b"ab").await.unwrap();
    let committed = upload(&f, b"image").await;
    f.clock.fetch_add(3_600_000, Ordering::SeqCst);
    f.restart();
    assert_eq!(
        f.call(&owner(), "session.upload_status", json!({"upload_id":open}))
            .await
            .unwrap(),
        json!({"state":"gone","received":0})
    );
    assert_eq!(
        commit(&f, &owner(), &open).await.unwrap_err().code,
        errors::UPLOAD_GONE
    );
    assert_eq!(
        append(&f, &owner(), &open, 2, b"c").await.unwrap_err().code,
        errors::UPLOAD_GONE
    );
    assert_eq!(
        f.call(&owner(), "session.send", attached(&open, "gone"))
            .await
            .unwrap_err()
            .code,
        errors::UPLOAD_GONE
    );
    assert_eq!(
        commit(&f, &owner(), &committed).await.unwrap()["sha256"],
        sha256_hex(b"image")
    );
}

#[tokio::test]
async fn uploads_default_marker_read_fits_when_stored_media_exceeds_a_frame() {
    let f = fixture();
    admit(&f, &owner()).await;
    let bytes = vec![7_u8; 2 * CHUNK_MAX];
    let hash = sha256_hex(&bytes);
    let id = begin(&f, &owner(), &bytes, &hash).await;
    for (index, chunk) in bytes.chunks(CHUNK_MAX).enumerate() {
        append(&f, &owner(), &id, (index * CHUNK_MAX) as u64, chunk)
            .await
            .unwrap();
    }
    commit(&f, &owner(), &id).await.unwrap();
    f.call(&owner(), "session.send", attached(&id, "large-media"))
        .await
        .unwrap();
    let inline = f
        .call(
            &owner(),
            "session.read",
            json!({"from_ordinal":2,"limit":1}),
        )
        .await
        .unwrap();
    let text = inline["messages"][0]["message"]["parts"][1]["text"]
        .as_str()
        .unwrap();
    assert!(text.starts_with("[media not shown: kind=image mime=image/png bytes=4194304 sha256="));
    assert!(text.ends_with(" reason=not_requested]"));
    assert!(inline.to_string().len() < 4096);
    assert_eq!(
        f.call(
            &owner(),
            "session.read",
            json!({"from_ordinal":2,"limit":1,"media":"blocks"})
        )
        .await
        .unwrap_err()
        .code,
        errors::REPLY_TOO_LARGE
    );
    let chunk = f
        .call(
            &owner(),
            "session.media_read",
            json!({"sha256":hash,"offset":bytes.len()-4,"length":CHUNK_MAX}),
        )
        .await
        .unwrap();
    assert_eq!(chunk["size"], bytes.len());
    assert_eq!(chunk["data"], "BwcHBw==");
}

/// Store `count` finished messages after the admitted ones, every twentieth holding a
/// distinct `image_bytes`-byte image as a data URL, with the same rows on the host.
/// Returns each image, in order.
fn seed_images(f: &Fixture, count: usize, image_bytes: usize) -> Vec<Vec<u8>> {
    use super::super::store::entries::{EntryInput, SourceCheckpoint};
    let key = owner().session_ref().unwrap();
    let session = f.runner.session(&key).unwrap().unwrap();
    let mut images = Vec::new();
    f.runner
        .store
        .write(&key, |tx| {
            let start = tx.entry_catalog(&session.lineage)?.end as usize;
            for ordinal in start..start + count {
                let mid = format!("seed-{ordinal}");
                let mut parts = vec![json!({"id":format!("text-{ordinal}"),"type":"text","text":"x".repeat(512)})];
                if ordinal % 20 == 0 {
                    let mut image = vec![(ordinal % 251) as u8; image_bytes];
                    image[..8].copy_from_slice(&(ordinal as u64).to_be_bytes());
                    parts.push(json!({"id":format!("file-{ordinal}"),"type":"file","mime":"image/png","url":format!("data:image/png;base64,{}", STANDARD.encode(&image))}));
                    images.push(image);
                }
                let raw = json!({"info":{"id":mid,"role":"assistant","time":{"created":ordinal,"completed":ordinal},"finish":"stop","providerID":"anthropic","modelID":"claude-opus-5","tokens":{"input":1,"output":1,"reasoning":0,"cache":{"read":0,"write":0}}},"parts":parts}).to_string();
                tx.append_entries(
                    &session.lineage,
                    &[EntryInput {
                        mid: &mid,
                        raw: &raw,
                        written_at: ordinal as u64,
                        role: "assistant",
                        parent_mid: None,
                        origin: "host",
                        host_semantic_digest: "seed",
                        entry_digest: "seed",
                        run_id: None,
                        delivered_as: None,
                        anchor_mid: None,
                        tag_rendered: false,
                    }],
                    SourceCheckpoint::default(),
                )?;
                f.host.push_raw(&raw);
            }
            Ok(())
        })
        .unwrap();
    images
}

#[tokio::test]
async fn uploads_a_media_read_reads_one_payload_of_a_long_history() {
    use super::super::store::entries::take_visits;
    let f = fixture();
    admit(&f, &owner()).await;
    f.host.answer(&f.host.only(), "hello there", None);
    let key = owner().session_ref().unwrap();
    f.observe(&key).await;
    let images = seed_images(&f, 1000, 4096);
    assert_eq!(images.len(), 50);
    f.runner.observe(&key).await;
    // A media read observes the host first, as every read does; what the read itself
    // costs is what it reads beyond one observation that finds nothing new.
    take_visits();
    f.runner.observe(&key).await;
    let observation = take_visits();
    let image = &images[37];
    let reply = f
        .call(
            &owner(),
            "session.media_read",
            json!({"sha256":sha256_hex(image),"offset":0,"length":CHUNK_MAX}),
        )
        .await
        .unwrap();
    let read = take_visits();
    println!(
        "media read cost beyond one observation: {} body rows, {} body bytes (observation: {} rows, {} bytes)",
        read.body_rows - observation.body_rows,
        read.body_bytes - observation.body_bytes,
        observation.body_rows,
        observation.body_bytes
    );
    assert_eq!(
        reply,
        json!({"size":image.len(),"mime":"image/png","data":STANDARD.encode(image)})
    );
    // One stored payload is returned: the image's data URL, extracted from its message
    // by the store, not the message or any other message. A read that searched the
    // history would read every body and hash every image in it.
    assert_eq!(read.body_rows - observation.body_rows, 1, "{read:?}");
    assert!(
        read.body_bytes - observation.body_bytes
            <= STANDARD.encode(image).len() + "data:image/png;base64,".len(),
        "{read:?}"
    );
    // A metadata probe reads no payload at all.
    take_visits();
    f.call(
        &owner(),
        "session.media_read",
        json!({"sha256":sha256_hex(&images[3]),"offset":0,"length":0}),
    )
    .await
    .unwrap();
    assert_eq!(take_visits().body_rows, observation.body_rows);
}

#[tokio::test]
async fn uploads_each_append_writes_only_its_chunk_and_a_fixed_header() {
    use super::super::store::uploads::take_upload_io;
    const HEADER_MAX: usize = 512;
    let f = fixture();
    admit(&f, &owner()).await;
    let bytes: Vec<u8> = (0..CHUNK_MAX * 5 + 1000).map(|n| (n % 253) as u8).collect();
    let id = begin(&f, &owner(), &bytes, &sha256_hex(&bytes)).await;
    for (index, chunk) in bytes.chunks(CHUNK_MAX).enumerate() {
        take_upload_io();
        append(&f, &owner(), &id, (index * CHUNK_MAX) as u64, chunk)
            .await
            .unwrap();
        let io = take_upload_io();
        println!(
            "append {index}: chunk {} bytes, wrote {} bytes, read {} bytes",
            chunk.len(),
            io.written_bytes,
            io.read_bytes
        );
        // Only the new chunk and the upload's progress are written, and no earlier
        // chunk is read back, however many chunks came first.
        assert!(
            io.written_bytes <= chunk.len() + HEADER_MAX,
            "append {index}: {io:?}"
        );
        assert!(io.read_bytes <= HEADER_MAX, "append {index}: {io:?}");
    }
    take_upload_io();
    commit(&f, &owner(), &id).await.unwrap();
    let io = take_upload_io();
    assert!(
        io.read_bytes <= HEADER_MAX && io.written_bytes == 0,
        "commit: {io:?}"
    );
    // The stored bytes are exactly the upload, readable by range once a send names it.
    f.call(&owner(), "session.send", attached(&id, "document"))
        .await
        .unwrap();
    take_upload_io();
    let reply = f
        .call(
            &owner(),
            "session.media_read",
            json!({"sha256":sha256_hex(&bytes),"offset":CHUNK_MAX - 10,"length":20}),
        )
        .await
        .unwrap();
    assert_eq!(
        reply["data"],
        STANDARD.encode(&bytes[CHUNK_MAX - 10..CHUNK_MAX + 10])
    );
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
            super::super::attachments::data_url_range(&url, start, end).unwrap(),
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
}

impl store::harness_content::HarnessContent for Opencode2Server {
    fn messages(&self, mids: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        self.asked
            .lock()
            .unwrap()
            .extend(mids.iter().map(|mid| (*mid).to_owned()));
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
    session.harness = crate::opencode2::HARNESS.to_owned();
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
    let path = crate::opencode2::stored_media::database(folder.to_str().unwrap());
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
/// starts at that reply: the session's entries before it were stored while it ran on
/// OpenCode 1.
async fn served_uri(f: &Fixture, binding: &Binding, mid: &str) -> Value {
    let ordinal: u64 = f
        .store
        .with_conn(|c| {
            c.query_row(
                "SELECT ordinal FROM harness_runner_entry WHERE session_ref=?1 AND mid=?2",
                [binding.session_ref().unwrap().as_str(), mid],
                |r| r.get(0),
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
        BTreeMap::from([("opencode".to_owned(), f.host.clone() as Arc<dyn host::Host>)]),
        None,
        Arc::new(move || tick.load(Ordering::SeqCst)),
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
        identity: BindIdentity::new("opencode", "other"),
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
        Some(thalamus_harness_opencode::runner::ServerEndpoint {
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
