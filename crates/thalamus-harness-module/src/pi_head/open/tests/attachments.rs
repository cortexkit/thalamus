use super::*;
use base64::{engine::general_purpose::STANDARD, Engine};

const PNG: &str = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAYAAAAfFcSJAAAADUlEQVR42mNkYPhfDwAChwGA60e6kgAAAABJRU5ErkJggg==";

async fn upload(
    f: &Fixture,
    core: &crate::runner::Binding,
) -> (String, std::collections::BTreeMap<String, Value>) {
    let bytes = STANDARD.decode(PNG).unwrap();
    let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes);
    let mut replies = std::collections::BTreeMap::new();
    let begun = call_as(
        &f.endpoint.runner,
        core,
        "session.upload_begin",
        json!({
            "mime":"image/png", "bytes":bytes.len(), "sha256":digest
        }),
    )
    .await
    .unwrap_or_else(|refusal| panic!("session.upload_begin refused: {refusal:?}"));
    let id = begun["upload_id"].as_str().unwrap().to_owned();
    replies.insert("upload-begin".into(), begun);
    for (label, method, params) in [
        (
            "upload-append",
            "session.upload_append",
            json!({"upload_id":id,"offset":0,"data":PNG}),
        ),
        (
            "upload-status",
            "session.upload_status",
            json!({"upload_id":id}),
        ),
        (
            "upload-commit",
            "session.upload_commit",
            json!({"upload_id":id}),
        ),
    ] {
        replies.insert(
            label.into(),
            call_as(&f.endpoint.runner, core, method, params)
                .await
                .unwrap(),
        );
    }
    (id, replies)
}

#[tokio::test]
async fn pi_upload_begin_refuses_types_it_cannot_send_inline() {
    let f = fixture();
    let core = adopted_head(&f, "pi-uploads").await;
    for mime in [
        "application/pdf",
        "text/plain",
        "image/svg+xml",
        "image/tiff",
    ] {
        let refusal = call_as(
            &f.endpoint.runner,
            &core,
            "session.upload_begin",
            json!({
                "mime":mime, "bytes":3,
                "sha256":cortexkit_role_llm_runner::content_digest::sha256_hex(b"abc")
            }),
        )
        .await
        .unwrap_err();
        assert_eq!(refusal.code, "media_unsupported", "{mime}: {refusal:?}");
    }
    for mime in [
        "image/png",
        "image/jpeg",
        "image/jpg",
        "image/gif",
        "image/webp",
    ] {
        call_as(
            &f.endpoint.runner,
            &core,
            "session.upload_begin",
            json!({
                "mime":mime, "bytes":3,
                "sha256":cortexkit_role_llm_runner::content_digest::sha256_hex(b"abc")
            }),
        )
        .await
        .unwrap();
    }
}

#[tokio::test]
async fn pi_checks_the_selected_models_image_modality_before_accepting_a_send() {
    for images in [false, true] {
        let f = fixture();
        for model in &mut f.pi.state.lock().unwrap().models {
            model["input"] = if images {
                json!(["text", "image"])
            } else {
                json!(["text"])
            };
        }
        let core = adopted_head(&f, "pi-model-input").await;
        let head = call_as(&f.endpoint.runner, &core, "session.head", json!({}))
            .await
            .unwrap();
        assert_eq!(
            head["input"]["attachments"],
            if images { "yes" } else { "no" }
        );
        let (id, _) = upload(&f, &core).await;
        let sent = call_as(&f.endpoint.runner, &core, "session.send", json!({
            "send_id":"model-photo", "prompt":"look", "content":[{"type":"upload","upload_id":id}]
        })).await;
        if images {
            assert!(sent.is_ok(), "{sent:?}");
        } else {
            assert_eq!(sent.unwrap_err().code, "media_unsupported");
        }
    }
}

#[tokio::test]
async fn pi_checks_an_explicit_models_image_modality_instead_of_the_current_models() {
    for (current_images, named_images) in [(true, false), (false, true)] {
        let f = fixture();
        let provider = {
            let mut state = f.pi.state.lock().unwrap();
            let (provider, id) = state.model.clone();
            let current = state
                .models
                .iter_mut()
                .find(|model| model["provider"] == provider && model["id"] == id)
                .unwrap();
            let input = |images| {
                if images {
                    json!(["text", "image"])
                } else {
                    json!(["text"])
                }
            };
            current["input"] = input(current_images);
            let mut named = crate::pi_hosted::rpc::tests::model(&provider, "named-model");
            named["input"] = input(named_images);
            state.models.push(named);
            provider
        };
        let core = adopted_head(&f, "pi-named-model-input").await;
        let (id, _) = upload(&f, &core).await;
        let sent = call_as(&f.endpoint.runner, &core, "session.send", json!({
            "send_id":"model-photo", "prompt":"look", "content":[{"type":"upload","upload_id":id}],
            "model":{"provider":provider, "model":"named-model"}
        })).await;
        if named_images {
            assert!(sent.is_ok(), "{sent:?}");
            given_to_pi(&f, 1).await;
            assert!(f
                .pi
                .commands
                .lock()
                .unwrap()
                .iter()
                .any(|command| command["type"] == "prompt" && command["images"][0]["data"] == PNG));
        } else {
            assert_eq!(sent.unwrap_err().code, "media_unsupported");
            assert!(!f.pi.kinds().iter().any(|kind| kind == "prompt"));
        }
    }
}

#[tokio::test]
async fn pi_refuses_an_image_for_a_text_only_model_when_its_inventory_is_unreadable() {
    use crate::pi_hosted::rpc::{RpcError, MAX_RECORD_BYTES};

    let f = fixture();
    {
        let mut state = f.pi.state.lock().unwrap();
        let (provider, id) = state.model.clone();
        let current = state
            .models
            .iter_mut()
            .find(|model| model["provider"] == provider && model["id"] == id)
            .unwrap();
        current["input"] = json!(["text"]);
        // The current model fits in get_state even when the full inventory does not.
        let mut other = crate::pi_hosted::rpc::tests::model("test", "large-model-record");
        other["name"] = json!("x".repeat(MAX_RECORD_BYTES));
        other["input"] = json!(["text", "image"]);
        state.models.push(other);
    }
    let core = adopted_head(&f, "pi-large-inventory-text-only").await;
    assert_eq!(f.pi.rpc.available_models().await, Err(RpcError::Unreadable));
    let (id, _) = upload(&f, &core).await;
    let sent = call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({
            "send_id":"model-photo", "prompt":"look", "content":[{"type":"upload","upload_id":id}]
        }),
    )
    .await;
    assert_eq!(sent.unwrap_err().code, "media_unsupported");

    let head = call_as(&f.endpoint.runner, &core, "session.head", json!({}))
        .await
        .unwrap();
    assert_eq!(head["input"]["attachments"], "no");
    assert_eq!(head["input"]["modalities"], json!(["text"]));
}

// A host may normalize an image before journaling it. Keep the upload's original
// digest readable as long as the message is in history, just as for OpenCode 2.
#[tokio::test]
async fn pi_keeps_an_upload_readable_by_its_original_digest_after_landing() {
    let f = fixture();
    open_on_journal(&f, "pi-upload-landing").await;
    let core = head_binding("pi-upload-landing", "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({
            "send_id":format!("adopt:{identity}"), "plan":plan
        }),
    )
    .await
    .unwrap();
    let (id, _) = upload(&f, &core).await;
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({
            "send_id":"photo", "prompt":"look", "content":[{"type":"upload","upload_id":id}]
        }),
    )
    .await
    .unwrap();
    let key = core.session_ref().unwrap();
    let given = given_to_pi(&f, 1).await;
    assert_eq!(given[0].1, "look");
    let commands = f.pi.commands.lock().unwrap().clone();
    let prompt = commands
        .iter()
        .find(|command| command["type"] == "prompt")
        .unwrap();
    assert_eq!(
        prompt["images"],
        json!([{"type":"image","mimeType":"image/png","data":PNG}])
    );
    // Deliberately store different bytes: the upload digest must still resolve.
    let mut user = pi_user("photo-entry", 10, "look");
    user["message"]["content"] = json!([
        {"type":"text","text":"look"},
        {"type":"image","mimeType":"image/png","data":STANDARD.encode(b"normalized")}
    ]);
    store_entries(&f, &key, &[user]).await;
    let digest =
        cortexkit_role_llm_runner::content_digest::sha256_hex(&STANDARD.decode(PNG).unwrap());
    let media = call_as(
        &f.endpoint.runner,
        &core,
        "session.media_read",
        json!({
            "sha256":digest,"offset":0,"length":1024
        }),
    )
    .await
    .unwrap();
    assert_eq!(media["data"], PNG);
}

/// A photo message whose sender's last paragraph looks like one of Pi's image notes reads
/// with that paragraph: Pi added nothing after the text the delivery handed it.
#[tokio::test]
async fn a_pi_photo_read_keeps_a_senders_paragraph_that_looks_like_an_image_note() {
    let f = fixture();
    open_on_journal(&f, "pi-literal-note").await;
    let core = head_binding("pi-literal-note", "prefrontal-core");
    let plan = head_plan(false, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({"send_id":format!("adopt:{identity}"), "plan":plan}),
    )
    .await
    .unwrap();
    let (id, _) = upload(&f, &core).await;
    let words = "Here is the chart.\n\n[Image reference for the report]";
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({"send_id":"literal-note", "prompt":words, "content":[{"type":"upload","upload_id":id}]}),
    )
    .await
    .unwrap();
    given_to_pi(&f, 1).await;
    let key = core.session_ref().unwrap();
    let mut user = pi_user("literal-entry", 10, words);
    user["message"]["content"] = json!([
        {"type":"text","text":words},
        {"type":"image","mimeType":"image/png","data":PNG}
    ]);
    store_entries(&f, &key, &[user]).await;
    for media in ["inline", "media_refs"] {
        let read = call_as(
            &f.endpoint.runner,
            &core,
            "session.read",
            json!({"media": media}),
        )
        .await
        .unwrap_or_else(|refusal| panic!("session.read refused: {refusal:?}"))
        .to_string();
        assert!(
            read.contains("[Image reference for the report]"),
            "the {media} read lost the sender's last paragraph: {read}"
        );
    }
}

/// `bytes` as a committed `image/png` upload, appended in chunks the upload route takes.
async fn upload_bytes(f: &Fixture, core: &crate::runner::Binding, bytes: &[u8]) -> String {
    let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(bytes);
    let begun = call_as(
        &f.endpoint.runner,
        core,
        "session.upload_begin",
        json!({"mime":"image/png", "bytes":bytes.len(), "sha256":digest}),
    )
    .await
    .unwrap();
    let id = begun["upload_id"].as_str().unwrap().to_owned();
    let chunk = cortexkit_role_llm_runner::attachments::CHUNK_MAX;
    for (n, part) in bytes.chunks(chunk).enumerate() {
        call_as(
            &f.endpoint.runner,
            core,
            "session.upload_append",
            json!({"upload_id":id, "offset":n * chunk, "data":STANDARD.encode(part)}),
        )
        .await
        .unwrap();
    }
    call_as(
        &f.endpoint.runner,
        core,
        "session.upload_commit",
        json!({"upload_id":id}),
    )
    .await
    .unwrap();
    id
}

/// A hosted Pi takes a message and all its images in one command line, which its holder
/// takes only up to its line limit. A send whose images would make that line longer is
/// refused `too_large` at admission, and nothing reaches Pi; one just within it is taken.
#[tokio::test]
async fn a_pi_send_whose_images_exceed_one_holder_line_is_refused_at_admission() {
    let f = fixture();
    let core = adopted_head(&f, "pi-large-photos").await;
    let limit = thalamus_holder::protocol::MAX_LINE as u64;
    // Three images whose base64 alone fills the line, then three that leave it room.
    let over = vec![7u8; (limit / 4) as usize];
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(upload_bytes(&f, &core, &over).await);
    }
    let content: Vec<Value> = ids
        .iter()
        .map(|id| json!({"type":"upload","upload_id":id}))
        .collect();
    let refusal = call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({"send_id":"too-large", "prompt":"look", "content":content}),
    )
    .await
    .unwrap_err();
    assert_eq!(refusal.code, "too_large", "{refusal:?}");
    let detail = refusal.detail.clone().unwrap();
    assert_eq!(detail["limit"], limit, "{refusal:?}");
    assert!(detail["bytes"].as_u64().unwrap() > limit, "{refusal:?}");
    assert!(
        !f.pi
            .commands
            .lock()
            .unwrap()
            .iter()
            .any(|command| command["type"] == "prompt"),
        "a refused send reached Pi"
    );
    // A host with no delivery bound of its own takes the same send.
    use crate::runner::host::Host;
    let unbounded = crate::runner::stand_in::StandInHost::new(f.endpoint.host.ledger(), None);
    assert_eq!(
        unbounded.delivery_too_large("look", &[("image/png", over.len() as u64); 3]),
        None
    );

    let within = vec![7u8; ((limit - (64 << 10)) / 4 / 3 * 3) as usize];
    let mut ids = Vec::new();
    for _ in 0..3 {
        ids.push(upload_bytes(&f, &core, &within).await);
    }
    let content: Vec<Value> = ids
        .iter()
        .map(|id| json!({"type":"upload","upload_id":id}))
        .collect();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({"send_id":"within", "prompt":"look", "content":content}),
    )
    .await
    .unwrap_or_else(|refusal| panic!("a send within the line was refused: {refusal:?}"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "needs a real Pi install (PI_BIN) and python3"]
async fn real_pi_uploads_a_photo_to_the_model_and_reads_it_back() {
    let f = fixture();
    f.source.compaction.store(true, Ordering::SeqCst);
    let mc = Arc::new(crate::runner::test_providers::Mc::default());
    crate::runner::test_providers::attach_to_runner(&f.endpoint.runner, &f.store, &mc);
    let mut pi = start_real_pi(&f).await;
    let core = head_binding(&pi.session, "prefrontal-core");
    let plan = head_plan(true, false, false);
    let identity = crate::runner::plan::identity(plan.as_object().unwrap()).unwrap();
    call_as(
        &f.endpoint.runner,
        &core,
        "session.adopt",
        json!({
            "send_id":format!("adopt:{identity}"), "plan":plan
        }),
    )
    .await
    .unwrap();
    let (id, mut replies) = upload(&f, &core).await;
    replies.insert(
        "role-describe".into(),
        call_as(&f.endpoint.runner, &core, "role.describe", json!({}))
            .await
            .unwrap(),
    );
    let sent = call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({
            "send_id":"photo-with-text", "prompt":"Look at this photo.",
            "content":[{"type":"upload","upload_id":id}]
        }),
    )
    .await
    .unwrap();
    replies.insert("send".into(), sent);
    wait(
        &mut pi.events,
        &pi.rx,
        |e| e["type"] == "agent_settled",
        "the photo turn",
        0,
    );
    let captured = captures(pi.port);
    assert!(
        captured.iter().any(|request| {
            let messages = request["body"]["messages"].as_array().unwrap();
            messages.iter().any(|message| {
                message["role"] == "user"
                    && message["content"].as_array().is_some_and(|blocks| {
                        blocks.iter().any(|block| {
                            block["type"] == "image_url"
                                && block["image_url"]["url"]
                                    == format!("data:image/png;base64,{PNG}")
                        })
                    })
            })
        }),
        "the model never received the photo: {captured:?}"
    );
    let deadline = Instant::now() + Duration::from_secs(20);
    let page = loop {
        let page = call_as(
            &f.endpoint.runner,
            &core,
            "session.read",
            json!({"media":"inline"}),
        )
        .await
        .unwrap();
        if page
            .to_string()
            .contains("[media not shown: kind=image mime=image/png")
        {
            break page;
        }
        assert!(
            Instant::now() < deadline,
            "the journal photo was not served: {page}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let ordinal = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|row| row["role"] == "user")
        .unwrap()["ordinal"]
        .clone();
    // Record the photo's real one-entry page, not Pi's unrelated system entry,
    // which names the temporary installation's account and checkout folders.
    for (name, mode) in [
        ("read", None),
        ("read-inline", Some("inline")),
        ("read-blocks", Some("blocks")),
        ("read-media-refs", Some("media_refs")),
    ] {
        let mut params = json!({"from_ordinal":ordinal,"limit":1});
        if let Some(mode) = mode {
            params["media"] = json!(mode);
        }
        let reply = call_as(&f.endpoint.runner, &core, "session.read", params)
            .await
            .unwrap();
        if mode == Some("blocks") {
            assert!(
                reply.to_string().contains(PNG),
                "the stored image was not served: {reply}"
            );
        }
        if mode == Some("media_refs") {
            let text = reply.to_string();
            assert!(
                text.contains("\"media_ref\"")
                    && !text.contains(PNG)
                    && !text.contains("media not shown"),
                "the photo was not served as its media_ref: {reply}"
            );
        }
        replies.insert(name.into(), reply);
    }
    let bytes = STANDARD.decode(PNG).unwrap();
    let digest = cortexkit_role_llm_runner::content_digest::sha256_hex(&bytes);
    let descriptors = call_as(
        &f.endpoint.runner,
        &core,
        "session.read",
        json!({"from_ordinal":ordinal,"limit":1,"media":"descriptors"}),
    )
    .await
    .unwrap();
    assert!(
        descriptors.to_string().contains(&digest),
        "the attachment digest is absent: {descriptors}"
    );
    replies.insert("read-descriptors".into(), descriptors);
    let media = call_as(
        &f.endpoint.runner,
        &core,
        "session.media_read",
        json!({
            "sha256":digest,"offset":0,"length":bytes.len()
        }),
    )
    .await
    .unwrap();
    assert_eq!(
        media,
        json!({"size":bytes.len(),"mime":"image/png","data":PNG})
    );
    replies.insert("media-read".into(), media);

    // The chat's display row shows the photo as a file whose media the reader fetches,
    // never the text marker a default read puts in its place.
    let history = call_as(
        &f.endpoint.runner,
        &core,
        "session.history",
        json!({"limit": 50, "form": "display"}),
    )
    .await
    .unwrap();
    let text = history.to_string();
    assert!(
        !text.contains("media not shown") && text.contains(&digest[..12]),
        "the photo's display row doesn't carry its media: {history}"
    );
    replies.insert("history-display".into(), history);

    // Pi accepts empty text over RPC, but journals an empty text block. That does
    // not meet media_only_send's requirement to store only the media parts.
    let before = captures(pi.port).len();
    let mark = pi.events.len();
    pi.rpc
        .call(
            json!({"type":"prompt", "message":"", "images":[
                {"type":"image","data":PNG,"mimeType":"image/png"}
            ]}),
            Duration::from_secs(30),
        )
        .await
        .unwrap();
    wait(
        &mut pi.events,
        &pi.rx,
        |e| e["type"] == "agent_settled",
        "the photo-only turn",
        mark,
    );
    assert!(
        captures(pi.port)[before..]
            .iter()
            .any(|request| request.to_string().contains(PNG)),
        "Pi did not send the photo-only prompt to its model"
    );
    let blocks = call_as(
        &f.endpoint.runner,
        &core,
        "session.read",
        json!({"media":"blocks"}),
    )
    .await
    .unwrap();
    let user = blocks["messages"]
        .as_array()
        .unwrap()
        .iter()
        .rev()
        .find(|row| row["role"] == "user")
        .unwrap();
    assert_eq!(
        user["message"]["message"]["content"][0],
        json!({"type":"text","text":""})
    );
    if let Some(out) = std::env::var_os("THALAMUS_PI_ATTACHMENTS_OUT") {
        std::fs::create_dir_all(&out).unwrap();
        for (name, reply) in replies {
            std::fs::write(
                Path::new(&out).join(format!("{name}.json")),
                format!("{}\n", serde_json::to_string_pretty(&reply).unwrap()),
            )
            .unwrap();
        }
    }
}

/// A listed head's session is created by its Pi's attach, not by a send, so no send to it is
/// the one that could take its tools away. Each is refused by name, never run with tools the
/// sender meant to leave out.
#[tokio::test]
async fn pi_listed_head_refuses_a_tool_free_send_by_name() {
    let f = fixture();
    let core = adopted_head(&f, "pi-tools").await;
    let refused = call_as(
        &f.endpoint.runner,
        &core,
        "session.send",
        json!({"send_id":"tool-free", "prompt":"look", "tools":[]}),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, "invalid_params", "{refused:?}");
    assert_eq!(refused.detail, Some(json!({"field":"tools"})));
}
