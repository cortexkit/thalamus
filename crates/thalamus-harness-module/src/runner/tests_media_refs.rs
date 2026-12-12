//! `media: "media_refs"` reads: tool outputs that inline flattens stay flattened
//! unless `tool_media: "refs"` was requested. `Runner::page` is shared by
//! `session.read` and raw `session.history`.
use crate::runner::stand_in::{fixture, owner, Fixture};
use crate::runner::tests::output_references::{hold, key, opencode2_setup};
use crate::runner::tests::*;
use crate::runner::*;
use crate::sqlite_integer::sql_i64;
use cortexkit_role_llm_runner::capabilities as groups;
use cortexkit_role_llm_runner::content_digest::sha256_hex;
use cortexkit_role_llm_runner::errors;
use cortexkit_role_llm_runner::read::{MediaMode, ReadMode};
use serde_json::json;
use serde_json::Value;
use std::sync::Arc;

/// A 1x1 PNG.
const PNG: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a8ioAAAAASUVORK5CYII=";
const PART_INLINE_MAX: usize = crate::runner::descriptor::PART_INLINE_MAX;

/// A string one byte over the size at which a descriptors read replaces it.
fn large(unit: char) -> String {
    unit.to_string().repeat(PART_INLINE_MAX + 1)
}

/// An OpenCode 2 user row as its server serves it, with an attached photo carried as
/// base64 `data` and a picture named only by URL. The fake host finds a row by `info.id`.
fn photo_row(mid: &str, created: u64, data: &str) -> Value {
    json!({"info": {"id": mid}, "id": mid, "type": "user", "text": "Look at this.",
    "time": {"created": created},
    "files": [
        {"data": data, "mime": "image/png", "source": {"type": "inline"}},
        {"uri": "https://example.com/cat.png", "mime": "image/png"}
    ]})
}

/// A finished OpenCode 2 reply whose tool answered with an image (a `data:` URL in
/// `uri`, as OpenCode 2.2.3 stores it) between texts, with reasoning, tool arguments, a
/// tool-result text and reply text each over `PART_INLINE_MAX`.
fn tool_image_row(mid: &str, created: u64, image: &str) -> Value {
    json!({"info": {"id": mid}, "id": mid, "type": "assistant", "finish": "stop",
    "time": {"created": created, "completed": created + 1},
    "content": [
        {"type": "reasoning", "text": large('r')},
        {"type": "tool", "id": "call_1", "name": "screenshot",
            "state": {"status": "completed", "input": {"oversize": large('a')},
                "content": [
                    {"type": "text", "text": "before"},
                    {"type": "file", "mime": "image/png",
                        "uri": format!("data:image/png;base64,{image}")},
                    {"type": "text", "text": large('o')}
                ]},
            "time": {"created": created, "ran": created, "completed": created + 1}},
        {"type": "text", "text": large('t')}
    ]})
}

/// Store `rows` on the session's host and in the runner, as the OpenCode 2 driver does.
async fn store_rows(
    f: &Fixture,
    runner: &Arc<Runner>,
    session: &SessionRecord,
    rows: &[Value],
) -> Vec<u64> {
    hold(f, session, &rows.iter().collect::<Vec<_>>());
    ingest(runner, session, rows.to_vec()).await;
    rows.iter()
        .map(|row| {
            runner
                .store
                .snapshot(&key(), |tx| {
                    tx.entry_ordinal(&session.lineage, row["id"].as_str().unwrap())
                })
                .unwrap()
                .unwrap()
        })
        .collect()
}

/// One page from `from`, as `session.read` and raw `session.history` serve it.
async fn page(
    runner: &Runner,
    session: &SessionRecord,
    from: u64,
    limit: usize,
    cap: usize,
    media: MediaMode,
) -> Result<Value, Refusal> {
    runner
        .page(
            &key(),
            session,
            ReadMode::Range { from_ordinal: from },
            limit,
            cap,
            media,
            crate::runner::read::ReadOptions::default(),
        )
        .await
        .map(|page| serde_json::from_str(&page).unwrap())
}

/// The entry of `mid` on `page`.
fn entry<'a>(page: &'a Value, mid: &str) -> &'a Value {
    page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|entry| entry["mid"] == mid)
        .unwrap_or_else(|| panic!("{mid} missing from the page"))
}

fn media_ref(sha256: &str, bytes: usize) -> Value {
    json!({"type": "media_ref", "kind": "image", "mime": "image/png", "byte_size": bytes,
        "sha256": sha256, "width": 1, "height": 1})
}

/// The user's photo becomes the descriptor's ref. The tool output stays as inline
/// serves it unless the caller opts in, in which case the tool image becomes a ref too.
/// Unrelated payloads and the entry envelope are unchanged.
#[tokio::test]
async fn opencode2_plain_media_refs_keep_the_inline_tool_output() {
    let (f, runner, session) = opencode2_setup().await;
    let bytes = crate::runner::descriptor::base64_bytes(PNG).unwrap();
    let sha256 = sha256_hex(&bytes);
    let rows = [
        photo_row("msg_photo", 1400, PNG),
        tool_image_row("msg_tool", 1500, PNG),
    ];
    let ordinals = store_rows(&f, &runner, &session, &rows).await;
    let read = |media| page(&runner, &session, ordinals[0], 10, 3 << 20, media);
    let refs = read(MediaMode::MediaRefs).await.unwrap();
    let described = read(MediaMode::Descriptors).await.unwrap();
    let blocks = read(MediaMode::Blocks).await.unwrap();
    let inline = read(MediaMode::Inline).await.unwrap();
    let opted_in: Value = serde_json::from_str(
        &runner
            .page(
                &key(),
                &session,
                ReadMode::Range {
                    from_ordinal: ordinals[0],
                },
                10,
                3 << 20,
                MediaMode::MediaRefs,
                crate::runner::read::ReadOptions {
                    tool_media_refs: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap(),
    )
    .unwrap();

    let photo = entry(&refs, "msg_photo");
    let photo_ref = &photo["message"]["files"][0]["data"];
    assert_eq!(*photo_ref, media_ref(&sha256, bytes.len()), "{photo}");
    assert_eq!(
        *photo_ref,
        entry(&described, "msg_photo")["message"]["files"][0]["data"],
        "the photo's ref differs from the one descriptors serve"
    );
    let output_at = "/content/1/state/content";
    let inline_output = entry(&inline, "msg_tool")["message"]
        .pointer(output_at)
        .unwrap();
    assert!(inline_output[0]["text"]
        .as_str()
        .unwrap()
        .contains("reason=not_requested"));
    let mut tool = entry(&refs, "msg_tool")["message"].clone();
    let output = tool.pointer_mut(output_at).unwrap();
    assert!(
        serde_json::to_vec(output).unwrap() == serde_json::to_vec(inline_output).unwrap(),
        "OpenCode 2 plain read tool output differed from inline"
    );
    *output = entry(&blocks, "msg_tool")["message"]
        .pointer(output_at)
        .unwrap()
        .clone();
    assert_eq!(tool, entry(&blocks, "msg_tool")["message"]);

    let tool = entry(&opted_in, "msg_tool");
    let at = "/content/1/state/content/1/uri";
    let tool_ref = tool["message"].pointer(at).unwrap();
    assert_eq!(*tool_ref, media_ref(&sha256, bytes.len()), "{tool}");
    assert_eq!(
        tool_ref,
        entry(&described, "msg_tool")["message"]
            .pointer(at)
            .unwrap(),
        "the tool image's ref differs from the one descriptors serve"
    );

    // Put the stored bytes back: the URL-only picture and the large payloads are
    // unchanged in the opted-in read too.
    for (mid, at, stored) in [
        ("msg_photo", "/files/0/data", json!(PNG)),
        (
            "msg_tool",
            at,
            json!(format!("data:image/png;base64,{PNG}")),
        ),
    ] {
        let mut message = entry(&opted_in, mid)["message"].clone();
        *message.pointer_mut(at).unwrap() = stored;
        assert_eq!(message, entry(&blocks, mid)["message"], "{mid}");
    }
    // The same payloads are described in a descriptors read, so they're large enough to
    // tell the two modes apart.
    let tool_described = &entry(&described, "msg_tool")["message"];
    for (at, kind) in [
        ("/content/0/text", "reasoning_ref"),
        ("/content/1/state/input", "args_ref"),
        ("/content/1/state/content/2/text", "text_ref"),
        ("/content/2/text", "text_ref"),
    ] {
        assert_eq!(tool_described.pointer(at).unwrap()["type"], kind, "{at}");
    }
    assert_eq!(
        photo["message"]["files"][1],
        json!({"uri": "https://example.com/cat.png", "mime": "image/png"})
    );

    // The inline envelope: the members an inline read serves, and no digests.
    for mid in ["msg_photo", "msg_tool"] {
        let keys = |page: &Value| -> Vec<String> {
            entry(page, mid)
                .as_object()
                .unwrap()
                .keys()
                .cloned()
                .collect()
        };
        assert_eq!(keys(&refs), keys(&inline), "{mid}");
        assert!(entry(&refs, mid).get("digest").is_none());
        assert!(entry(&refs, mid).get("part_digests").is_none());
    }
    assert!(entry(&inline, "msg_photo")["message"]["files"][0]["text"]
        .as_str()
        .unwrap()
        .starts_with("[media not shown: kind=image mime=image/png"));

    let read = runner
        .media_read(
            &owner(),
            &json!({"sha256": photo_ref["sha256"], "offset": 0, "length": bytes.len()}),
        )
        .await
        .unwrap();
    assert_eq!(
        read,
        json!({"size": bytes.len(), "mime": "image/png", "data": PNG})
    );
}

/// Pages and frame limits are an inline read's: a page holds whole messages within its
/// byte cap; a stored photo too large for one frame is served with its ref, as an inline
/// read serves it with its marker, though a blocks read refuses it; and a message whose
/// other payloads don't fit a frame is refused `reply_too_large`, as inline refuses it.
#[tokio::test]
async fn media_refs_page_and_refuse_oversized_messages_as_inline_reads_do() {
    use base64::Engine;
    let (f, runner, session) = opencode2_setup().await;
    let frame = crate::runner::read::FRAME_LIMIT as usize;
    let huge_photo = base64::engine::general_purpose::STANDARD.encode(vec![7_u8; frame]);
    let huge_text = "x".repeat(frame + 1);
    let rows = [
        photo_row("msg_p1", 1400, PNG),
        photo_row("msg_p2", 1401, PNG),
        photo_row("msg_p3", 1402, PNG),
        photo_row("msg_huge_photo", 1403, &huge_photo),
        json!({"info": {"id": "msg_huge_text"}, "id": "msg_huge_text", "type": "user",
            "text": huge_text, "time": {"created": 1404}}),
    ];
    let ordinals = store_rows(&f, &runner, &session, &rows).await;
    let mids = |page: &Value| -> Vec<String> {
        page["messages"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["mid"].as_str().unwrap().to_owned())
            .collect()
    };
    // A one-byte cap still serves one whole message, and the next page starts after it.
    for media in [MediaMode::Inline, MediaMode::MediaRefs] {
        let first = page(&runner, &session, ordinals[0], 10, 1, media)
            .await
            .unwrap();
        assert_eq!(mids(&first), ["msg_p1"], "{media:?}");
        assert_eq!(first["next_from_ordinal"], ordinals[1], "{media:?}");
        let three = page(&runner, &session, ordinals[0], 3, 3 << 20, media)
            .await
            .unwrap();
        assert_eq!(mids(&three), ["msg_p1", "msg_p2", "msg_p3"], "{media:?}");
        assert_eq!(three["next_from_ordinal"], ordinals[3], "{media:?}");
    }

    let photo = page(
        &runner,
        &session,
        ordinals[3],
        1,
        3 << 20,
        MediaMode::MediaRefs,
    )
    .await
    .unwrap();
    assert_eq!(
        entry(&photo, "msg_huge_photo")["message"]["files"][0]["data"]["type"],
        "media_ref"
    );
    page(
        &runner,
        &session,
        ordinals[3],
        1,
        3 << 20,
        MediaMode::Inline,
    )
    .await
    .unwrap();
    let refused = page(
        &runner,
        &session,
        ordinals[3],
        1,
        3 << 20,
        MediaMode::Blocks,
    )
    .await
    .unwrap_err();
    assert_eq!(refused.code, errors::REPLY_TOO_LARGE);

    for media in [MediaMode::Inline, MediaMode::MediaRefs] {
        let refused = page(&runner, &session, ordinals[4], 1, 3 << 20, media)
            .await
            .unwrap_err();
        assert_eq!(refused.code, errors::REPLY_TOO_LARGE, "{media:?}");
        // Read from before it, the page ends with the message before it.
        let before = page(&runner, &session, ordinals[3], 5, 3 << 20, media)
            .await
            .unwrap();
        assert_eq!(mids(&before), ["msg_huge_photo"], "{media:?}");
    }
}

/// A tool-result image stored before the OpenCode 2 codec took a data URL in `uri` as
/// media still gets the inline marker on a plain refs read. Descriptors keep serving
/// the legacy URL as text: a `text_ref` over `PART_INLINE_MAX`, else the URL itself.
#[tokio::test]
async fn media_refs_keep_inline_tool_output_even_without_a_media_record() {
    use crate::runner::descriptor::{Payload, Reference};
    use base64::Engine;
    let (f, runner, session) = opencode2_setup().await;
    let big = base64::engine::general_purpose::STANDARD.encode(vec![9_u8; PART_INLINE_MAX]);
    let rows = [
        tool_image_row("msg_big", 1400, &big),
        tool_image_row("msg_small", 1500, PNG),
    ];
    let ordinals = store_rows(&f, &runner, &session, &rows).await;
    let at = "/content/1/state/content/1/uri";
    // Rewrite each record as the codec wrote it before: the URL is a text payload,
    // forced only when it is over `PART_INLINE_MAX`, and the media index doesn't hold it.
    for (ordinal, message) in ordinals.iter().zip(&rows) {
        f.store
            .with_conn_fenced(|tx| {
                let stored: String = tx.query_row(
                    "SELECT payloads FROM harness_runner_entry_media WHERE session_ref=?1 AND ordinal=?2",
                    rusqlite::params![key(), sql_i64(*ordinal)?],
                    |r| r.get(0),
                )?;
                let url = message.pointer(at).unwrap().as_str().unwrap();
                let payloads: Vec<Payload> = serde_json::from_str::<Vec<Payload>>(&stored)
                    .unwrap()
                    .into_iter()
                    .filter_map(|payload| {
                        if payload.pointer != at {
                            return Some(payload);
                        }
                        assert!(matches!(payload.reference, Reference::MediaRef { .. }));
                        let mut text = crate::runner::descriptor::text(at.into(), None, url);
                        if let Reference::TextRef { head, .. } = &mut text.reference {
                            head.clear();
                        }
                        (url.len() > PART_INLINE_MAX).then_some(text)
                    })
                    .collect();
                tx.execute(
                    "UPDATE harness_runner_entry_media SET payloads=?3 WHERE session_ref=?1 AND ordinal=?2",
                    rusqlite::params![key(), sql_i64(*ordinal)?, serde_json::to_string(&payloads).unwrap()],
                )?;
                tx.execute(
                    "DELETE FROM harness_runner_media WHERE session_ref=?1",
                    [key()],
                )?;
                Ok(())
            })
            .unwrap();
    }
    let refs = page(
        &runner,
        &session,
        ordinals[0],
        10,
        3 << 20,
        MediaMode::MediaRefs,
    )
    .await
    .unwrap();
    let described = page(
        &runner,
        &session,
        ordinals[0],
        10,
        3 << 20,
        MediaMode::Descriptors,
    )
    .await
    .unwrap();
    let inline = page(
        &runner,
        &session,
        ordinals[0],
        10,
        3 << 20,
        MediaMode::Inline,
    )
    .await
    .unwrap();
    let served = |page: &Value, mid: &str| entry(page, mid)["message"].pointer(at).unwrap().clone();
    for mid in ["msg_big", "msg_small"] {
        let output = |page: &Value| {
            entry(page, mid)["message"]["content"][1]["state"]["content"].to_string()
        };
        assert!(
            output(&refs) == output(&inline),
            "{mid}: plain read tool output differed from inline"
        );
    }
    assert_eq!(served(&described, "msg_big")["type"], "text_ref");
    assert_eq!(
        served(&described, "msg_small"),
        json!(format!("data:image/png;base64,{PNG}"))
    );
    // Large text elsewhere still stays as stored.
    assert_eq!(
        entry(&refs, "msg_big")["message"]["content"][2]["text"],
        json!(large('t'))
    );
}

/// OpenCode 2, Claude Code and Pi declare `media_refs`. Every other runner refuses the mode
/// by name before any read work, on `session.read` and on raw `session.history`; OpenCode 2
/// takes it.
#[tokio::test]
async fn media_refs_is_refused_by_name_where_the_group_is_not_declared() {
    use cortexkit_role_llm_runner::capabilities as groups;
    assert!(GROUPS_OPENCODE2.contains(&groups::MEDIA_REFS));
    assert!(GROUPS_CLAUDE_CODE.contains(&groups::MEDIA_REFS));
    assert!(GROUPS_PI.contains(&groups::MEDIA_REFS));
    crate::runner::read::check_media_refs(Some(MediaMode::MediaRefs), GROUPS_CLAUDE_CODE).unwrap();
    crate::runner::read::check_media_refs(Some(MediaMode::MediaRefs), GROUPS_PI).unwrap();
    for (name, declared) in [("the fallback list", GROUPS)] {
        assert!(!declared.contains(&groups::MEDIA_REFS), "{name}");
        let refusal = crate::runner::read::check_media_refs(Some(MediaMode::MediaRefs), declared)
            .unwrap_err();
        assert_eq!(refusal.code, errors::INVALID_PARAMS, "{name}");
        assert_eq!(refusal.detail.unwrap()["field"], "media", "{name}");
        // Other modes are left as they were.
        for media in [None, Some(MediaMode::Inline), Some(MediaMode::Descriptors)] {
            crate::runner::read::check_media_refs(media, declared).unwrap();
        }
    }

    let f = fixture();
    f.call(&owner(), "session.send", send("input", "start"))
        .await
        .unwrap();
    // A session on the fallback list (an OpenCode 1 session) is refused at dispatch.
    let mut fallback = owner();
    fallback.identity.harness = "opencode".into();
    for binding in [fallback] {
        for method in ["session.read", "session.history"] {
            let refusal = f
                .call(&binding, method, json!({"media": "media_refs"}))
                .await
                .unwrap_err();
            assert_eq!(refusal.code, errors::INVALID_PARAMS, "{method}");
            assert_eq!(refusal.detail.unwrap()["field"], "media", "{method}");
        }
    }
    for method in ["session.read", "session.history"] {
        f.call(&owner(), method, json!({"media": "media_refs"}))
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn tool_media_refs_is_admitted_only_by_declaring_session_read_runners() {
    let f = fixture();
    for harness in [
        crate::runner::host::OPENCODE2,
        crate::runner::host::PI,
        crate::runner::host::CLAUDE_CODE,
        "opencode",
    ] {
        let enabled = harness != "opencode";
        assert_eq!(
            declared_host_groups(harness).contains(&groups::TOOL_MEDIA_REFS),
            enabled,
            "{harness}"
        );
        let mut binding = owner();
        binding.identity.harness = harness.into();
        let opts = json!({"media": "media_refs", "tool_media": "refs"});
        let read = f.call(&binding, "session.read", opts.clone()).await;
        if enabled {
            assert_eq!(read.unwrap()["messages"], json!([]), "{harness}");
        } else {
            check_tool_media_refusal(read.unwrap_err());
        }
        for bad in [
            json!({"tool_media": "refs"}),
            json!({"media": "inline", "tool_media": "refs"}),
            json!({"media": "blocks", "tool_media": "refs"}),
            json!({"media": "descriptors", "tool_media": "refs"}),
            json!({"media": "media_refs", "tool_media": "inline"}),
            json!({"media": "media_refs", "tool_media": null}),
            json!({"media": "media_refs", "tool_media": 1}),
        ] {
            check_tool_media_refusal(f.call(&binding, "session.read", bad).await.unwrap_err());
        }
        check_tool_media_refusal(f.call(&binding, "session.history", opts).await.unwrap_err());
    }
}

fn check_tool_media_refusal(refusal: Refusal) {
    assert_eq!(refusal.code, errors::INVALID_PARAMS);
    assert_eq!(refusal.detail.unwrap()["field"], "tool_media");
}

fn check_tool_media_projection(harness: &str, stored: Value, at: &str, payload: &str) {
    use crate::runner::store::entry_codec;

    let codec = entry_codec::for_harness(harness).unwrap();
    let (described, _, _) = codec.describe(&stored, false).unwrap();
    let sha256 = sha256_hex(&crate::runner::descriptor::base64_bytes(PNG).unwrap());
    let bytes = 68;
    let payload_at = format!("{at}/1/{payload}");
    let rendered =
        |forced: &[_]| crate::runner::attachments::media_refs(&stored, harness, forced).unwrap();
    let mut indexed = rendered(&described.forced);
    let old_reply = indexed.clone();
    codec.omit_unindexed_tool_media(&stored, &mut indexed);
    assert_eq!(indexed, old_reply);
    assert_eq!(
        indexed.pointer(&payload_at).unwrap(),
        &media_ref(&sha256, bytes)
    );

    // Simulate a tool result recorded before its media was indexed. A read must not
    // advertise a reference for bytes that session.media_read cannot look up.
    let forced: Vec<_> = described
        .forced
        .into_iter()
        .filter(|p| p.pointer != payload_at)
        .collect();
    let mut unindexed = rendered(&forced);
    assert_eq!(unindexed, stored);
    codec.omit_unindexed_tool_media(&stored, &mut unindexed);
    assert_eq!(
        unindexed.pointer(at).unwrap(),
        &json!([
            {"type":"text", "text":"before"},
            {"type":"text", "text":format!("[media not shown: kind=image mime=image/png bytes={bytes} sha256={} reason=not_requested]", &sha256[..12])},
            {"type":"text", "text":"after"},
        ])
    );
}

#[test]
fn tool_media_refs_opencode2_uses_the_tool_file_uri() {
    check_tool_media_projection(
        crate::runner::host::OPENCODE2,
        json!({"id":"row", "type":"assistant", "content":[
            {"type":"tool", "id":"call", "name":"read", "state":{"status":"completed", "content":[
                {"type":"text", "text":"before"},
                {"type":"file", "mime":"image/png", "uri":format!("data:image/png;base64,{PNG}")},
                {"type":"text", "text":"after"}
            ]}}
        ]}),
        "/content/0/state/content",
        "uri",
    );
}

#[test]
fn tool_media_refs_pi_uses_the_tool_result_image_data() {
    check_tool_media_projection(
        crate::runner::host::PI,
        json!({"id":"row", "type":"message", "message":{
            "role":"toolResult", "toolCallId":"call", "toolName":"read", "content":[
                {"type":"text", "text":"before"},
                {"type":"image", "mimeType":"image/png", "data":PNG},
                {"type":"text", "text":"after"}
            ]
        }}),
        "/message/content",
        "data",
    );
}

#[test]
fn tool_media_refs_claude_code_uses_the_tool_result_source_data() {
    check_tool_media_projection(
        crate::runner::host::CLAUDE_CODE,
        json!({"role":"user", "content":[
            {"type":"tool_result", "tool_use_id":"call", "content":[
                {"type":"text", "text":"before"},
                {"type":"image", "source":{"type":"base64", "media_type":"image/png", "data":PNG}},
                {"type":"text", "text":"after"}
            ]}
        ]}),
        "/content/0/content",
        "source/data",
    );
}

/// Hand `rows` to the runner as the OpenCode 2 driver does after it reads the server:
/// they are stored, and the replies' reference work is done.
async fn ingest(runner: &Arc<Runner>, session: &SessionRecord, rows: Vec<Value>) {
    let read_at = runner.dispatch_mark();
    crate::opencode2::driver::ingest(
        runner,
        &key(),
        &session.lineage,
        rows,
        read_at,
        None,
        |_, _| Ok(()),
    )
    .await
    .unwrap();
}
