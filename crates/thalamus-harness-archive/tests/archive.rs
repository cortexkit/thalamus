mod common;

use std::fs;
use std::path::{Path, PathBuf};

use broca_protocol::content::{ContentBlock, Role as BrocaRole};
use broca_session_store::{backend::LocalBackend, head::SessionTriple, session::Session};
use common::*;
use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, OutputFormat, Part, PartBody, Seal, ToolInput, ToolPart,
    ToolStatus,
};
use cortexkit_role_compaction::read::Role;
use serde_json::json;
use sha2::{Digest, Sha256};
use thalamus_harness_archive::{
    normalize, ArchiveError, DeploymentKey, Medium, MediumBytes, Numbered, Reader,
};

/// The number of the message whose part has the number `tag`.
async fn numbered(reader: &Reader, tag: u64) -> Option<u64> {
    match reader.row_by_tag(tag).await.unwrap() {
        Numbered::Row(row) => Some(row.closed.entry.ordinal),
        Numbered::Nothing => None,
        Numbered::Unknown => panic!("the numbers of this chat are known"),
    }
}

#[test]
fn normalization_counts_inline_blocks_and_rekeys_display_parts() {
    let mut message = row(
        9,
        6,
        Role::Assistant,
        vec![
            tool("id", "value", 7),
            Part::new(
                "host-text",
                PartBody::Text {
                    text: "host words".into(),
                },
            )
            .with_tag(8),
        ],
    );
    message.results_inline = true;
    message
        .entry
        .host_parts
        .push(cortexkit_role_compaction::read::HostPart::new("host-text"));
    message.facts.insert(
        "part_orders".into(),
        json!([{"part": "tool-7", "order": 12}, {"part": "host-text", "order": 16}]),
    );
    message
        .facts
        .insert("part_keys".into(), json!(["tool-7", "host-text"]));
    let normalized = normalize(message).unwrap();
    assert_eq!(
        normalized
            .entry
            .parts
            .iter()
            .map(|part| (part.id.as_str(), part.tag))
            .collect::<Vec<_>>(),
        [("0", Some(7)), ("2", Some(8))]
    );
    assert_eq!(normalized.entry.host_parts[0].part, "2");
    assert_eq!(
        normalized.facts["part_orders"],
        json!([{"part":"0", "order":12}, {"part":"2", "order":16}])
    );
    assert_eq!(normalized.facts["part_keys"], json!(["0", "2"]));
    assert_eq!(normalize(normalized.clone()).unwrap(), normalized);
}

#[tokio::test]
async fn separated_results_keep_their_rows_order_and_repeated_call_id() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store.create_part(name("turns"), 1, 0).await.unwrap();
    let mut assistant = row(
        1,
        0,
        Role::Assistant,
        vec![tool("repeat", "first", 1), tool("other", "second", 2)],
    );
    call_facts(
        &mut assistant,
        &[("repeat", "invoke-a"), ("other", "invoke-b")],
    );
    let mut repeated = row(4, 2, Role::Assistant, vec![tool("repeat", "third", 3)]);
    call_facts(&mut repeated, &[("repeat", "invoke-c")]);
    let rows = vec![
        assistant,
        result(2, 2, 1, "other"),
        result(3, 2, 1, "repeat"),
        repeated,
        result(5, 3, 4, "repeat"),
    ];
    writer.begin_step(manifest(&rows)).unwrap();
    writer.append_page(rows[..3].to_vec()).await.unwrap();
    writer.append_page(rows[3..].to_vec()).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    let backend = LocalBackend::new(dir.path());
    let address = backend.stored_sessions().unwrap().pop().unwrap();
    let native = Session::view(
        &backend,
        address,
        &SessionTriple {
            project_root: "/imaginary".into(),
            harness: "pretend-host".into(),
            session: "turns".into(),
        },
        &DeploymentKey::new(1, &KEY),
    )
    .await
    .unwrap();
    let entries = native.entries(1, 5).await.unwrap();
    for (index, id) in [(1, "other"), (2, "repeat"), (4, "repeat")] {
        assert_eq!(entries[index].message.role, BrocaRole::Tool);
        assert!(
            matches!(entries[index].message.content.as_slice(), [ContentBlock::ToolResult(result)] if result.tool_call_id.0 == id)
        );
    }
    let reader = store.open_reader(&part).await.unwrap();
    let expected = rows
        .into_iter()
        .map(|row| normalize(row).unwrap())
        .collect::<Vec<_>>();
    assert_eq!(reader.page(1, 10).await.unwrap(), expected);
    assert_eq!(reader.page(3, 1).await.unwrap(), expected[2..3]);
    for medium in expected.iter().flat_map(|message| &message.media) {
        let found = reader.medium(&medium.bytes.sha256()).await.unwrap();
        assert_eq!(MediumBytes::from(found.unwrap().bytes), medium.bytes);
    }
    assert!(reader.medium(&"0".repeat(64)).await.unwrap().is_none());
    assert_eq!(
        reader
            .row_by_call_key("pretend-carrier", "invoke-a")
            .await
            .unwrap()
            .unwrap()
            .closed,
        without_bytes(&expected[0])
    );
    assert_eq!(
        reader
            .row_by_call_key("pretend-carrier", "invoke-c")
            .await
            .unwrap()
            .unwrap()
            .closed,
        without_bytes(&expected[3])
    );
    assert!(reader
        .row_by_call_key("wrong-carrier", "invoke-a")
        .await
        .unwrap()
        .is_none());
    // Each page stores the ids of the messages written so far.
    assert_eq!(
        snapshot(&dir.path().join("objects"))
            .keys()
            .filter(|file| file
                .file_name()
                .unwrap()
                .to_string_lossy()
                .ends_with("-imported-ids"))
            .count(),
        2
    );
}

#[tokio::test]
async fn a_crash_inside_a_page_does_not_publish_it_and_resume_reuses_the_manifest() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let name = name("crash");
    let mut writer = store.create_part(name.clone(), 1, 0).await.unwrap();
    let (a, b) = (text(1, 1), text(2, 2));
    let ids = manifest(&[a.clone(), b.clone()]);
    writer.begin_step(ids.clone()).unwrap();
    writer.append_page(vec![a.clone()]).await.unwrap();
    drop(writer);
    // The writer vanished between two complete pages. The next one must not prepare a new
    // map or replay the first page; it resumes at the second message.
    let mut writer = store.reopen_writer(name.clone()).await.unwrap();
    assert_eq!(writer.next_ordinal(), 2);
    writer.begin_step(ids.clone()).unwrap();
    let log = only_open_log(dir.path());
    let before = fs::metadata(&log).unwrap().len();
    writer.append_page(vec![b.clone()]).await.unwrap();
    drop(writer);
    // Keep an incomplete second frame, as if the process died partway through its write.
    fs::OpenOptions::new()
        .write(true)
        .open(log)
        .unwrap()
        .set_len(before + 1)
        .unwrap();
    let mut writer = store.reopen_writer(name.clone()).await.unwrap();
    assert_eq!(writer.next_ordinal(), 2);
    assert!(matches!(
        writer.begin_step(vec!["letter-1".into(), "wrong-id".into()]),
        Err(ArchiveError::Unsupported { .. })
    ));
    writer.begin_step(ids).unwrap();
    writer.append_page(vec![b.clone()]).await.unwrap();
    drop(writer);
    // A second interruption, after all appends but before the seal, leaves both pages available
    // to the next writer. Neither reopening adds a transcript message of its own.
    let mut writer = store.reopen_writer(name).await.unwrap();
    assert_eq!(writer.next_ordinal(), 3);
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    let reader = store.open_reader(&part).await.unwrap();
    assert_eq!(
        reader.page(1, 3).await.unwrap(),
        [normalize(a).unwrap(), normalize(b).unwrap()]
    );
}

#[tokio::test]
async fn second_seal_keeps_old_ids_and_reading_does_not_change_any_file() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let name = name("second");
    let mut writer = store.create_part(name.clone(), 1, 0).await.unwrap();
    let a = text(1, 1);
    writer
        .begin_step(manifest(std::slice::from_ref(&a)))
        .unwrap();
    writer.append_page(vec![a.clone()]).await.unwrap();
    let first = writer.seal(5_000).await.unwrap();
    assert!(matches!(
        store.reopen_writer(name.clone()).await,
        Err(ArchiveError::Fenced)
    ));
    let b = row(2, 1, Role::User, Vec::new());
    let c = text(3, 8);
    writer
        .begin_step(manifest(&[b.clone(), c.clone()]))
        .unwrap();
    writer
        .append_page(vec![b.clone(), c.clone()])
        .await
        .unwrap();
    let pinned = store.open_reader(&first).await.unwrap();
    assert_eq!(
        pinned.page(1, 5).await.unwrap(),
        [normalize(a.clone()).unwrap()]
    );
    drop(pinned);
    let second = writer.seal(6_000).await.unwrap();
    drop(writer);
    let before = snapshot(dir.path());
    let reader = store.open_reader(&second).await.unwrap();
    assert_eq!(
        reader.row_by_id("letter-1").await.unwrap().unwrap().closed,
        without_bytes(&normalize(a).unwrap())
    );
    assert_eq!(
        reader.row_by_id("letter-3").await.unwrap().unwrap().closed,
        without_bytes(&normalize(c).unwrap())
    );
    assert_eq!(reader.page(2, 1).await.unwrap(), [normalize(b).unwrap()]);
    assert_eq!(numbered(&reader, 7).await, None);
    assert_eq!(numbered(&reader, 8).await, Some(3));
    drop(reader);
    assert_eq!(before, snapshot(dir.path()));
}

#[tokio::test]
async fn a_reference_to_another_session_is_refused() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store.create_part(name("only"), 1, 0).await.unwrap();
    writer.begin_step(vec!["letter-1".into()]).unwrap();
    writer.append_page(vec![text(1, 1)]).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    let mut writer = store.create_part(name("another"), 1, 0).await.unwrap();
    writer.begin_step(vec!["letter-1".into()]).unwrap();
    writer.append_page(vec![text(1, 1)]).await.unwrap();
    let another = writer.seal(5_000).await.unwrap();
    drop(writer);
    let mut other = part.clone();
    other.incarnation = another.incarnation;
    let refused = store.open_reader(&other).await.err().unwrap();
    assert_eq!(refused.reason(), "mismatch");
}

#[test]
fn reads_and_writes_need_no_tokio_runtime() {
    use std::future::Future;
    use std::task::{Context, Poll, Waker};

    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut test = std::pin::pin!(async {
        let mut writer = store.create_part(name("blocking"), 1, 0).await.unwrap();
        let reason = Part::new(
            "reasoning",
            PartBody::Reasoning {
                text: Some("look in the catalog".into()),
                text_bytes: Some(19),
            },
        )
        .with_seal(Seal::Signed);
        let tool = ToolPart::new("one", "catalog", json!({}), ToolStatus::Completed)
            .with_output(r#"{"answer":7}"#)
            .with_output_bytes(12)
            .with_output_format(OutputFormat::Json);
        let rows = vec![
            row(
                1,
                0,
                Role::Assistant,
                vec![
                    reason,
                    Part::new("invoke", PartBody::Tool(tool)).with_tag(1),
                ],
            ),
            result(2, 1, 1, "one"),
        ];
        writer.begin_step(manifest(&rows)).unwrap();
        writer.append_page(rows.clone()).await.unwrap();
        let part = writer.seal(5_000).await.unwrap();
        drop(writer);
        let reader = store.open_reader(&part).await.unwrap();
        let page = reader.page(1, 2).await.unwrap();
        assert_eq!(
            page,
            rows.into_iter()
                .map(|message| normalize(message).unwrap())
                .collect::<Vec<_>>()
        );
        assert_eq!(page[0].entry.parts[0].seal, Seal::None);
    });
    assert!(matches!(
        test.as_mut().poll(&mut Context::from_waker(Waker::noop())),
        Poll::Ready(())
    ));
}

#[tokio::test]
async fn preflight_refuses_a_fact_without_a_stored_form_before_any_write() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store
        .create_part(name("file-preflight"), 1, 0)
        .await
        .unwrap();
    let mut file = FileMedia::inline("application/octet-stream", Some(3));
    file.name = Some("treasured.txt".into());
    // The name is stored. The playing time of a file has no place.
    file.duration_ms = Some(4_000);
    let mut input = row(
        1,
        0,
        Role::User,
        vec![Part::new("file", PartBody::File(file))],
    );
    input.media.push(Medium {
        part: "file".into(),
        attachment: None,
        mime: "application/octet-stream".into(),
        bytes: b"yes".to_vec().into(),
    });
    writer
        .begin_step(manifest(std::slice::from_ref(&input)))
        .unwrap();
    let before = snapshot(dir.path());
    assert!(matches!(
        writer.append_page(vec![input.clone()]).await,
        Err(ArchiveError::Unsupported { ordinal: 1, .. })
    ));
    assert_eq!(writer.next_ordinal(), 1);
    assert_eq!(before, snapshot(dir.path()));
    let PartBody::File(file) = &mut input.entry.parts[0].body else {
        panic!("the only part is a file");
    };
    file.duration_ms = None;
    writer.append_page(vec![input.clone()]).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    let read = store.open_reader(&part).await.unwrap().page(1, 1).await;
    let read = read.unwrap();
    let PartBody::File(file) = &read[0].entry.parts[0].body else {
        panic!("the only part is a file");
    };
    assert_eq!(file.name.as_deref(), Some("treasured.txt"));
    assert_eq!(read, [normalize(input).unwrap()]);
}

#[tokio::test]
async fn preflight_does_not_silently_change_tool_input_spelling() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store
        .create_part(name("input-spelling"), 1, 0)
        .await
        .unwrap();
    let tool = ToolPart::new(
        "one",
        "catalog",
        ToolInput::from_text(r#"{ "item": 7 }"#).unwrap(),
        ToolStatus::Completed,
    )
    .with_output("found")
    .with_output_bytes(5);
    let rows = vec![
        row(
            1,
            0,
            Role::Assistant,
            vec![Part::new("call", PartBody::Tool(tool)).with_tag(1)],
        ),
        result(2, 1, 1, "one"),
    ];
    writer.begin_step(manifest(&rows)).unwrap();
    assert!(
        matches!(writer.append_page(rows).await, Err(ArchiveError::Unsupported { ordinal: 1, reason }) if reason.contains("spelling"))
    );
    assert_eq!(writer.next_ordinal(), 1);
}

#[tokio::test]
async fn speaker_notice_and_send_facts_survive_a_seal() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store.create_part(name("notices"), 1, 0).await.unwrap();
    let mut source = text(1, 1);
    let speaker = json!({"agent_id": "example-speaker", "name": "Example Speaker"});
    source.entry.speaks_for = Some(serde_json::from_value(speaker.clone()).unwrap());
    source.entry.notice = Some(
        serde_json::from_value(
            json!({"sender": "example-sender", "template": "remind", "keep": true}),
        )
        .unwrap(),
    );
    source.facts = json!({
        "sender": "example-sender", "notice": true, "keep": true, "speaks_for": speaker,
        "created_at": 401, "send_id": "example-send", "client_message_id": "example-client"
    })
    .as_object()
    .unwrap()
    .clone();
    writer
        .begin_step(manifest(std::slice::from_ref(&source)))
        .unwrap();
    writer.append_page(vec![source.clone()]).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    let reader = store.open_reader(&part).await.unwrap();
    assert_eq!(
        reader.page(1, 1).await.unwrap(),
        [normalize(source).unwrap()]
    );
}

#[tokio::test]
async fn a_part_can_start_at_a_later_message() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    // Nothing comes before message 1, so nothing there has a number, and there is no message 0.
    for (first, tag_before) in [(1, 4), (0, 0)] {
        let refused = store.create_part(name("wrong"), first, tag_before).await;
        assert!(matches!(refused, Err(ArchiveError::Unsupported { .. })));
    }
    let mut writer = store.create_part(name("later"), 17, 30).await.unwrap();
    assert_eq!((writer.next_ordinal(), writer.last()), (17, None));
    writer.begin_step(vec!["letter-17".into()]).unwrap();
    // The chat gave number 30 already.
    let backwards = writer.append_page(vec![text(17, 30)]).await.unwrap_err();
    assert!(matches!(
        backwards,
        ArchiveError::Unsupported { ordinal: 17, reason } if reason.contains("goes backwards")
    ));
    writer.append_page(vec![text(17, 31)]).await.unwrap();
    writer.seal(5_000).await.unwrap();
    drop(writer);
    let mut writer = store.reopen_writer(name("later")).await.unwrap();
    assert_eq!(writer.next_ordinal(), 18);
    writer.begin_step(vec!["letter-18".into()]).unwrap();
    writer.append_page(vec![text(18, 40)]).await.unwrap();
    let part = writer.seal(6_000).await.unwrap();
    drop(writer);
    assert_eq!(
        (
            part.first,
            part.through.ordinal,
            part.through.tag_checkpoint
        ),
        (17, 18, 40)
    );
    let reader = store.open_reader(&part).await.unwrap();
    assert_eq!(
        reader.page(1, 10).await.unwrap(),
        [
            normalize(text(17, 31)).unwrap(),
            normalize(text(18, 40)).unwrap()
        ]
    );
    for (tag, ordinal) in [(30, None), (31, Some(17)), (35, None), (40, Some(18))] {
        assert_eq!(numbered(&reader, tag).await, ordinal, "{tag}");
    }
}

/// OpenCode stores a result right after its call, Claude Code beside a person's words, and a
/// harness can leave a call without a result.
#[tokio::test]
async fn results_come_back_from_wherever_the_harness_stored_them() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut inline = row(1, 0, Role::Assistant, vec![tool("first", "value", 1)]);
    inline.results_inline = true;
    let caller = row(2, 1, Role::Assistant, vec![tool("second", "value", 2)]);
    let mut mixed = result(3, 2, 2, "second");
    let words = PartBody::Text {
        text: "and one more thing".into(),
    };
    mixed.entry.parts = vec![Part::new("alongside", words).with_tag(3)];
    let stopped = ToolPart::new("third", "catalog", json!({}), ToolStatus::Error);
    let stopped = Part::new("stopped", PartBody::Tool(stopped)).with_tag(4);
    let mut stopped = row(4, 3, Role::Assistant, vec![stopped]);
    stopped.facts.insert(
        "tool_times".into(),
        json!([{"tool_call_id": "third", "unanswered": "cancelled"}]),
    );
    let messages = vec![inline, caller, mixed, stopped];
    let mut writer = store.create_part(name("formats"), 1, 0).await.unwrap();
    writer.begin_step(manifest(&messages)).unwrap();
    writer.append_page(messages.clone()).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    let expected: Vec<_> = messages
        .into_iter()
        .map(|m| normalize(m).unwrap())
        .collect();
    let reader = store.open_reader(&part).await.unwrap();
    assert_eq!(reader.page(1, 4).await.unwrap(), expected);
    // Each page has a call's result, also where the result stands on the next one.
    for (at, message) in expected.iter().enumerate() {
        let page = reader.page(at as u64 + 1, 1).await.unwrap();
        assert_eq!(page, std::slice::from_ref(message));
    }
}

/// A message is sealed also when nobody has the bytes of its picture any more. It reads back with
/// the same words about the picture, and the part goes on growing.
#[tokio::test]
async fn a_picture_without_its_bytes_reads_back_as_gone() {
    let shown = |ordinal: u64, bytes: MediumBytes| {
        let file = FileMedia::inline("image/gif", None);
        let parts = vec![Part::new("picture", PartBody::File(file))];
        let mut message = row(ordinal, 0, Role::User, parts);
        message.media.push(Medium {
            part: "picture".into(),
            attachment: None,
            mime: "image/gif".into(),
            bytes,
        });
        message
    };
    let sha256 = "ab".repeat(32);
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let first = shown(1, MediumBytes::gone(sha256.as_str(), 43));
    let mut writer = store.create_part(name("gone"), 1, 0).await.unwrap();
    writer.begin_step(vec![first.entry.mid.clone()]).unwrap();
    writer.append_page(vec![first]).await.unwrap();
    writer.seal(5_000).await.unwrap();
    drop(writer);
    let second = row(
        2,
        0,
        Role::User,
        vec![Part::new(
            "words",
            PartBody::Text {
                text: "and later words".into(),
            },
        )],
    );
    let mut writer = store.open_writer(name("gone"), 1, 0).await.unwrap();
    writer.begin_step(vec![second.entry.mid.clone()]).unwrap();
    writer.append_page(vec![second]).await.unwrap();
    let part = writer.seal(5_001).await.unwrap();
    drop(writer);
    let reader = store.open_reader(&part).await.unwrap();
    let read = reader.page(1, 2).await.unwrap();
    assert_eq!(read.len(), 2);
    let medium = &read[0].media[0].bytes;
    assert!(medium.is_gone());
    assert_eq!((medium.sha256(), medium.size()), (sha256.clone(), 43));
    assert!(reader.medium(&sha256).await.unwrap().is_none());
}

#[tokio::test]
async fn one_picture_in_a_file_and_a_result_round_trips() {
    // One-pixel GIF, made for this test.
    let bytes = b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff\x21\xf9\x04\x00\x00\x00\x00\x00\x2c\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02\x44\x01\x00\x3b".to_vec();
    let file = FileMedia::inline("image/gif", None);
    let mut picture = row(
        1,
        0,
        Role::User,
        vec![Part::new("picture", PartBody::File(file.clone()))],
    );
    picture.media.push(Medium {
        part: "picture".into(),
        attachment: None,
        mime: "image/gif".into(),
        bytes: bytes.clone().into(),
    });
    let attached = ToolPart::new("picture-call", "draw", json!({}), ToolStatus::Completed)
        .with_output("shown")
        .with_output_bytes(5)
        .with_attachments(vec![Attachment::new(
            "picture-result",
            AttachmentItem::File(file),
        )]);
    let mut assistant = row(
        2,
        0,
        Role::Assistant,
        vec![Part::new("tool", PartBody::Tool(attached)).with_tag(1)],
    );
    assistant.media.push(Medium {
        part: "tool".into(),
        attachment: Some("picture-result".into()),
        mime: "image/gif".into(),
        bytes: bytes.clone().into(),
    });
    let rows = vec![picture, assistant, result(3, 1, 2, "picture-call")];
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store.create_part(name("pictures"), 1, 0).await.unwrap();
    writer.begin_step(manifest(&rows)).unwrap();
    writer.append_page(rows.clone()).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    drop(writer);
    let reader = store.open_reader(&part).await.unwrap();
    assert_eq!(
        reader.page(1, 3).await.unwrap(),
        rows.into_iter()
            .map(|row| normalize(row).unwrap())
            .collect::<Vec<_>>()
    );
    // The same picture again, after the message that brought it was sealed. The library doesn't
    // search sealed messages for its bytes, so the writer has to bring them once more.
    let mut again = row(
        4,
        1,
        Role::User,
        vec![Part::new(
            "picture",
            PartBody::File(FileMedia::inline("image/gif", None)),
        )],
    );
    again.media.push(Medium {
        part: "picture".into(),
        attachment: None,
        mime: "image/gif".into(),
        bytes: bytes.clone().into(),
    });
    let mut writer = store.open_writer(name("pictures"), 1, 0).await.unwrap();
    writer.begin_step(vec![again.entry.mid.clone()]).unwrap();
    writer.append_page(vec![again.clone()]).await.unwrap();
    let longer = writer.seal(5_001).await.unwrap();
    drop(writer);
    let later = store.open_reader(&longer).await.unwrap();
    assert_eq!(later.page(4, 1).await.unwrap(), [normalize(again).unwrap()]);

    let digest = Sha256::digest(&bytes).into_iter();
    let digest = digest.map(|byte| format!("{byte:02x}"));
    let found = reader.medium(&digest.collect::<String>()).await.unwrap();
    let found = found.unwrap();
    assert_eq!((found.ordinal, found.bytes), (1, bytes));
    assert_eq!(
        snapshot(&dir.path().join("objects"))
            .keys()
            .filter(|file| file
                .file_name()
                .unwrap()
                .to_string_lossy()
                .contains("-media-"))
            .count(),
        2,
        "one for each step that shows it"
    );
}

fn only_open_log(root: &Path) -> PathBuf {
    let logs = root.join("logs");
    let files = snapshot(&logs);
    assert_eq!(files.len(), 1);
    logs.join(files.keys().next().unwrap())
}

#[tokio::test]
async fn an_earlier_reference_hides_what_the_files_hold_after_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store.create_part(name("ahead"), 1, 0).await.unwrap();
    let mut later = row(3, 2, Role::Assistant, vec![tool("late", "later", 3)]);
    call_facts(&mut later, &[("late", "invoke-late")]);
    let rows = [text(1, 1), text(2, 2), later, result(4, 3, 3, "late")];
    let mut parts = Vec::new();
    for step in [&rows[..2], &rows[2..]] {
        writer.begin_step(manifest(step)).unwrap();
        writer.append_page(step.to_vec()).await.unwrap();
        parts.push(writer.seal(5_000).await.unwrap());
    }
    drop(writer);
    let [named, whole] = parts.as_slice() else {
        panic!("two steps");
    };
    let reader = store.open_reader(named).await.unwrap();
    assert_eq!(
        reader.page(1, 10).await.unwrap(),
        [
            normalize(rows[0].clone()).unwrap(),
            normalize(rows[1].clone()).unwrap()
        ]
    );
    let key = ("pretend-carrier", "invoke-late");
    assert!(reader.row_by_id("letter-3").await.unwrap().is_none());
    assert_eq!(numbered(&reader, 3).await, None);
    let found = reader.row_by_call_key(key.0, key.1).await.unwrap();
    assert!(found.is_none());
    // The later reference finds them, and still reaches the earlier end.
    let reader = store.open_reader(whole).await.unwrap();
    assert!(reader.row_by_id("letter-3").await.unwrap().is_some());
    assert_eq!(numbered(&reader, 3).await, Some(3));
    let found = reader.row_by_call_key(key.0, key.1).await.unwrap();
    assert!(found.is_some());
    assert!(reader.reaches(&named.through).await.unwrap());

    for (mid, tag) in [("letter-2", 1), ("letter-1", 2)] {
        let mut wrong = named.clone();
        wrong.through.mid = mid.into();
        wrong.through.tag_checkpoint = tag;
        assert!(!reader.reaches(&wrong.through).await.unwrap());
        let refused = store.open_reader(&wrong).await.err().unwrap();
        assert_eq!(refused.reason(), "mismatch");
    }
}

#[tokio::test]
async fn a_call_key_is_refused_when_an_earlier_page_has_it() {
    let dir = tempfile::tempdir().unwrap();
    let store = store(dir.path());
    let mut writer = store.create_part(name("keys"), 1, 0).await.unwrap();
    let turn = |first: u64, tag: u64| {
        let mut call = row(
            first,
            tag - 1,
            Role::Assistant,
            vec![tool("call", "out", tag)],
        );
        call_facts(&mut call, &[("call", "one-key")]);
        vec![call, result(first + 1, tag, first, "call")]
    };
    let (first, second) = (turn(1, 1), turn(3, 2));
    let ids = manifest(&[first.clone(), second.clone()].concat());
    writer.begin_step(ids.clone()).unwrap();
    writer.append_page(first).await.unwrap();
    assert!(matches!(
        writer.append_page(second.clone()).await,
        Err(ArchiveError::Unsupported { ordinal: 3, .. })
    ));
    // Also when the first page was written before a stop.
    drop(writer);
    let mut writer = store.reopen_writer(name("keys")).await.unwrap();
    writer.begin_step(ids).unwrap();
    assert!(matches!(
        writer.append_page(second).await,
        Err(ArchiveError::Unsupported { ordinal: 3, .. })
    ));
}
