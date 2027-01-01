//! Parts as another process opens them: this module's and Model Runner's, and what is refused.

mod common;

use std::fs;
use std::path::Path;
use std::sync::Arc;
use std::time::SystemTime;

use base64::{engine::general_purpose::STANDARD, Engine as _};
use broca_neutral::{convert, Options, Results, Signatures, Unstored};
use broca_protocol::caller::RunFinishReason;
use broca_protocol::content::{ContentBlock, Message, Role as StoredRole};
use broca_protocol::ids::{MessageId, ToolCallId};
use broca_protocol::request::ModelHandle;
use broca_session_store::backend::{LocalBackend, SessionAddr};
use broca_session_store::codec::Digest as Digested;
use broca_session_store::head::SessionTriple;
use broca_session_store::record::{
    Assistant, BatchStart, CallFacts, CallOutcome, EntryFacts, ImportReceipt, Input, Placement,
    Record, RunEnd, RunStart, SetupStub, StepStart, ToolIntent, ToolOutcome, ToolReply, TurnFacts,
};
use broca_session_store::session::{Carry, NewInputMedia, NewMedia, Session};
use common::*;
use cortexkit_compaction_view::PLAN_VERSION;
use cortexkit_role_compaction::part::{
    Attachment, AttachmentItem, FileMedia, PartBody, ToolStatus,
};
use cortexkit_role_compaction::read::Role;
use cortexkit_role_llm_runner::read::MediaMode;
use cortexkit_role_llm_runner::sealed::{check_parts, PartRef, SealedPart, SealedThrough};
use serde_json::json;
use sha2::{Digest, Sha256};
use thalamus_harness_archive::{
    display_row, no_keys, normalize, open_part, part_folders, part_formats, read_row,
    readable_formats, written_formats, ClosedMessage, DeploymentKey, Medium, Numbered, Reader,
    Store, HARNESSES, MODEL_RUNNER,
};

/// One-pixel GIF, made for these tests.
const GIF: &[u8] = b"GIF89a\x01\x00\x01\x00\x80\x00\x00\x00\x00\x00\xff\xff\xff\x21\xf9\x04\x00\x00\x00\x00\x00\x2c\x00\x00\x00\x00\x01\x00\x01\x00\x00\x02\x02\x44\x01\x00\x3b";

fn key() -> DeploymentKey {
    DeploymentKey::new(1, &KEY)
}

fn sha256(bytes: &[u8]) -> String {
    let digest = Sha256::digest(bytes);
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

/// A chat whose first turn has a photo in a tool's result, and many messages after it.
fn long_chat() -> Vec<ClosedMessage> {
    let photo = Attachment::new(
        "shot",
        AttachmentItem::File(FileMedia::inline("image/gif", None)),
    );
    let mut called = tool("look", "the old result", 1);
    let PartBody::Tool(body) = &mut called.body else {
        unreachable!()
    };
    body.set_attachments(vec![photo]);
    let mut caller = row(1, 0, Role::Assistant, vec![called]);
    caller.media.push(Medium {
        part: "tool-1".into(),
        attachment: Some("shot".into()),
        mime: "image/gif".into(),
        bytes: GIF.to_vec().into(),
    });
    call_facts(&mut caller, &[("look", "old-key")]);
    let mut chat = vec![caller, result(2, 1, 1, "look")];
    chat.extend((3..=600).map(|at| text(at, at - 1)));
    chat
}

/// Seal `chat` in the closed history of the module whose data folder is `data`.
async fn seal(data: &Path, chat: &[ClosedMessage]) -> SealedPart {
    let folder = part_folders(data, HARNESSES).remove(0);
    let mut writer = Store::open(folder, key())
        .create_part(name("part"), 1, 0)
        .await
        .unwrap();
    writer.begin_step(manifest(chat)).unwrap();
    writer.append_page(chat.to_vec()).await.unwrap();
    writer.seal(5_000).await.unwrap()
}

#[tokio::test]
async fn an_old_photo_and_an_old_result_are_found_by_digest_and_call_key() {
    let home = tempfile::tempdir().unwrap();
    let data = home.path().join(HARNESSES);
    let part = seal(&data, &long_chat()).await;
    check_parts(std::slice::from_ref(&part)).unwrap();
    let text = serde_json::to_string(&part).unwrap();
    assert!(!text.contains("closed-history") && !text.contains("imaginary"));
    let reader = open_part(&data, &key(), &part).await.unwrap();
    let photo = reader.medium(&sha256(GIF)).await.unwrap().unwrap();
    assert_eq!((photo.ordinal, photo.mime.as_str()), (2, "image/gif"));
    assert_eq!(photo.bytes, GIF);
    let found = reader.row_by_call_key("pretend-carrier", "old-key").await;
    let entry = found.unwrap().unwrap().closed.entry;
    let PartBody::Tool(called) = &entry.parts[0].body else {
        panic!("the call is the message's only part");
    };
    assert_eq!(called.output.as_ref().unwrap().as_str(), "the old result");
    assert_eq!(called.attachments().len(), 1);
    // A key is only unique for the runner that made it.
    for carrier in [HARNESSES, MODEL_RUNNER] {
        let found = reader.row_by_call_key(carrier, "old-key").await.unwrap();
        assert!(found.is_none(), "{carrier}");
    }
}

#[tokio::test]
async fn each_way_a_part_cant_be_read_has_its_reason() {
    let home = tempfile::tempdir().unwrap();
    let data = home.path().join(HARNESSES);
    let part = seal(&data, &long_chat()).await;
    let refused = async |keys: &DeploymentKey, part: &SealedPart| {
        let error = open_part(&data, keys, part).await.err().unwrap();
        (error.reason(), error.passes())
    };
    assert_eq!(refused(&no_keys(), &part).await, ("key_unavailable", true));
    let other_key = DeploymentKey::new(2, &[7; 32]);
    assert_eq!(refused(&other_key, &part).await, ("key_unavailable", true));

    let elsewhere = |store: &str| {
        let identity = PartRef::new(store, &part.locator, &part.incarnation);
        SealedPart::new(identity, &part.position, 1, 0, part.through.clone())
    };
    // Model Runner has no such part, and nobody knows the third store.
    let theirs = elsewhere(MODEL_RUNNER);
    assert_eq!(refused(&key(), &theirs).await, ("missing", false));
    let unknown = elsewhere("another-runner");
    assert_eq!(refused(&key(), &unknown).await, ("unsupported", false));
    let mut wrong = part.clone();
    wrong.through = SealedThrough::new(600, "letter-600", 598);
    assert_eq!(refused(&key(), &wrong).await, ("mismatch", false));
    let mut longer = part.clone();
    longer.through = SealedThrough::new(601, "letter-601", 600);
    assert_eq!(refused(&key(), &longer).await, ("missing", false));

    // Any byte of the sealed messages matters: damage in the first ones doesn't hide the last.
    let objects = part_folders(&data, HARNESSES).remove(0).join("objects");
    let files = snapshot(&objects);
    let segments = files.keys().filter(|file| file.ends_with("t"));
    let segments: Vec<_> = segments.map(|file| objects.join(file)).collect();
    assert_eq!(segments.len(), 1, "one step writes one transcript segment");
    let whole = fs::read(&segments[0]).unwrap();
    let mut damaged = whole.clone();
    damaged[whole.len() / 50] ^= 1;
    fs::write(&segments[0], &damaged).unwrap();
    let reader = open_part(&data, &key(), &part).await.unwrap();
    assert_eq!(reader.rows(600, 1).await.unwrap().len(), 1);
    let error = reader.rows(1, 1).await.err().unwrap();
    assert_eq!((error.reason(), error.passes()), ("damaged", false));

    fs::write(&segments[0], &whole[..whole.len() - 9]).unwrap();
    assert_eq!(refused(&key(), &part).await, ("damaged", false));
    fs::remove_file(&segments[0]).unwrap();
    assert_eq!(refused(&key(), &part).await, ("damaged", false));
    fs::remove_dir_all(part_folders(&data, HARNESSES).remove(0)).unwrap();
    assert_eq!(refused(&key(), &part).await, ("missing", false));
}

fn model() -> ModelHandle {
    ModelHandle::new("p", "m")
}

fn record_facts(ordinal: u64, tag_base: u64, run: &str) -> Record {
    Record::EntryFacts(Arc::new(EntryFacts {
        reply_cleaning: None,
        ordinal,
        written_at_ms: Some(1_000 + ordinal),
        tag_base,
        notice: None,
        usage: None,
        generated_under: None,
        native: true,
        render_tags: false,
        clean_reply: false,
        mid: format!("m{}", ordinal - 1),
        run_id: Some(run.into()),
        created_at_ms: Some(900 + ordinal),
        delivery_mode: None,
        delivery_tool_call_id: None,
        client_message_id: (ordinal % 4 == 1).then(|| "from-the-app".into()),
        sender: (ordinal % 4 == 1).then(|| "example-module".into()),
        marks: None,
        no_display_facts: None,
        reasoning_summaries: Vec::new(),
        rich_ui: None,
        runner_tag_base: None,
        legacy_view_seq: None,
        notices: Vec::new(),
        named_speaker: None,
        send_id: (ordinal % 4 == 1).then(|| format!("send-{run}")),
        kept_notice: None,
        reply_method: None,
        turn_end_word: match ordinal {
            4 => Some("sent".into()),
            8 => Some("".into()),
            _ => None,
        },
        imported_display: None,
        changed_by: Vec::new(),
    }))
}

fn content(value: serde_json::Value) -> ContentBlock {
    serde_json::from_value(value).unwrap()
}

fn run_start(run_id: String, send_id: Option<String>, seeded: Option<bool>) -> RunStart {
    RunStart {
        model_follow: None,
        refuse_spend_limit: None,
        named_speaker: None,
        kept_notice: None,
        run_id,
        model: model(),
        setup: Vec::new(),
        renderer_version: 1,
        submission_id: None,
        send_id,
        request_identity_digest: None,
        ts_ms: Some(1_000),
        written_at_ms: None,
        session_class: None,
        retention_secs: None,
        title: None,
        context_limit: None,
        service_tier: None,
        route_decision_id: None,
        compaction_plan_version: None,
        auth_selection: None,
        run_choices: None,
        origin: None,
        principal: None,
        scope: None,
        hooks: None,
        keep_warm: None,
        on_restart: None,
        seeded,
        refusal_schedule: None,
        imported_ids: None,
        render_identity: None,
        message_marks: None,
    }
}

fn run_end(run_id: String) -> Record {
    Record::RunEnd(RunEnd {
        run_id,
        reason: RunFinishReason::Completed,
        usage: None,
        ts_ms: None,
        retries_used: 0,
        interrupt_reason: None,
        error: None,
    })
}

/// One run of Model Runner's own, numbered from 0: a question with a photo, a call, its result
/// with the same photo, and an answer. It has the part numbers from `4n + 1` to `4n + 4`.
async fn run(session: &mut Session<LocalBackend>, n: u64) {
    let run = format!("run-{n}");
    let base = n * 4;
    let photo = json!({"kind": "image", "mime": "image/gif", "byte_size": GIF.len(),
        "sha256": sha256(GIF), "width": 1, "height": 1});
    let mut shown = photo.clone();
    shown["type"] = json!("media");
    let start = run_start(run.clone(), Some(format!("send-{run}")), None);
    let question = Input {
        media: Vec::new(),
        run_id: run.clone(),
        placement: Placement::RunInput,
        message: Arc::new(Message::new(
            StoredRole::User,
            vec![
                content(json!({"type": "text", "text": format!("question {n}")})),
                content(shown),
            ],
        )),
        written_at_ms: None,
        submission_id: None,
        notice: None,
        tags_v1: None,
        receipt_seq: None,
        pruned: Vec::new(),
    };
    let records = [
        Record::RunStart(Box::new(start)),
        Record::Input(question),
        record_facts(base + 1, base, &run),
    ];
    let medium = NewInputMedia {
        record: 1,
        message: 0,
        block: 1,
        part: None,
        bytes: GIF.to_vec(),
    };
    session
        .append_input_media(&records, vec![medium], false)
        .await
        .unwrap();
    let step = |step_id| {
        Record::StepStart(StepStart {
            answer_check: None,
            run_id: run.clone(),
            step_id,
            mid: None,
            started_at_ms: None,
            account_ref: None,
            steers: Vec::new(),
        })
    };
    let reply = |step_id, content| {
        Record::Assistant(Assistant {
            run_id: run.clone(),
            step_id,
            provider_message_id: MessageId("m".into()),
            message: Arc::new(Message::assistant_from(content, model())),
            usage: None,
            written_at_ms: None,
            last_content_at_ms: None,
            budget_finalize: None,
            tags_v1: None,
            pruned: Vec::new(),
            fallback_reasoning: Vec::new(),
        })
    };
    let calling = vec![
        content(json!({"type": "text", "text": format!("calls {n}")})),
        content(
            json!({"type": "tool_call", "tool_call_id": "same-id", "tool_name": "read",
            "input": {"n": n}}),
        ),
    ];
    let records = [
        step(1),
        reply(1, calling),
        record_facts(base + 2, base + 1, &run),
    ];
    session.append(&records, false).await.unwrap();
    let id = ToolCallId("same-id".into());
    let call_key = format!("native-key-{n}");
    let records = [
        Record::BatchStart(BatchStart {
            run_id: run.clone(),
            batch_id: "b".into(),
            step_id: 1,
            planned: vec![id.clone()],
            mid: None,
            shown_tags: Vec::new(),
        }),
        Record::ToolIntent(ToolIntent {
            run_id: run.clone(),
            batch_id: "b".into(),
            tool_call_id: id.clone(),
            tool_name: Some("read".into()),
            module_id: None,
            args_digest: Digested([0; 32]),
            args: None,
            call_key: Some(call_key.clone()),
            approval_digest: None,
            dispatched_at_ms: None,
            schema_pin: None,
            hooks: None,
            key_derived: None,
            tool_route: None,
            wake_at_ms: None,
        }),
    ];
    session.append(&records, false).await.unwrap();
    let output = json!({"type": "tool_result", "tool_call_id": "same-id", "output": {
        "kind": "parts", "parts": [
            {"kind": "text", "text": format!("result {n}")}, {"kind": "media", "media": photo}]}});
    let ContentBlock::ToolResult(output) = content(output) else {
        unreachable!()
    };
    let records = [
        Record::ToolReply(ToolReply {
            run_id: run.clone(),
            batch_id: Some("b".into()),
            result: output,
            finished_at_ms: None,
            tags_v1: None,
            media: Vec::new(),
        }),
        Record::TurnFacts(Arc::new(TurnFacts {
            ordinal: base + 2,
            calls: vec![CallFacts {
                tool_call_id: id.clone(),
                call_key,
                schema_pin: None,
                carrier: None,
                dispatched_to: Some("tools".into()),
                dispatched_at_ms: Some(10),
                finished_at_ms: Some(20),
                unanswered: None,
                tool_route: None,
                display_fact: None,
            }],
        })),
        record_facts(base + 3, base + 3, &run),
        Record::ToolOutcome(ToolOutcome {
            yielded_by: None,
            unsent_intent_key: None,
            run_id: run.clone(),
            batch_id: "b".into(),
            tool_call_id: id,
            outcome: CallOutcome::Completed,
            result_digest: Digested([0; 32]),
            is_error: false,
            reason: None,
            finished_at_ms: None,
            detail: None,
            hooks: None,
            call_key: None,
            activity_watermark_ms: None,
            display_fact: None,
        }),
    ];
    let medium = NewMedia {
        record: 0,
        part: 1,
        bytes: GIF.to_vec(),
    };
    session
        .append_media(&records, vec![medium], false)
        .await
        .unwrap();
    let answer = vec![content(
        json!({"type": "text", "text": format!("answer {n}")}),
    )];
    let records = [
        step(2),
        reply(2, answer),
        record_facts(base + 4, base + 3, &run),
        run_end(run.clone()),
    ];
    session.append(&records, true).await.unwrap();
}

/// A session of Model Runner's own under `home`, sealed before its last run, and the reference
/// that Model Runner gives for it.
async fn native_session(home: &Path, runs: u64) -> SealedPart {
    session_after(home, &[], runs).await
}

/// [`native_session`] of a chat that moved to Model Runner with the messages `came_along`, a
/// multiple of four. `runs` counts the messages of the move, too, four to a run.
async fn session_after(home: &Path, came_along: &[ClosedMessage], runs: u64) -> SealedPart {
    let durable = &part_folders(&home.join(HARNESSES), MODEL_RUNNER)[0];
    assert!(durable.ends_with("broca/session-store-durable"));
    let backend = LocalBackend::for_state_root(durable, durable.parent().unwrap());
    let addr = SessionAddr("0123456789abcdef".into());
    let triple = SessionTriple {
        project_root: "/imaginary".into(),
        harness: "broca".into(),
        session: "native".into(),
    };
    let created = match came_along {
        [] => Session::create(backend, addr, triple, &key(), false).await,
        // As Model Runner starts a session that takes a chat from elsewhere.
        _ => Session::create_at_ordinal(backend, addr, triple, &key(), false, 1, 0).await,
    };
    let mut session = created.unwrap();
    let setup = SetupStub {
        parts: Vec::new(),
        model: model(),
        tool_names: Vec::new(),
        render_key: Some(Digested([1; 32])),
    };
    session
        .append(&[Record::SetupStub(setup)], false)
        .await
        .unwrap();
    if !came_along.is_empty() {
        let normal = came_along.iter().cloned().map(normalize);
        let options = Options {
            first: 1,
            tag_before: 0,
            results: Results::Inline,
            signatures: Signatures::Drop,
            unstored: Unstored::Refuse,
        };
        let rows = convert(normal.map(Result::unwrap).collect(), options);
        let rows = rows.unwrap().rows;
        let mut start = run_start("moved".into(), None, Some(true));
        start.compaction_plan_version = Some(PLAN_VERSION);
        let mut records = vec![Record::RunStart(Box::new(start))];
        for row in rows {
            row.into_records("moved", &mut records, &mut Default::default())
                .unwrap();
        }
        records.push(run_end("moved".into()));
        let ids = came_along.iter().map(|message| &message.entry);
        let ids: Vec<_> = ids
            .map(|entry| (entry.mid.clone(), entry.ordinal))
            .collect();
        let receipt = ImportReceipt {
            import_id: "moved".into(),
            digest: sha256(b"moved"),
            shape: "example/v1".into(),
            moves: Vec::new(),
            imported_messages: ids.len() as u64,
            dropped_system_messages: 0,
            sealed_move: None,
            move_id: None,
        };
        let appended = session
            .append_import(&records, Vec::new(), ids, &receipt)
            .await;
        appended.unwrap();
    }
    for n in came_along.len() as u64 / 4..runs {
        run(&mut session, n).await;
    }
    session
        .seal_at_entry((runs - 1) * 4 + 1, &Carry::default(), 1)
        .await
        .unwrap()
        .expect("messages are sealed");
    let part = session.sealed_part().await.unwrap().unwrap();
    let through = &part.through;
    SealedPart::new(
        PartRef::new(MODEL_RUNNER, part.locator, part.incarnation),
        part.position,
        part.first,
        part.tag_before,
        SealedThrough::new(through.ordinal, &through.mid, through.tag_checkpoint),
    )
}

/// Take the right to write away from everything under `folder`.
fn make_read_only(folder: &Path) {
    for item in fs::read_dir(folder).unwrap() {
        let path = item.unwrap().path();
        if path.is_dir() {
            make_read_only(&path);
        }
        let mut rights = fs::metadata(&path).unwrap().permissions();
        rights.set_readonly(true);
        fs::set_permissions(&path, rights).unwrap();
    }
}

async fn number_of(reader: &Reader, tag: u64) -> (u64, String) {
    let Numbered::Row(row) = reader.row_by_tag(tag).await.unwrap() else {
        panic!("{tag} has a part");
    };
    let entry = &row.closed.entry;
    let part = entry.parts.iter().find(|part| part.tag == Some(tag));
    (entry.ordinal, part.unwrap().id.clone())
}

/// Before a chat moves, both sides say the names of the formats: what its parts need, and what
/// a runner can read.
#[tokio::test]
async fn a_part_names_the_formats_that_its_readers_need() {
    let home = tempfile::tempdir().unwrap();
    let data = home.path().join(HARNESSES);
    let readable = readable_formats();
    let limits: cortexkit_role_llm_runner::sealed::Formats = [HARNESSES, MODEL_RUNNER]
        .map(|store| (store.to_owned(), readable.clone()))
        .into();
    cortexkit_role_llm_runner::sealed::check_formats(&limits).unwrap();

    let own = seal(&data, &long_chat()).await;
    let names = part_formats(&data, &key(), &own).await.unwrap();
    assert_eq!(names, ["sealed-import/v1"]);
    let written = written_formats();
    assert!(written.iter().all(|name| readable.contains(name)));

    let theirs = native_session(home.path(), 2).await;
    let names = part_formats(&data, &key(), &theirs).await.unwrap();
    println!("ZZ {names:?}");
    assert!(
        names.iter().all(|name| readable.contains(name)),
        "{names:?}"
    );

    let refused = async |keys: &DeploymentKey, part: &SealedPart| {
        part_formats(&data, keys, part).await.unwrap_err().reason()
    };
    assert_eq!(refused(&no_keys(), &own).await, "key_unavailable");
    let mut another = own.clone();
    another.incarnation = theirs.incarnation.clone();
    assert_eq!(refused(&key(), &another).await, "mismatch");
    let mut absent = own.clone();
    absent.store = MODEL_RUNNER.to_owned();
    assert_eq!(refused(&key(), &absent).await, "missing");
}

/// Model Runner's own session is read where it stands, from a folder that nobody may write to.
#[tokio::test]
async fn model_runners_part_is_read_from_a_folder_that_cant_be_written() {
    let home = tempfile::tempdir().unwrap();
    let data = home.path().join(HARNESSES);
    let part = native_session(home.path(), 40).await;
    assert_eq!(part.through, SealedThrough::new(156, "m155", 156));
    make_read_only(&home.path().join(MODEL_RUNNER));
    let before = snapshot(home.path());

    let reader = open_part(&data, &key(), &part).await.unwrap();
    let rows = reader.rows(1, 500).await.unwrap();
    assert_eq!(rows.len(), 156);
    // The marker can carry a word, explicitly say that there was none, or
    // be absent on a reply recorded before the marker was introduced.
    for (index, word) in [(3, Some(json!("sent"))), (7, Some(json!(null))), (11, None)] {
        let row = &rows[index];
        let display = json!(display_row(row, None).unwrap());
        let read = read_row(row, |_| true, MediaMode::Blocks, false)
            .unwrap()
            .unwrap();
        let older = read_row(
            row,
            |name| name != "turn_end_word",
            MediaMode::Blocks,
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(display.get("turn_end_word"), word.as_ref());
        assert_eq!(read.get("turn_end_word"), word.as_ref());
        assert!(older.get("turn_end_word").is_none());
    }
    let turn = &rows[4..8];
    let roles: Vec<_> = turn.iter().map(|row| &row.message["role"]).collect();
    assert_eq!(roles, ["user", "assistant", "tool", "assistant"]);
    let (question, calling) = (&turn[0].closed, &turn[1].closed);
    assert_eq!(question.facts["sender"], "example-module");
    assert_eq!(question.facts["client_message_id"], "from-the-app");
    assert_eq!(question.facts["run"]["final"], false);
    assert_eq!(turn[3].closed.facts["run"]["final"], true);
    // Only the chat's next message says whether the part's last one ended its run.
    let last = rows.last().unwrap();
    let run = last.open_run().expect("the last message's run").to_owned();
    for (next, ended) in [(None, true), (Some("another"), true), (Some(&*run), false)] {
        let mut last = last.clone();
        last.set_next_run(next);
        assert_eq!(last.closed.facts["run"]["final"], ended, "{next:?}");
        assert_eq!(last.open_run(), None);
    }
    assert_eq!(calling.facts["completed_at"], 1_006);
    let wrote = json!({"provider": model().provider_module_id, "model": model().model_id});
    assert_eq!(calling.facts["reply_model"], wrote);
    for other in [question, &turn[2].closed] {
        assert!(!other.facts.contains_key("reply_model"));
    }
    assert_eq!(calling.facts["tool_calls"][0]["call_carrier"], "broca");
    let tags: Vec<_> = calling.entry.parts.iter().map(|part| part.tag).collect();
    assert_eq!(tags, [Some(6), Some(7)]);
    let PartBody::Tool(called) = &calling.entry.parts[1].body else {
        panic!("the second part is the call");
    };
    assert_eq!(called.status, ToolStatus::Completed);
    assert_eq!(called.output.as_ref().unwrap().as_str(), "result 1");
    assert_eq!(called.attachments().len(), 1);
    let results = &turn[2].closed.entry;
    assert!(results.parts.is_empty());
    assert_eq!(results.role, Role::User);

    assert_eq!(number_of(&reader, 7).await, (6, "1".into()));
    let found = reader.row_by_id("m9").await.unwrap().unwrap();
    assert_eq!(found, rows[9]);
    let found = reader.row_by_call_key("broca", "native-key-9").await;
    assert_eq!(found.unwrap().unwrap(), rows[37]);
    // A call that this module's runner made is in none of Model Runner's own messages, and
    // neither is one after the part.
    for (carrier, key) in [(HARNESSES, "native-key-9"), ("broca", "native-key-39")] {
        let found = reader.row_by_call_key(carrier, key).await.unwrap();
        assert!(found.is_none(), "{key}");
    }
    assert!(reader.row_by_id("m156").await.unwrap().is_none());
    let photo = reader.medium(&sha256(GIF)).await.unwrap().unwrap();
    assert_eq!((photo.ordinal, photo.bytes.as_slice()), (1, GIF));
    assert_eq!(before, snapshot(home.path()), "a read changes no file");
}

/// Model Runner's rows are stored with positions, and an app gets the names that Model Runner
/// itself gives it, in every member that names a part.
#[tokio::test]
async fn model_runners_rows_leave_with_the_names_it_gives_them() {
    let home = tempfile::tempdir().unwrap();
    let part = native_session(home.path(), 3).await;
    let data = home.path().join(HARNESSES);
    let reader = open_part(&data, &key(), &part).await.unwrap();
    let mut pictures = 0;
    for row in reader.rows(1, 500).await.unwrap() {
        let ordinal = row.closed.entry.ordinal;
        let blocks = row.message["content"].as_array().unwrap().len();
        let positions: Vec<_> = (0..blocks).map(|block| block.to_string()).collect();
        let names: Vec<_> = (0..blocks)
            .map(|block| format!("m{}#{block}", ordinal - 1))
            .collect();
        assert_eq!(row.closed.facts["part_keys"], json!(positions));
        let named = |parts: &serde_json::Value| -> Vec<_> {
            let parts = parts.as_array().unwrap().iter();
            parts
                .map(|part| part["part"].as_str().unwrap().to_owned())
                .collect()
        };
        let read = read_row(&row, |_| true, MediaMode::Descriptors, false).unwrap();
        let read = read.unwrap();
        assert_eq!(read["part_keys"], json!(names));
        assert_eq!(named(&read["part_digests"]), names);
        for (block, name) in read["message"]["content"]
            .as_array()
            .unwrap()
            .iter()
            .zip(&names)
        {
            if block["type"] == "media_ref" {
                assert_eq!(block["part"], name.as_str());
                pictures += 1;
            }
        }
        let shown = json!(display_row(&row, None).unwrap());
        assert_eq!(named(&shown["parts"]), names);
    }
    assert!(pictures > 0);
}

/// A chat that moved to Model Runner keeps what its first harness told about each message. In
/// Model Runner's part those messages read as they do in a part of ours, and its own ones after
/// them as they always did, on whole pages and on pages that begin or end anywhere.
#[tokio::test]
async fn messages_that_came_along_keep_their_facts_in_model_runners_part() {
    let mut called = row(3, 2, Role::Assistant, vec![tool("look", "found", 3)]);
    call_facts(&mut called, &[("look", "first-key")]);
    let mut chat = vec![text(1, 1), text(2, 2), called, result(4, 3, 3, "look")];
    chat.extend((5..=8).map(|at| text(at, at - 1)));
    for message in &mut chat {
        let at = message.entry.ordinal;
        let run = json!({"run_id": "their-run", "episode": "1", "final": at == 8});
        message.facts.insert("run".into(), run);
        message
            .facts
            .insert("completed_at".into(), json!(70_000 + at));
    }

    let home = tempfile::tempdir().unwrap();
    let data = home.path().join(HARNESSES);
    let ours = seal(&data, &chat).await;
    let ours = open_part(&data, &key(), &ours).await.unwrap();
    let expected = ours.rows(1, 100).await.unwrap();
    assert_eq!(expected[6].closed.facts["completed_at"], 70_007);

    let theirs = session_after(home.path(), &chat, 4).await;
    let theirs = open_part(&data, &key(), &theirs).await.unwrap();
    let whole = theirs.rows(1, 100).await.unwrap();
    assert_eq!(whole[..8], expected[..]);
    let own: Vec<_> = whole[8..]
        .iter()
        .map(|row| (row.closed.entry.ordinal, &row.closed.facts["run"]["run_id"]))
        .collect();
    assert_eq!(own[0], (9, &json!("run-2")));
    assert_eq!(own.len(), 4, "the last run stays open");
    for from in 1..=whole.len() {
        for limit in 1..=whole.len() {
            let page = theirs.rows(from as u64, limit).await.unwrap();
            let last = whole.len().min(from - 1 + limit);
            assert_eq!(page, whole[from - 1..last], "{limit} from {from}");
        }
    }
}

/// This module's own part is read the same way, without its writer.
#[tokio::test]
async fn an_own_part_is_read_while_its_writer_is_open() {
    let home = tempfile::tempdir().unwrap();
    let data = home.path().join(HARNESSES);
    let folder = part_folders(&data, HARNESSES).remove(0);
    let chat = long_chat();
    let mut writer = Store::open(&folder, key())
        .create_part(name("part"), 1, 0)
        .await
        .unwrap();
    writer.begin_step(manifest(&chat)).unwrap();
    writer.append_page(chat.clone()).await.unwrap();
    let part = writer.seal(5_000).await.unwrap();
    // The open writer keeps its lease, and Windows sets that file's time a little later.
    let files = || {
        let mut files = snapshot(&folder);
        for (path, (changed, _)) in &mut files {
            if path.starts_with("leases") {
                *changed = SystemTime::UNIX_EPOCH;
            }
        }
        files
    };
    let before = files();
    let reader = open_part(&data, &key(), &part).await.unwrap();
    let page = reader.page(1, 3).await.unwrap();
    assert_eq!(page[1], normalize(chat[1].clone()).unwrap());
    assert_eq!(before, files(), "a read changes no file");
    drop(writer);
}

#[test]
fn a_part_of_the_chat_names_no_file() {
    // The names of the parts' folders are in one place, and an unknown store has none.
    let data = Path::new("/data/thalamus-harness");
    assert_eq!(
        part_folders(data, HARNESSES),
        [Path::new("/data/thalamus-harness/closed-history")]
    );
    let theirs = part_folders(data, MODEL_RUNNER);
    assert_eq!(theirs.len(), 3);
    assert!(theirs
        .iter()
        .all(|folder| folder.starts_with("/data/broca")));
    assert!(part_folders(data, "../elsewhere").is_empty());
}

/// Write the files that `packed` holds, each path with its bytes in base64, into `folder`. The
/// library's paths are too long for a Windows checkout of this repository.
fn unpack(packed: &Path, folder: &Path) {
    let files: std::collections::BTreeMap<String, String> =
        serde_json::from_slice(&fs::read(packed).unwrap()).unwrap();
    for (path, bytes) in files {
        let path = folder.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, STANDARD.decode(bytes).unwrap()).unwrap();
    }
}

/// Two archives that the storage library's own example wrote, with the manifest that says what a
/// reader must find: one plain and one encrypted, both from message 901 of a longer chat on.
#[tokio::test]
async fn archives_that_the_librarys_example_wrote_are_read_whole() {
    let folder = Path::new(env!("CARGO_MANIFEST_DIR")).join("test-vectors/library-sample-v1");
    let said = fs::read_to_string(folder.join("manifest.json")).unwrap();
    let said: serde_json::Value = serde_json::from_str(&said).unwrap();
    let archives = said["archives"].as_array().unwrap();
    assert_eq!(archives.len(), 2);
    for archive in archives {
        let store = archive["store"].as_str().unwrap();
        let bytes = |digits: &serde_json::Value| -> Vec<u8> {
            let digits = digits.as_str().unwrap();
            let pairs = (0..digits.len()).step_by(2);
            pairs
                .map(|at| u8::from_str_radix(&digits[at..at + 2], 16).unwrap())
                .collect()
        };
        let secret: [u8; 32] = bytes(&archive["deployment_key"]["secret"])
            .try_into()
            .unwrap();
        let id = archive["deployment_key"]["id"].as_u64().unwrap() as u16;
        let mut part = archive["part"].clone();
        part["store"] = json!(HARNESSES);
        let part: SealedPart = serde_json::from_value(part).unwrap();
        let data = tempfile::tempdir().unwrap();
        unpack(&folder.join(format!("{store}.json")), data.path());
        let reader = Reader::open(data.path(), &DeploymentKey::new(id, &secret), &part)
            .await
            .unwrap();
        let rows = reader.rows(part.first, 512).await.unwrap();
        let expected = archive["rows"].as_array().unwrap();
        assert_eq!(rows.len(), expected.len(), "{store}");
        for (row, said) in rows.iter().zip(expected) {
            let ordinal = row.closed.entry.ordinal;
            assert_eq!(said["ordinal"], ordinal, "{store}");
            assert_eq!(said["mid"], row.closed.entry.mid.as_str(), "{store}");
            assert_eq!(said["role"], row.message["role"], "{store} {ordinal}");
            assert_eq!(said["blocks"], row.message["content"], "{store} {ordinal}");
            assert_eq!(said["entry_facts"]["tag_base"], json!(row.closed.tag_base));
            for medium in said["media"].as_array().unwrap() {
                let expected = bytes(&medium["bytes"]);
                let found = reader.medium(&sha256(&expected)).await.unwrap().unwrap();
                assert_eq!((found.ordinal, found.bytes), (ordinal, expected));
            }
            let calls = said["turn_facts"]["calls"].as_array();
            for call in calls.into_iter().flatten() {
                let (carrier, key) = (&call["carrier"], &call["call_key"]);
                let (carrier, key) = (carrier.as_str().unwrap(), key.as_str().unwrap());
                let found = reader.row_by_call_key(carrier, key).await.unwrap();
                assert_eq!(found.unwrap().closed.entry.ordinal, ordinal, "{key}");
            }
        }
        // Listed numbers leave gaps, and counted ones go on after them.
        for (tag, ordinal, block) in [(42, 901, "0"), (44, 902, "1"), (60, 909, "0")] {
            let found = number_of(&reader, tag).await;
            assert_eq!(found, (ordinal, block.to_owned()), "{store} {tag}");
        }
        for unused in [41, 57] {
            let found = reader.row_by_tag(unused).await.unwrap();
            assert!(!matches!(found, Numbered::Row(_)), "{store} {unused}");
        }
    }
}
