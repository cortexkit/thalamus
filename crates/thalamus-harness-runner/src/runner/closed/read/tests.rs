use std::sync::atomic::Ordering;
use std::sync::Arc;

use rusqlite::params;

use super::*;
use crate::runner::closed::seal::tests::Sealed;
use thalamus_harness_archive::SealedThrough as Border;

mod sealed_first;

const FACTS: Members = Members {
    display_facts: true,
    rich_ui: true,
    reply_method: true,
    turn_end_word: false,
    media: MediaMode::Inline,
    tool_media: false,
};

/// A sealed chat and the border that a change of harness would name.
async fn sealed() -> (Sealed, Border) {
    let mut chat = Sealed::new(8).await;
    chat.cut(10).await;
    chat.seal().await;
    let part = chat.part().reference.unwrap();
    (chat, part.through)
}

#[tokio::test]
async fn closed_rows_have_model_runners_schema_and_the_facts_beside() {
    let (chat, border) = sealed().await;
    let (runner, key) = (&chat.rig.runner, chat.rig.key.as_str());
    let page = runner
        .closed_rows(
            key,
            &border,
            Span::From(0),
            (3, usize::MAX),
            Form::Rows(FACTS),
        )
        .await
        .unwrap();
    assert_eq!((page.rows.len(), page.next), (3, 4));
    let roles: Vec<_> = page
        .rows
        .iter()
        .map(|row| row["role"].as_str().unwrap())
        .collect();
    assert_eq!(roles, ["user", "assistant", "tool"]);
    for (at, row) in page.rows.iter().enumerate() {
        assert_eq!(row["ordinal"], at as u64 + 1);
        assert_eq!(row["message"]["role"], row["role"]);
        assert!(row["written_at"].is_u64());
    }
    let call = &page.rows[1]["message"]["content"][2];
    assert_eq!(call["type"], "tool_call", "{call}");
    assert_eq!(
        call["tool_call_id"],
        page.rows[1]["tool_calls"][0]["tool_call_id"]
    );
    assert_eq!(
        page.rows[1]["tool_calls"][0]["call_carrier"],
        "thalamus-harness"
    );
    let result = &page.rows[2]["message"]["content"][0];
    assert_eq!(result["type"], "tool_result", "{result}");
    assert_eq!(result["tool_call_id"], call["tool_call_id"]);

    // What a caller doesn't ask for stays out.
    let plain = runner
        .closed_rows(
            key,
            &border,
            Span::From(2),
            (1, usize::MAX),
            Form::Rows(Members::default()),
        )
        .await
        .unwrap();
    let mut asked = page.rows[1].as_object().unwrap().clone();
    asked.retain(|name, _| {
        ALWAYS.contains(&name.as_str())
            || ["ordinal", "mid", "role", "message"].contains(&name.as_str())
    });
    assert_eq!(plain.rows, [Value::Object(asked)]);
    assert!(page.rows[1].as_object().unwrap().len() > plain.rows[0].as_object().unwrap().len());
}

/// The stored block of a file has no name, so the row says it, by the block's position.
#[test]
fn a_closed_row_names_its_files_beside_the_message() {
    use cortexkit_role_compaction::part::{FileMedia, Part, PartBody};
    use cortexkit_role_compaction::read::Role;
    let file = |id: &str, name: Option<&str>| {
        let mut file = FileMedia::inline("application/pdf", Some(3));
        file.name = name.map(str::to_owned);
        Part::new(id, PartBody::File(file))
    };
    let row = |parts| ClosedRow {
        closed: thalamus_harness_archive::NeutralMessage {
            entry: Entry::new(1, "m-1", Role::User, 5, parts),
            left_out: Default::default(),
            tag_base: Some(0),
            facts: Default::default(),
            results: Vec::new(),
            results_inline: false,
            result_forms: Vec::new(),
            media: Vec::new(),
            signatures: Vec::new(),
            listed: true,
        },
        message: json!({"role": "user", "content": []}),
    };
    let named = row(vec![file("0", None), file("2", Some("plan.pdf"))]);
    let served_row = served(&named, Members::default()).unwrap().unwrap();
    assert_eq!(
        served_row["file_names"],
        json!([{"part": 2, "name": "plan.pdf"}])
    );
    let unnamed = served(&row(vec![file("0", None)]), FACTS).unwrap().unwrap();
    assert_eq!(unnamed.get("file_names"), None);
}

#[tokio::test]
async fn a_closed_page_ends_at_its_limits_and_at_the_border() {
    let (chat, border) = sealed().await;
    let (runner, key) = (&chat.rig.runner, chat.rig.key.as_str());
    let rows = |from, limit, cap| {
        runner.closed_rows(
            key,
            &border,
            Span::From(from),
            (limit, cap),
            Form::Rows(FACTS),
        )
    };
    let one = rows(1, 10, 1).await.unwrap();
    assert_eq!((one.rows.len(), one.next), (1, 2), "one row always fits");
    let last = rows(border.ordinal, 10, usize::MAX).await.unwrap();
    assert_eq!((last.rows.len(), last.next), (1, border.ordinal + 1));
    assert_eq!(last.rows[0]["mid"], border.mid.as_str());
    let back = runner
        .closed_rows(
            key,
            &border,
            Span::Before(6),
            (3, usize::MAX),
            Form::Rows(FACTS),
        )
        .await
        .unwrap();
    let numbers: Vec<_> = back
        .rows
        .iter()
        .map(|row| row["ordinal"].as_u64())
        .collect();
    assert_eq!(numbers, [Some(3), Some(4), Some(5)]);
    assert_eq!((back.first, back.next), (3, 6));
    let newest = runner
        .closed_rows(key, &border, Span::Before(6), (3, 1), Form::Rows(FACTS))
        .await
        .unwrap();
    assert_eq!((newest.rows.len(), newest.first), (1, 5));

    // An earlier border hides what the files hold after it.
    let earlier = rows(5, 1, usize::MAX).await.unwrap();
    let earlier = Border::new(
        5,
        earlier.rows[0]["mid"].as_str().unwrap(),
        numbered_through(runner, key, 5).await,
    );
    let hidden = runner
        .closed_named(key, &earlier, Named::Mid(&border.mid))
        .await
        .unwrap();
    assert!(hidden.is_none());
    let page = runner
        .closed_rows(
            key,
            &earlier,
            Span::From(4),
            (10, usize::MAX),
            Form::Rows(FACTS),
        )
        .await
        .unwrap();
    assert_eq!((page.rows.len(), page.next), (2, 6));
}

#[tokio::test]
async fn a_closed_message_is_found_by_its_id_and_its_number() {
    let (chat, border) = sealed().await;
    let (runner, key) = (&chat.rig.runner, chat.rig.key.as_str());
    let last = Named::Mid(&border.mid);
    let found = runner.closed_named(key, &border, last).await.unwrap();
    assert_eq!(found.unwrap().closed.entry.ordinal, border.ordinal);
    let tag = border.tag_checkpoint;
    let found = runner.closed_tag(key, &border, tag).await.unwrap();
    assert!(matches!(found, Numbered::Row(row) if row.closed.entry.ordinal <= border.ordinal));
    let found = runner.closed_tag(key, &border, tag + 1).await.unwrap();
    assert_eq!(found, Numbered::Nothing);
    for named in [Named::Mid("nobody"), Named::Call("nobody/nothing")] {
        let found = runner.closed_named(key, &border, named).await.unwrap();
        assert!(found.is_none(), "{named:?}");
    }
    let start = async |start| {
        runner
            .closed_start(key, "", &border, border.ordinal + 1, start)
            .await
            .unwrap()
    };
    assert!(matches!(
        start(Start::Ordinal(0)).await,
        Some(Span::From(0))
    ));
    assert!(start(Start::Ordinal(border.ordinal + 1)).await.is_none());
    assert!(matches!(start(Start::Tail).await, Some(Span::Before(end)) if end > border.ordinal));
    assert!(start(Start::After(&border.mid)).await.is_none());
}

/// Make the sealed chat one that changed its harness at `border`: its own index starts after
/// it, and what came before exists only in the sealed files.
async fn cross(chat: &mut Sealed, border: &Border) {
    let sealed = serde_json::to_string(border).unwrap();
    let ordinal = border.ordinal as i64;
    let changed = chat
        .rig
        .runner
        .store
        .write(&chat.rig.key, |tx| {
            for sql in [
                "DELETE FROM harness_runner_entry WHERE session_ref=?1 AND ordinal<=?2",
                "DELETE FROM harness_runner_message_index WHERE session_ref=?1 AND ordinal<=?2",
                // The store counts a session's rows when it opens and refuses a wrong count.
                "UPDATE harness_runner_window SET first_ordinal=?2+1, row_count=(SELECT COUNT(*) \
                 FROM harness_runner_entry e WHERE e.session_ref=?1 \
                 AND e.lineage=harness_runner_window.lineage) \
                 WHERE session_ref=?1",
            ] {
                assert!(tx.tx.execute(sql, params![tx.session_ref, ordinal])? > 0, "{sql}");
            }
            tx.tx.execute(
                "UPDATE runner_compaction_session SET views=json_set(views,'$.border',json(?2)) WHERE session_ref=?1",
                params![tx.session_ref, sealed],
            )
        })
        .unwrap();
    assert_eq!(changed, 1);
    chat.rig.restart();
    chat.rig
        .runner
        .set_closed_files(super::super::files::ClosedFiles::new(
            chat.folder.path(),
            Arc::new(chat.vault.clone()),
        ));
    let (system, tools) = crate::runner::compaction::rig::surface();
    chat.rig.step(&system, &tools).await;
}

/// The coordinator's own route to the chat.
fn owner(chat: &Sealed) -> crate::runner::Binding {
    let mut owner = chat.rig.provider.clone();
    owner.role_versions = None;
    owner.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "prefrontal".into(),
    });
    owner
}

fn numbers(page: &Value) -> Vec<u64> {
    let rows = page["messages"].as_array().unwrap().iter();
    rows.map(|row| row["ordinal"].as_u64().unwrap()).collect()
}

/// What stands around the rows can be longer than it was measured without them: the number of
/// the next message has one digit more, say.
#[tokio::test]
async fn a_page_keeps_to_the_bytes_asked_for_whatever_is_around_its_rows() {
    let (chat, border) = sealed().await;
    let (runner, key) = (&chat.rig.runner, chat.rig.key.as_str());
    let session = runner.session(key).unwrap().unwrap();
    let read = async |bytes: usize| {
        let around = |page: &ClosedRows, answer: &mut Value| {
            answer["next"] = json!(if page.rows.is_empty() { "9" } else { "10" });
            Ok(())
        };
        let form = Form::Rows(Members::default());
        let span = Span::From(2);
        let page = runner
            .closed_page_of(key, &session, &border, span, (2, bytes), form, around)
            .await
            .unwrap();
        (numbers(&serde_json::from_str(&page).unwrap()), page.len())
    };
    let (both, bytes) = read(usize::MAX).await;
    assert_eq!(both, [2, 3]);
    assert_eq!(read(bytes).await, (both, bytes));
    assert_eq!(read(bytes - 1).await.0, [2]);
}

#[tokio::test]
async fn a_moved_chats_pages_run_across_the_border() {
    let (mut chat, border) = sealed().await;
    let owner = owner(&chat);
    let ask = async |chat: &Sealed, history: bool, params: Value| -> Result<Value, Refusal> {
        let runner = &chat.rig.runner;
        let page = if history {
            runner.history(&owner, &params).await?
        } else {
            runner.read(&owner, &params).await?
        };
        Ok(serde_json::from_str(&page).unwrap())
    };
    let whole = ask(&chat, false, json!({"from_ordinal": 1, "limit": 200}))
        .await
        .unwrap();
    let whole = numbers(&whole);
    let newest = *whole.last().unwrap();
    assert!(newest > border.ordinal);
    cross(&mut chat, &border).await;

    for history in [false, true] {
        let refused = ask(&chat, history, json!({"from_ordinal": 3}))
            .await
            .unwrap_err();
        assert_eq!(refused.code, "sealed_history_not_requested");
        assert_eq!(refused.detail.unwrap(), json!({"through": border}));
        let own = ask(&chat, history, json!({"from_ordinal": border.ordinal + 1}))
            .await
            .unwrap();
        assert_eq!(own.get("row_shape"), None);
        assert_eq!(numbers(&own)[0], border.ordinal + 1);
    }

    // The bytes asked for hold the whole answer. Two rows that fit only without what is around
    // them don't come together.
    for display in [false, true] {
        for start in [json!({"from_ordinal": 2}), json!({"before_ordinal": 4})] {
            let size = async |more: Value| {
                let mut request = start.clone();
                request["include_sealed"] = json!(true);
                if display {
                    request["form"] = json!("display");
                }
                for (name, value) in more.as_object().unwrap() {
                    request[name] = value.clone();
                }
                let page = ask(&chat, true, request).await.unwrap();
                (numbers(&page), page.to_string().len())
            };
            let (both, bytes) = size(json!({"limit": 2})).await;
            assert_eq!(both, [2, 3]);
            // Its cursors are measured with the border's number, which is a digit longer.
            assert_eq!(size(json!({"max_bytes": bytes + 8})).await.0, both);
            let (one, _) = size(json!({"max_bytes": bytes - 1})).await;
            let nearest = if start.get("from_ordinal").is_some() {
                2
            } else {
                3
            };
            assert_eq!(one, [nearest]);
        }
    }

    // Forwards, by number and by cursor; then backwards from the newest message.
    let mut read = Vec::new();
    let mut next = json!(1);
    while !next.is_null() {
        let page = ask(
            &chat,
            false,
            json!({"from_ordinal": next, "limit": 4, "include_sealed": true}),
        )
        .await
        .unwrap();
        let closed = page["row_shape"] == "broca";
        assert!(numbers(&page)
            .iter()
            .all(|n| (*n <= border.ordinal) == closed));
        read.extend(numbers(&page));
        next = page["next_from_ordinal"].clone();
    }
    assert_eq!(read, whole);
    for (start, on) in [(json!({"from_ordinal": 0}), "newer"), (json!({}), "older")] {
        let mut read = Vec::new();
        let mut asked = start;
        loop {
            asked["limit"] = json!(4);
            asked["include_sealed"] = json!(true);
            let page = ask(&chat, true, asked).await.unwrap();
            let page_numbers = numbers(&page);
            assert!(!page_numbers.is_empty());
            if on == "older" {
                read.splice(0..0, page_numbers);
            } else {
                read.extend(page_numbers);
            }
            if page[on].is_null() {
                break;
            }
            asked = json!({"cursor": page[on]});
        }
        assert_eq!(read, whole, "{on}");
    }
    let by_id = ask(
        &chat,
        true,
        json!({"from_mid": border.mid, "limit": 4, "include_sealed": true}),
    )
    .await
    .unwrap();
    assert_eq!(numbers(&by_id), [border.ordinal]);
}

#[tokio::test]
async fn the_compaction_provider_reads_the_same_entries_from_sealed_files() {
    let (mut chat, border) = sealed().await;
    let ask = async |chat: &Sealed, select: Value| {
        chat.rig
            .runner
            .compaction_serve(
                &chat.rig.provider,
                "session.entries",
                json!({"select": select, "detail": "full"}),
            )
            .await
            .unwrap_or_else(|refusal| panic!("{select}: {refusal:?}"))
    };
    let ids: Vec<String> = chat
        .rig
        .runner
        .closed_rows(
            &chat.rig.key,
            &border,
            Span::From(1),
            (3, usize::MAX),
            Form::Rows(Members::default()),
        )
        .await
        .unwrap()
        .rows
        .iter()
        .map(|row| row["mid"].as_str().unwrap().to_owned())
        .collect();
    let selects = [
        json!({"by": "after", "limit": 5}),
        json!({"by": "after", "after_ordinal": 4, "limit": 6}),
        json!({"by": "after", "after_ordinal": border.ordinal - 2, "limit": 5}),
        json!({"by": "after"}),
        json!({"by": "mids", "mids": [ids[2], ids[0], "nobody"]}),
        json!({"by": "tags", "tags": [1, 3, border.tag_checkpoint, border.tag_checkpoint + 1]}),
    ];
    let mut before = Vec::new();
    for select in &selects {
        before.push(ask(&chat, select.clone()).await);
    }
    cross(&mut chat, &border).await;
    for (select, mut before) in selects.into_iter().zip(before) {
        let mut after = ask(&chat, select.clone()).await;
        for answer in [&mut before, &mut after] {
            for entry in answer["entries"].as_array_mut().unwrap() {
                // Only the names of parts, and what covers them, change with the sealing.
                if entry["ordinal"].as_u64().unwrap() <= border.ordinal {
                    entry.as_object_mut().unwrap().remove("digest");
                    for part in entry["parts"].as_array_mut().unwrap() {
                        part.as_object_mut().unwrap().remove("id");
                    }
                }
            }
        }
        assert_eq!(after["entries"], before["entries"], "{select}");
        assert!(!after["entries"].as_array().unwrap().is_empty());
    }
}

#[tokio::test]
async fn an_unreadable_part_is_refused_by_name() {
    let (chat, border) = sealed().await;
    // A runner that starts while the vault is locked has no key.
    let mut rig = chat.rig;
    let key = rig.key.clone();
    let key = key.as_str();
    rig.restart();
    chat.vault.0.store(true, Ordering::SeqCst);
    rig.runner
        .set_closed_files(super::super::files::ClosedFiles::new(
            chat.folder.path(),
            Arc::new(chat.vault.clone()),
        ));
    let refused = rig
        .runner
        .closed_rows(
            key,
            &border,
            Span::From(1),
            (1, usize::MAX),
            Form::Rows(FACTS),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_part_unreadable");
    assert_eq!(
        refused.detail.unwrap(),
        json!({"through": border, "reason": "key_unavailable", "retryable": true})
    );
    chat.vault.0.store(false, Ordering::SeqCst);
    let row = rig
        .runner
        .closed_rows(
            key,
            &border,
            Span::From(1),
            (1, usize::MAX),
            Form::Rows(FACTS),
        )
        .await
        .unwrap();
    assert_eq!(row.rows.len(), 1);

    // A border that the parts don't reach is no shorter history.
    let past = Border::new(border.ordinal + 1, &border.mid, border.tag_checkpoint);
    rig.runner
        .store
        .write(key, |tx| tx.drop_closed_part(&chat_part(tx)))
        .unwrap();
    let refused = rig
        .runner
        .closed_rows(
            key,
            &past,
            Span::From(1),
            (1, usize::MAX),
            Form::Rows(FACTS),
        )
        .await
        .unwrap_err();
    assert_eq!(refused.detail.unwrap()["reason"], "missing");
}

fn chat_part(tx: &crate::runner::store::Tx<'_>) -> String {
    tx.closed_session().unwrap().unwrap().part.part
}

/// The highest part number up to and including message `ordinal`.
async fn numbered_through(runner: &Runner, key: &str, ordinal: usize) -> u64 {
    let history = runner.closed_history(key).await.unwrap();
    let messages = runner
        .closed_page(&history, 1, ordinal, usize::MAX, None)
        .await
        .unwrap()
        .messages;
    messages
        .iter()
        .flat_map(|message| message.entry.parts.iter().filter_map(|part| part.tag))
        .max()
        .unwrap()
}
