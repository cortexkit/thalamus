use std::sync::atomic::Ordering;

use cortexkit_role_llm_runner::display::DisplayPage;
use cortexkit_role_llm_runner::outline::{Entry, OutlinePage};
use cortexkit_role_llm_runner::read::ReadPage;

use super::*;
use crate::runner::closed::seal::tests::Sealed;
use crate::runner::compaction::rig::Shape;

/// A chat of 80 turns, five messages each, sealed up to its newest 60 messages. Its replies call
/// two tools each, and the harness keeps the results in messages of their own. Every third call
/// failed. Every second reply was thought about, and the provider kept some of the thoughts to
/// itself.
async fn chat() -> (Sealed, u64) {
    let mut messages = Shape::Pi.turns(0, 80, 2, 1_000);
    let replies = messages.iter_mut().map(|entry| &mut entry["message"]);
    let replies = replies.filter(|message| message["role"] == "assistant");
    for (number, reply) in replies.step_by(2).enumerate() {
        let words = if number % 4 == 0 { " " } else { "Two steps." };
        let parts = reply["content"].as_array_mut().unwrap();
        parts.insert(0, json!({"type": "thinking", "thinking": words}));
    }
    let results = messages.iter_mut().map(|entry| &mut entry["message"]);
    let results = results.filter(|message| message["role"] == "toolResult");
    for failed in results.step_by(3) {
        failed["isError"] = json!(true);
    }
    let mut chat = Sealed::of(messages).await;
    chat.cut(60).await;
    chat.seal().await;
    let sealed = chat.part().reference.unwrap().through.ordinal;
    (chat, sealed)
}

fn owner(chat: &Sealed) -> Binding {
    let mut owner = chat.rig.provider.clone();
    owner.role_versions = None;
    owner.principal = Some(subc_protocol::Principal::Reserved {
        module_id: "prefrontal".into(),
    });
    owner
}

async fn ask(chat: &Sealed, params: Value) -> Result<OutlinePage, Refusal> {
    let page = chat.rig.runner.outline(&owner(chat), &params).await?;
    let page: OutlinePage = serde_json::from_str(&page).unwrap();
    let request: OutlineRequest = serde_json::from_value(params).unwrap();
    page.check(&request).unwrap();
    Ok(page)
}

/// Every message as a reader finds it out from the rows: `session.history` and `session.read`.
async fn from_rows(chat: &Sealed) -> Vec<Message> {
    let (runner, owner) = (&chat.rig.runner, owner(chat));
    let (mut shown, mut raw) = (Vec::new(), Vec::new());
    let mut next = Some(1);
    while let Some(at) = next {
        let params = json!({"from_ordinal": at, "limit": 200, "sealed_first": true,
            "include_display_facts": true});
        let page = runner.read(&owner, &params).await.unwrap();
        let page: ReadPage = serde_json::from_str(&page).unwrap();
        next = page.next_from_ordinal;
        raw.extend(page.messages);
    }
    let mut params = json!({"from_ordinal": 1, "form": "display"});
    loop {
        params["limit"] = json!(200);
        params["sealed_first"] = json!(true);
        let page = runner.history(&owner, &params).await.unwrap();
        let page: DisplayPage = serde_json::from_str(&page).unwrap();
        shown.extend(page.messages);
        let Some(newer) = page.newer else { break };
        params = json!({"cursor": newer, "form": "display"});
    }
    assert_eq!(shown.len(), raw.len());
    let mut ends = HashMap::new();
    for entry in &shown {
        for part in &entry.row.parts {
            if let DisplayPart::ToolResult(result) = part {
                let end = [CallEnd::Answered, CallEnd::Failed][usize::from(result.is_error)];
                ends.insert(result.tool_call_id.clone(), end);
            }
        }
    }
    shown
        .iter()
        .zip(&raw)
        .map(|(shown, raw)| {
            outline::message(shown, raw.into(), |call| {
                ends.get(&call.tool_call_id).copied()
            })
        })
        .collect()
}

fn messages(page: &OutlinePage) -> Vec<Message> {
    let one = |entry: &Entry| match entry {
        Entry::Message(message) => Some(message.clone()),
        _ => None,
    };
    page.entries.iter().filter_map(one).collect()
}

/// A message that was never meant for the person is still in the sealed files.
#[tokio::test]
async fn a_message_that_was_left_out_is_not_in_the_outline() {
    let (chat, _) = chat().await;
    let before = from_rows(&chat).await;
    chat.rig.leave_behind([before[5].mid.clone()]);
    let rows = from_rows(&chat).await;
    assert_eq!(rows.len(), before.len() - 1);
    let page = ask(&chat, json!({"from_ordinal": 1, "limit": 20})).await;
    assert_eq!(messages(&page.unwrap()), rows[..20]);
}

#[tokio::test]
async fn an_outline_says_what_the_rows_say() {
    let (chat, sealed) = chat().await;
    let rows = from_rows(&chat).await;
    assert!(rows.len() as u64 > sealed && sealed > 200);
    let called = rows.iter().filter(|row| !row.calls.is_empty());
    assert!(called.count() > 50);
    let failed = rows.iter().flat_map(|row| &row.calls);
    assert!(failed.map(|calls| calls.failed).sum::<u64>() > 50);
    let thoughts: Vec<u64> = rows.iter().map(|row| row.thoughts).collect();
    let (before, after) = thoughts.split_at(sealed as usize);
    assert!(before.contains(&1) && after.contains(&1), "{thoughts:?}");
    // The second time the facts are at hand, and the harness isn't asked.
    for again in [false, true] {
        for backward in [false, true] {
            let mut found = Vec::new();
            let mut request = if backward {
                json!({})
            } else {
                json!({"from_ordinal": 1})
            };
            loop {
                request["limit"] = json!(150);
                let page = ask(&chat, request).await.unwrap();
                let covered = page.covered.unwrap();
                let at = if backward { 0 } else { found.len() };
                found.splice(at..at, messages(&page));
                request = match (backward, page.older, page.newer) {
                    (true, true, _) => json!({"before_ordinal": covered.from}),
                    (false, _, true) => json!({"from_ordinal": covered.through + 1}),
                    _ => break,
                };
            }
            assert_eq!(found, rows, "again {again}, backward {backward}");
        }
        chat.rig.host.messages_fail.store(true, Ordering::SeqCst);
    }
}

/// A question can end between a reply and the results of its calls. What it says of the calls is
/// kept for the next question too.
#[tokio::test]
async fn a_listed_reply_says_how_its_calls_ended_whatever_the_question_ends_at() {
    let (chat, _) = chat().await;
    let rows = from_rows(&chat).await;
    for reply in rows.iter().filter(|row| !row.calls.is_empty()).take(3) {
        let request = json!({"before_ordinal": reply.ordinal + 1, "limit": 1});
        let page = ask(&chat, request).await.unwrap();
        let listed = messages(&page);
        assert_eq!(listed.last(), Some(reply));
    }
}

#[tokio::test]
async fn an_outline_lists_what_fits_and_counts_the_rest() {
    let (chat, _) = chat().await;
    let rows = from_rows(&chat).await;
    let request = json!({"select": {"any": [{"roles": ["user"]}]}, "stretches": true, "limit": 3});
    let page = ask(&chat, request).await.unwrap();
    let listed = messages(&page);
    let users: Vec<_> = rows.iter().filter(|row| row.role == "user").collect();
    assert_eq!(
        listed.iter().collect::<Vec<_>>(),
        users[users.len() - 3..].to_vec()
    );
    assert!(page.older && !page.newer);
    let covered = page.covered.unwrap();
    assert_eq!(covered.from, listed[0].ordinal);
    let counted: u64 = page
        .entries
        .iter()
        .map(|entry| match entry {
            Entry::Stretch(stretch) => stretch.messages,
            _ => 1,
        })
        .sum();
    assert_eq!(counted, covered.through + 1 - covered.from);
}

/// Nothing fits, so the answer would look through the whole chat.
#[tokio::test]
async fn an_outline_that_finds_nothing_ends_early() {
    let mut chat = Sealed::new(360).await;
    chat.cut(10).await;
    chat.seal().await;
    let request = json!({"select": {"any": [{"calls": ["nobody's tool"]}]}});
    let page = ask(&chat, request.clone()).await.unwrap();
    let covered = page.covered.unwrap();
    assert!(page.entries.is_empty() && page.older);
    let read = covered.through + 1 - covered.from;
    // The last blocks are read side by side.
    let most = READ_AT_MOST as u64 + SIDE_BY_SIDE as u64 * TOGETHER;
    assert!((READ_AT_MOST as u64..most).contains(&read));
    // What is at hand costs nothing, so the same question gets further.
    let page = ask(&chat, request).await.unwrap();
    assert!(page.covered.unwrap().from < covered.from);
}

/// The blocks that are read side by side hold each message once.
#[tokio::test]
async fn blocks_read_side_by_side_adjoin_each_other() {
    let (chat, sealed) = chat().await;
    let runner = &chat.rig.runner;
    let session = runner.session(&chat.rig.key).unwrap().unwrap();
    let asked = Asked {
        include: true,
        first: true,
    };
    let ends = runner.sealed_ends(&chat.rig.key, &session, 1, asked);
    let one = Chat {
        reference: &chat.rig.key,
        session: &session,
        border: ends.unwrap().remove(0),
        first: 1,
        end: 401,
    };
    let (from, to) = (3 * TOGETHER, sealed + 1);
    for backward in [false, true] {
        let (next, left) = if backward {
            (to - 2..to, 1..to - 2)
        } else {
            (1..TOGETHER, TOGETHER..to)
        };
        let mut blocks = runner.blocks_from(&one, next.clone(), &left, backward, 3);
        assert_eq!((blocks.len(), &blocks[0]), (3, &next));
        if backward {
            blocks.reverse();
        } else {
            assert_eq!(blocks[2].end, from);
        }
        assert!(blocks.windows(2).all(|two| two[0].end == two[1].start));
    }
}

#[tokio::test]
async fn numbers_that_the_chat_never_had_are_refused() {
    let (chat, _) = chat().await;
    let newest = ask(&chat, json!({"limit": 1}))
        .await
        .unwrap()
        .covered
        .unwrap()
        .through;
    for name in ["from_ordinal", "before_ordinal"] {
        let refused = ask(&chat, json!({name: newest + 1})).await.unwrap_err();
        assert_eq!(refused.code, "unknown_ordinal");
    }
    let first = ask(&chat, json!({"before_ordinal": 1})).await.unwrap();
    assert!(first.covered.is_none() && !first.older && !first.newer);
}

/// A run that goes on can still get its last message and the ends of its calls.
#[tokio::test]
async fn the_facts_of_a_running_turn_are_asked_for_again() {
    let (chat, sealed) = chat().await;
    let runner = &chat.rig.runner;
    let newest = ask(&chat, json!({"limit": 1}))
        .await
        .unwrap()
        .covered
        .unwrap()
        .through;
    let session = runner.session(&chat.rig.key).unwrap().unwrap();
    let kept = |ordinal: u64| {
        let found = runner
            .outlines
            .get(&chat.rig.key, &session, ordinal..ordinal + 1);
        found.is_some()
    };
    assert!(kept(newest), "no run goes on");
    runner.outlines.drop_chat(&chat.rig.key);
    let began = newest - 1;
    let run: RunRecord = serde_json::from_value(json!({
        "run_id": "goes-on", "lineage": session.lineage, "send_id": "goes-on-send",
        "state": "active", "started_at": 1000,
    }))
    .unwrap();
    let written = runner.store.write(&chat.rig.key, |tx| {
        tx.put_run(&run.run_id, &run)?;
        tx.tx.execute(
            "UPDATE harness_runner_entry SET run_id='goes-on' WHERE session_ref=?1 AND ordinal>=?2",
            rusqlite::params![tx.session_ref, began as i64],
        )
    });
    assert_eq!(written.unwrap(), 2);
    ask(&chat, json!({"limit": 5})).await.unwrap();
    assert!(!kept(newest) && !kept(began) && kept(began - 1));

    // The turn is a long one, and what it began with is already sealed.
    let written = runner.store.write(&chat.rig.key, |tx| {
        tx.tx.execute(
            "UPDATE harness_runner_entry SET run_id='goes-on' WHERE session_ref=?1 AND ordinal>=?2",
            rusqlite::params![tx.session_ref, sealed as i64 - 20],
        )
    });
    written.unwrap();
    runner.outlines.drop_chat(&chat.rig.key);
    ask(&chat, json!({})).await.unwrap();
    assert!(kept(sealed - 20) && kept(sealed) && !kept(sealed + 1));
}

/// An outline and the messages that it names, of a small chat that is sealed up to its newest turns,
/// for readers of both. `THALAMUS_OUTLINE_SAMPLES` names a folder to write them to.
#[tokio::test]
async fn the_published_samples_are_what_an_outline_answers() {
    let mut samples = std::collections::BTreeMap::new();
    for shape in [Shape::Opencode2, Shape::Pi, Shape::ClaudeCode] {
        let rows = shape.turns(0, 8, 2, 1_000);
        let kept = rows.len() / 4;
        let mut chat = Sealed::on(shape, rows).await;
        chat.cut(kept).await;
        chat.seal().await;
        let (runner, owner) = (&chat.rig.runner, owner(&chat));
        let mut add = |name: &str, request: &Value, reply: &str| {
            let reply: Value = serde_json::from_str(reply).unwrap();
            let both = json!({"request": request, "reply": reply});
            let text = serde_json::to_string_pretty(&both).unwrap() + "\n";
            samples.insert(format!("{}.{name}.json", shape.harness()), text);
        };
        let whole = json!({"from_ordinal": 1, "limit": 200});
        add(
            "outline-whole",
            &whole,
            &runner.outline(&owner, &whole).await.unwrap(),
        );
        let prompts = json!({"select": {"any": [{"roles": ["user"]}]}, "stretches": true,
            "limit": 200});
        let outline = runner.outline(&owner, &prompts).await.unwrap();
        add("outline-prompts", &prompts, &outline);
        let page: OutlinePage = serde_json::from_str(&outline).unwrap();
        let ordinals: Vec<u64> = messages(&page).iter().map(|row| row.ordinal).collect();
        let named = json!({"ordinals": ordinals, "sealed_first": true,
            "include_display_facts": true});
        add(
            "read-prompts",
            &named,
            &runner.read(&owner, &named).await.unwrap(),
        );
        assert_eq!(
            messages(&ask(&chat, whole.clone()).await.unwrap()),
            from_rows(&chat).await
        );
        let all = json!({"from_ordinal": 1, "limit": 200, "sealed_first": true,
            "include_display_facts": true});
        add(
            "read-whole",
            &all,
            &runner.read(&owner, &all).await.unwrap(),
        );
    }
    crate::runner::tests::check_samples(VECTORS, "THALAMUS_OUTLINE_SAMPLES", samples);
}

const VECTORS: &str = concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../thalamus-harness-module/test-vectors/thalamus-outline-v1.1"
);
