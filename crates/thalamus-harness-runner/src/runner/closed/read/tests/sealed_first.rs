//! Reads that want the sealed form first, of a chat whose harness still has every message.
use super::*;

async fn ask(chat: &Sealed, history: bool, params: Value) -> Result<Value, Refusal> {
    let (runner, owner) = (&chat.rig.runner, chat.owner());
    let page = if history {
        runner.history(&owner, &params).await?
    } else {
        runner.read(&owner, &params).await?
    };
    Ok(serde_json::from_str(&page).unwrap())
}

/// The number and the id of each message of `page`.
fn names(page: &Value) -> Vec<(u64, String)> {
    let rows = page["messages"].as_array().unwrap().iter();
    rows.map(|row| {
        let mid = row["mid"].as_str().unwrap();
        (row["ordinal"].as_u64().unwrap(), mid.to_owned())
    })
    .collect()
}

/// Every message of the chat, read forwards in pages of four, and whether each page said that
/// its rows are closed ones.
async fn forwards(chat: &Sealed, sealed_first: bool) -> Vec<(Value, bool)> {
    let (mut pages, mut next) = (Vec::new(), json!(1));
    while !next.is_null() {
        let mut request = json!({"from_ordinal": next, "limit": 4});
        if sealed_first {
            request["sealed_first"] = json!(true);
        }
        let page = ask(chat, false, request).await.unwrap();
        next = page["next_from_ordinal"].clone();
        let closed = page["row_shape"] == "broca";
        pages.push((page, closed));
    }
    pages
}

#[tokio::test]
async fn every_sealed_message_is_a_closed_row_and_nothing_else_changes() {
    let (chat, border) = sealed().await;
    let plain = forwards(&chat, false).await;
    for (page, closed) in &plain {
        assert!(!closed && page.get("sealed_through").is_none(), "{page}");
    }
    // The harness isn't asked for what is sealed.
    let pages = forwards(&chat, true).await;
    for (page, closed) in &pages {
        assert_eq!(page["sealed_through"], border.ordinal);
        let sealed = numbers(page).iter().all(|n| *n <= border.ordinal);
        let open = numbers(page).iter().all(|n| *n > border.ordinal);
        assert!(if *closed { sealed } else { open }, "{page}");
    }
    assert!(pages.iter().any(|(_, closed)| *closed) && !pages.last().unwrap().1);
    let all = |pages: &[(Value, bool)]| -> Vec<_> {
        pages.iter().flat_map(|(page, _)| names(page)).collect()
    };
    assert_eq!(all(&pages), all(&plain));
    assert_eq!(pages[0].0["history_version"], plain[0].0["history_version"]);

    chat.rig.host.messages_fail.store(true, Ordering::SeqCst);
    let page = ask(
        &chat,
        false,
        json!({"from_ordinal": 2, "limit": 3, "sealed_first": true}),
    );
    assert_eq!(numbers(&page.await.unwrap()), [2, 3, 4]);
}

#[tokio::test]
async fn the_newest_messages_stop_at_the_sealed_ones() {
    let (chat, border) = sealed().await;
    let newest = ask(&chat, false, json!({"limit": 200, "sealed_first": true}));
    let newest = newest.await.unwrap();
    assert_eq!(newest["sealed_through"], border.ordinal);
    let head = chat.rig.runner.head(&chat.owner(), &json!({})).await;
    assert_eq!(head.unwrap()["sealed_through"], border.ordinal);
    assert_eq!(numbers(&newest)[0], border.ordinal + 1);
    assert_eq!(newest.get("row_shape"), None);
    // After a sealed message that the harness has, too.
    let third = ask(&chat, false, json!({"from_ordinal": 3, "limit": 1}))
        .await
        .unwrap();
    let after = json!({"after_mid": third["messages"][0]["mid"], "limit": 2,
        "history_version": third["history_version"], "sealed_first": true});
    let after = ask(&chat, false, after).await.unwrap();
    assert_eq!(
        (numbers(&after), &after["row_shape"]),
        (vec![4, 5], &json!("broca"))
    );
    let after = json!({"after_mid": border.mid, "limit": 1,
        "history_version": third["history_version"], "sealed_first": true});
    let after = ask(&chat, false, after).await.unwrap();
    assert_eq!(numbers(&after), [border.ordinal + 1]);
}

#[tokio::test]
async fn a_history_runs_through_both_forms_in_both_directions() {
    let (chat, border) = sealed().await;
    for display in [false, true] {
        for (start, on) in [(json!({"from_ordinal": 1}), "newer"), (json!({}), "older")] {
            let mut whole = Vec::new();
            for sealed_first in [false, true] {
                let (mut read, mut request) = (Vec::new(), start.clone());
                loop {
                    request["limit"] = json!(4);
                    if sealed_first {
                        request["sealed_first"] = json!(true);
                    }
                    if display {
                        request["form"] = json!("display");
                    }
                    let page = ask(&chat, true, request).await.unwrap();
                    let through = sealed_first.then_some(border.ordinal);
                    assert_eq!(page["sealed_through"].as_u64(), through);
                    let found = names(&page);
                    let at = if on == "older" { 0 } else { read.len() };
                    read.splice(at..at, found);
                    if page[on].is_null() {
                        break;
                    }
                    request = json!({"cursor": page[on]});
                }
                whole.push(read);
            }
            assert_eq!(whole[0], whole[1], "{on}, display {display}");
            assert!(whole[0].len() as u64 > border.ordinal);
        }
    }
}

/// The chat is summarized again while somebody scrolls. What they hold stays right, and so does
/// the place where they are.
#[tokio::test]
async fn a_cursor_beside_a_sealed_message_outlives_the_next_summary() {
    let (mut chat, border) = sealed().await;
    let request = json!({"before_ordinal": border.ordinal, "limit": 3, "sealed_first": true});
    let page = ask(&chat, true, request).await.unwrap();
    let version = page["history_version"].clone();
    chat.cut(5).await;
    chat.seal().await;
    let moved = chat.part().reference.unwrap().through;
    assert!(moved.ordinal > border.ordinal);
    let request = json!({"cursor": page["older"], "limit": 3, "sealed_first": true});
    let older = ask(&chat, true, request).await.unwrap();
    assert_eq!(older["sealed_through"], moved.ordinal);
    assert_eq!(older["history_version"], version);
    assert_eq!(numbers(&older).last(), Some(&(numbers(&page)[0] - 1)));
}

/// The harness still has these messages, so files that can't be read hide nothing.
#[tokio::test]
async fn the_harness_answers_when_the_files_cannot() {
    let (chat, border) = sealed().await;
    let mut chat = chat;
    chat.rig.restart();
    chat.vault.0.store(true, Ordering::SeqCst);
    chat.rig
        .runner
        .set_closed_files(super::super::super::files::ClosedFiles::new(
            chat.folder.path(),
            Arc::new(chat.vault.clone()),
        ));
    for history in [false, true] {
        let request = json!({"from_ordinal": 1, "limit": 3, "sealed_first": true});
        let page = ask(&chat, history, request).await.unwrap();
        assert_eq!(page["sealed_through"], 0);
        assert_eq!(page.get("row_shape"), None);
        assert_eq!(numbers(&page), [1, 2, 3]);
    }
    chat.vault.0.store(false, Ordering::SeqCst);
    let page = ask(
        &chat,
        false,
        json!({"from_ordinal": 1, "limit": 3, "sealed_first": true}),
    );
    assert_eq!(page.await.unwrap()["sealed_through"], border.ordinal);
}

/// An undo took the last sealed message back, and the part isn't written again yet.
#[tokio::test]
async fn a_sealed_end_that_was_undone_is_not_served() {
    let (chat, border) = sealed().await;
    let renamed = chat.rig.runner.store.write(&chat.rig.key, |tx| {
        tx.tx.execute(
            "UPDATE harness_runner_entry SET mid='another' WHERE session_ref=?1 AND ordinal=?2",
            params![tx.session_ref, border.ordinal as i64],
        )
    });
    assert_eq!(renamed.unwrap(), 1);
    let request = json!({"from_ordinal": 1, "limit": 2, "sealed_first": true});
    let page = ask(&chat, false, request).await.unwrap();
    assert_eq!(
        (numbers(&page), &page["sealed_through"]),
        (vec![1, 2], &json!(0))
    );
}

#[tokio::test]
async fn a_chat_that_changed_its_harness_goes_on_sealing_after_that_border() {
    let (mut chat, border) = sealed().await;
    cross(&mut chat, &border).await;
    let request = json!({"from_ordinal": border.ordinal, "limit": 4, "sealed_first": true});
    let page = ask(&chat, false, request).await.unwrap();
    assert_eq!(
        (numbers(&page), &page["row_shape"]),
        (vec![border.ordinal], &json!("broca"))
    );
    assert_eq!(page["sealed_through"], border.ordinal);
    for wrong in [json!("yes"), json!(1)] {
        let refused = ask(&chat, false, json!({"sealed_first": wrong})).await;
        assert_eq!(refused.unwrap_err().code, "invalid_params");
    }
}

/// An outline names messages far apart, and a reader gets just these.
#[tokio::test]
async fn a_page_holds_exactly_the_messages_asked_for() {
    let (chat, border) = sealed().await;
    let last = border.ordinal;
    let wanted = [2, 3, 7, last, last + 1, last + 4];
    let facts = json!({"include_display_facts": true, "media": "media_refs"});
    let with = |more: Value| {
        let mut request = facts.clone();
        let more = more.as_object().unwrap().clone();
        request.as_object_mut().unwrap().extend(more);
        request
    };
    for sealed_first in [false, true] {
        let request = |ordinals: &[u64]| {
            let mut request = with(json!({"ordinals": ordinals}));
            if sealed_first {
                request["sealed_first"] = json!(true);
            }
            request
        };
        // One page has one form of row, so the messages after the seal come on a page of their
        // own. The harness still has every message in its form.
        let pages: &[(&[u64], Value)] = if sealed_first {
            &[(&wanted[..4], json!(last + 1)), (&wanted[4..], Value::Null)]
        } else {
            &[(&wanted, Value::Null)]
        };
        let mut rest = &wanted[..];
        for (numbered, next) in pages {
            let page = ask(&chat, false, request(rest)).await.unwrap();
            assert_eq!(
                (&numbers(&page)[..], &page["next_ordinal"]),
                (*numbered, next)
            );
            assert!(page["next_from_ordinal"].is_null());
            let sealed = sealed_first && numbered[0] <= last;
            assert_eq!(
                page["row_shape"],
                if sealed { json!("broca") } else { Value::Null }
            );
            assert_eq!(
                page["sealed_through"].as_u64(),
                sealed_first.then_some(last)
            );
            // Each message is the one that an ordinary page shows.
            for row in page["messages"].as_array().unwrap() {
                let mut plain = with(json!({"from_ordinal": row["ordinal"], "limit": 1}));
                if sealed_first {
                    plain["sealed_first"] = json!(true);
                }
                let plain = ask(&chat, false, plain).await.unwrap();
                assert_eq!(&plain["messages"][0], row);
                assert_eq!(plain["head"], page["head"]);
            }
            rest = &rest[numbered.len()..];
        }

        // The first one comes however long it is, and the page names the next one.
        let mut short = request(&wanted);
        short["max_bytes"] = json!(1);
        let page = ask(&chat, false, short).await.unwrap();
        assert_eq!(
            (numbers(&page), &page["next_ordinal"]),
            (vec![2], &json!(3))
        );
        let mut short = request(&wanted);
        let two = ask(&chat, false, request(&wanted[..2])).await.unwrap();
        short["max_bytes"] = json!(two.to_string().len() + 60);
        let page = ask(&chat, false, short).await.unwrap();
        assert_eq!(
            (numbers(&page), &page["next_ordinal"]),
            (vec![2, 3], &json!(7))
        );

        for unknown in [&[0, 2][..], &[2, 10_000], &[10_000]] {
            let beyond = ask(&chat, false, request(unknown)).await.unwrap_err();
            assert_eq!(beyond.code, "unknown_ordinal", "{unknown:?}");
        }
        let many: Vec<u64> = (1..=201).collect();
        for wrong in [
            json!({"ordinals": []}),
            json!({"ordinals": [3, 2]}),
            json!({"ordinals": [2, 2]}),
            json!({"ordinals": many}),
            json!({"ordinals": [2], "from_ordinal": 2}),
            json!({"ordinals": [2], "after_mid": "one", "history_version": 1}),
            json!({"ordinals": [2], "view": "raw"}),
            json!({"ordinals": [2], "limit": 1}),
        ] {
            let refused = ask(&chat, false, wrong).await.unwrap_err();
            assert_eq!(refused.code, "invalid_params");
            assert_eq!(refused.detail.unwrap()["field"], "ordinals");
        }
    }
}

/// A message that was never meant for the person, in a page that names it.
#[tokio::test]
async fn a_message_that_was_left_out_has_no_number_to_ask_for() {
    let (chat, _) = sealed().await;
    let third = ask(&chat, false, json!({"from_ordinal": 3, "limit": 1}))
        .await
        .unwrap();
    let mid = third["messages"][0]["mid"].as_str().unwrap().to_owned();
    chat.rig.leave_behind([mid]);
    for sealed_first in [false, true] {
        let request = json!({"ordinals": [2, 3, 4], "sealed_first": sealed_first});
        let refused = ask(&chat, false, request).await.unwrap_err();
        assert_eq!(refused.code, "unknown_ordinal");
    }
}

/// Only the sealed files have the messages before a change of harness.
#[tokio::test]
async fn named_messages_of_a_moved_chat_need_a_reader_that_knows_closed_rows() {
    let (mut chat, border) = sealed().await;
    cross(&mut chat, &border).await;
    let last = border.ordinal;
    let wanted = json!([2, last, last + 1]);
    let refused = ask(&chat, false, json!({"ordinals": wanted})).await;
    let plain = ask(&chat, false, json!({"from_ordinal": 2})).await;
    let (refused, plain) = (refused.unwrap_err(), plain.unwrap_err());
    assert_eq!((refused.code, refused.detail), (plain.code, plain.detail));

    let request = json!({"ordinals": wanted, "include_sealed": true});
    let page = ask(&chat, false, request).await.unwrap();
    assert_eq!(numbers(&page), [2, last]);
    assert_eq!(page["next_ordinal"], last + 1);
    assert_eq!(page["row_shape"], "broca");
    // What the harness has needs no such reader.
    let page = ask(&chat, false, json!({"ordinals": [last + 1, last + 2]}));
    assert_eq!(numbers(&page.await.unwrap()), [last + 1, last + 2]);
    let unknown = json!({"ordinals": [0, 2], "include_sealed": true});
    let unknown = ask(&chat, false, unknown).await.unwrap_err();
    assert_eq!(unknown.code, "unknown_ordinal");
}
