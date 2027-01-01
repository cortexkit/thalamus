//! A chat of which nothing is closed yet: it moves whole, with an empty list of parts.
use super::super::super::border::{entries, uncut_source_of, unprovided_source_of};
use super::*;
use cortexkit_role_compaction::move_list::{check, MoveList};

#[tokio::test]
async fn a_measured_request_before_the_first_view_can_fit_after_a_restart() {
    let (system, tools) = surface();
    for (limit, expected) in [(Some(123_000), true), (Some(122_999), false), (None, false)] {
        let (world, mut rig) = young(Shape::Opencode2, false).await;
        rig.step(&system, &tools).await;
        rig.reply();
        rig.index();
        assert!(rig.stored().views.applied.is_none());
        rig.runner = world.runner();
        let owner = owner_of(&rig);
        let request = freeze_request("young", "young/freeze", CLAUDE_CODE, limit);
        let answer = until_idle(&rig.runner, &owner, request).await.unwrap();
        assert_eq!(answer["sealed"]["fits"], expected, "{limit:?}: {answer}");
        assert_eq!(answer["sealed"]["size"], 123_000);
        assert_eq!(answer["sealed"]["parts"], json!([]));
    }
}

/// A chat of three turns. With `dropped` its view leaves out the results of two calls, long
/// before anything is summarized.
pub(super) async fn young(shape: Shape, dropped: bool) -> (World, Rig) {
    let rows = unlike_the_rigs(chat(shape, 3));
    let (world, mut rig) = around(uncut_source_of(shape, rows).await).await;
    if dropped {
        let page = entries(&rig, json!({"by": "after"})).await.unwrap();
        let mut drops = Vec::new();
        for entry in page["entries"].as_array().unwrap() {
            for part in entry["parts"].as_array().unwrap() {
                if part["kind"] == "tool" {
                    drops.push((entry["mid"].clone(), part["id"].clone()));
                }
            }
        }
        drops.truncate(2);
        assert_eq!(drops.len(), 2);
        rig.version += 1;
        let edits = drops.into_iter().map(|(mid, part)| {
            Edit::new(
                rig.version,
                EditOp::Drop {
                    mid: mid.as_str().unwrap().into(),
                    part: Some(part.as_str().unwrap().into()),
                },
            )
        });
        let view = View::seal(rig.version, edits.collect());
        let applied = rig
            .runner
            .compaction_serve(&rig.provider, "session.apply_view", json!({"view": view}))
            .await
            .unwrap();
        assert_eq!(applied["answer"], "accepted", "{applied}");
        let (system, tools) = surface();
        rig.step(&system, &tools).await;
        assert_eq!(rig.stored().views.applied.as_ref(), Some(&view));
    }
    (world, rig)
}

/// What the list says about the young chat in `rig`, whatever way it came.
fn assert_whole(list: &MoveList, rig: &Rig, case: &str) {
    check(list).unwrap();
    assert_eq!(list.border(), None, "{case}");
    assert!(json!(list).get("sealed_through").is_none(), "{case}");
    assert_eq!(list.messages[0].entry.ordinal, 1, "{case}");
    let ids = mids(rig);
    let sources = list
        .messages
        .iter()
        .flat_map(|row| row.source.iter().flatten());
    let named: BTreeSet<(u64, String)> = sources
        .map(|source| (source.ordinal, source.mid.clone()))
        .collect();
    let expected: BTreeSet<(u64, String)> = (1..).zip(ids.clone()).collect();
    assert_eq!(
        named, expected,
        "{case}: every message of the source is named"
    );
    assert_eq!(list.source_newest.ordinal, ids.len() as u64, "{case}");
    assert_eq!(list.view, rig.stored().views.applied, "{case}");
    let highest = numbers(rig)
        .iter()
        .filter_map(|row| row.2)
        .map(|row| row.1)
        .max();
    assert_eq!(list.tag_floor, highest, "{case}");
}

/// The provider's first view of the new session: the same calls dropped, and no cut.
fn uncut_view(list: &MoveList) -> View {
    let mut edits = Vec::new();
    let of = |mid: &str, part: &str| {
        let rows = list.messages.iter();
        rows.flat_map(|row| {
            let sources = row.source.iter().flatten();
            sources
                .filter(|source| source.mid == mid)
                .flat_map(|source| source.parts.iter())
                .filter(|found| found.id == part)
                .flat_map(|found| found.to.iter())
                .map(|to| (row.entry.mid.clone(), to.clone()))
        })
        .collect::<Vec<_>>()
    };
    for edit in list.view.iter().flat_map(|view| &view.edits) {
        let EditOp::Drop {
            mid,
            part: Some(part),
        } = &edit.op
        else {
            panic!("another edit: {edit:?}");
        };
        let to = of(mid, part);
        assert_eq!(to.len(), 1, "{mid} {part} is one part there");
        edits.extend(to.into_iter().map(|(mid, part)| {
            let part = Some(part);
            Edit::new(1, EditOp::Drop { mid, part })
        }));
    }
    without_broken_signatures(View::seal(1, edits), list)
}

/// Install the first view of what was imported and start the new session.
pub(super) async fn start_whole(world: &mut World, rig: &Rig, imported: &Value) -> (Intent, View) {
    let new = imported["session_ref_new"].as_str().unwrap();
    let (intent, ready) = rig.runner.test_staged_at(new).unwrap();
    let above = ready.unwrap().after_border.unwrap().resumes_above;
    let view = uncut_view(&list_of(world, &intent));
    let to = intent.setup_target(imported);
    let route = destination_route(&owner_of(rig), to, &intent.route_name());
    let params = json!({"view": view, "tag_checkpoint": above});
    call(&rig.runner, &route, INSTALL_FIRST_VIEW, params)
        .await
        .unwrap();
    started(world, rig, imported, intent, view)
}

/// The chat in its new session is like one that never moved: it depends on no part, its numbers
/// go on after the old ones, and what it closes begins a part at number 1.
async fn goes_on(rig: &mut Rig, old: &Rig, case: &str) {
    let (system, tools) = surface();
    let highest = |rig: &Rig| {
        numbers(rig)
            .iter()
            .filter_map(|row| row.2)
            .map(|row| row.1)
            .max()
    };
    let floor = highest(old).unwrap();
    rig.step(&system, &tools).await;
    let views = rig.stored().views;
    assert!(views.border.is_none() && views.moved.is_none(), "{case}");
    assert!(views.applied.is_some(), "{case}: its first view applies");
    let parts = rig.runner.store.read(&rig.key, |tx| {
        tx.tx.query_row(
            "SELECT COUNT(*) FROM harness_runner_closed_session WHERE session_ref=?1",
            [&rig.key],
            |row| row.get::<_, i64>(0),
        )
    });
    assert_eq!(parts.unwrap(), 0, "{case}");
    let there = numbers(rig);
    assert_eq!(there[0].0, 1, "{case}");
    let moved = there.len();
    take_turns(rig, 4).await;
    let next = numbers(rig)[moved..].iter().find_map(|row| row.2).unwrap();
    assert_eq!(next.0, floor + 1, "{case}: no old number is given again");
}

/// Summarize and cut off all but the newest messages.
pub(super) async fn close(rig: &mut Rig) {
    let (system, tools) = surface();
    let ids = mids(rig);
    rig.version += 1;
    let view = first_view(rig.version, &ids[ids.len() - 5]);
    let answer = rig
        .runner
        .compaction_serve(&rig.provider, "session.apply_view", json!({"view": view}))
        .await
        .unwrap();
    assert_eq!(answer["answer"], "accepted", "{answer}");
    rig.step(&system, &tools).await;
}

#[tokio::test]
async fn a_young_chat_moves_whole_and_closes_its_messages_later() {
    let (system, tools) = surface();
    for dropped in [false, true] {
        for (from, to) in [
            (Shape::Opencode2, Shape::ClaudeCode),
            (Shape::ClaudeCode, Shape::Opencode2),
        ] {
            let case = format!("{from:?} to {to:?}, dropped results: {dropped}");
            let (mut world, mut first) = young(from, dropped).await;
            let owner = owner_of(&first);
            let frozen = freeze(&first.runner, &owner, "one", to.harness())
                .await
                .unwrap();
            assert_eq!(frozen["sealed"]["parts"], json!([]), "{case}");
            assert_eq!(frozen["sealed"]["fits"], false, "{case}");
            first.runner = world.runner();
            let request = export_request("one", &frozen);
            let package = call(&first.runner, &owner, EXPORT, request).await.unwrap();
            assert_eq!(
                package["entries"],
                mids(&first).len(),
                "{case}: every message"
            );
            first.runner = world.runner();
            let route = destination_route(&owner, to.harness(), "chat-one");
            let request = import_request("one", to.harness(), &frozen, &package);
            let imported = call(&first.runner, &route, IMPORT, request.clone())
                .await
                .unwrap();
            first.runner = world.runner();
            let again = call(&first.runner, &route, IMPORT, request).await;
            assert_eq!(again.unwrap(), imported, "{case}");
            let (intent, _) = staged(&first);
            assert_whole(&list_of(&world, &intent), &first, &case);
            let (intent, view) = start_whole(&mut world, &first, &imported).await;
            first.runner = world.runner();
            let leave = json!({"move_id": "one", "request_key": "leave"});
            let left = call(&first.runner, &owner, LEAVE, leave).await;
            assert_eq!(left.unwrap(), json!({}), "{case}");
            assert_only_answers_what_was(&first).await;

            let mut second = chat_at(&world, &first, to, &intent, &view);
            goes_on(&mut second, &first, &case).await;
            // Nothing of it lies in the old session, which can go.
            dispatch(&first.runner, &owner, "session.release", json!({}))
                .await
                .unwrap();
            let released = first.runner.session(&first.key).unwrap().unwrap();
            assert!(released.released.is_some(), "{case}");

            // Its first messages close here, and from then on it needs them to move.
            close(&mut second).await;
            let ids = mids(&second);
            let back = move_chat(&mut world, &mut second, "two", from.harness()).await;
            assert_left(&second).await;
            let parts = sealed_parts(&back.frozen);
            assert_eq!(parts.len(), 1, "{case}");
            assert_eq!((parts[0].first, parts[0].tag_before), (1, 0), "{case}");
            let mut third = chat_at(&world, &second, from, &back.intent, &back.view);
            third.step(&system, &tools).await;
            let last = border_of(&back.frozen);
            let read = closed_messages(&third.runner, &owner_of(&third), last).await;
            let read: Vec<_> = read.into_iter().map(|row| row.1).collect();
            assert_eq!(read, ids[..last as usize], "{case}");
        }
    }
}

#[tokio::test]
async fn a_young_chat_goes_to_another_runner_and_comes_back() {
    let (system, tools) = surface();
    for dropped in [false, true] {
        for (from, to) in [
            (Shape::Opencode2, Shape::ClaudeCode),
            (Shape::ClaudeCode, Shape::Opencode2),
        ] {
            let case = format!("{from:?} to {to:?}, dropped results: {dropped}");
            let (mut world, mut first) = young(from, dropped).await;
            let (frozen, package) = go_there(&world, &mut first, "one").await;
            assert_eq!(frozen["sealed"]["parts"], json!([]), "{case}");
            assert_only_answers_what_was(&first).await;
            let (header, messages) = decoded(&package.bytes);
            assert_eq!(json!(header)["sealed"], json!({"parts": []}), "{case}");
            assert_eq!(messages[0].source_entry, 1, "{case}");
            assert_eq!(messages.len(), mids(&first).len(), "{case}");

            let request = serve_theirs(&world, theirs(&package, |_| {}), "two", to.harness());
            let route = import_route(&first, "two", to.harness());
            let imported = call(&first.runner, &route, IMPORT, request).await.unwrap();
            assert_eq!(mine(&world), 0, "{case}");
            first.runner = world.runner();
            let new = imported["session_ref_new"].as_str().unwrap();
            let (intent, _) = first.runner.test_staged_at(new).unwrap();
            let list = list_of(&world, &intent);
            assert_whole(&list, &first, &case);
            assert_eq!(list.source_session, THEIR_SESSION, "{case}");
            let (intent, view) = start_whole(&mut world, &first, &imported).await;
            let mut second = chat_at(&world, &first, to, &intent, &view);
            goes_on(&mut second, &first, &case).await;

            // It goes there again with its first part, and comes back with it.
            close(&mut second).await;
            let ids = mids(&second);
            let (frozen, package) = go_there(&world, &mut second, "three").await;
            assert_left(&second).await;
            let parts = sealed_parts(&frozen);
            check_successor(&[], &parts).unwrap();
            assert_eq!((parts.len(), parts[0].first), (1, 1), "{case}");
            let request = serve_theirs(&world, theirs(&package, |_| {}), "four", from.harness());
            let route = import_route(&second, "four", from.harness());
            let imported = call(&second.runner, &route, IMPORT, request).await.unwrap();
            let (intent, view) = start(&mut world, &second, &imported, FirstCut::Translated).await;
            let mut third = chat_at(&world, &second, from, &intent, &view);
            third.step(&system, &tools).await;
            let last = border_of(&frozen);
            let read = closed_messages(&third.runner, &owner_of(&third), last).await;
            let read: Vec<_> = read.into_iter().map(|row| row.1).collect();
            assert_eq!(read, ids[..last as usize], "{case}");
        }
    }
}

/// Say in `package` that its last reply and what follows it are the end of one turn. The rig's
/// messages belong to no turn, and a call at the end of another runner's package needs that word.
fn ends_its_turn(package: &mut Package) {
    let lines: Vec<&[u8]> = package.bytes.split(|byte| *byte == b'\n').collect();
    let mut rows: Vec<Value> = lines
        .iter()
        .filter(|line| !line.is_empty())
        .map(|line| serde_json::from_slice(line).unwrap())
        .collect();
    let reply = rows.iter().rposition(|row| row["role"] == "assistant");
    let turn = &mut rows[reply.unwrap()..];
    let last = turn.len() - 1;
    for (at, row) in turn.iter_mut().enumerate() {
        row["facts"]["run"] =
            json!({"run_id": "stopped", "episode": "stopped", "final": at == last});
    }
    package.bytes = rows
        .iter()
        .flat_map(|row| format!("{row}\n").into_bytes())
        .collect();
}

/// Somebody who stops two turns before their answers leaves two prompts at the end of the chat.
/// One who stops a turn during a call leaves the call and its result there.
#[tokio::test]
async fn a_chat_that_ends_with_stopped_turns_moves_as_it_is() {
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        for (elsewhere, call_last) in [(false, false), (true, false), (false, true), (true, true)] {
            let case = format!(
                "{from:?} to {to:?}, from another runner: {elsewhere}, a call last: {call_last}"
            );
            let mut rows = unlike_the_rigs(chat(from, 2));
            let at = |n: usize| 1_000 + 10 * n as u64;
            for _ in 0..2 {
                let n = rows.len();
                rows.extend(from.prompt(n, at(n)));
            }
            if call_last {
                let n = rows.len();
                rows.extend(from.step(n, at(n)));
            }
            let (mut world, mut first) = around(uncut_source_of(from, rows).await).await;
            let imported = if elsewhere {
                let (_, package) = go_there(&world, &mut first, "one").await;
                let mut package = theirs(&package, |_| {});
                if call_last {
                    ends_its_turn(&mut package);
                }
                let request = serve_theirs(&world, package, "two", to.harness());
                let route = import_route(&first, "two", to.harness());
                call(&first.runner, &route, IMPORT, request).await
            } else {
                let owner = owner_of(&first);
                let frozen = freeze(&first.runner, &owner, "one", to.harness())
                    .await
                    .unwrap();
                let request = export_request("one", &frozen);
                let package = call(&first.runner, &owner, EXPORT, request).await.unwrap();
                let route = destination_route(&owner, to.harness(), "chat-one");
                let request = import_request("one", to.harness(), &frozen, &package);
                call(&first.runner, &route, IMPORT, request).await
            };
            let imported = imported.unwrap_or_else(|refused| panic!("{case}: {refused:?}"));
            let new = imported["session_ref_new"].as_str().unwrap();
            let (intent, _) = first.runner.test_staged_at(new).unwrap();
            let list = list_of(&world, &intent);
            assert_whole(&list, &first, &case);
            let tail = || list.messages.iter().rev();
            // A message that only holds a call's result has no parts of its own.
            let after =
                tail().take_while(|row| row.entry.role != Role::User || row.entry.parts.is_empty());
            let after = after.count();
            assert_eq!(after > 0, call_last, "{case}: the call comes along");
            let last: Vec<_> = tail().skip(after).take(2).collect();
            for row in &last {
                assert_eq!(row.entry.role, Role::User, "{case}");
                assert_eq!(row.entry.parts.len(), 1, "{case}: each prompt stands alone");
            }
            assert_ne!(last[0].entry.mid, last[1].entry.mid, "{case}");
            let (intent, view) = start_whole(&mut world, &first, &imported).await;
            let mut second = chat_at(&world, &first, to, &intent, &view);
            goes_on(&mut second, &first, &case).await;
        }
    }
}

/// Pi and Antigravity have no rig here that goes on, so the staged chat is the end of this test.
#[tokio::test]
async fn a_young_chat_is_staged_on_every_other_harness() {
    for to in [PI, ANTIGRAVITY] {
        let (world, rig) = young(Shape::Opencode2, true).await;
        let owner = owner_of(&rig);
        let frozen = freeze(&rig.runner, &owner, "one", to).await.unwrap();
        let request = export_request("one", &frozen);
        let package = call(&rig.runner, &owner, EXPORT, request).await.unwrap();
        let route = destination_route(&owner, to, "chat-one");
        let request = import_request("one", to, &frozen, &package);
        call(&rig.runner, &route, IMPORT, request).await.unwrap();
        let (intent, ready) = staged(&rig);
        let list = list_of(&world, &intent);
        assert_whole(&list, &rig, to);
        let above = ready.after_border.unwrap().resumes_above;
        let params = json!({"view": uncut_view(&list), "tag_checkpoint": above});
        call(&rig.runner, &route, INSTALL_FIRST_VIEW, params)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn sealed_packages_carry_turn_end_stamps_only_when_enabled() {
    for stamps in [false, true] {
        let (world, mut rig) = young(Shape::Opencode2, false).await;
        let mid = &mids(&rig)[1];
        rig.runner.set_turn_end_stamps(stamps);
        rig.runner.store.write(&rig.key, |tx| {
            // The rig indexes a transcript without roles. A stored stamp belongs to a reply.
            tx.tx.execute("UPDATE harness_runner_entry SET role='assistant' WHERE session_ref=?1 AND mid=?2", rusqlite::params![rig.key, mid])?;
            tx.tx.execute("INSERT INTO harness_runner_imported_display VALUES (?1,'turn_end_word',?2,'null')", rusqlite::params![rig.key, mid])?;
            Ok(())
        }).unwrap();
        // Move through another runner so the import reads the exported bytes instead of the
        // local transcript. The exported package is where the feature gate applies.
        let (_, package) = go_there(&world, &mut rig, "one").await;
        let request = serve_theirs(&world, theirs(&package, |_| {}), "two", CLAUDE_CODE);
        let route = import_route(&rig, "two", CLAUDE_CODE);
        let imported = call(&rig.runner, &route, IMPORT, request).await.unwrap();
        let reference = imported["session_ref_new"].as_str().unwrap();
        let stored: Vec<u8> = rig
            .runner
            .store
            .read(reference, |tx| {
                tx.tx.query_row(
                    "SELECT snapshot FROM harness_runner_pending_import WHERE session_ref=?1",
                    [reference],
                    |row| row.get(0),
                )
            })
            .unwrap();
        let value: Value = serde_json::from_slice(&stored).unwrap();
        let messages = &value["tables"]["harness_runner_moved_message"];
        let beside = messages["columns"]
            .as_array()
            .unwrap()
            .iter()
            .position(|column| column == "beside")
            .unwrap();
        let words: Vec<Value> = messages["rows"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(|row| row[beside].as_str())
            .map(|facts| serde_json::from_str::<Value>(facts).unwrap())
            .filter_map(|facts| facts.get("turn_end_word").cloned())
            .collect();
        assert_eq!(words, if stamps { vec![Value::Null] } else { vec![] });
    }
}

/// A view that cuts before any message can stay behind leaves the chat without a border, and
/// so does a chat whose parts are known but whose border isn't. Neither may move as if nothing
/// had been closed.
#[tokio::test]
async fn only_a_chat_that_never_closed_anything_has_an_empty_list() {
    let (system, tools) = surface();
    let (_world, mut rig) = young(Shape::Opencode2, false).await;
    let rows = mids(&rig).len();
    rig.hand_over(rows - 1).await;
    rig.step(&system, &tools).await;
    let owner = owner_of(&rig);
    let refused = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_history_unavailable");
    assert_eq!(refused.detail, Some(json!({"reason":"unsupported"})));
    rig.runner.check_move_intake(&rig.key).unwrap();

    rig.hand_over(per_turn(Shape::Opencode2)).await;
    rig.step(&system, &tools).await;
    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    assert_eq!(frozen["idle"], true);
    assert!(!sealed_parts(&frozen).is_empty());

    let (sealed, source) = usual(Shape::Opencode2).await;
    let frozen = freeze(&source.runner, &owner_of(&source), "one", CLAUDE_CODE)
        .await
        .unwrap();
    let part = sealed_parts(&frozen).remove(0);
    let (world, mut rig) = young(Shape::Opencode2, false).await;
    rig.take_sealed(&sealed.root().join("closed-history"), &part);
    rig.runner = world.runner();
    let refused = freeze(&rig.runner, &owner_of(&rig), "two", CLAUDE_CODE)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "sealed_history_unavailable", "{refused:?}");
}

/// A package without a part whose view cuts contradicts itself.
#[tokio::test]
async fn an_empty_list_with_a_cut_is_refused() {
    let (world, mut rig) = young(Shape::Opencode2, false).await;
    let (_, package) = go_there(&world, &mut rig, "one").await;
    let mid = mids(&rig)[3].clone();
    let package = theirs(&package, |header| {
        header.compaction.as_mut().unwrap().view = Some(json!(first_view(3, &mid)));
    });
    let request = serve_theirs(&world, package, "two", CLAUDE_CODE);
    let route = import_route(&rig, "two", CLAUDE_CODE);
    let refused = call(&rig.runner, &route, IMPORT, request)
        .await
        .unwrap_err();
    assert_eq!(refused.code, "harness_move_package_invalid");
    assert_eq!(
        refused.detail,
        Some(json!({"reason": "invalid_compaction"}))
    );
    assert_nothing_staged(&world, &route, "a cut without a part");
}

/// A chat without a compaction provider also moves between this runner's own harnesses. Nobody
/// gives it a first view, so its new session starts without one.
#[tokio::test]
async fn a_young_chat_without_a_compaction_provider_starts_without_a_view() {
    let rows = unlike_the_rigs(chat(Shape::Opencode2, 3));
    let rig = unprovided_source_of(Shape::Opencode2, rows).await;
    let (mut world, rig) = around(rig).await;
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    assert_eq!(frozen["sealed"]["parts"], json!([]));
    let request = export_request("one", &frozen);
    let package = call(&rig.runner, &owner, EXPORT, request).await.unwrap();
    let route = import_route(&rig, "one", CLAUDE_CODE);
    let request = import_request("one", CLAUDE_CODE, &frozen, &package);
    let imported = call(&rig.runner, &route, IMPORT, request).await.unwrap();
    assert!(imported.get("list").is_none(), "{imported}");
    let view = json!({"view": View::seal(1, Vec::new())});
    let refused = call(&rig.runner, &route, INSTALL_FIRST_VIEW, view).await;
    assert_eq!(refused.unwrap_err().code, "install_view_refused");
    let runner = rig.runner.clone();
    let started = host_start(&mut world, &runner, &route, false).await;
    assert_eq!(started.unwrap()["started"], true);
}

/// The lists of the young chat with two dropped results, as other modules read them
/// (`test-vectors/thalamus-move-list-v2.3`): once between this runner's harnesses, once from
/// another runner's package. With `THALAMUS_YOUNG_LIST_DIR` set they are written there instead.
#[tokio::test]
async fn the_young_chats_lists_match_the_published_samples() {
    let (world, mut rig) = young(Shape::Opencode2, true).await;
    let owner = owner_of(&rig);
    let frozen = freeze(&rig.runner, &owner, "one", CLAUDE_CODE)
        .await
        .unwrap();
    let request = export_request("one", &frozen);
    let package = call(&rig.runner, &owner, EXPORT, request).await.unwrap();
    let route = destination_route(&owner, CLAUDE_CODE, "chat-one");
    let request = import_request("one", CLAUDE_CODE, &frozen, &package);
    call(&rig.runner, &route, IMPORT, request).await.unwrap();
    let here = list_of(&world, &staged(&rig).0);
    let abort = json!({"move_id": "one", "request_key": "abort"});
    call(&rig.runner, &owner, ABORT, abort).await.unwrap();

    let (_, package) = go_there(&world, &mut rig, "two").await;
    let request = serve_theirs(&world, theirs(&package, |_| {}), "three", CLAUDE_CODE);
    let route = import_route(&rig, "three", CLAUDE_CODE);
    let imported = call(&rig.runner, &route, IMPORT, request).await.unwrap();
    let new = imported["session_ref_new"].as_str().unwrap();
    let there = list_of(&world, &rig.runner.test_staged_at(new).unwrap().0);

    let samples = [
        (
            "young-opencode2-to-claude-code.json",
            here,
            include_str!("../../../../test-vectors/thalamus-move-list-v2.3/young-opencode2-to-claude-code.json"),
        ),
        (
            "young-broca-to-claude-code.json",
            there,
            include_str!("../../../../test-vectors/thalamus-move-list-v2.3/young-broca-to-claude-code.json"),
        ),
    ];
    for (name, mut list, published) in samples {
        assert_whole(&list, &rig, name);
        // The test's project folder differs from run to run.
        list.project.as_mut().unwrap().root = "/synthetic/project".into();
        let written = serde_json::to_string(&list).unwrap() + "\n";
        if let Some(folder) = std::env::var_os("THALAMUS_YOUNG_LIST_DIR") {
            std::fs::write(Path::new(&folder).join(name), written).unwrap();
        } else {
            assert_eq!(written, published, "{name}");
        }
    }
}
