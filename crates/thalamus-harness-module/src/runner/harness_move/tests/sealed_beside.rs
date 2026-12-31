//! What stands beside the messages in use, read before a switch, after it and after the way
//! back: who sent them, when they were written, which run they belong to, their calls' keys.
use super::*;

const RUN: &str = "run_before_the_switch";

fn row_id(row: &Value) -> String {
    row["id"].as_str().unwrap().to_owned()
}

/// A delivered send that wrote message `mid`, or rode on one of its calls. `extra` are members
/// of its record.
fn delivered(world: &World, rig: &Rig, mid: &str, sender: &str, id: &str, extra: Value) {
    let receipt = json!({"state":{"state":"landed"},"host_metadata":{"message_id":mid}});
    let rides = extra["ordered"].is_object();
    if !rides {
        let row = rusqlite::params![format!("delivery_{id}"), rig.key, receipt.to_string()];
        world
            .store
            .with_conn(|conn| {
                conn.execute(
                    "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,
                        caller_id) VALUES (?1,?2,'landed',?3,'rig',?1)",
                    row,
                )
                .map(drop)
            })
            .unwrap();
    }
    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    let mut send = json!({"send_id":id,"lineage":session.lineage,"fields":{},"delivery":"prompt",
        "ordered":{"modes":[],"sender":sender,"dedupe_key":null,"expires_at_ms":null,
            "landed_as":null,"tool_result":null},
        "run_id":RUN,"delivery_id":format!("delivery_{id}"),"state":"accepted","first":false,
        "accepted_at":1});
    let own = send.as_object_mut().unwrap();
    own.extend(extra.as_object().unwrap().clone());
    rig.runner
        .store
        .write(&rig.key, |tx| tx.put_send(id, &send))
        .unwrap();
}

/// The calls of `row`: each one's id and the position of its block.
fn calls_of(row: &Value) -> Vec<(String, u64)> {
    let blocks = row["message"]["content"]
        .as_array()
        .or(row["content"].as_array());
    blocks
        .into_iter()
        .flatten()
        .zip(0u64..)
        .filter(|(block, _)| matches!(block["type"].as_str(), Some("tool" | "tool_use")))
        .map(|(block, at)| (block["id"].as_str().unwrap().to_owned(), at))
        .collect()
}

/// Two turns in use after the border. A module wrote the first one's prompt, which has a photo.
/// An app sent the second one's, in which a module replaced a word; it is one ended run, whose second call failed, and a module's
/// notice went out with the result of its first.
pub(super) async fn chat_with_records(shape: Shape) -> (World, Rig) {
    let turn = per_turn(shape);
    let mut rows = chat(shape, 9);
    for row in &mut rows[8 * turn..] {
        if let Some(blocks) = row["content"].as_array_mut() {
            for block in blocks.iter_mut().filter(|block| block["type"] == "tool") {
                block["time"] = json!({"created":7,"ran":8,"completed":9});
            }
        }
    }
    // The last call of the newest turn failed.
    if shape == Shape::ClaudeCode {
        rows[9 * turn - 2]["message"]["content"][0]["is_error"] = json!(true);
    } else {
        rows[9 * turn - 2]["content"][2]["state"] = json!({"status":"error",
            "input":{"command":"false"},"error":{"type":"tool.error","message":"It failed."}});
    }
    let (world, rig) = world(shape, rows, 2 * turn).await;
    let rows = rig.host.rows.lock().unwrap().clone();
    let marks = json!({"speaks_for":{"agent_id":"other-agent","name":"Other"},"notice":true,
        "keep":true});
    delivered(
        &world,
        &rig,
        &row_id(&rows[7 * turn]),
        "report-module",
        "report",
        json!({"marks":marks,"notice_maps":true}),
    );
    let asked = &rows[8 * turn..];
    delivered(
        &world,
        &rig,
        &row_id(&asked[0]),
        "prefrontal-core",
        "typed",
        json!({"client_message_id":"typed-1","changed_by":["hide-phones"]}),
    );
    let mid = row_id(&asked[1]);
    let (call, at) = calls_of(&asked[1]).remove(0);
    let landing = json!({"mid":mid,"part":at,"call_key":format!("{mid}/{call}"),
        "rendered":"A note.","entry_mid":"ride-entry","entry":"{}","at":5});
    delivered(
        &world,
        &rig,
        &mid,
        "room-module",
        "ride",
        json!({"delivery":"tool_result","delivered":{"as":"step","ref":landing["call_key"]},
            "ordered":{"modes":["tool_result"],"sender":"room-module","dedupe_key":"ride",
                "landed_as":"tool_result","tool_result":landing}}),
    );
    for row in asked {
        for (call, _) in calls_of(row) {
            let key = format!("{}/{call}", row_id(row));
            called(&rig, &key, 6);
            let answered = json!({"outcome":"completed"});
            rig.runner
                .store
                .write(&rig.key, |tx| {
                    tx.settle_tool_call(&key, "incarnation", 1, &answered, 9)
                })
                .unwrap();
        }
    }
    let stamp = json!({"dialect":"1.0","catalog_digest":"c".repeat(64)});
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let run = json!({"run_id":RUN,"send_id":"typed","lineage":lineage,"state":"completed",
        "rich_ui":stamp,"reply_method":"say"});
    rig.runner
        .store
        .write(&rig.key, |tx| {
            // Accepting a send whose message was changed marks the session so.
            tx.tx.execute(
                "UPDATE harness_runner_session
                 SET record=json_set(record,'$.changed_messages',json('true'))
                 WHERE session_ref=?1",
                [&rig.key],
            )?;
            tx.tx.execute(
                "INSERT INTO harness_runner_run(session_ref,run_id,seq,record,summary)
                 VALUES (?1,?2,1000,?3,?3)",
                rusqlite::params![rig.key, RUN, run.to_string()],
            )?;
            for (nth, row) in asked.iter().enumerate() {
                let delivery = (nth == 0).then_some(r#"{"mode":"idle_start"}"#);
                // The rig indexes every message as a user's, and a move looks for the notes
                // that went out with results only on replies.
                let role = match &row["message"]["role"] {
                    Value::Null => &row["type"],
                    role => role,
                };
                tx.tx.execute(
                    "UPDATE harness_runner_entry SET run_id=?3,delivered_as=?4,role=?5
                     WHERE session_ref=?1 AND mid=?2",
                    rusqlite::params![rig.key, row_id(row), RUN, delivery, role.as_str()],
                )?;
            }
            Ok(())
        })
        .unwrap();
    (world, rig)
}

/// The three ways an app and the provider read the messages from number `from` on.
struct Reading {
    rows: Vec<Value>,
    shown: Vec<Value>,
    entries: Vec<Value>,
}

async fn reading(rig: &Rig, from: u64) -> Reading {
    let owner = owner_of(rig);
    let params = json!({"from_ordinal":from,"limit":100,"include_sealed":true,
        "include_display_facts":true,"include_rich_ui":true,"include_reply_method":true});
    let read = dispatch(&rig.runner, &owner, "session.read", params)
        .await
        .unwrap();
    let shown = dispatch(
        &rig.runner,
        &owner,
        "session.history",
        json!({"from_ordinal":from,"limit":100,"include_sealed":true,"form":"display"}),
    )
    .await
    .unwrap();
    let entries = dispatch(
        &rig.runner,
        &rig.provider,
        "session.entries",
        json!({"select":{"by":"after","after_ordinal":from - 1},"detail":"compact"}),
    )
    .await
    .unwrap();
    let list = |page: &Value, name: &str| page[name].as_array().unwrap().clone();
    let own = Reading {
        rows: list(&read, "messages"),
        shown: list(&shown, "messages"),
        entries: list(&entries, "entries"),
    };
    assert_eq!(own.rows.len(), own.shown.len());
    own
}

/// Name the runner that recorded each call. A session's own rows leave it out where it is the
/// runner that serves them, and a row that came from another harness always names it.
fn with_carriers(mut row: Value) -> Value {
    fn name(value: &mut Value) {
        match value {
            Value::Object(members) => {
                if members.contains_key("call_key") {
                    let carrier = json!("thalamus-harness");
                    members.entry("call_carrier").or_insert(carrier);
                }
                members.values_mut().for_each(name);
            }
            Value::Array(items) => items.iter_mut().for_each(name),
            _ => {}
        }
    }
    name(&mut row);
    row
}

/// What stands beside a read row. The message and the ways to name it are the harness's, and so
/// is `time`, its own clock.
fn beside(row: &Value) -> Value {
    let mut row = with_carriers(row.clone());
    let members = row.as_object_mut().unwrap();
    for name in ["message", "ordinal", "mid", "role", "time"] {
        members.remove(name);
    }
    row
}

/// The same facts without what depends on how the harness divides a message: which part a fact
/// names, on which row a run ends and a notice stands, and which reasoning is no part there and
/// stands beside the message instead.
fn undivided(mut row: Value) -> Value {
    let members = row.as_object_mut().unwrap();
    for name in [
        "notices",
        "host_parts",
        "part_orders",
        "file_names",
        "display_reasoning",
    ] {
        members.remove(name);
    }
    if let Some(run) = members.get_mut("run") {
        run["final"] = Value::Null;
    }
    row
}

/// The marks of a display row, and of each call in it.
fn shown(row: &Value) -> Value {
    let row = with_carriers(row.clone());
    let parts = row["row"]["parts"].as_array().or(row["parts"].as_array());
    let calls: Vec<Value> = parts
        .into_iter()
        .flatten()
        .filter(|part| part["call_key"].is_string())
        .map(|call| {
            json!([
                call["tool_call_id"],
                call["call_key"],
                call["call_carrier"],
                call["schema_pin"],
                call["started_at"],
                call["finished_at"],
                call["unanswered"]
            ])
        })
        .collect();
    let mark = |name: &str| match &row["row"][name] {
        Value::Null => row[name].clone(),
        mark => mark.clone(),
    };
    let marks = [
        "sender",
        "client_message_id",
        "speaks_for",
        "notice",
        "keep",
        "rich_ui",
        "reply_method",
        "changed_by",
        "run",
        "written_at",
    ];
    json!({"calls":calls,"marks":marks.map(mark)})
}

fn only_results(row: &Value) -> bool {
    let blocks = row["message"]["content"].as_array();
    row["message"]["role"] == "user"
        && blocks.is_some_and(|blocks| {
            !blocks.is_empty() && blocks.iter().all(|block| block["type"] == "tool_result")
        })
}

fn notices(rows: &[Value]) -> Vec<Value> {
    let rows = rows.iter().map(beside).collect::<Vec<_>>();
    let notices = rows.iter().filter_map(|row| row["notices"].as_array());
    notices.flatten().cloned().collect()
}

/// [`notices`] without the part that holds the result.
fn without_part(rows: &[Value]) -> Vec<Value> {
    let mut notices = notices(rows);
    for notice in &mut notices {
        notice.as_object_mut().unwrap().remove("part");
    }
    notices
}

/// The notice names the block with the result it went out with.
fn assert_facts_name_their_parts(case: &str, rows: &[Value]) {
    let carrier = rows.iter().find(|row| row["notices"].is_array());
    let carrier = carrier.unwrap_or_else(|| panic!("{case}: no message has the notice"));
    let notice = &carrier["notices"][0];
    let blocks = carrier["message"]["content"].as_array().unwrap();
    let block = &blocks[notice["part"].as_u64().unwrap() as usize];
    let call = notice["call_key"].as_str().unwrap().rsplit('/').next();
    let id = block["tool_use_id"].as_str().or(block["id"].as_str());
    assert_eq!(id, call, "{case}: {block}");
}

/// The model sees a module's note once: in the result's own text, and not also as a note that
/// the entry names, which a request would add to it.
fn assert_one_note(case: &str, reading: &Reading) {
    let messages: Vec<&Value> = reading.rows.iter().map(|row| &row["message"]).collect();
    let answered: Vec<_> = messages
        .iter()
        .filter(|message| message.to_string().contains("call_again"))
        .collect();
    let count = json!(messages).to_string().matches("A note.").count();
    assert_eq!(count, 1, "{case}: {}", json!(answered));
    let entries = json!(reading.entries).to_string();
    assert!(!entries.contains("\"delivered\""), "{case}: {entries}");
}

/// Every message of `before` says the same at the other harness, where it can be several rows.
fn assert_same_there(case: &str, before: &Reading, there: &Reading) {
    let used = there.rows.len();
    for row in before.rows.iter().filter(|row| !only_results(row)) {
        let pieces: Vec<&Value> = there
            .rows
            .iter()
            .filter(|other| other["written_at"] == row["written_at"])
            .collect();
        assert!(!pieces.is_empty(), "{case}: {row} has no counterpart");
        let (own, mut other) = (undivided(beside(row)), undivided(beside(pieces[0])));
        if own.get("tool_times").is_none() {
            // Claude Code reports no start of these calls, so its own row leaves them out.
            other.as_object_mut().unwrap().remove("tool_times");
        }
        assert_eq!(other, own, "{case}");
    }
    let ends = |rows: &[Value]| -> Vec<bool> {
        let runs = rows.iter().filter(|row| row["run"]["run_id"] == RUN);
        runs.map(|row| row["run"]["final"] == true).collect()
    };
    for reading in [before, there] {
        let ends = ends(&reading.rows);
        let last = ends.len() - 1;
        assert!(
            ends[last] && !ends[..last].contains(&true),
            "{case}: {ends:?}"
        );
    }
    assert_eq!(without_part(&before.rows).len(), 1, "{case}");
    assert_eq!(
        without_part(&before.rows),
        without_part(&there.rows),
        "{case}"
    );
    assert_facts_name_their_parts(case, &there.rows);
    // The provider's entries and an app's rows have one time for a message.
    for (entry, row) in there.entries.iter().zip(&there.rows) {
        assert_eq!(entry["written_at"], row["written_at"], "{case}");
        assert_eq!(entry["mid"], row["mid"], "{case}");
    }
    assert_eq!(there.shown.len(), used);
}

fn moved_rows(world: &World, session: &str) -> i64 {
    world
        .store
        .with_read(|conn| {
            conn.query_row(
                "SELECT count(*) FROM harness_runner_moved_message WHERE session_ref=?1",
                [session],
                |row| row.get(0),
            )
        })
        .unwrap()
}

#[tokio::test]
async fn turn_end_stamp_survives_a_harness_change_there_and_back_with_switch_off() {
    let (system, tools) = surface();
    let from = Shape::Opencode2;
    let to = Shape::ClaudeCode;
    let (mut world, mut first) = chat_with_records(from).await;
    first.runner = world.runner();
    let first_reply = seed_turn_end_stamps(&first);

    let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
    let used = border_of(&moved.frozen) + 1;
    assert!(first_reply >= used);
    let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
    second.step(&system, &tools).await;
    assert_turn_end_stamps(&second, used).await;

    take_turns(&mut second, 1).await;
    let back = move_chat(&mut world, &mut second, "two", from.harness()).await;
    let mut third = chat_at(&world, &second, from, &back.intent, &back.view);
    third.step(&system, &tools).await;
    assert_turn_end_stamps(&third, used).await;
}

pub(super) fn seed_turn_end_stamps(rig: &Rig) -> u64 {
    rig.runner.store.write(&rig.key, |tx| {
        let boundary: u64 = tx.tx.query_row(
            "SELECT MIN(ordinal) FROM harness_runner_entry WHERE session_ref=?1 AND run_id=?2 AND role='assistant'",
            rusqlite::params![rig.key, RUN], |row| crate::sqlite_integer::read_u64(row, 0),
        )?;
        let stamp = json!({"start":"sent","changes":[{"after_ordinal":boundary,"word":null}]});
        tx.tx.execute("UPDATE harness_runner_run SET summary=json_set(summary,'$.turn_end_stamp',json(?3)) WHERE session_ref=?1 AND run_id=?2",
            rusqlite::params![rig.key, RUN, stamp.to_string()])?;
        Ok(boundary)
    }).unwrap()
}

pub(super) async fn assert_turn_end_stamps(rig: &Rig, from_ordinal: u64) {
    rig.runner.set_turn_end_stamps(true);
    let page = dispatch(
        &rig.runner,
        &owner_of(rig),
        "session.read",
        json!({
            "from_ordinal":from_ordinal,"include_turn_end_word":true,"limit":100,
        }),
    )
    .await
    .unwrap();
    rig.runner.set_turn_end_stamps(false);
    let words: Vec<_> = page["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row.get("turn_end_word"))
        .collect();
    // The turn has three replies, and the word was taken back after the first.
    assert_eq!(words, [&json!("sent"), &Value::Null, &Value::Null]);
}

/// The messages in use read alike on the other harness and back on the first, also once they
/// are sealed there.
#[tokio::test]
async fn the_messages_in_use_keep_what_stands_beside_them_there_and_back() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let case = format!("{from:?} to {to:?}");
        let (mut world, mut first) = chat_with_records(from).await;
        first.runner = world.runner();
        let owner = owner_of(&first);
        let frozen = freeze(&first.runner, &owner, "one", to.harness())
            .await
            .unwrap();
        let used = border_of(&frozen) + 1;
        let before = reading(&first, used).await;
        assert!(
            before
                .rows
                .iter()
                .any(|row| row["client_message_id"] == "typed-1")
                && before
                    .rows
                    .iter()
                    .any(|row| row["changed_by"] == json!(["hide-phones"]))
                && before.rows.iter().any(|row| row["keep"] == true)
                && before.rows.iter().any(|row| row["rich_ui"].is_object()),
            "{case}: the source has too little to compare"
        );

        let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
        let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        let there = reading(&second, used).await;
        assert_same_there(&case, &before, &there);
        // Claude Code stores a note with its result itself, and this chat's stand-in doesn't.
        if from == Shape::Opencode2 {
            assert_one_note(&format!("{case}, there"), &there);
        }
        assert_eq!(moved_rows(&world, &second.key), there.rows.len() as i64);

        // Nothing closes there, so the same messages go back.
        take_turns(&mut second, 1).await;
        let back = move_chat(&mut world, &mut second, "two", from.harness()).await;
        assert_eq!(border_of(&back.frozen) + 1, used, "{case}");
        let mut third = chat_at(&world, &second, from, &back.intent, &back.view);
        third.step(&system, &tools).await;
        let again = reading(&third, used).await;
        if from == Shape::Opencode2 {
            assert_one_note(&format!("{case}, back"), &again);
        }
        // Reasoning without a signature isn't carried, so a fact can name another part now.
        assert_facts_name_their_parts(&case, &again.rows);
        assert_eq!(
            without_part(&again.rows),
            without_part(&before.rows),
            "{case}"
        );
        for (nth, row) in before.rows.iter().enumerate() {
            let (own, mut other) = (undivided(beside(row)), undivided(beside(&again.rows[nth])));
            if own.get("tool_times").is_none() {
                other.as_object_mut().unwrap().remove("tool_times");
            }
            assert_eq!(other, own, "{case}: message {nth}");
            assert_eq!(
                again.rows[nth]["run"]["final"], row["run"]["final"],
                "{case}: message {nth}"
            );
            assert_eq!(
                shown(&again.shown[nth]),
                shown(&before.shown[nth]),
                "{case}: message {nth}"
            );
        }

        // Sealed later, they still say it.
        take_turns(&mut third, 4).await;
        third.hand_over(4).await;
        third.step(&system, &tools).await;
        let on = move_chat(&mut world, &mut third, "three", to.harness()).await;
        let last = border_of(&on.frozen);
        assert!(last >= used + before.rows.len() as u64 - 1, "{case}");
        let mut fourth = chat_at(&world, &third, to, &on.intent, &on.view);
        fourth.step(&system, &tools).await;
        let sealed = reading(&fourth, used).await;
        let of_display = |reading: &Reading| -> Vec<Value> {
            let rows = reading.shown.iter().map(|row| &row["row"]["changed_by"]);
            rows.filter(|by| !by.is_null()).cloned().collect()
        };
        for reading in [&before, &there, &again, &sealed] {
            assert_eq!(of_display(reading), [json!(["hide-phones"])], "{case}");
        }
        for (own, other) in before.rows.iter().zip(&sealed.rows) {
            let (own, other) = (undivided(beside(own)), undivided(beside(other)));
            for name in [
                "written_at",
                "created_at",
                "completed_at",
                "delivered_as",
                "sender",
                "send_id",
                "client_message_id",
                "speaks_for",
                "notice",
                "keep",
                "rich_ui",
                "changed_by",
                "run",
            ] {
                assert_eq!(other[name], own[name], "{case}: {name}");
            }
            let key = |row: &Value| -> Vec<Value> {
                let calls = row["tool_calls"].as_array().into_iter().flatten();
                calls.map(|call| call["call_key"].clone()).collect()
            };
            assert_eq!(key(&other), key(&own), "{case}");
        }
    }
}

/// Record beside the first call of each message that came along how Model Runner says that it
/// ended: it counts a result's pictures in its size, which the call's part doesn't say.
fn count_pictures(chat: &Rig) {
    let counted = chat.runner.store.write(&chat.key, |tx| {
        tx.tx.execute(
            "UPDATE harness_runner_moved_message SET beside=json_set(beside,
                '$.facts.tool_times[0].output_bytes',931)
             WHERE session_ref=?1 AND json_type(beside,'$.facts.tool_times[0]')='object'",
            [&chat.key],
        )
    });
    assert!(counted.unwrap() > 0);
}

/// How many calls came along with a result's size that counts pictures. A harness can hold two
/// calls of one message in two of its own.
fn with_pictures_counted(chat: &Rig) -> i64 {
    let read = chat.runner.store.read(&chat.key, |tx| {
        tx.tx.query_row(
            "SELECT count(*) FROM harness_runner_moved_message, json_each(beside,'$.facts.tool_times')
             WHERE session_ref=?1 AND value ->> '$.output_bytes'=931",
            [&chat.key],
            |row| row.get(0),
        )
    });
    read.unwrap()
}

#[tokio::test]
async fn a_call_whose_result_was_counted_with_its_pictures_can_move_while_in_use() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let case = format!("{from:?} to {to:?}");
        let (mut world, mut first) = chat_with_records(from).await;
        first.runner = world.runner();
        let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
        let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        count_pictures(&second);
        let counted = with_pictures_counted(&second);

        // Nothing closes there, so the same messages go on with what stands beside them.
        take_turns(&mut second, 1).await;
        let on = move_chat(&mut world, &mut second, "two", from.harness()).await;
        assert_eq!(border_of(&on.frozen), border_of(&moved.frozen), "{case}");
        let third = chat_at(&world, &second, from, &on.intent, &on.view);
        assert_eq!(with_pictures_counted(&third), counted, "{case}");
    }
}

#[tokio::test]
async fn a_call_whose_result_was_counted_with_its_pictures_can_be_sealed() {
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let case = format!("{from:?} to {to:?}");
        let (mut world, mut first) = chat_with_records(from).await;
        first.runner = world.runner();
        let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
        let used = border_of(&moved.frozen) + 1;
        let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        count_pictures(&second);

        take_turns(&mut second, 4).await;
        second.hand_over(4).await;
        second.step(&system, &tools).await;
        let on = move_chat(&mut world, &mut second, "two", from.harness()).await;
        assert!(border_of(&on.frozen) > used, "{case}");
    }
}

const REUSED_CALL_ID: &str = "call_reused";
const PICTURE: &str =
    "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mP8/x8AAwMCAO+a0ioAAAAASUVORK5CYII=";

async fn chat_with_equal_call_ids() -> (World, Rig, String, String) {
    let shape = Shape::Opencode2;
    let turn = per_turn(shape);
    let mut rows = chat(shape, 9);
    for (at, label) in [(1, "sealed"), (8 * turn + 1, "live")] {
        let parts = rows[at]["content"].as_array_mut().unwrap();
        let template = parts.iter().find(|part| part["type"] == "tool").unwrap();
        let mut calls = Vec::new();
        for (nth, words) in ["first", "second"].into_iter().enumerate() {
            let mut call = template.clone();
            call["id"] = json!(REUSED_CALL_ID);
            call["time"] =
                json!({"created":11 + 10 * nth,"ran":12 + 10 * nth,"completed":13 + 10 * nth});
            call["state"]["content"] =
                json!([{"type":"text","text":format!("{label} {words} result")}]);
            if nth == 1 {
                call["state"]["content"]
                    .as_array_mut()
                    .unwrap()
                    .push(json!({
                        "type":"file","mime":"image/png","data":PICTURE,"source":{"type":"inline"}
                    }));
            }
            calls.push(call);
        }
        *parts = calls;
    }
    let (world, rig) = world(shape, rows, 2 * turn).await;
    let (sealed, live) = {
        let rows = rig.host.rows.lock().unwrap();
        (row_id(&rows[1]), row_id(&rows[8 * turn + 1]))
    };
    let key = format!("{live}/{REUSED_CALL_ID}");
    let landing = json!({"mid":live,"part":1,"call_key":key,
        "rendered":"Look again.","entry_mid":"ride-entry","entry":"{}","at":5});
    delivered(
        &world,
        &rig,
        &live,
        "room-module",
        "ride",
        json!({
            "delivery":"tool_result","delivered":{"as":"step","ref":key},
            "ordered":{"modes":["tool_result"],"sender":"room-module","dedupe_key":"ride",
                "landed_as":"tool_result","tool_result":landing}
        }),
    );
    rig.runner
        .store
        .write(&rig.key, |tx| {
            tx.tx.execute(
                "UPDATE harness_runner_entry SET role='assistant' WHERE session_ref=?1 AND mid=?2",
                rusqlite::params![rig.key, live],
            ).map(drop)
        })
        .unwrap();
    for key in [&key, &format!("{sealed}/{REUSED_CALL_ID}")] {
        called(&rig, key, 6);
        assert!(rig
            .runner
            .settle_cut_tool_call_for_test(
                &rig.key,
                key,
                "incarnation",
                1,
                &json!({"outcome":"completed","result":"ok"}),
                cortexkit_role_llm_runner::tool_result_limit::ResultCut::new(1, 2),
            )
            .unwrap());
    }
    (world, rig, sealed, key)
}

fn assert_equal_call_ids_moved(reading: &Reading, key: &str, case: &str) -> String {
    let parts: Vec<_> = reading
        .shown
        .iter()
        .flat_map(|row| row["row"]["parts"].as_array().into_iter().flatten())
        .collect();
    let calls: Vec<_> = parts
        .iter()
        .filter(|part| part["call_key"] == key)
        .collect();
    let [first, second] = calls[..] else {
        panic!("{case}: {calls:?}")
    };
    assert_eq!(first["tool_call_id"], REUSED_CALL_ID, "{case}");
    let id = second["tool_call_id"].as_str().unwrap();
    assert_ne!(id, REUSED_CALL_ID, "{case}");
    assert!(id.starts_with("call_") && id.len() == 29, "{case}: {id}");
    assert!(id
        .bytes()
        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-')));
    for (call, started, finished) in [(first, 12, 13), (second, 22, 23)] {
        assert_eq!(call["call_carrier"], "thalamus-harness", "{case}");
        assert_eq!(call["started_at"], started, "{case}: {call}");
        assert_eq!(call["finished_at"], finished, "{case}: {call}");
    }
    let times: Vec<_> = reading
        .rows
        .iter()
        .flat_map(|row| row["tool_times"].as_array().into_iter().flatten())
        .filter(|time| time["call_key"] == key)
        .map(|time| {
            (
                time["tool_call_id"].as_str().unwrap(),
                time["started_at"].as_u64().unwrap(),
            )
        })
        .collect();
    assert_eq!(times, [(REUSED_CALL_ID, 12), (id, 22)], "{case}");
    for (call, words, pictures) in [(REUSED_CALL_ID, "first", 0), (id, "second", 1)] {
        let part = parts
            .iter()
            .find(|part| {
                part["tool_call_id"] == call
                    && part.to_string().contains(&format!("live {words} result"))
            })
            .unwrap_or_else(|| panic!("{case}: no {words} result for {call}: {parts:?}"));
        assert_eq!(
            part["files"].as_array().map_or(0, Vec::len),
            pictures,
            "{case}: {part}"
        );
        assert!(
            part["cut"].is_null(),
            "{case}: a shared key doesn't name a counted result: {part}"
        );
        assert_eq!(
            part.to_string().contains("Look again."),
            words == "second",
            "{case}: the note rode on the second result: {part}"
        );
    }
    let note = reading
        .rows
        .iter()
        .find_map(|row| {
            let note = row["notices"]
                .as_array()?
                .iter()
                .find(|note| note["send_id"] == "ride")?;
            let at = note["part"].as_u64()? as usize;
            let raw = &row["message"];
            let stored = raw.get("message").unwrap_or(raw);
            Some((
                note,
                stored["content"].get(at).unwrap_or(&stored["parts"][at]),
                stored,
            ))
        })
        .unwrap_or_else(|| panic!("{case}: the notice did not move"));
    assert_eq!(note.0["call_key"], key, "{case}");
    let ids = [
        &note.1["id"],
        &note.1["tool_use_id"],
        &note.1["functionResponse"]["id"],
        &note.2["toolCallId"],
    ];
    assert!(ids.into_iter().any(|known| known == id), "{case}: {note:?}");
    id.to_owned()
}

#[tokio::test]
async fn replies_with_equal_call_ids_move_with_both_results_and_their_facts() {
    let (system, tools) = surface();
    for to in [CLAUDE_CODE, PI, ANTIGRAVITY] {
        let (mut world, mut first, sealed, key) = chat_with_equal_call_ids().await;
        let moved = move_chat(&mut world, &mut first, "out", to).await;
        let border = border_of(&moved.frozen);
        let files = ClosedFiles::new(&world.root().join("closed-history"), world.vault.clone());
        let archived = sealed_parts(&moved.frozen);
        let reader = files.reader(&archived[0]).await.unwrap();
        let archived = reader.page(2, 1).await.unwrap();
        let archived = &archived[0];
        assert_eq!(archived.entry.mid, sealed);
        let original_key = format!("{sealed}/{REUSED_CALL_ID}");
        let times = archived.facts["tool_times"].as_array().unwrap();
        assert_eq!(times[0]["call_key"], original_key);
        assert_eq!(times[1]["call_key"], format!("{original_key}~2"));
        assert_eq!(times[0]["started_at"], 12);
        assert_eq!(times[1]["started_at"], 22);
        let counted: Vec<_> = archived
            .result_forms
            .iter()
            .filter(|form| form.cut.is_some())
            .collect();
        // The count is kept under the key that both results share, so nobody knows whose it is.
        assert_eq!(counted.len(), 0);
        let mut second = match to {
            CLAUDE_CODE => chat_at(
                &world,
                &first,
                Shape::ClaudeCode,
                &moved.intent,
                &moved.view,
            ),
            PI => chat_at(&world, &first, Shape::Pi, &moved.intent, &moved.view),
            _ => {
                let steps = world.moves.antigravity.lock().unwrap()[&moved.intent.id].clone();
                assert!(border > 0);
                let names = StepNames::after_border(moved.intent.id);
                let steps: Vec<crate::runner::move_hosts::AntigravityStep> = steps
                    .into_iter()
                    .map(|step| serde_json::from_value(step).unwrap())
                    .collect();
                let rows = steps
                    .iter()
                    .enumerate()
                    .map(|(at, step)| agy::body(&names.mid(at as i64), step))
                    .collect();
                let rig = chat_on(
                    &world,
                    &first,
                    (Shape::Pi, ANTIGRAVITY),
                    rows,
                    &moved.intent,
                    &moved.view,
                );
                keep_moved_step_pictures(&rig, &names, &steps);
                rig
            }
        };
        if to == ANTIGRAVITY {
            world.antigravity = Some((second.key.clone(), second.host.clone()));
            second.runner = world.runner();
        }
        second.step(&system, &tools).await;
        let read = reading(&second, border + 1).await;
        let new_id = assert_equal_call_ids_moved(&read, &key, to);
        let closed = closed_messages(&second.runner, &owner_of(&second), border).await;
        let (_, _, old) = closed
            .iter()
            .find(|(_, mid, _)| mid == &sealed)
            .unwrap_or_else(|| panic!("{to}: the sealed reply is missing"));
        assert!(
            old.contains("sealed first result") && old.contains("sealed second result"),
            "{to}: {old}"
        );
        if to == CLAUDE_CODE {
            take_turns(&mut second, 1).await;
            let back = move_chat(&mut world, &mut second, "back", OPENCODE2).await;
            assert_eq!(border_of(&back.frozen), border);
            let mut third = chat_at(&world, &second, Shape::Opencode2, &back.intent, &back.view);
            third.step(&system, &tools).await;
            let read = reading(&third, border + 1).await;
            assert_eq!(assert_equal_call_ids_moved(&read, &key, OPENCODE2), new_id);
            let closed = closed_messages(&third.runner, &owner_of(&third), border).await;
            assert!(closed.iter().any(|(_, mid, row)| mid == &sealed
                && row.contains("sealed first result")
                && row.contains("sealed second result")));
        }
    }
}

fn keep_moved_step_pictures(
    rig: &Rig,
    names: &StepNames,
    steps: &[crate::runner::move_hosts::AntigravityStep],
) {
    use crate::runner::{
        move_hosts::AntigravityStep,
        step_pictures::{Held, Owner, StepPictures},
    };
    use base64::{engine::general_purpose::STANDARD, Engine as _};

    let session = rig.runner.session(&rig.key).unwrap().unwrap();
    for (at, step) in steps.iter().enumerate() {
        let mid = names.mid(at as i64);
        let mut bare = step.clone();
        let (owner, media) = match &mut bare {
            AntigravityStep::Prompt { media, .. } => (Owner::Person, std::mem::take(media)),
            AntigravityStep::Tool { media, .. } => (Owner::Tool, std::mem::take(media)),
            AntigravityStep::Model { .. } => continue,
        };
        let held: Vec<_> = media
            .into_iter()
            .map(|item| Held {
                mime: item.mime,
                bytes: STANDARD.decode(item.data).unwrap(),
                line: None,
            })
            .collect();
        let Some(pictures) = StepPictures::of(&agy::body(&mid, &bare), owner, &held) else {
            continue;
        };
        rig.runner
            .store
            .write(&rig.key, |tx| {
                let entry = tx.entry_index_by_mid(&session.lineage, &mid)?.unwrap();
                tx.put_step_pictures(&mid, &entry.entry_digest, &pictures)
            })
            .unwrap();
    }
}

#[tokio::test]
async fn a_moved_reply_seals_both_calls_with_the_same_carried_key() {
    let (system, tools) = surface();
    let (mut world, mut first, _, key) = chat_with_equal_call_ids().await;
    let moved = move_chat(&mut world, &mut first, "out", CLAUDE_CODE).await;
    let used = border_of(&moved.frozen) + 1;
    let mut second = chat_at(
        &world,
        &first,
        Shape::ClaudeCode,
        &moved.intent,
        &moved.view,
    );
    second.step(&system, &tools).await;
    let read = reading(&second, used).await;
    let reply = read
        .rows
        .iter()
        .find(|row| {
            row["tool_times"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|time| time["call_key"] == key)
        })
        .unwrap();
    let at = reply["ordinal"].as_u64().unwrap();

    take_turns(&mut second, 4).await;
    second.hand_over(4).await;
    second.step(&system, &tools).await;
    let back = move_chat(&mut world, &mut second, "back", OPENCODE2).await;
    let parts = sealed_parts(&back.frozen);
    let part = parts
        .iter()
        .find(|part| part.first <= at && at < part.through.ordinal)
        .unwrap();
    let files = ClosedFiles::new(&world.root().join("closed-history"), world.vault.clone());
    let reader = files.reader(part).await.unwrap();
    let closed = reader.page(at, 2).await.unwrap();
    let times = closed[0].facts["tool_times"].as_array().unwrap();
    assert_eq!(times[0]["call_key"], key);
    assert_eq!(times[1]["call_key"], format!("{key}~2"));
    assert_eq!(times[1]["started_at"], 22);
    let notice = &closed[1].facts["notices"][0];
    assert_eq!(notice["call_key"], format!("{key}~2"));
    assert_eq!(notice["part"], 1);
}

/// The rows are the staged session's: nothing of them is left after an abort, and an undo takes
/// the rows of the messages it removes.
#[tokio::test]
async fn what_stands_beside_moved_messages_goes_with_an_abort_and_an_undo() {
    let (system, tools) = surface();
    let (mut world, mut first) = chat_with_records(Shape::Opencode2).await;
    first.runner = world.runner();
    let owner = owner_of(&first);
    let count = |sql: &str| -> i64 {
        world
            .store
            .with_read(|conn| conn.query_row(sql, [], |row| row.get(0)))
            .unwrap()
    };
    let staged = "SELECT count(*) FROM harness_runner_pending_import
        WHERE instr(CAST(snapshot AS TEXT),'harness_runner_moved_message')>0";
    let frozen = freeze(&first.runner, &owner, "zero", CLAUDE_CODE)
        .await
        .unwrap();
    let request = export_request("zero", &frozen);
    let package = call(&first.runner, &owner, "harness_move.export", request)
        .await
        .unwrap();
    let route = destination_route(&owner, CLAUDE_CODE, "chat-zero");
    let import = import_request("zero", CLAUDE_CODE, &frozen, &package);
    call(&first.runner, &route, "harness_move.import", import)
        .await
        .unwrap();
    assert_eq!(count(staged), 1, "they are published with the session");
    let abort = json!({"move_id":"zero","request_key":"abort"});
    call(&first.runner, &owner, ABORT, abort).await.unwrap();
    assert_eq!(
        count("SELECT count(*) FROM harness_runner_pending_import"),
        0
    );
    assert_eq!(
        count("SELECT count(*) FROM harness_runner_moved_message"),
        0
    );

    let moved = move_chat(&mut world, &mut first, "one", CLAUDE_CODE).await;
    let shape = Shape::ClaudeCode;
    let mut second = chat_at(&world, &first, shape, &moved.intent, &moved.view);
    second.step(&system, &tools).await;
    let all = moved_rows(&world, &second.key);
    undo(&second, 1).await;
    assert_eq!(moved_rows(&world, &second.key), all - 1);
}

/// Claude Code's messages, given out as the reader of its session file does.
struct Served(Arc<WindowHost>);

impl HarnessContent for Served {
    fn profile(&self) -> &'static str {
        crate::compaction::ANTHROPIC_SERIALIZER_PROFILE
    }
    fn messages(&self, mids: &[&str]) -> Result<std::collections::HashMap<String, Value>, String> {
        let rows = self.0.rows.lock().unwrap();
        let wanted = rows
            .iter()
            .filter(|row| mids.contains(&row["id"].as_str().unwrap()));
        Ok(wanted
            .map(|row| (row_id(row), row["message"].clone()))
            .collect())
    }
}

/// A chat whose messages came from another harness keeps what stands beside them when it goes to
/// another computer: the rows are part of its runner state.
#[tokio::test]
async fn a_moved_chats_runner_state_carries_what_stands_beside_its_messages() {
    let (system, tools) = surface();
    let (mut world, mut first) = chat_with_records(Shape::Opencode2).await;
    first.runner = world.runner();
    let moved = move_chat(&mut world, &mut first, "one", CLAUDE_CODE).await;
    let from = border_of(&moved.frozen) + 1;
    let shape = Shape::ClaudeCode;
    let mut second = chat_at(&world, &first, shape, &moved.intent, &moved.view);
    second.step(&system, &tools).await;
    let before = reading(&second, from).await;

    let session = second.runner.session(&second.key).unwrap().unwrap();
    let now = second.runner.now();
    second
        .runner
        .store
        .write(&second.key, |tx| {
            let state = runner_snapshot::snapshot(tx.tx, &second.key).unwrap();
            for (table, ..) in thalamus_harness_runner::move_sessions::TABLES {
                let own = tx.tx.query_row(
                    "SELECT EXISTS(SELECT 1 FROM pragma_table_info(?1) WHERE name='session_ref')",
                    [table],
                    |row| row.get::<_, bool>(0),
                )?;
                // The sealed files stay where they are in this test.
                if own && !table.starts_with("harness_runner_closed_") {
                    let delete = format!("DELETE FROM {table} WHERE session_ref=?1");
                    tx.tx.execute(&delete, [&second.key])?;
                }
            }
            runner_snapshot::apply(tx.tx, &state).unwrap();
            tx.put_session(&session, now)?;
            assert!(runner_snapshot::take_pending(tx.tx, &second.key).unwrap());
            Ok(())
        })
        .unwrap();
    // The bodies didn't come along: the harness of the other computer has them.
    second.runner = world.runner();
    let reader = Arc::new(Served(second.host.clone()));
    second.runner.store.install_test_reader(&second.key, reader);
    let after = reading(&second, from).await;
    let facts = |reading: &Reading| reading.rows.iter().map(beside).collect::<Vec<_>>();
    assert_eq!(facts(&after), facts(&before));
}
