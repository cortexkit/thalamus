//! An app that got no answer repeats its message after the chat changed its harness. The new
//! session has another name, so only the app's own id still names the message.
use super::*;
use cortexkit_role_tool_provider::catalog::composition_digest;
use thalamus_harness::ledger::delivery_text_sha256;

const APP: &str = "prefrontal-core";

/// The send that wrote `row`, as the runner keeps it once the message is in the chat: `text` is
/// what the app sent, and `handed` what the harness got.
fn sent(world: &World, rig: &Rig, row: &Value, app_id: &str, text: &str, handed: &str) {
    let delivery = format!("delivery_{app_id}");
    let receipt = json!({
        "request": {"delivery_id": delivery, "session": rig.key, "class": "queue",
            "origin": "person", "text": "", "text_sha256": delivery_text_sha256(handed),
            "caller": {"caller": "core"}, "hold_limit": null},
        "state": {"state": "landed", "via": "native",
            "evidence": {"evidence": "host_history", "message_id": row["id"]}},
        "host_metadata": {"encoding": "rig", "message_id": row["id"], "part_id": "0"},
        "accepted_at": 1, "hold_deadline": 2, "updated_at": 1});
    // The rig takes any JSON here, and the ledger reads it as a receipt.
    serde_json::from_value::<Receipt>(receipt.clone()).unwrap();
    let insert = "INSERT INTO harness_delivery(id,session,state,receipt,caller_namespace,caller_id)
         VALUES (?1,?2,'landed',?3,'rig',?1)";
    let values = rusqlite::params![delivery, rig.key, receipt.to_string()];
    let written = world
        .store
        .with_conn(|conn| conn.execute(insert, values).map(drop));
    written.unwrap();
    let lineage = rig.runner.session(&rig.key).unwrap().unwrap().lineage;
    let key = json!([APP, app_id]).to_string();
    let send = json!({"send_id": key, "sender": APP, "client_message_id": app_id,
        "lineage": lineage, "fields": {"prompt": composition_digest(&json!(text)).unwrap()},
        "delivery": "queue", "run_id": "run", "delivery_id": delivery, "state": "accepted",
        "delivered": {"as": "turn", "ref": "run"}, "first": false, "accepted_at": 1});
    let store = &rig.runner.store;
    store
        .write(&rig.key, |tx| tx.put_send(&key, &send))
        .unwrap();
}

fn repeat(app_id: &str, text: &str) -> Value {
    json!({"prompt": text, "send_id": "made from the new name", "client_message_id": app_id})
}

/// The id of the message that `session.read` shows under the app's id, in the whole chat.
async fn shown_as(rig: &Rig, app_id: &str) -> String {
    let mut from = 1;
    let mut found = Vec::new();
    loop {
        let params = json!({"from_ordinal": from, "limit": 100, "include_sealed": true,
            "include_display_facts": true});
        let page = dispatch(&rig.runner, &owner_of(rig), "session.read", params)
            .await
            .unwrap();
        let rows = page["messages"].as_array().unwrap();
        let named = rows.iter().filter(|row| row["client_message_id"] == app_id);
        found.extend(named.map(|row| row["mid"].as_str().unwrap().to_owned()));
        match page["next_from_ordinal"].as_u64() {
            Some(next) => from = next,
            None => break,
        }
    }
    assert_eq!(found.len(), 1, "{app_id}: {found:?}");
    found.remove(0)
}

fn work(world: &World) -> (i64, i64, i64, usize) {
    let count = |table: &str| -> i64 {
        let sql = format!("SELECT count(*) FROM {table}");
        let read = |conn: &rusqlite::Connection| conn.query_row(&sql, [], |row| row.get(0));
        world.store.with_read(read).unwrap()
    };
    let harnesses = world.harnesses.values();
    (
        count("harness_runner_send"),
        count("harness_runner_run"),
        count("harness_delivery"),
        harnesses
            .map(|harness| harness.started.load(Ordering::SeqCst))
            .sum(),
    )
}

/// Each of `sent`, an app's id with its text, is answered with the message that the chat shows
/// under it now, and another text is refused.
async fn assert_answered(case: &str, world: &World, rig: &Rig, sent: &[(&str, &str)]) {
    let owner = owner_of(rig);
    let before = work(world);
    for (app_id, text) in sent {
        let mid = shown_as(rig, app_id).await;
        let again = repeat(app_id, text);
        let answer = dispatch(&rig.runner, &owner, "session.send", again)
            .await
            .unwrap();
        let told = json!({"state": "finished", "delivered": {"as": "step", "ref": mid}});
        assert_eq!(answer, told, "{case}: {app_id}");
        let other = repeat(app_id, "Other words");
        let refused = dispatch(&rig.runner, &owner, "session.send", other)
            .await
            .unwrap_err();
        assert_eq!(refused.code, "send_id_reuse", "{case}: {app_id}");
        let field = json!({"field": "client_message_id"});
        assert_eq!(refused.detail, Some(field), "{case}: {app_id}");
    }
    assert_eq!(work(world), before, "{case}: nothing was started");
}

/// There and back, for a message in use and for one that stayed in the closed part, and once
/// more after the first one closed under the id it got on the other harness. A hook changed the
/// text of the late one on its way: this runner recorded the request, so it still knows what the
/// app wrote.
#[tokio::test]
async fn a_repeated_message_is_answered_after_a_switch_and_after_the_way_back() {
    const SENT: [(&str, &str); 2] = [
        ("typed-early", "\u{a7}3\u{a7} was right"),
        ("typed-late", "/stop there"),
    ];
    let (system, tools) = surface();
    for (from, to) in [
        (Shape::Opencode2, Shape::ClaudeCode),
        (Shape::ClaudeCode, Shape::Opencode2),
    ] {
        let case = format!("{from:?} to {to:?}");
        let (mut world, mut first) = usual(from).await;
        let rows = first.host.rows.lock().unwrap().clone();
        let turn = per_turn(from);
        let hooked = format!("From a hook: {}", SENT[1].1);
        for ((app_id, text), at, handed) in [
            (SENT[0], 2 * turn, SENT[0].1),
            (SENT[1], rows.len() - turn, hooked.as_str()),
        ] {
            sent(&world, &first, &rows[at], app_id, text, handed);
        }

        let moved = move_chat(&mut world, &mut first, "one", to.harness()).await;
        let border = border_of(&moved.frozen) as usize;
        assert!(
            2 * turn < border && rows.len() - turn >= border,
            "{case}: one is closed and one in use"
        );
        let mut second = chat_at(&world, &first, to, &moved.intent, &moved.view);
        second.step(&system, &tools).await;
        assert_answered(&case, &world, &second, &SENT).await;

        take_turns(&mut second, 4).await;
        second.hand_over(4).await;
        second.step(&system, &tools).await;
        let late = shown_as(&second, SENT[1].0).await;
        let back = move_chat(&mut world, &mut second, "two", from.harness()).await;
        let case = format!("{case} and back");
        let mut third = chat_at(&world, &second, from, &back.intent, &back.view);
        third.step(&system, &tools).await;
        // A message that moves gets another id, so this one stayed in the closed part.
        assert_eq!(shown_as(&third, SENT[1].0).await, late, "{case}");
        assert_answered(&case, &world, &third, &SENT).await;
    }
}

/// Claude Code keeps a prompt of several texts in one message, OpenCode 2 in several. Nobody
/// knows then what the whole text was.
#[tokio::test]
async fn a_message_that_the_switch_split_is_answered_without_a_comparison() {
    let (system, tools) = surface();
    let shape = Shape::ClaudeCode;
    let turn = per_turn(shape);
    let mut rows = chat(shape, 10);
    let at = rows.len() - turn;
    rows[at]["message"]["content"] = json!([{"type": "text", "text": "First words."},
        {"type": "text", "text": "Second words."}]);
    let (mut world, mut first) = world(shape, rows, 2 * turn).await;
    let row = first.host.rows.lock().unwrap()[at].clone();
    let text = "First words. Second words.";
    sent(&world, &first, &row, "typed", text, text);
    let moved = move_chat(&mut world, &mut first, "one", OPENCODE2).await;
    let mut second = chat_at(&world, &first, Shape::Opencode2, &moved.intent, &moved.view);
    second.step(&system, &tools).await;
    let mid = shown_as(&second, "typed").await;
    let answer = dispatch(
        &second.runner,
        &owner_of(&second),
        "session.send",
        repeat("typed", "Other words"),
    )
    .await
    .unwrap();
    assert_eq!(answer["delivered"], json!({"as": "step", "ref": mid}));
}
