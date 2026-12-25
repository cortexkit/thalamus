//! The message that the receipt of a send names when it went out with a tool result: the
//! stored one that holds the result, on every harness, from when it is stored and for good.
use super::request_rides::RequestCarrier;
use super::stand_in::{binding_as, fixture_for, Fixture};
use super::store::entry_codec;
use super::store::{transcript::NewEntry, window::WindowInput};
use super::*;
use rusqlite::trace::{TraceEvent, TraceEventCodes};
use std::cell::RefCell;

const HARNESSES: [&str; 4] = [
    host::OPENCODE2,
    host::PI,
    host::CLAUDE_CODE,
    host::ANTIGRAVITY,
];
const TIME: &str = "2026-11-04T10:15:41.765Z";

/// A message as its host stores it, under the id the runner keeps it by.
#[derive(Clone)]
struct Row {
    mid: String,
    body: Value,
}

/// A reply that made the call `call`, and the message that holds the call's result, as
/// `harness` stores them. On OpenCode 2 that is one message.
struct Step {
    rows: Vec<Row>,
    carrier: RequestCarrier,
}

impl Step {
    /// The step named `name`, whose separate result, if the harness has one, is `result`.
    fn new(harness: &str, name: &str, result: &str, call: &str) -> Self {
        let reply = format!("{name}-reply");
        let result = format!("{result}-result");
        let rows = match harness {
            host::OPENCODE2 => vec![(
                &reply,
                json!({"id": reply, "type": "assistant", "finish": "tool-calls",
                    "time": {"created": 5, "completed": 5},
                    "content": [{"type": "tool", "id": call, "name": "read", "state": {
                        "status": "completed", "input": {},
                        "content": [{"type": "text", "text": "tool words"}]}}]}),
            )],
            host::PI => vec![
                (
                    &reply,
                    json!({"type": "message", "id": reply, "parentId": null, "timestamp": TIME,
                        "message": {"role": "assistant", "stopReason": "toolUse", "content": [
                            {"type": "toolCall", "id": call, "name": "read", "arguments": {}}]}}),
                ),
                (
                    &result,
                    json!({"type": "message", "id": result, "parentId": reply,
                        "timestamp": TIME, "message": {"role": "toolResult",
                            "toolCallId": call, "toolName": "read", "isError": false,
                            "content": [{"type": "text", "text": "tool words"}]}}),
                ),
            ],
            host::CLAUDE_CODE => vec![
                (
                    &reply,
                    json!({"role": "assistant", "content": [
                        {"type": "tool_use", "id": call, "name": "read", "input": {}}]}),
                ),
                (
                    &result,
                    json!({"role": "user", "content": [
                        {"type": "tool_result", "tool_use_id": call, "content": "tool words"}]}),
                ),
            ],
            _ => vec![
                (
                    &reply,
                    json!({"id": reply, "kind": "model", "role": "model", "status": 3,
                        "createdAt": 5, "finishedAt": 6, "parts": [{"functionCall":
                            {"id": call, "name": "mcp_thalamus_read", "args": {}}}]}),
                ),
                (
                    &result,
                    json!({"id": result, "kind": "tool", "role": "user", "status": 3,
                        "createdAt": 7, "finishedAt": 8, "toolCallId": call,
                        "toolName": "mcp_thalamus_read", "parts": [{"functionResponse":
                            {"id": call, "name": "mcp_thalamus_read",
                                "response": {"output": "tool words"}}}]}),
                ),
            ],
        };
        let rows: Vec<Row> = rows
            .into_iter()
            .map(|(mid, body)| Row {
                mid: mid.clone(),
                body,
            })
            .collect();
        let holder = rows.last().unwrap().mid.clone();
        // Pi's records name a call by its id alone.
        let call_key = if harness == host::PI {
            call.to_owned()
        } else {
            format!("{reply}/{call}")
        };
        let carrier = RequestCarrier {
            mid: reply,
            part: 0,
            call_key,
            result: (holder, 0),
        };
        Self { rows, carrier }
    }

    /// The id of the message that holds the result.
    fn holder(&self) -> &str {
        &self.carrier.result.0
    }
}

/// A chat with a run going.
struct Chat {
    f: Fixture,
    harness: &'static str,
    key: String,
}

impl Chat {
    async fn new(harness: &'static str) -> Self {
        let f = fixture_for(harness);
        let mut chat = Self {
            f,
            harness,
            key: String::new(),
        };
        chat.key = chat.owner().session_ref().unwrap();
        chat.call(
            "session.send",
            json!({"prompt": "go", "send_id": "start",
                "model": {"provider": "anthropic", "model": "claude-opus-5"}}),
        )
        .await;
        chat.f.handover_finished(&chat.key).await;
        chat.f.observe(&chat.key).await;
        chat
    }

    fn owner(&self) -> Binding {
        let mut binding = binding_as("prefrontal-core");
        binding.identity = BindIdentity::new(self.harness, "s1");
        binding
    }

    async fn call(&self, method: &str, params: Value) -> Value {
        self.f
            .call(&self.owner(), method, params)
            .await
            .unwrap_or_else(|refusal| panic!("{} {method}: {refusal:?}", self.harness))
    }

    /// Send a note for the next tool result, or repeat that send.
    async fn note(&self, id: &str) -> Value {
        let send = json!({"prompt": "by the way", "send_id": id, "delivery": ["tool_result"]});
        self.call("session.send", send).await
    }

    /// What `session.send_status` says of the delivery of `id`.
    async fn receipt(&self, id: &str) -> Value {
        self.call("session.send_status", json!({"send_id": id}))
            .await["delivered"]
            .clone()
    }

    /// The waiting notes go out with the result of `step`.
    async fn land(&self, step: &Step) {
        let runner = &self.f.runner;
        if self.harness == host::ANTIGRAVITY {
            let notes = runner
                .notes_for_answer(&self.key, &step.carrier, Some(&|_| true))
                .await
                .unwrap();
            assert!(!notes.text.is_empty(), "no note waited");
            let stored = format!("tool words{}", notes.text);
            runner
                .settle_answer(&self.key, &step.carrier.call_key, Some(&stored))
                .await
                .unwrap();
        } else {
            runner
                .land_request_rides_on(&self.key, None, Some(&step.carrier))
                .await
                .unwrap();
        }
    }

    /// The runner takes in the messages `rows`, as its host's feed gives them.
    fn store(&self, rows: &[Row]) {
        let session = self.f.runner.session(&self.key).unwrap().unwrap();
        let codec = entry_codec::for_session(&session).unwrap();
        let raw: Vec<String> = rows.iter().map(|row| row.body.to_string()).collect();
        let decoded: Vec<_> = rows
            .iter()
            .map(|row| entry_codec::decode_with_id(codec, &row.body, &row.mid))
            .collect();
        let inputs: Vec<_> = raw
            .iter()
            .map(|raw| WindowInput {
                entry: NewEntry {
                    raw,
                    written_at: 9,
                    run_id: None,
                    delivered_as: None,
                    tag_rendered: false,
                },
                tags: &[],
            })
            .collect();
        self.f
            .runner
            .store
            .write(&self.key, |tx| {
                tx.ingest_decoded_window(&session, &inputs, &decoded, None)
            })
            .unwrap();
    }

    /// The chat goes on a new history line, as after an undo that took every message away.
    fn undo_all(&self) {
        let mut session = self.f.runner.session(&self.key).unwrap().unwrap();
        let old = std::mem::replace(&mut session.lineage, "after-undo".into());
        self.f
            .runner
            .store
            .write(&self.key, |tx| {
                tx.put_session(&session, 10)?;
                tx.retarget_lineage(&old, &session.lineage)?;
                tx.create_lineage(&session.lineage)
            })
            .unwrap();
    }

    fn record(&self, id: &str) -> Value {
        let key = json!(["prefrontal-core", id]).to_string();
        let read = |tx: &store::Tx<'_>| tx.send::<Value>(&key);
        self.f.runner.store.read(&self.key, read).unwrap().unwrap()
    }

    /// How many notices of a changed send wait for the message bus.
    fn state_notices(&self) -> i64 {
        let count = "SELECT count(*) FROM harness_fact_outbox";
        self.f
            .store
            .with_conn(|conn| conn.query_row(count, [], |row| row.get(0)))
            .unwrap()
    }

    /// The live events that said the send `id` was delivered.
    fn delivered_events(&self, id: &str) -> Vec<Value> {
        let key = json!(["prefrontal-core", id]).to_string();
        self.f
            .runner
            .store
            .events_after(&self.key, None, 1_000)
            .unwrap()
            .into_iter()
            .map(|event| serde_json::to_value(event).unwrap())
            .filter_map(|event| find_delivered(&event, &key))
            .collect()
    }
}

/// The `delivered` event of the send `key` in a stored event, whatever wraps it there.
fn find_delivered(value: &Value, key: &str) -> Option<Value> {
    match value {
        Value::Object(members) if value["event"] == "delivered" && value["send_id"] == key => {
            Some(Value::Object(members.clone()))
        }
        Value::Object(members) => members.values().find_map(|v| find_delivered(v, key)),
        Value::Array(items) => items.iter().find_map(|v| find_delivered(v, key)),
        _ => None,
    }
}

/// A note usually lands before its host has stored the result it rode. The receipt and the
/// event then name the call alone, and once the message is stored every answer names it.
#[tokio::test]
async fn a_receipt_names_the_message_once_it_is_stored() {
    for harness in HARNESSES {
        let mut chat = Chat::new(harness).await;
        let step = Step::new(harness, "one", "one", "call");
        chat.note("note").await;
        chat.land(&step).await;

        let early = chat.receipt("note").await;
        assert_eq!(early["as"], "step", "{harness}: {early}");
        assert!(early["call_key"].is_string(), "{harness}: {early}");
        assert_eq!(early.get("ref"), None, "{harness}: {early}");
        let events = chat.delivered_events("note");
        assert_eq!(events.len(), 1, "{harness}: {events:?}");
        assert_eq!(events[0]["as"], "step", "{harness}");
        assert_eq!(events[0].get("ref"), None, "{harness}: {events:?}");
        // The reply alone doesn't hold the result where the harness stores it apart.
        let (last, before) = step.rows.split_last().unwrap();
        if !before.is_empty() {
            chat.store(before);
            assert_eq!(chat.receipt("note").await, early, "{harness}");
        }

        let told = chat.state_notices();
        chat.store(std::slice::from_ref(last));
        assert_eq!(
            chat.state_notices(),
            told + 1,
            "{harness}: the sender hears that the receipt changed"
        );
        let mut named = early.clone();
        named["ref"] = json!(step.holder());
        assert_eq!(chat.receipt("note").await, named, "{harness}");
        assert_eq!(chat.note("note").await["delivered"], named, "{harness}");
        assert_eq!(
            chat.delivered_events("note"),
            events,
            "{harness}: the message's arrival is no second delivery"
        );
        // Under that id the runner has the message with the result, and tells readers of the
        // note on it.
        let runner = &chat.f.runner;
        let session = runner.session(&chat.key).unwrap().unwrap();
        let stored = runner
            .store
            .read(&chat.key, |tx| {
                tx.entry_by_mid(&session.lineage, step.holder())
            })
            .unwrap()
            .unwrap();
        assert!(stored.raw.contains("tool words"), "{harness}");
        let body = serde_json::from_str(&stored.raw).unwrap();
        let notices = runner
            .notices_on(&chat.key, &session, stored.ordinal, &body)
            .unwrap();
        assert_eq!(notices.len(), 1, "{harness}: {notices:?}");
        assert_eq!(notices[0].send_id, "note", "{harness}: {notices:?}");

        chat.f.restart();
        assert_eq!(chat.receipt("note").await, named, "{harness}: restarted");
    }
}

/// OpenCode 2 stores a call and its result as one item. A call that failed has a result, and
/// one that was cut off while it ran has none.
#[tokio::test]
async fn an_item_without_a_result_is_no_result() {
    for (state, holds) in [
        (
            json!({"status": "error", "input": {}, "error": {"type": "unknown", "message": "no"}}),
            true,
        ),
        (json!({"status": "running", "input": {}}), false),
    ] {
        let chat = Chat::new(host::OPENCODE2).await;
        let mut step = Step::new(host::OPENCODE2, "one", "one", "call");
        step.rows[0].body["content"][0]["state"] = state.clone();
        chat.note("note").await;
        chat.land(&step).await;
        chat.store(&step.rows);
        let named = chat.receipt("note").await.get("ref").cloned();
        assert_eq!(named, holds.then(|| json!(step.holder())), "{state}");
    }
}

/// A message that is stored already is named when the note lands on its result, in the
/// receipt and in the event.
#[tokio::test]
async fn a_receipt_names_a_message_that_is_stored_already() {
    for harness in HARNESSES {
        let chat = Chat::new(harness).await;
        let step = Step::new(harness, "one", "one", "call");
        chat.store(&step.rows);
        chat.note("note").await;
        chat.land(&step).await;
        let receipt = chat.receipt("note").await;
        assert_eq!(receipt["ref"], step.holder(), "{harness}: {receipt}");
        let events = chat.delivered_events("note");
        assert_eq!(events.len(), 1, "{harness}: {events:?}");
        assert_eq!(events[0]["ref"], step.holder(), "{harness}: {events:?}");
    }
}

/// A receipt that names a message never names another: not when the message is stored again
/// after an undo, nor when the host then keeps the same result under another id.
#[tokio::test]
async fn a_named_message_stays_after_an_undo() {
    for harness in HARNESSES {
        let chat = Chat::new(harness).await;
        let step = Step::new(harness, "one", "one", "call");
        chat.note("note").await;
        chat.land(&step).await;
        chat.store(&step.rows);
        let named = chat.record("note");
        assert_eq!(named["delivered"]["ref"], step.holder(), "{harness}");

        chat.undo_all();
        let mut moved = named.clone();
        moved["lineage"] = json!("after-undo");
        assert_eq!(chat.record("note"), moved, "{harness}: undone");
        chat.store(&Step::new(harness, "one", "another", "call").rows);
        assert_eq!(chat.record("note"), moved, "{harness}: stored again");
    }
}

/// An undo can take the message away before it was stored. The receipt then never names one,
/// whatever the chat's next messages hold.
#[tokio::test]
async fn a_message_that_never_comes_leaves_the_receipt_without_one() {
    for harness in HARNESSES {
        let chat = Chat::new(harness).await;
        chat.note("note").await;
        chat.land(&Step::new(harness, "one", "one", "call")).await;
        let before = chat.receipt("note").await;
        chat.undo_all();
        // The model can use a call's id again in a later reply, and calls more than one tool.
        chat.store(&Step::new(harness, "two", "two", "call").rows);
        chat.store(&Step::new(harness, "one", "three", "other").rows);
        assert_eq!(chat.receipt("note").await, before, "{harness}");
        assert_eq!(before.get("ref"), None, "{harness}: {before}");
    }
}

/// Builds before this one gave the call's key as the message. Such a receipt was given out,
/// and the message's arrival leaves it as it is.
#[tokio::test]
async fn a_receipt_of_an_older_build_is_never_rewritten() {
    for harness in HARNESSES {
        let chat = Chat::new(harness).await;
        let step = Step::new(harness, "one", "one", "call");
        chat.note("note").await;
        chat.land(&step).await;
        let mut old = chat.record("note");
        old["delivered"]["ref"] = json!(step.carrier.call_key);
        let id = old["send_id"].as_str().unwrap().to_owned();
        let store = &chat.f.runner.store;
        store.write(&chat.key, |tx| tx.put_send(&id, &old)).unwrap();
        chat.store(&step.rows);
        assert_eq!(chat.record("note"), old, "{harness}");
        let receipt = chat.receipt("note").await;
        assert_eq!(receipt["ref"], step.carrier.call_key, "{harness}");
    }
}

thread_local! {
    /// The statements a write ran, each with the work SQLite did for it.
    static RAN: RefCell<Vec<(String, i32)>> = const { RefCell::new(Vec::new()) };
}

fn trace(event: TraceEvent<'_>) {
    if let TraceEvent::Profile(statement, _) = event {
        let steps = statement.get_status(rusqlite::StatementStatus::VmStep);
        RAN.with_borrow_mut(|ran| ran.push((statement.sql().into_owned(), steps)));
    }
}

/// What storing `rows` in `chat` reads and writes of the chat's sends.
fn statements_on_sends(chat: &Chat, rows: &[Row]) -> Vec<(String, i32)> {
    let watch = |function| {
        chat.f
            .store
            .with_conn_mut(|conn| {
                // A cached statement counts the work of all its runs.
                conn.flush_prepared_statement_cache();
                conn.trace_v2(TraceEventCodes::SQLITE_TRACE_PROFILE, function)
            })
            .unwrap();
    };
    RAN.take();
    watch(Some(trace));
    chat.store(rows);
    watch(None);
    let mut ran = RAN.take();
    ran.retain(|(sql, _)| sql.contains("harness_runner_send"));
    ran
}

/// Storing a message reads no more of the chat's sends however many of them rode on results,
/// named or not. A message without a result reads none, and one of a chat without rides
/// looks once into an empty index.
#[tokio::test]
async fn a_stored_message_reads_only_the_sends_on_its_own_results() {
    for harness in HARNESSES {
        let mut costs = Vec::new();
        for others in [3, 400] {
            let chat = Chat::new(harness).await;
            let step = Step::new(harness, "one", "one", "call");
            let quiet = Step::new(harness, "quiet", "quiet", "call");
            let looked = statements_on_sends(&chat, &quiet.rows);
            assert_eq!(looked.len(), 1, "{harness}: {looked:?}");
            assert_eq!(looked[0].0, store::Tx::RIDES_WITHOUT_REF, "{harness}");

            chat.note("note").await;
            chat.land(&step).await;
            let landed = chat.record("note");
            let runner = &chat.f.runner;
            let ride = |at: usize, named: bool| {
                let mut other = landed.clone();
                let id = format!("other-{at}-{named}");
                other["send_id"] = json!(id);
                other["ordered"]["tool_result"]["mid"] = json!(format!("elsewhere-{at}"));
                if named {
                    other["delivered"]["ref"] = json!("elsewhere");
                }
                (id, other)
            };
            runner
                .store
                .write(&chat.key, |tx| {
                    for at in 0..others {
                        for (id, other) in [ride(at, false), ride(at, true)] {
                            tx.put_send(&id, &other)?;
                        }
                    }
                    Ok(())
                })
                .unwrap();
            let ran = statements_on_sends(&chat, &step.rows);
            assert_eq!(chat.record("note")["delivered"]["ref"], step.holder());
            costs.push(ran);
        }
        let steps = |ran: &[(String, i32)]| ran.iter().map(|(_, steps)| steps).sum::<i32>();
        let (few, many) = (steps(&costs[0]), steps(&costs[1]));
        assert!(few > 0, "{harness}: nothing was measured");
        assert!(
            many <= few + 20,
            "{harness}: {few} steps with few rides, {many} with many: {:?}",
            costs[1]
        );
    }
}
