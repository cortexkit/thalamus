use std::collections::VecDeque;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use cortexkit_compaction_view::render::PlanItem;
use cortexkit_role_compaction::read::Entry;
use cortexkit_role_compaction::setup::ModelRef;
use cortexkit_role_compaction::view::{Edit, EditOp, View};
use serde_json::{json, Value};

use super::{Compaction, Facts};
use crate::neutral::provider::{CallError, Route};
use crate::neutral::rides::Before;
use crate::neutral::store::CompactionStore;
use crate::neutral::{number, opencode1, Known};

/// A route that answers each method from its own queue, repeating the last answer, and
/// records every call in order.
#[derive(Default)]
struct Provider {
    answers: Mutex<Vec<(&'static str, VecDeque<Value>)>>,
    calls: Mutex<Vec<Value>>,
}

impl Provider {
    fn answer(self, method: &'static str, answers: Vec<Value>) -> Self {
        self.answers.lock().unwrap().push((method, answers.into()));
        self
    }
    fn calls(&self, method: &str) -> Vec<Value> {
        self.calls
            .lock()
            .unwrap()
            .iter()
            .filter(|call| call["method"] == method)
            .map(|call| call["params"].clone())
            .collect()
    }
}

#[async_trait]
impl Route for Provider {
    async fn call(&self, body: Vec<u8>, _: Duration) -> Result<Vec<u8>, CallError> {
        let call: Value = serde_json::from_slice(&body).unwrap();
        self.calls.lock().unwrap().push(call.clone());
        let mut answers = self.answers.lock().unwrap();
        let Some((_, queue)) = answers.iter_mut().find(|(m, _)| *m == call["method"]) else {
            return Err(CallError::Failed("no answer".into()));
        };
        let answer = if queue.len() > 1 {
            queue.pop_front().unwrap()
        } else {
            queue.front().cloned().unwrap()
        };
        Ok(serde_json::to_vec(&answer).unwrap())
    }
}

fn entries() -> Vec<Entry> {
    let messages = vec![
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "q1", "type": "text", "text": "hello"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 2}, "finish": "stop"},
               "parts": [{"id": "r1", "type": "text", "text": "hi"}]}),
        json!({"info": {"id": "u2", "role": "user", "time": {"created": 3}},
               "parts": [{"id": "q2", "type": "text", "text": "again"}]}),
    ];
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    entries
}

fn opus() -> ModelRef {
    ModelRef::new("anthropic", "claude-opus-5-5")
}

fn facts() -> Facts {
    Facts {
        provider: "magic-context".into(),
        preset: "head".into(),
        model: opus(),
        context_window: 200_000,
        output_reserve: 32_000,
        surface: None,
    }
}

/// A warm request that fits: no ride.
fn warm(model: &ModelRef) -> Before<'_> {
    Before {
        now_ms: 600_000,
        model,
        previous_model: Some(model),
        surface: "s",
        previous_surface: Some("s"),
        account_changed: false,
        request_tokens: 1_000,
        usable_tokens: 168_000,
    }
}

fn drop_first_question(version: u64) -> View {
    View::seal(
        version,
        vec![Edit::new(
            version,
            EditOp::Drop {
                mid: "u1".into(),
                part: None,
            },
        )],
    )
}

fn compaction() -> (tempfile::TempDir, Compaction) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    (dir, Compaction::new(CompactionStore::open(store).unwrap()))
}

/// [`compaction`] over a store that counts each row written to the views' table and to
/// the progress table ([`writes`]).
fn counted() -> (
    tempfile::TempDir,
    std::sync::Arc<cortexkit_store::SqliteStore>,
    Compaction,
) {
    let dir = tempfile::tempdir().unwrap();
    let (store, _ledger) = crate::tests::open(&dir.path().join("store.db"));
    let compaction = Compaction::new(CompactionStore::open(store.clone()).unwrap());
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE written(part TEXT NOT NULL);
                 CREATE TRIGGER views_added AFTER INSERT ON runner_compaction_session
                 BEGIN INSERT INTO written VALUES('views'); END;
                 CREATE TRIGGER views_changed AFTER UPDATE ON runner_compaction_session
                 BEGIN INSERT INTO written VALUES('views'); END;
                 CREATE TRIGGER state_added AFTER INSERT ON runner_compaction_progress
                 BEGIN INSERT INTO written VALUES('state'); END;
                 CREATE TRIGGER state_changed AFTER UPDATE ON runner_compaction_progress
                 BEGIN INSERT INTO written VALUES('state'); END;",
            )
        })
        .unwrap();
    (dir, store, compaction)
}

/// How many times the views' row and the progress row were written since the last call.
fn writes(store: &cortexkit_store::SqliteStore) -> (u64, u64) {
    store
        .with_conn(|conn| {
            let counts = conn.query_row(
                "SELECT COUNT(*) FILTER (WHERE part='views'), COUNT(*) FILTER (WHERE part='state') \
                 FROM written",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )?;
            conn.execute("DELETE FROM written", [])?;
            Ok(counts)
        })
        .unwrap()
}

fn mids(plan: &super::StepPlan) -> Vec<String> {
    plan.plan
        .items
        .iter()
        .filter_map(|item| match item {
            PlanItem::Entry { mid, .. } => Some(mid.clone()),
            _ => None,
        })
        .collect()
}

/// The texts of the sends a step's plan puts after tool results, in order.
fn rides(plan: &super::StepPlan) -> Vec<String> {
    plan.plan
        .items
        .iter()
        .flat_map(|item| match item {
            PlanItem::Entry { parts, .. } => parts.clone(),
            _ => Vec::new(),
        })
        .flat_map(|part| part.rides)
        .filter_map(|ride| ride.delivered.text)
        .collect()
}

/// A question and a reply whose tool call `read` carried a send, as Pi stores them.
fn ridden_entries() -> Vec<Entry> {
    let at = |second: u32| format!("2026-11-02T11:00:{second:02}.000Z");
    let rows = vec![
        json!({"type": "message", "id": "u1", "parentId": null, "timestamp": at(0),
               "message": {"role": "user", "content": "look", "timestamp": 0}}),
        json!({"type": "message", "id": "a1", "parentId": "u1", "timestamp": at(1),
               "message": {"role": "assistant", "stopReason": "toolUse",
                           "content": [{"type": "toolCall", "id": "read", "name": "read", "arguments": {}}]}}),
        json!({"type": "message", "id": "r1", "parentId": "a1", "timestamp": at(2),
               "message": {"role": "toolResult", "toolCallId": "read", "toolName": "read",
                           "isError": false, "content": [{"type": "text", "text": "file text"}]}}),
    ];
    let mut known = Known::default();
    known.delivered.insert(
        "read".into(),
        vec![cortexkit_role_compaction::part::Delivered::new(
            "notifier", "reminder",
        )],
    );
    let mut entries = crate::neutral::pi::entries(&rows, 1, &known).unwrap();
    number(0, &mut entries);
    entries
}

/// A view replacing the output of the tool call `read` carried a send on.
fn replace_read_output(version: u64, entries: &[Entry]) -> View {
    let digest = entries
        .iter()
        .flat_map(|entry| &entry.parts)
        .find(|part| part.id == "read")
        .unwrap()
        .digest
        .clone();
    View::seal(
        version,
        vec![Edit::new(
            1,
            EditOp::Replace {
                mid: "a1".into(),
                part: "read".into(),
                field: "output".into(),
                value: json!("[dropped]"),
                expect: digest,
            },
        )],
    )
}

/// Each round trip to the provider logs one line with the session and how long the
/// provider took: a ride (`compaction.ride`, asking the provider for a fresh view before a
/// step that wouldn't fit), and a notice of a write, each saying whether it was answered.
#[tokio::test]
async fn each_ride_and_notice_round_trip_logs_one_line() {
    let (lines, _guard) = crate::logging::tests::Lines::of(&[
        "compaction notice round trip",
        "compaction ride round trip",
    ]);
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    let model = opus();
    let mut before = warm(&model);
    before.request_tokens = 170_000;
    compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    assert_eq!(provider.calls("compaction.ride").len(), 1);
    assert_eq!(provider.calls("compaction.notice").len(), 1);
    let logged = lines.taken();
    let messages: Vec<&str> = logged.iter().map(|line| line.message.as_str()).collect();
    assert_eq!(
        messages,
        ["compaction ride round trip", "compaction notice round trip"]
    );
    for line in &logged {
        assert_eq!(line.target, "compaction");
        assert_eq!(line.fields["session"], "s1");
        assert!(line.fields["elapsed_ms"].parse::<u64>().is_ok(), "{line:?}");
    }
    assert_eq!(logged[0].fields["with_view"], "false");
    assert_eq!(logged[1].fields["answered"], "true");
}

/// A view a build before plan versions were recorded applied keeps rendering its rides as
/// that build rendered them, at plan version 2: the send riding a result it replaced
/// still follows it, so the request's bytes and the prompt cache holding them stay. The
/// provider's next view applies at the library's own version, where a replaced result
/// takes its rides with it.
#[tokio::test]
async fn a_view_applied_before_plan_versions_were_recorded_keeps_its_rides_until_the_next_view() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    let entries = ridden_entries();
    let first = replace_read_output(1, &entries);
    // What such a build stored: the applied view, and no plan version.
    let mut older = super::Stored::default();
    older.views.applied = Some(first.clone());
    compaction.store.put("s1", &older).unwrap();

    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(1));
    assert_eq!(
        rides(&plan),
        ["reminder"],
        "the ride still follows the replaced result"
    );

    let next = View::seal(2, first.edits.clone());
    compaction
        .serve(
            "s1",
            &facts(),
            "session.apply_view",
            json!({"view": next}),
            &entries,
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(2));
    assert_eq!(
        rides(&plan),
        Vec::<String>::new(),
        "the next view's replaced result goes out alone"
    );

    // A session with no view renders every ride after its result, as before.
    let plan = compaction
        .before_step("s2", &facts(), &provider, &warm(&model), &entries, None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, None);
    assert_eq!(rides(&plan), ["reminder"]);
}

/// A send's `part_tag` slot renders the number the next request shows for the part: a
/// view handed over and not yet applied counts, so a part it drops shows no number, and
/// nothing stored changes.
#[tokio::test]
async fn the_next_request_shows_the_numbers_of_the_parts_its_view_keeps() {
    let (_dir, compaction) = compaction();
    let all = compaction
        .next_shown("s1", &facts(), &entries(), None)
        .await
        .unwrap();
    assert_eq!(all.get(&("u1".into(), "q1".into())), Some(&1));
    assert_eq!(all.get(&("u2".into(), "q2".into())), Some(&3));
    compaction
        .serve(
            "s1",
            &facts(),
            "session.apply_view",
            json!({"view": drop_first_question(3)}),
            &entries(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    let kept = compaction
        .next_shown("s1", &facts(), &entries(), None)
        .await
        .unwrap();
    assert_eq!(
        kept.get(&("u1".into(), "q1".into())),
        None,
        "the view drops it"
    );
    assert_eq!(kept.get(&("a1".into(), "r1".into())), Some(&2));
    assert_eq!(kept.get(&("u2".into(), "q2".into())), Some(&3));
    assert!(
        compaction.load("s1").unwrap().views.pending.is_some(),
        "working out the numbers applies nothing"
    );
}

#[tokio::test]
async fn setup_comes_before_the_first_step_and_a_write_then_sends_its_notice() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})]);
    let model = opus();
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(provider.calls("compaction.setup").len(), 1);
    assert_eq!(provider.calls("compaction.setup")[0]["preset"], "head");
    assert!(
        provider.calls("compaction.ride").is_empty(),
        "a warm request that fits doesn't ride"
    );
    assert_eq!(plan.view_version, None);
    assert_eq!(mids(&plan), ["u1", "a1", "u2"]);

    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    let notices = provider.calls("compaction.notice");
    assert_eq!(notices.len(), 1);
    assert_eq!(notices[0]["seq"], 1);
    assert!(
        notices[0]["conditions"].get("last_prompt_tokens").is_none(),
        "no request has reported a prompt yet: {}",
        notices[0]
    );
    assert_eq!(notices[0]["newest"]["mid"], "u2");
    assert_eq!(notices[0]["entries"].as_array().unwrap().len(), 3);
}

#[tokio::test]
async fn a_view_a_ride_brings_back_applies_to_the_same_step() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer(
            "compaction.ride",
            vec![json!({"answer": "view", "view": drop_first_question(2)})],
        );
    let model = opus();
    let mut before = warm(&model);
    before.request_tokens = 170_000;
    let plan = compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), None)
        .await
        .unwrap();
    let rides = provider.calls("compaction.ride");
    assert_eq!(rides.len(), 1);
    assert_eq!(rides[0]["causes"], json!(["over_limit"]));
    assert_eq!(plan.view_version, Some(2));
    assert_eq!(
        mids(&plan),
        ["a1", "u2"],
        "the ride's view applies to this step"
    );
}

#[tokio::test]
async fn a_view_handed_over_applies_from_the_next_step() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    let answer = compaction
        .serve(
            "s1",
            &facts(),
            "session.apply_view",
            json!({"view": drop_first_question(3)}),
            &entries(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(answer, json!({"answer": "accepted"}));
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(3));
    assert_eq!(mids(&plan), ["a1", "u2"]);
}

#[tokio::test]
async fn a_provider_that_lost_the_session_gets_setup_again_and_the_whole_transcript() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer(
            "compaction.notice",
            vec![
                json!({"answer": "received"}),
                json!({"answer": "setup_required"}),
                json!({"answer": "received"}),
            ],
        );
    let model = opus();
    compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 600_200)
        .await
        .unwrap();
    assert_eq!(
        provider.calls("compaction.setup").len(),
        2,
        "setup again after setup_required"
    );
    let notices = provider.calls("compaction.notice");
    assert_eq!(notices.len(), 3);
    assert_eq!(
        notices[2]["entries"].as_array().unwrap().len(),
        3,
        "after a new Setup the provider is told the whole transcript again"
    );
}

#[tokio::test]
async fn a_notice_in_flight_when_the_process_stopped_goes_again_with_its_events() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    {
        let (store, _ledger) = crate::tests::open(&path);
        let store = CompactionStore::open(store).unwrap();
        let mut stored = store.load("s1").unwrap();
        stored.setup.ready = true;
        stored.outbox.changed_from(2);
        let _ = stored.outbox.next(
            &entries(),
            None,
            super::Facts::conditions(&facts(), &entries(), None),
        );
        assert!(stored.outbox.in_flight);
        store.put("s1", &stored).unwrap();
    }
    let (store, _ledger) = crate::tests::open(&path);
    let compaction = Compaction::new(CompactionStore::open(store).unwrap());
    let provider =
        Provider::default().answer("compaction.notice", vec![json!({"answer": "received"})]);
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 1)
        .await
        .unwrap();
    let notices = provider.calls("compaction.notice");
    assert_eq!(
        notices.len(),
        1,
        "the unanswered notice didn't block the next one"
    );
    assert_eq!(
        notices[0]["events"],
        json!([{"event": "transcript_changed", "from_ordinal": 2}]),
        "the events it carried go again"
    );
}

/// A notice left in flight by a stopped process holds back no later notice, whatever
/// the restarted process does first: a read, or an operation that changes nothing and so
/// saves nothing, such as the provider reading the session back.
#[tokio::test]
async fn a_notice_left_in_flight_is_released_even_when_nothing_is_saved_first() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("store.db");
    {
        let (store, _ledger) = crate::tests::open(&path);
        let store = CompactionStore::open(store).unwrap();
        let mut stored = store.load("s1").unwrap();
        stored.setup.ready = true;
        stored.outbox.wrote();
        let _ = stored.outbox.next(
            &entries(),
            None,
            super::Facts::conditions(&facts(), &entries(), None),
        );
        assert!(stored.outbox.in_flight);
        store.put("s1", &stored).unwrap();
    }
    let (store, _ledger) = crate::tests::open(&path);
    let compaction = Compaction::new(CompactionStore::open(store).unwrap());
    assert_eq!(compaction.window_base("s1").unwrap(), None);
    let applied = compaction
        .serve(
            "s1",
            &facts(),
            "session.applied_view",
            json!({}),
            &entries(),
            None,
        )
        .await
        .unwrap();
    assert!(applied.is_some());
    let provider =
        Provider::default().answer("compaction.notice", vec![json!({"answer": "received"})]);
    compaction
        .wrote("s1", &facts(), &provider, &entries(), None, 2)
        .await
        .unwrap();
    assert_eq!(
        provider.calls("compaction.notice").len(),
        1,
        "the notice left in flight held back the next one"
    );
}

/// A model step whose views don't change writes no view: one that only records its
/// request rewrites the small progress row alone, and a step that changes nothing writes
/// nothing. A session's views can be megabytes, and a long session takes thousands of
/// steps.
#[tokio::test]
async fn a_step_that_changes_no_view_writes_none() {
    let (_dir, store, compaction) = counted();
    let provider = Provider::default().answer("compaction.setup", vec![json!({"answer": "ready"})]);
    let model = opus();
    compaction
        .serve(
            "s1",
            &facts(),
            "session.apply_view",
            json!({"view": drop_first_question(3)}),
            &entries(),
            None,
        )
        .await
        .unwrap()
        .unwrap();
    // The first step calls Setup and applies the view handed over.
    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(3));
    compaction
        .rendered("s1", 1_000, Some(plan.plan.shown(&entries())), Some(10))
        .await
        .unwrap();
    let (views, state) = writes(&store);
    assert!(views > 0 && state > 0, "the first step stored nothing");

    let plan = compaction
        .before_step("s1", &facts(), &provider, &warm(&model), &entries(), None)
        .await
        .unwrap();
    assert_eq!(plan.view_version, Some(3));
    assert_eq!(
        writes(&store),
        (0, 0),
        "planning a step that changed nothing wrote"
    );
    compaction
        .rendered("s1", 2_000, Some(plan.plan.shown(&entries())), Some(10))
        .await
        .unwrap();
    assert_eq!(
        writes(&store),
        (0, 1),
        "recording the request wrote more than the progress row"
    );
    assert_eq!(
        compaction
            .writing_request("s1", 2_500)
            .await
            .unwrap()
            .map(|(at, _)| at),
        Some(2_000),
        "the request was recorded"
    );
    assert_eq!(provider.calls("compaction.setup").len(), 1);
}

/// The part numbers a request shows and the request itself are stored in one
/// transaction: when the request can't be stored, neither are its numbers. A request
/// recorded again with nothing new writes nothing.
#[tokio::test]
async fn a_requests_numbers_and_the_request_are_stored_together() {
    let (_dir, store, compaction) = counted();
    // Storing the request fails this once.
    store
        .with_conn(|conn| {
            conn.execute_batch(
                "CREATE TABLE refuse(armed INTEGER NOT NULL);
                 INSERT INTO refuse VALUES(1);
                 CREATE TRIGGER refuse_request BEFORE INSERT ON runner_compaction_progress
                 WHEN (SELECT armed FROM refuse) BEGIN SELECT RAISE(ABORT, 'refused'); END;",
            )
        })
        .unwrap();
    let shown = crate::neutral::views::Shown::new(vec![1, 2, 3], 3);
    let failed = compaction
        .rendered_from("s1", 1_000, &entries(), shown.clone(), 10)
        .await;
    assert!(failed.is_err(), "{failed:?}");
    assert_eq!(
        compaction.numbered("s1", 1, 1_000).unwrap(),
        None,
        "the numbers were stored without their request"
    );
    store
        .with_conn(|conn| conn.execute("UPDATE refuse SET armed=0", []))
        .unwrap();
    writes(&store);
    compaction
        .rendered_from("s1", 1_000, &entries(), shown.clone(), 10)
        .await
        .unwrap();
    assert_eq!(
        compaction.numbered("s1", 1, 1_000).unwrap(),
        Some(("u1".to_owned(), "q1".to_owned()))
    );
    assert_eq!(writes(&store), (0, 1));
    compaction
        .rendered_from("s1", 1_000, &entries(), shown, 10)
        .await
        .unwrap();
    assert_eq!(
        writes(&store),
        (0, 0),
        "a request already recorded was written again"
    );
    assert_eq!(compaction.load("s1").unwrap().requests.len(), 1);
}

/// A reply is produced under the view of the latest request rendered before the host
/// stamped it: none before any view applies, the applied one after. Once attributed it
/// is kept, even after the requests it was attributed by are no longer kept.
#[tokio::test]
async fn each_reply_is_attributed_the_view_its_request_was_rendered_under() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer(
            "compaction.ride",
            vec![json!({"answer": "view", "view": drop_first_question(2)})],
        );
    let model = opus();
    compaction.rendered("s1", 1_000, None, None).await.unwrap();
    let mut before = warm(&model);
    before.request_tokens = 170_000;
    compaction
        .before_step("s1", &facts(), &provider, &before, &entries(), None)
        .await
        .unwrap();
    compaction.rendered("s1", 2_000, None, None).await.unwrap();
    let replies = vec![
        ("before".to_owned(), 500),
        ("unviewed".to_owned(), 1_500),
        ("viewed".to_owned(), 2_500),
    ];
    let attributed = compaction.generated_under("s1", &replies).await.unwrap();
    assert_eq!(attributed.len(), 1, "{attributed:?}");
    assert_eq!(attributed["viewed"].version, 2);

    for at in 0..super::RENDERED_KEPT as u64 {
        compaction
            .rendered("s1", 3_000 + at, None, None)
            .await
            .unwrap();
    }
    let attributed = compaction.generated_under("s1", &replies).await.unwrap();
    assert_eq!(attributed["viewed"].version, 2, "an attribution is kept");
    assert!(!attributed.contains_key("unviewed"));
}

/// A step reads the attributions of only the replies it maps, and the session's state
/// it loads on every step doesn't hold them, so it doesn't grow with each turn taken.
/// One recorded by a build that kept them in that state moves out on first read.
#[tokio::test]
async fn attributions_stay_out_of_the_state_each_step_loads() {
    let (_dir, compaction) = compaction();
    let view = cortexkit_role_compaction::view::AppliedView::new(7, "c");
    let mut stored = compaction.load("s1").unwrap();
    stored
        .views
        .generated_under
        .insert("legacy".into(), view.clone());
    compaction.save("s1", &mut stored).unwrap();
    compaction.rendered("s1", 1_000, None, None).await.unwrap();

    let attributed = compaction
        .generated_under("s1", &[("legacy".to_owned(), 900)])
        .await
        .unwrap();
    assert_eq!(
        attributed.get("legacy"),
        Some(&view),
        "a recorded attribution was lost"
    );
    assert!(
        compaction
            .load("s1")
            .unwrap()
            .views
            .generated_under
            .is_empty(),
        "attributions stay in the state every step loads"
    );
    let other = compaction
        .generated_under("s1", &[("another".to_owned(), 900)])
        .await
        .unwrap();
    assert!(
        !other.contains_key("legacy"),
        "a step got attributions for replies it doesn't map: {other:?}"
    );
}

/// A notice and a ride carry the prompt size the newest request reported: the newest
/// assistant entry that carries one. Without it the provider can't tell how full the
/// window is.
#[tokio::test]
async fn notices_and_rides_carry_the_newest_reported_prompt_size() {
    let (_dir, compaction) = compaction();
    let messages = vec![
        json!({"info": {"id": "u1", "role": "user", "time": {"created": 1}},
               "parts": [{"id": "q1", "type": "text", "text": "hello"}]}),
        json!({"info": {"id": "a1", "role": "assistant", "time": {"created": 2}, "finish": "stop",
                        "tokens": {"input": 100, "output": 5, "cache": {"read": 900, "write": 50}}},
               "parts": [{"id": "r1", "type": "text", "text": "hi"}]}),
        json!({"info": {"id": "u2", "role": "user", "time": {"created": 3}},
               "parts": [{"id": "q2", "type": "text", "text": "again"}]}),
    ];
    let mut entries = opencode1::entries(&messages, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let model = opus();
    let mut before = warm(&model);
    before.request_tokens = 170_000;
    compaction
        .before_step("s1", &facts(), &provider, &before, &entries, None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts(), &provider, &entries, None, 600_100)
        .await
        .unwrap();
    let ride = &provider.calls("compaction.ride")[0];
    assert_eq!(ride["conditions"]["last_prompt_tokens"], 1050, "{ride}");
    let notice = &provider.calls("compaction.notice")[0];
    assert_eq!(notice["conditions"]["last_prompt_tokens"], 1050, "{notice}");
}

/// A notice carries the newest request's system-text and tool-definition counts, marked
/// inexact because the host renders them; a ride never does.
#[tokio::test]
async fn notices_carry_the_surface_counts_and_rides_do_not() {
    let (_dir, compaction) = compaction();
    let provider = Provider::default()
        .answer("compaction.setup", vec![json!({"answer": "ready"})])
        .answer("compaction.notice", vec![json!({"answer": "received"})])
        .answer("compaction.ride", vec![json!({"answer": "nothing"})]);
    let mut facts = facts();
    facts.surface = super::SurfaceCounts::count(
        &facts.model,
        "You are the plan's agent.",
        r#"[{"name":"board","description":"The board.","input_schema":{"type":"object"}}]"#,
    );
    let counts = facts.surface.expect("the Anthropic family is built in");
    assert!(
        counts.system > 0 && counts.tools > counts.system,
        "{counts:?}"
    );
    let model = opus();
    let mut before = warm(&model);
    before.request_tokens = 170_000;
    compaction
        .before_step("s1", &facts, &provider, &before, &entries(), None)
        .await
        .unwrap();
    compaction
        .wrote("s1", &facts, &provider, &entries(), None, 600_100)
        .await
        .unwrap();
    let notice = &provider.calls("compaction.notice")[0]["conditions"];
    assert_eq!(
        notice["system_tokens"],
        json!({"count": counts.system, "exact": false})
    );
    assert_eq!(
        notice["tools_tokens"],
        json!({"count": counts.tools, "exact": false})
    );
    let ride = &provider.calls("compaction.ride")[0]["conditions"];
    assert!(
        ride.get("system_tokens").is_none() && ride.get("tools_tokens").is_none(),
        "{ride}"
    );
}

/// A moved session's replies from before the move measured requests another host sent,
/// over history the provider's first view has cut: its conditions carry no prompt size
/// until a reply after the move reports one.
#[test]
fn a_moved_session_reports_no_prompt_size_from_before_its_move() {
    let reply = |id: &str, input: u64| {
        json!({"info": {"id": id, "role": "assistant", "time": {"created": 2}, "finish": "stop",
                        "tokens": {"input": input, "output": 5, "cache": {"read": 0, "write": 0}}},
               "parts": [{"id": format!("r-{id}"), "type": "text", "text": "hi"}]})
    };
    let question = |id: &str| {
        json!({"info": {"id": id, "role": "user", "time": {"created": 1}},
               "parts": [{"id": format!("q-{id}"), "type": "text", "text": "hello"}]})
    };
    let moved = crate::neutral::views::Moved {
        through: "old".into(),
        checkpoint: 0,
    };
    let mut before_move = vec![question("u0"), reply("old", 635_507)];
    let mut entries = opencode1::entries(&before_move, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let conditions = serde_json::to_value(facts().conditions(&entries, Some(&moved))).unwrap();
    assert!(
        conditions.get("last_prompt_tokens").is_none(),
        "{conditions}"
    );
    before_move.extend([question("u1"), reply("new", 1_000)]);
    let mut entries = opencode1::entries(&before_move, 1, &Known::default()).unwrap();
    number(0, &mut entries);
    let conditions = serde_json::to_value(facts().conditions(&entries, Some(&moved))).unwrap();
    assert_eq!(conditions["last_prompt_tokens"], 1_000, "{conditions}");
}

/// A request's size is judged against what the provider measured: the newest reply's
/// prompt size, plus how much the runner's own estimate grew since the request that wrote
/// that reply. An estimate that runs high by the same amount both times cancels out, a
/// view that dropped parts since makes it shrink, and with no measured reply, or no
/// estimate kept for its request, the runner's own estimate stands.
#[test]
fn a_request_is_sized_from_the_providers_measure_plus_the_change_since() {
    let mut entries = entries();
    let reply = entries.len() - 1;
    let mut usage = cortexkit_role_compaction::read::StepUsage::default();
    usage.prompt_tokens = Some(1_000);
    entries[reply].usage = Some(usage);
    entries[reply].written_at = 50;
    let request = |at_ms: u64, estimate: Option<u64>| crate::neutral::views::Rendered {
        at_ms,
        view: None,
        shown: None,
        estimate,
    };
    let kept = [
        request(10, Some(9_000)),
        request(40, Some(2_200)),
        request(60, Some(1)),
    ];
    assert_eq!(
        super::measured_estimate(&entries, &kept, 2_500),
        1_300,
        "it grew by 300"
    );
    assert_eq!(
        super::measured_estimate(&entries, &kept, 2_000),
        800,
        "a view dropped 200"
    );
    assert_eq!(
        super::measured_estimate(&entries, &[request(40, None)], 2_500),
        2_500,
        "no estimate was kept for the request that wrote the reply"
    );
    entries[reply].usage = None;
    assert_eq!(
        super::measured_estimate(&entries, &kept, 2_500),
        2_500,
        "nothing measured"
    );
}
